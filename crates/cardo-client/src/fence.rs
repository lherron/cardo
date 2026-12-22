use crate::failure::Failure;
use cardo_core::{NodeScopedFence, WholeGraphFence};
use serde_json::{Value, json};

/// What a read saw: pass it to a write, which the kernel refuses if the graph
/// (or, for a node-scoped fence, those nodes) has changed since. It remembers
/// the mount and owner it was read from, so it can't be used on another.
#[derive(Clone, Debug, PartialEq)]
pub struct Fence {
    /// The mount it was read from.
    pub mount: String,
    /// The owner it was read from.
    pub owner: Option<String>,
    /// The graph it covers.
    pub graph: String,
    /// The graph's session: a new one starts when the graph is loaded or reset.
    pub session: String,
    /// A whole-graph fence's revision.
    pub revision: Option<u64>,
    /// A node-scoped fence's reads, `[{kind: node, id, revision} | {kind: absent, id}]`.
    pub reads: Option<Vec<Value>>,
}

impl Fence {
    /// The whole-graph fence a wire `{graph, session, revision}` names.
    pub fn whole(mount: &str, owner: Option<&str>, wire: &Value) -> Option<Fence> {
        let fence = WholeGraphFence {
            graph_id: wire["graph"].as_str()?.into(),
            session: wire["session"].as_str()?.into(),
            revision: wire["revision"].as_u64()?,
        };
        Some(Self::from_whole(mount, owner, fence))
    }

    fn from_whole(mount: &str, owner: Option<&str>, fence: WholeGraphFence) -> Self {
        Self {
            mount: mount.into(),
            owner: owner.map(str::to_string),
            graph: fence.graph_id,
            session: fence.session,
            revision: Some(fence.revision),
            reads: None,
        }
    }

    pub(crate) fn from_node(mount: &str, owner: Option<&str>, fence: NodeScopedFence) -> Self {
        Self {
            mount: mount.into(),
            owner: owner.map(str::to_string),
            graph: fence.graph_id,
            session: fence.session,
            revision: None,
            reads: Some(fence.reads.into_iter().map(|read| json!(read)).collect()),
        }
    }

    /// The whole-graph fence after a commit, from its receipt.
    pub fn after(mount: &str, owner: Option<&str>, receipt: &Value) -> Option<Fence> {
        Fence::whole(
            mount,
            owner,
            &json!({"graph": receipt["graph"], "session": receipt["session"],
                "revision": receipt["revision_after"]}),
        )
    }

    /// The wire's `args.target`.
    pub fn target(&self) -> Value {
        match (&self.revision, &self.reads) {
            (Some(revision), _) => json!({"fence": {"kind": "whole_graph", "graph": self.graph,
                "session": self.session, "revision": revision}}),
            (None, reads) => json!({"fence": {"kind": "node_scoped", "graph": self.graph,
                "session": self.session, "reads": reads}}),
        }
    }

    /// Refuses a fence read from another mount, owner or graph than the
    /// command addresses (`docs/cardo-lattice-v1.md` §5.4). `owner` is the owner the command resolved,
    /// `None` when it names none and the kernel picks no default.
    pub fn check(&self, mount: &str, owner: Option<&str>, graph: &str) -> Result<(), Failure> {
        let mismatch = |what: &str, token: &str, command: &str| {
            let message = format!(
                "the fence was read from {what} {token:?} and this command addresses {what} {command:?}"
            );
            Err(Failure::refused(json!({
                "code": "fence_mismatch",
                "message": message,
                "details": {"fence": {"mount": self.mount, "owner": self.owner, "graph": self.graph},
                    "violations": [{"path": "--fence", "rule": "fence_mismatch", "message": message,
                        "fix": format!("read {what} {command} again and pass that read's fence")}]},
            })))
        };
        if self.mount != mount {
            return mismatch("mount", &self.mount, mount);
        }
        if let (Some(token), Some(command)) = (&self.owner, owner)
            && token != command
        {
            return mismatch("owner", token, command);
        }
        if self.graph != graph {
            return mismatch("graph", &self.graph, graph);
        }
        Ok(())
    }
}
