//! One command against one mount: find its live record, check the
//! protocol, connect, and resolve the owner and graph the command
//! addresses (`docs/cardo-lattice-v1.md` §5.1, §5.4).

use crate::address::Address;
use crate::failure::{Failure as Fail, refusal};
use crate::registry::{self, Entry};
use crate::wire::{self, Conn, Lost, Reply};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

/// An open connection to one kernel, for several requests.
pub struct Session {
    /// The root whose registry named the kernel.
    pub root: PathBuf,
    /// The address it was opened with.
    pub addr: Address,
    /// The kernel's registry record.
    pub entry: Entry,
    /// The connection.
    pub conn: Conn,
    owner: Option<Option<String>>,
}

impl Session {
    /// The live kernel for `addr`, protocol-checked and connected. A mount
    /// with no live record exits 75.
    pub fn open(root: &Path, addr: &Address) -> Result<Session, Fail> {
        let entry = registry::read(root, &addr.mount);
        let entry = match entry {
            Some(entry) if entry.live => entry,
            other => return Err(registry::not_live(&addr.mount, other.as_ref())),
        };
        entry.check_protocol()?;
        let conn = Conn::open(&entry.socket).map_err(|error| {
            Fail::transport(
                refusal(
                    "mount_unreachable",
                    "mount",
                    &format!(
                        "{} holds its lock but its socket {} refused: {error}",
                        addr.mount,
                        entry.socket.display()
                    ),
                    &format!("`cardo {} status`, then restart it", addr.mount),
                ),
                Some(json!({"mount": addr.mount, "live": false, "socket": entry.socket})),
            )
        })?;
        Ok(Session {
            root: root.to_path_buf(),
            addr: addr.clone(),
            entry,
            conn,
            owner: None,
        })
    }

    /// The owner this command addresses: the one it names, else the
    /// kernel's default, else its only owner. `None` when the kernel has
    /// several and no default: requests then go without an owner, and the
    /// kernel refuses them `owner_required` with its fix line.
    pub fn owner(&mut self) -> Result<Option<String>, Fail> {
        if let Some(owner) = &self.owner {
            return Ok(owner.clone());
        }
        let owner = match &self.addr.owner {
            Some(owner) => Some(owner.clone()),
            None => {
                let listed = self.read("owner.list", json!({}), None)?.result;
                let owners: Vec<&str> = listed["owners"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|o| o["name"].as_str())
                    .collect();
                match listed["default"].as_str() {
                    Some(default) => Some(default.to_string()),
                    None if owners.len() == 1 => Some(owners[0].to_string()),
                    None => None,
                }
            }
        };
        self.owner = Some(owner.clone());
        Ok(owner)
    }

    /// The graph the command addresses: `/<graph>` when given, else the
    /// one graph its owner has open. Several, or none, refuse
    /// `graph_required` with the graphs to choose from.
    pub fn graph(&mut self) -> Result<String, Fail> {
        if let Some(graph) = &self.addr.graph {
            return Ok(graph.clone());
        }
        let owner = self.owner()?;
        let resync = self.resync(owner.as_deref())?;
        let graphs: Vec<String> = resync["graphs"]
            .as_object()
            .map(|graphs| graphs.keys().cloned().collect())
            .unwrap_or_default();
        match graphs.as_slice() {
            [one] => Ok(one.clone()),
            _ => {
                let at = self.at(owner.as_deref());
                let message = if graphs.is_empty() {
                    format!("{at} has no graph open")
                } else {
                    format!("{at} serves {} graphs: {}", graphs.len(), graphs.join(", "))
                };
                let fix = match graphs.first() {
                    Some(first) => format!("address one graph: {at}/{first}"),
                    None => format!(
                        "open one with `cardo {at} op graph.open '{{\"graph\": \"NAME\", \"durability\": {{\"mode\": \"none\"}}}}'`"
                    ),
                };
                Err(Fail::refused(
                    json!({"code": "graph_required", "message": message,
                    "details": {"graphs": graphs, "violations": [{"path": "graph",
                        "rule": "graph_required", "message": message, "fix": fix}]}}),
                ))
            }
        }
    }

    /// `mount@owner` for messages, or the mount alone.
    pub fn at(&self, owner: Option<&str>) -> String {
        match owner {
            Some(owner) => format!("{}@{owner}", self.addr.mount),
            None => self.addr.mount.clone(),
        }
    }

    /// Whether the kernel takes the fence beside `args` rather than in them
    /// (protocol 3.2).
    pub fn envelope_fence(&self) -> bool {
        self.entry.protocol.is_some_and(|version| version >= (3, 2))
    }

    /// The explicit-save lifecycle members are protocol 3.5's (wire v3
    /// §8.1): an older kernel is told so, never sent a weaker request.
    pub(crate) fn check_lifecycle(
        &self,
        name: &str,
        args: &Map<String, Value>,
        fenced: bool,
    ) -> Result<(), Fail> {
        if name == "graph.save"
            && fenced
            && !self.entry.protocol.is_some_and(|version| version >= (3, 6))
        {
            return Err(Fail::refused(refusal(
                "protocol_mismatch",
                "protocol",
                "the kernel is older than 3.6",
                "update it to save with an observed whole-graph fence",
            )));
        }
        let members: &[&str] = match name {
            "graph.open" => &["replace", "discard"],
            "graph.close" => &["expected", "discard"],
            "graph.save" => &["copy"],
            _ => &[],
        };
        if self.entry.protocol.is_some_and(|version| version < (3, 5))
            && members.iter().any(|member| args.contains_key(*member))
        {
            return Err(Fail::refused(refusal(
                "protocol_mismatch",
                "protocol",
                "the kernel is older than 3.5",
                "update it to use a guarded close, a replacement or a copy",
            )));
        }
        Ok(())
    }

    pub(crate) fn target_input(declaration: &Value) -> bool {
        declaration["provider"] != "cardo" && declaration["input"]["fields"].get("target").is_some()
    }

    /// Refuses an operation with its own `target` input on a kernel older than
    /// protocol 3.2, which would read that input as the fence.
    pub fn check_target_input(&self, declaration: &Value) -> Result<(), Fail> {
        if !self.envelope_fence() && Self::target_input(declaration) {
            return Err(Fail::refused(refusal(
                "protocol_mismatch",
                "protocol",
                "the kernel is older than 3.2",
                "update it to call a kernel operation with a target input",
            )));
        }
        Ok(())
    }

    /// A request that changes nothing: a lost reply is a refusal to
    /// repeat, exit 1.
    pub fn read(&mut self, op: &str, args: Value, owner: Option<&str>) -> Result<Reply, Fail> {
        self.call_target(op, args, owner, false, None)
    }

    /// `resync` for a caller that reads no nodes: a kernel older than
    /// protocol 3.14 sends them anyway.
    pub fn resync(&mut self, owner: Option<&str>) -> Result<Value, Fail> {
        let args = self.entry.resync_args();
        Ok(self.read("resync", args, owner)?.result)
    }

    /// A request that may change something: a lost reply is exit 7.
    pub fn write(&mut self, op: &str, args: Value, owner: Option<&str>) -> Result<Reply, Fail> {
        self.call_target(op, args, owner, true, None)
    }

    /// One request, with `target` as its fence. `writes` decides what a lost
    /// reply means.
    pub fn call_target(
        &mut self,
        op: &str,
        args: Value,
        owner: Option<&str>,
        writes: bool,
        target: Option<Value>,
    ) -> Result<Reply, Fail> {
        match self.conn.call_target(op, args, owner, target) {
            Ok(reply) => wire::split(reply).map_err(|error| Fail::refused(self.addressed(error))),
            Err(lost) => Err(self.lost(op, writes, lost)),
        }
    }

    /// What a request whose reply never came means: unsent is a refusal to
    /// repeat; a write's lost reply is outcome unknown (exit 7); a read
    /// that ran past its wait is a time bound (exit 3).
    pub fn lost(&self, op: &str, writes: bool, lost: Lost) -> Fail {
        match lost {
            Lost::NotSent(error) => Fail::transport(
                refusal(
                    "connection_lost",
                    "",
                    &format!("{op} was not sent to {}: {error}", self.addr.mount),
                    "run the command again",
                ),
                None,
            ),
            Lost::Unanswered(error) if writes => Fail::unknown(refusal(
                "outcome_unknown",
                "",
                &format!(
                    "{op} was sent to {} and its reply was lost: {error}",
                    self.addr.mount
                ),
                "read back what it would have changed before you send it again",
            )),
            Lost::Unanswered(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                Fail::Timeout(json!({"op": op, "mount": self.addr.mount,
                    "waited_s": self.conn.wait().as_secs_f64(), "reason": error.to_string()}))
            }
            Lost::Unanswered(error) => Fail::transport(
                refusal(
                    "connection_lost",
                    "",
                    &format!("{op}'s reply from {} was lost: {error}", self.addr.mount),
                    "run the command again",
                ),
                None,
            ),
        }
    }

    /// An owner refusal's fix names the CLI address to use, not the wire's
    /// request member: `cardo <mount>@<owner> …`.
    fn addressed(&self, mut error: Value) -> Value {
        if !matches!(
            error["code"].as_str(),
            Some("owner_required" | "owner_unknown")
        ) {
            return error;
        }
        let owners: Vec<String> = error["details"]["owners"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|o| o.as_str().map(|o| format!("{}@{o}", self.addr.mount)))
            .collect();
        if owners.is_empty() {
            return error;
        }
        let fix = format!("address one owner: {}", owners.join(" or "));
        if let Some(violations) = error["details"]["violations"].as_array_mut() {
            for violation in violations {
                violation["fix"] = json!(fix);
            }
        }
        error
    }
}
