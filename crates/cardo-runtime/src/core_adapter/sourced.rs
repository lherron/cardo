//! Workers from a run-time source (`CoreAdapter::worker_source`): the
//! handler process of a module loaded into a running kernel
//! (`docs/cardo-lattice-v1.md` §3.3, §3.8; cardo-app's `dir` module).
//!
//! A provider whose worker comes from the source is served differently from
//! a configured worker in four ways:
//!
//! - **Its calls hold no write lane.** The handler is given a snapshot of
//!   the graph and runs off the owner while other writes to that graph go
//!   on. A read handler (`effect: read`), an unfenced one (`fences:
//!   none`) and a write that proposes no edits answer their value and
//!   stage nothing.
//! - **A caller's whole-graph fence holds until the commit.** The edits are
//!   staged under it, so any commit made while the handler ran refuses
//!   `stale_revision` (wire v3 §5).
//! - **Without one, its reads are its premise.** A write handler's reply
//!   names the nodes it read (`reads`, node and absent predicates); with the
//!   caller's node-scoped reads, when the caller sent one, they are the
//!   node-scoped fence its edits are staged under. Asked by `record_scans`,
//!   it also names the types it queried (`scans`), and the kernel keeps the
//!   snapshot it was given. A node it read that another client changed
//!   meanwhile, or any node of a scanned type created, removed or changed
//!   between the snapshot and the stage, refuses `stale_read`; a change to
//!   any other node rebases (wire v3 §5, lattice §3.3).
//! - **Its edits use one vocabulary.** Core edits use `stage_core`;
//!   product edits pass as one ordered list to the product's decoder and
//!   use ordinary staging. Both paths use the same premise and checks.
//!
//! The commit enters the graph's lane: a proposal that arrives while
//! another command holds it parks and commits when the lane is handed on.

use super::node_verbs;
use super::{CoreAdapter, LaneWork, Pending, WorkerCall, failure, input_refused, refused, rooted};
use crate::service::*;
use cardo_core::graph::{Origin, Rules};
use cardo_core::graph_data::{GraphData, Node};
use cardo_core::{
    Fence, NodeScopedFence, ReadPredicate, Refusal, Schema, Target, WholeGraphFence,
    decode_core_edit,
};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Answers the worker for a provider at `registry.enable` or
/// `registry.reload`, or `None` when the source has none for it.
pub type WorkerSource = Arc<dyn Fn(&str) -> Option<Box<dyn WorkerCall>> + Send + Sync>;

/// A sourced call waiting for its handler.
pub(super) struct Sourced {
    pub(super) command_id: CommandId,
    /// `None` for an unfenced operation.
    graph: Option<OnGraph>,
    operation: String,
    generation: u64,
    output: Schema,
    write: bool,
    cause: Option<Value>,
}

struct OnGraph {
    id: String,
    /// The whole-graph fence of the snapshot the handler read: a read
    /// handler's read fence.
    fence: WholeGraphFence,
    /// The caller fenced the whole graph, so a write commits under `fence`
    /// (wire v3 §5).
    whole_graph: bool,
    /// The caller's node-scoped reads, part of the proposal's premise.
    reads: Vec<ReadPredicate>,
    write: bool,
    /// The graph the handler was given, kept for a write so the types it
    /// scanned can be compared with the live graph at staging. Its maps are
    /// persistent: keeping it shares structure and copies nothing.
    snapshot: Option<GraphData>,
}

/// A write handler's proposal waiting for its graph's lane.
pub(super) struct Proposal {
    graph_id: String,
    target: Target,
    edits: Value,
    operation: String,
    cause: Option<Value>,
    value: Value,
    /// The registry generation the handler ran under: a proposal that
    /// waited for the lane across a reload commits nothing (lattice §3.6).
    generation: u64,
    /// The types the handler scanned and the snapshot it scanned them in.
    scanned: Option<(Scans, GraphData)>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    value: Value,
    #[serde(default)]
    edits: Option<Value>,
    #[serde(default)]
    reads: Vec<ReadPredicate>,
    /// Present only when the kernel asked for it (`record_scans`); absent
    /// from an older worker, which keeps point-read semantics. A present
    /// member must be a well-formed scan: `null` refuses.
    #[serde(default, deserialize_with = "present_scans")]
    scans: Option<Scans>,
}

/// The collections a write handler read: every type when `all`, else
/// `types`. Internal to the handler reply, never a wire read predicate.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Scans {
    all: bool,
    types: BTreeSet<String>,
}

fn present_scans<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Scans>, D::Error> {
    // An object only: a derived struct would also take a positional array.
    let value = Value::deserialize(d)?;
    if !value.is_object() {
        return Err(serde::de::Error::custom("scans is an object"));
    }
    let scans = Scans::deserialize(value).map_err(serde::de::Error::custom)?;
    if !scans.all && scans.types.is_empty() {
        return Err(serde::de::Error::custom("scans names no type"));
    }
    Ok(Some(scans))
}

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// Whether `operation` is a declared operation of a sourced provider.
    pub(super) fn sourced_operation(&self, operation: &str) -> bool {
        self.call_workers.contains_key(operation)
            || self
                .registry
                .snapshot()
                .operations()
                .get(operation)
                .is_some_and(|entry| self.sourced.contains(&entry.provider))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn dispatch_sourced(
        &mut self,
        command_id: CommandId,
        operation: &str,
        protocol3: bool,
        fence: Option<&TargetFence>,
        mut arguments: Value,
        cause: Option<Value>,
        caller: Option<Value>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let context = self.context();
        let entry = context
            .registry()
            .require_operation(operation)
            .map_err(refused)?;
        let provider = entry.provider.clone();
        let declaration = entry.declaration.clone();
        let write = declaration.effect.is_write();
        let target_input = protocol3
            && provider != "cardo"
            && matches!(&declaration.input, cardo_core::Schema::Object(schema) if schema.fields.contains_key("target"));
        let unfenced = matches!(declaration.fences, cardo_core::OperationFences::None);
        let graph = if unfenced {
            if fence.is_some() {
                return Err(failure(
                    "invalid_target",
                    &format!("{operation} is unfenced and takes no fence"),
                ));
            }
            None
        } else {
            let (id, target) = if fence.is_some()
                || write
                || (!target_input && arguments.get("target").is_some())
            {
                if target_input && fence.is_none() {
                    return Err(failure(
                        "target_required",
                        "put the fence in the request’s top-level target; args.target is operation input",
                    ));
                }
                Self::target(fence, &mut arguments)?
            } else {
                // A read names its graph and needs no fence.
                let id = arguments
                    .as_object_mut()
                    .and_then(|map| map.remove("document_id"))
                    .and_then(|id| id.as_str().map(str::to_owned))
                    .ok_or_else(|| failure("document_id_required", operation))?;
                (id, Target::Current)
            };
            self.check_target(&id, &target)?;
            if write {
                self.writable(&id)?;
            }
            let reads = match &target {
                Target::Fence(Fence::NodeScoped(fence)) => fence.reads.clone(),
                _ => Vec::new(),
            };
            let doc = self.graph(&id)?;
            let fence = doc.fence();
            let snapshot = write.then(|| doc.graph_data().clone());
            Some(OnGraph {
                id,
                fence,
                whole_graph: matches!(target, Target::Fence(Fence::WholeGraph(_))),
                reads,
                write,
                snapshot,
            })
        };
        declaration
            .input
            .check(&arguments, "input")
            .map_err(|v| input_refused(&v, "input."))?;
        let mut input = match &graph {
            None => json!({"arguments": arguments}),
            Some(on) => {
                let doc = self.graph(&on.id)?;
                json!({"arguments": arguments, "snapshot": {
                    "fence": doc.fence(),
                    "generation": context.generation(),
                    "nodes": doc.graph_data().nodes().values().map(AsRef::as_ref).collect::<Vec<_>>(),
                    "history": HistoryReadback::of(doc),
                }})
            }
        };
        input["caller"] = json!(caller);
        input["owner"] = json!(self.owner_name);
        if graph.as_ref().is_some_and(|on| on.write) {
            // Ask for the types the handler scans. A worker that predates
            // this ignores the key and answers point reads alone.
            input["record_scans"] = json!(true);
        }
        let mut report = self.worker_request(
            command_id,
            &provider,
            operation,
            input,
            Pending::Sourced(Sourced {
                command_id,
                graph,
                operation: operation.into(),
                generation: context.generation(),
                output: declaration.output.clone(),
                write,
                cause,
            }),
        )?;
        if let AdapterDisposition::Pending(work) = &mut report.disposition {
            work.input["caller"] = json!(caller);
        }
        Ok(report)
    }

    /// A sourced handler answered.
    pub(super) fn complete_sourced(
        &mut self,
        command_id: CommandId,
        sourced: Sourced,
        reply: Result<Value, DispatchFailure>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let reply = reply.map_err(|f| super::handler_failure(f, sourced.write))?;
        let reply: Reply = serde_json::from_value(reply)
            .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
        sourced
            .output
            .check(&reply.value, "output")
            .map_err(|v| super::invalid_handler_output(v, sourced.write))?;
        if reply.scans.is_some() && !sourced.graph.as_ref().is_some_and(|on| on.write) {
            return Err(failure(
                "worker_result_invalid",
                "scans answers a write on a graph, and only when asked",
            ));
        }
        let on = match sourced.graph {
            None => return Ok(answered(reply.value, None)),
            Some(on) if !on.write => return Ok(answered(reply.value, Some(on.fence))),
            Some(on) => on,
        };
        // A write that proposes nothing commits nothing.
        if reply
            .edits
            .as_ref()
            .is_none_or(|e| e.as_array().is_some_and(Vec::is_empty))
        {
            return Ok(answered(reply.value, Some(on.fence)));
        }
        // A call that finished across a reload commits nothing it proposed:
        // only an unfenced or read call returns its result across one
        // (lattice §3.6, calls in flight finish).
        if sourced.generation != self.registry.generation() {
            return Err(failure(
                "registry_generation_moved",
                "provider generation changed during operation",
            ));
        }
        // An unmoved graph proves everything the handler read and scanned.
        let (fence, scanned) = if on.whole_graph {
            (Fence::WholeGraph(on.fence), None)
        } else {
            let mut reads = on.reads;
            for read in reply.reads {
                if !reads.contains(&read) {
                    reads.push(read);
                }
            }
            let fence = NodeScopedFence {
                graph_id: on.id.clone(),
                session: on.fence.session,
                reads,
            };
            (Fence::NodeScoped(fence), reply.scans.zip(on.snapshot))
        };
        let proposal = Proposal {
            target: Target::Fence(fence),
            graph_id: on.id,
            edits: reply.edits.unwrap_or_else(|| json!([])),
            operation: sourced.operation,
            cause: sourced.cause,
            value: reply.value,
            generation: sourced.generation,
            scanned,
        };
        if self.lanes.blocks(&proposal.graph_id, command_id) {
            let graph_id = proposal.graph_id.clone();
            let work = self
                .lanes
                .park(&graph_id, command_id, LaneWork::Proposal(proposal));
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Pending(work),
                changes: vec![],
                shutdown_persistence: None,
            });
        }
        self.lanes.hold(&proposal.graph_id, command_id);
        self.commit_proposal(command_id, proposal)
    }

    /// Stages and commits a proposal while holding its graph's lane, and
    /// releases the lane unless an extension check keeps it.
    pub(super) fn commit_proposal(
        &mut self,
        command_id: CommandId,
        proposal: Proposal,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let graph_id = proposal.graph_id.clone();
        let result = self.stage_proposal(command_id, proposal);
        let parked = matches!(
            result,
            Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Pending(_),
                ..
            })
        );
        if !parked && self.lanes.holder(&graph_id) == Some(command_id) {
            self.release_lane(&graph_id);
        }
        result
    }

    /// Keep a proposal whole: a product's decoder may return one batch for
    /// several wire edits. Core decoding still uses the current candidate.
    pub(super) fn decode_proposal(
        &self,
        wire: Value,
        data: &cardo_core::graph_data::GraphData,
        context: &cardo_core::Context,
    ) -> Result<ProposalEdits<D::Edit>, DispatchFailure> {
        let items = wire
            .as_array()
            .ok_or_else(|| failure("worker_result_invalid", "edits must be an array"))?;
        let mut core = false;
        let mut app = false;
        for (index, item) in items.iter().enumerate() {
            if !item.is_object() {
                return Err(failure(
                    "worker_result_invalid",
                    &format!("edits[{index}] must be an object"),
                ));
            }
            match item.get("kind").and_then(Value::as_str).unwrap_or_default() {
                "set" | "patch" | "link" | "unlink" | "remove" | "upsert" | "remove_by_key" => {
                    core = true
                }
                _ => app = true,
            }
        }
        if core && app {
            return Err(rooted(
                failure(
                    "edit_rejected",
                    "a proposal holds core edits or the kernel's own edits, not both",
                ),
                &wire,
            ));
        }
        if app && self.sourced_app_edits {
            (self.decode_edits)(wire.clone())
                .map(ProposalEdits::App)
                .map_err(|error| rooted(refused(error), &wire))
        } else {
            decode_edits(wire, data, context).map(ProposalEdits::Core)
        }
    }

    fn stage_proposal(
        &mut self,
        command_id: CommandId,
        proposal: Proposal,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let Proposal {
            graph_id,
            target,
            edits: wire,
            operation,
            cause,
            value,
            generation,
            scanned,
        } = proposal;
        // A proposal that waited for the lane may have crossed a reload.
        if generation != self.registry.generation() {
            return Err(failure(
                "registry_generation_moved",
                "provider generation changed during operation",
            ));
        }
        self.check_target(&graph_id, &target)?;
        let context = self.context();
        let doc = self.graph(&graph_id)?;
        if let Some((scans, snapshot)) = &scanned {
            check_scans(scans, snapshot, doc.graph_data()).map_err(refused)?;
        }
        let edits = self.decode_proposal(wire, doc.graph_data(), &context)?;
        let origin = Origin::new(&operation, "runtime").with_cause(cause);
        let stage = crate::guard::guarded(&operation, || match edits {
            ProposalEdits::Core(edits) => doc.stage_core(&target, edits, origin, &context),
            ProposalEdits::App(edits) => doc.stage(&target, edits, origin, &context),
        })
        .map_err(|panic| panic.refusal(&operation, crate::guard::graph_call_effect()))?
        .map_err(refused)?;
        self.commit_stage(command_id, &graph_id, stage, Some(value))
    }
}

/// Endpoint comparison of a handler's scanned types: refuses `stale_read`
/// when a node of a scanned type was created, removed, replaced, retyped or
/// changed between the snapshot and now, inside its filter or not
/// (semantics §4.1 `all(T)`, applied conservatively). No history: a node
/// created and removed again in between is no change.
fn check_scans(scans: &Scans, then: &GraphData, now: &GraphData) -> Result<(), Refusal> {
    let (then, now) = (then.nodes(), now.nodes());
    if then.ptr_eq(now) {
        return Ok(());
    }
    let scanned = |node: &Node| scans.all || scans.types.contains(&node.type_name);
    let stale = |node: &Node, what: &str| {
        Err(Refusal::Guard {
            rule: "stale_read",
            message: if scans.all {
                format!(
                    "the handler queried every type, and node {:?} ({}) {what} since its snapshot",
                    node.id, node.type_name
                )
            } else {
                format!(
                    "the handler queried type {:?}, and node {:?} {what} since its snapshot",
                    node.type_name, node.id
                )
            },
        })
    };
    let mut old = then.iter().filter(|(_, n)| scanned(n)).peekable();
    let mut new = now.iter().filter(|(_, n)| scanned(n)).peekable();
    loop {
        match (old.peek(), new.peek()) {
            (None, None) => return Ok(()),
            (Some((_, o)), None) => return stale(o, "was removed"),
            (None, Some((_, n))) => return stale(n, "was created"),
            (Some((oid, o)), Some((nid, n))) => match oid.cmp(nid) {
                std::cmp::Ordering::Less => return stale(o, "was removed"),
                std::cmp::Ordering::Greater => return stale(n, "was created"),
                std::cmp::Ordering::Equal => {
                    if !Arc::ptr_eq(o, n)
                        && (o.updated_revision != n.updated_revision || o.type_name != n.type_name)
                    {
                        return stale(n, "changed");
                    }
                    old.next();
                    new.next();
                }
            },
        }
    }
}

pub(super) enum ProposalEdits<E> {
    Core(Vec<cardo_core::CoreEdit>),
    App(Vec<E>),
}

/// A sourced call's answer with nothing staged. `fence` is the snapshot's
/// whole-graph fence, returned beside the result on protocol 3; an unfenced call has
/// none.
fn answered(value: Value, fence: Option<WholeGraphFence>) -> AdapterDispatchReport {
    let outcome = match fence {
        Some(fence) => CommandOutcome::Read { value, fence },
        None => CommandOutcome::Succeeded { value },
    };
    AdapterDispatchReport {
        disposition: AdapterDisposition::Complete(outcome),
        changes: vec![],
        shutdown_persistence: None,
    }
}

/// Decode a module's proposal against its current candidate.
pub(super) fn decode_edits(
    wire: Value,
    data: &cardo_core::graph_data::GraphData,
    context: &cardo_core::Context,
) -> Result<Vec<cardo_core::CoreEdit>, DispatchFailure> {
    let mut edits = Vec::new();
    let Value::Array(items) = wire.clone() else {
        return Err(failure("worker_result_invalid", "edits must be an array"));
    };
    for (index, item) in items.into_iter().enumerate() {
        let Value::Object(mut fields) = item else {
            return Err(failure(
                "worker_result_invalid",
                &format!("edits[{index}] must be an object"),
            ));
        };
        let kind = fields
            .remove("kind")
            .and_then(|kind| kind.as_str().map(str::to_owned))
            .unwrap_or_default();
        let body = Value::Object(fields);
        let decoded = match kind.as_str() {
            "set" | "patch" | "link" | "unlink" | "remove" => {
                node_verbs::verb_edits(&format!("node.{kind}"), body, data, context, false)
            }
            other => match decode_core_edit(other, body) {
                Some(decoded) => decoded.map(|edit| vec![edit]).map_err(refused),
                None => Err(failure(
                    "edit_rejected",
                    &format!(
                        "edits[{index}]: unknown edit kind {other:?}; a handler proposes set, \
                             patch, link, unlink, remove, upsert or remove_by_key"
                    ),
                )),
            },
        };
        edits.extend(decoded.map_err(|failure| rooted(failure, &wire))?);
    }
    Ok(edits)
}
