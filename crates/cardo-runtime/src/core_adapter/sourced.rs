//! Workers from a run-time source (`CoreAdapter::worker_source`): the
//! handler process of a directory loaded into a running app (design
//! `cardo-lattice-v1.md` §3.3, §3.8; cardo-app's `dir` module).
//!
//! A provider whose worker comes from the source is served differently from
//! a configured worker in three ways:
//!
//! - **Its calls hold no write lane.** The handler is given a snapshot of
//!   the graph and runs off the owner while other writes to that graph go
//!   on. A read handler (`effect: read`), an unfenced one (`fences:
//!   none`) and a write that proposes no edits answer their value and
//!   stage nothing.
//! - **Its reads are its premise.** A write handler's reply names the
//!   nodes it read (`reads`, node and absent predicates); with the
//!   caller's node-scoped reads, when the caller sent one, they are the
//!   node-scoped fence its edits are staged under. A node it read that
//!   another client changed meanwhile refuses `stale_read`; a change to
//!   any other node rebases (wire v3 §5). The caller's own fence is checked
//!   when the call is dispatched.
//! - **Its edits use one vocabulary.** Core edits use `stage_core`;
//!   app edits pass as one ordered list to the host decoder and use
//!   ordinary staging. Both paths use the same premise and checks.
//!
//! The commit enters the graph's lane: a proposal that arrives while
//! another command holds it parks and commits when the lane is handed on.

use super::node_verbs;
use super::{CoreAdapter, LaneWork, Pending, WorkerCall, failure, input_refused, refused, rooted};
use crate::service::*;
use cardo_core::graph::{Origin, Rules};
use cardo_core::{
    Fence, NodeScopedFence, ReadPredicate, Schema, Target, WholeGraphFence, decode_core_edit,
};
use serde::Deserialize;
use serde_json::{Value, json};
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
    session: String,
    /// The whole-graph fence of the snapshot the handler read: a read
    /// handler's read fence.
    fence: WholeGraphFence,
    /// The caller's node-scoped reads, part of the proposal's premise.
    reads: Vec<ReadPredicate>,
    write: bool,
}

/// A write handler's proposal waiting for its graph's lane.
pub(super) struct Proposal {
    graph_id: String,
    target: Target,
    edits: Value,
    operation: String,
    cause: Option<Value>,
    value: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    value: Value,
    #[serde(default)]
    edits: Option<Value>,
    #[serde(default)]
    reads: Vec<ReadPredicate>,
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
            let fence = self.graph(&id)?.fence();
            Some(OnGraph {
                id,
                session: fence.session.clone(),
                fence,
                reads,
                write,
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
        // (design `cardo-lattice-v1.md` §3.6, calls in flight finish).
        if sourced.generation != self.registry.generation() {
            return Err(failure(
                "registry_generation_moved",
                "provider generation changed during operation",
            ));
        }
        let mut reads = on.reads;
        for read in reply.reads {
            if !reads.contains(&read) {
                reads.push(read);
            }
        }
        let proposal = Proposal {
            target: Target::Fence(Fence::NodeScoped(NodeScopedFence {
                graph_id: on.id.clone(),
                session: on.session,
                reads,
            })),
            graph_id: on.id,
            edits: reply.edits.unwrap_or_else(|| json!([])),
            operation: sourced.operation,
            cause: sourced.cause,
            value: reply.value,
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

    /// Keep a proposal whole: an app decoder may return one batch for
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
        } = proposal;
        let context = self.context();
        let doc = self.graph(&graph_id)?;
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

/// Decode a directory proposal against its current candidate.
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
