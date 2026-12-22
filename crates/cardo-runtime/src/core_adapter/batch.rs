//! Queued batches: `graph.batch` (`docs/cardo-lattice-v1.md` §5.7, wire v3
//! §7.1). The owner calls it `document.batch`; protocol 3's wire names it.
//!
//! The calls apply in order to one candidate (`cardo_core::Batch`), each
//! reading the graph as the calls before it left it. A node verb's edits
//! and a Rust handler's run on the owner in the same dispatch; a worker's
//! call leaves the owner as pending work, holding the graph's write lane,
//! and the batch resumes when it answers. Schema and structure are checked
//! as each call's edits are applied; the rules validate once, on the final
//! candidate. It commits one revision, one receipt and one undo step, or
//! nothing: a refusal of any call refuses the batch with `details.call`.
//! One deadline covers the batch from its first call to its commit.

use super::*;
use crate::service::ConnectionContext;
use std::time::Instant;

/// The most calls one batch carries (`batch_too_large`).
pub const MAX_CALLS: usize = 1000;
/// The default deadline of one batch, in seconds (`batch_seconds_max`).
pub const DEFAULT_SECONDS: u64 = 30;
/// The owner's name for `graph.batch`.
pub const OPERATION: &str = "document.batch";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    op: String,
    #[serde(default = "empty")]
    args: Value,
}

fn empty() -> Value {
    json!({})
}

/// How a call runs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Runs {
    Verb,
    Bound,
    Worker,
    Sourced,
}

/// A batch between its calls: what has been applied, what is left.
pub(super) struct BatchRun<E> {
    graph_id: String,
    calls: Vec<(Call, Runs)>,
    next: usize,
    batch: cardo_core::Batch<E>,
    results: Vec<Value>,
    deadline: Instant,
    seconds: u64,
    caller: Option<Value>,
    dry_run: bool,
    connection: Option<ConnectionContext>,
    exact_calls: Vec<Value>,
    started: Instant,
    spent: Duration,
    cause: Option<Value>,
}

/// One successful preview, owned by the wire connection rather than the
/// graph's lane. No transaction or command remains live between requests.
struct Prefix<E> {
    base_fence: cardo_core::WholeGraphFence,
    graph_id: String,
    calls: Vec<Value>,
    batch: cardo_core::Batch<E>,
    results: Vec<Value>,
    spent: Duration,
    caller: Option<Value>,
    cause: Option<Value>,
}

/// A provisional prefix travels with checks, never in the connection's cache.
/// Dropping refused or cancelled work drops it too.
pub(super) struct Preview<E> {
    connection: ConnectionContext,
    prefix: Prefix<E>,
    started: Instant,
}

impl<E> BatchRun<E> {
    pub(super) fn graph_id(&self) -> &str {
        &self.graph_id
    }
}

/// `details.call` on a call's refusal; the refusal is otherwise the call's.
fn at(mut failure: DispatchFailure, index: usize, op: &str) -> DispatchFailure {
    if !failure.details.is_object() {
        failure.details = json!({});
    }
    failure.details["call"] = json!({"index": index, "op": op});
    failure
}

fn batch_refusal(code: &str, message: String, fix: &str, details: Value) -> DispatchFailure {
    let mut details = details;
    details["violations"] =
        json!([{"path": "calls", "rule": code, "message": message, "fix": fix}]);
    DispatchFailure {
        code: code.into(),
        message,
        details,
    }
}

fn unsupported(index: usize, op: &str, why: &str) -> DispatchFailure {
    let mut failure = batch_refusal(
        "batch_call_unsupported",
        format!("call {index}, {op}, cannot run in a batch: {why}"),
        &format!("send {op} on its own, outside the batch"),
        json!({}),
    );
    failure.details["violations"][0]["path"] = json!(format!("calls[{index}].op"));
    at(failure, index, op)
}

fn timeout(index: usize, op: &str, seconds: u64) -> DispatchFailure {
    let mut failure = batch_refusal(
        "batch_timeout",
        format!(
            "the batch passed its {seconds} s deadline while call {index}, {op}, ran; nothing was committed"
        ),
        "split the batch into smaller batches, or make the slow call faster",
        json!({"seconds": seconds}),
    );
    failure.details["violations"][0]["path"] = json!(format!("calls[{index}]"));
    at(failure, index, op)
}

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// Invalidate every connection's kept candidate for a changed graph.
    /// Weak references never keep a disconnected connection or its data alive.
    pub(super) fn invalidate_batch_prefixes(&mut self, graph: Option<&str>) {
        self.batch_connections.retain(|weak| {
            let Some(state) = weak.upgrade() else {
                return false;
            };
            let mut state = state.lock().expect("connection state");
            if state
                .as_ref()
                .and_then(|value| value.downcast_ref::<Prefix<D::Edit>>())
                .is_some_and(|prefix| graph.is_none_or(|id| prefix.graph_id == id))
            {
                *state = None;
            }
            true
        });
    }

    pub(super) fn invalidate_batch_changes(&mut self, changes: &[AdapterChange]) {
        for change in changes {
            if change.kind == ChangeKind::RegistryReloaded {
                self.invalidate_batch_prefixes(None);
            } else if matches!(
                change.kind,
                ChangeKind::Receipt
                    | ChangeKind::GraphClosed
                    | ChangeKind::GraphOpened
                    | ChangeKind::GraphReplaced
            ) && let Some(id) = change
                .graph_id
                .as_deref()
                .or_else(|| change.graph.as_ref().map(|graph| graph.graph_id.as_str()))
            {
                self.invalidate_batch_prefixes(Some(id));
            }
        }
    }

    /// Disable the optional prefix optimisation for a kernel under test.
    /// This is an in-process setting, never a wire or production config flag.
    pub fn with_batch_cache(mut self, enabled: bool) -> Self {
        self.batch_cache = enabled;
        self
    }

    /// The deadline of one batch, from its first call to its commit.
    pub fn with_batch_seconds(mut self, seconds: u64) -> Self {
        self.batch_seconds = seconds.max(1);
        self
    }

    pub(super) fn batch_seconds(&self) -> u64 {
        self.batch_seconds
    }

    /// `document.batch {document_id, calls}` under the command's fence.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn dispatch_batch(
        &mut self,
        command_id: CommandId,
        fence: Option<TargetFence>,
        mut arguments: Value,
        cause: Option<Value>,
        caller: Option<Value>,
        connection: Option<ConnectionContext>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        // Taking the slot at admission means a refusal retains nothing.
        // Only the final successful preview can publish a replacement.
        let cached = connection.as_ref().and_then(|connection| {
            connection
                .state
                .lock()
                .expect("connection state")
                .take()
                .and_then(|value| value.downcast::<Prefix<D::Edit>>().ok())
        });
        let cached = cached.filter(|_| self.batch_cache);
        let connection = connection.filter(|_| self.batch_cache);
        let (id, target) = Self::target(fence.as_ref(), &mut arguments)?;
        let dry_run = match arguments
            .as_object_mut()
            .and_then(|map| map.remove("dry_run"))
        {
            None => false,
            Some(Value::Bool(value)) => value,
            Some(_) => return Err(failure("invalid_input", "dry_run is a boolean")),
        };
        let calls = match arguments.as_object_mut().map(std::mem::take) {
            Some(mut map) => {
                let calls = map.remove("calls");
                if let Some(key) = map.keys().next() {
                    return Err(failure(
                        "invalid_input",
                        &format!("graph.batch takes graph, target and calls, not {key}"),
                    ));
                }
                calls
            }
            None => None,
        };
        let Some(Value::Array(calls)) = calls else {
            return Err(failure(
                "invalid_input",
                "graph.batch needs calls, an array of {op, args}",
            ));
        };
        if calls.len() > MAX_CALLS {
            return Err(batch_refusal(
                "batch_too_large",
                format!(
                    "the batch has {} calls; a batch has at most {MAX_CALLS}",
                    calls.len()
                ),
                &format!("split the calls into batches of at most {MAX_CALLS}"),
                json!({"calls": calls.len(), "max": MAX_CALLS}),
            ));
        }
        if calls.is_empty() {
            return Err(failure("invalid_input", "a batch has at least one call"));
        }
        self.check_target(&id, &target)?;
        self.writable(&id)?;
        let exact_calls = calls.clone();
        let mut parsed = Vec::with_capacity(calls.len());
        for (index, call) in calls.into_iter().enumerate() {
            let call: Call = serde_json::from_value(call).map_err(|error| {
                at(
                    failure("invalid_input", &format!("a call is {{op, args}}: {error}")),
                    index,
                    "",
                )
            })?;
            let runs = self.batch_call_runs(index, &call, &target)?;
            parsed.push((call, runs));
        }
        let context = self.context();
        let origin = Origin::new(OPERATION, "runtime").with_cause(cause.clone());
        let mut batch = self
            .graph(&id)?
            .begin_batch(&target, origin, &context)
            .map_err(refused)?;
        let base_fence = self.graph(&id)?.fence();
        let mut next = 0;
        let mut results = Vec::new();
        let mut spent = Duration::ZERO;
        if let Some(prefix) = cached.filter(|prefix| {
            prefix.graph_id == id
                && prefix.base_fence == base_fence
                && prefix.batch.target() == &target
                && prefix.batch.generation() == context.generation()
                && prefix.batch.candidate().base_revision() == batch.candidate().base_revision()
                && exact_calls.starts_with(&prefix.calls)
                && prefix.caller == caller
                && prefix.cause == cause
        }) {
            next = prefix.calls.len();
            results = prefix.results;
            batch = prefix.batch;
            spent = prefix.spent;
        }
        if !dry_run {
            // The commit can reserve ids and then refuse. Other previews
            // must be invalidated before even that unsuccessful attempt.
            self.invalidate_batch_prefixes(Some(&id));
            self.graphs
                .get_mut(&id)
                .expect("checked graph")
                .batch_publish_ids(&batch);
        }
        let seconds = self.batch_seconds;
        let started = Instant::now();
        let run = BatchRun {
            graph_id: id,
            calls: parsed,
            next,
            batch,
            results,
            deadline: started + Duration::from_secs(seconds).saturating_sub(spent),
            seconds,
            caller,
            dry_run,
            connection,
            exact_calls,
            started,
            spent,
            cause,
        };
        self.advance_batch(command_id, Box::new(run))
    }

    /// Whether and how call `index` may run in a batch on `target`. Only
    /// the generic node verbs and provider commands that write one graph
    /// under its fence; nothing that reads, holds, keys or ingests.
    fn batch_call_runs(
        &self,
        index: usize,
        call: &Call,
        target: &Target,
    ) -> Result<Runs, DispatchFailure> {
        let op = call.op.as_str();
        let Some(args) = call.args.as_object() else {
            return Err(at(
                failure("invalid_input", "a call's args are an object"),
                index,
                op,
            ));
        };
        // A call never carries a fence: the batch carries it (lattice §5.7). So a
        // non-base operation's declared `target` is its input on every route
        // into a batch, native, wire, cached or not (lattice §5.8).
        let registry = self.registry.snapshot();
        let target_input = registry.operations().get(op).is_some_and(|entry|
            entry.provider != "cardo" && matches!(&entry.declaration.input, cardo_core::Schema::Object(schema) if schema.fields.contains_key("target")));
        if let Some(key) = ["document_id", "target"]
            .into_iter()
            .find(|key| args.contains_key(*key) && (*key != "target" || !target_input))
        {
            let key = if key == "document_id" { "graph" } else { key };
            return Err(at(
                failure(
                    "invalid_input",
                    &format!(
                        "a call carries no {key}: the batch names its graph and carries its fence"
                    ),
                ),
                index,
                op,
            ));
        }
        if node_verbs::is_verb(op) {
            return Ok(Runs::Verb);
        }
        let registry = self.registry.snapshot();
        let entry = registry.operations().get(op);
        if entry.is_none_or(|entry| entry.provider == "cardo") && discovery::is_built_in(op) {
            return Err(unsupported(
                index,
                op,
                "only the node.* operations among the built-ins run in a batch",
            ));
        }
        let Some(entry) = entry else {
            return Err(at(
                registry
                    .require_operation(op)
                    .map(|_| ())
                    .map_err(refused)
                    .err()
                    .unwrap_or_else(|| failure("unknown_declaration", op)),
                index,
                op,
            ));
        };
        let declaration = &entry.declaration;
        let why = if entry.provider == "cardo" {
            Some("only the node.* operations among the built-ins run in a batch")
        } else if !declaration.kind.is_command() {
            Some("it is an ingest operation")
        } else if !declaration.effect.is_write() {
            Some("it only reads")
        } else if !declaration.fences.is_graph() {
            Some("it is unfenced (fences: none)")
        } else if declaration.idempotency.is_some() {
            Some("it declares idempotency, which keys one call")
        } else if declaration.holds {
            Some("it holds its answer")
        } else {
            None
        };
        if let Some(why) = why {
            return Err(unsupported(index, op, why));
        }
        if self.sourced_operation(op) {
            return Ok(Runs::Sourced);
        }
        match self.bindings.get(op) {
            Some(binding) if binding.provider == entry.provider => Ok(Runs::Bound),
            Some(_) => Err(at(failure("provider_mismatch", op), index, op)),
            None => {
                if matches!(target, Target::Fence(Fence::NodeScoped(_))) {
                    return Err(at(
                        failure(
                            "invalid_argument",
                            "a provider operation takes a whole_document fence",
                        ),
                        index,
                        op,
                    ));
                }
                Ok(Runs::Worker)
            }
        }
    }

    /// Run the calls from `run.next` until one leaves the owner or none is
    /// left, then stage and commit the batch.
    fn advance_batch(
        &mut self,
        command_id: CommandId,
        mut run: Box<BatchRun<D::Edit>>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        while run.next < run.calls.len() {
            let index = run.next;
            let op = run.calls[index].0.op.clone();
            let runs = run.calls[index].1;
            let args = std::mem::take(&mut run.calls[index].0.args);
            if matches!(runs, Runs::Worker | Runs::Sourced) {
                return self
                    .batch_worker(command_id, run, args)
                    .map_err(|f| at(f, index, &op));
            }
            let value = self
                .batch_call(&mut run, &op, runs, args)
                .map_err(|f| at(f, index, &op))?;
            run.results.push(value);
            run.next += 1;
            if Instant::now() >= run.deadline {
                return Err(timeout(index, &op, run.seconds));
            }
        }
        if Instant::now() >= run.deadline {
            let index = run.calls.len() - 1;
            return Err(timeout(index, &run.calls[index].0.op, run.seconds));
        }
        self.commit_batch(command_id, *run)
    }

    /// One call that runs on the owner: a node verb's edits, or a Rust
    /// handler's, applied to the candidate. Answers the call's result.
    fn batch_call(
        &mut self,
        run: &mut BatchRun<D::Edit>,
        op: &str,
        runs: Runs,
        arguments: Value,
    ) -> Result<Value, DispatchFailure> {
        let mut context = self.context();
        context.caller = run.caller.clone();
        let graph = self
            .graphs
            .get_mut(&run.graph_id)
            .ok_or_else(|| failure("document_not_open", &run.graph_id))?;
        let mut view = graph.batch_view(&run.batch, (self.rules)());
        if runs == Runs::Verb {
            let edits = node_verbs::edits(op, arguments, view.graph_data(), &context)?;
            crate::guard::guarded(op, || {
                graph.batch_apply_core(&mut run.batch, edits, &context)
            })
            .map_err(|panic| panic.refusal(op, crate::guard::graph_call_effect()))?
            .map_err(refused)?;
            return Ok(json!({}));
        }
        let entry = context.registry().require_operation(op).map_err(refused)?;
        entry
            .declaration
            .input
            .check(&arguments, "input")
            .map_err(|v| input_refused(&v, "input."))?;
        let binding = self.bindings.get(op).expect("checked binding");
        let wire_edits = arguments.get("edits").cloned().unwrap_or_default();
        // The handler reads the candidate as the earlier calls left it and
        // returns edits; a panic in it stages nothing (guard.rs).
        let outcome =
            crate::guard::guarded(op, || (binding.handler)(&mut view, &context, arguments));
        if run.dry_run {
            graph.batch_adopt_candidate_ids(&mut run.batch, &view);
        } else {
            graph.batch_adopt_ids(&mut run.batch, &view);
        }
        let write = entry.declaration.effect.is_write();
        let result = outcome
            .map_err(|panic| {
                handler_failure(panic.refusal(op, crate::guard::graph_call_effect()), write)
            })?
            .map_err(|error| rooted(refused(error), &wire_edits))?;
        entry
            .declaration
            .output
            .check(&result.value, "output")
            .map_err(|v| invalid_handler_output(v, write))?;
        if let Some(edits) = result.edits {
            crate::guard::guarded(op, || graph.batch_apply(&mut run.batch, edits, &context))
                .map_err(|panic| panic.refusal(op, crate::guard::graph_call_effect()))?
                .map_err(|error| rooted(refused(error), &wire_edits))?;
        }
        Ok(result.value)
    }

    /// A worker's call: it reads the candidate as a snapshot under the
    /// graph's whole fence, bounded by what is left of the deadline.
    fn batch_worker(
        &mut self,
        command_id: CommandId,
        run: Box<BatchRun<D::Edit>>,
        arguments: Value,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let index = run.next;
        let op = run.calls[index].0.op.clone();
        let context = self.context();
        let entry = context.registry().require_operation(&op).map_err(refused)?;
        entry
            .declaration
            .input
            .check(&arguments, "input")
            .map_err(|v| input_refused(&v, "input."))?;
        let provider = entry.provider.clone();
        let output = entry.declaration.output.clone();
        let graph = self.graph(&run.graph_id)?;
        let view = graph.batch_view(&run.batch, (self.rules)());
        let snapshot = Snapshot {
            fence: graph.fence(),
            generation: context.generation(),
            nodes: view
                .graph_data()
                .nodes()
                .values()
                .map(AsRef::as_ref)
                .collect(),
            // The committed graph the fence names, not the candidate prefix.
            history: HistoryReadback::of(graph),
        };
        let left = run.deadline.saturating_duration_since(Instant::now());
        let input =
            json!({"snapshot": snapshot, "arguments": arguments, "caller": run.caller.clone()});
        let caller = run.caller.clone();
        let mut report = self.worker_request(
            command_id,
            &provider,
            &op,
            input,
            Pending::Batch { run, output },
        )?;
        if let AdapterDisposition::Pending(work) = &mut report.disposition {
            work.input["caller"] = json!(caller);
            work.input["timeout_ms"] = json!(left.min(self.timeout).as_millis() as u64);
        }
        Ok(report)
    }

    /// A batch worker call answered: apply its proposal and go on.
    pub(super) fn complete_batch_worker(
        &mut self,
        completion: WorkCompletion,
        mut run: Box<BatchRun<D::Edit>>,
        output: cardo_core::Schema,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let index = run.next;
        let op = run.calls[index].0.op.clone();
        let write = self
            .context()
            .registry()
            .operations()
            .get(&op)
            .is_some_and(|e| e.declaration.effect.is_write());
        let applied = (|| {
            let reply = completion.result.map_err(|f| handler_failure(f, write))?;
            if run.batch.generation() != self.registry.generation() {
                return Err(failure(
                    "registry_generation_moved",
                    "provider generation changed during the batch",
                ));
            }
            if run.calls[index].1 == Runs::Sourced {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Proposal {
                    value: Value,
                    #[serde(default)]
                    edits: Option<Value>,
                    #[serde(default)]
                    reads: Vec<cardo_core::ReadPredicate>,
                }
                let proposed: Proposal = serde_json::from_value(reply)
                    .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
                output
                    .check(&proposed.value, "output")
                    .map_err(|v| invalid_handler_output(v, write))?;
                // The lane is held for the entire batch; this snapshot's
                // reads cannot race another commit. Decode core edits on
                // the candidate, including nodes earlier calls created.
                let _reads = proposed.reads;
                let context = self.context();
                let graph = self.graph(&run.graph_id)?;
                let wire = proposed.edits.unwrap_or_else(|| json!([]));
                let view = graph.batch_view(&run.batch, (self.rules)());
                let edits = self.decode_proposal(wire.clone(), view.graph_data(), &context)?;
                crate::guard::guarded(&op, || match edits {
                    sourced::ProposalEdits::Core(edits) => {
                        graph.batch_apply_core(&mut run.batch, edits, &context)
                    }
                    sourced::ProposalEdits::App(edits) => {
                        graph.batch_apply(&mut run.batch, edits, &context)
                    }
                })
                .map_err(|panic| panic.refusal(&op, crate::guard::graph_call_effect()))?
                .map_err(|error| rooted(refused(error), &wire))?;
                return Ok(proposed.value);
            }
            let proposed: ProposedBatch = serde_json::from_value(reply)
                .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
            output
                .check(&proposed.value, "output")
                .map_err(|v| invalid_handler_output(v, write))?;
            if proposed.generation != run.batch.generation() {
                return Err(failure(
                    "registry_generation_moved",
                    "worker proposal generation differs",
                ));
            }
            let graph = self.graph(&run.graph_id)?;
            if Target::Fence(proposed.fence) != Target::Fence(Fence::WholeGraph(graph.fence())) {
                return Err(failure("stale_target", "worker proposal fence differs"));
            }
            let wire_edits = proposed.edits.clone();
            let edits = (self.decode_edits)(proposed.edits)
                .map_err(|error| rooted(refused(error), &wire_edits))?;
            let context = self.context();
            crate::guard::guarded(&op, || graph.batch_apply(&mut run.batch, edits, &context))
                .map_err(|panic| panic.refusal(&op, crate::guard::graph_call_effect()))?
                .map_err(|error| rooted(refused(error), &wire_edits))?;
            Ok(proposed.value)
        })();
        let value = match applied {
            Ok(value) => value,
            Err(_) if Instant::now() >= run.deadline => {
                return Err(timeout(index, &op, run.seconds));
            }
            Err(failure) => return Err(at(failure, index, &op)),
        };
        run.results.push(value);
        run.next += 1;
        if Instant::now() >= run.deadline {
            return Err(timeout(index, &op, run.seconds));
        }
        self.advance_batch(completion.command_id, run)
    }

    /// The rules once on the final candidate, then one commit. A refusal
    /// here belongs to no one call, so it carries no `details.call`.
    fn commit_batch(
        &mut self,
        command_id: CommandId,
        run: BatchRun<D::Edit>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let BatchRun {
            graph_id,
            batch,
            results,
            dry_run,
            connection,
            exact_calls,
            started,
            spent,
            caller,
            cause,
            ..
        } = run;
        let preview = if let Some(connection) = connection.filter(|_| dry_run) {
            Some(Preview {
                connection,
                started,
                prefix: Prefix {
                    base_fence: self.graph(&graph_id)?.fence(),
                    graph_id: graph_id.clone(),
                    calls: exact_calls,
                    batch: batch.clone(),
                    results: results.clone(),
                    spent,
                    caller,
                    cause,
                },
            })
        } else {
            None
        };
        let context = self.context();
        let graph = self.graph(&graph_id)?;
        let stage = crate::guard::guarded(OPERATION, || graph.finish_batch(batch, &context))
            .map_err(|panic| panic.refusal(OPERATION, crate::guard::graph_call_effect()))?
            .map_err(refused)?;
        self.finish_stage(
            command_id,
            &graph_id,
            stage,
            Some(json!({"results": results})),
            dry_run,
            preview,
        )
    }

    /// Publish only after the stage and all its checks succeeded. Keep a Batch,
    /// not a checked Stage: resuming finishes a fresh stage and reruns checks.
    pub(super) fn keep_batch_preview(&mut self, preview: Option<Preview<D::Edit>>) {
        if let Some(Preview {
            connection,
            mut prefix,
            started,
        }) = preview
        {
            prefix.spent += started.elapsed();
            self.batch_connections
                .retain(|weak| weak.strong_count() > 0);
            let weak = Arc::downgrade(&connection.state);
            if !self.batch_connections.iter().any(|old| old.ptr_eq(&weak)) {
                self.batch_connections.push(weak);
            }
            *connection.state.lock().expect("connection state") = Some(Box::new(prefix));
        }
    }
}
