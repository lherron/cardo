//! Ingest runs on the core adapter (ingest spec §3, §4, §7): the provider
//! call leaves the owner outside the write lane, and only its commit enters
//! the lane, fenced on the binding's cursor node.

use super::{CoreAdapter, LaneWork, SourceBinding, failure, input_refused, refused};
use crate::ingest::{
    BindingKey, DEFAULT_INTERVAL_MS, INGEST_LIMIT, IngestWaker, MIN_INTERVAL_MS, Settled, cursor_id,
};
use crate::service::{AdapterChange, ChangeKind, DispatchFailure, fatal_on_panic};
use cardo_core::document::{CoreEdit, Domain, Origin};
use cardo_core::schema::{JsonSchema, ObjectSchema, StringSchema};
use cardo_core::{
    Fence, INGEST_CURSOR_TYPE, NodeScopedFence, NodeTypeDeclaration, OperationKind,
    ProviderDeclarations, ReadPredicate, Schema, Target,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// A provider call's answer, carried back to the owner with everything the
/// commit checks it against.
pub(super) struct RunResult {
    key: BindingKey,
    epoch: u64,
    generation: u64,
    session: String,
    operation: String,
    config: Value,
    writes: Vec<String>,
    /// The cursor node's value and `updated_revision` when the run read it.
    read: Option<(Value, u64)>,
    reply: Result<Value, DispatchFailure>,
}

/// The runtime's own `cardo.ingest_cursor` type, composed into the base
/// registry at generation 0 so no client sees a generation move.
pub(super) fn cursor_declarations() -> ProviderDeclarations {
    let string = || Schema::String(StringSchema::default());
    let mut provider = ProviderDeclarations::new("cardo", "1");
    provider.node_types.push(NodeTypeDeclaration {
        description: "an ingest binding's cursor, written by the runtime".into(),
        hints: Default::default(),
        edits: Default::default(),
        attachable: None,
        name: INGEST_CURSOR_TYPE.into(),
        schema_version: 1,
        family: None,
        payload: Schema::Object(ObjectSchema {
            fields: BTreeMap::from([
                ("binding".into(), string()),
                ("operation".into(), string()),
                ("cursor".into(), Schema::Json(JsonSchema {})),
                ("config".into(), Schema::Json(JsonSchema {})),
            ]),
            required: vec![
                "binding".into(),
                "operation".into(),
                "cursor".into(),
                "config".into(),
            ],
            nullable: vec!["config".into()],
        }),
        capabilities: vec![],
        ports: BTreeMap::new(),
        parents: BTreeMap::new(),
        root: true,
        validate: false,
        natural_key: Vec::new(),
        observation: false,
    });
    provider
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Attach {
    document_id: String,
    binding: String,
    operation: String,
    config: Value,
    #[serde(default)]
    interval_ms: Option<u64>,
    #[serde(default)]
    source: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Named {
    document_id: String,
    binding: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Status {
    #[serde(default)]
    document_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    cursor: Value,
    edits: Vec<Value>,
    more: bool,
    /// Why, as the provider says (wire v2 §12): carried on the receipt and
    /// on ingest.settled.
    #[serde(default)]
    cause: Option<Value>,
}

fn invalid(error: serde_json::Error) -> DispatchFailure {
    failure("invalid_input", &error.to_string())
}

impl<D: Domain + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// The seam a source supervisor or any other waker uses (ingest §4).
    pub fn ingest_waker(&self) -> IngestWaker {
        self.ingest.waker()
    }

    pub(super) fn dispatch_ingest(
        &mut self,
        operation: &str,
        arguments: Value,
        changes: &mut Vec<AdapterChange>,
    ) -> Result<Value, DispatchFailure> {
        self.poll_source_updates(changes);
        match operation {
            "ingest.attach" => {
                let args: Attach = serde_json::from_value(arguments).map_err(invalid)?;
                self.attach(args, changes)
            }
            "ingest.detach" => {
                let Named {
                    document_id,
                    binding,
                } = serde_json::from_value(arguments).map_err(invalid)?;
                let key = (document_id, binding);
                if !self.ingest.detach(&key) {
                    return Err(failure("binding_unknown", &key.1));
                }
                self.sources.remove(&key);
                Ok(json!({"document_id": key.0, "binding": key.1, "detached": true}))
            }
            "ingest.wake" => {
                let Named {
                    document_id,
                    binding,
                } = serde_json::from_value(arguments).map_err(invalid)?;
                let key = (document_id, binding);
                if self.ingest.get(&key).is_none() {
                    return Err(failure("binding_unknown", &key.1));
                }
                self.wake_binding(&key, changes);
                let status = self.binding_status(&key).unwrap_or(Value::Null);
                Ok(json!({"document_id": key.0, "binding": key.1, "state": status["state"]}))
            }
            _ => {
                let Status { document_id } = serde_json::from_value(arguments).map_err(invalid)?;
                if let Some(id) = &document_id {
                    self.document(id)?;
                }
                let keys: Vec<BindingKey> = self
                    .ingest
                    .keys()
                    .filter(|(document, _)| document_id.as_ref().is_none_or(|id| id == document))
                    .cloned()
                    .collect();
                let bindings: Vec<Value> = keys
                    .iter()
                    .filter_map(|key| self.binding_status(key))
                    .collect();
                Ok(json!({"bindings": bindings}))
            }
        }
    }

    fn attach(
        &mut self,
        args: Attach,
        changes: &mut Vec<AdapterChange>,
    ) -> Result<Value, DispatchFailure> {
        if args.binding.trim().is_empty() {
            return Err(failure("invalid_argument", "binding is blank"));
        }
        let interval = args.interval_ms.unwrap_or(DEFAULT_INTERVAL_MS);
        if interval < MIN_INTERVAL_MS {
            return Err(failure(
                "invalid_argument",
                &format!("interval_ms is at least {MIN_INTERVAL_MS}"),
            ));
        }
        let document = self.document(&args.document_id)?;
        let context = self.context();
        let entry = context
            .registry()
            .require_operation(&args.operation)
            .map_err(refused)?;
        if entry.declaration.kind != OperationKind::Ingest {
            return Err(failure(
                "invalid_argument",
                &format!("{} is not an ingest operation", args.operation),
            ));
        }
        entry
            .declaration
            .input
            .check(&args.config, "config")
            .map_err(|v| input_refused(&v, ""))?;
        let source = if args.source {
            let declaration = entry.declaration.source.as_ref().ok_or_else(|| {
                failure("source_unknown", "the ingest operation declares no source")
            })?;
            let worker = self
                .source_workers
                .get(&entry.provider)
                .cloned()
                .ok_or_else(|| {
                    failure(
                        "source_unavailable",
                        "the provider has no source process configuration",
                    )
                })?;
            Some((worker, declaration.entry.clone()))
        } else {
            None
        };
        // A cursor belongs to one stream definition (§3.2): the same
        // operation and config resume it, anything else resets the binding.
        let stored = document
            .doms()
            .get(&cursor_id(&args.binding))
            .map(|node| node.payload.clone());
        let resumed = stored.as_ref().is_some_and(|payload| {
            payload.get("operation") == Some(&json!(args.operation))
                && payload.get("config") == Some(&args.config)
        });
        let key = (args.document_id, args.binding);
        self.sources.remove(&key);
        // The new epoch is taken before the reset stages, so a run of the
        // previous attach can never commit into the reset stream.
        self.ingest.attach(
            key.clone(),
            args.operation,
            args.config,
            Duration::from_millis(interval),
        );
        let receipt = if stored.is_some() && !resumed {
            self.ingest.reset_reason(&key, "config_changed");
            match self.reset_commit(&key, changes) {
                Ok(receipt) => receipt,
                Err(error) => {
                    self.ingest.detach(&key);
                    return Err(error);
                }
            }
        } else {
            None
        };
        if let Some((worker, entry)) = source {
            let config = self
                .ingest
                .get(&key)
                .expect("attached binding")
                .config
                .clone();
            self.start_source(&key, worker, entry, config, 0);
        }
        self.wake_binding(&key, changes);
        Ok(json!({
            "document_id": key.0,
            "binding": key.1,
            "resumed": resumed,
            "reset": stored.is_some() && !resumed,
            "receipt_id": receipt,
        }))
    }

    /// A registry reload wakes every binding whose operation the reloaded
    /// provider serves, so new code catches up at once.
    pub(super) fn wake_provider(&mut self, provider: &str, changes: &mut Vec<AdapterChange>) {
        let context = self.context();
        let keys: Vec<BindingKey> = self
            .ingest
            .keys()
            .filter(|key| {
                self.ingest.get(key).is_some_and(|binding| {
                    self.sources
                        .get(key)
                        .is_some_and(|source| source.provider == provider)
                        || context
                            .registry()
                            .operations()
                            .get(&binding.operation)
                            .is_some_and(|entry| entry.provider == provider)
                })
            })
            .cloned()
            .collect();
        for key in keys {
            if self.sources.contains_key(&key) {
                let restarts = self
                    .binding_status(&key)
                    .and_then(|status| status["source"]["restarts"].as_u64())
                    .unwrap_or(0)
                    + 1;
                self.sources.remove(&key);
                let source = self.ingest.get(&key).and_then(|binding| {
                    context
                        .registry()
                        .operations()
                        .get(&binding.operation)
                        .and_then(|operation| {
                            operation
                                .declaration
                                .source
                                .as_ref()
                                .and_then(|declaration| {
                                    self.source_workers.get(&operation.provider).cloned().map(
                                        |worker| {
                                            (
                                                worker,
                                                declaration.entry.clone(),
                                                binding.config.clone(),
                                            )
                                        },
                                    )
                                })
                        })
                });
                if let Some((worker, entry, config)) = source {
                    self.start_source(&key, worker, entry, config, restarts);
                } else {
                    self.ingest.source_state(&key, json!({"state":"none","restarts":0,
                        "error":"source declaration or process configuration missing after reload"}));
                }
            }
            self.wake_binding(&key, changes);
        }
    }

    pub(super) fn stop_document_sources(&mut self, document_id: &str) {
        self.sources
            .retain(|(document, _), _| document != document_id);
    }

    pub(super) fn stop_provider_sources(&mut self, provider: &str) {
        let keys: Vec<_> = self
            .sources
            .iter()
            .filter(|(_, source)| source.provider == provider)
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            self.sources.remove(&key);
            self.ingest
                .source_state(&key, json!({"state":"none","restarts":0}));
        }
    }

    fn start_source(
        &mut self,
        key: &BindingKey,
        worker: cardo_execution::worker::WorkerConfiguration,
        entry: String,
        config: Value,
        restarts: u64,
    ) {
        let waker = self.ingest_waker();
        let key_for_wake = key.clone();
        let wake = std::sync::Arc::new(move || {
            waker.wake(&key_for_wake.0, &key_for_wake.1);
        });
        self.ingest.source_state(
            key,
            json!({"state":"restarting","restarts":restarts,"backoff_ms":0}),
        );
        let snapshot = self.registry.snapshot();
        let provider = self
            .ingest
            .get(key)
            .and_then(|binding| snapshot.operations().get(&binding.operation))
            .map(|entry| entry.provider.clone())
            .expect("source operation exists");
        self.sources.insert(
            key.clone(),
            SourceBinding {
                provider,
                process: cardo_execution::source::SourceProcess::start(
                    worker, entry, config, restarts, wake,
                ),
            },
        );
    }

    fn poll_source_updates(&mut self, changes: &mut Vec<AdapterChange>) {
        let updates: Vec<_> = self
            .sources
            .iter()
            .flat_map(|(key, source)| {
                source
                    .process
                    .updates()
                    .map(move |event| (key.clone(), event))
            })
            .collect();
        for (key, event) in updates {
            let mut status = json!({"state":event.state,"restarts":event.restarts,
                "backoff_ms":event.backoff_ms});
            if let Some(pid) = event.pid {
                status["pid"] = json!(pid);
            }
            if let Some(error) = &event.error {
                status["error"] = json!(error);
            }
            self.ingest.source_state(&key, status);
            if event.state == "restarting" || event.restarts > 0 || event.violation {
                let detail = json!({"document_id":key.0,"binding":key.1,
                    "state":event.state,"restarts":event.restarts,"pid":event.pid,
                    "backoff_ms":event.backoff_ms,"error":event.error,
                    "violation":event.violation});
                changes.push(Self::change(
                    ChangeKind::IngestSource,
                    self.documents.get(&key.0),
                    Some(detail),
                    None,
                ));
            }
        }
    }

    fn wake_binding(&mut self, key: &BindingKey, changes: &mut Vec<AdapterChange>) {
        if self.ingest.wake(key) {
            self.start_run(key, changes);
        }
    }

    fn binding_status(&self, key: &BindingKey) -> Option<Value> {
        let binding = self.ingest.get(key)?;
        let provider = self
            .registry
            .snapshot()
            .operations()
            .get(&binding.operation)
            .map(|entry| entry.provider.clone());
        let cursor = self
            .documents
            .get(&key.0)
            .and_then(|document| document.doms().get(&cursor_id(&key.1)))
            .map(|node| {
                (
                    node.payload.get("cursor").cloned().unwrap_or(Value::Null),
                    node.updated_revision,
                )
            });
        self.ingest.status(
            key,
            provider.as_deref(),
            cursor.as_ref().map(|(value, revision)| (value, *revision)),
            self.timeout,
        )
    }

    /// Read the cursor, then call the provider on its own thread, outside
    /// the write lane (§3.3 steps 1–2). The answer returns to the owner.
    fn start_run(&mut self, key: &BindingKey, changes: &mut Vec<AdapterChange>) {
        let generation = self.registry.generation();
        let Some(epoch) = self.ingest.start(key, generation) else {
            return;
        };
        let binding = self.ingest.get(key).expect("started binding");
        let (operation, config) = (binding.operation.clone(), binding.config.clone());
        let prepared = (|| {
            let document = self.document(&key.0)?;
            let context = self.context();
            let entry = context
                .registry()
                .require_operation(&operation)
                .map_err(refused)?;
            if entry.declaration.kind != OperationKind::Ingest {
                return Err(failure(
                    "invalid_argument",
                    &format!("{operation} is not an ingest operation"),
                ));
            }
            let worker = self
                .workers
                .get(&entry.provider)
                .map(|worker| worker.call.clone())
                .ok_or_else(|| failure("worker_unknown", &entry.provider))?;
            let read = document.doms().get(&cursor_id(&key.1)).map(|node| {
                (
                    node.payload.get("cursor").cloned().unwrap_or(Value::Null),
                    node.updated_revision,
                )
            });
            Ok((
                worker,
                entry.declaration.writes.clone(),
                document.session().to_owned(),
                read,
            ))
        })();
        let (worker, writes, session, read) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                let settled = Settled::Error {
                    code: error.code,
                    message: error.message,
                };
                return self.settle_run(key, settled, changes);
            }
        };
        let input = json!({
            "cursor": read.as_ref().map_or(Value::Null, |(cursor, _)| cursor.clone()),
            "config": config,
            "limit": INGEST_LIMIT,
        });
        let sender = self.ingest_runs.0.clone();
        let timeout = self.timeout;
        let key = key.clone();
        // The binding stays running until this answer arrives, so a panic
        // here ends the process rather than wedge the binding.
        std::thread::spawn(move || {
            let reply = fatal_on_panic("an ingest run", || {
                worker
                    .lock()
                    .expect("worker lock")
                    .call(&operation, input, timeout)
            });
            let _ = sender.send(RunResult {
                key,
                epoch,
                generation,
                session,
                operation,
                config,
                writes,
                read,
                reply,
            });
        });
    }

    fn settle_run(&mut self, key: &BindingKey, settled: Settled, changes: &mut Vec<AdapterChange>) {
        changes.push(Self::change(
            ChangeKind::IngestSettled,
            None,
            Some(settled.event(&key.0, &key.1)),
            None,
        ));
        if self.ingest.settle(key, settled) {
            self.start_run(key, changes);
        }
    }

    /// The owner's poll tick: posted wakes, the safety-net schedule, provider
    /// answers, and ingest commits the lane was handed to.
    pub(super) fn poll_ingest(&mut self) -> Vec<AdapterChange> {
        let mut changes = Vec::new();
        self.poll_source_updates(&mut changes);
        for key in self.ingest.posted_wakes() {
            self.wake_binding(&key, &mut changes);
        }
        for key in self.ingest.due(Instant::now()) {
            self.wake_binding(&key, &mut changes);
        }
        while let Ok(run) = self.ingest_runs.1.try_recv() {
            let document_id = run.key.0.clone();
            if self.lanes.holder(&document_id).is_some() {
                // Wait for the lane in order behind the commands before it.
                let work =
                    self.lanes
                        .park(&document_id, uuid::Uuid::new_v4(), LaneWork::Ingest(run));
                self.ingest_turns.insert(work.work_id);
            } else {
                self.finish_run(run, &mut changes);
            }
        }
        while !self.ingest_holding.is_empty() {
            for (document_id, run) in std::mem::take(&mut self.ingest_holding) {
                self.finish_run(run, &mut changes);
                self.release_lane(&document_id);
            }
        }
        changes
    }

    fn finish_run(&mut self, run: RunResult, changes: &mut Vec<AdapterChange>) {
        let key = run.key.clone();
        // A detached or re-attached binding drops its old run silently.
        match self.ingest.get(&key) {
            Some(binding) if binding.epoch == run.epoch => {}
            Some(_) => return self.ingest.dropped(&key),
            None => return,
        }
        let settled = self.commit_run(run, changes);
        self.settle_run(&key, settled, changes);
    }

    /// §3.3 steps 3–6: stage the edits plus the cursor under the cursor
    /// fence and commit, inside the lane.
    fn commit_run(&mut self, run: RunResult, changes: &mut Vec<AdapterChange>) -> Settled {
        let error = |code: &str, message: &str| Settled::Error {
            code: code.into(),
            message: message.into(),
        };
        if self.registry.generation() != run.generation {
            return Settled::Discarded {
                reason: "the registry generation moved during the call".into(),
            };
        }
        let reply = match run.reply {
            Ok(reply) => reply,
            Err(failure) => return error(&failure.code, &failure.message),
        };
        match self.documents.get(&run.key.0) {
            Some(document) if document.session() == run.session => {}
            _ => {
                return Settled::Discarded {
                    reason: "the document was closed or reopened during the call".into(),
                };
            }
        }
        if let Some(reason) = reset_reason(&reply) {
            if self.ingest.reset_again(&run.key) {
                return error(
                    "ingest_reset_loop",
                    "the provider asked for a reset again right after one",
                );
            }
            self.ingest.reset_reason(&run.key, reason);
            self.ingest.bump_epoch(&run.key);
            return match self.reset_commit(&run.key, changes) {
                Ok(receipt_id) => Settled::Reset { receipt_id },
                Err(failure) => error(&failure.code, &failure.message),
            };
        }
        let batch: Batch = match serde_json::from_value(reply) {
            Ok(batch) => batch,
            Err(e) => return error("worker_result_invalid", &e.to_string()),
        };
        if batch.cursor.is_null() {
            return error("worker_result_invalid", "an ingest result has a cursor");
        }
        if batch.edits.len() > INGEST_LIMIT {
            return error(
                "ingest_edit_refused",
                &format!(
                    "{} edits exceed the limit {INGEST_LIMIT}",
                    batch.edits.len()
                ),
            );
        }
        let count = batch.edits.len();
        let mut edits = match decode_ingest_edits(batch.edits, &run.writes, &run.key.1) {
            Ok(edits) => edits,
            Err(failure) => return error(&failure.code, &failure.message),
        };
        let cursor_changed = run.read.as_ref().map(|(cursor, _)| cursor) != Some(&batch.cursor);
        if edits.is_empty() && !cursor_changed {
            return Settled::Unchanged;
        }
        let id = cursor_id(&run.key.1);
        edits.push(CoreEdit::PutById {
            id: id.clone(),
            type_name: INGEST_CURSOR_TYPE.into(),
            payload: json!({
                "binding": run.key.1,
                "operation": run.operation,
                "cursor": batch.cursor,
                "config": run.config,
            }),
            domain: json!({}),
        });
        let read = match &run.read {
            Some((_, revision)) => ReadPredicate::Node {
                id,
                revision: *revision,
            },
            None => ReadPredicate::Absent { id },
        };
        let target = Target::Fence(Fence::NodeScoped(NodeScopedFence {
            document_id: run.key.0.clone(),
            session: run.session,
            reads: vec![read],
        }));
        let context = self.context();
        let document = self
            .documents
            .get_mut(&run.key.0)
            .expect("checked document");
        let outcome = document
            .stage_core(
                &target,
                edits,
                Origin::new(run.operation, "ingest").with_cause(batch.cause.clone()),
                &context,
            )
            .and_then(|mut stage| {
                if !stage.extension_checks().is_empty() {
                    return Ok(None);
                }
                stage.extension_checks_passed();
                document.commit(stage, &context).map(Some)
            });
        match outcome {
            Ok(Some(receipt)) => {
                let receipt_id = receipt.receipt_id.clone();
                let cause = receipt.cause.clone();
                changes.push(Self::change(
                    ChangeKind::Receipt,
                    Some(document),
                    Some(json!(receipt)),
                    None,
                ));
                Settled::Committed {
                    receipt_id,
                    cause,
                    edits: count,
                    cursor_changed,
                    more: batch.more,
                }
            }
            Ok(None) => error(
                "ingest_edit_refused",
                "an ingest type may not declare an extension validate",
            ),
            Err(refusal) => {
                let failure = refused(refusal);
                // The cursor moved or the binding was reset: run again
                // from the new cursor.
                if failure.code == "stale_read" {
                    Settled::Discarded {
                        reason: failure.message,
                    }
                } else {
                    error(&failure.code, &failure.message)
                }
            }
        }
    }

    /// Reset a binding in one commit, inside the lane: remove its cursor node
    /// and every node its runs stamped with `source` (§3.2). Returns the
    /// receipt id, or none when there was nothing to remove.
    fn reset_commit(
        &mut self,
        key: &BindingKey,
        changes: &mut Vec<AdapterChange>,
    ) -> Result<Option<String>, DispatchFailure> {
        let cursor = cursor_id(&key.1);
        let document = self.document(&key.0)?;
        let ids: Vec<String> = document
            .doms()
            .nodes()
            .iter()
            .filter(|(id, node)| {
                **id == cursor
                    || node.domain_attributes.get("source").and_then(Value::as_str)
                        == Some(key.1.as_str())
            })
            .map(|(id, _)| id.clone())
            .collect();
        if ids.is_empty() {
            return Ok(None);
        }
        let target = Target::Fence(Fence::WholeDocument(document.fence()));
        let context = self.context();
        let document = self.documents.get_mut(&key.0).expect("checked document");
        let stage = document
            .stage_core(
                &target,
                vec![CoreEdit::Delete(ids)],
                Origin::new("ingest.reset", "ingest"),
                &context,
            )
            .map_err(refused)?;
        let receipt = document.commit(stage, &context).map_err(refused)?;
        let receipt_id = receipt.receipt_id.clone();
        changes.push(Self::change(
            ChangeKind::Receipt,
            Some(document),
            Some(json!(receipt)),
            None,
        ));
        Ok(Some(receipt_id))
    }
}

/// A reset answer, `{"reset": true}` or `{"reset": true, "reason": "…"}`
/// (projections v1 §3), and the reason to record for it.
fn reset_reason(reply: &Value) -> Option<&str> {
    let answer = reply.as_object()?;
    if answer.get("reset") != Some(&json!(true)) {
        return None;
    }
    match (answer.len(), answer.get("reason")) {
        (1, None) => Some("provider"),
        (2, Some(Value::String(reason))) => Some(reason),
        _ => None,
    }
}

/// A provider's edits: only upsert and remove_by_key, only on the types the
/// operation writes, and never choosing `source`, which the runtime stamps
/// with the binding (§3.1, §3.2).
fn decode_ingest_edits(
    edits: Vec<Value>,
    writes: &[String],
    binding: &str,
) -> Result<Vec<CoreEdit>, DispatchFailure> {
    let refuse = |message: String| failure("ingest_edit_refused", &message);
    let declared = |type_name: &str| {
        if writes.iter().any(|written| written == type_name) {
            Ok(())
        } else {
            Err(refuse(format!(
                "{type_name:?} is not a type this operation writes"
            )))
        }
    };
    edits
        .into_iter()
        .map(|edit| {
            let Value::Object(mut body) = edit else {
                return Err(refuse("an edit is an object".into()));
            };
            let kind = match body.remove("kind") {
                Some(Value::String(kind)) => kind,
                _ => return Err(refuse("an edit names its kind".into())),
            };
            let edit = cardo_core::decode_core_edit(&kind, Value::Object(body))
                .ok_or_else(|| refuse(format!("{kind:?} is not upsert or remove_by_key")))?
                .map_err(|refusal| refuse(refusal.to_string()))?;
            match edit {
                CoreEdit::Upsert {
                    type_name,
                    key,
                    payload,
                    domain,
                } => {
                    declared(&type_name)?;
                    let mut domain = match domain {
                        Value::Object(domain) => domain,
                        _ => return Err(refuse("an upsert's domain is an object".into())),
                    };
                    if domain.contains_key("source") {
                        return Err(refuse(
                            "the runtime stamps source with the binding; a provider cannot \
                             choose it"
                                .into(),
                        ));
                    }
                    domain.insert("source".into(), json!(binding));
                    Ok(CoreEdit::Upsert {
                        type_name,
                        key,
                        payload,
                        domain: Value::Object(domain),
                    })
                }
                CoreEdit::RemoveByKey { type_name, key } => {
                    declared(&type_name)?;
                    Ok(CoreEdit::RemoveByKey { type_name, key })
                }
                _ => Err(refuse(format!("{kind:?} is not upsert or remove_by_key"))),
            }
        })
        .collect()
}
