//! Ingest runs on the core adapter (ingest spec §3, §4, §7): the provider
//! call leaves the owner outside the write lane, and only its commit enters
//! the lane, fenced on the binding's cursor node.

use super::{CoreAdapter, LaneWork, SourceBinding, failure, input_refused, refused};
use crate::ingest::{
    BindingKey, DEFAULT_INTERVAL_MS, INGEST_LIMIT, IngestWaker, MIN_INTERVAL_MS, RunKind, Settled,
    cursor_id,
};
use crate::redproof::broken;
use crate::service::{AdapterChange, ChangeKind, DispatchFailure, fatal_on_panic};
use cardo_core::graph::{CoreEdit, Graph, Origin, Rules};
use cardo_core::graph_data::{KeyedTarget, Node};
use cardo_core::schema::{JsonSchema, ObjectSchema, StringSchema};
use cardo_core::{
    Context, Fence, INGEST_CURSOR_TYPE, NodeScopedFence, NodeTypeDeclaration, OperationKind,
    ProviderDeclarations, ReadPredicate, Schema, Target,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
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
    /// A steady-state call or a resync pass's page.
    kind: RunKind,
    /// The operation declares `reports_catch_up`.
    reports: bool,
    reply: Result<Value, DispatchFailure>,
    cost: crate::perf::Measurement,
}

/// The runtime's own `cardo.ingest_cursor` type, composed into the base
/// registry at generation 0 so no client sees a generation move.
pub(super) fn cursor_declarations() -> ProviderDeclarations {
    let string = || Schema::String(StringSchema::default());
    let mut provider = ProviderDeclarations::new("cardo", "1");
    provider.node_types.push(NodeTypeDeclaration {
        metadata: None,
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
                (
                    "cursor".into(),
                    Schema::Json(JsonSchema {
                        description: String::new(),
                    }),
                ),
                (
                    "config".into(),
                    Schema::Json(JsonSchema {
                        description: String::new(),
                    }),
                ),
                (
                    "quarantine".into(),
                    Schema::Json(JsonSchema {
                        description: String::new(),
                    }),
                ),
            ]),
            required: vec![
                "binding".into(),
                "operation".into(),
                "cursor".into(),
                "config".into(),
            ],
            nullable: vec!["config".into()],
            description: String::new(),
        }),
        capabilities: vec![],
        ports: BTreeMap::new(),
        parents: BTreeMap::new(),
        root: true,
        validate: false,
        natural_key: Vec::new(),
        observation: false,
        live_until: None,
    });
    provider
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Attach {
    #[serde(rename = "document_id")]
    graph_id: String,
    binding: String,
    operation: String,
    config: Value,
    #[serde(default)]
    interval_ms: Option<u64>,
    #[serde(default)]
    source: bool,
    /// How often a resync pass re-reads the projection (projections v1
    /// §2.1); off when absent.
    #[serde(default)]
    resync_every_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Named {
    #[serde(rename = "document_id")]
    graph_id: String,
    binding: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Status {
    #[serde(default)]
    #[serde(rename = "document_id")]
    graph_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    cursor: Value,
    edits: Vec<Value>,
    more: bool,
    /// Why, as the provider says (`docs/cardo-wire-v3.md` §18): carried on the receipt and
    /// on ingest.settled.
    #[serde(default)]
    cause: Option<Value>,
    /// Required from an operation that declares `reports_catch_up`
    /// (projections v1 §5).
    #[serde(default)]
    caught_up: Option<bool>,
    /// The position a resumed binding catches up to, sampled once.
    #[serde(default)]
    catch_up_target: Option<Value>,
}

/// A resync page's answer (projections v1 §2.1): its edits, and the next
/// page's token or `null` after the last page.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PageBatch {
    edits: Vec<Value>,
    next: Value,
}

/// A step's or a page's answer, as the commit reads it.
struct Answer {
    cursor: Value,
    edits: Vec<Value>,
    more: bool,
    cause: Option<Value>,
    caught_up: Option<bool>,
    catch_up_target: Option<Value>,
    /// A page's next token; `None` after the last page, and for a step.
    next: Option<Value>,
}

impl Answer {
    fn parse(reply: Value, page: bool, reports: bool) -> Result<Self, DispatchFailure> {
        let invalid = |message: &str| failure("worker_result_invalid", message);
        if page {
            let batch: PageBatch =
                serde_json::from_value(reply).map_err(|e| invalid(&e.to_string()))?;
            return Ok(Self {
                cursor: Value::Null,
                edits: batch.edits,
                more: false,
                cause: None,
                caught_up: None,
                catch_up_target: None,
                next: (!batch.next.is_null()).then_some(batch.next),
            });
        }
        let batch: Batch = serde_json::from_value(reply).map_err(|e| invalid(&e.to_string()))?;
        if batch.cursor.is_null() {
            return Err(invalid("an ingest result has a cursor"));
        }
        let caught_up =
            if !reports {
                None
            } else if broken("more_means_caught_up") {
                Some(!batch.more)
            } else {
                Some(batch.caught_up.ok_or_else(|| {
                    invalid("an operation that reports catch-up answers caught_up")
                })?)
            };
        Ok(Self {
            cursor: batch.cursor,
            edits: batch.edits,
            more: batch.more,
            cause: batch.cause,
            caught_up,
            catch_up_target: batch.catch_up_target,
            next: None,
        })
    }
}

/// What a committed run changes in its binding's scheduling state.
struct Progress {
    caught_up: Option<bool>,
    upserted: Vec<Key>,
    added: u64,
    /// A page's next token (`null` after the last); `None` for a step.
    page: Option<Value>,
    last_page: bool,
    removed: usize,
}

fn invalid(error: serde_json::Error) -> DispatchFailure {
    failure("invalid_input", &error.to_string())
}

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// Retained failure history for the owning app's health view.
    pub fn ingest_diagnostics(&self) -> crate::ingest::Diagnostics {
        self.ingest.diagnostics()
    }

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
                let Named { graph_id, binding } =
                    serde_json::from_value(arguments).map_err(invalid)?;
                let key = (graph_id, binding);
                if !self.ingest.detach(&key) {
                    return Err(failure("binding_unknown", &key.1));
                }
                self.sources.remove(&key);
                self.update_bootstrapping(&key.0, changes);
                Ok(json!({"document_id": key.0, "binding": key.1, "detached": true}))
            }
            "ingest.wake" => {
                let Named { graph_id, binding } =
                    serde_json::from_value(arguments).map_err(invalid)?;
                let key = (graph_id, binding);
                if self.ingest.get(&key).is_none() {
                    return Err(failure("binding_unknown", &key.1));
                }
                self.wake_binding(&key, changes);
                let status = self.binding_status(&key).unwrap_or(Value::Null);
                Ok(json!({"document_id": key.0, "binding": key.1, "state": status["state"]}))
            }
            _ => {
                let Status { graph_id } = serde_json::from_value(arguments).map_err(invalid)?;
                if let Some(id) = &graph_id {
                    self.graph(id)?;
                }
                let keys: Vec<BindingKey> = self
                    .ingest
                    .keys()
                    .filter(|(graph, _)| graph_id.as_ref().is_none_or(|id| id == graph))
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
        if args
            .resync_every_ms
            .is_some_and(|every| every < MIN_INTERVAL_MS)
        {
            return Err(failure(
                "invalid_argument",
                &format!("resync_every_ms is at least {MIN_INTERVAL_MS}"),
            ));
        }
        let graph = self.graph(&args.graph_id)?;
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
        let reports = entry.declaration.reports_catch_up;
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
        let stored = graph
            .graph_data()
            .get(&cursor_id(&args.binding))
            .map(|node| node.payload.clone());
        let resumed = stored.as_ref().is_some_and(|payload| {
            payload.get("operation") == Some(&json!(args.operation))
                && payload.get("config") == Some(&args.config)
        });
        let key = (args.graph_id, args.binding);
        self.sources.remove(&key);
        // The new epoch is taken before the reset stages, so a run of the
        // previous attach can never commit into the reset stream.
        self.ingest.attach(
            key.clone(),
            args.operation,
            args.config,
            Duration::from_millis(interval),
            args.resync_every_ms.map(Duration::from_millis),
            reports,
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
        // A new binding hasn't caught up, so the graph is bootstrapping
        // again from this attach (R3).
        self.refresh_sweep(&key);
        self.update_bootstrapping(&key.0, changes);
        self.wake_binding(&key, changes);
        Ok(json!({
            "document_id": key.0,
            "binding": key.1,
            "resumed": resumed,
            "reset": stored.is_some() && !resumed,
            "receipt_id": receipt,
        }))
    }

    /// Every generation wakes all bindings. A reloaded provider also replaces
    /// its source children so they pick up new code.
    pub(super) fn wake_ingest(&mut self, reloaded: Option<&str>, changes: &mut Vec<AdapterChange>) {
        let context = self.context();
        let keys: Vec<BindingKey> = self.ingest.keys().cloned().collect();
        for key in keys {
            if let Some(provider) = reloaded
                && let Some(source) = self.sources.get(&key)
                && (source.provider == provider
                    || self.ingest.get(&key).is_some_and(|binding| {
                        context
                            .registry()
                            .operations()
                            .get(&binding.operation)
                            .is_some_and(|entry| entry.provider == provider)
                    }))
            {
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

    pub(super) fn stop_graph_sources(&mut self, graph_id: &str) {
        self.sources.retain(|(graph, _), _| graph != graph_id);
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
        let status_waker = waker.clone();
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
                process: cardo_execution::source::SourceProcess::start_notifying(
                    worker,
                    entry,
                    config,
                    restarts,
                    wake,
                    std::sync::Arc::new(move || status_waker.notify_owner()),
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
                    self.graphs.get(&key.0),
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
            .graphs
            .get(&key.0)
            .and_then(|graph| graph.graph_data().get(&cursor_id(&key.1)))
            .map(|node| {
                (
                    node.payload.get("cursor").cloned().unwrap_or(Value::Null),
                    node.updated_revision,
                )
            });
        let mut status = self.ingest.status(
            key,
            provider.as_deref(),
            cursor.as_ref().map(|(value, revision)| (value, *revision)),
            self.timeout,
        )?;
        let quarantine = self
            .graphs
            .get(&key.0)
            .and_then(|graph| graph.graph_data().get(&cursor_id(&key.1)))
            .and_then(|node| node.payload.get("quarantine"))
            .cloned()
            .unwrap_or_else(|| json!([]));
        status["quarantined"] = json!(quarantine.as_array().map_or(0, Vec::len));
        status["quarantine"] = quarantine;
        Some(status)
    }

    /// Read the cursor, then call the provider on its own thread, outside
    /// the write lane (§3.3 steps 1–2). The answer returns to the owner.
    fn start_run(&mut self, key: &BindingKey, changes: &mut Vec<AdapterChange>) {
        let generation = self.registry.generation();
        let reports = self.ingest.get(key).is_some_and(|binding| {
            self.registry
                .snapshot()
                .operations()
                .get(&binding.operation)
                .is_some_and(|entry| entry.declaration.reports_catch_up)
        });
        let Some((epoch, kind)) = self.ingest.start(key, generation, reports) else {
            return;
        };
        let binding = self.ingest.get(key).expect("started binding");
        let (operation, config) = (binding.operation.clone(), binding.config.clone());
        let prepared = (|| {
            let graph = self.graph(&key.0)?;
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
            let read = graph.graph_data().get(&cursor_id(&key.1)).map(|node| {
                (
                    node.payload.get("cursor").cloned().unwrap_or(Value::Null),
                    node.updated_revision,
                )
            });
            Ok((
                worker,
                entry.declaration.writes.clone(),
                graph.session().to_owned(),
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
        let mut input = json!({
            "cursor": read.as_ref().map_or(Value::Null, |(cursor, _)| cursor.clone()),
            "config": config,
            "limit": INGEST_LIMIT,
        });
        match &kind {
            // A pass's page: a fresh read of the next key range (§2.1).
            RunKind::Page(page) => input["resync"] = json!({"page": page}),
            // Until it catches up, a reporting binding is told the target
            // it sampled, or that it has none yet (§5).
            RunKind::Step if reports && self.ingest.caught_up(key) == Some(false) => {
                input["catch_up"] = json!({"target": self.ingest.catch_up_target(key).cloned()});
            }
            RunKind::Step => {}
        }
        let sender = self.ingest_runs.0.clone();
        let waker = self.ingest_waker();
        let timeout = self.timeout;
        let registry = self.registry.snapshot();
        let key = key.clone();
        // The binding stays running until this answer arrives, so a panic
        // here ends the process rather than wedge the binding.
        let run = std::thread::Builder::new().name("cardo-ingest-run".into());
        run.spawn(move || {
            let timer = crate::perf::Timer::start();
            let reply = fatal_on_panic("an ingest run", || {
                let mut worker = worker.lock().expect("worker lock");
                // The generation wake and the asynchronous registry broadcast
                // can race. Install the run's snapshot before reading its data.
                worker.registry(registry, timeout)?;
                worker.call(&operation, input, timeout)
            });
            let cost = timer.elapsed();
            crate::perf::record_measurement(&format!("ingest.{}.call", key.1), cost);
            let _ = sender.send(RunResult {
                key,
                epoch,
                generation,
                session,
                operation,
                config,
                writes,
                read,
                kind,
                reports,
                reply,
                cost,
            });
            waker.notify_owner();
        })
        .expect("spawn an ingest run thread");
    }

    fn settle_run(&mut self, key: &BindingKey, settled: Settled, changes: &mut Vec<AdapterChange>) {
        let timer = crate::perf::Timer::start();
        let event = settled.event(&key.0, &key.1);
        let again = self.ingest.settle(key, settled);
        changes.push(Self::change(
            ChangeKind::IngestSettled,
            None,
            Some(event),
            None,
        ));
        self.refresh_sweep(key);
        self.update_bootstrapping(&key.0, changes);
        crate::perf::record_measurement(&format!("ingest.{}.settle", key.1), timer.elapsed());
        if again {
            self.start_run(key, changes);
        }
    }

    /// App-source edges are declarations, not inferred from node data.
    pub(super) fn app_feed_declarations(&self) -> Value {
        json!(
            self.ingest
                .keys()
                .filter_map(|key| {
                    let status = self.binding_status(key)?;
                    let source = &status["config"]["source"];
                    source["app"].as_str()?;
                    Some(
                        json!({"name":key.1,"graph":key.0,"operation":status["config"]["operation"],
                "source":source,"state":status["state"]}),
                    )
                })
                .collect::<Vec<_>>()
        )
    }

    /// The owner's notified poll: posted wakes, the safety-net schedule, provider
    /// answers, and ingest commits the lane was handed to.
    pub(super) fn poll_ingest(&mut self) -> Vec<AdapterChange> {
        let mut changes = Vec::new();
        self.poll_source_updates(&mut changes);
        for key in self.ingest.posted_wakes() {
            self.wake_binding(&key, &mut changes);
        }
        let wall = crate::clock::millis((self.clock)());
        // A due binding keeps its backoff and asks for no step (T-12556);
        // only a real wake resets them.
        for key in self.ingest.due(Instant::now(), wall) {
            if self.ingest.due_wake(&key) {
                self.start_run(&key, &mut changes);
            }
        }
        while let Ok(run) = self.ingest_runs.1.try_recv() {
            let graph_id = run.key.0.clone();
            if self.lanes.holder(&graph_id).is_some() {
                // Wait for the lane in order behind the commands before it.
                let work = self
                    .lanes
                    .park(&graph_id, uuid::Uuid::new_v4(), LaneWork::Ingest(run));
                self.ingest_turns.insert(work.work_id);
            } else {
                self.finish_run(run, &mut changes);
            }
        }
        while !self.ingest_holding.is_empty() {
            for (graph_id, run) in std::mem::take(&mut self.ingest_holding) {
                self.finish_run(run, &mut changes);
                self.release_lane(&graph_id);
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
        let worker_cpu = run.cost.cpu;
        let timer = crate::perf::Timer::start();
        let settled = self.commit_run(run, changes);
        let cost = timer.elapsed();
        crate::perf::record_measurement(&format!("ingest.{}.commit", key.1), cost);
        self.ingest.run_cpu(
            &key,
            worker_cpu
                .zip(cost.cpu)
                .map(|(worker, owner)| worker.saturating_add(owner)),
        );
        self.settle_run(&key, settled, changes);
    }

    /// §3.3 steps 3–6: stage the edits plus the cursor under the cursor
    /// fence and commit, inside the lane. Every commit also carries the
    /// binding's live-set sweep (projections v1 §4), and a resync pass's
    /// last page removes what the pass didn't record (§2.1).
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
        match self.graphs.get(&run.key.0) {
            Some(graph) if graph.session() == run.session => {}
            _ => {
                return Settled::Discarded {
                    reason: "the document was closed or reopened during the call".into(),
                };
            }
        }
        let page = matches!(run.kind, RunKind::Page(_));
        if !page && let Some(reason) = reset_reason(&reply) {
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
        let answer = match Answer::parse(reply, page, run.reports) {
            Ok(answer) => answer,
            Err(failure) => return error(&failure.code, &failure.message),
        };
        if answer.catch_up_target.is_some() {
            self.ingest
                .report_catch_up(&run.key, answer.catch_up_target.clone(), false);
        }
        if answer.edits.len() > INGEST_LIMIT {
            return error(
                "ingest_edit_refused",
                &format!(
                    "{} edits exceed the limit {INGEST_LIMIT}",
                    answer.edits.len()
                ),
            );
        }
        let context = self.context();
        let now = crate::clock::millis((self.clock)());
        let sweep = !broken("skip_sweep");
        let mut edits =
            match decode_ingest_edits(answer.edits, &run.writes, &run.key.1).and_then(|edits| {
                if sweep {
                    expire(edits, now, &context)
                } else {
                    Ok(edits)
                }
            }) {
                Ok(edits) => edits,
                Err(failure) => return error(&failure.code, &failure.message),
            };
        // A binding removes only what it holds or what no binding holds. Two
        // bindings can project one natural key (an HRC peer's stale session
        // for a scope homed elsewhere); either's remove, explicit or expired,
        // would delete the other's live node and refuse on its children.
        let foreign: BTreeSet<Key> = self
            .graphs
            .get(&run.key.0)
            .expect("checked document")
            .graph_data()
            .nodes()
            .values()
            .filter(|node| {
                node.domain_attributes
                    .get("source")
                    .and_then(Value::as_str)
                    .is_some_and(|source| source != run.key.1)
            })
            .filter_map(|node| stamped_node(node, &context).map(|stamped| stamped.key))
            .collect();
        edits.retain(|edit| {
            !matches!(edit, CoreEdit::RemoveByKey { .. })
                || edit_key(edit, &context).is_none_or(|key| !foreign.contains(&key))
        });
        let touched: BTreeSet<Key> = edits
            .iter()
            .filter_map(|edit| edit_key(edit, &context))
            .collect();
        let upserted: Vec<Key> = edits
            .iter()
            .filter(|edit| matches!(edit, CoreEdit::Upsert { .. }))
            .filter_map(|edit| edit_key(edit, &context))
            .collect();
        let graph = self.graphs.get(&run.key.0).expect("checked document");
        let stamped = stamped(graph, &run.key.1, &context);
        let previous_quarantine = quarantine(graph, &run.key.1, &context);
        let mut next_quarantine = previous_quarantine.clone();
        let held: BTreeSet<&Key> = stamped.iter().map(|node| &node.key).collect();
        let added = upserted.iter().filter(|key| !held.contains(key)).count() as u64;
        let mut removes = Vec::new();
        for node in &stamped {
            if touched.contains(&node.key) {
                continue;
            }
            if sweep && node.live_until.is_some_and(|at| at <= now) {
                removes.push(node.remove());
            }
        }
        // The last page: every stamped node the pass never saw is gone.
        let last_page = page && answer.next.is_none();
        let mut unrecorded = BTreeSet::new();
        if last_page && let Some(pass) = self.ingest.pass(&run.key) {
            for node in &stamped {
                let expired = sweep && node.live_until.is_some_and(|at| at <= now);
                if !touched.contains(&node.key)
                    && !expired
                    && !pass.recorded.contains(&node.key)
                    && !previous_quarantine.contains_key(&node.key)
                {
                    removes.push(node.remove());
                    unrecorded.insert(node.key.clone());
                }
            }
        }
        let cursor_changed =
            !page && run.read.as_ref().map(|(cursor, _)| cursor) != Some(&answer.cursor);
        let mut count = edits.len() + removes.len();
        edits.extend(removes);
        order_remove_runs(&mut edits, graph, &context);
        // Clear only nodes whose own edits commit. A pass can also retire
        // an absent key it never re-emitted, including on a metadata-only Page.
        if !next_quarantine.is_empty() {
            let edited: BTreeSet<Key> = edits
                .iter()
                .filter_map(|edit| edit_key(edit, &context))
                .collect();
            let existing: BTreeSet<Key> = if last_page {
                graph
                    .graph_data()
                    .nodes()
                    .values()
                    .filter_map(|node| stamped_node(node, &context).map(|node| node.key))
                    .collect()
            } else {
                BTreeSet::new()
            };
            next_quarantine.retain(|key, _| {
                !edited.contains(key)
                    && !(last_page
                        && !existing.contains(key)
                        && self
                            .ingest
                            .pass(&run.key)
                            .is_some_and(|pass| !pass.recorded.contains(key))
                        && !touched.contains(key))
            });
        }
        let quarantine_changed = next_quarantine != previous_quarantine;
        let mut progress = Progress {
            caught_up: answer.caught_up,
            upserted,
            added,
            page: page.then(|| answer.next.clone().unwrap_or(Value::Null)),
            last_page,
            removed: unrecorded.len(),
        };
        if edits.is_empty() && !cursor_changed && !quarantine_changed {
            self.progress(&run.key, progress);
            return Settled::Unchanged;
        }
        let id = cursor_id(&run.key.1);
        let cursor_value = if page {
            run.read
                .as_ref()
                .map_or(Value::Null, |(cursor, _)| cursor.clone())
        } else {
            answer.cursor.clone()
        };
        let cursor_put = |quarantine: &BTreeMap<Key, Quarantined>| {
            let mut payload = json!({"binding": run.key.1, "operation": run.operation,
                "cursor": cursor_value, "config": run.config});
            if !quarantine.is_empty() {
                payload["quarantine"] = json!(quarantine.values().collect::<Vec<_>>());
            }
            CoreEdit::PutById {
                id: id.clone(),
                type_name: INGEST_CURSOR_TYPE.into(),
                payload,
                domain: json!({}),
            }
        };
        if !page || quarantine_changed {
            edits.push(cursor_put(&next_quarantine));
        }
        let read = match &run.read {
            Some((_, revision)) => ReadPredicate::Node {
                id: id.clone(),
                revision: *revision,
            },
            None => ReadPredicate::Absent { id: id.clone() },
        };
        let target = Target::Fence(Fence::NodeScoped(NodeScopedFence {
            graph_id: run.key.0.clone(),
            session: run.session,
            reads: vec![read],
        }));
        let graph = self.graphs.get_mut(&run.key.0).expect("checked document");
        let origin = Origin::new(run.operation.clone(), "ingest").with_cause(answer.cause.clone());
        let initial = stage_ingest(graph, &target, edits, origin.clone(), &context);
        let mut quarantined = 0;
        let staged = match initial {
            Ok(stage) => Ok(stage),
            Err((refusal, mut edits)) if edit_refusal(&refusal) => {
                // The fast path did no partitioning or edit cloning. Only
                // after an edit refusal recover its original batch here.
                edits.retain(|edit| !matches!(edit, CoreEdit::PutById { .. }));
                let units = isolation_units(&edits, graph, &context);
                let mut passing = BTreeSet::new();
                let mut refused_keys = BTreeSet::new();
                let mut partial_quarantine = previous_quarantine.clone();
                for unit in units {
                    let batch = unit.iter().map(|index| edits[*index].clone()).collect();
                    match stage_ingest(graph, &target, batch, origin.clone(), &context) {
                        Ok(_) => passing.extend(unit),
                        Err((unit_refusal, _)) if edit_refusal(&unit_refusal) => {
                            let failed = refused(unit_refusal);
                            for index in unit {
                                let edit = &edits[index];
                                let Some(key) = edit_key(edit, &context) else {
                                    continue;
                                };
                                // Multiple edits to one node count as one attempt.
                                if !refused_keys.insert(key.clone()) {
                                    continue;
                                }
                                let (type_name, fields) = match edit {
                                    CoreEdit::Upsert { type_name, key, .. }
                                    | CoreEdit::RemoveByKey { type_name, key } => (type_name, key),
                                    _ => unreachable!("decoded ingest edit"),
                                };
                                let entry =
                                    partial_quarantine
                                        .entry(key)
                                        .or_insert_with(|| Quarantined {
                                            type_name: type_name.clone(),
                                            key: fields.clone(),
                                            error: json!({}),
                                            since_ms: now,
                                            last_ms: now,
                                            attempts: 0,
                                        });
                                entry.error =
                                    json!({"code": failed.code, "message": failed.message});
                                entry.last_ms = now;
                                entry.attempts = entry.attempts.saturating_add(1);
                            }
                        }
                        Err((failure, _)) => return error_from_refusal(failure),
                    }
                }
                // Keep successful-node and final-pass recovery decisions, but
                // never clear a node whose unit just refused.
                partial_quarantine.retain(|key, _| {
                    refused_keys.contains(key)
                        || (next_quarantine.contains_key(key)
                            && previous_quarantine.contains_key(key))
                });
                if passing.is_empty() || partial_quarantine.len() > 1_024 {
                    Err(refusal)
                } else {
                    quarantined = refused_keys.len();
                    count = passing.len();
                    progress.removed = passing
                        .iter()
                        .filter_map(|index| edit_key(&edits[*index], &context))
                        .filter(|key| unrecorded.contains(key))
                        .collect::<BTreeSet<_>>()
                        .len();
                    progress.added = passing
                        .iter()
                        .filter_map(|index| match &edits[*index] {
                            CoreEdit::Upsert { .. } => edit_key(&edits[*index], &context),
                            _ => None,
                        })
                        .filter(|key| !held.contains(key))
                        .collect::<BTreeSet<_>>()
                        .len() as u64;
                    let mut batch: Vec<CoreEdit> = edits
                        .into_iter()
                        .enumerate()
                        .filter_map(|(index, edit)| passing.contains(&index).then_some(edit))
                        .collect();
                    // Every partial Page changes durable quarantine. Its
                    // cursor value stays the same under the existing fence.
                    batch.push(cursor_put(&partial_quarantine));
                    stage_ingest(graph, &target, batch, origin, &context)
                        .map_err(|(refusal, _)| refusal)
                }
            }
            Err((refusal, _)) => Err(refusal),
        };
        let outcome =
            staged.and_then(|stage| crate::perf::span("commit", || graph.commit(stage, &context)));
        match outcome {
            Ok(receipt) => {
                let receipt_id = receipt.receipt_id.clone();
                let cause = receipt.cause.clone();
                changes.push(Self::change(
                    ChangeKind::Receipt,
                    Some(graph),
                    Some(json!(receipt)),
                    None,
                ));
                self.progress(&run.key, progress);
                Settled::Committed {
                    receipt_id,
                    cause,
                    edits: count,
                    quarantined,
                    cursor_changed,
                    more: answer.more,
                }
            }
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

    /// A run committed (or had nothing to commit): its catch-up report, the
    /// keys it recorded in a pass in progress, and the pass's page.
    fn progress(&mut self, key: &BindingKey, progress: Progress) {
        if progress.caught_up == Some(true) {
            self.ingest.report_catch_up(key, None, true);
        }
        if let Some(pass) = self.ingest.pass_mut(key) {
            pass.recorded.extend(progress.upserted);
            pass.added += progress.added;
            if let Some(page) = progress.page {
                pass.pages += 1;
                pass.page = page;
            }
        }
        if progress.last_page {
            self.ingest.finish_pass(key, progress.removed);
        }
    }

    /// The earliest pending `live_until` among a binding's nodes, which the
    /// poll tick wakes it at (projections v1 §4).
    fn refresh_sweep(&mut self, key: &BindingKey) {
        let context = self.context();
        let at = self
            .graphs
            .get(&key.0)
            .filter(|_| !broken("skip_sweep"))
            .and_then(|graph| {
                stamped(graph, &key.1, &context)
                    .iter()
                    .filter_map(|node| node.live_until)
                    .min()
            });
        self.ingest.sweep_at(key, at);
    }

    /// A rebuildable graph's `bootstrapping` flag (projections v1 §5,
    /// R2): true until every binding has answered `caught_up: true` since
    /// its last attach or reset. Only a graph whose every binding's
    /// operation reports catch-up has one; an `ingest_only` graph has it
    /// from open, before any binding attaches.
    pub(super) fn bootstrapping(&self, graph_id: &str) -> Option<bool> {
        let graph = self.graphs.get(graph_id)?;
        if !graph.is_rebuildable() {
            return None;
        }
        let mut bound = false;
        let mut caught_up = true;
        for key in self.ingest.keys().filter(|(graph, _)| graph == graph_id) {
            bound = true;
            caught_up &= self.ingest.caught_up(key)?;
        }
        if !bound {
            return self.ingest_only.contains(graph_id).then_some(true);
        }
        Some(!caught_up)
    }

    /// Every change of the flag is a `document.bootstrapping` event (R3),
    /// in either direction.
    pub(super) fn update_bootstrapping(
        &mut self,
        graph_id: &str,
        changes: &mut Vec<AdapterChange>,
    ) {
        let now = self.bootstrapping(graph_id);
        let before = match now {
            Some(flag) => self.flags.insert(graph_id.to_owned(), flag),
            None => self.flags.remove(graph_id),
        };
        if let Some(flag) = now
            && before != Some(flag)
        {
            changes.push(Self::change(
                ChangeKind::GraphBootstrapping,
                None,
                Some(json!({"document_id": graph_id, "bootstrapping": flag})),
                None,
            ));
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
        let graph = self.graph(&key.0)?;
        let ids: Vec<String> = graph
            .graph_data()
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
        let target = Target::Fence(Fence::WholeGraph(graph.fence()));
        let context = self.context();
        let graph = self.graphs.get_mut(&key.0).expect("checked document");
        let stage = graph
            .stage_ingest(
                &target,
                vec![CoreEdit::Delete(ids)],
                Origin::new("ingest.reset", "ingest"),
                &context,
            )
            .map_err(|(error, _)| refused(error))?;
        let receipt =
            crate::perf::span("commit", || graph.commit(stage, &context)).map_err(refused)?;
        let receipt_id = receipt.receipt_id.clone();
        changes.push(Self::change(
            ChangeKind::Receipt,
            Some(graph),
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
                    hierarchies,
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
                    // Key-addressed targets pass through: the kernel
                    // resolves them when the batch applies (§2.1).
                    Ok(CoreEdit::Upsert {
                        type_name,
                        key,
                        payload,
                        domain: Value::Object(domain),
                        hierarchies,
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

/// A node type and the canonical JSON of its key values, in declared order.
type Key = (String, String);

fn canonical(type_name: &str, fields: &[String], key: &Map<String, Value>) -> Option<Key> {
    let values: Option<Vec<&Value>> = fields.iter().map(|field| key.get(field)).collect();
    Some((
        type_name.to_owned(),
        match values {
            Some(values) => serde_json::to_string(&values),
            // A malformed key can still refuse beside a valid unit. Keep its
            // original object as a durable identity rather than losing it.
            None => serde_json::to_string(key),
        }
        .expect("key values serialise"),
    ))
}

/// The key an upsert or remove_by_key names.
fn edit_key(edit: &CoreEdit, context: &Context) -> Option<Key> {
    let (type_name, key) = match edit {
        CoreEdit::Upsert { type_name, key, .. } | CoreEdit::RemoveByKey { type_name, key } => {
            (type_name, key)
        }
        _ => return None,
    };
    let entry = context.registry().node_types().get(type_name)?;
    canonical(type_name, &entry.declaration.natural_key, key)
}

/// A `live_until` value (projections v1 §4): `null` or absent is "live
/// until removed", otherwise an RFC 3339 time in ms.
fn live_until(value: Option<&Value>) -> Result<Option<i64>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => crate::clock::parse_rfc3339(text)
            .map(Some)
            .ok_or_else(|| format!("live_until {text:?} is not an RFC 3339 time")),
        Some(other) => Err(format!(
            "live_until {other} is not an RFC 3339 time or null"
        )),
    }
}

/// Turns every upsert whose `live_until` is at or before `now` into a
/// `remove_by_key` for its key: dropping it would leave an older live
/// version of the node in place (projections v1 §4).
fn expire(
    edits: Vec<CoreEdit>,
    now: i64,
    context: &Context,
) -> Result<Vec<CoreEdit>, DispatchFailure> {
    edits
        .into_iter()
        .map(|edit| {
            let CoreEdit::Upsert {
                type_name,
                key,
                payload,
                domain,
                hierarchies,
            } = edit
            else {
                return Ok(edit);
            };
            let attribute = context
                .registry()
                .node_types()
                .get(&type_name)
                .and_then(|entry| entry.declaration.live_until.as_deref());
            let expired = match attribute {
                Some(attribute) => live_until(domain.get(attribute))
                    .map_err(|message| failure("ingest_edit_refused", &message))?
                    .is_some_and(|at| at <= now),
                None => false,
            };
            Ok(if expired {
                CoreEdit::RemoveByKey { type_name, key }
            } else {
                CoreEdit::Upsert {
                    type_name,
                    key,
                    payload,
                    domain,
                    hierarchies,
                }
            })
        })
        .collect()
}

/// Order only adjacent removes: an upsert between runs may renew a key
/// removed by an earlier expired upsert. Depth comes from the pre-commit
/// graph and includes parents in every hierarchy, not just one lineage.
///
/// A remove can land in a later run than its ancestor's: the provider resends
/// an expired parent ahead of a live upsert, and the sweep appends the expired
/// children it never resent. A remove whose key no other edit in the batch
/// touches commutes with every upsert, so it first moves up to just before the
/// earliest ancestor remove, joining that run.
fn order_remove_runs<D: Rules>(edits: &mut Vec<CoreEdit>, graph: &Graph<D>, context: &Context) {
    fn depth<D: Rules>(
        id: &str,
        graph: &Graph<D>,
        depths: &mut BTreeMap<String, usize>,
        visiting: &mut BTreeSet<String>,
    ) -> usize {
        if let Some(depth) = depths.get(id) {
            return *depth;
        }
        // Separate hierarchies can form a cycle together. There is no
        // child-first order for that graph; leave refusal to the commit.
        if !visiting.insert(id.to_owned()) {
            return 0;
        }
        let result = graph.graph_data().get(id).map_or(0, |node| {
            node.hierarchies
                .values()
                .filter_map(|link| link.parent.as_deref())
                .map(|parent| 1 + depth(parent, graph, depths, visiting))
                .max()
                .unwrap_or(0)
        });
        visiting.remove(id);
        depths.insert(id.to_owned(), result);
        result
    }

    if !edits
        .iter()
        .any(|edit| matches!(edit, CoreEdit::RemoveByKey { .. }))
    {
        return;
    }
    let nodes: BTreeMap<Key, &Node> = graph
        .graph_data()
        .nodes()
        .values()
        .filter_map(|node| stamped_node(node, context).map(|stamped| (stamped.key, node.as_ref())))
        .collect();
    let mut uses: BTreeMap<Key, usize> = BTreeMap::new();
    for key in edits.iter().filter_map(|edit| edit_key(edit, context)) {
        *uses.entry(key).or_default() += 1;
    }
    // Per edit: the node a remove deletes, and whether no other edit touches it.
    let mut removed: Vec<Option<(&Node, bool)>> = edits
        .iter()
        .map(|edit| match edit {
            CoreEdit::RemoveByKey { .. } => edit_key(edit, context).and_then(|key| {
                let free = uses.get(&key) == Some(&1);
                nodes.get(&key).map(|node| (*node, free))
            }),
            _ => None,
        })
        .collect();
    for index in 0..edits.len() {
        let Some((node, true)) = removed[index] else {
            continue;
        };
        let mut ancestors = BTreeSet::new();
        let mut pending: Vec<&str> = node
            .hierarchies
            .values()
            .filter_map(|link| link.parent.as_deref())
            .collect();
        while let Some(id) = pending.pop() {
            if let Some(parent) = graph.graph_data().get(id)
                && ancestors.insert(id)
            {
                pending.extend(
                    parent
                        .hierarchies
                        .values()
                        .filter_map(|link| link.parent.as_deref()),
                );
            }
        }
        let target = removed[..index]
            .iter()
            .position(|r| r.is_some_and(|(parent, _)| ancestors.contains(parent.id.as_str())));
        if let Some(target) = target {
            let edit = edits.remove(index);
            edits.insert(target, edit);
            let entry = removed.remove(index);
            removed.insert(target, entry);
        }
    }
    let mut depths = BTreeMap::new();
    let mut visiting = BTreeSet::new();
    for run in edits.split_mut(|edit| !matches!(edit, CoreEdit::RemoveByKey { .. })) {
        // sort_by_cached_key is stable, preserving provider order at equal
        // depths. A missing key is a no-op remove with depth zero.
        run.sort_by_cached_key(|edit| {
            std::cmp::Reverse(
                edit_key(edit, context)
                    .and_then(|key| nodes.get(&key))
                    .map_or(0, |node| depth(&node.id, graph, &mut depths, &mut visiting)),
            )
        });
    }
}

/// A node a binding stamped, with its key and its `live_until`.
struct Stamped {
    type_name: String,
    key: Key,
    fields: Map<String, Value>,
    live_until: Option<i64>,
}

impl Stamped {
    fn remove(&self) -> CoreEdit {
        CoreEdit::RemoveByKey {
            type_name: self.type_name.clone(),
            key: self.fields.clone(),
        }
    }
}

/// Every keyed node stamped with `binding` as its `source`. A
/// `live_until` that isn't a time is treated as live: the commit that
/// wrote it already checked it.
fn stamped<D: Rules>(graph: &Graph<D>, binding: &str, context: &Context) -> Vec<Stamped> {
    graph
        .graph_data()
        .nodes()
        .values()
        .filter(|node| {
            node.domain_attributes.get("source").and_then(Value::as_str) == Some(binding)
        })
        .filter_map(|node| stamped_node(node, context))
        .collect()
}

fn stamped_node(node: &Node, context: &Context) -> Option<Stamped> {
    let entry = context.registry().node_types().get(&node.type_name)?;
    let declaration = &entry.declaration;
    let fields: Map<String, Value> = declaration
        .natural_key
        .iter()
        .map(|field| {
            [&node.payload, &node.domain_attributes]
                .into_iter()
                .find_map(|layer| layer.get(field))
                .map(|value| (field.clone(), value.clone()))
        })
        .collect::<Option<_>>()?;
    let key = canonical(&node.type_name, &declaration.natural_key, &fields)?;
    let live_until = declaration.live_until.as_deref().and_then(|attribute| {
        live_until(node.domain_attributes.get(attribute))
            .ok()
            .flatten()
    });
    Some(Stamped {
        type_name: node.type_name.clone(),
        key,
        fields,
        live_until,
    })
}

fn error_from_refusal(refusal: cardo_core::Refusal) -> Settled {
    let failure = refused(refusal);
    if failure.code == "stale_read" {
        Settled::Discarded {
            reason: failure.message,
        }
    } else {
        Settled::Error {
            code: failure.code,
            message: failure.message,
        }
    }
}

fn edit_refusal(refusal: &cardo_core::Refusal) -> bool {
    matches!(
        refusal,
        cardo_core::Refusal::InvalidCandidate { .. }
            | cardo_core::Refusal::SchemaRefused { .. }
            | cardo_core::Refusal::UnknownDeclaration { .. }
    )
}

fn stage_ingest<D: Rules>(
    graph: &Graph<D>,
    target: &Target,
    edits: Vec<CoreEdit>,
    origin: Origin,
    context: &Context,
) -> Result<cardo_core::graph::Stage<D::Edit>, (cardo_core::Refusal, Vec<CoreEdit>)> {
    graph
        .stage_ingest(target, edits, origin, context)
        .and_then(|mut stage| {
            if !stage.extension_checks().is_empty() {
                return Err((
                    cardo_core::Refusal::invalid(
                        "ingest_edit_refused",
                        "an ingest type may not declare a provider validate",
                    ),
                    stage.core_edits().to_vec(),
                ));
            }
            stage.extension_checks_passed();
            Ok(stage)
        })
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Quarantined {
    #[serde(rename = "type")]
    type_name: String,
    key: Map<String, Value>,
    error: Value,
    since_ms: i64,
    last_ms: i64,
    attempts: u64,
}

fn quarantine<D: Rules>(
    graph: &Graph<D>,
    binding: &str,
    context: &Context,
) -> BTreeMap<Key, Quarantined> {
    graph
        .graph_data()
        .get(&cursor_id(binding))
        .and_then(|node| node.payload.get("quarantine"))
        .and_then(|value| serde_json::from_value::<Vec<Quarantined>>(value.clone()).ok())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|entry| {
            let key = match context.registry().node_types().get(&entry.type_name) {
                Some(node_type) => canonical(
                    &entry.type_name,
                    &node_type.declaration.natural_key,
                    &entry.key,
                )?,
                None => (
                    entry.type_name.clone(),
                    serde_json::to_string(&entry.key).expect("key serialises"),
                ),
            };
            Some((key, entry))
        })
        .collect()
}

/// Connected components of touched nodes only. Edges include both the
/// incoming relationships and the pre-run relationships being replaced.
fn isolation_units<D: Rules>(
    edits: &[CoreEdit],
    graph: &Graph<D>,
    context: &Context,
) -> Vec<Vec<usize>> {
    let mut by_key: BTreeMap<Key, usize> = BTreeMap::new();
    let mut parents: Vec<usize> = (0..edits.len()).collect();
    fn root(parents: &mut [usize], index: usize) -> usize {
        if parents[index] != index {
            parents[index] = root(parents, parents[index]);
        }
        parents[index]
    }
    fn join(parents: &mut [usize], a: usize, b: usize) {
        let a = root(parents, a);
        let b = root(parents, b);
        parents[b] = a;
    }
    for (index, edit) in edits.iter().enumerate() {
        if let Some(key) = edit_key(edit, context)
            && let Some(previous) = by_key.insert(key, index)
        {
            join(&mut parents, index, previous);
        }
    }
    let by_id: BTreeMap<&str, usize> = graph
        .graph_data()
        .nodes()
        .values()
        .filter_map(|node| {
            let key = stamped_node(node, context)?.key;
            by_key.get(&key).map(|index| (node.id.as_str(), *index))
        })
        .collect();
    let keyed = |target: &KeyedTarget| {
        let declaration = &context
            .registry()
            .node_types()
            .get(&target.type_name)?
            .declaration;
        let key = canonical(&target.type_name, &declaration.natural_key, &target.key)?;
        by_key.get(&key).copied()
    };
    let mut edge = |index: usize, value: &Value| {
        let other = KeyedTarget::from_value(value)
            .as_ref()
            .and_then(&keyed)
            .or_else(|| value.as_str().and_then(|id| by_id.get(id).copied()));
        if let Some(other) = other {
            join(&mut parents, index, other);
        }
    };
    for (index, edit) in edits.iter().enumerate() {
        let (type_name, payload, domain) = match edit {
            CoreEdit::Upsert {
                type_name,
                payload,
                domain,
                hierarchies,
                ..
            } => {
                for target in hierarchies.values().flatten() {
                    edge(index, &json!(target));
                }
                (type_name, Some(payload), Some(domain))
            }
            CoreEdit::RemoveByKey { type_name, .. } => (type_name, None, None),
            _ => continue,
        };
        let schemas = [
            context
                .registry()
                .node_types()
                .get(type_name)
                .map(|e| &e.declaration.payload),
            context.registry().domain_attributes(type_name),
        ];
        for (schema, value) in schemas.into_iter().zip([payload, domain]) {
            if let (Some(schema), Some(value)) = (schema, value) {
                let mut value = value.clone();
                let _: Result<(), ()> = schema.reference_slots_mut(&mut value, &mut |value, _| {
                    edge(index, value);
                    Ok(())
                });
            }
        }
    }
    for node in graph.graph_data().nodes().values() {
        let Some(index) = by_id.get(node.id.as_str()).copied() else {
            continue;
        };
        for parent in node
            .hierarchies
            .values()
            .filter_map(|link| link.parent.as_ref())
        {
            edge(index, &json!(parent));
        }
        for (schema, value) in [
            (
                context
                    .registry()
                    .node_types()
                    .get(&node.type_name)
                    .map(|e| &e.declaration.payload),
                &node.payload,
            ),
            (
                context.registry().domain_attributes(&node.type_name),
                &node.domain_attributes,
            ),
        ] {
            if let Some(schema) = schema {
                for reference in schema.held_references(value) {
                    edge(index, &json!(reference.target));
                }
            }
        }
    }
    let mut units: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for index in 0..edits.len() {
        units
            .entry(root(&mut parents, index))
            .or_default()
            .push(index);
    }
    units.into_values().collect()
}
