//! Ingest runs on the core adapter (ingest spec §3, §4, §7): the provider
//! call leaves the owner outside the write lane, and only its commit enters
//! the lane, fenced on the binding's cursor node.

mod bindings;
mod commit;
mod edits;
mod index;

pub(super) use index::Index;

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

fn invalid(error: serde_json::Error) -> DispatchFailure {
    failure("invalid_input", &error.to_string())
}

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// The ingest bindings' recorded failures, for the kernel's health view.
    pub fn ingest_diagnostics(&self) -> crate::ingest::Diagnostics {
        self.ingest.diagnostics()
    }

    /// Wakes a binding from any thread, as a source's supervisor does (ingest
    /// spec §4).
    pub fn ingest_waker(&self) -> IngestWaker {
        self.ingest.waker()
    }

    /// Read the cursor, then call the provider on its own thread, outside
    /// the write lane (§3.3 steps 1–2). The answer returns to the owner.
    pub(super) fn start_run(&mut self, key: &BindingKey, changes: &mut Vec<AdapterChange>) {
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
            // A pass's page: a fresh read of the next key range
            // (projections v1 §2.1).
            RunKind::Page(page) => input["resync"] = json!({"page": page}),
            // Until it catches up, a reporting binding is told the target
            // it sampled, or that it has none yet (projections v1 §5).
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

    /// The owner's notified poll: posted wakes, the safety-net schedule, provider
    /// answers, and ingest commits the lane was handed to.
    pub(super) fn poll_ingest(&mut self) -> Vec<AdapterChange> {
        let mut changes = Vec::new();
        self.poll_source_updates(&mut changes);
        for key in self.ingest.posted_wakes() {
            self.wake_binding(&key, &mut changes);
        }
        let wall = crate::clock::millis((self.clock)());
        // A due binding keeps its backoff and asks for no step;
        // only a real wake resets them.
        for key in self.ingest.due(Instant::now(), wall) {
            if self.ingest.due_wake(&key) {
                self.start_run(&key, &mut changes);
            }
        }
        // Drain only runs already completed before this turn; finish_run spawns
        // follow-up runs, and looping while try_recv() can starve client
        // requests on the owner's input channel under load.
        let ready: Vec<_> = self.ingest_runs.1.try_iter().collect();
        for run in ready {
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
        if !self.ingest_runs.1.is_empty() {
            self.ingest.waker().notify_owner();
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
        let index = self.take_index(&key.0);
        let settled = self.commit_run(run, &index, changes);
        self.ingest_indexes.insert(key.0.clone(), index);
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

    /// The earliest pending `live_until` among a binding's nodes, which the
    /// poll tick wakes it at (projections v1 §4).
    pub(super) fn refresh_sweep(&mut self, key: &BindingKey) {
        let index = self.take_index(&key.0);
        let at = index
            .next_deadline(&key.1)
            .filter(|_| !broken("skip_sweep"));
        self.ingest_indexes.insert(key.0.clone(), index);
        self.ingest.sweep_at(key, at);
    }

    /// The graph's index as the graph is now; empty when it isn't open. The
    /// caller puts it back.
    fn take_index(&mut self, graph_id: &str) -> Index {
        let mut index = self.ingest_indexes.remove(graph_id).unwrap_or_default();
        let context = self.context();
        match self.graphs.get(graph_id) {
            Some(graph) => index.refresh(graph.graph_data().nodes(), &context),
            None => index = Index::default(),
        }
        index
    }

    /// A rebuildable graph's `bootstrapping` flag (projections v1 §5):
    /// true until every binding has answered `caught_up: true` since its
    /// last attach or reset. Only a graph whose every binding's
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

    /// Every change of the flag is a `document.bootstrapping` event,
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
}
