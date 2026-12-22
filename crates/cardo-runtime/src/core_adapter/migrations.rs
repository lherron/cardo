//! Schema migrations when a node type changes. Every graph is checked together;
//! persistence is one commit per graph.
use super::*;
use cardo_core::{CoreEdit, graph_data::GraphData};

/// A Rust rewrite from the preceding schema version to the declared version.
pub type Migration = Arc<dyn Fn(Value) -> Result<Value, DispatchFailure> + Send + Sync>;
type Prepared<E> = Vec<(String, Stage<E>)>;

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// Register the Rust migration of `type_name` from the version before the
    /// declared one. A module's worker supplies its own migrations instead,
    /// including chains through older versions ([`WorkerCall::migrate`]).
    pub fn migration(&mut self, type_name: &str, migration: Migration) {
        self.migration_step(type_name, None, migration);
    }

    /// Register a Rust migration of `type_name` from schema version `from`, so
    /// steps can chain through several versions. `None` means the version
    /// before the declared one.
    pub fn migration_step(&mut self, type_name: &str, from: Option<u64>, migration: Migration) {
        self.migrations.insert((type_name.into(), from), migration);
    }

    pub(super) fn unavailable(&self) -> Value {
        let mut counts = BTreeMap::<String, usize>::new();
        let context = self.context();
        for graph in self.graphs.values() {
            for node in graph.graph_data().nodes().values() {
                if context
                    .registry()
                    .node_type(&node.type_name, node.schema_version)
                    .is_none()
                {
                    *counts.entry(node.type_name.clone()).or_default() += 1;
                }
            }
        }
        json!(counts)
    }

    fn rewrite(
        &self,
        type_name: &str,
        from: u64,
        to: u64,
        payload: Value,
        worker: Option<&WorkerInstance>,
    ) -> Option<Result<Value, DispatchFailure>> {
        if let Some(worker) = worker {
            let mut call = worker.call.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(answer) = call.migrate(type_name, from, payload.clone(), self.timeout) {
                return Some(answer);
            }
        }
        let migration = self
            .migrations
            .get(&(type_name.into(), Some(from)))
            .or_else(|| {
                (from.checked_add(1) == Some(to))
                    .then(|| self.migrations.get(&(type_name.into(), None)))
                    .flatten()
            });
        migration.map(|m| {
            crate::guard::guarded("migration", || m(payload))
                .map_err(|p| p.refusal("migration", crate::guard::Effect::None))?
        })
    }

    fn migration_edits(
        &self,
        data: &GraphData,
        context: &Context,
        reload: Option<&str>,
        replacement: Option<&WorkerInstance>,
    ) -> Result<Vec<CoreEdit>, DispatchFailure> {
        let registry = context.registry();
        let old = self.registry.snapshot();
        let mut edits = Vec::new();
        for node in data.nodes().values() {
            let Some(entry) = registry.node_types().get(&node.type_name) else {
                continue;
            };
            if let Some(provider) = reload
                && (entry.provider != provider
                    || (old.node_types().get(&node.type_name) == Some(entry)
                        && old.domain_attributes(&node.type_name)
                            == registry.domain_attributes(&node.type_name)))
            {
                continue;
            }
            let target = entry.declaration.schema_version;
            if node.schema_version == target {
                // Reload checks the new schema even when it keeps the version.
                if reload.is_some()
                    && let Err(error) = registry.check_node(
                        &node.id,
                        &node.type_name,
                        target,
                        &node.payload,
                        Some(&node.domain_attributes),
                    )
                {
                    return Err(self.type_refusal(
                        "type_change_needs_version",
                        &node.type_name,
                        context,
                        &error.to_string(),
                    ));
                }
                continue;
            }
            let worker = if reload == Some(entry.provider.as_str()) {
                replacement
            } else {
                self.workers.get(&entry.provider)
            };
            let mut payload = node.payload.clone();
            let mut version = node.schema_version;
            let mut missing = false;
            while version < target {
                match self.rewrite(&node.type_name, version, target, payload.clone(), worker) {
                    Some(Ok(next)) => payload = next,
                    Some(Err(error)) => return Err(node_failure(&node.id, error)),
                    None => {
                        missing = true;
                        break;
                    }
                }
                version += 1;
            }
            if missing || version != target {
                if reload == Some(entry.provider.as_str()) {
                    return Err(self.type_refusal(
                        "type_change_strands_nodes",
                        &node.type_name,
                        context,
                        "no complete migration chain reaches the declared version",
                    ));
                }
                // Cold admission keeps unavailable content; a partial chain
                // never rewrites a node part-way.
                continue;
            }
            registry
                .check_node(
                    &node.id,
                    &node.type_name,
                    target,
                    &payload,
                    Some(&node.domain_attributes),
                )
                .map_err(|e| node_failure(&node.id, refused(e)))?;
            edits.push(CoreEdit::MigratePayload {
                id: node.id.clone(),
                from_version: node.schema_version,
                to_version: target,
                payload,
            });
        }
        Ok(edits)
    }

    fn type_refusal(
        &self,
        code: &str,
        type_name: &str,
        context: &Context,
        why: &str,
    ) -> DispatchFailure {
        let entry = &context.registry().node_types()[type_name];
        let mut ids = Vec::new();
        let mut count = 0;
        for (graph_id, graph) in &self.graphs {
            for node in graph
                .graph_data()
                .nodes()
                .values()
                .filter(|n| n.type_name == type_name)
            {
                let fails = if code == "type_change_strands_nodes" {
                    node.schema_version != entry.declaration.schema_version
                } else {
                    context
                        .registry()
                        .check_node(
                            &node.id,
                            type_name,
                            entry.declaration.schema_version,
                            &node.payload,
                            Some(&node.domain_attributes),
                        )
                        .is_err()
                };
                if fails {
                    count += 1;
                    if ids.len() < 10 {
                        ids.push(json!({"graph": graph_id, "id": node.id}));
                    }
                }
            }
        }
        let fix = if code == "type_change_needs_version" {
            "raise schema_version and declare a migration, or keep a schema every stored node passes"
        } else {
            "declare a migration for each old version, or remove the old nodes first"
        };
        let message = format!("{type_name}: {count} stored nodes: {why}");
        DispatchFailure {
            code: code.into(),
            message: message.clone(),
            details: json!({"type": type_name, "count": count, "ids": ids, "fix": fix,
                "violations": [{"path": format!("node_type:{type_name}"), "rule": code,
                    "message": message, "fix": fix, "type": type_name, "count": count, "ids": ids}]}),
        }
    }

    pub(super) fn open_saved_graph(
        &self,
        data: GraphData,
        policy: HistoryPolicy,
        rebuildable: bool,
    ) -> Result<(Graph<D>, Option<Stage<D::Edit>>), DispatchFailure> {
        let context = self.context();
        let edits = self.migration_edits(&data, &context, None, None)?;
        if edits.is_empty() {
            let mut graph = if rebuildable {
                Graph::create_rebuildable((self.rules)(), data.graph_id(), policy)
            } else {
                Graph::create((self.rules)(), data.graph_id(), policy)
            };
            graph.set_validator(self.graph_validator.clone());
            graph.load(data, &context).map_err(refused)?;
            return Ok((graph, None));
        }
        let (graph, stage) = crate::guard::guarded("migration", || {
            Graph::open_migrating(
                (self.rules)(),
                data,
                policy,
                rebuildable,
                edits,
                &context,
                self.graph_validator.clone(),
            )
        })
        .map_err(|p| p.refusal("migration", crate::guard::Effect::None))?
        .map_err(refused)?;
        let stage = self.check_migration_stage(graph.graph_id(), stage, None, None)?;
        Ok((graph, Some(stage)))
    }

    pub(super) fn prepare_migrations(
        &self,
        context: &Context,
        reload: Option<&str>,
        replacement: Option<&WorkerInstance>,
    ) -> Result<Prepared<D::Edit>, DispatchFailure> {
        let mut prepared = Vec::new();
        for (id, graph) in &self.graphs {
            let stage = (|| {
                let edits =
                    self.migration_edits(graph.graph_data(), context, reload, replacement)?;
                if edits.is_empty() {
                    return Ok(None);
                }
                let stage = crate::guard::guarded("migration", || {
                    graph.stage_migrations(
                        edits,
                        Origin::new("registry.migrate", "kernel"),
                        context,
                    )
                })
                .map_err(|p| p.refusal("migration", crate::guard::Effect::None))?
                .map_err(refused)?;
                self.check_migration_stage(id, stage, reload, replacement)
                    .map(Some)
            })()
            .map_err(|mut error: DispatchFailure| {
                error.details["graph"] = json!(id);
                error
            })?;
            let Some(stage) = stage else {
                continue;
            };
            prepared.push((id.clone(), stage));
        }
        Ok(prepared)
    }

    fn check_migration_stage(
        &self,
        id: &str,
        mut stage: Stage<D::Edit>,
        provider: Option<&str>,
        replacement: Option<&WorkerInstance>,
    ) -> Result<Stage<D::Edit>, DispatchFailure> {
        for node_id in stage.extension_checks() {
            let node = stage.candidate().get(node_id).expect("checked node");
            let worker = if provider == Some(node.provider.as_str()) {
                replacement
            } else {
                self.workers.get(&node.provider)
            }
            .ok_or_else(|| failure("worker_unknown", &node.provider))?;
            let mut call = worker.call.lock().unwrap_or_else(|p| p.into_inner());
            let answer = call.call(
                "validate",
                json!({"document_id": id,
                "generation": stage.generation(), "node": node.as_ref()}),
                self.timeout,
            );
            call.finished();
            let reply = answer?;
            if reply != json!({"valid": true}) {
                return Err(failure("extension_validation_refused", node_id));
            }
        }
        stage.extension_checks_passed();
        Ok(stage)
    }

    pub(super) fn commit_migrations(
        &mut self,
        prepared: Prepared<D::Edit>,
        context: &Context,
        changes: &mut Vec<AdapterChange>,
    ) -> Result<(), DispatchFailure> {
        for (id, stage) in prepared {
            let graph = self.graphs.get_mut(&id).expect("prepared graph");
            // The complete check phase has passed for every graph. An I/O
            // failure here cannot be a refused reload that keeps serving.
            let receipt = graph
                .commit(stage, context)
                .unwrap_or_else(|e| panic!("migration persistence failed for {id}: {e}"));
            changes.push(Self::change(
                ChangeKind::Receipt,
                Some(graph),
                Some(json!(receipt)),
                None,
            ));
        }
        Ok(())
    }
}

fn node_failure(id: &str, mut error: DispatchFailure) -> DispatchFailure {
    error.message = format!("migration of node {id}: {}", error.message);
    error.details["node"] = json!(id);
    if let Some(violations) = error.details["violations"].as_array_mut() {
        for violation in violations {
            violation["path"] = json!(format!(
                "node:{id}:{}",
                violation["path"].as_str().unwrap_or("")
            ));
            violation["message"] = json!(format!(
                "node {id}: {}",
                violation["message"].as_str().unwrap_or("migration failed")
            ));
        }
    } else {
        error.details["violations"] = json!([{ "path": format!("node:{id}"), "rule": error.code,
            "message": error.message, "fix": "fix the migration for this node, then reload" }]);
    }
    error
}
