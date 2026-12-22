//! Admission and supervision of a source-backed ingest binding.

use super::*;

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

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    pub(in crate::core_adapter) fn dispatch_ingest(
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
        // again from this attach.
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
    pub(in crate::core_adapter) fn wake_ingest(
        &mut self,
        reloaded: Option<&str>,
        changes: &mut Vec<AdapterChange>,
    ) {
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

    pub(in crate::core_adapter) fn stop_graph_sources(&mut self, graph_id: &str) {
        self.sources.retain(|(graph, _), _| graph != graph_id);
    }

    pub(in crate::core_adapter) fn stop_provider_sources(&mut self, provider: &str) {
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

    pub(super) fn poll_source_updates(&mut self, changes: &mut Vec<AdapterChange>) {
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

    pub(super) fn wake_binding(&mut self, key: &BindingKey, changes: &mut Vec<AdapterChange>) {
        if self.ingest.wake(key) {
            self.start_run(key, changes);
        }
    }

    pub(super) fn binding_status(&self, key: &BindingKey) -> Option<Value> {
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

    /// The bindings whose source is another kernel, from their declarations
    /// rather than from node data.
    pub(in crate::core_adapter) fn app_feed_declarations(&self) -> Value {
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
}
