//! Wire routing, built-in host operations and the application catalogue.

use super::*;

/// A module's status row lists every operation it provides, its programs'
/// included (wire 3.11): discovery names each one's `module`.
fn list_provided(status: &mut Value, discovery: &Value) {
    for key in ["dirs", "modules"] {
        if let Some(rows) = status[key].as_array_mut() {
            list_provided_rows(rows, discovery);
        }
    }
}

/// [`list_provided`] on module rows alone.
pub(crate) fn list_provided_rows(rows: &mut [Value], discovery: &Value) {
    let mut provided: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for op in discovery["operations"].as_array().into_iter().flatten() {
        if let (Some(module), Some(name)) = (op["module"].as_str(), op["name"].as_str()) {
            provided.entry(module).or_default().insert(name);
        }
    }
    for row in rows {
        let Some(more) = row["name"].as_str().and_then(|name| provided.get(name)) else {
            continue;
        };
        let mut names: BTreeSet<String> = row["operations"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|op| op.as_str().map(str::to_owned))
            .collect();
        names.extend(more.iter().map(|name| (*name).to_owned()));
        row["operations"] = json!(names);
    }
}

const KERNEL_PROVIDER: &str = "kernel";

/// The names of the operations the kernel host serves itself.
pub(crate) fn kernel_operation_names() -> Vec<String> {
    kernel_operations().into_iter().map(|op| op.name).collect()
}

pub(super) fn kernel_operations() -> Vec<OperationDeclaration> {
    let empty = json!({"kind": "object", "fields": {}});
    let load = json!({"kind": "object", "required": ["path"], "fields": {"path": {"kind": "string",
        "description": "The module directory's absolute path on the kernel's filesystem."}}});
    let unload = json!({"kind": "object", "required": ["name"], "fields": {"name": {"kind": "string",
        "description": "The loaded module's name, its module.json name."}}});
    let reload = json!({"kind": "object", "fields": {"name": {"kind": "string",
        "description": "One loaded module's name; every loaded module when left out."}}});
    let mut operations: Vec<OperationDeclaration> = [
        ("call.list", empty.clone(), "list the independent calls running"),
        ("call.cancel", json!({"kind":"object","required":["call"],"fields":{"call":{"kind":"string","description":"The running call id."}}}), "cancel a running independent call and wait for its worker to exit"),
        (
            "kernel.load",
            load,
            "load a module of types, handlers, programs and guides into this kernel, and load it again at every start",
        ),
        (
            "kernel.unload",
            unload,
            "stop loading a module: its calls finish, its programs stop, its operations leave discovery and its graphs close, saved",
        ),
        (
            "kernel.reload",
            reload,
            "apply what changed in the loaded modules now, as the watcher does: changed declarations, handlers and guides by one registry reload, changed programs by restarting them; nothing changed is a no-op that says so",
        ),
    ]
    .into_iter()
    .map(|(name, input, description)| {
        serde_json::from_value(json!({"name": name, "input": input, "output": {"kind": "json"},
            "fences": "none", "effect": if name == "call.list" { "read" } else { "write" }, "description": description}))
        .expect("a kernel operation declaration")
    })
    .collect();
    operations.extend(
        [
            (
                "kernel.status",
                "read",
                "this kernel's record, generation, modules, graphs and services",
            ),
            (
                "kernel.health",
                "read",
                "each service's state, the programs and feeds, and handler panics",
            ),
            (
                "kernel.stop",
                "write",
                "shut down in order; answers before the wire closes",
            ),
        ]
        .into_iter()
        .map(|(name, effect, description)| {
            serde_json::from_value(
                json!({"name": name, "input": empty, "output": {"kind": "json"},
            "fences": "none", "effect": effect, "description": description}),
            )
            .expect("a kernel operation declaration")
        }),
    );
    operations
}

impl AppRouter {
    fn unfenced(&self, name: &str) -> Option<&Unfenced> {
        self.unfenced.iter().find(|u| u.declaration.name == name)
    }

    fn default_client(&self) -> Option<KernelClient> {
        match &self.owners {
            Owners::One { client, .. } => Some(client.clone()),
            Owners::Routed(router) => {
                let name = router.default()?;
                router.select(&name, None, ConnectionId::HOST).ok()
            }
        }
    }

    fn owner_client(&self, name: &str) -> Option<KernelClient> {
        match &self.owners {
            Owners::One { client, .. } => Some(client.clone()),
            Owners::Routed(router) => router.select(name, None, ConnectionId::HOST).ok(),
        }
    }

    /// The graphs that only the kernel's own code writes, of the owner that
    /// `client` speaks to.
    fn app_written(&self, client: Option<KernelClient>) -> BTreeSet<String> {
        client
            .and_then(|client| self.shared.owner_of(&client))
            .map(|owner| owner.app_written.clone())
            .unwrap_or_default()
    }

    fn status(&self) -> Value {
        let app_written = self.app_written(self.default_client());
        // `dirs` and `dirs_failed` keep their split until protocol 4.
        // `modules` lists every module that serves, a refused edit beside
        // it as `refused_edit`; `modules_failed` only those that serve
        // nothing (wire 3.10).
        let loaded = self.dirs.as_ref().map(|d| d.status());
        let list = |key: &str| loaded.as_ref().map_or(json!([]), |s| s[key].clone());
        let mut status = json!({
            "mount": self.setup.mount,
            "pid": std::process::id(),
            "protocol": {"major": wire3::PROTOCOL.0, "minor": wire3::PROTOCOL.1},
            "owners": self.list().into_iter().map(|o| o.name).collect::<Vec<_>>(),
            "dirs": list("loaded"),
            "dirs_failed": list("failed"),
            "modules": list("modules"),
            "modules_failed": list("modules_failed"),
            "ignored": self.dirs.as_ref().map_or(json!([]), |d| json!(d.ignored())),
            "changes": loaded.as_ref().map_or(json!({"hot": null, "warm": null}), |s| s["changes"].clone()),
            "services": self.health.services(),
            "stop": self.stop_fix.as_ref().map_or(json!({"supported":true}),
                |fix| json!({"supported":false,"fix":fix})),
            "graphs": self.default_client().and_then(|c| c.inspect_discovery().ok().flatten())
                .map(|d| d["graphs"].as_array().into_iter().flatten().filter_map(Value::as_str)
                    .map(|g| json!({"graph":g,"app_written":app_written.contains(g)})).collect::<Vec<_>>())
                .unwrap_or_default(),
        });
        if let Some(client) = self.default_client() {
            status["incarnation"] = json!(client.host_incarnation());
            if let Ok(Some(discovery)) = client.inspect_discovery() {
                status["generation"] = discovery["generation"].clone();
                list_provided(&mut status, &discovery);
            }
        }
        let mut unavailable = BTreeMap::<String, u64>::new();
        for owner in self.list().into_iter().filter(|owner| owner.started) {
            if let Ok(client) = self.select(&owner.name, None, ConnectionId::HOST)
                && let Ok(Some(metadata)) = client.inspect_discovery()
                && let Some(counts) = metadata["unavailable"].as_object()
            {
                for (type_name, count) in counts {
                    *unavailable.entry(type_name.clone()).or_default() +=
                        count.as_u64().unwrap_or(0);
                }
            }
        }
        status["unavailable"] = json!(unavailable);
        status["feeds"] = self.health()["feeds"].clone();
        if let Value::Object(extra) = &*self
            .status
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
        {
            for (key, value) in extra {
                status[key] = value.clone();
            }
        }
        if let (Some(dirs), Some(record)) = (&self.dirs, status.get_mut("record"))
            && record.is_object()
        {
            let records = json!(dirs.records());
            record["dirs"] = records.clone();
            record["modules"] = records;
        }
        // The cold level's last change is this incarnation's start (§3.6).
        status["changes"]["cold"] = json!({"at": status["record"]["started_at"],
            "outcome": "started", "incarnation": status["incarnation"], "violations": []});
        status
    }

    fn health(&self) -> Value {
        let services = self.health.services();
        let client = self.default_client();
        let mut feeds = client
            .as_ref()
            .and_then(|client| send(client, "ingest.status", json!({})).ok())
            .map_or(json!([]), |status| status["bindings"].clone());
        if let Some(owner) = client.and_then(|client| self.shared.owner_of(&client)) {
            owner.ingest_diagnostics.enrich(&mut feeds);
        }
        let ok = services
            .iter()
            .all(|s| s.state != crate::service::ServiceState::Failed);
        json!({
            "ok": ok,
            "services": services,
            "programs": self.dirs.as_ref().map(|d| d.programs()).unwrap_or_default(),
            "feeds": feeds,
            "handler_panics": cardo_runtime::guard::panics(),
        })
    }
}

impl AppRouter {
    /// One unfenced call, under its declared idempotency key when it has
    /// one: a done key answers its stored result, a refusal releases the
    /// key, and a panic keeps it uncertain, since an unfenced handler's
    /// effect is unknown (`docs/cardo-lattice-v1.md` §9.1).
    fn call_unfenced(
        &self,
        unfenced: &Unfenced,
        args: &Value,
        caller: Option<&Value>,
        owner: Option<&str>,
    ) -> Result<Value, wire3::Refusal> {
        let name = unfenced.declaration.name.as_str();
        let key = unfenced
            .declaration
            .idempotency
            .as_ref()
            .and_then(|declared| {
                Some(IdempotencyKey {
                    scope: name.to_string(),
                    key: args.get(&declared.field)?.as_str()?.to_owned(),
                    horizon: Duration::from_secs(declared.horizon_s),
                })
            });
        let command = uuid::Uuid::new_v4();
        if let Some(key) = &key {
            let keyed = |code: &str, message: &str, fix: &str| wire3::Refusal {
                code: code.into(),
                message: message.into(),
                details: json!({"operation": key.scope, "key": key.key, "violations": [{
                    "path": "", "rule": code, "message": message, "fix": fix}]}),
            };
            match self.keys().claim(key, command, Instant::now()) {
                Claim::Perform => {}
                Claim::Done(CommandOutcome::Succeeded { value }) => return Ok(value),
                Claim::Done(_) => {}
                Claim::InFlight => {
                    return Err(keyed(
                        "idempotency_in_flight",
                        "a live call holds this idempotency key",
                        "wait for that call to answer, then repeat",
                    ));
                }
                Claim::Uncertain => {
                    return Err(keyed(
                        "idempotency_uncertain",
                        "this idempotency key's call has an unknown outcome",
                        "read back what the call would have changed before deciding to call again with a new key",
                    ));
                }
            }
        }
        // The owner can stop after the wire resolved it. The handler has not
        // run, so a failed selection releases the key.
        let selected = guard::guarded(name, || match owner {
            Some(owner) => self.select(owner, None, ConnectionId::HOST).map(Some),
            None => Ok(self.default_client()),
        })
        .unwrap_or_else(|panic| Err(panic.refusal(name, Effect::None)));
        let client = match selected {
            Ok(client) => client,
            Err(refusal) => {
                if let Some(key) = &key {
                    let outcome = CommandOutcome::Refused {
                        failure: refusal.clone(),
                    };
                    self.keys().settle(key, command, &outcome, Instant::now());
                }
                return Err(refusal);
            }
        };
        cardo_store::managed::begin_call();
        let call_store = self.store.as_ref().map(cardo_store::Store::for_call);
        let (answer, outcome) = match guard::guarded(name, || {
            let registry = Some(self.shared.snapshot());
            let call = Call {
                caller,
                args,
                client: client.as_ref(),
                store: call_store.as_ref(),
                registry,
            };
            let value =
                (unfenced.handler)(&call).map_err(|failure| failure_refusal(&failure, ""))?;
            unfenced
                .declaration
                .output
                .check(&value, "output")
                .map_err(|v| {
                    let mut failure = cardo_runtime::core_adapter::output_refused(v);
                    if unfenced.declaration.effect.is_write() {
                        failure.details["effect"] = json!("unknown");
                    }
                    failure
                })?;
            Ok::<Value, wire3::Refusal>(value)
        }) {
            Ok(Ok(value)) => (Ok(value.clone()), CommandOutcome::Succeeded { value }),
            Ok(Err(mut refusal)) => {
                if cardo_store::managed::call_wrote() {
                    refusal.details["effect"] = json!("unknown");
                }
                (
                    Err(refusal.clone()),
                    CommandOutcome::Refused { failure: refusal },
                )
            }
            Err(panic) => {
                let refusal = panic.refusal(name, Effect::Unknown);
                (
                    Err(refusal.clone()),
                    CommandOutcome::Uncertain { failure: refusal },
                )
            }
        };
        if let Some(key) = &key {
            self.keys().settle(key, command, &outcome, Instant::now());
        }
        answer
    }

    /// `kernel.load` and `kernel.unload` (§3.8).
    fn directory(&self, name: &str, args: &Value) -> Result<Value, wire3::Refusal> {
        let Some(dirs) = &self.dirs else {
            return Err(failure_refusal(
                &Failure::new(
                    "load_unsupported",
                    "a kernel with an owner router does not load modules",
                    "load the module into a kernel with one owner",
                ),
                "",
            ));
        };
        let kernel = wire3::Refusal {
            code: "invalid_input".into(),
            message: format!("{name} takes one string argument"),
            details: json!({}),
        };
        let commands: Arc<dyn crate::parts::DirectoryCommands> = match &self.owners {
            Owners::One { client, .. } => Arc::new(client.clone()),
            Owners::Routed(_) => self.shared.clone(),
        };
        let client = commands.as_ref();
        let answer = if name == "kernel.load" {
            let Some(path) = args["path"].as_str() else {
                return Err(kernel);
            };
            dirs.load_at_run_time(client, std::path::Path::new(path))
        } else if name == "kernel.reload" {
            dirs.reload(client, args["name"].as_str())
        } else {
            let Some(dir) = args["name"].as_str() else {
                return Err(kernel);
            };
            dirs.unload(client, dir)
        };
        answer.map_err(crate::dir::Refused::into_wire)
    }

    fn keys(&self) -> std::sync::MutexGuard<'_, Keys> {
        self.keys
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

impl OwnerRouter for AppRouter {
    fn list(&self) -> Vec<OwnerInfo> {
        match &self.owners {
            Owners::One { name, .. } => vec![OwnerInfo {
                name: name.clone(),
                started: true,
                attached: None,
            }],
            Owners::Routed(router) => router.list(),
        }
    }

    fn select(
        &self,
        name: &str,
        label: Option<&str>,
        conn: ConnectionId,
    ) -> Result<KernelClient, wire3::Refusal> {
        let client = match &self.owners {
            Owners::One {
                name: own, client, ..
            } if own == name => Ok(client.clone()),
            Owners::One { name: own, .. } => Err(wire3::Refusal {
                code: "owner_unknown".into(),
                message: format!("unknown owner {name}"),
                details: json!({"owners": [own]}),
            }),
            Owners::Routed(router) => router.select(name, label, conn),
        }?;
        let mut known = self.known_graphs.lock().unwrap_or_else(|p| p.into_inner());
        if known.get(name) != Some(&client.host_incarnation()) {
            if let Ok(Some(discovery)) = client.inspect_discovery()
                && let Some(directory) = discovery["graphs_directory"].as_str()
            {
                crate::graph_layout::remember(
                    self.setup.graphs.parent().unwrap_or(&self.setup.graphs),
                    matches!(&self.owners, Owners::One { .. }),
                    name,
                    Path::new(directory),
                )
                .map_err(|e| DispatchFailure {
                    code: "graph_layout_write_failed".into(),
                    message: e.to_string(),
                    details: json!({"fix":"make the instance state directory writable"}),
                })?;
            }
            known.insert(name.into(), client.host_incarnation());
        }
        Ok(client)
    }

    fn release(&self, conn: ConnectionId) {
        if let Owners::Routed(router) = &self.owners {
            router.release(conn);
        }
    }

    fn default(&self) -> Option<String> {
        match &self.owners {
            Owners::One { name, .. } => Some(name.clone()),
            Owners::Routed(router) => router.default(),
        }
    }

    fn provider_name(&self) -> &str {
        KERNEL_PROVIDER
    }

    fn host_operations(&self) -> Vec<OperationDeclaration> {
        let mut operations = kernel_operations();
        operations.extend(self.unfenced.iter().map(|u| u.declaration.clone()));
        if let Owners::Routed(router) = &self.owners {
            operations.extend(router.host_operations());
        }
        operations
    }

    fn host_provider(&self, name: &str) -> String {
        if name.starts_with("kernel.") || name.starts_with("call.") {
            return KERNEL_PROVIDER.into();
        }
        if let Some(unfenced) = self.unfenced(name) {
            return unfenced.provider.clone();
        }
        match &self.owners {
            Owners::Routed(router) => router.host_provider(name),
            Owners::One { .. } => KERNEL_PROVIDER.into(),
        }
    }

    fn host_op(
        &self,
        conn: ConnectionId,
        name: &str,
        args: &Value,
    ) -> Result<Value, wire3::Refusal> {
        self.host_op_with_caller(conn, name, args, None)
    }

    fn caller(&self, request: &wire3::CallerRequest<'_>) -> Option<Value> {
        self.caller.as_ref().map_or_else(
            || {
                request
                    .module
                    .map(|module| json!(module))
                    .or_else(|| request.envelope.get("caller").cloned())
            },
            |admit| admit(request),
        )
    }

    fn app_catalog(&self) -> Result<Option<Value>, wire3::Refusal> {
        Ok(Some(self.shared.catalog()))
    }
    fn host_op_with_caller(
        &self,
        conn: ConnectionId,
        name: &str,
        args: &Value,
        caller: Option<&Value>,
    ) -> Result<Value, wire3::Refusal> {
        self.host_op_for_owner(conn, None, name, args, caller)
    }
    fn host_op_for_owner(
        &self,
        conn: ConnectionId,
        owner: Option<&str>,
        name: &str,
        args: &Value,
        caller: Option<&Value>,
    ) -> Result<Value, wire3::Refusal> {
        match name {
            "call.list" => return Ok(self.calls.list()),
            "call.cancel" => return self.calls.cancel(args["call"].as_str().unwrap_or("")),
            "kernel.status" => return Ok(self.status()),
            "kernel.health" => return Ok(self.health()),
            "kernel.stop" => {
                return match &self.stop_fix {
                    Some(fix) => Err(Failure::new(
                        "stop_unsupported",
                        "this kernel cannot be stopped over the wire",
                        fix,
                    )
                    .refusal("")),
                    None => Ok(json!({"stopping": true})),
                };
            }
            "kernel.load" | "kernel.unload" | "kernel.reload" => {
                return self.directory(name, args);
            }
            _ => {}
        }
        if let Some(unfenced) = self.unfenced(name) {
            if let Err(violations) = unfenced.declaration.input.check(args, "input") {
                let violations: Vec<Value> = violations
                    .iter()
                    .map(|v| json!({"path": v.path, "rule": v.rule, "message": v.message,
                        "fix": v.fix.clone().unwrap_or_else(|| json!(
                            "send input that matches the operation's input schema in registry.discover"))}))
                    .collect();
                return Err(wire3::Refusal {
                    code: "invalid_input".into(),
                    message: format!("{name}'s input does not match its schema"),
                    details: json!({"violations": violations}),
                });
            }
            return self.call_unfenced(unfenced, args, caller, owner);
        }
        match &self.owners {
            Owners::Routed(router) => router.host_op_with_caller(conn, name, args, caller),
            Owners::One { .. } => Err(wire3::Refusal {
                code: "unknown_operation".into(),
                message: name.into(),
                details: json!({}),
            }),
        }
    }

    fn host_answered(&self, conn: ConnectionId, name: &str) {
        if name == "kernel.stop" && self.stop_fix.is_none() {
            self.calls.close(None);
            let _ = self.stop.send("kernel.stop".into());
        } else if let Owners::Routed(router) = &self.owners {
            router.host_answered(conn, name);
        }
    }

    fn graph_metadata(&self, owner: &str) -> Value {
        let mut metadata = match &self.owners {
            Owners::Routed(router) => router.graph_metadata(owner),
            Owners::One { .. } => json!({}),
        };
        for graph in self.app_written(self.owner_client(owner)) {
            metadata[graph] = json!({"app_written":true});
        }
        metadata
    }
    fn admit_graph_write(&self, owner: &str, graph: &str) -> Result<(), wire3::Refusal> {
        if self.app_written(self.owner_client(owner)).contains(graph) {
            return Err(Failure::new(
                "graph_read_only",
                format!("{graph} is app-written"),
                "the kernel writes this graph itself; use its declared operations",
            )
            .refusal("graph"));
        }
        match &self.owners {
            Owners::Routed(router) => router.admit_graph_write(owner, graph),
            Owners::One { .. } => Ok(()),
        }
    }
    fn current_graph(&self, name: &str) -> Option<Current> {
        match &self.owners {
            Owners::Routed(router) => router.current_graph(name),
            Owners::One { current, .. } => current.clone(),
        }
    }

    fn ledger_sources(&self, name: &str) -> LedgerSources {
        match &self.owners {
            Owners::Routed(router) => router.ledger_sources(name),
            Owners::One { ledger, .. } => ledger.clone(),
        }
    }
}

/// A refusal on the wire from a [`Failure`], with its fix as the one
/// violation's fix (§6.2).
fn failure_refusal(failure: &Failure, path: &str) -> wire3::Refusal {
    failure.refusal(path)
}

/// The router as `wire3::bind_routed` takes it, shared with the kernel.
pub(super) struct Shared(pub(super) Arc<AppRouter>);

impl OwnerRouter for Shared {
    fn list(&self) -> Vec<OwnerInfo> {
        self.0.list()
    }
    fn select(
        &self,
        name: &str,
        label: Option<&str>,
        conn: ConnectionId,
    ) -> Result<KernelClient, wire3::Refusal> {
        self.0.select(name, label, conn)
    }
    fn release(&self, conn: ConnectionId) {
        self.0.release(conn)
    }
    fn default(&self) -> Option<String> {
        OwnerRouter::default(&*self.0)
    }
    fn provider_name(&self) -> &str {
        KERNEL_PROVIDER
    }
    fn host_operations(&self) -> Vec<OperationDeclaration> {
        self.0.host_operations()
    }
    fn host_provider(&self, name: &str) -> String {
        self.0.host_provider(name)
    }
    fn caller(&self, request: &wire3::CallerRequest<'_>) -> Option<Value> {
        self.0.caller(request)
    }
    fn app_catalog(&self) -> Result<Option<Value>, wire3::Refusal> {
        self.0.app_catalog()
    }
    fn host_op_for_owner(
        &self,
        conn: ConnectionId,
        owner: Option<&str>,
        name: &str,
        args: &Value,
        caller: Option<&Value>,
    ) -> Result<Value, wire3::Refusal> {
        self.0.host_op_for_owner(conn, owner, name, args, caller)
    }
    fn host_op_with_caller(
        &self,
        conn: ConnectionId,
        name: &str,
        args: &Value,
        caller: Option<&Value>,
    ) -> Result<Value, wire3::Refusal> {
        self.0.host_op_with_caller(conn, name, args, caller)
    }
    fn host_op(
        &self,
        conn: ConnectionId,
        name: &str,
        args: &Value,
    ) -> Result<Value, wire3::Refusal> {
        self.0.host_op(conn, name, args)
    }
    fn host_answered(&self, conn: ConnectionId, name: &str) {
        self.0.host_answered(conn, name)
    }
    fn graph_metadata(&self, owner: &str) -> Value {
        self.0.graph_metadata(owner)
    }
    fn admit_graph_write(&self, owner: &str, graph: &str) -> Result<(), wire3::Refusal> {
        self.0.admit_graph_write(owner, graph)
    }
    fn current_graph(&self, name: &str) -> Option<Current> {
        self.0.current_graph(name)
    }
    fn ledger_sources(&self, name: &str) -> LedgerSources {
        OwnerRouter::ledger_sources(&*self.0, name)
    }
}
