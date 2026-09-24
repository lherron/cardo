//! Core documents and operation bindings on the existing service owner.
//! The adapter is synchronous; its only extension boundary is `WorkerCall`.

use crate::service::*;
use cardo_core::document::{Document, Domain, HistoryPolicy, Origin};
use cardo_core::doms::Node;
use cardo_core::persist::{self, FileStore, Format};
use cardo_core::{Context, Fence, ProviderDeclarations, Receipt, Refusal, Registry, Target};
use cardo_execution::worker::{WorkerAbort, WorkerBackend};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// One replaceable, bounded extension call. The process backend kills a timed
/// out child; the owner discards its staged candidate on every error.
pub trait WorkerCall: Send {
    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure>;
    fn shutdown(&mut self);
    fn abort_handle(&self) -> Option<WorkerAbort> {
        None
    }
}

impl<T: WorkerBackend> WorkerCall for T {
    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        self.call_bounded(operation, input, timeout)
            .map_err(|e| DispatchFailure {
                code: e.code,
                message: e.message,
                details: e.details,
            })
    }
    fn shutdown(&mut self) {
        WorkerBackend::shutdown(self);
    }
    fn abort_handle(&self) -> Option<WorkerAbort> {
        WorkerBackend::abort_pid(self).map(|pid| WorkerAbort { pid })
    }
}

/// A Rust handler runs on the owner after the document fence and input schema
/// checks. It reads the document and proposes edits; the adapter alone commits.
pub struct OperationBinding<D: Domain> {
    pub name: String,
    pub provider: String,
    pub handler: Box<
        dyn Fn(&Document<D>, &Context, Value) -> Result<OperationResult<D::Edit>, Refusal> + Send,
    >,
}

pub struct OperationResult<E> {
    pub value: Value,
    pub edits: Option<Vec<E>>,
}

impl<E> OperationResult<E> {
    pub fn read(value: Value) -> Self {
        Self { value, edits: None }
    }
    pub fn write(value: Value, edits: Vec<E>) -> Self {
        Self {
            value,
            edits: Some(edits),
        }
    }
}

/// Product composition supplies its domain and a strict decoder for worker
/// proposed edits. No domain vocabulary is compiled into this crate.
pub struct CoreAdapter<D: Domain + Send + 'static>
where
    D::Edit: Send,
{
    documents: BTreeMap<String, Document<D>>,
    registry: Registry,
    domain: Arc<dyn Fn() -> D + Send + Sync>,
    decode_edits: Arc<dyn Fn(Value) -> Result<Vec<D::Edit>, Refusal> + Send + Sync>,
    bindings: BTreeMap<String, OperationBinding<D>>,
    workers: BTreeMap<String, Box<dyn WorkerCall>>,
    timeout: Duration,
    format: Option<Format>,
    explicit_paths: BTreeMap<String, PathBuf>,
    explicit_documents: BTreeSet<String>,
    current_command: Option<CommandId>,
    active_call: Arc<Mutex<Option<(CommandId, WorkerAbort, Arc<AtomicBool>)>>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenArgs {
    document_id: String,
    #[serde(default)]
    history: Option<HistoryPolicy>,
    #[serde(default)]
    source: Option<PathBuf>,
    durability: Durability,
}
#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
enum Durability {
    ExplicitSave {
        #[serde(default)]
        path: Option<PathBuf>,
    },
    PerCommit {
        path: PathBuf,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IdArgs {
    document_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProposedBatch {
    fence: Fence,
    generation: u64,
    edits: Value,
    value: Value,
}
#[derive(Serialize)]
struct Snapshot<'a> {
    fence: cardo_core::WholeDocumentFence,
    generation: u64,
    nodes: Vec<&'a Node>,
}

impl<D: Domain + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    pub fn new(
        domain: impl Fn() -> D + Send + Sync + 'static,
        decode_edits: impl Fn(Value) -> Result<Vec<D::Edit>, Refusal> + Send + Sync + 'static,
        timeout: Duration,
    ) -> Self {
        Self {
            documents: BTreeMap::new(),
            registry: Registry::new(),
            domain: Arc::new(domain),
            decode_edits: Arc::new(decode_edits),
            bindings: BTreeMap::new(),
            workers: BTreeMap::new(),
            timeout,
            format: None,
            explicit_paths: BTreeMap::new(),
            explicit_documents: BTreeSet::new(),
            current_command: None,
            active_call: Arc::new(Mutex::new(None)),
        }
    }
    pub fn with_format(mut self, format: Format) -> Self {
        self.format = Some(format);
        self
    }

    pub fn bind(&mut self, binding: OperationBinding<D>) -> Result<(), DispatchFailure> {
        if self.bindings.contains_key(&binding.name) {
            return Err(failure("duplicate_operation", &binding.name));
        }
        self.bindings.insert(binding.name.clone(), binding);
        Ok(())
    }
    pub fn worker(&mut self, provider: impl Into<String>, worker: Box<dyn WorkerCall>) {
        self.workers.insert(provider.into(), worker);
    }
    pub fn discovery(&self) -> Value {
        json!(
            self.registry
                .snapshot()
                .operations()
                .iter()
                .map(|(name, entry)| json!({
                    "name": name, "provider": entry.provider, "input": entry.declaration.input,
                    "output": entry.declaration.output
                }))
                .collect::<Vec<_>>()
        )
    }
    /// The same declarations supply agent tool names and input schemas.
    pub fn agent_tools(&self) -> Value {
        self.discovery()
    }

    fn readback(document: &Document<D>) -> DocumentReadback {
        let nodes: Vec<&Node> = document
            .doms()
            .nodes()
            .values()
            .map(AsRef::as_ref)
            .collect();
        DocumentReadback {
            document_id: document.document_id().into(),
            session_token: document.session().into(),
            revision: document.revision(),
            authored: Ok(json!({"nodes": nodes})),
            current: true,
        }
    }
    fn change(
        kind: ChangeKind,
        document: Option<&Document<D>>,
        detail: Option<Value>,
        generation: Option<u64>,
    ) -> AdapterChange {
        AdapterChange {
            kind,
            document: document.map(Self::readback),
            persistence: None,
            registry_generation: generation,
            job: None,
            detail,
        }
    }
    fn document(&self, id: &str) -> Result<&Document<D>, DispatchFailure> {
        self.documents
            .get(id)
            .ok_or_else(|| failure("document_unknown", id))
    }
    fn check_target(&self, id: &str, target: &Target) -> Result<(), DispatchFailure> {
        let current = self.document(id)?.fence();
        if let Target::Fence(Fence::WholeDocument(expected)) = target {
            if expected.document_id != current.document_id {
                return Err(failure("document_id_mismatch", id));
            }
            if expected.session != current.session {
                return Err(failure("stale_session", id));
            }
            if expected.revision != current.revision {
                return Err(failure("stale_revision", id));
            }
        }
        Ok(())
    }
    fn target(
        fence: Option<&TargetFence>,
        arguments: &mut Value,
    ) -> Result<(String, Target), DispatchFailure> {
        if let Some(fence) = fence {
            let id = fence
                .document_id
                .clone()
                .ok_or_else(|| failure("document_id_required", "guarded command"))?;
            let session = fence
                .session_token
                .clone()
                .ok_or_else(|| failure("session_required", "guarded command"))?;
            let revision = fence
                .expected_revision
                .ok_or_else(|| failure("revision_required", "guarded command"))?;
            if arguments
                .get("document_id")
                .is_some_and(|v| v.as_str() != Some(&id))
            {
                return Err(failure(
                    "cross_document_batch",
                    "argument and fence document differ",
                ));
            }
            if let Some(map) = arguments.as_object_mut() {
                map.remove("document_id");
            }
            return Ok((
                id.clone(),
                Target::Fence(Fence::WholeDocument(cardo_core::WholeDocumentFence {
                    document_id: id,
                    session,
                    revision,
                })),
            ));
        }
        let map = arguments
            .as_object_mut()
            .ok_or_else(|| failure("invalid_input", "arguments must be an object"))?;
        let id = map
            .remove("document_id")
            .and_then(|v| v.as_str().map(str::to_owned))
            .ok_or_else(|| failure("document_id_required", "current target needs document_id"))?;
        let target = map
            .remove("target")
            .ok_or_else(|| failure("target_required", "current must be explicit"))?;
        if target != Value::String("current".into()) {
            return Err(failure("invalid_target", "use a guarded fence or current"));
        }
        Ok((id, Target::Current))
    }
    fn context(&self) -> Context {
        self.registry.context()
    }
    fn call_worker(
        &mut self,
        provider: &str,
        operation: &str,
        input: Value,
    ) -> Result<Value, DispatchFailure> {
        let worker = self
            .workers
            .get_mut(provider)
            .ok_or_else(|| failure("worker_unknown", provider))?;
        let cancelled = Arc::new(AtomicBool::new(false));
        if let (Some(id), Some(abort)) = (self.current_command, worker.abort_handle()) {
            *self.active_call.lock().expect("active call lock") =
                Some((id, abort, cancelled.clone()));
        }
        let result = worker.call(operation, input, self.timeout);
        *self.active_call.lock().expect("active call lock") = None;
        if cancelled.load(Ordering::SeqCst) {
            return Err(failure("cancelled", "worker call cancelled"));
        }
        result
    }
    fn check_stage(
        &mut self,
        stage: &mut cardo_core::Stage<D::Edit>,
        document_id: &str,
    ) -> Result<(), DispatchFailure> {
        if stage.extension_checks().is_empty() {
            return Ok(());
        }
        let checks: Vec<_> = stage.extension_checks().iter().cloned().collect();
        for id in checks {
            let node = stage
                .candidate()
                .get(&id)
                .ok_or_else(|| failure("extension_check_missing", &id))?;
            let reply = self.call_worker(&node.provider, "validate", json!({
                "document_id": document_id, "generation": stage.generation(), "node": node.as_ref()
            }))?;
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Check {
                valid: bool,
            }
            let check: Check = serde_json::from_value(reply)
                .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
            if !check.valid {
                return Err(failure("extension_validation_refused", &id));
            }
        }
        stage.extension_checks_passed();
        Ok(())
    }
    fn commit_edits(
        &mut self,
        id: &str,
        target: Target,
        edits: Vec<D::Edit>,
        operation: &str,
    ) -> Result<Receipt, DispatchFailure> {
        let context = self.context();
        let mut stage = self
            .document(id)?
            .stage(&target, edits, Origin::new(operation, "runtime"), &context)
            .map_err(refused)?;
        self.check_stage(&mut stage, id)?;
        let context = self.context();
        self.documents
            .get_mut(id)
            .expect("checked document")
            .commit(stage, &context)
            .map_err(refused)
    }
    fn dispatch_inner(
        &mut self,
        command_id: CommandId,
        fence: Option<TargetFence>,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.current_command = Some(command_id);
        let result = self.dispatch_command(fence, command);
        self.current_command = None;
        result
    }
    fn dispatch_command(
        &mut self,
        fence: Option<TargetFence>,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let KernelCommand {
            operation,
            mut arguments,
            persistence: _,
        } = command;
        let mut changes = Vec::new();
        let value = match operation.as_str() {
            "document.open" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "open is not guarded"));
                }
                let args: OpenArgs = serde_json::from_value(arguments)
                    .map_err(|e| failure("invalid_input", &e.to_string()))?;
                if self.documents.contains_key(&args.document_id) {
                    return Err(failure("document_open", "already open"));
                }
                let policy = args.history.unwrap_or(HistoryPolicy::Full);
                let mut document = if let Some(source) = &args.source {
                    let format = self
                        .format
                        .as_ref()
                        .ok_or_else(|| failure("format_required", "open from file"))?;
                    let doms = persist::load(source, format).map_err(refused)?;
                    if doms.document_id() != args.document_id {
                        return Err(failure(
                            "document_id_mismatch",
                            "file and open argument differ",
                        ));
                    }
                    Document::open((self.domain)(), doms, policy, &self.context())
                        .map_err(refused)?
                } else {
                    Document::create((self.domain)(), &args.document_id, policy)
                };
                match args.durability {
                    Durability::ExplicitSave { path } => {
                        self.explicit_documents.insert(args.document_id.clone());
                        if let Some(path) = path.or(args.source) {
                            self.explicit_paths.insert(args.document_id.clone(), path);
                        }
                    }
                    Durability::PerCommit { path } => {
                        let format = self
                            .format
                            .clone()
                            .ok_or_else(|| failure("format_required", "per-commit document"))?;
                        document.set_store(Some(Box::new(FileStore::new(path, format))));
                    }
                }
                let value = json!(document.fence());
                changes.push(Self::change(
                    ChangeKind::DocumentOpened,
                    Some(&document),
                    None,
                    None,
                ));
                self.documents.insert(args.document_id, document);
                value
            }
            "document.close" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "close is not guarded"));
                }
                let args: IdArgs = serde_json::from_value(arguments)
                    .map_err(|e| failure("invalid_input", &e.to_string()))?;
                let document = self
                    .documents
                    .remove(&args.document_id)
                    .ok_or_else(|| failure("document_unknown", &args.document_id))?;
                self.explicit_paths.remove(&args.document_id);
                self.explicit_documents.remove(&args.document_id);
                changes.push(Self::change(
                    ChangeKind::DocumentClosed,
                    Some(&document),
                    None,
                    None,
                ));
                json!({"document_id": args.document_id})
            }
            "registry.enable" | "registry.reload" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "registry change is not guarded"));
                }
                let declarations = ProviderDeclarations::from_json(&arguments).map_err(refused)?;
                let snapshot = if operation == "registry.enable" {
                    self.registry.enable(declarations)
                } else {
                    self.registry.reload(declarations)
                }
                .map_err(refused)?;
                changes.push(Self::change(
                    ChangeKind::RegistryChanged,
                    None,
                    None,
                    Some(snapshot.generation()),
                ));
                json!({"generation": snapshot.generation()})
            }
            "registry.disable" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "registry change is not guarded"));
                }
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Disable {
                    provider: String,
                }
                let args: Disable = serde_json::from_value(arguments)
                    .map_err(|e| failure("invalid_input", &e.to_string()))?;
                let snapshot = self.registry.disable(&args.provider).map_err(refused)?;
                changes.push(Self::change(
                    ChangeKind::RegistryChanged,
                    None,
                    None,
                    Some(snapshot.generation()),
                ));
                json!({"generation": snapshot.generation()})
            }
            "registry.discover" => {
                if fence.is_some() || arguments != json!({}) {
                    return Err(failure(
                        "invalid_input",
                        "discovery takes no arguments or fence",
                    ));
                }
                self.discovery()
            }
            "document.save" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "save is not guarded"));
                }
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Save {
                    document_id: String,
                    #[serde(default)]
                    path: Option<PathBuf>,
                }
                let args: Save = serde_json::from_value(arguments)
                    .map_err(|e| failure("invalid_input", &e.to_string()))?;
                if !self.explicit_documents.contains(&args.document_id) {
                    return Err(failure("save_mode", "document is not explicit-save"));
                }
                let format = self
                    .format
                    .as_ref()
                    .ok_or_else(|| failure("format_required", "save"))?;
                let path = args
                    .path
                    .or_else(|| self.explicit_paths.get(&args.document_id).cloned())
                    .ok_or_else(|| failure("save_path_required", "no save path"))?;
                persist::save(self.document(&args.document_id)?.doms(), &path, format)
                    .map_err(refused)?;
                self.explicit_paths
                    .insert(args.document_id.clone(), path.clone());
                json!({"document_id": args.document_id, "path": path})
            }
            _ => {
                let (id, target) = Self::target(fence.as_ref(), &mut arguments)?;
                self.check_target(&id, &target)?;
                if operation == "ids.provision" {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Provision {
                        count: usize,
                        #[serde(default)]
                        prefix: Option<String>,
                    }
                    let args: Provision = serde_json::from_value(arguments)
                        .map_err(|e| failure("invalid_input", &e.to_string()))?;
                    let ids = self
                        .documents
                        .get_mut(&id)
                        .expect("checked document")
                        .provision(args.count, args.prefix.as_deref());
                    json!({"ids": ids})
                } else if operation == "trial.begin" {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Begin {
                        edits: Value,
                    }
                    let args: Begin = serde_json::from_value(arguments)
                        .map_err(|e| failure("invalid_input", &e.to_string()))?;
                    let edits = (self.decode_edits)(args.edits).map_err(refused)?;
                    let context = self.context();
                    let trial_id = self
                        .documents
                        .get_mut(&id)
                        .expect("checked document")
                        .trial_begin(
                            &target,
                            edits,
                            Origin::new("trial.begin", "runtime"),
                            &context,
                        )
                        .map_err(refused)?;
                    json!({"trial_id": trial_id})
                } else if operation == "trial.apply" {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Apply {
                        trial_id: String,
                    }
                    let args: Apply = serde_json::from_value(arguments)
                        .map_err(|e| failure("invalid_input", &e.to_string()))?;
                    let context = self.context();
                    let mut stage = self
                        .document(&id)?
                        .trial_stage(&args.trial_id, &target, &context)
                        .map_err(refused)?;
                    self.check_stage(&mut stage, &id)?;
                    let context = self.context();
                    let receipt = self
                        .documents
                        .get_mut(&id)
                        .expect("checked document")
                        .commit(stage, &context)
                        .map_err(refused)?;
                    changes.push(Self::change(
                        ChangeKind::Receipt,
                        Some(self.document(&id)?),
                        Some(json!(receipt)),
                        None,
                    ));
                    json!(receipt)
                } else if operation == "trial.discard" {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Discard {
                        trial_id: String,
                    }
                    let args: Discard = serde_json::from_value(arguments)
                        .map_err(|e| failure("invalid_input", &e.to_string()))?;
                    self.documents
                        .get_mut(&id)
                        .expect("checked document")
                        .trial_discard(&args.trial_id)
                        .map_err(refused)?;
                    json!({"trial_id": args.trial_id})
                } else if operation == "document.undo" || operation == "document.redo" {
                    if arguments != json!({}) {
                        return Err(failure("invalid_input", "unknown history arguments"));
                    }
                    let context = self.context();
                    let doc = self.documents.get_mut(&id).expect("checked document");
                    let receipt = if operation == "document.undo" {
                        doc.undo(&target, "runtime", &context)
                    } else {
                        doc.redo(&target, "runtime", &context)
                    }
                    .map_err(refused)?;
                    changes.push(Self::change(
                        ChangeKind::Receipt,
                        Some(doc),
                        Some(json!(receipt)),
                        None,
                    ));
                    json!(receipt)
                } else {
                    let context = self.context();
                    let entry = context
                        .registry()
                        .require_operation(&operation)
                        .map_err(refused)?;
                    let provider = entry.provider.clone();
                    entry
                        .declaration
                        .input
                        .check(&arguments, "input")
                        .map_err(|v| failure("input_schema", &format!("{v:?}")))?;
                    if let Some(binding) = self.bindings.get(&operation) {
                        if binding.provider != provider {
                            return Err(failure("provider_mismatch", &operation));
                        }
                        let result = (binding.handler)(self.document(&id)?, &context, arguments)
                            .map_err(refused)?;
                        entry
                            .declaration
                            .output
                            .check(&result.value, "output")
                            .map_err(|v| failure("output_schema", &format!("{v:?}")))?;
                        if let Some(edits) = result.edits {
                            let receipt = self.commit_edits(&id, target, edits, &operation)?;
                            changes.push(Self::change(
                                ChangeKind::Receipt,
                                Some(self.document(&id)?),
                                Some(json!(receipt)),
                                None,
                            ));
                        }
                        result.value
                    } else {
                        let doc = self.document(&id)?;
                        let snapshot = Snapshot {
                            fence: doc.fence(),
                            generation: context.generation(),
                            nodes: doc.doms().nodes().values().map(AsRef::as_ref).collect(),
                        };
                        let reply = self.call_worker(
                            &provider,
                            &operation,
                            json!({"snapshot": snapshot, "arguments": arguments}),
                        )?;
                        let proposed: ProposedBatch = serde_json::from_value(reply)
                            .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
                        entry
                            .declaration
                            .output
                            .check(&proposed.value, "output")
                            .map_err(|v| failure("output_schema", &format!("{v:?}")))?;
                        if proposed.generation != context.generation() {
                            return Err(failure(
                                "registry_generation_moved",
                                "worker proposal generation differs",
                            ));
                        }
                        let proposal_target = Target::Fence(proposed.fence);
                        if matches!(target, Target::Fence(_)) && proposal_target != target {
                            return Err(failure("stale_target", "worker proposal fence differs"));
                        }
                        self.check_target(&id, &proposal_target)?;
                        let edits = (self.decode_edits)(proposed.edits).map_err(refused)?;
                        let receipt = self.commit_edits(&id, proposal_target, edits, &operation)?;
                        changes.push(Self::change(
                            ChangeKind::Receipt,
                            Some(self.document(&id)?),
                            Some(json!(receipt)),
                            None,
                        ));
                        proposed.value
                    }
                }
            }
        };
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded { value }),
            changes,
            shutdown_persistence: None,
        })
    }
}

impl<D: Domain + Send + 'static> DispatchAdapter for CoreAdapter<D>
where
    D::Edit: Send,
{
    fn interrupt_handle(&self) -> Option<Arc<dyn Fn(CommandId) -> bool + Send + Sync>> {
        let active = self.active_call.clone();
        Some(Arc::new(move |id| {
            let active = active.lock().expect("active call lock");
            if let Some((running, abort, cancelled)) = active.as_ref()
                && *running == id
            {
                cancelled.store(true, Ordering::SeqCst);
                let _ = abort.kill();
                return true;
            }
            false
        }))
    }
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: json!({}),
            }),
            changes: vec![],
            shutdown_persistence: Some(ShutdownPersistence::NotSaved),
        })
    }
    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch_inner(id, None, command)
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        fence: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch_inner(id, Some(fence), command)
    }
    fn complete_work(
        &mut self,
        _: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Err(failure("unexpected_work", "core adapter has no async work"))
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Err(failure(
            "not_cancellable",
            "blocking worker call already settled",
        ))
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            documents: self
                .documents
                .iter()
                .map(|(id, doc)| (id.clone(), Self::readback(doc)))
                .collect(),
            persistence: None,
            registry_generation: self.registry.generation(),
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        for worker in self.workers.values_mut() {
            worker.shutdown();
        }
        Ok(vec![])
    }
}

fn failure(code: &str, message: &str) -> DispatchFailure {
    DispatchFailure {
        code: code.into(),
        message: message.into(),
        details: json!({}),
    }
}
fn refused(error: Refusal) -> DispatchFailure {
    let code = match &error {
        Refusal::Guard { rule, .. } => *rule,
        Refusal::InvalidCandidate { rule, .. } => rule.as_str(),
        Refusal::UnknownDeclaration { .. } => "unknown_declaration",
        Refusal::ActivationRefused { .. } => "activation_refused",
        Refusal::SchemaRefused { .. } => "schema_refused",
        Refusal::Persistence { rule, .. } => rule,
    };
    failure(code, &error.to_string())
}
