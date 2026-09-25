//! Core documents and operation bindings on the existing service owner.
//! Extension calls leave the owner through a per-document write lane.

pub use crate::operation::OperationBinding;
use crate::operation::OperationBindings;
use crate::service::*;
use cardo_core::document::{Document, Domain, HistoryPolicy, Origin, Stage};
use cardo_core::doms::Node;
use cardo_core::persist::{self, FileStore, Format};
use cardo_core::{Context, Fence, ProviderDeclarations, Refusal, Registry, Target};
use cardo_execution::worker::{WorkerAbort, WorkerBackend};
use crossbeam_channel::Sender;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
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
    bindings: OperationBindings<Document<D>, Context, OperationResult<D::Edit>, Refusal>,
    workers: BTreeMap<String, Arc<Mutex<Box<dyn WorkerCall>>>>,
    timeout: Duration,
    format: Option<Format>,
    explicit_paths: BTreeMap<String, PathBuf>,
    explicit_documents: BTreeSet<String>,
    active_call: Arc<Mutex<BTreeMap<CommandId, (WorkerAbort, Arc<AtomicBool>)>>>,
    pending: BTreeMap<WorkId, Pending<D::Edit>>,
    lanes: BTreeMap<String, CommandId>,
    queued: BTreeMap<String, VecDeque<WorkId>>,
    completion: Option<Sender<WorkCompletion>>,
}

enum Pending<E> {
    Queued {
        document_id: String,
        command_id: CommandId,
        fence: Option<TargetFence>,
        command: KernelCommand,
    },
    Operation {
        document_id: String,
        target: Target,
        operation: String,
        generation: u64,
        output: cardo_core::Schema,
    },
    Check {
        document_id: String,
        stage: Stage<E>,
        checks: Vec<String>,
        index: usize,
        value: Option<Value>,
    },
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
            bindings: OperationBindings::default(),
            workers: BTreeMap::new(),
            timeout,
            format: None,
            explicit_paths: BTreeMap::new(),
            explicit_documents: BTreeSet::new(),
            active_call: Arc::new(Mutex::new(BTreeMap::new())),
            pending: BTreeMap::new(),
            lanes: BTreeMap::new(),
            queued: BTreeMap::new(),
            completion: None,
        }
    }
    pub fn with_format(mut self, format: Format) -> Self {
        self.format = Some(format);
        self
    }

    pub fn bind(
        &mut self,
        binding: OperationBinding<Document<D>, Context, OperationResult<D::Edit>, Refusal>,
    ) -> Result<(), DispatchFailure> {
        self.bindings
            .bind(binding)
            .map_err(|duplicate| failure("duplicate_operation", &duplicate.0))
    }
    pub fn worker(&mut self, provider: impl Into<String>, worker: Box<dyn WorkerCall>) {
        self.workers
            .insert(provider.into(), Arc::new(Mutex::new(worker)));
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
    fn worker_request(
        &mut self,
        command_id: CommandId,
        provider: &str,
        operation: &str,
        input: Value,
        pending: Pending<D::Edit>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if !self.workers.contains_key(provider) {
            return Err(failure("worker_unknown", provider));
        }
        let work = WorkRequest {
            work_id: uuid::Uuid::new_v4(),
            command_id,
            kind: "core.worker".into(),
            input: json!({"provider": provider, "operation": operation, "input": input}),
            fence: None,
        };
        self.pending.insert(work.work_id, pending);
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Pending(work),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn check_request(
        &mut self,
        command_id: CommandId,
        document_id: String,
        stage: Stage<D::Edit>,
        checks: Vec<String>,
        index: usize,
        value: Option<Value>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let id = &checks[index];
        let node = stage
            .candidate()
            .get(id)
            .ok_or_else(|| failure("extension_check_missing", id))?;
        let provider = node.provider.clone();
        let input = json!({"document_id": document_id, "generation": stage.generation(), "node": node.as_ref()});
        self.worker_request(
            command_id,
            &provider,
            "validate",
            input,
            Pending::Check {
                document_id,
                stage,
                checks,
                index,
                value,
            },
        )
    }
    fn commit_stage(
        &mut self,
        command_id: CommandId,
        id: &str,
        mut stage: Stage<D::Edit>,
        value: Option<Value>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let checks: Vec<_> = stage.extension_checks().iter().cloned().collect();
        if !checks.is_empty() {
            return self.check_request(command_id, id.into(), stage, checks, 0, value);
        }
        stage.extension_checks_passed();
        let context = self.context();
        let receipt = self
            .documents
            .get_mut(id)
            .expect("checked document")
            .commit(stage, &context)
            .map_err(refused)?;
        let receipt_value = json!(receipt);
        let change = Self::change(
            ChangeKind::Receipt,
            Some(self.document(id)?),
            Some(receipt_value.clone()),
            None,
        );
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: value.unwrap_or(receipt_value),
            }),
            changes: vec![change],
            shutdown_persistence: None,
        })
    }
    fn stage_edits(
        &mut self,
        command_id: CommandId,
        id: &str,
        target: Target,
        edits: Vec<D::Edit>,
        operation: &str,
        value: Value,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let context = self.context();
        let stage = self
            .document(id)?
            .stage(&target, edits, Origin::new(operation, "runtime"), &context)
            .map_err(refused)?;
        self.commit_stage(command_id, id, stage, Some(value))
    }
    fn release_lane(&mut self, id: &str) {
        self.lanes.remove(id);
        if let Some(queue) = self.queued.get_mut(id) {
            if let Some(work_id) = queue.pop_front()
                && let Some(Pending::Queued { command_id, .. }) = self.pending.get(&work_id)
            {
                let command_id = *command_id;
                self.lanes.insert(id.into(), command_id);
                if let Some(sender) = &self.completion {
                    let _ = sender.send(WorkCompletion {
                        work_id,
                        command_id,
                        result: Ok(Value::Null),
                    });
                }
            }
            if queue.is_empty() {
                self.queued.remove(id);
            }
        }
    }
    fn complete_core_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let pending = self
            .pending
            .remove(&completion.work_id)
            .ok_or_else(|| failure("unexpected_work", "work is no longer pending"))?;
        match pending {
            Pending::Queued { fence, command, .. } => {
                self.dispatch_inner(completion.command_id, fence, command)
            }
            Pending::Operation {
                document_id,
                target,
                operation,
                generation,
                output,
                ..
            } => {
                let reply = completion.result?;
                if generation != self.registry.generation() {
                    return Err(failure(
                        "registry_generation_moved",
                        "provider generation changed during operation",
                    ));
                }
                let proposed: ProposedBatch = serde_json::from_value(reply)
                    .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
                output
                    .check(&proposed.value, "output")
                    .map_err(|v| failure("output_schema", &format!("{v:?}")))?;
                if proposed.generation != generation {
                    return Err(failure(
                        "registry_generation_moved",
                        "worker proposal generation differs",
                    ));
                }
                let proposal_target = Target::Fence(proposed.fence);
                if matches!(target, Target::Fence(_)) && proposal_target != target {
                    return Err(failure("stale_target", "worker proposal fence differs"));
                }
                self.check_target(&document_id, &proposal_target)?;
                let edits = (self.decode_edits)(proposed.edits).map_err(refused)?;
                self.stage_edits(
                    completion.command_id,
                    &document_id,
                    proposal_target,
                    edits,
                    &operation,
                    proposed.value,
                )
            }
            Pending::Check {
                document_id,
                mut stage,
                checks,
                index,
                value,
            } => {
                let reply = completion.result?;
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Check {
                    valid: bool,
                }
                let check: Check = serde_json::from_value(reply)
                    .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
                if !check.valid {
                    return Err(failure("extension_validation_refused", &checks[index]));
                }
                if index + 1 < checks.len() {
                    return self.check_request(
                        completion.command_id,
                        document_id,
                        stage,
                        checks,
                        index + 1,
                        value,
                    );
                }
                stage.extension_checks_passed();
                let context = self.context();
                let receipt = self
                    .documents
                    .get_mut(&document_id)
                    .expect("checked document")
                    .commit(stage, &context)
                    .map_err(refused)?;
                let receipt_value = json!(receipt);
                let change = Self::change(
                    ChangeKind::Receipt,
                    Some(self.document(&document_id)?),
                    Some(receipt_value.clone()),
                    None,
                );
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: value.unwrap_or(receipt_value),
                    }),
                    changes: vec![change],
                    shutdown_persistence: None,
                })
            }
        }
    }
    fn dispatch_inner(
        &mut self,
        command_id: CommandId,
        fence: Option<TargetFence>,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let document_id = fence
            .as_ref()
            .and_then(|f| f.document_id.clone())
            .or_else(|| {
                command
                    .arguments
                    .get("document_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            });
        if let Some(id) = document_id.as_ref()
            && self
                .lanes
                .get(id)
                .is_some_and(|active| *active != command_id)
        {
            let work = WorkRequest {
                work_id: uuid::Uuid::new_v4(),
                command_id,
                kind: "core.queued".into(),
                input: Value::Null,
                fence: None,
            };
            self.pending.insert(
                work.work_id,
                Pending::Queued {
                    document_id: id.clone(),
                    command_id,
                    fence,
                    command,
                },
            );
            self.queued
                .entry(id.clone())
                .or_default()
                .push_back(work.work_id);
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Pending(work),
                changes: vec![],
                shutdown_persistence: None,
            });
        }
        let result = self.dispatch_command(command_id, fence, command);
        if let Some(id) = document_id {
            match &result {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(_),
                    ..
                }) => {
                    self.lanes.insert(id, command_id);
                }
                _ if self.lanes.get(&id) == Some(&command_id) => self.release_lane(&id),
                _ => {}
            }
        }
        result
    }
    fn dispatch_command(
        &mut self,
        command_id: CommandId,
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
                // Name the operation before reading a target, so an unknown
                // name refuses as unknown rather than as a missing document.
                let built_in = matches!(
                    operation.as_str(),
                    "ids.provision"
                        | "trial.begin"
                        | "trial.apply"
                        | "trial.discard"
                        | "document.undo"
                        | "document.redo"
                );
                if !built_in {
                    self.context()
                        .registry()
                        .require_operation(&operation)
                        .map_err(refused)?;
                }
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
                    let stage = self
                        .document(&id)?
                        .trial_stage(&args.trial_id, &target, &context)
                        .map_err(refused)?;
                    return self.commit_stage(command_id, &id, stage, None);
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
                        let document = self
                            .documents
                            .get_mut(&id)
                            .ok_or_else(|| failure("document_not_open", &id))?;
                        let result =
                            (binding.handler)(document, &context, arguments).map_err(refused)?;
                        entry
                            .declaration
                            .output
                            .check(&result.value, "output")
                            .map_err(|v| failure("output_schema", &format!("{v:?}")))?;
                        if let Some(edits) = result.edits {
                            return self.stage_edits(
                                command_id,
                                &id,
                                target,
                                edits,
                                &operation,
                                result.value,
                            );
                        }
                        result.value
                    } else {
                        let doc = self.document(&id)?;
                        let snapshot = Snapshot {
                            fence: doc.fence(),
                            generation: context.generation(),
                            nodes: doc.doms().nodes().values().map(AsRef::as_ref).collect(),
                        };
                        return self.worker_request(
                            command_id,
                            &provider,
                            &operation,
                            json!({"snapshot": snapshot, "arguments": arguments}),
                            Pending::Operation {
                                document_id: id,
                                target,
                                operation: operation.clone(),
                                generation: context.generation(),
                                output: entry.declaration.output.clone(),
                            },
                        );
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
    fn cancelled_command_outcome(&self) -> CommandOutcome {
        CommandOutcome::Refused {
            failure: failure("cancelled", "worker call cancelled"),
        }
    }
    fn start_work(
        &mut self,
        work: WorkRequest,
        completion: Sender<WorkCompletion>,
        _: &dyn WorkExecutor,
    ) -> Result<(), ExecutorFailure> {
        self.completion = Some(completion.clone());
        if work.kind == "core.queued" {
            return Ok(());
        }
        let provider = work.input["provider"].as_str().expect("internal provider");
        let operation = work.input["operation"]
            .as_str()
            .expect("internal operation")
            .to_owned();
        let input = work.input["input"].clone();
        let worker = self.workers.get(provider).expect("checked worker").clone();
        let active = self.active_call.clone();
        let timeout = self.timeout;
        thread::spawn(move || {
            let mut worker = worker.lock().expect("worker lock");
            let cancelled = Arc::new(AtomicBool::new(false));
            if let Some(abort) = worker.abort_handle() {
                active
                    .lock()
                    .expect("active call lock")
                    .insert(work.command_id, (abort, cancelled.clone()));
            }
            let mut result = worker.call(&operation, input, timeout);
            if cancelled.load(Ordering::SeqCst) {
                result = Err(failure("cancelled", "worker call cancelled"));
            }
            active
                .lock()
                .expect("active call lock")
                .remove(&work.command_id);
            let _ = completion.send(WorkCompletion {
                work_id: work.work_id,
                command_id: work.command_id,
                result,
            });
        });
        Ok(())
    }
    fn interrupt_handle(&self) -> Option<Arc<dyn Fn(CommandId) -> bool + Send + Sync>> {
        let active = self.active_call.clone();
        Some(Arc::new(move |id| {
            let active = active.lock().expect("active call lock");
            if let Some((abort, cancelled)) = active.get(&id) {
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
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let (id, queued) = match self.pending.get(&completion.work_id) {
            Some(Pending::Queued { document_id, .. }) => (document_id.clone(), true),
            Some(Pending::Operation { document_id, .. } | Pending::Check { document_id, .. }) => {
                (document_id.clone(), false)
            }
            None => return Err(failure("unexpected_work", "work is no longer pending")),
        };
        let result = self.complete_core_work(completion);
        if !queued
            && !matches!(
                result,
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(_),
                    ..
                })
            )
        {
            self.release_lane(&id);
        }
        Ok(match result {
            Ok(report) => report,
            Err(failure) => AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Refused { failure }),
                changes: vec![],
                shutdown_persistence: None,
            },
        })
    }
    fn cancel_work(&mut self, work_id: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        if let Some(pending) = self.pending.remove(&work_id) {
            match pending {
                Pending::Queued {
                    document_id,
                    command_id,
                    ..
                } => {
                    if let Some(queue) = self.queued.get_mut(&document_id) {
                        queue.retain(|item| *item != work_id);
                    }
                    if self.lanes.get(&document_id) == Some(&command_id) {
                        self.release_lane(&document_id);
                    }
                }
                Pending::Operation { document_id, .. } | Pending::Check { document_id, .. } => {
                    let id = document_id;
                    if let Some(command_id) = self.lanes.get(&id)
                        && let Some((abort, cancelled)) = self
                            .active_call
                            .lock()
                            .expect("active call lock")
                            .get(command_id)
                    {
                        cancelled.store(true, Ordering::SeqCst);
                        let _ = abort.kill();
                    }
                    self.release_lane(&id);
                }
            }
        }
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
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
        for worker in self.workers.values() {
            worker.lock().expect("worker lock").shutdown();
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
