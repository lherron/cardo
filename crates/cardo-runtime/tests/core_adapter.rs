use cardo_core::graph::{CoreEdit, CoreRules};
#[path = "core_adapter/built_in_names.rs"]
mod built_in_names;
#[path = "core_adapter/graph_dispatch.rs"]
mod graph_dispatch;
#[path = "core_adapter/ingest.rs"]
mod ingest;
#[path = "core_adapter/lanes.rs"]
mod lanes;
#[path = "core_adapter/open_over_file.rs"]
mod open_over_file;

use cardo_core::graph_data::Node;
use cardo_core::schema::{BooleanSchema, ObjectSchema, Schema};
use cardo_core::{
    Format, NodeTypeDeclaration, OperationDeclaration, OperationKind, ProviderDeclarations, Refusal,
};
use cardo_execution::interpreter::Pin;
use cardo_execution::worker::WorkerConfiguration;
use cardo_runtime::core_adapter::{CoreAdapter, OperationBinding, OperationResult};
use cardo_runtime::service::*;
use crossbeam_channel::Sender;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

struct NoWork;
impl WorkExecutor for NoWork {
    fn start(&self, _: WorkRequest, _: Sender<WorkCompletion>) -> Result<(), ExecutorFailure> {
        Err(ExecutorFailure {
            code: "unexpected_work".into(),
            message: "no async work".into(),
        })
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Unsupported)
    }
}
struct Lifecycle;
impl LifecycleParticipant for Lifecycle {
    fn request(
        &mut self,
        request: LifecycleRequest,
        completion: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        let result = match request {
            LifecycleRequest::Stop { .. } => LifecycleCompletion::Stopped(ParticipantStopped {
                retired_generation: 1,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
            LifecycleRequest::ResetActor => LifecycleCompletion::Reset(ActorResetReport {
                retired_generation: 1,
                active_generation: 2,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
        };
        completion.send(Ok(result)).expect("lifecycle receiver");
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}

fn object(fields: &[(&str, Schema)]) -> Schema {
    Schema::Object(ObjectSchema {
        fields: fields
            .iter()
            .map(|(name, schema)| ((*name).into(), schema.clone()))
            .collect(),
        required: vec![],
        nullable: Vec::new(),
        description: String::new(),
    })
}
fn command(operation: &str, arguments: Value) -> Request {
    Request::Command(CommandRequest::Unguarded(KernelCommand {
        provider_directory: None,
        connection: None,
        caller: None,
        operation: operation.into(),
        arguments,
        persistence: None,
        cause: None,
    }))
}
fn call(client: &KernelClient, operation: &str, arguments: Value) -> CommandOutcome {
    call_request(client, command(operation, arguments))
}
fn call_request(client: &KernelClient, request: Request) -> CommandOutcome {
    let result = client
        .request(request)
        .expect("admitted")
        .reply
        .recv()
        .expect("reply");
    match result.outcome {
        RequestOutcome::Command(outcome) => outcome,
        _ => panic!("wrong reply"),
    }
}
fn value(outcome: CommandOutcome) -> Value {
    match outcome {
        CommandOutcome::Succeeded { value } => value,
        other => panic!("expected success: {other:?}"),
    }
}
fn refusal_code(outcome: CommandOutcome) -> String {
    match outcome {
        CommandOutcome::Refused { failure } => failure.code,
        other => panic!("expected refusal: {other:?}"),
    }
}

/// The test worker on an explicit `python3`, with the source tree's `cardo`
/// package first on its path (programs v1 §3, source-tree runs).
fn test_worker(dir: &Path) -> WorkerConfiguration {
    let package = Path::new(env!("CARGO_MANIFEST_DIR")).join("../cardo-execution/python");
    Pin::from_parts("python3", package).worker("cardo_test_worker", &[dir.to_path_buf()])
}

fn command_declaration(name: &str, input: Schema, output: Schema) -> OperationDeclaration {
    OperationDeclaration {
        errors: Vec::new(),
        replaces: Vec::new(),
        long: false,
        timeout: None,
        idempotency: None,
        reports_catch_up: false,
        holds: false,
        effect: Default::default(),
        fences: Default::default(),
        description: String::new(),
        name: name.into(),
        kind: OperationKind::Command,
        writes: Vec::new(),
        source: None,
        input,
        output,
        examples: Vec::new(),
    }
}

fn start_adapter(
    adapter: CoreAdapter<CoreRules>,
    command_capacity: usize,
    subscription_capacity: usize,
) -> RuntimeOwner {
    RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity,
            subscription_capacity,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(command_capacity).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    )
}
