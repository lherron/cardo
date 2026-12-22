//! `cardo-proof modules-fixture --root DIR --socket PATH --modules-dir DIR`: a
//! kernel that owns its `CoreAdapter` and puts its own adapter in front of it.
//!
//! It shows that such a kernel can still load, reload and unload modules, through
//! `cardo_app::parts::Modules`. `proof.modules` answers the module host's status.

use cardo_app::parts::{
    Idle, Limits, Modules, ModulesConfig, NoWork, Python, Setup, decode_core_edits,
};
use cardo_app::process::{Shutdown, ready_line};
use cardo_core::{CoreRules, Format};
use cardo_runtime::{core_adapter::CoreAdapter, service::*, wire3};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;

struct Wrapper {
    inner: CoreAdapter<CoreRules>,
    modules: Arc<Modules>,
}

impl DispatchAdapter for Wrapper {
    fn registry_phase(
        &mut self,
        phase: RegistryPhase,
    ) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Modules::forward_phase(&mut self.inner, phase)
    }

    fn configure(&mut self, config: &RuntimeConfig) {
        self.inner.configure(config);
    }

    fn set_owner_waker(&mut self, waker: OwnerWaker) {
        self.inner.set_owner_waker(waker);
    }

    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if command.operation == "proof.modules" {
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                    value: json!(self.modules.status()),
                }),
                changes: vec![],
                shutdown_persistence: None,
            });
        }
        if let Some(module) = command
            .connection
            .as_ref()
            .and_then(|context| context.module.as_ref())
        {
            eprintln!(
                "{}",
                json!({"module": module.name, "metadata": module.metadata, "operation": command.operation})
            );
        }
        self.inner.dispatch(id, command)
    }

    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        fence: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.inner.dispatch_guarded(id, fence, command)
    }

    fn start_work(
        &mut self,
        work: WorkRequest,
        completion: crossbeam_channel::Sender<WorkCompletion>,
        executor: &dyn WorkExecutor,
    ) -> Result<(), ExecutorFailure> {
        self.inner.start_work(work, completion, executor)
    }

    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.inner.complete_work(completion)
    }

    fn cancel_work(&mut self, work_id: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        self.inner.cancel_work(work_id)
    }

    fn inspect_discovery(&mut self) -> Result<Option<Value>, DispatchFailure> {
        let mut catalog = self.inner.inspect_discovery()?.expect("core catalog");
        catalog["operations"]
            .as_array_mut()
            .expect("operation list")
            .push(json!({
                "name":"proof.modules", "provider":"proof", "effect":"read", "fences":"none",
                "description":"Read module host status.",
                "input":{"kind":"object","fields":{}}, "output":{"kind":"json"},
                "examples":[{"args":{}}]
            }));
        Ok(Some(catalog))
    }

    fn inspect_registry(
        &mut self,
    ) -> Result<Option<Arc<cardo_core::RegistrySnapshot>>, DispatchFailure> {
        self.inner.inspect_registry()
    }

    fn reads(&mut self, command: &KernelCommand) -> bool {
        command.operation == "proof.modules" || self.inner.reads(command)
    }

    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        self.inner.poll_changes()
    }

    fn after_dispatch(&mut self) -> Vec<AdapterChange> {
        self.inner.after_dispatch()
    }

    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        policy: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.inner.apply_shutdown_policy(id, policy)
    }

    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        self.inner.snapshot()
    }

    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.inner.shutdown()
    }
}

pub fn run(root: &Path, socket: &Path, directory: &Path) {
    let signals = Shutdown::on_signal();
    let limits = Limits::default();
    let mut core = CoreAdapter::new(|| CoreRules, decode_core_edits, limits.worker_call)
        .with_format(Format::new("cardo", 1));
    let graphs = root.join("state/modules-proof/default/graphs");
    core.owner_name("modules-proof");
    core.graphs_directory(graphs.clone());
    let modules = Arc::new(
        Modules::new(
            ModulesConfig::new(
                Setup {
                    mount: "modules-proof".into(),
                    owner: "modules-proof".into(),
                    graphs,
                    socket: Some(socket.into()),
                },
                Python::Pin(crate::programs::pin()),
                limits.clone(),
            )
            .modules_dir(directory),
        )
        .expect("module host"),
    );
    modules.attach(&mut core).expect("attach module host");
    let owner = RuntimeOwner::start(
        Wrapper {
            inner: core,
            modules: modules.clone(),
        },
        Arc::new(NoWork),
        Box::new(Idle),
        limits.runtime(),
    );
    let client = owner.client(ClientRole::Owner);
    modules.start(client.clone()).expect("start module host");
    cardo_app::parts::send(
        &client,
        "registry.enable",
        json!({"provider":"proof", "version":"1"}),
    )
    .expect("enable a built-in provider through the wrapper");
    let server =
        wire3::bind_with_credentials(client, "modules-proof", socket, Some(modules.resolver()))
            .expect("bind module proof socket");
    let stop = server.stop_handle();
    let wire = std::thread::spawn(move || server.run());
    ready_line(socket, json!({}));
    Shutdown::wait(vec![signals]);
    stop.stop();
    wire.join().expect("join wire").expect("run wire");
    modules.stop();
    owner.join().expect("join owner");
}
