//! The Python this binary runs, and `cardo-proof serve --socket PATH --program
//! ENTRY`: a host for one supervised program.
//!
//! The host proves that a program is restarted after a crash, killed when it
//! stops answering, and leaves no process behind. `conformance/program_suite.py`
//! runs it (`docs/cardo-programs-v1.md` §6). `proof.programs` answers the
//! program's state, and `proof.program_call` calls into it.

use cardo_execution::{
    interpreter,
    program::{ProgramProcess, ProgramSpec},
};
use cardo_runtime::{
    service::KernelClient,
    wire3::{self as wire, OwnerRouter},
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};

pub fn pin() -> interpreter::Pin {
    let lib = interpreter::installed_lib("cardo-proof").unwrap_or_else(|error| fail(error));
    // Build-tree hosts explicitly name both interpreter and source package.
    if let (Ok(executable), Some(package)) = (
        std::env::var("CARDO_PROOF_PYTHON"),
        std::env::var_os("CARDO_PROOF_PACKAGE_DIR"),
    ) {
        return interpreter::Pin::from_parts(executable, PathBuf::from(package));
    }
    interpreter::resolve(&lib, "CARDO_PROOF_PYTHON").unwrap_or_else(|error| fail(error))
}
fn fail(error: cardo_execution::ExecutionError) -> ! {
    eprintln!("cardo-proof: {error}");
    std::process::exit(1)
}
pub fn install(lib: &str, executable: &str) {
    interpreter::install(Path::new(lib), Path::new(executable), (3, 11), json!({}))
        .unwrap_or_else(|error| fail(error));
}
struct Status {
    process: ProgramProcess,
    last: Value,
}
impl Status {
    fn read(&mut self) -> Value {
        for e in self.process.updates() {
            self.last = json!({"state":e.state,"pid":e.pid,"restarts":e.restarts,"backoff_ms":e.backoff_ms,"error":e.error,"reason":e.reason});
        }
        self.last.clone()
    }
}
struct Router {
    client: KernelClient,
    sources: cardo_runtime::ledger::LedgerSources,
    status: Arc<Mutex<Status>>,
}
impl OwnerRouter for Router {
    fn list(&self) -> Vec<wire::OwnerInfo> {
        vec![wire::OwnerInfo {
            name: "proof".into(),
            started: true,
            attached: None,
        }]
    }
    fn select(
        &self,
        name: &str,
        _: Option<&str>,
        _: wire::ConnectionId,
    ) -> Result<KernelClient, wire::Refusal> {
        if name == "proof" {
            Ok(self.client.clone())
        } else {
            Err(wire::Refusal {
                code: "owner_unknown".into(),
                message: name.into(),
                details: json!({}),
            })
        }
    }
    fn ledger_sources(&self, _: &str) -> cardo_runtime::ledger::LedgerSources {
        self.sources.clone()
    }
    fn default(&self) -> Option<String> {
        Some("proof".into())
    }
    fn host_operations(&self) -> Vec<cardo_core::OperationDeclaration> {
        vec![
            serde_json::from_value(json!({"name":"proof.programs","input":{"kind":"object","fields":{}},"output":{"kind":"json"},"effect":"read","fences":"none"})).unwrap(),
            serde_json::from_value(json!({"name":"proof.program_call","input":{"kind":"json"},"output":{"kind":"json"},"effect":"read","fences":"none"})).unwrap(),
        ]
    }
    fn host_op(
        &self,
        _: wire::ConnectionId,
        name: &str,
        args: &Value,
    ) -> Result<Value, wire::Refusal> {
        if name == "proof.program_call" {
            let (tx, rx) = mpsc::channel();
            self.status.lock().unwrap().process.call(
                args["op"].as_str().unwrap_or(""),
                args.get("args").cloned().unwrap_or(json!({})),
                Duration::from_millis(args["deadline_ms"].as_u64().unwrap_or(1000)),
                move |outcome| {
                    let _ = tx.send(outcome);
                },
            );
            // No status lock while waiting: other connections, the program's
            // watch and the supervisor all remain free to make progress.
            return Ok(match rx.recv().expect("supervisor call outcome") {
                Ok(result) => json!({"ok":true,"result":result}),
                Err(error) => json!({"ok":false,"error":error.into_object()}),
            });
        }
        Ok(json!({"programs":[self.status.lock().unwrap().read()]}))
    }
}
pub fn serve(socket: &Path, args: &[String], ledger: Option<&Path>) {
    let get = |key: &str| {
        args.windows(2)
            .find(|pair| pair[0] == key)
            .map(|pair| pair[1].clone())
    };
    let entry = get("--program").expect("--program entry");
    let config: Value =
        serde_json::from_str(&get("--program-config").unwrap_or_else(|| "{}".into()))
            .expect("config JSON");
    let grace = Duration::from_millis(
        get("--grace-ms").map_or(1000, |s| s.parse().expect("grace milliseconds")),
    );
    let deadline: u64 =
        get("--alive-ms").map_or(5000, |s| s.parse().expect("deadline milliseconds"));
    let extra: Vec<PathBuf> = get("--program-path")
        .map(PathBuf::from)
        .into_iter()
        .collect();
    let worker = pin().worker("cardo.program", &extra);
    let _lock = cardo_app::parts::Lock::acquire(socket).expect("single instance");
    let triggers = vec![cardo_app::process::Shutdown::on_signal()];
    let wait_operations = args.iter().any(|arg| arg == "--wait-operations");
    let config_path = get("--program-config-file").map(PathBuf::from);
    let process = ProgramProcess::start(ProgramSpec {
        contributions: wait_operations
            .then(|| Arc::new(|_, _| Ok(())) as cardo_execution::program::Contributions),
        worker,
        entry,
        config: Arc::new(move |_| {
            if let Some(path) = &config_path {
                let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
                serde_json::from_slice(&bytes).map_err(|e| e.to_string())
            } else {
                Ok(config.clone())
            }
        }),
        initial_restarts: 0,
        alive_within: (deadline > 0).then(|| Duration::from_millis(deadline)),
        stop_grace: grace,
        updated: Arc::new(|| {}),
    });
    let status = Arc::new(Mutex::new(Status {
        process,
        last: json!({"state":"starting", "reason":null}),
    }));
    let sources = ledger.map(crate::ledger::sources).unwrap_or_default();
    let (owner, client) = crate::start_runtime_with_graphs(None, false, sources.clone(), None);
    let server = wire::bind_routed(
        Router {
            client,
            sources,
            status: status.clone(),
        },
        socket,
    )
    .expect("program wire bind");
    cardo_app::process::ready_line(socket, json!({}));
    let result = cardo_app::process::run(server, owner, triggers, Duration::from_secs(10));
    status.lock().unwrap().process.stop();
    result.expect("program host teardown");
}
