//! `cardo-proof derived-app`: a kernel whose graphs schedule derived work, for
//! `conformance/derived_suite.py`.
//!
//! It proves that a job runs after each commit, that a job for an older revision
//! is never published as current, and that new provider code makes new results.
//! The node `control` holds the switches: a job can be slow, fail or panic, and
//! the schedule can refuse. The jobs call `derived_worker.py`.

use cardo_app::derived::{ExecutionDomain, JobContext, JobInput, JobOutput, Which};
use cardo_app::{App, Exit, GraphHandler, GraphSpec, OperationResult};
use cardo_core::{CoreRules, Format, Refusal};
use cardo_execution::{ExecutionError, worker::WorkerBackend};
use serde_json::{Value, json};
use std::time::Duration;

struct Domain {
    configuration: cardo_execution::WorkerConfiguration,
}
impl ExecutionDomain for Domain {
    type Submission = Value;
    fn backend_start(&self) -> cardo_execution::BackendStart {
        let configuration = self.configuration.clone();
        std::sync::Arc::new(move |dirs| {
            cardo_execution::WorkerRuntime::start(&configuration, dirs)
                .map(|(worker, activated)| (Box::new(worker) as Box<dyn WorkerBackend>, activated))
        })
    }
    fn execute(
        &self,
        _: &mut dyn WorkerBackend,
        _: &Value,
        _: &Value,
    ) -> Result<Value, ExecutionError> {
        unreachable!("execute_job is the fixture's entry")
    }
    fn execute_job(
        &self,
        backend: &mut dyn WorkerBackend,
        job: JobContext<'_>,
        input: &JobInput<Value>,
    ) -> Result<JobOutput, ExecutionError> {
        // Finishes even after a cancel, to show that a late result is dropped.
        if let Some(hold) = input.worker["hold_file"].as_str() {
            let until = std::time::Instant::now() + Duration::from_secs(30);
            while std::path::Path::new(hold).exists() && std::time::Instant::now() < until {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        std::thread::sleep(Duration::from_millis(
            input.worker["delay_ms"].as_u64().unwrap_or(0),
        ));
        assert!(input.worker["panic"] != true, "fixture domain panic");
        if input.worker["fail"] == true {
            return Err(ExecutionError::new(
                "fixture_domain_failed",
                "fixture domain failure",
            ));
        }
        let code = backend.call("fixture.code", json!({}))?;
        let directories = backend.call("fixture.directories", json!({}))?;
        Ok(JobOutput {
            result: json!({"job_id": job.job_id, "revision": job.binding.fence.revision,
            "captured": input.worker, "private": input.private, "code": code, "directories": directories, "padding": "x".repeat(input.worker["payload_bytes"].as_u64().unwrap_or(4096).min(32*1024*1024) as usize)}),
            diagnostics: json!({"evaluated": 1, "reused": 0}),
        })
    }
}

pub fn run() -> Exit {
    let (app, ()) = App::with_arguments("derived", "derived-app", |rest| {
        if rest == ["derived-app"] {
            Ok(())
        } else {
            Err("use derived-app with standard arguments".into())
        }
    });
    let directory = app.paths().run.join("derived-code");
    std::fs::create_dir_all(&directory).expect("create derived code directory");
    std::fs::write(
        directory.join("derived_worker.py"),
        include_str!("derived_worker.py"),
    )
    .expect("write worker");
    // `.dir()` loads it as a module, named by its app.json. The derived
    // service is handed the same path.
    std::fs::write(directory.join("app.json"), r#"{"name": "evaluation"}"#)
        .expect("write app.json");
    std::fs::write(
        directory.join("evaluation.py"),
        "def evaluate(): return 1\n",
    )
    .expect("write provider code");
    let configuration =
        crate::programs::pin().worker("derived_worker", std::slice::from_ref(&directory));
    let hooks = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let read_hooks = hooks.clone();
    let mut declaration = json!({"provider": "fixture", "version": "1", "node_types": [{"name": "fixture.control", "schema_version": 1,
        "root": true, "edits": "generic", "payload": {"kind": "object", "fields": {"delay_ms": {"kind": "integer"}, "hold_file": {"kind": "string"}, "refuse": {"kind": "boolean"}, "panic": {"kind": "boolean"}, "fail": {"kind": "boolean"}, "payload_bytes": {"kind": "integer"}}}}], "operations": [{
        "name": "fixture.invalidate", "effect": "read", "description": "Invalidate derived jobs from a product handler.",
        "input": {"kind": "object", "fields": {
            "job_id": {"kind": "string", "description": "Job to invalidate."},
            "keep": {"kind": "boolean", "description": "Keep the completed payload for inspection."}}, "required": ["job_id"]},
        "output": {"kind": "json"}}]});
    declaration["operations"].as_array_mut().expect("operations").extend([
        json!({"name":"fixture.hooks", "effect":"read", "description":"Read schedule hook invocation count.",
            "input":{"kind":"object","fields":{}},"output":{"kind":"json"}}),
        json!({"name":"fixture.read_job", "effect":"read", "description":"An export handler reading a current job on the owner.",
            "input":{"kind":"object","fields":{"job_id":{"kind":"string","description":"Job to read."}},"required":["job_id"]},"output":{"kind":"json"}}),
    ]);
    app.limits(cardo_app::Limits {
        poll_millis: 5000,
        ..Default::default()
    })
    .format(Format::new("derived-fixture", 1))
        .provider_json(declaration)
        .dir(directory)
    .graph(
        GraphSpec::new("a", Format::new("derived-fixture", 1))
            .durability(cardo_app::Durability::ExplicitSave),
    )
    .graph(
        GraphSpec::new("b", Format::new("derived-fixture", 1))
            .durability(cardo_app::Durability::ExplicitSave),
    )
    .handlers([GraphHandler::<CoreRules>::new(
        "fixture.invalidate",
        "fixture",
        |ctx, _, args| {
            let which = Which::Job(args["job_id"].as_str().unwrap_or("").into());
            if args["keep"] == true {
                ctx.jobs.keep_for_inspection("resource_changed", which);
            } else {
                ctx.jobs.invalidate("resource_changed", which);
            }
            Ok(OperationResult::read(json!({"requested": true})))
        },
    )])
        .handlers([
            GraphHandler::<CoreRules>::new("fixture.hooks", "fixture", move |_,_,_| {
                Ok(OperationResult::read(json!({"calls": read_hooks.load(std::sync::atomic::Ordering::SeqCst)})))
            }),
            GraphHandler::<CoreRules>::new("fixture.read_job", "fixture", |ctx,_,args| {
                let id = args["job_id"].as_str().unwrap_or("");
                let result = ctx.jobs.result(id, false).map_err(|error| Refusal::invalid(error.code,error.message))?;
                let status = ctx.jobs.status(id).map_err(|error| Refusal::invalid(error.code,error.message))?;
                Ok(OperationResult::read(json!({"job_id":id,"revision":result["revision"],"code":result["code"],"payload_bytes":status["payload_bytes"]})))
            }),
        ])
    .derived(Domain {configuration}, move |graph, _, context| {
            hooks.fetch_add(1,std::sync::atomic::Ordering::SeqCst);
        let payload = graph
            .graph_data()
            .nodes()
            .get("control")
            .map(|n| n.payload.clone())
            .unwrap_or_else(|| json!({}));
        if payload["refuse"] == true {
            return Err(Refusal::invalid(
                "fixture_schedule_refused",
                "fixture schedule refused",
            ));
        }
        Ok(Some(JobInput {
            worker: payload,
            private: json!({"context": context, "secret": "domain-only"}),
        }))
    })
    .run()
}
