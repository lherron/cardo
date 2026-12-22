//! `cardo-proof boundaries-fixture --directory DIR --python PATH --package DIR`:
//! a kernel that starts and retires owners while it runs, each with its own rules
//! and derived work.
//!
//! It shows where one owner's authority ends. DIR is a module that supplies a
//! provider named `sample`, with an operation `sample.resource`. The `probe.*`
//! operations report what a handler sees and never a pass or fail:
//!
//! - `probe.owner` starts or retires an owner.
//! - `probe.current`, `probe.capture`, `probe.status` and `probe.result` read the
//!   owner's jobs from a handler.
//! - `probe.capability` reads the provider from a handler, or from a thread that
//!   outlives the call.
//! - `probe.activate` reloads `sample` with metadata an owner's rules may refuse.
//! - `probe.parts` runs an evaluation service by hand, beside the owner's own.
//! - `probe.inspect` answers what the handlers have recorded.

use cardo_app::derived::*;
use cardo_app::parts::{Openings, OwnerControl, OwnerInstance, decode_core_edits, send};
use cardo_app::{App, Exit, Failure, GraphHandler, GraphSpec, Long, OperationResult, Unfenced};
use cardo_core::graph_data::Candidate;
use cardo_core::{Context, CoreEdit, CoreRules, Format, Graph, Refusal, Rules};
use cardo_execution::{ExecutionBinding, ExecutionError, worker::WorkerBackend};
use cardo_runtime::service::{ClientRole, DispatchFailure, KernelClient};
use cardo_runtime::wire3::{ConnectionId, OwnerInfo, OwnerRouter};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

#[derive(Default)]
struct Service {
    captures: Mutex<Vec<Value>>,
    jobs: Mutex<BTreeMap<String, Jobs>>,
    calls: Mutex<BTreeMap<String, u64>>,
}
struct FixtureRules {
    owner: String,
}
impl Rules for FixtureRules {
    type Edit = CoreEdit;
    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[CoreEdit],
        context: &Context,
    ) -> Result<(), Refusal> {
        CoreRules.apply(candidate, edits, context)
    }
    fn validate(&self, _: &cardo_core::Nodes, context: &Context) -> Result<(), Refusal> {
        if context
            .registry()
            .provider_metadata()
            .get("sample")
            .is_some_and(|metadata| metadata.get("deny_owner") == Some(&json!(self.owner)))
        {
            return Err(Refusal::invalid(
                "probe_owner_refused",
                "candidate metadata refuses this owner",
            ));
        }
        Ok(())
    }
}
// Deliberately not Clone: each new owner takes a fresh one.
struct Domain;
impl ExecutionDomain for Domain {
    type Submission = Value;
    fn execute(
        &self,
        _: &mut dyn WorkerBackend,
        input: &Value,
        private: &Value,
    ) -> Result<Value, ExecutionError> {
        std::thread::sleep(Duration::from_millis(
            input["delay_ms"].as_u64().unwrap_or(0),
        ));
        if private["fail"] == true {
            return Err(ExecutionError::new(
                "probe_domain_failed",
                "requested neutral domain failure",
            ));
        }
        Ok(json!({"frozen":input,"private":private}))
    }
}
struct Plan {
    owner: String,
    service: Arc<Service>,
}
fn refusal(error: DispatchFailure) -> Refusal {
    Refusal::invalid(error.code, error.message)
}
impl Derivation<FixtureRules, Domain> for Plan {
    fn policy(
        &self,
        graph: &Graph<FixtureRules>,
        _: &RegistryView,
        _: &Value,
        trigger: StartTrigger,
    ) -> Result<ScheduleDecision, Refusal> {
        if matches!(trigger, StartTrigger::Automatic)
            && !graph
                .graph_data()
                .nodes()
                .get("control")
                .is_some_and(|node| node.payload["derive"] == true)
        {
            Ok(ScheduleDecision::Skip)
        } else {
            Ok(ScheduleDecision::Evaluate)
        }
    }
    fn prepare(
        &self,
        _: &Graph<FixtureRules>,
        _: &RegistryView,
        context: &Value,
        reads: &ProviderReads,
    ) -> Result<Option<Prepared<Value>>, Refusal> {
        let resource = reads
            .read(
                "sample",
                "sample.resource",
                json!({"verify":false}),
                Instant::now() + Duration::from_secs(3),
            )
            .map_err(refusal)?;
        if !resource["digest"].is_string() || !resource["bytes"].is_string() {
            return Err(Refusal::invalid(
                "probe_resource_invalid",
                "resource requires bytes and digest",
            ));
        }
        Ok(Some(Prepared {
            input: JobInput {
                worker: json!({"bytes":resource["bytes"],"pid":resource["pid"],"delay_ms":context["delay_ms"]}),
                private: context.clone(),
            },
            resources: json!({"digest":resource["digest"]}),
        }))
    }
    fn observe(
        &self,
        job: &ObservationInput<'_>,
        reads: &ProviderReads,
        deadline: Instant,
    ) -> Result<ResourceVerdict, Refusal> {
        if job.resources["recursive"] == true {
            let jobs = self
                .service
                .jobs
                .lock()
                .unwrap()
                .get(&self.owner)
                .cloned()
                .unwrap();
            jobs.status(job.job_id).map_err(refusal)?;
        }
        let resource = reads
            .read(
                "sample",
                "sample.resource",
                json!({"verify":true}),
                deadline,
            )
            .map_err(refusal)?;
        if resource["digest"].is_string() && resource["digest"] == job.resources["digest"] {
            Ok(ResourceVerdict::Unchanged)
        } else {
            Ok(ResourceVerdict::Changed {
                reason: "resource_changed".into(),
                detail: json!({"before":job.resources,"after":resource}),
                keep_for_inspection: true,
            })
        }
    }
}
fn field(kind: &str, description: &str) -> Value {
    json!({"kind":kind,"description":description})
}
fn operation(name: &str, effect: &str, fields: Value) -> Value {
    json!({"name":name,"effect":effect,"fences":"document","input":{"kind":"object","fields":fields},"output":{"kind":"json"}})
}
fn declarations() -> Value {
    let mut capture = operation(
        "probe.capture",
        "write",
        json!({"key":field("string","Replay identity.")}),
    );
    capture["idempotency"] = json!({"field":"key","horizon_s":3600});
    json!({"provider":"probe","version":"1","node_types":[{"name":"probe.control","schema_version":1,"root":true,"edits":"generic","payload":{"kind":"object","fields":{"derive":field("boolean","Enable automatic evaluation."),"n":field("integer","Migration value.")}}}],
        "operations":[capture,operation("probe.current","read",json!({"mode":field("string","Optional refusal or panic after observation.")})),operation("probe.status","read",json!({"job_id":field("string","Job to read.")})),operation("probe.result","read",json!({"job_id":field("string","Job to read.")})),operation("probe.capability","read",json!({"operation":field("string","Read capability operation."),"mode":field("string","Current, escaped or recursive.")}))]})
}
fn long_declaration(name: &str) -> cardo_core::OperationDeclaration {
    serde_json::from_value(json!({"name":name,"effect":"read","fences":"none","long":true,"holds":true,"timeout":10,"input":{"kind":"object","fields":{"wait":field("boolean","Wait until cancellation.")}},"output":{"kind":"json"}})).unwrap()
}
fn long(name: &str) -> Long {
    Long::new(long_declaration(name), Duration::from_secs(10), |call| {
        if call.args["wait"] == true {
            send(
                &call.app,
                "document.open",
                json!({"document_id":"long_temp","rebuildable":true,"durability":{"mode":"none"}}),
            )
            .map_err(|e| e.into_failure("long temporary graph", "read the refusal"))?;
            call.progress(json!({"temporary_graph":"long_temp"}));
            call.cancel.wait();
            send(
                &call.app,
                "document.close",
                json!({"document_id":"long_temp"}),
            )
            .map_err(|e| e.into_failure("long cleanup", "read the refusal"))?;
        }
        let result = send(&call.app, "registry.discover", json!({}))
            .map_err(|e| e.into_failure("long nested discovery", "read the refusal"))?;
        Ok(json!({"generation":result["generation"],"snapshot":call.snapshot}))
    })
}
struct Factory {
    service: Arc<Service>,
}
impl Factory {
    fn openings(&self, name: &str) -> Openings<FixtureRules> {
        let owner = name.to_owned();
        let mut openings = Openings::with_rules(
            move || FixtureRules {
                owner: owner.clone(),
            },
            decode_core_edits,
        );
        openings.format(Format::new("boundaries", 1));
        openings.limits(cardo_app::parts::Limits {
            ring_events: 16,
            ..Default::default()
        });
        openings.provider_json(declarations());
        openings.graph(
            GraphSpec::new("world", Format::new("boundaries", 1))
                .durability(cardo_app::Durability::ExplicitSave),
        );
        openings.graph(GraphSpec::new("other", Format::new("boundaries", 1)));
        let _nonclone = Box::new(name.to_owned());
        openings.compose(move |_| {
            drop(_nonclone);
        });
        for op in [
            "probe.capture",
            "probe.current",
            "probe.status",
            "probe.result",
            "probe.capability",
        ] {
            let owner = name.to_owned();
            let service = self.service.clone();
            openings.handler(GraphHandler::<FixtureRules>::new(op,"probe",move |view,context,args| {
                service.jobs.lock().unwrap().insert(owner.clone(),view.jobs.clone());
                *service.calls.lock().unwrap().entry(op.into()).or_default()+=1;
                let answer=match op {
                    "probe.capability" => {
                        let reads=view.jobs.frame().map_err(refusal)?.expect("active frame").reads;
                        let op=args["operation"].as_str().unwrap_or("sample.resource").to_owned();
                        let result=if args["mode"]=="escaped" {
                            std::thread::spawn(move ||reads.read("sample",&op,json!({}),Instant::now()+Duration::from_millis(100))).join().unwrap()
                        } else {reads.read("sample",&op,json!({}),Instant::now()+Duration::from_millis(100))};
                        match result {Ok(value)=>json!({"ok":true,"result":value}),Err(failure)=>json!({"ok":false,"error":failure})}
                    },
                    "probe.status"=>view.jobs.status(args["job_id"].as_str().unwrap_or("")).map_err(refusal)?,
                    "probe.result"=>view.jobs.result(args["job_id"].as_str().unwrap_or(""),false).map_err(refusal)?.as_ref().clone(),
                    _=>match view.jobs.current(&view.graph().fence(),context.registry().generation()).map_err(refusal)? {
                        Some(captured)=>json!({"job_id":captured.job_id,"binding":captured.binding.to_wire(),"result":captured.result.as_ref()}),
                        None if args["mode"]=="refuse" || args["mode"]=="panic"=>Value::Null,
                        None=>return Err(Refusal::invalid("result_not_current","no current result")),
                    }
                };
                if args["mode"]=="refuse" { return Err(Refusal::invalid("probe_refusal","refused after observation")); }
                if args["mode"]=="panic" { panic!("probe panic after observation"); }
                if op=="probe.capture" { service.captures.lock().unwrap().push(answer.clone()); }
                Ok(OperationResult::read(answer))
            }).into());
        }
        openings.handler(long("rustowner.wait").into());
        if name == "legacy" {
            let calls = std::cell::Cell::new(0_u64);
            openings.derived(Domain, move |_, _, context| {
                calls.set(calls.get() + 1);
                Ok(Some(JobInput {
                    worker: json!({"calls":calls.get()}),
                    private: context.clone(),
                }))
            });
        } else {
            openings.derived_with(
                Domain,
                Plan {
                    owner: name.into(),
                    service: self.service.clone(),
                },
            );
        }
        openings
    }
}
struct State {
    control: OnceLock<OwnerControl>,
    owners: Mutex<BTreeMap<String, OwnerInstance>>,
    factory: Factory,
    directory: PathBuf,
}
impl State {
    fn start(&self, name: &str) -> Result<Value, Failure> {
        let instance = self
            .control
            .get()
            .expect("router constructed")
            .start_owner(name, self.factory.openings(name))?;
        let client = instance.client(ClientRole::External);
        let incarnation = client.host_incarnation();
        self.owners.lock().unwrap().insert(name.into(), instance);
        Ok(json!({"owner":name,"incarnation":incarnation}))
    }
    fn client(&self, name: &str) -> Result<KernelClient, DispatchFailure> {
        self.owners
            .lock()
            .unwrap()
            .get(name)
            .map(|owner| owner.client(ClientRole::External))
            .ok_or_else(|| DispatchFailure {
                code: "owner_unknown".into(),
                message: name.into(),
                details: json!({}),
            })
    }
}
struct Router(Arc<State>);
impl OwnerRouter for Router {
    fn list(&self) -> Vec<OwnerInfo> {
        self.0
            .owners
            .lock()
            .unwrap()
            .keys()
            .map(|name| OwnerInfo {
                name: name.clone(),
                started: true,
                attached: None,
            })
            .collect()
    }
    fn select(
        &self,
        name: &str,
        _: Option<&str>,
        _: ConnectionId,
    ) -> Result<KernelClient, DispatchFailure> {
        self.0.client(name)
    }
    fn default(&self) -> Option<String> {
        None
    }
}
fn host_operation(
    name: &str,
    fields: Value,
    handler: impl Fn(&cardo_app::Call) -> Result<Value, Failure> + Send + Sync + 'static,
) -> Unfenced {
    Unfenced::new(serde_json::from_value(json!({"name":name,"effect":"read","fences":"none","input":{"kind":"object","fields":fields},"output":{"kind":"json"}})).unwrap(),handler)
}
pub fn run() -> Exit {
    let (app, extra) = App::with_arguments("boundaries", "boundaries-fixture", |rest| {
        let get = |key: &str| {
            rest.windows(2)
                .find(|pair| pair[0] == key)
                .map(|pair| pair[1].clone())
                .ok_or_else(|| format!("missing {key}"))
        };
        Ok((
            PathBuf::from(get("--directory")?),
            get("--python")?,
            PathBuf::from(get("--package")?),
        ))
    });
    let (directory, python, package) = extra;
    let state = Arc::new(State {
        control: OnceLock::new(),
        owners: Mutex::new(BTreeMap::new()),
        factory: Factory {
            service: Arc::default(),
        },
        directory: directory.clone(),
    });
    let owner_state = state.clone();
    let inspect = state.clone();
    let owner = host_operation(
        "probe.owner",
        json!({"name":field("string","Owner name."),"action":field("string","Start or retire.")}),
        move |call| {
            let name = call.args["name"].as_str().unwrap_or("");
            if call.args["action"] == "retire" {
                if let Some(owner) = owner_state.owners.lock().unwrap().remove(name) {
                    owner.shutdown()?;
                }
                owner_state.control.get().unwrap().retire(name);
                Ok(json!({"retired":name}))
            } else {
                owner_state.start(name)
            }
        },
    );
    let read = host_operation("probe.inspect", json!({}), move |call| {
        let resource_pid = std::fs::read_to_string(inspect.directory.join("pid")).ok();
        let client_owner = inspect
            .owners
            .lock()
            .unwrap()
            .iter()
            .find(|(_, owner)| {
                call.client.is_some_and(|client| {
                    client.host_incarnation()
                        == owner.client(ClientRole::External).host_incarnation()
                })
            })
            .map(|(name, _)| name.clone());
        Ok(
            json!({"registry_generation":call.registry.as_ref().map(|r|r.generation()),"client_present":call.client.is_some(),"client_owner":client_owner,"resource_pid":resource_pid,"captures":*inspect.factory.service.captures.lock().unwrap(),"calls":*inspect.factory.service.calls.lock().unwrap()}),
        )
    });
    let activate = host_operation(
        "probe.activate",
        json!({"metadata":field("json","Candidate provider metadata.")}),
        move |call| {
            let client = call.client.ok_or_else(|| {
                Failure::new(
                    "owner_required",
                    "activation probe needs a named owner",
                    "name an owner",
                )
            })?;
            let snapshot = call.registry.as_ref().unwrap();
            let mut declaration = cardo_core::ProviderDeclarations::new(
                "sample",
                snapshot.providers()["sample"].clone(),
            );
            declaration.operations = snapshot
                .operations()
                .values()
                .filter(|entry| entry.provider == "sample")
                .map(|entry| entry.declaration.clone())
                .collect();
            declaration.node_types = snapshot
                .node_types()
                .values()
                .filter(|entry| entry.provider == "sample")
                .map(|entry| entry.declaration.clone())
                .collect();
            declaration.metadata = call.args["metadata"].as_object().cloned();
            let command = cardo_runtime::service::KernelCommand {
                provider_directory: snapshot
                    .provider_directory("sample")
                    .map(|path| path.to_path_buf()),
                connection: None,
                caller: None,
                operation: "registry.reload".into(),
                arguments: serde_json::to_value(declaration).unwrap(),
                persistence: None,
                cause: None,
            };
            let response = client
                .request(cardo_runtime::service::Request::Command(
                    cardo_runtime::service::CommandRequest::Unguarded(command),
                ))
                .map_err(|e| Failure::new(&e.code, e.message, "read the refusal"))?
                .reply
                .recv()
                .map_err(|_| Failure::new("owner_unavailable", "owner stopped", "read the log"))?;
            match response.outcome {
                cardo_runtime::service::RequestOutcome::Command(
                    cardo_runtime::service::CommandOutcome::Succeeded { value },
                ) => Ok(json!({"ok":true,"result":value})),
                cardo_runtime::service::RequestOutcome::Command(
                    cardo_runtime::service::CommandOutcome::Refused { failure },
                ) => Ok(json!({"ok":false,"error":failure})),
                other => Ok(json!({"outcome":other})),
            }
        },
    );
    let parts = host_operation("probe.parts", json!({}), move |call| {
        let client = call
            .client
            .ok_or_else(|| Failure::new("owner_required", "select an owner", "name an owner"))?;
        let snapshot = client
            .snapshot()
            .map_err(|error| Failure::new(&error.code, error.message, "read the refusal"))?;
        let graph = &snapshot.graphs["world"];
        let fence = cardo_core::WholeGraphFence {
            graph_id: "world".into(),
            session: graph.session_token.clone(),
            revision: graph.revision,
        };
        let generation = call.registry.as_ref().unwrap().generation();
        let mut service = cardo_execution::EvaluationService::new(Domain);
        service
            .ensure(&[], Domain.backend_start())
            .map_err(|e| Failure::new(&e.code, e.message, "read the error"))?;
        let binding = ExecutionBinding {
            fence: fence.clone(),
            registry_generation: generation,
            provider_id: "manual-provider".into(),
            provider_generation: 7,
            context_id: String::new(),
            applicability: BTreeMap::new(),
            context: json!({}),
        };
        let unsupported = service
            .submit(
                binding.clone(),
                JobInput {
                    worker: json!({}),
                    private: json!({}),
                },
            )
            .map_err(|e| Failure::new(&e.code, e.message, "read the error"))?;
        let neutral = ExecutionBinding {
            provider_id: String::new(),
            provider_generation: 0,
            context: json!({"question":"neutral"}),
            ..binding
        };
        service
            .submit(
                neutral,
                JobInput {
                    worker: json!({}),
                    private: json!({}),
                },
            )
            .map_err(|e| Failure::new(&e.code, e.message, "read the error"))?;
        let until = Instant::now() + Duration::from_secs(3);
        while service.jobs().iter().any(|job| !job.executor_retired) && Instant::now() < until {
            service.poll();
            std::thread::yield_now();
        }
        let jobs = Jobs::default();
        jobs.connect(service.shared_jobs());
        let selected = match jobs.current(&fence, generation) {
            Ok(value) => json!({"unexpected_selection":value.map(|job|job.job_id)}),
            Err(error) => json!({"error":error}),
        };
        let status = jobs
            .status(&unsupported.job_id)
            .map_err(|e| Failure::new(&e.code, e.message, "read the error"))?;
        let result = jobs
            .result(&unsupported.job_id, false)
            .map_err(|e| Failure::new(&e.code, e.message, "read the error"))?;
        service.shutdown();
        Ok(json!({"selection":selected,"status":status,"result":result}))
    });
    let router = state.clone();
    let owner_long = json!({"provider":"rustowner","version":"1.0.0","operations":[long_declaration("rustowner.wait")]});
    app.limits(cardo_app::parts::Limits {
        ring_events: 16,
        ..Default::default()
    })
    .provider_json(owner_long)
    .provider_json(declarations())
    .provider_json(cardo_app::derived::declarations())
    .handlers([owner, read, activate, parts])
    .handlers([long("rustapp.wait")])
    .dir(directory)
    .python(cardo_execution::interpreter::Pin::from_parts(
        python, package,
    ))
    .owners(move |control| {
        let _ = router.control.set(control);
        Router(router)
    })
    .run()
}
