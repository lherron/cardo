//! Owners of one routed App serve different parts of the shared registry
//! (lattice §9.2.2): each binds its own local handlers, and an operation
//! an owner serves no handler or worker for is unserved there, not a
//! startup requirement. Reduction from Arris stage 7 (T-13708).
use cardo_app::parts::{Openings, OwnerInstance, decode_core_edits};
use cardo_app::{App, Durability, GraphHandler, GraphSpec, OperationResult};
use cardo_core::{CoreRules, Format};
use cardo_runtime::service::*;
use cardo_runtime::wire3::{ConnectionId, OwnerInfo, OwnerRouter};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

struct Routes(Vec<(String, OwnerInstance)>);
impl OwnerRouter for Routes {
    fn default(&self) -> Option<String> {
        None
    }
    fn list(&self) -> Vec<OwnerInfo> {
        self.0
            .iter()
            .map(|(name, _)| OwnerInfo {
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
        self.0
            .iter()
            .find(|(owner, _)| owner == name)
            .map(|(_, owner)| owner.client(ClientRole::External))
            .ok_or_else(|| DispatchFailure {
                code: "owner_unknown".into(),
                message: name.into(),
                details: Value::Null,
            })
    }
}

fn openings(graph: &str, operations: &[&'static str]) -> Openings<CoreRules> {
    let mut openings = Openings::with_rules(|| CoreRules, decode_core_edits);
    openings.graph(
        GraphSpec::new(graph, Format::new("doms", 1))
            .durability(Durability::None)
            .rebuildable(false),
    );
    for &op in operations {
        openings.handler(
            GraphHandler::new(op, "probe", move |_, _, _: Value| {
                Ok(OperationResult::read(json!({"served": op})))
            })
            .into(),
        );
    }
    openings
}

fn call(owner: &OwnerInstance, operation: &str, graph: &str) -> Result<Value, String> {
    let request = Request::Command(CommandRequest::Unguarded(KernelCommand {
        provider_directory: None,
        connection: None,
        caller: None,
        operation: operation.into(),
        arguments: json!({"document_id": graph, "target": "current"}),
        persistence: None,
        cause: None,
    }));
    let reply = owner
        .client(ClientRole::External)
        .request(request)
        .expect("admitted")
        .reply
        .recv()
        .expect("reply");
    match reply.outcome {
        RequestOutcome::Command(
            CommandOutcome::Succeeded { value } | CommandOutcome::Read { value, .. },
        ) => Ok(value),
        RequestOutcome::Command(CommandOutcome::Refused { failure }) => Err(failure.code),
        other => panic!("unexpected outcome {other:?}"),
    }
}

fn disjoint(public: bool) {
    let declaration = |name: &str| {
        json!({"name":name,"kind":"command","effect":"read","fences":"document",
        "description":"Answer which owner served the call.",
        "input":{"kind":"object","fields":{}},
        "output":{"kind":"object","fields":{"served":{"kind":"string"}},"required":["served"]}})
    };
    let owners: Arc<Mutex<Vec<(String, OwnerInstance)>>> = Arc::default();
    let refusals: Arc<Mutex<Vec<String>>> = Arc::default();
    let (keep, refused) = (owners.clone(), refusals.clone());
    let app = App::new("heterogeneous")
        .provider_json(json!({"provider":"probe","version":"1","operations":[
            declaration("probe.first"), declaration("probe.second")]}))
        .owners(move |control| {
            let mut routes = Vec::new();
            for (name, op) in [("first", "probe.first"), ("second", "probe.second")] {
                match control.start_owner(name, openings(name, &[op])) {
                    Ok(owner) => {
                        if public || name == "first" {
                            routes.push((name.to_owned(), owner.clone()));
                        }
                        keep.lock().unwrap().push((name.to_owned(), owner));
                    }
                    Err(error) => refused.lock().unwrap().push(error.code),
                }
            }
            Routes(routes)
        });
    let running = cardo_app::test::start(app).unwrap_or_else(|f| panic!("{:?}", f.record()));
    assert_eq!(*refusals.lock().unwrap(), Vec::<String>::new());
    for (name, owner) in owners.lock().unwrap().iter() {
        let (own, other) = if name == "first" {
            ("probe.first", "probe.second")
        } else {
            ("probe.second", "probe.first")
        };
        assert_eq!(call(owner, own, name), Ok(json!({"served": own})));
        assert_eq!(call(owner, other, name), Err("worker_unknown".into()));
    }
    owners.lock().unwrap().clear();
    running.stop();
}

#[test]
fn disjoint_handlers_on_listed_owners_start_and_serve_locally() {
    disjoint(true);
}

#[test]
fn disjoint_handlers_with_an_unlisted_owner_start_and_serve_locally() {
    disjoint(false);
}
