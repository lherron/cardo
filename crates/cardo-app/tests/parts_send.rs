//! `parts::send` is the in-process route to an operation (app guide §3.12):
//! a provider graph read answers its value, as a write does. Reported by
//! Foundry stage B (T-13727).
use cardo_app::parts::{Openings, OwnerInstance, decode_core_edits, send};
use cardo_app::{App, Durability, GraphHandler, GraphSpec, OperationResult};
use cardo_core::{CoreRules, Format};
use cardo_runtime::service::*;
use cardo_runtime::wire::{ConnectionId, OwnerInfo, OwnerRouter};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

struct One(OwnerInstance);
impl OwnerRouter for One {
    fn default(&self) -> Option<String> {
        Some("g".into())
    }
    fn list(&self) -> Vec<OwnerInfo> {
        vec![OwnerInfo {
            name: "g".into(),
            started: true,
            attached: None,
        }]
    }
    fn select(
        &self,
        _: &str,
        _: Option<&str>,
        _: ConnectionId,
    ) -> Result<KernelClient, DispatchFailure> {
        Ok(self.0.client(ClientRole::External))
    }
}

#[test]
fn a_provider_graph_read_answers_its_value() {
    let owner: Arc<Mutex<Option<OwnerInstance>>> = Arc::default();
    let keep = owner.clone();
    let app = App::new("partsread")
        .provider_json(json!({"provider":"probe","version":"1","operations":[
            {"name":"probe.answer","kind":"command","effect":"read","fences":"document",
             "description":"Answer a constant.","input":{"kind":"object","fields":{}},
             "output":{"kind":"object","fields":{"answer":{"kind":"integer"}},"required":["answer"]}}]}))
        .owners(move |control| {
            let mut openings = Openings::with_rules(|| CoreRules, decode_core_edits);
            openings.graph(GraphSpec::new("g", Format::new("doms", 1)).durability(Durability::None).rebuildable(false));
            openings.handler(
                GraphHandler::new("probe.answer", "probe", |_, _, _: Value| {
                    Ok(OperationResult::read(json!({"answer": 42})))
                })
                .into(),
            );
            let started = control.start_owner("g", openings).expect("owner starts");
            *keep.lock().unwrap() = Some(started.clone());
            One(started)
        });
    let running = cardo_app::test::start(app).unwrap_or_else(|f| panic!("{:?}", f.record()));
    let client = owner
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .client(ClientRole::External);
    let answer = send(
        &client,
        "probe.answer",
        json!({"document_id":"g","target":"current"}),
    );
    assert_eq!(answer.ok(), Some(json!({"answer": 42})));
    owner.lock().unwrap().take();
    running.stop();
}
