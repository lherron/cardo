//! A keyed unfenced call that never reaches its handler releases its key,
//! so the caller can ask again (lattice §9.4, wire v3 §16).

use cardo_app::parts::{Openings, OwnerInstance, decode_core_edits};
use cardo_app::{App, Call, Unfenced};
use cardo_core::CoreRules;
use cardo_local::LocalStream;
use cardo_runtime::service::*;
use cardo_runtime::wire3::{ConnectionId, OwnerInfo, OwnerRouter};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};

const SERVE: u8 = 0;
const REFUSE: u8 = 1;
const PANIC: u8 = 2;

/// Routes to one owner. The kernel's own selection, made after the key is
/// claimed, fails as `fault` says: the owner stopped after the wire
/// resolved it.
struct Routes {
    owner: OwnerInstance,
    fault: Arc<AtomicU8>,
}

impl OwnerRouter for Routes {
    fn default(&self) -> Option<String> {
        Some("only".into())
    }
    fn list(&self) -> Vec<OwnerInfo> {
        vec![OwnerInfo {
            name: "only".into(),
            started: true,
            attached: None,
        }]
    }
    fn select(
        &self,
        _: &str,
        _: Option<&str>,
        conn: ConnectionId,
    ) -> Result<KernelClient, DispatchFailure> {
        if conn == ConnectionId::HOST {
            match self.fault.load(Ordering::SeqCst) {
                REFUSE => {
                    return Err(DispatchFailure {
                        code: "owner_unavailable".into(),
                        message: "the owner stopped".into(),
                        details: json!({}),
                    });
                }
                PANIC => panic!("the router failed"),
                _ => {}
            }
        }
        Ok(self.owner.client(ClientRole::External))
    }
}

fn call(socket: &Path, key: &str) -> Value {
    let mut stream = LocalStream::connect(socket).expect("connect");
    let request = json!({"id": 1, "op": "probe.once", "owner": "only", "args": {"key": key}});
    writeln!(stream, "{request}").unwrap();
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap_or_else(|_| json!({"error": {"code": "no answer"}}))
}

#[test]
fn a_failed_owner_selection_releases_the_idempotency_key() {
    let fault = Arc::new(AtomicU8::new(SERVE));
    let runs = Arc::new(AtomicUsize::new(0));
    let (routed, ran) = (fault.clone(), runs.clone());
    let once = Unfenced::new(
        serde_json::from_value(
            json!({"name": "probe.once", "effect": "write", "fences": "none",
            "description": "Count one run.", "idempotency": {"field": "key"},
            "input": {"kind": "object", "required": ["key"], "fields": {"key": {
                "kind": "string", "description": "The caller's key."}}},
            "output": {"kind": "json"}}),
        )
        .unwrap(),
        move |_: &Call| Ok(json!({"run": ran.fetch_add(1, Ordering::SeqCst) + 1})),
    );
    let app = App::new("claims").handlers([once]).owners(move |control| {
        let owner = control
            .start_owner(
                "only",
                Openings::with_rules(|| CoreRules, decode_core_edits),
            )
            .unwrap_or_else(|failure| panic!("{}: {}", failure.code, failure.message));
        Routes {
            owner,
            fault: routed,
        }
    });
    let running = cardo_app::test::start(app).unwrap_or_else(|f| panic!("{:?}", f.record()));
    for (fault_kind, key, refused) in [
        (REFUSE, "refused", "owner_unavailable"),
        (PANIC, "panicked", "handler_panicked"),
    ] {
        fault.store(fault_kind, Ordering::SeqCst);
        let answer = call(running.socket(), key);
        assert_eq!(answer["error"]["code"], refused, "{answer}");
        fault.store(SERVE, Ordering::SeqCst);
        let before = runs.load(Ordering::SeqCst);
        for _ in 0..2 {
            let answer = call(running.socket(), key);
            assert_eq!(answer["result"], json!({"run": before + 1}), "{answer}");
        }
    }
    running.stop();
}
