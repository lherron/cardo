//! The panic boundary around product code on the owner thread
//! (`docs/cardo-lattice-v1.md` §9.1): a Rust handler, and `impl Rules`
//! while it applies and validates a candidate, including the re-run when
//! commit rebases a node-scoped stage (`Graph::rebase_for_commit`). Undo
//! and redo restore history and run no product rules.
//!
//! Inside the boundary nothing committed has changed yet: a handler reads
//! the committed graph and returns edits, and staging works on a
//! candidate. So a panic there drops the candidate, the call refuses
//! `handler_panicked` with the panic's payload and source location, the
//! panic is logged, and the process stays up. A panic anywhere else on the
//! owner, commit included, still ends the process.

use crate::service::DispatchFailure;
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

thread_local! {
    static DEPTH: Cell<u32> = const { Cell::new(0) };
    static LOCATION: RefCell<Option<String>> = const { RefCell::new(None) };
}

static PANICS: AtomicU64 = AtomicU64::new(0);
static HOOK: OnceLock<()> = OnceLock::new();

/// A panic caught at the boundary.
#[derive(Clone, Debug)]
pub struct Panic {
    /// The panic's message, or a fixed text when it had none.
    pub payload: String,
    /// `file:line:column`, when the panic reported one.
    pub location: Option<String>,
}

impl Panic {
    /// `{payload, location}`, as `handler_panicked` carries it.
    pub fn to_json(&self) -> Value {
        json!({"payload": self.payload, "location": self.location})
    }

    /// The `handler_panicked` refusal for a call to `operation`. `effect`
    /// says whether the call may have changed anything outside the graph,
    /// and so whether its idempotency claim is released or kept uncertain
    /// (`docs/cardo-lattice-v1.md` §9.1).
    pub fn refusal(&self, operation: &str, effect: Effect) -> DispatchFailure {
        let message = format!("{operation} panicked: {}", self.payload);
        DispatchFailure {
            code: "handler_panicked".into(),
            message: message.clone(),
            details: json!({"panic": self.to_json(), "effect": effect.as_str(), "violations": [{
                "path": "", "rule": "handler_panicked", "message": message,
                "fix": "read the panic's payload and location, fix the handler or rules, and call again"}]}),
        }
    }
}

/// Whether a refused call may have had an effect (`call_cancelled`'s field).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    /// Nothing outside the dropped candidate was written: a repeat runs.
    None,
    /// The call may have written: read back before repeating.
    Unknown,
}

impl Effect {
    /// The spelling a refusal carries: `none` or `unknown`.
    pub fn as_str(self) -> &'static str {
        match self {
            Effect::None => "none",
            Effect::Unknown => "unknown",
        }
    }
}

/// Cancellation and deadline effect: untaken work is safe to repeat;
/// taken work is uncertain unless the Rust handler explicitly reports it.
pub fn call_effect(started: bool, declared: Option<Effect>) -> Effect {
    declared.unwrap_or(if started {
        Effect::Unknown
    } else {
        Effect::None
    })
}

/// The effect of a graph handler or rules panic on the owner. A graph call
/// may already have committed a separate store transaction. The managed
/// handle tracks write attempts through this call's clones, including clones
/// moved to another thread; such a call's effect is unknown.
pub fn graph_call_effect() -> Effect {
    call_effect(cardo_store::managed::call_wrote(), None)
}

/// Whether this thread is inside the boundary now.
pub fn in_guarded() -> bool {
    DEPTH.with(Cell::get) > 0
}

/// Panics caught at the boundary in this process.
pub fn panics() -> u64 {
    PANICS.load(Ordering::Relaxed)
}

/// Runs `body` inside the boundary. A panic is counted, logged through the
/// runtime's log sink and answered as `Err`.
pub fn guarded<T>(operation: &str, body: impl FnOnce() -> T) -> Result<T, Panic> {
    HOOK.get_or_init(install_hook);
    DEPTH.with(|depth| depth.set(depth.get() + 1));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body));
    DEPTH.with(|depth| depth.set(depth.get() - 1));
    let payload = match outcome {
        Ok(value) => return Ok(value),
        Err(payload) => payload,
    };
    let panic = Panic {
        payload: payload
            .downcast_ref::<&str>()
            .map(|reason| reason.to_string())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "a panic without a message".into()),
        location: LOCATION.with(|location| location.borrow_mut().take()),
    };
    PANICS.fetch_add(1, Ordering::Relaxed);
    crate::perf::emit_log(
        json!({"ts": crate::clock::format_rfc3339(crate::clock::millis(std::time::SystemTime::now())), "level": "error",
        "component": "cardo-runtime", "event": "handler.panicked",
        "data": {"operation": operation, "panic": panic.to_json()}}),
    );
    Err(panic)
}

/// Records the location of a panic inside the boundary, then runs the hook
/// that was installed before (the default prints it on stderr).
fn install_hook() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if in_guarded() {
            let location = info
                .location()
                .map(|at| format!("{}:{}:{}", at.file(), at.line(), at.column()));
            LOCATION.with(|slot| *slot.borrow_mut() = location);
        }
        previous(info);
    }));
}
