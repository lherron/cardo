//! A receipt's cause (`docs/cardo-wire-v3.md` §18): the ledger form, and the
//! scope the external driver sets around each perform so a kernel call made
//! there names the row being performed without passing it.

use crate::cursors::Cursor;
use serde_json::{Value, json};
use std::cell::RefCell;

thread_local! {
    static SCOPE: RefCell<Option<Value>> = const { RefCell::new(None) };
}

/// The ledger form of a cause: `{source, incarnation, seq}`.
pub fn cause(source: &str, at: &Cursor) -> Value {
    json!({"source": source, "incarnation": at.incarnation, "seq": at.seq})
}

/// The cause of the perform running on this thread, if any. A kernel client
/// fills an absent command cause from it.
pub fn current_cause() -> Option<Value> {
    SCOPE.with(|scope| scope.borrow().clone())
}

/// Runs `perform` with `cause` as this thread's scope, restoring the
/// previous scope after.
#[cfg(feature = "sqlite")]
pub(super) fn scoped<T>(cause: Value, perform: impl FnOnce() -> T) -> T {
    let previous = SCOPE.with(|scope| scope.replace(Some(cause)));
    let result = perform();
    SCOPE.with(|scope| *scope.borrow_mut() = previous);
    result
}
