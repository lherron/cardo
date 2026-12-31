//! Reject directory ledgers during manifest validation, before activation.
use super::Refused;
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};
pub(crate) struct Ledgers;
pub(super) struct Prepared;

pub(super) fn ledger_unavailable(dir: &Path, _: &Value, _: &str) -> Refused {
    Refused::one(
        dir,
        "ledgers",
        "ledger_unavailable",
        "directory ledgers require a durable store".into(),
        "enable the cardo-app store feature".into(),
    )
}

pub(super) fn declarations(dir: &Path, _: &str) -> Result<Vec<Value>, Refused> {
    if !super::sorted_files(&dir.join("ledgers"), "json").is_empty() {
        return Err(ledger_unavailable(dir, &Value::Null, ""));
    }
    Ok(Vec::new())
}

impl Ledgers {
    pub(crate) fn new(
        _: Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync>,
        _: cardo_runtime::ledger::LedgerSources,
        _: Option<&Path>,
    ) -> Self {
        Self
    }
    pub(super) fn close(&self) {}
    pub(super) fn config(&self, name: &str) -> Value {
        json!({"socket":null, "directory":name})
    }
    pub(super) fn check(&self, dir: &Path, declarations: &[Value]) -> Result<(), Refused> {
        if declarations.is_empty() {
            Ok(())
        } else {
            Err(ledger_unavailable(dir, &Value::Null, ""))
        }
    }
    pub(super) fn prepare(&self, declarations: Vec<Value>) -> Result<Prepared, Value> {
        if declarations.is_empty() {
            Ok(Prepared)
        } else {
            Err(json!({"code":"ledger_unavailable"}))
        }
    }
    pub(super) fn undo(&self, _: Prepared) {}
    pub(super) fn activate(&self, _: &str, _: Prepared) -> Result<(), Value> {
        Ok(())
    }
    pub(super) fn remove(&self, _: &str) {}
}
