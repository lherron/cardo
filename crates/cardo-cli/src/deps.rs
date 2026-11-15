//! Offline directory commands: no mount, kernel or implicit installation.
use crate::out::{self, Fail};
use serde_json::{Value, json};
use std::path::Path;

fn refused(violations: Vec<Value>) -> Fail {
    let first = &violations[0];
    Fail::Refused(json!({"code": first["rule"], "message": first["message"],
        "details": {"violations": violations}}))
}

pub fn install(root: &Path, words: &[String]) -> Result<(), Fail> {
    let [verb, dir] = words else {
        return Err(Fail::Usage("deps install DIR".into()));
    };
    if verb != "install" {
        return Err(Fail::Usage("deps install DIR".into()));
    }
    let env =
        cardo_app::environment::install(root, Path::new(dir)).map_err(|v| refused(vec![v]))?;
    out::print(&json!({"installed": dir, "environment": env}));
    Ok(())
}

pub fn check(root: &Path, words: &[String]) -> Result<(), Fail> {
    let [dir] = words else {
        return Err(Fail::Usage("check DIR".into()));
    };
    let violations = cardo_app::environment::check(root, Path::new(dir));
    if !violations.is_empty() {
        return Err(refused(violations));
    }
    out::print(&json!({"checked": dir, "ok": true}));
    Ok(())
}
