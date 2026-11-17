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
    let (dir, app) = match words {
        [dir] => (dir, None),
        [dir, flag, app] if flag == "--app" => (dir, Some(app.as_str())),
        _ => return Err(Fail::Usage("check DIR [--app NAME]".into())),
    };
    let mut violations = cardo_app::environment::check_for_app(root, Path::new(dir), app);
    if app.is_none() {
        for violation in &mut violations {
            if violation["rule"] == "foreign_prefix" {
                let fix = violation["fix"].as_str().unwrap_or("");
                violation["fix"] = json!(format!(
                    "{fix}; for an app's own directory use cardo check DIR --app <name>"
                ));
            }
        }
    }
    if !violations.is_empty() {
        return Err(refused(violations));
    }
    out::print(&json!({"checked": dir, "ok": true}));
    Ok(())
}
