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
    let usage = || Fail::Usage("check DIR [--app NAME] [--var NAME=VALUE]...".into());
    let (words, vars) = crate::dirs::take_vars(words).map_err(|_| usage())?;
    let (dir, app) = match words.as_slice() {
        [dir] => (dir, None),
        [dir, flag, app] if flag == "--app" => (dir, Some(app.as_str())),
        _ => return Err(usage()),
    };
    let (mut violations, unresolved) =
        cardo_app::environment::check_with_vars(root, Path::new(dir), app, &vars);
    if app.is_none() {
        for violation in &mut violations {
            if violation["rule"] == "foreign_prefix" {
                let fix = violation["fix"].as_str().unwrap_or("");
                violation["fix"] = json!(format!(
                    "{fix}; for a kernel's own module use cardo check DIR --app <name>"
                ));
            }
        }
    }
    // Which cardo checked: a module is checked against this cardo's
    // rules, which may not be its kernel's.
    let cardo = crate::version();
    if !violations.is_empty() {
        let Fail::Refused(error) = refused(violations) else {
            unreachable!("refused builds a refusal")
        };
        out::print(&json!({"cardo": cardo, "ok": false, "error": error}));
        eprintln!("cardo {cardo}");
        out::refusal_lines(&error);
        return Err(Fail::Script(out::EXIT_REFUSED));
    }
    let mut checked = json!({"cardo": cardo, "checked": dir, "ok": true});
    if !unresolved.is_empty() {
        // Offline, a kernel variable only `serve` supplies is listed, not
        // refused (lattice §3.5.1).
        let hints: Vec<String> = unresolved
            .iter()
            .filter(|name| cardo_app::authoring::is_literal_text(name))
            .map(|name| {
                format!(
                    "{{{name}}} reads as literal text, not a kernel variable: write {{{{ and }}}} for a literal brace, as in \"{{{{{name}}}}}\""
                )
            })
            .collect();
        checked["unresolved_vars"] = json!(unresolved);
        if !hints.is_empty() {
            checked["hints"] = json!(hints);
        }
    }
    out::print(&checked);
    Ok(())
}
