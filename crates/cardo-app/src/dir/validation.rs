use super::{check_for, violation};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;

/// Offline validation: declarations and all Python files, with no kernel or
/// program supervisor. The scratch interpreter sees the current environment.
pub(crate) fn validate(
    root: &Path,
    dir: &Path,
    app: Option<&str>,
    values: &BTreeMap<String, String>,
) -> (Vec<Value>, Vec<String>) {
    let mut bad = Vec::new();
    let vars = super::interfaces::Vars {
        values: values.clone(),
        offline: true,
    };
    let mut checked = match check_for(dir, app, &vars, &super::interfaces::reserved()) {
        Ok(checked) => Some(checked),
        Err(refused) => {
            bad.extend(refused.violations);
            None
        }
    };
    let unresolved: Vec<String> = checked
        .as_ref()
        .map(|c| c.interfaces.unresolved.iter().cloned().collect())
        .unwrap_or_default();
    let definitions = checked
        .as_ref()
        .map_or_else(|| serde_json::json!({}), |c| c.definitions());
    let name = match crate::environment::name(dir) {
        Ok(name) => name,
        Err(v) => {
            if bad.is_empty() {
                bad.push(v);
            }
            return (bad, unresolved);
        }
    };
    let python = || -> Result<Value, Value> {
        let _held = crate::environment::lock(root, &name, false)?;
        let pin =
            crate::environment::select(root, &name, dir, crate::environment::pinned()?, None)?;
        let config = pin.worker("cardo.check", &[]);
        let mut command = cardo_runtime::component_command(&config.executable);
        command
            .args(["-m", &config.module])
            .env("PYTHONPATH", &config.python_path);
        #[cfg(windows)]
        command.env("PYTHONIOENCODING", "utf-8");
        let output = cardo_execution::command::output(
            command
                .arg(dir)
                .arg(&name)
                .args(app)
                .env("PYTHONDONTWRITEBYTECODE", "1")
                .env("CARDO_CHECK_DEFINITIONS", definitions.to_string())
                .env(
                    "CARDO_CHECK_RESERVED",
                    serde_json::json!(super::interfaces::reserved()).to_string(),
                ),
        )
        .map_err(|e| {
            crate::environment::violation(
                if cardo_execution::command::containment_failed(&e) {
                    "containment_unavailable"
                } else {
                    "check_failed"
                },
                e,
                "check the module's interpreter",
            )
        })?;
        if !output.status.success() {
            return Err(crate::environment::violation(
                "check_failed",
                String::from_utf8_lossy(&output.stderr),
                "fix the scratch process error",
            ));
        }
        serde_json::from_slice(&output.stdout).map_err(|e| {
            crate::environment::violation("check_failed", e, "keep stdout free of non-JSON output")
        })
    };
    match python() {
        Ok(value) => {
            bad.extend(value["violations"].as_array().cloned().unwrap_or_default());
            if let Some(operations) = value["program_operations"].as_array() {
                bad.extend(super::command_name_violations(
                    app.unwrap_or(&name),
                    operations,
                ));
            }
            if let Some(checked) = &mut checked {
                checked.checks = value["checks"].as_array().cloned().unwrap_or_default();
                checked.operations = value["operations"].as_array().cloned().unwrap_or_default();
            }
        }
        Err(v) => bad.push(v),
    }
    if let Some(mut checked) = checked {
        // Nothing to collide with offline; only what nothing implements.
        let empty = super::Taken {
            operations: Default::default(),
            types: Default::default(),
            graphs: Default::default(),
        };
        bad.extend(checked.bind_operations(&empty, app.unwrap_or(&name)));
        if let Err(refused) = checked.check_checks(dir) {
            bad.extend(refused.violations);
        }
        if let Err(refused) = super::feeds::check_mappers(dir, &checked) {
            bad.extend(refused.violations);
        }
        use cardo_core::registry::{ProviderDeclarations, Registry};
        let parsed = ProviderDeclarations::from_json(&checked.provider())
            .and_then(|d| Registry::new().enable(d));
        if let Err(error) = parsed {
            match error {
                cardo_core::Refusal::ActivationRefused { violations, .. }
                | cardo_core::Refusal::SchemaRefused { violations } => {
                    bad.extend(violations.into_iter().map(|v| {
                        violation(
                            &v.path,
                            &v.rule,
                            &v.message,
                            "fix the declaration the violation names",
                        )
                    }));
                }
                other => bad.push(violation(
                    "types",
                    "declarations_invalid",
                    &other.to_string(),
                    "fix the module's declarations",
                )),
            }
        }
    }
    (bad, unresolved)
}
