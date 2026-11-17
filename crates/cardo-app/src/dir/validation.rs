use super::{check_for, violation};
use serde_json::Value;
use std::path::Path;

/// Offline validation: declarations and all Python files, with no kernel or
/// program supervisor. The scratch interpreter sees the current environment.
pub(crate) fn validate(root: &Path, dir: &Path, app: Option<&str>) -> Vec<Value> {
    let mut bad = Vec::new();
    let mut checked = match check_for(dir, app) {
        Ok(checked) => Some(checked),
        Err(refused) => {
            bad.extend(refused.violations);
            None
        }
    };
    let name = match crate::environment::name(dir) {
        Ok(name) => name,
        Err(v) => {
            if bad.is_empty() {
                bad.push(v);
            }
            return bad;
        }
    };
    let python = || -> Result<Value, Value> {
        let _held = crate::environment::lock(root, &name, false)?;
        let pin =
            crate::environment::select(root, &name, dir, crate::environment::pinned()?, None)?;
        let config = pin.worker("cardo.check", &[]);
        let output = std::process::Command::new(&config.executable)
            .args(["-m", &config.module])
            .arg(dir)
            .arg(&name)
            .args(app)
            .env("PYTHONPATH", &config.python_path)
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .output()
            .map_err(|e| {
                crate::environment::violation(
                    "check_failed",
                    e,
                    "check the directory's interpreter",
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
            if let Some(checked) = &mut checked {
                checked.checks = value["checks"].as_array().cloned().unwrap_or_default();
                checked.operations = value["operations"].as_array().cloned().unwrap_or_default();
            }
        }
        Err(v) => bad.push(v),
    }
    if let Some(checked) = checked {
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
                    "fix the directory declarations",
                )),
            }
        }
    }
    bad
}
