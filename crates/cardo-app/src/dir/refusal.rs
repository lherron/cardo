//! Module load and unload refusals for the wire and application boundary.

use super::*;

/// One refused load: one violation per problem
/// (`docs/cardo-lattice-v1.md` §6.2).
#[derive(Clone, Debug)]
pub(crate) struct Refused {
    pub(crate) code: String,
    pub(crate) message: String,
    pub(crate) violations: Vec<Value>,
    pub(super) version: Option<String>,
}

impl Refused {
    pub(super) fn new(dir: &Path, mut violations: Vec<Value>) -> Refused {
        // Refusals name module.json; a module whose manifest is app.json
        // reads the file it has.
        if manifest_name(dir) == "app.json" {
            for violation in &mut violations {
                for key in ["path", "message", "fix"] {
                    if let Some(text) = violation[key].as_str() {
                        violation[key] = json!(text.replace("module.json", "app.json"));
                    }
                }
            }
        }
        let code = violations
            .first()
            .and_then(|v| v["rule"].as_str())
            .unwrap_or("directory_refused")
            .to_string();
        let lines: Vec<String> = violations
            .iter()
            .map(|v| {
                format!(
                    "{}: {}",
                    v["path"].as_str().unwrap_or(""),
                    v["message"].as_str().unwrap_or("")
                )
            })
            .collect();
        Refused {
            code,
            message: format!(
                "module {} did not load: {}",
                dir.display(),
                lines.join("; ")
            ),
            violations,
            version: None,
        }
    }

    pub(super) fn with_version(mut self, version: Option<String>) -> Self {
        self.version = version;
        self
    }

    pub(super) fn one(dir: &Path, path: &str, rule: &str, message: String, fix: String) -> Refused {
        Refused::new(dir, vec![violation(path, rule, &message, &fix)])
    }

    /// A refused unload: one violation, its message as given.
    pub(super) fn unload(
        dir: &Path,
        path: &str,
        rule: &str,
        message: String,
        fix: String,
    ) -> Refused {
        let mut refused = Refused::one(dir, path, rule, message.clone(), fix);
        refused.message = format!("{} was not unloaded: {message}", dir.display());
        refused
    }

    pub(super) fn from_registry_failure(dir: &Path, failure: DispatchFailure) -> Refused {
        if failure.code == "owner_timeout" {
            let owner = failure.details["owner"].as_str().unwrap_or("");
            return Refused::one(
                dir,
                owner,
                "waiting",
                failure.message,
                "retry activation after the owner is ready".into(),
            );
        }
        Self::from_failure(dir, failure, "", "fix the declarations the violation names")
    }

    pub(super) fn from_failure(
        dir: &Path,
        failure: DispatchFailure,
        path: &str,
        fix: &str,
    ) -> Refused {
        let mut violations: Vec<Value> = failure.details["violations"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for v in &mut violations {
            if v["fix"].as_str().is_none_or(str::is_empty) {
                v["fix"] = json!(fix);
            }
        }
        if violations.is_empty() {
            violations.push(violation(path, &failure.code, &failure.message, fix));
        }
        let mut refused = Refused::new(dir, violations);
        refused.code = failure.code;
        refused
    }

    pub(super) fn row(&self) -> Value {
        json!({"code": self.code, "message": self.message, "violations": self.violations})
    }

    pub(crate) fn into_wire(self) -> DispatchFailure {
        DispatchFailure {
            code: self.code,
            message: self.message,
            details: json!({"violations": self.violations}),
        }
    }

    pub(crate) fn into_failure(self) -> Failure {
        let fix = self
            .violations
            .first()
            .and_then(|v| v["fix"].as_str())
            .unwrap_or("")
            .to_string();
        Failure::new(&self.code, self.message, fix)
    }
}
