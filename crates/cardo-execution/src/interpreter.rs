//! The recorded Python interpreter, and the `cardo` package that goes with it
//! (`docs/cardo-programs-v1.md` §3).
//!
//! A product installs once: [`install`] writes the embedded package and records
//! the interpreter in `runtime.json`. Its kernel then calls [`resolve`]. The
//! package always matches the cardo revision the product was built with.
use crate::{ExecutionError, worker::WorkerConfiguration};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::{env, fs};
include!(concat!(env!("OUT_DIR"), "/package.rs"));

/// An interpreter, and the directory of the `cardo` package to run it with.
#[derive(Clone, Debug)]
pub struct Pin {
    executable: String,
    package_dir: PathBuf,
    recorded_version: Option<String>,
    resolved_from: String,
}
fn refusal(code: &str, message: impl ToString) -> ExecutionError {
    ExecutionError::new(code, message.to_string())
}
fn report(executable: &str) -> Result<Value, ExecutionError> {
    let mut probe = crate::worker::component_command(executable);
    probe.args([
        "-c",
        concat!(
            "import json,platform,sys; print(json.dumps(dict(",
            "python_version=platform.python_version(),",
            "python_implementation=platform.python_implementation(),",
            "version=list(sys.version_info[:3]))))"
        ),
    ]);
    let output = crate::command::output(&mut probe).map_err(|e| {
        let code = if crate::command::containment_failed(&e) {
            "containment_unavailable"
        } else {
            "interpreter_unavailable"
        };
        refusal(code, format!("{executable}: {e}"))
    })?;
    if !output.status.success() {
        return Err(refusal(
            "interpreter_unavailable",
            String::from_utf8_lossy(&output.stderr),
        ));
    }
    serde_json::from_slice(&output.stdout).map_err(|e| refusal("interpreter_invalid", e))
}
impl Pin {
    /// A pin with no record behind it, for a run from a source tree and for tests.
    pub fn from_parts(executable: impl Into<String>, package_dir: impl Into<PathBuf>) -> Self {
        Self {
            executable: executable.into(),
            package_dir: package_dir.into(),
            recorded_version: None,
            resolved_from: "parts".into(),
        }
    }
    /// How to run `module` on this interpreter, with the package first on the path and
    /// then `extra_python_path`.
    pub fn worker(
        &self,
        module: impl Into<String>,
        extra_python_path: &[PathBuf],
    ) -> WorkerConfiguration {
        let paths =
            std::iter::once(self.package_dir.clone()).chain(extra_python_path.iter().cloned());
        WorkerConfiguration {
            executable: self.executable.clone(),
            module: module.into(),
            python_path: env::join_paths(paths)
                .expect("valid Python paths")
                .to_string_lossy()
                .into_owned(),
        }
    }
    /// Runs the interpreter and reports its live version beside the recorded one, and
    /// where it was resolved from. A difference is reported, not refused.
    pub fn probe(&self) -> Result<Value, ExecutionError> {
        let live = report(&self.executable)?;
        #[cfg(windows)]
        if live["python_implementation"] != "CPython"
            || (live["version"][0].as_u64(), live["version"][1].as_u64()) < (Some(3), Some(12))
        {
            return Err(refusal(
                "interpreter_unsupported",
                "requires CPython 3.12 or newer",
            ));
        }
        Ok(
            json!({"executable": self.executable, "recorded_version": self.recorded_version,
            "live_version": live["python_version"], "implementation": live["python_implementation"],
            "resolved_from": self.resolved_from}),
        )
    }
}
/// Reads the installed record in `lib_dir`. When the environment variable named
/// `env_override` is set, its value is the interpreter instead, and the record may
/// be missing. There is no fallback to a `python3` on `PATH`.
pub fn resolve(lib_dir: &Path, env_override: &str) -> Result<Pin, ExecutionError> {
    let path = lib_dir.join("runtime.json");
    let override_value = env::var_os(env_override);
    let record = match fs::read(&path) {
        Ok(bytes) => Some(
            serde_json::from_slice::<Value>(&bytes)
                .map_err(|e| refusal("runtime_malformed", format!("{}: {e}", path.display())))?,
        ),
        Err(_) if override_value.is_some() => None,
        Err(e) => {
            return Err(refusal(
                "runtime_missing",
                format!("{}: {e}", path.display()),
            ));
        }
    };
    if let Some(record) = &record {
        for field in [
            "python_executable",
            "python_version",
            "python_implementation",
        ] {
            if record.get(field).and_then(Value::as_str).is_none() {
                return Err(refusal(
                    "runtime_malformed",
                    format!("{}: missing string {field}", path.display()),
                ));
            }
        }
    }
    let (executable, resolved_from) = if let Some(value) = override_value {
        (
            value.to_string_lossy().into_owned(),
            format!("environment:{env_override}"),
        )
    } else {
        (
            record.as_ref().unwrap()["python_executable"]
                .as_str()
                .unwrap()
                .into(),
            path.display().to_string(),
        )
    };
    if !Path::new(&executable).is_file() {
        return Err(refusal(
            "interpreter_missing",
            format!("interpreter does not exist: {executable}"),
        ));
    }
    Ok(Pin {
        executable,
        package_dir: lib_dir.join("python"),
        recorded_version: record.and_then(|r| r["python_version"].as_str().map(str::to_owned)),
        resolved_from,
    })
}
/// `<prefix>/lib/<product>`, for a running executable in `<prefix>/bin`, with
/// symlinks resolved.
pub fn installed_lib(product: &str) -> Result<PathBuf, ExecutionError> {
    let executable = env::current_exe()
        .and_then(fs::canonicalize)
        .map_err(|e| refusal("runtime_missing", e))?;
    let prefix = executable
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| refusal("runtime_missing", "executable has no install prefix"))?;
    Ok(prefix.join("lib").join(product))
}
/// Installs the embedded package under `lib_dir` and records `interpreter`, which
/// must be a CPython of at least `minimum_version`; cardo's own floor is 3.11, or
/// 3.12 on Windows. `extra` is a JSON object merged into the record. The record is
/// written last, so an interrupted install does not name a package it lacks.
pub fn install(
    lib_dir: &Path,
    interpreter: &Path,
    minimum_version: (u32, u32),
    extra: Value,
) -> Result<Pin, ExecutionError> {
    let mut record = extra
        .as_object()
        .cloned()
        .ok_or_else(|| refusal("invalid_argument", "extra runtime keys must be an object"))?;
    // Absolute, but as the caller named it. Resolving symlinks would record
    // a package manager's versioned path (Homebrew's Cellar), which the next
    // patch upgrade deletes; the named path survives it.
    let executable = std::path::absolute(interpreter)
        .ok()
        .filter(|path| path.is_file())
        .ok_or_else(|| {
            refusal(
                "interpreter_missing",
                format!("interpreter does not exist: {}", interpreter.display()),
            )
        })?
        .to_string_lossy()
        .into_owned();
    let mut live = report(&executable)?;
    let number = |index| {
        live["version"]
            .get(index)
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| refusal("interpreter_invalid", "missing or invalid version"))
    };
    let floor = if cfg!(windows) { (3, 12) } else { (3, 11) };
    let found = (number(0)?, number(1)?);
    if live["python_implementation"] != "CPython" || found < minimum_version.max(floor) {
        return Err(refusal(
            "interpreter_unsupported",
            format!(
                "requires CPython >= {}.{} (cardo floor {}.{})",
                minimum_version.0, minimum_version.1, floor.0, floor.1
            ),
        ));
    }
    let io = |e| refusal("runtime_install_failed", e);
    fs::create_dir_all(lib_dir.join("python")).map_err(io)?;
    // A unique sibling staging directory prevents partially written packages.
    let suffix = format!(
        "{}.{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let stage = lib_dir.join("python").join(format!(".cardo-{suffix}"));
    fs::create_dir(&stage).map_err(io)?;
    for (name, bytes) in PACKAGE {
        let target = stage.join(name);
        fs::create_dir_all(target.parent().unwrap()).map_err(io)?;
        fs::write(target, bytes).map_err(io)?;
    }
    let package = lib_dir.join("python/cardo");
    let old = lib_dir.join("python").join(format!(".old-{suffix}"));
    let swap_error = |e: std::io::Error| {
        let _ = fs::remove_dir_all(&stage);
        if cfg!(windows) && matches!(e.raw_os_error(), Some(5 | 32 | 33)) {
            refusal("runtime_busy", e)
        } else {
            io(e)
        }
    };
    if package.exists() {
        fs::rename(&package, &old).map_err(swap_error)?;
    }
    if let Err(error) = fs::rename(&stage, &package) {
        if old.exists() {
            fs::rename(&old, &package).map_err(io)?;
        }
        return Err(swap_error(error));
    }
    if old.exists() {
        fs::remove_dir_all(old).map_err(io)?;
    }
    record.insert("python_executable".into(), json!(executable));
    record.insert("python_version".into(), live["python_version"].take());
    record.insert(
        "python_implementation".into(),
        live["python_implementation"].take(),
    );
    let temp = lib_dir.join(format!(".runtime-{suffix}.json"));
    fs::write(&temp, serde_json::to_vec_pretty(&record).unwrap()).map_err(io)?;
    fs::rename(temp, lib_dir.join("runtime.json")).map_err(io)?;
    Ok(Pin {
        executable,
        package_dir: lib_dir.join("python"),
        recorded_version: record["python_version"].as_str().map(str::to_owned),
        resolved_from: lib_dir.join("runtime.json").display().to_string(),
    })
}
