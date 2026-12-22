//! Explicit directory environments (lattice v1 §3.7). Kernels only read;
//! the offline installer alone replaces a venv, under the same file lock.
use cardo_execution::interpreter::{self, Pin};
use serde_json::{Value, json};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::Command;

pub(crate) fn violation(rule: &str, message: impl ToString, fix: impl ToString) -> Value {
    json!({"path": "requirements.txt", "rule": rule, "message": message.to_string(), "fix": fix.to_string()})
}
fn io(error: impl ToString) -> Value {
    violation(
        "environment_unavailable",
        error,
        "check the root's state directory permissions",
    )
}

/// The directory name is validated before it is used as a state path.
pub fn name(dir: &Path) -> Result<String, Value> {
    let app: Value = fs::read(crate::dir::manifest_path(dir))
        .map_err(io)
        .and_then(|b| serde_json::from_slice(&b).map_err(io))?;
    let name = app["name"].as_str().unwrap_or("");
    if !super::dir::valid_name(name) || crate::RESERVED_NAMES.contains(&name) {
        return Err(violation(
            "name_invalid",
            format!(
                "{} needs a valid module name",
                crate::dir::manifest_name(dir)
            ),
            "use lowercase letters, digits, '-' and '_', starting with a letter; commands are reserved",
        ));
    }
    Ok(name.into())
}

/// A stable lock outside the environment being replaced. Loads/checks take
/// shared locks; installers take an exclusive lock. Dropping the file releases it.
pub fn lock(root: &Path, name: &str, install: bool) -> Result<File, Value> {
    let state = root.join("state").join(name);
    fs::create_dir_all(&state).map_err(io)?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(state.join("deps.lock"))
        .map_err(io)?;
    if install {
        file.lock().map_err(io)?;
    } else {
        file.lock_shared().map_err(io)?;
    }
    Ok(file)
}

pub fn venv(root: &Path, name: &str) -> PathBuf {
    root.join("state").join(name).join("venv")
}

const VENV_PYTHON: &str = if cfg!(windows) {
    "Scripts/python.exe"
} else {
    "bin/python"
};

/// cardo's own recorded interpreter, also usable from a build tree.
pub fn pinned() -> Result<Pin, Value> {
    if let (Ok(executable), Some(package)) = (
        std::env::var("CARDO_PYTHON"),
        std::env::var_os("CARDO_PYTHON_PACKAGE"),
    ) {
        return Ok(Pin::from_parts(executable, PathBuf::from(package)));
    }
    let lib = interpreter::installed_lib("cardo").map_err(io)?;
    interpreter::resolve(&lib, "CARDO_PYTHON").map_err(io)
}

/// Reload hook as well as load selection: call while holding the directory
/// lock. A mismatch never mutates the environment or the running generation.
pub fn select(
    root: &Path,
    name: &str,
    dir: &Path,
    pin: Pin,
    own_requirements: Option<&Path>,
) -> Result<Pin, Value> {
    let requirements = dir.join("requirements.txt");
    let bytes = match fs::read(&requirements) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(pin),
        Err(error) => return Err(io(error)),
    };
    if let Some(records) = own_requirements {
        let record = records.join(format!("{name}.txt"));
        if fs::read(&record).ok().as_ref() != Some(&bytes) {
            return Err(violation(
                "dependencies_not_installed",
                format!(
                    "requirements.txt differs from the installer's record, or the record is missing: {}",
                    record.display()
                ),
                "reinstall the kernel to install its packages and requirements records",
            ));
        }
        return Ok(pin);
    }
    let env = venv(root, name);
    let fix = format!("cardo deps install {}", dir.display());
    if fs::read(env.join("requirements.txt")).ok().as_ref() != Some(&bytes)
        || !env.join(VENV_PYTHON).is_file()
        || fs::read_to_string(env.parent().unwrap().join("directory"))
            .ok()
            .as_deref()
            != dir.to_str()
    {
        return Err(violation(
            "dependencies_not_installed",
            "requirements.txt differs from the installed environment, or the environment is missing",
            fix,
        ));
    }
    let config = pin.worker("", &[]);
    Ok(Pin::from_parts(
        env.join(VENV_PYTHON).to_string_lossy(),
        config.python_path,
    ))
}

/// Rebuild in place: pip's entry points contain absolute interpreter paths.
pub fn install(root: &Path, dir: &Path) -> Result<PathBuf, Value> {
    let dir = fs::canonicalize(dir).map_err(io)?;
    let name = name(&dir)?;
    let _held = lock(root, &name, true)?;
    for entry in crate::record::list(root).into_iter().filter(|e| e.live) {
        if entry
            .record
            .dirs
            .iter()
            .any(|d| d.name == name || d.path == dir)
        {
            return Err(violation(
                "directory_loaded",
                format!("{name} is loaded in {}", entry.record.name),
                format!("cardo {} unload {name}", entry.record.name),
            ));
        }
    }
    let env = venv(root, &name);
    let identity = env.parent().unwrap().join("directory");
    // The recorded directory keeps the name while it still holds this module;
    // once it has moved, the environment follows it.
    if let Ok(previous) = fs::read_to_string(&identity)
        && previous != dir.to_string_lossy()
        && self::name(Path::new(&previous)).is_ok_and(|held| held == name)
    {
        return Err(violation(
            "directory_name_conflict",
            format!("{name} already belongs to {previous}"),
            format!(
                "give these modules different names, or remove {previous} if this one replaces it"
            ),
        ));
    }
    let requirements = fs::read(dir.join("requirements.txt")).map_err(io)?;
    let pin = pinned()?;
    fs::write(&identity, dir.to_string_lossy().as_bytes()).map_err(io)?;
    if env.exists() {
        fs::remove_dir_all(&env).map_err(io)?;
    }
    let run = || -> Result<(), Value> {
        command(
            cardo_runtime::component_command(pin.worker("", &[]).executable)
                .args(["-m", "venv"])
                .arg(&env)
                .current_dir(&dir),
        )?;
        command(
            cardo_runtime::component_command(env.join(VENV_PYTHON))
                .args(["-m", "pip", "install", "--disable-pip-version-check", "-r"])
                .arg(dir.join("requirements.txt"))
                .current_dir(&dir),
        )?;
        if fs::read(dir.join("requirements.txt")).map_err(io)? != requirements {
            return Err(violation(
                "requirements_changed",
                "requirements.txt changed during install",
                format!("cardo deps install {}", dir.display()),
            ));
        }
        fs::write(env.join("requirements.txt"), &requirements).map_err(io)
    };
    if let Err(error) = run() {
        if env.exists() {
            fs::remove_dir_all(&env).map_err(io)?;
        }
        return Err(error);
    }
    Ok(env)
}

fn command(command: &mut Command) -> Result<(), Value> {
    let output = cardo_execution::command::output(command).map_err(io)?;
    if output.status.success() {
        return Ok(());
    }
    let lines = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let tail = lines
        .lines()
        .rev()
        .take(20)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("\n");
    Err(violation(
        "dependencies_install_failed",
        tail,
        "fix requirements.txt and run cardo deps install DIR again",
    ))
}

/// Check without a running kernel; one diagnostic per violation.
pub fn check(root: &Path, dir: &Path) -> Vec<Value> {
    check_for_app(root, dir, None)
}

/// Offline own-directory admission for `cardo check --app`.
pub fn check_for_app(root: &Path, dir: &Path, app: Option<&str>) -> Vec<Value> {
    check_with_vars(root, dir, app, &std::collections::BTreeMap::new()).0
}

/// Offline admission with the kernel variables `vars` resolved as `serve`
/// would resolve them: the violations, and each variable a command binding
/// names that `vars` does not supply (lattice §3.5.1).
pub fn check_with_vars(
    root: &Path,
    dir: &Path,
    app: Option<&str>,
    vars: &std::collections::BTreeMap<String, String>,
) -> (Vec<Value>, Vec<String>) {
    match fs::canonicalize(dir) {
        Ok(dir) => super::dir::validate(root, &dir, app, vars),
        Err(e) => (vec![io(e)], Vec::new()),
    }
}
