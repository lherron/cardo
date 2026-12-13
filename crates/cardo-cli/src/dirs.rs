//! Directories (design `cardo-lattice-v1.md` §3.2, §3.8;
//! `docs/cardo-lattice-v1.md` §3.8): `cardo serve DIR`, `cardo <mount> load DIR`
//! and `cardo <mount> unload NAME`, and the install step that gives the
//! `cardo` binary its pinned interpreter.

use crate::out::{self, Fail};
use cardo_client::cli::Session;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::Duration;

const SERVE_USAGE: &str = "cardo serve DIR [--modules-dir PATH] [--var NAME=VALUE]...";
const ONCE_USAGE: &str = "[--once [--lock-wait SECONDS] -- COMMAND [ARG…]]";
pub(crate) const ONCE_HELP: &str = "\
cardo serve DIR --once [--lock-wait SECONDS] -- COMMAND [ARG…]
  Serve for one command. The ready line goes to stderr and stdout belongs to COMMAND.
  Wait up to SECONDS for the instance lock (default 60). Timeout exits 75 with the holder's PID when available.
  Each caller gets its own kernel. The command inherits stdio and supplies its own --root if needed.
  Unsupported: work between runs, subscriptions, watches and streams across runs, sharing or handing off a kernel,
  idle exit, client-triggered startup, and Rust kernel binaries. Wire and discovery are the same as serve.";

pub(crate) fn serve_help() -> String {
    format!(
        "{SERVE_USAGE} {}\n{ONCE_HELP}",
        cardo_app::args::STANDARD_USAGE
    )
}

/// Takes every `--var NAME=VALUE` out of `argv`: the kernel variables a
/// module's command bindings may name (lattice §3.5.1).
pub(crate) fn take_vars(
    argv: &[String],
) -> Result<(Vec<String>, std::collections::BTreeMap<String, String>), String> {
    let mut rest = Vec::new();
    let mut vars = std::collections::BTreeMap::new();
    let mut words = argv.iter();
    while let Some(word) = words.next() {
        let pair = if word == "--var" {
            words
                .next()
                .ok_or_else(|| "--var takes NAME=VALUE".to_string())?
                .clone()
        } else if let Some(pair) = word.strip_prefix("--var=") {
            pair.to_owned()
        } else {
            rest.push(word.clone());
            continue;
        };
        let Some((name, value)) = pair.split_once('=').filter(|(n, _)| !n.is_empty()) else {
            return Err(format!("--var {pair:?} is not NAME=VALUE"));
        };
        if name == "module" {
            return Err("--var module: {module} is always the module's own directory".into());
        }
        vars.insert(name.to_owned(), value.to_owned());
    }
    Ok((rest, vars))
}

/// `cardo serve DIR [--modules-dir PATH] [--var NAME=VALUE]... [--root R] [--instance I]
/// [--socket S]`: the generic kernel, `App::new(name).dir(DIR).run()` and
/// nothing else, in the foreground. `name` is the module's manifest
/// name, and its `limits` are the kernel's (design §9.2): `batch_seconds`
/// today. Each `--var` is a kernel variable for command bindings.
pub fn serve(root: &Path, argv: &[String]) -> Result<(), Fail> {
    let usage = |problem: &str| {
        Fail::invalid(format!(
            "{problem}\nusage: {SERVE_USAGE} {} {ONCE_USAGE}",
            cardo_app::args::STANDARD_USAGE
        ))
    };
    let separator = argv.iter().position(|word| word == "--");
    let command = separator.map(|at| &argv[at + 1..]);
    let (argv, vars) = match take_vars(&argv[..separator.unwrap_or(argv.len())]) {
        Ok(taken) => taken,
        Err(problem) => return Err(usage(&problem)),
    };
    let mut options = Vec::new();
    let mut modules_dir = None;
    let mut words = argv.into_iter();
    while let Some(word) = words.next() {
        if word == "--modules-dir" {
            let Some(path) = words.next() else {
                return Err(usage("--modules-dir takes a path"));
            };
            if modules_dir.replace(absolute(&path)).is_some() {
                return Err(usage("give --modules-dir once"));
            }
        } else {
            options.push(word);
        }
    }
    let (mut args, rest) = match cardo_app::Args::parse(&options) {
        Ok(parsed) => parsed,
        Err(problem) => return Err(usage(&problem)),
    };
    args.root = Some(root.to_path_buf());
    let mut positionals = Vec::new();
    let mut once = false;
    let mut lock_wait = None;
    let mut words = rest.iter();
    while let Some(word) = words.next() {
        match word.as_str() {
            "--once" if !once => once = true,
            "--once" => return Err(usage("give --once once")),
            "--lock-wait" if lock_wait.is_none() => {
                let Some(seconds) = words.next().and_then(|value| value.parse::<u64>().ok()) else {
                    return Err(usage(
                        "--lock-wait takes a non-negative number of whole seconds",
                    ));
                };
                lock_wait = Some(Duration::from_secs(seconds));
            }
            "--lock-wait" => return Err(usage("give --lock-wait once")),
            _ => positionals.push(word),
        }
    }
    if once && command.is_none_or(<[_]>::is_empty) {
        return Err(usage("--once requires -- COMMAND [ARG…]"));
    }
    if !once && (command.is_some() || lock_wait.is_some()) {
        return Err(usage("-- COMMAND and --lock-wait require --once"));
    }
    if once && cfg!(windows) {
        return Err(out::refused(
            "unsupported_platform",
            "",
            "serve --once requires Unix",
            "use a Unix host",
        ));
    }
    if once {
        // The command owns stdin for the duration of serve --once.
        args.stop_on_stdin_eof = false;
    }
    let [dir] = positionals.as_slice() else {
        return Err(usage("name one module directory"));
    };
    let dir = absolute(dir);
    let (name, limits) = app_name(&dir).map_err(Fail::Refused)?;
    let mut app = cardo_app::App::new(&name).args(args).limits(limits);
    for (name, value) in vars {
        app = app.command_var(name, value);
    }
    if let Some(path) = modules_dir {
        app = app.modules_dir(path);
    }
    let app = app.dir(dir);
    let exit = match command {
        #[cfg(windows)]
        Some(_) => {
            return Err(out::refused(
                "unsupported_platform",
                "",
                "foreground requires Unix",
                "use a Unix host",
            ));
        }
        #[cfg(unix)]
        Some(argv) => crate::foreground::run(
            app,
            argv.to_vec(),
            lock_wait.unwrap_or(Duration::from_secs(60)),
            &out::startup_failure,
        ),
        None => {
            app.run_reporting_start(Default::default(), Some(&out::startup_failure))
                .0
        }
    };
    if exit == 0 {
        Ok(())
    } else {
        Err(Fail::Script(exit.clamp(0, 255) as u8))
    }
}

/// The module's manifest name and limits, read only to compose the
/// kernel; the kernel checks the module in full when it loads it, and a
/// `limits` it refuses refuses the start there.
fn app_name(dir: &Path) -> Result<(String, cardo_app::Limits), Value> {
    let file = cardo_app::manifest_path(dir);
    // A module with only app.json reads that file's name; otherwise module.json.
    let manifest = if file.exists() && file.ends_with("app.json") {
        "app.json"
    } else {
        "module.json"
    };
    let app: Value = std::fs::read(&file)
        .map_err(|e| e.to_string())
        .and_then(|bytes| serde_json::from_slice(&bytes).map_err(|e| e.to_string()))
        .map_err(|error| {
            out::refusal(
                "app_json_invalid",
                manifest,
                &format!("{}: {error}", file.display()),
                "give the module a module.json with at least {\"name\": \"<module name>\"}",
            )
        })?;
    let mut limits = cardo_app::Limits::default();
    if let Some(seconds) = app["limits"]["batch_seconds"].as_u64().filter(|s| *s > 0) {
        limits.batch_seconds = seconds;
    }
    let name = app["name"].as_str().map(str::to_owned).ok_or_else(|| {
        out::refusal(
            "name_missing",
            &format!("{manifest}.name"),
            &format!("{manifest} names no module"),
            &format!("add \"name\": \"<module name>\" to {manifest}"),
        )
    })?;
    Ok((name, limits))
}

fn absolute(path: &str) -> PathBuf {
    let path = PathBuf::from(path);
    if path.is_absolute() {
        path
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    }
}

/// `cardo <mount> load DIR`: `kernel.load {path}`.
pub fn load(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let [dir] = words else {
        return Err(Fail::invalid(
            "load takes one module directory: load DIR".into(),
        ));
    };
    let path = absolute(dir);
    let reply = s.write("kernel.load", json!({"path": path}), None)?;
    out::print(&reply.result);
    Ok(())
}

/// `cardo <mount> unload NAME`: `kernel.unload {name}`.
pub fn unload(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let [name] = words else {
        return Err(Fail::invalid(
            "unload takes one module name: unload NAME".into(),
        ));
    };
    let reply = s.write("kernel.unload", json!({"name": name}), None)?;
    out::print(&reply.result);
    Ok(())
}

/// `cardo install-python LIB PYTHON`: what `just install-cli` runs. Writes
/// cardo's Python package to `LIB/python/cardo/` and the pin to
/// `LIB/runtime.json`, the interpreter `cardo serve` and every directory it
/// loads start from (programs v1 §3).
pub fn install_python(argv: &[String]) -> Result<(), Fail> {
    let [lib, python] = argv else {
        return Err(Fail::invalid(
            "usage: cardo install-python LIB PYTHON".into(),
        ));
    };
    cardo_execution::interpreter::install(Path::new(lib), Path::new(python), (3, 11), json!({}))
        .map(|_| ())
        .map_err(|error| Fail::Refused(error.to_wire()))
}

/// `cardo <mount> calls` and `cancel CALL`.
pub fn calls(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    if !words.is_empty() {
        return Err(Fail::invalid("calls takes no arguments".into()));
    }
    out::print(&s.read("call.list", json!({}), None)?.result);
    Ok(())
}
pub fn cancel(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let [call] = words else {
        return Err(Fail::invalid("cancel takes one call id".into()));
    };
    out::print(&s.write("call.cancel", json!({"call":call}), None)?.result);
    Ok(())
}
