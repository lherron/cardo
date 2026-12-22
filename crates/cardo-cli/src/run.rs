//! One script in the operator's pinned interpreter (`docs/cardo-lattice-v1.md` §5.7).
use crate::out::{self, Fail};
use cardo_execution::interpreter;
use serde_json::json;
#[cfg(unix)]
use std::io::Read;
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::{net::UnixStream, process::CommandExt};
use std::path::Path;

pub fn python_path() -> Result<(), Fail> {
    let missing = |message: String| {
        out::refused(
            "python_not_installed",
            "",
            &message,
            "install the CLI from a cardo checkout with `just install-cli`",
        )
    };
    let lib = interpreter::installed_lib("cardo").map_err(|error| missing(error.to_string()))?;
    let path = lib.join("python");
    let package = path.join("cardo");
    if !package.join("__init__.py").is_file() {
        return Err(missing(format!(
            "Python client is absent from {}",
            package.display()
        )));
    }
    let (major, minor) = cardo_runtime::wire3::PROTOCOL;
    out::line(
        &json!({"path": path, "package": package, "protocol": {"major": major, "minor": minor}}),
    );
    Ok(())
}

#[cfg(unix)]
pub fn run(root: &Path, words: &[String]) -> Result<(), Fail> {
    use crate::args::Words;
    // Everything after the first `--` belongs to the script, flags included.
    let (words, script_args) = match words.iter().position(|word| word == "--") {
        Some(at) => (&words[..at], &words[at + 1..]),
        None => (words, &[][..]),
    };
    let words = Words::parse("run", words, &["--timeout", "--max-output"], &[])?;
    if words.positional.len() > 1 {
        return Err(Fail::invalid(
            "run takes one script path, or - for stdin; put the script's own arguments after --"
                .into(),
        ));
    }
    let seconds = words.seconds_or("--timeout", 120.0)?;
    let cap = words.one("--max-output")?.unwrap_or("65536");
    let cap: u64 = cap
        .parse()
        .map_err(|_| Fail::bad(cap, "--max-output is a nonnegative byte count"))?;
    let pin = cardo_app::environment::pinned()
        .map_err(|v| Fail::Refused(serde_json::json!({"code": v["rule"], "message": v["message"], "details": {"violations": [v]}})))?;
    let config = pin.worker("cardo.run", &[]);
    let cli = std::env::current_exe().map_err(|e| Fail::invalid(e.to_string()))?;
    // The supervisor reports startup errors on a private channel. Script
    // stdout, stderr and even an exit of 1 remain the script's once spawned.
    let setup_error = |error: std::io::Error| {
        out::refused(
            "run_unavailable",
            "run",
            &error.to_string(),
            "check the script path and run directory permissions",
        )
    };
    let (mut report, supervisor) = UnixStream::pair().map_err(setup_error)?;
    let fd = supervisor.as_raw_fd();
    let mut command = cardo_runtime::component_command(config.executable);
    command
        .args(["-u", "-m", "cardo.run", "--root"])
        .arg(root)
        .args([
            "--timeout",
            &seconds.to_string(),
            "--max-output",
            &cap.to_string(),
        ])
        .arg(words.positional.first().map(String::as_str).unwrap_or("-"))
        .arg("--")
        .args(script_args)
        .env("PYTHONPATH", config.python_path)
        .env("CARDO_RUN_CLI", cli)
        .env("CARDO_RUN_STARTUP_FD", fd.to_string());
    // SAFETY: fcntl only changes the supervisor socket in the child before
    // exec. Python's subprocess closes this descriptor when starting the script.
    unsafe {
        command.pre_exec(move || {
            if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let mut child = command.spawn().map_err(|e| {
        Fail::usage(
            "bad_value",
            "python",
            format!("run: {e}; check the pinned Python interpreter"),
        )
    })?;
    drop(supervisor);
    let status = child.wait().map_err(setup_error)?;
    let mut message = String::new();
    report.read_to_string(&mut message).map_err(setup_error)?;
    if !message.is_empty() {
        // The supervisor already printed its diagnostic on stderr.
        out::failure_envelope(
            None,
            out::refusal(
                "run_unavailable",
                "run",
                &message,
                "check the script path and run directory permissions",
            ),
            "refusal",
            &[],
        );
        return Err(Fail::Script(out::EXIT_REFUSED));
    }
    if status.success() {
        Ok(())
    } else {
        Err(Fail::Script(status.code().unwrap_or(4).clamp(0, 255) as u8))
    }
}

#[cfg(windows)]
pub fn run(_: &Path, _: &[String]) -> Result<(), Fail> {
    Err(out::refused(
        "unsupported_platform",
        "",
        "cardo run requires Unix",
        "use a Unix host",
    ))
}
