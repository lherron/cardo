//! One executable run with captured output and a group kill: the runner a
//! command-bound operation uses (lattice §3.5.1).
//!
//! The child runs in a process group of its own, so a kill reaches what it
//! started. No shell runs and nothing is looked up on `PATH`: the caller
//! hands an absolute executable. Stdout and stderr are drained at once on
//! threads of their own; stdout is capped, and a child that writes past the
//! cap is killed. Only the tail of stderr is kept.
//!
//! The deadline and cancellation belong to the caller: [`run`] hands the
//! group's [`WorkerAbort`] to `started` as soon as the child exists, and
//! the caller kills through it. When the child exits, whatever is left in
//! its group is killed, so nothing it started outlives the call.

use crate::worker::WorkerAbort;
use crate::worker::kill;
use std::collections::BTreeMap;
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Start a hosted child. Windows containment is mandatory even for probes.
pub fn spawn(command: &mut Command) -> std::io::Result<Child> {
    #[cfg(windows)]
    return crate::containment::spawn(command);
    #[cfg(unix)]
    command.spawn()
}

/// Distinguish a mandatory containment refusal from an ordinary start error.
pub fn containment_failed(error: &std::io::Error) -> bool {
    cfg!(windows) && error.kind() == std::io::ErrorKind::Unsupported
}

/// Like Command::output for a hosted interpreter or validation command.
pub fn output(command: &mut Command) -> std::io::Result<Output> {
    spawn(
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    )?
    .wait_with_output()
}

pub(crate) fn exit_parts(status: &ExitStatus) -> (Option<i32>, Option<i32>) {
    #[cfg(unix)]
    return (status.code(), status.signal());
    #[cfg(windows)]
    match status.code() {
        Some(code) if code as u32 == crate::containment::KILLED => (None, Some(9)),
        code => (code, None),
    }
}

/// What to run.
pub struct CommandSpec {
    /// `argv[0]` is an absolute path.
    pub argv: Vec<String>,
    /// Written to the child's stdin, which is then closed; `None` gives it
    /// no stdin at all.
    pub stdin: Option<Vec<u8>>,
    pub cwd: PathBuf,
    /// Added to the kernel's own environment.
    pub env: BTreeMap<String, String>,
    pub stdout_cap: usize,
    pub stderr_tail: usize,
}

/// How the child ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Code(i32),
    Signal(i32),
}

pub struct CommandOutput {
    pub exit: Exit,
    pub stdout: Vec<u8>,
    /// Stdout passed the cap; the group was killed.
    pub overflowed: bool,
    /// The last `stderr_tail` bytes of stderr.
    pub stderr: Vec<u8>,
}

/// Runs `spec` to its end. `started` gets the group's abort handle before
/// any output is read. Fails only when the child could not be started.
pub fn run(spec: CommandSpec, started: impl FnOnce(WorkerAbort)) -> std::io::Result<CommandOutput> {
    let (program, args) = spec
        .argv
        .split_first()
        .ok_or_else(|| std::io::Error::other("argv is empty"))?;
    let mut command = crate::worker::component_command(program);
    command
        .args(args)
        .current_dir(&spec.cwd)
        .envs(&spec.env)
        .stdin(if spec.stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    command.process_group(0);
    let mut child = spawn(&mut command)?;
    let abort = WorkerAbort { pid: child.id() };
    started(abort);
    let overflowed = Arc::new(AtomicBool::new(false));
    let mut stdout = child.stdout.take().expect("piped stdout");
    let cap = spec.stdout_cap;
    let over = overflowed.clone();
    let out = std::thread::spawn(move || {
        let mut kept = Vec::new();
        let mut buffer = [0u8; 65536];
        loop {
            match stdout.read(&mut buffer) {
                Ok(0) | Err(_) => break,
                Ok(n) if kept.len() + n > cap => {
                    over.store(true, Ordering::SeqCst);
                    abort.kill();
                    break;
                }
                Ok(n) => kept.extend_from_slice(&buffer[..n]),
            }
        }
        kept
    });
    let mut stderr = child.stderr.take().expect("piped stderr");
    let tail = spec.stderr_tail;
    let err = std::thread::spawn(move || {
        let mut kept = Vec::new();
        let mut buffer = [0u8; 8192];
        while let Ok(n @ 1..) = stderr.read(&mut buffer) {
            kept.extend_from_slice(&buffer[..n]);
            if kept.len() > tail * 2 {
                kept.drain(..kept.len() - tail);
            }
        }
        let cut = kept.len().saturating_sub(tail);
        kept.drain(..cut);
        kept
    });
    if let (Some(bytes), Some(mut stdin)) = (spec.stdin, child.stdin.take()) {
        // A child that never reads its stdin must not block the call.
        std::thread::spawn(move || {
            let _ = stdin.write_all(&bytes);
        });
    }
    let status = child.wait()?;
    // Whatever the child left in its group dies with the call. A group's id
    // is not reused while any member lives, so this reaches only them.
    kill(abort.pid);
    let stdout = out.join().unwrap_or_default();
    let stderr = err.join().unwrap_or_default();
    let exit = match exit_parts(&status) {
        (Some(code), _) => Exit::Code(code),
        (None, Some(signal)) => Exit::Signal(signal),
        (None, None) => Exit::Signal(0),
    };
    Ok(CommandOutput {
        exit,
        stdout,
        overflowed: overflowed.load(Ordering::SeqCst),
        stderr,
    })
}
