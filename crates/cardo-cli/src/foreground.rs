//! The command run by the stock kernel's main-thread opening.

use cardo_app::{App, RunOptions, StopSignal};
use crossbeam_channel::Receiver;
use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

pub(crate) fn run(
    app: App,
    argv: Vec<String>,
    lock_wait: Duration,
    report: &dyn Fn(i32, serde_json::Value),
) -> i32 {
    let (signal, signals) = crossbeam_channel::bounded(1);
    let status = Arc::new(AtomicI32::new(-1));
    let child_status = status.clone();
    let exit = app
        .main_thread(move |ctx| {
            child_status.store(run_child(&argv, signals, ctx.stopping()), Ordering::Relaxed);
            Ok(())
        })
        .run_reporting_start(
            RunOptions {
                lock_wait: Some(lock_wait),
                ready_on_stderr: true,
                signal: Some(signal),
            },
            Some(report),
        );
    match status.load(Ordering::Relaxed) {
        -1 => exit.0,
        code => code,
    }
}

fn signal_number(name: &str) -> libc::c_int {
    if name == "SIGINT" {
        libc::SIGINT
    } else {
        libc::SIGTERM
    }
}

fn run_child(argv: &[String], signals: Receiver<String>, stopping: &StopSignal) -> i32 {
    if let Ok(signal) = signals.try_recv() {
        return 128 + signal_number(&signal);
    }
    let [program, args @ ..] = argv else {
        unreachable!("serve requires a command");
    };
    let mut command = Command::new(program);
    command.args(args).process_group(0);
    let terminal = ForegroundTerminal::find();
    if let Some(terminal) = &terminal {
        let fd = terminal.fd;
        // SAFETY: this calls only async-signal-safe POSIX functions before exec.
        unsafe {
            command.pre_exec(move || set_foreground(fd, libc::getpgrp()));
        }
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            eprintln!("cardo serve: {program}: {error}");
            return if error.kind() == io::ErrorKind::NotFound {
                127
            } else {
                126
            };
        }
    };
    let group = child.id() as libc::pid_t;
    let status = loop {
        let signal = signals
            .try_recv()
            .ok()
            .map(|name| signal_number(&name))
            .or_else(|| stopping.is_set().then_some(libc::SIGTERM));
        if let Some(signal) = signal {
            // Keep the group leader unreaped until both signals have been sent.
            // This also reaches descendants when the leader exits first.
            signal_group(group, signal);
            std::thread::sleep(Duration::from_millis(250));
            signal_group(group, libc::SIGKILL);
            break child.wait();
        }
        match child.try_wait() {
            Ok(None) => std::thread::sleep(Duration::from_millis(10)),
            Ok(Some(status)) => break Ok(status),
            Err(error) => break Err(error),
        }
    };
    match status {
        Ok(status) => status
            .code()
            .or_else(|| status.signal().map(|signal| 128 + signal))
            .unwrap_or(1),
        Err(error) => {
            eprintln!("cardo serve: wait for {program}: {error}");
            1
        }
    }
}

fn signal_group(group: libc::pid_t, signal: libc::c_int) {
    // SAFETY: the unreaped child is the leader of this process group.
    unsafe { libc::killpg(group, signal) };
}

struct ForegroundTerminal {
    fd: libc::c_int,
    parent_group: libc::pid_t,
}

impl ForegroundTerminal {
    fn find() -> Option<Self> {
        // SAFETY: both calls only inspect process or terminal state.
        let parent_group = unsafe { libc::getpgrp() };
        [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO]
            .into_iter()
            .find(|&fd| unsafe { libc::tcgetpgrp(fd) } == parent_group)
            .map(|fd| Self { fd, parent_group })
    }
}

impl Drop for ForegroundTerminal {
    fn drop(&mut self) {
        if let Err(error) = set_foreground(self.fd, self.parent_group) {
            eprintln!("cardo serve: restore terminal: {error}");
        }
    }
}

fn set_foreground(fd: libc::c_int, group: libc::pid_t) -> io::Result<()> {
    // SAFETY: the signal sets are valid, and the mask is local to this thread.
    // A background process group may call tcsetpgrp while SIGTTOU is blocked.
    unsafe {
        let mut blocked = std::mem::zeroed();
        let mut original = std::mem::zeroed();
        libc::sigemptyset(&mut blocked);
        libc::sigaddset(&mut blocked, libc::SIGTTOU);
        let error = libc::pthread_sigmask(libc::SIG_BLOCK, &blocked, &mut original);
        if error != 0 {
            return Err(io::Error::from_raw_os_error(error));
        }
        let result = if libc::tcsetpgrp(fd, group) == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        };
        libc::pthread_sigmask(libc::SIG_SETMASK, &original, std::ptr::null_mut());
        result
    }
}
