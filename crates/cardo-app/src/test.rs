//! `cardo_app::test::start(app)`: the whole app in this process on a
//! scratch root (`docs/cardo-lattice-v1.md` §9.1). Everything `run` does
//! happens, except what belongs to a process: no signal handlers, no ready
//! line on stdout, no panic hook. Stop it with [`Running::stop`]; dropping it
//! stops it too.

use crate::args::{Args, Paths};
use crate::record::Record;
use crate::service::Trigger;
use crate::{App, Exit, Mode};
use cardo_core::graph::Rules;
use crossbeam_channel::Sender;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::JoinHandle;

/// A serving app started by [`start`]. Its scratch root is removed when it
/// stops, unless `CARDO_APP_TEST_KEEP` is set.
pub struct Running {
    /// The mount it serves as.
    pub mount: String,
    /// The paths it uses.
    pub paths: Paths,
    triggers: Sender<Trigger>,
    thread: Option<JoinHandle<Exit>>,
    scratch: Option<PathBuf>,
}

/// A start that did not serve: its exit and where its record is.
pub struct Refused {
    /// The exit a process would have had.
    pub exit: Exit,
    /// The paths it was given; the record is at `paths.record`.
    pub paths: Paths,
}

impl Refused {
    /// The record the refused start left, if it got the lock.
    pub fn record(&self) -> Option<Record> {
        Record::read(&self.paths.record).ok()
    }
}

/// Starts `app` and returns once it serves. A start that refuses returns
/// its exit code; the record it left is under the scratch root, which is
/// then kept for reading.
///
/// The root is a fresh directory under `/tmp`, short enough for a socket
/// path, unless the app's standard arguments name one.
pub fn start<R: Rules + Send + 'static>(mut app: App<R>) -> Result<Running, Box<Refused>>
where
    R::Edit: Send,
{
    let mut args: Args = app.args.take().unwrap_or_default();
    let scratch = args.root.is_none().then(scratch_root);
    if let Some(root) = &scratch {
        args.root = Some(root.clone());
    }
    let name = app.name.clone();
    let mount = crate::args::mount(&name, args.instance.as_deref());
    let start_args = args.clone();
    let (trigger_tx, triggers) = crossbeam_channel::unbounded();
    let (ready_tx, ready) = crossbeam_channel::bounded(1);
    let mode = Mode {
        process: None,
        triggers: (trigger_tx.clone(), triggers),
        ready: Some(ready_tx),
    };
    let thread = std::thread::Builder::new()
        .name(format!("cardo-app-test:{mount}"))
        .spawn(move || app.serve(start_args, mode, None))
        .expect("spawn the app's thread");
    let result = ready.recv();
    let paths = Paths::new(&name, &args);
    match result {
        Ok(Ok(())) => Ok(Running {
            mount,
            paths,
            triggers: trigger_tx,
            thread: Some(thread),
            scratch,
        }),
        Ok(Err(code)) => {
            let _ = thread.join();
            Err(Box::new(Refused {
                exit: Exit(code),
                paths,
            }))
        }
        Err(_) => Err(Box::new(Refused {
            exit: thread.join().unwrap_or(Exit::FAILED),
            paths,
        })),
    }
}

fn scratch_root() -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let root = PathBuf::from(format!(
        "/tmp/cardo-app-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&root);
    root
}

impl Running {
    /// The socket the wire listens on.
    pub fn socket(&self) -> &Path {
        &self.paths.socket
    }

    /// The registry record as it is on disk now.
    pub fn record(&self) -> Option<Record> {
        Record::read(&self.paths.record).ok()
    }

    /// Shuts down in order, as `kernel.stop` does, and answers the exit.
    pub fn stop(mut self) -> Exit {
        let _ = self
            .triggers
            .send(Trigger::Stop("cardo_app::test stop".into()));
        self.join()
    }

    /// Waits for the app to stop on its own (`kernel.stop`, a failure).
    pub fn wait(mut self) -> Exit {
        self.join()
    }

    fn join(&mut self) -> Exit {
        let exit = self
            .thread
            .take()
            .map_or(Exit::OK, |thread| thread.join().unwrap_or(Exit::FAILED));
        if let Some(root) = self.scratch.take()
            && std::env::var_os("CARDO_APP_TEST_KEEP").is_none()
        {
            let _ = std::fs::remove_dir_all(root);
        }
        exit
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.thread.is_some() {
            let _ = self.triggers.send(Trigger::Stop("dropped".into()));
            self.join();
        }
    }
}
