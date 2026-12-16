use crate::LocalListener;
use std::io;
use std::time::{Duration, Instant};

/// Between looks for a free descriptor while the process is out of them.
const PAUSE: Duration = Duration::from_millis(100);
/// Between warnings while it stays out of them.
const WARN_EVERY: Duration = Duration::from_secs(10);

/// What an accept loop does with a failed accept, kept for the loop's life.
#[derive(Default)]
pub struct AcceptRetry {
    warned: Option<Instant>,
}

impl AcceptRetry {
    /// Whether to accept again. An aborted or interrupted accept passes at
    /// once. Out of descriptors, this waits until one frees: open connections
    /// keep working, and new ones wait in the backlog. macOS discards the
    /// connection whose accept failed, so accepting again any sooner would
    /// lose another. `warn` hears of it at most every ten seconds. Any other
    /// failure is the listener's, and the loop ends.
    pub fn after(
        &mut self,
        listener: &LocalListener,
        failure: &io::Error,
        warn: impl FnOnce(&io::Error),
    ) -> bool {
        if matches!(
            failure.kind(),
            io::ErrorKind::ConnectionAborted | io::ErrorKind::Interrupted
        ) {
            return true;
        }
        if !out_of_descriptors(failure) {
            return false;
        }
        if self.warned.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
            self.warned = Some(Instant::now());
            warn(failure);
        }
        loop {
            std::thread::sleep(PAUSE);
            if descriptor_free(listener) {
                return true;
            }
        }
    }
}

#[cfg(unix)]
fn descriptor_free(listener: &LocalListener) -> bool {
    !matches!(listener.try_clone(), Err(failure) if out_of_descriptors(&failure))
}
/// Winsock has no duplicate to try here, so the next accept is the look.
#[cfg(windows)]
fn descriptor_free(_: &LocalListener) -> bool {
    true
}

/// The process or the system has no descriptor left for a new socket.
pub fn out_of_descriptors(failure: &io::Error) -> bool {
    // ENFILE and EMFILE, the same on macOS and Linux.
    #[cfg(unix)]
    let codes = [23, 24];
    #[cfg(windows)]
    let codes = [windows_sys::Win32::Networking::WinSock::WSAEMFILE];
    failure
        .raw_os_error()
        .is_some_and(|code| codes.contains(&code))
}
