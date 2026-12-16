//! Blocking local AF_UNIX streams shared by hosts and clients.
mod retry;
pub use retry::{AcceptRetry, out_of_descriptors};
#[cfg(unix)]
pub use std::os::unix::net::{UnixListener as LocalListener, UnixStream as LocalStream};
#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::*;
