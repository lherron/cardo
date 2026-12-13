//! Blocking local AF_UNIX streams shared by hosts and clients.
#[cfg(unix)]
pub use std::os::unix::net::{UnixListener as LocalListener, UnixStream as LocalStream};
#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::*;
