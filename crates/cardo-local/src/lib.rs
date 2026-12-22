//! Blocking local (AF_UNIX) sockets with one API on Unix and Windows, for
//! hosts and clients that do not use an async runtime.
//!
//! On Unix, [`LocalListener`] and [`LocalStream`] are the standard library's
//! own types. On Windows, where the standard library has none, they are thin
//! types over Winsock with the same method names. [`AcceptRetry`] tells an
//! accept loop what to do when `accept` fails.
//!
//! Use this crate directly to write a client or a server for a cardo socket
//! without the rest of cardo. A tokio program uses `cardo-local-tokio`
//! instead.
//!
//! ```
//! use cardo_local::{LocalListener, LocalStream};
//! use std::io::{Read, Write};
//!
//! let path = std::env::temp_dir().join(format!("local-{}.sock", std::process::id()));
//! let listener = LocalListener::bind(&path)?;
//! let mut client = LocalStream::connect(&path)?;
//! let (mut server, _) = listener.accept()?;
//!
//! client.write_all(b"ping")?;
//! let mut received = [0; 4];
//! server.read_exact(&mut received)?;
//! assert_eq!(&received, b"ping");
//!
//! // Dropping a listener leaves its socket file behind.
//! drop(listener);
//! std::fs::remove_file(&path)?;
//! # Ok::<(), std::io::Error>(())
//! ```
mod retry;
pub use retry::{AcceptRetry, out_of_descriptors};
#[cfg(unix)]
pub use std::os::unix::net::{UnixListener as LocalListener, UnixStream as LocalStream};
#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::*;
