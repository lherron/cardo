//! Local (AF_UNIX) sockets for tokio, with one API on Unix and Windows.
//!
//! Use this crate directly to write an async client or server for a cardo
//! socket without the rest of cardo. A program without tokio uses
//! `cardo-local` instead.
//!
//! ```
//! use cardo_local_tokio::{LocalListener, LocalStream};
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! # #[tokio::main]
//! # async fn main() -> std::io::Result<()> {
//! let path = std::env::temp_dir().join(format!("tokio-{}.sock", std::process::id()));
//! let listener = LocalListener::bind(&path)?;
//! let (client, server) = tokio::join!(LocalStream::connect(&path), listener.accept());
//! let (mut client, mut server) = (client?, server?);
//!
//! client.write_all(b"ping").await?;
//! let mut received = [0; 4];
//! server.read_exact(&mut received).await?;
//! assert_eq!(&received, b"ping");
//!
//! // Dropping a listener leaves its socket file behind.
//! drop(listener);
//! std::fs::remove_file(&path)?;
//! # Ok(())
//! # }
//! ```
//!
//! The API is [`LocalListener::bind`] and
//! [`LocalListener::accept`], [`LocalStream::connect`] and
//! [`LocalStream::into_split`], with [`OwnedReadHalf`] and [`OwnedWriteHalf`]
//! implementing tokio's `AsyncRead` and `AsyncWrite`. On Unix these wrap
//! tokio's own Unix socket types. On Windows they wrap `cardo_local`'s
//! AF_UNIX sockets registered with tokio's Winsock readiness, with no copy
//! threads.
//!
//! `connect` runs the connect on tokio's blocking pool on Windows. Dropping
//! the future does not stop that call: it completes in the background and
//! the socket is closed. Callers that need a bound wait wrap `connect` in a
//! timeout. A path longer than the platform's socket path limit is refused
//! by `bind` and `connect` with `InvalidInput`.
use std::{
    io,
    path::Path,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

#[cfg(unix)]
mod imp {
    pub(crate) type Listener = tokio::net::UnixListener;
    pub(crate) type Stream = tokio::net::UnixStream;
    pub(crate) type Read = tokio::net::unix::OwnedReadHalf;
    pub(crate) type Write = tokio::net::unix::OwnedWriteHalf;

    pub(crate) fn bind(path: &std::path::Path) -> std::io::Result<Listener> {
        Listener::bind(path)
    }
    pub(crate) async fn accept(listener: &Listener) -> std::io::Result<Stream> {
        listener.accept().await.map(|(stream, _)| stream)
    }
    pub(crate) async fn connect(path: &std::path::Path) -> std::io::Result<Stream> {
        Stream::connect(path).await
    }
}

#[cfg(windows)]
mod imp {
    use std::{
        io,
        os::windows::io::{FromRawSocket, IntoRawSocket},
        path::Path,
    };
    use tokio::{io::Interest, net::TcpStream};

    pub(crate) struct Listener {
        socket: cardo_local::LocalListener,
        readiness: TcpStream,
    }
    pub(crate) type Stream = TcpStream;
    pub(crate) type Read = tokio::net::tcp::OwnedReadHalf;
    pub(crate) type Write = tokio::net::tcp::OwnedWriteHalf;

    /// Tokio's Winsock registration handles byte streams regardless of
    /// address family. The handle is never used for TCP options or
    /// addresses: the public types expose neither.
    fn register(socket: impl IntoRawSocket) -> io::Result<TcpStream> {
        // SAFETY: transfers sole ownership of a nonblocking Winsock stream socket.
        TcpStream::from_std(unsafe {
            std::net::TcpStream::from_raw_socket(socket.into_raw_socket())
        })
    }

    fn stream(socket: cardo_local::LocalStream) -> io::Result<TcpStream> {
        socket.set_nonblocking(true)?;
        register(socket)
    }

    pub(crate) fn bind(path: &Path) -> io::Result<Listener> {
        let socket = cardo_local::LocalListener::bind(path)?;
        socket.set_nonblocking(true)?;
        let readiness = register(socket.try_clone()?)?;
        Ok(Listener { socket, readiness })
    }
    pub(crate) async fn accept(listener: &Listener) -> io::Result<Stream> {
        let (socket, _) = listener
            .readiness
            .async_io(Interest::READABLE, || listener.socket.accept())
            .await?;
        stream(socket)
    }
    pub(crate) async fn connect(path: &Path) -> io::Result<Stream> {
        let path = path.to_owned();
        let socket = tokio::task::spawn_blocking(move || cardo_local::LocalStream::connect(path))
            .await
            .map_err(io::Error::other)??;
        stream(socket)
    }
}

/// A bound local socket accepting [`LocalStream`]s. Dropping it does not
/// remove the socket file.
pub struct LocalListener(imp::Listener);

/// A connected local stream.
pub struct LocalStream(imp::Stream);

/// The read half of a [`LocalStream`].
pub struct OwnedReadHalf(imp::Read);

/// The write half of a [`LocalStream`]. Dropping or shutting it down
/// half-closes the stream.
pub struct OwnedWriteHalf(imp::Write);

impl LocalListener {
    /// Binds `path`. The caller removes a stale file first.
    pub fn bind(path: impl AsRef<Path>) -> io::Result<Self> {
        imp::bind(path.as_ref()).map(Self)
    }

    /// The next connection. Cancel-safe: a dropped `accept` loses no connection.
    pub async fn accept(&self) -> io::Result<LocalStream> {
        imp::accept(&self.0).await.map(LocalStream)
    }
}

impl LocalStream {
    /// Connects to the listener at `path`.
    pub async fn connect(path: impl AsRef<Path>) -> io::Result<Self> {
        imp::connect(path.as_ref()).await.map(Self)
    }

    /// Splits the stream into halves that separate tasks can own.
    pub fn into_split(self) -> (OwnedReadHalf, OwnedWriteHalf) {
        let (read, write) = self.0.into_split();
        (OwnedReadHalf(read), OwnedWriteHalf(write))
    }
}

macro_rules! async_read {
    ($ty:ty) => {
        impl AsyncRead for $ty {
            fn poll_read(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Pin::new(&mut self.0).poll_read(cx, buf)
            }
        }
    };
}
macro_rules! async_write {
    ($ty:ty) => {
        impl AsyncWrite for $ty {
            fn poll_write(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                Pin::new(&mut self.0).poll_write(cx, buf)
            }
            fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.0).poll_flush(cx)
            }
            fn poll_shutdown(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<io::Result<()>> {
                Pin::new(&mut self.0).poll_shutdown(cx)
            }
        }
    };
}
async_read!(LocalStream);
async_write!(LocalStream);
async_read!(OwnedReadHalf);
async_write!(OwnedWriteHalf);
