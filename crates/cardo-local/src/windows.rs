use socket2::{Domain, SockAddr, Socket, Type};
use std::{
    io::{self, Read, Write},
    net::Shutdown,
    os::windows::io::{AsRawSocket, FromRawSocket, IntoRawSocket, RawSocket},
    path::{Path, PathBuf},
    time::Duration,
};

/// A connected local stream. `Read` and `Write` are implemented for it and
/// for a shared reference to it, so one thread can read while another writes.
#[derive(Debug)]
pub struct LocalStream(Socket);
/// A bound local socket that accepts [`LocalStream`]s. Dropping it does not
/// remove the socket file.
#[derive(Debug)]
pub struct LocalListener(Socket);

/// One end's socket address.
#[derive(Debug)]
pub struct LocalAddr(Option<PathBuf>);
impl LocalAddr {
    /// The path the socket is bound to, or `None` for an unbound socket, such
    /// as a connecting client's.
    pub fn as_pathname(&self) -> Option<&Path> {
        self.0.as_deref()
    }
    fn from_addr(addr: SockAddr) -> Self {
        // SOCKADDR_UN starts with a two-byte family followed by a UTF-8
        // pathname. Only read the bytes returned by Winsock.
        if !addr.is_unix() || addr.len() <= 2 {
            return Self(None);
        }
        let data = unsafe {
            std::slice::from_raw_parts(addr.as_ptr().cast::<u8>().add(2), addr.len() as usize - 2)
        };
        let name = data.split(|b| *b == 0).next().unwrap_or_default();
        Self(
            std::str::from_utf8(name)
                .ok()
                .filter(|s| !s.is_empty())
                .map(PathBuf::from),
        )
    }
}
fn address(path: &Path) -> io::Result<SockAddr> {
    if path.as_os_str().as_encoded_bytes().contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "NUL in socket path",
        ));
    }
    SockAddr::unix(path)
}
impl LocalListener {
    /// Creates the socket file at `path` and listens on it. The caller removes
    /// a stale file first.
    pub fn bind(path: impl AsRef<Path>) -> io::Result<Self> {
        let socket = Socket::new(Domain::UNIX, Type::STREAM, None)?;
        socket.bind(&address(path.as_ref())?)?;
        socket.listen(128)?;
        Ok(Self(socket))
    }
    /// Waits for the next connection. The stream it returns is blocking, even
    /// when the listener is not.
    pub fn accept(&self) -> io::Result<(LocalStream, LocalAddr)> {
        let (socket, addr) = self.0.accept()?;
        // Winsock inherits the listener's nonblocking mode.
        socket.set_nonblocking(false)?;
        Ok((LocalStream(socket), LocalAddr::from_addr(addr)))
    }
    /// An endless iterator that calls [`accept`](Self::accept) for each item.
    pub fn incoming(&self) -> impl Iterator<Item = io::Result<LocalStream>> + '_ {
        std::iter::repeat_with(|| self.accept().map(|(s, _)| s))
    }
}
impl LocalStream {
    /// Connects to the listener at `path`.
    pub fn connect(path: impl AsRef<Path>) -> io::Result<Self> {
        let socket = Socket::new(Domain::UNIX, Type::STREAM, None)?;
        socket.connect(&address(path.as_ref())?)?;
        Ok(Self(socket))
    }
    /// Shuts down like Unix `shutdown(2)`, including its effect on other
    /// threads: shutting the read side (`Read` or `Both`) makes a read
    /// blocked on this socket return. Winsock's shutdown alone leaves a
    /// blocking `recv` waiting, so the socket's pending I/O is cancelled as
    /// well. Winsock cannot cancel one direction, so on Windows a write
    /// blocked at that moment is interrupted too. `Write` cancels nothing:
    /// a half-close leaves a concurrent read waiting for the peer's reply.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        let shut = self.0.shutdown(how);
        if how != Shutdown::Write {
            // SAFETY: the handle is this live socket; a null OVERLAPPED
            // cancels every pending request on it and touches no Rust memory.
            unsafe {
                windows_sys::Win32::System::IO::CancelIoEx(
                    self.0.as_raw_socket() as windows_sys::Win32::Foundation::HANDLE,
                    std::ptr::null(),
                );
            }
        }
        shut
    }
    /// Limits how long a read waits. `None` waits without limit.
    pub fn set_read_timeout(&self, d: Option<Duration>) -> io::Result<()> {
        self.0.set_read_timeout(d)
    }
    /// Limits how long a write waits. `None` waits without limit.
    pub fn set_write_timeout(&self, d: Option<Duration>) -> io::Result<()> {
        self.0.set_write_timeout(d)
    }
}
macro_rules! socket_impl {
    ($ty:ty) => {
        impl $ty {
            /// The address this end is bound to.
            pub fn local_addr(&self) -> io::Result<LocalAddr> {
                self.0.local_addr().map(LocalAddr::from_addr)
            }
            /// A second handle to the same socket.
            pub fn try_clone(&self) -> io::Result<Self> {
                self.0.try_clone().map(Self)
            }
            /// Whether calls return `WouldBlock` instead of waiting.
            pub fn set_nonblocking(&self, b: bool) -> io::Result<()> {
                self.0.set_nonblocking(b)
            }
        }
        impl AsRawSocket for $ty {
            fn as_raw_socket(&self) -> RawSocket {
                self.0.as_raw_socket()
            }
        }
        impl IntoRawSocket for $ty {
            fn into_raw_socket(self) -> RawSocket {
                self.0.into_raw_socket()
            }
        }
        impl FromRawSocket for $ty {
            unsafe fn from_raw_socket(raw: RawSocket) -> Self {
                // SAFETY: the caller transfers ownership of a valid socket.
                Self(unsafe { Socket::from_raw_socket(raw) })
            }
        }
    };
}
socket_impl!(LocalListener);
socket_impl!(LocalStream);
macro_rules! stream_io {
    ($ty:ty) => {
        impl Read for $ty {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                (&self.0).read(buf)
            }
        }
        impl Write for $ty {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                (&self.0).write(buf)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
    };
}
stream_io!(LocalStream);
stream_io!(&LocalStream);
