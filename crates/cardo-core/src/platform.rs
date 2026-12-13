//! Per-user storage, file identity and process liveness for local hosts.
use std::{
    fs::File,
    io,
    path::{Path, PathBuf},
};

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::*;

/// Stable while a handle to the file is open.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FileIdentity(u64, u128);

#[cfg(unix)]
pub fn file_identity(file: &File) -> io::Result<FileIdentity> {
    Ok(identity(file.metadata()?))
}
#[cfg(unix)]
pub fn path_identity(path: &Path) -> io::Result<FileIdentity> {
    Ok(identity(path.metadata()?))
}
#[cfg(unix)]
fn identity(m: std::fs::Metadata) -> FileIdentity {
    use std::os::unix::fs::MetadataExt;
    FileIdentity(m.dev(), m.ino().into())
}
#[cfg(unix)]
pub fn user_dir() -> io::Result<PathBuf> {
    std::env::var_os("HOME")
        .filter(|h| !h.is_empty())
        .map(|h| PathBuf::from(h).join(".cache/cardo"))
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "HOME unset"))
}
#[cfg(unix)]
pub fn owned_by_me(path: &Path) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;
    Ok(path.symlink_metadata()?.uid() == unsafe { libc::geteuid() })
}
#[cfg(unix)]
pub fn restrict_to_owner(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mode = if path.symlink_metadata()?.is_dir() {
        0o700
    } else {
        0o600
    };
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}
#[cfg(unix)]
pub fn pid_runs(pid: u32) -> bool {
    unsafe {
        libc::kill(pid as libc::pid_t, 0) == 0
            || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
}

/// Home for the default root, redirectable independently of the OS cache.
pub fn home_dir() -> Option<PathBuf> {
    std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" }).map(PathBuf::from)
}

#[cfg(unix)]
pub fn create_private_dir(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new().mode(0o700).create(path)
}
