use super::*;
use std::{
    ffi::OsString,
    os::windows::{
        ffi::{OsStrExt, OsStringExt},
        fs::OpenOptionsExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    ptr::{null, null_mut},
};
use windows_sys::Win32::{
    Foundation::*,
    Security::{Authorization::*, *},
    Storage::FileSystem::*,
    System::{Com::CoTaskMemFree, Threading::*},
    UI::Shell::{FOLDERID_LocalAppData, KF_FLAG_DONT_VERIFY, SHGetKnownFolderPath},
};

/// The identity of an open file: its volume serial number and file id.
pub fn file_identity(file: &File) -> io::Result<FileIdentity> {
    let mut id = FILE_ID_INFO::default();
    // SAFETY: the live file and output buffer cover the entire synchronous call.
    unsafe {
        if GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileIdInfo,
            (&raw mut id).cast(),
            size_of::<FILE_ID_INFO>() as u32,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(FileIdentity(
        id.VolumeSerialNumber,
        u128::from_ne_bytes(id.FileId.Identifier),
    ))
}

/// The identity of the file `path` names now, following links.
pub fn path_identity(path: &Path) -> io::Result<FileIdentity> {
    file_identity(
        &File::options()
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?,
    )
}

/// The current user's cardo directory: `cardo` under the local application data
/// folder. It is not created.
pub fn user_dir() -> io::Result<PathBuf> {
    let mut buf = null_mut();
    // SAFETY: the shell allocates a terminated UTF-16 string on success.
    unsafe {
        let hr = SHGetKnownFolderPath(
            &FOLDERID_LocalAppData,
            KF_FLAG_DONT_VERIFY as u32,
            null_mut(),
            &mut buf,
        );
        let result = if hr < 0 {
            Err(io::Error::other(format!("LocalAppData HRESULT {hr:#x}")))
        } else {
            let mut len = 0;
            while *buf.add(len) != 0 {
                len += 1;
            }
            Ok(
                PathBuf::from(OsString::from_wide(std::slice::from_raw_parts(buf, len)))
                    .join("cardo"),
            )
        };
        CoTaskMemFree(buf.cast());
        result
    }
}

fn handle(raw: HANDLE) -> io::Result<OwnedHandle> {
    if raw.is_null() {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: callers transfer a newly opened process or token handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
    }
}

/// Whether a process with this id is running, including one the current user may
/// not query.
pub fn pid_runs(pid: u32) -> bool {
    unsafe {
        let process = match handle(OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid)) {
            Ok(p) => p,
            Err(e) => return e.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32),
        };
        let mut code = 0;
        GetExitCodeProcess(process.as_raw_handle(), &mut code) != 0 && code == STILL_ACTIVE as u32
    }
}

// Keep the token buffer alive for the entire use of the embedded SID.
fn with_user<T>(f: impl FnOnce(PSID) -> io::Result<T>) -> io::Result<T> {
    unsafe {
        let mut raw = null_mut();
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut raw) == 0 {
            return Err(io::Error::last_os_error());
        }
        let token = handle(raw)?;
        let mut len = 0;
        GetTokenInformation(token.as_raw_handle(), TokenUser, null_mut(), 0, &mut len);
        if len == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut buf = vec![0usize; (len as usize).div_ceil(size_of::<usize>())];
        let ptr = buf.as_mut_ptr().cast();
        if GetTokenInformation(token.as_raw_handle(), TokenUser, ptr, len, &mut len) == 0 {
            return Err(io::Error::last_os_error());
        }
        f((*ptr.cast::<TOKEN_USER>()).User.Sid)
    }
}

fn check(code: u32) -> io::Result<()> {
    if code == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(code as i32))
    }
}

// Address the socket reparse point itself.
fn security_file(path: &Path, access: u32) -> io::Result<File> {
    File::options()
        .access_mode(access)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
}

/// Whether the current user owns `path` itself; a reparse point is not followed.
pub fn owned_by_me(path: &Path) -> io::Result<bool> {
    let file = security_file(path, READ_CONTROL)?;
    with_user(|user| unsafe {
        let mut owner = null_mut();
        let mut desc = null_mut();
        check(GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            null_mut(),
            null_mut(),
            &mut desc,
        ))?;
        let equal = !owner.is_null() && EqualSid(owner, user) != 0;
        LocalFree(desc);
        Ok(equal)
    })
}

// Keep the token user, SYSTEM SID and ACL alive through the operation.
fn with_private_acl(f: impl FnOnce(PSID, *mut ACL) -> io::Result<()>) -> io::Result<()> {
    with_user(|user| unsafe {
        let mut system = [0u32; SECURITY_MAX_SID_SIZE as usize / 4];
        let mut len = size_of_val(&system) as u32;
        let sid = system.as_mut_ptr().cast();
        if CreateWellKnownSid(WinLocalSystemSid, null_mut(), sid, &mut len) == 0 {
            return Err(io::Error::last_os_error());
        }
        let entries = [user, sid].map(|p| EXPLICIT_ACCESS_W {
            grfAccessPermissions: FILE_ALL_ACCESS,
            grfAccessMode: SET_ACCESS,
            Trustee: TRUSTEE_W {
                TrusteeForm: TRUSTEE_IS_SID,
                ptstrName: p.cast(),
                ..Default::default()
            },
            ..Default::default()
        });
        let mut acl = null_mut();
        check(SetEntriesInAclW(2, entries.as_ptr(), null(), &mut acl))?;
        let result = f(user, acl);
        LocalFree(acl.cast());
        result
    })
}

/// Elevated processes can default to the Administrators group as owner.
/// Supply the user SID and protected ACL at creation, before exposing the name.
pub fn create_private_dir(path: &Path) -> io::Result<()> {
    let mut name: Vec<_> = path.as_os_str().encode_wide().collect();
    if name.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "NUL in directory path",
        ));
    }
    name.push(0);
    with_private_acl(|user, acl| {
        let mut desc = SECURITY_DESCRIPTOR {
            Revision: 1,
            Control: SE_DACL_PRESENT | SE_DACL_PROTECTED,
            Owner: user,
            Dacl: acl,
            ..Default::default()
        };
        let attrs = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: (&raw mut desc).cast(),
            bInheritHandle: 0,
        };
        // SAFETY: name is terminated and all descriptor storage lives through creation.
        if unsafe { CreateDirectoryW(name.as_ptr(), &attrs) } == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    })
}

/// Replace inherited access with exactly the process user and LocalSystem.
pub fn restrict_to_owner(path: &Path) -> io::Result<()> {
    let file = security_file(path, WRITE_DAC | READ_CONTROL)?;
    with_private_acl(|_, acl| unsafe {
        let result = SetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            acl,
            null(),
        );
        check(result)
    })
}
