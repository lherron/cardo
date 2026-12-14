//! Windows process-tree ownership. Only the host holds job handles.
//! A waiter observes the root independently of pipe EOF (which a descendant
//! can prevent), including when no request is in flight.
use std::collections::BTreeMap;
use std::io;
use std::os::windows::io::{AsHandle, AsRawHandle, FromRawHandle, OwnedHandle};
use std::os::windows::process::CommandExt;
use std::process::{Child, Command};
use std::ptr::null;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use windows_sys::Win32::{
    Foundation::{HANDLE, INVALID_HANDLE_VALUE},
    System::{Diagnostics::ToolHelp::*, JobObjects::*, Threading::*},
};

static JOBS: Mutex<BTreeMap<u32, Arc<OwnedHandle>>> = Mutex::new(BTreeMap::new());

// Cleanup must still reach the registered handles after a thread panics.
fn jobs() -> MutexGuard<'static, BTreeMap<u32, Arc<OwnedHandle>>> {
    JOBS.lock().unwrap_or_else(PoisonError::into_inner)
}

// Private termination status, converted at the two exit-reporting boundaries.
pub(crate) const KILLED: u32 = 0xe043_0009;

fn owned(handle: HANDLE) -> io::Result<OwnedHandle> {
    if handle.is_null() || handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // All callers pass freshly created kernel handles.
    Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
}

fn job() -> io::Result<OwnedHandle> {
    unsafe {
        let job = owned(CreateJobObjectW(null(), null()))?;
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        if SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&raw const limits).cast(),
            size_of_val(&limits) as u32,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(job)
    }
}

// Stable std keeps the primary thread handle private. Before the first
// resume the suspended process has just its initial thread.
fn primary_thread(pid: u32) -> io::Result<OwnedHandle> {
    unsafe {
        let snapshot = owned(CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0))?;
        let mut entry = THREADENTRY32 {
            dwSize: size_of::<THREADENTRY32>() as u32,
            ..Default::default()
        };
        let mut more = Thread32First(snapshot.as_raw_handle(), &mut entry);
        while more != 0 {
            if entry.th32OwnerProcessID == pid {
                let thread = owned(OpenThread(
                    THREAD_SUSPEND_RESUME | THREAD_QUERY_LIMITED_INFORMATION,
                    0,
                    entry.th32ThreadID,
                ))?;
                if GetProcessIdOfThread(thread.as_raw_handle()) == pid {
                    return Ok(thread);
                }
            }
            more = Thread32Next(snapshot.as_raw_handle(), &mut entry);
        }
        Err(io::Error::other("suspended primary thread unavailable"))
    }
}

pub(crate) fn kill(pid: u32) -> bool {
    let jobs = jobs();
    jobs.get(&pid)
        .is_some_and(|job| unsafe { TerminateJobObject(job.as_raw_handle(), KILLED) != 0 })
}

fn assign(child: &Child, job: Arc<OwnedHandle>) -> io::Result<()> {
    let pid = child.id();
    if unsafe { AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let thread = primary_thread(pid)?;
    let process = child.as_handle().try_clone_to_owned()?;
    jobs().insert(pid, job.clone());
    let waiter = std::thread::Builder::new().spawn(move || {
        unsafe {
            WaitForSingleObject(process.as_raw_handle(), INFINITE);
            TerminateJobObject(job.as_raw_handle(), KILLED);
        }
        let mut jobs = jobs();
        if jobs
            .get(&pid)
            .is_some_and(|current| Arc::ptr_eq(current, &job))
        {
            jobs.remove(&pid);
        }
    });
    if let Err(error) = waiter {
        jobs().remove(&pid);
        return Err(error);
    }
    if unsafe { ResumeThread(thread.as_raw_handle()) } == u32::MAX {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(crate) fn spawn(command: &mut Command) -> io::Result<Child> {
    let unavailable = |e| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            format!("containment_unavailable: {e}"),
        )
    };
    let job = Arc::new(job().map_err(unavailable)?);
    let mut child = command
        .creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW)
        .spawn()?;
    if let Err(error) = assign(&child, job) {
        let _ = child.kill();
        let _ = child.wait();
        return Err(unavailable(error));
    }
    Ok(child)
}
