"""Observe a registry entry without disturbing its publisher."""
import errno
import os

if os.name == 'nt':
    import ctypes as c
    from ctypes import wintypes as w
    import msvcrt

    _kernel = c.WinDLL('kernel32', use_last_error=True)
    _kernel.OpenProcess.argtypes = [w.DWORD, w.BOOL, w.DWORD]
    _kernel.OpenProcess.restype = w.HANDLE
    _kernel.GetExitCodeProcess.argtypes = [w.HANDLE, c.POINTER(w.DWORD)]
    _kernel.CloseHandle.argtypes = [w.HANDLE]
    _kernel.CreateFileW.argtypes = [w.LPCWSTR, w.DWORD, w.DWORD, c.c_void_p,
                                    w.DWORD, w.DWORD, w.HANDLE]
    _kernel.CreateFileW.restype = w.HANDLE

    def pid_runs(pid):
        """Whether a process with this pid is running."""
        if pid > 0xffffffff:
            return False
        process = _kernel.OpenProcess(0x1000, False, pid)  # QUERY_LIMITED_INFORMATION
        if not process:
            return c.get_last_error() == 5  # access denied
        try:
            code = w.DWORD()
            if not _kernel.GetExitCodeProcess(process, c.byref(code)):
                return c.get_last_error() == 5
            return code.value == 259  # STILL_ACTIVE
        finally:
            _kernel.CloseHandle(process)

    def _shared(path, flags):
        access = 0x80000000 | (0x40000000 if flags & os.O_RDWR else 0)
        # SHARE_READ | SHARE_WRITE | SHARE_DELETE, OPEN_EXISTING. Publication
        # renames over the old record even while another reader holds it.
        handle = _kernel.CreateFileW(path, access, 7, None, 3, 0, None)
        if handle == w.HANDLE(-1).value:
            raise c.WinError(c.get_last_error())
        try:
            return msvcrt.open_osfhandle(handle, flags & (os.O_RDWR | os.O_BINARY))
        except BaseException:
            _kernel.CloseHandle(handle)
            raise

    def locked(file):
        """Whether another process holds this file's lock."""
        file.seek(0)
        try:
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as error:
            return error.errno in (errno.EACCES, errno.EAGAIN)
        msvcrt.locking(file.fileno(), msvcrt.LK_UNLCK, 1)
        return False
else:
    import fcntl

    _shared = None

    def pid_runs(pid):
        """True when a process with this pid exists; raises OSError when none does."""
        try:
            os.kill(pid, 0)
        except PermissionError:
            pass
        return True

    def locked(file):
        """Whether another process holds this file's lock."""
        try:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            return error.errno in (errno.EACCES, errno.EAGAIN)
        fcntl.flock(file, fcntl.LOCK_UN)
        return False


def open_file(path, mode='rb'):
    """Open a registry file; on Windows, without blocking its replacement."""
    return open(path, mode, opener=_shared)
