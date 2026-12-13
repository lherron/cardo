"""Local stream connections for hosted modules, including asyncio clients."""
import os
import socket


def _guard(path):
    """Replaced by the short-handler host before loading module code."""


def connect(path):
    """Return a connected blocking socket. The caller owns it."""
    path = os.fspath(path)
    if os.name == 'nt':
        _guard(path)
        return _windows_connect(path)
    stream = socket.socket(socket.AF_UNIX)
    try:
        stream.connect(path)
        return stream
    except BaseException:
        stream.close()
        raise


if os.name == 'nt':
    import ctypes as c

    # CPython initializes Winsock but does not expose sockaddr_un on Windows.
    _ws = c.WinDLL('ws2_32', use_last_error=True)
    _ws.socket.argtypes = [c.c_int] * 3
    _ws.socket.restype = c.c_size_t
    _ws.connect.argtypes = [c.c_size_t, c.c_void_p, c.c_int]
    _ws.closesocket.argtypes = [c.c_size_t]

    class _Address(c.Structure):
        _fields_ = [('family', c.c_ushort), ('path', c.c_char * 108)]

    def _windows_connect(path):
        raw = os.fsencode(path)
        if len(raw) >= 108 or b'\0' in raw:
            raise OSError('invalid AF_UNIX socket path')
        address = _Address(1, raw)
        handle = _ws.socket(1, socket.SOCK_STREAM, 0)
        if handle == c.c_size_t(-1).value:
            raise c.WinError(c.get_last_error())
        try:
            if _ws.connect(handle, c.byref(address), c.sizeof(address)):
                raise c.WinError(c.get_last_error())
            return socket.socket(fileno=handle)
        except BaseException:
            _ws.closesocket(handle)
            raise
