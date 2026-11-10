"""Process shell: take the protocol before importing any user code."""
import importlib
import json
import os
import sys
import threading
import time
import traceback

from cardo import Stopped


class Program:
    def __init__(self, config, channel):
        self.config = config
        self._channel = channel
        self._stop = threading.Event()
        self._last_alive = float('-inf')

    @property
    def stopping(self):
        return self._stop.is_set()

    def alive(self):
        now = time.monotonic()
        if now - self._last_alive >= 1:
            os.write(self._channel, b'{"alive":{}}\n')
            self._last_alive = now

    def wait(self, seconds):
        end = time.monotonic() + max(0, seconds)
        while True:
            if self.stopping:
                raise Stopped()
            self.alive()
            remaining = end - time.monotonic()
            if remaining <= 0:
                return
            self._stop.wait(min(1, remaining))


def _stdin(program, grace):
    # Ignore further input. Only EOF is a control message.
    while sys.stdin.buffer.read(4096):
        pass
    program._stop.set()
    # No I/O after EOF. This must work with blocked stderr and a hung main.
    time.sleep(grace)
    os._exit(0)


def main():
    channel = os.dup(1)
    os.set_inheritable(channel, False)
    os.dup2(2, 1)
    try:
        entry, flag, grace_ms = sys.argv[1:]
        if flag != '--grace-ms':
            raise ValueError('expected --grace-ms')
        grace = max(0, int(grace_ms)) / 1000
        config = json.loads(sys.stdin.buffer.readline())
        if not isinstance(config, dict):
            raise ValueError('config must be an object')
        program = Program(config, channel)
        program.alive()
        threading.Thread(target=_stdin, args=(program, grace), daemon=True).start()
        module, _, function = entry.partition(':')
        getattr(importlib.import_module(module), function or 'main')(program)
    except Stopped:
        os._exit(0)
    except SystemExit as error:
        os._exit((error.code & 255) if isinstance(error.code, int) else 1)
    except BaseException:
        try:
            traceback.print_exc()
        finally:
            os._exit(1)
    os._exit(0)


if __name__ == '__main__':
    main()
