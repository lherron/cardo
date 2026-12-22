"""Process shell: take the protocol before importing any user code."""
import importlib
import json
import os
import queue
import sys
import threading
import time
import traceback

from cardo import Stopped, worker


class Program:
    """A running program's side of its host: config, liveness, stop and calls.

    The host's config object is `config`.
    """

    def __init__(self, config, channel):
        self.config = config
        self._channel = channel
        self._stop = threading.Event()
        self._thread = threading.get_ident()
        self._channel_lock = threading.Lock()
        self._requests = queue.Queue()
        self._registered = threading.Event()
        self._operations = None
        self._to_error = None
        self._last_alive = float('-inf')
        self._app = None

    def ledger(self, name):
        """One of the module's managed ledgers, by name."""
        from cardo.ledgers import Ledger
        return Ledger(self.config.get("ledgers"), name)

    @property
    def stopping(self):
        """Whether the host has closed stdin."""
        return self._stop.is_set()

    def _write(self, line):
        data = (line + '\n').encode('utf-8')
        with self._channel_lock:
            try:
                while data:
                    data = data[os.write(self._channel, data):]
            except OSError:
                worker._exit_group()

    @property
    def app(self):
        """Mount this kernel on first use: it may not have bound at spawn."""
        if self._app is None:
            from cardo import mount
            self._app = mount(socket=self.config['socket'], program=self)
        return self._app

    def alive(self):
        """Tell the host the program is alive, at most once a second.

        It does nothing on any thread but the program's own.
        """
        if threading.get_ident() != self._thread:
            return
        now = time.monotonic()
        if now - self._last_alive >= 1:
            self._write('{"alive":{}}')
            self._last_alive = now

    def wait(self, seconds):
        """Sleep while staying alive; raise Stopped once the host closes stdin."""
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
    # Bytes, so no input can raise here: this thread must reach EOF, or a
    # program whose host died would never be told to stop.
    try:
        for line in sys.stdin.buffer:
            program._requests.put(line)
    finally:
        program._stop.set()
        # No I/O after EOF. This must work with blocked stderr and a hung main.
        time.sleep(grace)
        worker._exit_group()


def _serve(program):
    program._registered.wait()
    while True:
        line = program._requests.get()
        text = worker.reply(line, program._operations, program._to_error)
        if text is not None:
            program._write(text)


def _contribute(program, module):
    from cardo.handlers import _DECLARED, _NOT_HELD, _declare, _Process, _error, Context
    directory = program.config.get('directory')
    base = program.config.get('dir') or os.path.dirname(module.__file__)
    process = _Process()
    process.registry = _NOT_HELD
    declarations, violations = [], []
    for entry in _DECLARED:
        # Programs use the same signature and Graph/proposal contract as
        # module handlers. Their provider has a stable module.program
        # identity, while operation names keep the module prefix.
        prefix = directory or entry['name'].split('.')[0]
        declaration, bad = _declare(
            entry, prefix, base, program.config.get('app'),
            program.config.get('definitions'), program.config.get('reserved', ()))
        if declaration.get('long'):
            bad.append({'rule': 'definition_mismatch', 'message': 'program operations must be short'})
        violations.extend(bad)
        if declaration['name'] in process.handlers:
            raise ValueError('duplicate program operation ' + declaration['name'])
        process.handlers[declaration['name']] = (entry, declaration)
        declarations.append(declaration)
    if violations:
        program._write(worker._strict({'violations': violations}))
        program._stop.wait()
        raise Stopped()
    # Host calls already carry the sourced envelope {arguments, snapshot?}.
    # A host that composes ProgramProcess itself may send just the arguments;
    # adapt here, never by keeping a second table of operation names.
    def handler(name):
        def call(args):
            sourced = 'arguments' in args or 'snapshot' in args
            context = Context(program.config.get('socket'), None, program.config.get('ledgers'),
                              args.get('caller'), module=program.config.get('identity'))
            try:
                result = process.call(name, args if sourced else {'arguments': args}, context)
            finally:
                context.close()
            return result if sourced else result['value']
        return call
    program._operations = {name: handler(name) for name in process.handlers}
    program._to_error = _error
    program._write(worker._strict({'operations': declarations}))
    program._registered.set()


def main():
    """Run the entry named in argv, after taking the channel and the config."""
    channel = os.dup(1)
    os.set_inheritable(channel, False)
    os.dup2(2, 1)
    program = None

    def exit_program(status):
        if program is not None and program.stopping:
            worker._exit_group(status)
        # On an ordinary exit, the host collects this status and kills
        # any remaining members of the group itself.
        os._exit(status)

    try:
        entry, flag, grace_ms = sys.argv[1:]
        if flag != '--grace-ms':
            raise ValueError('expected --grace-ms')
        grace = max(0, int(grace_ms)) / 1000
        config = json.loads(sys.stdin.buffer.readline())
        if not isinstance(config, dict):
            raise ValueError('config must be an object')
        from cardo.wire import _configure_launch
        _configure_launch(config)
        program = Program(config, channel)
        program.alive()
        threading.Thread(target=_stdin, args=(program, grace), daemon=True).start()
        threading.Thread(target=_serve, args=(program,), daemon=True).start()
        module, _, function = entry.partition(':')
        loaded = importlib.import_module(module)
        _contribute(program, loaded)
        program.alive()
        getattr(loaded, function or 'main')(program)
    except Stopped:
        exit_program(0)
    except SystemExit as error:
        exit_program((error.code & 255) if isinstance(error.code, int) else 1)
    except BaseException:
        try:
            traceback.print_exc()
        finally:
            exit_program(1)
    exit_program(0)


if __name__ == '__main__':
    main()
