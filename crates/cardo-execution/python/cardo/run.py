"""The operator's own process: bounded display, durable runs, no kernel eval."""
import os
if os.name == "nt":
    raise RuntimeError("unsupported_platform: cardo run requires Unix")
import fcntl
import json
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import traceback


def child(script, original, *arguments):
    """Run the captured script in this process and return its exit status."""
    from cardo.wire import Refused
    sys.argv = [original, *arguments]
    sys.path.insert(0, str(Path(original).resolve().parent) if original != '-' else os.getcwd())
    try:
        source = Path(script).read_bytes()
        namespace = {'__name__': '__main__', '__file__': original, '__package__': None,
                     '__builtins__': __builtins__}
        exec(compile(source, original, 'exec'), namespace)
        return 0
    except Refused as error:
        call = error.details.get('call')
        at = f"call {call['index']}, {call['op']}: " if call else ''
        violations = error.details.get('violations') or [{}]
        for violation in violations:
            print(f"{error.code}: {at}{violation.get('path', '')}: "
                  f"{violation.get('message', error.message)} -- fix: "
                  f"{violation.get('fix') or 'read discovery and send corrected arguments'}", file=sys.stderr)
        return 1
    except SystemExit as error:
        if error.code in (None, 0):
            return 0
        print(f'script exited: {error.code}', file=sys.stderr)
        return 4
    except BaseException:
        traceback.print_exc()
        return 4


def prune(runs):
    """Delete all but the newest 50 completed runs."""
    # Active runs keep their lock: overlapping invocations never delete
    # another invocation's output. Retain the newest 50 completed runs.
    import shutil
    completed = 0
    for directory in sorted(runs.glob('run-*'), reverse=True):
        try:
            with (directory / 'lock').open('a') as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    continue
                completed += 1
                if completed > 50:
                    shutil.rmtree(directory)
        except FileNotFoundError:
            continue


def run(root, timeout, cap, script, arguments=(), *, on_start=lambda: None):
    """Run a script in a child, keep its output and transcript, and show a bounded part."""
    import time
    runs = Path(root) / 'run/cardo/runs'
    runs.mkdir(parents=True, exist_ok=True)
    directory = Path(tempfile.mkdtemp(prefix=f'run-{time.time_ns():020d}-', dir=runs))
    with (directory / 'lock').open('w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        source = sys.stdin.buffer.read() if script == '-' else Path(script).read_bytes()
        captured = directory / 'script.py'
        captured.write_bytes(source)
        env = dict(os.environ, CARDO_RUN_ROOT=str(root),
                   CARDO_RUN_TRANSCRIPT=str(directory / 'wire'))
        (directory / 'wire').mkdir()
        with (directory / 'stdout').open('wb') as stdout, (directory / 'stderr').open('wb') as stderr:
            process = subprocess.Popen([sys.executable, '-u', '-m', 'cardo.run', '--child',
                                        str(captured), script, *arguments], env=env, stdout=stdout,
                                       stderr=stderr, start_new_session=True)
            on_start()
            try:
                try:
                    code = process.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    code = 3
                    print(f'run_timeout: script passed {timeout:g} seconds -- fix: increase --timeout or shorten the script; run: {directory}', file=sys.stderr)
            finally:
                # Also collect descendants that inherited the output handles.
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
        code = code if code in (0, 1, 3, 4) else 4
        (directory / 'result.json').write_text(json.dumps({'exit': code, 'script': script,
                                                          'timeout': timeout, 'max_output': cap}))
        with (directory / 'stdout').open('rb') as output:
            displayed = output.read(cap)
            sys.stdout.buffer.write(displayed)
            if output.read(1):
                sys.stdout.buffer.write(f'\n[output cut at {cap} bytes; full output: {directory / "stdout"}]\n'.encode())
            sys.stdout.buffer.flush()
        with (directory / 'stderr').open('rb') as errors:
            # Read a bounded tail, even when a script emits an enormous line.
            size = errors.seek(0, os.SEEK_END)
            errors.seek(max(0, size - 8192))
            tail = errors.read().splitlines(keepends=True)[-20:]
            sys.stderr.buffer.write(b''.join(tail))
            sys.stderr.buffer.flush()
        if code in (1, 4):
            print(f'run: {directory}', file=sys.stderr)
    prune(runs)
    return code


def main():
    """Run the script named in argv, or one read from stdin."""
    if sys.argv[1:2] == ['--child']:
        return child(*sys.argv[2:])
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', required=True)
    parser.add_argument('--timeout', type=float, required=True)
    parser.add_argument('--max-output', type=int, required=True)
    parser.add_argument('script', nargs='?', default='-')
    parser.add_argument('arguments', nargs='*')
    args = parser.parse_args()
    startup_fd = os.environ.pop('CARDO_RUN_STARTUP_FD', None)

    def started():
        nonlocal startup_fd
        if startup_fd is not None:
            os.close(int(startup_fd))
            startup_fd = None

    try:
        return run(args.root, args.timeout, args.max_output, args.script, args.arguments,
                   on_start=started)
    except OSError as error:
        print(f'run_unavailable: {error} -- fix: check the script path and run directory permissions', file=sys.stderr)
        if startup_fd is not None:
            # One bounded message fits the startup socket before the caller waits.
            os.write(int(startup_fd), str(error)[:1024].encode())
        return 1


if __name__ == '__main__':
    sys.exit(main())
