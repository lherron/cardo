"""The conformance suites' shared primitives: Red, check, wait_for and Wire.

Stdlib only, and it imports nothing from the suites. A suite sets the
attribution labels its requests carry on a two-line subclass:

    class Wire(harness.Wire):
        attribution = ATTRIBUTION
"""

import io
import json
import queue
import socket
import sys
import threading
import time

# Keep the expected wire version independent of the host under test.
PROTOCOL_MINOR = 14


class Red(Exception):
    """An assertion that does not hold."""


def check(holds, claim, evidence=None):
    if not holds:
        raise Red(f"{claim}; evidence: {json.dumps(evidence, sort_keys=True, default=str)[:900]}")


def listening(path):
    """The server at `path` accepts connections. A socket file exists from
    bind, before listen, and a connect in between is refused."""
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.connect(str(path))
        return True
    except OSError:
        return False


def wait_for(probe, timeout, claim, evidence=None):
    """Poll probe() until it answers truthy; red after timeout seconds."""
    deadline = time.time() + timeout
    while True:
        value = probe()
        if value:
            return value
        if time.time() > deadline:
            check(False, f"{claim} within {timeout} s", evidence() if callable(evidence) else evidence)
        time.sleep(0.02)


_job_output = threading.local()


class _JobStdout(io.TextIOBase):
    """sys.stdout while jobs run: a worker thread's writes go to its job's
    buffer; anything else's to the real stdout."""

    def __init__(self, real):
        self.real = real

    def write(self, text):
        buffer = getattr(_job_output, "buffer", None)
        (buffer if buffer is not None else self.real).write(text)
        return len(text)

    def flush(self):
        if getattr(_job_output, "buffer", None) is None:
            self.real.flush()


def run_jobs(jobs, slots, run):
    """Run run(slot, job) for every job, one worker thread per slot, each
    taking the next job when it finishes one. A slot is what a worker owns
    for its whole life (its own served host, say), so two jobs never share
    one at once. A job's printed lines appear together when it ends.
    Answers each job's return value in job order; a job's exception is
    re-raised here, the first in job order, once every job has ended."""
    pending = queue.Queue()
    for index, job in enumerate(jobs):
        pending.put((index, job))
    results, errors = [None] * len(jobs), [None] * len(jobs)
    real = sys.stdout
    lock = threading.Lock()

    def worker(slot):
        while True:
            try:
                index, job = pending.get_nowait()
            except queue.Empty:
                return
            _job_output.buffer = io.StringIO()
            try:
                results[index] = run(slot, job)
            except BaseException as error:  # re-raised below, in job order
                errors[index] = error
            finally:
                text, _job_output.buffer = _job_output.buffer.getvalue(), None
                with lock:
                    real.write(text)
                    real.flush()

    sys.stdout = _JobStdout(real)
    try:
        threads = [threading.Thread(target=worker, args=(slot,), daemon=True) for slot in slots]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    finally:
        sys.stdout = real
    for error in errors:
        if error is not None:
            raise error
    return results


class Wire:
    """One JSON Lines connection."""

    attribution = {}
    observed_refusals = set()

    @classmethod
    def observe(cls, response):
        if isinstance(response, dict) and response.get("ok") is False:
            code = (response.get("error") or {}).get("code")
            if isinstance(code, str):
                cls.observed_refusals.add(code)
        return response

    def __init__(self, path, timeout=60):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(timeout)
        self.sock.connect(path)
        self.path = path
        self.file = self.sock.makefile("rw", encoding="utf-8")
        self.next_id = 0

    def line(self, text):
        try:
            value = json.loads(text)
            if isinstance(value, dict):
                text = json.dumps({**self.attribution, **value})
        except ValueError:
            pass
        self.file.write(text + "\n")
        self.file.flush()
        answer = self.file.readline()
        if not answer:
            raise Red(f"the host closed the connection after {text[:200]!r}")
        return self.observe(json.loads(answer))

    def call(self, op, args=None):
        self.next_id += 1
        request_id = f"r-{self.next_id}"
        response = self.line(json.dumps({"id": request_id, "op": op, "args": {} if args is None else args}))
        check(response.get("id") == request_id, f"{op}: the response echoes the request id", response)
        return response

    def ok(self, op, args=None):
        """Red unless the call succeeds; answers the whole response."""
        response = self.call(op, args)
        check(response.get("ok") is True, f"{op} succeeds", response)
        return response

    def result(self, op, args=None):
        """Red unless the call succeeds; answers its result."""
        return self.ok(op, args)["result"]

    def refused(self, op, args, code, claim):
        """Red unless the call is refused with code; answers the error object."""
        response = self.call(op, args)
        error = response.get("error") if isinstance(response.get("error"), dict) else {}
        check(response.get("ok") is False, f"{claim}: {op} is refused", response)
        check(error.get("code") == code, f"{claim}: refused {code}", response)
        return error

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass
