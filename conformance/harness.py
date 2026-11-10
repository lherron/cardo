"""The conformance suites' shared primitives: Red, check, wait_for and Wire.

Stdlib only, and it imports nothing from the suites. A suite sets the
attribution labels its requests carry on a two-line subclass:

    class Wire(harness.Wire):
        attribution = ATTRIBUTION
"""

import json
import socket
import time


class Red(Exception):
    """An assertion that does not hold."""


def check(holds, claim, evidence=None):
    if not holds:
        raise Red(f"{claim}; evidence: {json.dumps(evidence, sort_keys=True, default=str)[:900]}")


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
