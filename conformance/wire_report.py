import contextlib
import copy
import threading
import traceback

from harness import Red
from harness import check


# A product row's finite observation window: the held join's existing
# allowance (_held). It is a harness limit, never a native settlement,
# cleanup or rollback latency guarantee.
HARNESS_OBSERVE_S = 30

# Rows a reviewed product contract obliges beyond the discovery minimum
# (T-13681 normative revision 1 §3). A case's contract_rows may add to
# these; omitting them cannot erase them.
REVIEWED_ROWS = {"publication.add_page": frozenset({"I3.ordinary"}),
                 "svg.replace_commit": frozenset({"I4o"})}
CONTRACT_ROWS = frozenset({"I3.ordinary", "I4o"})


class MissingHook(Red):
    """A profile lacks a capability a declared behavior needs: red, never N/A."""

    def __init__(self, owner, hook, why):
        super().__init__(f"missing hook: {type(owner).__name__}.{hook}: {why}")


class _NotApplicable(Exception):
    """A planned row that discovery explicitly makes inapplicable (H4c on
    long: false). Caught by its row; never a profile choice."""


class Report:
    """One grade's evidence: hosts, required classes, planned rows and
    outcomes. The caller of grade() owns it; it is thread-safe, and there is
    no module state, so concurrent grades keep their evidence apart."""

    def __init__(self, echo=True):
        self._lock = threading.Lock()
        self.echo = echo  # print ROW lines (grade's job buffers keep them per class)
        self.target = None
        self._hosts, self._classes, self._planned, self._rows, self._required = {}, {}, {}, [], []
        self._failures = []  # grade-level setup, discovery or assignment failures

    def host(self, label, **fields):
        with self._lock:
            self._hosts.setdefault(label, {}).update(copy.deepcopy(fields))

    def host_record(self, label):
        with self._lock:
            return copy.deepcopy(self._hosts.get(label))

    def require(self, name):
        with self._lock:
            if name not in self._required:
                self._required.append(name)

    def plan(self, cls, rows):
        with self._lock:
            self._planned[cls] = list(rows)

    def record(self, row):
        with self._lock:
            self._rows.append(copy.deepcopy(row))
        if self.echo:
            print(f"ROW   {row['status']} {self.target} {row['class']}/{row['row']} "
                  f"[{row['attribution']} {row['host']} {row['operation']}]", flush=True)

    def fail(self, stage, failure):
        """A failure outside any class: a red entry, never an empty report."""
        with self._lock:
            self._failures.append({"stage": stage, "failure": failure})

    def outcome(self, cls, status, host, failure=None):
        with self._lock:
            self._classes[cls] = {"status": status, "host": host, "failure": failure}

    def as_dict(self):
        """A stable copy, with the aggregate verdicts."""
        with self._lock:
            hosts, classes = copy.deepcopy(self._hosts), copy.deepcopy(self._classes)
            planned, rows, required = copy.deepcopy(self._planned), copy.deepcopy(self._rows), list(self._required)
            failures = copy.deepcopy(self._failures)
        ran = {name for name, c in classes.items() if c["status"] in ("green", "red")}
        complete = not failures and all(name in ran for name in required)
        failing = [r for r in rows if r["status"] in ("red", "not_reached")]
        aggregate = complete and not failing and all(c["status"] != "red" for c in classes.values())

        def normal(label):
            return (hosts.get(label) or {}).get("normal_release") is True
        normal_release = (aggregate and all(normal(classes[name]["host"]) for name in ran)
                          and all(normal(r["host"]) for r in rows if r["attribution"] != "neutral"))
        return {"target": self.target, "hosts": hosts, "required": required, "planned": planned,
                "classes": classes, "rows": rows, "failures": failures, "complete": complete,
                "aggregate_pass": aggregate, "normal_release_pass": normal_release}


class Plan:
    """A class's required rows, fixed before it runs. Every planned row ends
    green, red, n/a or not_reached; an earlier failure never drops one."""

    def __init__(self, run, cls, rows):
        self.run, self.cls = run, cls
        self.rows = {row: {"operation": None, "kind": None, "attribution": "product", "host": None, **meta}
                     for row, meta in rows}
        self.status = {}
        run.report.plan(cls, list(self.rows))

    def meta(self, row, **fields):
        self.rows[row].update(fields)

    def green(self, row):
        return self.status.get(row) == "green"

    @contextlib.contextmanager
    def row(self, row, claim):
        if row not in self.rows or row in self.status:
            raise RuntimeError(f"{self.cls}: row {row} is unplanned or repeated")
        observed = {}
        try:
            yield observed
        except _NotApplicable as reason:
            self._emit(row, "n/a", claim, str(reason), observed)
            return
        except BaseException as error:
            failure = str(error) if isinstance(error, Red) else traceback.format_exc(limit=3).strip()
            self._emit(row, "red", claim, failure, observed)
            raise
        self._emit(row, "green", claim, None, observed)

    def na(self, row, reason):
        self._emit(row, "n/a", reason, None, {})

    def close(self):
        for row in self.rows:
            if row not in self.status:
                self._emit(row, "not_reached", None, "an earlier planned row failed", {})

    def _emit(self, row, status, claim, failure, observed):
        self.status[row] = status
        meta = self.rows[row]
        self.run.report.record({
            "class": self.cls, "row": row, "attribution": meta["attribution"], "operation": meta["operation"],
            "kind": meta["kind"], "host": meta["host"] or self.run.host, "status": status, "claim": claim,
            "failure": failure, "observed": observed})


class HostAssignment:
    """An already started, separately labelled host. A labelled host never
    establishes normal-release passage; the suite builds and starts none."""

    def __init__(self, label, socket_path):
        self.label, self.socket = label, socket_path


class Held:
    """One actual held call: its request, when it was sent, and what its
    hold point reported."""

    def __init__(self, op, args, sent):
        self.op, self.args, self.sent, self.evidence = op, args, sent, None


class HeldFixture:
    """A supported way to hold one actual call of a declared held operation.
    It builds requests and observes hold points; it asserts nothing."""

    attribution = "product"
    host_label = None  # the labelled host its hold point needs; None is the graded host

    def operations(self):
        """Every operation that must declare holds: true."""
        raise MissingHook(self, "operations", "the held set")

    def operation(self):
        """The one operation the held rows send."""
        raise MissingHook(self, "operation", "the held operation")

    def prepare(self, run, wire, stem):
        """Args for one fresh held call; setup on wire is synchronous."""
        raise MissingHook(self, "prepare", "a held request")

    def reached(self, run, held, timeout=10):
        """Block until the actual hold point; answer its evidence."""
        raise MissingHook(self, "reached", "an actual hold point")

    def release(self, run, held, not_before=None):
        """Let the held call finish, no sooner than not_before (monotonic)."""
        raise MissingHook(self, "release", "a release of the hold point")

    def cleaned(self, run, held):
        """One observation after cancellation: {"ready": bool, "observations": {...}}."""
        raise MissingHook(self, "cleaned", "cleanup observations after cancellation")

    def restore(self, run):
        """Leave the fixture usable after a cancellation row."""
        raise MissingHook(self, "restore", "fixture restore after cancellation")


class KeyedCase:
    """One declared keyed operation's requests and effect observables. It
    builds and reads; the suite asserts. landed() is the case's explicit
    mapping from its effect snapshots to a count (-1: inconsistent)."""

    attribution = "product"
    host_label = None
    kind = "service"  # report label: worker | long | service | writer
    operation = None
    declaration = None  # the reviewed {"field", "horizon_s"}
    contract_rows = frozenset()  # rows the product contract adds (CONTRACT_ROWS)

    def call(self, run, stem, key=None, hold=None):
        """Args at the current state; key None mints one at the declared field.
        hold: None must not pause; seconds asks for a held call (the reference
        holds that long; a release-driven product pauses until release())."""
        raise MissingHook(self, "call", "a keyed request")

    def effects(self, run, stem):
        raise MissingHook(self, "effects", "an effect snapshot")

    def landed(self, run, before, after):
        raise MissingHook(self, "landed", "an effect count between snapshots")

    def drift(self, run, stem):
        raise MissingHook(self, "drift", "a landing left the request unchanged; a visible state drift is required")

    def ordinary_refusal(self, run, stem, key):
        raise MissingHook(self, "ordinary_refusal", "the reviewed contract requires ordinary-refusal release")

    def hold(self, run, args):
        raise MissingHook(self, "hold", "discovery declares the operation holds")

    def release(self, run, held):
        raise MissingHook(self, "release", "discovery declares the operation holds")

    def cutoff(self, run):
        raise MissingHook(self, "cutoff", "discovery declares the operation holds")

    def finish(self, run):
        """Release any call the case held to build its requests:
        [{"operation", "args", "response"}]."""
        return []


def _on_host(run, adapter):
    check((adapter.host_label or "graded") == run.host,
          f"the fixture runs on its labelled host {adapter.host_label or 'graded'}",
          {"fixture": type(adapter).__name__, "host": run.host})
