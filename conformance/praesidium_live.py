"""Read-only live projection checks (P-00919, T-12361, 2026-11-02).

HRC's projection moved to praesidium (kernel record r1.9). No scratch host
or fixture is started. The former HrcProfile's lost subjects are enumerated
in docs/cardo-ecosystem-contract-v1.md's dated amendment. In particular,
natural live diffs do not prove controlled mutation, deletion or restart.

Lost scratch claims -> remaining suite profile/class:
- provider activation/reload and registry generation -> cardo/cardo-ui discovery, generation;
- controlled create/context values, numeric order, stale paging, diff filter
  exit and close/reset -> cardo/cardo-ui query;
- forced ring overflow/resume -> cardo replay;
- host restart/incarnation/session -> cardo and aspd restart;
- tmux allocation, respawn, ended window, modes and activation -> cardo resources;
- controlled commit/delivery counters -> cardo and aspd perf.
Client-write/generic-edit classes were already N/A on HRC. Durable source,
forced rebuild/bootstrap and keyed ingest classes retain their cardo-proof
fixtures; observing settled live status does not replace those transitions.

"""

import json
import os
import re
import socket
import time

import harness
from attribution import identify
from harness import Red, check


LIVE = os.path.expanduser("~/praesidium/var/run/praesidium/kernel.sock")
DOCUMENT = "praesidium"


class Wire(harness.Wire):
    attribution = identify("cardo-wire-suite", "cardo-wire-suite")

    def fenced(self, op, args, fence, *, v3):
        target = {"fence": fence}
        if not v3:
            return self.call(op, dict(args, target=target))
        self.next_id += 1
        request_id = f"r-{self.next_id}"
        response = self.line(json.dumps({"id": request_id, "op": op, "args": args, "target": target}))
        check(response.get("id") == request_id, f"{op}: the response echoes the request id", response)
        return response


def refusal_error(code, message, *, fix=None, path="", **details):
    if fix is not None:
        details["violations"] = [{"path": path, "rule": code, "message": message, "fix": fix}]
    return {"code": code, "message": message, "details": details}


def check_v3_refusal(response, expected, claim):
    check(set(response) == {"id", "ok", "error", "generation"} and response["ok"] is False
          and type(response["generation"]) is int and response["error"] == expected, claim, response)


def grade(args):
    """Use only reads and an intentionally malformed, fenced refusal probe.

    The probe cannot edit a writable document either: it supplies none of
    node.set's required fields. Do not call the generic suite's setup/doc
    helpers here: they create documents and enable providers.
    """
    path = args.socket or LIVE
    evidence = {"socket": path, "document": DOCUMENT, "checks": {}}
    discovered = None

    def call(op, values=None):
        w = Wire(path)
        try:
            return w.ok(op, values)["result"]
        finally:
            w.file.close()
            w.sock.close()

    def query(typ, **extra):
        return call(query_op, dict(address, type=typ, **extra))

    def fence(value):
        f = value["fence"]
        check(f[address_key] == DOCUMENT and isinstance(f["session"], str)
              and isinstance(f["revision"], int), "query carries its read fence", f)
        if v3:
            check(set(f) == {"kind", "graph", "session", "revision"} and f["kind"] == "whole_graph",
                  "the protocol 3 read fence has the whole-graph shape", f)
        check(isinstance(value["cursor"], int), "query carries its stream cursor", value["cursor"])
        return f

    def discovery():
        types = {t["name"] for t in discovered["node_types"]}
        check({"seat", "runtime", "generation"} <= types, "HRC observation types are discovered", sorted(types))
        ops = {o["name"] for o in discovered["operations"]}
        check({query_op, "query.subscribe", "ingest.status"} <= ops,
              "projection read operations are discovered", sorted(ops))
        result = {"types": sorted(types), "wire": wire}
        if v3:
            result["protocol"] = discovered["protocol"]
        return result

    def ingest_only():
        w = Wire(path)
        try:
            for _ in range(10):
                f = fence(query("seat", limit=1))
                target_fence = f if v3 else dict(kind="whole_document", **f)
                r = w.fenced("node.set", {"conformance_refusal_probe": True}, target_fence, v3=v3)
                if r.get("error", {}).get("code") == "stale_revision":
                    if v3:
                        message = r["error"]["message"]
                        current = re.fullmatch(
                            rf'Graph "{DOCUMENT}": the fence names revision {f["revision"]}; '
                            r'the graph is at (\d+)\.', message)
                        check(current and int(current[1]) != f["revision"],
                              "a stale refusal identifies the presented and current revisions", r)
                        expected = refusal_error(
                            "stale_revision", message, path="target.fence.revision",
                            fix=f"present revision {current[1]} from a fresh read of the graph")
                        check_v3_refusal(r, expected, "a stale write fence refuses without a receipt")
                    continue
                claim = "ingest-only projection refuses a non-ingest write"
                if v3:
                    check_v3_refusal(r, refusal_error(
                        "projection_read_only", f"{DOCUMENT} is ingest_only: only its ingest bindings write it",
                        fix="send source changes through the graph's declared ingest binding"), claim)
                else:
                    check(r.get("ok") is False and r["error"]["code"] == "projection_read_only", claim, r)
                return r
            raise Red("refusal probe could not obtain a current fence in ten attempts")
        finally:
            w.file.close()
            w.sock.close()

    def catch_up():
        deadline = time.monotonic() + 30
        samples = []
        while True:
            status = call("ingest.status", address)
            local = [b for b in status["bindings"] if b["binding"] == "hrc@max3"]
            check(len(local) == 1, "max3 HRC binding exists", [b["binding"] for b in status["bindings"]])
            b = local[0]
            feed = (b.get("cursor") or {}).get("feed", {})
            sample = {k: b[k] for k in ("binding", "caught_up", "runs", "last_error", "last_run")}
            sample["feed"] = feed
            samples.append(sample)
            ready = (b["caught_up"] is True and b["last_error"] is None
                     and feed.get("state") == "live" and feed.get("mode") == "events")
            advanced = b["runs"]["settled"] > samples[0]["runs"]["settled"]
            if ready and advanced:
                # This proves settled status, not the bootstrap transition;
                # that needs a host the suite is authorized to restart.
                page = query("seat", limit=1)
                check(page.get("bootstrapping") is False,
                      "caught-up projection no longer reports bootstrapping", page.get("bootstrapping"))
                return samples
            check(time.monotonic() < deadline, "local binding settles a fresh caught-up run within 30 s", sample)
            time.sleep(0.25)

    def queries():
        out = {}
        for typ, key in (("seat", "scopeRef"), ("runtime", "runtimeId"), ("generation", "hostSessionId")):
            page = query(typ, where={"node": "max3"}, fields=[key, "node"], limit=5000)
            fence(page)
            rows = page["rows"]
            check(rows and page["next"] is None, f"{typ} query has a complete local live subject", len(rows))
            check([r["id"] for r in rows] == sorted(r["id"] for r in rows), "default order is id ascending")
            check(all(r["type"] == typ and r["payload"]["node"] == "max3"
                      and set(r["payload"]) == {key, "node"}
                      and {"id", "type", "revision", "payload", "domain", "links"} <= set(r)
                      for r in rows), f"{typ} filters, fields and row envelopes hold", rows[:1])
            identity = rows[0]["payload"][key]
            one = query(typ, where={key: identity}, fields=[key], limit=5000)
            check(len(one["rows"]) == 1 and one["rows"][0]["id"] == rows[0]["id"],
                  "natural-key where selects the same row", one)
            out[typ] = {"count": len(rows), "fence": page["fence"], "sample": rows[0]}
        return out

    def subscribe():
        values = dict(address, type="seat", where={"node": "max3"},
                      fields=["scopeRef", "node", "summaryStatus"])
        w = Wire(path)
        try:
            snap = w.ok("query.subscribe", values)["result"]
            f = fence(snap)
            check(snap["rows"], "subscription starts with live seat rows")
            check(all(r["type"] == "seat" and r["payload"]["node"] == "max3" for r in snap["rows"]),
                  "subscription snapshot obeys the filter")
            # Compare only snapshots at the same fence; concurrent ingestion
            # legitimately moves the document between the two reads.
            page = call(query_op, dict(values, limit=5000))
            compared = page["fence"] == f
            if compared:
                check(page["rows"] == snap["rows"], "subscription snapshot equals query at the same fence")
            w.sock.settimeout(30)
            try:
                line = w.file.readline()
            except socket.timeout as exc:
                raise Red("no natural local seat diff within 30 s; live activity is required") from exc
            check(bool(line), "subscription stays open until a natural diff")
            diff = json.loads(line).get("diff", {})
            check(diff.get("cursor", -1) > snap["cursor"] and diff.get("receipt_id")
                  and "cause" in diff and diff.get("fence", {}).get("session") == f["session"]
                  and diff["fence"]["revision"] > f["revision"],
                  "natural ingest diff carries a later cursor, receipt, cause and fence", diff)
            if v3:
                fence(diff)
            check(diff.get("upsert") or diff.get("remove"), "natural diff changes the filtered rows", diff)
            check(all(r["type"] == "seat" and r["payload"]["node"] == "max3"
                      for r in diff.get("upsert", [])), "diff upserts obey the filter", diff)
            return {"snapshot_count": len(snap["rows"]), "snapshot_fence": f,
                    "compared_at_same_fence": compared, "diff": diff}
        finally:
            w.file.close()
            w.sock.close()

    def attach_descriptor_modes_and_fence_refusals():
        # G1 release: Rector EN-41941, installed kernel 94e7d6f.
        # No generation-fence comparison exists in HRC or the kernel.
        # These are descriptor reads only: never execute the returned argv.
        declaration = next(t for t in discovered["node_types"] if t["name"] == "seat")
        fields = ["hostSessionId", "generation", "runtimeId"]
        check(declaration.get("attachable") == {"transport": "tmux-attach", "fence": fields},
              "seat declares the three HRC fence fields", declaration.get("attachable"))
        rows = query("seat", where={"node": "max3"}, limit=5000)["rows"]
        candidates = [r for r in rows if r["payload"].get("hrcpty") and r["payload"].get("runtimeId")]
        attempts = []
        for row in candidates:
            w = Wire(path)
            try:
                values = dict(address, id=row["id"])
                first = w.call("resource.attach", values)
                if first.get("ok") is not True:
                    attempts.append({"id": row["id"], "error": first.get("error")})
                    check(first.get("error", {}).get("code") == "resource_unavailable",
                          "a retained ended local seat is unavailable", first)
                    if v3:
                        error = first["error"]
                        reason = error["details"]["reason"]
                        check(reason in ("ended", "no_tty", "hrc_unavailable"),
                              "the local resource refusal identifies an availability reason", first)
                        details = {"reason": reason}
                        if reason == "hrc_unavailable":
                            details["retryable"] = True
                        expected = refusal_error(
                            "resource_unavailable", error["message"],
                            fix="read the resource's current availability and restore its attachment prerequisites",
                            **details)
                        check_v3_refusal(first, expected, "an unavailable local seat carries the protocol 3 refusal shape")
                    continue
                modes = {}
                for mode in ("read-only", "normal", "take-control"):
                    answer = (first if mode == "read-only" else
                              w.ok("resource.attach", dict(values, mode=mode)))["result"]
                    descriptor = answer["descriptor"]
                    check(answer["transport"] == "tmux-attach" and descriptor["transport"] == "hrcpty"
                          and descriptor["mode"] == mode and answer["revision"] >= row["revision"],
                          "unfenced local hrcpty descriptor answers the requested mode", answer)
                    binding = descriptor["bindingFence"]
                    check(all(binding.get(k) == row["payload"][k] for k in fields),
                          "descriptor bindingFence matches the observed generation and runtime", binding)
                    check(descriptor["socket"] == row["payload"]["hrcpty"]["socketPath"],
                          "descriptor socket belongs to the observed hrcpty seat", descriptor)
                    argv = descriptor["argv"]
                    check(isinstance(argv, list) and all(isinstance(a, str) for a in argv)
                          and "attach" in argv and "--socket" in argv
                          and argv[argv.index("--socket") + 1] == descriptor["socket"]
                          and ("--read-only" in argv) == (mode == "read-only"),
                          "argv preserves the socket and requested read-only mode", argv)
                    modes[mode] = answer
                node_fence = dict(address, kind="node_scoped", session="old-session",
                                  reads=[{"kind": "node", "id": row["id"], "revision": 0}])
                binding_fence = dict(modes["read-only"]["descriptor"]["bindingFence"],
                                     generation=row["payload"]["generation"] - 1)
                refusals = [
                    w.fenced("resource.attach", values, node_fence, v3=v3),
                    w.call("resource.attach", dict(values, fence=binding_fence)),
                ]
                # Protocol 2 shapes were verified by the G1 installed parity
                # run (T-12357). Protocol 3 adds a violation with a fix.
                expected = [
                    refusal_error("invalid_target", "resource.attach takes no fence",
                                  fix="use the operation's declared fence mode and the fence returned by "
                                      "a read of its graph" if v3 else None),
                    refusal_error("invalid_input", "unknown field `fence`, expected `id` or `mode`",
                                  fix="send arguments matching the operation's input schema in "
                                      "registry.discover" if v3 else None),
                ]
                for refused, error in zip(refusals, expected):
                    claim = "supplied fence refuses with the expected wire shape"
                    if v3:
                        check_v3_refusal(refused, error, claim)
                    else:
                        check(refused.get("ok") is False and refused.get("error") == error, claim, refused)
                return {"id": row["id"], "scope": row["payload"]["scopeRef"],
                        "declaration": declaration["attachable"], "modes": modes, "refusals": refusals,
                        "unavailable_candidates": attempts,
                        "limitation": "no generation-fence comparison exists in HRC or the kernel; "
                                      "tmux is stub-proven only in T-12357"}
            finally:
                w.file.close()
                w.sock.close()
        raise Red(f"no live local hrcpty attach subject; unavailable candidates: {attempts}")

    checks = [("discovery", discovery), ("ingest_only", ingest_only), ("catch_up", catch_up),
              ("query", queries), ("subscribe", subscribe),
              ("attach_descriptor_modes_and_fence_refusals", attach_descriptor_modes_and_fence_refusals)]
    unknown = set(args.only or []) - {name for name, _ in checks}
    check(not unknown, "requested live check exists", sorted(unknown))
    red = ran = 0
    try:
        for name, fn in checks:
            if args.only and name not in args.only:
                continue
            ran += 1
            try:
                if discovered is None:
                    catalog = call("registry.discover")
                    protocol = catalog.get("protocol")
                    wire = catalog.get("wire") if protocol is None else protocol.get("major")
                    check(wire in (2, 3), "discovery reports a supported wire protocol", protocol or wire)
                    v3 = wire == 3
                    address_key = "graph" if v3 else "document_id"
                    address = {address_key: DOCUMENT}
                    query_op = "graph.query" if v3 else "document.query"
                    discovered = catalog
                evidence["checks"][name] = {"ok": True, "result": fn()}
                print(f"GREEN praesidium {name}", flush=True)
            except (Red, OSError, KeyError, ValueError) as exc:
                red += 1
                evidence["checks"][name] = {"ok": False, "error": str(exc)}
                print(f"RED   praesidium {name}: {exc}", flush=True)
    finally:
        with open(os.path.join(args.workdir, "praesidium-live.json"), "w") as stream:
            json.dump(evidence, stream, indent=2)
            stream.write("\n")
    print(f"praesidium: {ran - red}/{ran} green", flush=True)
    return int(bool(red))
