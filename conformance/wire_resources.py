import json
import os
import shutil
import subprocess
import tempfile

from harness import check
from wire_discovery import NONE, READ, _discover, _named
from wire_graph import _nodes
from wire_transport import V


# --- resources, `docs/cardo-wire-v3.md` §29 ------------------------------------


ATTACH_KEYS = {"transport", "revision", "descriptor", "handshake"}
DESCRIPTOR_KEYS = {"socket", "target", "mode", "argv", "label"}
ATTACH_MODES = {"read-only", "normal", "take-control"}
# HRCMac's TmuxAttachCommand.forbiddenTokens, verbatim: detaching other
# clients, destroying the lease, mutating shared tmux state.
FORBIDDEN_TOKENS = {
    "-d", "-D",
    "kill-session", "kill-server",
    "kill-window", "kill-pane",
    "detach-client",
    "set-option", "set", "setw",
    "set-window-option", "set-hook",
    "respawn-pane", "respawn-window",
}


def attachable_types(run):
    """The node types a kernel declares attachable. None means the resources
    class is N/A, derived from discovery like client_write_ops."""
    types = run.wire.ok("registry.discover")["result"].get("node_types", [])
    return sorted(t["name"] for t in types if isinstance(t, dict) and t.get("attachable"))


def _target_well_formed(target):
    """TmuxAttachCommand.validateTarget: <session>:<window>, neither empty. A
    bare session lands on whatever window is active (the blank broker)."""
    session, colon, window = target.partition(":") if isinstance(target, str) else ("", "", "")
    return bool(colon and session and window)


def check_descriptor(descriptor):
    """A tmux-attach descriptor validates as TmuxAttachCommand.argv does in
    local mode, plus §18's -t == target and the mode enum."""
    check(isinstance(descriptor, dict) and set(descriptor) <= DESCRIPTOR_KEYS
          and {"socket", "target", "mode"} <= set(descriptor),
          "the descriptor is {socket, target, mode, argv?, label?}", descriptor)
    socket_path, target = descriptor["socket"], descriptor["target"]
    check(isinstance(socket_path, str) and socket_path, "the descriptor's socket is non-empty", descriptor)
    check(_target_well_formed(target), f"the descriptor's target {target!r} is <session>:<window>", descriptor)
    check(descriptor["mode"] in ATTACH_MODES, f"the descriptor's mode is one of {sorted(ATTACH_MODES)}", descriptor)
    check(isinstance(descriptor.get("label", ""), str), "the descriptor's label is a string", descriptor)
    argv = descriptor.get("argv")
    if argv is None:
        return
    check(isinstance(argv, list) and argv and all(isinstance(token, str) for token in argv),
          "the descriptor's argv is a non-empty list of strings", descriptor)
    executable = argv[0]
    check(os.path.isabs(executable) and os.path.basename(executable) == "tmux"
          and os.path.isfile(executable) and os.access(executable, os.X_OK),
          "argv[0] is an executable absolute path ending in /tmux", argv)
    forbidden = sorted(FORBIDDEN_TOKENS.intersection(argv))
    check(not forbidden, f"argv carries no forbidden token ({forbidden})", argv)
    check("attach-session" in argv or "attach" in argv, "argv carries an attach verb", argv)
    at = argv.index("-S") if "-S" in argv else -1
    check(at >= 0 and at + 1 < len(argv) and argv[at + 1] == socket_path, "argv's -S names the descriptor's socket",
          {"argv": argv, "socket": socket_path})
    at = argv.index("-t") if "-t" in argv else -1
    check(at >= 0 and at + 1 < len(argv) and _target_well_formed(argv[at + 1]),
          "argv carries -t <session>:<window>", argv)
    check(argv[at + 1] == target, "argv's -t names the descriptor's target", {"argv": argv, "target": target})


def _tmux(tmux, socket_path, *args):
    return subprocess.run([tmux, "-S", socket_path, *args], capture_output=True, text=True, timeout=10)


def _attach(run, doc, node_id, **extra):
    """A resource.attach that must answer; answers its result."""
    response = run.wire.call("resource.attach", dict(extra, **{V.G: doc["id"]}, id=node_id))
    check(response.get("ok") is True and "receipt" not in response,
          "resource.attach answers without a receipt (effect read)", response)
    return response["result"]


def _not_attachable(run, doc):
    plain = run.p.plain_node(run, doc)
    if plain is None:
        print(f"N/A   {run.p.name} resources plain-node refusal: no generic type or profile plain_node fixture")
        return
    run.wire.refused("resource.attach", {V.G: doc["id"], "id": plain}, "not_attachable",
                     "resource.attach on a type that declares no attachable")


def resources(run):
    p, wire = run.p, run.wire
    # 1. discovery: the attachable declaration, the built-in and its errors
    result = _discover(run)
    types = _named(result["node_types"])
    check(p.attach_type in attachable_types(run), "the profile's attach type is declared attachable",
          attachable_types(run))
    for name in attachable_types(run):
        attachable = types[name]["attachable"]
        check(isinstance(attachable, dict) and set(attachable) == {"transport", "fence"}
              and attachable["transport"] == "tmux-attach" and isinstance(attachable["fence"], list)
              and all(isinstance(field, str) for field in attachable["fence"]),
              f"{name}'s attachable is {{transport: tmux-attach, fence: [fields]}}", attachable)
    op = _named(result["operations"]).get("resource.attach", {})
    check(op.get("provider") == "cardo" and (op.get("fences_on"), op.get("effect")) == (V.DOC, READ),
          "resource.attach is discovered under cardo, fences_on document, effect read", op)
    errors = _named(result["errors"], "code")
    for code in ("not_attachable", "resource_unavailable"):
        check(errors.get(code, {}).get("provider") == "cardo", f"{code} is a base-provider error", sorted(errors))
    # canvas-stream is reserved: named, refused at enable
    canvas = {"provider": "wiresuite-canvas", "version": "1", "node_types": [{
        "name": "wiresuite-canvas.page", "schema_version": 1, "root": True,
        "payload": {"kind": "object", "fields": {}}, "attachable": {"transport": "canvas-stream", "fence": []}}]}
    wire.call("registry.disable", {"provider": "wiresuite-canvas"})  # a crashed earlier run may have left it
    error = wire.refused("registry.enable", canvas, "activation_refused", "a canvas-stream attachable")
    check("transport_unsupported" in json.dumps(error), "the refusal names rule transport_unsupported", error)

    if not p.owns_terminal:
        # The steps that need no terminal: an attachable row with nothing
        # behind it is unavailable, and a plain node is not attachable.
        doc = run.doc("resources")
        node_id = p.attach_node(run, doc, "term-1", None, None, None)
        before = _nodes(run, doc)
        error = wire.refused("resource.attach", {V.G: doc["id"], "id": node_id}, "resource_unavailable",
                             "resource.attach on an attachable row with no terminal behind it")
        check(error["details"].get("reason") == "ended", "resource_unavailable's details.reason is ended", error)
        check(_nodes(run, doc) == before, "resource.attach changes nothing (session, revision, nodes)", None)
        _not_attachable(run, doc)
        print(f"      {p.name} resources: descriptor, modes, respawn revision and ended window skipped: {p.NO_TERMINAL}")
        return
    tmux = shutil.which("tmux")
    check(tmux is not None, "tmux is on the suite's PATH (the class starts its own server)", None)
    # Short, under the AF_UNIX path limit whatever the workdir.
    scratch = tempfile.mkdtemp(prefix="ws-tmux-", dir="/tmp")
    socket_path, session, window = os.path.join(scratch, "t.sock"), "wiresuite", "main"
    started = _tmux(tmux, socket_path, "new-session", "-d", "-s", session, "-n", window)
    check(started.returncode == 0, "the suite's tmux server starts", started.stderr)
    try:
        doc = run.doc("resources")
        node_id = p.attach_node(run, doc, "term-1", socket_path, session, window)
        # 2. the descriptor validates, names the suite's window, and resolves
        before = _nodes(run, doc)
        answer = _attach(run, doc, node_id)
        check(set(answer) <= ATTACH_KEYS and {"transport", "revision", "descriptor"} <= set(answer),
              "resource.attach answers {transport, revision, descriptor, handshake?}", answer)
        check(answer["transport"] == "tmux-attach", "the answer's transport is the type's", answer)
        node = before[2][node_id]
        check(answer["revision"] == node["updated_revision"], "the answer's revision is the node's updated_revision",
              {"answer": answer["revision"], "node": node["updated_revision"]})
        descriptor = answer["descriptor"]
        check_descriptor(descriptor)
        # The suite's own window, or the product's own record of the window
        # it owns (HRC's broker allocates the tmux window it presents).
        owned = p.attach_window(run, doc, node_id, socket_path, session, window)
        check((descriptor["socket"], descriptor["target"]) == owned,
              "the descriptor names the node's server and window (the suite's own, or the product's record)",
              {"descriptor": descriptor, "window": owned})
        check(descriptor["mode"] == "read-only", "an attach without mode is read-only", descriptor)
        live = _tmux(tmux, descriptor["socket"], "has-session", "-t", descriptor["target"])
        check(live.returncode == 0, "the descriptor's target resolves on its socket", live.stderr)
        check(_nodes(run, doc) == before, "resource.attach changes nothing (session, revision, nodes)", None)
        handshake = answer.get("handshake")
        if handshake is not None:
            operations = _named(result["operations"])
            check(isinstance(handshake, dict) and {"begin", "end"} <= set(handshake) <= {"begin", "end", "args"}
                  and all(operations.get(handshake[k], {}).get("fences_on") == NONE for k in ("begin", "end")),
                  "a handshake names two discovered fences_on none ops", {"handshake": handshake})
        normal = _attach(run, doc, node_id, mode="normal")["descriptor"]
        check_descriptor(normal)
        check(normal["mode"] == "normal", "an attach asking mode normal answers it", normal)
        # 3. a fence-field change answers a new revision
        p.attach_respawn(run, doc, node_id)
        again = _attach(run, doc, node_id)
        check(again["revision"] > answer["revision"] and again["revision"] == doc["revision"],
              "after a commit changing a fence field, resource.attach answers the new revision",
              {"first": answer["revision"], "again": again["revision"], "document": doc["revision"]})
        check_descriptor(again["descriptor"])
        # 4. a node of a type with no attachable refuses not_attachable
        _not_attachable(run, doc)
        # 5. an ended window refuses resource_unavailable {reason: ended}
        ended_socket, ended_target = p.attach_window(run, doc, node_id, socket_path, session, window)
        _tmux(tmux, ended_socket, "kill-session", "-t", ended_target.partition(":")[0])
        error = wire.refused("resource.attach", {V.G: doc["id"], "id": node_id}, "resource_unavailable",
                             "resource.attach on an ended window")
        check(error["details"].get("reason") == "ended", "resource_unavailable's details.reason is ended", error)
    finally:
        _tmux(tmux, socket_path, "kill-server")
        shutil.rmtree(scratch, ignore_errors=True)
