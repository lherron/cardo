#!/usr/bin/env python3
"""Discovery as the help, protocol 3 (docs/cardo-wire-v3.md §4.1 to §4.3; T-13540).

    discovery_suite.py --target cardo|cardo-ui --socket PATH --workdir DIR
    discovery_suite.py ... --prove-red --log-dir DIR

Four classes, each graded against a protocol 3 kernel over its socket with
the standard library only:

  undescribed_argument  registry.enable refuses an operation input field
                        with no description (rule undescribed_argument), and
                        the profile's own provider describes every one
  examples              every operation carries examples; an example that
                        fails its operation's input schema refuses the
                        provider at enable (rule example)
  narrow_reads          registry.discover {operation}, {type}, {guide} and
                        {since} answer one entry, one guide or a diff
  card                  registry.discover {card: true} and {card: "base"}
                        answer generated cards within their token budgets,
                        grouped by module and cut per section when over;
                        {card: true, module} answers one module

--prove-red runs each class behind break_proxy.py --protocol 3 --mode <break>
in front of the socket and requires it red on its claim; a crash is not red.
It writes <class>.red.log as {class, break_mode, went_red, claim, at,
failure} into --log-dir. Exit 0 when every class holds (or, with
--prove-red, every class went red), 1 otherwise.
"""

import argparse
import json
import math
import os
import subprocess
import sys
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
PROTOCOL_MINOR = 12

sys.path.insert(0, HERE)
import harness  # noqa: E402
from harness import Red, check  # noqa: E402


class Wire(harness.Wire):
    attribution = {"client": "discovery-suite/1", "caller": "conformance.discovery_suite"}


PROFILES = {
    "cardo": {"provider": "nonvisual", "write_op": "nonvisual.apply_batch", "guide": "records"},
    "cardo-ui": {"provider": "ui", "write_op": "ui.apply_batch", "guide": "layout"},
}
# The suite's own provider. It declares node types only, so any kernel can
# enable it without a worker.
PROBE = "discoverysuite"
# Built-ins a kernel lists only with an optional capability (wire v3 §4);
# the base card holds what every kernel has.
OPTIONAL_BUILT_INS = {"resource.attach", "subscriptions.status"}
BASE_BUDGET = 1500


def estimate_tokens(text):
    """The kernel's estimate (cardo_runtime::wire3::card::estimate_tokens): a
    word (letters and _) one token per six characters, a run of digits one per
    three, any other visible character one; whitespace is free."""
    tokens, index = 0, 0
    while index < len(text):
        c = text[index]
        if c.isspace():
            index += 1
            continue
        if c.isalpha() or c == "_":
            end = index
            while end < len(text) and (text[end].isalpha() or text[end] == "_"):
                end += 1
            tokens += math.ceil((end - index) / 6)
        elif c in "0123456789":
            end = index
            while end < len(text) and text[end] in "0123456789":
                end += 1
            tokens += math.ceil((end - index) / 3)
        else:
            end = index + 1
            tokens += 1
        index = end
    return tokens


def discover(wire, args=None):
    return wire.result("registry.discover", args or {})


def own(entries, provider=None):
    """The entries a provider other than cardo declares (or `provider`'s)."""
    return [e for e in entries if e.get("provider") != "cardo" and (provider is None or e.get("provider") == provider)]


def undescribed(schema, path):
    """Every input field under `schema` with no description, by path."""
    found = []
    if not isinstance(schema, dict):
        return found
    if schema.get("kind") == "object":
        for name, field in (schema.get("fields") or {}).items():
            at = f"{path}.fields.{name}"
            if not str((field or {}).get("description") or "").strip():
                found.append(at)
            found += undescribed(field, at)
    elif schema.get("kind") == "array":
        found += undescribed(schema.get("items"), f"{path}.items")
    elif schema.get("kind") == "map":
        found += undescribed(schema.get("values"), f"{path}.values")
    return found


def declaration(entry, **extra):
    """A discovered operation entry as a declaration registry.reload takes."""
    keys = ("name", "input", "output", "description", "effect", "kind", "holds", "idempotency", "reports_catch_up")
    out = {key: entry[key] for key in keys if key in entry and entry[key] is not None}
    out["fences"] = entry.get("fences_on", "graph")
    out.update(extra)
    return out


def violations(error):
    return (error.get("details") or {}).get("violations") or []


# --- classes -----------------------------------------------------------------------


def undescribed_argument(run):
    wire, profile = run.wire, run.profile
    before = discover(wire)
    for entry in own(before["operations"], profile["provider"]):
        missing = undescribed(entry.get("input"), "input")
        check(not missing, f"{entry['name']} describes every input field", missing)
    bare = {"provider": PROBE, "version": "1", "operations": [{
        "name": f"{PROBE}.op", "description": "a probe operation",
        "input": {"kind": "object", "fields": {
            "described": {"kind": "string", "description": "a described field"},
            "bare": {"kind": "string"},
            "rows": {"kind": "array", "description": "described rows", "items": {
                "kind": "object", "fields": {"cell": {"kind": "integer"}}}}}},
        "output": {"kind": "object"}}]}
    response = wire.call("registry.enable", bare)
    error = response.get("error") or {}
    check(response.get("ok") is False and error.get("code") == "activation_refused",
          "an undescribed input field is refused activation_refused", response)
    rules = {(v.get("path"), v.get("rule")) for v in violations(error)}
    want = {("operations[0].input.fields.bare", "undescribed_argument"),
            ("operations[0].input.fields.rows.items.fields.cell", "undescribed_argument")}
    check(rules == want, "each undescribed field is one undescribed_argument violation at its path", violations(error))
    check(all(isinstance(v.get("fix"), str) and v["fix"] for v in violations(error)),
          "each undescribed_argument violation carries a fix", violations(error))
    after = discover(wire)
    check(after["generation"] == before["generation"] and
          not any(op["name"] == f"{PROBE}.op" for op in after["operations"]),
          "a refused provider changes nothing", {"before": before["generation"], "after": after["generation"]})
    described = json.loads(json.dumps(bare))
    fields = described["operations"][0]["input"]["fields"]
    fields["bare"]["description"] = "now described"
    fields["rows"]["items"]["fields"]["cell"]["description"] = "now described"
    response = wire.call("registry.enable", described)
    rules = [v.get("rule") for v in violations(response.get("error") or {})]
    check("undescribed_argument" not in rules, "a described operation passes the description rule", response)
    if response.get("ok"):
        wire.ok("registry.disable", {"provider": PROBE})


def examples(run):
    wire, profile = run.wire, run.profile
    result = discover(wire)
    operations = {op["name"]: op for op in result["operations"]}
    for name, op in operations.items():
        check(isinstance(op.get("examples"), list), f"{name} carries an examples list", op.get("examples"))
        for example in op["examples"]:
            check(isinstance(example, dict) and isinstance(example.get("args"), dict)
                  and set(example) <= {"args", "note"} and isinstance(example.get("note", ""), str),
                  f"{name}'s examples are {{args, note?}}", example)
    for op in own(result["operations"], profile["provider"]):
        check(op["examples"], f"{op['name']} declares an example", op)
    write = operations[profile["write_op"]]
    bad = declaration(write, examples=[{"args": {"suite_undeclared_field": 1}, "note": "not an argument"}])
    reload = {"provider": profile["provider"], "version": "suite-probe", "operations": [bad]}
    response = wire.call("registry.reload", reload)
    error = response.get("error") or {}
    check(response.get("ok") is False and error.get("code") == "activation_refused",
          "an example that fails its input schema is refused activation_refused", response)
    found = [v for v in violations(error) if v.get("rule") == "example"]
    check(found and found[0].get("path", "").startswith("operations[0].examples[0].args"),
          "the example violation names the example's path", violations(error))
    check(all(isinstance(v.get("fix"), str) and v["fix"] for v in found), "the example violation carries a fix", found)
    after = discover(wire)
    check(after["generation"] == result["generation"]
          and {op["name"]: op for op in after["operations"]}[profile["write_op"]] == write,
          "a refused example changes nothing", {"before": result["generation"], "after": after["generation"]})


def probe_types(count, sentences=1):
    """The probe provider with `count` node types; each description's first
    sentence names its type, and `sentences` more pad it out."""
    filler = " ".join(["Filler sentence that costs tokens for the budget probe and no more."] * sentences)
    return {"provider": PROBE, "version": "1", "node_types": [{
        "name": f"{PROBE}.t{index}", "schema_version": 1, "root": True,
        "description": f"Probe type {index}. {filler}".strip(),
        "payload": {"kind": "object", "fields": {"label": {"kind": "string", "description": "a label"}}},
    } for index in range(count)]}


def narrow_reads(run):
    wire, profile = run.wire, run.profile
    whole = discover(wire)
    for name in (profile["write_op"], "graph.query"):
        entry = next(op for op in whole["operations"] if op["name"] == name)
        got = discover(wire, {"operation": name})
        check(got == {"generation": whole["generation"], "operation": entry},
              f"registry.discover {{operation: {name}}} answers that one entry", got)
    node_type = own(whole["node_types"])[0]
    got = discover(wire, {"type": node_type["name"]})
    check(got == {"generation": whole["generation"], "node_type": node_type},
          "registry.discover {type} answers that one node type", got)
    got = discover(wire, {"guide": profile["guide"]})
    guide = got.get("guide") or {}
    check(guide.get("name") == profile["guide"] and guide.get("provider") == profile["provider"]
          and isinstance(guide.get("text"), str) and guide["text"].strip(),
          "registry.discover {guide} answers the guide's text", got)
    for args, argument in ([{"operation": "suite.none"}, "operation"], [{"type": "suite.none"}, "type"],
                           [{"guide": "suite-none"}, "guide"]):
        error = wire.refused("registry.discover", args, "unknown_declaration", f"an unknown {argument}")
        check([v.get("path") for v in violations(error)] == [argument] and violations(error)[0].get("fix"),
              f"an unknown {argument} names its argument and a fix", error)
    wire.refused("registry.discover", {"operation": profile["write_op"], "type": node_type["name"]},
                 "invalid_argument", "two narrow reads at once")
    # since: what a registry change added, then what the next one removed.
    before = whole["generation"]
    enabled = wire.result("registry.enable", probe_types(2))["generation"]
    diff = discover(wire, {"since": before})
    added = [entry.get("name") for entry in (diff.get("added") or {}).get("node_types", [])]
    check(diff.get("whole") is False and diff.get("since") == before and diff.get("generation") == enabled
          and added == [f"{PROBE}.t0", f"{PROBE}.t1"] and not diff.get("removed") and not diff.get("changed", {}).get("node_types"),
          "registry.discover {since} answers the types a change added", diff)
    disabled = wire.result("registry.disable", {"provider": PROBE})["generation"]
    diff = discover(wire, {"since": enabled})
    check(diff.get("whole") is False and diff.get("generation") == disabled
          and (diff.get("removed") or {}).get("node_types") == [f"{PROBE}.t0", f"{PROBE}.t1"],
          "registry.discover {since} answers the names a change removed", diff)
    unknown = discover(wire, {"since": 10 ** 9})
    check(unknown.get("whole") is True and isinstance(unknown.get("discovery"), dict)
          and unknown["discovery"].get("generation") == disabled,
          "a generation the kernel never answered is answered whole", sorted(unknown))


# The kernel's lifecycle operations (provider `kernel`), on the base card
# with the built-ins (wire v3 §4.2, 3.11).
LIFECYCLE = {"call.cancel", "call.list", "kernel.health", "kernel.load", "kernel.reload",
             "kernel.status", "kernel.stop", "kernel.unload"}
# A module the suite declares through registry.enable: two providers that
# name one module, as a module's interface provider and its entry program's do.
SUITE_MODULE = "suitemod"


def on_base(entry):
    """Whether an entry is the base card's: a built-in or a lifecycle operation."""
    return entry.get("provider") == "cardo" or (entry.get("provider") == "kernel"
                                                and entry.get("name") in LIFECYCLE)


def on_owner_card(entries):
    return [e for e in entries if not on_base(e)]


def card_budget(whole, guides):
    """40 x (operations + types) + 100 + 30 x sections, from discovery: one
    section per module and per other provider with an entry on the card."""
    module_of = {p["name"]: p["module"] for p in whole["providers"] if p.get("module")}
    sections = set()
    for family in ("operations", "node_types", "errors"):
        for entry in on_owner_card(whole.get(family, [])):
            module = entry.get("module") or module_of.get(entry["provider"])
            sections.add(("module", module) if module else ("provider", entry["provider"]))
    for guide in guides:
        module = module_of.get(guide["provider"])
        # A module's own guide is its heading, not an entry of its own.
        if module and guide["name"] == module:
            continue
        sections.add(("module", module) if module else ("provider", guide["provider"]))
    # Modules with nothing under their heading share one closing line, and
    # each still counts as a section.
    sections |= {("module", m) for m in module_of.values()}
    counted = len(on_owner_card(whole["operations"])) + len(on_owner_card(whole["node_types"]))
    return 40 * counted + 100 + 30 * len(sections)


def _card_lines(text, section=None):
    """The card's entry lines without their labels, or one section's (a
    label sits in the first ten columns of its section's first line). A
    `module …` or `provider …` heading is not an entry line."""
    lines, current = [], None
    for line in text.splitlines()[1:]:
        if line.startswith(("module ", "provider ")) or line.startswith("modules without operations:"):
            current = None
            continue
        label = line[:10].strip()
        if label and line[10:11] == " ":
            current = label
        if section is None or current == section:
            lines.append(line[11:] if line[10:11] == " " else line)
    return lines


def _headed(text):
    """{(kind, name): [entry names]} by section heading."""
    out, current = {}, None
    for line in text.splitlines()[1:]:
        if line.startswith(("module ", "provider ")) or line.startswith("modules without operations:"):
            kind, name = line.split()[:2]
            current = out.setdefault((kind, name), [])
            continue
        entry = line[11:] if line[10:11] == " " else line
        if current is not None and "(" in entry:
            current.append(entry.split("(")[0])
    return out


def card(run):
    wire, profile = run.wire, run.profile
    whole = discover(wire)
    got = discover(wire, {"card": True})
    guides = got.get("guides")
    check(isinstance(guides, list) and all(set(g) == {"name", "provider"} for g in guides),
          "the card enumerates guide names and providers", guides)
    check(any(g["name"] == profile["guide"] for g in guides),
          "the guide list includes the profile guide", guides)
    for guide in guides:
        fetched = discover(wire, {"guide": guide["name"]})["guide"]
        check(fetched["provider"] == guide["provider"] and fetched["text"].strip(),
              "each listed guide can be read under its provider", fetched)
    body = got.get("card") or {}
    text = body.get("text") or ""
    operations, types = on_owner_card(whole["operations"]), on_owner_card(whole["node_types"])
    budget = card_budget(whole, guides)
    check(estimate_tokens(text) <= budget, "the card is within its budget",
          {"estimate": estimate_tokens(text), "budget": budget})
    check(body.get("budget") == budget and body.get("tokens") == estimate_tokens(text),
          "the card reports its budget and its measured tokens", {k: v for k, v in body.items() if k != "text"})
    check(got.get("generation") == whole["generation"], "the card names its generation", got.get("generation"))
    lines = _card_lines(text)
    for section, entries in (("operations", operations), ("types", types)):
        listed = _card_lines(text, section)
        check(len(listed) == len(entries), f"the card has one {section} line per declared entry",
              {"lines": listed, "declared": [e["name"] for e in entries]})
        for entry in entries:
            check(sum(line.startswith(entry["name"] + "(") for line in listed) == 1,
                  f"the card has one line for {entry['name']}", text)
    check(any(line.startswith(profile["guide"] + ": ") for line in _card_lines(text, "guides")),
          "the card lists the provider's guide", text)
    check(not any(line.startswith(op["name"] + "(") for op in whole["operations"] if on_base(op)
                  for line in lines), "the card leaves the built-ins and lifecycle operations to the base card", text)
    check("metadata exists" not in text, "the card has no metadata-exists line", text)
    check(f"protocol 3.{PROTOCOL_MINOR}" in text.splitlines()[0] and body.get("owner") in text.splitlines()[0],
          "the card's first line names its owner and protocol", text.splitlines()[0])
    # The base card: the same in every app, within 1,500 tokens.
    base = (discover(wire, {"card": "base"}).get("card") or {})
    base_text = base.get("text") or ""
    check(estimate_tokens(base_text) <= BASE_BUDGET, "the base card is within its budget",
          {"estimate": estimate_tokens(base_text)})
    base_lines = _card_lines(base_text, "built-ins")
    for op in whole["operations"]:
        if on_base(op) and op["name"] not in OPTIONAL_BUILT_INS:
            family, dot, verb = op["name"].partition(".")
            listed = [line for line in base_lines if line.startswith(family + ".{")]
            check((not dot and family in base_lines) or
                  any(verb in line[len(family) + 2:-1].split(", ") for line in listed),
                  f"the base card lists the built-in {op['name']}", base_text)
    for word in ("fence", "exit", "fix", "@<owner>"):
        check(word in base_text, f"the base card states {word}", base_text)
    # Over budget: the probe's section is cut to first sentences, and said so on the first line.
    wire.ok("registry.enable", probe_types(6, sentences=12))
    try:
        whole = discover(wire)
        answer = discover(wire, {"card": True})
        cut = answer["card"]
        budget = card_budget(whole, answer.get("guides", []))
        check(estimate_tokens(cut["text"]) <= budget, "the card is within its budget",
              {"estimate": estimate_tokens(cut["text"]), "budget": budget})
        first = cut["text"].splitlines()[0]
        check(cut.get("cut") is True and f"{PROBE} to first sentences" in first,
              "an over-budget card says on its first line which section was cut", first)
        probe_lines = [line for line in _card_lines(cut["text"], "types") if line.startswith(f"{PROBE}.t")]
        check(len(probe_lines) == 6 and all(line.endswith(f"Probe type {line[len(PROBE) + 2]}.") for line in probe_lines),
              "a cut card keeps each description's first sentence only", probe_lines)
    finally:
        wire.ok("registry.disable", {"provider": PROBE})
    # A module (3.11): two providers naming one module read as one section,
    # alongside whatever modules the target serves.
    halves = [f"{PROBE}.{SUITE_MODULE}", f"{PROBE}.{SUITE_MODULE}.entry.prog"]
    for index, provider in enumerate(halves):
        wire.ok("registry.enable", {"provider": provider, "version": "1", "module": SUITE_MODULE, "node_types": [{
            "name": f"{SUITE_MODULE}.t{index}", "schema_version": 1, "root": True,
            "description": f"Module type {index}.",
            "payload": {"kind": "object", "fields": {"label": {"kind": "string", "description": "a label"}}}}]})
    try:
        whole = discover(wire)
        answer = discover(wire, {"card": True})
        text = answer["card"]["text"]
        headed = _headed(text)
        module_of = {p["name"]: p.get("module") for p in whole["providers"]}
        check(all(module_of.get(p) == SUITE_MODULE for p in halves), "a module's providers carry module in discovery",
              [p for p in whole["providers"] if p["name"] in halves])
        modules = sorted({m for m in module_of.values() if m})
        for module in modules:
            ops = [op["name"] for op in whole["operations"] if module_of.get(op["provider"]) == module]
            check(all(op.get("module") == module for op in whole["operations"] if module_of.get(op["provider"]) == module),
                  f"module {module}'s operations carry module", ops)
            types = [t["name"] for t in whole["node_types"] if module_of.get(t["provider"]) == module]
            check(sorted(headed.get(("module", module), [])) == sorted(ops + types)
                  and not any(name in entries for key, entries in headed.items() if key != ("module", module)
                              for name in ops + types),
                  f"module {module} is one section holding its operations and types", {"card": headed, "want": ops + types})
            one = discover(wire, {"card": True, "module": module})["card"]
            check(one.get("module") == module and list(_headed(one["text"])) == [("module", module)]
                  and one["tokens"] <= one["budget"] == 40 * (len(ops) + len(types)) + 100,
                  f"{{card: true, module: {module}}} answers that section alone, within its budget", one)
        check(not any(kind == "provider" and name in halves for kind, name in headed),
              "no provider of a module has a section of its own", list(headed))
        refused = wire.call("registry.discover", {"card": True, "module": "no-such-module"})
        violation = ((refused.get("error") or {}).get("details") or {}).get("violations", [{}])[0]
        check(refused.get("ok") is False and refused["error"]["code"] == "unknown_declaration"
              and violation.get("path") == "module" and SUITE_MODULE in violation.get("fix", ""),
              "an unknown module refuses unknown_declaration at module, its fix listing the modules", refused)
    finally:
        for provider in reversed(halves):
            wire.ok("registry.disable", {"provider": provider})


def refusal_shape(error):
    """The one refusal shape, shared by observational embed checks."""
    check(isinstance(error, dict) and isinstance(error.get('code'), str) and error['code']
          and isinstance(error.get('message'), str) and error['message'], 'surface: refusal code and message', error)
    items = (error.get('details') or {}).get('violations')
    check(isinstance(items, list) and bool(items), 'surface: refusal violations', error)
    for item in items:
        check(isinstance(item, dict) and all(isinstance(item.get(k), str) for k in ('path', 'rule', 'message', 'fix'))
              and all(item[k] for k in ('rule', 'message', 'fix')), 'surface: refusal violation shape and fix', item)


def example_matches(schema, value):
    """Schema content model v1, static input validation (no graph lookups)."""
    import re
    kind = schema.get('kind')
    if value is None:
        return False
    if kind == 'json':
        return True
    if kind in ('integer', 'number'):
        if isinstance(value, bool) or not isinstance(value, int if kind == 'integer' else (int, float)):
            return False
        lo, hi = schema.get('minimum'), schema.get('maximum')
        return (lo is None or (value > lo if schema.get('exclusive_minimum') else value >= lo)) and \
               (hi is None or (value < hi if schema.get('exclusive_maximum') else value <= hi))
    if kind == 'boolean':
        return isinstance(value, bool)
    if kind == 'string':
        return isinstance(value, str) and (not schema.get('nonblank') or bool(value.strip())) and \
            ('max_length' not in schema or len(value) <= schema['max_length']) and \
            ('pattern' not in schema or re.search(schema['pattern'], value) is not None)
    if kind in ('file_in', 'file_out'):
        return isinstance(value, dict) and set(value) == {'path'} and isinstance(value['path'], str) and os.path.isabs(value['path'])
    if kind == 'reference':
        return (isinstance(value, list) and all(isinstance(v, str) for v in value)) if schema.get('cardinality') == 'list' else isinstance(value, str)
    if kind == 'enum':
        return value in schema['values']
    if kind == 'object':
        fields = schema.get('fields', {})
        return isinstance(value, dict) and set(value) <= set(fields) and set(schema.get('required', [])) <= set(value) and \
            all((v is None and k in schema.get('nullable', [])) or example_matches(fields[k], v) for k, v in value.items())
    if kind == 'array':
        return isinstance(value, list) and ('max_length' not in schema or len(value) <= schema['max_length']) and \
            all(example_matches(schema['items'], v) for v in value)
    if kind == 'map':
        return isinstance(value, dict) and all((v is None and schema.get('nullable_values') is True) or
                                               example_matches(schema['values'], v) for v in value.values())
    if kind == 'address':
        return isinstance(value, dict) and {'mount', 'graph', 'id'} <= set(value) <= {'mount', 'owner', 'graph', 'id'} and all(isinstance(v, str) and v.strip() for v in value.values())
    if kind == 'port_reference':
        one = lambda v: isinstance(v, dict) and set(v) == {'node', 'port'} and all(isinstance(x, str) for x in v.values())
        return isinstance(value, list) and all(one(v) for v in value) if schema.get('reference', {}).get('cardinality') == 'list' else one(value)
    if kind == 'reference_or_literal':
        return (isinstance(value, dict) and set(value) == {'ref'} and isinstance(value['ref'], str)) or \
            (isinstance(value, dict) and set(value) == {'literal'} and example_matches(schema['literal'], value['literal']))
    raise Red('surface: unknown schema kind ' + str(kind))


def surface(wire):
    """Observe §8 on any product socket, including ops-only kernels.

    Provider-mutating enable/reload probes remain in the reference discovery
    suite. No provider, graph, write operation, type or guide is required here.
    """
    whole = discover(wire)
    graphs = None
    # Name every operation that breaks a per-operation rule, not only the
    # first, so a product fixes them all in one round.
    # ... and across the three rules at once, so one round fixes them all.
    product = [e for e in whole['operations'] if e.get('provider') not in ('cardo', 'kernel')]
    broken = {rule: names for rule, names in (
        ('an input field has no description', [e['name'] for e in product if undescribed(e.get('input'), 'input')]),
        ('no examples list', [e['name'] for e in whole['operations'] if not isinstance(e.get('examples'), list)]),
        ('no example', [e['name'] for e in product if not e.get('examples')]),
    ) if names}
    check(not broken,
          'surface: every product input field is described, every operation has an examples list, '
          'and every product operation has an example (evidence: each broken rule and the operations that break it)',
          broken)
    for entry in whole['operations']:
        examples = entry['examples']
        for example in examples:
            check(isinstance(example, dict) and isinstance(example.get('args'), dict) and
                  example_matches(entry['input'], example['args']), 'surface: example passes its schema', entry)
        if entry.get('provider') not in ('cardo', 'kernel'):
            args = {'embed_suite_unknown_argument': True}
            if entry.get('fences_on') not in (None, 'none'):
                if graphs is None:
                    graphs = wire.result('kernel.status').get('graphs', [])
                if graphs:
                    args['graph'] = graphs[0]['graph']
            response = wire.call(entry['name'], args)
            check(response.get('ok') is False, 'surface: undeclared argument refuses', response)
            refusal_shape(response.get('error'))
        got = discover(wire, {'operation': entry['name']})
        check(got == {'generation': whole['generation'], 'operation': entry}, 'surface: narrow operation read', got)
    for entry in whole.get('node_types', []):
        got = discover(wire, {'type': entry['name']})
        check(got == {'generation': whole['generation'], 'node_type': entry}, 'surface: narrow type read', got)
    got = discover(wire, {'card': True})
    body = got.get('card') or {}
    check(isinstance(body.get('text'), str) and body['text'] and body.get('tokens') == estimate_tokens(body['text'])
          and body['tokens'] <= body.get('budget', -1), 'surface: card within budget', body)
    base = discover(wire, {'card': 'base'}).get('card') or {}
    check(isinstance(base.get('text'), str) and base['text'] and estimate_tokens(base['text']) <= BASE_BUDGET,
          'surface: base card within budget', base)
    for guide in got.get('guides', []):
        read = discover(wire, {'guide': guide['name']}).get('guide') or {}
        check(read.get('provider') == guide['provider'] and bool(read.get('text')), 'surface: narrow guide read', read)
    since = discover(wire, {'since': whole['generation']})
    check(since.get('generation') == whole['generation'] and since.get('since') == whole['generation']
          and since.get('whole') is False, 'surface: narrow generation read', since)
    for args in ({'operation': 'embed-suite.missing'}, {'operation': 'kernel.status', 'type': 'embed-suite.missing'}):
        response = wire.call('registry.discover', args)
        check(response.get('ok') is False, 'surface: invalid discovery refuses', response)
        refusal_shape(response.get('error'))


CLASSES = ["undescribed_argument", "examples", "narrow_reads", "card"]
BREAKS = {"undescribed_argument": "undescribed", "examples": "example", "narrow_reads": "narrow", "card": "card_budget"}
CLAIMS = {
    "undescribed_argument": "an undescribed input field is refused",
    "examples": "an example that fails its input schema is refused",
    "narrow_reads": "answers that one entry",
    "card": "within its budget",
}


class Run:
    def __init__(self, wire, profile):
        self.wire, self.profile = wire, profile


def grade(args, profile):
    failures = 0
    for name in CLASSES:
        wire = Wire(args.socket)
        try:
            globals()[name](Run(wire, profile))
            print(f"GREEN {args.target} {name}", flush=True)
        except Red as red:
            failures += 1
            print(f"RED   {args.target} {name}: {red}", flush=True)
        finally:
            wire.close()
    return failures


def prove_red(args, profile):
    failures = 0
    for name in CLASSES:
        mode, claim = BREAKS[name], CLAIMS[name]
        listen = os.path.join(os.path.dirname(os.path.realpath(args.socket)), f"dred-{name}.sock")
        proxy = subprocess.Popen(
            [sys.executable, os.path.join(HERE, "break_proxy.py"), "--listen", listen, "--upstream", args.socket,
             "--mode", mode, "--write-op", profile["write_op"], "--protocol", "3"],
            stdout=subprocess.PIPE, text=True)
        try:
            if '"serving"' not in (proxy.stdout.readline() or ""):
                print(f"HARNESS {args.target} {name}: break_proxy --mode {mode} did not serve", flush=True)
                return failures + 1
            wire = Wire(listen)
            try:
                globals()[name](Run(wire, profile))
                failure, went_red = None, False
            except Red as red:
                failure, went_red = str(red), claim in str(red)
            except Exception:  # a crash under the break is not the class going red
                failure, went_red = traceback.format_exc(limit=3).strip(), False
            finally:
                wire.close()
        finally:
            proxy.kill()
            proxy.wait()
            if os.path.exists(listen):
                os.unlink(listen)
        # The break may have left the probe provider enabled.
        cleanup = Wire(args.socket)
        try:
            cleanup.call("registry.disable", {"provider": PROBE})
        finally:
            cleanup.close()
        if went_red:
            print(f"RED   {args.target} {name} under break --mode {mode} (as required)", flush=True)
        else:
            failures += 1
            print(f"NOT RED {args.target} {name} under --mode {mode}: {failure or 'the class held'}", flush=True)
        os.makedirs(args.log_dir, exist_ok=True)
        with open(os.path.join(args.log_dir, f"{name}.red.log"), "w") as handle:
            handle.write(json.dumps({
                "class": name, "break_mode": mode, "went_red": went_red, "claim": claim,
                "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "failure": failure,
            }, indent=2) + "\n")
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--target", choices=sorted(PROFILES), required=True)
    parser.add_argument("--socket", required=True, help="a protocol 3 kernel's socket")
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--prove-red", action="store_true")
    parser.add_argument("--log-dir", default=os.path.join(os.path.dirname(HERE), "var", "wire-red", "v3", "discovery"))
    args = parser.parse_args()
    os.makedirs(args.workdir, exist_ok=True)
    profile = PROFILES[args.target]
    failures = prove_red(args, profile) if args.prove_red else grade(args, profile)
    leg = "red" if args.prove_red else "green"
    print(f"discovery {args.target} {leg}: {len(CLASSES) - failures}/{len(CLASSES)} as required", flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
