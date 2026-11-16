"""Generate offline help from the enforcing Rust and Python declarations."""
import ast
import inspect
import json
from pathlib import Path
import re
import sys
import typing

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'crates/cardo-execution/python'))
from cardo import handlers, rules
from cardo.schema import json_schema


def api(value, name=None):
    signature = str(inspect.signature(value)).replace(repr(handlers._ON_GRAPH), '<on graph>')
    return f'{name or value.__qualname__}{signature}\n{inspect.getdoc(value) or ""}\n'


def fixes(function):
    """Extract literal remedies from the checks themselves, not another guide."""
    tree = ast.parse(inspect.getsource(function))
    remedies = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = getattr(node.func, 'id', '')
        index = -1 if name == '_violation' else 2 if name == 'Refusal' else None
        if index is not None and len(node.args) >= 3:
            remedy = node.args[index]
            if isinstance(remedy, ast.Constant) and isinstance(remedy.value, str):
                remedies.append(remedy.value)
    return '\n'.join(dict.fromkeys(remedies))


def types():
    source = (ROOT / 'crates/cardo-core/src/schema.rs').read_text()
    variants = re.search(r'pub enum Schema \{(.*?)\n\}', source, re.S)[1]
    structs = dict(re.findall(r'pub struct (\w+) \{(.*?)\n\}', source, re.S))
    examples = {
        'enum': {'values': ['low', 'medium', 'high']},
        'object': {'fields': {'severity': {'kind': 'enum', 'values': ['low', 'medium', 'high']},
                              'title': {'kind': 'string'}}, 'required': ['severity']},
        'array': {'items': {'kind': 'string'}},
        'reference_or_literal': {'reference': {}, 'literal': {'kind': 'string'}},
        'map': {'values': {'kind': 'string'}},
        'port_reference': {'reference': {}},
    }
    rows = []
    for variant, struct in re.findall(r'^    (\w+)\((\w+)\),', variants, re.M):
        kind = re.sub(r'(?<!^)([A-Z])', r'_\1', variant).lower()
        fields = []
        for attrs, name, field_type in re.findall(r'((?:(?:    ///[^\n]*|    #\[[^\n]*)\n)*)    pub (\w+): ([^\n]+),', structs[struct]):
            renamed = re.search(r'rename = "([^"]+)"', attrs)
            name = renamed[1] if renamed else name
            fields.append({'name': name, 'type': field_type,
                           'required': 'default' not in attrs,
                           'description': ' '.join(re.findall(r'/// ?(.*)', attrs))})
        assert len(fields) == len(re.findall(r'^    pub \w+:', structs[struct], re.M)), struct
        rows.append({'kind': kind, 'keys': fields, 'example': {'kind': kind, **examples.get(kind, {})}})
    assert len(rows) == len(re.findall(r'^    \w+\(', variants, re.M))
    text = ['types/*.json: {"name":"<app>.issue","description":"An issue.","payload":SCHEMA}',
            'Object fields absent from required are optional; nullable permits explicit null, and default never fills an absent value.']
    for row in rows:
        text += [row['kind'] + ': ' + ', '.join(f"{f['name']}{'' if f['required'] else '?'} ({f['type']})" for f in row['keys']),
                 '  example: ' + json.dumps(row['example'], separators=(',', ':')),
                 '  value schema: ' + json.dumps(json_schema(row['example']), separators=(',', ':'))]
        text.extend('  '+f['name']+': '+f['description'] for f in row['keys'] if f['description'])
    text.append('Targets: ' + ', '.join(re.findall(r'pub (\w+):', structs['Targets'])))
    for name in ('OnDelete', 'Cardinality'):
        body = re.search(r'pub enum '+name+r' \{(.*?)\n\}', source, re.S)[1]
        text.append(name + ': ' + ' | '.join(v.lower() for v in re.findall(r'^    (\w+),', body, re.M)))
    return {'text': '\n'.join(text), 'schemas': rows}


def operations():
    text = [inspect.getdoc(handlers).split('`python -m')[0].strip(),
            api(handlers.operation), api(handlers.Refusal),
            inspect.getsource(handlers.Refusal.__init__),
            api(handlers.Graph.get), api(handlers.Graph.query), api(handlers.Graph.new_id),
            api(handlers.Graph.propose), 'ctx.caller (ctx is excluded from the input schema)', fixes(handlers._declare),
            'annotations -> schema (optional parameters are absent from required):']
    annotations = [str, int, float, bool, list[str], dict[str, int], dict, typing.Any,
                   typing.Literal['low', 'medium', 'high'], str | None]
    for annotation in annotations:
        schema, optional = handlers._schema(annotation, '')
        text.append(f'{annotation}: {json.dumps(schema)}; optional={optional}')
    return {'text': '\n'.join(text)}


def rule_help():
    return {'text': '\n'.join(['rules.py: validate(graph, changes)', api(rules.Changes),
        api(rules.Violation), api(handlers.Graph.nodes), fixes(rules.load), fixes(rules.validate)])}


if __name__ == '__main__':
    Path(sys.argv[1]).write_text(json.dumps({'types': types(), 'operations': operations(), 'rules': rule_help()}))
