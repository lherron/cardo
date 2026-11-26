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
from cardo import handlers, rules, checks
from cardo.schema import json_schema


def prose(text):
    """Leave instruction intact while removing internal documentation citations."""
    text = re.sub(r'\([^()]*§[^()]*\)', '', text)
    text = re.sub(r'\([^()]*D\d+\.[a-z][^()]*\)', '', text)
    return re.sub(r'(?<=\S) +([:.,;])', r'\1', text)


def api(value, name=None):
    signature = inspect.signature(value)
    if value is handlers.operation:
        signature = signature.replace(parameters=[
            p.replace(default={'effect': 'write', 'long': False}[p.name])
            if p.default is handlers._UNSET else p
            for p in signature.parameters.values()
        ])
    signature = str(signature).replace(repr(handlers._ON_GRAPH), '<on graph>')
    return f'{name or value.__qualname__}{signature}\n{prose(inspect.getdoc(value) or "")}\n'


def diagnostic_text(node):
    """Render diagnostic f-strings as templates without executing their checks."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return ''.join(part.value if isinstance(part, ast.Constant)
                       else '{' + ast.unparse(part.value) + '}' for part in node.values)
    return '{' + ast.unparse(node) + '}'


def fixes(function):
    """Extract each check's message beside its remedy from the enforcing call."""
    tree = ast.parse(inspect.getsource(function))
    remedies = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = getattr(node.func, 'id', '')
        indices = (2, 3) if name == '_violation' else (1, 2) if name == 'Refusal' else None
        if indices is not None and len(node.args) > indices[1]:
            message, remedy = (diagnostic_text(node.args[i]) for i in indices)
            remedies.append(f'{message} -- fix: {remedy}')
    return '\n'.join(dict.fromkeys(remedies))


def json_type(field_type, structs, source):
    """Translate serde field types, refusing any newly unhandled declaration."""
    generic = re.fullmatch(r'(\w+)<(.*)>', field_type)
    if generic:
        outer, inner = generic.groups()
        if outer == 'Option':
            return 'optional ' + json_type(inner, structs, source)
        if outer == 'Box':
            return json_type(inner, structs, source)
        if outer == 'Vec':
            item = json_type(inner, structs, source)
            return 'list of ' + {'string': 'strings'}.get(item, item)
        if outer == 'BTreeMap':
            key, value = inner.split(', ', 1)
            assert key == 'String', field_type
            return 'object of name to ' + json_type(value, structs, source)
    primitive = {'String': 'string', 'bool': 'boolean', 'f64': 'number',
                 'u64': 'integer', 'Pattern': 'string', 'Schema': 'schema'}
    if field_type in primitive:
        return primitive[field_type]
    if field_type in structs:
        return 'object (' + ', '.join(re.findall(r'pub (\w+):', structs[field_type])) + ')'
    enum = re.search(r'pub enum ' + field_type + r' \{(.*?)\n\}', source, re.S)
    assert enum, field_type
    return 'string (' + ' | '.join(v.lower() for v in re.findall(r'^    (\w+),', enum[1], re.M)) + ')'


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
            fields.append({'name': name, 'type': json_type(field_type, structs, source),
                           'required': 'default' not in attrs,
                           'description': prose(' '.join(re.findall(r'/// ?(.*)', attrs)))})
        assert len(fields) == len(re.findall(r'^    pub \w+:', structs[struct], re.M)), struct
        rows.append({'kind': kind, 'keys': fields, 'example': {'kind': kind, **examples.get(kind, {})}})
    assert len(rows) == len(re.findall(r'^    \w+\(', variants, re.M))
    text = ['types/*.json: {"name":"<module>.issue","description":"An issue.","payload":SCHEMA}',
            'Object fields absent from required are optional; nullable permits explicit null, and default never fills an absent value.']
    for row in rows:
        text += [row['kind'] + ': ' + ', '.join(f"{f['name']}{'' if f['required'] else '?'} ({f['type']})" for f in row['keys']),
                 '  example: ' + json.dumps(row['example'], separators=(',', ':')),
                 '  value schema: ' + json.dumps(json_schema(row['example']), separators=(',', ':'))]
        text.extend('  '+f['name']+': '+f['description'] for f in row['keys'] if f['description'])
    declarations = (ROOT / 'crates/cardo-core/src/registry/declarations.rs').read_text()
    node = re.search(r'pub struct NodeTypeDeclaration \{(.*?)\n\}', declarations, re.S)[1]
    for key in ('validate', 'metadata'):
        description = re.search(r'((?:    ///[^\n]*\n|    #\[[^\n]*\n)*)    pub ' + key + r':', node)[1]
        text.append(key + ': ' + prose(' '.join(re.findall(r'/// ?(.*)', description))))
    authoring = (ROOT / 'crates/cardo-app/src/authoring.rs').read_text()
    assert '"metadata"' in re.search(r'const MODULE_FIELDS.*?\n\];', authoring, re.S)[0]
    text.append('module.json metadata: optional opaque JSON object, published with the declaration generation; read with cardo <mount> op registry.discover. Type metadata: cardo <mount> describe <type>.')
    text.append('validate: true requires a same-named check; see cardo help checks.')
    text.append('Targets: ' + ', '.join(re.findall(r'pub (\w+):', structs['Targets'])))
    for name in ('OnDelete', 'Cardinality'):
        body = re.search(r'pub enum '+name+r' \{(.*?)\n\}', source, re.S)[1]
        text.append(name + ': ' + ' | '.join(v.lower() for v in re.findall(r'^    (\w+),', body, re.M)))
    return {'text': '\n'.join(text), 'schemas': rows}


def operations():
    text = [prose(inspect.getdoc(handlers).split('`python -m')[0].strip()),
            'For an unfenced operation, use graph=None. Declare ctx first to receive the call context.',
            '    @operation("notes.greet", effect="read", graph=None, example={"name": "Ada"})\n'
            '    def f(ctx, name: str) -> str:\n'
            '        """Return a greeting.\n\n'
            '        :param name: The person to greet.\n'
            '        """\n'
            '        return "Hello, " + name + "!"',
            api(handlers.operation),
            'Use the module prefix for portable operations. For a graph operation, take graph: Graph first.',
            'A long operation requires ctx and a positive timeout. Long writes must use graph=None.',
            'Choose one of example or examples and give each input parameter a type annotation and a :param line.',
            api(handlers.Refusal),
            'raise Refusal("item_missing", "No item with that id", "query the items and use an id it lists")',
            api(handlers.Graph.get), api(handlers.Graph.query), api(handlers.Graph.new_id),
            api(handlers.Graph.propose), prose(inspect.getdoc(handlers.Graph)),
            prose(inspect.getdoc(handlers.Context)), 'ctx.caller identifies the admitted caller. The input schema excludes ctx.',
            'annotations -> schema (nullable permits null; only a default makes a parameter optional):']
    annotations = [str, int, float, bool, list[str], dict[str, int], dict, typing.Any,
                   typing.Literal['low', 'medium', 'high'], str | None, dict[str, str | None]]
    for annotation in annotations:
        schema, nullable = handlers._schema(annotation, '')
        text.append(f'{annotation}: {json.dumps(schema)}; nullable={nullable}')
    return {'text': '\n'.join(text)}


def rule_help():
    return {'text': '\n'.join(['rules.py: validate(graph, changes)', api(rules.Changes),
        api(rules.Violation), 'Per-value validate: true checks: cardo help checks; handler registry and metadata: graph.registry and ctx.registry (cardo help operations).', api(handlers.Graph.nodes), fixes(rules.load), fixes(rules.validate)])}


def check_help():
    return {'text': '\n'.join([prose(inspect.getdoc(checks)), api(checks.check),
        api(rules.Violation), fixes(checks.load), fixes(checks.run)])}


if __name__ == '__main__':
    Path(sys.argv[1]).write_text(json.dumps({'types': types(), 'operations': operations(), 'rules': rule_help(), 'checks': check_help()}))
