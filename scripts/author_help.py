"""Generate `cardo help types|operations|rules|checks` from the Rust and Python
that enforce them, so the help cannot drift. crates/cardo-cli/build.rs runs it."""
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
    """Drop citations of spec sections, which the CLI's reader may not have."""
    text = re.sub(r'\([^()]*(?:§|\bsection \d)[^()]*\)', '', text)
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
    signature = signature.replace(return_annotation=inspect.Signature.empty)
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
    # A remedy held in a local constant prints as its text.
    constants = {node.targets[0].id: node.value for node in ast.walk(tree)
                 if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
                 and isinstance(node.value, ast.Constant)}
    remedies = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = getattr(node.func, 'id', '')
        indices = (2, 3) if name == '_violation' else (1, 2) if name == 'Refusal' else None
        if indices is not None and len(node.args) > indices[1]:
            message, remedy = (
                diagnostic_text(constants.get(getattr(node.args[i], 'id', None), node.args[i])) for i in indices)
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
            'Object fields absent from required are optional; nullable permits explicit null, and default never fills an absent value.',
            'SCHEMA is {"kind": KIND, ...} with the keys below; ? marks an optional key. description says what the value means.']
    for row in rows:
        text += [row['kind'] + ': ' + ', '.join(f"{f['name']}{'' if f['required'] else '?'} ({f['type']})" for f in row['keys']),
                 '  example: ' + json.dumps(row['example'], separators=(',', ':')),
                 '  its values, as JSON Schema: ' + json.dumps(json_schema(row['example']), separators=(',', ':'))]
        text.extend('  '+f['name']+': '+f['description'] for f in row['keys']
                    if f['description'] and f['name'] != 'description')
    declarations = (ROOT / 'crates/cardo-core/src/registry/declarations.rs').read_text()
    node = re.search(r'pub struct NodeTypeDeclaration \{(.*?)\n\}', declarations, re.S)[1]
    assert re.search(r'    pub validate:', node) and re.search(r'    pub metadata:', node)
    text.append("validate, beside payload: true runs the module's check of the same name on every created or changed node of the type; see cardo help checks.")
    text.append('metadata, beside payload: any JSON object, for the product\'s own use; cardo does not read it.')
    authoring = (ROOT / 'crates/cardo-app/src/authoring.rs').read_text()
    assert '"metadata"' in re.search(r'const MODULE_FIELDS.*?\n\];', authoring, re.S)[0]
    text.append('Read a type\'s metadata with cardo <kernel> describe <type>, and module.json\'s with cardo <kernel> op registry.discover.')
    text.append('targets of a reference: ' + ', '.join(re.findall(r'pub (\w+):', structs['Targets'])))
    for name in ('OnDelete', 'Cardinality'):
        body = re.search(r'pub enum '+name+r' \{(.*?)\n\}', source, re.S)[1]
        text.append({'OnDelete': 'on_delete', 'Cardinality': 'cardinality'}[name] + ' of a reference: ' + ' | '.join(v.lower() for v in re.findall(r'^    (\w+),', body, re.M)))
    return {'text': '\n'.join(text), 'schemas': rows}


def operations():
    # The module docstring without its title line, which names files, not usage.
    text = [prose(inspect.getdoc(handlers).split('`python -m')[0].split('\n\n', 1)[1].strip()),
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
            'What a graph handler reads and proposes through its Graph:',
            api(handlers.Graph.get), api(handlers.Graph.query), api(handlers.Graph.new_id),
            api(handlers.Graph.propose), prose(inspect.getdoc(handlers.Graph)),
            'What ctx is:', prose(inspect.getdoc(handlers.Context)), 'ctx.caller identifies the admitted caller. The input schema excludes ctx.',
            'A parameter\'s annotation gives its schema (nullable permits null; only a default makes a parameter optional):']
    annotations = [str, int, float, bool, list[str], dict[str, int], dict, typing.Any,
                   typing.Literal['low', 'medium', 'high'], str | None, dict[str, str | None]]
    for annotation in annotations:
        schema, nullable = handlers._schema(annotation, '')
        shown = annotation.__name__ if type(annotation) is type else str(annotation).replace('typing.', '')
        text.append(f'  {shown}: {json.dumps(schema)}; nullable={nullable}')
    return {'text': '\n'.join(text)}


FAILURES = 'Failures, and the fix for each ({...} stands for the details):'


def rule_help():
    return {'text': '\n'.join(['rules.py holds one function, validate(graph, changes). It sees the whole graph as a commit would leave it, and returns [] to accept or a list of Violation to refuse. The guide that cardo new DIR writes has an example.', api(rules.Changes),
        api(rules.Violation), 'graph.registry holds the declarations and metadata, as in a handler (cardo help operations). To check one value at a time, see cardo help checks.', api(handlers.Graph.nodes), FAILURES, fixes(rules.load), fixes(rules.validate)])}


def check_help():
    return {'text': '\n'.join([prose(inspect.getdoc(checks)), api(checks.check),
        api(rules.Violation), FAILURES, fixes(checks.load), fixes(checks.run)])}


if __name__ == '__main__':
    Path(sys.argv[1]).write_text(json.dumps({'types': types(), 'operations': operations(), 'rules': rule_help(), 'checks': check_help()}))
