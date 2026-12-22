"""Discovery schemas as JSON Schema, and preflight validation (stdlib only)."""
import math
import re


def json_schema(schema):
    """The JSON Schema for one discovery schema."""
    kind = schema['kind']
    if kind in ('number', 'integer'):
        out = {'type': kind}
        for bound in ('minimum', 'maximum'):
            if bound in schema:
                key = 'exclusive' + bound.title() if schema.get('exclusive_' + bound) else bound
                out[key] = schema[bound]
    elif kind == 'boolean':
        out = {'type': 'boolean'}
    elif kind == 'string':
        out = {'type': 'string'}
        if schema.get('nonblank'):
            out['pattern'] = r'\S'
        if 'pattern' in schema:
            if 'pattern' in out:
                out['allOf'] = [{'pattern': schema['pattern']}]
            else:
                out['pattern'] = schema['pattern']
        if 'max_length' in schema:
            out['maxLength'] = schema['max_length']
    elif kind == 'enum':
        out = {'type': 'string', 'enum': schema['values']}
    elif kind == 'object':
        nullable = schema.get('nullable', [])
        fields = {k: json_schema(v) for k, v in schema.get('fields', {}).items()}
        for key in nullable:
            fields[key] = {'anyOf': [fields[key], {'type': 'null'}]}
        out = {'type': 'object', 'properties': fields, 'required': schema.get('required', []),
               'additionalProperties': False}
    elif kind == 'map':
        values = json_schema(schema['values'])
        if schema.get('nullable_values'):
            values = {'anyOf': [values, {'type': 'null'}]}
        out = {'type': 'object', 'additionalProperties': values}
    elif kind == 'array':
        out = {'type': 'array', 'items': json_schema(schema['items'])}
        if 'max_length' in schema:
            out['maxItems'] = schema['max_length']
    elif kind == 'reference':
        out = {'type': 'string', 'minLength': 1}
        if schema.get('cardinality') == 'list':
            out = {'type': 'array', 'items': out}
    elif kind == 'reference_or_literal':
        out = {'oneOf': [
            {'type': 'object', 'properties': {'ref': {'type': 'string', 'minLength': 1}},
             'required': ['ref'], 'additionalProperties': False},
            {'type': 'object', 'properties': {'literal': json_schema(schema['literal'])},
             'required': ['literal'], 'additionalProperties': False}]}
    elif kind == 'port_reference':
        out = {'type': 'object', 'properties': {k: {'type': 'string', 'minLength': 1}
                                               for k in ('node', 'port')},
               'required': ['node', 'port'], 'additionalProperties': False}
        if schema.get('reference', {}).get('cardinality') == 'list':
            out = {'type': 'array', 'items': out}
    elif kind in ('file_in', 'file_out'):
        out = {'type': 'object', 'properties': {'path': {'type': 'string', 'pattern': '^/'}},
               'required': ['path'], 'additionalProperties': False}
    elif kind == 'address':
        out = {'type': 'object', 'properties': {k: {'type': 'string', 'minLength': 1}
                for k in ('mount', 'owner', 'graph', 'id')},
               'required': ['mount', 'graph', 'id'], 'additionalProperties': False}
    elif kind == 'json':
        out = {'not': {'type': 'null'}}
    else:
        raise ValueError(f'unknown discovery schema kind {kind!r}')
    for key in ('description', 'default'):
        if key in schema:
            out[key] = schema[key]
    return out


def validate(value, schema, path='args'):
    """Validate the subset emitted above. Raise ValueError before sending."""
    def bad(message):
        raise ValueError(f'{path}: {message}')
    if isinstance(value, float) and not math.isfinite(value):
        bad('must be finite JSON')
    for keyword, count in (('anyOf', None), ('oneOf', 1)):
        if keyword in schema:
            matches = 0
            for member in schema[keyword]:
                try:
                    validate(value, member, path)
                    matches += 1
                except ValueError:
                    pass
            if (count is None and not matches) or (count is not None and matches != count):
                bad(f'does not match {keyword}')
    for member in schema.get('allOf', []):
        validate(value, member, path)
    if 'not' in schema:
        try:
            validate(value, schema['not'], path)
        except ValueError:
            pass
        else:
            bad('value is excluded')
    kind = schema.get('type')
    checks = {'object': lambda: isinstance(value, dict), 'array': lambda: isinstance(value, list),
              'string': lambda: isinstance(value, str), 'boolean': lambda: type(value) is bool,
              'integer': lambda: type(value) is int or (type(value) is float and value.is_integer()),
              'number': lambda: type(value) in (int, float), 'null': lambda: value is None}
    if kind and not checks[kind]():
        bad(f'expected {kind}')
    if 'enum' in schema and value not in schema['enum']:
        bad('not an enum value')
    if isinstance(value, dict):
        for key in schema.get('required', []):
            if key not in value:
                bad(f'missing {key}')
        fields = schema.get('properties', {})
        additional = schema.get('additionalProperties', True)
        for key, member in value.items():
            if not isinstance(key, str):
                bad('object keys must be strings')
            if key in fields:
                validate(member, fields[key], path + '.' + key)
            elif additional is False:
                bad(f'unknown field {key}')
            elif isinstance(additional, dict):
                validate(member, additional, path + '.' + key)
    if isinstance(value, list):
        if len(value) > schema.get('maxItems', len(value)):
            bad('too many items')
        for i, member in enumerate(value):
            validate(member, schema.get('items', {}), f'{path}[{i}]')
    if isinstance(value, str):
        if len(value) < schema.get('minLength', 0) or len(value) > schema.get('maxLength', len(value)):
            bad('invalid string length')
        if 'pattern' in schema and re.search(schema['pattern'], value) is None:
            bad('does not match pattern')
    if type(value) in (int, float):
        for key, ok in (('minimum', lambda v: value >= v), ('maximum', lambda v: value <= v),
                        ('exclusiveMinimum', lambda v: value > v), ('exclusiveMaximum', lambda v: value < v)):
            if key in schema and not ok(schema[key]):
                bad(f'outside {key}')
    if not (value is None or type(value) in (bool, int, float, str, list, dict)):
        bad('not a JSON value')
