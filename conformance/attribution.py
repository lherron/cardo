"""Service-API attribution for the shipped wire drivers, resolved once."""
import os
from pathlib import Path
import re
import sys

VERSION = re.search(r'^version = "([^"]+)"',
                    (Path(__file__).resolve().parents[1] / 'Cargo.toml').read_text(), re.M)[1]


def identify(client, component=None):
    caller = (component if component is not None else
              os.environ.get('CARDO_CALLER', os.environ.get('PRAESIDIUM_CALLER', os.environ.get(
                  'ASP_HANDLE', 'tty' if sys.stdin.isatty() else 'unknown'))))
    if component is not None:
        # A CARDO_CALLER left in place would win over this name in children.
        os.environ.pop('CARDO_CALLER', None)
        os.environ['PRAESIDIUM_CALLER'] = component
    return {'client': f'{client}/{VERSION}', 'caller': caller}
