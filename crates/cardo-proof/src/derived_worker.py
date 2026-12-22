"""The worker behind `cardo-proof derived-app` (derived.rs).

It runs `evaluation.py` from the module's directory on each activation, so an
edited file changes the next result.
"""
import os
import runpy
from cardo import worker

EVALUATE = None
DIRECTORIES = []


def activate(args):
    global EVALUATE, DIRECTORIES
    directories = args['extension_dirs']
    DIRECTORIES = [os.path.basename(d.rstrip('/')) for d in directories]
    assert directories, 'derived service did not receive app directories'
    EVALUATE = runpy.run_path(os.path.join(directories[0], 'evaluation.py'))['evaluate']
    return {'activated': []}


worker.serve({
    'worker.runtime_info': lambda args: {},
    'worker.interpreter_state': lambda args: {'registered_types': []},
    'worker.activate': activate,
    'worker.deactivate': lambda args: {},
    'worker.shutdown': lambda args: {},
    'fixture.code': lambda args: EVALUATE(),
    'fixture.directories': lambda args: DIRECTORIES,
})
