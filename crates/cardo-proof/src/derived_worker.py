"""A real reloadable derived-work provider for the fixture."""
import os
import runpy
from cardo import worker

EVALUATE = None


def activate(args):
    global EVALUATE
    directories = args['extension_dirs']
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
})
