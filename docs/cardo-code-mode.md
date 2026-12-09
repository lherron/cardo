# Code mode

`cardo run task.py` runs Python in your shell using cardo's pinned
interpreter and package. It reaches live kernels through the same discovered
operations, fences and refusals as the developer CLI. For a single call from
the shell, use `cardo <mount> op NAME 'ARGS-JSON'`. It sends no code to a kernel.
Omit the file, or use `-`, to read a script from stdin.

```python
import cardo

print([entry['name'] for entry in cardo.mounts()])
with cardo.mount('notes/items') as client:
    print(client.card())
    print(client.describe('notes.archive'))
    help(client.ops.notes_archive)
    rows = client.query('notes.note', where={'archived': False})
    print([(node.id, node['title']) for node in rows])
```

Mount addresses are `name[:instance][@owner][/graph]`. With one open graph,
read helpers and batches can infer it; otherwise select it in the address or
pass `graph=...`. The low-level `client.call(name, arguments)` and `client.reply`
remain available; `reply` includes the receipt and generation. Discovered
operation methods accept wire arguments as keywords. For graph operations,
`fence=rows.fence` is shorthand for `target={'fence': rows.fence}`.
`cardo.search('archive notes')` uses the CLI's live help index and returns its
same `query`, `matches`, and `errors` object. `root=...` selects an isolated
registry for `mount`, `mounts`, and `search`; scripts inherit the root passed
to `cardo --root DIR run`.

## Use your own Python interpreter

Use `cardo --python-path` to locate the installed client package. Set
`PYTHONPATH` to the response's `path` for your interpreter.

```sh
PYTHONPATH="$(cardo --python-path | jq -r .path)" python3 task.py
```

In the script, import `cardo` and open the mount with `cardo.mount(name, root=R)`
when the kernel uses a private root.

## One graph, one commit

```python
with cardo.mount('notes/items') as client:
    rows = client.query('notes.note')
    ids = client.ids(2)
    with client.batch(fence=rows.fence) as batch:
        batch.ops.node_set(id=ids[0], type='notes.note', payload={'title': 'Queue'})
        batch.ops.node_set(id=ids[1], type='notes.note', payload={'title': 'Worker'})
        archived = batch.ops.notes_archive(older_than_days=30)
    print(archived.value)
    print(batch.reply['receipt'])
```

A call inside the block returns a placeholder. Its `.value` becomes available
only after a successful block exit sends one `graph.batch`. Calls have no
individual graph or fence. An exception inside the block sends nothing;
a refused call commits nothing and names its zero-based index under
`error.details.call`. A batch is single-use. `batch.call('qualified.name',
arguments)` also queues a call. IDs are provisioned before the batch, so a
refused or abandoned batch may leave ID gaps.

With `client.batch(fence=rows.fence, live=True)`, each call dry-runs the list
so far and returns its value immediately. `batch.changed` holds the whole
candidate nodes under `created` and `changed`, and ids under `deleted`.
A clean block exit commits the calls once; an exception commits nothing.

```python
with client.batch(fence=client.query().fence, live=True) as batch:
    answer = batch.ops.notes_create(title='Draft')
    batch.ops.notes_archive(id=answer['id'])
    print(batch.changed)
```

The CLI's `batch FILE --fence TOKEN --dry-run` answers the same candidate
without committing. Dry runs use the same fence, limits and final rules as
a commit and release the lane after each request. Handlers are functions of
the candidate and arguments; no transaction spans requests. A concurrent
commit makes the original fence stale. Provision ids before the block when
you need them to survive interleaved provisioning. The kernel may reuse a
successful prefix on this connection; callers must also work when it replays.
A reused prefix carries its elapsed time into the next request's deadline.
The cache holds no lane and disappears when the connection closes.

Rust and Python write handlers see the candidate left by earlier calls.
Proposals from a module's handlers use the same core-edit decoder as independent handler
calls (`core_adapter::sourced::decode_edits`) and their edits join the batch
stage (`core_adapter::batch::complete_batch_worker`). The lane stays held
across every call. Schema and structure checks apply in order; whole-graph
rules judge the final candidate once. A successful batch produces one revision,
one receipt, and one undo step. Several kernels can be used by a script, but
there is no transaction across graphs or kernels. The CLI's `batch FILE --fence
TOKEN` is the same operation without Python.

## Grow the script into a handler

Client reads (`Client.query`, `Client.get` in `cardo.live`) and handler reads
(`Graph.query`, `Graph.get` in `cardo.handlers`) return the same `Node` shape:
`id`, `type`, `revision`, `payload`, `domain`, `links`, plus payload item
access. `get(id)` returns `None` when absent. `query(type=None, where=None)`
returns nodes in id order and shares the handler's predicates, including
`eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, and `exists` on dotted fields.
Client query results are list-like and additionally expose `.rows` (the same
sequence) and `.fence`. Client reads inspect a fresh graph snapshot; handlers
read their given snapshot and record their read premise.

Start with a script:

```python
with cardo.mount('notes/items') as client:
    rows = client.query('notes.note', where={'archived': False})
    with client.batch(fence=rows.fence) as batch:
        for node in rows:
            batch.ops.node_patch(id=node.id, set={'archived': True})
    print({'archived': len(rows)})
```

Move the body into `operations/archive.py`. Replace the mount/read with the
injected `Graph`, and the batch with a proposal:

```python
from cardo import Graph, operation

@operation('notes.archive_all')
def archive_all(graph: Graph) -> dict:
    """Archive every unarchived note."""
    rows = graph.query('notes.note', where={'archived': False})
    return graph.propose([
        {'patch': {'id': node.id, 'set': {'archived': True}}} for node in rows
    ], value={'archived': len(rows)})
```

The module reload contract publishes this operation for subsequent scripts
and CLI commands. No operator-specific helper library is required.

## Bounds and evidence

`--timeout SECONDS` defaults to 120 seconds; `--max-output BYTES` defaults to
65536. Output past the cap is cut with a line naming its full output file.
The cap does not turn a successful script into a failure. Exit codes are 0
success, 1 uncaught wire refusal (with its fix), 3 time bound, and 4 another
uncaught exception (the traceback tail). Stderr display is bounded to its
last 20 lines and 8 KiB; the full stderr is saved.

Each invocation saves `script.py`, `stdout`, `stderr`, `result.json`, and the
existing wire transcript under `<root>/run/cardo/runs/run-*`. The runner keeps
the newest 50 completed runs and preserves concurrently active runs. Runs
use the operator's working directory and permissions; they are not sandboxed.
See `cardo.run` for the runner and `cardo.batch` for queue lifecycle.
