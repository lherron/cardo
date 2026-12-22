# Code mode

`cardo run task.py` runs a Python script against live kernels. The script makes as many calls as it needs in one step, and only what it prints comes back. It runs in your shell, as a client: it reaches the same declared operations as the `cardo` command, under the same fences and refusals, and it sends no code to a kernel. No kernel needs a helper library of its own for this. The design is [`cardo-lattice-v1.md`](cardo-lattice-v1.md) §5.6 and §5.7.

For one call from the shell, use `cardo <mount> op NAME 'ARGS-JSON'` instead.

The examples below run against the kernel that `cardo new` writes. It has one type, `notes.item`, and one operation, `notes.finish`:

```sh
cardo new notes
cardo serve notes     # stays in the foreground
```

## A first script

```python
import cardo

print([entry['name'] for entry in cardo.mounts()])
with cardo.mount('notes') as client:
    print(client.card())
    print(client.describe('notes.finish'))
    help(client.ops.notes_finish)
    rows = client.query('notes.item', where={'done': False})
    print([(node.id, node['title']) for node in rows])
```

Run it with `cardo run task.py`. Omit the file, or give `-`, to read the script from stdin. Words after `--` are the script's own arguments, in `sys.argv[1:]`.

- **Addresses.** `cardo.mount` takes `name[:instance][@owner][/graph]`. With one open graph, reads and batches find it themselves. Otherwise name it in the address or pass `graph=...`.
- **Operations.** `client.ops` has one method per discovered operation, with `_` for `.`. It takes the operation's arguments as keywords. For a graph operation, `fence=rows.fence` is short for `target={'fence': rows.fence}`.
- **Low-level calls.** `client.call(name, arguments)` returns the result. `client.reply(name, arguments)` returns the whole reply, with the receipt and generation.
- **Search.** `cardo.search('finish items')` searches the same live index as `cardo help search` and returns the same `query`, `matches` and `errors`.
- **Roots.** `mount`, `mounts` and `search` take `root=...` to use another registry. A script inherits the root given to `cardo --root DIR run`.

## Use your own Python interpreter

`cardo run` uses the interpreter pinned when cardo was installed, and needs Unix. To use the client from another interpreter, put the installed package on its path. `cardo --python-path` reports where it is:

```sh
PYTHONPATH="$(cardo --python-path | jq -r .path)" python3 task.py
```

When the kernel uses a private root, open it with `cardo.mount(name, root=R)`.

## One graph, one commit

Without a batch, each operation is its own commit. A batch makes several calls on one graph into one:

```python
import cardo

with cardo.mount('notes') as client:
    rows = client.query('notes.item')
    ids = client.ids(2)
    with client.batch(fence=rows.fence) as batch:
        batch.ops.node_set(id=ids[0], type='notes.item', payload={'title': 'Queue', 'done': False})
        batch.ops.node_set(id=ids[1], type='notes.item', payload={'title': 'Worker', 'done': False})
        finished = batch.ops.notes_finish(id=ids[0])
    print(finished.value)
    print(batch.reply['receipt'])
```

- A call inside the block sends nothing and returns a placeholder. Leaving the block sends one `graph.batch`, and then each placeholder has its `.value`.
- The batch carries the graph and the fence. Its calls carry neither.
- Each handler, Rust or Python, sees the candidate as the calls before it left it. Schema and structure checks apply in order. The whole-graph rules judge the final candidate once.
- A successful batch makes one revision, one receipt and one undo step.
- An exception inside the block sends nothing. A refused call commits nothing, and `error.details.call` has its zero-based `index`.
- A batch has at least one call, and a batch object is used once. `batch.call('qualified.name', arguments)` also queues a call.
- `client.ids(n)` reserves ids before the batch, so a refused or abandoned batch can leave gaps in the ids.
- The write lane is held across all the calls. Several kernels can be used by one script, but no transaction spans two graphs or two kernels.

### See each result before you commit

With `live=True`, each call dry-runs the list so far and returns its value at once:

```python
import cardo

with cardo.mount('notes') as client:
    [id] = client.ids(1)
    with client.batch(fence=client.query().fence, live=True) as batch:
        batch.ops.node_set(id=id, type='notes.item', payload={'title': 'Draft', 'done': False})
        answer = batch.ops.notes_finish(id=id)
        print(answer, batch.changed)
```

- `batch.changed` holds the whole candidate nodes under `created` and `changed`, and ids under `deleted`.
- A clean exit commits the calls once. An exception commits nothing.
- A dry run has the same fence, limits and final rules as a commit, and releases the write lane after each request. No transaction stays open between requests, so another client's commit makes the fence stale.
- Handlers must be functions of the candidate and their arguments, because the calls can run again. Reserve ids before the block when they must stay the same: another client can reserve ids in between.
- The kernel may keep the last dry run on a connection and run only the calls added since. The time those calls took still counts toward the next request's deadline. The kept result holds no lane and goes when the connection closes. Callers must also work when everything is replayed.

`cardo <mount> batch FILE --fence TOKEN [--dry-run]` sends the same operation without Python. `FILE` holds one `{"op": ..., "args": {...}}` object per line.

## Grow the script into a handler

A script and a handler read graphs the same way. `client.query` and `client.get` (`cardo.live`) return the same `Node` as `graph.query` and `graph.get` in a handler (`cardo.handlers`).

- A `Node` has `id`, `type`, `revision`, `payload`, `domain` and `links`. `node['title']` reads a payload field.
- `get(id)` returns `None` when there is no such node.
- `query(type=None, where=None)` returns nodes in id order. `where` compares dotted fields for equality, or with `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in` and `exists`.
- A client's query result is a list that also has `.fence`, and `.rows`, which is the same list.
- A client reads a fresh snapshot on each call. A handler reads the snapshot it was given, and cardo records what it read.

Start with a script:

```python
import cardo

with cardo.mount('notes') as client:
    rows = client.query('notes.item', where={'done': False})
    if rows:                      # an empty batch is refused
        with client.batch(fence=rows.fence) as batch:
            for node in rows:
                batch.ops.node_patch(id=node.id, set={'done': True})
    print({'finished': len(rows)})
```

Then move the body into `notes/operations/finish_all.py`. The injected `Graph` replaces the mount, and a proposal replaces the batch:

```python
from cardo import Graph, operation

@operation('notes.finish_all')
def finish_all(graph: Graph) -> dict:
    """Finish every open item."""
    rows = graph.query('notes.item', where={'done': False})
    return graph.propose([
        {'patch': {'id': node.id, 'set': {'done': True}}} for node in rows
    ], value={'finished': len(rows)})
```

The running kernel reloads the module, and later scripts and commands can call the new operation.

## Bounds and evidence

| Option | Default | Past it |
|---|---|---|
| `--timeout SECONDS` | 120 | The script is killed, exit 3. |
| `--max-output BYTES` | 65536 | Standard output is cut, with a line naming the full output file. The exit code doesn't change. |

Standard error shows its last 20 lines, at most 8 KiB. The full text is saved.

| Exit | Meaning |
|---|---|
| 0 | success |
| 1 | an uncaught refusal, printed with its fix, or a run that could not start |
| 2 | a bad option |
| 3 | the time bound |
| 4 | any other uncaught exception, `sys.exit` with a nonzero value, or a script killed by a signal |

Each run has a directory, `<root>/run/cardo/runs/run-*`, with `script.py`, `stdout`, `stderr`, `result.json` and the wire transcript in `wire/`. The newest 50 completed runs are kept, and a run still going is never deleted. A script runs in your working directory with your permissions. It is not sandboxed. The code is `cardo.run` (the runner) and `cardo.batch` (the queue).
