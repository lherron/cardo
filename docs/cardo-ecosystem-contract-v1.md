# Cardo ecosystem contract

This contract defines how kernels, hosts and clients work together over
[Cardo protocol 3](cardo-wire-v3.md). The lattice design defines addressing,
discovery and composition. Its Loggia amendment puts the host's own commands on Loggia's
own Cardo mount as unfenced operations. The original approval and amendments
are recorded in [the ecosystem contract record](../architecture/contracts/cardo-ecosystem-v1.yaml)
and [the lattice design](cardo-lattice-v1.md).

## 1. Kernels and mounts

A kernel serves one or more graphs over a Unix socket. A host mounts kernels
and renders their graphs. Each mount names a kernel socket and has a
host-local attach generation. A mount may contain several owners. A graph
address pairs the mount and graph and can name an owner as
`<mount>@<owner>:<graph>`. Send the optional owner on each request. The
owner is part of the address whenever the kernel has no default or the
client is addressing a different owner.

A kernel's registry record advertises its mount, socket and protocol.
Loggia can discover mounts from that registry as well as from its
configuration. Two mount names can refer to the same binary or socket.
The mount table owns name uniqueness and the kernel owns graph identity,
admission and revisions.

Hosts and kernels have independent lifecycles. A host supervises a kernel
it starts and reconnects to a resident it attaches to. On attach, `resync`
supplies the owner's graph snapshots, cursor and `host_incarnation`. A
client resumes the ring with `events.subscribe {after, incarnation}`.
An empty kernel is a valid mount. Clients can open graphs with
`graph.open` where the kernel permits it. Each open graph lane and the
kernel lane retain up to the configured limits, which default to 4096
events and 32 MiB per lane. A resume outside the retained ring or in a
different incarnation refuses `lag`. To recover, subscribe without
`after`, resync, then discard stream events at or before the snapshot
cursor. A durable ledger source replays from its own cursor within its
retained history. See [Wire v3 §§11–13](cardo-wire-v3.md#11-events-replay-and-resync-class-replay).

## 2. Operations and addresses

Discovery describes an operation's input, output, effect and fence scope.
The mount routes the request and the kernel validates the fence. The
operation name identifies a declaration. The address identifies where the
operation runs.

| Use | Destination | Example |
|---|---|---|
| Domain operation | A mounted kernel and its graph when the operation needs one | `nonvisual.apply_batch` on the proof graph |
| View operation | The host's UI graph on `cardo-ui` | `ui.apply_batch` on `ui` |
| Host operation | Loggia's own mount, unfenced | Plugin reload, screenshot or evaluation |

A graph write takes the fence from the read that informed it. A
`whole_graph` fence carries `graph`, `session` and `revision`. A
`node_scoped` fence combines the read's graph and session with predicates
from the rows it used. Pass the fence under `target.fence` at the request
top level on 3.2 and later. The bridge preserves the observed fence through
dispatch. The kernel refuses stale revisions, reads and sessions. A down
mount refuses the call without queuing it.

A field declared with `{"kind":"address","type":NAME}` carries
`{mount, owner?, graph, id}`. The target type is optional. The schema
checks the address shape and discovery lists the declared fields. The
host owns the displayed liveness of a binding.
`cardo <mount>/<graph> resolve ID FIELD` follows one populated address.
`cardo <mount> check-addresses [TYPE]` distinguishes a missing
destination from an unreachable mount. `cardo map` reports declared
fields and application feed edges. Reference integrity and cascades
are local to a graph.

## 3. Presentation

A kernel declares types and optional hints such as `title_field`,
`summary_fields`, `icon` and `sort`. The host chooses the layout and
renderer. With no hints, generic renderers show the id and a one-line JSON
summary, ordered by id. A kernel can ship a Loggia plugin for a custom
view. Plugins can query and subscribe to graph data using the same
declared operations as an agent or CLI client.

The UI graph holds the tree and the persistent mount entries. Loggia
keeps focus, geometry and plugin and command inventory as host state.
The `ui` provider owns the pane law, enforced on edits to the UI graph.
The on-disk UI payload keeps its existing field names, including
`document_id` in a leaf binding and `documents` in a mount node.

An attachable type declares a resource. `resource.attach` returns an
unfenced descriptor for the current resource, or a structured refusal.
The host handles the descriptor's transport and attachment lifecycle.

## 4. Loggia

Loggia is the generic macOS host. It runs or attaches to `cardo-ui` and
mounts application kernels. The agent's edit loop is to read the
discovered schema, edit a plugin, island or native-hot surface, reload it
and verify the result in the live window. Loggia owns the UI presentation,
the native-hot implementation, the help for its host operations and its
installed guards. Kernel discovery and the Cardo mount carry the operation
contracts and keep them visible to clients. Loggia reloads plugins,
islands and native-hot code in its running process. Its agent-facing
doors include graph reads, operations and subscriptions, plugin reload,
native build and watch, and pane and window screenshots. The installed
guards cover rendered pixels, reload receipts and visible contributions.
A host that starts `cardo-ui` supervises it, and the UI graph restores
the tree and mount entries together.

## 5. Conformance

[Wire v3](cardo-wire-v3.md) owns the transport and assertion classes.
Cardo keeps the reference wire profiles for `cardo-proof` and
`cardo-ui`. Products own their own conformance profiles and fixtures
and use the suite at their pinned Cardo revision. The suite can import a
profile file or be called by the product's own runner. `embed_suite`
grades the kernel's registry record, standard operations, declared surface, log and
applicable reload checks. The effect wire has its own
[contract](cardo-agent-v1.md).

`python3 conformance/wire_suite.py --target praesidium --workdir DIR`
grades the installed Praesidium kernel read-only. The probe checks
wire protocol discovery, the ingest-only refusal, settled catch-up, graph
queries, a naturally occurring seat diff and attachment descriptors.
Its deliberately malformed `node.set` has no edit fields. It reads
descriptors without opening attachments and checks both forms of fenced
attach refusal. It writes `praesidium-live.json`.

Controlled activation, mutation, ring overflow, restart, terminal
allocation and feed replay are graded by the served reference fixtures.
The live projection probe observes settled state and naturally occurring
updates. It does not manufacture these transitions on an installed kernel.
