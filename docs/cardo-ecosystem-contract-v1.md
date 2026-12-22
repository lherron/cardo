# Cardo ecosystem contract

This contract says how kernels, UI hosts and clients work together over [Cardo protocol 3](cardo-wire-v3.md). A UI host is a program that mounts kernels and draws their graphs for a person. [The lattice design](cardo-lattice-v1.md) defines the vocabulary, addressing, discovery and composition.

## 1. Kernels and mounts

- A kernel serves graphs over a Unix socket. One with no graphs yet is a valid mount, and clients open graphs with `graph.open` where the kernel permits it.
- A mount names a kernel's socket. A host gives each of its mounts an attach generation, which is local to that host.
- A graph address pairs a mount and a graph: `<mount>/<graph>` in the `cardo` command line. A mount may have several owners, and `<mount>@<owner>/<graph>` names one. A host may write the same address differently. Send the owner on each request whenever the kernel has no default owner or the client addresses another one.
- A kernel's registry record gives its mount, socket and protocol. A host can find mounts from that registry as well as from its own configuration.
- Two mount names can refer to the same binary or the same socket. The host's mount table keeps names unique. The kernel owns graph identity, admission and revisions.
- Hosts and kernels have independent lifecycles. A host supervises a kernel it starts, and reconnects to a resident kernel it attaches to.
- On attach, `resync` gives the owner's graph snapshots, cursor and `host_incarnation`. The client then follows the event ring with `events.subscribe {after, incarnation}`.
- A resume from outside the retained ring, or from another incarnation, refuses `lag`. To recover, subscribe without `after`, resync, then discard stream events at or before the resync cursor. The ring's bounds, and ledger sources that replay past it, are in [wire §§11–13](cardo-wire-v3.md#11-events-replay-and-resync-class-replay).

## 2. Operations and addresses

Discovery describes an operation's input, output, effect and fence scope. The operation's name identifies its declaration, and the address says where it runs. The client routes the request to the mount, and the kernel checks the fence.

| Use | Destination | Example |
|---|---|---|
| Domain operation | A mounted kernel, and its graph when the operation needs one | `nonvisual.apply_batch` on a graph of the proof kernel |
| View operation | The host's UI graph on `cardo-ui` | `ui.apply_batch` on `ui` |
| Host operation | The host's own control interface, unfenced | Reload a plugin, or take a screenshot |

**Fences.** A graph write takes the fence of the read that informed it.

- A `whole_graph` fence carries `graph`, `session` and `revision`. A `node_scoped` fence carries the read's graph and session with predicates from the rows it used.
- Send the fence as the request's top-level `target.fence` (protocol 3.2 and later).
- A host that relays a call passes on the fence the caller observed. It never substitutes a newer one.
- The kernel refuses stale revisions, reads and sessions.
- A call to a mount that is down is refused, not queued.

**Addresses.** A field declared `{"kind": "address", "type": NAME}` holds `{mount, owner?, graph, id}`, a reference to a node in any kernel.

- `type`, the target's node type, is optional.
- The schema checks the shape of the address, not that the target exists. Discovery lists the declared fields.
- The host decides how to show whether a target is live.
- `cardo <mount>/<graph> resolve ID FIELD` follows one populated address.
- `cardo <mount> check-addresses [TYPE]` checks them all, and tells a missing target from a mount it cannot reach.
- `cardo map` reports the declared address fields and the feeds between kernels.
- Reference integrity and cascades stay within one graph.

## 3. Presentation

- A kernel declares its types and optional display hints: `title_field`, `summary_fields`, `icon` and `sort`. The host chooses the layout and the renderer.
- With no hints, a generic renderer shows each node's id and a one-line JSON summary, ordered by id.
- A kernel can ship a plugin for a host that gives it a custom view. A plugin reads and subscribes through the same declared operations as any other client.
- The UI graph holds the view tree and the persistent mount entries. Focus, geometry, and the plugin and command inventory are the host's own state.
- The `ui` provider owns the pane law and enforces it on every edit of the UI graph ([wire §31](cardo-wire-v3.md#31-the-ui-domain-and-cardo-ui)).
- The UI graph's payloads keep their field names under protocol 3, including `document_id` in a leaf's binding and `documents` in a mount node.
- An attachable type declares a resource. `resource.attach` returns an unfenced descriptor of the current resource, or a structured refusal ([wire §29](cardo-wire-v3.md#29-resources-class-resources)). The host handles the descriptor's transport and the attachment's lifecycle.

## 4. Loggia

Loggia is the generic macOS UI host this contract was written for. This is what it does, as an example for another host:

- It starts or attaches to `cardo-ui`, and supervises it when it starts it. The UI graph restores the view tree and the mount entries together.
- It mounts application kernels.
- Its own commands go through its own control interface, which is JSON-RPC and not a Cardo mount. It lists them itself. They cover plugin reload, screenshots of a pane or the window, and graph reads, operations and subscriptions on its mounts. A mounted kernel's operations are found through that kernel's discovery.
- It reloads plugins, islands (embedded views) and native code while it runs. An agent reads the discovered schema, edits one of these, reloads it and checks the result in the live window.
- It owns its presentation, its reload implementation, the help for its own operations, and the checks on its installed build: rendered pixels, reload receipts and visible contributions.

## 5. Conformance

- [The wire spec](cardo-wire-v3.md) owns the transport and the conformance classes. The effect wire has [its own contract](cardo-agent-v1.md).
- Cardo keeps the reference profiles, for `cardo-proof` and `cardo-ui`. A product keeps its own profile and fixtures, and runs the suite at the Cardo revision it is pinned to. The suite can import a profile file, or the product's own runner can call it.
- `conformance/embed_suite.py` grades a kernel's registry record, standard operations, declared surface, log and, where they apply, reloads.
- `python3 conformance/wire_suite.py --target live --socket PATH --workdir DIR` (`just conformance-live PATH`) grades a running kernel without writing to it. `--socket` is required and has no default. It runs only the checks that hold for any kernel (`conformance/live.py`) and writes `live.json` under `DIR`, which the `just` recipe deletes when it ends. Checks that hold for one product's kernel belong in that product's repository.
- A live run reads discovery and `kernel.status` and sends one unknown operation. Activation, mutation, ring overflow, restart, terminal allocation and feed replay are graded on the served reference fixtures.
