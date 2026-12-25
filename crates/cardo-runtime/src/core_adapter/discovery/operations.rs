//! Descriptions and schemas of the runtime's built-in operations.

use super::*;

/// One built-in operation: the runtime answers it whatever the domain.
pub(super) struct BuiltIn {
    pub(super) name: &'static str,
    pub(super) fences_on: OperationFences,
    pub(super) effect: OperationEffect,
    pub(super) description: &'static str,
    pub(super) input: Value,
    pub(super) output: Value,
}

fn fields(pairs: &[(&str, Value)]) -> Value {
    Value::Object(
        pairs
            .iter()
            .map(|(name, schema)| ((*name).to_string(), schema.clone()))
            .collect(),
    )
}

pub(super) fn object(pairs: &[(&str, Value)], required: &[&str]) -> Value {
    json!({"kind": "object", "fields": fields(pairs), "required": required})
}

/// `schema` with its one-sentence `description` (lattice §6.1: every input
/// field says what it means).
pub(super) fn described(mut schema: Value, what: &str) -> Value {
    schema["description"] = json!(what);
    schema
}

pub(super) fn built_ins() -> Vec<BuiltIn> {
    use OperationEffect::{Read, Write};
    use OperationFences::{Graph, None};
    let text = |what: &str| described(json!({"kind": "string", "nonblank": true}), what);
    let any = |what: &str| described(json!({"kind": "json"}), what);
    let flag = |what: &str| described(json!({"kind": "boolean"}), what);
    let count = |what: &str| described(json!({"kind": "integer", "minimum": 0.0}), what);
    let strings =
        |what: &str| described(json!({"kind": "array", "items": {"kind": "string"}}), what);
    // Output fields are not described; the rule reads inputs only.
    let out_text = || json!({"kind": "string", "nonblank": true});
    let out_any = || json!({"kind": "json"});
    let out_flag = || json!({"kind": "boolean"});
    let out_count = || json!({"kind": "integer", "minimum": 0.0});
    let out_strings = || json!({"kind": "array", "items": {"kind": "string"}});
    let generation = || object(&[("generation", out_count())], &["generation"]);
    let named = || object(&[("document_id", out_text())], &["document_id"]);
    // The graph a request names, said for what the operation does with it.
    let graph_arg = |what: &str| ("document_id", text(what));
    let open_graph = || graph_arg("the name of the open graph to act on");
    // A lifecycle guard: the state a close or replacement expects.
    let guard = |what: &str| {
        described(
            object(
                &[
                    (
                        "session",
                        text("the session the open graph must still be in"),
                    ),
                    (
                        "revision",
                        count("the revision the open graph must still be at"),
                    ),
                ],
                &["session", "revision"],
            ),
            what,
        )
    };
    let fence = || {
        object(
            &[
                ("document_id", out_text()),
                ("session", out_text()),
                ("revision", out_count()),
            ],
            &["document_id", "session", "revision"],
        )
    };
    let graph = || {
        object(
            &[
                ("document_id", out_text()),
                ("session", out_text()),
                ("revision", out_count()),
                ("registry_generation", out_count()),
                ("nodes", out_any()),
                ("persistence", out_any()),
                (
                    "history",
                    object(
                        &[("undo_depth", out_count()), ("redo_depth", out_count())],
                        &["undo_depth", "redo_depth"],
                    ),
                ),
            ],
            &["document_id", "session", "revision", "registry_generation"],
        )
    };
    let receipt = out_any;
    let declarations = || {
        object(
            &[
                (
                    "provider",
                    text("the provider's name, unique in the registry"),
                ),
                (
                    "version",
                    text("the provider's version, as discovery reports it"),
                ),
                (
                    "node_families",
                    any(
                        "its node families, each a name and the domain-attribute schema its \
                         node types share",
                    ),
                ),
                (
                    "node_types",
                    any(
                        "its node types, each with a payload schema, parents, root, natural \
                         key, observation, edits and the rest of a node type declaration",
                    ),
                ),
                (
                    "hierarchies",
                    any(
                        "its hierarchies, each a name, whether children are ordered, their sort \
                         key and what deleting a parent does",
                    ),
                ),
                (
                    "edit_kinds",
                    any("its edit kinds, each a name, an argument schema and a description"),
                ),
                (
                    "operations",
                    any(
                        "its operations, each a name, effect, fences graph or none, input and \
                         output schemas, every input field described",
                    ),
                ),
                (
                    "errors",
                    any("its error codes, each with a description of what it refuses"),
                ),
                (
                    "ports",
                    any("its named ports, each a name and the schema of the result it carries"),
                ),
                (
                    "families",
                    any(
                        "its own families keyed by family name, each a list of named schemas \
                         the kernel only keeps unique",
                    ),
                ),
                (
                    "guides",
                    any("its guides, each a name and prose an operator reads by name"),
                ),
            ],
            &["provider", "version"],
        )
    };
    let binding = |what: &str| {
        object(
            &[
                graph_arg("the open graph the feed writes to"),
                ("binding", text(what)),
            ],
            &["document_id", "binding"],
        )
    };
    // document.query's filter; query.subscribe takes it without paging.
    let query = |paging: &[(&str, Value)]| {
        let mut pairs = vec![
            graph_arg("the open graph to read"),
            (
                "type",
                text("only nodes of this node type; every type when omitted"),
            ),
            (
                "where",
                any(
                    "{path: value} pairs a row's values must all equal, each path dotted into \
                     the payload or domain.<attribute>; every node matches when omitted",
                ),
            ),
            (
                "fields",
                strings(
                    "dotted payload paths each row's payload is cut to; omitted or empty, \
                         the whole payload",
                ),
            ),
        ];
        pairs.extend(paging.iter().cloned());
        object(&pairs, &["document_id"])
    };
    let op = |name, fences_on, effect, description, input, output| BuiltIn {
        name,
        fences_on,
        effect,
        description,
        input,
        output,
    };
    vec![
        op(
            "document.open",
            Graph,
            Write,
            "open a document. durability is {mode: explicit_save, path?} | {mode: per_commit, \
             path} | {mode: none}; history is the undo policy; source loads a saved file; \
             initial is a native JSON document, mutually exclusive with source; replace \
             {session, revision} replaces the open document of this id at that state, and \
             discard: true lets it drop unsaved changes",
            object(
                &[
                    graph_arg(
                        "the name the graph opens under; a source or initial graph's own name \
                         must equal it",
                    ),
                    (
                        "history",
                        any("the undo policy: \"full\" (the default) keeps every step, \
                             {\"bounded\": n} at most n undo entries, \"none\" keeps nothing"),
                    ),
                    (
                        "source",
                        text(
                            "a saved graph file to load; with explicit_save and no path it \
                              becomes the save path; without it or initial the graph opens empty",
                        ),
                    ),
                    (
                        "initial",
                        any(
                            "a complete native JSON graph in the owner's format to open, \
                             instead of a source file",
                        ),
                    ),
                    (
                        "durability",
                        any(
                            "how commits persist: {mode: explicit_save, path?} writes only on \
                             graph.save, {mode: per_commit, path} writes every commit to path, \
                             {mode: none} never writes and needs rebuildable",
                        ),
                    ),
                    (
                        "rebuildable",
                        flag(
                            "true opens a graph rebuilt from its ingest feeds rather than \
                              saved, holding only observation types; durability none needs it",
                        ),
                    ),
                    (
                        "ingest_only",
                        flag(
                            "true lets only the graph's ingest runs commit to it and refuses \
                              every other write; needs rebuildable",
                        ),
                    ),
                    (
                        "replace",
                        guard(
                            "replace the graph already open under this name, only while it \
                               is at this session and revision; without it an open graph of \
                               this name refuses graph_open",
                        ),
                    ),
                    (
                        "discard",
                        flag(
                            "true lets the replacement drop the old graph's unsaved \
                              explicit-save changes; defaults to false and needs replace",
                        ),
                    ),
                ],
                &["document_id", "durability"],
            ),
            fence(),
        ),
        op(
            "document.close",
            Graph,
            Write,
            "close an open document. With expected {session, revision} the close is guarded \
             and refuses unsaved explicit-save changes unless discard is true",
            object(
                &[
                    graph_arg("the open graph to close"),
                    (
                        "expected",
                        guard(
                            "close only while the graph is at this session and revision, \
                               refusing unsaved explicit-save changes unless discard is true; \
                               without it the close is unconditional",
                        ),
                    ),
                    (
                        "discard",
                        flag(
                            "true lets a guarded close drop unsaved explicit-save changes; \
                              defaults to false",
                        ),
                    ),
                ],
                &["document_id"],
            ),
            named(),
        ),
        op(
            "document.save",
            Graph,
            Write,
            "save an explicit-save document to its path, or to path; copy: true writes a copy \
             to path and leaves the document's save state unchanged; an optional whole-graph fence \
             binds the save to the observed session and revision",
            object(
                &[
                    graph_arg("the open explicit-save graph to save"),
                    (
                        "path",
                        text(
                            "the file to write, which becomes the save path; the graph's \
                              current save path when omitted",
                        ),
                    ),
                    (
                        "copy",
                        flag(
                            "true writes a copy to path and leaves the save path and saved \
                              state unchanged; needs path; defaults to false",
                        ),
                    ),
                ],
                &["document_id"],
            ),
            object(
                &[("document_id", out_text()), ("path", out_text())],
                &["document_id", "path"],
            ),
        ),
        op(
            "document.inspect",
            Graph,
            Read,
            "read a document's session, revision and every node",
            object(&[graph_arg("the open graph to read")], &["document_id"]),
            graph(),
        ),
        op(
            "document.query",
            Graph,
            Read,
            "filtered read over one document. It answers rows, the whole-document fence they \
             were read at, the event cursor, and next when more rows match",
            query(&[
                (
                    "order",
                    any(
                        "[{field, dir}] sort keys, field id, revision or a dotted payload path \
                         and dir asc or desc; id ascending when omitted",
                    ),
                ),
                (
                    "limit",
                    described(
                        json!({"kind": "integer", "minimum": 1.0, "maximum": 5000.0}),
                        "the most rows one page answers; 200 when omitted",
                    ),
                ),
                (
                    "after",
                    text(
                        "the previous page's next, to read the page after it with the same \
                          type, where, fields, order and limit",
                    ),
                ),
            ]),
            object(
                &[
                    ("fence", out_any()),
                    ("cursor", out_count()),
                    ("rows", out_any()),
                    ("next", out_text()),
                ],
                &["fence", "cursor", "rows"],
            ),
        ),
        op(
            "query.subscribe",
            None,
            Read,
            "turn this connection into a query stream. It answers the matching rows, then a \
             diff per receipt that changes them",
            query(&[]),
            object(
                &[
                    ("fence", out_any()),
                    ("cursor", out_count()),
                    ("rows", out_any()),
                ],
                &["fence", "cursor", "rows"],
            ),
        ),
        op(
            "document.undo",
            Graph,
            Write,
            "undo the last commit under a whole-document fence",
            object(&[], &[]),
            receipt(),
        ),
        op(
            "document.redo",
            Graph,
            Write,
            "redo the last undone commit under a whole-document fence",
            object(&[], &[]),
            receipt(),
        ),
        op(
            "ids.provision",
            Graph,
            Write,
            "reserve count fresh node ids in a document",
            object(
                &[
                    (
                        "count",
                        described(
                            json!({"kind": "integer", "minimum": 0.0,
                                   "maximum": crate::core_adapter::MAX_PROVISION as f64}),
                            "how many fresh node ids to reserve; none is issued again in this \
                             session",
                        ),
                    ),
                    (
                        "prefix",
                        text("the text before each id's -<number>; n when omitted"),
                    ),
                ],
                &["count"],
            ),
            object(&[("ids", out_strings())], &["ids"]),
        ),
        op(
            "node.set",
            Graph,
            Write,
            "create a node of an edits: generic type, or replace its payload whole. domain, when \
             given, is replaced too; links is {hierarchy: {parent, order?}}, a root where \
             omitted on create",
            object(
                &[
                    graph_arg("the open graph to write"),
                    (
                        "id",
                        text("the node's id; an id not in the graph creates the node"),
                    ),
                    ("type", text("the node's type, one declared edits: generic")),
                    (
                        "payload",
                        any("the node's whole payload, replacing the current one"),
                    ),
                    (
                        "domain",
                        any(
                            "the node's whole domain-attribute layer; the current layer is \
                             kept when omitted, {} on create",
                        ),
                    ),
                    (
                        "links",
                        any(
                            "{hierarchy: {parent, order?}} parents to put the node under; an \
                             omitted hierarchy keeps its link, or leaves a new node a root",
                        ),
                    ),
                ],
                &["document_id", "id", "type", "payload"],
            ),
            receipt(),
        ),
        op(
            "node.patch",
            Graph,
            Write,
            "set and unset dotted payload paths of a node of an edits: generic type",
            object(
                &[
                    graph_arg("the open graph to write"),
                    ("id", text("the node to change")),
                    ("set", any("{dotted payload path: value} pairs to set")),
                    (
                        "unset",
                        strings(
                            "dotted payload paths to remove; at least one of set and \
                                 unset is given",
                        ),
                    ),
                ],
                &["document_id", "id"],
            ),
            receipt(),
        ),
        op(
            "node.link",
            Graph,
            Write,
            "put a node of an edits: generic type under a parent in a hierarchy",
            object(
                &[
                    graph_arg("the open graph to write"),
                    ("id", text("the node to put under parent")),
                    ("hierarchy", text("the hierarchy to link it in")),
                    ("parent", text("the id of the node to put it under")),
                    (
                        "order",
                        text(
                            "its sort key among the parent's children; required in an \
                              ordered hierarchy and refused in an unordered one",
                        ),
                    ),
                ],
                &["document_id", "id", "hierarchy", "parent"],
            ),
            receipt(),
        ),
        op(
            "node.unlink",
            Graph,
            Write,
            "make a node of an edits: generic type a root in a hierarchy",
            object(
                &[
                    graph_arg("the open graph to write"),
                    ("id", text("the node to make a root")),
                    ("hierarchy", text("the hierarchy it becomes a root in")),
                ],
                &["document_id", "id", "hierarchy"],
            ),
            receipt(),
        ),
        op(
            "node.remove",
            Graph,
            Write,
            "delete a node of an edits: generic type; children follow the hierarchy's on_delete",
            object(
                &[
                    graph_arg("the open graph to write"),
                    ("id", text("the node to delete")),
                ],
                &["document_id", "id"],
            ),
            receipt(),
        ),
        op(
            RESOURCE_ATTACH,
            Graph,
            Read,
            "the attach descriptor for a node of an attachable type: {transport, revision (the \
             node's updated_revision at issue), descriptor {socket, target, mode, argv?, \
             label?}, handshake? {begin, end, args?}}; mode asks for read-only (the default), \
             normal or take-control where the kernel honours it",
            object(
                &[
                    open_graph(),
                    ("id", text("the node of an attachable type to attach to")),
                    (
                        "mode",
                        text("read-only (the default), normal or take-control"),
                    ),
                ],
                &["document_id", "id"],
            ),
            object(
                &[
                    ("transport", out_text()),
                    ("revision", out_count()),
                    ("descriptor", out_any()),
                    ("handshake", out_any()),
                ],
                &["transport", "revision", "descriptor"],
            ),
        ),
        op(
            "ingest.attach",
            Graph,
            Write,
            "bind an ingest operation to a document",
            object(
                &[
                    graph_arg("the open graph the feed writes to"),
                    (
                        "binding",
                        text(
                            "the feed's name, unique per graph; attaching a name already \
                              attached replaces that feed",
                        ),
                    ),
                    ("operation", text("the ingest operation the feed runs")),
                    (
                        "config",
                        any(
                            "the stream's configuration, checked against the operation's \
                             input schema; a changed operation or config resets the feed",
                        ),
                    ),
                    (
                        "interval_ms",
                        count(
                            "the safety poll interval in milliseconds, measured from the \
                               feed's last settled run; at least 1000, 60000 when omitted",
                        ),
                    ),
                    (
                        "source",
                        flag(
                            "true also starts the operation's declared source process; \
                              false when omitted",
                        ),
                    ),
                    (
                        "resync_every_ms",
                        count(
                            "run a resync pass every this many milliseconds, at least 1000; \
                               off when omitted",
                        ),
                    ),
                ],
                &["document_id", "binding", "operation", "config"],
            ),
            out_any(),
        ),
        op(
            "ingest.detach",
            Graph,
            Write,
            "remove an ingest binding",
            binding("the attached feed to stop; its cursor node stays in the graph"),
            out_any(),
        ),
        op(
            "ingest.wake",
            Graph,
            Write,
            "run an ingest binding now",
            binding("the attached feed to run now"),
            out_any(),
        ),
        op(
            "ingest.status",
            None,
            Read,
            "every ingest binding's state, or one document's",
            object(
                &[graph_arg(
                    "only the feeds of this graph; every feed when omitted",
                )],
                &[],
            ),
            object(&[("bindings", out_any())], &["bindings"]),
        ),
        op(
            "registry.discover",
            None,
            Read,
            "every declaration this kernel answers, its built-ins and its event ring bound",
            object(&[], &[]),
            out_any(),
        ),
        op(
            "registry.enable",
            None,
            Write,
            "activate a provider from its declarations",
            declarations(),
            generation(),
        ),
        op(
            "registry.reload",
            None,
            Write,
            "replace an active provider's declarations",
            declarations(),
            generation(),
        ),
        op(
            "registry.disable",
            None,
            Write,
            "remove an active provider",
            object(
                &[("provider", text("the active provider to remove"))],
                &["provider"],
            ),
            generation(),
        ),
        op(
            "resync",
            None,
            Read,
            "every open document and the event cursor they were read at",
            object(
                &[(
                    "nodes",
                    flag(
                        "false leaves out each document's nodes: the answer is then small \
                         however large the documents are. True by default",
                    ),
                )],
                &[],
            ),
            object(
                &[
                    ("cursor", out_count()),
                    ("host_incarnation", out_count()),
                    ("documents", out_any()),
                ],
                &["cursor", "host_incarnation", "documents"],
            ),
        ),
        op(
            "perf.snapshot",
            None,
            Read,
            "this process's profile. CPU, peak RSS, per-thread CPU and every span, cumulative \
             since the process started; diff two snapshots for a window",
            object(&[], &[]),
            object(
                &[
                    ("taken_at_ms", out_count()),
                    ("uptime_ms", out_count()),
                    ("process", out_any()),
                    ("spans", out_any()),
                    ("ticks", out_any()),
                ],
                &["taken_at_ms", "uptime_ms", "process", "spans", "ticks"],
            ),
        ),
        op(
            "events.subscribe",
            None,
            Read,
            "turn this connection into an event stream of the kernel or of one ledger source, \
             optionally filtered and resumed",
            object(
                &[
                    (
                        "source",
                        text(
                            "the stream to follow: kernel (the default), the owner's own \
                              events, or a ledger source discovery lists",
                        ),
                    ),
                    (
                        "documents",
                        strings(
                            "only events naming one of these graphs, on the kernel \
                                 source; every graph when omitted",
                        ),
                    ),
                    (
                        "kinds",
                        strings(
                            "only events of these kinds, on the kernel source; every kind \
                                 when omitted",
                        ),
                    ),
                    (
                        "filter",
                        any(
                            "a ledger source's row filter, checked against that source's \
                             filter schema; refused on kernel",
                        ),
                    ),
                    (
                        "after",
                        count(
                            "the cursor to resume after, replaying what is retained past \
                               it first; live events only when omitted",
                        ),
                    ),
                    (
                        "incarnation",
                        any(
                            "the incarnation the cursor belongs to: the host's integer, or the \
                             ledger source's string",
                        ),
                    ),
                ],
                &[],
            ),
            object(
                &[
                    ("cursor", out_count()),
                    ("host_incarnation", out_count()),
                    ("replayed", out_count()),
                    ("source", out_text()),
                    ("incarnation", out_text()),
                    ("floor", out_count()),
                ],
                &["cursor", "host_incarnation"],
            ),
        ),
        op(
            crate::core_adapter::subscriptions::STATUS,
            None,
            Read,
            "every cursored subscription, running or dormant, or one consumer's: its cursor, \
             head, floor, behind, state, last error, retries, resets and uncertain counts; and \
             each watched source's retention fence and the consumer that holds it",
            object(
                &[(
                    "consumer",
                    text("only this consumer's subscription; every one when omitted"),
                )],
                &[],
            ),
            object(
                &[("subscriptions", out_any()), ("fences", out_any())],
                &["subscriptions", "fences"],
            ),
        ),
        op(
            "session.shutdown",
            None,
            Read,
            "detach this connection",
            object(&[], &[]),
            object(&[("detached", out_flag())], &["detached"]),
        ),
    ]
}
