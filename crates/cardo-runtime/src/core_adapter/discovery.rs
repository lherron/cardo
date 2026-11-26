//! `registry.discover` (`docs/cardo-wire-v3.md` §4): one object projecting the whole
//! registry snapshot, the runtime's built-in operations and the ring bound.

use cardo_core::{
    EditKindDeclaration, ErrorDeclaration, OperationDeclaration, OperationEffect, OperationFences,
    ProviderDeclarations, RegistrySnapshot, Schema,
};
use serde::Serialize;
use serde_json::{Value, json};

/// The wire shape marker this projection answers.
pub const WIRE: u64 = 2;

/// The base provider's error vocabulary: what the runtime and the wire refuse
/// with, whatever the domain.
pub(crate) const ERRORS: &[(&str, &str)] = &[
    (
        "calls_outstanding",
        "answer outstanding calls before selecting an owner",
    ),
    (
        "malformed_request",
        "the line is not a request object with id, op and args",
    ),
    (
        "invalid_input",
        "the arguments do not match the operation's input",
    ),
    (
        "invalid_argument",
        "an argument is out of range or not allowed here",
    ),
    (
        "invalid_target",
        "the operation takes no fence, or the fence names the wrong form",
    ),
    ("target_required", "a write presents no fence"),
    (
        "input_schema",
        "the arguments fail the operation's declared input schema",
    ),
    (
        "output_schema",
        "the provider's answer fails the operation's declared output schema",
    ),
    (
        "unknown_declaration",
        "the operation, type, edit kind or other declaration is not registered",
    ),
    (
        "activation_refused",
        "a provider's declarations do not compose; details name each violation",
    ),
    ("document_unknown", "no open document has this id"),
    ("document_open", "a document with this id is already open"),
    (
        "stale_revision",
        "the fence's revision is not the document's",
    ),
    (
        "stale_session",
        "the fence's session is not the document's current session",
    ),
    (
        "stale_read",
        "a node read predicate in the fence no longer holds",
    ),
    ("history_unavailable", "there is nothing to undo or redo"),
    (
        "edit_rejected",
        "an edit is malformed or names nothing it can apply to",
    ),
    (
        "edit_refused",
        "the node's type is domain_only; details name the type. Use its domain's edit kinds",
    ),
    (
        "node_missing",
        "the edit names a node the document does not hold",
    ),
    ("node_type_mismatch", "the node exists with another type"),
    (
        "not_attachable",
        "resource.attach names a node whose type declares no attachable",
    ),
    (
        "resource_unavailable",
        "the node is attachable but cannot be attached now; details.reason is ended, remote \
         or no_tty",
    ),
    ("save_mode", "the document is not explicit-save"),
    (
        "unsaved_changes",
        "a guarded close or replacement names an explicit-save document with unsaved changes; \
         save it, or send discard: true",
    ),
    (
        "source_unavailable",
        "the ledger source cannot answer now; subscribe again",
    ),
    (
        "source_unknown",
        "events.subscribe names a source discovery does not list",
    ),
    (
        "save_path_required",
        "save names no path and the document has none",
    ),
    (
        "lag",
        "the subscriber fell behind; resume from its last cursor",
    ),
    (
        "credential_unknown",
        "the credential matches no running module process at this kernel",
    ),
    (
        "symlink_refused",
        "a modules-directory module contains a symlink",
    ),
    (
        "program_unavailable",
        "the module program is unavailable; inspect details.effect",
    ),
    ("cancelled", "the command was cancelled before it ran"),
    (
        "call_cancelled",
        "the long call was cancelled; inspect its effect before retrying",
    ),
    (
        "call_timeout",
        "the long call exceeded its declared timeout; inspect its effect before retrying",
    ),
    (
        "call_unknown",
        "no running long call has this id; inspect call.list",
    ),
    (
        "long_calls_full",
        "all of the module's long-call slots are occupied; wait for a call to settle",
    ),
    (
        "directory_unloading",
        "the call's module is stopping; wait for it to load before calling again",
    ),
    (
        "operation_unimplemented",
        "an interface file defines an operation that nothing in its module implements",
    ),
    (
        "command_template_invalid",
        "a command binding's argv, flags, options, exit lists or timeout are not valid for its operation",
    ),
    (
        "command_var_unknown",
        "a command binding names a kernel variable this kernel does not supply",
    ),
    (
        "command_executable_relative",
        "a command binding's executable is not an absolute path after substitution",
    ),
    (
        "command_graph_operation",
        "a command binding implements an operation that takes a graph; a command takes fences: none",
    ),
    (
        "definition_mismatch",
        "a Python handler declares a field that differs from its interface definition",
    ),
    (
        "command_output_invalid",
        "the command's stdout was not the JSON its exit code requires; inspect its effect before retrying",
    ),
    (
        "command_failed",
        "the command exited outside its ok and refuse lists, or died by a signal; inspect its effect before retrying",
    ),
    (
        "unknown_target",
        "an upsert's {type, key} target names no live node at that point in the batch",
    ),
    (
        "idempotency_in_flight",
        "a live command holds this idempotency key; resend after it settles",
    ),
    (
        "idempotency_uncertain",
        "this idempotency key's call has an unknown outcome and never performs again",
    ),
    (
        "owner_unavailable",
        "the kernel's owner is not accepting work",
    ),
    (
        "binding_unknown",
        "the ingest binding is not attached; inspect ingest.status and attach it first",
    ),
    (
        "codec_invalid",
        "the saved document cannot be decoded; supply a valid document in the declared format",
    ),
    (
        "command_capacity",
        "the owner has no command capacity available; wait for accepted work to settle before retrying",
    ),
    (
        "connection_subscribed",
        "this connection already streams a subscription; use another connection for commands",
    ),
    (
        "cross_document_batch",
        "the batch addresses more than one document; split it into one batch per document",
    ),
    (
        "delete_has_child",
        "the node still has a child in a non-cascading hierarchy; remove or relink the child first",
    ),
    (
        "delete_refused",
        "a live reference forbids deleting its target; remove the reference first",
    ),
    (
        "document_id_mismatch",
        "the command document differs from the addressed document; use one document id throughout",
    ),
    (
        "document_id_required",
        "the operation needs a document id; name the document it addresses",
    ),
    (
        "document_mismatch",
        "the fence names another document; read the intended document and use its fence",
    ),
    (
        "document_not_open",
        "the operation names a document that is not open; open it before calling",
    ),
    (
        "duplicate_id",
        "the candidate contains a repeated node id; assign unique ids",
    ),
    (
        "duplicate_operation",
        "an operation binding collides with another binding; correct the host composition",
    ),
    (
        "extension_check_missing",
        "the provider's candidate check is no longer pending; prepare the operation again",
    ),
    (
        "extension_checks_pending",
        "the candidate still has pending provider checks; complete them before committing",
    ),
    (
        "extension_validation_refused",
        "a provider refused a candidate check; correct the edits using its validation result",
    ),
    (
        "fence_required",
        "wire writes cannot use target current; present a fence obtained from a fresh read",
    ),
    (
        "format_required",
        "opening or saving this document requires a format declaration; supply it",
    ),
    (
        "format_unsupported",
        "the saved format name or version differs from the requested format; use a compatible reader",
    ),
    (
        "hierarchy_cycle",
        "the hierarchy would contain a cycle; choose a parent outside the node's subtree",
    ),
    (
        "hierarchy_missing",
        "a node's declared hierarchy is absent; link it in each required hierarchy",
    ),
    (
        "hierarchy_unknown",
        "the hierarchy is not registered; use a hierarchy from discovery",
    ),
    (
        "id_reissued",
        "a previously issued node id is being reused; provision a fresh id",
    ),
    (
        "identity_mismatch",
        "the edited node's identity differs from its map key; preserve the node id",
    ),
    (
        "layer_not_object",
        "the edited payload or domain layer is not an object; supply an object before editing its fields",
    ),
    (
        "load_read_failed",
        "the document file could not be read; check its path and read access",
    ),
    (
        "natural_key_conflict",
        "more than one live node has this natural key; use a unique key",
    ),
    (
        "natural_key_mismatch",
        "the payload key fields differ from the addressed natural key; keep them consistent",
    ),
    (
        "natural_key_missing",
        "a natural-key field is absent; supply every declared key field",
    ),
    (
        "natural_key_undeclared",
        "the type has no natural key declaration; address it by id instead",
    ),
    (
        "node_unavailable",
        "the node's type or schema version is unavailable; restore its provider before editing",
    ),
    (
        "not_rebuildable",
        "the document or its types do not meet rebuildable durability requirements; use observation types and the required durability",
    ),
    (
        "order_bounds",
        "the requested order bounds leave no valid position; read the current sibling order again",
    ),
    (
        "order_key",
        "an order key is not valid base-62; supply a valid order key",
    ),
    (
        "order_missing",
        "an authored-order hierarchy requires an order key; supply one on the link",
    ),
    (
        "order_on_unordered",
        "an order key was supplied for an unordered hierarchy; omit the key",
    ),
    (
        "owner_lost",
        "the runtime owner input disconnected while work was accepted; reconnect and reconcile the outcome before retrying",
    ),
    (
        "owner_required",
        "this connection has no selected owner; call owner.select using owner.list",
    ),
    (
        "owner_retired",
        "the selected owner was retired; select an available owner on another connection",
    ),
    (
        "parent_missing",
        "the hierarchy parent does not exist; create it or choose a live parent",
    ),
    (
        "parent_not_allowed",
        "the node type does not allow a parent in this hierarchy; use its declared parent relationships",
    ),
    (
        "parent_type",
        "the parent's type is not allowed by the hierarchy declaration; choose a compatible parent",
    ),
    (
        "port_missing",
        "the reference names a port its target does not declare; use a declared port",
    ),
    (
        "projection_read_only",
        "the document accepts writes only from ingest; change its source instead of authoring it directly",
    ),
    (
        "provider_mismatch",
        "the operation is bound to a different provider; correct the host binding",
    ),
    (
        "reference_missing",
        "a referenced node is absent; create the target or remove the reference",
    ),
    (
        "reference_target",
        "a reference target does not match its declared target type; choose a compatible node",
    ),
    (
        "registry_generation_moved",
        "the registry changed after candidate preparation; prepare again against the current registry",
    ),
    (
        "remap_incomplete",
        "the clone remapping omits a node in the subtree; provide a fresh id for every cloned node",
    ),
    (
        "required_target_unavailable",
        "a required reference target is unavailable; restore the target's provider before committing",
    ),
    (
        "revision_required",
        "a guarded command has no expected revision; supply a whole-document fence or node read predicates",
    ),
    (
        "root_not_allowed",
        "this type cannot be a root in the hierarchy; link it under an allowed parent",
    ),
    (
        "schema_refused",
        "values fail a declared schema; correct the fields named in details.violations",
    ),
    (
        "session_required",
        "a guarded command has no session token; use the session returned by a fresh read",
    ),
    (
        "shutdown_cancelled",
        "owner shutdown cancelled an accepted command; reconnect and reconcile its state before retrying",
    ),
    (
        "stale_candidate",
        "the candidate was prepared from an older document state; read and prepare again",
    ),
    (
        "stale_page",
        "the document changed between query pages; restart the query without its page token",
    ),
    (
        "stale_target",
        "the worker proposal fence differs from the pending target; prepare the operation again",
    ),
    (
        "store_write_failed",
        "the durable document write failed; check storage access and capacity before retrying",
    ),
    (
        "unavailable",
        "the runtime has closed admission or subscriptions; reconnect after the owner becomes available",
    ),
    (
        "unexpected_outcome",
        "the runtime returned an outcome the wire cannot serialize; report the host fault with the request",
    ),
    (
        "unexpected_work",
        "the pending work id or kind is not recognized; report the host fault and reconcile the command",
    ),
    (
        "unknown_operation",
        "the wire or host router does not answer this operation; use an operation listed in discovery",
    ),
    (
        "worker_configuration_missing",
        "the provider has no configured worker; configure its worker before activation",
    ),
    (
        "worker_result_invalid",
        "the worker response does not match its protocol; correct the provider worker",
    ),
    (
        "worker_timeout",
        "the worker exceeded its call deadline; inspect the worker and reconcile the operation before retrying",
    ),
    (
        "worker_unknown",
        "the provider has no registered worker; correct the host's worker registration",
    ),
    (
        "extension_callback_failed",
        "the provider's callback failed; inspect details.extension_code and its traceback before retrying",
    ),
    (
        "extension_contract_violation",
        "the provider violated its callback contract; correct it using the error details",
    ),
    (
        "internal_error",
        "the host issued an invalid worker request or could not serialize it; report the host fault",
    ),
    (
        "resource_currentness_unavailable",
        "the worker call exceeded its currentness deadline; inspect details and reconcile before retrying",
    ),
    (
        "runtime_transport_failed",
        "the worker protocol or transport failed; replace the worker and reconcile the command outcome",
    ),
    (
        "runtime_unavailable",
        "the provider worker could not start; check its interpreter, configuration and process access",
    ),
];

/// The runtime's own declarations: the ingest cursor type, the core edit
/// kinds every graph accepts, and the error vocabulary.
pub(super) fn base_declarations(mut provider: ProviderDeclarations) -> ProviderDeclarations {
    let object = |fields: Value, required: &[&str]| -> Schema {
        serde_json::from_value(json!({"kind": "object", "fields": fields, "required": required}))
            .expect("base edit schema")
    };
    provider.edit_kinds = vec![
        EditKindDeclaration {
            name: "upsert".into(),
            description: "create or update the node of a keyed type whose natural key matches; \
                          hierarchies places it under {type, key} parents, and a {type, key} \
                          stands for an id where the type declares a reference"
                .into(),
            schema: object(
                json!({"type": {"kind": "string", "nonblank": true}, "key": {"kind": "json"},
                       "payload": {"kind": "json"}, "domain": {"kind": "json"},
                       "hierarchies": {"kind": "json"}}),
                &["type", "key", "payload"],
            ),
        },
        EditKindDeclaration {
            name: "remove_by_key".into(),
            description: "delete the node of a keyed type whose natural key matches".into(),
            schema: object(
                json!({"type": {"kind": "string", "nonblank": true}, "key": {"kind": "json"}}),
                &["type", "key"],
            ),
        },
    ];
    provider.errors = ERRORS
        .iter()
        .map(|(code, description)| ErrorDeclaration {
            code: (*code).into(),
            description: (*description).into(),
        })
        .collect();
    provider
}

/// One built-in operation: the runtime answers it whatever the domain.
struct BuiltIn {
    name: &'static str,
    fences_on: OperationFences,
    effect: OperationEffect,
    description: &'static str,
    input: Value,
    output: Value,
}

fn fields(pairs: &[(&str, Value)]) -> Value {
    Value::Object(
        pairs
            .iter()
            .map(|(name, schema)| ((*name).to_string(), schema.clone()))
            .collect(),
    )
}

fn object(pairs: &[(&str, Value)], required: &[&str]) -> Value {
    json!({"kind": "object", "fields": fields(pairs), "required": required})
}

/// `schema` with its one-sentence `description` (lattice §6.1: every input
/// field says what it means).
fn described(mut schema: Value, what: &str) -> Value {
    schema["description"] = json!(what);
    schema
}

fn built_ins() -> Vec<BuiltIn> {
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
                                   "maximum": super::MAX_PROVISION as f64}),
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
            object(&[], &[]),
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
            super::subscriptions::STATUS,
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

/// The named built-ins in the agent tool shape `{name, provider, input, output}`.
pub(super) fn tools(names: &[&str]) -> Vec<Value> {
    built_ins()
        .into_iter()
        .filter(|built_in| names.contains(&built_in.name))
        .map(|built_in| {
            json!({"name": built_in.name, "provider": "cardo", "input": built_in.input,
                   "output": built_in.output})
        })
        .collect()
}

/// The event ring bound discovery reports (`docs/cardo-wire-v3.md` §11), per lane.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct RingBound {
    pub events: usize,
    pub bytes: usize,
}

fn tag<T: Serialize>(value: T) -> Value {
    serde_json::to_value(value).expect("declaration serialises")
}

/// Projects a declaration with its provider, `extra` overriding keys the
/// declaration's serde form omits when defaulted.
fn entry<T: Serialize>(provider: &str, declaration: &T, extra: Value) -> Value {
    let mut value = tag(declaration);
    let map = value.as_object_mut().expect("declarations are objects");
    map.insert("provider".into(), json!(provider));
    for (key, item) in extra.as_object().into_iter().flatten() {
        map.insert(key.clone(), item.clone());
    }
    value
}

/// The effect discovery advertises for the built-in `name`, by its kernel
/// (`document.*`) or wire (`graph.*`) name; None for any other name.
pub(super) fn built_in_effect(name: &str) -> Option<OperationEffect> {
    static EFFECTS: std::sync::LazyLock<std::collections::HashMap<&'static str, OperationEffect>> =
        std::sync::LazyLock::new(|| {
            built_ins()
                .into_iter()
                .map(|built_in| (built_in.name, built_in.effect))
                .collect()
        });
    match name.strip_prefix("graph.") {
        Some(verb) => EFFECTS.get(format!("document.{verb}").as_str()).copied(),
        None => EFFECTS.get(name).copied(),
    }
}

/// All reserved built-in names, including optional capabilities.
pub(crate) fn built_in_names() -> Vec<String> {
    built_ins()
        .into_iter()
        .map(|op| op.name.to_owned())
        .collect()
}

/// One provider operation in the wire discovery shape, including defaults.
/// `errors` is present only when the operation declares some (3.8).
pub(crate) fn operation(provider: &str, d: &OperationDeclaration) -> Value {
    let mut entry = json!({
        "name": d.name, "provider": provider, "kind": tag(d.kind),
        "fences_on": tag(d.fences), "effect": tag(d.effect), "description": d.description,
        "input": d.input, "output": d.output, "idempotency": d.idempotency,
        "long": d.long, "timeout": d.timeout, "reports_catch_up": d.reports_catch_up, "holds": d.holds, "examples": d.examples,
    });
    if !d.errors.is_empty() {
        entry["errors"] = json!(d.errors);
    }
    entry
}

/// Every guide in `snapshot`, `{name, provider, text}`, by name.
pub(super) fn guides(snapshot: &RegistrySnapshot) -> Value {
    snapshot
        .guides()
        .values()
        .map(|item| json!({"name": item.declaration.name, "provider": item.provider, "text": item.declaration.text}))
        .collect()
}

/// The built-in a kernel gains with its first attachable type (`docs/cardo-wire-v3.md` §29).
pub(super) const RESOURCE_ATTACH: &str = "resource.attach";

/// Whether any node type in `snapshot` declares `attachable`.
pub(super) fn attaches(snapshot: &RegistrySnapshot) -> bool {
    snapshot
        .node_types()
        .values()
        .any(|item| item.declaration.attachable.is_some())
}

pub fn project(snapshot: &RegistrySnapshot, ring: RingBound) -> Value {
    project_with(snapshot, ring, false)
}

/// [`project`], with `subscriptions.status` among the built-ins when the
/// kernel has a subscription registry (subscriptions spec §7).
pub(super) fn project_with(
    snapshot: &RegistrySnapshot,
    ring: RingBound,
    subscriptions: bool,
) -> Value {
    let owner_inspect = snapshot
        .operations()
        .get("document.inspect")
        .is_some_and(|entry| entry.provider != "cardo");
    let attaches = attaches(snapshot);
    let mut operations: Vec<Value> = built_ins()
        .into_iter()
        .filter(|built_in| !owner_inspect || built_in.name != "document.inspect")
        .filter(|built_in| attaches || built_in.name != RESOURCE_ATTACH)
        .filter(|built_in| subscriptions || built_in.name != super::subscriptions::STATUS)
        .map(|built_in| {
            json!({
                "name": built_in.name, "provider": "cardo", "kind": "command",
                "fences_on": tag(built_in.fences_on), "effect": tag(built_in.effect),
                "description": built_in.description,
                "input": built_in.input, "output": built_in.output, "idempotency": null,
                "reports_catch_up": false, "holds": false, "examples": [],
            })
        })
        .collect();
    operations.extend(snapshot.operations().values().map(|item| {
        let mut entry = operation(&item.provider, &item.declaration);
        if let Some(module) = snapshot.provider_modules().get(&item.provider) {
            entry["module"] = json!(module);
        }
        entry
    }));
    operations.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let node_types: Vec<Value> = snapshot
        .node_types()
        .values()
        .map(|item| {
            let d = &item.declaration;
            // Every key present, so a generator never branches on presence.
            entry(
                &item.provider,
                d,
                json!({
                    "family": d.family, "parents": d.parents, "root": d.root,
                    "natural_key": d.natural_key, "observation": d.observation,
                    "live_until": d.live_until,
                    "capabilities": d.capabilities, "ports": d.ports,
                    "edits": tag(d.edits), "hints": d.hints, "description": d.description,
                }),
            )
        })
        .collect();
    let hierarchies: Vec<Value> = snapshot
        .hierarchies()
        .values()
        .map(|item| {
            let d = &item.declaration;
            entry(
                &item.provider,
                d,
                json!({"ordered": d.ordered, "sort_key": d.sort_key, "on_delete": d.on_delete}),
            )
        })
        .collect();
    let node_families: Vec<Value> = snapshot
        .node_families()
        .values()
        .map(|item| entry(&item.provider, &item.declaration, json!({})))
        .collect();
    let edit_kinds: Vec<Value> = snapshot
        .edit_kinds()
        .values()
        .map(|item| {
            let description = &item.declaration.description;
            entry(
                &item.provider,
                &item.declaration,
                json!({"description": description}),
            )
        })
        .collect();
    json!({
        "wire": WIRE,
        "fence_kinds": ["whole_document", "node_scoped"],
        "generation": snapshot.generation(),
        "providers": snapshot
            .providers()
            .iter()
            .map(|(name, version)| {
                let mut value = json!({"name": name, "version": version});
                if let Some(metadata) = snapshot.provider_metadata().get(name) {
                    value["metadata"] = json!(metadata);
                }
                if let Some(module) = snapshot.provider_modules().get(name) {
                    value["module"] = json!(module);
                }
                value
            })
            .collect::<Vec<_>>(),
        // Each lane is bounded on its own: one per open graph (§3.6).
        // The ring backs the live class (docs/cardo-subscriptions-v1.md §7).
        "ring": {"events": ring.events, "bytes": ring.bytes, "per": "document", "class": "live"},
        "operations": operations,
        "node_types": node_types,
        "node_families": node_families,
        "hierarchies": hierarchies,
        "edit_kinds": edit_kinds,
        "errors": snapshot
            .errors()
            .values()
            .map(|item| entry(&item.provider, &item.declaration, json!({})))
            .collect::<Vec<_>>(),
    })
}

/// The base provider's discovery alone, as every kernel composes it: the
/// built-ins that are the same in every app (no optional capability), the
/// base types, edit kinds and errors. The base card is built from it.
pub(crate) fn base_catalog() -> Value {
    let registry = cardo_core::Registry::with_base(vec![base_declarations(
        super::ingest::cursor_declarations(),
    )])
    .expect("the base declarations compose");
    let mut catalog = project(
        &registry.snapshot(),
        RingBound {
            events: 0,
            bytes: 0,
        },
    );
    with_batch(&mut catalog, super::batch::DEFAULT_SECONDS);
    catalog
}

/// Whether `name` is a built-in, in either protocol's spelling (a batch's
/// calls reach the owner as the client wrote them).
pub(super) fn is_built_in(name: &str) -> bool {
    let owner = name
        .strip_prefix("graph.")
        .map_or_else(|| name.to_owned(), |verb| format!("document.{verb}"));
    owner == super::batch::OPERATION
        || name.starts_with("job.")
        || built_ins().iter().any(|built_in| built_in.name == owner)
}

/// Protocol 3's queued batch (design `cardo-lattice-v1.md` §5.7): the
/// `document.batch` built-in (`graph.batch` on the wire) and the deadline
/// of one batch, `batch_seconds_max`. Protocol 2 has neither.
pub(super) fn with_batch(discovery: &mut Value, seconds: u64) {
    let call = json!({"kind": "object", "fields": {
        "op": described(json!({"kind": "string", "nonblank": true}),
            "a node.* operation, or a provider command with fences_on graph and effect write"),
        "args": described(json!({"kind": "json"}),
            "the operation's arguments, without graph or target"),
    }, "required": ["op"]});
    let entry = json!({
        "name": super::batch::OPERATION, "provider": "cardo", "kind": "command",
        "fences_on": "document", "effect": "write",
        "description": format!(
            "run several writes on one graph as one commit: one revision, one receipt and one \
             undo step, or nothing. Calls apply in order, each seeing the ones before it; the \
             rules run once on the result. At most {} calls within batch_seconds_max",
            super::batch::MAX_CALLS),
        "input": object(&[
            ("document_id", described(json!({"kind": "string", "nonblank": true}),
                "the open graph the calls write to")),
            ("dry_run", described(json!({"kind": "boolean"}),
                "validate and answer the candidate without committing anything")),
            ("calls", described(json!({"kind": "array", "items": call}),
                "the calls, in order, as {op, args}")),
        ], &["document_id", "calls"]),
        "output": object(&[("results", json!({"kind": "array", "items": {"kind": "json"}})),
            ("changed", described(json!({"kind": "json"}), "whole created and changed candidate nodes and deleted ids, only on a dry run"))],
            &["results"]),
        "idempotency": null, "reports_catch_up": false, "holds": false, "examples": [],
    });
    discovery["batch_seconds_max"] = json!(seconds);
    if let Some(operations) = discovery["operations"].as_array_mut() {
        operations.push(entry);
        operations.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    }
}

/// Shared protocol-3 declaration augmentation, without any owner projection.
pub fn protocol3(catalog: &mut Value, registry: &RegistrySnapshot, batch_seconds: u64) {
    for operation in catalog["operations"].as_array_mut().into_iter().flatten() {
        if let Some(entry) = operation["name"]
            .as_str()
            .and_then(|name| registry.operations().get(name))
        {
            operation["replaces"] = json!(entry.declaration.replaces);
        }
    }
    for node in catalog["node_types"].as_array_mut().into_iter().flatten() {
        node["address_fields"] = json!(crate::wire3::card::address_fields(&node["payload"]));
    }
    catalog["guides"] = guides(registry);
    with_batch(catalog, batch_seconds);
}
