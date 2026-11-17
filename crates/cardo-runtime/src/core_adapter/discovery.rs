//! `registry.discover` (wire v2 §1.1): one object projecting the whole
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
        "all of the directory's long-call slots are occupied; wait for a call to settle",
    ),
    (
        "directory_unloading",
        "the call's directory is stopping; wait for it to load before calling again",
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
        "the extension check is no longer pending; prepare the operation again",
    ),
    (
        "extension_checks_pending",
        "the candidate still has pending extension checks; complete them before committing",
    ),
    (
        "extension_validation_refused",
        "an extension refused a candidate check; correct the edits using its validation result",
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
        "the extension callback failed; inspect details.extension_code and its traceback before retrying",
    ),
    (
        "extension_contract_violation",
        "the extension violated its callback contract; correct the provider using the error details",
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

fn built_ins() -> Vec<BuiltIn> {
    use OperationEffect::{Read, Write};
    use OperationFences::{Graph, None};
    let text = || json!({"kind": "string", "nonblank": true});
    let any = || json!({"kind": "json"});
    let flag = || json!({"kind": "boolean"});
    let count = || json!({"kind": "integer", "minimum": 0.0});
    let strings = || json!({"kind": "array", "items": {"kind": "string"}});
    let generation = || object(&[("generation", count())], &["generation"]);
    let named = || object(&[("document_id", text())], &["document_id"]);
    // A lifecycle guard: the state a close or replacement expects.
    let guard = || {
        object(
            &[("session", text()), ("revision", count())],
            &["session", "revision"],
        )
    };
    let fence = || {
        object(
            &[
                ("document_id", text()),
                ("session", text()),
                ("revision", count()),
            ],
            &["document_id", "session", "revision"],
        )
    };
    let graph = || {
        object(
            &[
                ("document_id", text()),
                ("session", text()),
                ("revision", count()),
                ("registry_generation", count()),
                ("nodes", any()),
                ("persistence", any()),
                (
                    "history",
                    object(
                        &[("undo_depth", count()), ("redo_depth", count())],
                        &["undo_depth", "redo_depth"],
                    ),
                ),
            ],
            &["document_id", "session", "revision", "registry_generation"],
        )
    };
    let receipt = || any();
    let declarations = || {
        object(
            &[
                ("provider", text()),
                ("version", text()),
                ("node_families", any()),
                ("node_types", any()),
                ("hierarchies", any()),
                ("edit_kinds", any()),
                ("operations", any()),
                ("errors", any()),
                ("ports", any()),
                ("families", any()),
                ("guides", any()),
            ],
            &["provider", "version"],
        )
    };
    let binding = || {
        object(
            &[("document_id", text()), ("binding", text())],
            &["document_id", "binding"],
        )
    };
    // document.query's filter; query.subscribe takes it without paging.
    let query = |paging: &[(&str, Value)]| {
        let mut pairs = vec![
            ("document_id", text()),
            ("type", text()),
            ("where", any()),
            ("fields", strings()),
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
                    ("document_id", text()),
                    ("history", any()),
                    ("source", text()),
                    ("initial", any()),
                    ("durability", any()),
                    ("rebuildable", flag()),
                    ("ingest_only", flag()),
                    ("replace", guard()),
                    ("discard", flag()),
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
                    ("document_id", text()),
                    ("expected", guard()),
                    ("discard", flag()),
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
                &[("document_id", text()), ("path", text()), ("copy", flag())],
                &["document_id"],
            ),
            object(
                &[("document_id", text()), ("path", text())],
                &["document_id", "path"],
            ),
        ),
        op(
            "document.inspect",
            Graph,
            Read,
            "read a document's session, revision and every node",
            named(),
            graph(),
        ),
        op(
            "document.query",
            Graph,
            Read,
            "filtered read over one document. It answers rows, the whole-document fence they \
             were read at, the event cursor, and next when more rows match",
            query(&[
                ("order", any()),
                (
                    "limit",
                    json!({"kind": "integer", "minimum": 1.0, "maximum": 5000.0}),
                ),
                ("after", text()),
            ]),
            object(
                &[
                    ("fence", any()),
                    ("cursor", count()),
                    ("rows", any()),
                    ("next", text()),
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
                &[("fence", any()), ("cursor", count()), ("rows", any())],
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
                        json!({"kind": "integer", "minimum": 0.0,
                               "maximum": super::MAX_PROVISION as f64}),
                    ),
                    ("prefix", text()),
                ],
                &["count"],
            ),
            object(&[("ids", strings())], &["ids"]),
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
                    ("document_id", text()),
                    ("id", text()),
                    ("type", text()),
                    ("payload", any()),
                    ("domain", any()),
                    ("links", any()),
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
                    ("document_id", text()),
                    ("id", text()),
                    ("set", any()),
                    ("unset", strings()),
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
                    ("document_id", text()),
                    ("id", text()),
                    ("hierarchy", text()),
                    ("parent", text()),
                    ("order", text()),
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
                    ("document_id", text()),
                    ("id", text()),
                    ("hierarchy", text()),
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
                &[("document_id", text()), ("id", text())],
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
                &[("document_id", text()), ("id", text()), ("mode", text())],
                &["document_id", "id"],
            ),
            object(
                &[
                    ("transport", text()),
                    ("revision", count()),
                    ("descriptor", any()),
                    ("handshake", any()),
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
                    ("document_id", text()),
                    ("binding", text()),
                    ("operation", text()),
                    ("config", any()),
                    ("interval_ms", count()),
                    ("source", flag()),
                    ("resync_every_ms", count()),
                ],
                &["document_id", "binding", "operation", "config"],
            ),
            any(),
        ),
        op(
            "ingest.detach",
            Graph,
            Write,
            "remove an ingest binding",
            binding(),
            any(),
        ),
        op(
            "ingest.wake",
            Graph,
            Write,
            "run an ingest binding now",
            binding(),
            any(),
        ),
        op(
            "ingest.status",
            None,
            Read,
            "every ingest binding's state, or one document's",
            object(&[("document_id", text())], &[]),
            object(&[("bindings", any())], &["bindings"]),
        ),
        op(
            "registry.discover",
            None,
            Read,
            "every declaration this kernel answers, its built-ins and its event ring bound",
            object(&[], &[]),
            any(),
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
            object(&[("provider", text())], &["provider"]),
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
                    ("cursor", count()),
                    ("host_incarnation", count()),
                    ("documents", any()),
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
                    ("taken_at_ms", count()),
                    ("uptime_ms", count()),
                    ("process", any()),
                    ("spans", any()),
                    ("ticks", any()),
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
                    ("source", text()),
                    ("documents", strings()),
                    ("kinds", strings()),
                    ("filter", any()),
                    ("after", count()),
                    (
                        "incarnation",
                        json!({"kind": "json", "description":
                               "the incarnation the cursor belongs to: the host's integer, or the ledger source's string"}),
                    ),
                ],
                &[],
            ),
            object(
                &[
                    ("cursor", count()),
                    ("host_incarnation", count()),
                    ("replayed", count()),
                    ("source", text()),
                    ("incarnation", text()),
                    ("floor", count()),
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
            object(&[("consumer", text())], &[]),
            object(
                &[("subscriptions", any()), ("fences", any())],
                &["subscriptions", "fences"],
            ),
        ),
        op(
            "session.shutdown",
            None,
            Read,
            "detach this connection",
            object(&[], &[]),
            object(&[("detached", flag())], &["detached"]),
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

/// The event ring bound discovery reports (wire v2 §3.1), per lane (§3.6).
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

/// All reserved built-in names, including optional capabilities.
pub(crate) fn built_in_names() -> Vec<String> {
    built_ins()
        .into_iter()
        .map(|op| op.name.to_owned())
        .collect()
}

/// One provider operation in the wire discovery shape, including defaults.
pub(crate) fn operation(provider: &str, d: &OperationDeclaration) -> Value {
    json!({
        "name": d.name, "provider": provider, "kind": tag(d.kind),
        "fences_on": tag(d.fences), "effect": tag(d.effect), "description": d.description,
        "input": d.input, "output": d.output, "idempotency": d.idempotency,
        "long": d.long, "timeout": d.timeout, "reports_catch_up": d.reports_catch_up, "holds": d.holds, "examples": d.examples,
    })
}

/// Every guide in `snapshot`, `{name, provider, text}`, by name.
pub(super) fn guides(snapshot: &RegistrySnapshot) -> Value {
    snapshot
        .guides()
        .values()
        .map(|item| json!({"name": item.declaration.name, "provider": item.provider, "text": item.declaration.text}))
        .collect()
}

/// The built-in a kernel gains with its first attachable type (wire v2 §18).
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
    operations.extend(
        snapshot
            .operations()
            .values()
            .map(|item| operation(&item.provider, &item.declaration)),
    );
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
    let described = |kind: Value, what: &str| {
        let mut schema = kind;
        schema["description"] = json!(what);
        schema
    };
    let call = json!({"kind": "object", "fields": {
        "op": described(json!({"kind": "string", "nonblank": true}),
            "a node.* verb, or a provider command with fences_on graph and effect write"),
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
            ("document_id", json!({"kind": "string", "nonblank": true})),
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
