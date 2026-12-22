//! Base provider's error vocabulary and core edit declarations.

use super::*;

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
        "handler_failed",
        "a module's Python handler raised an exception; fix it at the line the kernel log shows",
    ),
    (
        "handler_panicked",
        "a Rust handler or the kernel's rules panicked; inspect details.effect and details.panic before sending the call again",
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
        "file_exists",
        "the durability path already holds a file that this open does not load; send that file as source, or choose another path",
    ),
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
pub(in crate::core_adapter) fn base_declarations(
    mut provider: ProviderDeclarations,
) -> ProviderDeclarations {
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
