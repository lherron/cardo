"""Base operation and refusal table from Cardo protocol 3 discovery."""

from cardo.wire import Refused

OPERATIONS = {
    'events.subscribe': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'none', 'description': 'turn this connection into an event stream of the kernel or of one ledger source, optionally filtered and resumed'},
    'graph.batch': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'run several writes on one graph as one commit: one revision, one receipt and one undo step, or nothing. Calls apply in order, each seeing the ones before it; the rules run once on the result. At most 1000 calls within batch_seconds_max'},
    'graph.close': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'close an open graph. With expected {session, revision} the close is guarded and refuses unsaved explicit-save changes unless discard is true'},
    'graph.inspect': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'graph', 'description': "read a graph's session, revision and every node"},
    'graph.open': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'open a graph. durability is {mode: explicit_save, path?} | {mode: per_commit, path} | {mode: none}; history is the undo policy; source loads a saved file; initial is a native JSON graph, mutually exclusive with source; replace {session, revision} replaces the open graph of this id at that state, and discard: true lets it drop unsaved changes'},
    'graph.query': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'graph', 'description': 'filtered read over one graph. It answers rows, the whole-graph fence they were read at, the event cursor, and next when more rows match'},
    'graph.redo': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'redo the last undone commit under a whole-graph fence'},
    'graph.save': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': "save an explicit-save graph to its path, or to path; copy: true writes a copy to path and leaves the graph's save state unchanged; an optional whole-graph fence binds the save to the observed session and revision"},
    'graph.undo': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'undo the last commit under a whole-graph fence'},
    'ids.provision': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'reserve count fresh node ids in a graph'},
    'ingest.attach': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'bind an ingest operation to a graph'},
    'ingest.detach': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'remove an ingest binding'},
    'ingest.status': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'none', 'description': "every ingest binding's state, or one graph's"},
    'ingest.wake': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'run an ingest binding now'},
    'node.link': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'put a node of an edits: generic type under a parent in a hierarchy'},
    'node.patch': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'set and unset dotted payload paths of a node of an edits: generic type'},
    'node.remove': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': "delete a node of an edits: generic type; children follow the hierarchy's on_delete"},
    'node.set': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'create a node of an edits: generic type, or replace its payload whole. domain, when given, is replaced too; links is {hierarchy: {parent, order?}}, a root where omitted on create'},
    'node.unlink': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'graph', 'description': 'make a node of an edits: generic type a root in a hierarchy'},
    'perf.snapshot': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'none', 'description': "this process's profile. CPU, peak RSS, per-thread CPU and every span, cumulative since the process started; diff two snapshots for a window"},
    'query.subscribe': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'none', 'description': 'turn this connection into a query stream. It answers the matching rows, then a diff per receipt that changes them'},
    'registry.disable': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'none', 'description': 'remove an active provider'},
    'registry.discover': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'none', 'description': 'every declaration this owner answers. One argument narrows it to one operation, type or guide, the changes since a generation, or the card'},
    'registry.enable': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'none', 'description': 'activate a provider from its declarations'},
    'registry.reload': {'provider': 'cardo', 'kind': 'command', 'effect': 'write', 'fences_on': 'none', 'description': "replace an active provider's declarations"},
    'resource.attach': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'graph', 'description': "the attach descriptor for a node of an attachable type: {transport, revision (the node's updated_revision at issue), descriptor {socket, target, mode, argv?, label?}, handshake? {begin, end, args?}}; mode asks for read-only (the default), normal or take-control where the kernel honours it"},
    'resync': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'none', 'description': 'every open graph and the event cursor they were read at'},
    'session.shutdown': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'none', 'description': 'detach this connection'},
    'subscriptions.status': {'provider': 'cardo', 'kind': 'command', 'effect': 'read', 'fences_on': 'none', 'description': "every cursored subscription, running or dormant, or one consumer's: its cursor, head, floor, behind, state, last error, retries, resets and uncertain counts; and each watched source's retention fence and the consumer that holds it"},
}


class ActivationRefused(Refused):
    "a provider's declarations do not compose; details name each violation"

    code = 'activation_refused'


class BatchCallUnsupported(Refused):
    'a graph.batch call names an operation a batch cannot run: a read, an unfenced, ingest, idempotent or held operation, or a built-in other than node.*; details.call names it; send that call on its own, outside the batch'

    code = 'batch_call_unsupported'


class BatchTimeout(Refused):
    'a graph.batch passed batch_seconds_max and committed nothing; details.call names the call that was running; split the batch, or make the slow call faster'

    code = 'batch_timeout'


class BatchTooLarge(Refused):
    'a graph.batch carries more than 1000 calls; split the calls into smaller batches'

    code = 'batch_too_large'


class BindingUnknown(Refused):
    'the ingest binding is not attached; inspect ingest.status and attach it first'

    code = 'binding_unknown'


class CallCancelled(Refused):
    'the long call was cancelled; inspect its effect before retrying'

    code = 'call_cancelled'


class CallTimeout(Refused):
    'the long call exceeded its declared timeout; inspect its effect before retrying'

    code = 'call_timeout'


class CallUnknown(Refused):
    'no running long call has this id; inspect call.list'

    code = 'call_unknown'


class Cancelled(Refused):
    'the command was cancelled before it ran'

    code = 'cancelled'


class CheckMissing(Refused):
    'a prepared check names a provider that is not loaded or a check it does not declare; load the provider or correct the prepared check'

    code = 'check_missing'


class CodecInvalid(Refused):
    'the saved graph cannot be decoded; supply a valid graph in the declared format'

    code = 'codec_invalid'


class CommandCapacity(Refused):
    'the owner has no command capacity available; wait for accepted work to settle before retrying'

    code = 'command_capacity'


class CommandExecutableRelative(Refused):
    "a command binding's executable is not an absolute path after substitution"

    code = 'command_executable_relative'


class CommandFailed(Refused):
    'the command exited outside its ok and refuse lists, or died by a signal; inspect its effect before retrying'

    code = 'command_failed'


class CommandGraphOperation(Refused):
    'a command binding implements an operation that takes a graph; a command takes fences: none'

    code = 'command_graph_operation'


class CommandOutputInvalid(Refused):
    "the command's stdout was not the JSON its exit code requires; inspect its effect before retrying"

    code = 'command_output_invalid'


class CommandTemplateInvalid(Refused):
    "a command binding's argv, flags, options, exit lists or timeout are not valid for its operation"

    code = 'command_template_invalid'


class CommandVarUnknown(Refused):
    'a command binding names a kernel variable this kernel does not supply'

    code = 'command_var_unknown'


class ConnectionSubscribed(Refused):
    'this connection already streams a subscription; use another connection for commands'

    code = 'connection_subscribed'


class CredentialUnknown(Refused):
    'the credential matches no running module process at this kernel'

    code = 'credential_unknown'


class CrossGraphBatch(Refused):
    'the batch addresses more than one graph; split it into one batch per graph'

    code = 'cross_graph_batch'


class DefinitionMismatch(Refused):
    'a Python handler declares a field that differs from its interface definition'

    code = 'definition_mismatch'


class DeleteHasChild(Refused):
    'the node still has a child in a non-cascading hierarchy; remove or relink the child first'

    code = 'delete_has_child'


class DeleteRefused(Refused):
    'a live reference forbids deleting its target; remove the reference first'

    code = 'delete_refused'


class DirectoryUnloading(Refused):
    "the call's module is stopping; wait for it to load before calling again"

    code = 'directory_unloading'


class DuplicateId(Refused):
    'the candidate contains a repeated node id; assign unique ids'

    code = 'duplicate_id'


class DuplicateOperation(Refused):
    'an operation binding collides with another binding; correct the host composition'

    code = 'duplicate_operation'


class EditRefused(Refused):
    "the node's type is domain_only; details name the type. Use its domain's edit kinds"

    code = 'edit_refused'


class EditRejected(Refused):
    'an edit is malformed or names nothing it can apply to'

    code = 'edit_rejected'


class ExtensionCallbackFailed(Refused):
    "the provider's callback failed; inspect details.extension_code and its traceback before retrying"

    code = 'extension_callback_failed'


class ExtensionCheckMissing(Refused):
    "the provider's candidate check is no longer pending; prepare the operation again"

    code = 'extension_check_missing'


class ExtensionChecksPending(Refused):
    'the candidate still has pending provider checks; complete them before committing'

    code = 'extension_checks_pending'


class ExtensionContractViolation(Refused):
    'the provider violated its callback contract; correct it using the error details'

    code = 'extension_contract_violation'


class ExtensionValidationRefused(Refused):
    'a provider refused a candidate check; correct the edits using its validation result'

    code = 'extension_validation_refused'


class FenceRequired(Refused):
    'wire writes cannot use target current; present a fence obtained from a fresh read'

    code = 'fence_required'


class FileExists(Refused):
    'the durability path already holds a file that this open does not load; send that file as source, or choose another path'

    code = 'file_exists'


class FormatRequired(Refused):
    'opening or saving this graph requires a format declaration; supply it'

    code = 'format_required'


class FormatUnsupported(Refused):
    'the saved format name or version differs from the requested format; use a compatible reader'

    code = 'format_unsupported'


class GraphMismatch(Refused):
    'the fence names another graph; read the intended graph and use its fence'

    code = 'graph_mismatch'


class GraphNameMismatch(Refused):
    'the command graph differs from the addressed graph; use one graph id throughout'

    code = 'graph_name_mismatch'


class GraphNotOpen(Refused):
    'the operation names a graph that is not open; open it before calling'

    code = 'graph_not_open'


class GraphOpen(Refused):
    'a graph with this id is already open'

    code = 'graph_open'


class GraphReadOnly(Refused):
    "the application owns writes to this graph; send changes through the application's writer"

    code = 'graph_read_only'


class GraphRequired(Refused):
    'the operation needs a graph id; name the graph it addresses'

    code = 'graph_required'


class GraphUnknown(Refused):
    'no open graph has this id'

    code = 'graph_unknown'


class HandlerFailed(Refused):
    "a module's Python handler raised an exception; fix it at the line the kernel log shows"

    code = 'handler_failed'


class HandlerPanicked(Refused):
    "a Rust handler or the kernel's rules panicked; inspect details.effect and details.panic before sending the call again"

    code = 'handler_panicked'


class HierarchyCycle(Refused):
    "the hierarchy would contain a cycle; choose a parent outside the node's subtree"

    code = 'hierarchy_cycle'


class HierarchyMissing(Refused):
    "a node's declared hierarchy is absent; link it in each required hierarchy"

    code = 'hierarchy_missing'


class HierarchyUnknown(Refused):
    'the hierarchy is not registered; use a hierarchy from discovery'

    code = 'hierarchy_unknown'


class HistoryUnavailable(Refused):
    'there is nothing to undo or redo'

    code = 'history_unavailable'


class IdReissued(Refused):
    'a previously issued node id is being reused; provision a fresh id'

    code = 'id_reissued'


class IdempotencyInFlight(Refused):
    'a live command holds this idempotency key; resend after it settles'

    code = 'idempotency_in_flight'


class IdempotencyUncertain(Refused):
    "this idempotency key's call has an unknown outcome and never performs again"

    code = 'idempotency_uncertain'


class IdentityMismatch(Refused):
    "the edited node's identity differs from its map key; preserve the node id"

    code = 'identity_mismatch'


class InputSchema(Refused):
    "the arguments fail the operation's declared input schema"

    code = 'input_schema'


class InternalError(Refused):
    'the host issued an invalid worker request or could not serialize it; report the host fault'

    code = 'internal_error'


class InvalidArgument(Refused):
    'an argument is out of range or not allowed here'

    code = 'invalid_argument'


class InvalidInput(Refused):
    "the arguments do not match the operation's input"

    code = 'invalid_input'


class InvalidTarget(Refused):
    'the operation takes no fence, or the fence names the wrong form'

    code = 'invalid_target'


class Lag(Refused):
    'the subscriber fell behind; resume from its last cursor'

    code = 'lag'


class LayerNotObject(Refused):
    'the edited payload or domain layer is not an object; supply an object before editing its fields'

    code = 'layer_not_object'


class LoadReadFailed(Refused):
    'the graph file could not be read; check its path and read access'

    code = 'load_read_failed'


class LongCallsFull(Refused):
    "all of the module's long-call slots are occupied; wait for a call to settle"

    code = 'long_calls_full'


class MalformedRequest(Refused):
    'the line is not a request object with id, op and args'

    code = 'malformed_request'


class NaturalKeyConflict(Refused):
    'more than one live node has this natural key; use a unique key'

    code = 'natural_key_conflict'


class NaturalKeyMismatch(Refused):
    'the payload key fields differ from the addressed natural key; keep them consistent'

    code = 'natural_key_mismatch'


class NaturalKeyMissing(Refused):
    'a natural-key field is absent; supply every declared key field'

    code = 'natural_key_missing'


class NaturalKeyUndeclared(Refused):
    'the type has no natural key declaration; address it by id instead'

    code = 'natural_key_undeclared'


class NodeMissing(Refused):
    'the edit names a node the graph does not hold'

    code = 'node_missing'


class NodeTypeMismatch(Refused):
    'the node exists with another type'

    code = 'node_type_mismatch'


class NodeUnavailable(Refused):
    "the node's type or schema version is unavailable; restore its provider before editing"

    code = 'node_unavailable'


class NotAttachable(Refused):
    'resource.attach names a node whose type declares no attachable'

    code = 'not_attachable'


class NotRebuildable(Refused):
    'the graph or its types do not meet rebuildable durability requirements; use observation types and the required durability'

    code = 'not_rebuildable'


class OperationUnimplemented(Refused):
    'an interface file defines an operation that nothing in its module implements'

    code = 'operation_unimplemented'


class OrderBounds(Refused):
    'the requested order bounds leave no valid position; read the current sibling order again'

    code = 'order_bounds'


class OrderKey(Refused):
    'an order key is not valid base-62; supply a valid order key'

    code = 'order_key'


class OrderMissing(Refused):
    'an authored-order hierarchy requires an order key; supply one on the link'

    code = 'order_missing'


class OrderOnUnordered(Refused):
    'an order key was supplied for an unordered hierarchy; omit the key'

    code = 'order_on_unordered'


class OutputSchema(Refused):
    "the provider's answer fails the operation's declared output schema"

    code = 'output_schema'


class OwnerLost(Refused):
    'the runtime owner input disconnected while work was accepted; reconnect and reconcile the outcome before retrying'

    code = 'owner_lost'


class OwnerRequired(Refused):
    "the kernel serves several owners and none is the default; name one in the request's top-level owner, from owner.list"

    code = 'owner_required'


class OwnerUnavailable(Refused):
    "the kernel's owner is not accepting work"

    code = 'owner_unavailable'


class OwnerUnknown(Refused):
    "the request's owner is not one this kernel serves; name one from owner.list"

    code = 'owner_unknown'


class ParentMissing(Refused):
    'the hierarchy parent does not exist; create it or choose a live parent'

    code = 'parent_missing'


class ParentNotAllowed(Refused):
    'the node type does not allow a parent in this hierarchy; use its declared parent relationships'

    code = 'parent_not_allowed'


class ParentType(Refused):
    "the parent's type is not allowed by the hierarchy declaration; choose a compatible parent"

    code = 'parent_type'


class PortMissing(Refused):
    'the reference names a port its target does not declare; use a declared port'

    code = 'port_missing'


class ProgramUnavailable(Refused):
    'the module program is unavailable; inspect details.effect'

    code = 'program_unavailable'


class ProjectionReadOnly(Refused):
    'the graph accepts writes only from ingest; change its source instead of authoring it directly'

    code = 'projection_read_only'


class ProviderMismatch(Refused):
    'the operation is bound to a different provider; correct the host binding'

    code = 'provider_mismatch'


class ReferenceMissing(Refused):
    'a referenced node is absent; create the target or remove the reference'

    code = 'reference_missing'


class ReferenceTarget(Refused):
    'a reference target does not match its declared target type; choose a compatible node'

    code = 'reference_target'


class RegistryGenerationMoved(Refused):
    'the registry changed after candidate preparation; prepare again against the current registry'

    code = 'registry_generation_moved'


class RemapIncomplete(Refused):
    'the clone remapping omits a node in the subtree; provide a fresh id for every cloned node'

    code = 'remap_incomplete'


class RequiredTargetUnavailable(Refused):
    "a required reference target is unavailable; restore the target's provider before committing"

    code = 'required_target_unavailable'


class ResourceCurrentnessUnavailable(Refused):
    'the worker call exceeded its currentness deadline; inspect details and reconcile before retrying'

    code = 'resource_currentness_unavailable'


class ResourceUnavailable(Refused):
    'the node is attachable but cannot be attached now; details.reason is ended, remote or no_tty'

    code = 'resource_unavailable'


class RevisionRequired(Refused):
    'a guarded command has no expected revision; supply a whole-graph fence or node read predicates'

    code = 'revision_required'


class RootNotAllowed(Refused):
    'this type cannot be a root in the hierarchy; link it under an allowed parent'

    code = 'root_not_allowed'


class RuntimeTransportFailed(Refused):
    'the worker protocol or transport failed; replace the worker and reconcile the command outcome'

    code = 'runtime_transport_failed'


class RuntimeUnavailable(Refused):
    'the provider worker could not start; check its interpreter, configuration and process access'

    code = 'runtime_unavailable'


class SaveMode(Refused):
    'the graph is not explicit-save'

    code = 'save_mode'


class SavePathRequired(Refused):
    'save names no path and the graph has none'

    code = 'save_path_required'


class SchemaRefused(Refused):
    'values fail a declared schema; correct the fields named in details.violations'

    code = 'schema_refused'


class SessionRequired(Refused):
    'a guarded command has no session token; use the session returned by a fresh read'

    code = 'session_required'


class ShutdownCancelled(Refused):
    'owner shutdown cancelled an accepted command; reconnect and reconcile its state before retrying'

    code = 'shutdown_cancelled'


class SourceUnavailable(Refused):
    'the ledger source cannot answer now; subscribe again'

    code = 'source_unavailable'


class SourceUnknown(Refused):
    'events.subscribe names a source discovery does not list'

    code = 'source_unknown'


class StaleCandidate(Refused):
    'the candidate was prepared from an older graph state; read and prepare again'

    code = 'stale_candidate'


class StalePage(Refused):
    'the graph changed between query pages; restart the query without its page token'

    code = 'stale_page'


class StaleRead(Refused):
    'a node read predicate in the fence no longer holds'

    code = 'stale_read'


class StaleRevision(Refused):
    "the fence's revision is not the graph's"

    code = 'stale_revision'


class StaleSession(Refused):
    "the fence's session is not the graph's current session"

    code = 'stale_session'


class StaleTarget(Refused):
    'the worker proposal fence differs from the pending target; prepare the operation again'

    code = 'stale_target'


class StopUnsupported(Refused):
    'the enclosing application owns its lifecycle; use the stop remedy advertised by kernel.status'

    code = 'stop_unsupported'


class StoreWriteFailed(Refused):
    'the durable graph write failed; check storage access and capacity before retrying'

    code = 'store_write_failed'


class SymlinkRefused(Refused):
    'a modules-directory module contains a symlink'

    code = 'symlink_refused'


class TargetRequired(Refused):
    'a write presents no fence'

    code = 'target_required'


class Unavailable(Refused):
    'the runtime has closed admission or subscriptions; reconnect after the owner becomes available'

    code = 'unavailable'


class UnexpectedOutcome(Refused):
    'the runtime returned an outcome the wire cannot serialize; report the host fault with the request'

    code = 'unexpected_outcome'


class UnexpectedWork(Refused):
    'the pending work id or kind is not recognized; report the host fault and reconcile the command'

    code = 'unexpected_work'


class UnknownDeclaration(Refused):
    'the operation, type, edit kind or other declaration is not registered'

    code = 'unknown_declaration'


class UnknownOperation(Refused):
    'the wire or host router does not answer this operation; use an operation listed in discovery'

    code = 'unknown_operation'


class UnknownTarget(Refused):
    "an upsert's {type, key} target names no live node at that point in the batch"

    code = 'unknown_target'


class UnsavedChanges(Refused):
    'a guarded close or replacement names an explicit-save graph with unsaved changes; save it, or send discard: true'

    code = 'unsaved_changes'


class WorkerConfigurationMissing(Refused):
    'the provider has no configured worker; configure its worker before activation'

    code = 'worker_configuration_missing'


class WorkerResultInvalid(Refused):
    'the worker response does not match its protocol; correct the provider worker'

    code = 'worker_result_invalid'


class WorkerTimeout(Refused):
    'the worker exceeded its call deadline; inspect the worker and reconcile the operation before retrying'

    code = 'worker_timeout'


class WorkerUnknown(Refused):
    "the provider has no registered worker; correct the host's worker registration"

    code = 'worker_unknown'


ERRORS = {
    'activation_refused': ActivationRefused,
    'batch_call_unsupported': BatchCallUnsupported,
    'batch_timeout': BatchTimeout,
    'batch_too_large': BatchTooLarge,
    'binding_unknown': BindingUnknown,
    'call_cancelled': CallCancelled,
    'call_timeout': CallTimeout,
    'call_unknown': CallUnknown,
    'cancelled': Cancelled,
    'check_missing': CheckMissing,
    'codec_invalid': CodecInvalid,
    'command_capacity': CommandCapacity,
    'command_executable_relative': CommandExecutableRelative,
    'command_failed': CommandFailed,
    'command_graph_operation': CommandGraphOperation,
    'command_output_invalid': CommandOutputInvalid,
    'command_template_invalid': CommandTemplateInvalid,
    'command_var_unknown': CommandVarUnknown,
    'connection_subscribed': ConnectionSubscribed,
    'credential_unknown': CredentialUnknown,
    'cross_graph_batch': CrossGraphBatch,
    'definition_mismatch': DefinitionMismatch,
    'delete_has_child': DeleteHasChild,
    'delete_refused': DeleteRefused,
    'directory_unloading': DirectoryUnloading,
    'duplicate_id': DuplicateId,
    'duplicate_operation': DuplicateOperation,
    'edit_refused': EditRefused,
    'edit_rejected': EditRejected,
    'extension_callback_failed': ExtensionCallbackFailed,
    'extension_check_missing': ExtensionCheckMissing,
    'extension_checks_pending': ExtensionChecksPending,
    'extension_contract_violation': ExtensionContractViolation,
    'extension_validation_refused': ExtensionValidationRefused,
    'fence_required': FenceRequired,
    'file_exists': FileExists,
    'format_required': FormatRequired,
    'format_unsupported': FormatUnsupported,
    'graph_mismatch': GraphMismatch,
    'graph_name_mismatch': GraphNameMismatch,
    'graph_not_open': GraphNotOpen,
    'graph_open': GraphOpen,
    'graph_read_only': GraphReadOnly,
    'graph_required': GraphRequired,
    'graph_unknown': GraphUnknown,
    'handler_failed': HandlerFailed,
    'handler_panicked': HandlerPanicked,
    'hierarchy_cycle': HierarchyCycle,
    'hierarchy_missing': HierarchyMissing,
    'hierarchy_unknown': HierarchyUnknown,
    'history_unavailable': HistoryUnavailable,
    'id_reissued': IdReissued,
    'idempotency_in_flight': IdempotencyInFlight,
    'idempotency_uncertain': IdempotencyUncertain,
    'identity_mismatch': IdentityMismatch,
    'input_schema': InputSchema,
    'internal_error': InternalError,
    'invalid_argument': InvalidArgument,
    'invalid_input': InvalidInput,
    'invalid_target': InvalidTarget,
    'lag': Lag,
    'layer_not_object': LayerNotObject,
    'load_read_failed': LoadReadFailed,
    'long_calls_full': LongCallsFull,
    'malformed_request': MalformedRequest,
    'natural_key_conflict': NaturalKeyConflict,
    'natural_key_mismatch': NaturalKeyMismatch,
    'natural_key_missing': NaturalKeyMissing,
    'natural_key_undeclared': NaturalKeyUndeclared,
    'node_missing': NodeMissing,
    'node_type_mismatch': NodeTypeMismatch,
    'node_unavailable': NodeUnavailable,
    'not_attachable': NotAttachable,
    'not_rebuildable': NotRebuildable,
    'operation_unimplemented': OperationUnimplemented,
    'order_bounds': OrderBounds,
    'order_key': OrderKey,
    'order_missing': OrderMissing,
    'order_on_unordered': OrderOnUnordered,
    'output_schema': OutputSchema,
    'owner_lost': OwnerLost,
    'owner_required': OwnerRequired,
    'owner_unavailable': OwnerUnavailable,
    'owner_unknown': OwnerUnknown,
    'parent_missing': ParentMissing,
    'parent_not_allowed': ParentNotAllowed,
    'parent_type': ParentType,
    'port_missing': PortMissing,
    'program_unavailable': ProgramUnavailable,
    'projection_read_only': ProjectionReadOnly,
    'provider_mismatch': ProviderMismatch,
    'reference_missing': ReferenceMissing,
    'reference_target': ReferenceTarget,
    'registry_generation_moved': RegistryGenerationMoved,
    'remap_incomplete': RemapIncomplete,
    'required_target_unavailable': RequiredTargetUnavailable,
    'resource_currentness_unavailable': ResourceCurrentnessUnavailable,
    'resource_unavailable': ResourceUnavailable,
    'revision_required': RevisionRequired,
    'root_not_allowed': RootNotAllowed,
    'runtime_transport_failed': RuntimeTransportFailed,
    'runtime_unavailable': RuntimeUnavailable,
    'save_mode': SaveMode,
    'save_path_required': SavePathRequired,
    'schema_refused': SchemaRefused,
    'session_required': SessionRequired,
    'shutdown_cancelled': ShutdownCancelled,
    'source_unavailable': SourceUnavailable,
    'source_unknown': SourceUnknown,
    'stale_candidate': StaleCandidate,
    'stale_page': StalePage,
    'stale_read': StaleRead,
    'stale_revision': StaleRevision,
    'stale_session': StaleSession,
    'stale_target': StaleTarget,
    'stop_unsupported': StopUnsupported,
    'store_write_failed': StoreWriteFailed,
    'symlink_refused': SymlinkRefused,
    'target_required': TargetRequired,
    'unavailable': Unavailable,
    'unexpected_outcome': UnexpectedOutcome,
    'unexpected_work': UnexpectedWork,
    'unknown_declaration': UnknownDeclaration,
    'unknown_operation': UnknownOperation,
    'unknown_target': UnknownTarget,
    'unsaved_changes': UnsavedChanges,
    'worker_configuration_missing': WorkerConfigurationMissing,
    'worker_result_invalid': WorkerResultInvalid,
    'worker_timeout': WorkerTimeout,
    'worker_unknown': WorkerUnknown,
}
