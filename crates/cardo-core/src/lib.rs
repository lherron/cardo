//! Typed graphs, the registry that describes them, and the one guarded way to
//! change them.
//!
//! A product declares its node types in a [`Registry`]. A [`Graph`] holds nodes
//! of those types. Each write names a [`Target`], is staged on a copy, checked
//! against the declared schemas and the product's [`Rules`], and committed as
//! one revision with a [`Receipt`]. A [`FileStore`] saves each commit.
//!
//! Use this crate directly to embed graphs in a process that needs no socket,
//! modules or kernel lifecycle, or to declare types and rules in a library. To
//! build a kernel that agents and command lines can operate, start from
//! `cardo-app`. This crate is synchronous, starts no kernel and knows no
//! product.
//!
//! ```
//! use cardo_core::graph_data::{Node, NodeLayer};
//! use cardo_core::{
//!     CoreEdit, CoreRules, Graph, HistoryPolicy, Origin, ProviderDeclarations, Refusal,
//!     Registry, Target,
//! };
//! use serde_json::json;
//!
//! # fn main() -> Result<(), Refusal> {
//! // Declare one node type.
//! let mut registry = Registry::new();
//! registry.enable(ProviderDeclarations::from_json(&json!({
//!     "provider": "notes", "version": "1",
//!     "node_types": [{
//!         "name": "note", "schema_version": 1, "root": true,
//!         "payload": {"kind": "object", "required": ["title"],
//!                     "fields": {"title": {"kind": "string", "nonblank": true}}}
//!     }]
//! }))?)?;
//! let context = registry.context();
//!
//! // Stage an edit against the current state, then commit it.
//! let mut graph = Graph::create(CoreRules, "my-notes", HistoryPolicy::Full);
//! let note = Node::new("n1", "note", 1, "notes", json!({"title": "Draft"}));
//! let origin = Origin::new("notes.add", "example");
//! let stage = graph.stage(&Target::Current, vec![CoreEdit::Create(note)], origin, &context)?;
//! let receipt = graph.commit(stage, &context)?;
//! assert_eq!(receipt.revision_after, 1);
//! assert_eq!(graph.graph_data().get("n1").unwrap().payload["title"], "Draft");
//!
//! // A blank title breaks the schema, so the write is refused and nothing changes.
//! let blank = CoreEdit::SetField {
//!     id: "n1".into(),
//!     layer: NodeLayer::Payload,
//!     field: "title".into(),
//!     value: json!(""),
//! };
//! let origin = Origin::new("notes.rename", "example");
//! let fence = graph.fence().into();
//! assert!(graph.stage(&fence, vec![blank], origin, &context).is_err());
//! assert_eq!(graph.revision(), 1);
//! # Ok(())
//! # }
//! ```
//!
//! In this crate's comments, "spec §N" means `docs/cardo-core-semantics-v1.md`,
//! "ingest §N" `docs/cardo-ingest-v1.md`, "projections §N"
//! `docs/cardo-projections-v1.md` and "lattice §N" `docs/cardo-lattice-v1.md`.

pub mod graph;
pub mod graph_data;
mod keys;
pub mod persist;
pub mod platform;
pub mod registry;
pub mod schema;

pub use graph::{
    Batch, CommitStore, CoreEdit, CoreRules, FenceForm, Graph, HistoryPolicy, Nodes, Origin,
    PreparedCheck, Receipt, ReceiptKind, Rules, Stage, decode_batch, decode_core_edit,
};
pub use persist::{FileStore, Format};
pub use registry::{
    AttachTransport, Attachable, CheckDeclaration, Context, EditKindDeclaration, Entry,
    ErrorDeclaration, GuideDeclaration, HierarchyDeclaration, HierarchyOnDelete, HintSort,
    INGEST_CURSOR_TYPE, IdempotencyDeclaration, Layer, NamedSchema, NodeEdits,
    NodeFamilyDeclaration, NodeTypeDeclaration, NodeTypeHints, OperationDeclaration,
    OperationEffect, OperationExample, OperationFences, OperationKind, PortDeclaration,
    ProviderDeclarations, RESERVED_TYPE_PREFIX, Registry, RegistrySnapshot, SortDirection, SortKey,
    SourceDeclaration, undescribed_arguments,
};
pub use schema::{Schema, Violation};

use serde::{Deserialize, Serialize};
use std::fmt;

/// The whole-graph fence payload for the graph API and derived work.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WholeGraphFence {
    /// The graph the fence is on.
    #[serde(rename = "document_id")]
    pub graph_id: String,
    /// The session the caller read in; a load or a restart changes it.
    pub session: String,
    /// The revision the caller read; the write is refused once the graph has moved past
    /// it.
    pub revision: u64,
}

/// A node-scoped fence (spec §4.1): the write's premise is exactly its
/// read predicates, so commits to other nodes do not make it stale.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeScopedFence {
    /// The graph the fence is on.
    #[serde(rename = "document_id")]
    pub graph_id: String,
    /// The session the caller read in; a load or a restart changes it.
    pub session: String,
    /// Every premise of the write; all must hold when it is staged and again if it is
    /// rebased.
    pub reads: Vec<ReadPredicate>,
}

/// One premise of a node-scoped write. v1 builds `node` and `absent` only;
/// `key`, `children` and `all` are deferred (ingest §2.3).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReadPredicate {
    /// Node `id` exists with `updated_revision` equal to `revision`.
    Node {
        /// The node read.
        id: String,
        /// The node's `updated_revision` when it was read.
        revision: u64,
    },
    /// No node with `id` exists.
    Absent {
        /// The id that was found absent.
        id: String,
    },
}

/// A write's premise, tagged on the wire (spec §4.1).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Fence {
    /// The whole graph is still at the revision the caller read.
    #[serde(rename = "whole_document")]
    WholeGraph(WholeGraphFence),
    /// Only the listed read predicates must still hold.
    NodeScoped(NodeScopedFence),
}

/// What a write targets. There is no fence-less variant: in-process clients
/// say `current` explicitly and the receipt records where the edit landed.
/// Wire form: `"current"` or `{"fence": {"kind": "whole_document" |
/// "node_scoped", ...}}`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Target {
    /// Write to whatever state the graph has now.
    Current,
    /// Write only if this fence still holds.
    Fence(Fence),
}

impl From<WholeGraphFence> for Target {
    fn from(fence: WholeGraphFence) -> Self {
        Self::Fence(Fence::WholeGraph(fence))
    }
}

/// Why a request was refused. A refusal leaves the graph and the registry as they were.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Refusal {
    /// No declaration of this name is active.
    UnknownDeclaration {
        /// The kind of declaration looked up, such as `node_type` or `operation`.
        family: &'static str,
        /// The name looked up; `<type>@<version>` when a schema version was missing.
        name: String,
    },
    /// A provider's enable, reload or disable was refused as a whole.
    ActivationRefused {
        /// The provider whose change was refused.
        provider: String,
        /// One entry per declaration that failed.
        violations: Vec<Violation>,
    },
    /// Values failed their declared schemas; each violation names its field.
    SchemaRefused {
        /// One entry per field that failed.
        violations: Vec<Violation>,
    },
    /// A rules or graph-data rule refused the candidate. `violations` locate it
    /// where the rule knows where (`docs/cardo-wire-v3.md` §15); empty when it does not.
    /// `details` is the product's evidence (`Refusal::with_details`), answered
    /// beside the generated violations.
    InvalidCandidate {
        /// The code of the rule that refused, such as `duplicate_id` or a product's
        /// own.
        rule: String,
        /// What is wrong, in a sentence or by naming the offending node.
        message: String,
        /// Where the candidate is wrong, when the rule knows.
        violations: Vec<Violation>,
        /// The product's evidence; `None` when it gave none.
        details: Option<Box<RefusalDetails>>,
    },
    /// The Graph guard refused: a stale fence, a moved registry
    /// generation, pending extension checks, history or store.
    Guard {
        /// The code of the guard rule, such as `stale_revision`.
        rule: &'static str,
        /// What the guard compared and found.
        message: String,
    },
    /// A durable write failed, or a saved file could not be read or decoded. The
    /// destination is unchanged unless the rule is
    /// [`persist::STORE_WRITE_UNCERTAIN`].
    Persistence {
        /// The code of the failure, such as `store_write_failed` or `codec_invalid`.
        rule: &'static str,
        /// The underlying error, with the file path when a read or write failed.
        message: String,
    },
}

/// A refusal's product evidence: a JSON object checked when it is built and
/// immutable after. Its top-level keys never include
/// [`RefusalDetails::RESERVED`]; nested values are not inspected.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RefusalDetails(serde_json::Map<String, serde_json::Value>);

impl RefusalDetails {
    /// `violations` is generated from the refusal, `effect` is cardo's
    /// settlement authority and `__cardo_output_violations` its private
    /// output-schema channel.
    pub const RESERVED: [&'static str; 3] = ["violations", "effect", "__cardo_output_violations"];

    /// Panics on a non-object root or a reserved top-level key: both are
    /// programming errors in the refusing code.
    pub fn new(details: serde_json::Value) -> Self {
        let serde_json::Value::Object(details) = details else {
            panic!(
                "refusal details must be a JSON object; put a scalar, array or null under a named member"
            );
        };
        if let Some(key) = Self::RESERVED
            .iter()
            .find(|key| details.contains_key(**key))
        {
            panic!(
                "refusal details reserve top-level {key:?}; nest that fact under a named member"
            );
        }
        Self(details)
    }

    /// The evidence as a JSON object.
    pub fn as_object(&self) -> &serde_json::Map<String, serde_json::Value> {
        &self.0
    }
}

impl Refusal {
    /// An invalid candidate with no located violations and no evidence.
    pub fn invalid(rule: impl Into<String>, message: impl Into<String>) -> Self {
        Self::invalid_at(rule, message, Vec::new())
    }

    /// A provider's refusal of one value, with the sentence that says what
    /// to send instead (lattice §6.2): one violation at `path`, relative to
    /// the request's arguments (`""` for the whole request).
    pub fn invalid_fix(
        rule: impl Into<String>,
        path: &str,
        message: impl Into<String>,
        fix: impl Into<String>,
    ) -> Self {
        let message = message.into();
        let rule = rule.into();
        Self::invalid_at(
            rule.clone(),
            message.clone(),
            vec![
                Violation::new(path, rule, message).with_fix(serde_json::Value::String(fix.into())),
            ],
        )
    }

    /// An invalid candidate whose rule names where it is violated.
    pub fn invalid_at(
        rule: impl Into<String>,
        message: impl Into<String>,
        violations: Vec<Violation>,
    ) -> Self {
        Self::invalid_candidate(rule, message, violations)
    }

    /// An invalid candidate with no evidence; `with_details` adds it.
    pub fn invalid_candidate(
        rule: impl Into<String>,
        message: impl Into<String>,
        violations: Vec<Violation>,
    ) -> Self {
        Self::InvalidCandidate {
            rule: rule.into(),
            message: message.into(),
            violations,
            details: None,
        }
    }

    /// Gives an invalid-candidate refusal its product evidence
    /// ([`RefusalDetails::new`]). Panics on any other variant: a guard,
    /// schema or persistence refusal does not become an invalid candidate.
    pub fn with_details(self, details: serde_json::Value) -> Self {
        match self {
            Self::InvalidCandidate {
                rule,
                message,
                violations,
                ..
            } => Self::InvalidCandidate {
                rule,
                message,
                violations,
                details: Some(Box::new(RefusalDetails::new(details))),
            },
            other => panic!("Refusal::with_details applies to InvalidCandidate only, not: {other}"),
        }
    }

    /// Roots an `unknown_target` refusal, whose paths are relative to the
    /// upsert edit that holds the target, at `edits[index]` of its batch.
    /// Any other refusal is returned as it is.
    pub fn in_edit(self, index: usize) -> Self {
        match self {
            Self::InvalidCandidate {
                rule,
                message,
                mut violations,
                details,
            } if rule == "unknown_target" => {
                for violation in &mut violations {
                    violation.path = format!("edits[{index}].{}", violation.path);
                }
                Self::InvalidCandidate {
                    rule,
                    message: format!("edits[{index}].{message}"),
                    violations,
                    details,
                }
            }
            other => other,
        }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownDeclaration { family, name } => {
                write!(f, "unknown {family} declaration {name:?}")
            }
            Self::ActivationRefused {
                provider,
                violations,
            } => {
                write!(f, "provider {provider:?} refused")?;
                write_violations(f, violations)
            }
            Self::SchemaRefused { violations } => {
                write!(f, "schema refused")?;
                write_violations(f, violations)
            }
            Self::InvalidCandidate { rule, message, .. } => write!(f, "{rule}: {message}"),
            Self::Guard { rule, message } | Self::Persistence { rule, message } => {
                write!(f, "{rule}: {message}")
            }
        }
    }
}

fn write_violations(f: &mut fmt::Formatter<'_>, violations: &[Violation]) -> fmt::Result {
    for (index, violation) in violations.iter().enumerate() {
        write!(f, "{} {violation}", if index == 0 { ":" } else { ";" })?;
    }
    Ok(())
}

impl std::error::Error for Refusal {}
