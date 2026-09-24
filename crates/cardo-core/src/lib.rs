//! Typed, product-neutral authored-state and registration mechanisms.
//!
//! This crate deliberately contains no product operation names, domain
//! identifiers, rendering concepts, or facade dependency. Products contribute
//! their closed vocabulary and typed candidate behaviour at composition.

pub mod document;
pub mod doms;
pub mod persist;
pub mod registry;
pub mod schema;

pub use document::{
    CommitStore, CoreDomain, CoreEdit, Document, Domain, FenceForm, HistoryPolicy, Origin, Receipt,
    ReceiptKind, Stage,
};
pub use persist::{FileStore, Format};
pub use registry::{
    Context, EditKindDeclaration, Entry, ErrorDeclaration, HierarchyDeclaration, HierarchyOnDelete,
    Layer, NamedSchema, NodeFamilyDeclaration, NodeTypeDeclaration, OperationDeclaration,
    PortDeclaration, ProviderDeclarations, Registry, RegistrySnapshot, SortKey,
};
pub use schema::{Schema, Violation};

use serde::{Deserialize, Serialize};
use std::fmt;

/// The whole-document fence payload for the document API and derived work.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WholeDocumentFence {
    pub document_id: String,
    pub session: String,
    pub revision: u64,
}

/// A write's premise, tagged on the wire so node-scoped predicates can be
/// added as another variant without breaking clients (spec §4.1).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Fence {
    WholeDocument(WholeDocumentFence),
}

/// What a write targets. There is no fence-less variant: in-process clients
/// say `current` explicitly and the receipt records where the edit landed.
/// Wire form: `"current"` or `{"fence": {"kind": "whole_document", ...}}`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Target {
    Current,
    Fence(Fence),
}

impl From<WholeDocumentFence> for Target {
    fn from(fence: WholeDocumentFence) -> Self {
        Self::Fence(Fence::WholeDocument(fence))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Refusal {
    UnknownDeclaration {
        family: &'static str,
        name: String,
    },
    /// A provider's enable, reload or disable was refused as a whole.
    ActivationRefused {
        provider: String,
        violations: Vec<Violation>,
    },
    /// Values failed their declared schemas; each violation names its field.
    SchemaRefused {
        violations: Vec<Violation>,
    },
    InvalidCandidate {
        rule: String,
        message: String,
    },
    /// The Document guard refused: a stale fence, a moved registry
    /// generation, pending extension checks, history, trial or store.
    Guard {
        rule: &'static str,
        message: String,
    },
    /// A durable write failed (the destination is unchanged), or a saved
    /// file could not be read or decoded.
    Persistence {
        rule: &'static str,
        message: String,
    },
}

impl Refusal {
    pub fn invalid(rule: impl Into<String>, message: impl Into<String>) -> Self {
        Self::InvalidCandidate {
            rule: rule.into(),
            message: message.into(),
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
            Self::InvalidCandidate { rule, message } => write!(f, "{rule}: {message}"),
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
