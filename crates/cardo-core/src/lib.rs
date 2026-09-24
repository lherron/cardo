//! Typed, product-neutral authored-state and registration mechanisms.
//!
//! This crate deliberately contains no product operation names, domain
//! identifiers, rendering concepts, or facade dependency. Products contribute
//! their closed vocabulary and typed candidate behaviour at composition.

pub mod doms;
pub mod registry;
pub mod schema;

pub use registry::{
    Context, EditKindDeclaration, Entry, ErrorDeclaration, HierarchyDeclaration, HierarchyOnDelete,
    Layer, NamedSchema, NodeFamilyDeclaration, NodeTypeDeclaration, OperationDeclaration,
    PortDeclaration, ProviderDeclarations, Registry, RegistrySnapshot, SortKey,
};
pub use schema::{Schema, Violation};

use std::fmt;

/// The whole-document fence payload for the document API and derived work.
/// A tagged fence can wrap this value when node-scoped predicates are built.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WholeDocumentFence {
    pub document_id: String,
    pub session: String,
    pub revision: u64,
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
