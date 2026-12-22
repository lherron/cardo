//! The Registry (spec §3.1) and the Context (§3.2).
//!
//! The Registry is data: declarations and the provider that owns each one. It
//! runs nothing. Rust providers declare statically; extensions declare the same
//! [`ProviderDeclarations`] as JSON when activated. Every enable, reload or
//! disable composes all providers into a new immutable snapshot at a higher
//! generation. A refused change leaves the current snapshot untouched, so a
//! provider is never partly registered.

use crate::Refusal;
use crate::schema::{DeclaredReference, Schema, Targets, Violation};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

mod declarations;
mod snapshot;

pub use declarations::{
    AttachTransport, Attachable, CheckDeclaration, EditKindDeclaration, ErrorDeclaration,
    GuideDeclaration, HierarchyDeclaration, HierarchyOnDelete, HintSort, INGEST_CURSOR_TYPE,
    IdempotencyDeclaration, NamedSchema, NodeEdits, NodeFamilyDeclaration, NodeTypeDeclaration,
    NodeTypeHints, OperationDeclaration, OperationEffect, OperationExample, OperationFences,
    OperationKind, PortDeclaration, ProviderDeclarations, RESERVED_TYPE_PREFIX, SortDirection,
    SortKey, SourceDeclaration, undescribed_arguments,
};
pub use snapshot::{Entry, Layer, RegistrySnapshot};

fn violation(path: &str, rule: &'static str, message: impl Into<String>) -> Violation {
    Violation::new(path, rule, message)
}

/// The set of active providers and the current composed snapshot.
#[derive(Clone, Debug, Default)]
pub struct Registry {
    providers: BTreeMap<String, ProviderDeclarations>,
    /// Providers composed into generation 0, such as the runtime's own
    /// `cardo.` types. They cannot be reloaded or disabled.
    base: BTreeSet<String>,
    current: Arc<RegistrySnapshot>,
}

impl Registry {
    /// An empty registry at generation 0.
    pub fn new() -> Self {
        Self::default()
    }

    /// A registry whose generation 0 already holds `base`, which may declare
    /// reserved `cardo.` types. The first enable is still generation 1.
    pub fn with_base(base: Vec<ProviderDeclarations>) -> Result<Self, Refusal> {
        let mut registry = Self::default();
        for declarations in &base {
            let violations = declarations.check();
            if !violations.is_empty() {
                return Err(refused(&declarations.provider, violations));
            }
        }
        let snapshot = RegistrySnapshot::compose(&base, 0)
            .map_err(|violations| refused("base", violations))?;
        for declarations in base {
            registry.base.insert(declarations.provider.clone());
            registry
                .providers
                .insert(declarations.provider.clone(), declarations);
        }
        registry.install(snapshot);
        Ok(registry)
    }

    /// The current composed snapshot. A later change makes a new one and leaves this
    /// one as it is.
    pub fn snapshot(&self) -> Arc<RegistrySnapshot> {
        self.current.clone()
    }

    /// The current snapshot's generation.
    pub fn generation(&self) -> u64 {
        self.current.generation()
    }

    /// A [`Context`] over the current snapshot, with no caller.
    pub fn context(&self) -> Context {
        Context::new(self.current.clone())
    }

    /// Activates a provider that is not active yet. A provider may not
    /// declare a type under the reserved `cardo.` prefix.
    pub fn enable(
        &mut self,
        declarations: ProviderDeclarations,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        reserved_types(&declarations)?;
        self.enable_reserved(declarations)
    }

    /// Activates declarations and their host-supplied directory atomically.
    /// The host canonicalizes and checks the directory; core performs no IO.
    pub fn enable_with_directory(
        &mut self,
        declarations: ProviderDeclarations,
        directory: Option<PathBuf>,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        reserved_types(&declarations)?;
        self.enable_inner(declarations, directory)
    }

    /// `enable` for cardo's own runtime, which may declare `cardo.` types.
    /// Never reachable from a wire or extension declaration.
    pub fn enable_reserved(
        &mut self,
        declarations: ProviderDeclarations,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        self.enable_inner(declarations, None)
    }

    fn enable_inner(
        &mut self,
        declarations: ProviderDeclarations,
        directory: Option<PathBuf>,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        if self.providers.contains_key(&declarations.provider) {
            return Err(refused(
                &declarations.provider,
                vec![violation(
                    "provider",
                    "already_enabled",
                    "the provider is active; reload it instead",
                )],
            ));
        }
        self.activate(declarations, directory)
    }

    /// Replaces an active provider's declarations.
    pub fn reload(
        &mut self,
        declarations: ProviderDeclarations,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        self.reload_with_directory(declarations, None)
    }

    /// Replaces declarations and optionally their host-admitted directory.
    /// `None` preserves the active origin in the new generation.
    pub fn reload_with_directory(
        &mut self,
        declarations: ProviderDeclarations,
        directory: Option<PathBuf>,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        reserved_types(&declarations)?;
        if !self.providers.contains_key(&declarations.provider) {
            return Err(not_enabled(&declarations.provider));
        }
        self.unless_base(&declarations.provider)?;
        self.activate(declarations, directory)
    }

    /// Removes a provider. Refused if another provider depends on it.
    pub fn disable(&mut self, provider: &str) -> Result<Arc<RegistrySnapshot>, Refusal> {
        if !self.providers.contains_key(provider) {
            return Err(not_enabled(provider));
        }
        self.unless_base(provider)?;
        let remaining = self.providers.values().filter(|p| p.provider != provider);
        let mut snapshot = RegistrySnapshot::compose(remaining, self.generation() + 1)
            .map_err(|violations| refused(provider, violations))?;
        snapshot.provider_directories = self.current.provider_directories.clone();
        snapshot.provider_directories.remove(provider);
        self.providers.remove(provider);
        Ok(self.install(snapshot))
    }

    fn activate(
        &mut self,
        declarations: ProviderDeclarations,
        directory: Option<PathBuf>,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        let violations = declarations.check();
        if !violations.is_empty() {
            return Err(refused(&declarations.provider, violations));
        }
        // The activating provider composes last, so a collision names it.
        let others = self
            .providers
            .values()
            .filter(|p| p.provider != declarations.provider);
        let mut snapshot = RegistrySnapshot::compose(
            others.chain(std::iter::once(&declarations)),
            self.generation() + 1,
        )
        .map_err(|violations| refused(&declarations.provider, violations))?;
        snapshot.provider_directories = self.current.provider_directories.clone();
        if let Some(directory) = directory {
            snapshot
                .provider_directories
                .insert(declarations.provider.clone(), directory);
        }
        self.providers
            .insert(declarations.provider.clone(), declarations);
        Ok(self.install(snapshot))
    }

    fn unless_base(&self, provider: &str) -> Result<(), Refusal> {
        if self.base.contains(provider) {
            return Err(refused(
                provider,
                vec![violation(
                    "provider",
                    "reserved_provider",
                    "a base provider belongs to the runtime",
                )],
            ));
        }
        Ok(())
    }

    fn install(&mut self, snapshot: RegistrySnapshot) -> Arc<RegistrySnapshot> {
        self.current = Arc::new(snapshot);
        self.current.clone()
    }
}

fn refused(provider: &str, violations: Vec<Violation>) -> Refusal {
    Refusal::ActivationRefused {
        provider: provider.into(),
        violations,
    }
}

fn reserved_types(declarations: &ProviderDeclarations) -> Result<(), Refusal> {
    let violations: Vec<_> = declarations
        .node_types
        .iter()
        .filter(|node_type| node_type.name.starts_with(RESERVED_TYPE_PREFIX))
        .map(|node_type| {
            violation(
                &format!("node_type:{}", node_type.name),
                "reserved_name",
                format!("the {RESERVED_TYPE_PREFIX:?} type prefix belongs to cardo"),
            )
        })
        .collect();
    if violations.is_empty() {
        Ok(())
    } else {
        Err(refused(&declarations.provider, violations))
    }
}

fn not_enabled(provider: &str) -> Refusal {
    refused(
        provider,
        vec![violation(
            "provider",
            "not_enabled",
            "the provider is not active",
        )],
    )
}

/// The immutable Registry snapshot handed to every rules call (§3.2).
#[derive(Clone, Debug, Default)]
pub struct Context {
    /// Opaque identity admitted by the host for this call.
    pub caller: Option<Value>,
    snapshot: Arc<RegistrySnapshot>,
}

impl Context {
    /// A context over `snapshot`, with no caller.
    pub fn new(snapshot: Arc<RegistrySnapshot>) -> Self {
        Self {
            snapshot,
            caller: None,
        }
    }
    /// The snapshot's registry generation.
    pub fn generation(&self) -> u64 {
        self.snapshot.generation()
    }
    /// The snapshot's declarations.
    pub fn registry(&self) -> &RegistrySnapshot {
        &self.snapshot
    }
    /// The shared snapshot itself, for a holder that outlives this context.
    pub fn snapshot(&self) -> &Arc<RegistrySnapshot> {
        &self.snapshot
    }
}
