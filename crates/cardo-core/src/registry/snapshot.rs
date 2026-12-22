//! Immutable catalogue and cross-provider composition at one generation.

use super::*;

/// One declaration and the provider that owns it (its handler identity).
#[derive(Clone, Debug, PartialEq)]
pub struct Entry<T> {
    /// The name of the provider that declared it.
    pub provider: String,
    /// The declaration as the provider gave it.
    pub declaration: T,
}

/// Which layer of a node a reference field lives in.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Layer {
    /// The object described by the type's node family.
    DomainAttributes,
    /// The object described by the type's payload schema.
    Payload,
}

/// An immutable composed Registry at one generation. Share it through `Arc`.
#[derive(Clone, Debug, Default)]
pub struct RegistrySnapshot {
    generation: u64,
    providers: BTreeMap<String, String>,
    provider_metadata: BTreeMap<String, Map<String, Value>>,
    provider_modules: BTreeMap<String, String>,
    pub(super) provider_directories: BTreeMap<String, PathBuf>,
    checks: BTreeMap<String, Entry<CheckDeclaration>>,
    node_families: BTreeMap<String, Entry<NodeFamilyDeclaration>>,
    node_types: BTreeMap<String, Entry<NodeTypeDeclaration>>,
    hierarchies: BTreeMap<String, Entry<HierarchyDeclaration>>,
    edit_kinds: BTreeMap<String, Entry<EditKindDeclaration>>,
    operations: BTreeMap<String, Entry<OperationDeclaration>>,
    errors: BTreeMap<String, Entry<ErrorDeclaration>>,
    ports: BTreeMap<String, Entry<PortDeclaration>>,
    families: BTreeMap<String, BTreeMap<String, Entry<NamedSchema>>>,
    guides: BTreeMap<String, Entry<GuideDeclaration>>,
}

fn require<'a, T>(
    map: &'a BTreeMap<String, Entry<T>>,
    family: &'static str,
    name: &str,
) -> Result<&'a Entry<T>, Refusal> {
    map.get(name).ok_or_else(|| Refusal::UnknownDeclaration {
        family,
        name: name.into(),
    })
}

impl RegistrySnapshot {
    /// The generation this snapshot was composed at.
    pub fn generation(&self) -> u64 {
        self.generation
    }
    /// Provider name to provider version.
    pub fn providers(&self) -> &BTreeMap<String, String> {
        &self.providers
    }
    /// Metadata keyed by the loaded provider's identity.
    pub fn provider_metadata(&self) -> &BTreeMap<String, Map<String, Value>> {
        &self.provider_metadata
    }
    /// The module each module-provided provider names, by provider.
    pub fn provider_modules(&self) -> &BTreeMap<String, String> {
        &self.provider_modules
    }
    /// The loader-admitted canonical directory for this exact provider identity.
    /// Static, absent and disabled providers have no directory origin. The path
    /// belongs to this immutable generation; it does not snapshot resource files.
    pub fn provider_directory(&self, provider: &str) -> Option<&Path> {
        self.provider_directories
            .get(provider)
            .map(PathBuf::as_path)
    }
    /// Checks by name.
    pub fn checks(&self) -> &BTreeMap<String, Entry<CheckDeclaration>> {
        &self.checks
    }
    /// The read-only Python registry projection, sent once per generation.
    pub fn to_json(&self) -> Value {
        let providers: Map<String, Value> = self.providers.iter().map(|(name, version)| {
            let types: Map<String, Value> = self.node_types.iter()
                .filter(|(_, entry)| &entry.provider == name)
                .map(|(name, entry)| {
                    let mut declaration = serde_json::to_value(&entry.declaration).expect("type declaration");
                    declaration["metadata"] = serde_json::json!(entry.declaration.metadata.clone().unwrap_or_default());
                    (name.clone(), declaration)
                })
                .collect();
            (name.clone(), serde_json::json!({"identity":name,"version":version,
                "metadata":self.provider_metadata.get(name).cloned().unwrap_or_default(),"types":types}))
        }).collect();
        serde_json::json!({"generation":self.generation,"providers":providers})
    }
    /// Node families by name.
    pub fn node_families(&self) -> &BTreeMap<String, Entry<NodeFamilyDeclaration>> {
        &self.node_families
    }
    /// Node types by name.
    pub fn node_types(&self) -> &BTreeMap<String, Entry<NodeTypeDeclaration>> {
        &self.node_types
    }
    /// Hierarchies by name.
    pub fn hierarchies(&self) -> &BTreeMap<String, Entry<HierarchyDeclaration>> {
        &self.hierarchies
    }
    /// Edit kinds by name.
    pub fn edit_kinds(&self) -> &BTreeMap<String, Entry<EditKindDeclaration>> {
        &self.edit_kinds
    }
    /// Operations by name.
    pub fn operations(&self) -> &BTreeMap<String, Entry<OperationDeclaration>> {
        &self.operations
    }
    /// Declared refusal codes, by code.
    pub fn errors(&self) -> &BTreeMap<String, Entry<ErrorDeclaration>> {
        &self.errors
    }
    /// Provider-level ports by name. Ports of a node type are in its declaration.
    pub fn ports(&self) -> &BTreeMap<String, Entry<PortDeclaration>> {
        &self.ports
    }
    /// Provider-defined families: family name, then entry name.
    pub fn families(&self) -> &BTreeMap<String, BTreeMap<String, Entry<NamedSchema>>> {
        &self.families
    }
    /// Guides by name.
    pub fn guides(&self) -> &BTreeMap<String, Entry<GuideDeclaration>> {
        &self.guides
    }

    /// The type only if this snapshot interprets exactly `schema_version`.
    /// `None` means a node of this type and version is unavailable content.
    pub fn node_type(
        &self,
        name: &str,
        schema_version: u64,
    ) -> Option<&Entry<NodeTypeDeclaration>> {
        self.node_types
            .get(name)
            .filter(|entry| entry.declaration.schema_version == schema_version)
    }

    /// The node type of this name, or an `UnknownDeclaration` refusal.
    pub fn require_node_type(&self, name: &str) -> Result<&Entry<NodeTypeDeclaration>, Refusal> {
        require(&self.node_types, "node_type", name)
    }
    /// The hierarchy of this name, or an `UnknownDeclaration` refusal.
    pub fn require_hierarchy(&self, name: &str) -> Result<&Entry<HierarchyDeclaration>, Refusal> {
        require(&self.hierarchies, "hierarchy", name)
    }
    /// The edit kind of this name, or an `UnknownDeclaration` refusal.
    pub fn require_edit_kind(&self, name: &str) -> Result<&Entry<EditKindDeclaration>, Refusal> {
        require(&self.edit_kinds, "edit_kind", name)
    }
    /// The operation of this name, or an `UnknownDeclaration` refusal.
    pub fn require_operation(&self, name: &str) -> Result<&Entry<OperationDeclaration>, Refusal> {
        require(&self.operations, "operation", name)
    }
    /// The declared refusal code, or an `UnknownDeclaration` refusal.
    pub fn require_error(&self, code: &str) -> Result<&Entry<ErrorDeclaration>, Refusal> {
        require(&self.errors, "error", code)
    }
    /// The provider-level port of this name, or an `UnknownDeclaration` refusal.
    pub fn require_port(&self, name: &str) -> Result<&Entry<PortDeclaration>, Refusal> {
        require(&self.ports, "port", name)
    }
    /// One entry of a provider-defined family, or an `UnknownDeclaration` refusal.
    pub fn require_family_entry(
        &self,
        family: &str,
        name: &str,
    ) -> Result<&Entry<NamedSchema>, Refusal> {
        self.families
            .get(family)
            .and_then(|entries| entries.get(name))
            .ok_or_else(|| Refusal::UnknownDeclaration {
                family: "family_entry",
                name: format!("{family}.{name}"),
            })
    }

    /// The domain-attribute schema of a node type, through its family.
    pub fn domain_attributes(&self, node_type: &str) -> Option<&Schema> {
        let family = self
            .node_types
            .get(node_type)?
            .declaration
            .family
            .as_ref()?;
        Some(
            &self
                .node_families
                .get(family)?
                .declaration
                .domain_attributes,
        )
    }

    /// Every declared reference field of a node type, in both layers.
    pub fn reference_fields(&self, node_type: &str) -> Option<Vec<(Layer, DeclaredReference<'_>)>> {
        let entry = self.node_types.get(node_type)?;
        let mut out = Vec::new();
        if let Some(schema) = self.domain_attributes(node_type) {
            out.extend(
                schema
                    .declared_references()
                    .into_iter()
                    .map(|field| (Layer::DomainAttributes, field)),
            );
        }
        out.extend(
            entry
                .declaration
                .payload
                .declared_references()
                .into_iter()
                .map(|field| (Layer::Payload, field)),
        );
        Some(out)
    }

    /// Checks one node's two schema-described layers. Refusals name
    /// `node_id.field`. An absent domain-attribute value checks as `{}`.
    pub fn check_node(
        &self,
        node_id: &str,
        type_name: &str,
        schema_version: u64,
        payload: &Value,
        domain_attributes: Option<&Value>,
    ) -> Result<(), Refusal> {
        let entry = self.node_type(type_name, schema_version).ok_or_else(|| {
            Refusal::UnknownDeclaration {
                family: "node_type",
                name: format!("{type_name}@{schema_version}"),
            }
        })?;
        let mut violations = Vec::new();
        if let Err(found) = entry.declaration.payload.check(payload, node_id) {
            violations.extend(found);
        }
        let empty = Value::Object(Map::new());
        match (self.domain_attributes(type_name), domain_attributes) {
            (Some(schema), value) => {
                if let Err(found) = schema.check(value.unwrap_or(&empty), node_id) {
                    violations.extend(found);
                }
            }
            (None, Some(value)) if value.as_object().is_none_or(|map| !map.is_empty()) => {
                violations.push(violation(
                    node_id,
                    "unknown_field",
                    format!("type {type_name:?} declares no domain attributes"),
                ));
            }
            (None, _) => {}
        }
        if violations.is_empty() {
            Ok(())
        } else {
            Err(Refusal::SchemaRefused { violations })
        }
    }

    pub(super) fn compose<'a>(
        providers: impl IntoIterator<Item = &'a ProviderDeclarations>,
        generation: u64,
    ) -> Result<Self, Vec<Violation>> {
        let mut snapshot = Self {
            generation,
            ..Self::default()
        };
        let mut out = Vec::new();
        for declarations in providers {
            let provider = &declarations.provider;
            snapshot
                .providers
                .insert(provider.clone(), declarations.version.clone());
            let s = &mut snapshot;
            for item in &declarations.node_families {
                insert(
                    &mut s.node_families,
                    "node_family",
                    &item.name,
                    provider,
                    item,
                    &mut out,
                );
            }
            if let Some(metadata) = &declarations.metadata {
                s.provider_metadata
                    .insert(provider.clone(), metadata.clone());
            }
            if let Some(module) = &declarations.module {
                s.provider_modules.insert(provider.clone(), module.clone());
            }
            for item in &declarations.checks {
                insert(&mut s.checks, "check", &item.name, provider, item, &mut out);
            }
            for item in &declarations.node_types {
                insert(
                    &mut s.node_types,
                    "node_type",
                    &item.name,
                    provider,
                    item,
                    &mut out,
                );
            }
            for item in &declarations.hierarchies {
                insert(
                    &mut s.hierarchies,
                    "hierarchy",
                    &item.name,
                    provider,
                    item,
                    &mut out,
                );
            }
            for item in &declarations.edit_kinds {
                insert(
                    &mut s.edit_kinds,
                    "edit_kind",
                    &item.name,
                    provider,
                    item,
                    &mut out,
                );
            }
            for item in &declarations.operations {
                insert(
                    &mut s.operations,
                    "operation",
                    &item.name,
                    provider,
                    item,
                    &mut out,
                );
            }
            for item in &declarations.errors {
                insert(&mut s.errors, "error", &item.code, provider, item, &mut out);
            }
            for item in &declarations.guides {
                insert(&mut s.guides, "guide", &item.name, provider, item, &mut out);
            }
            for item in &declarations.ports {
                insert(&mut s.ports, "port", &item.name, provider, item, &mut out);
            }
            for (family, entries) in &declarations.families {
                let map = s.families.entry(family.clone()).or_default();
                for item in entries {
                    insert(map, family, &item.name, provider, item, &mut out);
                }
            }
        }
        let mut replacements = BTreeMap::new();
        for (name, entry) in &snapshot.operations {
            for old in &entry.declaration.replaces {
                let path = format!("operation:{name}.replaces");
                if old.trim().is_empty() || snapshot.operations.contains_key(old) {
                    out.push(violation(
                        &path,
                        "replacement_live",
                        format!(
                            "{old:?} must be a retired operation name, not a live or blank name"
                        ),
                    ));
                }
                if let Some(other) = replacements.insert(old, name) {
                    out.push(violation(
                        &path,
                        "replacement_duplicate",
                        format!("{old:?} is replaced by both {other:?} and {name:?}"),
                    ));
                }
            }
        }
        for (name, entry) in &snapshot.node_types {
            let path = format!("node_type:{name}");
            if let Some(family) = &entry.declaration.family
                && !snapshot.node_families.contains_key(family)
            {
                out.push(violation(
                    &format!("{path}.family"),
                    "unknown_node_family",
                    format!(
                        "provider {:?} names absent node family {family:?}",
                        entry.provider
                    ),
                ));
            }
            let natural_key = &entry.declaration.natural_key;
            for (index, field) in natural_key.iter().enumerate() {
                if natural_key[..index].contains(field) {
                    out.push(violation(
                        &format!("{path}.natural_key"),
                        "natural_key_field",
                        format!("key field {field:?} is repeated"),
                    ));
                    continue;
                }
                let payload = object_field(&entry.declaration.payload, field);
                let domain = snapshot
                    .domain_attributes(name)
                    .and_then(|schema| object_field(schema, field));
                let rule = match (payload, domain) {
                    (Some(_), Some(_)) => Some((
                        "natural_key_ambiguous",
                        "is a payload and a domain-attribute field",
                    )),
                    (None, None) => Some(("natural_key_field", "is not a declared field")),
                    (Some(schema), None) | (None, Some(schema)) if !key_kind(schema) => Some((
                        "natural_key_field",
                        "is not a string, integer, enum or boolean field",
                    )),
                    _ => None,
                };
                if let Some((rule, message)) = rule {
                    out.push(violation(
                        &format!("{path}.natural_key"),
                        rule,
                        format!("key field {field:?} {message}"),
                    ));
                }
            }
            if let Some(attribute) = &entry.declaration.live_until {
                let declared = snapshot
                    .domain_attributes(name)
                    .and_then(|schema| object_field(schema, attribute));
                let rule = if !entry.declaration.observation {
                    Some("only an observation type declares live_until".to_string())
                } else if !matches!(declared, Some(Schema::String(_))) {
                    Some(format!(
                        "live_until names {attribute:?}, which is not a string domain attribute"
                    ))
                } else {
                    None
                };
                if let Some(message) = rule {
                    out.push(violation(
                        &format!("{path}.live_until"),
                        "live_until_attribute",
                        message,
                    ));
                }
            }
            if entry.declaration.edits == NodeEdits::Generic
                && (entry.declaration.observation || name.starts_with(RESERVED_TYPE_PREFIX))
            {
                out.push(violation(
                    &format!("{path}.edits"),
                    "generic_edits_reserved",
                    format!("{name:?} is an observation or cardo type; its edits are domain_only"),
                ));
            }
            if let Some(attachable) = &entry.declaration.attachable {
                if attachable.transport != AttachTransport::TmuxAttach {
                    out.push(violation(
                        &format!("{path}.attachable.transport"),
                        "transport_unsupported",
                        "only tmux-attach is served in phase 3",
                    ));
                }
                for (index, field) in attachable.fence.iter().enumerate() {
                    if object_path(&entry.declaration.payload, field).is_none() {
                        out.push(violation(
                            &format!("{path}.attachable.fence[{index}]"),
                            "attach_fence_field",
                            format!("fence field {field:?} is not a declared payload field"),
                        ));
                    }
                }
            }
            for (at, field) in entry.declaration.hints.located_fields() {
                let declared = match field.strip_prefix("domain.") {
                    Some(path) => snapshot
                        .domain_attributes(name)
                        .and_then(|schema| object_path(schema, path)),
                    None => object_path(&entry.declaration.payload, field),
                };
                if declared.is_none() {
                    out.push(violation(
                        &format!("{path}.hints.{at}"),
                        "hint_field",
                        format!("hint field {field:?} is not a declared field"),
                    ));
                }
            }
            for hierarchy in entry.declaration.parents.keys() {
                if !snapshot.hierarchies.contains_key(hierarchy) {
                    out.push(violation(
                        &format!("{path}.parents.{hierarchy}"),
                        "unknown_hierarchy",
                        format!(
                            "provider {:?} names absent hierarchy {hierarchy:?}",
                            entry.provider
                        ),
                    ));
                }
            }
        }
        for (name, entry) in &snapshot.operations {
            snapshot.check_ingest_writes(name, &entry.declaration, &mut out);
            if entry.declaration.holds && !entry.declaration.kind.is_command() {
                out.push(violation(
                    &format!("operation:{name}.holds"),
                    "holds_kind",
                    "only a command operation may hold its answer",
                ));
            }
            let d = &entry.declaration;
            if d.long {
                if d.effect.is_write() && d.fences != OperationFences::None {
                    out.push(violation(&format!("operation:{name}"), "long_write", "a long operation must be a read or unfenced; call a short write through ctx.app"));
                }
                if !d.holds
                    || !d.timeout.is_some_and(|v| {
                        std::time::Duration::try_from_secs_f64(v).is_ok_and(|d| !d.is_zero())
                    })
                {
                    out.push(violation(&format!("operation:{name}"), "invalid_timeout", "a long operation requires holds: true and a positive finite timeout in seconds"));
                }
            } else if d.timeout.is_some() {
                out.push(violation(
                    &format!("operation:{name}.timeout"),
                    "invalid_timeout",
                    "timeout requires long: true",
                ));
            }
            check_idempotency(name, d, &mut out);
        }
        if out.is_empty() {
            Ok(snapshot)
        } else {
            Err(out)
        }
    }

    /// An ingest operation's `writes` name keyed types with a string `source`
    /// domain attribute; a command writes no declared set.
    fn check_ingest_writes(
        &self,
        name: &str,
        operation: &OperationDeclaration,
        out: &mut Vec<Violation>,
    ) {
        let path = format!("operation:{name}.writes");
        if operation.kind.is_command() {
            if operation.reports_catch_up {
                out.push(violation(
                    &format!("operation:{name}.reports_catch_up"),
                    "operation_reports_catch_up",
                    "only an ingest operation reports catch-up",
                ));
            }
            if operation.source.is_some() {
                out.push(violation(
                    &format!("operation:{name}.source"),
                    "operation_source",
                    "only an ingest operation declares a source",
                ));
            }
            if !operation.writes.is_empty() {
                out.push(violation(
                    &path,
                    "operation_writes",
                    "only an ingest operation declares the node types it writes",
                ));
            }
            return;
        }
        if operation
            .source
            .as_ref()
            .is_some_and(|source| source.entry.trim().is_empty())
        {
            out.push(violation(
                &format!("operation:{name}.source.entry"),
                "blank_name",
                "source entry is blank",
            ));
        }
        if operation.writes.is_empty() {
            out.push(violation(
                &path,
                "operation_writes",
                "an ingest operation declares the node types it writes",
            ));
        }
        for written in &operation.writes {
            let Some(node_type) = self.node_types.get(written) else {
                out.push(violation(
                    &path,
                    "unknown_node_type",
                    format!("{written:?} is not a declared node type"),
                ));
                continue;
            };
            if node_type.declaration.natural_key.is_empty() {
                out.push(violation(
                    &path,
                    "natural_key_required",
                    format!("{written:?} declares no natural key to upsert by"),
                ));
            }
            let source = self
                .domain_attributes(written)
                .and_then(|schema| object_field(schema, "source"));
            if !matches!(source, Some(Schema::String(_))) {
                out.push(violation(
                    &path,
                    "ingest_source_attribute",
                    format!(
                        "{written:?} declares no string `source` domain attribute for the \
                         runtime to stamp with the binding"
                    ),
                ));
            }
        }
    }
}

fn object_field<'a>(schema: &'a Schema, field: &str) -> Option<&'a Schema> {
    match schema {
        Schema::Object(object) => object.fields.get(field),
        _ => None,
    }
}

/// An idempotent operation keys calls by a top-level string input field;
/// ingest runs are not client calls (`docs/cardo-wire-v3.md` §16).
fn check_idempotency(name: &str, operation: &OperationDeclaration, out: &mut Vec<Violation>) {
    let Some(idempotency) = &operation.idempotency else {
        return;
    };
    let path = format!("operation:{name}.idempotency");
    if !operation.kind.is_command() {
        out.push(violation(
            &path,
            "idempotency_kind",
            "only a command operation declares idempotency",
        ));
    }
    if idempotency.field.contains('.')
        || !matches!(
            object_field(&operation.input, &idempotency.field),
            Some(Schema::String(_))
        )
    {
        out.push(violation(
            &format!("{path}.field"),
            "idempotency_field",
            format!(
                "key field {:?} is not a top-level string input field",
                idempotency.field
            ),
        ));
    }
    if idempotency.horizon_s == 0 {
        out.push(violation(
            &format!("{path}.horizon_s"),
            "idempotency_field",
            "horizon_s is at least 1",
        ));
    }
}

/// A dotted path through nested object schemas.
fn object_path<'a>(schema: &'a Schema, path: &str) -> Option<&'a Schema> {
    path.split('.')
        .try_fold(schema, |schema, field| object_field(schema, field))
}

fn key_kind(schema: &Schema) -> bool {
    matches!(
        schema,
        Schema::String(_) | Schema::Integer(_) | Schema::Enum(_) | Schema::Boolean(_)
    )
}

fn insert<T: Clone>(
    map: &mut BTreeMap<String, Entry<T>>,
    family: &str,
    name: &str,
    provider: &str,
    declaration: &T,
    out: &mut Vec<Violation>,
) {
    if let Some(existing) = map.get(name) {
        out.push(violation(
            &format!("{family}:{name}"),
            "collision",
            format!(
                "provider {provider:?} collides with provider {:?}",
                existing.provider
            ),
        ));
        return;
    }
    map.insert(
        name.into(),
        Entry {
            provider: provider.into(),
            declaration: declaration.clone(),
        },
    );
}
