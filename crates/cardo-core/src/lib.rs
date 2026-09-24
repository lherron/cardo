//! Typed, product-neutral authored-state and registration mechanisms.
//!
//! This crate deliberately contains no product operation names, domain
//! identifiers, rendering concepts, or facade dependency. Products contribute
//! their closed vocabulary and typed candidate behaviour at composition.

use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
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
    EmptyDeclaration { family: &'static str },
    DuplicateDeclaration { family: &'static str, name: String },
    UnknownDeclaration { family: &'static str, name: String },
    InvalidCandidate { rule: String, message: String },
    RecordAlreadyExists { record_id: String },
    RecordMissing { record_id: String },
    GroupAlreadyExists { group_id: String },
    GroupMissing { group_id: String },
    BindingMissing { record_id: String, binding: String },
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
            Self::EmptyDeclaration { family } => write!(f, "{family} declaration has no name"),
            Self::DuplicateDeclaration { family, name } => {
                write!(f, "duplicate {family} declaration {name:?}")
            }
            Self::UnknownDeclaration { family, name } => {
                write!(f, "unknown {family} declaration {name:?}")
            }
            Self::InvalidCandidate { rule, message } => write!(f, "{rule}: {message}"),
            Self::RecordAlreadyExists { record_id } => {
                write!(f, "record {record_id:?} already exists")
            }
            Self::RecordMissing { record_id } => write!(f, "record {record_id:?} does not exist"),
            Self::GroupAlreadyExists { group_id } => write!(f, "group {group_id:?} already exists"),
            Self::GroupMissing { group_id } => write!(f, "group {group_id:?} does not exist"),
            Self::BindingMissing { record_id, binding } => {
                write!(f, "binding {binding:?} is absent on record {record_id:?}")
            }
        }
    }
}

impl std::error::Error for Refusal {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Reparented {
    Handled { family: &'static str },
    NotMine,
}

/// The only product-defined authority supplied to the neutral transaction
/// engine. It has neither a commit nor a history hook.
pub trait DomainModel: Sized + 'static {
    type Record: Clone + Send + Sync + Default + fmt::Debug;
    type State: Clone + Send + Sync + Default + fmt::Debug;
    type Edit: Clone + Send + Sync + fmt::Debug;

    /// Closed fields allowed on a create-record compatibility request.
    fn record_fields() -> &'static [&'static str];
    fn decode_record(fields: &Map<String, Value>) -> Result<Self::Record, Refusal>;
    fn reparent(
        state: &mut Self::State,
        node_id: &str,
        parent: Option<&str>,
        next_revision: u64,
    ) -> Result<Reparented, Refusal>;
    fn node_families() -> &'static [&'static str];
    fn decode_edit(kind: &str, wire: &Value) -> Result<Option<Self::Edit>, Refusal>;
    fn apply_edit(
        candidate: &mut CandidateState<Self>,
        edit: &Self::Edit,
        context: &mut EditContext,
    ) -> Result<(), Refusal>;
    /// This is called once for every staged batch, trial, and load, including
    /// a batch made entirely of `CoreEdit` values.
    fn validate_candidate(
        view: CandidateView<'_, Self>,
        changes: &ChangeSet,
    ) -> Result<(), Refusal>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Binding {
    pub source_record: String,
    pub source_port: String,
}

#[derive(Debug)]
pub struct AuthoredRecord<M: DomainModel> {
    pub record_id: String,
    pub type_name: String,
    pub display_name: String,
    pub parent_group: Option<String>,
    pub bindings: BTreeMap<String, Binding>,
    /// The schema-admitted authored fields. This is retained data, not a
    /// product extension bag: domain-specific create fields decode to
    /// `M::Record` before a candidate is staged.
    pub payload: Map<String, Value>,
    pub schema_version: u64,
    pub provider: String,
    pub provider_version: String,
    pub created_revision: u64,
    pub updated_revision: u64,
    pub domain: M::Record,
}

impl<M: DomainModel> Clone for AuthoredRecord<M> {
    fn clone(&self) -> Self {
        Self {
            record_id: self.record_id.clone(),
            type_name: self.type_name.clone(),
            display_name: self.display_name.clone(),
            parent_group: self.parent_group.clone(),
            bindings: self.bindings.clone(),
            payload: self.payload.clone(),
            schema_version: self.schema_version,
            provider: self.provider.clone(),
            provider_version: self.provider_version.clone(),
            created_revision: self.created_revision,
            updated_revision: self.updated_revision,
            domain: self.domain.clone(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Group {
    pub group_id: String,
    pub display_name: String,
    pub parent_group: Option<String>,
    pub created_revision: u64,
    pub updated_revision: u64,
}

#[derive(Debug)]
pub struct CandidateState<M: DomainModel> {
    pub records: BTreeMap<String, AuthoredRecord<M>>,
    pub groups: BTreeMap<String, Group>,
    pub domain: M::State,
}

impl<M: DomainModel> Clone for CandidateState<M> {
    fn clone(&self) -> Self {
        Self {
            records: self.records.clone(),
            groups: self.groups.clone(),
            domain: self.domain.clone(),
        }
    }
}

impl<M: DomainModel> Default for CandidateState<M> {
    fn default() -> Self {
        Self {
            records: BTreeMap::new(),
            groups: BTreeMap::new(),
            domain: M::State::default(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct CandidateView<'a, M: DomainModel> {
    pub records: &'a BTreeMap<String, AuthoredRecord<M>>,
    pub groups: &'a BTreeMap<String, Group>,
    pub domain: &'a M::State,
    pub base_revision: u64,
    pub next_revision: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ChangeSet {
    pub created: BTreeMap<&'static str, BTreeSet<String>>,
    pub touched: BTreeMap<&'static str, BTreeSet<String>>,
    pub deleted: BTreeMap<&'static str, BTreeSet<String>>,
    pub reparented: BTreeSet<String>,
    pub bindings_changed: BTreeSet<String>,
}

impl ChangeSet {
    pub fn created(&mut self, family: &'static str, id: impl Into<String>) {
        self.created.entry(family).or_default().insert(id.into());
    }
    pub fn touched(&mut self, family: &'static str, id: impl Into<String>) {
        self.touched.entry(family).or_default().insert(id.into());
    }
    pub fn deleted(&mut self, family: &'static str, id: impl Into<String>) {
        self.deleted.entry(family).or_default().insert(id.into());
    }
}

#[derive(Clone, Debug, Default)]
pub struct EditContext {
    pub changes: ChangeSet,
    pub next_revision: u64,
}

#[derive(Clone, Debug)]
pub enum CoreEdit {
    CreateRecord {
        record_id: String,
        type_name: String,
        display_name: String,
        parent_group: Option<String>,
        bindings: BTreeMap<String, Binding>,
        payload: Map<String, Value>,
        schema_version: u64,
        provider: String,
        provider_version: String,
    },
    DeleteRecord {
        record_id: String,
    },
    CreateGroup {
        group_id: String,
        display_name: String,
        parent_group: Option<String>,
    },
    DeleteGroup {
        group_id: String,
    },
    SetParent {
        node_id: String,
        parent_group: Option<String>,
    },
    SetBinding {
        record_id: String,
        name: String,
        binding: Binding,
    },
    ClearBinding {
        record_id: String,
        name: String,
    },
}

#[derive(Debug)]
pub enum StagedEdit<M: DomainModel> {
    Core(CoreEdit),
    Domain(M::Edit),
}

impl<M: DomainModel> Clone for StagedEdit<M> {
    fn clone(&self) -> Self {
        match self {
            Self::Core(edit) => Self::Core(edit.clone()),
            Self::Domain(edit) => Self::Domain(edit.clone()),
        }
    }
}

#[derive(Debug)]
pub struct Stage<M: DomainModel> {
    candidate: CandidateState<M>,
    base_revision: u64,
    changes: ChangeSet,
}

impl<M: DomainModel> Clone for Stage<M> {
    fn clone(&self) -> Self {
        Self {
            candidate: self.candidate.clone(),
            base_revision: self.base_revision,
            changes: self.changes.clone(),
        }
    }
}

impl<M: DomainModel> Stage<M> {
    /// Immutable accounting for the one candidate accepted by this stage.
    pub fn changes(&self) -> &ChangeSet {
        &self.changes
    }
}

#[derive(Debug)]
struct HistoryEntry<M: DomainModel> {
    before: CandidateState<M>,
    after: CandidateState<M>,
}

impl<M: DomainModel> Clone for HistoryEntry<M> {
    fn clone(&self) -> Self {
        Self {
            before: self.before.clone(),
            after: self.after.clone(),
        }
    }
}

/// The sole revision, receipt, undo, redo and commit authority for one
/// composed document. Domains receive a mutable candidate only while a stage
/// is being formed.
#[derive(Debug)]
pub struct Document<M: DomainModel> {
    state: CandidateState<M>,
    revision: u64,
    receipts: u64,
    undo: Vec<HistoryEntry<M>>,
    redo: Vec<HistoryEntry<M>>,
}

impl<M: DomainModel> Clone for Document<M> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            revision: self.revision,
            receipts: self.receipts,
            undo: self.undo.clone(),
            redo: self.redo.clone(),
        }
    }
}

impl<M: DomainModel> Default for Document<M> {
    fn default() -> Self {
        Self {
            state: CandidateState::default(),
            revision: 0,
            receipts: 0,
            undo: Vec::new(),
            redo: Vec::new(),
        }
    }
}

impl<M: DomainModel> Document<M> {
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Read-only history facts for a product-owned operation result.  The
    /// document remains the sole history authority; consumers cannot inspect
    /// or alter entries through this small reporting seam.
    pub fn undo_depth(&self) -> u64 {
        self.undo.len() as u64
    }

    pub fn redo_depth(&self) -> u64 {
        self.redo.len() as u64
    }

    pub fn view(&self) -> CandidateView<'_, M> {
        CandidateView {
            records: &self.state.records,
            groups: &self.state.groups,
            domain: &self.state.domain,
            base_revision: self.revision,
            next_revision: self.revision.saturating_add(1),
        }
    }

    pub fn stage(&self, edits: &[StagedEdit<M>]) -> Result<Stage<M>, Refusal> {
        let next_revision = self.revision.saturating_add(1);
        let mut candidate = self.state.clone();
        let mut context = EditContext {
            changes: ChangeSet::default(),
            next_revision,
        };
        for edit in edits {
            match edit {
                StagedEdit::Core(edit) => Self::apply_core(&mut candidate, edit, &mut context)?,
                StagedEdit::Domain(edit) => M::apply_edit(&mut candidate, edit, &mut context)?,
            }
        }
        Self::validate_core(&candidate)?;
        M::validate_candidate(
            CandidateView {
                records: &candidate.records,
                groups: &candidate.groups,
                domain: &candidate.domain,
                base_revision: self.revision,
                next_revision,
            },
            &context.changes,
        )?;
        Ok(Stage {
            candidate,
            base_revision: self.revision,
            changes: context.changes,
        })
    }

    pub fn stage_load(&self, candidate: CandidateState<M>) -> Result<Stage<M>, Refusal> {
        let next_revision = self.revision.saturating_add(1);
        Self::validate_core(&candidate)?;
        let changes = ChangeSet::default();
        M::validate_candidate(
            CandidateView {
                records: &candidate.records,
                groups: &candidate.groups,
                domain: &candidate.domain,
                base_revision: self.revision,
                next_revision,
            },
            &changes,
        )?;
        Ok(Stage {
            candidate,
            base_revision: self.revision,
            changes,
        })
    }

    pub fn commit(&mut self, stage: Stage<M>) -> u64 {
        debug_assert_eq!(stage.base_revision, self.revision);
        let before = std::mem::replace(&mut self.state, stage.candidate);
        self.revision = self.revision.saturating_add(1);
        self.receipts = self.receipts.saturating_add(1);
        self.undo.push(HistoryEntry {
            before,
            after: self.state.clone(),
        });
        self.redo.clear();
        self.receipts
    }

    pub fn undo(&mut self) -> Result<(), Refusal> {
        let entry = self
            .undo
            .pop()
            .ok_or_else(|| Refusal::invalid("history_unavailable", "no undo entry"))?;
        self.state = entry.before.clone();
        self.revision = self.revision.saturating_add(1);
        self.redo.push(entry);
        Ok(())
    }

    pub fn redo(&mut self) -> Result<(), Refusal> {
        let entry = self
            .redo
            .pop()
            .ok_or_else(|| Refusal::invalid("history_unavailable", "no redo entry"))?;
        self.state = entry.after.clone();
        self.revision = self.revision.saturating_add(1);
        self.undo.push(entry);
        Ok(())
    }

    fn apply_core(
        candidate: &mut CandidateState<M>,
        edit: &CoreEdit,
        context: &mut EditContext,
    ) -> Result<(), Refusal> {
        match edit {
            CoreEdit::CreateRecord {
                record_id,
                type_name,
                display_name,
                parent_group,
                bindings,
                payload,
                schema_version,
                provider,
                provider_version,
            } => {
                if candidate.records.contains_key(record_id) {
                    return Err(Refusal::RecordAlreadyExists {
                        record_id: record_id.clone(),
                    });
                }
                let domain = M::decode_record(payload)?;
                candidate.records.insert(
                    record_id.clone(),
                    AuthoredRecord {
                        record_id: record_id.clone(),
                        type_name: type_name.clone(),
                        display_name: display_name.clone(),
                        parent_group: parent_group.clone(),
                        bindings: bindings.clone(),
                        payload: payload.clone(),
                        schema_version: *schema_version,
                        provider: provider.clone(),
                        provider_version: provider_version.clone(),
                        created_revision: context.next_revision,
                        updated_revision: context.next_revision,
                        domain,
                    },
                );
                context.changes.created("record", record_id.clone());
            }
            CoreEdit::DeleteRecord { record_id } => {
                if candidate.records.remove(record_id).is_none() {
                    return Err(Refusal::RecordMissing {
                        record_id: record_id.clone(),
                    });
                }
                context.changes.deleted("record", record_id.clone());
            }
            CoreEdit::CreateGroup {
                group_id,
                display_name,
                parent_group,
            } => {
                if candidate.groups.contains_key(group_id) {
                    return Err(Refusal::GroupAlreadyExists {
                        group_id: group_id.clone(),
                    });
                }
                candidate.groups.insert(
                    group_id.clone(),
                    Group {
                        group_id: group_id.clone(),
                        display_name: display_name.clone(),
                        parent_group: parent_group.clone(),
                        created_revision: context.next_revision,
                        updated_revision: context.next_revision,
                    },
                );
                context.changes.created("group", group_id.clone());
            }
            CoreEdit::DeleteGroup { group_id } => {
                if candidate.groups.remove(group_id).is_none() {
                    return Err(Refusal::GroupMissing {
                        group_id: group_id.clone(),
                    });
                }
                context.changes.deleted("group", group_id.clone());
            }
            CoreEdit::SetParent {
                node_id,
                parent_group,
            } => {
                if let Some(group) = candidate.groups.get_mut(node_id) {
                    group.parent_group = parent_group.clone();
                    group.updated_revision = context.next_revision;
                    context.changes.touched("group", node_id.clone());
                } else if let Some(record) = candidate.records.get_mut(node_id) {
                    record.parent_group = parent_group.clone();
                    record.updated_revision = context.next_revision;
                    context.changes.touched("record", node_id.clone());
                } else {
                    match M::reparent(
                        &mut candidate.domain,
                        node_id,
                        parent_group.as_deref(),
                        context.next_revision,
                    )? {
                        Reparented::Handled { family } => {
                            context.changes.touched(family, node_id.clone())
                        }
                        Reparented::NotMine => {
                            return Err(Refusal::invalid(
                                "unknown_node",
                                format!("unknown node {node_id:?}"),
                            ));
                        }
                    }
                }
                context.changes.reparented.insert(node_id.clone());
            }
            CoreEdit::SetBinding {
                record_id,
                name,
                binding,
            } => {
                let record =
                    candidate
                        .records
                        .get_mut(record_id)
                        .ok_or_else(|| Refusal::RecordMissing {
                            record_id: record_id.clone(),
                        })?;
                record.bindings.insert(name.clone(), binding.clone());
                record.updated_revision = context.next_revision;
                context.changes.bindings_changed.insert(record_id.clone());
                context.changes.touched("record", record_id.clone());
            }
            CoreEdit::ClearBinding { record_id, name } => {
                let record =
                    candidate
                        .records
                        .get_mut(record_id)
                        .ok_or_else(|| Refusal::RecordMissing {
                            record_id: record_id.clone(),
                        })?;
                if record.bindings.remove(name).is_none() {
                    return Err(Refusal::BindingMissing {
                        record_id: record_id.clone(),
                        binding: name.clone(),
                    });
                }
                record.updated_revision = context.next_revision;
                context.changes.bindings_changed.insert(record_id.clone());
                context.changes.touched("record", record_id.clone());
            }
        }
        Ok(())
    }

    fn validate_core(candidate: &CandidateState<M>) -> Result<(), Refusal> {
        for group in candidate.groups.values() {
            if let Some(parent) = &group.parent_group
                && !candidate.groups.contains_key(parent)
            {
                return Err(Refusal::invalid(
                    "parent_missing",
                    format!("group {:?} names absent parent {parent:?}", group.group_id),
                ));
            }
        }
        for record in candidate.records.values() {
            if let Some(parent) = &record.parent_group
                && !candidate.groups.contains_key(parent)
            {
                return Err(Refusal::invalid(
                    "parent_missing",
                    format!(
                        "record {:?} names absent parent {parent:?}",
                        record.record_id
                    ),
                ));
            }
            for (name, binding) in &record.bindings {
                if !candidate.records.contains_key(&binding.source_record) {
                    return Err(Refusal::invalid(
                        "binding_source_missing",
                        format!(
                            "record {:?} binding {name:?} names absent record {:?}",
                            record.record_id, binding.source_record
                        ),
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchemaPolicy {
    Required,
    Forbidden,
    Optional,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordTypeDeclaration {
    pub name: String,
    pub version: u64,
    pub order: Option<u32>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PortTypeDeclaration {
    pub name: String,
    pub version: u64,
    pub schema: SchemaPolicy,
    pub order: Option<u32>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResultDeclaration {
    pub name: String,
    pub schema: SchemaPolicy,
    pub fields: Vec<String>,
    pub order: Option<u32>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EditKindDeclaration {
    pub name: String,
    pub order: Option<u32>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErrorDeclaration {
    pub code: String,
    pub description: String,
    pub order: Option<u32>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OperationDeclaration {
    pub name: String,
    pub order: Option<u32>,
}

#[derive(Clone, Debug, Default)]
pub struct RegistryContribution {
    pub records: Vec<RecordTypeDeclaration>,
    pub ports: Vec<PortTypeDeclaration>,
    pub results: Vec<ResultDeclaration>,
    pub edits: Vec<EditKindDeclaration>,
    pub errors: Vec<ErrorDeclaration>,
    pub operations: Vec<OperationDeclaration>,
}

#[derive(Clone, Debug)]
pub struct ComposedRegistry {
    records: Vec<RecordTypeDeclaration>,
    ports: Vec<PortTypeDeclaration>,
    results: Vec<ResultDeclaration>,
    edits: Vec<EditKindDeclaration>,
    errors: Vec<ErrorDeclaration>,
    operations: Vec<OperationDeclaration>,
}

impl ComposedRegistry {
    pub fn compose(
        contributions: impl IntoIterator<Item = RegistryContribution>,
    ) -> Result<Self, Refusal> {
        let mut records = Vec::new();
        let mut ports = Vec::new();
        let mut results = Vec::new();
        let mut edits = Vec::new();
        let mut errors = Vec::new();
        let mut operations = Vec::new();
        for contribution in contributions {
            records.extend(contribution.records);
            ports.extend(contribution.ports);
            results.extend(contribution.results);
            edits.extend(contribution.edits);
            errors.extend(contribution.errors);
            operations.extend(contribution.operations);
        }
        Self::close("record", &mut records, |item| &item.name, |item| item.order)?;
        Self::close("port", &mut ports, |item| &item.name, |item| item.order)?;
        Self::close("result", &mut results, |item| &item.name, |item| item.order)?;
        Self::close("edit", &mut edits, |item| &item.name, |item| item.order)?;
        Self::close("error", &mut errors, |item| &item.code, |item| item.order)?;
        Self::close(
            "operation",
            &mut operations,
            |item| &item.name,
            |item| item.order,
        )?;
        Ok(Self {
            records,
            ports,
            results,
            edits,
            errors,
            operations,
        })
    }

    fn close<T>(
        family: &'static str,
        items: &mut [T],
        name: impl Fn(&T) -> &String,
        order: impl Fn(&T) -> Option<u32>,
    ) -> Result<(), Refusal> {
        let mut names = BTreeSet::new();
        for item in items.iter() {
            let value = name(item);
            if value.trim().is_empty() {
                return Err(Refusal::EmptyDeclaration { family });
            }
            if !names.insert(value.clone()) {
                return Err(Refusal::DuplicateDeclaration {
                    family,
                    name: value.clone(),
                });
            }
        }
        items.sort_by_key(|item| (order(item).unwrap_or(u32::MAX), name(item).clone()));
        Ok(())
    }

    pub fn records(&self) -> &[RecordTypeDeclaration] {
        &self.records
    }
    pub fn ports(&self) -> &[PortTypeDeclaration] {
        &self.ports
    }
    pub fn results(&self) -> &[ResultDeclaration] {
        &self.results
    }
    pub fn edits(&self) -> &[EditKindDeclaration] {
        &self.edits
    }
    pub fn errors(&self) -> &[ErrorDeclaration] {
        &self.errors
    }
    pub fn operations(&self) -> &[OperationDeclaration] {
        &self.operations
    }

    pub fn require_record(&self, name: &str) -> Result<&RecordTypeDeclaration, Refusal> {
        self.records
            .iter()
            .find(|item| item.name == name)
            .ok_or_else(|| Refusal::UnknownDeclaration {
                family: "record",
                name: name.into(),
            })
    }
    pub fn require_port(&self, name: &str) -> Result<&PortTypeDeclaration, Refusal> {
        self.ports
            .iter()
            .find(|item| item.name == name)
            .ok_or_else(|| Refusal::UnknownDeclaration {
                family: "port",
                name: name.into(),
            })
    }
    pub fn require_result(&self, name: &str) -> Result<&ResultDeclaration, Refusal> {
        self.results
            .iter()
            .find(|item| item.name == name)
            .ok_or_else(|| Refusal::UnknownDeclaration {
                family: "result",
                name: name.into(),
            })
    }
    pub fn require_edit(&self, name: &str) -> Result<&EditKindDeclaration, Refusal> {
        self.edits
            .iter()
            .find(|item| item.name == name)
            .ok_or_else(|| Refusal::UnknownDeclaration {
                family: "edit",
                name: name.into(),
            })
    }
    pub fn require_error(&self, name: &str) -> Result<&ErrorDeclaration, Refusal> {
        self.errors
            .iter()
            .find(|item| item.code == name)
            .ok_or_else(|| Refusal::UnknownDeclaration {
                family: "error",
                name: name.into(),
            })
    }
    pub fn require_operation(&self, name: &str) -> Result<&OperationDeclaration, Refusal> {
        self.operations
            .iter()
            .find(|item| item.name == name)
            .ok_or_else(|| Refusal::UnknownDeclaration {
                family: "operation",
                name: name.into(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, Default)]
    struct LocalRecord;
    #[derive(Clone, Debug, Default)]
    struct LocalState {
        references: BTreeSet<String>,
    }
    #[derive(Clone, Debug)]
    enum LocalEdit {
        Refer(String),
    }
    struct LocalDomain;

    impl DomainModel for LocalDomain {
        type Record = LocalRecord;
        type State = LocalState;
        type Edit = LocalEdit;
        fn record_fields() -> &'static [&'static str] {
            &[]
        }
        fn decode_record(_: &Map<String, Value>) -> Result<Self::Record, Refusal> {
            Ok(LocalRecord)
        }
        fn reparent(
            _: &mut Self::State,
            _: &str,
            _: Option<&str>,
            _: u64,
        ) -> Result<Reparented, Refusal> {
            Ok(Reparented::NotMine)
        }
        fn node_families() -> &'static [&'static str] {
            &["local"]
        }
        fn decode_edit(_: &str, _: &Value) -> Result<Option<Self::Edit>, Refusal> {
            Ok(None)
        }
        fn apply_edit(
            candidate: &mut CandidateState<Self>,
            edit: &Self::Edit,
            _: &mut EditContext,
        ) -> Result<(), Refusal> {
            let LocalEdit::Refer(id) = edit;
            candidate.domain.references.insert(id.clone());
            Ok(())
        }
        fn validate_candidate(view: CandidateView<'_, Self>, _: &ChangeSet) -> Result<(), Refusal> {
            for id in &view.domain.references {
                if !view.records.contains_key(id) {
                    return Err(Refusal::invalid(
                        "domain_reference_missing",
                        format!("missing record {id}"),
                    ));
                }
            }
            Ok(())
        }
    }

    fn record(id: &str) -> StagedEdit<LocalDomain> {
        StagedEdit::Core(CoreEdit::CreateRecord {
            record_id: id.into(),
            type_name: "note".into(),
            display_name: id.into(),
            parent_group: None,
            bindings: BTreeMap::new(),
            payload: Map::new(),
            schema_version: 1,
            provider: "local".into(),
            provider_version: "1".into(),
        })
    }

    #[test]
    fn validation_runs_for_core_only_delete_and_blocks_commit() {
        let mut document = Document::<LocalDomain>::default();
        document.commit(
            document
                .stage(&[
                    record("one"),
                    StagedEdit::Domain(LocalEdit::Refer("one".into())),
                ])
                .unwrap(),
        );
        assert!(matches!(
            document.stage(&[StagedEdit::Core(CoreEdit::DeleteRecord {
                record_id: "one".into(),
            })]),
            Err(Refusal::InvalidCandidate { ref rule, .. }) if rule == "domain_reference_missing"
        ));
        assert_eq!(document.revision(), 1);
    }

    #[test]
    fn registry_refuses_collisions_and_unknown_names() {
        let contribution = RegistryContribution {
            edits: vec![EditKindDeclaration {
                name: "rename".into(),
                order: Some(2),
            }],
            ..RegistryContribution::default()
        };
        let registry = ComposedRegistry::compose([contribution.clone()]).unwrap();
        assert!(registry.require_edit("rename").is_ok());
        assert!(matches!(
            registry.require_edit("missing"),
            Err(Refusal::UnknownDeclaration { family: "edit", .. })
        ));
        assert!(matches!(
            ComposedRegistry::compose([contribution.clone(), contribution]),
            Err(Refusal::DuplicateDeclaration { family: "edit", .. })
        ));
    }

    #[test]
    fn commit_undo_and_redo_have_one_revision_authority() {
        let mut document = Document::<LocalDomain>::default();
        document.commit(document.stage(&[record("one")]).unwrap());
        document.undo().unwrap();
        document.redo().unwrap();
        assert_eq!(document.revision(), 3);
    }

    struct NonCloneDomain;

    impl DomainModel for NonCloneDomain {
        type Record = LocalRecord;
        type State = LocalState;
        type Edit = LocalEdit;
        fn record_fields() -> &'static [&'static str] {
            &[]
        }
        fn decode_record(_: &Map<String, Value>) -> Result<Self::Record, Refusal> {
            Ok(LocalRecord)
        }
        fn reparent(
            _: &mut Self::State,
            _: &str,
            _: Option<&str>,
            _: u64,
        ) -> Result<Reparented, Refusal> {
            Ok(Reparented::NotMine)
        }
        fn node_families() -> &'static [&'static str] {
            &["local"]
        }
        fn decode_edit(_: &str, _: &Value) -> Result<Option<Self::Edit>, Refusal> {
            Ok(None)
        }
        fn apply_edit(
            _: &mut CandidateState<Self>,
            _: &Self::Edit,
            _: &mut EditContext,
        ) -> Result<(), Refusal> {
            Ok(())
        }
        fn validate_candidate(_: CandidateView<'_, Self>, _: &ChangeSet) -> Result<(), Refusal> {
            Ok(())
        }
    }

    #[test]
    fn document_clone_never_requires_the_domain_marker_to_be_clone() {
        let document = Document::<NonCloneDomain>::default();
        let _copy = document.clone();
    }
}
