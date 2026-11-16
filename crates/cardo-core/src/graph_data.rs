//! Authored graph data. Nodes hold authored JSON only; evaluation results
//! belong to execution and cannot be inserted through this API as a result.
//! Callers may explicitly author any schema-admitted value through an edit.

use crate::Refusal;
use crate::keys::{self, KeyIndex};
use crate::registry::{Context, HierarchyOnDelete, SortKey};
use crate::schema::{Cardinality, OnDelete, PathSegment, Schema, Targets};
use im::{OrdMap, OrdSet};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use std::any::{Any, TypeId};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock};

/// A key-addressed target (ingest §2.1, T-12184): the live node of keyed
/// type `type_name` whose natural key equals `key`. Only `upsert` takes one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyedTarget {
    #[serde(rename = "type")]
    pub type_name: String,
    pub key: Map<String, Value>,
}

impl KeyedTarget {
    /// A value shaped exactly `{"type": string, "key": object}`.
    pub fn from_value(value: &Value) -> Option<Self> {
        let map = value.as_object()?;
        match (map.len(), map.get("type"), map.get("key")) {
            (2, Some(Value::String(type_name)), Some(Value::Object(key))) => Some(Self {
                type_name: type_name.clone(),
                key: key.clone(),
            }),
            _ => None,
        }
    }
}

/// An upsert's `hierarchies`: hierarchy name to its parent target, `None`
/// for a root.
pub type Placements = BTreeMap<String, Option<KeyedTarget>>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Link {
    pub parent: Option<String>,
    /// Fractional/string rank: inserting between siblings need not renumber.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<String>,
}

type ViewCache = Mutex<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub id: String,
    #[serde(rename = "type")]
    pub type_name: String,
    pub schema_version: u64,
    pub provider: String,
    pub created_revision: u64,
    pub updated_revision: u64,
    #[serde(default)]
    pub hierarchies: BTreeMap<String, Link>,
    pub domain_attributes: Value,
    pub payload: Value,
    #[serde(skip)]
    domain_cache: OnceLock<ViewCache>,
    #[serde(skip)]
    payload_cache: OnceLock<ViewCache>,
    #[serde(skip)]
    derived_cache: OnceLock<ViewCache>,
}

impl Clone for Node {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            type_name: self.type_name.clone(),
            schema_version: self.schema_version,
            provider: self.provider.clone(),
            created_revision: self.created_revision,
            updated_revision: self.updated_revision,
            hierarchies: self.hierarchies.clone(),
            domain_attributes: self.domain_attributes.clone(),
            payload: self.payload.clone(),
            domain_cache: OnceLock::new(),
            payload_cache: OnceLock::new(),
            derived_cache: OnceLock::new(),
        }
    }
}

impl Node {
    pub fn new(
        id: impl Into<String>,
        type_name: impl Into<String>,
        schema_version: u64,
        provider: impl Into<String>,
        payload: Value,
    ) -> Self {
        Self {
            id: id.into(),
            type_name: type_name.into(),
            schema_version,
            provider: provider.into(),
            created_revision: 0,
            updated_revision: 0,
            hierarchies: BTreeMap::new(),
            domain_attributes: Value::Object(Map::new()),
            payload,
            domain_cache: OnceLock::new(),
            payload_cache: OnceLock::new(),
            derived_cache: OnceLock::new(),
        }
    }
    /// The node, a root in every registered hierarchy it has no link in:
    /// the graph requires each node to be linked in each one, whichever provider
    /// declared it.
    pub fn rooted(mut self, context: &Context) -> Self {
        for hierarchy in context.registry().hierarchies().keys() {
            self.hierarchies.entry(hierarchy.clone()).or_insert(Link {
                parent: None,
                order: None,
            });
        }
        self
    }
    pub fn domain_view<T: DeserializeOwned + Send + Sync + 'static>(
        &self,
    ) -> Result<Arc<T>, serde_json::Error> {
        decode_cached(
            &self.domain_attributes,
            &self.domain_cache,
            self.updated_revision,
        )
    }
    pub fn payload_view<T: DeserializeOwned + Send + Sync + 'static>(
        &self,
    ) -> Result<Arc<T>, serde_json::Error> {
        decode_cached(&self.payload, &self.payload_cache, self.updated_revision)
    }
    /// Cache the rules' immutable projection of this complete node. Derived
    /// values live on the node, so a changed node gets a fresh cache while
    /// an unchanged shared node can be decoded once across stages.
    pub fn derived_view<T: Send + Sync + 'static, E>(
        &self,
        build: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<Arc<T>, E> {
        let cache = self
            .derived_cache
            .get_or_init(|| Mutex::new(HashMap::new()));
        let mut cache = cache.lock().expect("typed-view cache poisoned");
        if let Some(cached) = cache.get(&TypeId::of::<T>()) {
            return Ok(Arc::downcast::<T>(cached.clone()).expect("type id identifies cached value"));
        }
        let value = Arc::new(build(self)?);
        cache.insert(TypeId::of::<T>(), value.clone());
        Ok(value)
    }
}

fn decode_cached<T: DeserializeOwned + Send + Sync + 'static>(
    value: &Value,
    cell: &OnceLock<ViewCache>,
    revision: u64,
) -> Result<Arc<T>, serde_json::Error> {
    // A node is immutable once shared. Its revision is part of the cache key
    // so a future in-place representation cannot serve a stale typed view.
    let _ = revision;
    let cache = cell.get_or_init(|| Mutex::new(HashMap::new()));
    let mut cache = cache.lock().expect("typed-view cache poisoned");
    if let Some(cached) = cache.get(&TypeId::of::<T>()) {
        return Ok(Arc::downcast::<T>(cached.clone()).expect("type id identifies cached value"));
    }
    let decoded = Arc::new(serde_json::from_value::<T>(value.clone())?);
    cache.insert(TypeId::of::<T>(), decoded.clone());
    Ok(decoded)
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Changes {
    pub created: BTreeSet<String>,
    pub changed: BTreeSet<String>,
    pub deleted: BTreeSet<String>,
}

#[derive(Clone, Debug)]
pub struct GraphData {
    graph_id: String,
    revision: u64,
    nodes: OrdMap<String, Arc<Node>>,
    issued: OrdSet<String>,
    next_id: u64,
    keys: KeyIndex,
}

impl GraphData {
    pub fn new(graph_id: impl Into<String>) -> Self {
        Self {
            graph_id: graph_id.into(),
            revision: 0,
            nodes: OrdMap::new(),
            issued: OrdSet::new(),
            next_id: 0,
            keys: KeyIndex::default(),
        }
    }
    pub fn from_nodes(
        graph_id: impl Into<String>,
        revision: u64,
        nodes: impl IntoIterator<Item = Node>,
    ) -> Result<Self, Refusal> {
        let mut doc = Self::new(graph_id);
        doc.revision = revision;
        for node in nodes {
            if doc.nodes.contains_key(&node.id) {
                return Err(err("duplicate_id", &node.id));
            }
            doc.issued.insert(node.id.clone());
            doc.nodes.insert(node.id.clone(), Arc::new(node));
        }
        Ok(doc)
    }
    pub fn graph_id(&self) -> &str {
        &self.graph_id
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn nodes(&self) -> &OrdMap<String, Arc<Node>> {
        &self.nodes
    }
    pub fn get(&self, id: &str) -> Option<&Arc<Node>> {
        self.nodes.get(id)
    }
    pub fn candidate(&self) -> Candidate {
        Candidate {
            nodes: self.nodes.clone(),
            base_revision: self.revision,
            changes: Changes::default(),
            used_ids: BTreeSet::new(),
            issued: self.issued.clone(),
            next_id: self.next_id,
            minted: BTreeSet::new(),
            reserved_next_id: self.next_id,
            keys: self.keys.clone(),
            unindexed: BTreeSet::new(),
        }
    }
    /// Build the natural-key index for a loaded graph, refusing a key
    /// held twice or a keyed node without its key fields.
    pub(crate) fn index_keys(&mut self, context: &Context) -> Result<(), Refusal> {
        let mut index = KeyIndex::default();
        index.sync(&self.nodes, &mut BTreeSet::new(), context)?;
        self.keys = index;
        Ok(())
    }
    /// Load admission checks every available node's schema as well as all
    /// structure; unavailable nodes retain their original JSON unchanged.
    pub fn validate_loaded(&self, context: &Context) -> Result<(), Refusal> {
        let mut candidate = self.candidate();
        for (id, node) in &self.nodes {
            if context
                .registry()
                .node_type(&node.type_name, node.schema_version)
                .is_some()
            {
                candidate.changes.changed.insert(id.clone());
            }
        }
        candidate.validate(context)
    }
    /// Provisioned ids are never reissued within this session, including after
    /// use and deletion. A loaded graph starts a new session.
    pub fn provision(&mut self, count: usize, prefix: Option<&str>) -> Vec<String> {
        let prefix = prefix.unwrap_or("n");
        let mut result = Vec::with_capacity(count);
        while result.len() < count {
            self.next_id += 1;
            let id = format!("{prefix}-{}", self.next_id);
            if self.issued.insert(id.clone()).is_none() && !self.nodes.contains_key(&id) {
                result.push(id);
            }
        }
        result
    }
    /// Only the Graph guard installs, after checking the fence; outside
    /// this crate a new state is reachable only through `Graph`. The
    /// candidate is a shared snapshot; swap does not deep-copy the graph.
    pub(crate) fn install(&mut self, candidate: Candidate) -> Result<(), Refusal> {
        if candidate.base_revision != self.revision {
            return Err(err("stale_candidate", &self.graph_id));
        }
        // An id the candidate minted may since have been provisioned to a
        // client; committing it would issue it twice.
        if let Some(id) = candidate.minted.iter().find(|id| self.issued.contains(*id)) {
            return Err(err("id_reissued", id));
        }
        self.next_id = self.next_id.max(candidate.next_id);
        for id in candidate
            .used_ids
            .iter()
            .chain(candidate.changes.deleted.iter())
        {
            self.issued.insert(id.clone());
        }
        let mut keys = candidate.keys;
        if !candidate.unindexed.is_empty() {
            keys.invalidate();
        }
        self.keys = keys;
        self.nodes = candidate.nodes;
        self.revision += 1;
        Ok(())
    }
    /// This graph's id and revision over a candidate's state: what a queued
    /// batch's next call reads (`Graph::batch_view`).
    pub(crate) fn with_candidate(&self, candidate: &Candidate) -> GraphData {
        GraphData {
            graph_id: self.graph_id.clone(),
            revision: self.revision,
            nodes: candidate.nodes.clone(),
            issued: candidate.issued.clone(),
            next_id: candidate.next_id,
            keys: candidate.keys.clone(),
        }
    }
    /// Ids `view` issued beyond `candidate`'s (a batch call provisioned
    /// them): issued here, and never minted by the candidate.
    pub(crate) fn adopt_issued(&mut self, candidate: &mut Candidate, view: &GraphData) {
        if view.next_id == candidate.next_id {
            return;
        }
        for id in view.issued.iter() {
            if !candidate.issued.contains(id) {
                self.issued.insert(id.clone());
                candidate.issued.insert(id.clone());
            }
        }
        self.next_id = self.next_id.max(view.next_id);
        candidate.next_id = candidate.next_id.max(view.next_id);
        candidate.reserved_next_id = candidate.reserved_next_id.max(view.next_id);
    }
    /// Publish handler reservations from a resumed batch, excluding ids
    /// minted by edits (those are issued by install, which checks them).
    pub(crate) fn publish_candidate_ids(&mut self, candidate: &Candidate) {
        for id in candidate.issued.iter() {
            if !candidate.minted.contains(id) {
                self.issued.insert(id.clone());
            }
        }
        self.next_id = self.next_id.max(candidate.reserved_next_id);
    }
    /// Undo and redo: restore captured nodes verbatim as a new revision.
    pub(crate) fn restore(&mut self, nodes: OrdMap<String, Arc<Node>>) {
        self.keys.invalidate();
        self.nodes = nodes;
        self.revision += 1;
    }
    pub fn children(
        &self,
        parent: &str,
        hierarchy: &str,
        context: &Context,
    ) -> Result<Vec<String>, Refusal> {
        children(&self.nodes, parent, hierarchy, context)
    }
    /// Provision ids for every node in a hierarchy subtree, then copy it.
    pub fn copy_subtree(
        &mut self,
        candidate: &mut Candidate,
        root: &str,
        hierarchy: &str,
        prefix: Option<&str>,
        context: &Context,
    ) -> Result<BTreeMap<String, String>, Refusal> {
        let source = subtree_ids(&candidate.nodes, root, hierarchy)?;
        let new = self.provision(source.len(), prefix);
        let remap = source.into_iter().zip(new).collect();
        candidate.copy_subtree(root, hierarchy, &remap, context)?;
        Ok(remap)
    }
}

#[derive(Clone, Debug)]
pub struct Candidate {
    nodes: OrdMap<String, Arc<Node>>,
    base_revision: u64,
    changes: Changes,
    used_ids: BTreeSet<String>,
    /// The graph's issued ids and counter, so a stage can mint ids
    /// (upsert) without reissuing one within the session.
    issued: OrdSet<String>,
    next_id: u64,
    minted: BTreeSet<String>,
    /// Allocator progress from handler reservations, excluding staged mints.
    reserved_next_id: u64,
    keys: KeyIndex,
    /// Ids changed since the key index was last synced.
    unindexed: BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeLayer {
    DomainAttributes,
    Payload,
}

impl Candidate {
    pub fn get(&self, id: &str) -> Option<&Arc<Node>> {
        self.nodes.get(id)
    }
    pub fn nodes(&self) -> &OrdMap<String, Arc<Node>> {
        &self.nodes
    }
    pub fn changes(&self) -> &Changes {
        &self.changes
    }
    pub fn base_revision(&self) -> u64 {
        self.base_revision
    }
    pub fn create(&mut self, mut node: Node) -> Result<(), Refusal> {
        if self.nodes.contains_key(&node.id) {
            return Err(err("duplicate_id", &node.id));
        }
        node.created_revision = self.base_revision + 1;
        node.updated_revision = self.base_revision + 1;
        self.changes.created.insert(node.id.clone());
        self.used_ids.insert(node.id.clone());
        self.unindexed.insert(node.id.clone());
        self.nodes.insert(node.id.clone(), Arc::new(node));
        Ok(())
    }
    /// Replace a node with a new incarnation under the same id, possibly of
    /// another type: a delete and a create in one step, without the delete's
    /// inbound-reference handling, because holders now name the new node.
    /// Incremental validation re-checks every holder while a replacement is
    /// staged.
    pub fn replace(&mut self, mut node: Node, context: &Context) -> Result<(), Refusal> {
        let original = self
            .nodes
            .get(&node.id)
            .ok_or_else(|| err("node_missing", &node.id))?;
        available(original, context)?;
        node.created_revision = self.base_revision + 1;
        node.updated_revision = self.base_revision + 1;
        if !self.changes.created.contains(&node.id) {
            self.changes.deleted.insert(node.id.clone());
            self.changes.created.insert(node.id.clone());
        }
        self.changes.changed.remove(&node.id);
        self.unindexed.insert(node.id.clone());
        self.nodes.insert(node.id.clone(), Arc::new(node));
        Ok(())
    }
    fn edit(
        &mut self,
        id: &str,
        context: &Context,
        f: impl FnOnce(&mut Node) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        let original = self.nodes.get(id).ok_or_else(|| err("node_missing", id))?;
        available(original, context)?;
        self.require_dependencies(id, context)?;
        let mut node = (**original).clone();
        f(&mut node)?;
        node.updated_revision = self.base_revision + 1;
        self.nodes.insert(id.into(), Arc::new(node));
        self.unindexed.insert(id.into());
        if !self.changes.created.contains(id) {
            self.changes.changed.insert(id.into());
        }
        Ok(())
    }
    /// Internal migration: retain identity, creation revision, domain and links.
    /// Normal edits still require content available at the current version.
    pub(crate) fn migrate_payload(
        &mut self,
        id: &str,
        from_version: u64,
        to_version: u64,
        payload: Value,
        context: &Context,
    ) -> Result<(), Refusal> {
        let original = self.nodes.get(id).ok_or_else(|| err("node_missing", id))?;
        if original.schema_version != from_version || to_version <= from_version {
            return Err(err("migration_version_mismatch", id));
        }
        if context
            .registry()
            .node_type(&original.type_name, to_version)
            .is_none()
        {
            return Err(err("migration_version_undeclared", id));
        }
        let mut node = (**original).clone();
        node.payload = payload;
        node.schema_version = to_version;
        node.updated_revision = self.base_revision + 1;
        self.nodes.insert(id.into(), Arc::new(node));
        self.unindexed.insert(id.into());
        self.changes.changed.insert(id.into());
        Ok(())
    }

    pub fn replace_layer(
        &mut self,
        id: &str,
        layer: NodeLayer,
        value: Value,
        context: &Context,
    ) -> Result<(), Refusal> {
        self.edit(id, context, |node| {
            *layer_value(node, layer) = value;
            Ok(())
        })
    }
    pub fn set_field(
        &mut self,
        id: &str,
        layer: NodeLayer,
        field: &str,
        value: Value,
        context: &Context,
    ) -> Result<(), Refusal> {
        self.edit(id, context, |node| {
            let map = layer_value(node, layer)
                .as_object_mut()
                .ok_or_else(|| err("layer_not_object", id))?;
            map.insert(field.into(), value);
            Ok(())
        })
    }
    /// Absence is the only unset value; JSON null is rejected by the schema.
    pub fn remove_field(
        &mut self,
        id: &str,
        layer: NodeLayer,
        field: &str,
        context: &Context,
    ) -> Result<(), Refusal> {
        self.edit(id, context, |node| {
            let map = layer_value(node, layer)
                .as_object_mut()
                .ok_or_else(|| err("layer_not_object", id))?;
            map.remove(field);
            Ok(())
        })
    }
    /// Set and then remove dotted payload paths of one node (`set_path`,
    /// `unset_path`); the type schema judges the result.
    pub fn patch_payload(
        &mut self,
        id: &str,
        set: &Map<String, Value>,
        unset: &[String],
        context: &Context,
    ) -> Result<(), Refusal> {
        let node = self.nodes.get(id).ok_or_else(|| err("node_missing", id))?;
        let mut payload = node.payload.clone();
        for (path, value) in set {
            set_path(&mut payload, path, value.clone())?;
        }
        for path in unset {
            unset_path(&mut payload, path)?;
        }
        self.replace_layer(id, NodeLayer::Payload, payload, context)
    }
    pub fn set_link(
        &mut self,
        id: &str,
        hierarchy: &str,
        link: Link,
        context: &Context,
    ) -> Result<(), Refusal> {
        context.registry().require_hierarchy(hierarchy)?;
        self.edit(id, context, |node| {
            node.hierarchies.insert(hierarchy.into(), link);
            Ok(())
        })
    }
    /// Batch deletion admits dependents named in the same batch. On-delete
    /// cascade expands the batch; clear removes only the declared reference.
    pub fn delete(&mut self, ids: &[String], context: &Context) -> Result<(), Refusal> {
        let mut doomed: BTreeSet<String> = ids.iter().cloned().collect();
        for id in &doomed {
            let node = self.nodes.get(id).ok_or_else(|| err("node_missing", id))?;
            available(node, context)?;
            self.require_dependencies(id, context)?;
        }
        let mut may_hold_references: HashMap<(&str, u64), bool> = HashMap::new();
        let (child, clears) = loop {
            let mut expanded = false;
            let mut child = None;
            let mut clears: BTreeMap<String, Vec<Reference>> = BTreeMap::new();
            for (holder_id, holder) in &self.nodes {
                if doomed.contains(holder_id) {
                    continue;
                }
                for (name, link) in &holder.hierarchies {
                    if !link
                        .parent
                        .as_ref()
                        .is_some_and(|parent| doomed.contains(parent))
                    {
                        continue;
                    }
                    if context
                        .registry()
                        .hierarchies()
                        .get(name)
                        .is_some_and(|entry| {
                            entry.declaration.on_delete == HierarchyOnDelete::Cascade
                        })
                    {
                        available(holder, context)?;
                        doomed.insert(holder_id.clone());
                        expanded = true;
                    } else if child.is_none() {
                        child = Some(holder_id.clone());
                    }
                }
                let has_reference_fields = *may_hold_references
                    .entry((&holder.type_name, holder.schema_version))
                    .or_insert_with(|| {
                        context
                            .registry()
                            .node_type(&holder.type_name, holder.schema_version)
                            .is_some_and(|entry| {
                                entry.declaration.payload.may_hold_references()
                                    || context
                                        .registry()
                                        .domain_attributes(&holder.type_name)
                                        .is_some_and(Schema::may_hold_references)
                            })
                    });
                if !has_reference_fields {
                    continue;
                }
                for held in references_to(holder, context, |target| doomed.contains(target)) {
                    match held.on_delete {
                        OnDelete::Refuse => {
                            return Err(err(
                                "delete_refused",
                                &format!("{holder_id} -> {}", held.target),
                            ));
                        }
                        OnDelete::Cascade => {
                            available(holder, context)?;
                            doomed.insert(holder_id.clone());
                            expanded = true;
                        }
                        OnDelete::Clear => {
                            available(holder, context)?;
                            clears.entry(holder_id.clone()).or_default().push(held);
                        }
                    }
                }
            }
            if !expanded {
                break (child, clears);
            }
        };
        if let Some(child) = child {
            return Err(err("delete_has_child", &child));
        }
        let mut replacement = self.clone();
        for id in &doomed {
            replacement.nodes.remove(id);
            replacement.unindexed.insert(id.clone());
            if !replacement.changes.created.remove(id) {
                replacement.changes.deleted.insert(id.clone());
            }
            replacement.changes.changed.remove(id);
        }
        for (id, clears) in clears {
            let original = self.nodes.get(&id).expect("holder collected from nodes");
            let mut node = (**original).clone();
            for held in clears.into_iter().rev() {
                let root = layer_value(&mut node, held.layer);
                clear_reference(root, &held.path, held.cardinality);
            }
            node.updated_revision = self.base_revision + 1;
            replacement.nodes.insert(id.clone(), Arc::new(node));
            replacement.unindexed.insert(id.clone());
            if !replacement.changes.created.contains(&id) {
                replacement.changes.changed.insert(id);
            }
        }
        *self = replacement;
        Ok(())
    }
    /// Sync the natural-key index with this candidate's edits (stage step
    /// 5): refuses `natural_key_conflict` and `natural_key_missing`.
    pub fn sync_keys(&mut self, context: &Context) -> Result<(), Refusal> {
        self.keys.sync(&self.nodes, &mut self.unindexed, context)
    }

    /// A new id, unique in the graph and never issued in its session.
    pub fn mint(&mut self, prefix: &str) -> String {
        loop {
            self.next_id += 1;
            let id = format!("{prefix}-{}", self.next_id);
            if !self.issued.contains(&id) && !self.nodes.contains_key(&id) {
                self.issued.insert(id.clone());
                self.minted.insert(id.clone());
                return id;
            }
        }
    }

    /// The live node holding a natural key, if any.
    pub fn find_by_key(
        &mut self,
        type_name: &str,
        key: &Map<String, Value>,
        context: &Context,
    ) -> Result<Option<String>, Refusal> {
        let key = keys::edit_key(type_name, key, context)?;
        self.sync_keys(context)?;
        Ok(self
            .keys
            .lookup(&key)
            .and_then(|ids| ids.iter().next().cloned()))
    }

    /// Upsert by natural key (spec §2.11): replace the keyed node's payload
    /// and domain attributes and keep its id, or create it with a minted id
    /// (prefix: the type name). An identical replace changes nothing.
    ///
    /// Key-addressed targets (ingest §2.1, T-12184) resolve first, against
    /// the candidate as earlier edits left it: each `placements` parent, and
    /// each `{type, key}` at a position the type's payload or domain schema
    /// declares a reference. The node stores the resolved ids. A named
    /// hierarchy is re-linked (no order) unless the link is already that;
    /// an unnamed one keeps its link.
    pub fn upsert(
        &mut self,
        type_name: &str,
        key: &Map<String, Value>,
        mut payload: Value,
        mut domain: Value,
        placements: &Placements,
        context: &Context,
    ) -> Result<(), Refusal> {
        let found = self.find_by_key(type_name, key, context)?;
        keys::check_key_fields(type_name, key, &payload, &domain)?;
        let mut links = Vec::with_capacity(placements.len());
        for (hierarchy, parent) in placements {
            context.registry().require_hierarchy(hierarchy)?;
            let parent = match parent {
                Some(target) => Some(self.resolve(
                    target,
                    &format!("hierarchies.{hierarchy}.parent"),
                    context,
                )?),
                None => None,
            };
            links.push((
                hierarchy,
                Link {
                    parent,
                    order: None,
                },
            ));
        }
        let entry = context.registry().require_node_type(type_name)?;
        let schemas = [
            ("payload", Some(&entry.declaration.payload), &mut payload),
            (
                "domain",
                context.registry().domain_attributes(type_name),
                &mut domain,
            ),
        ];
        for (layer, schema, value) in schemas {
            if let Some(schema) = schema.filter(|schema| schema.may_hold_references()) {
                schema.reference_slots_mut(value, &mut |slot, path| {
                    let Some(target) = KeyedTarget::from_value(slot) else {
                        return Ok(());
                    };
                    let path = crate::schema::render_path(layer, path);
                    *slot = Value::String(self.resolve(&target, &path, context)?);
                    Ok::<(), Refusal>(())
                })?;
            }
        }
        let id = found.unwrap_or_else(|| self.mint(type_name));
        self.put(&id, type_name, payload, domain, context)?;
        for (hierarchy, link) in links {
            let current = self
                .nodes
                .get(&id)
                .and_then(|n| n.hierarchies.get(hierarchy));
            if current != Some(&link) {
                self.set_link(&id, hierarchy, link, context)?;
            }
        }
        Ok(())
    }

    /// The live node a key-addressed target names (`unknown_target` if
    /// none). `path` locates the target in its upsert edit.
    fn resolve(
        &mut self,
        target: &KeyedTarget,
        path: &str,
        context: &Context,
    ) -> Result<String, Refusal> {
        self.find_by_key(&target.type_name, &target.key, context)?
            .ok_or_else(|| {
                let key = Value::Object(target.key.clone());
                let message = format!("no live {} has the key {key}", target.type_name);
                Refusal::invalid_at(
                    "unknown_target",
                    format!("{path}: {message}"),
                    vec![crate::schema::Violation::new(
                        path,
                        "unknown_target",
                        message,
                    )],
                )
            })
    }

    /// Delete the node holding a natural key; nothing if none does.
    /// Declared on-delete rules apply as for any delete.
    pub fn remove_by_key(
        &mut self,
        type_name: &str,
        key: &Map<String, Value>,
        context: &Context,
    ) -> Result<(), Refusal> {
        match self.find_by_key(type_name, key, context)? {
            Some(id) => self.delete(&[id], context),
            None => Ok(()),
        }
    }

    /// Create a node of `type_name` under a fixed id, or replace an existing
    /// one's payload and domain attributes. An identical replace changes
    /// nothing. A created node is a root in every registered hierarchy, as
    /// the graph requires each node to be linked in each one; a type that may
    /// not be a root is refused there.
    pub fn put(
        &mut self,
        id: &str,
        type_name: &str,
        payload: Value,
        domain: Value,
        context: &Context,
    ) -> Result<(), Refusal> {
        let entry = context.registry().require_node_type(type_name)?;
        if let Some(node) = self.nodes.get(id) {
            if node.type_name != type_name {
                return Err(err(
                    "node_type_mismatch",
                    &format!("{id} is a {}, not a {type_name}", node.type_name),
                ));
            }
            if node.payload == payload && node.domain_attributes == domain {
                return Ok(());
            }
            return self.edit(id, context, |node| {
                node.payload = payload;
                node.domain_attributes = domain;
                Ok(())
            });
        }
        let mut node = Node::new(
            id,
            type_name,
            entry.declaration.schema_version,
            entry.provider.clone(),
            payload,
        );
        node.domain_attributes = domain;
        self.create(node.rooted(context))
    }

    pub fn validate(&self, context: &Context) -> Result<(), Refusal> {
        self.validate_selected(context, false)
    }

    /// A candidate starts from a fully admitted GraphData. An edit can invalidate
    /// only the nodes it created or changed: node types are immutable, and
    /// existing inbound links keep their admitted targets. `delete` checks
    /// inbound references and children, then marks any cleared holder changed.
    pub fn validate_incremental(&self, context: &Context) -> Result<(), Refusal> {
        // A replaced node may be of another type, so any holder may now name
        // a target its declaration refuses: judge them all.
        let replaced = self
            .changes
            .created
            .iter()
            .any(|id| self.changes.deleted.contains(id));
        self.validate_selected(context, !replaced)
    }

    fn validate_selected(&self, context: &Context, changed_only: bool) -> Result<(), Refusal> {
        for (id, node) in &self.nodes {
            if changed_only
                && !self.changes.created.contains(id)
                && !self.changes.changed.contains(id)
            {
                continue;
            }
            if node.id != *id {
                return Err(err("identity_mismatch", id));
            }
            let entry = context
                .registry()
                .node_type(&node.type_name, node.schema_version);
            for (name, link) in &node.hierarchies {
                if let Some(parent) = &link.parent {
                    let parent_node = self
                        .nodes
                        .get(parent)
                        .ok_or_else(|| err("parent_missing", &format!("{id} -> {parent}")))?;
                    if let Some(entry) = entry {
                        let allowed = entry
                            .declaration
                            .parents
                            .get(name)
                            .ok_or_else(|| err("parent_not_allowed", id))?;
                        if !matches_targets(allowed, parent_node, context) {
                            return Err(err("parent_type", id));
                        }
                    }
                } else if entry.is_some_and(|e| !e.declaration.root) {
                    return Err(err("root_not_allowed", id));
                }
                if let Some(hierarchy) = context.registry().hierarchies().get(name) {
                    if !hierarchy.declaration.ordered && link.order.is_some() {
                        return Err(err("order_on_unordered", id));
                    }
                    if hierarchy.declaration.sort_key == Some(SortKey::Authored)
                        && link.parent.is_some()
                        && link.order.is_none()
                    {
                        return Err(err("order_missing", id));
                    }
                } else if entry.is_some() {
                    return Err(err("hierarchy_unknown", name));
                }
            }
            for name in context.registry().hierarchies().keys() {
                if entry.is_some() && !node.hierarchies.contains_key(name) {
                    return Err(err("hierarchy_missing", &format!("{id}.{name}")));
                }
            }
        }
        for (id, node) in &self.nodes {
            if changed_only
                && !self.changes.created.contains(id)
                && !self.changes.changed.contains(id)
            {
                continue;
            }
            for name in node.hierarchies.keys() {
                let mut seen = BTreeSet::new();
                let mut at = id.as_str();
                while let Some(parent) = self
                    .nodes
                    .get(at)
                    .and_then(|n| n.hierarchies.get(name))
                    .and_then(|l| l.parent.as_deref())
                {
                    if !seen.insert(at.to_string()) {
                        return Err(err("hierarchy_cycle", id));
                    }
                    at = parent;
                }
            }
            if context
                .registry()
                .node_type(&node.type_name, node.schema_version)
                .is_none()
            {
                continue;
            }
            for held in references(node, context) {
                let target = self.nodes.get(&held.target).ok_or_else(|| {
                    err(
                        "reference_missing",
                        &format!("{id}.{} -> {}", held.display, held.target),
                    )
                })?;
                if !matches_targets(&held.targets, target, context) {
                    return Err(err("reference_target", &format!("{id}.{}", held.display)));
                }
                if let Some(port) = &held.port {
                    let target_type = context
                        .registry()
                        .node_type(&target.type_name, target.schema_version);
                    if !target_type.is_some_and(|t| t.declaration.ports.contains_key(port)) {
                        return Err(err("port_missing", &format!("{id}.{}", held.display)));
                    }
                }
            }
        }
        for id in self
            .changes
            .created
            .iter()
            .chain(self.changes.changed.iter())
        {
            let node = self.nodes.get(id).ok_or_else(|| err("node_missing", id))?;
            available(node, context)?;
            context.registry().check_node(
                id,
                &node.type_name,
                node.schema_version,
                &node.payload,
                Some(&node.domain_attributes),
            )?;
        }
        Ok(())
    }
    fn require_dependencies(&self, id: &str, context: &Context) -> Result<(), Refusal> {
        let node = self.nodes.get(id).ok_or_else(|| err("node_missing", id))?;
        for held in references(node, context) {
            if held.required
                && let Some(target) = self.nodes.get(&held.target)
                && context
                    .registry()
                    .node_type(&target.type_name, target.schema_version)
                    .is_none()
            {
                return Err(err(
                    "required_target_unavailable",
                    &format!("{id}.{}", held.display),
                ));
            }
        }
        Ok(())
    }
    /// Copy one hierarchy subtree. New ids are supplied by the graph's
    /// provisioner. References to copied nodes are remapped, external refs stay.
    pub fn copy_subtree(
        &mut self,
        root: &str,
        hierarchy: &str,
        ids: &BTreeMap<String, String>,
        context: &Context,
    ) -> Result<(), Refusal> {
        if !self.nodes.contains_key(root) {
            return Err(err("node_missing", root));
        }
        let source = subtree_ids(&self.nodes, root, hierarchy)?;
        if source.len() != ids.len() || !source.iter().all(|id| ids.contains_key(id)) {
            return Err(err("remap_incomplete", root));
        }
        let mut copy = self.clone();
        for id in &source {
            let original = self.nodes.get(id).expect("source exists");
            available(original, context)?;
            let mut node = (**original).clone();
            node.id = ids[id].clone();
            for link in node.hierarchies.values_mut() {
                if let Some(parent) = &link.parent
                    && let Some(remap) = ids.get(parent)
                {
                    link.parent = Some(remap.clone());
                }
            }
            remap_references(&mut node, ids, context);
            copy.create(node)?;
        }
        *self = copy;
        Ok(())
    }
}

fn subtree_ids(
    nodes: &OrdMap<String, Arc<Node>>,
    root: &str,
    hierarchy: &str,
) -> Result<BTreeSet<String>, Refusal> {
    if !nodes.contains_key(root) {
        return Err(err("node_missing", root));
    }
    let mut source = BTreeSet::from([root.to_string()]);
    loop {
        let old = source.len();
        for (id, node) in nodes {
            if node
                .hierarchies
                .get(hierarchy)
                .and_then(|l| l.parent.as_ref())
                .is_some_and(|p| source.contains(p))
            {
                source.insert(id.clone());
            }
        }
        if source.len() == old {
            break;
        }
    }
    Ok(source)
}

/// A dotted payload path's segments; an empty segment refuses `edit_rejected`.
pub fn path_segments(path: &str) -> Result<Vec<&str>, Refusal> {
    let segments: Vec<&str> = path.split('.').collect();
    if segments.iter().any(|segment| segment.is_empty()) {
        return Err(err("edit_rejected", &format!("bad payload path {path:?}")));
    }
    Ok(segments)
}

/// Set a dotted path in a JSON object, creating intermediate objects.
pub fn set_path(value: &mut Value, path: &str, item: Value) -> Result<(), Refusal> {
    let segments = path_segments(path)?;
    let (last, parents) = segments.split_last().expect("split yields a segment");
    let crosses = || err("edit_rejected", &format!("{path:?} crosses a non-object"));
    let mut at = value;
    for segment in parents {
        at = at
            .as_object_mut()
            .ok_or_else(crosses)?
            .entry(*segment)
            .or_insert_with(|| Value::Object(Map::new()));
    }
    at.as_object_mut()
        .ok_or_else(crosses)?
        .insert((*last).into(), item);
    Ok(())
}

/// Remove a dotted path from a JSON object; an absent path removes nothing.
pub fn unset_path(value: &mut Value, path: &str) -> Result<(), Refusal> {
    let segments = path_segments(path)?;
    let (last, parents) = segments.split_last().expect("split yields a segment");
    let mut at = value;
    for segment in parents {
        match at.get_mut(*segment) {
            Some(next) => at = next,
            None => return Ok(()),
        }
    }
    if let Some(map) = at.as_object_mut() {
        map.remove(*last);
    }
    Ok(())
}

/// An order key strictly between two existing keys. Generated keys use base-62
/// digits and may grow in length, so insertion never renumbers siblings.
pub fn order_between(left: Option<&str>, right: Option<&str>) -> Result<String, Refusal> {
    const DIGITS: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    if left.is_some_and(|x| right.is_some_and(|y| x >= y)) {
        return Err(err("order_bounds", "left must precede right"));
    }
    if left
        .into_iter()
        .chain(right)
        .any(|s| !s.bytes().all(|b| DIGITS.contains(&b)))
    {
        return Err(err("order_key", "keys must use base-62 digits"));
    }
    let mut out = String::new();
    let mut upper = right;
    let mut index = 0;
    loop {
        let lo = left
            .and_then(|s| s.as_bytes().get(index))
            .and_then(|c| DIGITS.iter().position(|d| d == c))
            .map_or(-1, |i| i as i32);
        let hi = upper
            .and_then(|s| s.as_bytes().get(index))
            .and_then(|c| DIGITS.iter().position(|d| d == c))
            .map_or(DIGITS.len() as i32, |i| i as i32);
        if lo == hi && lo >= 0 {
            out.push(DIGITS[lo as usize] as char);
            index += 1;
            continue;
        }
        if hi - lo > 1 {
            let midpoint = ((hi + lo) / 2) as usize;
            out.push(DIGITS[midpoint] as char);
            if midpoint == 0 {
                // A terminal minimum digit leaves no room after a prefix.
                // Continue below this prefix, which is already below `right`.
                upper = None;
                index += 1;
                continue;
            }
            return Ok(out);
        }
        if lo < 0 && hi == 0 && upper.is_some_and(|s| s.len() == index + 1) {
            return Err(err(
                "order_bounds",
                "no key precedes a terminal minimum digit",
            ));
        }
        out.push(DIGITS[lo.max(0) as usize] as char);
        if lo >= 0 {
            upper = None;
        }
        index += 1;
    }
}

fn layer_value(node: &mut Node, layer: NodeLayer) -> &mut Value {
    match layer {
        NodeLayer::DomainAttributes => &mut node.domain_attributes,
        NodeLayer::Payload => &mut node.payload,
    }
}
fn available(node: &Node, context: &Context) -> Result<(), Refusal> {
    match context
        .registry()
        .node_type(&node.type_name, node.schema_version)
    {
        Some(entry) if entry.provider == node.provider => Ok(()),
        _ => Err(err("node_unavailable", &node.id)),
    }
}
fn err(rule: &str, subject: &str) -> Refusal {
    Refusal::invalid(rule, subject)
}
fn matches_targets(targets: &Targets, node: &Node, context: &Context) -> bool {
    if targets.types.is_empty() && targets.capabilities.is_empty() {
        return true;
    }
    targets.types.contains(&node.type_name)
        || context
            .registry()
            .node_type(&node.type_name, node.schema_version)
            .is_some_and(|entry| {
                entry
                    .declaration
                    .capabilities
                    .iter()
                    .any(|c| targets.capabilities.contains(c))
            })
}

struct Reference {
    layer: NodeLayer,
    path: Vec<PathSegment>,
    target: String,
    port: Option<String>,
    display: String,
    targets: Targets,
    on_delete: OnDelete,
    cardinality: Cardinality,
    required: bool,
}
fn references(node: &Node, context: &Context) -> Vec<Reference> {
    references_to(node, context, |_| true)
}

/// The references `node` holds whose target `wanted` accepts. Only those are
/// rendered into a full [`Reference`].
fn references_to(node: &Node, context: &Context, wanted: impl Fn(&str) -> bool) -> Vec<Reference> {
    let Some(entry) = context
        .registry()
        .node_type(&node.type_name, node.schema_version)
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (layer, schema, value) in [
        (
            NodeLayer::DomainAttributes,
            context.registry().domain_attributes(&node.type_name),
            &node.domain_attributes,
        ),
        (
            NodeLayer::Payload,
            Some(&entry.declaration.payload),
            &node.payload,
        ),
    ] {
        if let Some(schema) = schema {
            for held in schema.held_references(value) {
                if !wanted(&held.target) {
                    continue;
                }
                out.push(Reference {
                    layer,
                    display: crate::schema::render_path(&node.id, &held.path),
                    path: held.path.clone(),
                    target: held.target,
                    port: held.port,
                    targets: held.spec.targets.clone(),
                    on_delete: held.spec.on_delete,
                    cardinality: held.spec.cardinality,
                    required: reference_required(schema, &held.path),
                });
            }
        }
    }
    out
}
fn reference_required(schema: &Schema, path: &[PathSegment]) -> bool {
    let mut at = schema;
    for step in path {
        match (at, step) {
            (Schema::Object(object), PathSegment::Key(key)) => {
                if !object.required.contains(key) {
                    return false;
                }
                let Some(next) = object.fields.get(key) else {
                    return false;
                };
                at = next;
            }
            (Schema::Array(array), PathSegment::Index(_)) => at = &array.items,
            _ => return false,
        }
    }
    true
}
fn at_path_mut<'a>(value: &'a mut Value, path: &[PathSegment]) -> Option<&'a mut Value> {
    let mut at = value;
    for step in path {
        at = match step {
            PathSegment::Key(key) => at.get_mut(key)?,
            PathSegment::Index(index) => at.get_mut(*index)?,
        };
    }
    Some(at)
}
fn clear_reference(root: &mut Value, path: &[PathSegment], cardinality: Cardinality) {
    if path.is_empty() {
        return;
    }
    let (parent, last) = path.split_at(path.len() - 1);
    if let Some(container) = at_path_mut(root, parent) {
        match &last[0] {
            PathSegment::Key(key) => {
                container.as_object_mut().map(|map| map.remove(key));
            }
            PathSegment::Index(index) if cardinality == Cardinality::List => {
                if let Some(items) = container.as_array_mut()
                    && *index < items.len()
                {
                    items.remove(*index);
                }
            }
            _ => {}
        }
    }
}
fn remap_references(node: &mut Node, ids: &BTreeMap<String, String>, context: &Context) {
    for held in references(node, context) {
        let Some(new_id) = ids.get(&held.target) else {
            continue;
        };
        if let Some(value) = at_path_mut(layer_value(node, held.layer), &held.path) {
            match value {
                Value::String(id) => *id = new_id.clone(),
                Value::Object(map) if map.contains_key("ref") => {
                    map.insert("ref".into(), Value::String(new_id.clone()));
                }
                Value::Object(map) if map.contains_key("node") => {
                    map.insert("node".into(), Value::String(new_id.clone()));
                }
                _ => {}
            }
        }
    }
}
fn children(
    nodes: &OrdMap<String, Arc<Node>>,
    parent: &str,
    hierarchy: &str,
    context: &Context,
) -> Result<Vec<String>, Refusal> {
    let declaration = &context.registry().require_hierarchy(hierarchy)?.declaration;
    let mut found: Vec<&Node> = nodes
        .values()
        .filter(|n| {
            n.hierarchies
                .get(hierarchy)
                .and_then(|link| link.parent.as_deref())
                == Some(parent)
        })
        .map(Arc::as_ref)
        .collect();
    match &declaration.sort_key {
        Some(SortKey::Authored) => found.sort_by(|a, b| {
            a.hierarchies[hierarchy]
                .order
                .cmp(&b.hierarchies[hierarchy].order)
                .then(a.id.cmp(&b.id))
        }),
        Some(SortKey::Domain(path)) => found.sort_by(|a, b| {
            for component in path.split(',') {
                let a_value = domain_component(&a.domain_attributes, component.trim());
                let b_value = domain_component(&b.domain_attributes, component.trim());
                let comparison = compare_sort_values(a_value, b_value);
                if comparison != Ordering::Equal {
                    return comparison;
                }
            }
            a.id.cmp(&b.id)
        }),
        None => found.sort_by(|a, b| a.id.cmp(&b.id)),
    }
    Ok(found.into_iter().map(|node| node.id.clone()).collect())
}

fn domain_component<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    let mut at = value;
    for segment in path.split('.') {
        at = at.get(segment)?;
    }
    Some(at)
}
fn compare_sort_values(a: Option<&Value>, b: Option<&Value>) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(Value::Number(a)), Some(Value::Number(b))) => match (a.as_i64(), b.as_i64()) {
            (Some(a), Some(b)) => a.cmp(&b),
            _ => a
                .as_f64()
                .partial_cmp(&b.as_f64())
                .unwrap_or(Ordering::Equal),
        },
        (Some(Value::String(a)), Some(Value::String(b))) => a.cmp(b),
        (Some(Value::Bool(a)), Some(Value::Bool(b))) => a.cmp(b),
        (Some(Value::Array(a)), Some(Value::Array(b))) => {
            for (a, b) in a.iter().zip(b) {
                let compared = compare_sort_values(Some(a), Some(b));
                if compared != Ordering::Equal {
                    return compared;
                }
            }
            a.len().cmp(&b.len())
        }
        (Some(a), Some(b)) => a.to_string().cmp(&b.to_string()),
    }
}

#[cfg(test)]
#[path = "graph_data_tests.rs"]
mod tests;
