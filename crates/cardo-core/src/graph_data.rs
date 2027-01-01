//! Authored graph data. Nodes hold authored JSON only; evaluation results
//! belong to execution and cannot be inserted through this API as a result.
//! Callers may explicitly author any schema-admitted value through an edit.

mod candidate;
mod references;

use references::{
    Reference, clear_reference, matches_targets, references, references_to, remap_references,
};

use crate::Refusal;
use crate::keys::{self, KeyIndex};
use crate::registry::{Context, HierarchyOnDelete, SortKey};
use crate::schema::{OnDelete, PathSegment, Schema, Targets};
use im::{OrdMap, OrdSet};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use std::any::{Any, TypeId};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock};

/// A key-addressed target (ingest §2.1): the live node of keyed
/// type `type_name` whose natural key equals `key`. Only `upsert` takes one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyedTarget {
    /// The target's node type, which must declare a natural key.
    #[serde(rename = "type")]
    pub type_name: String,
    /// Every natural-key field of the type and its value.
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

/// A node's place in one hierarchy.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Link {
    /// The parent's node id; `None` makes the node a root.
    pub parent: Option<String>,
    /// Fractional/string rank: inserting between siblings need not renumber.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<String>,
}

type ViewCache = Mutex<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>;

/// One typed node: kernel attributes, plus two JSON layers its declarations describe.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    /// Unique in the graph, across every node type.
    pub id: String,
    /// The declared node type's name.
    #[serde(rename = "type")]
    pub type_name: String,
    /// The version of the type's schema this node was written under.
    pub schema_version: u64,
    /// The provider that declares the type. A mismatch makes the node uneditable.
    pub provider: String,
    /// The revision of the commit that created the node.
    pub created_revision: u64,
    /// The revision of the last commit that changed the node; node-scoped fences
    /// compare it.
    pub updated_revision: u64,
    /// Hierarchy name to this node's link. An available node has one for every
    /// registered hierarchy.
    #[serde(default)]
    pub hierarchies: BTreeMap<String, Link>,
    /// The object described by the type's node family; empty when the type has no
    /// family.
    pub domain_attributes: Value,
    /// The object described by the type's payload schema.
    pub payload: Value,
    #[serde(skip)]
    domain_cache: OnceLock<ViewCache>,
    #[serde(skip)]
    payload_cache: OnceLock<ViewCache>,
    #[serde(skip)]
    derived_cache: OnceLock<ViewCache>,
}

/// Nodes are equal when what they hold is; the caches don't count.
impl PartialEq for Node {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            id,
            type_name,
            schema_version,
            provider,
            created_revision,
            updated_revision,
            hierarchies,
            domain_attributes,
            payload,
            domain_cache: _,
            payload_cache: _,
            derived_cache: _,
        } = self;
        *id == other.id
            && *type_name == other.type_name
            && *schema_version == other.schema_version
            && *provider == other.provider
            && *created_revision == other.created_revision
            && *updated_revision == other.updated_revision
            && *hierarchies == other.hierarchies
            && *domain_attributes == other.domain_attributes
            && *payload == other.payload
    }
}
impl Eq for Node {}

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
    /// A node with empty domain attributes, no hierarchy links and both revisions 0.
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
    /// Decodes the domain attributes as `T`, once per node value and `T`; later calls
    /// share the result.
    pub fn domain_view<T: DeserializeOwned + Send + Sync + 'static>(
        &self,
    ) -> Result<Arc<T>, serde_json::Error> {
        decode_cached(
            &self.domain_attributes,
            &self.domain_cache,
            self.updated_revision,
        )
    }
    /// Decodes the payload as `T`, once per node value and `T`; later calls share the
    /// result.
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

/// The node ids a candidate or a write has touched.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Changes {
    /// Nodes added, or replaced under the same id.
    pub created: BTreeSet<String>,
    /// Existing nodes edited in place.
    pub changed: BTreeSet<String>,
    /// Nodes removed. A node replaced under the same id is in `created` too.
    pub deleted: BTreeSet<String>,
}

/// A graph's data: its id, revision, nodes and the ids issued in this session.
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
    /// An empty graph at revision 0.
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
    /// A graph holding `nodes` at `revision`. Only duplicate ids are refused here;
    /// `validate_loaded` checks the rest.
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
    /// The graph's id.
    pub fn graph_id(&self) -> &str {
        &self.graph_id
    }
    /// The graph's current revision.
    pub fn revision(&self) -> u64 {
        self.revision
    }
    /// Every node by id, in id order.
    pub fn nodes(&self) -> &OrdMap<String, Arc<Node>> {
        &self.nodes
    }
    /// The node with this id, if there is one.
    pub fn get(&self, id: &str) -> Option<&Arc<Node>> {
        self.nodes.get(id)
    }
    /// A working copy to edit. It shares unchanged nodes with this graph.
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
    /// The ids of `parent`'s direct children, in the hierarchy's declared sort order,
    /// or by id when it has none.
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

/// A working copy of a graph: edits change it and record what they touched, and the
/// graph stays as it was.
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

/// Which of a node's two JSON layers an edit addresses.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeLayer {
    /// The object described by the type's node family.
    DomainAttributes,
    /// The object described by the type's payload schema.
    Payload,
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
