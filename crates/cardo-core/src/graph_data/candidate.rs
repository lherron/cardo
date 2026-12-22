//! Staged node changes, identity handling and validation.

use super::*;

impl Candidate {
    /// The node with this id as the edits so far left it.
    pub fn get(&self, id: &str) -> Option<&Arc<Node>> {
        self.nodes.get(id)
    }
    /// Every node by id, in id order.
    pub fn nodes(&self) -> &OrdMap<String, Arc<Node>> {
        &self.nodes
    }
    /// The ids created, changed and deleted so far.
    pub fn changes(&self) -> &Changes {
        &self.changes
    }
    /// The graph revision this candidate was copied from.
    pub fn base_revision(&self) -> u64 {
        self.base_revision
    }
    /// Adds a node and stamps both its revisions with the next one. Refuses an id
    /// already in use.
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

    /// Replaces a node's whole payload or domain-attribute object.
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
    /// Sets one top-level field of a layer.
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
    /// Sets a node's link in one declared hierarchy, replacing the link it had.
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
    /// Key-addressed targets (ingest §2.1) resolve first, against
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

    /// Checks the structure of every node, and the schemas of the created and changed
    /// ones.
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
