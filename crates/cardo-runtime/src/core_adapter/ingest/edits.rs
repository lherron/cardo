//! Stamped node identity, sweeping, dependency ordering and refusal isolation.

use super::*;

/// A provider's edits: only upsert and remove_by_key, only on the types the
/// operation writes, and never choosing `source`, which the runtime stamps
/// with the binding (§3.1, §3.2).
pub(super) fn decode_ingest_edits(
    edits: Vec<Value>,
    writes: &[String],
    binding: &str,
) -> Result<Vec<CoreEdit>, DispatchFailure> {
    let refuse = |message: String| failure("ingest_edit_refused", &message);
    let declared = |type_name: &str| {
        if writes.iter().any(|written| written == type_name) {
            Ok(())
        } else {
            Err(refuse(format!(
                "{type_name:?} is not a type this operation writes"
            )))
        }
    };
    edits
        .into_iter()
        .map(|edit| {
            let Value::Object(mut body) = edit else {
                return Err(refuse("an edit is an object".into()));
            };
            let kind = match body.remove("kind") {
                Some(Value::String(kind)) => kind,
                _ => return Err(refuse("an edit names its kind".into())),
            };
            let edit = cardo_core::decode_core_edit(&kind, Value::Object(body))
                .ok_or_else(|| refuse(format!("{kind:?} is not upsert or remove_by_key")))?
                .map_err(|refusal| refuse(refusal.to_string()))?;
            match edit {
                CoreEdit::Upsert {
                    type_name,
                    key,
                    payload,
                    domain,
                    hierarchies,
                } => {
                    declared(&type_name)?;
                    let mut domain = match domain {
                        Value::Object(domain) => domain,
                        _ => return Err(refuse("an upsert's domain is an object".into())),
                    };
                    if domain.contains_key("source") {
                        return Err(refuse(
                            "the runtime stamps source with the binding; a provider cannot \
                             choose it"
                                .into(),
                        ));
                    }
                    domain.insert("source".into(), json!(binding));
                    // Key-addressed targets pass through: the kernel
                    // resolves them when the batch applies (§2.1).
                    Ok(CoreEdit::Upsert {
                        type_name,
                        key,
                        payload,
                        domain: Value::Object(domain),
                        hierarchies,
                    })
                }
                CoreEdit::RemoveByKey { type_name, key } => {
                    declared(&type_name)?;
                    Ok(CoreEdit::RemoveByKey { type_name, key })
                }
                _ => Err(refuse(format!("{kind:?} is not upsert or remove_by_key"))),
            }
        })
        .collect()
}

/// A node type and the canonical JSON of its key values, in declared order.
pub(super) type Key = (String, String);

fn canonical(type_name: &str, fields: &[String], key: &Map<String, Value>) -> Option<Key> {
    let values: Option<Vec<&Value>> = fields.iter().map(|field| key.get(field)).collect();
    Some((
        type_name.to_owned(),
        match values {
            Some(values) => serde_json::to_string(&values),
            // A malformed key can still refuse beside a valid unit. Keep its
            // original object as a durable identity rather than losing it.
            None => serde_json::to_string(key),
        }
        .expect("key values serialise"),
    ))
}

/// The key an upsert or remove_by_key names.
pub(super) fn edit_key(edit: &CoreEdit, context: &Context) -> Option<Key> {
    let (type_name, key) = match edit {
        CoreEdit::Upsert { type_name, key, .. } | CoreEdit::RemoveByKey { type_name, key } => {
            (type_name, key)
        }
        _ => return None,
    };
    let entry = context.registry().node_types().get(type_name)?;
    canonical(type_name, &entry.declaration.natural_key, key)
}

/// A `live_until` value (projections v1 §4): `null` or absent is "live
/// until removed", otherwise an RFC 3339 time in ms.
fn live_until(value: Option<&Value>) -> Result<Option<i64>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => crate::clock::parse_rfc3339(text)
            .map(Some)
            .ok_or_else(|| format!("live_until {text:?} is not an RFC 3339 time")),
        Some(other) => Err(format!(
            "live_until {other} is not an RFC 3339 time or null"
        )),
    }
}

/// Turns every upsert whose `live_until` is at or before `now` into a
/// `remove_by_key` for its key: dropping it would leave an older live
/// version of the node in place (projections v1 §4).
pub(super) fn expire(
    edits: Vec<CoreEdit>,
    now: i64,
    context: &Context,
) -> Result<Vec<CoreEdit>, DispatchFailure> {
    edits
        .into_iter()
        .map(|edit| {
            let CoreEdit::Upsert {
                type_name,
                key,
                payload,
                domain,
                hierarchies,
            } = edit
            else {
                return Ok(edit);
            };
            let attribute = context
                .registry()
                .node_types()
                .get(&type_name)
                .and_then(|entry| entry.declaration.live_until.as_deref());
            let expired = match attribute {
                Some(attribute) => live_until(domain.get(attribute))
                    .map_err(|message| failure("ingest_edit_refused", &message))?
                    .is_some_and(|at| at <= now),
                None => false,
            };
            Ok(if expired {
                CoreEdit::RemoveByKey { type_name, key }
            } else {
                CoreEdit::Upsert {
                    type_name,
                    key,
                    payload,
                    domain,
                    hierarchies,
                }
            })
        })
        .collect()
}

/// Order only adjacent removes: an upsert between runs may renew a key
/// removed by an earlier expired upsert. Depth comes from the pre-commit
/// graph and includes parents in every hierarchy, not just one lineage.
///
/// A remove can land in a later run than its ancestor's: the provider resends
/// an expired parent ahead of a live upsert, and the sweep appends the expired
/// children it never resent. A remove whose key no other edit in the batch
/// touches commutes with every upsert, so it first moves up to just before the
/// earliest ancestor remove, joining that run.
pub(super) fn order_remove_runs<D: Rules>(
    edits: &mut Vec<CoreEdit>,
    graph: &Graph<D>,
    context: &Context,
) {
    fn depth<D: Rules>(
        id: &str,
        graph: &Graph<D>,
        depths: &mut BTreeMap<String, usize>,
        visiting: &mut BTreeSet<String>,
    ) -> usize {
        if let Some(depth) = depths.get(id) {
            return *depth;
        }
        // Separate hierarchies can form a cycle together. There is no
        // child-first order for that graph; leave refusal to the commit.
        if !visiting.insert(id.to_owned()) {
            return 0;
        }
        let result = graph.graph_data().get(id).map_or(0, |node| {
            node.hierarchies
                .values()
                .filter_map(|link| link.parent.as_deref())
                .map(|parent| 1 + depth(parent, graph, depths, visiting))
                .max()
                .unwrap_or(0)
        });
        visiting.remove(id);
        depths.insert(id.to_owned(), result);
        result
    }

    if !edits
        .iter()
        .any(|edit| matches!(edit, CoreEdit::RemoveByKey { .. }))
    {
        return;
    }
    let nodes: BTreeMap<Key, &Node> = graph
        .graph_data()
        .nodes()
        .values()
        .filter_map(|node| stamped_node(node, context).map(|stamped| (stamped.key, node.as_ref())))
        .collect();
    let mut uses: BTreeMap<Key, usize> = BTreeMap::new();
    for key in edits.iter().filter_map(|edit| edit_key(edit, context)) {
        *uses.entry(key).or_default() += 1;
    }
    // Per edit: the node a remove deletes, and whether no other edit touches it.
    let mut removed: Vec<Option<(&Node, bool)>> = edits
        .iter()
        .map(|edit| match edit {
            CoreEdit::RemoveByKey { .. } => edit_key(edit, context).and_then(|key| {
                let free = uses.get(&key) == Some(&1);
                nodes.get(&key).map(|node| (*node, free))
            }),
            _ => None,
        })
        .collect();
    for index in 0..edits.len() {
        let Some((node, true)) = removed[index] else {
            continue;
        };
        let mut ancestors = BTreeSet::new();
        let mut pending: Vec<&str> = node
            .hierarchies
            .values()
            .filter_map(|link| link.parent.as_deref())
            .collect();
        while let Some(id) = pending.pop() {
            if let Some(parent) = graph.graph_data().get(id)
                && ancestors.insert(id)
            {
                pending.extend(
                    parent
                        .hierarchies
                        .values()
                        .filter_map(|link| link.parent.as_deref()),
                );
            }
        }
        let target = removed[..index]
            .iter()
            .position(|r| r.is_some_and(|(parent, _)| ancestors.contains(parent.id.as_str())));
        if let Some(target) = target {
            let edit = edits.remove(index);
            edits.insert(target, edit);
            let entry = removed.remove(index);
            removed.insert(target, entry);
        }
    }
    let mut depths = BTreeMap::new();
    let mut visiting = BTreeSet::new();
    for run in edits.split_mut(|edit| !matches!(edit, CoreEdit::RemoveByKey { .. })) {
        // sort_by_cached_key is stable, preserving provider order at equal
        // depths. A missing key is a no-op remove with depth zero.
        run.sort_by_cached_key(|edit| {
            std::cmp::Reverse(
                edit_key(edit, context)
                    .and_then(|key| nodes.get(&key))
                    .map_or(0, |node| depth(&node.id, graph, &mut depths, &mut visiting)),
            )
        });
    }
}

/// A node a binding stamped, with its key and its `live_until`.
pub(super) struct Stamped {
    type_name: String,
    pub(super) key: Key,
    fields: Map<String, Value>,
    pub(super) live_until: Option<i64>,
}

impl Stamped {
    pub(super) fn remove(&self) -> CoreEdit {
        CoreEdit::RemoveByKey {
            type_name: self.type_name.clone(),
            key: self.fields.clone(),
        }
    }
}

/// Every keyed node stamped with `binding` as its `source`. A
/// `live_until` that isn't a time is treated as live: the commit that
/// wrote it already checked it.
pub(super) fn stamped<D: Rules>(
    graph: &Graph<D>,
    binding: &str,
    context: &Context,
) -> Vec<Stamped> {
    graph
        .graph_data()
        .nodes()
        .values()
        .filter(|node| {
            node.domain_attributes.get("source").and_then(Value::as_str) == Some(binding)
        })
        .filter_map(|node| stamped_node(node, context))
        .collect()
}

pub(super) fn stamped_node(node: &Node, context: &Context) -> Option<Stamped> {
    let entry = context.registry().node_types().get(&node.type_name)?;
    let declaration = &entry.declaration;
    let fields: Map<String, Value> = declaration
        .natural_key
        .iter()
        .map(|field| {
            [&node.payload, &node.domain_attributes]
                .into_iter()
                .find_map(|layer| layer.get(field))
                .map(|value| (field.clone(), value.clone()))
        })
        .collect::<Option<_>>()?;
    let key = canonical(&node.type_name, &declaration.natural_key, &fields)?;
    let live_until = declaration.live_until.as_deref().and_then(|attribute| {
        live_until(node.domain_attributes.get(attribute))
            .ok()
            .flatten()
    });
    Some(Stamped {
        type_name: node.type_name.clone(),
        key,
        fields,
        live_until,
    })
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Quarantined {
    #[serde(rename = "type")]
    pub(super) type_name: String,
    pub(super) key: Map<String, Value>,
    pub(super) error: Value,
    pub(super) since_ms: i64,
    pub(super) last_ms: i64,
    pub(super) attempts: u64,
}

pub(super) fn quarantine<D: Rules>(
    graph: &Graph<D>,
    binding: &str,
    context: &Context,
) -> BTreeMap<Key, Quarantined> {
    graph
        .graph_data()
        .get(&cursor_id(binding))
        .and_then(|node| node.payload.get("quarantine"))
        .and_then(|value| serde_json::from_value::<Vec<Quarantined>>(value.clone()).ok())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|entry| {
            let key = match context.registry().node_types().get(&entry.type_name) {
                Some(node_type) => canonical(
                    &entry.type_name,
                    &node_type.declaration.natural_key,
                    &entry.key,
                )?,
                None => (
                    entry.type_name.clone(),
                    serde_json::to_string(&entry.key).expect("key serialises"),
                ),
            };
            Some((key, entry))
        })
        .collect()
}

/// Connected components of touched nodes only. Edges include both the
/// incoming relationships and the pre-run relationships being replaced.
pub(super) fn isolation_units<D: Rules>(
    edits: &[CoreEdit],
    graph: &Graph<D>,
    context: &Context,
) -> Vec<Vec<usize>> {
    let mut by_key: BTreeMap<Key, usize> = BTreeMap::new();
    let mut parents: Vec<usize> = (0..edits.len()).collect();
    fn root(parents: &mut [usize], index: usize) -> usize {
        if parents[index] != index {
            parents[index] = root(parents, parents[index]);
        }
        parents[index]
    }
    fn join(parents: &mut [usize], a: usize, b: usize) {
        let a = root(parents, a);
        let b = root(parents, b);
        parents[b] = a;
    }
    for (index, edit) in edits.iter().enumerate() {
        if let Some(key) = edit_key(edit, context)
            && let Some(previous) = by_key.insert(key, index)
        {
            join(&mut parents, index, previous);
        }
    }
    let by_id: BTreeMap<&str, usize> = graph
        .graph_data()
        .nodes()
        .values()
        .filter_map(|node| {
            let key = stamped_node(node, context)?.key;
            by_key.get(&key).map(|index| (node.id.as_str(), *index))
        })
        .collect();
    let keyed = |target: &KeyedTarget| {
        let declaration = &context
            .registry()
            .node_types()
            .get(&target.type_name)?
            .declaration;
        let key = canonical(&target.type_name, &declaration.natural_key, &target.key)?;
        by_key.get(&key).copied()
    };
    let mut edge = |index: usize, value: &Value| {
        let other = KeyedTarget::from_value(value)
            .as_ref()
            .and_then(&keyed)
            .or_else(|| value.as_str().and_then(|id| by_id.get(id).copied()));
        if let Some(other) = other {
            join(&mut parents, index, other);
        }
    };
    for (index, edit) in edits.iter().enumerate() {
        let (type_name, payload, domain) = match edit {
            CoreEdit::Upsert {
                type_name,
                payload,
                domain,
                hierarchies,
                ..
            } => {
                for target in hierarchies.values().flatten() {
                    edge(index, &json!(target));
                }
                (type_name, Some(payload), Some(domain))
            }
            CoreEdit::RemoveByKey { type_name, .. } => (type_name, None, None),
            _ => continue,
        };
        let schemas = [
            context
                .registry()
                .node_types()
                .get(type_name)
                .map(|e| &e.declaration.payload),
            context.registry().domain_attributes(type_name),
        ];
        for (schema, value) in schemas.into_iter().zip([payload, domain]) {
            if let (Some(schema), Some(value)) = (schema, value) {
                let mut value = value.clone();
                let _: Result<(), ()> = schema.reference_slots_mut(&mut value, &mut |value, _| {
                    edge(index, value);
                    Ok(())
                });
            }
        }
    }
    for node in graph.graph_data().nodes().values() {
        let Some(index) = by_id.get(node.id.as_str()).copied() else {
            continue;
        };
        for parent in node
            .hierarchies
            .values()
            .filter_map(|link| link.parent.as_ref())
        {
            edge(index, &json!(parent));
        }
        for (schema, value) in [
            (
                context
                    .registry()
                    .node_types()
                    .get(&node.type_name)
                    .map(|e| &e.declaration.payload),
                &node.payload,
            ),
            (
                context.registry().domain_attributes(&node.type_name),
                &node.domain_attributes,
            ),
        ] {
            if let Some(schema) = schema {
                for reference in schema.held_references(value) {
                    edge(index, &json!(reference.target));
                }
            }
        }
    }
    let mut units: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for index in 0..edits.len() {
        units
            .entry(root(&mut parents, index))
            .or_default()
            .push(index);
    }
    units.into_values().collect()
}
