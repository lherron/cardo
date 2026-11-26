//! Discover, clear and remap declared node references.

use super::*;

pub(super) fn matches_targets(targets: &Targets, node: &Node, context: &Context) -> bool {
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

pub(super) struct Reference {
    pub(super) layer: NodeLayer,
    pub(super) path: Vec<PathSegment>,
    pub(super) target: String,
    pub(super) port: Option<String>,
    pub(super) display: String,
    pub(super) targets: Targets,
    pub(super) on_delete: OnDelete,
    pub(super) cardinality: Cardinality,
    pub(super) required: bool,
}
pub(super) fn references(node: &Node, context: &Context) -> Vec<Reference> {
    references_to(node, context, |_| true)
}

/// The references `node` holds whose target `wanted` accepts. Only those are
/// rendered into a full [`Reference`].
pub(super) fn references_to(
    node: &Node,
    context: &Context,
    wanted: impl Fn(&str) -> bool,
) -> Vec<Reference> {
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
pub(super) fn clear_reference(root: &mut Value, path: &[PathSegment], cardinality: Cardinality) {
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
pub(super) fn remap_references(node: &mut Node, ids: &BTreeMap<String, String>, context: &Context) {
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
