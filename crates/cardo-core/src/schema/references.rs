//! Walk declared and held references and mutable reference slots.

use super::*;

impl Schema {
    /// Every reference field this schema declares, at any depth.
    pub fn declared_references(&self) -> Vec<DeclaredReference<'_>> {
        let mut out = Vec::new();
        self.walk_declared(&mut Vec::new(), &mut out);
        out
    }

    fn walk_declared<'a>(
        &'a self,
        path: &mut Vec<DeclaredStep>,
        out: &mut Vec<DeclaredReference<'a>>,
    ) {
        let mut push = |kind, spec| {
            out.push(DeclaredReference {
                path: path.clone(),
                kind,
                spec,
            })
        };
        match self {
            Self::Reference(r) => push(ReferenceKind::Reference, r),
            Self::ReferenceOrLiteral(r) => push(ReferenceKind::ReferenceOrLiteral, &r.reference),
            Self::PortReference(r) => push(ReferenceKind::PortReference, &r.reference),
            Self::Object(o) => {
                for (name, field) in &o.fields {
                    path.push(DeclaredStep::Field(name.clone()));
                    field.walk_declared(path, out);
                    path.pop();
                }
            }
            Self::Array(a) => {
                path.push(DeclaredStep::Items);
                a.items.walk_declared(path, out);
                path.pop();
            }
            _ => {}
        }
    }

    /// Whether any value of this schema can hold a reference. Walks the
    /// declaration only; it allocates nothing.
    pub fn may_hold_references(&self) -> bool {
        match self {
            Self::Reference(_) | Self::ReferenceOrLiteral(_) | Self::PortReference(_) => true,
            Self::Object(o) => o.fields.values().any(Schema::may_hold_references),
            Self::Array(a) => a.items.may_hold_references(),
            _ => false,
        }
    }

    /// Every reference `value` holds. Assumes `value` passed [`Schema::check`];
    /// a malformed slot is skipped, never guessed at.
    pub fn held_references<'a>(&'a self, value: &Value) -> Vec<HeldReference<'a>> {
        let mut out = Vec::new();
        self.walk_held(value, &mut Vec::new(), &mut out);
        out
    }

    fn walk_held<'a>(
        &'a self,
        value: &Value,
        path: &mut Vec<PathSegment>,
        out: &mut Vec<HeldReference<'a>>,
    ) {
        match self {
            Self::Reference(r) => r.for_items(value, path, |item, path| {
                if let Some(id) = item.as_str() {
                    out.push(HeldReference {
                        path: path.to_vec(),
                        kind: ReferenceKind::Reference,
                        spec: r,
                        target: id.into(),
                        port: None,
                    });
                }
            }),
            Self::ReferenceOrLiteral(r) => {
                if let Some(id) = value.get("ref").and_then(Value::as_str) {
                    out.push(HeldReference {
                        path: path.clone(),
                        kind: ReferenceKind::ReferenceOrLiteral,
                        spec: &r.reference,
                        target: id.into(),
                        port: None,
                    });
                } else if let Some(literal) = value.get("literal") {
                    path.push(PathSegment::Key("literal".into()));
                    r.literal.walk_held(literal, path, out);
                    path.pop();
                }
            }
            Self::PortReference(r) => r.reference.for_items(value, path, |item, path| {
                if let (Some(node), Some(port)) = (
                    item.get("node").and_then(Value::as_str),
                    item.get("port").and_then(Value::as_str),
                ) {
                    out.push(HeldReference {
                        path: path.to_vec(),
                        kind: ReferenceKind::PortReference,
                        spec: &r.reference,
                        target: node.into(),
                        port: Some(port.into()),
                    });
                }
            }),
            Self::Object(o) => {
                let Some(map) = value.as_object() else { return };
                for (name, field) in &o.fields {
                    if !field.may_hold_references() {
                        continue;
                    }
                    if let Some(child) = map.get(name) {
                        path.push(PathSegment::Key(name.clone()));
                        field.walk_held(child, path, out);
                        path.pop();
                    }
                }
            }
            Self::Array(a) => {
                let Some(items) = value.as_array() else {
                    return;
                };
                if !a.items.may_hold_references() {
                    return;
                }
                for (index, item) in items.iter().enumerate() {
                    path.push(PathSegment::Index(index));
                    a.items.walk_held(item, path, out);
                    path.pop();
                }
            }
            _ => {}
        }
    }
}

impl Schema {
    /// Hands `slot` every place `value` holds a node id at a position this
    /// schema declares a reference: a `reference` value or list item, a
    /// `reference_or_literal`'s `ref`, a `port_reference`'s `node`, at any
    /// declared depth. The mutable sibling of [`Schema::held_references`];
    /// a slot need not hold an id yet (keyed upsert targets, T-12184).
    pub fn reference_slots_mut<E>(
        &self,
        value: &mut Value,
        slot: &mut impl FnMut(&mut Value, &[PathSegment]) -> Result<(), E>,
    ) -> Result<(), E> {
        self.walk_slots_mut(value, &mut Vec::new(), slot)
    }

    fn walk_slots_mut<E>(
        &self,
        value: &mut Value,
        path: &mut Vec<PathSegment>,
        slot: &mut impl FnMut(&mut Value, &[PathSegment]) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self::Reference(r) => r.for_items_mut(value, path, &mut |item, path| slot(item, path)),
            Self::ReferenceOrLiteral(r) => {
                let Some(map) = value.as_object_mut() else {
                    return Ok(());
                };
                if let Some(id) = map.get_mut("ref") {
                    path.push(PathSegment::Key("ref".into()));
                    let outcome = slot(id, path);
                    path.pop();
                    outcome
                } else if let Some(literal) = map.get_mut("literal") {
                    path.push(PathSegment::Key("literal".into()));
                    let outcome = r.literal.walk_slots_mut(literal, path, slot);
                    path.pop();
                    outcome
                } else {
                    Ok(())
                }
            }
            Self::PortReference(r) => {
                r.reference
                    .for_items_mut(value, path, &mut |item, path| match item.get_mut("node") {
                        Some(node) => {
                            path.push(PathSegment::Key("node".into()));
                            let outcome = slot(node, path);
                            path.pop();
                            outcome
                        }
                        None => Ok(()),
                    })
            }
            Self::Object(o) => {
                let Some(map) = value.as_object_mut() else {
                    return Ok(());
                };
                for (name, field) in &o.fields {
                    if !field.may_hold_references() {
                        continue;
                    }
                    if let Some(child) = map.get_mut(name) {
                        path.push(PathSegment::Key(name.clone()));
                        let outcome = field.walk_slots_mut(child, path, slot);
                        path.pop();
                        outcome?;
                    }
                }
                Ok(())
            }
            Self::Array(a) => {
                if !a.items.may_hold_references() {
                    return Ok(());
                }
                let Some(items) = value.as_array_mut() else {
                    return Ok(());
                };
                for (index, item) in items.iter_mut().enumerate() {
                    path.push(PathSegment::Index(index));
                    let outcome = a.items.walk_slots_mut(item, path, slot);
                    path.pop();
                    outcome?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

impl ReferenceSchema {
    fn for_items_mut<E>(
        &self,
        value: &mut Value,
        path: &mut Vec<PathSegment>,
        item: &mut impl FnMut(&mut Value, &mut Vec<PathSegment>) -> Result<(), E>,
    ) -> Result<(), E> {
        match (self.cardinality, value.as_array_mut()) {
            (Cardinality::List, Some(items)) => {
                for (index, value) in items.iter_mut().enumerate() {
                    path.push(PathSegment::Index(index));
                    let outcome = item(value, path);
                    path.pop();
                    outcome?;
                }
                Ok(())
            }
            (Cardinality::List, None) => Ok(()),
            (Cardinality::One, _) => item(value, path),
        }
    }

    pub(super) fn for_items(
        &self,
        value: &Value,
        path: &mut Vec<PathSegment>,
        mut item: impl FnMut(&Value, &[PathSegment]),
    ) {
        match (self.cardinality, value.as_array()) {
            (Cardinality::List, Some(items)) => {
                for (index, value) in items.iter().enumerate() {
                    path.push(PathSegment::Index(index));
                    item(value, path);
                    path.pop();
                }
            }
            (Cardinality::List, None) => {}
            (Cardinality::One, _) => item(value, path),
        }
    }
}
