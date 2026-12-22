//! The generic edit verbs (`docs/cardo-wire-v3.md` §14): `node.set`, `node.patch`,
//! `node.link`, `node.unlink` and `node.remove` on any type declared
//! `edits: generic`. Each becomes core edits staged on the candidate, so the
//! owning domain's `validate` judges it like any other edit.

use super::failure;
use crate::service::DispatchFailure;
use cardo_core::graph_data::{GraphData, Link};
use cardo_core::{Context, CoreEdit, NodeEdits};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

pub(super) const VERBS: &[&str] = &[
    "node.link",
    "node.patch",
    "node.remove",
    "node.set",
    "node.unlink",
];

pub(crate) fn is_verb(operation: &str) -> bool {
    VERBS.contains(&operation)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetArgs {
    id: String,
    #[serde(rename = "type")]
    type_name: String,
    payload: Value,
    #[serde(default)]
    domain: Option<Value>,
    #[serde(default)]
    links: BTreeMap<String, LinkArgs>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LinkArgs {
    parent: Option<String>,
    #[serde(default)]
    order: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchArgs {
    id: String,
    #[serde(default)]
    set: Map<String, Value>,
    #[serde(default)]
    unset: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LinkVerbArgs {
    id: String,
    hierarchy: String,
    parent: String,
    #[serde(default)]
    order: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UnlinkArgs {
    id: String,
    hierarchy: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoveArgs {
    id: String,
}

fn parse<T: DeserializeOwned>(arguments: Value) -> Result<T, DispatchFailure> {
    serde_json::from_value(arguments).map_err(|e| failure("invalid_input", &e.to_string()))
}

/// Refuses unless `type_name` is declared `edits: generic`. With `generic`
/// false, as for a handler's proposal, any declared type passes. Nothing is
/// staged before this check. Answers the type's natural key.
fn require_generic(
    type_name: &str,
    context: &Context,
    generic: bool,
) -> Result<Vec<String>, DispatchFailure> {
    let entry = context
        .registry()
        .require_node_type(type_name)
        .map_err(super::refused)?;
    if generic && entry.declaration.edits != NodeEdits::Generic {
        return Err(DispatchFailure {
            code: "edit_refused".into(),
            message: format!("{type_name} is domain_only; edit it through its domain's edit kinds"),
            details: json!({"type": type_name, "edits": "domain_only"}),
        });
    }
    Ok(entry.declaration.natural_key.clone())
}

/// The type of an existing node, or `node_missing`.
fn existing<'a>(graph_data: &'a GraphData, id: &str) -> Result<&'a str, DispatchFailure> {
    graph_data
        .get(id)
        .map(|node| node.type_name.as_str())
        .ok_or_else(|| failure("node_missing", id))
}

fn key_field(path: &str) -> &str {
    path.split('.').next().unwrap_or(path)
}

/// The core edits one verb stages on `graph_data`.
pub(super) fn edits(
    verb: &str,
    arguments: Value,
    graph_data: &GraphData,
    context: &Context,
) -> Result<Vec<CoreEdit>, DispatchFailure> {
    verb_edits(verb, arguments, graph_data, context, true)
}

/// [`edits`], where `generic` says whether the type must be declared
/// `edits: generic`. A module handler's proposal (`sourced.rs`) may
/// write any type, `handlers_only` included.
pub(super) fn verb_edits(
    verb: &str,
    arguments: Value,
    graph_data: &GraphData,
    context: &Context,
    generic: bool,
) -> Result<Vec<CoreEdit>, DispatchFailure> {
    Ok(match verb {
        "node.set" => {
            let args: SetArgs = parse(arguments)?;
            let natural_key = require_generic(&args.type_name, context, generic)?;
            let current = graph_data.get(&args.id);
            let domain = args
                .domain
                .or_else(|| current.map(|node| node.domain_attributes.clone()))
                .unwrap_or_else(|| json!({}));
            if let Some(node) = current {
                if node.type_name != args.type_name {
                    return Err(failure(
                        "node_type_mismatch",
                        &format!(
                            "{} is a {}, not a {}",
                            args.id, node.type_name, args.type_name
                        ),
                    ));
                }
                // A replace keeps the node's identity, so it keeps its key.
                let field_of = |payload: &'_ Value, domain: &'_ Value, field: &str| {
                    payload.get(field).or_else(|| domain.get(field)).cloned()
                };
                if let Some(field) = natural_key.iter().find(|field| {
                    field_of(&node.payload, &node.domain_attributes, field)
                        != field_of(&args.payload, &domain, field)
                }) {
                    return Err(failure(
                        "natural_key_mismatch",
                        &format!("{} key field {field:?} cannot change", args.id),
                    ));
                }
            }
            let mut edits = vec![CoreEdit::PutById {
                id: args.id.clone(),
                type_name: args.type_name,
                payload: args.payload,
                domain,
            }];
            // A created node is a root in every hierarchy its links omit.
            edits.extend(
                args.links
                    .into_iter()
                    .map(|(hierarchy, link)| CoreEdit::SetLink {
                        id: args.id.clone(),
                        hierarchy,
                        link: Link {
                            parent: link.parent,
                            order: link.order,
                        },
                    }),
            );
            edits
        }
        "node.patch" => {
            let args: PatchArgs = parse(arguments)?;
            if args.set.is_empty() && args.unset.is_empty() {
                return Err(failure("invalid_input", "node.patch needs set or unset"));
            }
            let natural_key = require_generic(existing(graph_data, &args.id)?, context, generic)?;
            if let Some(path) = args
                .set
                .keys()
                .chain(&args.unset)
                .find(|path| natural_key.iter().any(|f| f == key_field(path)))
            {
                return Err(failure(
                    "natural_key_mismatch",
                    &format!("{path:?} is a natural key field of {}", args.id),
                ));
            }
            vec![CoreEdit::PatchPayload {
                id: args.id,
                set: args.set,
                unset: args.unset,
            }]
        }
        "node.link" => {
            let args: LinkVerbArgs = parse(arguments)?;
            require_generic(existing(graph_data, &args.id)?, context, generic)?;
            vec![CoreEdit::SetLink {
                id: args.id,
                hierarchy: args.hierarchy,
                link: Link {
                    parent: Some(args.parent),
                    order: args.order,
                },
            }]
        }
        "node.unlink" => {
            let args: UnlinkArgs = parse(arguments)?;
            require_generic(existing(graph_data, &args.id)?, context, generic)?;
            vec![CoreEdit::SetLink {
                id: args.id,
                hierarchy: args.hierarchy,
                link: Link {
                    parent: None,
                    order: None,
                },
            }]
        }
        _ => {
            let args: RemoveArgs = parse(arguments)?;
            require_generic(existing(graph_data, &args.id)?, context, generic)?;
            vec![CoreEdit::Delete(vec![args.id])]
        }
    })
}
