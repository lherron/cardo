//! Product-neutral private-to-public identity projection.
//!
//! Transferred from the host's symbol identity map with the Arris vocabulary
//! factored out. The mechanism — exact and substring substitution over JSON,
//! tracking which private identities were consumed — is product-neutral. The
//! vocabulary — which keys name identities, what kind label is stamped, where
//! the consumed identities are reported — is product-supplied: each product
//! registers its entries as opaque values and its key names as a vocabulary.
//!
//! Entries stay opaque: the map stores the transport identity plus one
//! product value (the member reference, whatever shape the product uses) and
//! never inspects it.

use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// One private identity's public projection.
#[derive(Debug, Clone, PartialEq)]
pub struct PublicIdentity {
    /// The private evaluation identity. Never published.
    pub evaluation_id: String,
    /// The public transport identity. Published in place of the private one.
    pub transport_id: String,
    /// The product's own reference for this identity. Opaque here.
    pub member: Value,
}

/// Which JSON keys name identities in one product's records.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionVocabulary {
    /// Keys whose string value is an identity when it matches an entry
    /// (e.g. the record, surface, edge and source id keys).
    pub direct_keys: &'static [&'static str],
    /// Key naming the reader of an input, and the `*_ref` key the public
    /// member reference is reported under.
    pub reader_key: &'static str,
    pub reader_ref_key: &'static str,
    /// Key naming the producer whose output was consumed, and its ref key.
    pub producer_key: &'static str,
    pub producer_ref_key: &'static str,
    /// Key and label stamped beside every projected identity.
    pub transport_key: &'static str,
    pub member_key: &'static str,
    pub identity_kind_key: &'static str,
    pub identity_kind_label: &'static str,
    /// Key under which the consumed identities are collected on a projected
    /// public value.
    pub identities_key: &'static str,
    /// Record-vocabulary keys the dependency derivation reads: the object id
    /// key, the input kinds that name a reference target or a consumed
    /// producer output, and the keys holding those names.
    pub object_key: &'static str,
    pub reference_kind: &'static str,
    pub reference_target_key: &'static str,
    pub result_kind: &'static str,
}

/// The private-to-public projection for one job's captured snapshot.
#[derive(Debug, Clone, Default)]
pub struct IdentityMap {
    entries: BTreeMap<String, PublicIdentity>,
    vocabulary: Option<ProjectionVocabulary>,
}

impl IdentityMap {
    pub fn new(
        entries: BTreeMap<String, PublicIdentity>,
        vocabulary: ProjectionVocabulary,
    ) -> Self {
        IdentityMap {
            entries,
            vocabulary: Some(vocabulary),
        }
    }

    /// A map with no vocabulary projects nothing and holds no entries. Used
    /// for jobs whose product supplied no identities.
    pub fn empty() -> Self {
        IdentityMap {
            entries: BTreeMap::new(),
            vocabulary: None,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn vocabulary(&self) -> Option<&ProjectionVocabulary> {
        self.vocabulary.as_ref()
    }

    /// The private-to-public entries, keyed by private identity.
    pub fn entries(&self) -> &BTreeMap<String, PublicIdentity> {
        &self.entries
    }

    /// Serialized size of the map's own keys and projected identities,
    /// counted the same way as every other retained field so one number
    /// covers the whole job.
    pub fn retained_bytes(&self) -> usize {
        self.entries
            .iter()
            .map(|(key, id)| {
                key.len() + encoded_len(&json!(id.member)) + id.transport_id.len()
            })
            .sum()
    }

    pub fn project_snapshot(&self, values: &[Value]) -> Vec<Value> {
        let Some(vocabulary) = &self.vocabulary else {
            return values.to_vec();
        };
        values
            .iter()
            .cloned()
            .map(|mut v| {
                if let Some(id) = v
                    .get("object_id")
                    .and_then(Value::as_str)
                    .and_then(|id| self.entries.get(id))
                {
                    v["object_id"] = json!(id.transport_id);
                    v[vocabulary.transport_key] = json!(id.transport_id);
                    v[vocabulary.identity_kind_key] = json!(vocabulary.identity_kind_label);
                    v[vocabulary.member_key] = json!(id.member);
                }
                self.project_structural(&v)
            })
            .collect()
    }

    pub fn project_public(&self, value: &Value) -> Value {
        let Some(vocabulary) = &self.vocabulary else {
            return value.clone();
        };
        let mut used = BTreeSet::new();
        let mut out = self.walk(value, &mut used, true, vocabulary);
        if !used.is_empty() {
            if let Some(map) = out.as_object_mut() {
                map.insert(
                    vocabulary.identities_key.into(),
                    Value::Array(
                        used.into_iter()
                            .filter_map(|key| self.entries.get(&key))
                            .map(|id| {
                                json!({vocabulary.transport_key: id.transport_id, vocabulary.member_key: id.member})
                            })
                            .collect(),
                    ),
                );
            }
        }
        out
    }

    pub fn project_structural(&self, value: &Value) -> Value {
        let Some(vocabulary) = &self.vocabulary else {
            return value.clone();
        };
        let mut used = BTreeSet::new();
        self.walk(value, &mut used, false, vocabulary)
    }

    fn walk(
        &self,
        value: &Value,
        used: &mut BTreeSet<String>,
        scrub_substrings: bool,
        vocabulary: &ProjectionVocabulary,
    ) -> Value {
        match value {
            Value::String(s) => {
                Value::String(self.replace_string(s, used, scrub_substrings))
            }
            Value::Array(a) => Value::Array(
                a.iter()
                    .map(|v| self.walk(v, used, scrub_substrings, vocabulary))
                    .collect(),
            ),
            Value::Object(m) => {
                let direct = vocabulary
                    .direct_keys
                    .iter()
                    .find_map(|key| {
                        m.get(*key)
                            .and_then(Value::as_str)
                            .and_then(|id| self.entries.get(id))
                    });
                let reader = m
                    .get(vocabulary.reader_key)
                    .and_then(Value::as_str)
                    .and_then(|id| self.entries.get(id));
                let producer = m
                    .get(vocabulary.producer_key)
                    .and_then(Value::as_str)
                    .and_then(|id| self.entries.get(id));
                let mut out = Map::new();
                for (k, v) in m {
                    let nk = self.replace_string(k, used, scrub_substrings);
                    out.insert(
                        nk,
                        if !scrub_substrings && k == "payload" {
                            v.clone()
                        } else {
                            self.walk(v, used, scrub_substrings, vocabulary)
                        },
                    );
                }
                if let Some(id) = direct {
                    out.insert(vocabulary.transport_key.into(), json!(id.transport_id));
                    out.insert(
                        vocabulary.identity_kind_key.into(),
                        json!(vocabulary.identity_kind_label),
                    );
                    out.insert(vocabulary.member_key.into(), json!(id.member));
                    used.insert(id.evaluation_id.clone());
                }
                if let Some(id) = reader {
                    out.insert(vocabulary.reader_ref_key.into(), json!(id.member));
                    used.insert(id.evaluation_id.clone());
                }
                if let Some(id) = producer {
                    out.insert(vocabulary.producer_ref_key.into(), json!(id.member));
                    used.insert(id.evaluation_id.clone());
                }
                Value::Object(out)
            }
            _ => value.clone(),
        }
    }

    fn replace_string(
        &self,
        s: &str,
        used: &mut BTreeSet<String>,
        substrings: bool,
    ) -> String {
        let mut matches: Vec<_> = self
            .entries
            .iter()
            .filter(|(private, _)| {
                if substrings {
                    s.contains(private.as_str())
                } else {
                    s == private.as_str()
                }
            })
            .collect();
        matches.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then(a.0.cmp(b.0)));
        if matches.is_empty() {
            return s.into();
        }
        let original = s.to_string();
        let mut points: Vec<(usize, usize, &PublicIdentity)> = Vec::new();
        for (private, id) in matches {
            for (start, _) in original.match_indices(private) {
                if !points
                    .iter()
                    .any(|(a, b, _)| start < *b && start + private.len() > *a)
                {
                    points.push((start, start + private.len(), id));
                }
            }
        }
        points.sort_by_key(|p| p.0);
        let mut out = String::new();
        let mut at = 0;
        for (start, end, id) in points {
            out.push_str(&original[at..start]);
            out.push_str(&id.transport_id);
            at = end;
            used.insert(id.evaluation_id.clone());
        }
        out.push_str(&original[at..]);
        out
    }
}

fn encoded_len(value: &Value) -> usize {
    serde_json::to_string(value)
        .map(|text| text.len())
        .unwrap_or(0)
}

#[cfg(test)]
pub mod test_vocabulary {
    use super::*;

    pub fn vocabulary() -> ProjectionVocabulary {
        ProjectionVocabulary {
            direct_keys: &["object_id", "surface_id", "edge_id", "source_id"],
            reader_key: "read_by",
            reader_ref_key: "read_by_ref",
            producer_key: "producer_object_id",
            producer_ref_key: "producer_ref",
            transport_key: "transport_id",
            member_key: "member_ref",
            identity_kind_key: "identity_kind",
            identity_kind_label: "test_member",
            identities_key: "test_member_identities",
            object_key: "object_id",
            reference_kind: "reference",
            reference_target_key: "target_object_id",
            result_kind: "result",
        }
    }

    pub fn map() -> IdentityMap {
        IdentityMap::new(
            [(
                "private-41".to_string(),
                PublicIdentity {
                    evaluation_id: "private-41".into(),
                    transport_id: "test-symbol-v1-0".into(),
                    member: json!({"instance_id": "i-41"}),
                },
            )]
            .into_iter()
            .collect(),
            vocabulary(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::test_vocabulary;
    use serde_json::json;

    #[test]
    fn snapshot_projection_replaces_private_ids_with_transport_ids() {
        let map = test_vocabulary::map();
        let projected = map.project_snapshot(&[json!({"object_id": "private-41"})]);
        assert_eq!(projected[0]["object_id"], json!("test-symbol-v1-0"));
        assert_eq!(projected[0]["transport_id"], json!("test-symbol-v1-0"));
        assert_eq!(projected[0]["identity_kind"], json!("test_member"));
    }

    #[test]
    fn public_projection_collects_consumed_identities() {
        let map = test_vocabulary::map();
        let projected = map.project_public(&json!({"read_by": "private-41"}));
        assert_eq!(
            projected["read_by_ref"],
            json!({"instance_id": "i-41"}),
        );
        assert_eq!(
            projected["test_member_identities"],
            json!([{"transport_id": "test-symbol-v1-0", "member_ref": {"instance_id": "i-41"}}]),
        );
    }

    #[test]
    fn a_map_without_a_vocabulary_projects_nothing() {
        let map = super::IdentityMap::empty();
        let value = json!({"object_id": "private-41"});
        assert_eq!(map.project_public(&value), value);
        assert_eq!(map.project_snapshot(&[value.clone()]), vec![value]);
    }
}
