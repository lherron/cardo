//! Private-to-public identity projection over JSON.
//!
//! A product can run its derived work under private ids and publish the result
//! under public ones. An [`IdentityMap`] holds the pairs for one job and rewrites
//! JSON values, exactly or inside longer strings. A [`ProjectionVocabulary`] says
//! which keys name an identity and where the public facts are reported.

use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

use crate::job::encoded_len;

/// One private identity's public projection.
#[derive(Debug, Clone, PartialEq)]
pub struct PublicIdentity {
    /// The private evaluation identity. Never published.
    pub evaluation_id: String,
    /// The public transport identity. Published in place of the private one.
    pub transport_id: String,
    /// The product's own reference for this identity, reported as given.
    pub member: Value,
}

/// Which JSON keys name identities in one product's records.
///
/// The last four fields are not used by the projection. They describe the same
/// records to a product's own code.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionVocabulary {
    /// Keys whose string value is an identity when it matches an entry.
    pub direct_keys: &'static [&'static str],
    /// Key naming the reader of an input.
    pub reader_key: &'static str,
    /// Key the reader's member reference is reported under.
    pub reader_ref_key: &'static str,
    /// Key naming the producer whose output was consumed.
    pub producer_key: &'static str,
    /// Key the producer's member reference is reported under.
    pub producer_ref_key: &'static str,
    /// Key the public id is stamped under, beside a projected identity.
    pub transport_key: &'static str,
    /// Key the member reference is stamped under.
    pub member_key: &'static str,
    /// Key the kind label is stamped under.
    pub identity_kind_key: &'static str,
    /// The kind label itself.
    pub identity_kind_label: &'static str,
    /// Key under which the consumed identities are collected on a projected
    /// public value.
    pub identities_key: &'static str,
    /// Key holding a record's own id.
    pub object_key: &'static str,
    /// The input kind that names a reference target.
    pub reference_kind: &'static str,
    /// Key holding a reference input's target.
    pub reference_target_key: &'static str,
    /// The input kind that names a producer's consumed output.
    pub result_kind: &'static str,
}

/// The private-to-public projection for one job's captured snapshot.
#[derive(Debug, Clone, Default)]
pub struct IdentityMap {
    entries: BTreeMap<String, PublicIdentity>,
    vocabulary: Option<ProjectionVocabulary>,
}

impl IdentityMap {
    /// A map of private id to public identity, projected by `vocabulary`.
    pub fn new(
        entries: BTreeMap<String, PublicIdentity>,
        vocabulary: ProjectionVocabulary,
    ) -> Self {
        IdentityMap {
            entries,
            vocabulary: Some(vocabulary),
        }
    }

    /// A map with no entries and no vocabulary. It projects nothing.
    pub fn empty() -> Self {
        IdentityMap {
            entries: BTreeMap::new(),
            vocabulary: None,
        }
    }

    /// Whether the map holds no identities.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The vocabulary, or `None` for an [`empty`](Self::empty) map.
    pub fn vocabulary(&self) -> Option<&ProjectionVocabulary> {
        self.vocabulary.as_ref()
    }

    /// The private-to-public entries, keyed by private identity.
    pub fn entries(&self) -> &BTreeMap<String, PublicIdentity> {
        &self.entries
    }

    /// Bytes the map holds: its keys, its public ids, and its member references as
    /// compact JSON.
    pub fn retained_bytes(&self) -> usize {
        self.entries
            .iter()
            .map(|(key, id)| key.len() + encoded_len(&json!(id.member)) + id.transport_id.len())
            .sum()
    }

    /// Projects each record, replacing strings that equal a private id and leaving
    /// every `payload` as it is. A record whose own id, under
    /// the vocabulary's `object_key`, is private is also stamped with its public
    /// facts.
    pub fn project_snapshot(&self, values: &[Value]) -> Vec<Value> {
        let Some(vocabulary) = &self.vocabulary else {
            return values.to_vec();
        };
        values
            .iter()
            .cloned()
            .map(|mut v| {
                if let Some(id) = v
                    .get(vocabulary.object_key)
                    .and_then(Value::as_str)
                    .and_then(|id| self.entries.get(id))
                {
                    v[vocabulary.object_key] = json!(id.transport_id);
                    v[vocabulary.transport_key] = json!(id.transport_id);
                    v[vocabulary.identity_kind_key] = json!(vocabulary.identity_kind_label);
                    v[vocabulary.member_key] = json!(id.member);
                }
                self.walk(&mut v, &mut BTreeSet::new(), false, vocabulary);
                v
            })
            .collect()
    }

    /// A copy of `value` to publish. Every private id is replaced, inside longer
    /// strings too, and those replaced are listed under the `identities_key`.
    pub fn project_public(&self, value: &Value) -> Value {
        self.project_public_owned(value.clone())
    }

    /// [`project_public`](Self::project_public) for a value the caller owns:
    /// the projection is made in place, so the result is neither copied nor
    /// dropped. A domain projecting the result it just composed uses this.
    pub fn project_public_owned(&self, mut value: Value) -> Value {
        let Some(vocabulary) = &self.vocabulary else {
            return value;
        };
        let mut used = BTreeSet::new();
        self.walk(&mut value, &mut used, true, vocabulary);
        if !used.is_empty()
            && let Some(map) = value.as_object_mut()
        {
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
        value
    }

    /// A copy of `value` in which only strings that equal a private id are replaced
    /// and every `payload` is left as it is. Nothing is listed.
    pub fn project_structural(&self, value: &Value) -> Value {
        let mut value = value.clone();
        if let Some(vocabulary) = &self.vocabulary {
            self.walk(&mut value, &mut BTreeSet::new(), false, vocabulary);
        }
        value
    }

    /// Project `value` in place. Objects keep their entries where they are
    /// unless a key itself names a private identity; then the object is
    /// rebuilt in its own order, so colliding keys resolve as an insert
    /// sequence would.
    fn walk(
        &self,
        value: &mut Value,
        used: &mut BTreeSet<String>,
        scrub_substrings: bool,
        vocabulary: &ProjectionVocabulary,
    ) {
        match value {
            Value::String(s) => {
                if let Some(replaced) = self.replace_string(s, used, scrub_substrings) {
                    *s = replaced;
                }
            }
            Value::Array(a) => {
                for v in a {
                    self.walk(v, used, scrub_substrings, vocabulary);
                }
            }
            Value::Object(m) => {
                let direct = vocabulary
                    .direct_keys
                    .iter()
                    .find_map(|key| self.entry_at(m, key));
                let reader = self.entry_at(m, vocabulary.reader_key);
                let producer = self.entry_at(m, vocabulary.producer_key);
                let walks = |k: &str| scrub_substrings || k != "payload";
                if m.keys().any(|k| self.names_private(k, scrub_substrings)) {
                    for (k, mut v) in std::mem::take(m) {
                        let nk = self
                            .replace_string(&k, used, scrub_substrings)
                            .unwrap_or_else(|| k.clone());
                        if walks(&k) {
                            self.walk(&mut v, used, scrub_substrings, vocabulary);
                        }
                        m.insert(nk, v);
                    }
                } else {
                    for (k, v) in m.iter_mut() {
                        if walks(k) {
                            self.walk(v, used, scrub_substrings, vocabulary);
                        }
                    }
                }
                if let Some(id) = direct {
                    m.insert(vocabulary.transport_key.into(), json!(id.transport_id));
                    m.insert(
                        vocabulary.identity_kind_key.into(),
                        json!(vocabulary.identity_kind_label),
                    );
                    m.insert(vocabulary.member_key.into(), json!(id.member));
                    used.insert(id.evaluation_id.clone());
                }
                if let Some(id) = reader {
                    m.insert(vocabulary.reader_ref_key.into(), json!(id.member));
                    used.insert(id.evaluation_id.clone());
                }
                if let Some(id) = producer {
                    m.insert(vocabulary.producer_ref_key.into(), json!(id.member));
                    used.insert(id.evaluation_id.clone());
                }
            }
            _ => {}
        }
    }

    /// The entry a string field of `m` names exactly.
    fn entry_at(&self, m: &Map<String, Value>, key: &str) -> Option<&PublicIdentity> {
        m.get(key)
            .and_then(Value::as_str)
            .and_then(|id| self.entries.get(id))
    }

    fn names_private(&self, s: &str, substrings: bool) -> bool {
        if substrings {
            self.entries
                .keys()
                .any(|private| s.contains(private.as_str()))
        } else {
            self.entries.contains_key(s)
        }
    }

    /// `s` with each private identity replaced by its transport identity,
    /// or `None` when it names none.
    fn replace_string(
        &self,
        s: &str,
        used: &mut BTreeSet<String>,
        substrings: bool,
    ) -> Option<String> {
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
        if matches.is_empty() {
            return None;
        }
        matches.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then(a.0.cmp(b.0)));
        let mut points: Vec<(usize, usize, &PublicIdentity)> = Vec::new();
        for (private, id) in matches {
            for (start, _) in s.match_indices(private.as_str()) {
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
            out.push_str(&s[at..start]);
            out.push_str(&id.transport_id);
            at = end;
            used.insert(id.evaluation_id.clone());
        }
        out.push_str(&s[at..]);
        Some(out)
    }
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
    fn snapshot_projection_stamps_records_under_the_vocabularys_own_id_key() {
        let mut map = test_vocabulary::map();
        map.vocabulary.as_mut().unwrap().object_key = "record_id";
        let projected = map.project_snapshot(&[json!({"record_id": "private-41"})]);
        assert_eq!(projected[0]["record_id"], json!("test-symbol-v1-0"));
        assert_eq!(projected[0]["transport_id"], json!("test-symbol-v1-0"));
        assert_eq!(projected[0]["member_ref"], json!({"instance_id": "i-41"}));
    }

    #[test]
    fn public_projection_collects_consumed_identities() {
        let map = test_vocabulary::map();
        let projected = map.project_public(&json!({"read_by": "private-41"}));
        assert_eq!(projected["read_by_ref"], json!({"instance_id": "i-41"}),);
        assert_eq!(
            projected["test_member_identities"],
            json!([{"transport_id": "test-symbol-v1-0", "member_ref": {"instance_id": "i-41"}}]),
        );
    }

    /// Substrings in keys and values, a renamed key colliding with an
    /// existing one, an unscrubbed structural payload and nested readers: the
    /// borrowing and the owning projection both give exactly these bytes.
    #[test]
    fn owned_projection_is_the_borrowed_projection() {
        let map = test_vocabulary::map();
        let value = json!({
            "object_id": "private-41",
            "label": "from private-41, not private-4",
            "private-41": {"read_by": "private-41", "payload": "private-41"},
            "test-symbol-v1-0": "kept over the renamed key",
            "in private-41": {"read_by": "private-41", "payload": "private-41"},
            "rows": [{"producer_object_id": "private-41", "kind": "result"}, "private-41", 7, null],
        });
        let public = r#"{"identity_kind":"test_member","in test-symbol-v1-0":{"payload":"test-symbol-v1-0","read_by":"test-symbol-v1-0","read_by_ref":{"instance_id":"i-41"}},"label":"from test-symbol-v1-0, not private-4","member_ref":{"instance_id":"i-41"},"object_id":"test-symbol-v1-0","rows":[{"kind":"result","producer_object_id":"test-symbol-v1-0","producer_ref":{"instance_id":"i-41"}},"test-symbol-v1-0",7,null],"test-symbol-v1-0":"kept over the renamed key","test_member_identities":[{"member_ref":{"instance_id":"i-41"},"transport_id":"test-symbol-v1-0"}],"transport_id":"test-symbol-v1-0"}"#;
        let structural = r#"{"identity_kind":"test_member","in private-41":{"payload":"private-41","read_by":"test-symbol-v1-0","read_by_ref":{"instance_id":"i-41"}},"label":"from private-41, not private-4","member_ref":{"instance_id":"i-41"},"object_id":"test-symbol-v1-0","rows":[{"kind":"result","producer_object_id":"test-symbol-v1-0","producer_ref":{"instance_id":"i-41"}},"test-symbol-v1-0",7,null],"test-symbol-v1-0":"kept over the renamed key","transport_id":"test-symbol-v1-0"}"#;
        assert_eq!(map.project_public_owned(value.clone()).to_string(), public);
        assert_eq!(map.project_public(&value).to_string(), public);
        assert_eq!(map.project_structural(&value).to_string(), structural);
        assert_eq!(
            json!(map.project_snapshot(std::slice::from_ref(&value))).to_string(),
            format!("[{structural}]")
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
