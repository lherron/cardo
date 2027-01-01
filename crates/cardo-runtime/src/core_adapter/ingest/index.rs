//! What a graph's keyed nodes are stamped with, kept between ingest runs so
//! that a run costs what it changes and not what the graph holds.

use super::edits::{Key, Stamped, stamped_node};
use super::*;
use cardo_core::graph::{Nodes, OrdMapDiff};
use std::sync::Arc;

/// One graph's keyed nodes by natural key, binding and `live_until`. It is
/// brought up to date from the difference between the node map it last saw and
/// the present one, so it follows every kind of commit.
#[derive(Default)]
pub(in crate::core_adapter) struct Index {
    /// The registry generation the keys were derived under.
    generation: Option<u64>,
    nodes: Nodes,
    stamps: BTreeMap<String, Stamp>,
    /// Several ids for the nodes of a type with no natural key.
    keys: BTreeMap<Key, BTreeSet<String>>,
    bindings: BTreeMap<String, Held>,
}

struct Stamp {
    key: Key,
    binding: Option<String>,
    live_until: Option<i64>,
}

/// A binding's nodes.
#[derive(Default)]
struct Held {
    ids: BTreeSet<String>,
    deadlines: BTreeSet<(i64, String)>,
}

impl Index {
    pub(super) fn refresh(&mut self, nodes: &Nodes, context: &Context) {
        let generation = Some(context.registry().generation());
        if self.generation != generation {
            *self = Self {
                generation,
                ..Self::default()
            };
        }
        let before = std::mem::replace(&mut self.nodes, nodes.clone());
        for change in before.diff(nodes) {
            match change {
                OrdMapDiff::Add(id, node) => self.add(id, node, context),
                OrdMapDiff::Remove(id, _) => self.remove(id),
                OrdMapDiff::Update {
                    new: (id, node), ..
                } => {
                    self.remove(id);
                    self.add(id, node, context);
                }
            }
        }
    }

    fn add(&mut self, id: &str, node: &Node, context: &Context) {
        let Some(stamped) = stamped_node(node, context) else {
            return;
        };
        let binding = node
            .domain_attributes
            .get("source")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some(binding) = &binding {
            let held = self.bindings.entry(binding.clone()).or_default();
            held.ids.insert(id.to_owned());
            if let Some(at) = stamped.live_until {
                held.deadlines.insert((at, id.to_owned()));
            }
        }
        self.keys
            .entry(stamped.key.clone())
            .or_default()
            .insert(id.to_owned());
        self.stamps.insert(
            id.to_owned(),
            Stamp {
                key: stamped.key,
                binding,
                live_until: stamped.live_until,
            },
        );
    }

    fn remove(&mut self, id: &str) {
        let Some(stamp) = self.stamps.remove(id) else {
            return;
        };
        if let Some(ids) = self.keys.get_mut(&stamp.key) {
            ids.remove(id);
            if ids.is_empty() {
                self.keys.remove(&stamp.key);
            }
        }
        if let Some(binding) = stamp.binding
            && let Some(held) = self.bindings.get_mut(&binding)
        {
            held.ids.remove(id);
            if let Some(at) = stamp.live_until {
                held.deadlines.remove(&(at, id.to_owned()));
            }
            if held.ids.is_empty() {
                self.bindings.remove(&binding);
            }
        }
    }

    /// The bindings that stamped the nodes with this key.
    fn holders(&self, key: &Key) -> impl Iterator<Item = &str> {
        self.keys
            .get(key)
            .into_iter()
            .flatten()
            .filter_map(|id| self.stamps[id].binding.as_deref())
    }

    /// Whether `binding` stamped a node with this key.
    pub(super) fn holds(&self, binding: &str, key: &Key) -> bool {
        self.holders(key).any(|holder| holder == binding)
    }

    /// Whether another binding than `binding` stamped a node with this key.
    pub(super) fn foreign(&self, binding: &str, key: &Key) -> bool {
        self.holders(key).any(|holder| holder != binding)
    }

    pub(super) fn contains(&self, key: &Key) -> bool {
        self.keys.contains_key(key)
    }

    /// The node with this key; of several, the one with the last id.
    pub(super) fn node(&self, key: &Key) -> Option<&Arc<Node>> {
        self.nodes.get(self.keys.get(key)?.last()?)
    }

    /// The binding's nodes, in id order.
    pub(super) fn stamped<'a>(
        &'a self,
        binding: &str,
        context: &'a Context,
    ) -> impl Iterator<Item = Stamped> + 'a {
        self.bindings
            .get(binding)
            .into_iter()
            .flat_map(|held| &held.ids)
            .filter_map(|id| stamped_node(self.nodes.get(id)?, context))
    }

    /// The binding's nodes whose `live_until` is `now` or earlier, in id order.
    pub(super) fn expired(&self, binding: &str, now: i64, context: &Context) -> Vec<Stamped> {
        let ids: BTreeSet<&String> = self
            .bindings
            .get(binding)
            .into_iter()
            .flat_map(|held| &held.deadlines)
            .take_while(|(at, _)| *at <= now)
            .map(|(_, id)| id)
            .collect();
        ids.into_iter()
            .filter_map(|id| stamped_node(self.nodes.get(id)?, context))
            .collect()
    }

    /// The earliest `live_until` among the binding's nodes.
    pub(super) fn next_deadline(&self, binding: &str) -> Option<i64> {
        self.bindings
            .get(binding)?
            .deadlines
            .first()
            .map(|(at, _)| *at)
    }
}
