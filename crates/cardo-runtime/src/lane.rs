//! The per-graph write lane (spec §4.3), shared by every adapter.
//!
//! One command at a time holds a graph's lane while its work runs off the
//! owner. Any other write to that graph parks behind it as queued work;
//! reads and writes to other graphs continue. Releasing the lane hands it
//! to the oldest parked command and yields the completion that resumes it.

use crate::service::{CommandId, WorkCompletion, WorkId, WorkRequest};
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};

/// The work kind of a parked command. An adapter's `start_work` must not
/// execute it: the lane resumes it by sending its completion.
pub const QUEUED_WORK_KIND: &str = "core.queued";

/// A command waiting for its graph's lane.
pub struct Parked<C> {
    pub graph_id: String,
    pub command_id: CommandId,
    pub command: C,
}

pub struct WriteLanes<C> {
    held: BTreeMap<String, CommandId>,
    queued: BTreeMap<String, VecDeque<WorkId>>,
    parked: BTreeMap<WorkId, Parked<C>>,
}

impl<C> Default for WriteLanes<C> {
    fn default() -> Self {
        Self {
            held: BTreeMap::new(),
            queued: BTreeMap::new(),
            parked: BTreeMap::new(),
        }
    }
}

impl<C> WriteLanes<C> {
    pub fn holder(&self, graph_id: &str) -> Option<CommandId> {
        self.held.get(graph_id).copied()
    }

    /// Whether another command holds this graph's lane.
    pub fn blocks(&self, graph_id: &str, command_id: CommandId) -> bool {
        self.held
            .get(graph_id)
            .is_some_and(|holder| *holder != command_id)
    }

    pub fn hold(&mut self, graph_id: &str, command_id: CommandId) {
        self.held.insert(graph_id.into(), command_id);
    }

    /// Park `command` behind the lane's holder. The returned work is pending
    /// until [`WriteLanes::release`] resumes it.
    pub fn park(&mut self, graph_id: &str, command_id: CommandId, command: C) -> WorkRequest {
        let work = WorkRequest {
            work_id: uuid::Uuid::new_v4(),
            command_id,
            kind: QUEUED_WORK_KIND.into(),
            input: Value::Null,
            fence: None,
        };
        self.parked.insert(
            work.work_id,
            Parked {
                graph_id: graph_id.into(),
                command_id,
                command,
            },
        );
        self.queued
            .entry(graph_id.into())
            .or_default()
            .push_back(work.work_id);
        work
    }

    pub fn is_parked(&self, work_id: &WorkId) -> bool {
        self.parked.contains_key(work_id)
    }

    /// The parked command whose resuming completion arrived.
    pub fn take(&mut self, work_id: &WorkId) -> Option<Parked<C>> {
        self.parked.remove(work_id)
    }

    /// Free the lane. The oldest parked command, if any, becomes the holder,
    /// and the caller sends the returned completion to resume it.
    pub fn release(&mut self, graph_id: &str) -> Option<WorkCompletion> {
        self.held.remove(graph_id);
        let queue = self.queued.get_mut(graph_id)?;
        let mut resume = None;
        if let Some(work_id) = queue.pop_front()
            && let Some(parked) = self.parked.get(&work_id)
        {
            self.held.insert(graph_id.into(), parked.command_id);
            resume = Some(WorkCompletion {
                work_id,
                command_id: parked.command_id,
                result: Ok(Value::Null),
            });
        }
        if queue.is_empty() {
            self.queued.remove(graph_id);
        }
        resume
    }

    /// Drop a parked command. If it had already been handed the lane, the
    /// lane passes on and the completion for the next holder is returned.
    pub fn cancel(&mut self, work_id: &WorkId) -> Option<(Parked<C>, Option<WorkCompletion>)> {
        let parked = self.parked.remove(work_id)?;
        if let Some(queue) = self.queued.get_mut(&parked.graph_id) {
            queue.retain(|item| item != work_id);
        }
        let resume = if self.held.get(&parked.graph_id) == Some(&parked.command_id) {
            self.release(&parked.graph_id)
        } else {
            None
        };
        Some((parked, resume))
    }
}
