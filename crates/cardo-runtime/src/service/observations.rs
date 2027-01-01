//! Owner snapshots and ordered live and replay observations.

use super::*;

impl<A: DispatchAdapter> OwnerLoop<A> {
    pub(super) fn poll(&mut self) {
        if let Ok(report) = self.adapter.poll_changes() {
            self.capture_all(report.changes, None);
        }
    }
    pub(super) fn subscribe(
        &mut self,
        snapshot: SubscribeSnapshot,
    ) -> Result<SubscribeParts, AdmissionRefusal> {
        self.prepare_snapshot()
            .map_err(|e| refusal(&e.code, &e.message))?;
        self.subscribe_prepared(snapshot)
    }
    fn subscribe_prepared(
        &mut self,
        mode: SubscribeSnapshot,
    ) -> Result<SubscribeParts, AdmissionRefusal> {
        if self.availability == Availability::Unavailable {
            return Err(refusal("unavailable", "runtime owner unavailable"));
        }
        let unread = |error: DispatchFailure| refusal(&error.code, &error.message);
        let native = matches!(mode, SubscribeSnapshot::Full);
        let (initial, query_graph) = match mode {
            SubscribeSnapshot::None => (Initial::None, None),
            SubscribeSnapshot::Full => (
                Initial::Whole(self.snapshot_prepared().map_err(unread)?),
                None,
            ),
            SubscribeSnapshot::Query(graph) => {
                let snapshot = self.adapter.graph_snapshot(&graph).map_err(unread)?;
                if !self.query_nodes.contains_key(&graph) && snapshot.readback.is_some() {
                    self.query_nodes
                        .insert(graph.clone(), QueryNodes::new(&snapshot));
                }
                (Initial::Graph(snapshot), Some(graph))
            }
        };
        // Wire queues allocate blocks as entries arrive. Native callers can
        // inspect the channel capacity through Subscription::receiver.
        let (sender, receiver) = if native {
            crossbeam_channel::bounded(self.config.subscription_capacity.max(1))
        } else {
            crossbeam_channel::unbounded()
        };
        let id = Uuid::new_v4();
        let end = EndSlot::default();
        self.subscribers.insert(
            id,
            Subscriber {
                sender,
                bytes: Arc::new(Capacity::new(self.config.subscription_bytes)),
                end: end.clone(),
                query_graph,
            },
        );
        self.subscribers_changed();
        let registration = SubscriptionRegistration {
            id,
            closed: self.subscriber_closed.0.clone(),
        };
        Ok((initial, self.seq, receiver, end, registration))
    }
    /// The ring read and the subscription happen in this one owner turn,
    /// so the first live change is the first seq after the newest. It
    /// consults the kernel lane and the lanes `graphs` names (every
    /// lane without it); a named id with no lane, or no filter, also
    /// consults `retired_through` (`docs/cardo-wire-v3.md` §11).
    pub(super) fn resume(
        &mut self,
        after: ServiceSeq,
        graphs: Option<&BTreeSet<String>>,
        snapshot: SubscribeSnapshot,
    ) -> Result<ResumeParts, AdmissionRefusal> {
        self.prepare_snapshot()
            .map_err(|e| refusal(&e.code, &e.message))?;
        let newest = self.seq;
        let mut lanes = vec![&self.kernel_lane];
        let mut floor = 0;
        match graphs {
            None => {
                lanes.extend(self.lanes.values());
                floor = self.retired_through;
            }
            Some(ids) => {
                for id in ids {
                    match self.lanes.get(id) {
                        Some(lane) => lanes.push(lane),
                        None => floor = self.retired_through,
                    }
                }
            }
        }
        let floor = lanes
            .iter()
            .map(|lane| lane.floor)
            .fold(floor, ServiceSeq::max);
        let consulted = || lanes.iter().flat_map(|lane| lane.lines.iter());
        if after > newest || after < floor {
            let oldest = consulted()
                .map(|line| line.cursor)
                .filter(|cursor| *cursor > floor)
                .min()
                .unwrap_or(newest);
            return Ok(Err((oldest, newest)));
        }
        let mut lines: Vec<RingLine> = consulted()
            .filter(|line| line.cursor > after)
            .cloned()
            .collect();
        lines.sort_by_key(|line| line.cursor);
        Ok(Ok((lines, self.subscribe_prepared(snapshot)?)))
    }
    /// Files the change's line in its graph's lane, or the kernel
    /// lane when that graph has none (`docs/cardo-wire-v3.md` §11).
    fn retain(&mut self, change: &ServiceChange) -> usize {
        let Some(body) = event_body(change) else {
            return usize::MAX;
        };
        let Some(line) = serialize_event(&body) else {
            return usize::MAX;
        };
        let graph = body.get("document_id").and_then(Value::as_str);
        self.retain_line(change, graph, line)
    }
    fn retain_line(&mut self, change: &ServiceChange, graph: Option<&str>, line: String) -> usize {
        let line = RingLine {
            cursor: change.seq,
            line: line.into(),
        };
        let bytes = line.line.len();
        let Some(id) = graph else {
            self.kernel_lane.push(line, &self.config);
            return bytes;
        };
        if change.change.kind == ChangeKind::GraphOpened {
            let floor = self.retired_through;
            self.lanes.entry(id.to_owned()).or_insert_with(|| Lane {
                floor,
                ..Lane::default()
            });
        }
        let Some(lane) = self.lanes.get_mut(id) else {
            self.kernel_lane.push(line, &self.config);
            return bytes;
        };
        lane.push(line, &self.config);
        if change.change.kind == ChangeKind::GraphClosed {
            self.lanes.remove(id);
            self.retired_through = change.seq;
        }
        bytes
    }
    fn prepare_snapshot(&mut self) -> Result<(), DispatchFailure> {
        let changes = self.adapter.before_snapshot()?;
        self.capture_all(changes, None);
        Ok(())
    }
    pub(super) fn snapshot(&mut self) -> Result<ServiceSnapshot, DispatchFailure> {
        self.prepare_snapshot()?;
        self.snapshot_prepared()
    }
    pub(super) fn snapshot_without_nodes(&mut self) -> Result<ServiceSnapshot, DispatchFailure> {
        self.prepare_snapshot()?;
        let snapshot = self.adapter.snapshot_without_nodes()?;
        Ok(self.at_cursor(snapshot))
    }
    pub(super) fn snapshot_prepared(&mut self) -> Result<ServiceSnapshot, DispatchFailure> {
        let snapshot = self.adapter.snapshot()?;
        Ok(self.at_cursor(snapshot))
    }
    pub(super) fn graph_snapshot(
        &mut self,
        graph: &str,
        check: bool,
    ) -> Result<(GraphSnapshot, ServiceSeq), DispatchFailure> {
        if check {
            let changes = self.adapter.before_graph_snapshot(graph)?;
            self.capture_all(changes, None);
        }
        Ok((self.adapter.graph_snapshot(graph)?, self.seq))
    }
    fn at_cursor(&self, snapshot: AdapterSnapshot) -> ServiceSnapshot {
        ServiceSnapshot {
            cursor: self.seq,
            host_incarnation: self.incarnation,
            availability: self.availability,
            graphs: snapshot.graphs,
            registry_generation: snapshot.registry_generation,
            jobs: snapshot.jobs,
        }
    }
    pub(super) fn capture_all(&mut self, changes: Vec<AdapterChange>, cause: Option<CommandId>) {
        for mut change in changes {
            let attributed = change
                .detail
                .as_mut()
                .and_then(serde_json::Value::as_object_mut)
                .and_then(|detail| detail.remove("__cardo_call_cause"))
                .and_then(|value| serde_json::from_value(value).ok());
            self.capture(change, attributed.or(cause));
        }
    }
    pub(super) fn capture(&mut self, change: AdapterChange, cause: Option<CommandId>) {
        crate::perf::span("owner.capture", || self.capture_inner(change, cause));
    }
    fn capture_inner(&mut self, change: AdapterChange, cause: Option<CommandId>) {
        if change.kind == ChangeKind::Receipt
            && let Some(live) = cause.and_then(|id| self.live.get_mut(&id))
        {
            live.receipt = change.detail.clone();
        }
        let captured = ServiceChange {
            seq: self.next_seq(),
            cause,
            host_incarnation: self.incarnation,
            change,
        };
        let bytes = self.retain(&captured);
        let previous = self.previous_nodes(&captured.change);
        self.fanout(captured, bytes, previous);
    }
    pub(super) fn capture_settlement(
        &mut self,
        cause: CommandId,
        graph: Option<String>,
        read: bool,
        outcome: &mut RequestOutcome,
    ) {
        crate::perf::span("owner.capture", || {
            let mut captured = ServiceChange {
                seq: self.seq.saturating_add(1),
                cause: Some(cause),
                host_incarnation: self.incarnation,
                change: AdapterChange {
                    kind: ChangeKind::ResultSettled,
                    graph: None,
                    registry_generation: None,
                    job: None,
                    detail: Some(Value::Null),
                    graph_id: graph,
                },
            };
            let Some(line) =
                serialize_settlement(&mut captured, outcome, read, !self.subscribers.is_empty())
            else {
                return;
            };
            self.seq = captured.seq;
            let bytes = self.retain_line(&captured, captured.change.graph_id.as_deref(), line);
            self.fanout(captured, bytes, BTreeMap::new());
        });
    }
    /// Keep a single current index for the graph and move prior values into
    /// the observation only when a receipt affects them.
    fn previous_nodes(&mut self, change: &AdapterChange) -> BTreeMap<String, Value> {
        let mut previous = BTreeMap::new();
        let Some(readback) = &change.graph else {
            return previous;
        };
        let Some(nodes) = self.query_nodes.get_mut(&readback.graph_id) else {
            return previous;
        };
        match change.kind {
            ChangeKind::Receipt => {
                for id in deleted_nodes(change) {
                    if let Some(node) = nodes.replace(id, None) {
                        previous.insert(id.to_owned(), node);
                    }
                }
                for node in authored_nodes(readback, "changed") {
                    if let Some(id) = node.get("id").and_then(Value::as_str)
                        && let Some(old) = nodes.replace(id, Some(node.clone()))
                    {
                        previous.insert(id.to_owned(), old);
                    }
                }
            }
            ChangeKind::GraphOpened | ChangeKind::GraphReplaced => {
                *nodes = QueryNodes::listed(readback);
            }
            ChangeKind::GraphClosed => *nodes = QueryNodes::default(),
            _ => {}
        }
        previous
    }
    fn fanout(&mut self, captured: ServiceChange, bytes: usize, previous: BTreeMap<String, Value>) {
        // An overflowed subscriber is dropped at once: its receiver
        // drains what was queued, then reports one Lagged and ends.
        let fanout = crate::perf::Timer::start();
        let subscribers = self.subscribers.len();
        let query_bytes = previous.values().fold(bytes, |weight, node| {
            weight.saturating_add(serde_json::to_vec(node).map_or(usize::MAX, |v| v.len()))
        });
        let previous = (!previous.is_empty()).then(|| Arc::new(previous));
        let count_limit = self.config.subscription_capacity.max(1);
        let captured = Arc::new(captured);
        self.subscribers.retain(|_, subscriber| {
            let query = subscriber.query_graph.as_deref().is_some_and(|graph| {
                captured
                    .change
                    .graph
                    .as_ref()
                    .is_some_and(|readback| readback.graph_id == graph)
            });
            let weight = if query { query_bytes } else { bytes };
            let permit = (subscriber.sender.len() < count_limit)
                .then(|| subscriber.bytes.acquire_weight(weight))
                .flatten();
            let Some(permit) = permit else {
                let _ = subscriber.end.set(Observation::Lagged {
                    after: captured.seq.saturating_sub(1),
                    newest: captured.seq,
                });
                return false;
            };
            subscriber
                .sender
                .send(QueuedObservation {
                    observation: Observation::Change(Arc::clone(&captured)),
                    previous: if query { previous.clone() } else { None },
                    _permit: permit,
                })
                .is_ok()
        });
        if self.subscribers.len() != subscribers {
            self.prune_query_nodes();
            self.subscribers_changed();
        }
        crate::perf::record_measurement("owner.fanout", fanout.elapsed());
    }
    fn subscribers_changed(&mut self) {
        self.adapter.live_subscribers(self.subscribers.len());
    }

    pub(super) fn remove_subscriber(&mut self, id: Uuid) {
        if let Some(subscriber) = self.subscribers.remove(&id) {
            if let Some(graph) = subscriber.query_graph
                && !self
                    .subscribers
                    .values()
                    .any(|s| s.query_graph.as_ref() == Some(&graph))
            {
                self.query_nodes.remove(&graph);
            }
            self.subscribers_changed();
        }
    }

    fn prune_query_nodes(&mut self) {
        self.query_nodes.retain(|graph, _| {
            self.subscribers
                .values()
                .any(|s| s.query_graph.as_ref() == Some(graph))
        });
    }

    pub(super) fn broadcast_closed(&mut self, reason: CloseReason) {
        for sub in self.subscribers.values() {
            let _ = sub.end.set(Observation::Closed { reason });
        }
        self.subscribers.clear();
        self.query_nodes.clear();
        self.subscribers_changed();
    }
}

fn deleted_nodes(change: &AdapterChange) -> impl Iterator<Item = &str> {
    change
        .detail
        .as_ref()
        .and_then(|receipt| receipt.get("deleted"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

pub(crate) fn authored_nodes<'a>(readback: &'a GraphReadback, member: &str) -> &'a [Value] {
    readback
        .authored
        .as_ref()
        .ok()
        .and_then(|authored| authored.get(member))
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

/// The current nodes of a graph with query subscribers, by id: as the owner
/// shared them at the first subscription, until a receipt changes them.
#[derive(Default)]
pub(super) struct QueryNodes {
    shared: cardo_core::graph::Nodes,
    changed: BTreeMap<String, Value>,
}
impl QueryNodes {
    fn new(snapshot: &GraphSnapshot) -> Self {
        match (&snapshot.nodes, &snapshot.readback) {
            (Some(nodes), _) => Self {
                shared: nodes.clone(),
                changed: BTreeMap::new(),
            },
            (None, Some(readback)) => Self::listed(readback),
            (None, None) => Self::default(),
        }
    }
    fn listed(readback: &GraphReadback) -> Self {
        Self {
            shared: Default::default(),
            changed: authored_nodes(readback, "nodes")
                .iter()
                .filter_map(|node| Some((node.get("id")?.as_str()?.to_owned(), node.clone())))
                .collect(),
        }
    }
    /// Puts `node` at `id`, or nothing, and returns what was there.
    fn replace(&mut self, id: &str, node: Option<Value>) -> Option<Value> {
        let shared = self.shared.remove(id);
        match node {
            Some(node) => self.changed.insert(id.to_owned(), node),
            None => self.changed.remove(id),
        }
        .or_else(|| shared.map(|node| json!(node.as_ref())))
    }
}
