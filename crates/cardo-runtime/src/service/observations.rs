//! Owner snapshots and ordered live and replay observations.

use super::*;

impl<A: DispatchAdapter> OwnerLoop<A> {
    pub(super) fn poll(&mut self) {
        if let Ok(report) = self.adapter.poll_changes() {
            self.capture_all(report.changes, None);
        }
    }
    pub(super) fn subscribe(&mut self) -> Result<SubscribeParts, AdmissionRefusal> {
        self.prepare_snapshot()
            .map_err(|e| refusal(&e.code, &e.message))?;
        self.subscribe_prepared()
    }
    fn subscribe_prepared(&mut self) -> Result<SubscribeParts, AdmissionRefusal> {
        if self.availability == Availability::Unavailable {
            return Err(refusal("unavailable", "runtime owner unavailable"));
        }
        let snapshot = self
            .snapshot_prepared()
            .map_err(|error| refusal(&error.code, &error.message))?;
        let (sender, receiver) =
            crossbeam_channel::bounded(self.config.subscription_capacity.max(1));
        let id = Uuid::new_v4();
        let lag = LagSlot::default();
        self.subscribers.insert(
            id,
            Subscriber {
                sender,
                bytes: Arc::new(Capacity::new(self.config.subscription_bytes)),
                lag: lag.clone(),
            },
        );
        self.subscribers_changed();
        Ok((snapshot.clone(), snapshot.cursor, receiver, lag, id))
    }
    /// The ring read and the subscription happen in this one owner turn,
    /// so the first live change is the first seq after the newest. It
    /// consults the kernel lane and the lanes `documents` names (every
    /// lane without it); a named id with no lane, or no filter, also
    /// consults `retired_through` (`docs/cardo-wire-v3.md` §11).
    pub(super) fn resume(
        &mut self,
        after: ServiceSeq,
        graphs: Option<&BTreeSet<String>>,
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
        Ok(Ok((lines, self.subscribe_prepared()?)))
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
    pub(super) fn snapshot_prepared(&mut self) -> Result<ServiceSnapshot, DispatchFailure> {
        let snapshot = self.adapter.snapshot()?;
        Ok(ServiceSnapshot {
            cursor: self.seq,
            host_incarnation: self.incarnation,
            availability: self.availability,
            graphs: snapshot.graphs,
            registry_generation: snapshot.registry_generation,
            jobs: snapshot.jobs,
        })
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
        self.fanout(captured, bytes);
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
            self.fanout(captured, bytes);
        });
    }
    fn fanout(&mut self, captured: ServiceChange, bytes: usize) {
        // An overflowed subscriber is dropped at once: its receiver
        // drains what was queued, then reports one Lagged and ends.
        let fanout = crate::perf::Timer::start();
        let subscribers = self.subscribers.len();
        let captured = Arc::new(captured);
        self.subscribers.retain(|_, subscriber| {
            let Some(permit) = subscriber.bytes.acquire_weight(bytes) else {
                let _ = subscriber
                    .lag
                    .set((captured.seq.saturating_sub(1), captured.seq));
                return false;
            };
            match subscriber.sender.try_send(QueuedObservation {
                observation: Observation::Change(Arc::clone(&captured)),
                _permit: Some(permit),
            }) {
                Ok(()) => true,
                Err(TrySendError::Full(_)) => {
                    let _ = subscriber
                        .lag
                        .set((captured.seq.saturating_sub(1), captured.seq));
                    false
                }
                Err(TrySendError::Disconnected(_)) => false,
            }
        });
        if self.subscribers.len() != subscribers {
            self.subscribers_changed();
        }
        crate::perf::record_measurement("owner.fanout", fanout.elapsed());
    }
    pub(super) fn subscribers_changed(&mut self) {
        self.adapter.live_subscribers(self.subscribers.len());
    }

    pub(super) fn broadcast_closed(&mut self, reason: CloseReason) {
        for sub in self.subscribers.values() {
            let _ = sub.sender.try_send(QueuedObservation {
                observation: Observation::Closed { reason },
                _permit: None,
            });
        }
        self.subscribers.clear();
        self.subscribers_changed();
    }
}
