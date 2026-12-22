use crate::journal::SqliteActionStore;
use cardo_agent_contracts::{HostEvent, HostResult, SUBSCRIBER_EVENT_CAPACITY};
use crossbeam_channel::{Receiver, Sender, TrySendError};
use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;

struct Subscriber {
    sender: Sender<HostEvent>,
    gap: Option<(u64, u64)>,
    latest_progress: Option<HostEvent>,
}

/// Fans a workspace's events out to its subscribers and allocates their
/// sequences.
///
/// Each subscriber has a bounded queue. When it is full, progress events are
/// merged into a gap that [`flush_coalesced`](Self::flush_coalesced) reports
/// later, and other events are dropped for that subscriber. The host-event
/// journal still has those.
pub struct EventBus {
    next_sequence: u64,
    subscribers: Vec<Subscriber>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self {
            next_sequence: 1,
            subscribers: Vec::new(),
        }
    }
}

/// One subscriber's queue of events. It ends when the bus is dropped.
pub struct EventSubscription {
    receiver: Receiver<HostEvent>,
}

impl EventSubscription {
    /// The bounded event queue, for a caller's crossbeam select.
    /// Borrow rather than clone: competing receivers split the stream, and a
    /// retained clone keeps the queue alive after this subscription is dropped.
    /// Complete the receive result with [`Self::complete_recv`]. Progress gaps
    /// remain ordinary `HostEvent::Gap` events; disconnection ends the stream.
    ///
    /// ```no_run
    /// # use cardo_agent::EventSubscription;
    /// # use crossbeam_channel::Receiver;
    /// # use std::time::Instant;
    /// fn wait(subscription: EventSubscription, wake: Receiver<()>, deadline: Instant) {
    ///     let deadline = crossbeam_channel::at(deadline);
    ///     loop {
    ///         let received = crossbeam_channel::select! {
    ///             recv(subscription.receiver()) -> received => received,
    ///             recv(wake) -> _ => break,
    ///             recv(deadline) -> _ => break,
    ///         };
    ///         let Some(_event) = subscription.complete_recv(received) else { break };
    ///         // Observe event (including any progress Gap).
    ///     }
    /// }
    /// ```
    pub fn receiver(&self) -> &Receiver<HostEvent> {
        &self.receiver
    }

    /// Completes a selected receive; no event follows a disconnected queue.
    pub fn complete_recv(
        &self,
        received: Result<HostEvent, crossbeam_channel::RecvError>,
    ) -> Option<HostEvent> {
        received.ok()
    }

    /// Blocks until an event arrives or the bus drops its sender.
    pub fn recv(&self) -> Option<HostEvent> {
        self.complete_recv(self.receiver.recv())
    }

    /// The next event if one is queued. `None` also means the stream has ended.
    pub fn try_recv(&self) -> Option<HostEvent> {
        self.receiver.try_recv().ok()
    }

    /// Waits up to `timeout` for the next event. `Disconnected` means the bus
    /// is gone and no event will follow.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<HostEvent, RecvTimeoutError> {
        self.receiver
            .recv_timeout(timeout)
            .map_err(|error| match error {
                crossbeam_channel::RecvTimeoutError::Timeout => RecvTimeoutError::Timeout,
                crossbeam_channel::RecvTimeoutError::Disconnected => RecvTimeoutError::Disconnected,
            })
    }
}

impl EventBus {
    /// A bus whose next durable sequence continues the stored journal's.
    pub(crate) fn starting_at(next_sequence: u64) -> Self {
        Self {
            next_sequence,
            subscribers: Vec::new(),
        }
    }

    /// Adds a subscriber. It receives events published from now on.
    pub fn subscribe(&mut self) -> EventSubscription {
        let (sender, receiver) = crossbeam_channel::bounded(SUBSCRIBER_EVENT_CAPACITY);
        self.subscribers.push(Subscriber {
            sender,
            gap: None,
            latest_progress: None,
        });
        EventSubscription { receiver }
    }

    /// Sends a progress event without journaling it. A subscriber whose queue
    /// is full gets a gap instead, once `flush_coalesced` runs.
    pub fn publish_progress(&mut self, value: String) {
        let sequence = self.allocate_sequence();
        let event = HostEvent::Progress { sequence, value };
        self.subscribers.retain_mut(
            |subscriber| match subscriber.sender.try_send(event.clone()) {
                Ok(()) => true,
                Err(TrySendError::Full(event)) => {
                    let range = subscriber.gap.get_or_insert((sequence, sequence));
                    range.1 = sequence;
                    subscriber.latest_progress = Some(event);
                    true
                }
                Err(TrySendError::Disconnected(_)) => false,
            },
        );
    }

    /// Records `event` in the host-event journal, then fans it out. A failed
    /// journal write is counted there and never fails the publisher.
    pub fn publish_durable(
        &mut self,
        journal: &mut SqliteActionStore,
        event: HostEvent,
    ) -> HostResult<()> {
        journal.append_host_event(&event)?;
        self.subscribers.retain_mut(|subscriber| {
            !matches!(
                subscriber.sender.try_send(event.clone()),
                Err(TrySendError::Disconnected(_))
            )
        });
        Ok(())
    }

    /// Builds an action event with the next sequence. It is not sent until it
    /// is passed to `publish_durable`.
    pub fn next_action_event(
        &mut self,
        action_id: cardo_agent_contracts::ActionId,
        status: cardo_agent_contracts::ActionStatus,
    ) -> HostEvent {
        HostEvent::Action {
            sequence: self.allocate_sequence(),
            action_id,
            status,
        }
    }

    /// Builds a named event with the next sequence. It is not sent until it is
    /// passed to `publish_durable`.
    pub fn next_terminal_event(&mut self, name: impl Into<String>) -> HostEvent {
        HostEvent::Terminal {
            sequence: self.allocate_sequence(),
            name: name.into(),
        }
    }

    /// Sends each subscriber that missed progress a journaled `Gap`, then the
    /// latest progress event it missed. Returns how many gaps were sent. The
    /// host does not call this itself; whoever publishes progress does.
    pub fn flush_coalesced(&mut self, journal: &mut SqliteActionStore) -> HostResult<usize> {
        let mut flushed = 0;
        for subscriber in &mut self.subscribers {
            let Some((first, last)) = subscriber.gap else {
                continue;
            };
            let gap = HostEvent::Gap {
                first_sequence: first,
                last_sequence: last,
                class: "progress".into(),
            };
            journal.append_host_event(&gap)?;
            match subscriber.sender.try_send(gap) {
                Ok(()) => {
                    subscriber.gap = None;
                    flushed += 1;
                    if let Some(latest) = subscriber.latest_progress.take() {
                        let _ = subscriber.sender.try_send(latest);
                    }
                }
                Err(TrySendError::Disconnected(_)) => subscriber.gap = None,
                Err(TrySendError::Full(_)) => {}
            }
        }
        Ok(flushed)
    }

    fn allocate_sequence(&mut self) -> u64 {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        sequence
    }
}
