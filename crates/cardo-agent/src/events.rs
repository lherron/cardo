use crate::journal::SqliteActionStore;
use cardo_agent_contracts::{HostEvent, HostResult, SUBSCRIBER_EVENT_CAPACITY};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::time::Duration;

struct Subscriber {
    sender: SyncSender<HostEvent>,
    gap: Option<(u64, u64)>,
    latest_progress: Option<HostEvent>,
}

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

pub struct EventSubscription {
    receiver: Receiver<HostEvent>,
}

impl EventSubscription {
    pub fn try_recv(&self) -> Option<HostEvent> {
        self.receiver.try_recv().ok()
    }

    /// Waits up to `timeout` for the next event. `Disconnected` means the bus
    /// dropped this subscriber and no event will follow.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<HostEvent, RecvTimeoutError> {
        self.receiver.recv_timeout(timeout)
    }
}

impl EventBus {
    pub fn subscribe(&mut self) -> EventSubscription {
        let (sender, receiver) = sync_channel(SUBSCRIBER_EVENT_CAPACITY);
        self.subscribers.push(Subscriber {
            sender,
            gap: None,
            latest_progress: None,
        });
        EventSubscription { receiver }
    }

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

    pub fn next_terminal_event(&mut self, name: impl Into<String>) -> HostEvent {
        HostEvent::Terminal {
            sequence: self.allocate_sequence(),
            name: name.into(),
        }
    }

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
