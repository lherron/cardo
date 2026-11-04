use cardo_agent::{EventBus, SqliteActionStore};
use cardo_agent_contracts::{HostEvent, SUBSCRIBER_EVENT_CAPACITY};
use std::time::{Duration, Instant};

#[test]
fn select_events_preserves_pressure_gap_deadline_and_close() {
    let root = std::env::temp_dir().join(format!("cardo-select-{}", uuid::Uuid::new_v4()));
    let mut journal = SqliteActionStore::open(&root).unwrap();
    let mut bus = EventBus::default();
    let subscription = bus.subscribe();
    let (wake, wakes) = crossbeam_channel::bounded(1);
    wake.send(()).unwrap();
    let deadline = crossbeam_channel::at(Instant::now() + Duration::from_secs(5));
    crossbeam_channel::select! {
        recv(subscription.receiver()) -> _ => panic!("quiet subscription became ready"),
        recv(wakes) -> result => result.unwrap(),
        recv(deadline) -> _ => panic!("caller wake missed"),
    }
    let deadline = crossbeam_channel::at(Instant::now());
    crossbeam_channel::select! {
        recv(subscription.receiver()) -> _ => panic!("quiet subscription became ready"),
        recv(wakes) -> _ => panic!("caller wake repeated"),
        recv(deadline) -> result => { result.unwrap(); },
    }
    for i in 0..SUBSCRIBER_EVENT_CAPACITY + 3 {
        bus.publish_progress(i.to_string());
    }
    for sequence in 1..=SUBSCRIBER_EVENT_CAPACITY {
        let received = crossbeam_channel::select! {
            recv(subscription.receiver()) -> received => received,
            default(Duration::from_secs(5)) => panic!("queued event missing"),
        };
        assert!(
            matches!(subscription.complete_recv(received), Some(HostEvent::Progress { sequence: actual, .. }) if actual == sequence as u64)
        );
    }
    assert_eq!(bus.flush_coalesced(&mut journal).unwrap(), 1);
    drop(bus);
    let mut gap = 0;
    let mut latest = 0;
    loop {
        let received = crossbeam_channel::select! {
            recv(subscription.receiver()) -> received => received,
            default(Duration::from_secs(5)) => panic!("close did not wake subscription"),
        };
        match subscription.complete_recv(received) {
            Some(HostEvent::Gap {
                first_sequence,
                last_sequence,
                ..
            }) => {
                assert_eq!(first_sequence, SUBSCRIBER_EVENT_CAPACITY as u64 + 1);
                assert_eq!(last_sequence, SUBSCRIBER_EVENT_CAPACITY as u64 + 3);
                gap += 1;
            }
            Some(HostEvent::Progress { .. }) => latest += 1,
            None => break,
            _ => panic!("unexpected event"),
        }
    }
    assert_eq!((gap, latest), (1, 1));
    assert!(matches!(
        subscription.recv_timeout(Duration::ZERO),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
    ));
    drop(journal);
    std::fs::remove_dir_all(root).unwrap();
}
