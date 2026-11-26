use super::*;

#[test]
fn event_pressure_coalesces_with_durable_gap_and_terminal() {
    let path = root("events");
    let mut store = SqliteActionStore::open(&path);
    let mut bus = EventBus::default();
    let subscriber = bus.subscribe();
    for index in 0..10_000 {
        bus.publish_progress(index.to_string());
    }
    let terminal = bus.next_terminal_event("provider_finished");
    bus.publish_durable(&mut store, terminal).unwrap();
    let mut initial = Vec::new();
    while let Some(event) = subscriber.try_recv() {
        initial.push(event);
    }
    assert_eq!(initial.len(), SUBSCRIBER_EVENT_CAPACITY);
    assert_eq!(bus.flush_coalesced(&mut store).unwrap(), 1);
    let coalesced: Vec<_> = std::iter::from_fn(|| subscriber.try_recv()).collect();
    assert!(coalesced.iter().any(|event| matches!(
        event,
        HostEvent::Gap {
            first_sequence: 1025,
            last_sequence: 10_000,
            ..
        }
    )));
    assert!(coalesced.iter().any(|event| matches!(
        event,
        HostEvent::Progress {
            sequence: 10_000,
            ..
        }
    )));
    let replay = store.replay_host_events().unwrap();
    assert!(replay.iter().any(
        |event| matches!(event, HostEvent::Terminal { name, .. } if name == "provider_finished")
    ));
    assert!(
        replay
            .iter()
            .any(|event| matches!(event, HostEvent::Gap { .. }))
    );
    fs::remove_dir_all(path).unwrap();
}

struct UniqueOversizedEffectProvider(AtomicUsize);
impl CapabilityProvider for UniqueOversizedEffectProvider {
    fn execute(&self, _: BoundRequest) -> HostResult<ProviderOutcome> {
        let call = self.0.fetch_add(1, Ordering::Relaxed);
        Ok(ProviderOutcome {
            value: json!({"call":call,"name":"x".repeat((INLINE_PAYLOAD_LIMIT + 10) as usize)}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: false,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "effect_confirmed".into(),
            evidence: None,
        })
    }
}

// status, sequence and time for every step, and it survives reopen.
#[test]
fn each_record_carries_its_own_transition_log() {
    let path = root("transition-log");
    let host = executor(
        &path,
        Arc::new(PassingAdmission),
        Arc::new(AtomicUsize::new(0)),
    );
    let record = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    let log = host.ledger_history(&record.action_id).unwrap();
    assert_eq!(log.first().unwrap().status, ActionStatus::Proposed);
    let last = log.last().unwrap();
    assert_eq!(last.status, ActionStatus::Delivered);
    assert_eq!(last.record_version, record.record_version);
    assert_eq!(last.sequence, record.sequence);
    assert!(
        log.iter()
            .enumerate()
            .all(|(index, step)| step.record_version == index as u64 + 1)
    );
    assert!(
        log.windows(2)
            .all(|pair| pair[0].sequence < pair[1].sequence)
    );
    drop(host);
    let reopened = SqliteActionStore::open(&path);
    assert_eq!(reopened.history(&record.action_id).unwrap(), log);
    let never = ActionId::parse("action:never-known").unwrap();
    assert!(reopened.history(&never).unwrap().is_empty());
    fs::remove_dir_all(path).unwrap();
}

// cardo-agent v1 §3.4: a finished or DeliveryPending record is retired a week
// after its last change. Its id is then unknown, and its capture goes with it.
#[test]
fn an_aged_captured_action_is_unknown_and_its_capture_goes_with_it() {
    let path = root("aged-capture");
    let host = HostExecutor::open(
        &path,
        test_configuration(descriptor().provider.clone()),
        Arc::new(Catalog {
            descriptor: descriptor(),
        }),
        Arc::new(PassingAdmission),
        Box::new(UniqueOversizedEffectProvider(AtomicUsize::new(0))),
        Arc::new(Projector),
    )
    .unwrap();
    let aged = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    let durable = host.inspect_ledger(&aged.action_id).unwrap().unwrap();
    let capture = path
        .join("host/captures")
        .join(format!("{}.json", fact(&durable, "provider_output").sha256));
    assert!(capture.exists());
    let connection = rusqlite::Connection::open(path.join("host/action-journal.sqlite3")).unwrap();
    connection
        .execute(
            "UPDATE actions SET updated_at_ms = ?2 WHERE action_id = ?1",
            rusqlite::params![
                aged.action_id.as_str(),
                (now_ms() - ACTION_RETENTION_MS - 1) as i64
            ],
        )
        .unwrap();
    drop(connection);
    // The next new action retires it.
    let _ = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert!(host.inspect_ledger(&aged.action_id).unwrap().is_none());
    assert_eq!(
        host.retry_delivery(&aged.action_id).unwrap_err().code,
        "unknown_action"
    );
    assert_eq!(
        host.reconcile_uncertain(&aged.action_id).unwrap_err().code,
        "unknown_action"
    );
    assert!(!capture.exists(), "the aged record's capture is collected");
    let stats = host.journal_stats();
    // The oversized output fails its descriptor, so both records were left
    // DeliveryPending: one clock retires them whether or not delivered.
    assert_eq!(stats.evictions.age, 1);
    assert_eq!(stats.evictions.delivery_pending, 1);
    assert_eq!(stats.parked, 1);
    fs::remove_dir_all(path).unwrap();
}

// cardo-agent v1 §3.5: the host-event journal is a ring of the newest events,
// whatever their kind, and its sequence continues from the stored maximum.
#[test]
fn the_host_event_journal_keeps_the_newest_events_and_continues_its_sequence() {
    let path = root("event-ring");
    let mut store = SqliteActionStore::open(&path);
    store.shrink_for_test(ACTION_JOURNAL_LIMIT, EVICTION_PASS_BYTES, 10);
    for sequence in 1..=25 {
        let event = if sequence % 2 == 0 {
            HostEvent::Terminal {
                sequence,
                name: "done".into(),
            }
        } else {
            HostEvent::Action {
                sequence,
                action_id: ActionId::parse("action:ring").unwrap(),
                status: ActionStatus::Running,
            }
        };
        store.append_host_event(&event).unwrap();
    }
    let kept: Vec<u64> = store
        .replay_host_events()
        .unwrap()
        .iter()
        .map(|event| match event {
            HostEvent::Action { sequence, .. } | HostEvent::Terminal { sequence, .. } => *sequence,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(kept, (16..=25).collect::<Vec<_>>());
    drop(store);
    assert_eq!(SqliteActionStore::open(&path).next_event_sequence(), 26);
    fs::remove_dir_all(path).unwrap();
}
