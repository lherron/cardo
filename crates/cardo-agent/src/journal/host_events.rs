//! The host-event journal: a ring of the newest events by sequence, which
//! follows the same replacement rule as the action journal and never fails
//! the action that caused an event (spec §3.5).

use super::file::{Db, Kind};
use super::{Fault, Op, refusal};
use cardo_agent_contracts::{
    HOST_EVENT_RING, HostError, HostEvent, HostResult, INLINE_PAYLOAD_LIMIT, StoreReplacement,
};
use rusqlite::params;
use std::path::Path;

pub(super) struct HostEventRing {
    pub(super) db: Db,
    /// The ring length: `HOST_EVENT_RING`, smaller only in this crate's tests.
    pub(super) ring: u64,
    /// Events that could not be written (`event_writes_dropped`).
    pub(super) dropped: u64,
}

impl HostEventRing {
    pub(super) fn open(path: &Path, replacements: &mut Vec<StoreReplacement>) -> Self {
        Self {
            db: Db::open(path, Kind::Event, None, replacements),
            ring: HOST_EVENT_RING,
            dropped: 0,
        }
    }

    /// Appends one event and trims the ring in the same transaction. An
    /// event that cannot be written is counted, never returned.
    pub(super) fn append(&mut self, event: &HostEvent, replacements: &mut Vec<StoreReplacement>) {
        let result = (|| -> Op<()> {
            let encoded = serde_json::to_string(event)?;
            if encoded.len() as u64 > INLINE_PAYLOAD_LIMIT {
                return Err(refusal(
                    "event_inline_limit",
                    "host event exceeds the 64 KiB encoded inline limit",
                ));
            }
            let sequence = event_sequence(event) as i64;
            let tx = self.db.connection.transaction()?;
            tx.execute(
                "INSERT OR REPLACE INTO host_events(sequence, event_json) VALUES (?1, ?2)",
                params![sequence, encoded],
            )?;
            tx.execute(
                "DELETE FROM host_events WHERE sequence <= ?1",
                [sequence - self.ring as i64],
            )?;
            tx.commit()?;
            Ok(())
        })();
        match result {
            Ok(()) => {}
            Err(Fault::Refusal(_)) => self.dropped += 1,
            Err(Fault::Store(error)) => {
                self.dropped += 1;
                self.db.replace(&error, None, replacements);
            }
        }
    }

    pub(super) fn replay(
        &mut self,
        replacements: &mut Vec<StoreReplacement>,
    ) -> HostResult<Vec<HostEvent>> {
        match self
            .db
            .decode_all("SELECT event_json FROM host_events ORDER BY sequence")
        {
            Ok(events) => Ok(events),
            Err(Fault::Store(error)) | Err(Fault::Refusal(error)) => {
                self.db.replace(&error, None, replacements);
                Err(error)
            }
        }
    }

    /// One past the newest stored event.
    pub(super) fn next_sequence(&mut self, replacements: &mut Vec<StoreReplacement>) -> u64 {
        let stored = self.db.connection.query_row(
            "SELECT COALESCE(MAX(sequence), 0) FROM host_events",
            [],
            |r| r.get::<_, i64>(0),
        );
        match stored {
            Ok(max) => max as u64 + 1,
            Err(error) => {
                let error = HostError::new("journal_sqlite", error.to_string());
                self.db.replace(&error, None, replacements);
                1
            }
        }
    }
}

fn event_sequence(e: &HostEvent) -> u64 {
    match e {
        HostEvent::Action { sequence, .. }
        | HostEvent::Terminal { sequence, .. }
        | HostEvent::Progress { sequence, .. }
        | HostEvent::Gap {
            first_sequence: sequence,
            ..
        } => *sequence,
    }
}
