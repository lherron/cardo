//! Payload bounding: the all-field sanitizer that keeps a payload inline,
//! moves it to a content-addressed capture file, or omits it, and the reads
//! and cleanup of those capture files.

use cardo_agent_contracts::{
    ActionRecord, CAPTURE_LIMIT, CAPTURE_TOTAL_LIMIT, CaptureId, Decision, HostError, HostResult,
    INLINE_PAYLOAD_LIMIT, PayloadFact,
};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;
use uuid::Uuid;

/// The sole all-field sanitizer. Returns the content addresses of the
/// captures the durable record references.
pub(super) fn sanitize_action(captures: &Path, r: &mut ActionRecord) -> BTreeSet<String> {
    r.payload_facts.clear();
    sanitize(
        captures,
        &mut r.payload_facts,
        "request",
        &mut r.original_proposal.input,
    );
    if let Some(x) = r.final_request.as_mut() {
        sanitize(
            captures,
            &mut r.payload_facts,
            "tool_result",
            &mut x.final_input,
        )
    }
    if let Some(Decision::Proceed { final_input, .. }) = r.decision.as_mut() {
        sanitize_without_duplicate_fact(captures, &mut r.payload_facts, "tool_result", final_input);
    }
    if let Some(x) = r.provider_outcome.as_mut() {
        sanitize(
            captures,
            &mut r.payload_facts,
            "provider_output",
            &mut x.value,
        );
        if let Some(v) = x.receipt.as_mut() {
            sanitize(captures, &mut r.payload_facts, "provider_receipt", v)
        }
    }
    if let Some(v) = r.reconciliation.as_mut().and_then(|x| x.evidence.as_mut()) {
        sanitize(captures, &mut r.payload_facts, "native_observation", v)
    }
    if let Some(x) = r.delivered_projection.as_mut() {
        sanitize(
            captures,
            &mut r.payload_facts,
            "model_visible_capture",
            &mut x.value,
        )
    }
    r.payload_facts
        .iter()
        .filter_map(|fact| fact.capture_id.as_ref())
        .map(|id| id.as_str().trim_start_matches("capture:").to_owned())
        .collect()
}

/// A transformed admission decision and the final provider request commonly
/// name the same value.  Bound both persisted fields, but retain a single
/// payload fact and content-addressed capture when they do.
fn sanitize_without_duplicate_fact(
    captures: &Path,
    facts: &mut Vec<PayloadFact>,
    field: &str,
    value: &mut Value,
) {
    let before = facts.len();
    sanitize(captures, facts, field, value);
    let duplicate = &facts[before];
    if facts[..before].iter().any(|fact| {
        fact.field == duplicate.field
            && fact.sha256 == duplicate.sha256
            && fact.original_bytes == duplicate.original_bytes
    }) {
        facts.remove(before);
    }
}

/// Bounds one payload: inline up to 64 KiB, a content-addressed capture up
/// to 1 MiB (while the capture budget lasts), omitted beyond. A capture that
/// cannot be written is omitted too: it never fails the action.
fn sanitize(dir: &Path, facts: &mut Vec<PayloadFact>, field: &str, value: &mut Value) {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    let sha256 = format!("{:x}", Sha256::digest(&bytes));
    let original_bytes = bytes.len() as u64;
    let omit = |facts: &mut Vec<PayloadFact>, value: &mut Value, reason: &str| {
        facts.push(PayloadFact {
            field: field.into(),
            sha256: sha256.clone(),
            original_bytes,
            disposition: "omitted".into(),
            capture_id: None,
            omission_reason: Some(reason.into()),
        });
        *value = json!({"status": reason, "original_bytes": original_bytes});
    };
    if original_bytes <= INLINE_PAYLOAD_LIMIT {
        facts.push(PayloadFact {
            field: field.into(),
            sha256,
            original_bytes,
            disposition: "inline".into(),
            capture_id: None,
            omission_reason: None,
        });
        return;
    }
    if original_bytes > CAPTURE_LIMIT {
        return omit(facts, value, "omitted_over_capture_limit");
    }
    let Ok(id) = CaptureId::parse(format!("capture:{sha256}")) else {
        return omit(facts, value, "capture_write_failed");
    };
    let path = dir.join(format!("{sha256}.json"));
    if !path.exists() {
        if capture_bytes(dir)
            .unwrap_or(0)
            .saturating_add(original_bytes)
            > CAPTURE_TOTAL_LIMIT
        {
            return omit(facts, value, "omitted_over_capture_limit");
        }
        if write_capture(dir, &sha256, &bytes, &path).is_err() {
            return omit(facts, value, "capture_write_failed");
        }
    }
    *value =
        json!({"status": "captured", "capture_id": id.as_str(), "original_bytes": original_bytes});
    facts.push(PayloadFact {
        field: field.into(),
        sha256,
        original_bytes,
        disposition: "captured".into(),
        capture_id: Some(id),
        omission_reason: None,
    });
}

fn write_capture(dir: &Path, sha256: &str, bytes: &[u8], path: &Path) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let temp = dir.join(format!(".{sha256}.{}.tmp", Uuid::new_v4()));
    let mut f = File::create(&temp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::rename(temp, path)
}

pub(super) fn capture_bytes(dir: &Path) -> io::Result<u64> {
    fs::read_dir(dir)?.try_fold(0u64, |n, e| {
        let e = e?;
        Ok(if e.file_type()?.is_file() {
            n.saturating_add(e.metadata()?.len())
        } else {
            n
        })
    })
}

/// The provider's original output for an `OutcomeKnown` record; see
/// `SqliteActionStore::rehydrate_provider_output`.
pub(super) fn rehydrate_provider_output(
    dir: &Path,
    record: &ActionRecord,
) -> HostResult<Option<Value>> {
    let Some(outcome) = record.provider_outcome.as_ref() else {
        return Ok(None);
    };
    let fact = record
        .payload_facts
        .iter()
        .find(|fact| fact.field == "provider_output");
    match fact.map(|fact| (fact.disposition.as_str(), fact.capture_id.as_ref())) {
        None | Some(("inline", _)) => Ok(Some(outcome.value.clone())),
        Some(("captured", Some(capture))) => {
            let name = capture.as_str().trim_start_matches("capture:");
            let bytes = fs::read(dir.join(format!("{name}.json"))).map_err(io_error)?;
            if format!("{:x}", Sha256::digest(&bytes)) != name {
                return Err(HostError::new(
                    "capture_corrupt",
                    "a captured provider output does not match its content address",
                ));
            }
            serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|error| HostError::new("capture_corrupt", error.to_string()))
        }
        _ => Ok(None),
    }
}

/// Deletes capture files no remaining record references. Best effort:
/// a capture left behind costs disk, never an action.
pub(super) fn collect_unreferenced<'a>(
    journal: &Connection,
    dir: &Path,
    candidates: impl Iterator<Item = &'a String>,
) {
    for sha in candidates {
        let referenced = journal
            .query_row(
                "SELECT 1 FROM captures WHERE sha256 = ?1 LIMIT 1",
                [sha],
                |_| Ok(()),
            )
            .optional();
        if let Ok(None) = referenced {
            let _ = fs::remove_file(dir.join(format!("{sha}.json")));
        }
    }
}

pub(super) fn io_error(e: io::Error) -> HostError {
    HostError::new("journal_io", e.to_string())
}
