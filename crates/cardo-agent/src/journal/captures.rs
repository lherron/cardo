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

/// Every payload a record carries, each with the name its fact uses.
fn payloads(r: &mut ActionRecord) -> Vec<(&'static str, &mut Value)> {
    let mut found = vec![("request", &mut r.original_proposal.input)];
    if let Some(x) = r.final_request.as_mut() {
        found.push(("request", &mut x.proposal.input));
        found.push(("tool_result", &mut x.final_input));
    }
    if let Some(Decision::Proceed { final_input, .. }) = r.decision.as_mut() {
        found.push(("tool_result", final_input));
    }
    if let Some(x) = r.provider_outcome.as_mut() {
        found.push(("provider_output", &mut x.value));
        if let Some(v) = x.receipt.as_mut() {
            found.push(("provider_receipt", v));
        }
    }
    if let Some(v) = r.reconciliation.as_mut().and_then(|x| x.evidence.as_mut()) {
        found.push(("native_observation", v));
    }
    if let Some(x) = r.delivered_projection.as_mut() {
        found.push(("model_visible_capture", &mut x.value));
    }
    found
}

/// The sole all-field sanitizer. Returns the content addresses of the
/// captures the durable record references.
///
/// A record read back from the journal holds markers. They keep the facts they
/// came with, so writing the record again does not lose its captures.
pub(super) fn sanitize_action(captures: &Path, r: &mut ActionRecord) -> BTreeSet<String> {
    let kept = std::mem::take(&mut r.payload_facts);
    let mut facts: Vec<PayloadFact> = Vec::new();
    for (field, value) in payloads(r) {
        let fact = match marked(&kept, value) {
            Some(fact) => PayloadFact {
                field: field.into(),
                ..fact.clone()
            },
            None => sanitize(captures, field, value),
        };
        // The decision and the final request commonly name the same value,
        // which gets one fact.
        if !facts.contains(&fact) {
            facts.push(fact);
        }
    }
    r.payload_facts = facts;
    r.payload_facts
        .iter()
        .filter_map(|fact| fact.capture_id.as_ref())
        .map(|id| id.as_str().trim_start_matches("capture:").to_owned())
        .collect()
}

/// What a record holds in place of a payload that is not inline.
fn marker(fact: &PayloadFact) -> Option<Value> {
    let bytes = fact.original_bytes;
    match (&fact.capture_id, &fact.omission_reason) {
        (Some(id), _) => {
            Some(json!({"status": "captured", "capture_id": id.as_str(), "original_bytes": bytes}))
        }
        (None, Some(reason)) => Some(json!({"status": reason, "original_bytes": bytes})),
        (None, None) => None,
    }
}

/// The fact whose marker `value` is, if it is one.
fn marked<'a>(facts: &'a [PayloadFact], value: &Value) -> Option<&'a PayloadFact> {
    facts
        .iter()
        .find(|fact| marker(fact).is_some_and(|marker| &marker == value))
}

/// Whether `value` stands in `record` for a payload that is not there.
pub(crate) fn is_marker(record: &ActionRecord, value: &Value) -> bool {
    marked(&record.payload_facts, value).is_some()
}

/// Puts every captured payload back in place of its marker. A marker stays
/// where the payload was omitted, or its capture is missing or corrupt.
pub(super) fn restore(dir: &Path, r: &mut ActionRecord) {
    let facts = std::mem::take(&mut r.payload_facts);
    for (_, value) in payloads(r) {
        if let Some(capture) = marked(&facts, value).and_then(|fact| fact.capture_id.as_ref())
            && let Ok(original) = read_capture(dir, capture)
        {
            *value = original;
        }
    }
    r.payload_facts = facts;
}

/// Bounds one payload: inline up to 64 KiB, a content-addressed capture up
/// to 1 MiB (while the capture budget lasts), omitted beyond. A capture that
/// cannot be written is omitted too: it never fails the action.
fn sanitize(dir: &Path, field: &str, value: &mut Value) -> PayloadFact {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    let sha256 = format!("{:x}", Sha256::digest(&bytes));
    let original_bytes = bytes.len() as u64;
    let fact = |disposition: &str, capture_id, omission_reason: Option<&str>| PayloadFact {
        field: field.into(),
        sha256: sha256.clone(),
        original_bytes,
        disposition: disposition.into(),
        capture_id,
        omission_reason: omission_reason.map(Into::into),
    };
    if original_bytes <= INLINE_PAYLOAD_LIMIT {
        return fact("inline", None, None);
    }
    let fact = match capture(dir, &sha256, &bytes) {
        Ok(id) => fact("captured", Some(id), None),
        Err(reason) => fact("omitted", None, Some(reason)),
    };
    *value = marker(&fact).expect("a payload that is not inline has a marker");
    fact
}

/// Writes one capture, or says why the payload is omitted.
fn capture(dir: &Path, sha256: &str, bytes: &[u8]) -> Result<CaptureId, &'static str> {
    let size = bytes.len() as u64;
    if size > CAPTURE_LIMIT {
        return Err("omitted_over_capture_limit");
    }
    let id = CaptureId::parse(format!("capture:{sha256}")).map_err(|_| "capture_write_failed")?;
    let path = dir.join(format!("{sha256}.json"));
    if !path.exists() {
        if capture_bytes(dir).unwrap_or(0).saturating_add(size) > CAPTURE_TOTAL_LIMIT {
            return Err("omitted_over_capture_limit");
        }
        write_capture(dir, sha256, bytes, &path).map_err(|_| "capture_write_failed")?;
    }
    Ok(id)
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
        Some(("captured", Some(capture))) => read_capture(dir, capture).map(Some),
        _ => Ok(None),
    }
}

fn read_capture(dir: &Path, capture: &CaptureId) -> HostResult<Value> {
    let name = capture.as_str().trim_start_matches("capture:");
    let bytes = fs::read(dir.join(format!("{name}.json"))).map_err(io_error)?;
    if format!("{:x}", Sha256::digest(&bytes)) != name {
        return Err(HostError::new(
            "capture_corrupt",
            "a captured payload does not match its content address",
        ));
    }
    serde_json::from_slice(&bytes)
        .map_err(|error| HostError::new("capture_corrupt", error.to_string()))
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
