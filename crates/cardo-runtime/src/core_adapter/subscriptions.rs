//! S6 on the wire (docs/cardo-subscriptions-v1.md §7, an additive wire v2
//! amendment): discovery's `subscriptions` and the read-only built-in
//! `subscriptions.status`. Both project a [`SubscriptionRegistry`] report,
//! which reads only memory: the registry's own threads read the product's
//! databases, and the owner thread never does.

use super::failure;
use crate::service::DispatchFailure;
use cardo_store::Cursor;
use cardo_store::subscribe::{Dormant, Entry, Fence, SubscriptionRegistry, SubscriptionStatus};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::time::{SystemTime, UNIX_EPOCH};

/// The built-in a kernel gains with a subscription registry.
pub(super) const STATUS: &str = "subscriptions.status";

/// Discovery's `subscriptions`: each running cursored subscription, by source
/// and consumer, then one summary of the kernel's own live subscribers.
pub(super) fn discovery(registry: &SubscriptionRegistry, live: usize) -> Value {
    let mut entries: Vec<Value> = registry
        .running()
        .iter()
        .map(|status| {
            json!({"consumer": status.consumer, "class": status.class.as_str(),
                   "source": status.source, "filter": status.filter,
                   "must_see": status.must_see, "mode": status.mode.as_str()})
        })
        .collect();
    entries.push(json!({"class": "live", "count": live}));
    Value::Array(entries)
}

/// `subscriptions.status {consumer?}`: every entry, running and dormant, or
/// `consumer`'s alone, and each watched source's fence.
pub(super) fn status(
    registry: &SubscriptionRegistry,
    arguments: Value,
) -> Result<Value, DispatchFailure> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Args {
        #[serde(default)]
        consumer: Option<String>,
    }
    let args: Args =
        serde_json::from_value(arguments).map_err(|e| failure("invalid_input", &e.to_string()))?;
    if args
        .consumer
        .as_deref()
        .is_some_and(|c| c.trim().is_empty())
    {
        return Err(failure("invalid_input", "consumer is blank"));
    }
    let report = registry.report(args.consumer.as_deref());
    let fences: Map<String, Value> = report
        .fences
        .iter()
        .map(|fence| (fence.source.clone(), fence_value(fence)))
        .collect();
    Ok(json!({
        "subscriptions": report.entries.iter().map(entry).collect::<Vec<_>>(),
        "fences": fences,
    }))
}

fn entry(entry: &Entry) -> Value {
    match entry {
        Entry::Running(status) => running(status),
        Entry::Dormant(dormant) => dormant_value(dormant),
    }
}

/// Every §7 key is present on every entry, so a reader never branches on
/// presence.
fn running(status: &SubscriptionStatus) -> Value {
    json!({
        "consumer": status.consumer,
        "class": status.class.as_str(),
        "source": status.source,
        "filter": status.filter,
        "must_see": status.must_see,
        "mode": status.mode.as_str(),
        "state": status.state.as_str(),
        "cursor": status.cursor.as_ref().map(cursor),
        "head": status.head,
        "floor": status.floor,
        "behind": status.behind,
        "catch_up_target": status.catch_up_target.as_ref().map(cursor),
        "last_batch_at": status.last_batch_at.map(utc),
        "last_error": status.last_error.as_ref().map(|error| {
            json!({"code": error.code, "message": error.message, "at": utc(error.at)})
        }),
        "retries": status.retries,
        "resets": {
            "count": status.resets.count,
            "last_reason": status.resets.last_reason.map(|reason| reason.as_str()),
        },
        "uncertain": {
            "open": status.uncertain.open,
            "expired": status.uncertain.expired,
            "redone": status.uncertain.redone,
            "reported": status.uncertain.reported,
        },
        "holds_fence": status.holds_fence,
        "failure": status.failure.as_ref().map(|failed| {
            json!({"code": failed.code, "reason": failed.reason.map(|reason| reason.as_str())})
        }),
        "updated_at": null,
    })
}

/// A C3 row with no running driver: its cursor, must_see and updated_at, and
/// how far behind the watched head it is.
fn dormant_value(dormant: &Dormant) -> Value {
    let stored = &dormant.stored;
    json!({
        "consumer": stored.consumer,
        "class": "cursored",
        "source": stored.source,
        "filter": stored.filter,
        "must_see": stored.must_see,
        "mode": null,
        "state": "dormant",
        "cursor": cursor(&stored.cursor),
        "head": dormant.head,
        "floor": dormant.floor,
        "behind": dormant.behind,
        "catch_up_target": null,
        "last_batch_at": null,
        "last_error": null,
        "retries": 0,
        "resets": null,
        "uncertain": null,
        "holds_fence": dormant.holds_fence,
        "failure": null,
        "updated_at": stored.updated_at,
    })
}

fn fence_value(fence: &Fence) -> Value {
    json!({
        "incarnation": fence.incarnation,
        "seq": fence.seq,
        "holder": fence.holder,
        "holder_state": fence.holder_state.map(|state| state.as_str()),
        "as_of": fence.as_of.map(utc),
    })
}

fn cursor(cursor: &Cursor) -> Value {
    json!({"incarnation": cursor.incarnation, "seq": cursor.seq})
}

/// `at` in the form SQLite writes `updated_at`: `YYYY-MM-DDTHH:MM:SS.mmmZ`.
fn utc(at: SystemTime) -> String {
    let millis = at
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64);
    let (days, ms) = (millis.div_euclid(86_400_000), millis.rem_euclid(86_400_000));
    // Civil from days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        ms / 3_600_000,
        ms / 60_000 % 60,
        ms / 1000 % 60,
        ms % 1000
    )
}

#[cfg(test)]
mod tests {
    use super::utc;
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn utc_matches_sqlite_form() {
        assert_eq!(utc(UNIX_EPOCH), "1970-01-01T00:00:00.000Z");
        // 2024-02-29T23:59:59.123Z, a leap day.
        let at = UNIX_EPOCH + Duration::from_millis(1_709_251_199_123);
        assert_eq!(utc(at), "2024-02-29T23:59:59.123Z");
    }
}
