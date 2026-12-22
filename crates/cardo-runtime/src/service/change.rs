//! The owner's change stream: what a change reports, what a subscriber or a
//! resume receives, and how a change is written as a wire event line.

use super::{
    CloseReason, CommandId, CommandOutcome, GraphReadback, JobReadback, LifecycleOutcome,
    RegistryGeneration, RequestOutcome, Subscription,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

/// A position in the owner's sequence: strictly increasing, starting at 1 and
/// not dense. Admissions, changes and replies each take one.
pub type ServiceSeq = u64;
/// What an [`AdapterChange`] reports. The wire spells each kind in lower case
/// with dots, such as `result.settled`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeKind {
    /// A long operation's call started; `detail` carries `{call, op, caller}`.
    CallStarted,
    /// A long operation's call reported progress; `detail` carries `{call,
    /// value}`.
    CallProgress,
    /// A long operation's call ended; `detail` carries `{call, outcome}`.
    CallEnded,
    /// An open graph's content and session were replaced under the same name.
    #[serde(rename = "DocumentReplaced")]
    GraphReplaced,
    /// A graph's authored nodes were committed. `CoreAdapter` reports
    /// [`Receipt`](ChangeKind::Receipt) instead.
    AuthoredCommitted,
    /// An explicit save was confirmed; the readback carries the new persistence
    /// facts.
    PersistenceChanged,
    /// A provider was enabled, reloaded or disabled; `registry_generation` is
    /// the new generation.
    RegistryChanged,
    /// A module's hot reload finished (`docs/cardo-lattice-v1.md`
    /// §3.6): `detail` carries `{directory, generation, cause, graphs_opened,
    /// graphs_closed}`. Announced by the app, never by a command.
    RegistryReloaded,
    /// A module's program restarted for a changed file (§3.6, the warm
    /// level): `detail` carries `{directory, program, pid?, generation}`.
    ProgramRestarted,
    /// A derived-work job changed state; `job` is its row and `detail` its full
    /// status.
    JobChanged,
    /// Whether a result is current changed. Cardo's own adapters never report
    /// it.
    CurrentnessChanged,
    /// The owner began to shut down.
    AvailabilityChanged,
    /// The lifecycle participant replaced its resident work.
    ActorReset,
    /// A graph was opened.
    #[serde(rename = "DocumentOpened")]
    GraphOpened,
    /// A graph was closed.
    #[serde(rename = "DocumentClosed")]
    GraphClosed,
    /// A graph was committed; `detail` is the receipt.
    Receipt,
    /// A request ended; `detail` is its [`RequestOutcome`], without the `value`
    /// of a successful read. It precedes the reply.
    ResultSettled,
    /// An ingest run settled (`docs/cardo-ingest-v1.md` §7); `detail` carries
    /// `{document_id, binding, result, receipt_id?, edits, cursor_changed, quarantined?, cause?, error?}`.
    IngestSettled,
    /// A binding's source process restarted or broke protocol
    /// (`docs/cardo-ingest-v1.md` §5, §7). The source supervisor reports it.
    IngestSource,
    /// A rebuildable graph's `bootstrapping` flag changed
    /// (`docs/cardo-projections-v1.md` §5); `detail` carries `{document_id,
    /// bootstrapping}`.
    #[serde(rename = "DocumentBootstrapping")]
    GraphBootstrapping,
}
/// One change as an adapter reports it, before the owner gives it a sequence
/// number.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdapterChange {
    /// What changed.
    pub kind: ChangeKind,
    /// The graph after the change, when the change carries a readback.
    #[serde(rename = "document")]
    pub graph: Option<GraphReadback>,
    /// The registry generation the change reports, when it reports one.
    pub registry_generation: Option<RegistryGeneration>,
    /// The changed job, for [`ChangeKind::JobChanged`].
    pub job: Option<JobReadback>,
    /// Facts whose shape depends on `kind`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<Value>,
    /// The graph a change without a readback concerns, such as the graph a
    /// settled command addressed (`docs/cardo-wire-v3.md` §11).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "document_id")]
    pub graph_id: Option<String>,
}
/// One change as subscribers receive it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceChange {
    /// The change's cursor.
    pub seq: ServiceSeq,
    /// The request that caused the change. `None` when no request did, as for
    /// ingest or a background poll.
    pub cause: Option<CommandId>,
    /// The incarnation of the owner whose sequence `seq` belongs to.
    pub host_incarnation: u64,
    /// The change itself.
    pub change: AdapterChange,
}
/// A change's wire event body (`docs/cardo-wire-v3.md` §11): the dotted kind, `cursor`,
/// `cause`, `host_incarnation` and the `document_id` it concerns. `None`
/// when the change does not serialise.
pub fn event_body(change: &ServiceChange) -> Option<Value> {
    let mut body = serde_json::to_value(&change.change).ok()?;
    let map = body.as_object_mut()?;
    let kind = map
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("")
        .chars()
        .enumerate()
        .fold(String::new(), |mut name, (index, character)| {
            if index > 0 && character.is_uppercase() {
                name.push('.');
            }
            name.extend(character.to_lowercase());
            name
        });
    if matches!(
        change.change.kind,
        ChangeKind::CallStarted | ChangeKind::CallProgress | ChangeKind::CallEnded
    ) && let Some(Value::Object(detail)) = map.remove("detail")
    {
        map.extend(detail);
    }
    map.insert("kind".into(), json!(kind));
    map.insert("cursor".into(), json!(change.seq));
    map.insert("cause".into(), json!(change.cause));
    map.insert("host_incarnation".into(), json!(change.host_incarnation));
    if let Some(id) = change.change.graph.as_ref().map(|graph| &graph.graph_id) {
        map.insert("document_id".into(), json!(id));
    } else if let Some(id) = change
        .change
        .detail
        .as_ref()
        .and_then(|detail| detail.get("document_id"))
    {
        map.insert("document_id".into(), id.clone());
    }
    Some(body)
}

pub(super) fn serialize_event(body: &Value) -> Option<String> {
    #[derive(Serialize)]
    struct Event<'a> {
        event: &'a Value,
    }
    serde_json::to_string(&Event { event: body }).ok()
}

/// Use the same serde field order and event shape as `event_body`. Move the
/// outcome's JSON payload through that envelope and back into the reply;
/// only a live subscriber needs its own copy of the settlement detail.
/// A successful command admitted as a `read` settles with its status and no
/// result: the detail omits `value` and keeps a read's fence (wire v3 §11).
pub(super) fn serialize_settlement(
    change: &mut ServiceChange,
    outcome: &mut RequestOutcome,
    read: bool,
    live: bool,
) -> Option<String> {
    let mut body = event_body(change)?;
    let omit = read
        && matches!(
            outcome,
            RequestOutcome::Command(CommandOutcome::Succeeded { .. } | CommandOutcome::Read { .. })
        );
    let payload = settlement_payload(outcome).map(|(path, value)| (path, value.take()));
    let detail = serde_json::to_value(&*outcome);
    let mut destination = settlement_payload(outcome).map(|(_, value)| value);
    body["detail"] = match detail {
        Ok(detail) => detail,
        Err(_) => {
            if let Some(((_, value), destination)) = payload.zip(destination) {
                *destination = value;
            }
            return None;
        }
    };
    let payload_slot = match payload {
        Some((path, value)) if omit => {
            let (member, field) = path.rsplit_once('/').expect("settlement payload path");
            body["detail"]
                .pointer_mut(member)
                .and_then(Value::as_object_mut)
                .expect("settlement outcome member")
                .remove(field);
            if let Some(destination) = destination.take() {
                *destination = value;
            }
            None
        }
        Some((path, value)) => {
            *body["detail"]
                .pointer_mut(path)
                .expect("settlement payload field") = value;
            Some(path)
        }
        None => None,
    };
    let line = serialize_event(&body);
    if live {
        change.change.detail = Some(body["detail"].clone());
    }
    if let Some((path, destination)) = payload_slot.zip(destination) {
        *destination = body["detail"]
            .pointer_mut(path)
            .expect("settlement payload field")
            .take();
    }
    line
}

fn settlement_payload(outcome: &mut RequestOutcome) -> Option<(&'static str, &mut Value)> {
    Some(match outcome {
        RequestOutcome::Command(CommandOutcome::Succeeded { value }) => {
            ("/Command/Succeeded/value", value)
        }
        RequestOutcome::Command(CommandOutcome::Read { value, .. }) => {
            ("/Command/Read/value", value)
        }
        RequestOutcome::Command(CommandOutcome::Refused { failure }) => {
            ("/Command/Refused/failure/details", &mut failure.details)
        }
        RequestOutcome::Command(CommandOutcome::Uncertain { failure }) => {
            ("/Command/Uncertain/failure/details", &mut failure.details)
        }
        RequestOutcome::Command(CommandOutcome::Unavailable { failure }) => {
            ("/Command/Unavailable/failure/details", &mut failure.details)
        }
        RequestOutcome::Lifecycle(LifecycleOutcome::Refused { failure }) => {
            ("/Lifecycle/Refused/failure/details", &mut failure.details)
        }
        RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }) => {
            ("/Lifecycle/Uncertain/failure/details", &mut failure.details)
        }
        RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable { failure }) => (
            "/Lifecycle/Unavailable/failure/details",
            &mut failure.details,
        ),
        _ => return None,
    })
}

/// One retained event line: its cursor and the serialised
/// `{"event": …}` line exactly as a live subscriber receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RingLine {
    /// The sequence number of the change this line describes.
    pub cursor: ServiceSeq,
    /// The serialised JSON, without a trailing newline.
    pub line: Arc<str>,
}
/// The answer to [`super::KernelClient::resume`].
pub enum Resumed {
    /// Every retained line after the cursor, then a live subscription
    /// taken atomically with that read: no line is missed or repeated.
    Replay {
        /// The retained lines after the cursor, oldest first.
        lines: Vec<RingLine>,
        /// The live changes that follow those lines.
        subscription: Subscription,
    },
    /// The cursor is older than the ring retains, or newer than the
    /// newest seq; nothing was subscribed.
    Lagged {
        /// The cursor the caller asked to resume after.
        after: ServiceSeq,
        /// The cursor of the oldest line the resume could still replay, or
        /// `newest` when there is none.
        oldest: ServiceSeq,
        /// The owner's newest sequence number.
        newest: ServiceSeq,
    },
}
/// One item a [`Subscription`] yields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Observation {
    /// One immutable payload shared by all live subscribers. Cloning an
    /// observation never copies its graph readback. A Receipt carries only
    /// the surviving created/touched nodes (`extent: changed`); apply deleted
    /// ids before changed nodes to maintain state seeded from a Full read.
    Change(Arc<ServiceChange>),
    /// The subscriber fell behind and lost changes. The subscription ends here.
    Lagged {
        /// The last sequence number before the first lost change.
        after: ServiceSeq,
        /// The sequence number of the first change that did not fit.
        newest: ServiceSeq,
    },
    /// The owner closed the subscription.
    Closed {
        /// Why it closed.
        reason: CloseReason,
    },
}
