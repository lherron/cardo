//! How a request ends: the refusal of one the owner did not admit, and the
//! outcome, reply and report of one it did.

use super::{ActorResetReport, ClientId, CommandId, ExecutorFailure, ReplyWaiter, ServiceSeq};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Why the owner did not admit a request. No command exists, so nothing ran.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionRefusal {
    /// A stable code: `command_capacity`, `owner_unavailable` or `unavailable`.
    /// A subscribe or resume can also carry the adapter's own code.
    pub code: String,
    /// The reason, for a person to read.
    pub message: String,
}
/// Why an admitted request failed, in the shape a wire refusal carries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DispatchFailure {
    /// A stable code for programs to match on.
    pub code: String,
    /// The reason, for a person to read.
    pub message: String,
    /// Structured facts about the failure. Its `effect` member, when present,
    /// is `none` or `unknown`: whether a repeat is known to be safe.
    pub details: Value,
}

/// How a command ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CommandOutcome {
    /// A provider read's value and the exact snapshot it read. A wire reply
    /// carries the fence beside the result.
    Read {
        /// The operation's result.
        value: Value,
        /// The graph id, session and revision the value was read at.
        fence: cardo_core::WholeGraphFence,
    },
    /// The command succeeded.
    Succeeded {
        /// The operation's result.
        value: Value,
    },
    /// The adapter or an idempotency claim refused the command.
    Refused {
        /// Why. `details.effect` is `unknown` when a store write may have
        /// landed first.
        failure: DispatchFailure,
    },
    /// The owner cannot tell whether the command took effect. Read back before
    /// repeating it.
    Uncertain {
        /// Why the outcome is unknown.
        failure: DispatchFailure,
    },
    /// The command could not be carried through: its work did not start, or was
    /// cancelled or cut off by a shutdown.
    Unavailable {
        /// Why. `details.effect` is `unknown` when a store write may have
        /// landed first.
        failure: DispatchFailure,
    },
}
/// What became of the off-owner work itself when its command was cancelled.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ExecutionCancel {
    /// The work was told to stop. It may still be running.
    Requested,
    /// The executor cannot stop work. It runs on, and its result is ignored.
    Unsupported,
    /// The executor could not stop the work; `failure` says why.
    Failed {
        /// Why the executor could not stop it.
        failure: ExecutorFailure,
    },
}
/// How a cancel request ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CancelOutcome {
    /// The target was cancelled, and a late result from its work is ignored.
    Suppressed {
        /// The cancelled command.
        command_id: CommandId,
        /// What became of the work it was waiting for.
        execution: ExecutionCancel,
    },
    /// The target had already ended.
    AlreadyTerminal {
        /// The target command.
        command_id: CommandId,
        /// The sequence number of the target's reply.
        terminal_seq: ServiceSeq,
    },
    /// No live command has this id, and the owner remembers no finished one
    /// from this client.
    UnknownOrExpired {
        /// The id that was asked for.
        command_id: CommandId,
    },
    /// The target is live but cannot be cancelled: it belongs to another
    /// client, is not an ordinary command, or is not waiting for work.
    Refused {
        /// The target command.
        command_id: CommandId,
        /// The code: `unauthorized` or `target_not_cancellable`.
        failure: DispatchFailure,
    },
    /// The adapter failed while cancelling, or the owner stopped first. The
    /// target may still take effect.
    Uncertain {
        /// Why the outcome is unknown.
        failure: DispatchFailure,
    },
}
/// How an actor reset or a shutdown ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LifecycleOutcome {
    /// The participant replaced its resident work.
    Reset(ActorResetReport),
    /// The owner stopped.
    Shutdown(ShutdownReport),
    /// The request was not carried out: the caller is not the owner, another
    /// reset is active, or the adapter refused the shutdown policy. `failure`
    /// says which.
    Refused {
        /// Why it was refused.
        failure: DispatchFailure,
    },
    /// The request may have taken partial effect; `failure` says why.
    Uncertain {
        /// Why the outcome is unknown.
        failure: DispatchFailure,
    },
    /// The request could not be carried out, or a shutdown superseded it;
    /// `failure` says why.
    Unavailable {
        /// Why it could not be carried out.
        failure: DispatchFailure,
    },
}
/// How a request ended, by the kind of request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RequestOutcome {
    /// The outcome of [`Request::Command`](super::Request::Command).
    Command(CommandOutcome),
    /// The outcome of [`Request::Cancel`](super::Request::Cancel).
    Cancel(CancelOutcome),
    /// The outcome of [`Request::ActorReset`](super::Request::ActorReset) or
    /// [`Request::Shutdown`](super::Request::Shutdown).
    Lifecycle(LifecycleOutcome),
}
/// The one final answer to an admitted request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CorrelatedReply {
    /// The client that sent the request.
    pub client_id: ClientId,
    /// The request this answers.
    pub command_id: CommandId,
    /// The sequence number the admission took.
    pub admitted_seq: ServiceSeq,
    /// The sequence number this reply took. It is greater than that of every
    /// change the request caused before its reply.
    pub terminal_seq: ServiceSeq,
    /// How the request ended.
    pub outcome: RequestOutcome,
    /// The last receipt committed by this command, captured before reply
    /// publication. Independent of lossy live subscriptions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<Value>,
}

/// Proof that the owner admitted a request, and the means to wait for its
/// answer.
pub struct SubmissionReceipt {
    /// Captured from the current declaration at admission (`docs/cardo-wire-v3.md` §28).
    pub holds: bool,
    /// The id to cancel the request by, and the `cause` of the changes it
    /// makes.
    pub command_id: CommandId,
    /// Receives the final answer.
    pub reply: ReplyWaiter,
}
/// What a completed shutdown did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShutdownReport {
    /// Cancel and lifecycle requests that the shutdown ended, then commands the
    /// participant finished.
    pub settled: Vec<CommandId>,
    /// Commands that the shutdown or the participant cancelled.
    pub cancelled: Vec<CommandId>,
    /// Commands whose effect the participant cannot tell.
    pub uncertain: Vec<CommandId>,
    /// Whether the shutdown policy saved.
    pub saved: bool,
    /// Whether the lifecycle participant stopped. Always true in a completed
    /// shutdown.
    pub resident_stopped: bool,
    /// Whether the adapter stopped. Always true in a completed shutdown.
    pub adapter_stopped: bool,
}
/// Why the owner thread ended without a completed shutdown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerFailure {
    /// The reason, for a person to read.
    pub message: String,
}
