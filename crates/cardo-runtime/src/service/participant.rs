//! The [`LifecycleParticipant`] a composition supplies: resident work the owner
//! resets and stops, and what the participant reports back.

use super::CommandId;
use crossbeam_channel::Sender;
use serde::{Deserialize, Serialize};

/// Which incarnation of its resident work a [`LifecycleParticipant`] reports
/// on. The participant assigns it, and the runtime only carries it.
pub type ParticipantGeneration = u64;

/// Why the owner closed its subscriptions or stopped its participant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CloseReason {
    /// An orderly shutdown.
    Graceful,
    /// Every client was dropped without a shutdown request.
    OwnerLost,
    /// A forced stop. The runtime never sends this reason itself.
    Forced,
}

/// What the owner asks of its [`LifecycleParticipant`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecycleRequest {
    /// Replace the resident work with a fresh incarnation and keep running.
    ResetActor,
    /// Stop for good, for `reason`.
    Stop {
        /// Why the owner is stopping.
        reason: CloseReason,
    },
}
/// Which request a participant failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecyclePhase {
    /// A [`LifecycleRequest::ResetActor`].
    Reset,
    /// A [`LifecycleRequest::Stop`].
    Stop,
}
/// Why a participant could not carry out a request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleFailure {
    /// The request that failed.
    pub phase: LifecyclePhase,
    /// A stable code for programs to match on.
    pub code: String,
    /// The reason, for a person to read.
    pub message: String,
    /// Whether the request may have taken partial effect. It then settles
    /// `Uncertain`, and otherwise `Unavailable`.
    pub uncertain: bool,
}
/// What an actor reset did, as the participant reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorResetReport {
    /// The incarnation that ended.
    pub retired_generation: ParticipantGeneration,
    /// The incarnation that replaced it.
    pub active_generation: ParticipantGeneration,
    /// Commands the participant finished.
    pub settled: Vec<CommandId>,
    /// Commands the participant cancelled.
    pub cancelled: Vec<CommandId>,
    /// Commands whose effect the participant cannot tell.
    pub uncertain: Vec<CommandId>,
}
/// What a stop did, as the participant reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParticipantStopped {
    /// The incarnation that ended.
    pub retired_generation: ParticipantGeneration,
    /// Commands the participant finished.
    pub settled: Vec<CommandId>,
    /// Commands the participant cancelled.
    pub cancelled: Vec<CommandId>,
    /// Commands whose effect the participant cannot tell.
    pub uncertain: Vec<CommandId>,
}
/// The answer to a [`LifecycleRequest`]. It must match the request, or the
/// request settles `Uncertain`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecycleCompletion {
    /// Answers [`LifecycleRequest::ResetActor`].
    Reset(ActorResetReport),
    /// Answers [`LifecycleRequest::Stop`].
    Stopped(ParticipantStopped),
}
/// A product's resident work that runs beside the owner and must stop with it.
pub trait LifecycleParticipant: Send + 'static {
    /// Begins `request` and returns. The answer goes to `completion` later. An
    /// error here settles the request at once.
    fn request(
        &mut self,
        request: LifecycleRequest,
        completion: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure>;
    /// Waits for the participant's threads to end. Called once, after a stop.
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure>;
}
