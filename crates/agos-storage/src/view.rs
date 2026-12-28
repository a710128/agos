//! Derived projection record types and storage operation outcomes.
//!
//! Spec: docs/architecture/persistence.md

use crate::event::EventEnvelope;
use agos_domain::{
    BotId, ContentBlock, FinishReason, Message, MessageId, ThreadId, Timestamp, TurnId,
};
use serde_json::Value;

/// Outcome of enqueueing a message into a Thread's durable inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueOutcome {
    /// The newly enqueued message or the original message for a duplicate dedup key.
    pub message: Message,
    /// True when `(thread_id, dedup_key)` matched an existing message and no event was appended.
    pub deduplicated: bool,
    /// Appended `message.enqueued` event, or `None` when deduplicated.
    pub event: Option<EventEnvelope>,
}

/// An entry in a Thread's inbox projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxEntry {
    /// Global event sequence at which the message was enqueued.
    pub enqueue_seq: u64,
    /// Bot owning the inbox's Thread.
    pub bot_id: BotId,
    /// The enqueued message.
    pub message: Message,
    /// Whether the message has been acknowledged as consumed.
    pub consumed: bool,
    /// Global event sequence of the consuming `inbox.consumed` event.
    pub consumed_seq: Option<u64>,
}

/// Input record for appending a `model.requested` event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRequestRecord {
    /// Thread that issued the request.
    pub thread_id: ThreadId,
    /// Wake turn the request belongs to.
    pub turn_id: TurnId,
    /// Message that actually triggered the wake turn.
    pub trigger_message_id: MessageId,
    /// Reply Message identifier allocated for this turn.
    pub reply_message_id: MessageId,
    /// Ordered Message identifiers included in the request context.
    pub message_ids: Vec<MessageId>,
    /// Injected request timestamp.
    pub created_at: Timestamp,
}

/// Error details persisted with a `model.failed` event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelFailedError {
    /// Machine-readable failure code.
    pub agos_code: String,
    /// Human-readable failure message.
    pub message: String,
    /// Whether retrying the failed call may succeed.
    pub retryable: bool,
}

/// Input record for appending a `model.failed` event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelFailedRecord {
    /// Thread whose model call failed.
    pub thread_id: ThreadId,
    /// Wake turn the failed call belongs to.
    pub turn_id: TurnId,
    /// Message that triggered the wake turn.
    pub trigger_message_id: MessageId,
    /// Reply Message identifier allocated for the failed turn.
    pub reply_message_id: MessageId,
    /// Normalized failure details.
    pub error: ModelFailedError,
    /// Injected failure timestamp.
    pub created_at: Timestamp,
}

/// A normalized model request entry in a Thread's model trace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRequestEntry {
    /// Global event sequence.
    pub seq: u64,
    /// Bot owning the Thread.
    pub bot_id: BotId,
    /// Thread that issued the request.
    pub thread_id: ThreadId,
    /// Wake turn the request belongs to.
    pub turn_id: TurnId,
    /// Message that actually triggered the wake turn.
    pub trigger_message_id: MessageId,
    /// Reply Message identifier allocated for this turn.
    pub reply_message_id: MessageId,
    /// Ordered Message identifiers included in the request context.
    pub message_ids: Vec<MessageId>,
    /// Injected request timestamp.
    pub created_at: Timestamp,
}

/// A normalized model response entry in a Thread's model trace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelResponseEntry {
    /// Global event sequence.
    pub seq: u64,
    /// Bot owning the Thread.
    pub bot_id: BotId,
    /// Thread that issued the request.
    pub thread_id: ThreadId,
    /// Wake turn the response belongs to.
    pub turn_id: TurnId,
    /// Reply Message identifier associated with the response.
    pub reply_message_id: MessageId,
    /// Normalized model output content blocks.
    pub content: Vec<ContentBlock>,
    /// Normalized finish reason.
    pub finish_reason: FinishReason,
    /// Optional opaque usage data.
    pub usage: Option<Value>,
    /// Injected response timestamp.
    pub created_at: Timestamp,
}

/// One entry in the ordered model request/response trace of a Thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelTraceEntry {
    /// A `model.requested` event.
    Request(ModelRequestEntry),
    /// A `model.responded` event.
    Response(ModelResponseEntry),
}

impl ModelTraceEntry {
    /// Global event sequence of this trace entry.
    pub fn seq(&self) -> u64 {
        match self {
            Self::Request(entry) => entry.seq,
            Self::Response(entry) => entry.seq,
        }
    }
}

/// A committed Checkpoint for one completed Step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepCheckpoint {
    /// Global event sequence of the `step.checkpointed` event.
    pub seq: u64,
    /// Bot owning the Thread.
    pub bot_id: BotId,
    /// Thread the Step belongs to.
    pub thread_id: ThreadId,
    /// Wake turn the Step belongs to.
    pub turn_id: TurnId,
    /// Authoritative reply Message committed by the Step.
    pub reply_message_id: MessageId,
    /// Inbox messages acknowledged as consumed by the Step.
    pub consumed_message_ids: Vec<MessageId>,
    /// Injected checkpoint timestamp.
    pub created_at: Timestamp,
}

/// Input for atomically committing one completed Step.
///
/// Committing appends the consumed inbox messages to Thread history in the
/// supplied order when not already appended, then records `model.responded`,
/// appends the reply `message.appended`, records `inbox.consumed` for the
/// consumed batch, and records `step.checkpointed` in one transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepCommit {
    /// Thread the Step belongs to.
    pub thread_id: ThreadId,
    /// Wake turn identifier for the Step.
    pub turn_id: TurnId,
    /// Authoritative reply Message produced by this Step.
    pub reply: Message,
    /// Normalized finish reason of the model response.
    pub finish_reason: FinishReason,
    /// Optional opaque usage data for the model response.
    pub usage: Option<Value>,
    /// Ordered inbox Message identifiers consumed by this Step.
    pub consumed_message_ids: Vec<MessageId>,
    /// Injected commit timestamp shared by all events in the Step.
    pub created_at: Timestamp,
}

/// Events committed by [`Storage::commit_step`](crate::Storage::commit_step).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitStepOutcome {
    /// `message.appended` events for consumed inbox messages not already in history.
    pub appended_messages: Vec<EventEnvelope>,
    /// The `model.responded` event.
    pub model_responded: EventEnvelope,
    /// The `message.appended` event for the reply Message.
    pub reply_appended: EventEnvelope,
    /// The `inbox.consumed` event, when the consumed batch was non-empty.
    pub inbox_consumed: Option<EventEnvelope>,
    /// The `step.checkpointed` event.
    pub step_checkpointed: EventEnvelope,
}

/// Report returned by projection rebuild.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebuildReport {
    /// Number of event log rows replayed into the derived views.
    pub events_replayed: u64,
}

/// Effective SQLite connection settings reported for diagnostics and tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoragePragmas {
    /// Current `journal_mode` value.
    pub journal_mode: String,
    /// Current `synchronous` numeric value (`2` means `FULL`).
    pub synchronous: i64,
    /// Current `recursive_triggers` numeric value (`1` means enabled).
    pub recursive_triggers: i64,
}
