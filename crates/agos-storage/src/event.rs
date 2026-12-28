//! Event log envelope, kinds, and query types.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use agos_domain::{BotId, ThreadId, Timestamp};
use serde_json::Value;

/// M1 event kinds defined by the persistence specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventKind {
    /// Bot creation.
    BotCreated,
    /// Thread creation.
    ThreadCreated,
    /// A message entered a Thread's durable inbox.
    MessageEnqueued,
    /// A model request was issued.
    ModelRequested,
    /// A model response completed with normalized output.
    ModelResponded,
    /// A model call failed without a valid completion response.
    ModelFailed,
    /// A message was appended to the authoritative Thread history.
    MessageAppended,
    /// A batch of inbox messages was acknowledged as consumed.
    InboxConsumed,
    /// A completed Step checkpoint was committed.
    StepCheckpointed,
}

impl EventKind {
    /// Return the canonical event kind string stored in the log.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BotCreated => "bot.created",
            Self::ThreadCreated => "thread.created",
            Self::MessageEnqueued => "message.enqueued",
            Self::ModelRequested => "model.requested",
            Self::ModelResponded => "model.responded",
            Self::ModelFailed => "model.failed",
            Self::MessageAppended => "message.appended",
            Self::InboxConsumed => "inbox.consumed",
            Self::StepCheckpointed => "step.checkpointed",
        }
    }

    /// Parse a stored event kind string.
    pub fn parse(value: &str) -> Result<Self, StorageError> {
        match value {
            "bot.created" => Ok(Self::BotCreated),
            "thread.created" => Ok(Self::ThreadCreated),
            "message.enqueued" => Ok(Self::MessageEnqueued),
            "model.requested" => Ok(Self::ModelRequested),
            "model.responded" => Ok(Self::ModelResponded),
            "model.failed" => Ok(Self::ModelFailed),
            "message.appended" => Ok(Self::MessageAppended),
            "inbox.consumed" => Ok(Self::InboxConsumed),
            "step.checkpointed" => Ok(Self::StepCheckpointed),
            other => Err(StorageError::InvalidEvent(format!(
                "unknown event kind {other:?}"
            ))),
        }
    }
}

impl std::fmt::Display for EventKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A committed event envelope read from the global event log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventEnvelope {
    /// Global monotonically increasing sequence number.
    pub seq: u64,
    /// Event kind discriminator.
    pub kind: EventKind,
    /// Bot the event belongs to.
    pub bot_id: BotId,
    /// Thread the event belongs to, when applicable.
    pub thread_id: Option<ThreadId>,
    /// Event-specific JSON payload.
    pub payload: Value,
    /// Injected event timestamp.
    pub created_at: Timestamp,
}

/// A new event to append to the global log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEvent {
    /// Event kind discriminator.
    pub kind: EventKind,
    /// Bot the event belongs to.
    pub bot_id: BotId,
    /// Thread the event belongs to, when applicable.
    pub thread_id: Option<ThreadId>,
    /// Event-specific JSON payload.
    pub payload: Value,
    /// Injected event timestamp.
    pub created_at: Timestamp,
}

impl NewEvent {
    /// Construct a new event from its envelope fields and payload.
    pub fn new(
        kind: EventKind,
        bot_id: BotId,
        thread_id: Option<ThreadId>,
        payload: Value,
        created_at: Timestamp,
    ) -> Self {
        Self {
            kind,
            bot_id,
            thread_id,
            payload,
            created_at,
        }
    }
}

/// Filter and pagination options for reading the event log.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventQuery {
    /// Restrict to events for this Bot.
    pub bot_id: Option<BotId>,
    /// Restrict to events for this Thread.
    pub thread_id: Option<ThreadId>,
    /// Only return events with `seq` strictly greater than this value.
    pub after_seq: Option<u64>,
    /// Maximum number of events to return.
    pub limit: Option<usize>,
}
