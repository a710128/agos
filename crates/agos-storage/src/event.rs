//! Event log envelope, kinds, copied-from metadata, and query types.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use agos_domain::{BotId, ThreadId, Timestamp};
use serde_json::Value;

/// All M2 event kinds defined by the persistence specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventKind {
    /// Bot creation.
    BotCreated,
    /// Thread creation.
    ThreadCreated,
    /// Thread fork audit record.
    ThreadForked,
    /// A durable inbox item entered the pending inbox.
    InboxEnqueued,
    /// A pending inbox item was delivered as a visible canonical message.
    InboxDelivered,
    /// A pending inbox item was cancelled.
    InboxCancelled,
    /// A pending inbox item's delivery mode changed.
    InboxDeliveryChanged,
    /// A model request was issued for a turn.
    ModelRequested,
    /// A model response completed with normalized output.
    ModelResponded,
    /// A terminal non-retryable model failure.
    ModelFailed,
    /// A message was appended to authoritative Thread history.
    MessageAppended,
    /// A completed Step checkpoint was committed.
    StepCheckpointed,
    /// A synchronous user-interrupt settlement marker.
    ExecutionInterrupted,
    /// An automatic restart-resume attempt was recorded.
    TurnResumed,
    /// A tool call execution intent was persisted.
    ToolCallStarted,
    /// A tool call reached a terminal result or tool-level error.
    ToolCallCompleted,
    /// A tool call failed at the execution/cancellation layer.
    ToolCallFailed,
    /// A backgroundable tool Job started.
    JobStarted,
    /// A foreground Job was converted to background observation.
    JobBackgrounded,
    /// A Job reached a terminal state.
    JobCompleted,
    /// A wait consumed a terminal Job result and suppressed its notification.
    JobWaitConsumed,
    /// Bot deletion tombstone.
    BotDeleted,
    /// Thread termination tombstone.
    ThreadTerminated,
    /// Thread deletion tombstone.
    ThreadDeleted,
}

impl EventKind {
    /// Return the canonical event kind string stored in the log.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BotCreated => "bot.created",
            Self::ThreadCreated => "thread.created",
            Self::ThreadForked => "thread.forked",
            Self::InboxEnqueued => "inbox.enqueued",
            Self::InboxDelivered => "inbox.delivered",
            Self::InboxCancelled => "inbox.cancelled",
            Self::InboxDeliveryChanged => "inbox.delivery.changed",
            Self::ModelRequested => "model.requested",
            Self::ModelResponded => "model.responded",
            Self::ModelFailed => "model.failed",
            Self::MessageAppended => "message.appended",
            Self::StepCheckpointed => "step.checkpointed",
            Self::ExecutionInterrupted => "execution.interrupted",
            Self::TurnResumed => "turn.resumed",
            Self::ToolCallStarted => "tool.call.started",
            Self::ToolCallCompleted => "tool.call.completed",
            Self::ToolCallFailed => "tool.call.failed",
            Self::JobStarted => "job.started",
            Self::JobBackgrounded => "job.backgrounded",
            Self::JobCompleted => "job.completed",
            Self::JobWaitConsumed => "job.wait_consumed",
            Self::BotDeleted => "bot.deleted",
            Self::ThreadTerminated => "thread.terminated",
            Self::ThreadDeleted => "thread.deleted",
        }
    }

    /// Parse a stored event kind string.
    pub fn parse(value: &str) -> Result<Self, StorageError> {
        match value {
            "bot.created" => Ok(Self::BotCreated),
            "thread.created" => Ok(Self::ThreadCreated),
            "thread.forked" => Ok(Self::ThreadForked),
            "inbox.enqueued" => Ok(Self::InboxEnqueued),
            "inbox.delivered" => Ok(Self::InboxDelivered),
            "inbox.cancelled" => Ok(Self::InboxCancelled),
            "inbox.delivery.changed" => Ok(Self::InboxDeliveryChanged),
            "model.requested" => Ok(Self::ModelRequested),
            "model.responded" => Ok(Self::ModelResponded),
            "model.failed" => Ok(Self::ModelFailed),
            "message.appended" => Ok(Self::MessageAppended),
            "step.checkpointed" => Ok(Self::StepCheckpointed),
            "execution.interrupted" => Ok(Self::ExecutionInterrupted),
            "turn.resumed" => Ok(Self::TurnResumed),
            "tool.call.started" => Ok(Self::ToolCallStarted),
            "tool.call.completed" => Ok(Self::ToolCallCompleted),
            "tool.call.failed" => Ok(Self::ToolCallFailed),
            "job.started" => Ok(Self::JobStarted),
            "job.backgrounded" => Ok(Self::JobBackgrounded),
            "job.completed" => Ok(Self::JobCompleted),
            "job.wait_consumed" => Ok(Self::JobWaitConsumed),
            "bot.deleted" => Ok(Self::BotDeleted),
            "thread.terminated" => Ok(Self::ThreadTerminated),
            "thread.deleted" => Ok(Self::ThreadDeleted),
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

/// Source marker attached to events copied by a fork.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopiedFrom {
    /// Source Thread whose history event was copied.
    pub source_thread_id: ThreadId,
    /// Global source event sequence number.
    pub source_seq: u64,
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
    /// Fork source marker for copied historical events.
    pub copied_from: Option<CopiedFrom>,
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
    /// Fork source marker for copied historical events.
    pub copied_from: Option<CopiedFrom>,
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
            copied_from: None,
        }
    }

    /// Attach a fork source marker.
    pub fn with_copied_from(mut self, copied_from: CopiedFrom) -> Self {
        self.copied_from = Some(copied_from);
        self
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
