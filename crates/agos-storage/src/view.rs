//! Derived projection record types and storage read models.
//!
//! Spec: docs/architecture/persistence.md

use agos_domain::{
    BotId, ContentBlock, DeliveryMode, ErrorInfo, FinishReason, InboxItem, InboxItemType,
    JobStatus, JobType, Message, MessageId, NotificationState, Thread, ThreadId, Timestamp,
    ToolCallId, ToolCallStatus, TurnId,
};
use serde_json::Value;

/// An entry in a Thread's pending inbox projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxEntry {
    /// Global event sequence at which the item was enqueued.
    pub enqueue_seq: u64,
    /// Bot owning the inbox's Thread.
    pub bot_id: BotId,
    /// The pending durable inbox item.
    pub item: InboxItem,
}

impl InboxEntry {
    /// Message identifier of the pending inbox item.
    pub fn id(&self) -> &MessageId {
        &self.item.id
    }

    /// Authoritative item type.
    pub const fn item_type(&self) -> InboxItemType {
        self.item.item_type
    }

    /// Delivery mode.
    pub const fn delivery(&self) -> DeliveryMode {
        self.item.delivery
    }

    /// Whether delivery wakes the Thread.
    pub const fn wake(&self) -> bool {
        self.item.wake
    }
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

/// Result of idempotency lookup for `(bot_id, idempotency_key)`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum IdempotencyCheck {
    /// No existing call with this idempotency key.
    Fresh,
    /// A terminal call with matching canonical parameters exists.
    Cached(ToolCallRecord),
    /// The key exists with different parameters or is still started.
    Conflict(String),
}

/// A persisted tool call ledger row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallRecord {
    /// Canonical call identifier.
    pub call_id: ToolCallId,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Turn that issued the call.
    pub turn_id: TurnId,
    /// Reply message that contained the tool call.
    pub reply_message_id: MessageId,
    /// Optional provider call id.
    pub provider_call_id: Option<String>,
    /// Tool name.
    pub tool_name: String,
    /// Canonical JSON text of the tool input.
    pub input_json: String,
    /// Bot-scoped idempotency key.
    pub idempotency_key: String,
    /// Ledger status.
    pub status: ToolCallStatus,
    /// JSON text of the result, when present.
    pub result_json: Option<String>,
    /// JSON text of the error, when present.
    pub error_json: Option<String>,
    /// Start timestamp.
    pub started_at: Timestamp,
    /// Terminal timestamp.
    pub finished_at: Option<Timestamp>,
}

impl ToolCallRecord {
    /// Parse the stored structured input JSON.
    pub fn input(&self) -> Result<Value, serde_json::Error> {
        serde_json::from_str(&self.input_json)
    }

    /// Parse the stored structured result JSON.
    pub fn result(&self) -> Result<Option<Value>, serde_json::Error> {
        self.result_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
    }

    /// Parse the stored structured error JSON.
    pub fn error(&self) -> Result<Option<ErrorInfo>, serde_json::Error> {
        self.error_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
    }
}

/// A persisted background Job ledger row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundJobRecord {
    /// Job identifier (equals call_id in M2).
    pub job_id: ToolCallId,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Origin tool call identifier.
    pub call_id: ToolCallId,
    /// Turn that issued the call.
    pub turn_id: TurnId,
    /// Reply message that contained the call.
    pub reply_message_id: MessageId,
    /// Global event sequence of `job.started`.
    pub job_started_seq: u64,
    /// Tool name.
    pub tool_name: String,
    /// Job type.
    pub job_type: JobType,
    /// Optional description.
    pub description: Option<String>,
    /// Tool input JSON text.
    pub input_json: String,
    /// Optional child thread for subagent Jobs.
    pub child_thread_id: Option<ThreadId>,
    /// Job lifecycle status.
    pub status: JobStatus,
    /// Whether the Job is in background observation mode.
    pub background: bool,
    /// Allocated notification identifier.
    pub notification_id: Option<MessageId>,
    /// Projected notification state.
    pub notification_state: NotificationState,
    /// JSON text of the structured result.
    pub result_json: Option<String>,
    /// JSON text of the extracted output string.
    pub output_json: Option<String>,
    /// JSON text of the terminal error.
    pub error_json: Option<String>,
    /// Execution timeout flag.
    pub timeout: Option<bool>,
    /// Start timestamp.
    pub started_at: Timestamp,
    /// Completion timestamp.
    pub completed_at: Option<Timestamp>,
}

impl BackgroundJobRecord {
    /// Parse the stored tool input JSON.
    pub fn input(&self) -> Result<Value, serde_json::Error> {
        serde_json::from_str(&self.input_json)
    }

    /// Parse the stored structured result JSON.
    pub fn result(&self) -> Result<Option<Value>, serde_json::Error> {
        self.result_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
    }

    /// Parse the stored output JSON string value.
    pub fn output(&self) -> Result<Option<String>, serde_json::Error> {
        self.output_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
    }

    /// Parse the stored error JSON.
    pub fn error(&self) -> Result<Option<ErrorInfo>, serde_json::Error> {
        self.error_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
    }
}

/// Filter for background Job ledger queries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackgroundJobQuery {
    /// Filter by owning Thread.
    pub thread_id: Option<ThreadId>,
    /// Filter by originating turn.
    pub turn_id: Option<TurnId>,
    /// Filter by originating reply message.
    pub reply_message_id: Option<MessageId>,
    /// Filter by origin call id.
    pub call_id: Option<ToolCallId>,
    /// Filter by `job_started_seq`.
    pub job_started_seq: Option<u64>,
    /// Filter by projected notification state.
    pub notification_state: Option<NotificationState>,
    /// Filter by Job status.
    pub status: Option<JobStatus>,
    /// Filter by background flag.
    pub background: Option<bool>,
}

/// One canonical history message with deterministic error-context injection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageProjection {
    /// Persisted canonical message (never modified).
    pub message: Message,
    /// Latest terminal error to append as a model-only annotation, if any.
    pub error_context: Option<ErrorInfo>,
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

/// Restored turn row facts for Thread recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryTurn {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Trigger message identifier.
    pub trigger_message_id: MessageId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Message ids recorded on model.requested.
    pub message_ids: Vec<MessageId>,
    /// Whether model.requested was persisted.
    pub requested: bool,
    /// Whether model.responded was persisted.
    pub responded: bool,
    /// Whether model.failed was persisted.
    pub failed: bool,
    /// Terminal error parsed from failed error_json.
    pub failed_error: Option<ErrorInfo>,
    /// Whether step.checkpointed was persisted.
    pub checkpointed: bool,
}

/// Restored checkpoint row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryCheckpoint {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Consumed inbox message ids.
    pub consumed_message_ids: Vec<MessageId>,
}

/// Restored terminal model error context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryTerminalError {
    /// Terminal error details.
    pub error: ErrorInfo,
    /// Next user message after the error, if any.
    pub target_message_id: Option<MessageId>,
}

/// Storage-owned read-only recovery snapshot for one Thread.
#[derive(Debug, Clone)]
pub struct ThreadRecoverySnapshot {
    /// Thread entity metadata.
    pub thread: Thread,
    /// Canonical messages in order.
    pub messages: Vec<Message>,
    /// Durable history events in storage order, without synthesized event sequences.
    pub events: Vec<agos_domain::EventEnvelope>,
    /// Pending inbox items in enqueue order.
    pub pending_inbox: Vec<InboxItem>,
    /// Tool call ledger records in start order.
    pub tool_calls: Vec<ToolCallRecord>,
    /// Background Job ledger records in start order.
    pub jobs: Vec<BackgroundJobRecord>,
    /// Turn rows.
    pub turns: Vec<RecoveryTurn>,
    /// Checkpoints.
    pub checkpoints: Vec<RecoveryCheckpoint>,
    /// Resume attempt counts per trigger message.
    pub resume_counts: std::collections::BTreeMap<MessageId, u32>,
    /// Latest terminal error context.
    pub terminal_error: Option<RecoveryTerminalError>,
    /// Whether persisted user interrupt suspends pending wake work.
    pub interrupted_suspended: bool,
    /// Pending inbox ids previously force-steered via inbox control.
    pub steer_changed_inbox_ids: Vec<MessageId>,
}
