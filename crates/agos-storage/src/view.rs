//! Derived projection record types and storage operation outcomes.
//!
//! Spec: docs/architecture/persistence.md

use crate::event::StoredEvent;
use agos_domain::{
    BotId, DeliveryMode, ErrorInfo, FinishReason, InboxItem, InboxItemType, JobStatus, JobType,
    Message, MessageId, NotificationState, Thread, ThreadId, Timestamp, ToolCallId, ToolCallStatus,
    TurnId,
};
use serde_json::Value;

/// Outcome of admitting an inbox item into a Thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxEnqueueOutcome {
    /// Canonical Message representation of the admitted (or existing) item.
    pub message: Message,
    /// The admitted inbox item or the existing item when deduplicated.
    pub item: InboxItem,
    /// True when an id/type or dedup-key reconciliation matched an existing item.
    pub deduplicated: bool,
    /// Appended `inbox.enqueued` event, or `None` when deduplicated.
    pub event: Option<StoredEvent>,
}

/// Reason a pending inbox item was cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboxCancelReason {
    /// Cancelled explicitly by the user.
    User,
    /// Invalidated because a wait tool consumed the terminal Job result.
    WaitConsumed,
}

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

/// Outcome of delivering one or more inbox items in a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxDeliveryOutcome {
    /// Visible canonical messages inserted by the delivery events.
    pub messages: Vec<Message>,
    /// Appended `inbox.delivered` events in delivery order.
    pub events: Vec<StoredEvent>,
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

/// Error details persisted with terminal failures.
pub type ModelFailedError = ErrorInfo;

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
    pub content: Vec<agos_domain::ContentBlock>,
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

/// Input for a tool call intent created together with a model response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallStartSpec {
    /// Canonical Agos tool call identifier.
    pub call_id: ToolCallId,
    /// Optional provider/model call identifier.
    pub provider_call_id: Option<String>,
    /// Tool name.
    pub tool_name: String,
    /// Tool input JSON.
    pub input: Value,
    /// Idempotency key within the Bot.
    pub idempotency_key: String,
    /// Attempt number; M2 must be 1.
    pub attempt: u32,
}

/// Request to atomically commit a model response, reply message, and tool intents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelResponseCommit {
    /// Thread that issued the request.
    pub thread_id: ThreadId,
    /// Open turn being answered.
    pub turn_id: TurnId,
    /// Authoritative assistant reply Message.
    pub reply: Message,
    /// Normalized finish reason.
    pub finish_reason: FinishReason,
    /// Optional opaque usage JSON.
    pub usage: Option<Value>,
    /// Tool call intents started in the same transaction.
    pub tool_calls: Vec<ToolCallStartSpec>,
    /// Inbox messages consumed by this turn if no tool calls are present.
    pub consumed_message_ids: Vec<MessageId>,
    /// Injected commit timestamp shared by all events.
    pub created_at: Timestamp,
}

/// Events committed by [`crate::Storage::commit_model_response`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelResponseOutcome {
    /// The `model.responded` event.
    pub model_responded: StoredEvent,
    /// The `message.appended` event for the reply Message.
    pub reply_appended: StoredEvent,
    /// `tool.call.started` events in tool intent order.
    pub tool_started: Vec<StoredEvent>,
    /// The `step.checkpointed` event when no tool calls were issued.
    pub checkpoint: Option<StoredEvent>,
}

/// Input for a synthesized Step checkpoint event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepCheckpointInput {
    /// Turn being checkpointed.
    pub turn_id: TurnId,
    /// Reply Message identifier for the turn.
    pub reply_message_id: MessageId,
    /// Inbox-delivered message identifiers consumed by the Step.
    pub consumed_message_ids: Vec<MessageId>,
}

/// Tool-level result status for a completed tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolCompletionStatus {
    /// Tool succeeded (possibly with a timeout flag in its result).
    Ok,
    /// Tool returned a model-visible tool error result.
    Error,
}

/// Request to commit a `tool.call.completed` terminal event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteToolCall {
    /// Call reaching a terminal result.
    pub call_id: ToolCallId,
    /// ok or tool-level error result semantics.
    pub status: ToolCompletionStatus,
    /// Structured result JSON.
    pub result: Option<Value>,
    /// Tool-level error details when status is error.
    pub error: Option<ErrorInfo>,
    /// Tool execution duration in milliseconds.
    pub duration_ms: u64,
    /// Tool result canonical Message appended in the same transaction.
    pub result_message: Message,
    /// Optional Step checkpoint written last.
    pub checkpoint: Option<StepCheckpointInput>,
    /// Injected commit timestamp.
    pub created_at: Timestamp,
}

/// Request to commit a `tool.call.failed` terminal event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailToolCall {
    /// Call reaching a failed terminal state.
    pub call_id: ToolCallId,
    /// Execution/cancellation error details.
    pub error: ErrorInfo,
    /// Error tool result canonical Message appended in the same transaction.
    pub result_message: Message,
    /// Optional Step checkpoint written last.
    pub checkpoint: Option<StepCheckpointInput>,
    /// Injected commit timestamp.
    pub created_at: Timestamp,
}

/// Events committed by a tool terminal operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallOutcome {
    /// The `tool.call.completed` or `tool.call.failed` event.
    pub terminal_event: StoredEvent,
    /// The `message.appended` tool result message event.
    pub result_message_event: StoredEvent,
    /// The optional `step.checkpointed` event.
    pub checkpoint: Option<StoredEvent>,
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

/// Input for appending a `tool.call.started` event outside a model response commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartToolCallRequest {
    /// Thread owning the tool call.
    pub thread_id: ThreadId,
    /// Turn that issued the call.
    pub turn_id: TurnId,
    /// Reply message that contained the call.
    pub reply_message_id: MessageId,
    /// Tool call intent fields.
    pub spec: ToolCallStartSpec,
    /// Injected timestamp.
    pub created_at: Timestamp,
}

/// Input for appending a `job.started` event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobStartRecord {
    /// Thread owning the Job.
    pub thread_id: ThreadId,
    /// Job identifier (equals call_id in M2).
    pub job_id: ToolCallId,
    /// Origin tool call identifier.
    pub call_id: ToolCallId,
    /// Turn that issued the tool call.
    pub turn_id: TurnId,
    /// Reply message that contained the call.
    pub reply_message_id: MessageId,
    /// Tool name.
    pub tool_name: String,
    /// Job type.
    pub job_type: JobType,
    /// Optional description.
    pub description: Option<String>,
    /// Tool input JSON.
    pub input: Value,
    /// Whether the Job starts in background mode.
    pub background: bool,
    /// Notification id when background=true.
    pub notification_id: Option<MessageId>,
    /// Child thread id for subagent Jobs.
    pub child_thread_id: Option<ThreadId>,
    /// Injected timestamp.
    pub created_at: Timestamp,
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

/// A wait tool completion committed together with a Job transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitToolCompletion {
    /// Wait tool call identifier.
    pub call_id: ToolCallId,
    /// ok or tool-level error status for the wait result.
    pub status: ToolCompletionStatus,
    /// Structured wait result JSON.
    pub result: Option<Value>,
    /// Wait error details when status is error.
    pub error: Option<ErrorInfo>,
    /// Duration in milliseconds.
    pub duration_ms: u64,
    /// Wait tool result canonical Message.
    pub result_message: Message,
}

/// Origin foreground tool completion committed together with Job completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginToolCompletion {
    /// Origin tool call identifier.
    pub call_id: ToolCallId,
    /// ok or tool-level error status for the origin tool call.
    pub status: ToolCompletionStatus,
    /// Structured tool result JSON.
    pub result: Option<Value>,
    /// Tool error details when status is error.
    pub error: Option<ErrorInfo>,
    /// Tool execution duration in milliseconds.
    pub duration_ms: u64,
    /// Origin tool result canonical Message.
    pub result_message: Message,
}

/// Request to atomically complete a Job and its foreground origin tool call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobCompletionWithOriginRequest {
    /// Job reaching a terminal state.
    pub job_id: ToolCallId,
    /// Terminal job status (not Running).
    pub status: JobStatus,
    /// Structured full result (required when status is Completed).
    pub result: Option<Value>,
    /// Extracted text output.
    pub output: Option<String>,
    /// Error details (required when status is Error).
    pub error: Option<ErrorInfo>,
    /// Execution timeout flag.
    pub timeout: Option<bool>,
    /// Foreground origin tool terminal completion committed in the same transaction.
    pub origin: OriginToolCompletion,
    /// Optional Step checkpoint written after the origin tool result.
    pub checkpoint: Option<StepCheckpointInput>,
    /// Whether a notification is suppressed by an active wait.
    pub notification_suppressed_by_wait: bool,
    /// Injected timestamp.
    pub created_at: Timestamp,
}

/// Request to atomically start a background Job and commit its running tool result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundJobStartWithCompletionRequest {
    /// Job start record (must be background=true with a notification id).
    pub job: JobStartRecord,
    /// Origin tool running completion committed in the same transaction.
    pub completion: CompleteToolCall,
}

/// Events committed by a background Job start with running tool completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundJobStartWithCompletionOutcome {
    /// The `job.started` event.
    pub job_started: StoredEvent,
    /// Origin tool terminal events and optional checkpoint.
    pub tool_outcome: ToolCallOutcome,
}

/// Request to complete a running Job atomically with optional wait results.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobCompletionRequest {
    /// Job reaching a terminal state.
    pub job_id: ToolCallId,
    /// Terminal status (not Running).
    pub status: JobStatus,
    /// Structured full result (required when status is Completed).
    pub result: Option<Value>,
    /// Extracted text output.
    pub output: Option<String>,
    /// Error details (required when status is Error).
    pub error: Option<ErrorInfo>,
    /// Execution timeout flag.
    pub timeout: Option<bool>,
    /// Whether a notification is suppressed by an active wait.
    pub notification_suppressed_by_wait: bool,
    /// Wait tool completions committed in the same transaction.
    pub wait_completions: Vec<WaitToolCompletion>,
    /// Step checkpoints appended after wait results.
    pub checkpoints: Vec<StepCheckpointInput>,
    /// Injected timestamp.
    pub created_at: Timestamp,
}

/// Events committed by a Job completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobCompletionOutcome {
    /// The `job.completed` event.
    pub job_completed: StoredEvent,
    /// Synthetic completion notification enqueued in the same transaction.
    pub notification_event: Option<StoredEvent>,
    /// Wait tool completion events.
    pub wait_tool_events: Vec<ToolCallOutcome>,
    /// Step checkpoint events.
    pub checkpoints: Vec<StoredEvent>,
}

/// Request to consume an already-terminal Job result from wait tools.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumeWaitResultRequest {
    /// Job owning Thread (must equal the Job's thread).
    pub thread_id: ThreadId,
    /// Terminal Job identifier.
    pub job_id: ToolCallId,
    /// Active wait calls that obtained the result in this transaction.
    pub wait_completions: Vec<WaitToolCompletion>,
    /// Step checkpoints appended after wait results.
    pub checkpoints: Vec<StepCheckpointInput>,
    /// Injected timestamp.
    pub created_at: Timestamp,
}

/// Outcome of consuming a terminal Job result for wait calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitConsumeOutcome {
    /// Terminal Job ledger row after the transaction.
    pub job: BackgroundJobRecord,
    /// `job.wait_consumed` event when this transaction won the notification CAS.
    pub wait_consumed_event: Option<StoredEvent>,
    /// `inbox.cancelled(reason="wait_consumed")` event when an admitted notification was cancelled.
    pub notification_cancelled_event: Option<StoredEvent>,
    /// Wait tool completion events.
    pub wait_tool_events: Vec<ToolCallOutcome>,
    /// Step checkpoint events.
    pub checkpoints: Vec<StoredEvent>,
}

/// Request to resolve a wait timeout against current Job state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveWaitTimeoutRequest {
    /// Job owning Thread.
    pub thread_id: ThreadId,
    /// Target Job identifier.
    pub job_id: ToolCallId,
    /// Timeout wait completion to write if the Job is still running.
    pub wait_completion: WaitToolCompletion,
    /// Optional Step checkpoint written with the timeout result.
    pub checkpoint: Option<StepCheckpointInput>,
    /// Injected timestamp.
    pub created_at: Timestamp,
}

/// Result of resolving a wait timeout atomically.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum WaitTimeoutOutcome {
    /// The Job already reached a terminal state; caller must consume its result instead.
    Terminal(BackgroundJobRecord),
    /// The Job is still running and the timeout result was committed.
    TimedOut {
        /// Updated running Job record.
        job: BackgroundJobRecord,
        /// Committed wait timeout events.
        completion: ToolCallOutcome,
        /// Optional Step checkpoint.
        checkpoint: Option<StoredEvent>,
    },
}

/// Reason a wait target is rejected by storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitTargetError {
    /// Unknown job, wrong owning Thread, foreground job, or denied child ownership.
    Unavailable,
}

/// Outcome of a thread.background conversion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundThreadOutcome {
    /// Job identifiers converted to background in deterministic order.
    pub backgrounded_job_ids: Vec<ToolCallId>,
    /// All events committed in the conversion transaction.
    pub events: Vec<StoredEvent>,
}

/// Outcome of a thread terminate/delete lifecycle operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LifecycleOutcome {
    /// Root and cascaded Thread identifiers newly tombstoned, in event order.
    pub affected_thread_ids: Vec<ThreadId>,
    /// All events appended in the single lifecycle transaction.
    pub events: Vec<StoredEvent>,
}

/// Outcome of a bot.delete lifecycle operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BotDeleteOutcome {
    /// `bot.deleted` tombstone event when the Bot was active.
    pub bot_deleted: Option<StoredEvent>,
    /// All newly deleted Thread identifiers in tombstone event order.
    pub affected_thread_ids: Vec<ThreadId>,
    /// All events appended in the single lifecycle transaction.
    pub events: Vec<StoredEvent>,
}

/// Outcome of a synchronous user interrupt transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InterruptOutcome {
    /// True when active work was cancelled; false for an idempotent no-op.
    pub interrupted: bool,
    /// Target and affected active descendants in deterministic order.
    pub affected_thread_ids: Vec<ThreadId>,
    /// Open turn identifiers closed by the interrupt.
    pub cancelled_open_turns: Vec<TurnId>,
    /// All events appended in the transaction.
    pub events: Vec<StoredEvent>,
}

/// Request to fork a Thread's determined history into a new Subthread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkThreadRequest {
    /// Source Thread identifier.
    pub source_thread_id: ThreadId,
    /// Optional fork Thread title.
    pub title: Option<String>,
    /// Optional child priority; must not be higher than the source priority.
    pub priority: Option<u8>,
    /// Injected timestamp for new fork events.
    pub created_at: Timestamp,
}

/// Outcome of a fork operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkThreadOutcome {
    /// Newly created fork Thread projection.
    pub thread: agos_domain::Thread,
    /// Last copied source event sequence (0 when no history was copied).
    pub boundary_source_seq: u64,
    /// Number of copied source events.
    pub copied_event_count: u32,
    /// Synthetic fork hint message identifier.
    pub fork_hint_message_id: MessageId,
    /// All events appended in the fork transaction, in order.
    pub events: Vec<StoredEvent>,
}

/// Request for startup restart recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartRecoveryRequest {
    /// Maximum automatic resume attempts per trigger cycle.
    pub max_restart_resume_attempts: u32,
    /// Injected timestamp shared by recovery events.
    pub created_at: Timestamp,
}

/// A successful automatic resume attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeReport {
    /// Top-level Thread resumed.
    pub thread_id: ThreadId,
    /// Trigger message of the resumed cycle.
    pub trigger_message_id: MessageId,
    /// Attempt number (1-based).
    pub attempt: u32,
    /// Restart continuation synthetic notice message id.
    pub notice_message_id: MessageId,
    /// Events appended for this resume.
    pub events: Vec<StoredEvent>,
}

/// A cycle that exhausted automatic resume attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeExhaustedReport {
    /// Top-level Thread that exhausted resume budget.
    pub thread_id: ThreadId,
    /// Trigger message of the exhausted cycle.
    pub trigger_message_id: MessageId,
    /// Turn identifier recorded as resume_exhausted.
    pub turn_id: TurnId,
    /// Reply message identifier recorded as resume_exhausted.
    pub reply_message_id: MessageId,
    /// The `model.failed(resume_exhausted)` event.
    pub event: StoredEvent,
}

/// Summary of startup restart recovery cleanup and resume actions.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RestartRecoveryReport {
    /// All events appended by recovery in commit order.
    pub events: Vec<StoredEvent>,
    /// Successful automatic resume attempts.
    pub resumed: Vec<ResumeReport>,
    /// Cycles whose resume budget was exhausted.
    pub exhausted: Vec<ResumeExhaustedReport>,
    /// Top-level active Threads with runnable work after recovery.
    pub runnable_thread_ids: Vec<ThreadId>,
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
    /// Global storage seq of model.requested.
    pub requested_seq: Option<u64>,
    /// Global storage seq of model.responded.
    pub responded_seq: Option<u64>,
    /// Global storage seq of model.failed.
    pub failed_seq: Option<u64>,
    /// Terminal error parsed from failed error_json.
    pub failed_error: Option<ErrorInfo>,
    /// Global storage seq of step.checkpointed.
    pub checkpointed_seq: Option<u64>,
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
    /// Durable history events in order, re-indexed with fresh process-local
    /// `thread_seq` values (storage does not persist `thread_seq`).
    pub events: Vec<agos_domain::EventEnvelope>,
    /// Internal storage first_seq per restored message.
    pub message_first_seqs: std::collections::BTreeMap<MessageId, u64>,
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
    /// Max resume storage seq per trigger message.
    pub resume_max_seqs: std::collections::BTreeMap<MessageId, u64>,
    /// Latest execution.interrupted seq.
    pub latest_interrupt_seq: Option<u64>,
    /// Latest terminal error context.
    pub terminal_error: Option<RecoveryTerminalError>,
    /// Whether persisted user interrupt suspends pending wake work.
    pub interrupted_suspended: bool,
    /// Pending inbox ids previously force-steered via inbox control.
    pub steer_changed_inbox_ids: Vec<MessageId>,
}
