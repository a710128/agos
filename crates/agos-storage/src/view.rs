//! Read models, recovery DTOs, and configuration types for storage.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use agos_domain::{
    BotId, EventEnvelope, ForkRestore, HistorySegmentDto, InboxItem, JobStatus, JobType, Message,
    MessageId, SegmentId, TerminalErrorRef, ThreadId, ThreadOrigin, Timestamp, ToolCallId, TurnId,
};
use std::collections::BTreeMap;

/// Default bounded writer queue capacity (batches).
pub const DEFAULT_QUEUE_CAPACITY: usize = 4096;

/// Storage open options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageOptions {
    /// Maximum number of queued batches before new batches are dropped whole.
    pub queue_capacity: usize,
    /// When true no background writer thread is started; tests drive the writer
    /// synchronously with [`crate::Storage::writer_step`] or [`crate::Storage::flush`].
    pub manual_writer: bool,
}

impl Default for StorageOptions {
    fn default() -> Self {
        Self {
            queue_capacity: DEFAULT_QUEUE_CAPACITY,
            manual_writer: false,
        }
    }
}

/// Lifecycle status of a persisted Bot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BotStatus {
    /// Bot is active.
    Active,
    /// Bot was deleted by `bot.deleted`.
    Deleted,
}

/// Lifecycle status of a persisted Thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ThreadStatus {
    /// Thread is active.
    Active,
    /// Thread was terminated by `thread.terminated`.
    Terminated,
    /// Thread was deleted by `thread.deleted`.
    Deleted,
}

/// Persisted Bot projection row.
#[derive(Debug, Clone, PartialEq)]
pub struct BotRecord {
    /// Bot identifier.
    pub bot_id: BotId,
    /// Optional Bot name.
    pub name: Option<String>,
    /// Bot priority (0 highest).
    pub priority: u8,
    /// Bot lifecycle status.
    pub status: BotStatus,
    /// Creation timestamp.
    pub created_at: Timestamp,
    /// Internal write order of `bot.created`.
    pub created_seq: u64,
    /// Ordered active plugin registrations for this Bot.
    pub plugins: Vec<agos_domain::BotPluginRegistration>,
}

/// Persisted Thread projection row.
#[derive(Debug, Clone, PartialEq)]
pub struct ThreadRecord {
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Optional title.
    pub title: Option<String>,
    /// Ownership parent Thread, if any.
    pub parent_thread_id: Option<ThreadId>,
    /// Thread base priority.
    pub priority: u8,
    /// Immutable thread origin (`user` chat vs `automated` code fork/task).
    pub origin: ThreadOrigin,
    /// Thread lifecycle status.
    pub status: ThreadStatus,
    /// Current own head segment identifier.
    pub head_segment_id: Option<SegmentId>,
    /// Creation timestamp.
    pub created_at: Timestamp,
    /// Internal write order of `thread.created`.
    pub created_seq: u64,
    /// Optional tombstone reason.
    pub tombstone_reason: Option<String>,
    /// Plugin that created this thread as an owned task, if any.
    pub created_by_plugin: Option<agos_domain::PluginId>,
    /// Core-owned structured thread state.
    pub core_state: agos_domain::CoreThreadState,
    /// Core-owned hook execution ledger projection.
    pub core_ledger: Vec<agos_domain::CoreHookExecution>,
}

/// Stored fork record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkRecord {
    /// Forked Thread identifier.
    pub thread_id: ThreadId,
    /// Source Thread identifier captured by the fork.
    pub source_thread_id: ThreadId,
    /// Source head segment captured at the fork point, if any.
    pub prefix_head_segment_id: Option<SegmentId>,
    /// Init segment produced by the fork.
    pub init_segment_id: SegmentId,
    /// Internal write order of the init batch.
    pub created_seq: u64,
}

impl ForkRecord {
    /// Convert to the domain restore DTO.
    pub fn to_restore(&self) -> ForkRestore {
        ForkRestore {
            source_thread_id: self.source_thread_id.clone(),
            prefix_head_segment_id: self.prefix_head_segment_id.clone(),
            init_segment_id: self.init_segment_id.clone(),
        }
    }
}

/// Shared segment graph loaded once at startup.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HistoryGraph {
    /// Shared immutable segments in parent-first topological order.
    pub segments: Vec<HistorySegmentDto>,
}

/// Number of rows currently persisted in each storage table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageCounts {
    /// `event_log` rows.
    pub event_log: u64,
    /// `history_segments` rows.
    pub history_segments: u64,
    /// `forks` rows.
    pub forks: u64,
    /// `threads` rows.
    pub threads: u64,
    /// `bots` rows.
    pub bots: u64,
    /// `messages` rows.
    pub messages: u64,
    /// `thread_history` rows.
    pub thread_history: u64,
    /// `inbox_items` rows.
    pub inbox_items: u64,
    /// `turns` rows.
    pub turns: u64,
    /// `tool_calls` rows.
    pub tool_calls: u64,
    /// `background_jobs` rows.
    pub background_jobs: u64,
    /// `job_wait_consumed` rows.
    pub job_wait_consumed: u64,
    /// `model_requests` rows.
    pub model_requests: u64,
    /// `model_responses` rows.
    pub model_responses: u64,
    /// `checkpoints` rows.
    pub checkpoints: u64,
    /// `turn_resumes` rows.
    pub turn_resumes: u64,
    /// `execution_interruptions` rows.
    pub execution_interruptions: u64,
    /// `wake_signals` rows.
    pub wake_signals: u64,
}

/// Result of a synchronous enqueue attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnqueueOutcome {
    /// Batch was accepted into the bounded FIFO queue.
    Accepted,
    /// Batch was dropped because its thread/bot already entered degraded mode.
    DroppedDegraded,
    /// Batch was dropped whole because the bounded queue was full; owner degraded.
    DroppedQueueFull,
}

/// Outcome of a manual writer step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOutcome {
    /// The batch committed atomically.
    Persisted,
    /// The batch failed validation or write; it rolled back and owner degraded.
    Failed(StorageError),
    /// The batch was dropped whole because its owner was already degraded.
    DroppedDegraded,
    /// No batch was queued.
    Empty,
}

/// Result of a manual writer step tagged with the processed queue sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepOutcome {
    /// Internal queue item sequence processed, or `None` when queue was empty.
    pub item_id: Option<u64>,
    /// Outcome for the processed item.
    pub outcome: WriteOutcome,
}

/// Status of a persisted tool call row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ToolCallStatus {
    /// Tool call started and has no terminal event.
    Started,
    /// Tool call completed.
    Completed,
    /// Tool call failed or was cancelled.
    Failed,
}

/// Persisted tool call ledger row.
///
/// Orphan terminal rows created by fork init closure (`history_only=true`)
/// may lack started metadata such as turn, reply, tool name, and start time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallRecord {
    /// Canonical call identifier.
    pub call_id: ToolCallId,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Turn identifier, when a started row exists.
    pub turn_id: Option<TurnId>,
    /// Reply message identifier, when a started row exists.
    pub reply_message_id: Option<MessageId>,
    /// Optional provider call identifier.
    pub provider_call_id: Option<String>,
    /// Tool name, when known.
    pub tool_name: Option<String>,
    /// Stored input JSON text, when started.
    pub input_json: Option<String>,
    /// Bot-scoped idempotency key, when started.
    pub idempotency_key: Option<String>,
    /// Ledger status.
    pub status: ToolCallStatus,
    /// Stored result JSON text, when present.
    pub result_json: Option<String>,
    /// Stored error JSON text, when present.
    pub error_json: Option<String>,
    /// Start timestamp, when started.
    pub started_at: Option<Timestamp>,
    /// Terminal timestamp, when terminal.
    pub finished_at: Option<Timestamp>,
    /// Whether this row is a fork init historical presentation row.
    pub history_only: bool,
}

/// Read-only filter for tool call ledger queries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolCallQuery {
    /// Filter by owning Thread.
    pub thread_id: Option<ThreadId>,
    /// Filter by owning Bot.
    pub bot_id: Option<BotId>,
    /// Filter by turn identifier.
    pub turn_id: Option<TurnId>,
    /// Filter by canonical call identifier.
    pub call_id: Option<ToolCallId>,
    /// Filter by ledger status.
    pub status: Option<ToolCallStatus>,
    /// Filter by history-only marker.
    pub history_only: Option<bool>,
}

/// Projected notification state of a background Job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NotificationState {
    /// No notification identifier allocated.
    None,
    /// Notification item allocated but not yet enqueued.
    Pending,
    /// Notification inbox item is pending delivery.
    Admitted,
    /// Notification inbox item was delivered as a message.
    Delivered,
    /// Notification inbox item was cancelled.
    Cancelled,
    /// Terminal Job result was consumed by a waiting call.
    ConsumedByWait,
}

/// Persisted background Job projection row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundJobRecord {
    /// Job identifier (equals originating call id in v0).
    pub job_id: ToolCallId,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Originating tool call identifier.
    pub call_id: ToolCallId,
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Internal sequence of `job.started`.
    pub job_started_seq: u64,
    /// Tool name.
    pub tool_name: String,
    /// Job type.
    pub job_type: JobType,
    /// Stored input JSON text.
    pub input_json: String,
    /// Optional subagent child Thread identifier.
    pub child_thread_id: Option<ThreadId>,
    /// Lifecycle status.
    pub status: JobStatus,
    /// Whether the Job is in background observation mode.
    pub background: bool,
    /// Optional notification inbox item identifier.
    pub notification_id: Option<MessageId>,
    /// Projected notification state.
    pub notification_state: NotificationState,
    /// Stored result JSON text.
    pub result_json: Option<String>,
    /// Stored output text.
    pub output: Option<String>,
    /// Stored error JSON text.
    pub error_json: Option<String>,
    /// Optional timeout flag.
    pub timeout: Option<bool>,
    /// Start timestamp.
    pub started_at: Timestamp,
    /// Completion timestamp.
    pub completed_at: Option<Timestamp>,
}

/// Read-only filter for background Job queries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackgroundJobQuery {
    /// Filter by owning Thread.
    pub thread_id: Option<ThreadId>,
    /// Filter by owning Bot.
    pub bot_id: Option<BotId>,
    /// Filter by job identifier.
    pub job_id: Option<ToolCallId>,
    /// Filter by originating call identifier.
    pub call_id: Option<ToolCallId>,
    /// Filter by turn identifier.
    pub turn_id: Option<TurnId>,
    /// Filter by Job status.
    pub status: Option<JobStatus>,
    /// Filter by background flag.
    pub background: Option<bool>,
    /// Filter by notification state.
    pub notification_state: Option<NotificationState>,
}

/// Persisted `job.wait_consumed` fact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobWaitConsumedRecord {
    /// Job identifier.
    pub job_id: ToolCallId,
    /// Internal event sequence.
    pub seq: u64,
    /// Sorted active wait call identifiers from the event.
    pub wait_call_ids: Vec<ToolCallId>,
    /// Optional notification inbox identifier.
    pub notification_id: Option<MessageId>,
}

/// Restored turn row facts for Thread recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryTurn {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Triggering message identifier.
    pub trigger_message_id: MessageId,
    /// Allocated reply message identifier.
    pub reply_message_id: MessageId,
    /// Context message identifiers from `model.requested`.
    pub message_ids: Vec<MessageId>,
    /// Whether `model.requested` was persisted.
    pub requested: bool,
    /// Whether `model.responded` was persisted.
    pub responded: bool,
    /// Whether `model.failed` was persisted.
    pub failed: bool,
    /// Terminal error parsed from the failed row.
    pub failed_error: Option<TerminalErrorRef>,
    /// Whether `step.checkpointed` was persisted.
    pub checkpointed: bool,
    /// Whether this row represents fork init closure or orphan terminal history.
    pub history_only: bool,
}

/// Restored checkpoint row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryCheckpoint {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Consumed inbox message identifiers.
    pub consumed_message_ids: Vec<MessageId>,
    /// Whether this checkpoint is history-only fork init closure.
    pub history_only: bool,
}

/// Restored terminal error context summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryTerminalError {
    /// Terminal error details.
    pub error: TerminalErrorRef,
    /// Next user message after the error in logical order, if any.
    pub target_message_id: Option<MessageId>,
}

/// Canonical message projection row (viewer thread id applied).
#[derive(Debug, Clone, PartialEq)]
pub struct MessageProjection {
    /// Persisted canonical message (viewer thread id applied for logical reads).
    pub message: Message,
}

/// Storage-owned read-only recovery snapshot for one Thread's own state.
///
/// Prefix rows owned by source Threads are never copied into this snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct ThreadRecoverySnapshot {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Optional title.
    pub title: Option<String>,
    /// Ownership parent Thread.
    pub parent_thread_id: Option<ThreadId>,
    /// Thread base priority.
    pub priority: u8,
    /// Thread lifecycle status.
    pub status: ThreadStatus,
    /// Current own head segment identifier.
    pub head_segment_id: Option<SegmentId>,
    /// Fork metadata when this Thread was created by a fork.
    pub fork: Option<ForkRestore>,
    /// Own durable events in own segment chain order (excludes shared prefix).
    pub events: Vec<EventEnvelope>,
    /// Own tail messages in own order (excludes shared prefix).
    pub messages: Vec<Message>,
    /// Own pending inbox items in enqueue order.
    pub pending_inbox: Vec<InboxItem>,
    /// Own non-history tool call ledger rows in start order.
    pub tool_calls: Vec<ToolCallRecord>,
    /// Own background Job rows in start order.
    pub jobs: Vec<BackgroundJobRecord>,
    /// Own `job.wait_consumed` facts.
    pub job_wait_consumed: Vec<JobWaitConsumedRecord>,
    /// Own turn rows including history-only rows (flag distinguishes active).
    pub turns: Vec<RecoveryTurn>,
    /// Own checkpoint rows including history-only rows.
    pub checkpoints: Vec<RecoveryCheckpoint>,
    /// Resume attempt counts per trigger message in own scope.
    pub resume_counts: BTreeMap<MessageId, u32>,
    /// Latest terminal error derived from own state only.
    pub terminal_error: Option<RecoveryTerminalError>,
    /// Latest terminal error computed over the full logical chain (prefix included),
    /// returned as a summary only; no prefix rows are copied.
    pub logical_terminal_error: Option<RecoveryTerminalError>,
    /// Whether the latest own control event is a user interrupt suspension.
    pub interrupted_suspended: bool,
    /// Pending own inbox identifiers force-steered by `inbox.delivery.changed`.
    pub steer_changed_inbox_ids: Vec<MessageId>,
    /// Plugin that created this thread as an owned task, if any.
    pub created_by_plugin: Option<agos_domain::PluginId>,
    /// Core-owned structured thread state.
    pub core_state: agos_domain::CoreThreadState,
    /// Core-owned hook execution ledger records.
    pub core_ledger: Vec<agos_domain::CoreHookExecution>,
}

/// Result of a projection rebuild.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RebuildReport {
    /// Number of durable event log rows replayed.
    pub events_replayed: u64,
    /// Number of history segments rebuilt.
    pub segments_rebuilt: u64,
}
