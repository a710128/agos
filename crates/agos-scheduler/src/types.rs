//! Public scheduler command inputs, outputs, and snapshots.
//!
//! Spec: docs/architecture/scheduler.md

use agos_domain::{BotId, ThreadId, TurnId};
use std::fmt;

/// Numeric priority in `0..=255`; `0` is highest and `255` is lowest.
pub type Priority = u8;
/// Lowest numeric priority (highest scheduling priority).
pub const MIN_PRIORITY: Priority = 0;
/// Highest numeric priority (lowest scheduling priority).
pub const MAX_PRIORITY: Priority = 255;
/// Default Bot priority.
pub const DEFAULT_BOT_PRIORITY: Priority = 128;
/// Number of possible numeric priorities.
pub const PRIORITY_COUNT: usize = 256;

/// Thread lifecycle status as tracked by the scheduler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadLifecycle {
    /// Runnable/executable lifecycle status.
    Active,
    /// Terminated tombstone status; not runnable.
    Terminated,
    /// Deleted tombstone status; not runnable.
    Deleted,
}

/// Scheduler-derived runtime phase of an Active Thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadPhase {
    /// No work is currently pending or executing.
    Blocked,
    /// Work exists and has not yet requested a model slot.
    Ready,
    /// Work has requested a model slot and is waiting for permits.
    QueuedForSlot,
    /// Holding a model slot and executing a model request.
    RunningModel,
    /// Executing a tool phase without a child-wait edge.
    RunningTools,
    /// Waiting for one or more direct child Threads.
    WaitingChild,
    /// Waiting for a deterministic retry deadline.
    RetryWait,
}

/// Scheduler-assigned model request identifier used as a lease token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(u64);

impl RequestId {
    pub(crate) const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Return the numeric identifier.
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// One model turn target for scheduling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnRequest {
    /// Turn identifier supplied by the kernel.
    pub turn_id: TurnId,
    /// Model driver name used for pool matching and dispatch.
    pub driver: String,
    /// Model name used for pool matching and dispatch.
    pub model: String,
}

/// Non-blocking dispatch directive returned after atomically obtaining permits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchRequest {
    /// Lease token to pass back to slot release/completion commands.
    pub request_id: RequestId,
    /// Thread whose turn was dispatched.
    pub thread_id: ThreadId,
    /// Dispatched turn identifier.
    pub turn_id: TurnId,
    /// Driver name used for pool matching.
    pub driver: String,
    /// Model name used for pool matching.
    pub model: String,
    /// Name of the matched model pool, if any.
    pub pool_name: Option<String>,
    /// Effective priority at dispatch time.
    pub effective_priority: Priority,
    /// Preserved scheduler wake sequence for FIFO ordering.
    pub wake_seq: u64,
    /// 1-based attempt number for this model request.
    pub attempt: u32,
}

/// Result of admitting a new turn onto the Ready queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueuedOutcome {
    /// Admitted Thread identifier.
    pub thread_id: ThreadId,
    /// Scheduler-assigned deterministic wake sequence.
    pub wake_seq: u64,
    /// Current effective priority of the Thread.
    pub effective_priority: Priority,
}

/// Model request completion outcome reported by the kernel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelCompletion {
    /// The model finished without tool calls; the turn ends.
    Finished,
    /// The model requested tools; the Thread enters a tool phase and will
    /// return to Ready with `continuation` after all tools/wait edges finish.
    ToolCalls {
        /// Target for the next model request after the tool phase.
        continuation: TurnRequest,
        /// Active tool call identifiers started by this model response.
        tool_calls: Vec<String>,
    },
}

/// One ended wait call reference returned by wait/lifecycle cleanup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndedWaitCall {
    /// Parent Thread that owned the wait call.
    pub parent: ThreadId,
    /// Child Thread that was waited on.
    pub child: ThreadId,
    /// Wait call identifier whose reference was removed.
    pub call_id: String,
}

/// Result of completing a model request successfully or fatally.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ModelCompletionOutcome {
    /// Whether this command released a model slot lease.
    pub released_slot: bool,
    /// Whether the completion was applied to the active running request.
    pub applied: bool,
    /// Wait calls ended because this Thread's turn reached a terminal state.
    pub ended_wait_calls: Vec<EndedWaitCall>,
    /// Whether the Thread immediately returned to Ready (empty tool phase).
    pub continuation_ready: bool,
}

/// Result of idempotently releasing a model slot lease.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SlotReleaseOutcome {
    /// Whether a live in-flight lease was released; `false` on duplicate release.
    pub released: bool,
    /// Wait calls ended if release terminated an active child turn.
    pub ended_wait_calls: Vec<EndedWaitCall>,
}

/// Last error recorded in retry-wait memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryErrorInfo {
    /// Machine-readable error code.
    pub agos_code: String,
    /// Human-readable summary retained only for the last failure.
    pub message: String,
}

/// Retryable model failure report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryFailureReport {
    /// Only the last error is retained.
    pub error: RetryErrorInfo,
    /// Optional driver `Retry-After` floor in milliseconds.
    pub retry_after_ms: Option<u64>,
    /// Whether this failure is timeout-class for `max_timeout_retries`.
    pub is_timeout: bool,
}

/// Result of reporting a retryable model failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryFailureOutcome {
    /// The request lease was unknown, cancelled, or stale; slot released if held.
    Ignored {
        /// Whether a slot lease was released.
        released_slot: bool,
    },
    /// The turn moved to RetryWait with deterministic `next_attempt_at_ms`.
    Scheduled {
        /// Whether a slot lease was released.
        released_slot: bool,
        /// Deterministic retry deadline in injected-clock milliseconds.
        next_attempt_at_ms: u64,
        /// Number of failed attempts so far.
        attempt_count: u32,
    },
    /// Retry budget exhausted; the turn ended without entering RetryWait.
    Exhausted {
        /// Whether a slot lease was released.
        released_slot: bool,
        /// Number of failed attempts so far.
        attempt_count: u32,
        /// Last error observed.
        last_error: RetryErrorInfo,
        /// Wait calls ended because this child turn failed terminally.
        ended_wait_calls: Vec<EndedWaitCall>,
    },
}

/// In-memory state of one RetryWait Turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryWaitInfo {
    /// Thread waiting for its retry deadline.
    pub thread_id: ThreadId,
    /// Retried turn identifier.
    pub turn_id: TurnId,
    /// Preserved wake sequence.
    pub wake_seq: u64,
    /// Current effective priority.
    pub effective_priority: Priority,
    /// Number of failed attempts so far.
    pub attempt_count: u32,
    /// Number of timeout-class failed attempts so far.
    pub timeout_attempt_count: u32,
    /// Deterministic deadline in injected-clock milliseconds.
    pub next_attempt_at_ms: u64,
    /// Only the last error is retained.
    pub last_error: RetryErrorInfo,
}

/// Result of advancing the injected clock and promoting due retries.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TickOutcome {
    /// Threads promoted from RetryWait to Ready in deterministic queue order.
    pub promoted: Vec<ThreadId>,
}

/// Result of registering a child wait call reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitRegistration {
    /// Waiting parent Thread.
    pub parent: ThreadId,
    /// Waited child Thread.
    pub child: ThreadId,
    /// Registered wait call identifier.
    pub call_id: String,
    /// Whether this registration created a new wait edge.
    pub edge_created: bool,
    /// Sorted active wait call ids on the shared edge.
    pub wait_call_ids: Vec<String>,
    /// Child effective priority after recomputation.
    pub child_effective_priority: Priority,
}

/// Result of removing a wait reference, backgrounding, or child completion.
///
/// These commands only mutate wait edges and priorities. The blocked wait tool
/// call remains active in the parent's tool phase; the caller must report its
/// terminal tool result through [`crate::Scheduler::finish_tool_call`] to learn
/// whether the Thread returns to Ready for its continuation model turn.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WaitChangeOutcome {
    /// Wait call identifiers whose references were removed.
    pub removed_call_ids: Vec<String>,
    /// Whether the underlying `(parent, child)` wait edge was deleted.
    pub edge_removed: bool,
    /// Remaining sorted wait call ids on the edge after this change.
    pub remaining_wait_call_ids: Vec<String>,
}

/// Result of backgrounding a foreground blockable tool call.
///
/// Backgrounding only removes the converted call's wait reference. Reporting
/// the converted tool call's running result through
/// [`crate::Scheduler::finish_tool_call`] advances the tool phase and reports
/// the continuation decision.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BackgroundOutcome {
    /// Wait call identifiers whose references were removed.
    pub removed_call_ids: Vec<String>,
    /// Whether the underlying `(parent, child)` wait edge was deleted.
    pub edge_removed: bool,
    /// Remaining sorted wait call ids on the edge after this change.
    pub remaining_wait_call_ids: Vec<String>,
}

/// Result of finishing one tool call.
///
/// Tool calls completed with `ok`, completed with a tool-level `error`, or
/// failed/cancelled are all terminal for scheduling purposes and use this same
/// command. When the last active tool call finishes and no child wait edge
/// remains, the Thread transitions to Ready for its stored continuation turn
/// and the next dispatch acquires a model slot.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ToolFinishOutcome {
    /// Whether the tool call was an active tool of the Thread.
    pub tool_removed: bool,
    /// Whether a wait call reference was also removed for this call id.
    pub wait_ref_removed: bool,
    /// Whether the Thread returned to Ready after finishing its last tool.
    pub continuation_ready: bool,
}

/// One effective-priority change caused by a priority/wait update.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriorityChange {
    /// Affected Thread identifier.
    pub thread_id: ThreadId,
    /// Previous effective priority.
    pub previous: Priority,
    /// New effective priority.
    pub current: Priority,
}

/// Result of updating a Thread base priority.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PriorityUpdateOutcome {
    /// Effective-priority changes in deterministic Thread id order.
    pub changes: Vec<PriorityChange>,
}

/// Lifecycle operation applied to a Thread subtree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleOperation {
    /// `thread.terminate` cascade (Active -> Terminated).
    Terminate,
    /// `thread.delete` cascade (Active/Terminated -> Deleted).
    Delete,
}

/// Result of forced termination/deletion cleanup.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LifecycleOutcome {
    /// Threads that received a new tombstone status, deterministic pre-order.
    pub affected_thread_ids: Vec<ThreadId>,
    /// Number of active turns cancelled by this operation.
    pub cancelled_turns: usize,
    /// Wait call references removed from internal and external edges.
    pub ended_wait_calls: Vec<EndedWaitCall>,
}

/// Result of interrupting a Thread subtree.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct InterruptOutcome {
    /// Active Threads in the affected subtree, deterministic pre-order.
    pub affected_thread_ids: Vec<ThreadId>,
    /// Number of active turns cancelled by this interruption.
    pub cancelled_turns: usize,
    /// Wait call references removed from internal and external edges.
    pub ended_wait_calls: Vec<EndedWaitCall>,
}

/// Current snapshot of an in-flight model request lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningRequestInfo {
    /// Lease token.
    pub request_id: RequestId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Dispatched turn identifier.
    pub turn_id: TurnId,
    /// Preserved wake sequence.
    pub wake_seq: u64,
    /// Driver name.
    pub driver: String,
    /// Model name.
    pub model: String,
    /// Matched pool name, if any.
    pub pool_name: Option<String>,
    /// Current effective priority (updated on priority changes without preemption).
    pub effective_priority: Priority,
    /// Whether cancellation/interrupt/termination marked this request stale.
    pub cancelled: bool,
}

/// Point-in-time Thread snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadSnapshot {
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Direct parent Thread identifier, if any.
    pub parent_thread_id: Option<ThreadId>,
    /// Base priority fixed for this Thread.
    pub base_priority: Priority,
    /// Current effective priority after recursive inheritance.
    pub effective_priority: Priority,
    /// Lifecycle status.
    pub lifecycle: ThreadLifecycle,
    /// Derived phase for Active Threads; `None` for tombstoned Threads.
    pub phase: Option<ThreadPhase>,
    /// Whether the Thread's last turn reached a terminal/idle state.
    pub turn_finished: bool,
    /// Children currently waited on by this Thread, sorted.
    pub waiting_on: Vec<ThreadId>,
    /// Waiter Thread, if any (at most the direct parent).
    pub waiter: Option<ThreadId>,
}
