//! Scheduler commands, outcomes, and errors.
//!
//! Spec: docs/architecture/scheduler.md

use agos_domain::{ThreadId, ToolCallId};
use std::fmt;

/// Single command submitted to the pure scheduler state machine.
///
/// All inputs enter through commands; the caller also injects the current
/// clock value (`now_ms`) to `Scheduler::handle`, keeping tests deterministic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchedulerCommand {
    /// Register an active Thread (root when `parent` is `None`).
    RegisterThread {
        /// Thread identifier.
        thread_id: ThreadId,
        /// Parent owner for subthreads; `None` for roots.
        parent: Option<ThreadId>,
        /// Requested base priority; children are clamped to parent base.
        base_priority: u8,
        /// Whether the thread is internal/ephemeral for metrics only.
        internal: bool,
        /// Whether the thread is ephemeral for metrics only.
        ephemeral: bool,
    },
    /// Change a registered thread's base priority and recompute inheritance.
    SetBasePriority {
        /// Thread identifier.
        thread_id: ThreadId,
        /// New requested base priority.
        base_priority: u8,
    },
    /// Admit a wake for a thread; `wake=false` appends without queueing a turn.
    RequestWake {
        /// Thread identifier.
        thread_id: ThreadId,
        /// Whether this input creates a scheduling wake.
        wake: bool,
    },
    /// Promote a `Ready` thread to `QueuedForSlot` with its model identity.
    RequestSlot {
        /// Thread identifier.
        thread_id: ThreadId,
        /// Driver name for model pool matching.
        driver: String,
        /// Model name for model pool matching.
        model: String,
    },
    /// Report that the model worker/driver actually returned; releases slots.
    SlotReleased {
        /// Thread identifier.
        thread_id: ThreadId,
    },
    /// Enter the tool execution phase without holding a slot.
    BeginTools {
        /// Thread identifier.
        thread_id: ThreadId,
    },
    /// Leave the tool execution phase.
    EndTools {
        /// Thread identifier.
        thread_id: ThreadId,
    },
    /// Add a call reference to the unique `(parent, child)` wait edge.
    BeginWait {
        /// Parent thread that owns the child.
        parent: ThreadId,
        /// Direct child thread being awaited.
        child: ThreadId,
        /// Tool call identifier owning this wait reference.
        call_id: ToolCallId,
    },
    /// Remove one call reference from a wait edge.
    EndWait {
        /// Parent thread that owns the child.
        parent: ThreadId,
        /// Direct child thread being awaited.
        child: ThreadId,
        /// Tool call identifier owning this wait reference.
        call_id: ToolCallId,
    },
    /// Enter in-memory retry waiting until `next_attempt_at_ms`.
    ScheduleRetry {
        /// Thread identifier.
        thread_id: ThreadId,
        /// Injected clock value at which the retry becomes due.
        next_attempt_at_ms: u64,
        /// Last retryable error message kept in memory.
        error: String,
    },
    /// Promote all retries due at the injected clock value.
    RetryDue,
    /// Interrupt a thread: remove scheduling entries and clean wait edges.
    Interrupt {
        /// Thread identifier.
        thread_id: ThreadId,
    },
    /// Cancel/terminate/delete a thread: like interrupt and unregister it.
    Cancel {
        /// Thread identifier.
        thread_id: ThreadId,
    },
    /// Probe whether a new wake admission for a thread would fit under quota
    /// without inserting any queue entry.
    ProbeAdmission {
        /// Thread identifier to check.
        thread_id: ThreadId,
    },
    /// Release a Ready queue entry reserved by a preflight wake admission.
    ReleaseAdmission {
        /// Thread identifier whose reserved Ready entry is removed.
        thread_id: ThreadId,
    },
    /// Report external background job counts for metrics.
    UpdateJobCounts {
        /// Running background jobs count.
        running: usize,
        /// Backgrounded jobs waiting for observation count.
        backgrounded: usize,
    },
}

/// Result of applying one scheduler command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandOutcome {
    /// Command applied without a specialized result.
    Applied,
    /// Result of a wake admission request.
    Wake(WakeOutcome),
}

/// Outcome of `RequestWake`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeOutcome {
    /// A new `Ready` queue entry was admitted.
    Admitted,
    /// The thread already has a `Ready` or `QueuedForSlot` entry.
    AlreadyQueued,
    /// The thread is busy running model/tools/waiting; no entry was queued.
    Busy,
    /// `wake=false`: no scheduling item was created.
    NotQueued,
}

/// Errors returned by scheduler commands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchedulerError {
    /// Ready + QueuedForSlot quota is exhausted.
    QuotaExceeded,
    /// Thread was already registered.
    AlreadyRegistered,
    /// Thread identifier is not registered.
    UnknownThread,
    /// Parent identifier is not registered or is invalid.
    InvalidParent,
    /// Wait target is not a direct child owned by the waiting parent.
    NotOwner,
    /// The same call identifier is already waiting on this edge.
    DuplicateWaitCall,
    /// No wait edge/call reference matches the request.
    WaitNotFound,
    /// Thread has no `Ready` entry to promote to `QueuedForSlot`.
    NotReady,
}

impl fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::QuotaExceeded => "scheduling queue quota exceeded",
            Self::AlreadyRegistered => "thread already registered in scheduler",
            Self::UnknownThread => "thread is not registered in scheduler",
            Self::InvalidParent => "parent thread is not registered",
            Self::NotOwner => "wait target is not a child owned by the parent",
            Self::DuplicateWaitCall => "call identifier already waits on this edge",
            Self::WaitNotFound => "wait edge or call reference not found",
            Self::NotReady => "thread has no ready turn to request a slot for",
        })
    }
}

impl std::error::Error for SchedulerError {}

/// External job counts reported to the scheduler for metrics snapshots.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobCounts {
    /// Running background jobs count.
    pub running: usize,
    /// Backgrounded jobs waiting for observation count.
    pub backgrounded: usize,
}
