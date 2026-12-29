//! Deterministic scheduler metrics snapshot types.
//!
//! Spec: docs/architecture/scheduler.md

use crate::types::Priority;

/// Deterministic in-memory scheduler metrics snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SchedulerMetrics {
    /// Queue lengths and per-priority breakdown.
    pub queues: QueueMetrics,
    /// Global and per-pool model slot usage.
    pub slots: SlotMetrics,
    /// Current Thread counts by mutually exclusive derived phase.
    pub threads: ThreadMetrics,
    /// Kernel-reported background job counts.
    pub jobs: JobMetrics,
    /// Slot wait durations in milliseconds.
    pub wait_ms: WaitMetrics,
    /// Turns cancelled by lifecycle forced termination.
    pub cancel_count: u64,
    /// Turns cancelled by `thread.interrupt`.
    pub interrupt_count: u64,
    /// Retryable failures moved into the retry-wait queue.
    pub retry_count: u64,
    /// `thread.send` admissions rejected by `max_queued_turns`.
    pub admission_rejected: u64,
}

/// Queue metrics snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct QueueMetrics {
    /// Turns in the Ready phase.
    pub ready: usize,
    /// Turns in the QueuedForSlot phase.
    pub queued_for_slot: usize,
    /// Turns in the RetryWait phase.
    pub retry_wait: usize,
    /// Active Threads in the WaitingChild phase.
    pub waiting_child: usize,
    /// Non-zero per-priority Ready/QueuedForSlot/RetryWait counts, priority ascending.
    pub by_priority: Vec<PriorityQueueMetrics>,
}

/// Per-priority queue counts.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PriorityQueueMetrics {
    /// Effective priority (0 highest, 255 lowest).
    pub priority: Priority,
    /// Ready turns at this effective priority.
    pub ready: usize,
    /// QueuedForSlot turns at this effective priority.
    pub queued_for_slot: usize,
    /// RetryWait turns at this effective priority.
    pub retry_wait: usize,
}

/// Slot metrics snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SlotMetrics {
    /// Global model slot usage.
    pub global: GlobalSlotMetrics,
    /// All configured model pools in declaration order.
    pub pools: Vec<PoolSlotMetrics>,
}

/// Usage and limit for the global model slot pool.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GlobalSlotMetrics {
    /// Currently held model requests (including cancelled requests not yet returned).
    pub used: usize,
    /// Configured limit; `0` means unlimited.
    pub limit: usize,
}

/// Usage and limit for one configured model pool.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PoolSlotMetrics {
    /// Unique non-empty pool name.
    pub name: String,
    /// Currently held model requests matched to this pool.
    pub used: usize,
    /// Configured limit; `0` means unlimited.
    pub limit: usize,
}

/// Thread phase metrics snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ThreadMetrics {
    /// Active Threads in RunningModel.
    pub running_model: usize,
    /// Active Threads in RunningTools.
    pub running_tools: usize,
    /// Active Threads in WaitingChild.
    pub waiting_child: usize,
    /// Active Threads in Blocked.
    pub blocked: usize,
}

/// Background job metrics snapshot reported by the kernel.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct JobMetrics {
    /// Currently running background jobs.
    pub running: usize,
    /// Jobs currently observed as backgrounded.
    pub backgrounded: usize,
}

/// Slot wait time metrics in milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WaitMetrics {
    /// Cumulative wait time for turns that obtained a slot.
    pub total: u64,
    /// Maximum wait time for a turn that obtained a slot.
    pub max: u64,
    /// Longest current wait among currently Ready/QueuedForSlot turns.
    pub current_max: u64,
}
