//! Scheduler metrics snapshot structures.
//!
//! Spec: docs/architecture/scheduler.md

/// Full in-memory scheduler metrics snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerMetrics {
    /// Queue and priority distribution metrics.
    pub queues: QueueMetrics,
    /// Global and model pool slot usage metrics.
    pub slots: SlotMetrics,
    /// Mutually exclusive thread phase counts.
    pub threads: ThreadMetrics,
    /// External job counts reported to the scheduler.
    pub jobs: JobMetrics,
    /// Injected-clock wait duration metrics.
    pub wait_ms: WaitMetrics,
    /// Number of cancel operations observed.
    pub cancel_count: u64,
    /// Number of interrupt operations observed.
    pub interrupt_count: u64,
    /// Number of retry waits scheduled.
    pub retry_count: u64,
    /// Number of rejected wake admissions.
    pub admission_rejected: u64,
}

/// Queue metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueMetrics {
    /// Threads in the `Ready` phase.
    pub ready: usize,
    /// Threads in the `QueuedForSlot` phase.
    pub queued_for_slot: usize,
    /// Threads in `RetryWait`.
    pub retry_wait: usize,
    /// Active `(parent, child)` wait edges.
    pub waiting_child: usize,
    /// Non-zero queued item counts by effective priority, ascending priority.
    pub by_priority: Vec<PriorityCount>,
}

/// Non-zero count of queued items at one effective priority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriorityCount {
    /// Effective priority value (0 highest).
    pub priority: u8,
    /// Number of `Ready` + `QueuedForSlot` items at this priority.
    pub count: usize,
}

/// Slot usage metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotMetrics {
    /// Global slot usage and limit.
    pub global: SlotUsage,
    /// Model pool usage in declared configuration order.
    pub pools: Vec<PoolSlotUsage>,
}

/// Global slot usage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotUsage {
    /// Currently used slots.
    pub used: usize,
    /// Configured limit; `0` means unlimited.
    pub limit: usize,
}

/// One model pool's slot usage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolSlotUsage {
    /// Driver pattern of the pool rule.
    pub driver: String,
    /// Model pattern of the pool rule.
    pub model: String,
    /// Currently used slots in this pool.
    pub used: usize,
    /// Configured limit; `0` means unlimited.
    pub limit: usize,
}

/// Mutually exclusive thread phase counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThreadMetrics {
    /// Threads in `RunningModel`.
    pub running_model: usize,
    /// Threads in `RunningTools`.
    pub running_tools: usize,
    /// Threads in `WaitingChild`.
    pub waiting_child: usize,
    /// Registered threads in all remaining phases.
    pub blocked: usize,
    /// Registered internal threads count.
    pub internal: usize,
    /// Registered ephemeral threads count.
    pub ephemeral: usize,
}

/// External job count metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobMetrics {
    /// Running jobs count.
    pub running: usize,
    /// Backgrounded jobs waiting for observation count.
    pub backgrounded: usize,
}

/// Injected-clock wait duration metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WaitMetrics {
    /// Cumulative slot wait duration for granted requests.
    pub total: u64,
    /// Maximum completed slot wait duration.
    pub max: u64,
    /// Maximum ongoing slot wait duration among `QueuedForSlot`.
    pub current_max: u64,
}
