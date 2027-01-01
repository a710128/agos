//! Derived scheduling phase of an active thread.
//!
//! Spec: docs/architecture/scheduler.md

/// Scheduling phase derived for one registered active thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ThreadPhase {
    /// No pending scheduling work.
    Blocked,
    /// Has pending work but has not requested a slot yet.
    Ready,
    /// Requested a model slot and waits for permission or reorder.
    QueuedForSlot,
    /// Holds a slot while the model call is in flight.
    RunningModel,
    /// Executing a tool phase without holding a slot.
    RunningTools,
    /// Blocked on one or more owned child wait edges, without holding a slot.
    WaitingChild,
    /// Waiting in memory until the next retry attempt is due.
    RetryWait,
}
