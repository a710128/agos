//! Deterministic cascade result types.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/persistence.md

use agos_domain::ThreadId;

/// Lifecycle result returned by terminate/delete/bot.delete cascade calls.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LifecycleOutcome {
    /// Newly tombstoned Thread identifiers in deterministic cascade order.
    pub affected_thread_ids: Vec<ThreadId>,
}

/// Result of tombstone-convergence planning and execution during recovery.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConvergenceOutcome {
    /// Active descendant Thread identifiers planned for convergence in
    /// deterministic order (also excluded from normal recovery).
    pub planned_thread_ids: Vec<ThreadId>,
    /// Thread identifiers actually transitioned by the convergence cascade.
    pub affected_thread_ids: Vec<ThreadId>,
}
