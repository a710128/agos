//! Recovery convergence plan types and parent-first Thread recovery ordering.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md

use std::collections::HashSet;

use agos_domain::events::TombstoneCausePayload;
use agos_domain::{Thread as DomainThread, ThreadId};
use agos_thread::CloseOperation;

/// One planned tombstone convergence action for a still-active descendant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConvergenceStep {
    /// Active descendant Thread to close.
    pub thread_id: ThreadId,
    /// Close operation that matches the persisted owner tombstone.
    pub operation: CloseOperation,
    /// Deterministic tombstone cause carried into the Thread close call.
    pub cause: TombstoneCausePayload,
}

/// Order restored Threads so every parent precedes its descendants while
/// preserving the storage-provided order among ready Threads.
pub fn order_threads_parent_first(threads: &[DomainThread]) -> Vec<DomainThread> {
    let mut remaining: Vec<DomainThread> = threads.to_vec();
    let mut ordered = Vec::with_capacity(remaining.len());
    let mut seen: HashSet<ThreadId> = HashSet::new();
    loop {
        let before = remaining.len();
        let mut next_remaining = Vec::new();
        for thread in remaining {
            let ready = thread
                .parent_thread_id()
                .is_none_or(|parent| seen.contains(parent));
            if ready {
                seen.insert(thread.id().clone());
                ordered.push(thread);
            } else {
                next_remaining.push(thread);
            }
        }
        remaining = next_remaining;
        if remaining.is_empty() || remaining.len() == before {
            ordered.extend(remaining);
            break;
        }
    }
    ordered
}
