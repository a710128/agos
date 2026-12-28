//! Replaceable pre-retrieval extension point.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/memory-retrieval.md

use agos_domain::{Message, MessageId, ThreadId, TurnId};

/// Read-only context snapshot passed to pre-retrieval before the main model call.
///
/// In M1 the snapshot contains committed Thread history followed by the inbox
/// batch consumed by this wake turn. No memory change or memory context blocks
/// exist in M1.
#[derive(Debug, Clone)]
pub struct PreRetrievalSnapshot<'a> {
    /// Target Thread identifier.
    pub thread_id: &'a ThreadId,
    /// Turn identifier allocated for this wake.
    pub turn_id: &'a TurnId,
    /// Message that triggered this wake turn.
    pub trigger_message_id: &'a MessageId,
    /// Canonical context messages in request order.
    pub messages: &'a [Message],
}

/// Replaceable pre-retrieval hook invoked after inbox consumption planning
/// and before the main model call.
///
/// M1 uses [`NoopPreRetrieval`] and never appends a `memory_context` block.
/// Later milestones replace this port with the full pre-retrieval flow.
///
/// The hook runs while the wake turn holds the kernel single-flight guard, so
/// implementations MUST NOT synchronously re-enter
/// [`Kernel::run_wake_turn`](crate::Kernel::run_wake_turn) or
/// [`Kernel::rebuild_projections`](crate::Kernel::rebuild_projections) on the
/// same kernel; defer the call or run it on another thread.
pub trait PreRetrievalHook: Send + Sync {
    /// Observe the read-only snapshot for one wake turn.
    fn pre_retrieve(&self, snapshot: PreRetrievalSnapshot<'_>);
}

/// M1 no-op pre-retrieval implementation.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopPreRetrieval;

impl PreRetrievalHook for NoopPreRetrieval {
    fn pre_retrieve(&self, _snapshot: PreRetrievalSnapshot<'_>) {}
}
