//! Replaceable pre-retrieval extension port.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/memory-retrieval.md

use agos_domain::{Message, MessageId, ThreadId, TurnId};

/// Read-only context snapshot passed to pre-retrieval before the main model call.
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

/// Replaceable pre-retrieval hook invoked after inbox delivery and before
/// model request persistence in the M2 model loop.
pub trait PreRetrievalHook: Send + Sync {
    /// Observe the read-only snapshot for one wake turn.
    fn pre_retrieve(&self, snapshot: PreRetrievalSnapshot<'_>);
}

/// No-op pre-retrieval implementation (M2 placeholder).
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopPreRetrieval;

impl PreRetrievalHook for NoopPreRetrieval {
    fn pre_retrieve(&self, _snapshot: PreRetrievalSnapshot<'_>) {}
}
