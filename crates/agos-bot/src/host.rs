//! Consumer-defined `BotThreadHost` port for thread close convergence.
//!
//! Spec: docs/architecture/kernel.md

use crate::plan::CascadeEntry;
use agos_domain::ThreadId;

/// Close operation requested from the kernel host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CloseOp {
    /// Terminate an active thread (`Active -> Terminated`).
    Terminate,
    /// Delete a thread (`Active/Terminated -> Deleted`).
    Delete,
}

impl From<crate::plan::CascadeAction> for CloseOp {
    fn from(action: crate::plan::CascadeAction) -> Self {
        match action {
            crate::plan::CascadeAction::Terminate => Self::Terminate,
            crate::plan::CascadeAction::Delete => Self::Delete,
        }
    }
}

/// Request passed to [`BotThreadHost::close_thread`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseRequest {
    /// Target thread identifier.
    pub thread_id: ThreadId,
    /// Close operation to converge toward.
    pub op: CloseOp,
    /// Optional reason recorded by `thread.terminated` / `thread.deleted`.
    pub reason: Option<String>,
}

impl CloseRequest {
    /// Construct a close request without a reason.
    pub fn new(thread_id: ThreadId, op: CloseOp) -> Self {
        Self {
            thread_id,
            op,
            reason: None,
        }
    }

    /// Attach a reason.
    pub fn with_reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }

    /// Construct a close request from a cascade plan entry.
    pub fn from_entry(entry: &CascadeEntry) -> Self {
        Self::new(entry.thread_id.clone(), entry.action.close_op())
    }
}

/// Kernel-implemented port that closes threads without error returns.
///
/// `close_thread` must be infallible, idempotent, and always converge:
/// missing threads and already-final threads are no-ops; a `Delete` request
/// converges through `Terminated` to `Deleted`; the call returns without waiting
/// for storage persistence.
pub trait BotThreadHost: Send + Sync {
    /// Apply one close operation to the target thread.
    fn close_thread(&self, request: CloseRequest);
}
