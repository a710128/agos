//! Thread operation errors mapped by the kernel facade.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/protocol.md

use std::fmt;

/// Errors returned by Thread operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThreadError {
    /// Input violates domain validation rules.
    InvalidInput(String),
    /// Lifecycle/state conflict (for example sending to a tombstone).
    Conflict(String),
    /// Inbox control conflict on a delivered/missing/tombstoned item.
    InboxConflict(String),
    /// Retryable scheduler admission quota rejection.
    QuotaExceeded {
        /// Configured maximum ready-queue turns.
        max_queued_turns: usize,
    },
    /// Internal runtime unavailable or invalid operation.
    Unavailable(String),
}

impl fmt::Display for ThreadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(detail) => write!(f, "invalid thread input: {detail}"),
            Self::Conflict(detail) => write!(f, "thread conflict: {detail}"),
            Self::InboxConflict(detail) => write!(f, "inbox conflict: {detail}"),
            Self::QuotaExceeded { max_queued_turns } => {
                write!(
                    f,
                    "scheduling ready queue limit exceeded: {max_queued_turns}"
                )
            }
            Self::Unavailable(detail) => write!(f, "thread unavailable: {detail}"),
        }
    }
}

impl std::error::Error for ThreadError {}
