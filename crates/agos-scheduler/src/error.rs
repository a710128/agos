//! Scheduler error type.
//!
//! Spec: docs/architecture/scheduler.md

use agos_domain::{BotId, ThreadId};
use std::fmt;

use crate::types::{Priority, ThreadLifecycle};

/// Errors returned by scheduler memory commands and validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchedulerError {
    /// The supplied scheduler configuration is invalid.
    InvalidConfig(String),
    /// A Bot with this identifier is already registered.
    BotAlreadyExists(BotId),
    /// No Bot with this identifier is registered.
    UnknownBot(BotId),
    /// A Thread with this identifier is already registered.
    ThreadAlreadyExists(ThreadId),
    /// No Thread with this identifier is registered.
    UnknownThread(ThreadId),
    /// The Thread is not Active (it is terminated or deleted).
    ThreadNotActive {
        /// Identifier of the affected Thread.
        thread_id: ThreadId,
        /// Current lifecycle status of the Thread.
        lifecycle: ThreadLifecycle,
    },
    /// A requested Subthread priority is higher than its parent's base priority.
    ///
    /// Numerically smaller values mean higher priority; a Subthread may equal
    /// or be lower than its parent base priority (`requested >= parent_base`).
    PriorityHigherThanParent {
        /// Parent Thread base priority.
        parent_base: Priority,
        /// Requested priority (must be numerically greater than or equal to `parent_base`).
        requested: Priority,
    },
    /// The global scheduling-ready turn admission limit was reached.
    ///
    /// The kernel maps this retryable rejection to protocol error
    /// `-32004`, `agos_code="quota_exceeded"`, `retryable=true`.
    QuotaExceeded {
        /// Configured maximum number of Ready + QueuedForSlot turns.
        max_queued_turns: usize,
    },
    /// The Thread already has a pending, retrying, or executing turn.
    TurnAlreadyActive {
        /// Identifier of the Thread with an active turn.
        thread_id: ThreadId,
    },
    /// A child wait can only be registered from the parent's RunningTools phase.
    WaitParentNotInToolPhase {
        /// Identifier of the waiting parent Thread.
        parent: ThreadId,
    },
    /// The wait call id is not one of the parent's active tool calls.
    WaitCallNotActive {
        /// Identifier of the waiting parent Thread.
        parent: ThreadId,
        /// Caller-supplied wait call identifier.
        call_id: String,
    },
    /// Waiting is only legal between a parent and its direct child Thread.
    WaitNotDirectChild {
        /// Identifier of the candidate waiting Thread.
        parent: ThreadId,
        /// Identifier of the candidate child Thread.
        child: ThreadId,
    },
    /// The child Thread is not Active and can no longer be waited on.
    WaitChildNotActive {
        /// Identifier of the child Thread.
        child: ThreadId,
        /// Current lifecycle status of the child Thread.
        lifecycle: ThreadLifecycle,
    },
    /// The child Thread's turn already reached a terminal state.
    WaitChildAlreadyFinished {
        /// Identifier of the already-finished child Thread.
        child: ThreadId,
    },
    /// The same wait call id is already registered on a wait edge.
    WaitCallAlreadyRegistered {
        /// Parent that already owns the wait call.
        parent: ThreadId,
        /// Child the existing wait targets.
        child: ThreadId,
        /// Duplicate wait call identifier.
        call_id: String,
    },
    /// The child Thread already has a different waiter (invariant violation guard).
    WaitAlreadyHasWaiter {
        /// Child Thread that already has a waiter.
        child: ThreadId,
        /// Existing waiter Thread.
        waiter: ThreadId,
    },
}

impl SchedulerError {
    /// Whether the caller may retry the same operation later.
    ///
    /// Only [`SchedulerError::QuotaExceeded`] is a retryable admission signal.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::QuotaExceeded { .. })
    }
}

impl fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => write!(f, "invalid scheduler config: {message}"),
            Self::BotAlreadyExists(bot_id) => write!(f, "bot already exists: {bot_id}"),
            Self::UnknownBot(bot_id) => write!(f, "unknown bot: {bot_id}"),
            Self::ThreadAlreadyExists(thread_id) => {
                write!(f, "thread already exists: {thread_id}")
            }
            Self::UnknownThread(thread_id) => write!(f, "unknown thread: {thread_id}"),
            Self::ThreadNotActive {
                thread_id,
                lifecycle,
            } => write!(f, "thread {thread_id} is not active ({lifecycle:?})"),
            Self::PriorityHigherThanParent {
                parent_base,
                requested,
            } => write!(
                f,
                "subthread priority {requested} is higher than parent priority {parent_base}"
            ),
            Self::QuotaExceeded { max_queued_turns } => {
                write!(
                    f,
                    "scheduling ready queue limit reached: {max_queued_turns}"
                )
            }
            Self::TurnAlreadyActive { thread_id } => {
                write!(f, "thread {thread_id} already has an active turn")
            }
            Self::WaitParentNotInToolPhase { parent } => {
                write!(f, "thread {parent} is not in a tool phase")
            }
            Self::WaitCallNotActive { parent, call_id } => {
                write!(f, "wait call {call_id} is not active for thread {parent}")
            }
            Self::WaitNotDirectChild { parent, child } => {
                write!(f, "thread {parent} is not the direct parent of {child}")
            }
            Self::WaitChildNotActive { child, lifecycle } => {
                write!(f, "child thread {child} is not active ({lifecycle:?})")
            }
            Self::WaitChildAlreadyFinished { child } => {
                write!(f, "child thread {child} already finished")
            }
            Self::WaitCallAlreadyRegistered {
                parent,
                child,
                call_id,
            } => write!(
                f,
                "wait call {call_id} already registered between {parent} and {child}"
            ),
            Self::WaitAlreadyHasWaiter { child, waiter } => {
                write!(f, "child thread {child} already has waiter {waiter}")
            }
        }
    }
}

impl std::error::Error for SchedulerError {}
