//! Injected ports for Thread operations and Bot/Thread lifecycle registration.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/kernel.md
//!
//! `agos-bot` never touches the kernel registry, scheduler, or storage. It
//! calls Thread state transitions through the `BotThread` view implemented by
//! `agos_thread::Thread`, and delegates registration/cleanup side effects to
//! the injected `BotThreadHost`.

use std::fmt;
use std::sync::Arc;

use agos_domain::events::TombstoneCausePayload;
use agos_domain::{Bot, BotId, Thread as DomainThread, ThreadId, ThreadStatus};
use agos_thread::{CloseOperation, CloseOutcome, Thread, ThreadError};

/// Registration/configuration error returned by a host adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BotHostError {
    /// A Bot with this identifier is already registered in the host.
    AlreadyExists(String),
    /// The host rejected invalid input or is unavailable.
    InvalidInput(String),
}

impl fmt::Display for BotHostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyExists(detail) => write!(f, "bot already exists: {detail}"),
            Self::InvalidInput(detail) => write!(f, "invalid host input: {detail}"),
        }
    }
}

impl std::error::Error for BotHostError {}

/// Minimal Thread operation view required by Bot lifecycle cascade orchestration.
pub trait BotThread: Send + Sync {
    /// Read the current Thread entity metadata.
    fn entity(&self) -> Result<DomainThread, ThreadError>;

    /// Read the current Thread lifecycle status.
    fn status(&self) -> ThreadStatus;

    /// Call the Thread's infallible terminate/delete close transition.
    fn close(
        &self,
        operation: CloseOperation,
        cause: TombstoneCausePayload,
        reason: Option<String>,
    ) -> Result<CloseOutcome, ThreadError>;
}

impl BotThread for Thread {
    fn entity(&self) -> Result<DomainThread, ThreadError> {
        Thread::entity(self)
    }

    fn status(&self) -> ThreadStatus {
        Thread::status(self)
    }

    fn close(
        &self,
        operation: CloseOperation,
        cause: TombstoneCausePayload,
        reason: Option<String>,
    ) -> Result<CloseOutcome, ThreadError> {
        Thread::close(self, operation, cause, reason)
    }
}

/// Host port through which Bot orchestration looks up Threads and delegates
/// registration/cleanup responses to the kernel.
pub trait BotThreadHost: Send + Sync {
    /// Look up a live Thread handle by identifier.
    fn thread(&self, thread_id: &ThreadId) -> Option<Arc<dyn BotThread>>;

    /// Register a newly created Bot with the host runtime (for example the
    /// kernel scheduler). Default is a no-op for isolated tests.
    fn register_bot(&self, _bot: &Bot) -> Result<(), BotHostError> {
        Ok(())
    }

    /// Notify the host after a Bot deletion cascade (for example scheduler
    /// cleanup). Default is a no-op.
    fn unregister_bot(&self, _bot_id: &BotId) {}

    /// Notify the host after one cascade closed Threads (for example hook/Job
    /// convergence cleanup). Default is a no-op.
    fn threads_closed(&self, _affected: &[ThreadId]) {}
}
