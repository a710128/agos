//! Injectable clock port used by Thread state transitions.
//!
//! Spec: docs/architecture/threads.md

use agos_domain::Timestamp;

/// Clock abstraction injected into every Thread.
pub trait Clock: Send + Sync {
    /// Return the current injected timestamp.
    fn now(&self) -> Timestamp;
}

/// Shared deterministic identifier source.
///
/// `agos_domain::IdGenerator` is mutable; Threads share one generator behind a
/// short-lived mutex owned by the L1 kernel runtime shell.
#[derive(Clone)]
pub struct IdSource {
    inner: std::sync::Arc<std::sync::Mutex<Box<dyn agos_domain::IdGenerator + Send>>>,
}

impl IdSource {
    /// Wrap an injected identifier generator.
    pub fn new(generator: Box<dyn agos_domain::IdGenerator + Send>) -> Self {
        Self {
            inner: std::sync::Arc::new(std::sync::Mutex::new(generator)),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Box<dyn agos_domain::IdGenerator + Send>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Generate a Bot identifier.
    pub fn next_bot_id(&self) -> agos_domain::BotId {
        self.lock().next_bot_id()
    }

    /// Generate a Thread identifier.
    pub fn next_thread_id(&self) -> agos_domain::ThreadId {
        self.lock().next_thread_id()
    }

    /// Generate a Subthread identifier.
    pub fn next_subthread_id(&self) -> agos_domain::SubthreadId {
        self.lock().next_subthread_id()
    }

    /// Generate a Message identifier.
    pub fn next_message_id(&self) -> agos_domain::MessageId {
        self.lock().next_message_id()
    }

    /// Generate a Turn identifier.
    pub fn next_turn_id(&self) -> agos_domain::TurnId {
        self.lock().next_turn_id()
    }

    /// Generate a Subscription identifier.
    pub fn next_subscription_id(&self) -> agos_domain::SubscriptionId {
        self.lock().next_subscription_id()
    }

    /// Generate a ToolCall identifier.
    pub fn next_tool_call_id(&self) -> agos_domain::ToolCallId {
        self.lock().next_tool_call_id()
    }
}
