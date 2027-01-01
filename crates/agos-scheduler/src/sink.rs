//! Dispatch and wake decision sinks.
//!
//! Spec: docs/architecture/scheduler.md

use agos_domain::ThreadId;
use std::sync::Arc;

/// Decision emitted by the scheduler toward the kernel/lane routing layer.
///
/// Every variant carries only a domain [`ThreadId`]; no thread handle or lane
/// object ever crosses the scheduler boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchDecision {
    /// A model slot was granted atomically; start the thread's model call now.
    StartModel {
        /// Thread that received the slot.
        thread_id: ThreadId,
    },
}

/// Sink receiving dispatch decisions from the scheduler.
pub trait DispatchSink: Send + Sync {
    /// Deliver one dispatch decision to the kernel.
    fn dispatch(&self, decision: DispatchDecision);
}

/// Sink receiving wake notifications from the scheduler.
///
/// Wake notifications are emitted when the scheduler itself makes a thread
/// runnable again (retry due, last wait edge removed); kernel routes them to
/// the thread lane mailbox.
pub trait WakeSink: Send + Sync {
    /// Wake the given thread so the kernel can advance its scheduling work.
    fn wake(&self, thread_id: ThreadId);
}

/// Pair of sinks injected into a [`crate::Scheduler`].
#[derive(Clone)]
pub struct SchedulerSinks {
    /// Dispatch decision sink.
    pub dispatch: Arc<dyn DispatchSink>,
    /// Wake notification sink.
    pub wake: Arc<dyn WakeSink>,
}

impl SchedulerSinks {
    /// Construct the sink pair.
    pub fn new(dispatch: Arc<dyn DispatchSink>, wake: Arc<dyn WakeSink>) -> Self {
        Self { dispatch, wake }
    }
}
