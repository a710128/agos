//! Pure scheduling command/query port shared with Thread and the kernel host.
//!
//! Spec: docs/architecture/scheduler.md
//!
//! `SchedulerApi` is the synthetic interface Thread holds as
//! `Arc<dyn SchedulerApi>`. It contains only pure command/query signatures and
//! shared data types: no I/O, threads, timers, locks, channels, or provider
//! types. The kernel's `SchedulerHost` adapter implements this trait by routing
//! commands to the single-threaded policy loop.

use agos_domain::{BotId, ThreadId};

use crate::error::SchedulerError;
use crate::metrics::SchedulerMetrics;
use crate::types::{
    BackgroundOutcome, DispatchRequest, EnqueuedOutcome, InterruptOutcome, LifecycleOperation,
    LifecycleOutcome, ModelCompletion, ModelCompletionOutcome, Priority, PriorityUpdateOutcome,
    RequestId, RetryFailureOutcome, RetryFailureReport, RetryWaitInfo, RunningRequestInfo,
    SlotReleaseOutcome, ThreadLifecycle, ThreadPhase, ThreadSnapshot, TickOutcome,
    ToolFinishOutcome, TurnRequest, WaitChangeOutcome, WaitRegistration,
};

/// Command: register a Bot with its numeric priority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterBotCommand {
    /// Bot identifier.
    pub bot_id: BotId,
    /// Bot priority in `0..=255` (`0` highest).
    pub priority: Priority,
}

/// Command: register a root Thread that inherits its Bot priority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterRootThreadCommand {
    /// Root Thread identifier.
    pub thread_id: ThreadId,
    /// Owning Bot identifier.
    pub bot_id: BotId,
}

/// Command: register a Subthread owned by a direct parent Thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterSubthreadCommand {
    /// Subthread identifier.
    pub thread_id: ThreadId,
    /// Direct parent Thread identifier.
    pub parent_thread_id: ThreadId,
    /// Optional explicit priority; `None` inherits the parent base priority.
    pub priority: Option<Priority>,
}

/// Command: update a Thread's base priority and recompute descendants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetBasePriorityCommand {
    /// Thread whose base priority changes.
    pub thread_id: ThreadId,
    /// New base priority.
    pub priority: Priority,
}

/// Command: admit a new turn onto the scheduling-ready queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueTurnCommand {
    /// Thread whose idle turn is admitted.
    pub thread_id: ThreadId,
    /// Turn metadata used for scheduling and dispatch.
    pub turn: TurnRequest,
    /// Injected current time in milliseconds.
    pub now_ms: u64,
}

/// Command: scan ready turns and grant all feasible model slots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchCommand {
    /// Injected current time in milliseconds.
    pub now_ms: u64,
}

/// Command: complete a model request successfully and release its slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelSuccessCommand {
    /// Dispatched model request lease.
    pub request_id: RequestId,
    /// Successful completion outcome.
    pub completion: ModelCompletion,
    /// Injected current time in milliseconds.
    pub now_ms: u64,
}

/// Command: complete a model request with a terminal failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelFatalFailureCommand {
    /// Dispatched model request lease.
    pub request_id: RequestId,
}

/// Command: report a retryable model failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryableModelFailureCommand {
    /// Dispatched model request lease.
    pub request_id: RequestId,
    /// Retry error metadata and optional `Retry-After` floor.
    pub report: RetryFailureReport,
    /// Injected current time in milliseconds.
    pub now_ms: u64,
}

/// Command: idempotently release one model slot lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseModelSlotCommand {
    /// Dispatched model request lease.
    pub request_id: RequestId,
}

/// Command: advance the injected clock and promote due retry waits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TickCommand {
    /// Injected current time in milliseconds.
    pub now_ms: u64,
}

/// Command: register a parent's blocked wait call on a direct child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeginChildWaitCommand {
    /// Waiting parent Thread.
    pub parent_id: ThreadId,
    /// Waited direct child Thread.
    pub child_id: ThreadId,
    /// Active blocking tool call identifier.
    pub call_id: String,
}

/// Command: remove one wait call reference by end or timeout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndChildWaitCommand {
    /// Waiting parent Thread.
    pub parent_id: ThreadId,
    /// Waited direct child Thread.
    pub child_id: ThreadId,
    /// Blocking tool call identifier whose reference ends.
    pub call_id: String,
}

/// Command: remove a foreground tool's wait reference for background conversion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundForegroundToolCommand {
    /// Parent Thread that owns the foreground call.
    pub parent_id: ThreadId,
    /// Foreground tool call converted to background observation.
    pub call_id: String,
}

/// Command: notify that a child turn reached a terminal state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildTurnFinishedCommand {
    /// Child Thread whose turn finished.
    pub child_id: ThreadId,
}

/// Command: finish one tool call in a Thread tool phase.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishToolCallCommand {
    /// Thread that owns the tool call.
    pub thread_id: ThreadId,
    /// Terminal tool call identifier.
    pub call_id: String,
    /// Injected current time in milliseconds.
    pub now_ms: u64,
}

/// Command: interrupt a Thread subtree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InterruptCommand {
    /// Root Thread of the interrupted subtree.
    pub thread_id: ThreadId,
}

/// Command: apply terminate/delete lifecycle to a Thread subtree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyLifecycleCommand {
    /// Root Thread of the lifecycle subtree.
    pub thread_id: ThreadId,
    /// Lifecycle operation to apply.
    pub operation: LifecycleOperation,
}

/// Command: delete a Bot and cascade to all its non-deleted Threads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteBotCommand {
    /// Bot identifier to delete.
    pub bot_id: BotId,
}

/// Command: report current background Job counts from the Job ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReportJobCountsCommand {
    /// Currently running background Jobs.
    pub running: usize,
    /// Jobs currently observed as backgrounded.
    pub backgrounded: usize,
}

/// Command: project a deterministic scheduler metrics snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricsSnapshotCommand {
    /// Injected current time in milliseconds.
    pub now_ms: u64,
}

/// Pure scheduling port used directly by `agos-thread` and implemented by the
/// kernel scheduler host adapter.
///
/// The trait itself has no host, thread, timer, channel, or storage details.
/// Calls are non-preemptive and deterministic for injected time values.
pub trait SchedulerApi: Send + Sync {
    /// Register a Bot with its numeric priority.
    fn register_bot(&self, command: RegisterBotCommand) -> Result<(), SchedulerError>;

    /// Register a root Thread that inherits its Bot priority.
    fn register_root_thread(
        &self,
        command: RegisterRootThreadCommand,
    ) -> Result<Priority, SchedulerError>;

    /// Register a Subthread with optional validated priority.
    fn register_subthread(
        &self,
        command: RegisterSubthreadCommand,
    ) -> Result<Priority, SchedulerError>;

    /// Update a Thread's base priority and recursively recompute descendants.
    fn set_base_priority(
        &self,
        command: SetBasePriorityCommand,
    ) -> Result<PriorityUpdateOutcome, SchedulerError>;

    /// Admit a new turn for an idle Active Thread.
    fn enqueue_turn(&self, command: EnqueueTurnCommand) -> Result<EnqueuedOutcome, SchedulerError>;

    /// Move ready turns to QueuedForSlot and return feasible dispatch directives.
    fn dispatch_ready(&self, command: DispatchCommand) -> Vec<DispatchRequest>;

    /// Complete a model request successfully, releasing its slot lease.
    fn complete_model_success(&self, command: ModelSuccessCommand) -> ModelCompletionOutcome;

    /// Complete a model request with a terminal failure, releasing its slot.
    fn complete_model_fatal_failure(
        &self,
        command: ModelFatalFailureCommand,
    ) -> ModelCompletionOutcome;

    /// Report a retryable model failure and either schedule RetryWait or exhaust retries.
    fn report_model_retryable_failure(
        &self,
        command: RetryableModelFailureCommand,
    ) -> RetryFailureOutcome;

    /// Idempotently release one model slot lease.
    fn release_model_slot(&self, command: ReleaseModelSlotCommand) -> SlotReleaseOutcome;

    /// Advance the injected clock and promote due RetryWait turns.
    fn tick(&self, command: TickCommand) -> TickOutcome;

    /// Register a parent's blocked wait call on its direct child.
    fn begin_child_wait(
        &self,
        command: BeginChildWaitCommand,
    ) -> Result<WaitRegistration, SchedulerError>;

    /// End one wait call reference without forcing the tool call terminal.
    fn end_child_wait(
        &self,
        command: EndChildWaitCommand,
    ) -> Result<WaitChangeOutcome, SchedulerError>;

    /// Remove one wait call reference due to explicit wait timeout.
    fn timeout_child_wait(
        &self,
        command: EndChildWaitCommand,
    ) -> Result<WaitChangeOutcome, SchedulerError>;

    /// Remove a backgrounded foreground tool call's wait reference.
    fn background_foreground_tool(
        &self,
        command: BackgroundForegroundToolCommand,
    ) -> Result<BackgroundOutcome, SchedulerError>;

    /// Notify that a child Thread turn reached a terminal state.
    fn notify_child_turn_finished(
        &self,
        command: ChildTurnFinishedCommand,
    ) -> Result<WaitChangeOutcome, SchedulerError>;

    /// Finish one tool call in a Thread's tool phase.
    fn finish_tool_call(
        &self,
        command: FinishToolCallCommand,
    ) -> Result<ToolFinishOutcome, SchedulerError>;

    /// Interrupt a Thread and its Active descendants.
    fn interrupt(&self, command: InterruptCommand) -> Result<InterruptOutcome, SchedulerError>;

    /// Apply terminate/delete lifecycle cleanup to a Thread subtree.
    fn apply_lifecycle(
        &self,
        command: ApplyLifecycleCommand,
    ) -> Result<LifecycleOutcome, SchedulerError>;

    /// Delete a Bot and cascade deletion to its Threads.
    fn delete_bot(&self, command: DeleteBotCommand) -> Result<LifecycleOutcome, SchedulerError>;

    /// Report current background Job counts for metrics.
    fn report_job_counts(&self, command: ReportJobCountsCommand);

    /// Return a deterministic metrics snapshot at the supplied time.
    fn metrics_snapshot(&self, command: MetricsSnapshotCommand) -> SchedulerMetrics;

    /// Return the configured global ready-queue admission limit.
    fn max_queued_turns(&self) -> usize;

    /// Record one ready-queue admission rejection in scheduler memory.
    fn record_admission_rejected(&self);

    /// Point-in-time snapshot of one Thread.
    fn thread_snapshot(&self, thread_id: &ThreadId) -> Option<ThreadSnapshot>;

    /// Current derived phase of one Thread.
    fn phase(&self, thread_id: &ThreadId) -> Option<ThreadPhase>;

    /// Current lifecycle status of one Thread.
    fn lifecycle(&self, thread_id: &ThreadId) -> Option<ThreadLifecycle>;

    /// Base priority of one Thread.
    fn base_priority(&self, thread_id: &ThreadId) -> Option<Priority>;

    /// Effective inherited priority of one Thread.
    fn effective_priority(&self, thread_id: &ThreadId) -> Option<Priority>;

    /// Children currently waited on by a parent Thread.
    fn waiting_on(&self, parent_id: &ThreadId) -> Option<Vec<ThreadId>>;

    /// Current waiter of a child Thread, if any.
    fn waiters(&self, child_id: &ThreadId) -> Option<ThreadId>;

    /// Active wait call ids on a shared `(parent, child)` wait edge.
    fn wait_call_ids(&self, parent_id: &ThreadId, child_id: &ThreadId) -> Option<Vec<String>>;

    /// Number of active wait edges.
    fn wait_edge_count(&self) -> usize;

    /// Ready queue order of Thread identifiers.
    fn ready_order(&self) -> Vec<ThreadId>;

    /// QueuedForSlot queue order of Thread identifiers.
    fn queued_for_slot_order(&self) -> Vec<ThreadId>;

    /// RetryWait queue order of Thread identifiers.
    fn retry_wait_order(&self) -> Vec<ThreadId>;

    /// In-memory retry state for one Thread, if waiting.
    fn retry_wait_info(&self, thread_id: &ThreadId) -> Option<RetryWaitInfo>;

    /// Next deterministic retry deadline in injected-clock milliseconds.
    fn next_retry_deadline_ms(&self) -> Option<u64>;

    /// Current in-flight request lease information.
    fn running_request(&self, request_id: RequestId) -> Option<RunningRequestInfo>;

    /// Number of in-flight model request leases.
    fn in_flight_count(&self) -> usize;
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{DeterministicIdGenerator, IdGenerator, TurnId};

    #[test]
    fn inv_sched_2_scheduler_api_is_a_pure_object_safe_contract() {
        // INV-SCHED-2/INV-SCHED-4: Thread and host share one object-safe pure
        // scheduling port; command/result types are plain data with no I/O or
        // async runtime dependencies.
        fn assert_object_safe(_: Option<Box<dyn SchedulerApi>>) {}
        assert_object_safe(None);
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<RegisterBotCommand>();
        assert_send_sync::<ModelSuccessCommand>();
        assert_send_sync::<MetricsSnapshotCommand>();
        fn assert_clone_eq<T: Clone + PartialEq + Eq + std::fmt::Debug>() {}
        assert_clone_eq::<RegisterRootThreadCommand>();
        assert_clone_eq::<BeginChildWaitCommand>();
        assert_clone_eq::<ApplyLifecycleCommand>();
    }

    #[test]
    fn inv_sched_3_and_inv_sched_4_command_and_result_types_cover_thread_flow() {
        // INV-SCHED-3/INV-SCHED-4: the command types cover lifecycle, retry,
        // wait edges, tool finish, background conversion, metrics, and queries
        // needed by Thread without kernel translation types.
        let mut ids = DeterministicIdGenerator::new(1);
        let bot_id = ids.next_bot_id();
        let thread_id = ids.next_thread_id();
        let turn_id: TurnId = ids.next_turn_id();
        let register = RegisterRootThreadCommand {
            thread_id: thread_id.clone(),
            bot_id: bot_id.clone(),
        };
        assert_eq!(register.bot_id, bot_id);
        assert_eq!(register.thread_id, thread_id);
        let enqueue = EnqueueTurnCommand {
            thread_id: thread_id.clone(),
            turn: TurnRequest {
                turn_id: turn_id.clone(),
                driver: "mock".to_owned(),
                model: "mock".to_owned(),
            },
            now_ms: 10,
        };
        assert_eq!(enqueue.now_ms, 10);
        let wait = BeginChildWaitCommand {
            parent_id: thread_id.clone(),
            child_id: thread_id.clone(),
            call_id: "call_1".to_owned(),
        };
        assert_eq!(wait.call_id, "call_1");
        let lifecycle = ApplyLifecycleCommand {
            thread_id: thread_id.clone(),
            operation: LifecycleOperation::Terminate,
        };
        assert_eq!(lifecycle.operation, LifecycleOperation::Terminate);
        let metrics = SchedulerMetrics::default();
        assert_eq!(metrics.cancel_count, 0);
    }
}
