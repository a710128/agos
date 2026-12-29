//! Pure in-memory scheduling policy state machine for Agos.
//!
//! Spec: docs/architecture/scheduler.md
//!
//! This crate is a deterministic, single-threaded policy library. It only
//! depends on `agos-domain` and `std`; it performs no I/O, never waits on real
//! time, never creates worker threads, and never blocks. Callers (the kernel)
//! inject time values and identifiers through memory commands and receive
//! non-blocking dispatch directives and metrics snapshots.

#![forbid(unsafe_code)]

pub mod api;
pub mod config;
pub mod error;
pub mod metrics;
pub mod scheduler;
pub mod types;

pub use api::{
    ApplyLifecycleCommand, BackgroundForegroundToolCommand, BeginChildWaitCommand,
    ChildTurnFinishedCommand, DeleteBotCommand, DispatchCommand, EndChildWaitCommand,
    EnqueueTurnCommand, FinishToolCallCommand, InterruptCommand, MetricsSnapshotCommand,
    ModelFatalFailureCommand, ModelSuccessCommand, RegisterBotCommand, RegisterRootThreadCommand,
    RegisterSubthreadCommand, ReleaseModelSlotCommand, ReportJobCountsCommand,
    RetryableModelFailureCommand, SchedulerApi, SetBasePriorityCommand, TickCommand,
};
pub use config::{ModelPoolConfig, RetryPolicy, SchedulerConfig};
pub use error::SchedulerError;
pub use metrics::{
    GlobalSlotMetrics, PoolSlotMetrics, PriorityQueueMetrics, QueueMetrics, SchedulerMetrics,
    SlotMetrics, ThreadMetrics, WaitMetrics,
};
pub use scheduler::Scheduler;
pub use types::{
    BackgroundOutcome, DEFAULT_BOT_PRIORITY, DispatchRequest, EndedWaitCall, EnqueuedOutcome,
    InterruptOutcome, LifecycleOperation, LifecycleOutcome, MAX_PRIORITY, MIN_PRIORITY,
    ModelCompletion, ModelCompletionOutcome, PRIORITY_COUNT, PriorityChange, PriorityUpdateOutcome,
    RequestId, RetryErrorInfo, RetryFailureOutcome, RetryFailureReport, RetryWaitInfo,
    RunningRequestInfo, SlotReleaseOutcome, ThreadLifecycle, ThreadPhase, ThreadSnapshot,
    TickOutcome, ToolFinishOutcome, TurnRequest, WaitChangeOutcome, WaitRegistration,
};
