//! Pure policy scheduling core and dispatch/wake sinks.
//!
//! Spec: docs/architecture/scheduler.md

#![forbid(unsafe_code)]

pub mod command;
pub mod config;
pub mod metrics;
pub mod phase;
pub mod scheduler;
pub mod sink;

pub use command::{CommandOutcome, JobCounts, SchedulerCommand, SchedulerError, WakeOutcome};
pub use config::{
    DEFAULT_BOT_PRIORITY, DEFAULT_MAX_QUEUED_TURNS, ModelPoolSpec, SchedulerConfig,
    model_pattern_matches,
};
pub use metrics::{
    JobMetrics, PoolSlotUsage, PriorityCount, QueueMetrics, SchedulerMetrics, SlotMetrics,
    SlotUsage, ThreadMetrics, WaitMetrics,
};
pub use phase::ThreadPhase;
pub use scheduler::{RetryInfo, Scheduler};
pub use sink::{DispatchDecision, DispatchSink, SchedulerSinks, WakeSink};
