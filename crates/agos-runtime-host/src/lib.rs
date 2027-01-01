//! Process-level runtime host primitives: pool, timer thread and scheduler host.
//!
//! Spec: docs/architecture/scheduler.md

#![forbid(unsafe_code)]

pub mod clock;
pub mod pool;
pub mod scheduler_host;
pub mod timer;

pub use clock::{HostClock, ManualClock, SystemClock};
pub use pool::{ExecutionPool, SpawnError};
pub use scheduler_host::{HostError, SchedulerHost};
pub use timer::{TimerError, TimerService, TimerToken};
