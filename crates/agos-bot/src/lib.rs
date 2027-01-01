//! Bot aggregate, lifecycle orchestration, Thread ownership tree, and
//! deterministic cascade/recovery convergence.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/kernel.md,
//! docs/architecture/persistence.md, docs/architecture/memory-store.md,
//! docs/architecture/memory-retrieval.md
//!
//! This is the minimal M2 `agos-bot` package. It owns Bot/Thread ownership and
//! cascade ordering in pure memory logic and reaches Threads only through the
//! injected [`BotThreadHost`] port. The [`memory`] module is a documentation and
//! module boundary placeholder for M3; no file memory behavior is implemented in
//! M2. This crate performs no SQL, filesystem, OS-thread, real-clock, or sleep
//! work and never depends on storage, tools, scheduler, kernel, server, or
//! protocol crates.

#![forbid(unsafe_code)]

pub mod bot;
pub mod cascade;
pub mod error;
pub mod events;
pub mod lifecycle;
pub mod memory;
pub mod ownership;
pub mod port;
pub mod recovery;

pub use bot::{BotAggregate, BotSnapshot};
pub use cascade::{ConvergenceOutcome, LifecycleOutcome};
pub use error::BotError;
pub use events::{BotLifecycleEvent, BotLifecycleObserver, NoopBotLifecycleObserver};
pub use lifecycle::BotManager;
pub use ownership::{BotDirectory, ThreadOwnership};
pub use port::{BotHostError, BotThread, BotThreadHost};
pub use recovery::{ConvergenceStep, order_threads_parent_first};
