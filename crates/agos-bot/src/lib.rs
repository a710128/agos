//! Bot aggregate, lifecycle orchestration, Thread ownership tree, and
//! deterministic cascade/recovery convergence.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/kernel.md,
//! docs/architecture/persistence.md, docs/architecture/memory-store.md,
//! docs/architecture/memory-retrieval.md
//!
//! This crate owns Bot/Thread ownership and cascade ordering in pure memory
//! logic and reaches Threads only through the injected [`BotThreadHost`] port.
//! The [`memory`] module implements the M3a P1 file-backed memory storage
//! foundation (rules/knowledge/facts/journal, entry schema, single-writer atomic
//! writes, state/index recovery, Bot isolation gate, and constructible
//! read-only tools); P2/P3 add timely write hooks, injection, kernel wiring,
//! tidy tasks, and bench `real`. Only the `memory` submodule performs restricted
//! ordinary-file I/O; the rest of the crate performs no SQL, filesystem,
//! OS-thread, real-clock, or sleep work and never depends on storage, tools,
//! scheduler, kernel, server, or protocol crates.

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
