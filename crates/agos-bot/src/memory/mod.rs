//! File-backed memory subsystem (storage, journal, render, read-only tools).
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md

#![forbid(unsafe_code)]
#![allow(dead_code)]

pub mod batch;
pub mod changes;
mod collect;
pub mod config;
mod evidence;
mod fs;
pub mod journal;
pub mod model;
pub mod prompts;
mod queue;
mod recall;
mod recall_runtime;
pub mod render;
pub mod state;
pub mod store;
pub mod subsystem;
mod tidy;
mod tidy_runtime;
pub mod tools;

#[cfg(test)]
mod tests;

pub use prompts::TIDY_PROMPT_VERSION;
pub use queue::{TIDY_MARKER, TIDY_TASK_TAG};
pub use subsystem::{MemorySubsystem, MemorySubsystemError};
pub use tidy::{
    TIDY_JOURNAL_WINDOW_DAYS, TIDY_MAX_MODEL_CALLS, TIDY_MAX_TOOL_STEPS, is_tidy_task_tag,
    tidy_budgets,
};
