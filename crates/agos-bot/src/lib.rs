//! Bot aggregate, ownership tree, deterministic cascade/convergence plans, and
//! file-backed memory subsystem.
//!
//! Spec: docs/architecture/kernel.md

#![forbid(unsafe_code)]

mod bot;
mod directory;
mod host;
mod memory;
mod plan;

pub use bot::{
    Bot, BotRecord, BotStatus, DEFAULT_BOT_PRIORITY, bot_created_batch, bot_deleted_batch,
};
pub use directory::{
    BotDirectory, DirectoryError, PersistedState, PersistedThreadState, ThreadKind, ThreadMeta,
    cmp_thread_id, sort_thread_ids,
};
pub use host::{BotThreadHost, CloseOp, CloseRequest};
pub use plan::{
    BotCascadePlan, BotCascadeStep, CascadeAction, CascadeEntry, CascadePlan, cascade_action_for,
    plan_restart_convergence,
};
