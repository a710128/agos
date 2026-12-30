//! M3 memory subsystem boundary placeholder (not implemented in M2).
//!
//! Spec: docs/architecture/memory-store.md, docs/architecture/memory-retrieval.md
//!
//! TODO(M3): implement the file-backed Markdown memory namespace, read/write
//! and retrieval tools, context/lifecycle hooks, the single memory maintainer
//! Thread, and the revision/change-block sync in this module. M2 lands only
//! this package boundary, creates no memory tools, performs no memory I/O, and
//! exposes no namespace access beyond the Bot lifecycle status gate below.

pub mod files;
pub mod hooks;
pub mod maintainer;
pub mod paths;

use agos_domain::{Bot, BotStatus};

/// Lifecycle-only namespace gate: deleted Bots have no accessible memory
/// namespace. M3 will enforce identity-scoped access on top of this boundary.
pub fn namespace_accessible(bot: &Bot) -> bool {
    bot.status() == BotStatus::Active
}
