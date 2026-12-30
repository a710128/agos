//! Bot lifecycle orchestration errors surfaced to the kernel facade.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/kernel.md

use std::fmt;

use agos_domain::BotId;

use crate::port::BotHostError;

/// Errors from Bot lifecycle operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BotError {
    /// The injected host port rejected Bot registration/configuration.
    Host(BotHostError),
    /// The referenced Bot does not exist in the Bot directory.
    NotFound(BotId),
    /// The Bot is deleted and rejects new work/ownership.
    Deleted(BotId),
}

impl fmt::Display for BotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Host(error) => write!(f, "{error}"),
            Self::NotFound(bot_id) => write!(f, "bot not found: {bot_id}"),
            Self::Deleted(bot_id) => write!(f, "bot {bot_id} is deleted"),
        }
    }
}

impl std::error::Error for BotError {}
