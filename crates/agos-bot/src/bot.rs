//! Bot aggregate state and entity/status snapshots.
//!
//! Spec: docs/architecture/threads.md
//!
//! The domain `Bot` value carries identity, name, priority (0..=255 with
//! default 128), status (`active`/`deleted`), and creation timestamp. The
//! aggregate adds the Bot's owned Thread relationships.

use std::collections::BTreeSet;

use agos_domain::{Bot, BotId, BotStatus, ThreadId};

/// Bot aggregate wrapping the domain entity and its owned Thread identifiers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BotAggregate {
    bot: Bot,
    owned_thread_ids: BTreeSet<ThreadId>,
}

impl BotAggregate {
    /// Construct an aggregate for `bot` with no owned Threads.
    pub fn new(bot: Bot) -> Self {
        Self {
            bot,
            owned_thread_ids: BTreeSet::new(),
        }
    }

    /// Construct an aggregate from a restored Bot and owned Thread ids.
    pub fn restore(bot: Bot, owned_thread_ids: impl IntoIterator<Item = ThreadId>) -> Self {
        Self {
            bot,
            owned_thread_ids: owned_thread_ids.into_iter().collect(),
        }
    }

    /// Borrow the underlying domain Bot entity.
    pub fn bot(&self) -> &Bot {
        &self.bot
    }

    /// Bot identifier.
    pub fn id(&self) -> &BotId {
        self.bot.id()
    }

    /// Current Bot lifecycle status.
    pub fn status(&self) -> BotStatus {
        self.bot.status()
    }

    /// Bot base priority in `0..=255` (0 highest).
    pub fn priority(&self) -> u8 {
        self.bot.priority()
    }

    /// Snapshot the current Bot entity and sorted owned Thread identifiers.
    pub fn snapshot(&self) -> BotSnapshot {
        BotSnapshot {
            bot: self.bot.clone(),
            owned_thread_ids: self.owned_thread_ids.iter().cloned().collect(),
        }
    }

    /// Owned Thread identifiers in deterministic ascending order.
    pub fn owned_thread_ids(&self) -> Vec<ThreadId> {
        self.owned_thread_ids.iter().cloned().collect()
    }

    pub(crate) fn update_bot(&mut self, bot: Bot) {
        self.bot = bot;
    }

    pub(crate) fn insert_thread(&mut self, thread_id: ThreadId) {
        self.owned_thread_ids.insert(thread_id);
    }
}

/// Immutable snapshot of a Bot entity plus its owned Thread identifiers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BotSnapshot {
    /// Current Bot entity.
    pub bot: Bot,
    /// Owned Thread identifiers in ascending `ThreadId` order.
    pub owned_thread_ids: Vec<ThreadId>,
}
