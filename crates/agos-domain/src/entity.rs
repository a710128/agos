//! Bot and Thread domain entities.
//!
//! Spec: docs/architecture/threads.md

use crate::id::{BotId, ThreadId};
use crate::timestamp::Timestamp;

/// A Bot: identity, memory boundary, concurrency quota, and Thread tree owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bot {
    id: BotId,
    name: Option<String>,
    created_at: Timestamp,
}

impl Bot {
    /// Construct a Bot with an optional human-readable name.
    pub fn new(id: BotId, name: Option<String>, created_at: Timestamp) -> Self {
        Self {
            id,
            name,
            created_at,
        }
    }

    /// Bot identifier.
    pub fn id(&self) -> &BotId {
        &self.id
    }

    /// Optional human-readable Bot name.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Injected creation timestamp.
    pub fn created_at(&self) -> Timestamp {
        self.created_at
    }
}

/// A Thread within a Bot: its private working context and persistent inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Thread {
    id: ThreadId,
    bot_id: BotId,
    title: Option<String>,
    created_at: Timestamp,
}

impl Thread {
    /// Construct a Thread belonging to `bot_id`.
    pub fn new(id: ThreadId, bot_id: BotId, title: Option<String>, created_at: Timestamp) -> Self {
        Self {
            id,
            bot_id,
            title,
            created_at,
        }
    }

    /// Thread identifier.
    pub fn id(&self) -> &ThreadId {
        &self.id
    }

    /// Owning Bot identifier.
    pub fn bot_id(&self) -> &BotId {
        &self.bot_id
    }

    /// Optional human-readable Thread title.
    pub fn title(&self) -> Option<&str> {
        self.title.as_deref()
    }

    /// Injected creation timestamp.
    pub fn created_at(&self) -> Timestamp {
        self.created_at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bot_and_thread_round_trip_identities() {
        let bot_id = BotId::parse("bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("valid bot");
        let thread_id =
            ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("valid thread");
        let created_at = Timestamp::from_unix_millis(7);

        let bot = Bot::new(bot_id.clone(), Some("assistant".to_owned()), created_at);
        let unnamed_bot = Bot::new(bot_id.clone(), None, created_at);
        let thread = Thread::new(
            thread_id.clone(),
            bot_id.clone(),
            Some("main".to_owned()),
            created_at,
        );

        assert_eq!(bot.id(), &bot_id);
        assert_eq!(bot.name(), Some("assistant"));
        assert_eq!(unnamed_bot.name(), None);
        assert_eq!(bot.created_at(), created_at);
        assert_eq!(thread.id(), &thread_id);
        assert_eq!(thread.bot_id(), &bot_id);
        assert_eq!(thread.title(), Some("main"));
        assert_eq!(thread.created_at(), created_at);
    }
}
