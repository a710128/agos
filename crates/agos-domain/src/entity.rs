//! Bot and Thread domain entities.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/scheduler.md

use crate::id::{BotId, ThreadId};
use crate::timestamp::Timestamp;

/// Default Bot priority (0 is highest, 255 lowest).
pub const DEFAULT_PRIORITY: u8 = 128;

/// Lifecycle status of a Bot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BotStatus {
    /// Bot is live and owns active Threads.
    Active,
    /// Bot was deleted by its tombstone.
    Deleted,
}

impl BotStatus {
    /// Canonical snake_case wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Deleted => "deleted",
        }
    }

    /// Parse a Bot status string.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "active" => Ok(Self::Active),
            "deleted" => Ok(Self::Deleted),
            other => Err(format!("unsupported bot status {other:?}")),
        }
    }
}

/// Monotonic lifecycle status of a Thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ThreadStatus {
    /// Thread is live.
    Active,
    /// Thread was terminated by a tombstone.
    Terminated,
    /// Thread was deleted by a tombstone.
    Deleted,
}

impl ThreadStatus {
    /// Canonical snake_case wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Terminated => "terminated",
            Self::Deleted => "deleted",
        }
    }

    /// Parse a Thread status string.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "active" => Ok(Self::Active),
            "terminated" => Ok(Self::Terminated),
            "deleted" => Ok(Self::Deleted),
            other => Err(format!("unsupported thread status {other:?}")),
        }
    }

    /// Whether a transition to `next` is permitted by the monotonic lifecycle.
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Active, Self::Terminated)
                | (Self::Active, Self::Deleted)
                | (Self::Terminated, Self::Deleted)
        )
    }
}

/// A Bot: identity, memory boundary, priority, and Thread tree owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bot {
    id: BotId,
    name: Option<String>,
    priority: u8,
    status: BotStatus,
    created_at: Timestamp,
}

impl Bot {
    /// Construct an active Bot with the default priority 128.
    pub fn new(id: BotId, name: Option<String>, created_at: Timestamp) -> Self {
        Self::from_parts(id, name, DEFAULT_PRIORITY, BotStatus::Active, created_at)
    }

    /// Construct a Bot with explicit priority and lifecycle status.
    pub fn from_parts(
        id: BotId,
        name: Option<String>,
        priority: u8,
        status: BotStatus,
        created_at: Timestamp,
    ) -> Self {
        Self {
            id,
            name,
            priority,
            status,
            created_at,
        }
    }

    /// Construct an active Bot with an explicit priority.
    pub fn with_priority(
        id: BotId,
        name: Option<String>,
        priority: u8,
        created_at: Timestamp,
    ) -> Self {
        Self::from_parts(id, name, priority, BotStatus::Active, created_at)
    }

    /// Bot identifier.
    pub fn id(&self) -> &BotId {
        &self.id
    }

    /// Optional human-readable Bot name.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Bot priority in 0..=255 (0 highest).
    pub const fn priority(&self) -> u8 {
        self.priority
    }

    /// Current lifecycle status.
    pub const fn status(&self) -> BotStatus {
        self.status
    }

    /// Injected creation timestamp.
    pub const fn created_at(&self) -> Timestamp {
        self.created_at
    }

    /// Return a copy with a different lifecycle status.
    pub fn with_status(mut self, status: BotStatus) -> Self {
        self.status = status;
        self
    }
}

/// A Thread within a Bot: its private working context, priority, and durable inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Thread {
    id: ThreadId,
    bot_id: BotId,
    title: Option<String>,
    parent_thread_id: Option<ThreadId>,
    priority: u8,
    status: ThreadStatus,
    created_at: Timestamp,
}

impl Thread {
    /// Construct an active root Thread with default priority 128.
    pub fn new(id: ThreadId, bot_id: BotId, title: Option<String>, created_at: Timestamp) -> Self {
        Self::from_parts(
            id,
            bot_id,
            title,
            None,
            DEFAULT_PRIORITY,
            ThreadStatus::Active,
            created_at,
        )
    }

    /// Construct a Thread with full M2 lifecycle, parent, and priority fields.
    #[allow(clippy::too_many_arguments)]
    pub fn from_parts(
        id: ThreadId,
        bot_id: BotId,
        title: Option<String>,
        parent_thread_id: Option<ThreadId>,
        priority: u8,
        status: ThreadStatus,
        created_at: Timestamp,
    ) -> Self {
        Self {
            id,
            bot_id,
            title,
            parent_thread_id,
            priority,
            status,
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

    /// Optional parent Thread for Subthreads; roots have `None`.
    pub fn parent_thread_id(&self) -> Option<&ThreadId> {
        self.parent_thread_id.as_ref()
    }

    /// Base priority in 0..=255 (0 highest).
    pub const fn priority(&self) -> u8 {
        self.priority
    }

    /// Current lifecycle status.
    pub const fn status(&self) -> ThreadStatus {
        self.status
    }

    /// Injected creation timestamp.
    pub const fn created_at(&self) -> Timestamp {
        self.created_at
    }

    /// Validate that a requested child priority is not higher than its parent.
    ///
    /// Priority 0 is highest and 255 is lowest, so a child may use the parent
    /// base priority or a lower priority (a numerically greater value in
    /// 0..=255); a numerically smaller value is rejected.
    pub fn validate_child_priority(parent_priority: u8, child_priority: u8) -> Result<(), String> {
        if child_priority < parent_priority {
            return Err(format!(
                "child priority {child_priority} must not be higher than parent priority {parent_priority}"
            ));
        }
        Ok(())
    }

    /// Resolve an optional child priority against the parent's base priority.
    ///
    /// `None` inherits the parent base priority. Explicit values must be in the
    /// 0..=255 range (guaranteed by `u8`) and must not be numerically smaller
    /// (higher priority) than the parent base; equality is allowed.
    pub fn resolve_child_priority(
        parent_priority: u8,
        requested_priority: Option<u8>,
    ) -> Result<u8, String> {
        let priority = requested_priority.unwrap_or(parent_priority);
        Self::validate_child_priority(parent_priority, priority)?;
        Ok(priority)
    }

    /// Return a copy with a different lifecycle status.
    pub fn with_status(mut self, status: ThreadStatus) -> Self {
        self.status = status;
        self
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

    #[test]
    fn m2_status_priority_and_parent_validation() {
        let bot_id = BotId::parse("bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("valid bot");
        let thread_id =
            ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("valid thread");
        let ts = Timestamp::from_unix_millis(1);
        let bot = Bot::with_priority(bot_id.clone(), None, 10, ts);
        assert_eq!(bot.priority(), 10);
        assert_eq!(bot.status(), BotStatus::Active);
        assert!(
            Thread::validate_child_priority(10, 10).is_ok(),
            "equal priority is allowed (not higher than parent)"
        );
        assert!(Thread::validate_child_priority(10, 20).is_ok());
        assert!(Thread::validate_child_priority(10, 9).is_err());
        assert_eq!(
            Thread::resolve_child_priority(10, None).expect("inherit"),
            10
        );
        assert_eq!(
            Thread::resolve_child_priority(10, Some(10)).expect("equal allowed"),
            10
        );
        assert_eq!(
            Thread::resolve_child_priority(10, Some(255)).expect("lower allowed"),
            255
        );
        assert!(Thread::resolve_child_priority(10, Some(9)).is_err());
        assert_eq!(
            Thread::resolve_child_priority(0, Some(0)).expect("bound min equal"),
            0
        );
        assert_eq!(
            Thread::resolve_child_priority(0, Some(255)).expect("bound max lower"),
            255
        );
        assert!(Thread::resolve_child_priority(255, Some(254)).is_err());
        let thread = Thread::from_parts(
            thread_id.clone(),
            bot_id,
            None,
            Some(thread_id.clone()),
            20,
            ThreadStatus::Terminated,
            ts,
        );
        assert_eq!(thread.parent_thread_id(), Some(&thread_id));
        assert_eq!(thread.priority(), 20);
        assert_eq!(thread.status(), ThreadStatus::Terminated);
        assert!(ThreadStatus::Active.can_transition_to(ThreadStatus::Terminated));
        assert!(ThreadStatus::Terminated.can_transition_to(ThreadStatus::Deleted));
        assert!(!ThreadStatus::Deleted.can_transition_to(ThreadStatus::Terminated));
    }
}
