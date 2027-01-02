//! Bot aggregate, lifecycle records, and bot-level event helpers.
//!
//! Spec: docs/architecture/kernel.md

use agos_domain::{
    BatchError, BotCreatedPayload, BotDeletedPayload, BotEventBatch, BotId, BotPluginRegistration,
    EventEnvelope, EventPayload, Timestamp,
};

/// Default base priority assigned to a newly created Bot (0 highest, 255 lowest).
pub const DEFAULT_BOT_PRIORITY: u8 = 128;

/// Monotonic Bot lifecycle status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BotStatus {
    /// Bot accepts new work and threads.
    Active,
    /// Bot is deleted; terminal and monotonic, never returns to `Active`.
    Deleted,
}

/// Persisted Bot lifecycle record used by kernel/storage restore.
#[derive(Debug, Clone, PartialEq)]
pub struct BotRecord {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Optional human-readable Bot name.
    pub name: Option<String>,
    /// Bot base priority in `0..=255` (0 highest, 255 lowest).
    pub priority: u8,
    /// Monotonic lifecycle status.
    pub status: BotStatus,
    /// Ordered active plugin registration records.
    pub plugins: Vec<BotPluginRegistration>,
}

impl BotRecord {
    /// Construct an active Bot record with the default priority.
    pub fn new(bot_id: BotId) -> Self {
        Self {
            bot_id,
            name: None,
            priority: DEFAULT_BOT_PRIORITY,
            status: BotStatus::Active,
            plugins: Vec::new(),
        }
    }

    /// Construct an active Bot record with an explicit profile.
    pub fn with_profile(bot_id: BotId, name: Option<String>, priority: u8) -> Self {
        Self {
            bot_id,
            name,
            priority,
            status: BotStatus::Active,
            plugins: Vec::new(),
        }
    }

    /// Attach ordered plugin registrations to this record.
    pub fn with_plugins(mut self, plugins: Vec<BotPluginRegistration>) -> Self {
        self.plugins = plugins;
        self
    }

    /// Delete the record monotonically.
    ///
    /// Returns `true` only for the `Active -> Deleted` transition; deleting an
    /// already-deleted record is an idempotent no-op returning `false`.
    pub fn delete(&mut self) -> bool {
        if self.status == BotStatus::Deleted {
            return false;
        }
        self.status = BotStatus::Deleted;
        true
    }

    /// Whether this record is deleted.
    pub fn is_deleted(&self) -> bool {
        self.status == BotStatus::Deleted
    }

    /// Build a `bot.created` event envelope for this record.
    pub fn created_event(&self, created_at: Timestamp) -> EventEnvelope {
        EventEnvelope::for_bot(
            self.bot_id.clone(),
            created_at,
            EventPayload::BotCreated(BotCreatedPayload {
                name: self.name.clone(),
                priority: self.priority,
                plugins: self.plugins.clone(),
            }),
        )
    }

    /// Build a `bot.plugin_registered` event envelope for this record.
    pub fn plugin_registered_event(
        &self,
        registration: &BotPluginRegistration,
        created_at: Timestamp,
    ) -> EventEnvelope {
        EventEnvelope::for_bot(
            self.bot_id.clone(),
            created_at,
            EventPayload::BotPluginRegistered(agos_domain::BotPluginRegisteredPayload {
                plugin_id: registration.plugin_id.clone(),
                version: registration.version,
                config: registration.config.clone(),
            }),
        )
    }

    /// Build a `bot.plugin_unregistered` event envelope for this record.
    pub fn plugin_unregistered_event(
        &self,
        plugin_id: agos_domain::PluginId,
        created_at: Timestamp,
    ) -> EventEnvelope {
        EventEnvelope::for_bot(
            self.bot_id.clone(),
            created_at,
            EventPayload::BotPluginUnregistered(agos_domain::BotPluginUnregisteredPayload {
                plugin_id,
            }),
        )
    }

    /// Build a `bot.deleted` event envelope for this record.
    pub fn deleted_event(&self, created_at: Timestamp, reason: Option<String>) -> EventEnvelope {
        EventEnvelope::for_bot(
            self.bot_id.clone(),
            created_at,
            EventPayload::BotDeleted(BotDeletedPayload { reason }),
        )
    }

    /// Build a single-event `BotEventBatch` carrying `bot.created`.
    pub fn created_batch(&self, created_at: Timestamp) -> Result<BotEventBatch, BatchError> {
        BotEventBatch::new(self.bot_id.clone(), vec![self.created_event(created_at)])
    }

    /// Build a single-event `BotEventBatch` carrying `bot.deleted`.
    pub fn deleted_batch(
        &self,
        created_at: Timestamp,
        reason: Option<String>,
    ) -> Result<BotEventBatch, BatchError> {
        BotEventBatch::new(
            self.bot_id.clone(),
            vec![self.deleted_event(created_at, reason)],
        )
    }
}

/// Bot aggregate: identity, base priority, plugin registrations, and monotonic lifecycle status.
#[derive(Debug, Clone, PartialEq)]
pub struct Bot {
    /// Persisted lifecycle record owned by this aggregate.
    record: BotRecord,
}

impl Bot {
    /// Create an active Bot with the default priority (`128`).
    pub fn new(bot_id: BotId) -> Self {
        Self {
            record: BotRecord::new(bot_id),
        }
    }

    /// Create an active Bot with an explicit name and priority.
    pub fn with_profile(bot_id: BotId, name: Option<String>, priority: u8) -> Self {
        Self {
            record: BotRecord::with_profile(bot_id, name, priority),
        }
    }

    /// Rehydrate the aggregate from a persisted record.
    pub fn from_record(record: BotRecord) -> Self {
        Self { record }
    }

    /// Borrow the Bot identifier.
    pub fn bot_id(&self) -> &BotId {
        &self.record.bot_id
    }

    /// Optional Bot name.
    pub fn name(&self) -> Option<&str> {
        self.record.name.as_deref()
    }

    /// Bot base priority in `0..=255` (0 highest, 255 lowest).
    pub fn priority(&self) -> u8 {
        self.record.priority
    }

    /// Current monotonic lifecycle status.
    pub fn status(&self) -> BotStatus {
        self.record.status
    }

    /// Ordered active plugin registration records.
    pub fn plugins(&self) -> &[BotPluginRegistration] {
        &self.record.plugins
    }

    /// Whether the Bot has been deleted.
    pub fn is_deleted(&self) -> bool {
        self.record.is_deleted()
    }

    /// Snapshot the persisted record shape.
    pub fn record(&self) -> BotRecord {
        self.record.clone()
    }

    /// Delete the Bot monotonically, returning whether a transition occurred.
    ///
    /// Repeated delete on an already-deleted Bot is an idempotent no-op.
    pub fn delete(&mut self) -> bool {
        self.record.delete()
    }

    /// Build a `bot.created` event envelope.
    pub fn created_event(&self, created_at: Timestamp) -> EventEnvelope {
        self.record.created_event(created_at)
    }

    /// Build a `bot.plugin_registered` event envelope.
    pub fn plugin_registered_event(
        &self,
        registration: &BotPluginRegistration,
        created_at: Timestamp,
    ) -> EventEnvelope {
        self.record
            .plugin_registered_event(registration, created_at)
    }

    /// Build a `bot.plugin_unregistered` event envelope.
    pub fn plugin_unregistered_event(
        &self,
        plugin_id: agos_domain::PluginId,
        created_at: Timestamp,
    ) -> EventEnvelope {
        self.record.plugin_unregistered_event(plugin_id, created_at)
    }

    /// Build a `bot.deleted` event envelope.
    pub fn deleted_event(&self, created_at: Timestamp, reason: Option<String>) -> EventEnvelope {
        self.record.deleted_event(created_at, reason)
    }

    /// Build a single-event `BotEventBatch` carrying `bot.created`.
    pub fn created_batch(&self, created_at: Timestamp) -> Result<BotEventBatch, BatchError> {
        self.record.created_batch(created_at)
    }

    /// Build a single-event `BotEventBatch` carrying `bot.deleted`.
    pub fn deleted_batch(
        &self,
        created_at: Timestamp,
        reason: Option<String>,
    ) -> Result<BotEventBatch, BatchError> {
        self.record.deleted_batch(created_at, reason)
    }
}

/// Build a single-event `BotEventBatch` carrying `bot.created` for a Bot id.
pub fn bot_created_batch(
    bot_id: BotId,
    name: Option<String>,
    priority: u8,
    created_at: Timestamp,
) -> Result<BotEventBatch, BatchError> {
    BotRecord::with_profile(bot_id, name, priority).created_batch(created_at)
}

/// Build a single-event `BotEventBatch` carrying `bot.deleted` for a Bot id.
pub fn bot_deleted_batch(
    bot_id: BotId,
    reason: Option<String>,
    created_at: Timestamp,
) -> Result<BotEventBatch, BatchError> {
    let event = EventEnvelope::for_bot(
        bot_id.clone(),
        created_at,
        EventPayload::BotDeleted(BotDeletedPayload { reason }),
    );
    BotEventBatch::new(bot_id, vec![event])
}
