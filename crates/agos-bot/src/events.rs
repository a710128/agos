//! Bot lifecycle domain event generation and observer port.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md
//!
//! Bot global events (`bot.created`/`bot.deleted`) are generated here with
//! shared domain payload types. Persistence remains an injected observer port:
//! the kernel wires it to best-effort asynchronous storage writes without
//! blocking Bot operations or exposing storage types to `agos-bot`.

use agos_domain::events::{BotCreatedPayload, BotDeletedPayload, EventKind, EventPayload};
use agos_domain::{Bot, BotId, Timestamp};
use serde_json::Value;

/// One Bot global domain event ready for host persistence/subscription wiring.
#[derive(Debug, Clone, PartialEq)]
pub struct BotLifecycleEvent {
    /// Shared domain event payload (also determines the event kind).
    pub payload: EventPayload,
    /// Bot the event belongs to.
    pub bot_id: BotId,
    /// Injected event timestamp.
    pub created_at: Timestamp,
}

impl BotLifecycleEvent {
    /// Build the `bot.created` event for a newly created Bot.
    pub fn created(bot: &Bot) -> Self {
        Self {
            payload: EventPayload::BotCreated(BotCreatedPayload {
                name: bot.name().map(str::to_owned),
                priority: bot.priority(),
            }),
            bot_id: bot.id().clone(),
            created_at: bot.created_at(),
        }
    }

    /// Build the `bot.deleted` event for a Bot deletion tombstone.
    pub fn deleted(bot_id: BotId, created_at: Timestamp, reason: Option<String>) -> Self {
        Self {
            payload: EventPayload::BotDeleted(BotDeletedPayload { reason }),
            bot_id,
            created_at,
        }
    }

    /// Shared domain event kind.
    pub fn kind(&self) -> EventKind {
        self.payload.kind()
    }

    /// Serialize the typed domain payload into its JSON event payload shape.
    pub fn payload_json(&self) -> Value {
        serde_json::to_value(&self.payload).unwrap_or(Value::Null)
    }
}

/// Port receiving Bot lifecycle events for asynchronous best-effort wiring.
pub trait BotLifecycleObserver: Send + Sync {
    /// Observe one Bot global event in deterministic operation order.
    fn observe(&self, event: &BotLifecycleEvent);
}

/// No-op observer useful for isolated Bot memory tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopBotLifecycleObserver;

impl BotLifecycleObserver for NoopBotLifecycleObserver {
    fn observe(&self, _event: &BotLifecycleEvent) {}
}
