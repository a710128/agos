//! Storage-side event log records, query types, and new-event input.
//!
//! Spec: docs/architecture/persistence.md
//!
//! Shared event kinds, envelope fields, and payload schemas belong to
//! `agos-domain`. Storage alone adds its internal global `seq` order column and
//! persisted JSON representation in [`StoredEvent`].

use crate::error::StorageError;
use agos_domain::{BotId, CopiedFrom, EventKind, ThreadId, Timestamp};
use serde_json::Value;

/// A committed event record read from the global event log.
///
/// `seq` is storage's internal monotonically increasing global sequence and is
/// never part of the domain event envelope or exposed to protocol clients.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEvent {
    /// Storage-internal globally increasing sequence number.
    pub seq: u64,
    /// Shared domain event kind discriminator.
    pub kind: EventKind,
    /// Bot the event belongs to.
    pub bot_id: BotId,
    /// Thread the event belongs to, when applicable.
    pub thread_id: Option<ThreadId>,
    /// Persisted event payload JSON.
    pub payload: Value,
    /// Injected event timestamp.
    pub created_at: Timestamp,
    /// Fork source marker for copied historical events.
    pub copied_from: Option<CopiedFrom>,
}

/// A new event to append to the global log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEvent {
    /// Shared domain event kind discriminator.
    pub kind: EventKind,
    /// Bot the event belongs to.
    pub bot_id: BotId,
    /// Thread the event belongs to, when applicable.
    pub thread_id: Option<ThreadId>,
    /// Event-specific payload JSON.
    pub payload: Value,
    /// Injected event timestamp.
    pub created_at: Timestamp,
    /// Fork source marker for copied historical events.
    pub copied_from: Option<CopiedFrom>,
}

impl NewEvent {
    /// Construct a new event from its envelope fields and payload.
    pub fn new(
        kind: EventKind,
        bot_id: BotId,
        thread_id: Option<ThreadId>,
        payload: Value,
        created_at: Timestamp,
    ) -> Self {
        Self {
            kind,
            bot_id,
            thread_id,
            payload,
            created_at,
            copied_from: None,
        }
    }

    /// Attach a fork source marker.
    pub fn with_copied_from(mut self, copied_from: CopiedFrom) -> Self {
        self.copied_from = Some(copied_from);
        self
    }
}

/// Filter and pagination options for reading the event log.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventQuery {
    /// Restrict to events for this Bot.
    pub bot_id: Option<BotId>,
    /// Restrict to events for this Thread.
    pub thread_id: Option<ThreadId>,
    /// Internal storage pagination: return events whose storage-internal global
    /// `seq` is strictly greater than this value (not a protocol cursor).
    pub after_seq: Option<u64>,
    /// Maximum number of events to return.
    pub limit: Option<usize>,
}

/// Parse a stored event kind string into the shared domain discriminator.
pub(crate) fn parse_event_kind(value: &str) -> Result<EventKind, StorageError> {
    EventKind::parse(value).map_err(StorageError::InvalidEvent)
}
