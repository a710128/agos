//! Durable inbox item types shared by storage and kernel layers.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/persistence.md

use crate::id::MessageId;
use crate::message::{ContentBlock, MessageSource};
use crate::timestamp::Timestamp;

/// Supported M2 inbox item types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InboxItemType {
    /// Input originally submitted by a user/client.
    User,
    /// Kernel-generated synthetic input such as job notifications or restarts.
    Synthetic,
}

impl InboxItemType {
    /// Canonical wire and event string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Synthetic => "synthetic",
        }
    }

    /// Parse a canonical item type string, rejecting unsupported future types in M2.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "user" => Ok(Self::User),
            "synthetic" => Ok(Self::Synthetic),
            other => Err(format!("unsupported inbox item type {other:?}")),
        }
    }
}

/// Delivery mode for an inbox item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeliveryMode {
    /// Steer input is promoted at the next safe Step boundary as a batch.
    Steer,
    /// Queue input is promoted one at a time in FIFO order after continuation ends.
    Queue,
}

impl DeliveryMode {
    /// Canonical wire and event string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Steer => "steer",
            Self::Queue => "queue",
        }
    }

    /// Parse a delivery mode string.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "steer" => Ok(Self::Steer),
            "queue" => Ok(Self::Queue),
            other => Err(format!("unsupported delivery mode {other:?}")),
        }
    }
}

/// A durable inbox item awaiting delivery to a Thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboxItem {
    /// Message identifier allocated to the item; becomes the delivered Message id.
    pub id: MessageId,
    /// Authoritative user/synthetic classification.
    pub item_type: InboxItemType,
    /// Steer or queue delivery mode.
    pub delivery: DeliveryMode,
    /// Whether delivery wakes the Thread; does not affect persistence.
    pub wake: bool,
    /// Source stamped on the future canonical Message.
    pub source: MessageSource,
    /// Content blocks, each carrying mandatory provenance.
    pub content: Vec<ContentBlock>,
    /// Deduplication key within the target Thread.
    pub dedup_key: String,
    /// Optional JSON metadata encoded as canonical JSON text.
    pub metadata: Option<String>,
    /// Injected creation timestamp.
    pub created_at: Timestamp,
}

impl InboxItem {
    /// Construct a validated inbox item from domain parts.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: MessageId,
        item_type: InboxItemType,
        delivery: DeliveryMode,
        wake: bool,
        source: MessageSource,
        content: Vec<ContentBlock>,
        dedup_key: impl Into<String>,
        metadata: Option<String>,
        created_at: Timestamp,
    ) -> Self {
        Self {
            id,
            item_type,
            delivery,
            wake,
            source,
            content,
            dedup_key: dedup_key.into(),
            metadata,
            created_at,
        }
    }
}
