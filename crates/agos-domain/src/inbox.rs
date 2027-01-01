//! Durable inbox item types and delivery modes.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/persistence.md

use crate::id::MessageId;
use crate::json::JsonValue;
use crate::message::{ContentBlock, MessageSource};
use crate::timestamp::Timestamp;
use serde::{Deserialize, Serialize};

/// Authoritative inbox item and delivered-message classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemType {
    /// Input originally submitted by a user or client.
    User,
    /// Kernel-generated synthetic input such as job notifications or restarts.
    Synthetic,
}

/// Delivery mode for a pending inbox item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    /// Steer input is promoted at the next safe Step boundary as a batch.
    Steer,
    /// Queue input is promoted one at a time in FIFO order.
    Queue,
}

/// A durable inbox item awaiting delivery to a Thread.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InboxItem {
    /// Message identifier allocated to the item; becomes the delivered Message id.
    pub id: MessageId,
    /// Authoritative user/synthetic classification.
    #[serde(rename = "type")]
    pub item_type: ItemType,
    /// Steer or queue delivery mode.
    pub delivery: Delivery,
    /// Whether delivery wakes the Thread; does not affect persistence.
    pub wake: bool,
    /// Source stamped on the future canonical Message.
    pub source: MessageSource,
    /// Content blocks, each carrying mandatory provenance.
    pub content: Vec<ContentBlock>,
    /// Deduplication key within the target Thread.
    pub dedup_key: String,
    /// Optional arbitrary JSON metadata carried onto the delivered Message.
    pub metadata: Option<JsonValue>,
    /// Injected creation timestamp.
    pub created_at: Timestamp,
}

impl InboxItem {
    /// Construct an inbox item without metadata.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: MessageId,
        item_type: ItemType,
        delivery: Delivery,
        wake: bool,
        source: MessageSource,
        content: Vec<ContentBlock>,
        dedup_key: impl Into<String>,
        created_at: Timestamp,
    ) -> Self {
        Self::from_parts(
            id, item_type, delivery, wake, source, content, dedup_key, None, created_at,
        )
    }

    /// Construct an inbox item with all fields.
    #[allow(clippy::too_many_arguments)]
    pub fn from_parts(
        id: MessageId,
        item_type: ItemType,
        delivery: Delivery,
        wake: bool,
        source: MessageSource,
        content: Vec<ContentBlock>,
        dedup_key: impl Into<String>,
        metadata: Option<JsonValue>,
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

    /// Return a copy with optional metadata.
    pub fn with_metadata(mut self, metadata: Option<JsonValue>) -> Self {
        self.metadata = metadata;
        self
    }
}
