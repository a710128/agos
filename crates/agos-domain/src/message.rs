//! Canonical message, source, content block, and provenance types.
//!
//! Spec: docs/architecture/threads.md

use crate::id::{MessageId, ThreadId};
use crate::timestamp::Timestamp;

/// Origin of a Message.
///
/// Every Message carries a source; system-injected content cannot appear as an
/// ordinary user message without an explicit source.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MessageSource {
    /// A message authored by the user.
    User,
    /// A message submitted by a named client.
    Client {
        /// Stable client identifier.
        client_id: String,
    },
    /// A message produced by a model driver.
    Model,
    /// A message produced by a tool.
    Tool {
        /// Tool name.
        name: String,
    },
    /// A message produced by the memory subsystem.
    Memory,
    /// A message produced by a timer.
    Timer {
        /// Stable timer identifier.
        timer_id: String,
    },
    /// A message delivered by a webhook.
    Webhook {
        /// Stable webhook identifier.
        webhook_id: String,
    },
    /// A message produced by a subthread.
    Subthread {
        /// Thread that produced the result.
        thread_id: ThreadId,
    },
}

/// Per-content-block origin metadata.
///
/// Every [`ContentBlock`] must carry a provenance value. This is where writer
/// identity and model driver metadata live.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Provenance {
    /// Written directly by the user.
    User,
    /// Written on behalf of a named client.
    Client {
        /// Stable client identifier.
        client_id: String,
    },
    /// Produced by a model driver.
    Model {
        /// Driver type, for example `mock`.
        driver: String,
        /// Model or script identifier within the driver.
        model: String,
    },
    /// Produced by a tool.
    Tool {
        /// Tool name.
        name: String,
    },
    /// Produced by the memory subsystem.
    Memory,
    /// Produced by a timer.
    Timer {
        /// Stable timer identifier.
        timer_id: String,
    },
    /// Produced by a webhook.
    Webhook {
        /// Stable webhook identifier.
        webhook_id: String,
    },
    /// Produced by a subthread.
    Subthread {
        /// Thread that produced the content.
        thread_id: ThreadId,
    },
    /// Injected by kernel/system machinery.
    System,
}

/// A block of message content in the canonical internal format.
///
/// M1 supports only text blocks. The enum is non-exhaustive so later content
/// block kinds can be added additively; every block variant carries mandatory
/// [`Provenance`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ContentBlock {
    /// A text content block.
    Text {
        /// UTF-8 text payload.
        text: String,
        /// Mandatory origin metadata for this block.
        provenance: Provenance,
    },
}

impl ContentBlock {
    /// Construct a text block with its mandatory provenance.
    pub fn text(text: impl Into<String>, provenance: Provenance) -> Self {
        Self::Text {
            text: text.into(),
            provenance,
        }
    }

    /// Borrow the block's provenance.
    pub fn provenance(&self) -> &Provenance {
        match self {
            Self::Text { provenance, .. } => provenance,
        }
    }

    /// Borrow text content when this is a text block.
    pub fn text_content(&self) -> Option<&str> {
        match self {
            Self::Text { text, .. } => Some(text),
        }
    }
}

/// A canonical Message delivered to a Thread inbox or stored in thread history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    id: MessageId,
    thread_id: ThreadId,
    source: MessageSource,
    content: Vec<ContentBlock>,
    wake: bool,
    dedup_key: String,
    created_at: Timestamp,
}

impl Message {
    /// Construct a Message from validated domain parts.
    pub fn new(
        id: MessageId,
        thread_id: ThreadId,
        source: MessageSource,
        content: Vec<ContentBlock>,
        wake: bool,
        dedup_key: impl Into<String>,
        created_at: Timestamp,
    ) -> Self {
        Self {
            id,
            thread_id,
            source,
            content,
            wake,
            dedup_key: dedup_key.into(),
            created_at,
        }
    }

    /// Unique Message identifier.
    pub fn id(&self) -> &MessageId {
        &self.id
    }

    /// Target Thread identifier.
    pub fn thread_id(&self) -> &ThreadId {
        &self.thread_id
    }

    /// Mandatory Message source.
    pub fn source(&self) -> &MessageSource {
        &self.source
    }

    /// Message content blocks, each carrying provenance.
    pub fn content(&self) -> &[ContentBlock] {
        &self.content
    }

    /// Whether delivery wakes the target Thread.
    pub fn wake(&self) -> bool {
        self.wake
    }

    /// Deduplication key within the target Thread; may be empty.
    pub fn dedup_key(&self) -> &str {
        &self.dedup_key
    }

    /// Injected creation timestamp.
    pub fn created_at(&self) -> Timestamp {
        self.created_at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_bot_thread() -> ThreadId {
        ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("valid thread id")
    }

    fn valid_message_id() -> MessageId {
        MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("valid message id")
    }

    #[test]
    fn inv_thread_7_content_blocks_require_provenance_and_messages_require_source() {
        // INV-THREAD-7: every content block carries provenance and every Message
        // carries source; M1 only provides the text content block kind.
        let provenance = Provenance::Model {
            driver: "mock".to_owned(),
            model: "script-1".to_owned(),
        };
        let block = ContentBlock::text("hello", provenance.clone());

        assert_eq!(block.provenance(), &provenance);
        assert_eq!(block.text_content(), Some("hello"));
        assert!(matches!(block, ContentBlock::Text { .. }));

        let message = Message::new(
            valid_message_id(),
            valid_bot_thread(),
            MessageSource::Model,
            vec![block],
            true,
            "dedup-1",
            Timestamp::from_unix_millis(42),
        );

        assert_eq!(message.source(), &MessageSource::Model);
        assert_eq!(message.content().len(), 1);
        assert_eq!(message.content()[0].provenance(), &provenance);
        assert_eq!(message.dedup_key(), "dedup-1");
        assert!(message.wake());
        assert_eq!(message.created_at(), Timestamp::from_unix_millis(42));
    }

    #[test]
    fn message_source_and_provenance_keep_distinct_identifiers() {
        let thread_id = valid_bot_thread();
        let source = MessageSource::Subthread {
            thread_id: thread_id.clone(),
        };
        let provenance = Provenance::Model {
            driver: "mock".to_owned(),
            model: "script-abc".to_owned(),
        };
        let block = ContentBlock::text("result", provenance.clone());

        assert_eq!(
            source,
            MessageSource::Subthread {
                thread_id: thread_id.clone()
            }
        );
        assert_eq!(block.provenance(), &provenance);
        assert_eq!(
            format!("{provenance:?}"),
            "Model { driver: \"mock\", model: \"script-abc\" }"
        );
    }
}
