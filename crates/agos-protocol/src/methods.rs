//! Versioned v0 method names and typed params/results.
//!
//! Spec: docs/architecture/protocol.md

use crate::wire::{
    BotDto, ContentBlockDto, ConversionError, MessageDto, ThreadDto, convert_client_block,
};
use agos_domain::{
    Bot, BotId, Message, MessageId, MessageSource, Provenance, SubscriptionId, Thread, ThreadId,
    Timestamp,
};
use serde::{Deserialize, Serialize};

/// Method name for `v0.bot.create`.
pub const METHOD_BOT_CREATE: &str = "v0.bot.create";
/// Method name for `v0.bot.get`.
pub const METHOD_BOT_GET: &str = "v0.bot.get";
/// Method name for `v0.thread.create`.
pub const METHOD_THREAD_CREATE: &str = "v0.thread.create";
/// Method name for `v0.thread.get`.
pub const METHOD_THREAD_GET: &str = "v0.thread.get";
/// Method name for `v0.thread.send`.
pub const METHOD_THREAD_SEND: &str = "v0.thread.send";
/// Method name for `v0.thread.subscribe`.
pub const METHOD_THREAD_SUBSCRIBE: &str = "v0.thread.subscribe";
/// Method name for `v0.thread.unsubscribe`.
pub const METHOD_THREAD_UNSUBSCRIBE: &str = "v0.thread.unsubscribe";
/// Notification method name for Thread events.
pub const METHOD_THREAD_EVENT: &str = "v0.thread.event";
/// Additive control notification method marking subscription replay completion.
pub const METHOD_THREAD_REPLAY_COMPLETE: &str = "v0.thread.replay_complete";

/// Parameters for `v0.bot.create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotCreateParams {
    /// Optional human-readable Bot name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl BotCreateParams {
    /// Convert create params into a domain Bot using Server-stamped id and timestamp.
    pub fn into_domain(self, bot_id: BotId, created_at: Timestamp) -> Bot {
        Bot::new(bot_id, self.name, created_at)
    }
}

/// Result for `v0.bot.create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotCreateResult {
    /// Created Bot.
    pub bot: BotDto,
}

/// Parameters for `v0.bot.get`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotGetParams {
    /// `bot_` identifier to look up.
    pub bot_id: String,
}

impl BotGetParams {
    /// Validate and convert the requested `bot_id` into a domain identifier.
    pub fn into_domain(self) -> Result<BotId, ConversionError> {
        BotId::parse(self.bot_id).map_err(|_| ConversionError::InvalidId {
            field: "params.bot_id",
        })
    }
}

/// Result for `v0.bot.get`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotGetResult {
    /// Found Bot.
    pub bot: BotDto,
}

/// Parameters for `v0.thread.create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadCreateParams {
    /// Owning `bot_` identifier.
    pub bot_id: String,
    /// Optional human-readable Thread title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

impl ThreadCreateParams {
    /// Convert create params into a domain Thread using Server-stamped id and timestamp.
    ///
    /// The owning `bot_id` is validated and mapped to `params.bot_id` on error.
    pub fn into_domain(
        self,
        thread_id: ThreadId,
        created_at: Timestamp,
    ) -> Result<Thread, ConversionError> {
        let bot_id = BotId::parse(self.bot_id).map_err(|_| ConversionError::InvalidId {
            field: "params.bot_id",
        })?;
        Ok(Thread::new(thread_id, bot_id, self.title, created_at))
    }
}

/// Result for `v0.thread.create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadCreateResult {
    /// Created Thread.
    pub thread: ThreadDto,
}

/// Parameters for `v0.thread.get`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadGetParams {
    /// `thr_` identifier to look up.
    pub thread_id: String,
}

impl ThreadGetParams {
    /// Validate and convert the requested `thread_id` into a domain identifier.
    pub fn into_domain(self) -> Result<ThreadId, ConversionError> {
        ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
            field: "params.thread_id",
        })
    }
}

/// Result for `v0.thread.get`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadGetResult {
    /// Found Thread.
    pub thread: ThreadDto,
    /// Committed Thread history messages in canonical order.
    pub messages: Vec<MessageDto>,
}

/// Parameters for `v0.thread.send`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSendParams {
    /// Target `thr_` identifier.
    pub thread_id: String,
    /// Client text content blocks; each block must omit provenance.
    pub content: Vec<ContentBlockDto>,
    /// Wake the Thread on delivery; defaults to `true` when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake: Option<bool>,
    /// Deduplication key; when omitted the Server uses the new Message id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_key: Option<String>,
}

impl ThreadSendParams {
    /// Convert client send params into a domain Message, stamping server-owned fields.
    ///
    /// Client content blocks must not carry provenance. `wake` defaults to `true`
    /// and `dedup_key` defaults to the new Message id when omitted.
    pub fn into_domain(
        self,
        message_id: MessageId,
        source: MessageSource,
        provenance: Provenance,
        created_at: Timestamp,
    ) -> Result<Message, ConversionError> {
        let thread_id =
            ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
                field: "params.thread_id",
            })?;
        let mut content = Vec::with_capacity(self.content.len());
        for (block_index, block) in self.content.into_iter().enumerate() {
            content.push(convert_client_block(block, block_index, &provenance)?);
        }
        let wake = self.wake.unwrap_or(true);
        let dedup_key = self
            .dedup_key
            .unwrap_or_else(|| message_id.as_str().to_owned());
        Ok(Message::new(
            message_id, thread_id, source, content, wake, dedup_key, created_at,
        ))
    }
}

/// Result for `v0.thread.send`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSendResult {
    /// Accepted or deduplicated Message.
    pub message: MessageDto,
    /// True when an existing `(thread_id, dedup_key)` matched and no new Message was added.
    pub deduplicated: bool,
}

/// Parameters for `v0.thread.subscribe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSubscribeParams {
    /// Thread to subscribe to.
    pub thread_id: String,
    /// Replay events with global `seq` strictly greater than this value first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_seq: Option<u64>,
}

impl ThreadSubscribeParams {
    /// Validate the target Thread and return it with the optional replay cursor.
    pub fn into_domain(self) -> Result<(ThreadId, Option<u64>), ConversionError> {
        let thread_id =
            ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
                field: "params.thread_id",
            })?;
        Ok((thread_id, self.after_seq))
    }
}

/// Result for `v0.thread.subscribe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSubscribeResult {
    /// `subscription_` identifier for the active subscription.
    pub subscription_id: String,
    /// Thread the subscription is attached to.
    pub thread_id: String,
    /// Global `seq` snapshot cursor at subscription registration time.
    pub cursor: u64,
}

impl ThreadSubscribeResult {
    /// Validate and convert the subscription identifiers and cursor.
    pub fn into_domain(self) -> Result<(SubscriptionId, ThreadId, u64), ConversionError> {
        let subscription_id = SubscriptionId::parse(self.subscription_id).map_err(|_| {
            ConversionError::InvalidId {
                field: "result.subscription_id",
            }
        })?;
        let thread_id =
            ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
                field: "result.thread_id",
            })?;
        Ok((subscription_id, thread_id, self.cursor))
    }
}

/// Parameters for `v0.thread.unsubscribe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadUnsubscribeParams {
    /// `subscription_` identifier to cancel on the current connection.
    pub subscription_id: String,
}

impl ThreadUnsubscribeParams {
    /// Validate and convert `subscription_id` into a domain subscription identifier.
    pub fn into_domain(self) -> Result<SubscriptionId, ConversionError> {
        SubscriptionId::parse(self.subscription_id).map_err(|_| ConversionError::InvalidId {
            field: "params.subscription_id",
        })
    }
}

/// Result for `v0.thread.unsubscribe` (empty JSON object).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadUnsubscribeResult {}

/// Convert a wire `ThreadSendResult` to its domain Message.
pub fn send_result_message(result: ThreadSendResult) -> Result<Message, ConversionError> {
    Message::try_from(result.message)
}
