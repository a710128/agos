//! Versioned v0 method names and typed params/results.
//!
//! Spec: docs/architecture/protocol.md

use crate::wire::{
    BotDto, ContentBlockDto, ConversionError, DeliveryModeDto, InboxItemDto, MessageDto,
    SchedulerMetricsDto, ThreadDto, convert_client_block,
};
use agos_domain::{
    Bot, BotId, DeliveryMode, Message, MessageId, MessageSource, Provenance, SubscriptionId,
    Thread, ThreadId, Timestamp,
};
use serde::{Deserialize, Serialize};

/// Method name for `v0.bot.create`.
pub const METHOD_BOT_CREATE: &str = "v0.bot.create";
/// Method name for `v0.bot.get`.
pub const METHOD_BOT_GET: &str = "v0.bot.get";
/// Method name for `v0.bot.delete`.
pub const METHOD_BOT_DELETE: &str = "v0.bot.delete";
/// Method name for `v0.thread.create`.
pub const METHOD_THREAD_CREATE: &str = "v0.thread.create";
/// Method name for `v0.thread.get`.
pub const METHOD_THREAD_GET: &str = "v0.thread.get";
/// Method name for `v0.thread.send`.
pub const METHOD_THREAD_SEND: &str = "v0.thread.send";
/// Method name for `v0.thread.terminate`.
pub const METHOD_THREAD_TERMINATE: &str = "v0.thread.terminate";
/// Method name for `v0.thread.delete`.
pub const METHOD_THREAD_DELETE: &str = "v0.thread.delete";
/// Method name for `v0.thread.interrupt`.
pub const METHOD_THREAD_INTERRUPT: &str = "v0.thread.interrupt";
/// Method name for `v0.thread.background`.
pub const METHOD_THREAD_BACKGROUND: &str = "v0.thread.background";
/// Method name for `v0.thread.inbox`.
pub const METHOD_THREAD_INBOX: &str = "v0.thread.inbox";
/// Method name for `v0.thread.inbox.cancel`.
pub const METHOD_THREAD_INBOX_CANCEL: &str = "v0.thread.inbox.cancel";
/// Method name for `v0.thread.inbox.steer`.
pub const METHOD_THREAD_INBOX_STEER: &str = "v0.thread.inbox.steer";
/// Method name for `v0.thread.inbox.queue`.
pub const METHOD_THREAD_INBOX_QUEUE: &str = "v0.thread.inbox.queue";
/// Method name for `v0.thread.subscribe`.
pub const METHOD_THREAD_SUBSCRIBE: &str = "v0.thread.subscribe";
/// Method name for `v0.thread.unsubscribe`.
pub const METHOD_THREAD_UNSUBSCRIBE: &str = "v0.thread.unsubscribe";
/// Method name for `v0.scheduler.metrics`.
pub const METHOD_SCHEDULER_METRICS: &str = "v0.scheduler.metrics";
/// Notification method name for Thread events.
pub const METHOD_THREAD_EVENT: &str = "v0.thread.event";

/// Parameters for `v0.bot.create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotCreateParams {
    /// Optional human-readable Bot name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Optional priority in `0..=255` (0 highest); defaults to 128.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<u8>,
}

impl BotCreateParams {
    /// Convert create params into a domain Bot using Server-stamped id and timestamp.
    pub fn into_domain(self, bot_id: BotId, created_at: Timestamp) -> Bot {
        match self.priority {
            Some(priority) => Bot::with_priority(bot_id, self.name, priority, created_at),
            None => Bot::new(bot_id, self.name, created_at),
        }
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

/// Parameters for `v0.bot.delete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotDeleteParams {
    /// `bot_` identifier to delete.
    pub bot_id: String,
}

impl BotDeleteParams {
    /// Validate and convert `bot_id` into a domain identifier.
    pub fn into_domain(self) -> Result<BotId, ConversionError> {
        BotId::parse(self.bot_id).map_err(|_| ConversionError::InvalidId {
            field: "params.bot_id",
        })
    }
}

/// Result for `v0.bot.delete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotDeleteResult {
    /// Threads that actually transitioned to a new terminal state, in tombstone order.
    pub affected_thread_ids: Vec<String>,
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
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThreadGetResult {
    /// Found Thread.
    pub thread: ThreadDto,
    /// Committed Thread history messages in canonical order.
    pub messages: Vec<MessageDto>,
}

/// Parameters for `v0.thread.terminate`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadTerminateParams {
    /// Target `thr_` identifier.
    pub thread_id: String,
}

impl ThreadTerminateParams {
    /// Validate and convert `thread_id` into a domain identifier.
    pub fn into_domain(self) -> Result<ThreadId, ConversionError> {
        ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
            field: "params.thread_id",
        })
    }
}

/// Result for `v0.thread.terminate`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadTerminateResult {
    /// Threads that actually transitioned to a new terminal state, in tombstone order.
    pub affected_thread_ids: Vec<String>,
}

/// Parameters for `v0.thread.delete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadDeleteParams {
    /// Target `thr_` identifier.
    pub thread_id: String,
}

impl ThreadDeleteParams {
    /// Validate and convert `thread_id` into a domain identifier.
    pub fn into_domain(self) -> Result<ThreadId, ConversionError> {
        ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
            field: "params.thread_id",
        })
    }
}

/// Result for `v0.thread.delete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadDeleteResult {
    /// Threads that actually transitioned to a new terminal state, in tombstone order.
    pub affected_thread_ids: Vec<String>,
}

/// Parameters for `v0.thread.interrupt`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInterruptParams {
    /// Target `thr_` identifier.
    pub thread_id: String,
    /// Resume only when promotable steer/control input exists; defaults to false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<bool>,
}

impl ThreadInterruptParams {
    /// Validate and convert `thread_id` into a domain identifier.
    pub fn into_domain(self) -> Result<ThreadId, ConversionError> {
        ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
            field: "params.thread_id",
        })
    }

    /// Whether the caller requested resumption after interruption.
    pub fn resume(&self) -> bool {
        self.resume.unwrap_or(false)
    }
}

/// Result for `v0.thread.interrupt`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInterruptResult {
    /// True when active work/intents were cancelled; false for an idempotent no-op.
    pub interrupted: bool,
}

/// Parameters for `v0.thread.background`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadBackgroundParams {
    /// Target `thr_` identifier.
    pub thread_id: String,
}

impl ThreadBackgroundParams {
    /// Validate and convert `thread_id` into a domain identifier.
    pub fn into_domain(self) -> Result<ThreadId, ConversionError> {
        ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
            field: "params.thread_id",
        })
    }
}

/// Result for `v0.thread.background`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadBackgroundResult {
    /// Backgrounded Job identifiers (origin `call_` ids) in start/blocking order.
    pub backgrounded_job_ids: Vec<String>,
}

/// Parameters for `v0.thread.inbox`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxParams {
    /// Target `thr_` identifier.
    pub thread_id: String,
}

impl ThreadInboxParams {
    /// Validate and convert `thread_id` into a domain identifier.
    pub fn into_domain(self) -> Result<ThreadId, ConversionError> {
        ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
            field: "params.thread_id",
        })
    }
}

/// Result for `v0.thread.inbox`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThreadInboxResult {
    /// Pending inbox items in enqueue order (tombstone read-only preserved).
    pub items: Vec<InboxItemDto>,
}

/// Parameters for `v0.thread.inbox.cancel`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxCancelParams {
    /// Target `thr_` identifier.
    pub thread_id: String,
    /// Pending `msg_` identifier to cancel.
    pub inbox_id: String,
}

impl ThreadInboxCancelParams {
    /// Validate and convert both identifiers.
    pub fn into_domain(self) -> Result<(ThreadId, MessageId), ConversionError> {
        into_thread_inbox_ids(self.thread_id, self.inbox_id)
    }
}

/// Result for `v0.thread.inbox.cancel` (empty JSON object).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxCancelResult {}

/// Parameters for `v0.thread.inbox.steer`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxSteerParams {
    /// Target `thr_` identifier.
    pub thread_id: String,
    /// Pending `msg_` identifier to switch to steer.
    pub inbox_id: String,
}

impl ThreadInboxSteerParams {
    /// Validate and convert both identifiers.
    pub fn into_domain(self) -> Result<(ThreadId, MessageId), ConversionError> {
        into_thread_inbox_ids(self.thread_id, self.inbox_id)
    }
}

/// Result for `v0.thread.inbox.steer` (empty JSON object).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxSteerResult {}

/// Parameters for `v0.thread.inbox.queue`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxQueueParams {
    /// Target `thr_` identifier.
    pub thread_id: String,
    /// Pending `msg_` identifier to switch to queue.
    pub inbox_id: String,
}

impl ThreadInboxQueueParams {
    /// Validate and convert both identifiers.
    pub fn into_domain(self) -> Result<(ThreadId, MessageId), ConversionError> {
        into_thread_inbox_ids(self.thread_id, self.inbox_id)
    }
}

/// Result for `v0.thread.inbox.queue` (empty JSON object).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxQueueResult {}

fn into_thread_inbox_ids(
    thread_id: String,
    inbox_id: String,
) -> Result<(ThreadId, MessageId), ConversionError> {
    let thread_id = ThreadId::parse(thread_id).map_err(|_| ConversionError::InvalidId {
        field: "params.thread_id",
    })?;
    let inbox_id = MessageId::parse(inbox_id).map_err(|_| ConversionError::InvalidId {
        field: "params.inbox_id",
    })?;
    Ok((thread_id, inbox_id))
}

/// Parameters for `v0.thread.send`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSendParams {
    /// Target `thr_` identifier.
    pub thread_id: String,
    /// Client text content blocks; each block must omit provenance.
    pub content: Vec<ContentBlockDto>,
    /// Delivery mode (`steer` default or `queue`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryModeDto>,
    /// Wake the Thread on delivery; defaults to `true` when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake: Option<bool>,
    /// Deduplication key; when omitted the Server uses the new Message id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_key: Option<String>,
}

impl ThreadSendParams {
    /// Resolve the delivery mode, defaulting to `steer`.
    pub fn delivery_mode(&self) -> DeliveryMode {
        self.delivery
            .map(DeliveryMode::from)
            .unwrap_or(DeliveryMode::Steer)
    }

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
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThreadSendResult {
    /// Accepted or deduplicated Message.
    pub message: MessageDto,
    /// True when an existing `(thread_id, dedup_key)` matched and no new Message was added.
    pub deduplicated: bool,
}

/// Parameters for `v0.thread.subscribe` (volatile live stream only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSubscribeParams {
    /// Thread to subscribe to.
    pub thread_id: String,
}

impl ThreadSubscribeParams {
    /// Validate the target Thread identifier.
    pub fn into_domain(self) -> Result<ThreadId, ConversionError> {
        ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
            field: "params.thread_id",
        })
    }
}

/// Result for `v0.thread.subscribe` (no cursor/replay state).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSubscribeResult {
    /// `subscription_` identifier for the active subscription.
    pub subscription_id: String,
    /// Thread the subscription is attached to.
    pub thread_id: String,
}

impl ThreadSubscribeResult {
    /// Validate and convert the subscription identifiers.
    pub fn into_domain(self) -> Result<(SubscriptionId, ThreadId), ConversionError> {
        let subscription_id = SubscriptionId::parse(self.subscription_id).map_err(|_| {
            ConversionError::InvalidId {
                field: "result.subscription_id",
            }
        })?;
        let thread_id =
            ThreadId::parse(self.thread_id).map_err(|_| ConversionError::InvalidId {
                field: "result.thread_id",
            })?;
        Ok((subscription_id, thread_id))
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

/// Parameters for `v0.scheduler.metrics` (empty JSON object).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulerMetricsParams {}

/// Result type alias for `v0.scheduler.metrics`.
pub type SchedulerMetricsResult = SchedulerMetricsDto;

/// Convert a wire `ThreadSendResult` to its domain Message.
pub fn send_result_message(result: ThreadSendResult) -> Result<Message, ConversionError> {
    Message::try_from(result.message)
}
