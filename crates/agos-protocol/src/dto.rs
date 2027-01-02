//! Wire parameter and result DTOs for the v0 method table.
//!
//! Spec: docs/architecture/protocol.md

use agos_domain::{
    BotId, ContentBlock, Delivery, InboxItem, JsonValue, Message, MessageId, MessageSource,
    SubscriptionId, ThreadId, ToolCallId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Default Bot priority when `v0.bot.create` omits `priority`.
pub const DEFAULT_BOT_PRIORITY: u8 = 128;

/// Synthetic hint marker used for forked thread instructions.
pub const FORKED_HINT_MARKER: &str = "<agos_forked>";

/// Method name of server-pushed thread event notifications.
pub const THREAD_EVENT_METHOD: &str = "v0.thread.event";

/// Public Bot projection returned by Bot methods.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotInfo {
    /// Bot identifier.
    pub bot_id: BotId,
    /// Optional Bot name.
    #[serde(default)]
    pub name: Option<String>,
    /// Bot priority in `0..=255` (0 highest).
    pub priority: u8,
}

/// Parameters for `v0.bot.create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotCreateParams {
    /// Optional Bot name.
    #[serde(default)]
    pub name: Option<String>,
    /// Optional explicit priority; defaults to [`DEFAULT_BOT_PRIORITY`].
    #[serde(default)]
    pub priority: Option<u8>,
}

impl BotCreateParams {
    /// Resolve the effective Bot priority.
    pub fn resolved_priority(&self) -> u8 {
        self.priority.unwrap_or(DEFAULT_BOT_PRIORITY)
    }
}

/// Result for `v0.bot.create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotCreateResult {
    /// Created Bot projection.
    pub bot: BotInfo,
}

/// Parameters for `v0.bot.get`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotGetParams {
    /// Target Bot identifier.
    pub bot_id: BotId,
}

/// Result for `v0.bot.get`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotGetResult {
    /// Bot projection.
    pub bot: BotInfo,
}

/// Parameters for `v0.bot.delete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotDeleteParams {
    /// Target Bot identifier.
    pub bot_id: BotId,
}

/// Empty result for `v0.bot.delete`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotDeleteResult {}

/// Public Thread projection returned by Thread methods.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInfo {
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Parent thread identifier according to ownership, if any.
    #[serde(default)]
    pub parent_thread_id: Option<ThreadId>,
    /// Optional Thread title.
    #[serde(default)]
    pub title: Option<String>,
    /// Thread base priority in `0..=255` (0 highest).
    pub priority: u8,
}

/// Parameters for `v0.thread.create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadCreateParams {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Optional Thread title.
    #[serde(default)]
    pub title: Option<String>,
    /// Optional explicit priority; defaults to the Bot priority.
    #[serde(default)]
    pub priority: Option<u8>,
}

/// Result for `v0.thread.create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadCreateResult {
    /// Created Thread projection.
    pub thread: ThreadInfo,
}

/// Parameters for `v0.thread.get`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadGetParams {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
    /// Optional message identifier to page after in logical history order.
    #[serde(default)]
    pub after_message_id: Option<MessageId>,
    /// Optional maximum number of messages to return.
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Result for `v0.thread.get`: thread metadata plus combined logical history.
///
/// Deserialization is tolerant for clients: unknown special block kinds,
/// payload fields, or format versions are stably ignored rather than being
/// treated as user text or failing the whole response.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ThreadGetResult {
    /// Thread projection.
    pub thread: ThreadInfo,
    /// Combined shared-prefix and own-tail messages in logical order.
    pub messages: Vec<Message>,
}

fn deserialize_tolerant_items<'de, T, D>(values: Vec<Value>) -> Result<Vec<T>, D::Error>
where
    T: serde::de::DeserializeOwned,
    D: serde::Deserializer<'de>,
{
    let mut items = Vec::with_capacity(values.len());
    for value in values {
        match serde_json::from_value::<T>(value.clone()) {
            Ok(item) => items.push(item),
            Err(error) => {
                let is_special_container = value
                    .get("content")
                    .and_then(Value::as_array)
                    .is_some_and(|content| {
                        content.iter().any(|block| {
                            block.get("type").and_then(Value::as_str) == Some("special")
                        })
                    });
                if is_special_container {
                    // Stable ignore: unknown special block kinds/fields/versions
                    // are not reinterpreted as user text.
                    continue;
                }
                return Err(<D::Error as serde::de::Error>::custom(error));
            }
        }
    }
    Ok(items)
}

impl<'de> Deserialize<'de> for ThreadGetResult {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Raw {
            thread: ThreadInfo,
            #[serde(default)]
            messages: Vec<Value>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            thread: raw.thread,
            messages: deserialize_tolerant_items::<Message, D>(raw.messages)?,
        })
    }
}

/// Internal control metadata keys reserved to kernel/lane machinery.
///
/// `v0.thread.send` rejects client metadata containing any of these keys so
/// clients cannot forge lane idempotency or root-binding controls.
pub const RESERVED_CLIENT_METADATA_KEYS: [&str; 2] = ["idempotency_key", "context_root"];

/// Parameters for `v0.thread.send`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThreadSendParams {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
    /// Canonical message content blocks.
    pub content: Vec<ContentBlock>,
    /// Optional delivery mode; defaults to `steer`.
    #[serde(default)]
    pub delivery: Option<Delivery>,
    /// Optional wake flag; defaults to `true`.
    #[serde(default)]
    pub wake: Option<bool>,
    /// Optional deduplication key; defaults to the empty string.
    #[serde(default)]
    pub dedup_key: Option<String>,
    /// Optional metadata carried to the delivered Message.
    #[serde(default)]
    pub metadata: Option<JsonValue>,
}

impl ThreadSendParams {
    /// Delivery mode with the v0 default applied.
    pub fn resolved_delivery(&self) -> Delivery {
        self.delivery.unwrap_or(Delivery::Steer)
    }

    /// Wake flag with the v0 default applied.
    pub fn resolved_wake(&self) -> bool {
        self.wake.unwrap_or(true)
    }

    /// Deduplication key with the v0 default applied.
    pub fn resolved_dedup_key(&self) -> &str {
        self.dedup_key.as_deref().unwrap_or("")
    }

    /// Whether client-supplied content contains any special block.
    pub fn has_special_block(&self) -> bool {
        self.content.iter().any(ContentBlock::is_special)
    }

    /// First reserved internal metadata key present on this request, if any.
    pub fn reserved_metadata_key(&self) -> Option<&'static str> {
        let JsonValue::Object(map) = self.metadata.as_ref()? else {
            return None;
        };
        RESERVED_CLIENT_METADATA_KEYS
            .iter()
            .copied()
            .find(|key| map.contains_key(*key))
    }
}

/// Result for `v0.thread.send`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSendResult {
    /// Allocated inbox/message identifier for the accepted input.
    pub message_id: MessageId,
}

/// Parameters for `v0.thread.terminate`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadTerminateParams {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
    /// Optional termination reason.
    #[serde(default)]
    pub reason: Option<String>,
}

/// Empty result for `v0.thread.terminate`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadTerminateResult {}

/// Parameters for `v0.thread.delete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadDeleteParams {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
    /// Optional deletion reason.
    #[serde(default)]
    pub reason: Option<String>,
}

/// Empty result for `v0.thread.delete`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadDeleteResult {}

/// Parameters for `v0.thread.interrupt`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInterruptParams {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
    /// Optional interrupt reason.
    #[serde(default)]
    pub reason: Option<String>,
}

/// Empty result for `v0.thread.interrupt`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInterruptResult {}

/// Parameters for `v0.thread.background`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadBackgroundParams {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
}

/// Result for `v0.thread.background`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadBackgroundResult {
    /// Call identifiers of foreground tools moved to background observation.
    pub backgrounded: Vec<ToolCallId>,
}

/// Priority policy mapping for `v0.thread.fork`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkPriority {
    /// Inherit the source thread base priority.
    EqualSource,
    /// Fixed priority clamped so it is not higher than source base.
    Fixed(u8),
}

/// Durability mapping fixed by `v0.thread.fork`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkDurability {
    /// Durable fork.
    Durable,
}

/// Ownership mapping fixed by `v0.thread.fork`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkOwnership {
    /// Subthread owned by the source thread.
    SourceSubthread,
}

/// Tool policy mapping fixed by `v0.thread.fork`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkToolPolicy {
    /// All registered tools allowed.
    All,
}

/// Hint mapping derived from the optional fork `title`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkHint {
    /// Stable synthetic marker constant [`FORKED_HINT_MARKER`].
    pub marker: String,
    /// Title text supplied by the caller.
    pub title: String,
}

/// Resolved mapping from `v0.thread.fork` params onto thread fork options.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkMapping {
    /// Synthetic hint when `title` was provided; `None` keeps default hint semantics.
    #[serde(default)]
    pub hint: Option<ForkHint>,
    /// Resolved priority policy.
    pub priority: ForkPriority,
    /// Fixed durability option.
    pub durability: ForkDurability,
    /// Fixed ownership option.
    pub ownership: ForkOwnership,
    /// Fixed tool policy option.
    pub tool_policy: ForkToolPolicy,
    /// Fixed task tag option.
    #[serde(default)]
    pub task_tag: Option<String>,
}

/// Parameters for `v0.thread.fork`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadForkParams {
    /// Source Thread identifier to fork from.
    pub thread_id: ThreadId,
    /// Optional title mapped to the synthetic hint.
    #[serde(default)]
    pub title: Option<String>,
    /// Optional explicit priority mapped to `Fixed` clamped by source base.
    #[serde(default)]
    pub priority: Option<u8>,
}

impl ThreadForkParams {
    /// Resolve fork options using the source thread base priority.
    pub fn mapping(&self, source_base_priority: u8) -> ForkMapping {
        let priority = match self.priority {
            None => ForkPriority::EqualSource,
            Some(value) => ForkPriority::Fixed(value.max(source_base_priority)),
        };
        let hint = self.title.as_ref().map(|title| ForkHint {
            marker: FORKED_HINT_MARKER.to_owned(),
            title: title.clone(),
        });
        ForkMapping {
            hint,
            priority,
            durability: ForkDurability::Durable,
            ownership: ForkOwnership::SourceSubthread,
            tool_policy: ForkToolPolicy::All,
            task_tag: None,
        }
    }
}

/// Result for `v0.thread.fork`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadForkResult {
    /// Created forked Thread projection.
    pub thread: ThreadInfo,
}

/// Parameters for `v0.thread.inbox`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxParams {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
}

/// Result for `v0.thread.inbox`.
///
/// Deserialization is tolerant for clients: unknown special block kinds,
/// payload fields, or format versions in pending inbox items are stably
/// ignored rather than failing the whole response or becoming user text.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ThreadInboxResult {
    /// Pending inbox items in queue order.
    pub items: Vec<InboxItem>,
}

impl<'de> Deserialize<'de> for ThreadInboxResult {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Raw {
            #[serde(default)]
            items: Vec<Value>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            items: deserialize_tolerant_items::<InboxItem, D>(raw.items)?,
        })
    }
}

/// Parameters for `v0.thread.inbox.cancel`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxCancelParams {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
    /// Pending inbox item identifier.
    pub inbox_id: MessageId,
}

/// Empty result for `v0.thread.inbox.cancel`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxCancelResult {}

/// Parameters for `v0.thread.inbox.steer`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxSteerParams {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
    /// Pending inbox item identifier.
    pub inbox_id: MessageId,
}

/// Empty result for `v0.thread.inbox.steer`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxSteerResult {}

/// Parameters for `v0.thread.inbox.queue`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxQueueParams {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
    /// Pending inbox item identifier.
    pub inbox_id: MessageId,
}

/// Empty result for `v0.thread.inbox.queue`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadInboxQueueResult {}

/// Parameters for `v0.thread.subscribe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSubscribeParams {
    /// Thread to subscribe to.
    pub thread_id: ThreadId,
}

/// Result for `v0.thread.subscribe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSubscribeResult {
    /// Subscription identifier assigned by the server.
    pub subscription_id: SubscriptionId,
    /// Subscribed thread identifier.
    pub thread_id: ThreadId,
}

/// Parameters for `v0.thread.unsubscribe`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadUnsubscribeParams {
    /// Thread whose subscription is removed.
    pub thread_id: ThreadId,
}

/// Empty result for `v0.thread.unsubscribe`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadUnsubscribeResult {}

/// Empty parameters for `v0.scheduler.metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulerMetricsParams {}

/// Non-zero queued item count at one effective priority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriorityCountDto {
    /// Effective priority value (0 highest).
    pub priority: u8,
    /// Queued item count.
    pub count: usize,
}

/// Queue metrics DTO.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueMetricsDto {
    /// Ready threads count.
    pub ready: usize,
    /// Queued-for-slot threads count.
    pub queued_for_slot: usize,
    /// Retry-wait threads count.
    pub retry_wait: usize,
    /// Waiting-child wait edges count.
    pub waiting_child: usize,
    /// Non-zero queued counts by effective priority, ascending priority.
    #[serde(default)]
    pub by_priority: Vec<PriorityCountDto>,
}

/// Global slot usage DTO.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotUsageDto {
    /// Currently used slots.
    pub used: usize,
    /// Configured limit; `0` means unlimited.
    pub limit: usize,
}

/// One model pool's slot usage DTO.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolSlotUsageDto {
    /// Driver pattern of the pool rule.
    pub driver: String,
    /// Model pattern of the pool rule.
    pub model: String,
    /// Currently used slots.
    pub used: usize,
    /// Configured limit; `0` means unlimited.
    pub limit: usize,
}

/// Slot metrics DTO.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotMetricsDto {
    /// Global slot usage.
    pub global: SlotUsageDto,
    /// Pool slot usage in declared order.
    #[serde(default)]
    pub pools: Vec<PoolSlotUsageDto>,
}

/// Mutually exclusive thread phase count DTO.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadMetricsDto {
    /// Running model count.
    pub running_model: usize,
    /// Running tools count.
    pub running_tools: usize,
    /// Waiting child count.
    pub waiting_child: usize,
    /// Remaining registered threads count.
    pub blocked: usize,
    /// Registered internal threads count.
    pub internal: usize,
    /// Registered ephemeral threads count.
    pub ephemeral: usize,
}

/// External job count DTO.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobMetricsDto {
    /// Running jobs count.
    pub running: usize,
    /// Backgrounded jobs count.
    pub backgrounded: usize,
}

/// Injected-clock wait duration DTO.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitMetricsDto {
    /// Cumulative granted slot wait duration.
    pub total: u64,
    /// Maximum granted slot wait duration.
    pub max: u64,
    /// Maximum ongoing queued wait duration.
    pub current_max: u64,
}

/// Result for `v0.scheduler.metrics`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulerMetricsResult {
    /// Queue metrics.
    pub queues: QueueMetricsDto,
    /// Slot metrics.
    pub slots: SlotMetricsDto,
    /// Thread phase metrics.
    pub threads: ThreadMetricsDto,
    /// Job metrics.
    pub jobs: JobMetricsDto,
    /// Wait duration metrics.
    pub wait_ms: WaitMetricsDto,
    /// Number of cancel operations observed.
    pub cancel_count: u64,
    /// Number of interrupt operations observed.
    pub interrupt_count: u64,
    /// Number of retry waits scheduled.
    pub retry_count: u64,
    /// Number of rejected wake admissions.
    pub admission_rejected: u64,
}

/// Raw event wrapper for `v0.thread.event` notifications.
///
/// The `event` field is the domain event serialized verbatim as JSON; the
/// protocol layer defines no event DTO, performs no field mapping, and adds no
/// sequence field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadEventNotification {
    /// Subscription receiving the event.
    pub subscription_id: SubscriptionId,
    /// Thread that published the event.
    pub thread_id: ThreadId,
    /// Raw domain event JSON preserved verbatim.
    pub event: Value,
}

impl ThreadEventNotification {
    /// Build a raw event wrapper from a serializable domain event.
    pub fn from_domain_event<E: Serialize>(
        subscription_id: SubscriptionId,
        thread_id: ThreadId,
        event: &E,
    ) -> Result<Self, crate::error::ProtocolError> {
        let value = serde_json::to_value(event).map_err(|error| {
            crate::error::ProtocolError::Serialization {
                message: error.to_string(),
            }
        })?;
        Ok(Self {
            subscription_id,
            thread_id,
            event: value,
        })
    }

    /// Serialize the wrapper into notification params `{subscription_id, thread_id, event}`.
    pub fn to_params(&self) -> Result<Value, crate::error::ProtocolError> {
        serde_json::to_value(self).map_err(|error| crate::error::ProtocolError::Serialization {
            message: error.to_string(),
        })
    }

    /// Convert the wrapper into a `v0.thread.event` JSON-RPC notification.
    pub fn to_notification(
        &self,
    ) -> Result<crate::jsonrpc::RpcNotification, crate::error::ProtocolError> {
        Ok(crate::jsonrpc::RpcNotification::new(
            THREAD_EVENT_METHOD,
            Some(self.to_params()?),
        ))
    }

    /// Validate and parse wrapper params.
    pub fn from_params(params: &Value) -> Result<Self, crate::error::ProtocolError> {
        if !params.is_object() {
            return Err(crate::error::ProtocolError::InvalidRequest {
                message: "thread event params must be an object".to_owned(),
            });
        }
        serde_json::from_value(params.clone()).map_err(|error| {
            crate::error::ProtocolError::InvalidRequest {
                message: format!("invalid thread event params: {error}"),
            }
        })
    }

    /// Validate and parse a `v0.thread.event` notification.
    pub fn from_notification(
        notification: &crate::jsonrpc::RpcNotification,
    ) -> Result<Self, crate::error::ProtocolError> {
        if notification.method != THREAD_EVENT_METHOD {
            return Err(crate::error::ProtocolError::InvalidRequest {
                message: format!("unexpected notification method: {}", notification.method),
            });
        }
        let params =
            notification
                .params
                .as_ref()
                .ok_or(crate::error::ProtocolError::InvalidRequest {
                    message: "thread event notification requires params".to_owned(),
                })?;
        Self::from_params(params)
    }
}

impl ThreadSendParams {
    /// Default user source for `v0.thread.send`.
    pub fn resolved_source(&self) -> MessageSource {
        MessageSource::User
    }
}
