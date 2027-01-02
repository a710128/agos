//! Domain event kinds, envelope, batches, and subscription contract.
//!
//! Spec: docs/architecture/persistence.md

pub mod payload;

use crate::id::{BotId, SegmentId, SubscriptionId, ThreadId};
use crate::json::JsonValue;
use crate::timestamp::Timestamp;
use payload::PayloadBody;
pub use payload::*;
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;

/// Durability classification of a domain event kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Durability {
    /// Persisted for recovery, history queries, and rebuild.
    Durable,
    /// Real-time stream only; never persisted to storage.
    Volatile,
}

/// Every durable and volatile domain event kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum EventKind {
    /// `bot.created` (durable).
    BotCreated,
    /// `bot.deleted` (durable).
    BotDeleted,
    /// `bot.plugin_registered` (durable).
    BotPluginRegistered,
    /// `bot.plugin_unregistered` (durable).
    BotPluginUnregistered,
    /// `thread.created` (durable).
    ThreadCreated,
    /// `thread.forked` (durable).
    ThreadForked,
    /// `thread.hook_executed` (durable core execution ledger).
    ThreadHookExecuted,
    /// `thread.core_state_updated` (durable core-owned structured state).
    ThreadCoreStateUpdated,
    /// `thread.terminated` (durable).
    ThreadTerminated,
    /// `thread.deleted` (durable).
    ThreadDeleted,
    /// `inbox.enqueued` (durable).
    InboxEnqueued,
    /// `inbox.delivered` (durable).
    InboxDelivered,
    /// `inbox.cancelled` (durable).
    InboxCancelled,
    /// `inbox.delivery.changed` (durable).
    InboxDeliveryChanged,
    /// `model.requested` (durable).
    ModelRequested,
    /// `model.responded` (durable).
    ModelResponded,
    /// `model.failed` (durable).
    ModelFailed,
    /// `message.appended` (durable).
    MessageAppended,
    /// `step.checkpointed` (durable).
    StepCheckpointed,
    /// `execution.interrupted` (durable).
    ExecutionInterrupted,
    /// `turn.resumed` (durable).
    TurnResumed,
    /// `tool.call.started` (durable).
    ToolCallStarted,
    /// `tool.call.completed` (durable).
    ToolCallCompleted,
    /// `tool.call.failed` (durable).
    ToolCallFailed,
    /// `job.started` (durable).
    JobStarted,
    /// `job.backgrounded` (durable).
    JobBackgrounded,
    /// `job.completed` (durable).
    JobCompleted,
    /// `job.wait_consumed` (durable).
    JobWaitConsumed,
    /// `turn.started` (volatile).
    TurnStarted,
    /// `turn.block.started` (volatile).
    TurnBlockStarted,
    /// `turn.text.delta` (volatile).
    TurnTextDelta,
    /// `turn.completed` (volatile).
    TurnCompleted,
    /// `turn.failed` (volatile).
    TurnFailed,
    /// `tool.progress` (volatile).
    ToolProgress,
}

/// All durable event kinds.
pub const DURABLE_EVENT_KINDS: [EventKind; 28] = [
    EventKind::BotCreated,
    EventKind::BotDeleted,
    EventKind::BotPluginRegistered,
    EventKind::BotPluginUnregistered,
    EventKind::ThreadCreated,
    EventKind::ThreadForked,
    EventKind::ThreadHookExecuted,
    EventKind::ThreadCoreStateUpdated,
    EventKind::ThreadTerminated,
    EventKind::ThreadDeleted,
    EventKind::InboxEnqueued,
    EventKind::InboxDelivered,
    EventKind::InboxCancelled,
    EventKind::InboxDeliveryChanged,
    EventKind::ModelRequested,
    EventKind::ModelResponded,
    EventKind::ModelFailed,
    EventKind::MessageAppended,
    EventKind::StepCheckpointed,
    EventKind::ExecutionInterrupted,
    EventKind::TurnResumed,
    EventKind::ToolCallStarted,
    EventKind::ToolCallCompleted,
    EventKind::ToolCallFailed,
    EventKind::JobStarted,
    EventKind::JobBackgrounded,
    EventKind::JobCompleted,
    EventKind::JobWaitConsumed,
];

/// All volatile event kinds.
pub const VOLATILE_EVENT_KINDS: [EventKind; 6] = [
    EventKind::TurnStarted,
    EventKind::TurnBlockStarted,
    EventKind::TurnTextDelta,
    EventKind::TurnCompleted,
    EventKind::TurnFailed,
    EventKind::ToolProgress,
];

impl EventKind {
    /// All event kinds in canonical declaration order.
    pub const ALL: [EventKind; 34] = [
        EventKind::BotCreated,
        EventKind::BotDeleted,
        EventKind::BotPluginRegistered,
        EventKind::BotPluginUnregistered,
        EventKind::ThreadCreated,
        EventKind::ThreadForked,
        EventKind::ThreadHookExecuted,
        EventKind::ThreadCoreStateUpdated,
        EventKind::ThreadTerminated,
        EventKind::ThreadDeleted,
        EventKind::InboxEnqueued,
        EventKind::InboxDelivered,
        EventKind::InboxCancelled,
        EventKind::InboxDeliveryChanged,
        EventKind::ModelRequested,
        EventKind::ModelResponded,
        EventKind::ModelFailed,
        EventKind::MessageAppended,
        EventKind::StepCheckpointed,
        EventKind::ExecutionInterrupted,
        EventKind::TurnResumed,
        EventKind::ToolCallStarted,
        EventKind::ToolCallCompleted,
        EventKind::ToolCallFailed,
        EventKind::JobStarted,
        EventKind::JobBackgrounded,
        EventKind::JobCompleted,
        EventKind::JobWaitConsumed,
        EventKind::TurnStarted,
        EventKind::TurnBlockStarted,
        EventKind::TurnTextDelta,
        EventKind::TurnCompleted,
        EventKind::TurnFailed,
        EventKind::ToolProgress,
    ];

    /// Return the canonical dotted wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BotCreated => "bot.created",
            Self::BotDeleted => "bot.deleted",
            Self::BotPluginRegistered => "bot.plugin_registered",
            Self::BotPluginUnregistered => "bot.plugin_unregistered",
            Self::ThreadCreated => "thread.created",
            Self::ThreadForked => "thread.forked",
            Self::ThreadHookExecuted => "thread.hook_executed",
            Self::ThreadCoreStateUpdated => "thread.core_state_updated",
            Self::ThreadTerminated => "thread.terminated",
            Self::ThreadDeleted => "thread.deleted",
            Self::InboxEnqueued => "inbox.enqueued",
            Self::InboxDelivered => "inbox.delivered",
            Self::InboxCancelled => "inbox.cancelled",
            Self::InboxDeliveryChanged => "inbox.delivery.changed",
            Self::ModelRequested => "model.requested",
            Self::ModelResponded => "model.responded",
            Self::ModelFailed => "model.failed",
            Self::MessageAppended => "message.appended",
            Self::StepCheckpointed => "step.checkpointed",
            Self::ExecutionInterrupted => "execution.interrupted",
            Self::TurnResumed => "turn.resumed",
            Self::ToolCallStarted => "tool.call.started",
            Self::ToolCallCompleted => "tool.call.completed",
            Self::ToolCallFailed => "tool.call.failed",
            Self::JobStarted => "job.started",
            Self::JobBackgrounded => "job.backgrounded",
            Self::JobCompleted => "job.completed",
            Self::JobWaitConsumed => "job.wait_consumed",
            Self::TurnStarted => "turn.started",
            Self::TurnBlockStarted => "turn.block.started",
            Self::TurnTextDelta => "turn.text.delta",
            Self::TurnCompleted => "turn.completed",
            Self::TurnFailed => "turn.failed",
            Self::ToolProgress => "tool.progress",
        }
    }

    /// Parse a canonical dotted event kind string.
    pub fn parse(value: &str) -> Result<Self, EventKindParseError> {
        match value {
            "bot.created" => Ok(Self::BotCreated),
            "bot.deleted" => Ok(Self::BotDeleted),
            "bot.plugin_registered" => Ok(Self::BotPluginRegistered),
            "bot.plugin_unregistered" => Ok(Self::BotPluginUnregistered),
            "thread.created" => Ok(Self::ThreadCreated),
            "thread.forked" => Ok(Self::ThreadForked),
            "thread.hook_executed" => Ok(Self::ThreadHookExecuted),
            "thread.core_state_updated" => Ok(Self::ThreadCoreStateUpdated),
            "thread.terminated" => Ok(Self::ThreadTerminated),
            "thread.deleted" => Ok(Self::ThreadDeleted),
            "inbox.enqueued" => Ok(Self::InboxEnqueued),
            "inbox.delivered" => Ok(Self::InboxDelivered),
            "inbox.cancelled" => Ok(Self::InboxCancelled),
            "inbox.delivery.changed" => Ok(Self::InboxDeliveryChanged),
            "model.requested" => Ok(Self::ModelRequested),
            "model.responded" => Ok(Self::ModelResponded),
            "model.failed" => Ok(Self::ModelFailed),
            "message.appended" => Ok(Self::MessageAppended),
            "step.checkpointed" => Ok(Self::StepCheckpointed),
            "execution.interrupted" => Ok(Self::ExecutionInterrupted),
            "turn.resumed" => Ok(Self::TurnResumed),
            "tool.call.started" => Ok(Self::ToolCallStarted),
            "tool.call.completed" => Ok(Self::ToolCallCompleted),
            "tool.call.failed" => Ok(Self::ToolCallFailed),
            "job.started" => Ok(Self::JobStarted),
            "job.backgrounded" => Ok(Self::JobBackgrounded),
            "job.completed" => Ok(Self::JobCompleted),
            "job.wait_consumed" => Ok(Self::JobWaitConsumed),
            "turn.started" => Ok(Self::TurnStarted),
            "turn.block.started" => Ok(Self::TurnBlockStarted),
            "turn.text.delta" => Ok(Self::TurnTextDelta),
            "turn.completed" => Ok(Self::TurnCompleted),
            "turn.failed" => Ok(Self::TurnFailed),
            "tool.progress" => Ok(Self::ToolProgress),
            other => Err(EventKindParseError {
                value: other.to_owned(),
            }),
        }
    }

    /// Return the strict durable or volatile classification.
    pub const fn durability(self) -> Durability {
        match self {
            Self::BotCreated
            | Self::BotDeleted
            | Self::BotPluginRegistered
            | Self::BotPluginUnregistered
            | Self::ThreadCreated
            | Self::ThreadForked
            | Self::ThreadHookExecuted
            | Self::ThreadCoreStateUpdated
            | Self::ThreadTerminated
            | Self::ThreadDeleted
            | Self::InboxEnqueued
            | Self::InboxDelivered
            | Self::InboxCancelled
            | Self::InboxDeliveryChanged
            | Self::ModelRequested
            | Self::ModelResponded
            | Self::ModelFailed
            | Self::MessageAppended
            | Self::StepCheckpointed
            | Self::ExecutionInterrupted
            | Self::TurnResumed
            | Self::ToolCallStarted
            | Self::ToolCallCompleted
            | Self::ToolCallFailed
            | Self::JobStarted
            | Self::JobBackgrounded
            | Self::JobCompleted
            | Self::JobWaitConsumed => Durability::Durable,
            Self::TurnStarted
            | Self::TurnBlockStarted
            | Self::TurnTextDelta
            | Self::TurnCompleted
            | Self::TurnFailed
            | Self::ToolProgress => Durability::Volatile,
        }
    }

    /// Whether storage persists this event kind.
    pub const fn is_durable(self) -> bool {
        matches!(self.durability(), Durability::Durable)
    }

    /// Whether this event kind is real-time only and never persisted.
    pub const fn is_volatile(self) -> bool {
        matches!(self.durability(), Durability::Volatile)
    }

    /// Whether this event kind is a bot-level event written via `BotEventBatch`.
    pub const fn is_bot_event(self) -> bool {
        matches!(
            self,
            Self::BotCreated
                | Self::BotDeleted
                | Self::BotPluginRegistered
                | Self::BotPluginUnregistered
        )
    }
}

/// Error returned when parsing an unknown event kind string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventKindParseError {
    value: String,
}

impl fmt::Display for EventKindParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown event kind {:?}", self.value)
    }
}

impl std::error::Error for EventKindParseError {}

impl fmt::Display for EventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EventKind {
    type Err = EventKindParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl Serialize for EventKind {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for EventKind {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(de::Error::custom)
    }
}

/// Single boundary descriptor for a sealed immutable history segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentMeta {
    /// Opaque `seg_` identifier of the sealed segment.
    pub segment_id: SegmentId,
    /// Parent segment identifier, if this segment extends an existing head.
    #[serde(default)]
    pub parent_segment_id: Option<SegmentId>,
}

/// Domain event envelope.
///
/// Wire shape is `{kind, bot_id, thread_id, created_at, payload}` where payload
/// is the variant payload object without a repeated kind. There is no event or
/// thread sequence field and no copy-source field.
#[derive(Debug, Clone, PartialEq)]
pub struct EventEnvelope {
    /// Event kind discriminator matching the payload variant.
    pub kind: EventKind,
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Owning Thread identifier; `None` for bot-level events.
    pub thread_id: Option<ThreadId>,
    /// Injected event timestamp.
    pub created_at: Timestamp,
    /// Typed event payload.
    pub payload: EventPayload,
}

impl EventEnvelope {
    /// Construct an envelope deriving `kind` from the payload.
    pub fn new(
        bot_id: BotId,
        thread_id: Option<ThreadId>,
        created_at: Timestamp,
        payload: EventPayload,
    ) -> Self {
        Self {
            kind: payload.kind(),
            bot_id,
            thread_id,
            created_at,
            payload,
        }
    }

    /// Construct a thread event envelope with `thread_id = Some(thread_id)`.
    pub fn for_thread(
        bot_id: BotId,
        thread_id: ThreadId,
        created_at: Timestamp,
        payload: EventPayload,
    ) -> Self {
        Self::new(bot_id, Some(thread_id), created_at, payload)
    }

    /// Construct a bot event envelope with `thread_id = None`.
    pub fn for_bot(bot_id: BotId, created_at: Timestamp, payload: EventPayload) -> Self {
        Self::new(bot_id, None, created_at, payload)
    }

    /// Validate that envelope `kind` matches its payload variant.
    pub fn validate(&self) -> Result<(), BatchError> {
        if self.kind != self.payload.kind() {
            return Err(BatchError::PayloadKindMismatch);
        }
        Ok(())
    }

    /// Return the durability classification of this event.
    pub const fn durability(&self) -> Durability {
        self.kind.durability()
    }
}

impl Serialize for EventEnvelope {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("EventEnvelope", 5)?;
        state.serialize_field("kind", &self.kind)?;
        state.serialize_field("bot_id", &self.bot_id)?;
        state.serialize_field("thread_id", &self.thread_id)?;
        state.serialize_field("created_at", &self.created_at)?;
        state.serialize_field("payload", &PayloadBody(&self.payload))?;
        state.end()
    }
}

#[derive(Deserialize)]
struct RawEventEnvelope {
    kind: EventKind,
    bot_id: BotId,
    #[serde(default)]
    thread_id: Option<ThreadId>,
    created_at: Timestamp,
    payload: JsonValue,
}

impl<'de> Deserialize<'de> for EventEnvelope {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawEventEnvelope::deserialize(deserializer)?;
        let payload =
            EventPayload::from_kind_json(raw.kind, raw.payload).map_err(de::Error::custom)?;
        Ok(Self {
            kind: raw.kind,
            bot_id: raw.bot_id,
            thread_id: raw.thread_id,
            created_at: raw.created_at,
            payload,
        })
    }
}

/// Batch validation error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchError {
    /// A batch containing durable events is missing `SegmentMeta`.
    SegmentMissingForDurable,
    /// A pure volatile batch must not carry `SegmentMeta`.
    SegmentPresentForVolatile,
    /// A batch requested as durable contains no durable event.
    DurableEventMissing,
    /// `EventEnvelope.kind` does not match its payload variant.
    PayloadKindMismatch,
    /// Bot-level events must use `BotEventBatch`.
    BotEventInThreadBatch,
    /// Thread event envelopes must carry the batch Thread identifier.
    ThreadIdMismatch,
    /// Non-bot events must not appear in `BotEventBatch`.
    NonBotEventInBotBatch,
    /// Bot event envelopes must have `thread_id = None`.
    BotEnvelopeHasThreadId,
    /// Bot event envelope `bot_id` must match the batch bot.
    BotIdMismatch,
}

impl fmt::Display for BatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SegmentMissingForDurable => "durable batch requires segment metadata",
            Self::SegmentPresentForVolatile => {
                "pure volatile batch must not carry segment metadata"
            }
            Self::DurableEventMissing => "durable batch requires at least one durable event",
            Self::PayloadKindMismatch => "envelope kind does not match payload variant",
            Self::BotEventInThreadBatch => "bot events must use BotEventBatch",
            Self::ThreadIdMismatch => "thread event envelope thread_id must match batch thread_id",
            Self::NonBotEventInBotBatch => "BotEventBatch only accepts bot events",
            Self::BotEnvelopeHasThreadId => "bot event envelope thread_id must be None",
            Self::BotIdMismatch => "bot event envelope bot_id must match batch bot_id",
        })
    }
}

impl std::error::Error for BatchError {}

/// Ordered batch of events published by one Thread state transition.
///
/// A batch with at least one durable event must carry `SegmentMeta`; a pure
/// volatile batch must have `segment = None`. Validation runs on construction
/// and on deserialization.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ThreadEventBatch {
    /// Thread that produced the batch.
    pub thread_id: ThreadId,
    /// Segment metadata for durable batches, `None` for pure volatile batches.
    pub segment: Option<SegmentMeta>,
    /// Events in publication order.
    pub events: Vec<EventEnvelope>,
}

impl ThreadEventBatch {
    /// Construct and validate a durable batch with sealed segment metadata.
    pub fn new_durable(
        thread_id: ThreadId,
        segment: SegmentMeta,
        events: Vec<EventEnvelope>,
    ) -> Result<Self, BatchError> {
        if !events.iter().any(|event| event.kind.is_durable()) {
            return Err(BatchError::DurableEventMissing);
        }
        let batch = Self {
            thread_id,
            segment: Some(segment),
            events,
        };
        batch.validate()?;
        Ok(batch)
    }

    /// Construct and validate a pure volatile batch without segment metadata.
    pub fn new_volatile(
        thread_id: ThreadId,
        events: Vec<EventEnvelope>,
    ) -> Result<Self, BatchError> {
        let batch = Self {
            thread_id,
            segment: None,
            events,
        };
        batch.validate()?;
        Ok(batch)
    }

    /// Validate segment/durability pairing, event shapes, and thread identity.
    pub fn validate(&self) -> Result<(), BatchError> {
        let has_durable = self.events.iter().any(|event| event.kind.is_durable());
        match (has_durable, &self.segment) {
            (true, None) => return Err(BatchError::SegmentMissingForDurable),
            (false, Some(_)) => return Err(BatchError::SegmentPresentForVolatile),
            (true, Some(_)) | (false, None) => {}
        }
        if self.events.is_empty() {
            return Err(BatchError::DurableEventMissing);
        }
        for event in &self.events {
            event.validate()?;
            if event.kind.is_bot_event() {
                return Err(BatchError::BotEventInThreadBatch);
            }
            if event.thread_id.as_ref() != Some(&self.thread_id) {
                return Err(BatchError::ThreadIdMismatch);
            }
        }
        Ok(())
    }

    /// Whether this batch contains any durable event.
    pub fn is_durable(&self) -> bool {
        self.events.iter().any(|event| event.kind.is_durable())
    }

    /// Whether this batch contains only volatile events.
    pub fn is_pure_volatile(&self) -> bool {
        !self.is_durable()
    }

    /// Iterate over the durable subset in publication order.
    pub fn durable_events(&self) -> impl Iterator<Item = &EventEnvelope> {
        self.events.iter().filter(|event| event.kind.is_durable())
    }
}

#[derive(Deserialize)]
struct RawThreadEventBatch {
    thread_id: ThreadId,
    #[serde(default)]
    segment: Option<SegmentMeta>,
    #[serde(default)]
    events: Vec<EventEnvelope>,
}

impl<'de> Deserialize<'de> for ThreadEventBatch {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawThreadEventBatch::deserialize(deserializer)?;
        let batch = Self {
            thread_id: raw.thread_id,
            segment: raw.segment,
            events: raw.events,
        };
        batch.validate().map_err(de::Error::custom)?;
        Ok(batch)
    }
}

/// Batch of bot-level events written via the global FIFO writer.
///
/// All envelopes carry `thread_id = None` and a bot event kind.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct BotEventBatch {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Bot events in publication order.
    pub events: Vec<EventEnvelope>,
}

impl BotEventBatch {
    /// Construct and validate a bot event batch.
    pub fn new(bot_id: BotId, events: Vec<EventEnvelope>) -> Result<Self, BatchError> {
        let batch = Self { bot_id, events };
        batch.validate()?;
        Ok(batch)
    }

    /// Validate that all envelopes are threadless bot events for this bot.
    pub fn validate(&self) -> Result<(), BatchError> {
        if self.events.is_empty() {
            return Err(BatchError::NonBotEventInBotBatch);
        }
        for event in &self.events {
            event.validate()?;
            if !event.kind.is_bot_event() {
                return Err(BatchError::NonBotEventInBotBatch);
            }
            if event.thread_id.is_some() {
                return Err(BatchError::BotEnvelopeHasThreadId);
            }
            if event.bot_id != self.bot_id {
                return Err(BatchError::BotIdMismatch);
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct RawBotEventBatch {
    bot_id: BotId,
    #[serde(default)]
    events: Vec<EventEnvelope>,
}

impl<'de> Deserialize<'de> for BotEventBatch {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawBotEventBatch::deserialize(deserializer)?;
        let batch = Self {
            bot_id: raw.bot_id,
            events: raw.events,
        };
        batch.validate().map_err(de::Error::custom)?;
        Ok(batch)
    }
}

/// One delivery from a Thread subscription to a subscriber.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThreadEventDelivery {
    /// Subscription receiving this delivery.
    pub subscription_id: SubscriptionId,
    /// Ordered batch delivered by the Thread stream.
    pub batch: ThreadEventBatch,
}

/// Shared subscriber contract for Thread event batches.
///
/// `on_batch_published` runs at the synchronous publish point and must only do
/// O(1) enqueueing without IO; `on_delivery` is the asynchronous single-flight
/// delivery hook.
pub trait ThreadSubscriber: Send + Sync {
    /// Called synchronously when a Thread publishes a batch.
    fn on_batch_published(&self, batch: &ThreadEventBatch);
    /// Called asynchronously for single-flight delivery to a subscription.
    fn on_delivery(&self, delivery: &ThreadEventDelivery) {
        let _ = delivery;
    }
}
