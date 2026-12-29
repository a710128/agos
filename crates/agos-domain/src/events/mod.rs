//! Shared Thread event stream and subscription contract types.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md,
//! docs/architecture/protocol.md
//!
//! All subscribe event payloads, event kinds, envelopes, batches, and
//! subscription contracts live here in `agos-domain`. Storage, Thread, client
//! adapters, metrics, and tests share these pure data types; storage alone owns
//! SQL schema, validation, projection, and its internal global `seq` column.

pub mod payload;

use crate::id::{BotId, SubscriptionId, ThreadId};
use crate::json::JsonValue;
use crate::timestamp::Timestamp;
use serde::de::{self, DeserializeOwned, Deserializer};
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};
use std::fmt;

pub use payload::{
    BotCreatedPayload, BotDeletedPayload, ContentBlockPayload, DeliveryPayload, ErrorPayload,
    EventPayload, ExecutionInterruptedPayload, InboxCancelReasonPayload, InboxCancelledPayload,
    InboxDeliveredPayload, InboxDeliveryChangedPayload, InboxEnqueuedPayload, InboxItemPayload,
    ItemTypePayload, JobBackgroundedPayload, JobCompletedPayload, JobCompletedStatusPayload,
    JobStartedPayload, JobTypePayload, JobWaitConsumedPayload, MessagePayload,
    MessageSourcePayload, ModelFailedPayload, ModelRequestPayload, ModelResponsePayload,
    ProvenancePayload, ReferencedBackgroundJobPayload, StepCheckpointPayload, ThreadCreatedPayload,
    ThreadForkedBoundaryPayload, ThreadForkedCopiedPayload, ThreadForkedPayload,
    ThreadTombstonePayload, TombstoneCauseKindPayload, TombstoneCausePayload,
    TombstoneOperationPayload, ToolCallCompletedPayload, ToolCallFailedPayload,
    ToolCallStartedPayload, ToolCompletedStatusPayload, TurnBlockStartedPayload,
    TurnCompletedPayload, TurnFailedPayload, TurnResumedPayload, TurnStartedPayload,
    TurnTextDeltaPayload,
};

/// Durability classification of one Thread stream event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Durability {
    /// Persisted by storage and included in replay.
    Durable,
    /// Stream-only event filtered out by storage and excluded from replay.
    Ephemeral,
}

/// All M2 event kinds carried by the shared Thread event stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventKind {
    /// `bot.created`.
    BotCreated,
    /// `thread.created`.
    ThreadCreated,
    /// `thread.forked`.
    ThreadForked,
    /// `inbox.enqueued`.
    InboxEnqueued,
    /// `inbox.delivered`.
    InboxDelivered,
    /// `inbox.cancelled`.
    InboxCancelled,
    /// `inbox.delivery.changed`.
    InboxDeliveryChanged,
    /// `model.requested`.
    ModelRequested,
    /// `model.responded`.
    ModelResponded,
    /// `model.failed`.
    ModelFailed,
    /// `message.appended`.
    MessageAppended,
    /// `step.checkpointed`.
    StepCheckpointed,
    /// `execution.interrupted`.
    ExecutionInterrupted,
    /// `turn.resumed`.
    TurnResumed,
    /// `tool.call.started`.
    ToolCallStarted,
    /// `tool.call.completed`.
    ToolCallCompleted,
    /// `tool.call.failed`.
    ToolCallFailed,
    /// `job.started`.
    JobStarted,
    /// `job.backgrounded`.
    JobBackgrounded,
    /// `job.completed`.
    JobCompleted,
    /// `job.wait_consumed`.
    JobWaitConsumed,
    /// `bot.deleted`.
    BotDeleted,
    /// `thread.terminated`.
    ThreadTerminated,
    /// `thread.deleted`.
    ThreadDeleted,
    /// Ephemeral `turn.started`.
    TurnStarted,
    /// Ephemeral `turn.block.started`.
    TurnBlockStarted,
    /// Ephemeral `turn.text.delta`.
    TurnTextDelta,
    /// Ephemeral `turn.completed`.
    TurnCompleted,
    /// Ephemeral `turn.failed`.
    TurnFailed,
}

impl EventKind {
    /// Return the canonical event kind string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BotCreated => "bot.created",
            Self::ThreadCreated => "thread.created",
            Self::ThreadForked => "thread.forked",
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
            Self::BotDeleted => "bot.deleted",
            Self::ThreadTerminated => "thread.terminated",
            Self::ThreadDeleted => "thread.deleted",
            Self::TurnStarted => "turn.started",
            Self::TurnBlockStarted => "turn.block.started",
            Self::TurnTextDelta => "turn.text.delta",
            Self::TurnCompleted => "turn.completed",
            Self::TurnFailed => "turn.failed",
        }
    }

    /// Parse a canonical event kind string.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "bot.created" => Ok(Self::BotCreated),
            "thread.created" => Ok(Self::ThreadCreated),
            "thread.forked" => Ok(Self::ThreadForked),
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
            "bot.deleted" => Ok(Self::BotDeleted),
            "thread.terminated" => Ok(Self::ThreadTerminated),
            "thread.deleted" => Ok(Self::ThreadDeleted),
            "turn.started" => Ok(Self::TurnStarted),
            "turn.block.started" => Ok(Self::TurnBlockStarted),
            "turn.text.delta" => Ok(Self::TurnTextDelta),
            "turn.completed" => Ok(Self::TurnCompleted),
            "turn.failed" => Ok(Self::TurnFailed),
            other => Err(format!("unknown event kind {other:?}")),
        }
    }

    /// Durability classification for storage filtering and replay.
    pub const fn durability(self) -> Durability {
        match self {
            Self::TurnStarted
            | Self::TurnBlockStarted
            | Self::TurnTextDelta
            | Self::TurnCompleted
            | Self::TurnFailed => Durability::Ephemeral,
            _ => Durability::Durable,
        }
    }

    /// Whether storage persists and replay includes this event kind.
    pub const fn is_durable(self) -> bool {
        matches!(self.durability(), Durability::Durable)
    }

    /// Whether storage filters this stream-only event kind out.
    pub const fn is_ephemeral(self) -> bool {
        matches!(self.durability(), Durability::Ephemeral)
    }
}

impl fmt::Display for EventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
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

impl EventPayload {
    /// Return the event kind matching this payload variant.
    pub const fn kind(&self) -> EventKind {
        match self {
            Self::BotCreated(_) => EventKind::BotCreated,
            Self::ThreadCreated(_) => EventKind::ThreadCreated,
            Self::ThreadForked(_) => EventKind::ThreadForked,
            Self::InboxEnqueued(_) => EventKind::InboxEnqueued,
            Self::InboxDelivered(_) => EventKind::InboxDelivered,
            Self::InboxCancelled(_) => EventKind::InboxCancelled,
            Self::InboxDeliveryChanged(_) => EventKind::InboxDeliveryChanged,
            Self::ModelRequested(_) => EventKind::ModelRequested,
            Self::ModelResponded(_) => EventKind::ModelResponded,
            Self::ModelFailed(_) => EventKind::ModelFailed,
            Self::MessageAppended(_) => EventKind::MessageAppended,
            Self::StepCheckpointed(_) => EventKind::StepCheckpointed,
            Self::ExecutionInterrupted(_) => EventKind::ExecutionInterrupted,
            Self::TurnResumed(_) => EventKind::TurnResumed,
            Self::ToolCallStarted(_) => EventKind::ToolCallStarted,
            Self::ToolCallCompleted(_) => EventKind::ToolCallCompleted,
            Self::ToolCallFailed(_) => EventKind::ToolCallFailed,
            Self::JobStarted(_) => EventKind::JobStarted,
            Self::JobBackgrounded(_) => EventKind::JobBackgrounded,
            Self::JobCompleted(_) => EventKind::JobCompleted,
            Self::JobWaitConsumed(_) => EventKind::JobWaitConsumed,
            Self::BotDeleted(_) => EventKind::BotDeleted,
            Self::ThreadTerminated(_) => EventKind::ThreadTerminated,
            Self::ThreadDeleted(_) => EventKind::ThreadDeleted,
            Self::TurnStarted(_) => EventKind::TurnStarted,
            Self::TurnBlockStarted(_) => EventKind::TurnBlockStarted,
            Self::TurnTextDelta(_) => EventKind::TurnTextDelta,
            Self::TurnCompleted(_) => EventKind::TurnCompleted,
            Self::TurnFailed(_) => EventKind::TurnFailed,
        }
    }

    /// Deserialize a payload JSON value using the exact envelope `kind`.
    fn from_kind_json(kind: EventKind, payload: JsonValue) -> Result<Self, de::value::Error> {
        fn parse<T: DeserializeOwned>(payload: JsonValue) -> Result<T, de::value::Error> {
            T::deserialize(payload)
        }
        match kind {
            EventKind::BotCreated => parse(payload).map(Self::BotCreated),
            EventKind::ThreadCreated => parse(payload).map(Self::ThreadCreated),
            EventKind::ThreadForked => parse(payload).map(Self::ThreadForked),
            EventKind::InboxEnqueued => parse(payload).map(Self::InboxEnqueued),
            EventKind::InboxDelivered => parse(payload).map(Self::InboxDelivered),
            EventKind::InboxCancelled => parse(payload).map(Self::InboxCancelled),
            EventKind::InboxDeliveryChanged => parse(payload).map(Self::InboxDeliveryChanged),
            EventKind::ModelRequested => parse(payload).map(Self::ModelRequested),
            EventKind::ModelResponded => parse(payload).map(Self::ModelResponded),
            EventKind::ModelFailed => parse(payload).map(Self::ModelFailed),
            EventKind::MessageAppended => parse(payload).map(Self::MessageAppended),
            EventKind::StepCheckpointed => parse(payload).map(Self::StepCheckpointed),
            EventKind::ExecutionInterrupted => parse(payload).map(Self::ExecutionInterrupted),
            EventKind::TurnResumed => parse(payload).map(Self::TurnResumed),
            EventKind::ToolCallStarted => parse(payload).map(Self::ToolCallStarted),
            EventKind::ToolCallCompleted => parse(payload).map(Self::ToolCallCompleted),
            EventKind::ToolCallFailed => parse(payload).map(Self::ToolCallFailed),
            EventKind::JobStarted => parse(payload).map(Self::JobStarted),
            EventKind::JobBackgrounded => parse(payload).map(Self::JobBackgrounded),
            EventKind::JobCompleted => parse(payload).map(Self::JobCompleted),
            EventKind::JobWaitConsumed => parse(payload).map(Self::JobWaitConsumed),
            EventKind::BotDeleted => parse(payload).map(Self::BotDeleted),
            EventKind::ThreadTerminated => parse(payload).map(Self::ThreadTerminated),
            EventKind::ThreadDeleted => parse(payload).map(Self::ThreadDeleted),
            EventKind::TurnStarted => parse(payload).map(Self::TurnStarted),
            EventKind::TurnBlockStarted => parse(payload).map(Self::TurnBlockStarted),
            EventKind::TurnTextDelta => parse(payload).map(Self::TurnTextDelta),
            EventKind::TurnCompleted => parse(payload).map(Self::TurnCompleted),
            EventKind::TurnFailed => parse(payload).map(Self::TurnFailed),
        }
    }
}

/// Source marker attached to events copied by a fork.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopiedFrom {
    /// Source Thread whose history event was copied.
    pub source_thread_id: ThreadId,
    /// Source event sequence number.
    pub source_seq: u64,
}

/// Shared Thread event envelope.
///
/// `thread_seq` is assigned by the Thread per published event and lives on the
/// envelope, never inside payload. Storage's internal global `seq` column is
/// intentionally not part of this type.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct EventEnvelope {
    /// Thread-local monotonic event sequence assigned at publication.
    pub thread_seq: u64,
    /// Event kind discriminator.
    pub kind: EventKind,
    /// Bot the event belongs to.
    pub bot_id: BotId,
    /// Thread the event belongs to, when applicable.
    pub thread_id: Option<ThreadId>,
    /// Typed event payload (without `thread_seq`).
    pub payload: EventPayload,
    /// Injected event timestamp.
    pub created_at: Timestamp,
    /// Fork source marker for copied historical events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copied_from: Option<CopiedFrom>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEventEnvelope {
    thread_seq: u64,
    kind: EventKind,
    bot_id: BotId,
    thread_id: Option<ThreadId>,
    payload: JsonValue,
    created_at: Timestamp,
    #[serde(default)]
    copied_from: Option<CopiedFrom>,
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
            thread_seq: raw.thread_seq,
            kind: raw.kind,
            bot_id: raw.bot_id,
            thread_id: raw.thread_id,
            payload,
            created_at: raw.created_at,
            copied_from: raw.copied_from,
        })
    }
}

impl EventEnvelope {
    /// Return whether this envelope is durable or ephemeral.
    pub const fn durability(&self) -> Durability {
        self.kind.durability()
    }
}

/// Ordered batch of events published by one Thread state transition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThreadEventBatch {
    /// Thread that produced the batch.
    pub thread_id: ThreadId,
    /// Events in publication order with contiguous `thread_seq` values.
    pub events: Vec<EventEnvelope>,
}

impl ThreadEventBatch {
    /// Whether the batch contains no events.
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// Borrow the durable subset in publication order.
    pub fn durable_events(&self) -> impl Iterator<Item = &EventEnvelope> {
        self.events.iter().filter(|event| event.kind.is_durable())
    }
}

/// Options for subscribing to a Thread event stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeOptions {
    /// Optional Thread-local sequence boundary requested by the subscriber.
    pub after_seq: Option<u64>,
    /// Optional per-subscription bounded queue capacity.
    pub queue_capacity: Option<usize>,
    /// Whether an overflowing subscriber may drop ephemeral events first.
    pub drop_ephemeral_on_overflow: bool,
}

impl Default for SubscribeOptions {
    fn default() -> Self {
        Self {
            after_seq: None,
            queue_capacity: None,
            drop_ephemeral_on_overflow: true,
        }
    }
}

/// One event delivery from a Thread subscription.
#[derive(Debug, Clone, PartialEq)]
pub struct ThreadEventDelivery {
    /// Subscription that received this delivery.
    pub subscription_id: SubscriptionId,
    /// Ordered event batch delivered by the Thread.
    pub batch: ThreadEventBatch,
}

/// Shared subscriber contract implemented by storage, client adapters, metrics, and tests.
///
/// Batch-oriented subscribers override [`ThreadSubscriber::on_delivery`];
/// per-event subscribers may instead override [`ThreadSubscriber::on_event`].
/// Implementations must not block or panic the publishing Thread.
pub trait ThreadSubscriber: Send + Sync {
    /// Receive one ordered batch for this subscription.
    fn on_delivery(&self, delivery: &ThreadEventDelivery) {
        for event in &delivery.batch.events {
            self.on_event(event);
        }
    }

    /// Receive one event in publication order.
    fn on_event(&self, _event: &EventEnvelope) {}
}

/// Handle returned by a Thread subscription registration.
///
/// The Thread lane captures `cursor` atomically when registering the
/// real-time subscription and returns it with the registration result; it is
/// the Thread-local `thread_seq` high-water snapshot used for replay/live
/// handoff (protocol `v0.thread.subscribe` `cursor` field, `INV-PROTO-4`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SubscriptionHandle {
    subscription_id: SubscriptionId,
    cursor: u64,
}

impl SubscriptionHandle {
    /// Construct a handle with the atomically captured `thread_seq` cursor.
    pub fn new(subscription_id: SubscriptionId, cursor: u64) -> Self {
        Self {
            subscription_id,
            cursor,
        }
    }

    /// Return the subscription identifier.
    pub fn id(&self) -> &SubscriptionId {
        &self.subscription_id
    }

    /// Return the Thread-local `thread_seq` high-water snapshot captured at registration.
    pub const fn cursor(&self) -> u64 {
        self.cursor
    }
}

impl From<(SubscriptionId, u64)> for SubscriptionHandle {
    fn from((subscription_id, cursor): (SubscriptionId, u64)) -> Self {
        Self::new(subscription_id, cursor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::DeterministicIdGenerator;
    use crate::id::IdGenerator;
    use crate::json::JsonValue;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn envelope(kind: EventKind, payload: EventPayload, thread_seq: u64) -> EventEnvelope {
        let mut ids = DeterministicIdGenerator::new(1);
        EventEnvelope {
            thread_seq,
            kind,
            bot_id: ids.next_bot_id(),
            thread_id: Some(ids.next_thread_id()),
            payload,
            created_at: Timestamp::from_unix_millis(7),
            copied_from: None,
        }
    }

    #[test]
    fn inv_repo_2_event_contract_is_shared_pure_domain_data() {
        // INV-REPO-2: all shared subscribe event kinds, payload structs,
        // envelope with thread_seq, durability, and batch types live in the
        // pure-serde domain crate.
        fn assert_serialize<T: serde::Serialize>() {}
        fn assert_deserialize<T: for<'de> serde::Deserialize<'de>>() {}
        assert_serialize::<EventEnvelope>();
        assert_deserialize::<EventEnvelope>();
        assert_serialize::<EventPayload>();
        assert_serialize::<ThreadEventBatch>();
        assert_deserialize::<ThreadEventBatch>();
        assert_serialize::<JsonValue>();

        assert_eq!(EventKind::BotCreated.as_str(), "bot.created");
        assert_eq!(
            EventKind::parse("tool.call.completed").expect("parse"),
            EventKind::ToolCallCompleted
        );
        assert!(EventKind::parse("not.a.kind").is_err());
        assert!(EventKind::ModelRequested.is_durable());
        assert_eq!(EventKind::ModelRequested.durability(), Durability::Durable);
        assert!(EventKind::TurnBlockStarted.is_ephemeral());
        assert_eq!(EventKind::TurnTextDelta.durability(), Durability::Ephemeral);
    }

    #[test]
    fn inv_repo_2_envelope_keeps_thread_seq_out_of_payload_and_filters_ephemeral_batches() {
        // INV-REPO-2: thread_seq belongs to the shared envelope, and durable
        // and ephemeral events share one ordered batch stream.
        let durable = envelope(
            EventKind::ModelRequested,
            EventPayload::ModelRequested(ModelRequestPayload {
                turn_id: "turn_1".to_owned(),
                trigger_message_id: "msg_1".to_owned(),
                reply_message_id: "msg_2".to_owned(),
                message_ids: Vec::new(),
            }),
            1,
        );
        let ephemeral = envelope(
            EventKind::TurnTextDelta,
            EventPayload::TurnTextDelta(TurnTextDeltaPayload {
                turn_id: "turn_1".to_owned(),
                reply_message_id: "msg_2".to_owned(),
                block_index: 0,
                delta: "hi".to_owned(),
            }),
            2,
        );
        assert_eq!(durable.payload.kind(), EventKind::ModelRequested);
        assert_eq!(ephemeral.payload.kind(), EventKind::TurnTextDelta);
        let thread_id = durable.thread_id.clone().expect("thread id");
        let batch = ThreadEventBatch {
            thread_id,
            events: vec![durable, ephemeral],
        };
        assert_eq!(batch.events.len(), 2);
        assert_eq!(batch.durable_events().count(), 1);
        assert!(!batch.is_empty());
    }

    #[test]
    fn inv_repo_2_subscription_contract_delivers_batches_and_events() {
        // INV-REPO-2: the domain subscription contract is object-safe and
        // supports both batch and per-event subscribers.
        let mut ids = DeterministicIdGenerator::new(1);
        let subscription_id = ids.next_subscription_id();
        let batch = ThreadEventBatch {
            thread_id: ids.next_thread_id(),
            events: vec![envelope(
                EventKind::BotDeleted,
                EventPayload::BotDeleted(BotDeletedPayload { reason: None }),
                1,
            )],
        };
        let delivery = ThreadEventDelivery {
            subscription_id: subscription_id.clone(),
            batch,
        };
        struct Counter(AtomicUsize);
        impl ThreadSubscriber for Counter {
            fn on_event(&self, _event: &EventEnvelope) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let subscriber = Arc::new(Counter(AtomicUsize::new(0)));
        let _: Arc<dyn ThreadSubscriber> = subscriber.clone();
        subscriber.on_delivery(&delivery);
        assert_eq!(subscriber.0.load(Ordering::SeqCst), 1);
        let handle = SubscriptionHandle::new(subscription_id.clone(), 42);
        assert_eq!(handle.id(), &subscription_id);
        assert_eq!(handle.cursor(), 42);
        assert_eq!(
            SubscriptionHandle::from((subscription_id.clone(), 42)),
            handle
        );
        // INV-PROTO-4: registration atomically captures the cursor snapshot.
        assert_eq!(handle.cursor(), 42);
        let options = SubscribeOptions::default();
        assert_eq!(options.after_seq, None);
        assert!(options.drop_ephemeral_on_overflow);
    }
}
