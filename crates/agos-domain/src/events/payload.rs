//! Typed payloads for every durable and volatile domain event.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::TerminalErrorRef;
use crate::events::EventKind;
use crate::finish::FinishReason;
use crate::id::{MessageId, SegmentId, ThreadId, ToolCallId, TurnId};
use crate::inbox::{Delivery, InboxItem, ItemType};
use crate::job::{JobSnapshot, JobStatus, JobType};
use crate::json::JsonValue;
use crate::message::{ContentBlock, Message};
use crate::origin::ThreadOrigin;
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};

/// `bot.created` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotCreatedPayload {
    /// Optional Bot name.
    #[serde(default)]
    pub name: Option<String>,
    /// Bot priority in `0..=255` (0 highest).
    pub priority: u8,
}

/// `bot.deleted` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotDeletedPayload {
    /// Optional deletion reason.
    #[serde(default)]
    pub reason: Option<String>,
}

/// `thread.created` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadCreatedPayload {
    /// Optional Thread title.
    #[serde(default)]
    pub title: Option<String>,
    /// Optional parent Thread identifier according to ownership.
    #[serde(default)]
    pub parent_thread_id: Option<ThreadId>,
    /// Thread base priority in `0..=255` (0 highest).
    pub priority: u8,
    /// Immutable thread origin (`user` chat vs `automated` code fork/task).
    pub origin: ThreadOrigin,
}

/// `thread.forked` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadForkedPayload {
    /// Source Thread identifier.
    pub source_thread_id: ThreadId,
    /// Source head segment captured at the fork point, if any.
    #[serde(default)]
    pub prefix_head_segment_id: Option<SegmentId>,
    /// Active source Jobs referenced by the fork, without output.
    #[serde(default)]
    pub referenced_active_jobs: Vec<JobSnapshot>,
}

/// `thread.hook_state_updated` payload (server-owned scoped hook execution state).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ThreadHookStateUpdatedPayload {
    /// State scope (Thread, RootTurn, or Message).
    pub scope: crate::hook_state::HookStateScope,
    /// Namespaced extension key.
    pub key: String,
    /// Small canonical JSON value.
    pub value: JsonValue,
}

impl ThreadHookStateUpdatedPayload {
    /// Construct and validate one hook-state update payload.
    pub fn new(
        scope: crate::hook_state::HookStateScope,
        key: impl Into<String>,
        value: JsonValue,
    ) -> Result<Self, String> {
        let payload = Self {
            scope,
            key: key.into(),
            value,
        };
        payload.validate()?;
        Ok(payload)
    }

    /// Validate scope/key/value rules.
    pub fn validate(&self) -> Result<(), String> {
        crate::hook_state::HookStateEntry {
            scope: self.scope.clone(),
            key: self.key.clone(),
            value: self.value.clone(),
        }
        .validate()
    }

    /// Convert into a validated hook-state entry.
    pub fn to_entry(&self) -> Result<crate::hook_state::HookStateEntry, String> {
        crate::hook_state::HookStateEntry::new(
            self.scope.clone(),
            self.key.clone(),
            self.value.clone(),
        )
    }
}

impl<'de> Deserialize<'de> for ThreadHookStateUpdatedPayload {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Raw {
            scope: crate::hook_state::HookStateScope,
            key: String,
            value: JsonValue,
        }
        let raw = Raw::deserialize(deserializer)?;
        let payload = Self {
            scope: raw.scope,
            key: raw.key,
            value: raw.value,
        };
        payload.validate().map_err(serde::de::Error::custom)?;
        Ok(payload)
    }
}

/// `thread.terminated` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadTerminatedPayload {
    /// Optional termination reason.
    #[serde(default)]
    pub reason: Option<String>,
    /// Open turns cancelled by termination.
    #[serde(default)]
    pub cancelled_open_turns: Vec<TurnId>,
}

/// `thread.deleted` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadDeletedPayload {
    /// Optional deletion reason.
    #[serde(default)]
    pub reason: Option<String>,
}

/// `inbox.enqueued` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InboxEnqueuedPayload {
    /// Admitted durable inbox item.
    pub item: InboxItem,
}

/// `inbox.delivered` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InboxDeliveredPayload {
    /// Delivered inbox item identifier.
    pub inbox_id: MessageId,
    /// Authoritative item type matching the delivered message.
    pub item_type: ItemType,
    /// Canonical message produced by delivery.
    pub message: Message,
}

/// Reason a pending inbox item was cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InboxCancelReason {
    /// Cancelled explicitly by a user or client.
    User,
    /// Cancelled because a wait consumed the terminal Job result.
    WaitConsumed,
}

/// `inbox.cancelled` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxCancelledPayload {
    /// Cancelled inbox item identifier.
    pub inbox_id: MessageId,
    /// Cancellation reason.
    pub reason: InboxCancelReason,
}

/// `inbox.delivery.changed` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxDeliveryChangedPayload {
    /// Pending inbox item identifier.
    pub inbox_id: MessageId,
    /// New delivery mode.
    pub delivery: Delivery,
}

/// `model.requested` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelRequestedPayload {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Triggering message identifier.
    pub trigger_message_id: MessageId,
    /// Allocated reply message identifier.
    pub reply_message_id: MessageId,
    /// Ordered context message identifiers.
    #[serde(default)]
    pub message_ids: Vec<MessageId>,
}

/// `model.responded` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelRespondedPayload {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Normalized response content blocks.
    pub content: Vec<ContentBlock>,
    /// Normalized closed finish reason.
    pub finish_reason: FinishReason,
    /// Optional opaque usage JSON.
    #[serde(default)]
    pub usage: Option<JsonValue>,
}

/// `model.failed` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelFailedPayload {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Triggering message identifier.
    pub trigger_message_id: MessageId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Terminal non-retryable error details.
    pub error: TerminalErrorRef,
}

/// `step.checkpointed` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepCheckpointedPayload {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Consumed inbox message identifiers.
    #[serde(default)]
    pub consumed_message_ids: Vec<MessageId>,
}

/// `execution.interrupted` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionInterruptedPayload {
    /// Interrupt reason such as `user`, `close`, or `recovery`.
    pub reason: String,
}

/// `turn.resumed` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnResumedPayload {
    /// Triggering message identifier.
    pub trigger_message_id: MessageId,
    /// One-based resume attempt number.
    pub attempt: u32,
}

/// `tool.call.started` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCallStartedPayload {
    /// Canonical tool call identifier.
    pub call_id: ToolCallId,
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Optional provider/model call identifier.
    #[serde(default)]
    pub provider_call_id: Option<String>,
    /// Tool name.
    pub tool_name: String,
    /// Arbitrary JSON tool input.
    pub input: JsonValue,
    /// Bot-scoped idempotency key.
    pub idempotency_key: String,
    /// Attempt number; v0 is always `1`.
    pub attempt: u32,
}

/// Terminal status of a completed tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCompletedStatus {
    /// Tool succeeded.
    Ok,
    /// Tool returned a model-visible error result.
    Error,
}

/// `tool.call.completed` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCallCompletedPayload {
    /// Canonical tool call identifier.
    pub call_id: ToolCallId,
    /// Terminal status.
    pub status: ToolCompletedStatus,
    /// Structured result JSON or `None`.
    #[serde(default)]
    pub result: Option<JsonValue>,
    /// Tool-level error details or `None`.
    #[serde(default)]
    pub error: Option<TerminalErrorRef>,
    /// Execution duration in milliseconds.
    pub duration_ms: u64,
}

/// `tool.call.failed` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallFailedPayload {
    /// Canonical tool call identifier.
    pub call_id: ToolCallId,
    /// Execution or cancellation error details.
    pub error: TerminalErrorRef,
}

/// `job.started` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobStartedPayload {
    /// Job identifier; equals `call_id`.
    pub job_id: ToolCallId,
    /// Originating tool call identifier.
    pub call_id: ToolCallId,
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Tool name.
    pub tool_name: String,
    /// Job type.
    pub job_type: JobType,
    /// Arbitrary JSON tool input.
    pub input: JsonValue,
    /// Whether the Job started in background mode.
    pub background: bool,
    /// Optional notification inbox item identifier.
    #[serde(default)]
    pub notification_id: Option<MessageId>,
    /// Optional subagent child Thread identifier.
    #[serde(default)]
    pub child_thread_id: Option<ThreadId>,
}

/// `job.backgrounded` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobBackgroundedPayload {
    /// Job identifier.
    pub job_id: ToolCallId,
    /// Allocated notification inbox item identifier.
    pub notification_id: MessageId,
}

/// `job.completed` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobCompletedPayload {
    /// Job identifier.
    pub job_id: ToolCallId,
    /// Terminal Job status.
    pub status: JobStatus,
    /// Structured full result JSON or `None`.
    #[serde(default)]
    pub result: Option<JsonValue>,
    /// Text output or `None`.
    #[serde(default)]
    pub output: Option<String>,
    /// Error details or `None`.
    #[serde(default)]
    pub error: Option<TerminalErrorRef>,
    /// Optional execution timeout flag.
    #[serde(default)]
    pub timeout: Option<bool>,
    /// Optional notification suppression marker.
    #[serde(default)]
    pub notification_suppressed_by_wait: Option<bool>,
}

/// `job.wait_consumed` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobWaitConsumedPayload {
    /// Job identifier.
    pub job_id: ToolCallId,
    /// Sorted active wait call identifiers.
    #[serde(default)]
    pub wait_call_ids: Vec<ToolCallId>,
    /// Optional notification inbox item identifier.
    #[serde(default)]
    pub notification_id: Option<MessageId>,
}

/// Volatile `turn.started` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnStartedPayload {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Triggering message identifier.
    pub trigger_message_id: MessageId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
}

/// Volatile `turn.block.started` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnBlockStartedPayload {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Zero-based content block index.
    pub block_index: u32,
    /// Content block type string such as `text` or `tool_call`.
    pub block_type: String,
}

/// Volatile `turn.text.delta` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnTextDeltaPayload {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Zero-based content block index.
    pub block_index: u32,
    /// Incremental text fragment.
    pub delta: String,
}

/// Volatile `turn.completed` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurnCompletedPayload {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Reply message identifier.
    pub reply_message_id: MessageId,
    /// Authoritative reply message.
    pub message: Message,
    /// Normalized closed finish reason.
    pub finish_reason: FinishReason,
    /// Optional opaque usage JSON.
    #[serde(default)]
    pub usage: Option<JsonValue>,
}

/// Volatile `turn.failed` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnFailedPayload {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Terminal failure details.
    pub error: TerminalErrorRef,
}

/// Volatile `tool.progress` payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolProgressPayload {
    /// Canonical tool call identifier.
    pub call_id: ToolCallId,
    /// Human-readable progress message.
    pub message: String,
    /// Optional structured progress JSON.
    #[serde(default)]
    pub data: Option<JsonValue>,
}

macro_rules! define_event_payloads {
    ($( $variant:ident => ($kind:ident, $wire:literal, $ty:ty) ),+ $(,)?) => {
        /// Typed payload of one durable or volatile domain event.
        ///
        /// Standalone serde shape is `{"kind": "<event kind>", "payload": {...}}`;
        /// inside [`crate::EventEnvelope`] the `kind` lives on the envelope and
        /// `payload` holds only the variant's payload object.
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(tag = "kind", content = "payload")]
        pub enum EventPayload {
            $(
                /// Payload variant for the corresponding event kind.
                #[serde(rename = $wire)]
                $variant($ty),
            )+
        }

        impl EventPayload {
            /// Return the canonical event kind matching this payload.
            pub fn kind(&self) -> EventKind {
                match self {
                    $( Self::$variant(_) => EventKind::$kind, )+
                }
            }

            /// Deserialize a bare payload object using the envelope event kind.
            pub fn from_kind_json(
                kind: EventKind,
                value: JsonValue,
            ) -> Result<Self, serde::de::value::Error> {
                match kind {
                    $(
                        EventKind::$kind => <$ty as serde::Deserialize>::deserialize(value)
                            .map(Self::$variant),
                    )+
                }
            }
        }

        impl Serialize for PayloadBody<'_> {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                match self.0 {
                    $( EventPayload::$variant(payload) => payload.serialize(serializer), )+
                }
            }
        }
    };
}

/// Internal serializer helper that writes a payload variant body without its tag.
pub(crate) struct PayloadBody<'a>(pub(crate) &'a EventPayload);

define_event_payloads! {
    BotCreated => (BotCreated, "bot.created", BotCreatedPayload),
    BotDeleted => (BotDeleted, "bot.deleted", BotDeletedPayload),
    ThreadCreated => (ThreadCreated, "thread.created", ThreadCreatedPayload),
    ThreadForked => (ThreadForked, "thread.forked", ThreadForkedPayload),
    ThreadHookStateUpdated => (ThreadHookStateUpdated, "thread.hook_state_updated", ThreadHookStateUpdatedPayload),
    ThreadTerminated => (ThreadTerminated, "thread.terminated", ThreadTerminatedPayload),
    ThreadDeleted => (ThreadDeleted, "thread.deleted", ThreadDeletedPayload),
    InboxEnqueued => (InboxEnqueued, "inbox.enqueued", InboxEnqueuedPayload),
    InboxDelivered => (InboxDelivered, "inbox.delivered", InboxDeliveredPayload),
    InboxCancelled => (InboxCancelled, "inbox.cancelled", InboxCancelledPayload),
    InboxDeliveryChanged => (InboxDeliveryChanged, "inbox.delivery.changed", InboxDeliveryChangedPayload),
    ModelRequested => (ModelRequested, "model.requested", ModelRequestedPayload),
    ModelResponded => (ModelResponded, "model.responded", ModelRespondedPayload),
    ModelFailed => (ModelFailed, "model.failed", ModelFailedPayload),
    MessageAppended => (MessageAppended, "message.appended", Message),
    StepCheckpointed => (StepCheckpointed, "step.checkpointed", StepCheckpointedPayload),
    ExecutionInterrupted => (ExecutionInterrupted, "execution.interrupted", ExecutionInterruptedPayload),
    TurnResumed => (TurnResumed, "turn.resumed", TurnResumedPayload),
    ToolCallStarted => (ToolCallStarted, "tool.call.started", ToolCallStartedPayload),
    ToolCallCompleted => (ToolCallCompleted, "tool.call.completed", ToolCallCompletedPayload),
    ToolCallFailed => (ToolCallFailed, "tool.call.failed", ToolCallFailedPayload),
    JobStarted => (JobStarted, "job.started", JobStartedPayload),
    JobBackgrounded => (JobBackgrounded, "job.backgrounded", JobBackgroundedPayload),
    JobCompleted => (JobCompleted, "job.completed", JobCompletedPayload),
    JobWaitConsumed => (JobWaitConsumed, "job.wait_consumed", JobWaitConsumedPayload),
    TurnStarted => (TurnStarted, "turn.started", TurnStartedPayload),
    TurnBlockStarted => (TurnBlockStarted, "turn.block.started", TurnBlockStartedPayload),
    TurnTextDelta => (TurnTextDelta, "turn.text.delta", TurnTextDeltaPayload),
    TurnCompleted => (TurnCompleted, "turn.completed", TurnCompletedPayload),
    TurnFailed => (TurnFailed, "turn.failed", TurnFailedPayload),
    ToolProgress => (ToolProgress, "tool.progress", ToolProgressPayload),
}
