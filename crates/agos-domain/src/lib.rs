//! Pure domain types, events, and shared immutable history views for Agos.
//!
//! Spec: docs/architecture/persistence.md

#![forbid(unsafe_code)]

pub mod error;
pub mod events;
pub mod finish;
pub mod history;
pub mod id;
pub mod inbox;
pub mod job;
pub mod json;
pub mod message;
pub mod origin;
pub mod special;
pub mod timestamp;
pub mod turn;

pub use error::TerminalErrorRef;
pub use events::{
    BatchError, BotCreatedPayload, BotDeletedPayload, BotEventBatch, DURABLE_EVENT_KINDS,
    Durability, EventEnvelope, EventKind, EventKindParseError, EventPayload,
    ExecutionInterruptedPayload, InboxCancelReason, InboxCancelledPayload, InboxDeliveredPayload,
    InboxDeliveryChangedPayload, InboxEnqueuedPayload, JobBackgroundedPayload, JobCompletedPayload,
    JobStartedPayload, JobWaitConsumedPayload, ModelFailedPayload, ModelRequestedPayload,
    ModelRespondedPayload, SegmentMeta, StepCheckpointedPayload, ThreadCreatedPayload,
    ThreadCursorUpdatedPayload, ThreadDeletedPayload, ThreadEventBatch, ThreadEventDelivery,
    ThreadForkedPayload, ThreadSubscriber, ThreadTerminatedPayload, ToolCallCompletedPayload,
    ToolCallFailedPayload, ToolCallStartedPayload, ToolCompletedStatus, ToolProgressPayload,
    TurnBlockStartedPayload, TurnCompletedPayload, TurnFailedPayload, TurnResumedPayload,
    TurnStartedPayload, TurnTextDeltaPayload, VOLATILE_EVENT_KINDS,
};
pub use finish::{FinishReason, FinishReasonParseError};
pub use history::{
    ForkRestore, HistoryPage, HistoryQuery, HistorySegment, HistorySegmentDto, HistorySnapshot,
    LogicalHistory, ThreadRestoreInput, filter_history,
};
pub use id::{
    BOT_ID_PREFIX, BotId, DeterministicIdGenerator, GATE_ID_PREFIX, GateId, IdError, IdGenerator,
    MESSAGE_ID_PREFIX, MessageId, SEGMENT_ID_PREFIX, SUBAGENT_ID_PREFIX, SUBSCRIPTION_ID_PREFIX,
    SegmentId, SubagentId, SubscriptionId, THREAD_ID_PREFIX, TOOL_CALL_ID_PREFIX, TURN_ID_PREFIX,
    ThreadId, ToolCallId, TurnId,
};
pub use inbox::{Delivery, InboxItem, ItemType};
pub use job::{JobSnapshot, JobStatus, JobType};
pub use json::JsonValue;
pub use message::{ContentBlock, Message, MessageSource, Provenance};
pub use origin::ThreadOrigin;
pub use special::{
    BackgroundTaskJob, BackgroundTaskSnapshotPayload, CorrectionPayload, CorrectionTaskRef,
    ErrorContextPayload, ForkHintPayload, JobNotificationPayload, JobNotificationStatus,
    MemoryChangeBlock, MemoryChangeEntry, MemoryChangeOp, MemoryChangePage, MemoryChangeTier,
    MemoryContextPayload, RestartNoticePayload, SPECIAL_FORMAT_VERSION, SpecialBlock,
    SpecialBlockError, SpecialKind, SpecialPayload, SubagentNotificationPayload,
    SubagentNotificationState, SubagentPromptPayload, TaskInstructionKind, TaskInstructionPayload,
    ToolPermissionsPayload, ToolUnavailablePayload, ToolUnavailableStatus, UnfinishedToolCall,
    UnfinishedToolCallsPayload, validate_special_content, validate_special_inbox_item,
    validate_special_message,
};
pub use timestamp::Timestamp;
pub use turn::{RootTurnKey, TaskTag, TurnOutcome, TurnSettled};
