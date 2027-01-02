//! Pure domain types, events, and shared immutable history views for Agos.
//!
//! Spec: docs/architecture/persistence.md

#![forbid(unsafe_code)]

pub mod core_ledger;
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
pub mod plugin;
pub mod special;
pub mod timestamp;
pub mod turn;

pub use core_ledger::{
    CoreHookExecution, CoreHookOutcome, CoreHookOwner, CoreHookScope, CoreHookStage,
    CorePermissionsState, CoreThreadState, CoreToolUnavailableState, ThreadCoreStateUpdatedPayload,
    ThreadHookExecutedPayload,
};
pub use error::TerminalErrorRef;
pub use events::{
    BatchError, BotCreatedPayload, BotDeletedPayload, BotEventBatch, BotPluginRegisteredPayload,
    BotPluginUnregisteredPayload, DURABLE_EVENT_KINDS, Durability, EventEnvelope, EventKind,
    EventKindParseError, EventPayload, ExecutionInterruptedPayload, InboxCancelReason,
    InboxCancelledPayload, InboxDeliveredPayload, InboxDeliveryChangedPayload,
    InboxEnqueuedPayload, JobBackgroundedPayload, JobCompletedPayload, JobStartedPayload,
    JobWaitConsumedPayload, ModelFailedPayload, ModelRequestedPayload, ModelRespondedPayload,
    SegmentMeta, StepCheckpointedPayload, ThreadCreatedPayload, ThreadDeletedPayload,
    ThreadEventBatch, ThreadEventDelivery, ThreadForkedPayload, ThreadSubscriber,
    ThreadTerminatedPayload, ToolCallCompletedPayload, ToolCallFailedPayload,
    ToolCallStartedPayload, ToolCompletedStatus, ToolProgressPayload, TurnBlockStartedPayload,
    TurnCompletedPayload, TurnFailedPayload, TurnResumedPayload, TurnStartedPayload,
    TurnTextDeltaPayload, VOLATILE_EVENT_KINDS,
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
pub use plugin::{
    BotPluginRegistration, PluginId, PluginIdError, PluginVersion, validate_plugin_config,
};
pub use special::{
    ALL_SPECIAL_MARKERS, BACKGROUND_TASK_SNAPSHOT_MARKER, BackgroundTaskJob,
    BackgroundTaskSnapshotPayload, CORRECTION_MARKER, CorrectionPayload, CorrectionTaskRef,
    ERROR_CONTEXT_MARKER, ErrorContextPayload, FORK_HINT_MARKER, ForkHintPayload,
    JOB_NOTIFICATION_MARKER, JobNotificationPayload, JobNotificationStatus, MEMORY_CHANGE_MARKER,
    MEMORY_COLLECT_MARKER, MEMORY_CONTEXT_MARKER, MEMORY_RECALL_MARKER, MEMORY_TIDY_MARKER,
    MemoryChangeBlock, MemoryChangeEntry, MemoryChangeOp, MemoryChangePage, MemoryChangeTier,
    MemoryContextPayload, PLUGIN_BLOCK_MAX_BODY_BYTES, PLUGIN_BLOCK_MAX_DATA_BYTES,
    PLUGIN_KIND_MAX_LEN, PLUGIN_MARKER_PREFIX, PluginBlockPayload, RESTART_NOTICE_MARKER,
    RestartNoticePayload, SPECIAL_FORMAT_VERSION, SUBAGENT_NOTIFICATION_MARKER,
    SUBAGENT_PROMPT_MARKER, SpecialBlock, SpecialBlockError, SpecialKind, SpecialPayload,
    SubagentNotificationPayload, SubagentNotificationState, SubagentPromptPayload,
    TOOL_PERMISSIONS_MARKER, TOOL_UNAVAILABLE_MARKER, TaskInstructionKind, TaskInstructionPayload,
    ToolPermissionsPayload, ToolUnavailablePayload, ToolUnavailableStatus,
    UNFINISHED_TOOL_CALLS_MARKER, UnfinishedToolCall, UnfinishedToolCallsPayload,
    build_plugin_block, derive_plugin_marker, sanitize_special_text, validate_plugin_id,
    validate_plugin_kind, validate_special_content, validate_special_inbox_item,
    validate_special_message,
};
pub use timestamp::Timestamp;
pub use turn::{RootTurnKey, TaskTag, TurnOutcome, TurnSettled};
