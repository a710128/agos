//! Neutral model driver boundary, projection helpers, and deterministic mock.
//!
//! Spec: docs/architecture/models.md

#![forbid(unsafe_code)]

pub mod cancel;
pub mod event;
pub mod input;
pub mod mock;
pub mod projection;

pub use agos_domain::special::{
    BACKGROUND_TASK_SNAPSHOT_MARKER, CORRECTION_MARKER, ERROR_CONTEXT_MARKER, FORK_HINT_MARKER,
    FORK_HINT_MESSAGE, JOB_NOTIFICATION_MARKER, MEMORY_CHANGE_MARKER, MEMORY_COLLECT_MARKER,
    MEMORY_CONTEXT_MARKER, MEMORY_RECALL_MARKER, MEMORY_TIDY_MARKER, RESTART_NOTICE_MARKER,
    RESTART_NOTICE_MESSAGE, SUBAGENT_NOTIFICATION_MARKER, SUBAGENT_PROMPT_MARKER,
    TOOL_AVAILABLE_MESSAGE, TOOL_PERMISSIONS_MARKER, TOOL_UNAVAILABLE_MARKER,
    TOOL_UNAVAILABLE_MESSAGE, UNFINISHED_TOOL_CALL_REASON, UNFINISHED_TOOL_CALLS_MARKER,
};
pub use agos_domain::{
    BackgroundTaskJob, BackgroundTaskSnapshotPayload, ContentBlock, CorrectionPayload,
    CorrectionTaskRef, ErrorContextPayload, FinishReason, ForkHintPayload, ItemType,
    JobNotificationPayload, JobNotificationStatus, MemoryChangeBlock, MemoryChangeEntry,
    MemoryChangeOp, MemoryChangePage, MemoryChangeTier, MemoryContextPayload, Message, MessageId,
    MessageSource, PluginBlockPayload, Provenance, RestartNoticePayload, SPECIAL_FORMAT_VERSION,
    SpecialBlock, SpecialBlockError, SpecialKind, SpecialPayload, SubagentNotificationPayload,
    SubagentNotificationState, SubagentPromptPayload, TaskInstructionKind, TaskInstructionPayload,
    ThreadId, Timestamp, ToolCallId, ToolPermissionsPayload, ToolUnavailablePayload,
    ToolUnavailableStatus, UnfinishedToolCall, UnfinishedToolCallsPayload, derive_plugin_marker,
    validate_special_content, validate_special_inbox_item, validate_special_message,
};
pub use cancel::CancellationToken;
pub use event::{ModelDriver, ModelError, ModelErrorKind, ModelEvent, ModelStream, ToolCallDelta};
pub use input::{ModelInput, ModelOptions, ToolDefinition};
pub use mock::{
    MOCK_DRIVER_NAME, MockDriver, MockOutcome, MockScript, MockStep, RequestExpectation,
};
pub use projection::{
    ProjectedRole, StableMarker, SystemSection, assemble_full_input, fingerprint, normalized_json,
    projected_role, render_marked_block, render_plugin_block, render_special, render_special_block,
    tool_schema_from_domain,
};
