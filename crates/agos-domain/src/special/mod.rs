//! Canonical special block types, strict wire validation, and message rules.
//!
//! Spec: docs/architecture/models.md, docs/architecture/persistence.md

mod json;

use json::{validate_special_provenance, validate_special_source};

use crate::id::{ThreadId, ToolCallId, TurnId};
use crate::inbox::ItemType;
use crate::job::{JobStatus, JobType};
use crate::json::JsonValue;
use crate::message::{ContentBlock, Message, MessageSource, Provenance};
use crate::plugin::PluginId;
use crate::turn::TaskTag;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

/// Supported `format_version` for every special block kind in v0.
pub const SPECIAL_FORMAT_VERSION: u16 = 1;

/// Stable marker for `MemoryContext` blocks.
pub const MEMORY_CONTEXT_MARKER: &str = "<agos_memory_context>";
/// Stable marker for `MemoryChange` blocks.
pub const MEMORY_CHANGE_MARKER: &str = "<agos_memory_change>";
/// Stable marker for `ToolPermissions` blocks.
pub const TOOL_PERMISSIONS_MARKER: &str = "<agos_tool_permissions>";
/// Stable marker for `ToolUnavailable` blocks.
pub const TOOL_UNAVAILABLE_MARKER: &str = "<agos_tool_unavailable>";
/// Stable marker for `BackgroundTaskSnapshot` blocks.
pub const BACKGROUND_TASK_SNAPSHOT_MARKER: &str = "<agos_background_tasks>";
/// Stable marker for `UnfinishedToolCalls` blocks.
pub const UNFINISHED_TOOL_CALLS_MARKER: &str = "<agos_unfinished_tool_calls>";
/// Stable marker for `ForkHint` blocks.
pub const FORK_HINT_MARKER: &str = "<agos_forked>";
/// Stable marker for `RestartNotice` blocks.
pub const RESTART_NOTICE_MARKER: &str = "<agos_restart>";
/// Stable marker for `ErrorContext` blocks.
pub const ERROR_CONTEXT_MARKER: &str = "<agos_error_context>";
/// Stable marker for `Correction` blocks.
pub const CORRECTION_MARKER: &str = "<agos_collect_correction>";
/// Stable marker for recall task instructions.
pub const MEMORY_RECALL_MARKER: &str = "<agos_memory_recall>";
/// Stable marker for collector task instructions.
pub const MEMORY_COLLECT_MARKER: &str = "<agos_memory_collect>";
/// Stable marker for tidy task instructions.
pub const MEMORY_TIDY_MARKER: &str = "<agos_memory_tidy>";
/// Stable marker for `SubagentPrompt` blocks.
pub const SUBAGENT_PROMPT_MARKER: &str = "<agos_subagent_prompt>";
/// Stable marker for `JobNotification` blocks.
pub const JOB_NOTIFICATION_MARKER: &str = "<agos_job_notification>";
/// Stable marker for `SubagentNotification` blocks.
pub const SUBAGENT_NOTIFICATION_MARKER: &str = "<agos_subagent_notification>";

/// All canonical special-block opening markers in stable order.
pub const ALL_SPECIAL_MARKERS: [&str; 16] = [
    MEMORY_CONTEXT_MARKER,
    MEMORY_CHANGE_MARKER,
    TOOL_PERMISSIONS_MARKER,
    TOOL_UNAVAILABLE_MARKER,
    BACKGROUND_TASK_SNAPSHOT_MARKER,
    UNFINISHED_TOOL_CALLS_MARKER,
    FORK_HINT_MARKER,
    RESTART_NOTICE_MARKER,
    ERROR_CONTEXT_MARKER,
    CORRECTION_MARKER,
    MEMORY_RECALL_MARKER,
    MEMORY_COLLECT_MARKER,
    MEMORY_TIDY_MARKER,
    SUBAGENT_PROMPT_MARKER,
    JOB_NOTIFICATION_MARKER,
    SUBAGENT_NOTIFICATION_MARKER,
];

/// Prefix shared by every deterministic Plugin block marker.
pub const PLUGIN_MARKER_PREFIX: &str = "<agos_plugin_";
/// Maximum UTF-8 byte length of a Plugin block body. Chosen so the worst-case
/// JSON-escaped body plus maximum data and protocol wrappers stays below the
/// 1 MiB NDJSON frame limit. Oversized bodies are rejected, never truncated.
pub const PLUGIN_BLOCK_MAX_BODY_BYTES: usize = 128 * 1024;
/// Maximum canonical JSON byte length of optional Plugin block data.
pub const PLUGIN_BLOCK_MAX_DATA_BYTES: usize = 64 * 1024;
/// Maximum UTF-8 byte length of a `plugin_kind` token.
pub const PLUGIN_KIND_MAX_LEN: usize = 64;
const PLUGIN_DATA_MAX_DEPTH: usize = 64;

/// Validate a documented `plugin_kind` token.
pub fn validate_plugin_kind(value: &str) -> Result<(), SpecialBlockError> {
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() > PLUGIN_KIND_MAX_LEN {
        return Err(SpecialBlockError::new(format!(
            "plugin_kind length must be within 1..={PLUGIN_KIND_MAX_LEN}"
        )));
    }
    if !bytes[0].is_ascii_lowercase() {
        return Err(SpecialBlockError::new(
            "plugin_kind must start with a lowercase ascii letter",
        ));
    }
    if !bytes[1..].iter().all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'.' | b'-')
    }) {
        return Err(SpecialBlockError::new(
            "plugin_kind may only contain lowercase ascii letters, digits, '_', '.' or '-'",
        ));
    }
    Ok(())
}

/// Validate a Plugin block envelope `plugin_id` using `PluginId` rules.
pub fn validate_plugin_id(value: &str) -> Result<(), SpecialBlockError> {
    PluginId::new(value)
        .map(|_| ())
        .map_err(|error| SpecialBlockError::new(error.to_string()))
}

fn raw_plugin_marker(plugin_id: &str, plugin_kind: &str, format_version: u16) -> String {
    format!("<agos_plugin_{plugin_id}.{plugin_kind}.v{format_version}>")
}

/// Derive the deterministic, collision-free marker for a Plugin block.
///
/// Format: `<agos_plugin_{plugin_id}.{plugin_kind}.v{format_version}>`.
/// `plugin_id` cannot contain `.`, `plugin_kind` cannot contain `@`-style
/// separators and the version is the rightmost numeric suffix, so tuples map
/// injectively; the marker is length-bounded by the token limits.
pub fn derive_plugin_marker(
    plugin_id: &str,
    plugin_kind: &str,
    format_version: u16,
) -> Result<String, SpecialBlockError> {
    validate_plugin_id(plugin_id)?;
    validate_plugin_kind(plugin_kind)?;
    Ok(raw_plugin_marker(plugin_id, plugin_kind, format_version))
}

fn sanitize_plugin_marker_tags(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(pos) = rest.find('<') {
        let tail = &rest[pos..];
        let is_plugin_tag =
            tail.starts_with(PLUGIN_MARKER_PREFIX) || tail.starts_with("</agos_plugin_");
        if !is_plugin_tag {
            out.push_str(&rest[..=pos]);
            rest = &rest[pos + 1..];
            continue;
        }
        out.push_str(&rest[..pos]);
        match tail.find('>') {
            Some(end) => {
                // Escape every angle bracket inside the malformed/nested span,
                // including nested `<agos_plugin_` openings.
                for ch in tail[..=end].chars() {
                    match ch {
                        '<' => out.push_str("&lt;"),
                        '>' => out.push_str("&gt;"),
                        other => out.push(other),
                    }
                }
                rest = &tail[end + 1..];
            }
            None => {
                out.push_str("&lt;");
                rest = &tail[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// Deterministically neutralize canonical special-block markers in free text.
///
/// Open and closing marker tags are rendered as HTML-escaped text so payload
/// validation can never be tripped by user/model-controlled content and a
/// rendered special block contains its own outer marker exactly once. Covers
/// all core markers and any `<agos_plugin_...>`/`</agos_plugin_...>` tag.
pub fn sanitize_special_text(text: &str) -> String {
    let mut out = text.to_owned();
    for marker in ALL_SPECIAL_MARKERS {
        let inner = &marker[1..marker.len() - 1];
        let close = format!("</{inner}>");
        out = out.replace(marker, &format!("&lt;{inner}&gt;"));
        out = out.replace(&close, &format!("&lt;/{inner}&gt;"));
    }
    sanitize_plugin_marker_tags(&out)
}

/// Fixed `ToolUnavailable` message for `status = unavailable`.
pub const TOOL_UNAVAILABLE_MESSAGE: &str = "Some tools referenced in conversation history are unavailable in the current tool registry and cannot be called.";
/// Fixed `ToolUnavailable` message for `status = available`.
pub const TOOL_AVAILABLE_MESSAGE: &str = "Previously unavailable tools are available again; the earlier unavailable notice is superseded.";
/// Fixed `ForkHint` message.
pub const FORK_HINT_MESSAGE: &str = "Work belongs to the source thread. Source background tasks are not copied, run, or notified in this thread.";
/// Fixed `RestartNotice` message.
pub const RESTART_NOTICE_MESSAGE: &str = "The server restarted while you were working. Continue from where you left off without repeating completed work.";
/// Fixed `UnfinishedToolCalls` reason.
pub const UNFINISHED_TOOL_CALL_REASON: &str = "cancelled_by_fork";

/// Strict validation error for special block values and messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecialBlockError {
    message: String,
}

impl SpecialBlockError {
    /// Construct a validation error with a stable message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// Borrow the error message.
    pub fn as_str(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for SpecialBlockError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SpecialBlockError {}

/// Closed set of canonical special block kinds (core 14 kinds + Plugin envelope).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
pub enum SpecialKind {
    /// Memory context snapshot block.
    #[serde(rename = "MemoryContext")]
    MemoryContext,
    /// Memory change delta block.
    #[serde(rename = "MemoryChange")]
    MemoryChange,
    /// Restricted-thread tool permission block.
    #[serde(rename = "ToolPermissions")]
    ToolPermissions,
    /// Tool availability or recovery notice block.
    #[serde(rename = "ToolUnavailable")]
    ToolUnavailable,
    /// Fork background task snapshot block.
    #[serde(rename = "BackgroundTaskSnapshot")]
    BackgroundTaskSnapshot,
    /// Fork unfinished tool call summary block.
    #[serde(rename = "UnfinishedToolCalls")]
    UnfinishedToolCalls,
    /// Fork provenance hint block.
    #[serde(rename = "ForkHint")]
    ForkHint,
    /// Restart auto-resume notice block.
    #[serde(rename = "RestartNotice")]
    RestartNotice,
    /// Error context notice block.
    #[serde(rename = "ErrorContext")]
    ErrorContext,
    /// Collector/tidy correction block.
    #[serde(rename = "Correction")]
    Correction,
    /// Internal task instruction block.
    #[serde(rename = "TaskInstruction")]
    TaskInstruction,
    /// Subagent prompt block.
    #[serde(rename = "SubagentPrompt")]
    SubagentPrompt,
    /// Background Job notification block.
    #[serde(rename = "JobNotification")]
    JobNotification,
    /// Subagent result notification block.
    #[serde(rename = "SubagentNotification")]
    SubagentNotification,
    /// Generic self-contained Plugin block envelope.
    #[serde(rename = "Plugin")]
    Plugin,
}

impl SpecialKind {
    /// All supported special kinds in canonical order.
    pub const ALL: [Self; 15] = [
        Self::MemoryContext,
        Self::MemoryChange,
        Self::ToolPermissions,
        Self::ToolUnavailable,
        Self::BackgroundTaskSnapshot,
        Self::UnfinishedToolCalls,
        Self::ForkHint,
        Self::RestartNotice,
        Self::ErrorContext,
        Self::Correction,
        Self::TaskInstruction,
        Self::SubagentPrompt,
        Self::JobNotification,
        Self::SubagentNotification,
        Self::Plugin,
    ];

    /// Parse the canonical PascalCase wire name.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "MemoryContext" => Self::MemoryContext,
            "MemoryChange" => Self::MemoryChange,
            "ToolPermissions" => Self::ToolPermissions,
            "ToolUnavailable" => Self::ToolUnavailable,
            "BackgroundTaskSnapshot" => Self::BackgroundTaskSnapshot,
            "UnfinishedToolCalls" => Self::UnfinishedToolCalls,
            "ForkHint" => Self::ForkHint,
            "RestartNotice" => Self::RestartNotice,
            "ErrorContext" => Self::ErrorContext,
            "Correction" => Self::Correction,
            "TaskInstruction" => Self::TaskInstruction,
            "SubagentPrompt" => Self::SubagentPrompt,
            "JobNotification" => Self::JobNotification,
            "SubagentNotification" => Self::SubagentNotification,
            "Plugin" => Self::Plugin,
            _ => return None,
        })
    }

    /// Canonical PascalCase wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MemoryContext => "MemoryContext",
            Self::MemoryChange => "MemoryChange",
            Self::ToolPermissions => "ToolPermissions",
            Self::ToolUnavailable => "ToolUnavailable",
            Self::BackgroundTaskSnapshot => "BackgroundTaskSnapshot",
            Self::UnfinishedToolCalls => "UnfinishedToolCalls",
            Self::ForkHint => "ForkHint",
            Self::RestartNotice => "RestartNotice",
            Self::ErrorContext => "ErrorContext",
            Self::Correction => "Correction",
            Self::TaskInstruction => "TaskInstruction",
            Self::SubagentPrompt => "SubagentPrompt",
            Self::JobNotification => "JobNotification",
            Self::SubagentNotification => "SubagentNotification",
            Self::Plugin => "Plugin",
        }
    }

    /// Whether this kind is one of the transitional core memory kinds removed in P2.
    pub const fn is_core_memory(self) -> bool {
        matches!(
            self,
            Self::MemoryContext | Self::MemoryChange | Self::TaskInstruction | Self::Correction
        )
    }
}

impl fmt::Display for SpecialKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Memory change tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryChangeTier {
    /// Detailed logical diff entries.
    Details,
    /// Changed logical page list.
    Files,
    /// Invalidation notice when a safe diff is unavailable.
    Invalidated,
}

impl MemoryChangeTier {
    /// Canonical wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Details => "details",
            Self::Files => "files",
            Self::Invalidated => "invalidated",
        }
    }

    /// Parse canonical wire name.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "details" => Self::Details,
            "files" => Self::Files,
            "invalidated" => Self::Invalidated,
            _ => return None,
        })
    }
}

/// Memory change logical operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryChangeOp {
    /// Added entry or page.
    Added,
    /// Updated entry or page.
    Updated,
    /// Superseded old entry version.
    Superseded,
    /// Merged entries.
    Merged,
    /// Removed/archived entry.
    Removed,
}

impl MemoryChangeOp {
    /// Canonical wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::Updated => "updated",
            Self::Superseded => "superseded",
            Self::Merged => "merged",
            Self::Removed => "removed",
        }
    }

    /// Parse canonical wire name.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "added" => Self::Added,
            "updated" => Self::Updated,
            "superseded" => Self::Superseded,
            "merged" => Self::Merged,
            "removed" => Self::Removed,
            _ => return None,
        })
    }
}

/// Logical change entry in `MemoryChangeBlock`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MemoryChangeEntry {
    /// Logical operation.
    pub op: MemoryChangeOp,
    /// Logical entry/page reference.
    #[serde(rename = "ref")]
    pub ref_id: String,
    /// Memory kind (`rules`/`facts`/`knowledge`).
    pub kind: String,
    /// Logical page path.
    pub page: String,
    /// Single-line bounded summary.
    pub summary: String,
    /// Optional related logical refs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub related: Vec<String>,
}

/// Logical page summary in `MemoryChangeBlock` tier `files`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MemoryChangePage {
    /// Logical page path.
    pub page: String,
    /// Memory kind.
    pub kind: String,
    /// Summary of changes on the page.
    pub summary: String,
}

/// Typed payload for `MemoryChange` (also called `MemoryChangeBlock`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MemoryChangeBlock {
    /// Revision the thread synced from.
    pub from_revision: u64,
    /// Revision the thread synced to.
    pub to_revision: u64,
    /// Selected degradation tier.
    pub tier: MemoryChangeTier,
    /// Logical diff entries for tier `details`.
    pub changes: Vec<MemoryChangeEntry>,
    /// Changed logical page list for tier `files`.
    pub pages: Vec<MemoryChangePage>,
    /// Optional summary / invalidation notice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

/// `MemoryContext` payload: bare full context body without outer marker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MemoryContextPayload {
    /// Current `render_context` bare body.
    pub body: String,
}

/// `ToolPermissions` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ToolPermissionsPayload {
    /// Allowed tool names.
    pub allowed: Vec<String>,
    /// Forbidden tool names.
    pub forbidden: Vec<String>,
    /// Fixed human-readable explanation.
    pub message: String,
}

/// `ToolUnavailable` status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolUnavailableStatus {
    /// One or more referenced tools are missing.
    Unavailable,
    /// Previously unavailable tools are available again.
    Available,
}

impl ToolUnavailableStatus {
    /// Canonical wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::Available => "available",
        }
    }

    /// Parse canonical wire name.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "unavailable" => Self::Unavailable,
            "available" => Self::Available,
            _ => return None,
        })
    }
}

/// `ToolUnavailable` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ToolUnavailablePayload {
    /// Availability transition status.
    pub status: ToolUnavailableStatus,
    /// Fixed deterministic message for the status.
    pub message: String,
    /// Sorted unique tool names.
    pub tools: Vec<String>,
}

/// One background Job snapshot entry (no output).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BackgroundTaskJob {
    /// Job identifier.
    pub job_id: ToolCallId,
    /// Originating tool call identifier.
    pub call_id: ToolCallId,
    /// Tool name.
    pub tool_name: String,
    /// Optional Job type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_type: Option<JobType>,
    /// Current Job status.
    pub status: JobStatus,
    /// Optional subagent child thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_thread_id: Option<ThreadId>,
    /// Optional task description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// `BackgroundTaskSnapshot` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BackgroundTaskSnapshotPayload {
    /// Source thread identifier.
    pub source_thread_id: ThreadId,
    /// Active referenced Waitable Jobs (no output).
    pub jobs: Vec<BackgroundTaskJob>,
}

/// One unfinished tool call summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UnfinishedToolCall {
    /// Tool call identifier.
    pub call_id: ToolCallId,
    /// Tool name.
    pub tool_name: String,
    /// Fixed cancellation reason.
    pub reason: String,
}

/// `UnfinishedToolCalls` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UnfinishedToolCallsPayload {
    /// Unfinished calls in deterministic order.
    pub calls: Vec<UnfinishedToolCall>,
}

/// `ForkHint` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ForkHintPayload {
    /// Source thread identifier.
    pub source_thread_id: ThreadId,
    /// Optional protocol title merged into the hint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Fixed hint message.
    pub message: String,
}

/// `RestartNotice` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RestartNoticePayload {
    /// One-based resume attempt.
    pub attempt: u32,
    /// Fixed restart continuation message.
    pub message: String,
}

/// `ErrorContext` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ErrorContextPayload {
    /// Optional machine-readable Agos code (serialized as null when absent).
    pub agos_code: Option<String>,
    /// Error message.
    pub message: String,
    /// Always false for persisted terminal errors.
    pub retryable: bool,
}

/// Task/root reference in a `Correction` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CorrectionTaskRef {
    /// Root turn identifier.
    pub root_turn_id: TurnId,
    /// Task thread identifier.
    pub thread_id: ThreadId,
    /// Optional opaque task tag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_tag: Option<TaskTag>,
}

/// `Correction` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CorrectionPayload {
    /// Short previous validation error.
    pub previous_error: String,
    /// Reference back to the original task/root/thread.
    pub task_ref: CorrectionTaskRef,
    /// One-based correction attempt (at most 2 in v0).
    pub correction_attempt: u32,
}

/// Task instruction kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskInstructionKind {
    /// Recall task instruction.
    Recall,
    /// Collector task instruction.
    Collect,
    /// Tidy task instruction.
    Tidy,
}

impl TaskInstructionKind {
    /// Canonical wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Recall => "recall",
            Self::Collect => "collect",
            Self::Tidy => "tidy",
        }
    }

    /// Parse canonical wire name.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "recall" => Self::Recall,
            "collect" => Self::Collect,
            "tidy" => Self::Tidy,
            _ => return None,
        })
    }

    /// Marker for this task kind.
    pub const fn marker(self) -> &'static str {
        match self {
            Self::Recall => MEMORY_RECALL_MARKER,
            Self::Collect => MEMORY_COLLECT_MARKER,
            Self::Tidy => MEMORY_TIDY_MARKER,
        }
    }
}

/// `TaskInstruction` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TaskInstructionPayload {
    /// Task kind.
    pub task_kind: TaskInstructionKind,
    /// Prompt version token.
    pub task_version: String,
    /// Bare instruction body without outer marker.
    pub body: String,
}

/// `SubagentPrompt` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SubagentPromptPayload {
    /// Prompt body.
    pub prompt: String,
    /// Parent thread identifier.
    pub parent_thread_id: ThreadId,
    /// Optional task description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// `JobNotification` status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobNotificationStatus {
    /// Job completed.
    Completed,
    /// Job failed.
    Failed,
    /// Job cancelled.
    Cancelled,
    /// Job is running/backgrounded.
    Running,
    /// Job moved to background observation.
    Backgrounded,
}

impl JobNotificationStatus {
    /// Canonical wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Running => "running",
            Self::Backgrounded => "backgrounded",
        }
    }

    /// Parse canonical wire name.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            "running" => Self::Running,
            "backgrounded" => Self::Backgrounded,
            _ => return None,
        })
    }
}

/// `JobNotification` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobNotificationPayload {
    /// Job identifier.
    pub job_id: ToolCallId,
    /// Originating call identifier.
    pub call_id: ToolCallId,
    /// Tool name.
    pub tool_name: String,
    /// Notification status.
    pub status: JobNotificationStatus,
    /// Stable notice kind (e.g. `job_completed`).
    pub notice: String,
    /// Optional text output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    /// Optional error text / structured error summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Optional timeout flag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<bool>,
    /// Optional truncation flag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<bool>,
    /// Optional subagent child identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_thread_id: Option<ThreadId>,
    /// Optional task description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional restart-cancel marker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_cancel: Option<bool>,
}

/// `SubagentNotification` state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SubagentNotificationState {
    /// Completed successfully.
    Completed,
    /// Failed.
    Failed,
    /// Cancelled.
    Cancelled,
}

impl SubagentNotificationState {
    /// Canonical wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Parse canonical wire name.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            _ => return None,
        })
    }
}

/// `SubagentNotification` payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SubagentNotificationPayload {
    /// Child thread identifier.
    pub child_thread_id: ThreadId,
    /// Optional parent thread identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_thread_id: Option<ThreadId>,
    /// Terminal subagent state.
    pub state: SubagentNotificationState,
    /// Optional task description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Result body.
    pub body: String,
}

/// Self-contained payload of a generic `SpecialKind::Plugin` block.
#[derive(Debug, Clone, PartialEq)]
pub struct PluginBlockPayload {
    /// Owning plugin identifier (`PluginId` rules).
    pub plugin_id: String,
    /// Documented plugin kind token (for example `memory.context`).
    pub plugin_kind: String,
    /// Sanitized non-empty model-visible body (without outer marker).
    pub body: String,
    /// Optional canonical structured data (no null/float, bounded by 64 KiB).
    pub data: Option<JsonValue>,
}

impl PluginBlockPayload {
    /// Construct and validate a Plugin block payload.
    pub fn new(
        plugin_id: impl Into<String>,
        plugin_kind: impl Into<String>,
        body: impl Into<String>,
        data: Option<JsonValue>,
    ) -> Result<Self, SpecialBlockError> {
        let payload = Self {
            plugin_id: plugin_id.into(),
            plugin_kind: plugin_kind.into(),
            body: body.into(),
            data,
        };
        payload.validate()?;
        Ok(payload)
    }

    /// Derive the deterministic marker for this payload at `format_version`.
    pub fn marker(&self, format_version: u16) -> Result<String, SpecialBlockError> {
        derive_plugin_marker(&self.plugin_id, &self.plugin_kind, format_version)
    }

    /// Strict payload validation.
    pub fn validate(&self) -> Result<(), SpecialBlockError> {
        validate_plugin_id(&self.plugin_id)?;
        validate_plugin_kind(&self.plugin_kind)?;
        if self.body.trim().is_empty() {
            return Err(SpecialBlockError::new(
                "plugin block body must not be empty",
            ));
        }
        if self.body.len() > PLUGIN_BLOCK_MAX_BODY_BYTES {
            return Err(SpecialBlockError::new(format!(
                "plugin block body exceeds {PLUGIN_BLOCK_MAX_BODY_BYTES} bytes"
            )));
        }
        if self.body.contains("<agos_plugin_") || self.body.contains("</agos_plugin_") {
            return Err(SpecialBlockError::new(
                "plugin block body must be sanitized and must not contain plugin marker tags",
            ));
        }
        for marker in ALL_SPECIAL_MARKERS {
            let inner = &marker[1..marker.len() - 1];
            let close = format!("</{inner}>");
            if self.body.contains(marker) || self.body.contains(&close) {
                return Err(SpecialBlockError::new(
                    "plugin block body must be sanitized and must not contain special marker tags",
                ));
            }
        }
        if let Some(data) = &self.data {
            validate_plugin_data(data)?;
        }
        Ok(())
    }
}

/// Build one validated canonical Plugin special block with sanitized body.
///
/// Shared by kernel `enqueue_plugin_block` and thread hook draft collection so
/// both paths apply identical sanitize -> payload -> provenance ordering.
pub fn build_plugin_block(
    plugin_id: &str,
    plugin_kind: impl Into<String>,
    body: &str,
    data: Option<JsonValue>,
) -> Result<SpecialBlock, SpecialBlockError> {
    let body = sanitize_special_text(body);
    let payload = PluginBlockPayload::new(plugin_id.to_owned(), plugin_kind, body, data)?;
    SpecialBlock::new(
        SpecialPayload::Plugin(payload),
        Provenance::Plugin {
            plugin_id: plugin_id.to_owned(),
        },
    )
}

fn validate_plugin_data(value: &JsonValue) -> Result<(), SpecialBlockError> {
    fn walk(value: &JsonValue, depth: usize) -> Result<(), SpecialBlockError> {
        if depth > PLUGIN_DATA_MAX_DEPTH {
            return Err(SpecialBlockError::new(
                "plugin block data exceeds maximum nesting depth",
            ));
        }
        match value {
            JsonValue::Null => Err(SpecialBlockError::new(
                "plugin block data must not contain null",
            )),
            JsonValue::Float(_) => Err(SpecialBlockError::new(
                "plugin block data must not contain floats",
            )),
            JsonValue::Bool(_)
            | JsonValue::Integer(_)
            | JsonValue::Unsigned(_)
            | JsonValue::String(_) => Ok(()),
            JsonValue::Array(values) => {
                for item in values {
                    walk(item, depth + 1)?;
                }
                Ok(())
            }
            JsonValue::Object(entries) => {
                for item in entries.values() {
                    walk(item, depth + 1)?;
                }
                Ok(())
            }
        }
    }
    walk(value, 0)?;
    let size = value.to_canonical_json_string().len();
    if size > PLUGIN_BLOCK_MAX_DATA_BYTES {
        return Err(SpecialBlockError::new(format!(
            "plugin block data exceeds {PLUGIN_BLOCK_MAX_DATA_BYTES} bytes"
        )));
    }
    Ok(())
}

/// Strongly typed special block payload (one variant per kind).
#[derive(Debug, Clone, PartialEq)]
pub enum SpecialPayload {
    /// `MemoryContext`.
    MemoryContext(MemoryContextPayload),
    /// `MemoryChange` (`MemoryChangeBlock`).
    MemoryChange(MemoryChangeBlock),
    /// `ToolPermissions`.
    ToolPermissions(ToolPermissionsPayload),
    /// `ToolUnavailable`.
    ToolUnavailable(ToolUnavailablePayload),
    /// `BackgroundTaskSnapshot`.
    BackgroundTaskSnapshot(BackgroundTaskSnapshotPayload),
    /// `UnfinishedToolCalls`.
    UnfinishedToolCalls(UnfinishedToolCallsPayload),
    /// `ForkHint`.
    ForkHint(ForkHintPayload),
    /// `RestartNotice`.
    RestartNotice(RestartNoticePayload),
    /// `ErrorContext`.
    ErrorContext(ErrorContextPayload),
    /// `Correction`.
    Correction(CorrectionPayload),
    /// `TaskInstruction`.
    TaskInstruction(TaskInstructionPayload),
    /// `SubagentPrompt`.
    SubagentPrompt(SubagentPromptPayload),
    /// `JobNotification`.
    JobNotification(JobNotificationPayload),
    /// `SubagentNotification`.
    SubagentNotification(SubagentNotificationPayload),
    /// Generic `Plugin` block envelope.
    Plugin(PluginBlockPayload),
}

impl SpecialPayload {
    /// Return the special kind matching this payload variant.
    pub fn kind(&self) -> SpecialKind {
        match self {
            Self::MemoryContext(_) => SpecialKind::MemoryContext,
            Self::MemoryChange(_) => SpecialKind::MemoryChange,
            Self::ToolPermissions(_) => SpecialKind::ToolPermissions,
            Self::ToolUnavailable(_) => SpecialKind::ToolUnavailable,
            Self::BackgroundTaskSnapshot(_) => SpecialKind::BackgroundTaskSnapshot,
            Self::UnfinishedToolCalls(_) => SpecialKind::UnfinishedToolCalls,
            Self::ForkHint(_) => SpecialKind::ForkHint,
            Self::RestartNotice(_) => SpecialKind::RestartNotice,
            Self::ErrorContext(_) => SpecialKind::ErrorContext,
            Self::Correction(_) => SpecialKind::Correction,
            Self::TaskInstruction(_) => SpecialKind::TaskInstruction,
            Self::SubagentPrompt(_) => SpecialKind::SubagentPrompt,
            Self::JobNotification(_) => SpecialKind::JobNotification,
            Self::SubagentNotification(_) => SpecialKind::SubagentNotification,
            Self::Plugin(_) => SpecialKind::Plugin,
        }
    }

    /// Stable marker for this payload at the current envelope format version.
    pub fn marker(&self) -> String {
        self.marker_for_version(SPECIAL_FORMAT_VERSION)
    }

    /// Stable marker derived for the given envelope format version.
    pub fn marker_for_version(&self, format_version: u16) -> String {
        match self {
            Self::MemoryContext(_) => MEMORY_CONTEXT_MARKER.to_owned(),
            Self::MemoryChange(_) => MEMORY_CHANGE_MARKER.to_owned(),
            Self::ToolPermissions(_) => TOOL_PERMISSIONS_MARKER.to_owned(),
            Self::ToolUnavailable(_) => TOOL_UNAVAILABLE_MARKER.to_owned(),
            Self::BackgroundTaskSnapshot(_) => BACKGROUND_TASK_SNAPSHOT_MARKER.to_owned(),
            Self::UnfinishedToolCalls(_) => UNFINISHED_TOOL_CALLS_MARKER.to_owned(),
            Self::ForkHint(_) => FORK_HINT_MARKER.to_owned(),
            Self::RestartNotice(_) => RESTART_NOTICE_MARKER.to_owned(),
            Self::ErrorContext(_) => ERROR_CONTEXT_MARKER.to_owned(),
            Self::Correction(_) => CORRECTION_MARKER.to_owned(),
            Self::TaskInstruction(payload) => payload.task_kind.marker().to_owned(),
            Self::SubagentPrompt(_) => SUBAGENT_PROMPT_MARKER.to_owned(),
            Self::JobNotification(_) => JOB_NOTIFICATION_MARKER.to_owned(),
            Self::SubagentNotification(_) => SUBAGENT_NOTIFICATION_MARKER.to_owned(),
            Self::Plugin(payload) => {
                raw_plugin_marker(&payload.plugin_id, &payload.plugin_kind, format_version)
            }
        }
    }

    /// Return a copy with canonical special markers neutralized in text fields.
    pub fn sanitize_markers(self) -> Self {
        let clean = sanitize_special_text;
        match self {
            Self::MemoryContext(mut payload) => {
                payload.body = clean(&payload.body);
                Self::MemoryContext(payload)
            }
            Self::MemoryChange(mut payload) => {
                payload.summary = payload.summary.map(|value| clean(&value));
                for entry in &mut payload.changes {
                    entry.ref_id = clean(&entry.ref_id);
                    entry.kind = clean(&entry.kind);
                    entry.page = clean(&entry.page);
                    entry.summary = clean(&entry.summary);
                    entry.related = entry.related.iter().map(|value| clean(value)).collect();
                }
                for page in &mut payload.pages {
                    page.page = clean(&page.page);
                    page.kind = clean(&page.kind);
                    page.summary = clean(&page.summary);
                }
                Self::MemoryChange(payload)
            }
            Self::ToolPermissions(mut payload) => {
                payload.message = clean(&payload.message);
                payload.allowed = payload.allowed.iter().map(|value| clean(value)).collect();
                payload.forbidden = payload.forbidden.iter().map(|value| clean(value)).collect();
                Self::ToolPermissions(payload)
            }
            Self::ToolUnavailable(mut payload) => {
                payload.message = clean(&payload.message);
                payload.tools = payload.tools.iter().map(|value| clean(value)).collect();
                Self::ToolUnavailable(payload)
            }
            Self::BackgroundTaskSnapshot(mut payload) => {
                for job in &mut payload.jobs {
                    job.tool_name = clean(&job.tool_name);
                    job.description = job.description.take().map(|value| clean(&value));
                }
                Self::BackgroundTaskSnapshot(payload)
            }
            Self::UnfinishedToolCalls(mut payload) => {
                for call in &mut payload.calls {
                    call.tool_name = clean(&call.tool_name);
                    call.reason = clean(&call.reason);
                }
                Self::UnfinishedToolCalls(payload)
            }
            Self::ForkHint(mut payload) => {
                payload.title = payload.title.map(|value| clean(&value));
                payload.message = clean(&payload.message);
                Self::ForkHint(payload)
            }
            Self::RestartNotice(mut payload) => {
                payload.message = clean(&payload.message);
                Self::RestartNotice(payload)
            }
            Self::ErrorContext(mut payload) => {
                payload.agos_code = payload.agos_code.map(|value| clean(&value));
                payload.message = clean(&payload.message);
                Self::ErrorContext(payload)
            }
            Self::Correction(mut payload) => {
                payload.previous_error = clean(&payload.previous_error);
                payload.task_ref.task_tag = payload.task_ref.task_tag.map(|mut tag| {
                    tag = TaskTag::new(clean(tag.as_str()));
                    tag
                });
                Self::Correction(payload)
            }
            Self::TaskInstruction(mut payload) => {
                payload.task_version = clean(&payload.task_version);
                payload.body = clean(&payload.body);
                Self::TaskInstruction(payload)
            }
            Self::SubagentPrompt(mut payload) => {
                payload.prompt = clean(&payload.prompt);
                payload.description = payload.description.map(|value| clean(&value));
                Self::SubagentPrompt(payload)
            }
            Self::JobNotification(mut payload) => {
                payload.tool_name = clean(&payload.tool_name);
                payload.notice = clean(&payload.notice);
                payload.output = payload.output.map(|value| clean(&value));
                payload.error = payload.error.map(|value| clean(&value));
                payload.description = payload.description.map(|value| clean(&value));
                Self::JobNotification(payload)
            }
            Self::SubagentNotification(mut payload) => {
                payload.description = payload.description.map(|value| clean(&value));
                payload.body = clean(&payload.body);
                Self::SubagentNotification(payload)
            }
            Self::Plugin(mut payload) => {
                payload.body = clean(&payload.body);
                Self::Plugin(payload)
            }
        }
    }

    /// Validate payload fields and empty values.
    pub fn validate(&self) -> Result<(), SpecialBlockError> {
        match self {
            Self::MemoryContext(payload) => require_non_empty("memory context body", &payload.body),
            Self::MemoryChange(payload) => validate_memory_change(payload),
            Self::ToolPermissions(payload) => {
                require_non_empty("tool permissions message", &payload.message)?;
                validate_names("allowed", &payload.allowed)?;
                validate_names("forbidden", &payload.forbidden)
            }
            Self::ToolUnavailable(payload) => {
                require_non_empty("tool unavailable message", &payload.message)?;
                let expected = match payload.status {
                    ToolUnavailableStatus::Unavailable => TOOL_UNAVAILABLE_MESSAGE,
                    ToolUnavailableStatus::Available => TOOL_AVAILABLE_MESSAGE,
                };
                if payload.message != expected {
                    return Err(SpecialBlockError::new(
                        "tool unavailable message must equal the fixed status message",
                    ));
                }
                if payload.tools.is_empty() {
                    return Err(SpecialBlockError::new(
                        "tool unavailable tools must not be empty",
                    ));
                }
                let mut previous: Option<&str> = None;
                for tool in &payload.tools {
                    require_non_empty("tool unavailable tool name", tool)?;
                    if let Some(previous) = previous
                        && previous >= tool.as_str()
                    {
                        return Err(SpecialBlockError::new(
                            "tool unavailable tools must be strictly sorted and unique",
                        ));
                    }
                    previous = Some(tool);
                }
                Ok(())
            }
            Self::BackgroundTaskSnapshot(payload) => {
                if payload.jobs.is_empty() {
                    return Err(SpecialBlockError::new(
                        "background task snapshot must not be empty",
                    ));
                }
                for job in &payload.jobs {
                    require_non_empty("background task tool_name", &job.tool_name)?;
                    if let Some(description) = &job.description {
                        require_non_empty("background task description", description)?;
                    }
                }
                Ok(())
            }
            Self::UnfinishedToolCalls(payload) => {
                if payload.calls.is_empty() {
                    return Err(SpecialBlockError::new(
                        "unfinished tool calls must not be empty",
                    ));
                }
                let mut seen = std::collections::BTreeSet::new();
                for call in &payload.calls {
                    require_non_empty("unfinished tool call tool_name", &call.tool_name)?;
                    if call.reason != UNFINISHED_TOOL_CALL_REASON {
                        return Err(SpecialBlockError::new(
                            "unfinished tool call reason must be cancelled_by_fork",
                        ));
                    }
                    if !seen.insert(call.call_id.clone()) {
                        return Err(SpecialBlockError::new(
                            "unfinished tool calls must not repeat call_id",
                        ));
                    }
                }
                Ok(())
            }
            Self::ForkHint(payload) => {
                if payload.message != FORK_HINT_MESSAGE {
                    return Err(SpecialBlockError::new(
                        "fork hint message must equal the fixed text",
                    ));
                }
                if let Some(title) = &payload.title {
                    require_non_empty("fork hint title", title)?;
                }
                Ok(())
            }
            Self::RestartNotice(payload) => {
                if payload.message != RESTART_NOTICE_MESSAGE {
                    return Err(SpecialBlockError::new(
                        "restart notice message must equal the fixed text",
                    ));
                }
                if !(1..=10).contains(&payload.attempt) {
                    return Err(SpecialBlockError::new(
                        "restart notice attempt must be 1..=10",
                    ));
                }
                Ok(())
            }
            Self::ErrorContext(payload) => {
                require_non_empty("error context message", &payload.message)?;
                if payload.retryable {
                    return Err(SpecialBlockError::new(
                        "error context retryable must be false",
                    ));
                }
                if let Some(code) = &payload.agos_code {
                    require_non_empty("error context agos_code", code)?;
                }
                Ok(())
            }
            Self::Correction(payload) => {
                require_non_empty("correction previous_error", &payload.previous_error)?;
                if !(1..=2).contains(&payload.correction_attempt) {
                    return Err(SpecialBlockError::new("correction attempt must be 1..=2"));
                }
                if let Some(tag) = &payload.task_ref.task_tag {
                    require_non_empty("correction task_tag", tag.as_str())?;
                }
                Ok(())
            }
            Self::TaskInstruction(payload) => {
                require_non_empty("task instruction task_version", &payload.task_version)?;
                require_non_empty("task instruction body", &payload.body)
            }
            Self::SubagentPrompt(payload) => {
                require_non_empty("subagent prompt", &payload.prompt)?;
                if let Some(description) = &payload.description {
                    require_non_empty("subagent description", description)?;
                }
                Ok(())
            }
            Self::JobNotification(payload) => {
                require_non_empty("job notification tool_name", &payload.tool_name)?;
                require_non_empty("job notification notice", &payload.notice)?;
                if let Some(error) = &payload.error {
                    require_non_empty("job notification error", error)?;
                }
                if let Some(description) = &payload.description {
                    require_non_empty("job notification description", description)?;
                }
                Ok(())
            }
            Self::SubagentNotification(payload) => {
                require_non_empty("subagent notification body", &payload.body)?;
                if let Some(description) = &payload.description {
                    require_non_empty("subagent notification description", description)?;
                }
                Ok(())
            }
            Self::Plugin(payload) => payload.validate(),
        }
    }

    /// Return whether any string field contains the outer marker token.
    fn contains_marker(&self, marker: &str) -> bool {
        let mut strings = Vec::new();
        match self {
            Self::MemoryContext(payload) => strings.push(payload.body.as_str()),
            Self::MemoryChange(payload) => {
                if let Some(summary) = &payload.summary {
                    strings.push(summary.as_str());
                }
                for entry in &payload.changes {
                    strings.extend([
                        entry.ref_id.as_str(),
                        entry.kind.as_str(),
                        entry.page.as_str(),
                        entry.summary.as_str(),
                    ]);
                    strings.extend(entry.related.iter().map(String::as_str));
                }
                for page in &payload.pages {
                    strings.extend([
                        page.page.as_str(),
                        page.kind.as_str(),
                        page.summary.as_str(),
                    ]);
                }
            }
            Self::ToolPermissions(payload) => {
                strings.push(payload.message.as_str());
                strings.extend(payload.allowed.iter().map(String::as_str));
                strings.extend(payload.forbidden.iter().map(String::as_str));
            }
            Self::ToolUnavailable(payload) => {
                strings.push(payload.message.as_str());
                strings.extend(payload.tools.iter().map(String::as_str));
            }
            Self::BackgroundTaskSnapshot(payload) => {
                for job in &payload.jobs {
                    strings.push(job.tool_name.as_str());
                    if let Some(description) = &job.description {
                        strings.push(description.as_str());
                    }
                }
            }
            Self::UnfinishedToolCalls(payload) => {
                for call in &payload.calls {
                    strings.extend([call.tool_name.as_str(), call.reason.as_str()]);
                }
            }
            Self::ForkHint(payload) => {
                strings.push(payload.message.as_str());
                if let Some(title) = &payload.title {
                    strings.push(title.as_str());
                }
            }
            Self::RestartNotice(payload) => strings.push(payload.message.as_str()),
            Self::ErrorContext(payload) => {
                strings.push(payload.message.as_str());
                if let Some(code) = &payload.agos_code {
                    strings.push(code.as_str());
                }
            }
            Self::Correction(payload) => {
                strings.push(payload.previous_error.as_str());
                if let Some(tag) = &payload.task_ref.task_tag {
                    strings.push(tag.as_str());
                }
            }
            Self::TaskInstruction(payload) => {
                strings.extend([payload.task_version.as_str(), payload.body.as_str()]);
            }
            Self::SubagentPrompt(payload) => {
                strings.push(payload.prompt.as_str());
                if let Some(description) = &payload.description {
                    strings.push(description.as_str());
                }
            }
            Self::JobNotification(payload) => {
                strings.extend([payload.tool_name.as_str(), payload.notice.as_str()]);
                if let Some(output) = &payload.output {
                    strings.push(output.as_str());
                }
                if let Some(error) = &payload.error {
                    strings.push(error.as_str());
                }
                if let Some(description) = &payload.description {
                    strings.push(description.as_str());
                }
            }
            Self::SubagentNotification(payload) => {
                strings.push(payload.body.as_str());
                if let Some(description) = &payload.description {
                    strings.push(description.as_str());
                }
            }
            Self::Plugin(payload) => {
                strings.push(payload.body.as_str());
            }
        }
        strings.iter().any(|value| value.contains(marker))
    }
}

fn validate_memory_change(payload: &MemoryChangeBlock) -> Result<(), SpecialBlockError> {
    if payload.to_revision <= payload.from_revision {
        return Err(SpecialBlockError::new(
            "memory change to_revision must be greater than from_revision",
        ));
    }
    for entry in &payload.changes {
        require_non_empty("memory change ref", &entry.ref_id)?;
        require_non_empty("memory change kind", &entry.kind)?;
        require_non_empty("memory change page", &entry.page)?;
        require_non_empty("memory change summary", &entry.summary)?;
        for related in &entry.related {
            require_non_empty("memory change related ref", related)?;
        }
    }
    for page in &payload.pages {
        require_non_empty("memory change page path", &page.page)?;
        require_non_empty("memory change page kind", &page.kind)?;
        require_non_empty("memory change page summary", &page.summary)?;
    }
    if let Some(summary) = &payload.summary {
        require_non_empty("memory change summary", summary)?;
    }
    match payload.tier {
        MemoryChangeTier::Details if payload.changes.is_empty() => {
            return Err(SpecialBlockError::new(
                "memory change details tier requires non-empty changes",
            ));
        }
        MemoryChangeTier::Files if payload.pages.is_empty() => {
            return Err(SpecialBlockError::new(
                "memory change files tier requires non-empty pages",
            ));
        }
        MemoryChangeTier::Invalidated => {
            let Some(summary) = &payload.summary else {
                return Err(SpecialBlockError::new(
                    "memory change invalidated tier requires summary",
                ));
            };
            require_non_empty("memory change summary", summary)?;
        }
        _ => {}
    }
    Ok(())
}

fn validate_names(label: &str, names: &[String]) -> Result<(), SpecialBlockError> {
    let mut seen = std::collections::BTreeSet::new();
    for name in names {
        require_non_empty(label, name)?;
        if !seen.insert(name.as_str()) {
            return Err(SpecialBlockError::new(format!(
                "{label} must not contain duplicate tool names"
            )));
        }
    }
    Ok(())
}

fn require_non_empty(label: &str, value: &str) -> Result<(), SpecialBlockError> {
    if value.is_empty() {
        return Err(SpecialBlockError::new(format!("{label} must not be empty")));
    }
    Ok(())
}

/// A canonical special block: one `ContentBlock::Special` value.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SpecialBlock {
    /// Special kind.
    pub kind: SpecialKind,
    /// Stable marker string.
    pub marker: String,
    /// Block provenance (never user).
    pub provenance: Provenance,
    /// Supported format version (v0 is 1).
    pub format_version: u16,
    /// Strongly typed payload.
    pub payload: SpecialPayload,
}

impl SpecialBlock {
    /// Construct and validate a special block from a typed payload and provenance.
    pub fn new(payload: SpecialPayload, provenance: Provenance) -> Result<Self, SpecialBlockError> {
        let block = Self {
            kind: payload.kind(),
            marker: payload.marker(),
            provenance,
            format_version: SPECIAL_FORMAT_VERSION,
            payload,
        };
        block.validate()?;
        Ok(block)
    }

    /// Strict structural and semantic validation.
    pub fn validate(&self) -> Result<(), SpecialBlockError> {
        if self.format_version != SPECIAL_FORMAT_VERSION {
            return Err(SpecialBlockError::new(format!(
                "unsupported special block format_version {}",
                self.format_version
            )));
        }
        if self.kind != self.payload.kind() {
            return Err(SpecialBlockError::new(
                "special block kind does not match payload variant",
            ));
        }
        if self.marker != self.payload.marker_for_version(self.format_version) {
            return Err(SpecialBlockError::new(
                "special block marker does not match kind",
            ));
        }
        validate_special_provenance(&self.provenance)?;
        match (&self.payload, &self.provenance) {
            (SpecialPayload::Plugin(payload), Provenance::Plugin { plugin_id })
                if plugin_id == &payload.plugin_id => {}
            (SpecialPayload::Plugin(_), _) => {
                return Err(SpecialBlockError::new(
                    "plugin block provenance must be plugin with matching plugin_id",
                ));
            }
            (_, Provenance::Plugin { .. }) => {
                return Err(SpecialBlockError::new(
                    "plugin provenance is only valid for Plugin blocks",
                ));
            }
            _ => {}
        }
        self.payload.validate()?;
        if self.payload.contains_marker(self.marker.as_str()) {
            return Err(SpecialBlockError::new(
                "special block payload must not contain its outer marker",
            ));
        }
        Ok(())
    }
}

impl Serialize for SpecialPayload {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.to_json_value().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SpecialBlock {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = JsonValue::deserialize(deserializer)?;
        Self::from_json_value(&value).map_err(serde::de::Error::custom)
    }
}

/// Validate special-block rules on a message (no-op when no Special block exists).
pub fn validate_special_message(message: &Message) -> Result<(), SpecialBlockError> {
    validate_special_content(&message.source, message.item_type, &message.content)
}

/// Validate special-block rules on arbitrary content (message or inbox item).
pub fn validate_special_content(
    source: &MessageSource,
    item_type: Option<ItemType>,
    content: &[ContentBlock],
) -> Result<(), SpecialBlockError> {
    let special_count = content
        .iter()
        .filter(|block| matches!(block, ContentBlock::Special(_)))
        .count();
    if special_count == 0 {
        return Ok(());
    }
    if special_count != 1 || content.len() != 1 {
        return Err(SpecialBlockError::new(
            "special block message must contain exactly one Special block and no other blocks",
        ));
    }
    if item_type != Some(ItemType::Synthetic) {
        return Err(SpecialBlockError::new(
            "special block message item_type must be synthetic",
        ));
    }
    if matches!(source, MessageSource::Model) {
        return Err(SpecialBlockError::new(
            "assistant messages cannot contain special blocks",
        ));
    }
    let ContentBlock::Special(block) = &content[0] else {
        unreachable!("special count is one");
    };
    block.validate()?;
    validate_special_source(source, &block.payload, &block.provenance)
}

/// Validate a special-bearing inbox content before persistence/append.
pub fn validate_special_inbox_item(
    item: &crate::inbox::InboxItem,
) -> Result<(), SpecialBlockError> {
    validate_special_content(&item.source, Some(item.item_type), &item.content)
}
