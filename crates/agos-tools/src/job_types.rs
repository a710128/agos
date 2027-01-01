//! Public Job, wait, subagent, notification, and emission types.
//!
//! Spec: docs/architecture/tools.md

use agos_domain::{
    BotId, EventPayload, InboxItem, JobStatus, JobType, JsonValue, MessageId, ThreadId, ToolCallId,
    TurnId,
};
use agos_thread::{ToolError, ToolExecution};
use std::collections::BTreeMap;

/// Lifecycle state of a synthetic Job notification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ToolNotificationState {
    /// No notification identifier was allocated.
    None,
    /// Notification identifier allocated, not yet emitted.
    Pending,
    /// Notification was emitted to the owner thread.
    Admitted,
    /// Notification was delivered as a message.
    Delivered,
    /// Notification was cancelled before delivery.
    Cancelled,
    /// Terminal Job result was consumed by a wait call.
    ConsumedByWait,
}

impl ToolNotificationState {
    /// Stable lowercase wire/state string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Pending => "pending",
            Self::Admitted => "admitted",
            Self::Delivered => "delivered",
            Self::Cancelled => "cancelled",
            Self::ConsumedByWait => "consumed_by_wait",
        }
    }
}

/// One engine output for the kernel/composition root.
#[derive(Debug, Clone, PartialEq)]
pub enum ToolEmission {
    /// Durable tool/job event payload to publish in the owning thread batch.
    Event {
        /// Owning Bot.
        bot_id: BotId,
        /// Owning Thread.
        thread_id: ThreadId,
        /// Event payload.
        payload: EventPayload,
    },
    /// Synthetic inbox notification addressed only to the owner thread.
    Notification {
        /// Owning Bot.
        bot_id: BotId,
        /// Owner thread receiving the notification.
        thread_id: ThreadId,
        /// Synthetic inbox item to enqueue.
        item: InboxItem,
    },
}

impl ToolEmission {
    /// Owning Bot identifier.
    pub fn bot_id(&self) -> &BotId {
        match self {
            Self::Event { bot_id, .. } | Self::Notification { bot_id, .. } => bot_id,
        }
    }

    /// Owning Thread identifier.
    pub fn thread_id(&self) -> &ThreadId {
        match self {
            Self::Event { thread_id, .. } | Self::Notification { thread_id, .. } => thread_id,
        }
    }
}

/// Synchronous sink for engine emissions; implementations only enqueue O(1).
pub trait ToolEngineSink: Send + Sync {
    /// Receive one ordered engine emission.
    fn emit(&self, emission: ToolEmission);
}

/// Bounded retention policy for terminal engine records.
///
/// Running records and unresolved wait/notification records are always kept;
/// eligible terminal records are compacted oldest-first once a bound is
/// exceeded. Default bounds are 1024 records per category.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionPolicy {
    /// Maximum retained terminal Job records (including records without a
    /// notification once their result is no longer actively awaited).
    pub max_terminal_jobs: usize,
    /// Maximum retained resolved notification records.
    pub max_notifications: usize,
    /// Maximum retained terminal subagent child records.
    pub max_terminal_subagents: usize,
}

/// Default retention bound per category.
pub const DEFAULT_RETENTION_LIMIT: usize = 1024;

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            max_terminal_jobs: DEFAULT_RETENTION_LIMIT,
            max_notifications: DEFAULT_RETENTION_LIMIT,
            max_terminal_subagents: DEFAULT_RETENTION_LIMIT,
        }
    }
}

impl RetentionPolicy {
    /// Construct a retention policy with explicit per-category bounds.
    pub const fn new(
        max_terminal_jobs: usize,
        max_notifications: usize,
        max_terminal_subagents: usize,
    ) -> Self {
        Self {
            max_terminal_jobs,
            max_notifications,
            max_terminal_subagents,
        }
    }
}

/// Summary of records removed by one retention prune pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RetentionReport {
    /// Removed terminal Job records.
    pub removed_jobs: usize,
    /// Removed resolved notification records.
    pub removed_notifications: usize,
    /// Removed terminal subagent child records.
    pub removed_subagents: usize,
}

/// Public snapshot of one Job record.
#[derive(Debug, Clone, PartialEq)]
pub struct JobInfo {
    /// Job id (equals originating call id).
    pub job_id: ToolCallId,
    /// Originating tool call id.
    pub call_id: ToolCallId,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owner Thread.
    pub thread_id: ThreadId,
    /// Originating turn.
    pub turn_id: TurnId,
    /// Reply message carrying the tool call.
    pub reply_message_id: MessageId,
    /// Tool name.
    pub tool_name: String,
    /// Job type.
    pub job_type: JobType,
    /// Validated tool input.
    pub input: JsonValue,
    /// Whether the job is running in background observation mode.
    pub background: bool,
    /// Current status.
    pub status: JobStatus,
    /// Optional notification inbox id.
    pub notification_id: Option<MessageId>,
    /// Notification lifecycle state.
    pub notification_state: ToolNotificationState,
    /// Optional subagent child thread id.
    pub child_thread_id: Option<ThreadId>,
    /// Optional ToolExecution result.
    pub execution: Option<ToolExecution>,
    /// Optional output text.
    pub output: Option<String>,
    /// Optional ToolError.
    pub error: Option<ToolError>,
    /// Optional timeout marker for wait timeouts.
    pub timeout: Option<bool>,
    /// Whether the notification was suppressed by a successful wait.
    pub notification_suppressed_by_wait: Option<bool>,
    /// Whether this job was converted from foreground to background.
    pub converted_from_foreground: bool,
}

/// Input to create a new Job record and emit `job.started`.
#[derive(Debug, Clone, PartialEq)]
pub struct JobCreate {
    /// Job id (equals `call_id`).
    pub job_id: ToolCallId,
    /// Originating call id.
    pub call_id: ToolCallId,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owner Thread.
    pub thread_id: ThreadId,
    /// Originating turn.
    pub turn_id: TurnId,
    /// Reply message carrying the call.
    pub reply_message_id: MessageId,
    /// Tool name.
    pub tool_name: String,
    /// Job type.
    pub job_type: JobType,
    /// Validated tool input.
    pub input: JsonValue,
    /// Whether started in background mode.
    pub background: bool,
    /// Optional subagent child thread id.
    pub child_thread_id: Option<ThreadId>,
    /// Notification id required when `background` is true.
    pub notification_id: Option<MessageId>,
}

/// Terminal completion delivered by a Job worker.
#[derive(Debug, Clone, PartialEq)]
pub enum JobCompletion {
    /// Worker returned a model-visible result (possibly `is_error`).
    Completed(ToolExecution),
    /// Worker returned a tool error.
    Failed(ToolError),
}

/// Result of waiting for a foreground Job conversion.
#[derive(Debug, Clone, PartialEq)]
pub enum ForegroundOutcome {
    /// Job completed with a result.
    Completed(ToolExecution),
    /// Job failed or was cancelled.
    Failed(ToolError),
    /// Job was converted to background observation.
    Running,
}

/// Outcome of `thread.background` conversion.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BackgroundOutcome {
    /// Jobs converted from foreground to background observation.
    pub backgrounded: Vec<ToolCallId>,
}

/// Lifecycle status of a subagent child thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SubagentStatus {
    /// Child is still running.
    Running,
    /// Child completed successfully.
    Completed,
    /// Child failed.
    Failed,
    /// Child was cancelled.
    Cancelled,
}

/// Terminal outcome delivered for a subagent child.
#[derive(Debug, Clone, PartialEq)]
pub enum SubagentOutcome {
    /// Child completed with output and optional structured result.
    Completed {
        /// Output text.
        output: String,
        /// Optional structured JSON result.
        result: Option<JsonValue>,
    },
    /// Child failed with a tool error.
    Failed {
        /// Error details.
        error: ToolError,
    },
    /// Child was cancelled.
    Cancelled {
        /// Cancellation reason.
        reason: String,
    },
}

/// Public snapshot of one subagent child record.
#[derive(Debug, Clone, PartialEq)]
pub struct SubagentInfo {
    /// Child thread id.
    pub child_thread_id: ThreadId,
    /// Creator parent thread id (the only thread allowed to wait on it).
    pub parent_thread_id: ThreadId,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Originating Job id.
    pub job_id: ToolCallId,
    /// Child status.
    pub status: SubagentStatus,
    /// Output text when completed.
    pub output: Option<String>,
    /// Structured result when completed.
    pub result: Option<JsonValue>,
    /// Error details when failed or cancelled.
    pub error: Option<ToolError>,
    /// Notification id mirrored from the Job.
    pub notification_id: Option<MessageId>,
    /// Notification state mirrored from the Job.
    pub notification_state: ToolNotificationState,
}

impl SubagentInfo {
    pub(crate) fn executed(&self) -> Option<ToolExecution> {
        match self.status {
            SubagentStatus::Completed => {
                let output = self.output.clone().unwrap_or_default();
                let result = self
                    .result
                    .clone()
                    .or_else(|| Some(JsonValue::String(output.clone())));
                Some(ToolExecution {
                    content: output,
                    result,
                    is_error: false,
                })
            }
            _ => None,
        }
    }
}

/// Record of one synthetic notification.
#[derive(Debug, Clone, PartialEq)]
pub struct NotificationRecord {
    /// Originating Job.
    pub job_id: ToolCallId,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owner Thread.
    pub thread_id: ThreadId,
    /// Notification inbox item id.
    pub inbox_id: MessageId,
    /// Current notification state.
    pub state: ToolNotificationState,
    /// Whether the notification wakes the owner thread.
    pub wake: bool,
    /// Synthetic item once built.
    pub item: Option<InboxItem>,
}

/// Status of one `wait` tool result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WaitStatus {
    /// Target completed successfully.
    Ok,
    /// Target failed or was cancelled.
    Error,
    /// Target is still running.
    Running,
    /// Wait timeout elapsed while target remained running.
    Timeout,
}

impl WaitStatus {
    /// Stable lowercase status string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Running => "running",
            Self::Timeout => "timeout",
        }
    }
}

/// Outcome of waiting for one Job or subagent child.
#[derive(Debug, Clone, PartialEq)]
pub struct WaitResult {
    /// Wait status.
    pub status: WaitStatus,
    /// Waited Job id when waiting a Job.
    pub job_id: Option<ToolCallId>,
    /// Waited child thread id when waiting a subagent child.
    pub child_thread_id: Option<ThreadId>,
    /// Underlying tool execution when available.
    pub execution: Option<ToolExecution>,
    /// Error details when the target failed or cancelled.
    pub error: Option<ToolError>,
}

impl WaitResult {
    /// Construct an `ok` wait result.
    pub fn ok(
        job_id: Option<ToolCallId>,
        child: Option<ThreadId>,
        execution: ToolExecution,
    ) -> Self {
        Self {
            status: WaitStatus::Ok,
            job_id,
            child_thread_id: child,
            execution: Some(execution),
            error: None,
        }
    }

    /// Construct an `error` wait result.
    pub fn error(
        job_id: Option<ToolCallId>,
        child: Option<ThreadId>,
        execution: Option<ToolExecution>,
        error: ToolError,
    ) -> Self {
        Self {
            status: WaitStatus::Error,
            job_id,
            child_thread_id: child,
            execution,
            error: Some(error),
        }
    }

    /// Construct a `timeout` wait result.
    pub fn timeout(job_id: Option<ToolCallId>, child: Option<ThreadId>) -> Self {
        Self {
            status: WaitStatus::Timeout,
            job_id,
            child_thread_id: child,
            execution: None,
            error: None,
        }
    }

    /// Construct a `running` wait result.
    pub fn running(job_id: Option<ToolCallId>, child: Option<ThreadId>) -> Self {
        Self {
            status: WaitStatus::Running,
            job_id,
            child_thread_id: child,
            execution: None,
            error: None,
        }
    }

    /// Convert into the canonical model-visible [`ToolExecution`].
    pub fn to_tool_execution(&self) -> ToolExecution {
        let mut map = BTreeMap::new();
        map.insert(
            "status".to_owned(),
            JsonValue::String(self.status.as_str().to_owned()),
        );
        if let Some(job_id) = &self.job_id {
            map.insert(
                "job_id".to_owned(),
                JsonValue::String(job_id.as_str().to_owned()),
            );
        }
        if let Some(child) = &self.child_thread_id {
            map.insert(
                "child_thread_id".to_owned(),
                JsonValue::String(child.as_str().to_owned()),
            );
        }
        if let Some(execution) = &self.execution {
            map.insert(
                "content".to_owned(),
                JsonValue::String(execution.content.clone()),
            );
            map.insert("is_error".to_owned(), JsonValue::Bool(execution.is_error));
            if let Some(result) = &execution.result {
                map.insert("result".to_owned(), result.clone());
            }
        }
        if let Some(err) = &self.error {
            let mut error_map = BTreeMap::new();
            if let Some(code) = &err.agos_code {
                error_map.insert("code".to_owned(), JsonValue::String(code.clone()));
            }
            error_map.insert("message".to_owned(), JsonValue::String(err.message.clone()));
            map.insert("error".to_owned(), JsonValue::Object(error_map));
        }
        let result = JsonValue::Object(map);
        let content = serde_json::to_string(&result).unwrap_or_else(|_| "{}".to_owned());
        ToolExecution {
            content,
            result: Some(result),
            is_error: matches!(self.status, WaitStatus::Error),
        }
    }
}

/// Stable running foreground result for backgrounded/converted calls.
pub fn running_tool_execution(job_id: &ToolCallId) -> ToolExecution {
    let map = BTreeMap::from([
        ("status".to_owned(), JsonValue::String("running".to_owned())),
        (
            "job_id".to_owned(),
            JsonValue::String(job_id.as_str().to_owned()),
        ),
        ("background".to_owned(), JsonValue::Bool(true)),
    ]);
    let result = JsonValue::Object(map);
    let content = format!(
        "{{\"status\":\"running\",\"job_id\":\"{}\",\"background\":true}}",
        job_id.as_str()
    );
    ToolExecution {
        content,
        result: Some(result),
        is_error: false,
    }
}

impl WaitResult {
    pub(crate) fn with_job_id(mut self, job_id: ToolCallId) -> Self {
        self.job_id = Some(job_id);
        self
    }
}
