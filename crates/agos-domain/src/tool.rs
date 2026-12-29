//! Tool call, Job, and notification domain enums.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/persistence.md

/// Terminal error details persisted in events and ledger rows.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ErrorInfo {
    /// Machine-readable failure code.
    pub agos_code: String,
    /// Human-readable failure message.
    pub message: String,
    /// Whether retrying may succeed; persisted terminal errors are always false.
    pub retryable: bool,
}

impl ErrorInfo {
    /// Construct a non-retryable terminal error.
    pub fn non_retryable(agos_code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            agos_code: agos_code.into(),
            message: message.into(),
            retryable: false,
        }
    }
}

/// Ledger status of a persisted tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ToolCallStatus {
    /// The call started and has no terminal event yet.
    Started,
    /// The tool returned an ok or tool-level error result.
    Completed,
    /// The call failed at the execution/cancellation layer.
    Failed,
}

impl ToolCallStatus {
    /// Canonical ledger string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    /// Parse a ledger status string.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "started" => Ok(Self::Started),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            other => Err(format!("unsupported tool call status {other:?}")),
        }
    }
}

/// Kind of backgroundable tool Job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobType {
    /// Shell-like backgroundable tool (`fake_shell` in M2).
    Shell,
    /// Subagent backgroundable tool (`fake_subagent` in M2).
    Subagent,
}

impl JobType {
    /// Canonical event string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Shell => "shell",
            Self::Subagent => "subagent",
        }
    }

    /// Parse a job type string.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "shell" => Ok(Self::Shell),
            "subagent" => Ok(Self::Subagent),
            other => Err(format!("unsupported job type {other:?}")),
        }
    }
}

/// Lifecycle status of a background Job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobStatus {
    /// Job is running.
    Running,
    /// Job completed successfully.
    Completed,
    /// Job ended with an error.
    Error,
    /// Job was cancelled.
    Cancelled,
}

impl JobStatus {
    /// Canonical ledger string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
        }
    }

    /// Parse a ledger status string.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "running" => Ok(Self::Running),
            "completed" => Ok(Self::Completed),
            "error" => Ok(Self::Error),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(format!("unsupported job status {other:?}")),
        }
    }
}

/// Notification state projected on a background Job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NotificationState {
    /// The Job has no notification id.
    None,
    /// A notification id was allocated but no inbox.enqueued event exists yet.
    Pending,
    /// The synthetic notification is pending in the durable inbox.
    Admitted,
    /// The synthetic notification was delivered as a visible message.
    Delivered,
    /// The notification was cancelled by the user.
    Cancelled,
    /// The notification was suppressed/consumed by a wait tool result.
    ConsumedByWait,
}

impl NotificationState {
    /// Canonical ledger string.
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

    /// Parse a notification state string.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "none" => Ok(Self::None),
            "pending" => Ok(Self::Pending),
            "admitted" => Ok(Self::Admitted),
            "delivered" => Ok(Self::Delivered),
            "cancelled" => Ok(Self::Cancelled),
            "consumed_by_wait" => Ok(Self::ConsumedByWait),
            other => Err(format!("unsupported notification state {other:?}")),
        }
    }
}
