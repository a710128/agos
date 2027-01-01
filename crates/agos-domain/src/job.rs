//! Background Job domain types and fork snapshots.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/persistence.md

use crate::id::{ThreadId, ToolCallId};
use serde::{Deserialize, Serialize};

/// Kind of backgroundable tool Job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobType {
    /// Shell-like backgroundable tool.
    Shell,
    /// Subagent backgroundable tool.
    Subagent,
}

/// Lifecycle status of a background Job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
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

/// Reference-only active Job snapshot carried by `thread.forked` (no output).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSnapshot {
    /// Job identifier; reuses the originating tool call identifier.
    pub job_id: ToolCallId,
    /// Originating tool call identifier.
    pub call_id: ToolCallId,
    /// Tool name.
    pub tool_name: String,
    /// Job type.
    pub job_type: JobType,
    /// Current Job status.
    pub status: JobStatus,
    /// Optional subagent child Thread identifier.
    pub child_thread_id: Option<ThreadId>,
}
