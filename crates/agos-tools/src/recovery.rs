//! Pure recovery planning helpers for tools and Jobs.
//!
//! Spec: docs/architecture/tools.md

use agos_domain::{JobStatus, ToolCallId};
use agos_thread::{RestoredJob, RestoredToolCall};
use std::collections::BTreeSet;

/// One synthetic cancellation notification planned by recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryNotification {
    /// Owning Thread.
    pub thread_id: Option<agos_domain::ThreadId>,
    /// Notification inbox item id.
    pub notification_id: agos_domain::MessageId,
    /// Recovery notifications never wake the thread.
    pub wake: bool,
}

/// Deterministic plan for at-most-once tool/Job recovery cleanup.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ToolRecoveryPlan {
    /// Open tool calls that must be cancelled with an error result.
    pub cancelled_tools: Vec<ToolCallId>,
    /// Running Jobs that must transition to cancelled.
    pub cancelled_jobs: Vec<ToolCallId>,
    /// Terminal Jobs reused as-is without re-running or appending events.
    pub reused_terminal_jobs: Vec<ToolCallId>,
    /// Synthetic cancellation notifications with `wake=false`.
    pub notifications: Vec<RecoveryNotification>,
}

/// Report returned after applying recovery facts to a [`crate::ToolEngine`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecoveryReport {
    /// Open tool calls cleaned as cancelled.
    pub cancelled_tools: Vec<ToolCallId>,
    /// Running Jobs transitioned to cancelled.
    pub cancelled_jobs: Vec<ToolCallId>,
    /// Terminal Jobs reused without duplicate events.
    pub reused_terminal_jobs: Vec<ToolCallId>,
    /// Recovery notifications planned with `wake=false`.
    pub notifications: Vec<RecoveryNotification>,
}

impl From<ToolRecoveryPlan> for RecoveryReport {
    fn from(plan: ToolRecoveryPlan) -> Self {
        Self {
            cancelled_tools: plan.cancelled_tools,
            cancelled_jobs: plan.cancelled_jobs,
            reused_terminal_jobs: plan.reused_terminal_jobs,
            notifications: plan.notifications,
        }
    }
}

/// Compute a deterministic at-most-once recovery plan from restored facts.
///
/// Terminal Jobs are reused without appending events; unfinished Jobs are
/// cancelled once. Running background Jobs with an active notification plan a
/// replacement notification with `wake=false`.
pub fn plan_tool_recovery(
    open_tools: &[RestoredToolCall],
    jobs: &[RestoredJob],
) -> ToolRecoveryPlan {
    let mut tool_ids: BTreeSet<ToolCallId> =
        open_tools.iter().map(|tool| tool.call_id.clone()).collect();
    let mut cancelled_jobs = BTreeSet::new();
    let mut reused_terminal_jobs = BTreeSet::new();
    let mut notifications = Vec::new();
    for job in jobs {
        if job.status == JobStatus::Running {
            if cancelled_jobs.insert(job.job_id.clone())
                && job.background
                && job.notification_active
                && let Some(notification_id) = &job.notification_id
            {
                notifications.push(RecoveryNotification {
                    thread_id: None,
                    notification_id: notification_id.clone(),
                    wake: false,
                });
            }
            tool_ids.insert(job.call_id.clone());
        } else {
            reused_terminal_jobs.insert(job.job_id.clone());
        }
    }
    notifications.sort_by(|left, right| left.notification_id.cmp(&right.notification_id));
    notifications.dedup_by(|left, right| left.notification_id == right.notification_id);
    ToolRecoveryPlan {
        cancelled_tools: tool_ids.into_iter().collect(),
        cancelled_jobs: cancelled_jobs.into_iter().collect(),
        reused_terminal_jobs: reused_terminal_jobs.into_iter().collect(),
        notifications,
    }
}
