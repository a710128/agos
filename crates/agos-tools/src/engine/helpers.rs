//! Job/wait/notification helpers and bounded retention pruning.
//!
//! Spec: docs/architecture/tools.md

use super::*;
use agos_domain::{
    JobNotificationPayload, JobNotificationStatus, SpecialBlock, SpecialBlockError, SpecialPayload,
    SubagentNotificationState,
};

pub(super) fn wait_result_from_job(info: &JobInfo) -> WaitResult {
    match info.status {
        JobStatus::Completed => {
            let execution = info
                .execution
                .clone()
                .unwrap_or_else(|| ToolExecution::ok(info.output.clone().unwrap_or_default()));
            WaitResult::ok(
                Some(info.job_id.clone()),
                info.child_thread_id.clone(),
                execution,
            )
        }
        JobStatus::Error => {
            let error = info
                .error
                .clone()
                .unwrap_or_else(|| ToolError::new("job failed"));
            let execution = info.execution.clone();
            WaitResult::error(
                Some(info.job_id.clone()),
                info.child_thread_id.clone(),
                execution,
                error,
            )
        }
        JobStatus::Cancelled => {
            let error = info
                .error
                .clone()
                .unwrap_or_else(|| ToolError::new("job cancelled").with_code(error::CANCELLED));
            WaitResult::error(
                Some(info.job_id.clone()),
                info.child_thread_id.clone(),
                None,
                error,
            )
        }
        JobStatus::Running => {
            WaitResult::running(Some(info.job_id.clone()), info.child_thread_id.clone())
        }
    }
}

pub(super) fn wait_result_from_subagent(info: &SubagentInfo) -> WaitResult {
    match info.status {
        SubagentStatus::Completed => {
            let execution = info.executed().unwrap_or_else(|| ToolExecution::ok(""));
            WaitResult::ok(
                Some(info.job_id.clone()),
                Some(info.child_thread_id.clone()),
                execution,
            )
        }
        SubagentStatus::Failed => {
            let error = info.error.clone().unwrap_or_else(|| {
                ToolError::new("subagent failed").with_code(error::SUBAGENT_FAILED)
            });
            WaitResult::error(
                Some(info.job_id.clone()),
                Some(info.child_thread_id.clone()),
                None,
                error,
            )
        }
        SubagentStatus::Cancelled => {
            let error = info.error.clone().unwrap_or_else(|| {
                ToolError::new("subagent cancelled").with_code(error::CANCELLED)
            });
            WaitResult::error(
                Some(info.job_id.clone()),
                Some(info.child_thread_id.clone()),
                None,
                error,
            )
        }
        SubagentStatus::Running => WaitResult::running(
            Some(info.job_id.clone()),
            Some(info.child_thread_id.clone()),
        ),
    }
}

pub(super) fn notification_notice(status: JobStatus) -> &'static str {
    match status {
        JobStatus::Completed => "job_completed",
        JobStatus::Error => "job_failed",
        JobStatus::Cancelled => "job_cancelled",
        JobStatus::Running => "job_running",
    }
}

pub(super) fn build_notification_item(
    info: &JobInfo,
    notification_id: &MessageId,
    wake: bool,
    created_at: Timestamp,
) -> Result<InboxItem, SpecialBlockError> {
    let status = match info.status {
        JobStatus::Completed => "completed",
        JobStatus::Error => "error",
        JobStatus::Cancelled => "cancelled",
        JobStatus::Running => "running",
    };
    let metadata = JsonValue::Object(BTreeMap::from([
        (
            "job_id".to_owned(),
            JsonValue::String(info.job_id.as_str().to_owned()),
        ),
        (
            "notice".to_owned(),
            JsonValue::String(notification_notice(info.status).to_owned()),
        ),
        ("status".to_owned(), JsonValue::String(status.to_owned())),
    ]));
    let subagent_state = info.child_thread_id.as_ref().and(match info.status {
        JobStatus::Completed => Some(SubagentNotificationState::Completed),
        JobStatus::Error => Some(SubagentNotificationState::Failed),
        JobStatus::Cancelled => Some(SubagentNotificationState::Cancelled),
        JobStatus::Running => None,
    });
    let block = if let (Some(child), Some(state)) = (info.child_thread_id.as_ref(), subagent_state)
    {
        let body = match state {
            SubagentNotificationState::Completed => info
                .output
                .clone()
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| "subagent completed".to_owned()),
            SubagentNotificationState::Failed => info
                .error
                .as_ref()
                .map(|error| error.message.clone())
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| "subagent failed".to_owned()),
            SubagentNotificationState::Cancelled => info
                .error
                .as_ref()
                .map(|error| error.message.clone())
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| "subagent cancelled".to_owned()),
        };
        let payload = agos_domain::SubagentNotificationPayload {
            child_thread_id: child.clone(),
            parent_thread_id: Some(info.thread_id.clone()),
            state,
            description: None,
            body,
        };
        SpecialBlock::new(
            SpecialPayload::SubagentNotification(payload).sanitize_markers(),
            Provenance::System,
        )?
    } else {
        let job_status = match info.status {
            JobStatus::Completed => JobNotificationStatus::Completed,
            JobStatus::Error => JobNotificationStatus::Failed,
            JobStatus::Cancelled => JobNotificationStatus::Cancelled,
            JobStatus::Running => JobNotificationStatus::Running,
        };
        let payload = JobNotificationPayload {
            job_id: info.job_id.clone(),
            call_id: info.call_id.clone(),
            tool_name: info.tool_name.clone(),
            status: job_status,
            notice: notification_notice(info.status).to_owned(),
            output: match info.status {
                JobStatus::Completed => info.output.clone(),
                _ => None,
            },
            error: info
                .error
                .as_ref()
                .map(|error| error.message.clone())
                .filter(|value| !value.is_empty()),
            timeout: info.timeout,
            truncated: None,
            child_thread_id: info.child_thread_id.clone(),
            description: None,
            restart_cancel: None,
        };
        SpecialBlock::new(
            SpecialPayload::JobNotification(payload).sanitize_markers(),
            Provenance::System,
        )?
    };
    let item = InboxItem::from_parts(
        notification_id.clone(),
        ItemType::Synthetic,
        Delivery::Steer,
        wake,
        MessageSource::System,
        vec![ContentBlock::special(block)],
        notification_id.as_str().to_owned(),
        Some(metadata),
        created_at,
    );
    agos_domain::validate_special_inbox_item(&item)?;
    Ok(item)
}

pub(super) fn completed_payload(info: &JobInfo) -> JobCompletedPayload {
    match info.status {
        JobStatus::Completed => JobCompletedPayload {
            job_id: info.job_id.clone(),
            status: JobStatus::Completed,
            result: info.execution.as_ref().and_then(|e| e.result.clone()),
            output: Some(info.output.clone().unwrap_or_default()),
            error: None,
            timeout: info.timeout,
            notification_suppressed_by_wait: info.notification_suppressed_by_wait,
        },
        JobStatus::Error => {
            let error = info
                .error
                .clone()
                .or_else(|| {
                    info.execution
                        .as_ref()
                        .map(|exec| ToolError::new(exec.content.clone()))
                })
                .unwrap_or_else(|| ToolError::new("job failed"));
            JobCompletedPayload {
                job_id: info.job_id.clone(),
                status: JobStatus::Error,
                result: info.execution.as_ref().and_then(|e| e.result.clone()),
                output: info.execution.as_ref().map(|e| e.content.clone()),
                error: Some(TerminalErrorRef::non_retryable(
                    error.agos_code.clone(),
                    error.message.clone(),
                )),
                timeout: info.timeout,
                notification_suppressed_by_wait: info.notification_suppressed_by_wait,
            }
        }
        JobStatus::Cancelled => {
            let error = info
                .error
                .clone()
                .unwrap_or_else(|| ToolError::new("cancelled").with_code(error::CANCELLED));
            JobCompletedPayload {
                job_id: info.job_id.clone(),
                status: JobStatus::Cancelled,
                result: None,
                output: None,
                error: Some(TerminalErrorRef::non_retryable(
                    error
                        .agos_code
                        .clone()
                        .or_else(|| Some(error::CANCELLED.to_owned())),
                    error.message.clone(),
                )),
                timeout: info.timeout,
                notification_suppressed_by_wait: info.notification_suppressed_by_wait,
            }
        }
        JobStatus::Running => JobCompletedPayload {
            job_id: info.job_id.clone(),
            status: JobStatus::Running,
            result: None,
            output: None,
            error: None,
            timeout: None,
            notification_suppressed_by_wait: None,
        },
    }
}

pub(super) fn finalize_job_locked(state: &mut EngineState, job_id: &ToolCallId, now: Timestamp) {
    let Some(info) = state.jobs.get(job_id).map(|entry| entry.info.clone()) else {
        return;
    };
    if info.status == JobStatus::Running {
        return;
    }
    let wake = state
        .jobs
        .get(job_id)
        .map(|entry| entry.notification_wake)
        .unwrap_or(true);
    let job_waiters = state
        .jobs
        .get(job_id)
        .map(|entry| entry.waiters.len())
        .unwrap_or(0);
    let child_waiters = info
        .child_thread_id
        .as_ref()
        .and_then(|child| state.subagents.get(child))
        .map(|entry| entry.waiters.len())
        .unwrap_or(0);
    let has_waiters = job_waiters > 0 || child_waiters > 0;
    let schedule = info.notification_id.is_some()
        && info.notification_state == ToolNotificationState::Pending
        && !has_waiters;
    if schedule {
        if let Some(entry) = state.jobs.get_mut(job_id) {
            entry.info.notification_state = ToolNotificationState::Admitted;
            entry.info.notification_suppressed_by_wait = None;
        }
    } else if let Some(entry) = state.jobs.get_mut(job_id) {
        entry.info.notification_suppressed_by_wait = None;
    }
    state.emissions.push_back(ToolEmission::Event {
        bot_id: info.bot_id.clone(),
        thread_id: info.thread_id.clone(),
        payload: EventPayload::JobCompleted(completed_payload(&info)),
    });
    if schedule && let Some(notification_id) = &info.notification_id {
        let emitted_info = state
            .jobs
            .get(job_id)
            .map(|entry| entry.info.clone())
            .unwrap_or_else(|| info.clone());
        match build_notification_item(&emitted_info, notification_id, wake, now) {
            Ok(item) => {
                state.notifications.insert(
                    notification_id.clone(),
                    NotificationRecord {
                        job_id: job_id.clone(),
                        bot_id: emitted_info.bot_id.clone(),
                        thread_id: emitted_info.thread_id.clone(),
                        inbox_id: notification_id.clone(),
                        state: ToolNotificationState::Admitted,
                        wake,
                        item: Some(item.clone()),
                    },
                );
                if let Some(child) = &emitted_info.child_thread_id
                    && let Some(sub) = state.subagents.get_mut(child)
                {
                    sub.info.notification_state = ToolNotificationState::Admitted;
                }
                state.emissions.push_back(ToolEmission::Notification {
                    bot_id: emitted_info.bot_id.clone(),
                    thread_id: emitted_info.thread_id.clone(),
                    item,
                });
            }
            Err(_) => {
                // Explicit degrade: a notification construction failure must
                // never panic the engine lock; mark the notification consumed
                // without emitting an invalid item.
                if let Some(entry) = state.jobs.get_mut(job_id) {
                    entry.info.notification_state = ToolNotificationState::Delivered;
                }
                if let Some(child) = &emitted_info.child_thread_id
                    && let Some(sub) = state.subagents.get_mut(child)
                {
                    sub.info.notification_state = ToolNotificationState::Delivered;
                }
            }
        }
    }
    let mirror = state.jobs.get(job_id).and_then(|entry| {
        entry.info.child_thread_id.clone().map(|child| {
            (
                child,
                entry.info.notification_id.clone(),
                entry.info.notification_state,
            )
        })
    });
    if let Some((child, notification_id, notification_state)) = mirror
        && let Some(sub) = state.subagents.get_mut(&child)
    {
        sub.info.notification_id = notification_id;
        sub.info.notification_state = notification_state;
    }
}

pub(super) fn notification_unresolved(state: ToolNotificationState) -> bool {
    matches!(
        state,
        ToolNotificationState::Pending | ToolNotificationState::Admitted
    )
}

pub(super) fn job_evictable(state: &EngineState, job_id: &ToolCallId) -> bool {
    let Some(entry) = state.jobs.get(job_id) else {
        return false;
    };
    if entry.info.status == JobStatus::Running
        || entry.active_waits > 0
        || !entry.waiters.is_empty()
        || notification_unresolved(entry.info.notification_state)
    {
        return false;
    }
    if let Some(child) = &entry.info.child_thread_id
        && let Some(sub) = state.subagents.get(child)
        && (sub.info.status == SubagentStatus::Running
            || sub.active_waits > 0
            || !sub.waiters.is_empty())
    {
        return false;
    }
    true
}

pub(super) fn subagent_evictable(state: &EngineState, child_thread_id: &ThreadId) -> bool {
    let Some(entry) = state.subagents.get(child_thread_id) else {
        return false;
    };
    if entry.info.status == SubagentStatus::Running
        || entry.active_waits > 0
        || !entry.waiters.is_empty()
    {
        return false;
    }
    if let Some(job) = state.jobs.get(&entry.info.job_id)
        && (job.info.status == JobStatus::Running
            || job.active_waits > 0
            || !job.waiters.is_empty()
            || notification_unresolved(job.info.notification_state))
    {
        return false;
    }
    true
}

pub(super) fn prune_locked(state: &mut EngineState) -> RetentionReport {
    let mut report = RetentionReport::default();
    let max_jobs = state.retention.max_terminal_jobs;
    if state.jobs.len() > max_jobs {
        let overflow = state.jobs.len() - max_jobs;
        let candidates: Vec<ToolCallId> = state
            .job_order
            .iter()
            .filter(|job_id| job_evictable(state, job_id))
            .cloned()
            .collect();
        for job_id in candidates.into_iter().take(overflow) {
            if state.jobs.remove(&job_id).is_some() {
                report.removed_jobs += 1;
            }
        }
        if report.removed_jobs > 0 {
            let retained: Vec<ToolCallId> = state
                .job_order
                .iter()
                .filter(|job_id| state.jobs.contains_key(*job_id))
                .cloned()
                .collect();
            state.job_order = retained;
        }
    }
    let max_notifications = state.retention.max_notifications;
    if state.notifications.len() > max_notifications {
        let overflow = state.notifications.len() - max_notifications;
        let candidates: Vec<MessageId> = state
            .notifications
            .iter()
            .filter(|(_, record)| !notification_unresolved(record.state))
            .map(|(id, _)| id.clone())
            .collect();
        for inbox_id in candidates.into_iter().take(overflow) {
            if state.notifications.remove(&inbox_id).is_some() {
                report.removed_notifications += 1;
            }
        }
    }
    let max_subagents = state.retention.max_terminal_subagents;
    if state.subagents.len() > max_subagents {
        let overflow = state.subagents.len() - max_subagents;
        let candidates: Vec<ThreadId> = state
            .subagents
            .keys()
            .filter(|child| subagent_evictable(state, child))
            .cloned()
            .collect();
        for child in candidates.into_iter().take(overflow) {
            if state.subagents.remove(&child).is_some() {
                report.removed_subagents += 1;
            }
        }
    }
    report
}

pub(super) fn consume_job_notification_locked(
    state: &mut EngineState,
    job_id: &ToolCallId,
    wait_call_ids: &[ToolCallId],
) {
    let Some(entry) = state.jobs.get(job_id) else {
        return;
    };
    let Some(notification_id) = entry.info.notification_id.clone() else {
        return;
    };
    if entry.info.notification_state != ToolNotificationState::Pending
        && entry.info.notification_state != ToolNotificationState::Admitted
    {
        return;
    }
    if wait_call_ids.is_empty() {
        return;
    }
    let was_admitted = entry.info.notification_state == ToolNotificationState::Admitted;
    let bot_id = entry.info.bot_id.clone();
    let thread_id = entry.info.thread_id.clone();
    let child = entry.info.child_thread_id.clone();
    if let Some(entry) = state.jobs.get_mut(job_id) {
        entry.info.notification_state = ToolNotificationState::ConsumedByWait;
        entry.info.notification_suppressed_by_wait = Some(true);
        entry.waiters.clear();
    }
    if let Some(record) = state.notifications.get_mut(&notification_id) {
        record.state = ToolNotificationState::ConsumedByWait;
    }
    if let Some(child) = &child
        && let Some(sub) = state.subagents.get_mut(child)
    {
        sub.info.notification_state = ToolNotificationState::ConsumedByWait;
    }
    let mut ids: Vec<ToolCallId> = wait_call_ids.to_vec();
    ids.sort();
    ids.dedup();
    if ids.is_empty() {
        return;
    }
    state.emissions.push_back(ToolEmission::Event {
        bot_id: bot_id.clone(),
        thread_id: thread_id.clone(),
        payload: EventPayload::JobWaitConsumed(JobWaitConsumedPayload {
            job_id: job_id.clone(),
            wait_call_ids: ids,
            notification_id: Some(notification_id.clone()),
        }),
    });
    if was_admitted {
        state.emissions.push_back(ToolEmission::Event {
            bot_id,
            thread_id,
            payload: EventPayload::InboxCancelled(InboxCancelledPayload {
                inbox_id: notification_id,
                reason: InboxCancelReason::WaitConsumed,
            }),
        });
    }
}
