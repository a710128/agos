//! Computed `wait` tool semantics: ownership, timeouts, result consumption,
//! wait-edge references, and notification deduplication.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/persistence.md

use std::sync::Arc;

use agos_domain::events::ToolCompletedStatusPayload;
use agos_domain::{ErrorInfo, JobStatus, ThreadId, ThreadStatus, Timestamp, ToolCallId};
use agos_model::CancellationToken;
use agos_thread::{
    HookHost, Thread, ThreadTimerKey, ThreadTxn, ToolOutcomeInput, ToolSpec, ToolStartRequest,
    ToolWaitability,
};
use serde_json::{Value, json};

use crate::jobs::{JobRecord, lookup_job};
use crate::tools::runtime::ToolRuntime;

/// Model-visible wait tool name.
pub const WAIT_TOOL_NAME: &str = "wait";

/// Extension timer kind label for computed wait timeouts.
pub(crate) const TOOL_TIMER_WAIT: &str = "extension.wait.timeout";

/// Tool specification for the computed wait tool.
pub fn tool_spec() -> ToolSpec {
    ToolSpec::new(
        WAIT_TOOL_NAME,
        json!({
            "type": "object",
            "properties": {
                "job_id": {"type": "string"},
                "timeout_ms": {"type": "integer", "minimum": 1}
            },
            "required": ["job_id"]
        }),
        ToolWaitability::NonWaitable,
    )
    .with_description("Wait for one of the current Thread's background jobs")
}

pub(crate) fn wait_timer_key(
    thread_id: &ThreadId,
    call_id: &ToolCallId,
    kind: &str,
) -> ThreadTimerKey {
    ThreadTimerKey::Tool {
        thread_id: thread_id.clone(),
        call_id: call_id.clone(),
        kind: kind.to_owned(),
    }
}

#[derive(Debug, Clone)]
pub(crate) struct WaitEntry {
    pub(crate) call_id: ToolCallId,
    pub(crate) thread_id: ThreadId,
    pub(crate) job_id: ToolCallId,
    pub(crate) child_thread_id: Option<ThreadId>,
    pub(crate) started_ms: u64,
    pub(crate) timeout_key: Option<ThreadTimerKey>,
}

pub(crate) fn terminal_wait_target(
    shared: &ToolRuntime,
    host: &dyn HookHost,
    thread_id: &ThreadId,
    call: &ToolStartRequest,
) -> Option<ToolCallId> {
    if call.tool_name != WAIT_TOOL_NAME {
        return None;
    }
    let object = call.input.as_object()?;
    let raw_job_id = object.get("job_id").and_then(Value::as_str)?;
    let job_id = ToolCallId::parse(raw_job_id).ok()?;
    if object.get("background").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    if let Some(value) = object.get("timeout_ms")
        && !matches!(value.as_u64(), Some(ms) if ms > 0)
    {
        return None;
    }
    let job = lookup_job(shared, host, thread_id, &job_id)?;
    if job.thread_id != *thread_id || !job.background || job.status == JobStatus::Running {
        return None;
    }
    if let Some(child_id) = &job.child_thread_id {
        let child = host.thread(child_id)?;
        let parent_ok = child.entity().ok().is_some_and(|entity| {
            entity.status() == ThreadStatus::Active && entity.parent_thread_id() == Some(thread_id)
        });
        if !parent_ok {
            return None;
        }
    }
    Some(job_id)
}

pub(crate) fn handle_wait_tool(
    shared: &ToolRuntime,
    host: &Arc<dyn HookHost>,
    thread: &Arc<Thread>,
    call: &ToolStartRequest,
    token: &CancellationToken,
) {
    let Some(object) = call.input.as_object() else {
        finish_wait_error(
            shared,
            thread,
            call,
            token,
            "invalid_arguments",
            "wait requires a JSON object input",
            0,
        );
        return;
    };
    let Some(raw_job_id) = object.get("job_id").and_then(Value::as_str) else {
        finish_wait_error(
            shared,
            thread,
            call,
            token,
            "invalid_arguments",
            "wait requires a string job_id",
            0,
        );
        return;
    };
    let job_id = match ToolCallId::parse(raw_job_id) {
        Ok(job_id) => job_id,
        Err(_) => {
            finish_wait_error(
                shared,
                thread,
                call,
                token,
                "wait_unavailable",
                "wait target is not available",
                0,
            );
            return;
        }
    };
    if object.get("background").and_then(Value::as_bool) == Some(true) {
        finish_wait_error(
            shared,
            thread,
            call,
            token,
            "invalid_arguments",
            "wait cannot run in the background",
            0,
        );
        return;
    }
    let timeout_ms = match object.get("timeout_ms") {
        None => None,
        Some(value) => match value.as_u64() {
            Some(ms) if ms > 0 => Some(ms),
            _ => {
                finish_wait_error(
                    shared,
                    thread,
                    call,
                    token,
                    "invalid_arguments",
                    "timeout_ms must be a positive integer",
                    0,
                );
                return;
            }
        },
    };
    if token.is_cancelled() {
        shared.remove_token(&call.call_id);
        return;
    }
    let now = host.now();
    let now_ms = now.as_unix_millis();
    let started_at_ms = thread
        .tool_calls()
        .ok()
        .and_then(|calls| {
            calls
                .into_iter()
                .find(|record| record.call_id == call.call_id)
        })
        .map_or(now_ms, |record| record.started_at.as_unix_millis());
    let elapsed_ms = now_ms.saturating_sub(started_at_ms);
    let job = lookup_job(shared, host.as_ref(), thread.id(), &job_id);
    let Some(job) = job else {
        finish_wait_error(
            shared,
            thread,
            call,
            token,
            "wait_unavailable",
            "wait target is not available",
            elapsed_ms,
        );
        return;
    };
    if job.thread_id != *thread.id() || !job.background {
        finish_wait_error(
            shared,
            thread,
            call,
            token,
            "wait_unavailable",
            "wait target is not available",
            elapsed_ms,
        );
        return;
    }
    if let Some(child_id) = &job.child_thread_id {
        let Some(child) = host.thread(child_id) else {
            finish_wait_error(
                shared,
                thread,
                call,
                token,
                "wait_unavailable",
                "wait target is not available",
                elapsed_ms,
            );
            return;
        };
        let parent_ok = child.entity().ok().is_some_and(|entity| {
            entity.status() == ThreadStatus::Active
                && entity.parent_thread_id() == Some(thread.id())
        });
        if !parent_ok {
            finish_wait_error(
                shared,
                thread,
                call,
                token,
                "wait_unavailable",
                "wait target is not available",
                elapsed_ms,
            );
            return;
        }
    }
    if job.status != JobStatus::Running {
        shared.remove_token(&call.call_id);
        let shared_owned = shared.clone();
        let call_id = call.call_id.clone();
        let host_owned = Arc::clone(host);
        let _ = thread.commit(move |tx| {
            consume_terminal_wait_tx(&shared_owned, &call_id, &job, tx, now, host_owned.as_ref());
            Ok(())
        });
        let _ = thread.schedule_pending_after_send();
        return;
    }
    if let Some(child_id) = job.child_thread_id.clone() {
        match thread.add_dependency_wait(&child_id, call.call_id.as_str()) {
            Ok(_) | Err(agos_thread::ThreadError::Unavailable(_)) => {}
            Err(_) => {}
        }
    }
    let timeout_key = timeout_ms.map(|ms| {
        let key = wait_timer_key(thread.id(), &call.call_id, TOOL_TIMER_WAIT);
        host.schedule_timer(key.clone(), now_ms.saturating_add(ms));
        key
    });
    {
        let mut state = shared.lock();
        state.wait_entries.insert(
            call.call_id.clone(),
            WaitEntry {
                call_id: call.call_id.clone(),
                thread_id: thread.id().clone(),
                job_id,
                child_thread_id: job.child_thread_id,
                started_ms: now_ms,
                timeout_key,
            },
        );
        state.tool_tokens.remove(&call.call_id);
    }
}

fn finish_wait_error(
    shared: &ToolRuntime,
    thread: &Arc<Thread>,
    call: &ToolStartRequest,
    token: &CancellationToken,
    code: &str,
    message: &str,
    duration_ms: u64,
) {
    shared.remove_token(&call.call_id);
    if token.is_cancelled() {
        return;
    }
    let _ = thread.on_tool_result(ToolOutcomeInput {
        call_id: call.call_id.clone(),
        status: ToolCompletedStatusPayload::Error,
        result: None,
        error: Some(ErrorInfo::non_retryable(code, message.to_owned())),
        content: message.to_owned(),
        duration_ms,
        auto_checkpoint: true,
    });
}

pub(crate) fn wait_outcome_from_job(
    thread_id: &ThreadId,
    call_id: &ToolCallId,
    job: &JobRecord,
    started_ms: u64,
    now: Timestamp,
) -> ToolOutcomeInput {
    let now_ms = now.as_unix_millis();
    let duration_ms = now_ms.saturating_sub(started_ms);
    match job.status {
        JobStatus::Completed => {
            let content = job.output.clone().unwrap_or_else(|| {
                job.result
                    .as_ref()
                    .and_then(|value| value.get("output"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| {
                        job.result
                            .as_ref()
                            .map(Value::to_string)
                            .unwrap_or_default()
                    })
            });
            let result = job.result.clone().or_else(|| {
                Some(json!({
                    "status": "completed",
                    "output": content,
                    "truncated": false,
                }))
            });
            let _ = thread_id;
            ToolOutcomeInput {
                call_id: call_id.clone(),
                status: ToolCompletedStatusPayload::Ok,
                result,
                error: None,
                content,
                duration_ms,
                auto_checkpoint: true,
            }
        }
        JobStatus::Error | JobStatus::Cancelled | JobStatus::Running => {
            let error = job.error.clone().unwrap_or_else(|| {
                ErrorInfo::non_retryable(
                    if job.status == JobStatus::Cancelled {
                        "cancelled"
                    } else {
                        "job_error"
                    },
                    if job.status == JobStatus::Cancelled {
                        "Job cancelled"
                    } else {
                        "Job failed"
                    },
                )
            });
            let content = error.message.clone();
            ToolOutcomeInput {
                call_id: call_id.clone(),
                status: ToolCompletedStatusPayload::Error,
                result: None,
                error: Some(error),
                content,
                duration_ms,
                auto_checkpoint: true,
            }
        }
    }
}

pub(crate) fn consume_terminal_wait_tx(
    shared: &ToolRuntime,
    wait_call_id: &ToolCallId,
    job: &JobRecord,
    tx: &mut ThreadTxn<'_>,
    now: Timestamp,
    host: &dyn HookHost,
) {
    consume_terminal_wait_calls_tx(
        shared,
        std::slice::from_ref(wait_call_id),
        job,
        tx,
        now,
        host,
    );
}

pub(crate) fn consume_terminal_wait_calls_tx(
    shared: &ToolRuntime,
    wait_call_ids: &[ToolCallId],
    job: &JobRecord,
    tx: &mut ThreadTxn<'_>,
    now: Timestamp,
    host: &dyn HookHost,
) {
    let mut call_ids = wait_call_ids.to_vec();
    call_ids.sort();
    call_ids.dedup();
    if call_ids.is_empty() {
        return;
    }
    let now_ms = now.as_unix_millis();
    let started: Vec<(ToolCallId, u64)> = {
        let state = shared.lock();
        call_ids
            .iter()
            .map(|call_id| {
                (
                    call_id.clone(),
                    state
                        .wait_entries
                        .get(call_id)
                        .map(|entry| entry.started_ms)
                        .unwrap_or(now_ms),
                )
            })
            .collect()
    };
    let updated_job = shared
        .lock()
        .jobs
        .get(&job.job_id)
        .cloned()
        .unwrap_or_else(|| job.clone());
    crate::jobs::job_wait_consumed_if_needed(shared, &updated_job, &call_ids, tx);
    {
        let mut state = shared.lock();
        for call_id in &call_ids {
            if let Some(entry) = state.wait_entries.remove(call_id)
                && let Some(key) = entry.timeout_key
            {
                host.cancel_timer(&key);
            }
        }
    }
    for (call_id, started_ms) in started {
        let outcome = wait_outcome_from_job(
            &updated_job.thread_id,
            &call_id,
            &updated_job,
            started_ms,
            now,
        );
        if tx.complete_tool_call(outcome).is_ok() {
            if let Some(child) = updated_job.child_thread_id.clone() {
                let _ = tx.scheduler_timeout_child_wait(&child, call_id.as_str());
            }
            tx.scheduler_finish_tool_call(&call_id, now_ms);
        }
    }
}

pub(crate) fn handle_wait_timeout_tx(
    shared: &ToolRuntime,
    call_id: ToolCallId,
    tx: &mut ThreadTxn<'_>,
    host: &dyn HookHost,
) {
    let Some(entry) = shared.lock().wait_entries.get(&call_id).cloned() else {
        return;
    };
    if let Some(key) = &entry.timeout_key {
        host.cancel_timer(key);
    }
    let now = tx.now();
    let job = lookup_job(shared, host, &entry.thread_id, &entry.job_id);
    let Some(job) = job else {
        shared.lock().wait_entries.remove(&call_id);
        return;
    };
    shared.lock().wait_entries.remove(&call_id);
    if job.status != JobStatus::Running {
        consume_terminal_wait_tx(shared, &call_id, &job, tx, now, host);
        return;
    }
    let now_ms = now.as_unix_millis();
    let timeout_text = format!(
        "Timed out waiting for background job {}. The job is still running in the background.",
        entry.job_id
    );
    let timeout_result = json!({
        "timed_out": true,
        "job_id": entry.job_id.to_string(),
        "status": "running",
        "metadata": {
            "job_id": entry.job_id.to_string(),
            "status": "running",
        },
        "output": timeout_text,
    });
    let outcome = ToolOutcomeInput {
        call_id: call_id.clone(),
        status: ToolCompletedStatusPayload::Ok,
        result: Some(timeout_result),
        error: None,
        content: timeout_text,
        duration_ms: now_ms.saturating_sub(entry.started_ms),
        auto_checkpoint: true,
    };
    if tx.complete_tool_call(outcome).is_ok() {
        if let Some(child) = entry.child_thread_id.clone() {
            let _ = tx.scheduler_timeout_child_wait(&child, call_id.as_str());
        }
        tx.scheduler_finish_tool_call(&call_id, now_ms);
    }
}
