//! Subagent tool contract: child Thread creation/reuse/fork, prompt delivery,
//! foreground/background parent wait edges, and completion notifications.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/threads.md

use std::sync::Arc;

use agos_domain::events::ToolCompletedStatusPayload;
use agos_domain::{
    ContentBlock, DeliveryMode, ErrorInfo, InboxItem, InboxItemType, JobStatus, JobType,
    MessageSource, NotificationState, Provenance, ThreadId, ThreadStatus,
};
use agos_model::CancellationToken;
use agos_thread::{ChildTurnFinishedContext, ChildTurnOutcome, HookHost, Thread, ToolStartRequest};
use serde_json::{Value, json};

use crate::jobs::{JobRecord, OriginSpec, complete_job_external, job_started_payload};
use crate::tools::runtime::ToolRuntime;

/// Tool specification for the M2 subagent contract (registered by the
/// test-support fake assembly; the production registry stays empty).
pub fn subagent_tool_spec(name: &str) -> agos_thread::ToolSpec {
    agos_thread::ToolSpec::new(
        name,
        json!({
            "type": "object",
            "properties": {
                "agent": {"type": "string"},
                "description": {"type": "string"},
                "prompt": {"type": "string"},
                "thread_id": {"type": "string"},
                "background": {"type": "boolean"},
                "fork": {"type": "boolean"}
            },
            "required": ["description", "prompt"]
        }),
        agos_thread::ToolWaitability::Waitable,
    )
    .with_description("Manage a child subagent thread")
}

pub(crate) fn on_child_turn_finished(
    shared: &ToolRuntime,
    ctx: &ChildTurnFinishedContext,
    host: &dyn HookHost,
) {
    let Some(job_id) = shared.lock().subagent_jobs.remove(&ctx.thread_id) else {
        return;
    };
    let Some(job) = shared.lock().jobs.get(&job_id).cloned() else {
        return;
    };
    if job.status != JobStatus::Running {
        return;
    }
    let now = host.now();
    let (status, result, output, error, origin) = match &ctx.outcome {
        ChildTurnOutcome::Completed { output } => {
            let result_value = json!({
                "thread_id": ctx.thread_id.to_string(),
                "status": "completed",
                "output": output,
            });
            let origin = if !job.background {
                Some(OriginSpec {
                    call_id: job.call_id.clone(),
                    status: ToolCompletedStatusPayload::Ok,
                    result: Some(result_value.clone()),
                    error: None,
                    content: output.clone(),
                })
            } else {
                None
            };
            (
                JobStatus::Completed,
                Some(result_value),
                Some(output.clone()),
                None,
                origin,
            )
        }
        ChildTurnOutcome::Failed { error } => {
            let result_value = json!({
                "thread_id": ctx.thread_id.to_string(),
                "status": "error",
                "output": error.message,
            });
            let origin = if !job.background {
                Some(OriginSpec {
                    call_id: job.call_id.clone(),
                    status: ToolCompletedStatusPayload::Error,
                    result: Some(result_value),
                    error: Some(error.clone()),
                    content: error.message.clone(),
                })
            } else {
                None
            };
            (JobStatus::Error, None, None, Some(error.clone()), origin)
        }
    };
    complete_job_external(
        shared,
        host,
        &job.thread_id,
        &job.job_id,
        status,
        result,
        output,
        error,
        None,
        origin,
        now,
    );
}

pub(crate) fn handle_subagent_tool(
    shared: ToolRuntime,
    host: Arc<dyn HookHost>,
    thread: Arc<Thread>,
    call: ToolStartRequest,
    token: CancellationToken,
) {
    let started_at = thread
        .tool_calls()
        .ok()
        .and_then(|calls| {
            calls
                .into_iter()
                .find(|record| record.call_id == call.call_id)
        })
        .map_or_else(|| host.now(), |record| record.started_at);
    let duration_ms = || {
        host.now()
            .as_unix_millis()
            .saturating_sub(started_at.as_unix_millis())
    };
    let Some(object) = call.input.as_object() else {
        finish_subagent_error(
            &shared,
            &thread,
            &call,
            &token,
            "invalid_arguments",
            format!("{} requires a JSON object input", call.tool_name),
            duration_ms(),
        );
        return;
    };
    let Some(description) = object.get("description").and_then(Value::as_str) else {
        finish_subagent_error(
            &shared,
            &thread,
            &call,
            &token,
            "invalid_arguments",
            format!("{} requires a string description", call.tool_name),
            duration_ms(),
        );
        return;
    };
    let Some(prompt) = object.get("prompt").and_then(Value::as_str) else {
        finish_subagent_error(
            &shared,
            &thread,
            &call,
            &token,
            "invalid_arguments",
            format!("{} requires a string prompt", call.tool_name),
            duration_ms(),
        );
        return;
    };
    let background = match object.get("background") {
        None => false,
        Some(value) => match value.as_bool() {
            Some(flag) => flag,
            None => {
                finish_subagent_error(
                    &shared,
                    &thread,
                    &call,
                    &token,
                    "invalid_arguments",
                    "background must be a boolean".to_owned(),
                    duration_ms(),
                );
                return;
            }
        },
    };
    let fork = match object.get("fork") {
        None => false,
        Some(value) => match value.as_bool() {
            Some(flag) => flag,
            None => {
                finish_subagent_error(
                    &shared,
                    &thread,
                    &call,
                    &token,
                    "invalid_arguments",
                    "fork must be a boolean".to_owned(),
                    duration_ms(),
                );
                return;
            }
        },
    };
    let reuse_thread = match object.get("thread_id") {
        None => None,
        Some(value) => match value.as_str().and_then(|raw| ThreadId::parse(raw).ok()) {
            Some(thread_id) => Some(thread_id),
            None => {
                finish_subagent_error(
                    &shared,
                    &thread,
                    &call,
                    &token,
                    "invalid_arguments",
                    "thread_id must be a valid thread id".to_owned(),
                    duration_ms(),
                );
                return;
            }
        },
    };
    if token.is_cancelled() {
        shared.remove_token(&call.call_id);
        return;
    }
    let child = if let Some(child_id) = reuse_thread {
        let Some(child) = host.thread(&child_id) else {
            finish_subagent_error(
                &shared,
                &thread,
                &call,
                &token,
                "tool_error",
                "subagent thread is unavailable".to_owned(),
                duration_ms(),
            );
            return;
        };
        let ok = child.entity().ok().is_some_and(|entity| {
            entity.status() == ThreadStatus::Active
                && entity.bot_id() == thread.bot_id()
                && entity.parent_thread_id() == Some(thread.id())
        });
        if !ok {
            finish_subagent_error(
                &shared,
                &thread,
                &call,
                &token,
                "tool_error",
                "subagent thread is not available to this caller".to_owned(),
                duration_ms(),
            );
            return;
        }
        if shared.lock().subagent_jobs.contains_key(&child_id) {
            finish_subagent_error(
                &shared,
                &thread,
                &call,
                &token,
                "tool_error",
                "subagent thread is already running".to_owned(),
                duration_ms(),
            );
            return;
        }
        child
    } else if fork {
        match host.fork_thread(thread.id(), Some(description.to_owned()), None) {
            Ok(child) => child,
            Err(error) => {
                finish_subagent_error(
                    &shared,
                    &thread,
                    &call,
                    &token,
                    "tool_error",
                    format!("failed to fork subagent thread: {error}"),
                    duration_ms(),
                );
                return;
            }
        }
    } else {
        match host.create_child_thread(thread.id(), Some(description.to_owned()), None) {
            Ok(child) => child,
            Err(error) => {
                finish_subagent_error(
                    &shared,
                    &thread,
                    &call,
                    &token,
                    "tool_error",
                    format!("failed to create subagent thread: {error}"),
                    duration_ms(),
                );
                return;
            }
        }
    };
    let now = host.now();
    let notification_id = if background {
        Some(host.ids().next_message_id())
    } else {
        None
    };
    let job = JobRecord {
        job_id: call.call_id.clone(),
        thread_id: thread.id().clone(),
        call_id: call.call_id.clone(),
        job_started_seq: {
            let mut state = shared.lock();
            state.next_job_seq = state.next_job_seq.saturating_add(1);
            state.next_job_seq
        },
        tool_name: call.tool_name.clone(),
        job_type: JobType::Subagent,
        description: Some(description.to_owned()),
        input: call.input.clone(),
        child_thread_id: Some(child.id().clone()),
        status: JobStatus::Running,
        background,
        notification_id: notification_id.clone(),
        notification_state: if notification_id.is_some() {
            NotificationState::Pending
        } else {
            NotificationState::None
        },
        result: None,
        output: None,
        error: None,
        timeout: None,
        started_at,
        completed_at: None,
        wait_consumed: false,
    };
    let job_started_payload = job_started_payload(&job, &call);
    if background {
        let output = "Subagent moved to the background".to_owned();
        let result = json!({
            "status": "running",
            "thread_id": child.id().to_string(),
            "output": output,
        });
        let result_clone = result.clone();
        let content = output.clone();
        let call_id = call.call_id.clone();
        let duration = duration_ms();
        let committed = thread.commit(move |tx| {
            tx.emit_event(job_started_payload);
            tx.complete_tool_call(agos_thread::ToolOutcomeInput {
                call_id: call_id.clone(),
                status: ToolCompletedStatusPayload::Ok,
                result: Some(result_clone),
                error: None,
                content,
                duration_ms: duration,
                auto_checkpoint: true,
            })?;
            let now_ms = tx.now().as_unix_millis();
            tx.scheduler_finish_tool_call(&call_id, now_ms);
            Ok(())
        });
        if committed.is_err() {
            shared.remove_token(&call.call_id);
            return;
        }
        shared.lock().jobs.insert(job.job_id.clone(), job);
        let _ = thread.schedule_pending_after_send();
    } else {
        let committed = thread.commit(|tx| {
            tx.emit_event(job_started_payload);
            Ok(())
        });
        if committed.is_err() {
            shared.remove_token(&call.call_id);
            return;
        }
        shared.lock().jobs.insert(job.job_id.clone(), job);
    }
    let message_id = host.ids().next_message_id();
    let metadata = json!({
        "subagent": true,
        "parent_thread_id": thread.id().to_string(),
        "description": description,
    })
    .to_string();
    let item = InboxItem::new(
        message_id.clone(),
        InboxItemType::Synthetic,
        DeliveryMode::Steer,
        true,
        MessageSource::System,
        vec![ContentBlock::text(prompt, Provenance::System)],
        message_id.to_string(),
        Some(metadata),
        now,
    );
    let enqueued = child.enqueue_inbox(item, false);
    if enqueued.is_err() {
        let error_info =
            ErrorInfo::non_retryable("tool_execution_failed", "failed to enqueue subagent prompt");
        let status = JobStatus::Error;
        let origin = if background {
            None
        } else {
            Some(OriginSpec {
                call_id: call.call_id.clone(),
                status: ToolCompletedStatusPayload::Error,
                result: None,
                error: Some(error_info.clone()),
                content: "failed to enqueue subagent prompt".to_owned(),
            })
        };
        let _ = complete_job_external(
            &shared,
            host.as_ref(),
            thread.id(),
            &call.call_id,
            status,
            None,
            None,
            Some(error_info),
            None,
            origin,
            now,
        );
        shared.remove_token(&call.call_id);
        return;
    }
    shared
        .lock()
        .subagent_jobs
        .insert(child.id().clone(), call.call_id.clone());
    if !background {
        let _ = thread.add_dependency_wait(&child.id().clone(), call.call_id.as_str());
    }
    shared.lock().tool_tokens.remove(&call.call_id);
}

fn finish_subagent_error(
    shared: &ToolRuntime,
    thread: &Arc<Thread>,
    call: &ToolStartRequest,
    token: &CancellationToken,
    code: &str,
    message: String,
    duration_ms: u64,
) {
    if token.is_cancelled() {
        shared.remove_token(&call.call_id);
        return;
    }
    let _ = thread.on_tool_result(agos_thread::ToolOutcomeInput {
        call_id: call.call_id.clone(),
        status: ToolCompletedStatusPayload::Error,
        result: None,
        error: Some(ErrorInfo::non_retryable(code, message.clone())),
        content: message,
        duration_ms,
        auto_checkpoint: true,
    });
    shared.remove_token(&call.call_id);
}
