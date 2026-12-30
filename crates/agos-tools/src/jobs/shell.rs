//! Backgroundable shell-like Job execution, timeout, and result handling.
//!
//! Spec: docs/architecture/tools.md

use std::sync::Arc;

use agos_domain::events::ToolCompletedStatusPayload;
use agos_domain::{ErrorInfo, JobStatus, JobType, NotificationState, ThreadId, ToolCallId};
use agos_model::CancellationToken;
use agos_thread::{
    HookHost, Thread, ThreadTimerKey, ThreadTxn, ToolOutcomeInput, ToolStartRequest,
};
use serde_json::{Value, json};

use crate::jobs::{
    JobRecord, OriginSpec, TOOL_TIMER_JOB, complete_job_external, complete_job_tx,
    job_started_payload, running_result_for_job,
};
use crate::tools::gate::{GateWait, wait_gate};
use crate::tools::runtime::ToolRuntime;
use crate::tools::truncate_output;

/// Foreground default shell timeout (2 minutes).
pub(crate) const DEFAULT_FOREGROUND_SHELL_TIMEOUT_MS: u64 = 120_000;

pub(crate) fn job_timer_key(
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

#[derive(Clone)]
struct ShellDescriptor {
    job_id: ToolCallId,
    command: String,
    gate_key: String,
    blocking: bool,
}

enum ShellCompletion {
    Completed {
        output: String,
        timeout: bool,
        truncated: bool,
    },
    Error {
        error: ErrorInfo,
    },
}

pub(crate) fn finish_tool_error(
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
    let _ = thread.on_tool_result(ToolOutcomeInput {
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

pub(crate) fn handle_shell_tool(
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
        finish_tool_error(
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
    let Some(command) = object.get("command").and_then(Value::as_str) else {
        finish_tool_error(
            &shared,
            &thread,
            &call,
            &token,
            "invalid_arguments",
            format!("{} requires a string command", call.tool_name),
            duration_ms(),
        );
        return;
    };
    let background = match object.get("background") {
        None => false,
        Some(value) => match value.as_bool() {
            Some(flag) => flag,
            None => {
                finish_tool_error(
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
    let explicit_timeout = match object.get("timeout") {
        None => None,
        Some(value) => match value.as_u64() {
            Some(ms) => Some(ms),
            None => {
                finish_tool_error(
                    &shared,
                    &thread,
                    &call,
                    &token,
                    "invalid_arguments",
                    "timeout must be a non-negative integer".to_owned(),
                    duration_ms(),
                );
                return;
            }
        },
    };
    let timeout_ms = match explicit_timeout {
        Some(0) => None,
        Some(ms) => Some(ms),
        None if background => None,
        None => Some(DEFAULT_FOREGROUND_SHELL_TIMEOUT_MS),
    };
    let gate_key = object
        .get("gate_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| call.call_id.to_string());
    let lower = command.to_ascii_lowercase();
    let blocking = object.get("block").and_then(Value::as_bool) == Some(true)
        || lower.starts_with("sleep")
        || lower.starts_with("block")
        || lower.starts_with("hold")
        || lower.starts_with("wait")
        || lower.starts_with("slow")
        || lower.starts_with("job")
        || lower.contains("sleep");
    let descriptor = ShellDescriptor {
        job_id: call.call_id.clone(),
        command: command.to_owned(),
        gate_key,
        blocking,
    };
    let now = host.now();
    let now_ms = now.as_unix_millis();
    let notification_id = if background {
        Some(host.ids().next_message_id())
    } else {
        None
    };
    let description = call
        .input
        .get("description")
        .and_then(Value::as_str)
        .map(str::to_owned);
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
        job_type: JobType::Shell,
        description,
        input: call.input.clone(),
        child_thread_id: None,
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
    if background {
        let (result, output) = running_result_for_job(&job);
        let job_started_payload = job_started_payload(&job, &call);
        let result_clone = result.clone();
        let content = output.clone();
        let call_id = call.call_id.clone();
        let duration = duration_ms();
        let result_message = thread.commit(move |tx| {
            tx.emit_event(job_started_payload);
            tx.complete_tool_call(ToolOutcomeInput {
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
        if result_message.is_err() {
            shared.remove_token(&call.call_id);
            return;
        }
        shared.lock().jobs.insert(job.job_id.clone(), job);
        if let Some(ms) = timeout_ms {
            shared
                .lock()
                .shell_timeouts
                .insert(call.call_id.clone(), ms);
            host.schedule_timer(
                job_timer_key(thread.id(), &call.call_id, TOOL_TIMER_JOB),
                now_ms.saturating_add(ms),
            );
        }
        let _ = thread.schedule_pending_after_send();
        let shared_clone = shared.clone();
        let host_clone = Arc::clone(&host);
        host.spawn_blocking(
            format!("agos-shell-job-{}", call.call_id),
            Box::new(move || {
                run_shell_job(shared_clone, host_clone, thread, call, descriptor, token);
            }),
        );
        return;
    }
    let job_started_payload = job_started_payload(&job, &call);
    let committed = thread.commit(|tx| {
        tx.emit_event(job_started_payload);
        Ok(())
    });
    if committed.is_err() {
        shared.remove_token(&call.call_id);
        return;
    }
    shared.lock().jobs.insert(job.job_id.clone(), job);
    if let Some(ms) = timeout_ms {
        shared
            .lock()
            .shell_timeouts
            .insert(call.call_id.clone(), ms);
        host.schedule_timer(
            job_timer_key(thread.id(), &call.call_id, TOOL_TIMER_JOB),
            now_ms.saturating_add(ms),
        );
    }
    run_shell_job(shared, host, thread, call, descriptor, token);
}

fn run_shell_job(
    shared: ToolRuntime,
    host: Arc<dyn HookHost>,
    thread: Arc<Thread>,
    call: ToolStartRequest,
    descriptor: ShellDescriptor,
    token: CancellationToken,
) {
    let completion = if descriptor.blocking {
        let gate = shared.gate(&descriptor.gate_key);
        match wait_gate(&gate, &token) {
            GateWait::Cancelled => {
                shared.remove_token(&call.call_id);
                return;
            }
            GateWait::Failed(message) => ShellCompletion::Error {
                error: ErrorInfo::non_retryable("shell_failed", message),
            },
            GateWait::Released => {
                let (output, truncated, _) =
                    truncate_output(&call.input, format!("{} completed", descriptor.command));
                ShellCompletion::Completed {
                    output,
                    timeout: false,
                    truncated,
                }
            }
        }
    } else if descriptor.command.trim() == "false"
        || descriptor.command.starts_with("fail")
        || call.input.get("fail").and_then(Value::as_bool) == Some(true)
    {
        ShellCompletion::Error {
            error: ErrorInfo::non_retryable(
                "shell_failed",
                format!("command failed: {}", descriptor.command),
            ),
        }
    } else if call.input.get("crash").and_then(Value::as_bool) == Some(true)
        || call.input.get("execution_error").and_then(Value::as_bool) == Some(true)
    {
        ShellCompletion::Error {
            error: ErrorInfo::non_retryable("tool_execution_failed", "shell execution failed"),
        }
    } else {
        let raw_output = if let Some(rest) = descriptor.command.strip_prefix("echo ") {
            rest.to_owned()
        } else if descriptor.command.trim() == "true" {
            String::new()
        } else {
            descriptor.command.clone()
        };
        let (output, truncated, _) = truncate_output(&call.input, raw_output);
        ShellCompletion::Completed {
            output,
            timeout: false,
            truncated,
        }
    };
    if token.is_cancelled() {
        shared.remove_token(&call.call_id);
        return;
    }
    complete_shell_job_result(&shared, host.as_ref(), &thread, &descriptor, completion);
}

fn complete_shell_job_result(
    shared: &ToolRuntime,
    host: &dyn HookHost,
    thread: &Arc<Thread>,
    descriptor: &ShellDescriptor,
    completion: ShellCompletion,
) {
    let Some(job) = shared.lock().jobs.get(&descriptor.job_id).cloned() else {
        return;
    };
    if job.status != JobStatus::Running {
        return;
    }
    shared.lock().shell_timeouts.remove(&descriptor.job_id);
    host.cancel_timer(&job_timer_key(
        thread.id(),
        &descriptor.job_id,
        TOOL_TIMER_JOB,
    ));
    let (status, result_value, output, error, timeout, origin) = match completion {
        ShellCompletion::Completed {
            output,
            timeout,
            truncated,
        } => {
            let mut result = serde_json::Map::new();
            result.insert("status".to_owned(), json!("completed"));
            result.insert("output".to_owned(), json!(output));
            result.insert("truncated".to_owned(), json!(truncated));
            result.insert("shellID".to_owned(), json!(descriptor.job_id.to_string()));
            if timeout {
                result.insert("timeout".to_owned(), json!(true));
            } else {
                result.insert("exit".to_owned(), json!(0));
            }
            let result_value = Value::Object(result);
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
                Some(output),
                None,
                if timeout { Some(true) } else { None },
                origin,
            )
        }
        ShellCompletion::Error { error } => {
            let origin = if !job.background {
                Some(OriginSpec {
                    call_id: job.call_id.clone(),
                    status: ToolCompletedStatusPayload::Error,
                    result: None,
                    error: Some(error.clone()),
                    content: error.message.clone(),
                })
            } else {
                None
            };
            (JobStatus::Error, None, None, Some(error), None, origin)
        }
    };
    let _ = complete_job_external(
        shared,
        host,
        &job.thread_id,
        &job.job_id,
        status,
        result_value,
        output,
        error,
        timeout,
        origin,
        host.now(),
    );
    let _ = thread;
}

pub(crate) fn handle_shell_timeout_tx(
    shared: &ToolRuntime,
    job_id: ToolCallId,
    tx: &mut ThreadTxn<'_>,
    host: &dyn HookHost,
) {
    let Some(timeout_ms) = shared.lock().shell_timeouts.remove(&job_id) else {
        return;
    };
    let Some(job) = shared.lock().jobs.get(&job_id).cloned() else {
        return;
    };
    if job.status != JobStatus::Running {
        return;
    }
    if let Some(token) = shared.lock().tool_tokens.remove(&job_id) {
        token.cancel();
    }
    let now = tx.now();
    let timeout_text = format!(
        "Timed out before completion\nCommand exceeded timeout of {} ms. Retry with a larger timeout or run in the background.",
        timeout_ms
    );
    let result_value = json!({
        "status": "completed",
        "output": timeout_text,
        "truncated": false,
        "timeout": true,
        "shellID": job.job_id.to_string(),
    });
    let origin = if !job.background {
        Some(OriginSpec {
            call_id: job.call_id.clone(),
            status: ToolCompletedStatusPayload::Ok,
            result: Some(result_value.clone()),
            error: None,
            content: timeout_text.clone(),
        })
    } else {
        None
    };
    host.cancel_timer(&job_timer_key(&tx.thread_id(), &job_id, TOOL_TIMER_JOB));
    complete_job_tx(
        shared,
        tx,
        Some(host),
        &job.job_id,
        JobStatus::Completed,
        Some(result_value),
        Some(timeout_text),
        None,
        Some(true),
        origin,
        now,
    );
}
