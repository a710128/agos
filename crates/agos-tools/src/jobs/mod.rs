//! Waitable background Job runtime, ledger records, notifications, and timeouts.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/persistence.md

pub mod shell;

use std::collections::BTreeSet;

use agos_domain::events::{
    EventPayload, InboxCancelReasonPayload, JobBackgroundedPayload, JobCompletedPayload,
    JobCompletedStatusPayload, JobStartedPayload, JobTypePayload, JobWaitConsumedPayload,
    ToolCompletedStatusPayload,
};
use agos_domain::{
    BotId, ContentBlock, DeliveryMode, ErrorInfo, InboxItem, InboxItemType, JobStatus, JobType,
    MessageId, NotificationState, Provenance, ThreadId, Timestamp, ToolCallId, TurnId,
};
use agos_thread::{BackgroundToolPlan, HookHost, HookLedgerRow, InboxItemSpec, ThreadTxn};
use serde_json::{Value, json};

use crate::tools::runtime::ToolRuntime;
use crate::tools::{error_to_payload, value_to_json};

/// Ledger row kind label used by the read-only extension ledger port.
pub const JOB_LEDGER_KIND: &str = "job";

/// Extension timer kind label for backgroundable tool execution timeouts.
pub(crate) const TOOL_TIMER_JOB: &str = "extension.job.timeout";

/// Job runtime record owned by `agos-tools`.
#[derive(Debug, Clone)]
pub(crate) struct JobRecord {
    pub(crate) job_id: ToolCallId,
    pub(crate) thread_id: ThreadId,
    pub(crate) call_id: ToolCallId,
    pub(crate) job_started_seq: u64,
    pub(crate) tool_name: String,
    pub(crate) job_type: JobType,
    pub(crate) description: Option<String>,
    pub(crate) input: Value,
    pub(crate) child_thread_id: Option<ThreadId>,
    pub(crate) status: JobStatus,
    pub(crate) background: bool,
    pub(crate) notification_id: Option<MessageId>,
    pub(crate) notification_state: NotificationState,
    pub(crate) result: Option<Value>,
    pub(crate) output: Option<String>,
    pub(crate) error: Option<ErrorInfo>,
    pub(crate) timeout: Option<bool>,
    pub(crate) started_at: Timestamp,
    pub(crate) completed_at: Option<Timestamp>,
    pub(crate) wait_consumed: bool,
}

/// Storage-neutral Job ledger row passed through the read-only extension
/// ledger port into `agos-tools`.
#[derive(Debug, Clone)]
pub struct JobLedgerRecord {
    /// Job identifier (equals call_id in M2).
    pub job_id: ToolCallId,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Origin tool call identifier.
    pub call_id: ToolCallId,
    /// Turn that issued the call.
    pub turn_id: TurnId,
    /// Reply message that contained the call.
    pub reply_message_id: MessageId,
    /// Global event sequence of `job.started`.
    pub job_started_seq: u64,
    /// Tool name.
    pub tool_name: String,
    /// Job type.
    pub job_type: JobType,
    /// Optional description.
    pub description: Option<String>,
    /// Tool input JSON text.
    pub input_json: String,
    /// Optional child thread for subagent Jobs.
    pub child_thread_id: Option<ThreadId>,
    /// Job lifecycle status.
    pub status: JobStatus,
    /// Whether the Job is in background observation mode.
    pub background: bool,
    /// Allocated notification identifier.
    pub notification_id: Option<MessageId>,
    /// Projected notification state.
    pub notification_state: NotificationState,
    /// JSON text of the structured result.
    pub result_json: Option<String>,
    /// JSON text of the extracted output string.
    pub output_json: Option<String>,
    /// JSON text of the terminal error.
    pub error_json: Option<String>,
    /// Execution timeout flag.
    pub timeout: Option<bool>,
    /// Start timestamp.
    pub started_at: Timestamp,
    /// Completion timestamp.
    pub completed_at: Option<Timestamp>,
}

impl JobLedgerRecord {
    /// Serialize this record into the opaque read-only extension ledger row
    /// consumed by [`JobLedgerRecord::from_ledger_row`].
    pub fn to_ledger_row(&self) -> HookLedgerRow {
        HookLedgerRow {
            kind: JOB_LEDGER_KIND.to_owned(),
            payload: json!({
                "job_id": self.job_id.to_string(),
                "bot_id": self.bot_id.to_string(),
                "thread_id": self.thread_id.to_string(),
                "call_id": self.call_id.to_string(),
                "turn_id": self.turn_id.to_string(),
                "reply_message_id": self.reply_message_id.to_string(),
                "job_started_seq": self.job_started_seq,
                "tool_name": self.tool_name,
                "job_type": self.job_type.as_str(),
                "description": self.description,
                "input_json": self.input_json,
                "child_thread_id": self.child_thread_id.as_ref().map(ToString::to_string),
                "status": self.status.as_str(),
                "background": self.background,
                "notification_id": self.notification_id.as_ref().map(ToString::to_string),
                "notification_state": self.notification_state.as_str(),
                "result_json": self.result_json,
                "output_json": self.output_json,
                "error_json": self.error_json,
                "timeout": self.timeout,
                "started_at": self.started_at.as_unix_millis(),
                "completed_at": self.completed_at.map(|ts| ts.as_unix_millis()),
            }),
        }
    }

    /// Parse a read-only extension ledger row payload.
    pub fn from_ledger_row(row: &HookLedgerRow) -> Option<Self> {
        if row.kind != JOB_LEDGER_KIND {
            return None;
        }
        let value = &row.payload;
        let get_str = |key: &str| value.get(key).and_then(Value::as_str).map(str::to_owned);
        let opt_str = |key: &str| get_str(key);
        let parse_id = |key: &str| get_str(key).and_then(|raw| MessageId::parse(&raw).ok());
        let parse_thread = |key: &str| get_str(key).and_then(|raw| ThreadId::parse(&raw).ok());
        let job_id = ToolCallId::parse(&get_str("job_id")?).ok()?;
        let bot_id = BotId::parse(&get_str("bot_id")?).ok()?;
        let thread_id = ThreadId::parse(&get_str("thread_id")?).ok()?;
        let call_id = ToolCallId::parse(&get_str("call_id")?).ok()?;
        let turn_id = TurnId::parse(&get_str("turn_id")?).ok()?;
        let reply_message_id = MessageId::parse(&get_str("reply_message_id")?).ok()?;
        let job_started_seq = value.get("job_started_seq").and_then(Value::as_u64)?;
        let tool_name = get_str("tool_name")?;
        let job_type = JobType::parse(&get_str("job_type")?).ok()?;
        let input_json = get_str("input_json")?;
        let status = JobStatus::parse(&get_str("status")?).ok()?;
        let background = value.get("background").and_then(Value::as_bool)?;
        let notification_state = NotificationState::parse(&get_str("notification_state")?).ok()?;
        let started_at = Timestamp::from_unix_millis(value.get("started_at")?.as_u64()?);
        let completed_at = value
            .get("completed_at")
            .and_then(Value::as_u64)
            .map(Timestamp::from_unix_millis);
        Some(Self {
            job_id,
            bot_id,
            thread_id,
            call_id,
            turn_id,
            reply_message_id,
            job_started_seq,
            tool_name,
            job_type,
            description: opt_str("description"),
            input_json,
            child_thread_id: parse_thread("child_thread_id"),
            status,
            background,
            notification_id: parse_id("notification_id"),
            notification_state,
            result_json: opt_str("result_json"),
            output_json: opt_str("output_json"),
            error_json: opt_str("error_json"),
            timeout: value.get("timeout").and_then(Value::as_bool),
            started_at,
            completed_at,
        })
    }
}

pub(crate) fn job_from_ledger(record: &JobLedgerRecord) -> JobRecord {
    let input: Value = serde_json::from_str(&record.input_json).unwrap_or_else(|_| json!({}));
    let result = record
        .result_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let output = record
        .output_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<String>(raw).ok());
    let error = record
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<ErrorInfo>(raw).ok());
    JobRecord {
        job_id: record.job_id.clone(),
        thread_id: record.thread_id.clone(),
        call_id: record.call_id.clone(),
        job_started_seq: record.job_started_seq,
        tool_name: record.tool_name.clone(),
        job_type: record.job_type,
        description: record.description.clone(),
        input,
        child_thread_id: record.child_thread_id.clone(),
        status: record.status,
        background: record.background,
        notification_id: record.notification_id.clone(),
        notification_state: record.notification_state,
        result,
        output,
        error,
        timeout: record.timeout,
        started_at: record.started_at,
        completed_at: record.completed_at,
        wait_consumed: false,
    }
}

/// Active background Job snapshot entry used by fork/compact extension hooks.
#[derive(Debug, Clone, PartialEq)]
pub struct ActiveJobSnapshot {
    /// Job identifier.
    pub job_id: ToolCallId,
    /// Originating tool call identifier.
    pub call_id: ToolCallId,
    /// Tool name.
    pub tool_name: String,
    /// Job type.
    pub job_type: JobType,
    /// Child thread for subagent Jobs.
    pub child_thread_id: Option<ThreadId>,
    /// Optional description.
    pub description: Option<String>,
}

/// Deterministically compute the active background Job snapshot for one
/// Thread using the current tool registry waitability and the read-only ledger
/// port. Missing/renamed tools and non-waitable classifications are omitted.
pub fn active_job_snapshot(
    runtime: &ToolRuntime,
    host: &dyn HookHost,
    thread_id: &ThreadId,
) -> Vec<ActiveJobSnapshot> {
    let specs = runtime.registry().specs();
    let waitable: BTreeSet<String> = specs
        .into_iter()
        .filter(|spec| spec.waitability == agos_thread::ToolWaitability::Waitable)
        .map(|spec| spec.name)
        .collect();
    let mut jobs = ledger_jobs_for_thread(host, thread_id);
    if jobs.is_empty() {
        let state = runtime.lock();
        jobs = state
            .jobs
            .values()
            .filter(|job| job.thread_id == *thread_id)
            .cloned()
            .collect();
    }
    jobs.sort_by(|a, b| (a.job_started_seq, &a.job_id).cmp(&(b.job_started_seq, &b.job_id)));
    let mut snapshots = Vec::new();
    for job in jobs {
        if job.status != JobStatus::Running || !job.background {
            continue;
        }
        if !waitable.contains(&job.tool_name) {
            continue;
        }
        snapshots.push(ActiveJobSnapshot {
            job_id: job.job_id,
            call_id: job.call_id,
            tool_name: job.tool_name,
            job_type: job.job_type,
            child_thread_id: job.child_thread_id,
            description: job.description,
        });
    }
    snapshots
}

/// Read persisted Job ledger rows for one Thread through the injected HookHost.
pub(crate) fn ledger_jobs_for_thread(host: &dyn HookHost, thread_id: &ThreadId) -> Vec<JobRecord> {
    host.extension_ledger(thread_id)
        .iter()
        .filter_map(JobLedgerRecord::from_ledger_row)
        .map(|record| job_from_ledger(&record))
        .collect()
}

/// Look up one Job in memory with a read-only ledger fallback.
pub(crate) fn lookup_job(
    runtime: &ToolRuntime,
    host: &dyn HookHost,
    thread_id: &ThreadId,
    job_id: &ToolCallId,
) -> Option<JobRecord> {
    if let Some(job) = runtime.lock().jobs.get(job_id).cloned() {
        return Some(job);
    }
    ledger_jobs_for_thread(host, thread_id)
        .into_iter()
        .find(|job| job.job_id == *job_id)
}

pub(crate) fn restore_jobs(runtime: &ToolRuntime, records: Vec<JobLedgerRecord>) {
    let mut state = runtime.lock();
    for record in records {
        let job = job_from_ledger(&record);
        state
            .historical_tool_names
            .entry(job.thread_id.clone())
            .or_default()
            .insert(job.tool_name.clone());
        if let Some(child) = &job.child_thread_id
            && job.status == JobStatus::Running
        {
            state
                .subagent_jobs
                .insert(child.clone(), job.job_id.clone());
        }
        state.next_job_seq = state.next_job_seq.max(job.job_started_seq);
        state.jobs.insert(job.job_id.clone(), job);
    }
}

/// Restore persisted Job ledger rows for one Thread through the injected
/// read-only `HookHost::extension_ledger` port.
pub(crate) fn restore_thread_jobs(
    runtime: &ToolRuntime,
    host: &dyn HookHost,
    thread_id: &ThreadId,
) {
    let records = host
        .extension_ledger(thread_id)
        .iter()
        .filter_map(JobLedgerRecord::from_ledger_row)
        .collect();
    restore_jobs(runtime, records);
}

pub(crate) fn job_counts(runtime: &ToolRuntime) -> (usize, usize) {
    let state = runtime.lock();
    let running_background = state
        .jobs
        .values()
        .filter(|job| job.status == JobStatus::Running && job.background)
        .count();
    let backgrounded = state
        .jobs
        .values()
        .filter(|job| {
            job.status == JobStatus::Running
                && job.background
                && state.converted_jobs.contains(&job.job_id)
        })
        .count();
    (running_background, backgrounded)
}

pub(crate) fn running_result_for_job(job: &JobRecord) -> (Value, String) {
    match job.job_type {
        JobType::Shell => {
            let output = format!("Command moved to the background (shell ID: {})", job.job_id);
            (
                json!({
                    "status": "running",
                    "output": output,
                    "truncated": false,
                    "shellID": job.job_id.to_string(),
                }),
                output,
            )
        }
        JobType::Subagent => {
            let output = "Subagent moved to the background".to_owned();
            (
                json!({
                    "status": "running",
                    "thread_id": job.child_thread_id.as_ref().map(ToString::to_string),
                    "output": output,
                }),
                output,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_job_notification_item(
    job: &JobRecord,
    status: JobStatus,
    output: Option<&str>,
    error: Option<&ErrorInfo>,
    timeout: Option<bool>,
    result: Option<&Value>,
    notification_id: MessageId,
    wake: bool,
    created_at: Timestamp,
    restart_cancel: bool,
) -> InboxItem {
    let command = job
        .input
        .get("command")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let description = job
        .description
        .clone()
        .or_else(|| {
            job.input
                .get("description")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_default();
    let agent = job
        .input
        .get("agent")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let state = match status {
        JobStatus::Completed => "completed",
        JobStatus::Error => "error",
        JobStatus::Cancelled => "cancelled",
        JobStatus::Running => "running",
    };
    let body = match status {
        JobStatus::Completed => output.unwrap_or("").to_owned(),
        JobStatus::Error => error
            .map(|error| error.message.clone())
            .unwrap_or_else(|| "Job failed".to_owned()),
        JobStatus::Cancelled => {
            if restart_cancel {
                match job.job_type {
                    JobType::Shell => "Command cancelled because the server restarted".to_owned(),
                    JobType::Subagent => "Subagent cancelled".to_owned(),
                }
            } else {
                match job.job_type {
                    JobType::Shell => "Command cancelled".to_owned(),
                    JobType::Subagent => "Subagent cancelled".to_owned(),
                }
            }
        }
        JobStatus::Running => String::new(),
    };
    let (source, provenance, text, metadata) = match job.job_type {
        JobType::Shell => {
            let text = format!(
                "<shell id=\"{}\" state=\"{}\" command=\"{}\">\n{}\n</shell>",
                job.job_id, state, command, body
            );
            let truncated = result
                .and_then(|value| value.get("truncated"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let exit = result
                .and_then(|value| value.get("exit"))
                .and_then(Value::as_i64);
            let signal = result
                .and_then(|value| value.get("signal"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let timeout_flag = timeout.or_else(|| {
                result
                    .and_then(|value| value.get("timeout"))
                    .and_then(Value::as_bool)
            });
            let metadata = json!({
                "source": "shell",
                "shellID": job.job_id.to_string(),
                "jobID": job.job_id.to_string(),
                "state": state,
                "truncated": truncated,
                "exit": exit,
                "signal": signal,
                "timeout": timeout_flag,
            });
            (
                agos_domain::MessageSource::Tool {
                    name: job.tool_name.clone(),
                },
                Provenance::Tool {
                    name: job.tool_name.clone(),
                },
                text,
                metadata,
            )
        }
        JobType::Subagent => {
            let child = job
                .child_thread_id
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default();
            let text = format!(
                "<subagent threadID=\"{}\" state=\"{}\" description=\"{}\">\n{}\n</subagent>",
                child, state, description, body
            );
            let source = match &job.child_thread_id {
                Some(thread_id) => agos_domain::MessageSource::Subthread {
                    thread_id: thread_id.clone(),
                },
                None => agos_domain::MessageSource::System,
            };
            let metadata = json!({
                "source": "subagent",
                "childThreadID": job.child_thread_id.as_ref().map(ToString::to_string),
                "agent": agent,
                "state": state,
            });
            (source, Provenance::System, text, metadata)
        }
    };
    let metadata_string = serde_json::to_string(&metadata).unwrap_or_else(|_| "{}".to_owned());
    InboxItem::new(
        notification_id.clone(),
        InboxItemType::Synthetic,
        DeliveryMode::Steer,
        wake,
        source,
        vec![ContentBlock::text(text, provenance)],
        notification_id.to_string(),
        Some(metadata_string),
        created_at,
    )
}

#[derive(Clone)]
pub(crate) struct OriginSpec {
    pub(crate) call_id: ToolCallId,
    pub(crate) status: ToolCompletedStatusPayload,
    pub(crate) result: Option<Value>,
    pub(crate) error: Option<ErrorInfo>,
    pub(crate) content: String,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn complete_job_external(
    shared: &ToolRuntime,
    host: &dyn HookHost,
    thread_id: &ThreadId,
    job_id: &ToolCallId,
    status: JobStatus,
    result: Option<Value>,
    output: Option<String>,
    error: Option<ErrorInfo>,
    timeout: Option<bool>,
    origin: Option<OriginSpec>,
    now: Timestamp,
) -> bool {
    let Some(thread) = host.thread(thread_id) else {
        return false;
    };
    let timer_keys: Vec<agos_thread::ThreadTimerKey> = {
        let state = shared.lock();
        state
            .wait_entries
            .values()
            .filter(|entry| entry.job_id == *job_id)
            .filter_map(|entry| entry.timeout_key.clone())
            .collect()
    };
    for key in timer_keys {
        host.cancel_timer(&key);
    }
    let shared = shared.clone();
    let job_id = job_id.clone();
    let outcome = thread.commit(move |tx| {
        let ok = complete_job_tx(
            &shared, tx, None, &job_id, status, result, output, error, timeout, origin, now,
        );
        Ok(ok)
    });
    let ok = matches!(outcome, Ok(true));
    if ok {
        let _ = thread.schedule_pending_after_send();
    }
    ok
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn complete_job_tx(
    shared: &ToolRuntime,
    tx: &mut ThreadTxn<'_>,
    host: Option<&dyn HookHost>,
    job_id: &ToolCallId,
    status: JobStatus,
    result: Option<Value>,
    output: Option<String>,
    error: Option<ErrorInfo>,
    timeout: Option<bool>,
    origin: Option<OriginSpec>,
    now: Timestamp,
) -> bool {
    let Some(job) = shared.lock().jobs.get(job_id).cloned() else {
        return false;
    };
    if job.status != JobStatus::Running || status == JobStatus::Running {
        return false;
    }
    let wait_entries: Vec<crate::wait::WaitEntry> = shared
        .lock()
        .wait_entries
        .values()
        .filter(|entry| entry.job_id == *job_id)
        .cloned()
        .collect();
    let suppressed = !wait_entries.is_empty();
    let status_payload = match status {
        JobStatus::Completed => JobCompletedStatusPayload::Completed,
        JobStatus::Error => JobCompletedStatusPayload::Error,
        JobStatus::Cancelled => JobCompletedStatusPayload::Cancelled,
        JobStatus::Running => unreachable!(),
    };
    let completion_payload = EventPayload::JobCompleted(JobCompletedPayload {
        job_id: job.job_id.to_string(),
        status: status_payload,
        result: result.clone().map(value_to_json),
        output: output.clone(),
        error: error.as_ref().map(error_to_payload),
        timeout,
        notification_suppressed_by_wait: if suppressed { Some(true) } else { None },
    });
    tx.emit_event(completion_payload);
    {
        let mut state = shared.lock();
        if let Some(record) = state.jobs.get_mut(job_id) {
            record.status = status;
            record.result = result.clone();
            record.output = output.clone();
            record.error = error.clone();
            record.timeout = timeout;
            record.completed_at = Some(now);
            if suppressed && record.notification_id.is_some() {
                record.notification_state = NotificationState::ConsumedByWait;
            }
        }
    }
    let updated = shared.lock().jobs.get(job_id).cloned();
    if let Some(updated) = &updated
        && !suppressed
        && updated.background
        && updated.notification_state == NotificationState::Pending
        && let Some(notification_id) = updated.notification_id.clone()
    {
        let item = build_job_notification_item(
            updated,
            status,
            output.as_deref(),
            error.as_ref(),
            timeout,
            result.as_ref(),
            notification_id,
            true,
            now,
            false,
        );
        if tx.enqueue_inbox(item).is_ok()
            && let Some(record) = shared.lock().jobs.get_mut(job_id)
        {
            record.notification_state = NotificationState::Admitted;
        }
    }
    let mut completed_calls = Vec::new();
    if suppressed {
        let mut completions: Vec<agos_thread::ToolOutcomeInput> = wait_entries
            .iter()
            .map(|entry| {
                crate::wait::wait_outcome_from_job(
                    &job.thread_id,
                    &entry.call_id,
                    updated.as_ref().unwrap_or(&job),
                    entry.started_ms,
                    now,
                )
            })
            .collect();
        if let Some(origin) = origin.clone() {
            completions.push(agos_thread::ToolOutcomeInput {
                call_id: origin.call_id.clone(),
                status: origin.status,
                result: origin.result,
                error: origin.error,
                content: origin.content,
                duration_ms: now
                    .as_unix_millis()
                    .saturating_sub(job.started_at.as_unix_millis()),
                auto_checkpoint: true,
            });
        }
        completions.sort_by(|a, b| a.call_id.cmp(&b.call_id));
        let mut state = shared.lock();
        for entry in &wait_entries {
            if let Some(key) = &entry.timeout_key
                && let Some(host) = host
            {
                host.cancel_timer(key);
            }
            state.wait_entries.remove(&entry.call_id);
            state.tool_tokens.remove(&entry.call_id);
        }
        drop(state);
        for completion in completions {
            let call_id = completion.call_id.clone();
            if tx.complete_tool_call(completion).is_ok() {
                completed_calls.push(call_id);
            }
        }
    } else if let Some(origin) = origin {
        let call_id = origin.call_id.clone();
        let completion = agos_thread::ToolOutcomeInput {
            call_id: call_id.clone(),
            status: origin.status,
            result: origin.result,
            error: origin.error,
            content: origin.content,
            duration_ms: now
                .as_unix_millis()
                .saturating_sub(job.started_at.as_unix_millis()),
            auto_checkpoint: true,
        };
        if tx.complete_tool_call(completion).is_ok() {
            completed_calls.push(call_id);
        }
    }
    {
        let mut state = shared.lock();
        state.tool_tokens.remove(&job.job_id);
        if let Some(child) = &job.child_thread_id {
            state.subagent_jobs.remove(child);
        }
    }
    let now_ms = now.as_unix_millis();
    for call_id in completed_calls {
        tx.scheduler_finish_tool_call(&call_id, now_ms);
    }
    true
}

pub(crate) fn close_remaining_jobs(
    shared: &ToolRuntime,
    thread_id: &ThreadId,
    tx: &mut ThreadTxn<'_>,
    host: &dyn HookHost,
    restart: bool,
) {
    let mut state = shared.lock();
    let mut jobs: Vec<JobRecord> = state
        .jobs
        .values()
        .filter(|job| job.thread_id == *thread_id && job.status == JobStatus::Running)
        .cloned()
        .collect();
    jobs.sort_by(|a, b| (a.job_started_seq, &a.job_id).cmp(&(b.job_started_seq, &b.job_id)));
    for job in jobs {
        let error = ErrorInfo::non_retryable("cancelled", "Job cancelled");
        if let Some(token) = state.tool_tokens.remove(&job.job_id) {
            token.cancel();
        }
        state.shell_timeouts.remove(&job.job_id);
        host.cancel_timer(&shell::job_timer_key(
            &job.thread_id,
            &job.job_id,
            TOOL_TIMER_JOB,
        ));
        if let Some(record) = state.jobs.get_mut(&job.job_id) {
            record.status = JobStatus::Cancelled;
            record.error = Some(error.clone());
            record.completed_at = Some(tx.now());
        }
        tx.emit_event(EventPayload::JobCompleted(JobCompletedPayload {
            job_id: job.job_id.to_string(),
            status: JobCompletedStatusPayload::Cancelled,
            result: None,
            output: None,
            error: Some(error_to_payload(&error)),
            timeout: None,
            notification_suppressed_by_wait: None,
        }));
        if restart
            && let Some(notification_id) = job.notification_id.clone()
            && job.notification_state == NotificationState::Pending
            && let Some(updated) = state.jobs.get(&job.job_id).cloned()
        {
            let item = build_job_notification_item(
                &updated,
                JobStatus::Cancelled,
                None,
                Some(&error),
                None,
                None,
                notification_id,
                false,
                tx.now(),
                true,
            );
            let _ = tx.enqueue_inbox(item);
            if let Some(record) = state.jobs.get_mut(&job.job_id) {
                record.notification_state = NotificationState::Admitted;
            }
        }
        if let Some(child) = &job.child_thread_id {
            state.subagent_jobs.remove(child);
        }
    }
}

pub(crate) fn cleanup_thread_runtime(
    shared: &ToolRuntime,
    thread_id: &ThreadId,
    host: &dyn HookHost,
) {
    let mut state = shared.lock();
    let wait_ids: Vec<ToolCallId> = state
        .wait_entries
        .iter()
        .filter(|(_, entry)| entry.thread_id == *thread_id)
        .map(|(call_id, _)| call_id.clone())
        .collect();
    for call_id in wait_ids {
        if let Some(entry) = state.wait_entries.remove(&call_id)
            && let Some(key) = entry.timeout_key
        {
            host.cancel_timer(&key);
        }
    }
    let job_ids: Vec<ToolCallId> = state
        .jobs
        .values()
        .filter(|job| job.thread_id == *thread_id)
        .map(|job| job.job_id.clone())
        .collect();
    for job_id in job_ids {
        if let Some(token) = state.tool_tokens.remove(&job_id) {
            token.cancel();
        }
        if state.shell_timeouts.remove(&job_id).is_some() {
            host.cancel_timer(&shell::job_timer_key(thread_id, &job_id, TOOL_TIMER_JOB));
        }
    }
    let children: Vec<ThreadId> = state
        .jobs
        .values()
        .filter(|job| job.thread_id == *thread_id)
        .filter_map(|job| job.child_thread_id.clone())
        .collect();
    for child in children {
        state.subagent_jobs.remove(&child);
    }
}

pub(crate) fn plan_background(
    shared: &ToolRuntime,
    ctx: &agos_thread::BackgroundPlanContext,
    host: &dyn HookHost,
) -> Vec<BackgroundToolPlan> {
    let mut state = shared.lock();
    let mut jobs: Vec<JobRecord> = state
        .jobs
        .values()
        .filter(|job| {
            job.thread_id == ctx.thread_id && job.status == JobStatus::Running && !job.background
        })
        .cloned()
        .collect();
    jobs.sort_by(|a, b| (a.job_started_seq, &a.job_id).cmp(&(b.job_started_seq, &b.job_id)));
    let mut plans = Vec::new();
    for job in jobs {
        let notification_id = host.ids().next_message_id();
        let now = host.now();
        let (result, output_text) = running_result_for_job(&job);
        if let Some(record) = state.jobs.get_mut(&job.job_id) {
            record.background = true;
            record.notification_id = Some(notification_id.clone());
            record.notification_state = NotificationState::Pending;
        }
        state.converted_jobs.insert(job.job_id.clone());
        let reminder_text = format!(
            "The user moved the running tool {} to the background. Work continues as job {}; you will be notified when it finishes.",
            job.tool_name, job.job_id
        );
        let reminder_metadata = json!({
            "kind": "backgrounded",
            "job_id": job.job_id.to_string(),
            "tool_name": job.tool_name,
        })
        .to_string();
        let reminder_id = host.ids().next_message_id();
        let reminder_item = InboxItem::new(
            reminder_id,
            InboxItemType::Synthetic,
            DeliveryMode::Steer,
            true,
            agos_domain::MessageSource::System,
            vec![ContentBlock::text(reminder_text, Provenance::System)],
            format!("reminder-{}", job.job_id),
            Some(reminder_metadata),
            now,
        );
        plans.push(BackgroundToolPlan {
            call_id: job.call_id.clone(),
            extension_event: EventPayload::JobBackgrounded(JobBackgroundedPayload {
                job_id: job.job_id.to_string(),
                notification_id: notification_id.to_string(),
            }),
            result,
            content: output_text,
            inbox_items: vec![InboxItemSpec {
                item: reminder_item,
            }],
        });
    }
    plans
}

pub(crate) fn job_started_payload(
    job: &JobRecord,
    call: &agos_thread::ToolStartRequest,
) -> EventPayload {
    EventPayload::JobStarted(JobStartedPayload {
        job_id: job.job_id.to_string(),
        call_id: call.call_id.to_string(),
        turn_id: call.turn_id.to_string(),
        reply_message_id: call.reply_message_id.to_string(),
        tool_name: job.tool_name.clone(),
        job_type: match job.job_type {
            JobType::Shell => JobTypePayload::Shell,
            JobType::Subagent => JobTypePayload::Subagent,
        },
        description: job.description.clone(),
        input: value_to_json(call.input.clone()),
        background: job.background,
        notification_id: job.notification_id.as_ref().map(ToString::to_string),
        child_thread_id: job.child_thread_id.as_ref().map(ToString::to_string),
    })
}

pub(crate) fn job_wait_consumed_if_needed(
    shared: &ToolRuntime,
    updated_job: &JobRecord,
    wait_call_ids: &[ToolCallId],
    tx: &mut ThreadTxn<'_>,
) {
    let mut state = shared.lock();
    if !updated_job.wait_consumed
        && matches!(
            updated_job.notification_state,
            NotificationState::Pending | NotificationState::Admitted
        )
        && updated_job.notification_id.is_some()
    {
        let payload = EventPayload::JobWaitConsumed(JobWaitConsumedPayload {
            job_id: updated_job.job_id.to_string(),
            wait_call_ids: wait_call_ids.iter().map(ToString::to_string).collect(),
            notification_id: updated_job
                .notification_id
                .as_ref()
                .map(ToString::to_string),
        });
        tx.emit_event(payload);
        if updated_job.notification_state == NotificationState::Admitted
            && let Some(notification_id) = &updated_job.notification_id
        {
            let _ =
                tx.cancel_pending_inbox(notification_id, InboxCancelReasonPayload::WaitConsumed);
        }
        if let Some(record) = state.jobs.get_mut(&updated_job.job_id) {
            record.notification_state = NotificationState::ConsumedByWait;
            record.wait_consumed = true;
        }
    }
    if let Some(record) = state.jobs.get_mut(&updated_job.job_id) {
        record.wait_consumed = true;
    }
}
