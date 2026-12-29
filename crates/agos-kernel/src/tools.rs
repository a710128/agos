//! Temporary kernel hook adapter for M2 fake tools, Jobs, wait, and subagent.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/kernel.md
//!
//! TODO(S4): migrate concrete tools/Job/wait/subagent runtime into `agos-tools`.
//! This module is intentionally the only kernel place that knows concrete tool
//! names (`fake_*`, `lookup`, `wait`) and Job semantics; it is a transitional
//! adapter (see docs/architecture/kernel.md and repository.md). Bot aggregate
//! and ownership/cascade orchestration remain a separate TODO(S5) transition in
//! kernel.rs until `agos-bot` lands.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

use agos_domain::events::{
    ErrorPayload, EventPayload, InboxCancelReasonPayload, JobBackgroundedPayload,
    JobCompletedPayload, JobCompletedStatusPayload, JobStartedPayload, JobTypePayload,
    JobWaitConsumedPayload, ToolCompletedStatusPayload,
};
use agos_domain::{
    ContentBlock, DeliveryMode, ErrorInfo, InboxItem, InboxItemType, JobStatus, JobType, MessageId,
    NotificationState, Provenance, ThreadId, Timestamp, ToolCallId,
};
use agos_model::CancellationToken;

use agos_storage::BackgroundJobRecord;
use agos_thread::{
    BackgroundPlanContext, BackgroundToolPlan, ChildTurnFinishedContext, ChildTurnOutcome,
    CloseRemainingContext, CloseToolContext, HookHost, InboxItemSpec, LifecycleEventContext,
    LifecycleHook, RecoverNotificationsContext, RecoverRemainingContext, RecoverStaleToolContext,
    Thread, ThreadTimerKey, ThreadTxn, ToolHook, ToolOutcomeInput, ToolSpec, ToolStartContext,
    ToolStartRequest, ToolWaitability,
};
use serde_json::{Value, json};

use crate::fake::{FakeToolController, GateWait, wait_gate};

/// Extension timer kind label for computed wait timeouts.
const TOOL_TIMER_WAIT: &str = "extension.wait.timeout";
/// Extension timer kind label for backgroundable tool execution timeouts.
const TOOL_TIMER_JOB: &str = "extension.job.timeout";

fn tool_timer_key(thread_id: &ThreadId, call_id: &ToolCallId, kind: &str) -> ThreadTimerKey {
    ThreadTimerKey::Tool {
        thread_id: thread_id.clone(),
        call_id: call_id.clone(),
        kind: kind.to_owned(),
    }
}

const FAKE_ECHO: &str = "fake_echo";
const LOOKUP: &str = "lookup";
const FAKE_GATE: &str = "fake_gate";
const FAKE_SHELL: &str = "fake_shell";
const FAKE_SUBAGENT: &str = "fake_subagent";
const WAIT_TOOL: &str = "wait";
const DEFAULT_FOREGROUND_SHELL_TIMEOUT_MS: u64 = 120_000;
const DEFAULT_ECHO_TRUNCATE: usize = 1024;

/// Runtime Job record owned by the temporary tool hook adapter.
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

#[derive(Debug, Clone)]
struct WaitEntry {
    call_id: ToolCallId,
    thread_id: ThreadId,
    job_id: ToolCallId,
    child_thread_id: Option<ThreadId>,
    started_ms: u64,
    timeout_key: Option<ThreadTimerKey>,
}

#[derive(Default)]
pub(crate) struct ToolRuntimeState {
    jobs: BTreeMap<ToolCallId, JobRecord>,
    wait_entries: BTreeMap<ToolCallId, WaitEntry>,
    subagent_jobs: BTreeMap<ThreadId, ToolCallId>,
    converted_jobs: BTreeSet<ToolCallId>,
    tool_tokens: BTreeMap<ToolCallId, CancellationToken>,
    shell_timeouts: BTreeMap<ToolCallId, u64>,
    next_job_seq: u64,
    historical_tool_names: BTreeMap<ThreadId, BTreeSet<String>>,
}

/// Shared temporary tool runtime + fake controller.
#[derive(Clone)]
pub(crate) struct FakeToolShared {
    runtime: Arc<Mutex<ToolRuntimeState>>,
    fake: Arc<FakeToolController>,
}

impl FakeToolShared {
    pub(crate) fn new(fake: Arc<FakeToolController>) -> Self {
        Self {
            runtime: Arc::new(Mutex::new(ToolRuntimeState::default())),
            fake,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ToolRuntimeState> {
        self.runtime.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn restore_jobs(&self, records: Vec<BackgroundJobRecord>) {
        let mut state = self.lock();
        for record in records {
            let job = job_from_storage(&record);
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

    pub(crate) fn job_counts(&self) -> (usize, usize) {
        let state = self.lock();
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

    pub(crate) fn cancel_all_tokens(&self) {
        let state = self.lock();
        for token in state.tool_tokens.values() {
            token.cancel();
        }
    }

    fn job_lookup(&self, job_id: &ToolCallId) -> Option<JobRecord> {
        self.lock().jobs.get(job_id).cloned()
    }

    fn remove_token(&self, call_id: &ToolCallId) {
        self.lock().tool_tokens.remove(call_id);
    }
}

fn job_from_storage(record: &BackgroundJobRecord) -> JobRecord {
    let input: Value = serde_json::from_str(&record.input_json).unwrap_or_else(|_| json!({}));
    let result = record.result().ok().flatten();
    let output = record.output().ok().flatten();
    let error = record.error().ok().flatten();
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

/// ToolHook implementation for temporary fake tools.
pub(crate) struct FakeToolHook {
    shared: FakeToolShared,
}

impl FakeToolHook {
    pub(crate) fn new(shared: FakeToolShared) -> Self {
        Self { shared }
    }
}

pub(crate) fn tool_specs() -> Vec<ToolSpec> {
    vec![
        ToolSpec::new(
            FAKE_ECHO,
            json!({
                "type": "object",
                "properties": {"text": {"type": "string"}},
                "required": ["text"]
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description("Echo deterministic test text"),
        ToolSpec::new(
            LOOKUP,
            json!({
                "type": "object",
                "properties": {"key": {"type": "string"}},
                "required": ["key"]
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description("Look up a deterministic test value"),
        ToolSpec::new(
            FAKE_GATE,
            json!({
                "type": "object",
                "properties": {
                    "gate_id": {"type": "string"},
                    "open": {"type": "boolean"},
                    "fail": {"type": "boolean"}
                }
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description("Controllable blocking test tool"),
        ToolSpec::new(
            FAKE_SHELL,
            json!({
                "type": "object",
                "properties": {
                    "command": {"type": "string"},
                    "workdir": {"type": "string"},
                    "timeout": {"type": "integer", "minimum": 0},
                    "background": {"type": "boolean"}
                },
                "required": ["command"]
            }),
            ToolWaitability::Waitable,
        )
        .with_description("Deterministic fake shell tool"),
        ToolSpec::new(
            FAKE_SUBAGENT,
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
            ToolWaitability::Waitable,
        )
        .with_description("Deterministic fake subagent tool"),
        ToolSpec::new(
            WAIT_TOOL,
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
        .with_description("Wait for one of the current Thread's background jobs"),
    ]
}

impl ToolHook for FakeToolHook {
    fn tool_specs(&self, _thread_id: &ThreadId) -> Vec<ToolSpec> {
        tool_specs()
    }

    fn historical_tool_names(&self, thread_id: &ThreadId) -> Vec<String> {
        self.shared
            .lock()
            .historical_tool_names
            .get(thread_id)
            .map(|names| names.iter().cloned().collect())
            .unwrap_or_default()
    }

    fn start_tool_calls(&self, ctx: ToolStartContext, host: Arc<dyn HookHost>) {
        let mut terminal_wait_groups: BTreeMap<ToolCallId, Vec<ToolStartRequest>> = BTreeMap::new();
        let mut regular_calls = Vec::new();
        for call in ctx.calls {
            if let Some(job_id) =
                terminal_wait_target(&self.shared, host.as_ref(), &ctx.thread_id, &call)
            {
                terminal_wait_groups.entry(job_id).or_default().push(call);
            } else {
                regular_calls.push(call);
            }
        }
        for (job_id, mut calls) in terminal_wait_groups {
            calls.sort_by(|a, b| a.call_id.cmp(&b.call_id));
            let wait_call_ids: Vec<ToolCallId> =
                calls.iter().map(|call| call.call_id.clone()).collect();
            for call in &calls {
                self.shared
                    .lock()
                    .tool_tokens
                    .insert(call.call_id.clone(), CancellationToken::new());
            }
            let shared = self.shared.clone();
            let task_host = Arc::clone(&host);
            let thread_id = ctx.thread_id.clone();
            host.spawn_blocking(
                format!("agos-wait-terminal-{job_id}"),
                Box::new(move || {
                    for call_id in &wait_call_ids {
                        shared.remove_token(call_id);
                    }
                    let Some(thread) = task_host.thread(&thread_id) else {
                        return;
                    };
                    let Some(job) = shared.lock().jobs.get(&job_id).cloned() else {
                        return;
                    };
                    let now = task_host.now();
                    let shared_owned = shared.clone();
                    let _ = thread.commit(move |tx| {
                        consume_terminal_wait_calls_tx(
                            &shared_owned,
                            &wait_call_ids,
                            &job,
                            tx,
                            now,
                        );
                        Ok(())
                    });
                    let _ = thread.schedule_pending_after_send();
                }),
            );
        }
        for call in regular_calls {
            let token = CancellationToken::new();
            self.shared
                .lock()
                .tool_tokens
                .insert(call.call_id.clone(), token.clone());
            let shared = self.shared.clone();
            let task_host = Arc::clone(&host);
            let call_id = call.call_id.clone();
            let bot_id = ctx.bot_id.clone();
            let thread_id = ctx.thread_id.clone();
            host.spawn_blocking(
                format!("agos-tool-{call_id}"),
                Box::new(move || {
                    run_tool_task(shared, task_host, bot_id, thread_id, call, token, false);
                }),
            );
        }
    }

    fn plan_background(
        &self,
        ctx: &BackgroundPlanContext,
        host: &dyn HookHost,
    ) -> Vec<BackgroundToolPlan> {
        let mut state = self.shared.lock();
        let mut jobs: Vec<JobRecord> = state
            .jobs
            .values()
            .filter(|job| {
                job.thread_id == ctx.thread_id
                    && job.status == JobStatus::Running
                    && !job.background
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

    fn on_child_turn_finished(&self, ctx: &ChildTurnFinishedContext, host: &dyn HookHost) {
        let Some(job_id) = self.shared.lock().subagent_jobs.remove(&ctx.thread_id) else {
            return;
        };
        let Some(job) = self.shared.job_lookup(&job_id) else {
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
            &self.shared,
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
        let _ = ctx;
    }

    fn on_timer(
        &self,
        _thread_id: &ThreadId,
        key: &ThreadTimerKey,
        tx: &mut ThreadTxn<'_>,
        host: &dyn HookHost,
    ) {
        match key {
            ThreadTimerKey::Tool { call_id, kind, .. } if kind == TOOL_TIMER_WAIT => {
                handle_wait_timeout_tx(&self.shared, call_id.clone(), tx, host);
            }
            ThreadTimerKey::Tool { call_id, kind, .. } if kind == TOOL_TIMER_JOB => {
                handle_shell_timeout_tx(&self.shared, call_id.clone(), tx, host);
            }
            _ => {}
        }
    }

    fn on_extension_event(
        &self,
        _thread_id: &ThreadId,
        _event: &EventPayload,
        _tx: &mut ThreadTxn<'_>,
        _host: &dyn HookHost,
    ) {
    }
}

/// LifecycleHook implementation for temporary fake Job cleanup.
pub(crate) struct FakeLifecycleHook {
    shared: FakeToolShared,
}

impl FakeLifecycleHook {
    pub(crate) fn new(shared: FakeToolShared) -> Self {
        Self { shared }
    }
}

impl LifecycleHook for FakeLifecycleHook {
    fn on_close_tool(&self, ctx: &CloseToolContext, tx: &mut ThreadTxn<'_>, host: &dyn HookHost) {
        let mut state = self.shared.lock();
        if let Some(entry) = state.wait_entries.remove(&ctx.tool_call.call_id)
            && let Some(key) = entry.timeout_key
        {
            host.cancel_timer(&key);
        }
        if let Some(token) = state.tool_tokens.remove(&ctx.tool_call.call_id) {
            token.cancel();
        }
        let job_id = ctx.tool_call.call_id.clone();
        let Some(job) = state.jobs.get(&job_id).cloned() else {
            return;
        };
        if job.status != JobStatus::Running {
            return;
        }
        let error = ErrorInfo::non_retryable("cancelled", "Job cancelled");
        if let Some(token) = state.tool_tokens.remove(&job_id) {
            token.cancel();
        }
        let timeout_key = tool_timer_key(&ctx.thread_id, &job_id, TOOL_TIMER_JOB);
        host.cancel_timer(&timeout_key);
        state.shell_timeouts.remove(&job_id);
        if let Some(record) = state.jobs.get_mut(&job_id) {
            record.status = JobStatus::Cancelled;
            record.error = Some(error.clone());
            record.completed_at = Some(tx.now());
        }
        if let Some(child) = &job.child_thread_id {
            state.subagent_jobs.remove(child);
        }
        let payload = EventPayload::JobCompleted(JobCompletedPayload {
            job_id: job.job_id.to_string(),
            status: JobCompletedStatusPayload::Cancelled,
            result: None,
            output: None,
            error: Some(error_to_payload(&error)),
            timeout: None,
            notification_suppressed_by_wait: None,
        });
        tx.emit_event(payload);
        let now_ms = tx.now().as_unix_millis();
        tx.scheduler_finish_tool_call(&ctx.tool_call.call_id, now_ms);
    }

    fn on_close_remaining(
        &self,
        ctx: &CloseRemainingContext,
        tx: &mut ThreadTxn<'_>,
        host: &dyn HookHost,
    ) {
        close_remaining_jobs(&self.shared, &ctx.thread_id, tx, host, false);
    }

    fn on_recover_stale_tool(
        &self,
        ctx: &RecoverStaleToolContext,
        tx: &mut ThreadTxn<'_>,
        host: &dyn HookHost,
    ) {
        let mut state = self.shared.lock();
        let job_id = ctx.tool_call.call_id.clone();
        let Some(job) = state.jobs.get(&job_id).cloned() else {
            return;
        };
        if job.status != JobStatus::Running {
            return;
        }
        let error = ErrorInfo::non_retryable("cancelled", "Job cancelled");
        if let Some(record) = state.jobs.get_mut(&job_id) {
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
        if let Some(notification_id) = job.notification_id.clone()
            && job.notification_state == NotificationState::Pending
            && let Some(updated) = state.jobs.get(&job_id).cloned()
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
            if let Some(record) = state.jobs.get_mut(&job_id) {
                record.notification_state = NotificationState::Admitted;
            }
        }
        if let Some(child) = &job.child_thread_id {
            state.subagent_jobs.remove(child);
        }
        let _ = host;
    }

    fn on_recover_remaining(
        &self,
        ctx: &RecoverRemainingContext,
        tx: &mut ThreadTxn<'_>,
        host: &dyn HookHost,
    ) {
        close_remaining_jobs(&self.shared, &ctx.thread_id, tx, host, true);
    }

    fn on_recover_notifications(
        &self,
        ctx: &RecoverNotificationsContext,
        tx: &mut ThreadTxn<'_>,
        host: &dyn HookHost,
    ) {
        let mut state = self.shared.lock();
        let mut jobs: Vec<JobRecord> = state
            .jobs
            .values()
            .filter(|job| {
                job.thread_id == ctx.thread_id
                    && job.status != JobStatus::Running
                    && job.notification_id.is_some()
                    && job.notification_state == NotificationState::Pending
            })
            .cloned()
            .collect();
        jobs.sort_by(|a, b| (a.job_started_seq, &a.job_id).cmp(&(b.job_started_seq, &b.job_id)));
        for job in jobs {
            let Some(notification_id) = job.notification_id.clone() else {
                continue;
            };
            let wake = job.status != JobStatus::Cancelled;
            let restart_cancel = job.status == JobStatus::Cancelled;
            let item = build_job_notification_item(
                &job,
                job.status,
                job.output.as_deref(),
                job.error.as_ref(),
                job.timeout,
                job.result.as_ref(),
                notification_id,
                wake,
                tx.now(),
                restart_cancel,
            );
            if tx.enqueue_inbox(item).is_ok()
                && let Some(record) = state.jobs.get_mut(&job.job_id)
            {
                record.notification_state = NotificationState::Admitted;
            }
        }
        let _ = host;
    }

    fn on_interrupt(&self, ctx: &LifecycleEventContext, host: &dyn HookHost) {
        cleanup_thread_runtime(&self.shared, &ctx.thread_id, host);
    }

    fn on_terminate(&self, ctx: &LifecycleEventContext, host: &dyn HookHost) {
        cleanup_thread_runtime(&self.shared, &ctx.thread_id, host);
    }

    fn on_delete(&self, ctx: &LifecycleEventContext, host: &dyn HookHost) {
        cleanup_thread_runtime(&self.shared, &ctx.thread_id, host);
    }

    fn has_active_extension_work(&self, thread_id: &ThreadId, _host: &dyn HookHost) -> bool {
        self.shared
            .lock()
            .jobs
            .values()
            .any(|job| job.thread_id == *thread_id && job.status == JobStatus::Running)
    }
}

fn cleanup_thread_runtime(shared: &FakeToolShared, thread_id: &ThreadId, host: &dyn HookHost) {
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
        if let Some(timeout) = state.shell_timeouts.remove(&job_id) {
            let _ = timeout;
            host.cancel_timer(&tool_timer_key(thread_id, &job_id, TOOL_TIMER_JOB));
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

fn close_remaining_jobs(
    shared: &FakeToolShared,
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
        host.cancel_timer(&tool_timer_key(&job.thread_id, &job.job_id, TOOL_TIMER_JOB));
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

fn error_to_payload(error: &ErrorInfo) -> ErrorPayload {
    ErrorPayload {
        agos_code: error.agos_code.clone(),
        message: error.message.clone(),
        retryable: false,
    }
}

fn running_result_for_job(job: &JobRecord) -> (Value, String) {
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
fn build_job_notification_item(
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
struct OriginSpec {
    call_id: ToolCallId,
    status: ToolCompletedStatusPayload,
    result: Option<Value>,
    error: Option<ErrorInfo>,
    content: String,
}

#[derive(Clone)]
enum ToolRunOutcome {
    Ok { result: Value, content: String },
    ToolError { error: ErrorInfo, content: String },
    ExecutionFailed { error: ErrorInfo, content: String },
}

fn truncate_output(input: &Value, output: String) -> (String, bool, usize) {
    let limit = input
        .get("max_output")
        .or_else(|| input.get("truncate_to"))
        .and_then(Value::as_u64)
        .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
        .unwrap_or(DEFAULT_ECHO_TRUNCATE);
    let length = output.chars().count();
    if length <= limit {
        return (output, false, length);
    }
    let mut truncated: String = output.chars().take(limit).collect();
    truncated.push_str("\n[output truncated]");
    (truncated, true, length)
}

fn run_fake_lookup_or_echo(tool_name: &str, input: &Value) -> ToolRunOutcome {
    let Some(object) = input.as_object() else {
        let message = format!("{tool_name} input must be a JSON object");
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("invalid_arguments", message.clone()),
            content: message,
        };
    };
    let text = if tool_name == FAKE_ECHO {
        match object.get("text").and_then(Value::as_str) {
            Some(text) => text.to_owned(),
            None => {
                let message = "fake_echo requires a string text argument".to_owned();
                return ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable("invalid_arguments", message.clone()),
                    content: message,
                };
            }
        }
    } else {
        match object.get("key").and_then(Value::as_str) {
            Some(key) => format!("value:{key}"),
            None => {
                let message = "lookup requires a string key argument".to_owned();
                return ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable("invalid_arguments", message.clone()),
                    content: message,
                };
            }
        }
    };
    if tool_name == LOOKUP
        && object
            .get("key")
            .and_then(Value::as_str)
            .is_some_and(|key| key.contains("missing"))
    {
        let message = "lookup key not found".to_owned();
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("not_found", message.clone()),
            content: message,
        };
    }
    if object.get("execution_error").and_then(Value::as_bool) == Some(true)
        || object.get("crash").and_then(Value::as_bool) == Some(true)
        || object.get("panic").and_then(Value::as_bool) == Some(true)
    {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("tool execution failed")
            .to_owned();
        return ToolRunOutcome::ExecutionFailed {
            error: ErrorInfo::non_retryable("tool_execution_failed", message.clone()),
            content: message,
        };
    }
    if let Some(error_flag) = object.get("error")
        && error_flag != &Value::Bool(false)
    {
        let message = error_flag
            .as_str()
            .map(str::to_owned)
            .or_else(|| {
                object
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| format!("{tool_name} tool error"));
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("tool_error", message.clone()),
            content: message,
        };
    }
    if object.get("fail").and_then(Value::as_bool) == Some(true) {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("tool failed")
            .to_owned();
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("tool_error", message.clone()),
            content: message,
        };
    }
    let (content, truncated, original_length) = truncate_output(input, text);
    let result_content = content.clone();
    ToolRunOutcome::Ok {
        result: json!({
            "output": content,
            "content": result_content,
            "truncated": truncated,
            "metadata": {
                "truncated": truncated,
                "original_length": original_length,
            },
        }),
        content,
    }
}

fn run_fake_gate(
    fake: &FakeToolController,
    task: &ToolStartRequest,
    token: &CancellationToken,
) -> ToolRunOutcome {
    let Some(object) = task.input.as_object() else {
        let message = "fake_gate input must be a JSON object".to_owned();
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("invalid_arguments", message.clone()),
            content: message,
        };
    };
    let gate_id = object
        .get("gate_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| task.call_id.to_string());
    if object.get("execution_error").and_then(Value::as_bool) == Some(true)
        || object.get("crash").and_then(Value::as_bool) == Some(true)
    {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("gate execution failed")
            .to_owned();
        return ToolRunOutcome::ExecutionFailed {
            error: ErrorInfo::non_retryable("tool_execution_failed", message.clone()),
            content: message,
        };
    }
    if object.get("fail").and_then(Value::as_bool) == Some(true) {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("gate failed")
            .to_owned();
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("tool_error", message.clone()),
            content: message,
        };
    }
    if object.get("open").and_then(Value::as_bool) != Some(true) {
        let gate = fake.gate(&gate_id);
        match wait_gate(&gate, token) {
            GateWait::Cancelled => {
                return ToolRunOutcome::ExecutionFailed {
                    error: ErrorInfo::non_retryable("cancelled", "gate cancelled"),
                    content: "gate cancelled".to_owned(),
                };
            }
            GateWait::Failed(message) => {
                return ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable("tool_error", message.clone()),
                    content: message,
                };
            }
            GateWait::Released => {}
        }
    }
    let content = format!("gate {gate_id} released");
    ToolRunOutcome::Ok {
        result: json!({"output": content, "gate_id": gate_id}),
        content,
    }
}

fn run_tool_task(
    shared: FakeToolShared,
    host: Arc<dyn HookHost>,
    bot_id: agos_domain::BotId,
    thread_id: ThreadId,
    call: ToolStartRequest,
    token: CancellationToken,
    keep_token: bool,
) {
    let _ = bot_id;
    if token.is_cancelled() {
        shared.remove_token(&call.call_id);
        return;
    }
    let Some(thread) = host.thread(&thread_id) else {
        shared.remove_token(&call.call_id);
        return;
    };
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
    match call.tool_name.as_str() {
        FAKE_ECHO | LOOKUP => {
            let outcome = run_fake_lookup_or_echo(&call.tool_name, &call.input);
            finish_immediate_tool(&shared, &thread, &call, &token, outcome, duration_ms());
        }
        FAKE_GATE => {
            let outcome = run_fake_gate(&shared.fake, &call, &token);
            finish_immediate_tool(&shared, &thread, &call, &token, outcome, duration_ms());
        }
        WAIT_TOOL => {
            handle_wait_tool(&shared, &host, &thread, &call, &token);
        }
        FAKE_SHELL => {
            handle_fake_shell(shared.clone(), host.clone(), thread.clone(), call, token);
        }
        FAKE_SUBAGENT => {
            handle_fake_subagent(shared.clone(), host.clone(), thread.clone(), call, token);
        }
        other => {
            let message = format!("unknown tool: {other}");
            let outcome = ToolRunOutcome::ToolError {
                error: ErrorInfo::non_retryable("unknown_tool", message.clone()),
                content: message,
            };
            finish_immediate_tool(&shared, &thread, &call, &token, outcome, duration_ms());
        }
    }
    if !keep_token {
        // Wait/subagent remove tokens within their handlers; immediate tools finish here.
    }
}

fn finish_immediate_tool(
    shared: &FakeToolShared,
    thread: &Arc<Thread>,
    call: &ToolStartRequest,
    token: &CancellationToken,
    outcome: ToolRunOutcome,
    duration_ms: u64,
) {
    shared.remove_token(&call.call_id);
    if token.is_cancelled() {
        return;
    }
    let result = match outcome {
        ToolRunOutcome::Ok { result, content } => thread.on_tool_result(ToolOutcomeInput {
            call_id: call.call_id.clone(),
            status: ToolCompletedStatusPayload::Ok,
            result: Some(result),
            error: None,
            content,
            duration_ms,
            auto_checkpoint: true,
        }),
        ToolRunOutcome::ToolError { error, content } => thread.on_tool_result(ToolOutcomeInput {
            call_id: call.call_id.clone(),
            status: ToolCompletedStatusPayload::Error,
            result: None,
            error: Some(error),
            content,
            duration_ms,
            auto_checkpoint: true,
        }),
        ToolRunOutcome::ExecutionFailed { error, content } => {
            thread.on_tool_failure(call.call_id.clone(), error, content, duration_ms, true)
        }
    };
    let _ = result;
}

fn terminal_wait_target(
    shared: &FakeToolShared,
    host: &dyn HookHost,
    thread_id: &ThreadId,
    call: &ToolStartRequest,
) -> Option<ToolCallId> {
    if call.tool_name != WAIT_TOOL {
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
    let job = shared.lock().jobs.get(&job_id).cloned()?;
    if job.thread_id != *thread_id || !job.background || job.status == JobStatus::Running {
        return None;
    }
    if let Some(child_id) = &job.child_thread_id {
        let child = host.thread(child_id)?;
        let parent_ok = child.entity().ok().is_some_and(|entity| {
            entity.status() == agos_domain::ThreadStatus::Active
                && entity.parent_thread_id() == Some(thread_id)
        });
        if !parent_ok {
            return None;
        }
    }
    Some(job_id)
}

fn handle_wait_tool(
    shared: &FakeToolShared,
    host: &Arc<dyn HookHost>,
    thread: &Arc<Thread>,
    call: &ToolStartRequest,
    token: &CancellationToken,
) {
    let Some(object) = call.input.as_object() else {
        finish_immediate_tool(
            shared,
            thread,
            call,
            token,
            ToolRunOutcome::ToolError {
                error: ErrorInfo::non_retryable(
                    "invalid_arguments",
                    "wait requires a JSON object input",
                ),
                content: "wait requires a JSON object input".to_owned(),
            },
            0,
        );
        return;
    };
    let Some(raw_job_id) = object.get("job_id").and_then(Value::as_str) else {
        finish_immediate_tool(
            shared,
            thread,
            call,
            token,
            ToolRunOutcome::ToolError {
                error: ErrorInfo::non_retryable(
                    "invalid_arguments",
                    "wait requires a string job_id",
                ),
                content: "wait requires a string job_id".to_owned(),
            },
            0,
        );
        return;
    };
    let job_id = match ToolCallId::parse(raw_job_id) {
        Ok(job_id) => job_id,
        Err(_) => {
            finish_immediate_tool(
                shared,
                thread,
                call,
                token,
                ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable(
                        "wait_unavailable",
                        "wait target is not available",
                    ),
                    content: "wait target is not available".to_owned(),
                },
                0,
            );
            return;
        }
    };
    if object.get("background").and_then(Value::as_bool) == Some(true) {
        finish_immediate_tool(
            shared,
            thread,
            call,
            token,
            ToolRunOutcome::ToolError {
                error: ErrorInfo::non_retryable(
                    "invalid_arguments",
                    "wait cannot run in the background",
                ),
                content: "wait cannot run in the background".to_owned(),
            },
            0,
        );
        return;
    }
    let timeout_ms = match object.get("timeout_ms") {
        None => None,
        Some(value) => match value.as_u64() {
            Some(ms) if ms > 0 => Some(ms),
            _ => {
                finish_immediate_tool(
                    shared,
                    thread,
                    call,
                    token,
                    ToolRunOutcome::ToolError {
                        error: ErrorInfo::non_retryable(
                            "invalid_arguments",
                            "timeout_ms must be a positive integer",
                        ),
                        content: "timeout_ms must be a positive integer".to_owned(),
                    },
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
    let job = shared.lock().jobs.get(&job_id).cloned();
    let Some(job) = job else {
        finish_immediate_tool(
            shared,
            thread,
            call,
            token,
            ToolRunOutcome::ToolError {
                error: ErrorInfo::non_retryable("wait_unavailable", "wait target is not available"),
                content: "wait target is not available".to_owned(),
            },
            0,
        );
        return;
    };
    if job.thread_id != *thread.id() || !job.background {
        finish_immediate_tool(
            shared,
            thread,
            call,
            token,
            ToolRunOutcome::ToolError {
                error: ErrorInfo::non_retryable("wait_unavailable", "wait target is not available"),
                content: "wait target is not available".to_owned(),
            },
            0,
        );
        return;
    }
    if let Some(child_id) = &job.child_thread_id {
        let Some(child) = host.thread(child_id) else {
            finish_immediate_tool(
                shared,
                thread,
                call,
                token,
                ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable(
                        "wait_unavailable",
                        "wait target is not available",
                    ),
                    content: "wait target is not available".to_owned(),
                },
                0,
            );
            return;
        };
        let parent_ok = child.entity().ok().is_some_and(|entity| {
            entity.status() == agos_domain::ThreadStatus::Active
                && entity.parent_thread_id() == Some(thread.id())
        });
        if !parent_ok {
            finish_immediate_tool(
                shared,
                thread,
                call,
                token,
                ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable(
                        "wait_unavailable",
                        "wait target is not available",
                    ),
                    content: "wait target is not available".to_owned(),
                },
                0,
            );
            return;
        }
    }
    let now = host.now();
    if job.status != JobStatus::Running {
        shared.remove_token(&call.call_id);
        let shared_owned = shared.clone();
        let call_id = call.call_id.clone();
        let _ = thread.commit(move |tx| {
            consume_terminal_wait_tx(&shared_owned, &call_id, &job, tx, now);
            Ok(())
        });
        let _ = thread.schedule_pending_after_send();
        return;
    }
    let now_ms = now.as_unix_millis();
    if let Some(child_id) = job.child_thread_id.clone() {
        match thread.add_dependency_wait(&child_id, call.call_id.as_str()) {
            Ok(_) | Err(agos_thread::ThreadError::Unavailable(_)) => {}
            Err(_) => {}
        }
    }
    let timeout_key = timeout_ms.map(|ms| {
        let key = tool_timer_key(thread.id(), &call.call_id, TOOL_TIMER_WAIT);
        host.schedule_timer(key.clone(), now_ms.saturating_add(ms));
        key
    });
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

fn wait_outcome_from_job(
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

fn consume_terminal_wait_tx(
    shared: &FakeToolShared,
    wait_call_id: &ToolCallId,
    job: &JobRecord,
    tx: &mut ThreadTxn<'_>,
    now: Timestamp,
) {
    consume_terminal_wait_calls_tx(shared, std::slice::from_ref(wait_call_id), job, tx, now);
}

fn consume_terminal_wait_calls_tx(
    shared: &FakeToolShared,
    wait_call_ids: &[ToolCallId],
    job: &JobRecord,
    tx: &mut ThreadTxn<'_>,
    now: Timestamp,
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
    let mut state = shared.lock();
    let updated_job = state
        .jobs
        .get(&job.job_id)
        .cloned()
        .unwrap_or_else(|| job.clone());
    if !updated_job.wait_consumed
        && matches!(
            updated_job.notification_state,
            NotificationState::Pending | NotificationState::Admitted
        )
        && updated_job.notification_id.is_some()
    {
        let payload = EventPayload::JobWaitConsumed(JobWaitConsumedPayload {
            job_id: updated_job.job_id.to_string(),
            wait_call_ids: call_ids.iter().map(ToString::to_string).collect(),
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
    if let Some(record) = state.jobs.get_mut(&job.job_id) {
        record.wait_consumed = true;
    }
    for call_id in &call_ids {
        if let Some(entry) = state.wait_entries.remove(call_id)
            && let Some(key) = entry.timeout_key
        {
            let _ = key;
        }
    }
    drop(state);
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

fn handle_wait_timeout_tx(
    shared: &FakeToolShared,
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
    let job = shared.lock().jobs.get(&entry.job_id).cloned();
    let Some(job) = job else {
        shared.lock().wait_entries.remove(&call_id);
        return;
    };
    shared.lock().wait_entries.remove(&call_id);
    if job.status != JobStatus::Running {
        consume_terminal_wait_tx(shared, &call_id, &job, tx, now);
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

#[allow(clippy::too_many_arguments)]
fn complete_job_external(
    shared: &FakeToolShared,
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
    // Cancel timers for wait entries targeting this Job before the lane commit.
    let timer_keys: Vec<ThreadTimerKey> = {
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
fn complete_job_tx(
    shared: &FakeToolShared,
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
    let wait_entries: Vec<WaitEntry> = shared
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
        let mut completions: Vec<ToolOutcomeInput> = wait_entries
            .iter()
            .map(|entry| {
                wait_outcome_from_job(
                    &job.thread_id,
                    &entry.call_id,
                    updated.as_ref().unwrap_or(&job),
                    entry.started_ms,
                    now,
                )
            })
            .collect();
        if let Some(origin) = origin.clone() {
            let is_error = origin.status == ToolCompletedStatusPayload::Error;
            completions.push(ToolOutcomeInput {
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
            let _ = is_error;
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
        let completion = ToolOutcomeInput {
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

fn value_to_json(value: Value) -> agos_domain::JsonValue {
    match value {
        Value::Null => agos_domain::JsonValue::Null,
        Value::Bool(value) => agos_domain::JsonValue::Bool(value),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                agos_domain::JsonValue::Integer(value)
            } else if let Some(value) = number.as_u64() {
                agos_domain::JsonValue::Unsigned(value)
            } else {
                agos_domain::JsonValue::Float(number.as_f64().unwrap_or(0.0))
            }
        }
        Value::String(value) => agos_domain::JsonValue::String(value),
        Value::Array(values) => {
            agos_domain::JsonValue::Array(values.into_iter().map(value_to_json).collect())
        }
        Value::Object(entries) => agos_domain::JsonValue::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key, value_to_json(value)))
                .collect(),
        ),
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

fn finish_tool_error(
    shared: &FakeToolShared,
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

fn handle_fake_shell(
    shared: FakeToolShared,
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
            "fake_shell requires a JSON object input".to_owned(),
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
            "fake_shell requires a string command".to_owned(),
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
        tool_name: FAKE_SHELL.to_owned(),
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
        let output = format!(
            "Command moved to the background (shell ID: {})",
            call.call_id
        );
        let result = json!({
            "status": "running",
            "output": output,
            "truncated": false,
            "shellID": call.call_id.to_string(),
        });
        let job_started_payload = EventPayload::JobStarted(JobStartedPayload {
            job_id: call.call_id.to_string(),
            call_id: call.call_id.to_string(),
            turn_id: call.turn_id.to_string(),
            reply_message_id: call.reply_message_id.to_string(),
            tool_name: FAKE_SHELL.to_owned(),
            job_type: JobTypePayload::Shell,
            description: job.description.clone(),
            input: value_to_json(call.input.clone()),
            background: true,
            notification_id: notification_id.as_ref().map(ToString::to_string),
            child_thread_id: None,
        });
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
                tool_timer_key(thread.id(), &call.call_id, TOOL_TIMER_JOB),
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
    let job_started_payload = EventPayload::JobStarted(JobStartedPayload {
        job_id: call.call_id.to_string(),
        call_id: call.call_id.to_string(),
        turn_id: call.turn_id.to_string(),
        reply_message_id: call.reply_message_id.to_string(),
        tool_name: FAKE_SHELL.to_owned(),
        job_type: JobTypePayload::Shell,
        description: job.description.clone(),
        input: value_to_json(call.input.clone()),
        background: false,
        notification_id: None,
        child_thread_id: None,
    });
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
            tool_timer_key(thread.id(), &call.call_id, TOOL_TIMER_JOB),
            now_ms.saturating_add(ms),
        );
    }
    run_shell_job(shared, host, thread, call, descriptor, token);
}

fn run_shell_job(
    shared: FakeToolShared,
    host: Arc<dyn HookHost>,
    thread: Arc<Thread>,
    call: ToolStartRequest,
    descriptor: ShellDescriptor,
    token: CancellationToken,
) {
    let completion = if descriptor.blocking {
        let gate = shared.fake.gate(&descriptor.gate_key);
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
    shared: &FakeToolShared,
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
    host.cancel_timer(&tool_timer_key(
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

fn handle_shell_timeout_tx(
    shared: &FakeToolShared,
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
    host.cancel_timer(&tool_timer_key(&tx.thread_id(), &job_id, TOOL_TIMER_JOB));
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

fn handle_fake_subagent(
    shared: FakeToolShared,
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
            "fake_subagent requires a JSON object input".to_owned(),
            duration_ms(),
        );
        return;
    };
    let Some(description) = object.get("description").and_then(Value::as_str) else {
        finish_tool_error(
            &shared,
            &thread,
            &call,
            &token,
            "invalid_arguments",
            "fake_subagent requires a string description".to_owned(),
            duration_ms(),
        );
        return;
    };
    let Some(prompt) = object.get("prompt").and_then(Value::as_str) else {
        finish_tool_error(
            &shared,
            &thread,
            &call,
            &token,
            "invalid_arguments",
            "fake_subagent requires a string prompt".to_owned(),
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
    let fork = match object.get("fork") {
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
                finish_tool_error(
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
            finish_tool_error(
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
            entity.status() == agos_domain::ThreadStatus::Active
                && entity.bot_id() == thread.bot_id()
                && entity.parent_thread_id() == Some(thread.id())
        });
        if !ok {
            finish_tool_error(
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
            finish_tool_error(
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
                finish_tool_error(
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
                finish_tool_error(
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
    let now_ms = now.as_unix_millis();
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
        tool_name: FAKE_SUBAGENT.to_owned(),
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
    let job_started_payload = EventPayload::JobStarted(JobStartedPayload {
        job_id: call.call_id.to_string(),
        call_id: call.call_id.to_string(),
        turn_id: call.turn_id.to_string(),
        reply_message_id: call.reply_message_id.to_string(),
        tool_name: FAKE_SUBAGENT.to_owned(),
        job_type: JobTypePayload::Subagent,
        description: Some(description.to_owned()),
        input: value_to_json(call.input.clone()),
        background,
        notification_id: notification_id.as_ref().map(ToString::to_string),
        child_thread_id: Some(child.id().to_string()),
    });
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
        agos_domain::MessageSource::System,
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
    let _ = now_ms;
}

pub(crate) fn converge_cross_boundary_child_jobs(
    shared: &FakeToolShared,
    host: &dyn HookHost,
    affected: &HashSet<ThreadId>,
) {
    let jobs: Vec<JobRecord> = {
        let state = shared.lock();
        let mut jobs: Vec<JobRecord> = state
            .jobs
            .values()
            .filter(|job| {
                job.status == JobStatus::Running
                    && !affected.contains(&job.thread_id)
                    && job
                        .child_thread_id
                        .as_ref()
                        .is_some_and(|child| affected.contains(child))
            })
            .cloned()
            .collect();
        jobs.sort_by(|a, b| (a.job_started_seq, &a.job_id).cmp(&(b.job_started_seq, &b.job_id)));
        jobs
    };
    for job in jobs {
        let Some(parent) = host.thread(&job.thread_id) else {
            continue;
        };
        if parent.status() != agos_domain::ThreadStatus::Active {
            continue;
        }
        let wait_entries: Vec<WaitEntry> = {
            let state = shared.lock();
            state
                .wait_entries
                .values()
                .filter(|entry| entry.job_id == job.job_id)
                .cloned()
                .collect()
        };
        for entry in &wait_entries {
            if let Some(key) = &entry.timeout_key {
                host.cancel_timer(key);
            }
        }
        let shared_clone = shared.clone();
        let job_clone = job.clone();
        let wait_clone = wait_entries;
        let outcome = parent.commit(move |tx| {
            let now = tx.now();
            let now_ms = now.as_unix_millis();
            let error = ErrorInfo::non_retryable("cancelled", "Job cancelled");
            let currently_running = shared_clone
                .lock()
                .jobs
                .get(&job_clone.job_id)
                .is_some_and(|record| record.status == JobStatus::Running);
            if !currently_running {
                return Ok(());
            }
            let suppressed = !wait_clone.is_empty();
            tx.emit_event(EventPayload::JobCompleted(JobCompletedPayload {
                job_id: job_clone.job_id.to_string(),
                status: JobCompletedStatusPayload::Cancelled,
                result: None,
                output: None,
                error: Some(error_to_payload(&error)),
                timeout: None,
                notification_suppressed_by_wait: if suppressed { Some(true) } else { None },
            }));
            {
                let mut state = shared_clone.lock();
                if let Some(record) = state.jobs.get_mut(&job_clone.job_id) {
                    record.status = JobStatus::Cancelled;
                    record.error = Some(error.clone());
                    record.completed_at = Some(now);
                    if suppressed && record.notification_id.is_some() {
                        record.notification_state = NotificationState::ConsumedByWait;
                        record.wait_consumed = true;
                    }
                }
            }
            if suppressed {
                let mut wait_calls = wait_clone.clone();
                wait_calls.sort_by(|a, b| a.call_id.cmp(&b.call_id));
                for entry in wait_calls {
                    {
                        let mut state = shared_clone.lock();
                        state.wait_entries.remove(&entry.call_id);
                        state.tool_tokens.remove(&entry.call_id);
                    }
                    let is_started = tx.tool_call(&entry.call_id).is_some_and(|record| {
                        record.status == agos_domain::ToolCallStatus::Started
                    });
                    if is_started {
                        let outcome = ToolOutcomeInput {
                            call_id: entry.call_id.clone(),
                            status: ToolCompletedStatusPayload::Error,
                            result: None,
                            error: Some(error.clone()),
                            content: "Job cancelled".to_owned(),
                            duration_ms: now_ms.saturating_sub(entry.started_ms),
                            auto_checkpoint: true,
                        };
                        if tx.complete_tool_call(outcome).is_ok() {
                            tx.scheduler_finish_tool_call(&entry.call_id, now_ms);
                        }
                    }
                    if let Some(child) = &entry.child_thread_id {
                        let _ = tx.scheduler_timeout_child_wait(child, entry.call_id.as_str());
                    }
                }
            } else if !job_clone.background {
                if tx
                    .tool_call(&job_clone.call_id)
                    .is_some_and(|record| record.status == agos_domain::ToolCallStatus::Started)
                {
                    tx.fail_tool_event(
                        &job_clone.call_id,
                        ErrorInfo::non_retryable("cancelled", "Tool call cancelled"),
                    )?;
                    tx.finish_failed_tool(&job_clone.call_id, "Tool call cancelled")?;
                    tx.scheduler_finish_tool_call(&job_clone.call_id, now_ms);
                }
            } else {
                let updated = shared_clone.lock().jobs.get(&job_clone.job_id).cloned();
                if let Some(updated) = updated
                    && updated.notification_state == NotificationState::Pending
                    && let Some(notification_id) = updated.notification_id.clone()
                {
                    let item = build_job_notification_item(
                        &updated,
                        JobStatus::Cancelled,
                        None,
                        Some(&error),
                        None,
                        None,
                        notification_id,
                        true,
                        now,
                        false,
                    );
                    if tx.enqueue_inbox(item).is_ok()
                        && let Some(record) = shared_clone.lock().jobs.get_mut(&job_clone.job_id)
                    {
                        record.notification_state = NotificationState::Admitted;
                    }
                }
            }
            {
                let mut state = shared_clone.lock();
                state.tool_tokens.remove(&job_clone.job_id);
                if let Some(child) = &job_clone.child_thread_id {
                    state.subagent_jobs.remove(child);
                }
            }
            Ok(())
        });
        if outcome.is_ok() {
            let _ = parent.schedule_pending_after_send();
        }
    }
}
