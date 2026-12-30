//! Shared tool/Job/wait/subagent runtime and Thread hook implementations.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/kernel.md

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use agos_domain::events::{
    EventPayload, JobCompletedPayload, JobCompletedStatusPayload, ToolCompletedStatusPayload,
};
use agos_domain::{
    BotId, ErrorInfo, JobStatus, NotificationState, ThreadId, ToolCallId, ToolCallStatus,
};
use agos_model::CancellationToken;
use agos_thread::{
    BackgroundPlanContext, BackgroundToolPlan, ChildTurnFinishedContext, CloseRemainingContext,
    CloseToolContext, ContextHook, ExtensionRuntime, ExtensionWorkCounts, HookHost,
    LifecycleEventContext, LifecycleHook, RecoverNotificationsContext, RecoverRemainingContext,
    RecoverStaleToolContext, Thread, ThreadTimerKey, ThreadTxn, ToolHook, ToolOutcomeInput,
    ToolSpec, ToolStartContext, ToolStartRequest,
};
use serde_json::json;

use crate::jobs::{self, JobRecord};
use crate::subagent;
use crate::tools::gate::{Gate, GateController};
use crate::tools::idempotency::{IdempotencyCheck, ToolIdempotencyGuard};
use crate::tools::{ToolInvocation, ToolKind, ToolRegistry, ToolRunOutcome, error_to_payload};
use crate::wait::{self, WaitEntry};

/// Map of active tool cancellation tokens.
#[derive(Default)]
pub(crate) struct RuntimeState {
    pub(crate) jobs: BTreeMap<ToolCallId, JobRecord>,
    pub(crate) wait_entries: BTreeMap<ToolCallId, WaitEntry>,
    pub(crate) subagent_jobs: BTreeMap<ThreadId, ToolCallId>,
    pub(crate) converted_jobs: BTreeSet<ToolCallId>,
    pub(crate) tool_tokens: BTreeMap<ToolCallId, CancellationToken>,
    pub(crate) shell_timeouts: BTreeMap<ToolCallId, u64>,
    pub(crate) next_job_seq: u64,
    pub(crate) historical_tool_names: BTreeMap<ThreadId, BTreeSet<String>>,
}

pub(crate) struct ToolsShared {
    pub(crate) runtime: Mutex<RuntimeState>,
    pub(crate) registry: ToolRegistry,
    pub(crate) guard: Arc<dyn ToolIdempotencyGuard>,
    pub(crate) gates: Arc<GateController>,
}

/// Shared tool extension runtime injected into Thread hooks.
#[derive(Clone)]
pub struct ToolRuntime {
    pub(crate) shared: Arc<ToolsShared>,
}

impl ToolRuntime {
    /// Construct a runtime with an explicit registry and idempotency guard.
    pub fn new(registry: ToolRegistry, guard: Arc<dyn ToolIdempotencyGuard>) -> Self {
        Self::with_gates(registry, guard, Arc::new(GateController::new()))
    }

    pub(crate) fn with_gates(
        registry: ToolRegistry,
        guard: Arc<dyn ToolIdempotencyGuard>,
        gates: Arc<GateController>,
    ) -> Self {
        Self {
            shared: Arc::new(ToolsShared {
                runtime: Mutex::new(RuntimeState::default()),
                registry,
                guard,
                gates,
            }),
        }
    }

    /// Tool registry accessor.
    pub fn registry(&self) -> &ToolRegistry {
        &self.shared.registry
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, RuntimeState> {
        self.shared
            .runtime
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn remove_token(&self, call_id: &ToolCallId) {
        self.lock().tool_tokens.remove(call_id);
    }

    pub(crate) fn gate(&self, key: &str) -> Arc<Gate> {
        self.shared.gates.gate(key)
    }

    /// Restore persisted Job ledger rows into the runtime.
    pub fn restore_jobs(&self, records: Vec<jobs::JobLedgerRecord>) {
        jobs::restore_jobs(self, records);
    }

    /// Current running background / converted background Job counts.
    pub fn job_counts(&self) -> (usize, usize) {
        jobs::job_counts(self)
    }

    /// Cancel all in-flight tool tokens (runtime shutdown).
    pub fn cancel_all_tokens(&self) {
        let state = self.lock();
        for token in state.tool_tokens.values() {
            token.cancel();
        }
    }

    /// Build the `ToolHook` implementation wired to this runtime.
    pub fn tool_hook(&self) -> Arc<dyn ToolHook> {
        Arc::new(ToolsToolHook {
            shared: self.clone(),
        })
    }

    /// Build the `LifecycleHook` implementation wired to this runtime.
    pub fn lifecycle_hook(&self) -> Arc<dyn LifecycleHook> {
        Arc::new(ToolsLifecycleHook {
            shared: self.clone(),
        })
    }

    /// Build the fork/compact `ContextHook` extension placeholder wired to this runtime.
    pub fn context_hook(&self) -> Arc<dyn ContextHook> {
        Arc::new(ToolsContextHook {
            shared: self.clone(),
        })
    }

    /// Compute the active background Job snapshot using the current registry
    /// waitability and the read-only extension ledger port.
    pub fn active_job_snapshot(
        &self,
        host: &dyn HookHost,
        thread_id: &ThreadId,
    ) -> Vec<jobs::ActiveJobSnapshot> {
        jobs::active_job_snapshot(self, host, thread_id)
    }

    /// Converge parent Jobs whose child Thread was closed by another lifecycle
    /// operation (child-only interrupt/terminate/delete).
    pub fn converge_cross_boundary_child_jobs(
        &self,
        host: &dyn HookHost,
        affected: &HashSet<ThreadId>,
    ) {
        let jobs: Vec<JobRecord> = {
            let state = self.lock();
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
            jobs.sort_by(|a, b| {
                (a.job_started_seq, &a.job_id).cmp(&(b.job_started_seq, &b.job_id))
            });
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
                let state = self.lock();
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
            let shared_clone = self.clone();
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
                        let is_started = tx
                            .tool_call(&entry.call_id)
                            .is_some_and(|record| record.status == ToolCallStatus::Started);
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
                        .is_some_and(|record| record.status == ToolCallStatus::Started)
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
                        let item = jobs::build_job_notification_item(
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
                            && let Some(record) =
                                shared_clone.lock().jobs.get_mut(&job_clone.job_id)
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
}

impl ExtensionRuntime for ToolRuntime {
    fn restore_thread(&self, thread_id: &ThreadId, host: &dyn HookHost) {
        jobs::restore_thread_jobs(self, host, thread_id);
    }

    fn work_counts(&self) -> ExtensionWorkCounts {
        let (running, backgrounded) = self.job_counts();
        ExtensionWorkCounts {
            running,
            backgrounded,
        }
    }

    fn converge_closed_threads(&self, host: &dyn HookHost, affected: &HashSet<ThreadId>) {
        self.converge_cross_boundary_child_jobs(host, affected);
    }

    fn shutdown(&self) {
        self.cancel_all_tokens();
    }
}

/// Fork/compact context hook extension placeholder backed by [`ToolRuntime`].
///
/// M2 does not implement compaction; fork hints are emitted by Thread with
/// referenced background job facts. The placeholder keeps the extension hook
/// boundary wired for M3 compaction snapshots.
pub struct ToolsContextHook {
    shared: ToolRuntime,
}

impl ToolsContextHook {
    /// Construct a context hook from a runtime.
    pub fn new(runtime: ToolRuntime) -> Self {
        Self { shared: runtime }
    }

    /// Access the wrapped runtime.
    pub fn runtime(&self) -> &ToolRuntime {
        &self.shared
    }
}

impl ContextHook for ToolsContextHook {}

/// `ToolHook` implementation backed by a [`ToolRuntime`].
pub struct ToolsToolHook {
    shared: ToolRuntime,
}

impl ToolsToolHook {
    /// Construct a tool hook from a runtime.
    pub fn new(runtime: ToolRuntime) -> Self {
        Self { shared: runtime }
    }
}

impl ToolHook for ToolsToolHook {
    fn tool_specs(&self, _thread_id: &ThreadId) -> Vec<ToolSpec> {
        self.shared.registry().specs()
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
                wait::terminal_wait_target(&self.shared, host.as_ref(), &ctx.thread_id, &call)
            {
                terminal_wait_groups.entry(job_id).or_default().push(call);
            } else {
                regular_calls.push(call);
            }
        }
        // Terminal-wait fast path intentionally does not consult
        // `guard_cached_outcome`: each model call has a fresh call_id /
        // idempotency_key and this path only consumes an existing terminal
        // Job result without executing the tool or side effects.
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
                    let Some(job) =
                        jobs::lookup_job(&shared, task_host.as_ref(), &thread_id, &job_id)
                    else {
                        return;
                    };
                    let now = task_host.now();
                    let shared_owned = shared.clone();
                    let host_owned = Arc::clone(&task_host);
                    let _ = thread.commit(move |tx| {
                        wait::consume_terminal_wait_calls_tx(
                            &shared_owned,
                            &wait_call_ids,
                            &job,
                            tx,
                            now,
                            host_owned.as_ref(),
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
                    run_tool_task(shared, task_host, bot_id, thread_id, call, token);
                }),
            );
        }
    }

    fn plan_background(
        &self,
        ctx: &BackgroundPlanContext,
        host: &dyn HookHost,
    ) -> Vec<BackgroundToolPlan> {
        jobs::plan_background(&self.shared, ctx, host)
    }

    fn on_child_turn_finished(&self, ctx: &ChildTurnFinishedContext, host: &dyn HookHost) {
        subagent::on_child_turn_finished(&self.shared, ctx, host);
    }

    fn on_timer(
        &self,
        _thread_id: &ThreadId,
        key: &ThreadTimerKey,
        tx: &mut ThreadTxn<'_>,
        host: &dyn HookHost,
    ) {
        match key {
            ThreadTimerKey::Tool { call_id, kind, .. } if kind == wait::TOOL_TIMER_WAIT => {
                wait::handle_wait_timeout_tx(&self.shared, call_id.clone(), tx, host);
            }
            ThreadTimerKey::Tool { call_id, kind, .. } if kind == jobs::TOOL_TIMER_JOB => {
                jobs::shell::handle_shell_timeout_tx(&self.shared, call_id.clone(), tx, host);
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

/// `LifecycleHook` implementation backed by a [`ToolRuntime`].
pub struct ToolsLifecycleHook {
    shared: ToolRuntime,
}

impl ToolsLifecycleHook {
    /// Construct a lifecycle hook from a runtime.
    pub fn new(runtime: ToolRuntime) -> Self {
        Self { shared: runtime }
    }
}

impl LifecycleHook for ToolsLifecycleHook {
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
        let timeout_key = jobs::shell::job_timer_key(&ctx.thread_id, &job_id, jobs::TOOL_TIMER_JOB);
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
        jobs::close_remaining_jobs(&self.shared, &ctx.thread_id, tx, host, false);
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
            let item = jobs::build_job_notification_item(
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
        jobs::close_remaining_jobs(&self.shared, &ctx.thread_id, tx, host, true);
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
            let item = jobs::build_job_notification_item(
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
        jobs::cleanup_thread_runtime(&self.shared, &ctx.thread_id, host);
    }

    fn on_terminate(&self, ctx: &LifecycleEventContext, host: &dyn HookHost) {
        jobs::cleanup_thread_runtime(&self.shared, &ctx.thread_id, host);
    }

    fn on_delete(&self, ctx: &LifecycleEventContext, host: &dyn HookHost) {
        jobs::cleanup_thread_runtime(&self.shared, &ctx.thread_id, host);
    }

    fn has_active_extension_work(&self, thread_id: &ThreadId, _host: &dyn HookHost) -> bool {
        self.shared
            .lock()
            .jobs
            .values()
            .any(|job| job.thread_id == *thread_id && job.status == JobStatus::Running)
    }
}

fn run_tool_task(
    shared: ToolRuntime,
    host: Arc<dyn HookHost>,
    bot_id: BotId,
    thread_id: ThreadId,
    call: ToolStartRequest,
    token: CancellationToken,
) {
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
    if let Some(cached) = guard_cached_outcome(&shared, &bot_id, &call) {
        finish_immediate_tool(&shared, &thread, &call, &token, cached, duration_ms());
        return;
    }
    match shared.registry().kind(&call.tool_name) {
        Some(ToolKind::Simple) => {
            let outcome = if let Some(invoker) = shared.registry().invoker(&call.tool_name) {
                let invocation = ToolInvocation {
                    call_id: call.call_id.clone(),
                    bot_id,
                    thread_id: thread_id.clone(),
                    tool_name: call.tool_name.clone(),
                    input: call.input.clone(),
                    cancellation: token.clone(),
                };
                invoker.invoke(&invocation).into()
            } else {
                ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable("unknown_tool", "unknown tool"),
                    content: "unknown tool".to_owned(),
                }
            };
            finish_immediate_tool(&shared, &thread, &call, &token, outcome, duration_ms());
        }
        Some(ToolKind::Wait) => {
            wait::handle_wait_tool(&shared, &host, &thread, &call, &token);
        }
        Some(ToolKind::Shell) => {
            jobs::shell::handle_shell_tool(
                shared.clone(),
                host.clone(),
                thread.clone(),
                call,
                token,
            );
        }
        Some(ToolKind::Subagent) => {
            subagent::handle_subagent_tool(
                shared.clone(),
                host.clone(),
                thread.clone(),
                call,
                token,
            );
        }
        None => {
            let message = format!("unknown tool: {}", call.tool_name);
            let outcome = ToolRunOutcome::ToolError {
                error: ErrorInfo::non_retryable("unknown_tool", message.clone()),
                content: message,
            };
            finish_immediate_tool(&shared, &thread, &call, &token, outcome, duration_ms());
        }
    }
}

fn guard_cached_outcome(
    shared: &ToolRuntime,
    bot_id: &BotId,
    call: &ToolStartRequest,
) -> Option<ToolRunOutcome> {
    let check = shared.shared.guard.prepare(
        &call.call_id,
        bot_id,
        &call.idempotency_key,
        &call.tool_name,
        &call.input,
    );
    match check {
        IdempotencyCheck::Fresh => None,
        IdempotencyCheck::Conflict(message) => Some(ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("idempotency_conflict", message.clone()),
            content: message,
        }),
        IdempotencyCheck::Cached(record) => {
            if record.status == ToolCallStatus::Failed {
                let error = record
                    .error
                    .unwrap_or_else(|| ErrorInfo::non_retryable("cancelled", "tool call failed"));
                Some(ToolRunOutcome::ExecutionFailed {
                    content: error.message.clone(),
                    error,
                })
            } else if let Some(error) = record.error {
                let content = error.message.clone();
                Some(ToolRunOutcome::ToolError { error, content })
            } else {
                let result = record.result.unwrap_or_else(|| json!({}));
                let content = result
                    .get("output")
                    .or_else(|| result.get("content"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| result.to_string());
                Some(ToolRunOutcome::Ok { result, content })
            }
        }
    }
}

pub(crate) fn finish_immediate_tool(
    shared: &ToolRuntime,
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

/// Test-support constructor hook re-exported for the fake module.
#[cfg(feature = "test-support")]
pub(crate) fn fake_runtime(
    registry: ToolRegistry,
    guard: Arc<dyn ToolIdempotencyGuard>,
    controller: &crate::fake::FakeToolController,
) -> ToolRuntime {
    ToolRuntime::with_gates(registry, guard, controller.gate_controller())
}
