//! Tool-side Job, wait, notification, and subagent engine state.
//!
//! Spec: docs/architecture/tools.md

use crate::error;
use agos_domain::{
    BotId, ContentBlock, Delivery, EventPayload, IdGenerator, InboxCancelReason,
    InboxCancelledPayload, InboxItem, ItemType, JobBackgroundedPayload, JobCompletedPayload,
    JobStartedPayload, JobStatus, JobWaitConsumedPayload, JsonValue, MessageId, MessageSource,
    Provenance, TerminalErrorRef, ThreadId, Timestamp, ToolCallId,
};
use agos_model::CancellationToken;
use agos_thread::{RestoredJob, RestoredToolCall, ThreadHost, ToolError, ToolExecution};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

pub use crate::job_types::*;

mod helpers;
use helpers::*;

struct JobEntry {
    info: JobInfo,
    cancel: CancellationToken,
    waiters: BTreeSet<ToolCallId>,
    active_waits: usize,
    notification_wake: bool,
}

struct SubagentEntry {
    info: SubagentInfo,
    waiters: BTreeSet<ToolCallId>,
    active_waits: usize,
}

struct EngineState {
    jobs: BTreeMap<ToolCallId, JobEntry>,
    job_order: Vec<ToolCallId>,
    subagents: BTreeMap<ThreadId, SubagentEntry>,
    notifications: BTreeMap<MessageId, NotificationRecord>,
    emissions: VecDeque<ToolEmission>,
    sink: Option<Arc<dyn ToolEngineSink>>,
    ids: Arc<dyn IdGenerator>,
    retention: RetentionPolicy,
    shutting_down: bool,
}

struct EngineInner {
    state: Mutex<EngineState>,
    cv: Condvar,
    flush_lock: Mutex<()>,
    now_ms: AtomicU64,
}

/// Cloneable handle to the tools Job/wait/subagent engine.
#[derive(Clone)]
pub struct ToolEngine {
    inner: Arc<EngineInner>,
}

impl fmt::Debug for ToolEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.lock();
        f.debug_struct("ToolEngine")
            .field("jobs", &state.jobs.len())
            .field("subagents", &state.subagents.len())
            .field("notifications", &state.notifications.len())
            .finish()
    }
}

impl Default for ToolEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolEngine {
    /// Construct an empty engine with a deterministic fallback id generator.
    pub fn new() -> Self {
        Self::with_ids(Arc::new(agos_domain::DeterministicIdGenerator::new(0)))
    }

    /// Construct an empty engine with an explicit id generator.
    pub fn with_ids(ids: Arc<dyn IdGenerator>) -> Self {
        Self::with_retention(ids, RetentionPolicy::default())
    }

    /// Construct an empty engine with an explicit id generator and retention bounds.
    pub fn with_retention(ids: Arc<dyn IdGenerator>, retention: RetentionPolicy) -> Self {
        Self {
            inner: Arc::new(EngineInner {
                state: Mutex::new(EngineState {
                    jobs: BTreeMap::new(),
                    job_order: Vec::new(),
                    subagents: BTreeMap::new(),
                    notifications: BTreeMap::new(),
                    emissions: VecDeque::new(),
                    sink: None,
                    ids,
                    retention,
                    shutting_down: false,
                }),
                cv: Condvar::new(),
                flush_lock: Mutex::new(()),
                now_ms: AtomicU64::new(0),
            }),
        }
    }

    /// Update bounded retention bounds and immediately prune eligible records.
    pub fn set_retention(&self, retention: RetentionPolicy) -> RetentionReport {
        let mut state = self.lock();
        state.retention = retention;
        prune_locked(&mut state)
    }

    /// Current retention policy bounds.
    pub fn retention(&self) -> RetentionPolicy {
        self.lock().retention
    }

    /// Run one deterministic retention prune pass and report removals.
    pub fn prune_retention(&self) -> RetentionReport {
        let mut state = self.lock();
        prune_locked(&mut state)
    }

    /// Number of retained Jobs, notifications, and subagent children.
    pub fn retained_counts(&self) -> (usize, usize, usize) {
        let state = self.lock();
        (
            state.jobs.len(),
            state.notifications.len(),
            state.subagents.len(),
        )
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, EngineState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Replace the fallback id generator.
    pub fn set_id_generator(&self, ids: Arc<dyn IdGenerator>) {
        self.lock().ids = ids;
    }

    /// Inject the current timestamp used for synthetic notification items.
    pub fn set_now(&self, now: Timestamp) {
        self.inner
            .now_ms
            .store(now.as_unix_millis(), Ordering::SeqCst);
    }

    /// Current injected timestamp.
    pub fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.inner.now_ms.load(Ordering::SeqCst))
    }

    fn timestamp(&self) -> Timestamp {
        self.now()
    }

    /// Install a synchronous ordered sink; existing queued emissions flush to it.
    pub fn set_sink(&self, sink: Arc<dyn ToolEngineSink>) {
        {
            let mut state = self.lock();
            state.sink = Some(sink);
        }
        self.flush();
    }

    /// Remove the sink; subsequent emissions are queued for retrieval.
    pub fn clear_sink(&self) {
        self.lock().sink = None;
    }

    /// Whether a sink is installed.
    pub fn has_sink(&self) -> bool {
        self.lock().sink.is_some()
    }

    fn flush(&self) {
        let _guard = self
            .inner
            .flush_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        loop {
            let next = {
                let mut state = self.lock();
                let Some(sink) = state.sink.clone() else {
                    break;
                };
                state.emissions.pop_front().map(|emission| (sink, emission))
            };
            let Some((sink, emission)) = next else {
                break;
            };
            sink.emit(emission);
        }
    }

    /// Snapshot queued emissions (used when no sink is installed).
    pub fn emissions(&self) -> Vec<ToolEmission> {
        self.lock().emissions.iter().cloned().collect()
    }

    /// Drain queued emissions in order (used when no sink is installed).
    pub fn take_emissions(&self) -> Vec<ToolEmission> {
        self.lock().emissions.drain(..).collect()
    }

    /// Whether the engine was shut down.
    pub fn is_shutting_down(&self) -> bool {
        self.lock().shutting_down
    }

    /// Allocate a message id using `preferred` or the fallback generator.
    pub fn allocate_message_id(&self, preferred: Option<&dyn IdGenerator>) -> MessageId {
        match preferred {
            Some(ids) => ids.next_message_id(),
            None => self.lock().ids.next_message_id(),
        }
    }

    /// Create a Job record and emit `job.started`.
    pub fn create_job(&self, create: JobCreate) -> Result<JobInfo, ToolError> {
        let notification_state = if create.notification_id.is_some() {
            ToolNotificationState::Pending
        } else {
            ToolNotificationState::None
        };
        let info = JobInfo {
            job_id: create.job_id.clone(),
            call_id: create.call_id.clone(),
            bot_id: create.bot_id.clone(),
            thread_id: create.thread_id.clone(),
            turn_id: create.turn_id.clone(),
            reply_message_id: create.reply_message_id.clone(),
            tool_name: create.tool_name.clone(),
            job_type: create.job_type,
            input: create.input.clone(),
            background: create.background,
            status: JobStatus::Running,
            notification_id: create.notification_id.clone(),
            notification_state,
            child_thread_id: create.child_thread_id.clone(),
            execution: None,
            output: None,
            error: None,
            timeout: None,
            notification_suppressed_by_wait: None,
            converted_from_foreground: false,
        };
        let payload = JobStartedPayload {
            job_id: create.job_id.clone(),
            call_id: create.call_id.clone(),
            turn_id: create.turn_id.clone(),
            reply_message_id: create.reply_message_id.clone(),
            tool_name: create.tool_name.clone(),
            job_type: create.job_type,
            input: create.input.clone(),
            background: create.background,
            notification_id: create.notification_id.clone(),
            child_thread_id: create.child_thread_id.clone(),
        };
        {
            let mut state = self.lock();
            if state.jobs.contains_key(&create.job_id) {
                return Err(
                    ToolError::new(format!("job {} already exists", create.job_id))
                        .with_code(error::IDEMPOTENCY_CONFLICT),
                );
            }
            state.jobs.insert(
                create.job_id.clone(),
                JobEntry {
                    info: info.clone(),
                    cancel: CancellationToken::new(),
                    waiters: BTreeSet::new(),
                    active_waits: 0,
                    notification_wake: true,
                },
            );
            state.job_order.push(create.job_id.clone());
            if let Some(child) = &create.child_thread_id
                && let Some(sub) = state.subagents.get_mut(child)
            {
                sub.info.job_id = create.job_id.clone();
                sub.info.notification_id = create.notification_id.clone();
                sub.info.notification_state = notification_state;
            }
            if let Some(notification_id) = &create.notification_id {
                state.notifications.insert(
                    notification_id.clone(),
                    NotificationRecord {
                        job_id: create.job_id.clone(),
                        bot_id: create.bot_id.clone(),
                        thread_id: create.thread_id.clone(),
                        inbox_id: notification_id.clone(),
                        state: ToolNotificationState::Pending,
                        wake: true,
                        item: None,
                    },
                );
            }
            state.emissions.push_back(ToolEmission::Event {
                bot_id: info.bot_id.clone(),
                thread_id: info.thread_id.clone(),
                payload: EventPayload::JobStarted(payload),
            });
            let _ = prune_locked(&mut state);
        }
        self.flush();
        Ok(info)
    }

    /// Cancellation token shared with the running Job handler.
    pub fn cancellation_token(&self, job_id: &ToolCallId) -> Option<CancellationToken> {
        self.lock()
            .jobs
            .get(job_id)
            .map(|entry| entry.cancel.clone())
    }

    /// Attach a child thread id to a running job if not already set.
    pub fn bind_job_child_thread(&self, job_id: &ToolCallId, child: ThreadId) -> bool {
        let mut state = self.lock();
        let Some(entry) = state.jobs.get_mut(job_id) else {
            return false;
        };
        if entry.info.status != JobStatus::Running {
            return false;
        }
        if entry.info.child_thread_id.is_none() {
            entry.info.child_thread_id = Some(child.clone());
            let notification_id = entry.info.notification_id.clone();
            let notification_state = entry.info.notification_state;
            if let Some(sub) = state.subagents.get_mut(&child) {
                sub.info.job_id = job_id.clone();
                sub.info.notification_id = notification_id;
                sub.info.notification_state = notification_state;
            }
        }
        true
    }

    /// Look up one Job snapshot.
    pub fn job(&self, job_id: &ToolCallId) -> Option<JobInfo> {
        self.lock().jobs.get(job_id).map(|entry| entry.info.clone())
    }

    /// Active wait call ids registered on one Job.
    pub fn job_waiters(&self, job_id: &ToolCallId) -> Vec<ToolCallId> {
        self.lock()
            .jobs
            .get(job_id)
            .map(|entry| entry.waiters.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Wait until at least `count` waiters are registered on one Job.
    pub fn wait_for_job_waiters(
        &self,
        job_id: &ToolCallId,
        count: usize,
        timeout: Duration,
    ) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.lock();
        loop {
            let current = state
                .jobs
                .get(job_id)
                .map(|entry| entry.waiters.len())
                .unwrap_or(0);
            if current >= count {
                return true;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, _) = self
                .inner
                .cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            state = guard;
        }
    }

    /// Active wait call ids registered on one subagent child.
    pub fn child_waiters(&self, child_thread_id: &ThreadId) -> Vec<ToolCallId> {
        self.lock()
            .subagents
            .get(child_thread_id)
            .map(|entry| entry.waiters.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Wait until at least `count` waiters are registered on one subagent child.
    pub fn wait_for_child_waiters(
        &self,
        child_thread_id: &ThreadId,
        count: usize,
        timeout: Duration,
    ) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.lock();
        loop {
            let current = state
                .subagents
                .get(child_thread_id)
                .map(|entry| entry.waiters.len())
                .unwrap_or(0);
            if current >= count {
                return true;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, _) = self
                .inner
                .cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            state = guard;
        }
    }

    /// All Jobs in creation order.
    pub fn jobs(&self) -> Vec<JobInfo> {
        let state = self.lock();
        state
            .job_order
            .iter()
            .filter_map(|job_id| state.jobs.get(job_id))
            .map(|entry| entry.info.clone())
            .collect()
    }

    /// Jobs owned by one thread in creation order.
    pub fn jobs_for_thread(&self, thread_id: &ThreadId) -> Vec<JobInfo> {
        self.jobs()
            .into_iter()
            .filter(|job| &job.thread_id == thread_id)
            .collect()
    }

    /// Notification records sorted by inbox id.
    pub fn notifications(&self) -> Vec<NotificationRecord> {
        self.lock().notifications.values().cloned().collect()
    }

    /// Notifications still pending re-enqueue/delivery.
    pub fn pending_notifications(&self) -> Vec<NotificationRecord> {
        self.lock()
            .notifications
            .values()
            .filter(|record| record.state == ToolNotificationState::Pending)
            .cloned()
            .collect()
    }

    /// Notifications addressed to one owner thread.
    pub fn notifications_for_thread(&self, thread_id: &ThreadId) -> Vec<NotificationRecord> {
        self.lock()
            .notifications
            .values()
            .filter(|record| &record.thread_id == thread_id)
            .cloned()
            .collect()
    }

    /// Look up one notification record.
    pub fn notification(&self, inbox_id: &MessageId) -> Option<NotificationRecord> {
        self.lock().notifications.get(inbox_id).cloned()
    }

    fn transition_notification(
        &self,
        inbox_id: &MessageId,
        from: &[ToolNotificationState],
        to: ToolNotificationState,
    ) -> bool {
        let mut state = self.lock();
        let job_id = {
            let Some(record) = state.notifications.get_mut(inbox_id) else {
                return false;
            };
            if !from.contains(&record.state) {
                return false;
            }
            record.state = to;
            record.job_id.clone()
        };
        let child = state.jobs.get_mut(&job_id).and_then(|entry| {
            if entry.info.notification_id.as_ref() == Some(inbox_id) {
                entry.info.notification_state = to;
            }
            entry.info.child_thread_id.clone()
        });
        if let Some(child) = child
            && let Some(sub) = state.subagents.get_mut(&child)
            && sub.info.notification_id.as_ref() == Some(inbox_id)
        {
            sub.info.notification_state = to;
        }
        let _ = prune_locked(&mut state);
        true
    }

    /// Confirm that a pending notification was re-enqueued/admitted by the kernel.
    pub fn mark_notification_admitted(&self, inbox_id: &MessageId) -> bool {
        self.transition_notification(
            inbox_id,
            &[ToolNotificationState::Pending],
            ToolNotificationState::Admitted,
        )
    }

    /// Mark an admitted (or recovered pending) notification as delivered.
    pub fn mark_notification_delivered(&self, inbox_id: &MessageId) -> bool {
        self.transition_notification(
            inbox_id,
            &[
                ToolNotificationState::Pending,
                ToolNotificationState::Admitted,
            ],
            ToolNotificationState::Delivered,
        )
    }

    /// Complete a running Job exactly once; late/duplicate completions are dropped.
    pub fn complete_job(&self, job_id: &ToolCallId, completion: JobCompletion) -> bool {
        let now = self.timestamp();
        let changed = {
            let mut state = self.lock();
            let Some(entry) = state.jobs.get_mut(job_id) else {
                return false;
            };
            if entry.info.status != JobStatus::Running {
                // Late or duplicate terminal result is discarded.
                return false;
            }
            match completion {
                JobCompletion::Completed(execution) => {
                    if execution.is_error {
                        entry.info.status = JobStatus::Error;
                        entry.info.error = Some(ToolError::new(execution.content.clone()));
                    } else {
                        entry.info.status = JobStatus::Completed;
                        entry.info.error = None;
                    }
                    entry.info.output = Some(execution.content.clone());
                    entry.info.execution = Some(execution);
                }
                JobCompletion::Failed(error) => {
                    entry.info.status = JobStatus::Error;
                    entry.info.error = Some(error);
                    entry.info.execution = None;
                    entry.info.output = None;
                }
            }
            finalize_job_locked(&mut state, job_id, now);
            let _ = prune_locked(&mut state);
            true
        };
        if changed {
            self.inner.cv.notify_all();
            self.flush();
        }
        changed
    }

    fn cancel_job_internal(
        &self,
        job_id: &ToolCallId,
        reason: &str,
        wake: bool,
        code: Option<&str>,
    ) -> bool {
        let now = self.timestamp();
        let token;
        let changed = {
            let mut state = self.lock();
            let Some(entry) = state.jobs.get_mut(job_id) else {
                return false;
            };
            if entry.info.status != JobStatus::Running {
                return false;
            }
            if !wake {
                entry.notification_wake = false;
            }
            entry.info.status = JobStatus::Cancelled;
            entry.info.error =
                Some(ToolError::new(reason).with_code(code.unwrap_or(error::CANCELLED).to_owned()));
            entry.info.execution = None;
            entry.info.output = None;
            token = Some(entry.cancel.clone());
            let child = entry.info.child_thread_id.clone();
            if let Some(child) = child
                && let Some(sub) = state.subagents.get_mut(&child)
                && sub.info.status == SubagentStatus::Running
            {
                sub.info.status = SubagentStatus::Cancelled;
                sub.info.error =
                    Some(ToolError::new(reason).with_code(error::CANCELLED.to_owned()));
            }
            finalize_job_locked(&mut state, job_id, now);
            let _ = prune_locked(&mut state);
            true
        };
        if changed {
            if let Some(token) = token {
                token.cancel();
            }
            self.inner.cv.notify_all();
            self.flush();
        }
        changed
    }

    /// Cancel one running Job; terminal jobs are untouched.
    pub fn cancel_job(&self, job_id: &ToolCallId, reason: &str) -> bool {
        self.cancel_job_internal(job_id, reason, true, None)
    }

    /// Cancel all running Jobs owned by `thread_id` (and their subagent children).
    pub fn cancel_thread_jobs(
        &self,
        thread_id: &ThreadId,
        reason: &str,
        wake: bool,
    ) -> Vec<ToolCallId> {
        let job_ids: Vec<ToolCallId> = {
            let state = self.lock();
            state
                .job_order
                .iter()
                .filter(|job_id| {
                    state.jobs.get(*job_id).is_some_and(|entry| {
                        entry.info.thread_id == *thread_id
                            && entry.info.status == JobStatus::Running
                    })
                })
                .cloned()
                .collect()
        };
        let mut cancelled = Vec::new();
        for job_id in job_ids {
            if self.cancel_job_internal(&job_id, reason, wake, None) {
                cancelled.push(job_id);
            }
        }
        // Cancel any leftover running child records owned by the thread.
        {
            let mut state = self.lock();
            for sub in state.subagents.values_mut() {
                if sub.info.parent_thread_id == *thread_id
                    && sub.info.status == SubagentStatus::Running
                {
                    sub.info.status = SubagentStatus::Cancelled;
                    sub.info.error =
                        Some(ToolError::new(reason).with_code(error::CANCELLED.to_owned()));
                }
            }
            let _ = prune_locked(&mut state);
        }
        self.inner.cv.notify_all();
        cancelled
    }

    /// Cancel all running Jobs owned by one Bot.
    pub fn cancel_bot_jobs(&self, bot_id: &BotId, reason: &str, wake: bool) -> Vec<ToolCallId> {
        let job_ids: Vec<ToolCallId> = {
            let state = self.lock();
            state
                .job_order
                .iter()
                .filter(|job_id| {
                    state.jobs.get(*job_id).is_some_and(|entry| {
                        entry.info.bot_id == *bot_id && entry.info.status == JobStatus::Running
                    })
                })
                .cloned()
                .collect()
        };
        let mut cancelled = Vec::new();
        for job_id in job_ids {
            if self.cancel_job_internal(&job_id, reason, wake, None) {
                cancelled.push(job_id);
            }
        }
        cancelled
    }

    /// Convert blocking foreground Jobs of `thread_id` to background observation.
    pub fn background_thread(&self, thread_id: &ThreadId) -> BackgroundOutcome {
        let mut backgrounded = Vec::new();
        {
            let mut state = self.lock();
            let ids = Arc::clone(&state.ids);
            let candidates: Vec<ToolCallId> = state
                .job_order
                .iter()
                .filter(|job_id| {
                    state.jobs.get(*job_id).is_some_and(|entry| {
                        entry.info.thread_id == *thread_id
                            && entry.info.status == JobStatus::Running
                            && !entry.info.background
                    })
                })
                .cloned()
                .collect();
            for job_id in candidates {
                let notification_id = state
                    .jobs
                    .get(&job_id)
                    .and_then(|entry| entry.info.notification_id.clone())
                    .unwrap_or_else(|| ids.next_message_id());
                let (bot_id, thread, child, payload) = {
                    let Some(entry) = state.jobs.get_mut(&job_id) else {
                        continue;
                    };
                    if entry.info.background || entry.info.status != JobStatus::Running {
                        continue;
                    }
                    entry.info.background = true;
                    entry.info.converted_from_foreground = true;
                    entry.info.notification_id = Some(notification_id.clone());
                    entry.info.notification_state = ToolNotificationState::Pending;
                    entry.notification_wake = true;
                    let payload = JobBackgroundedPayload {
                        job_id: job_id.clone(),
                        notification_id: notification_id.clone(),
                    };
                    (
                        entry.info.bot_id.clone(),
                        entry.info.thread_id.clone(),
                        entry.info.child_thread_id.clone(),
                        payload,
                    )
                };
                state.notifications.insert(
                    notification_id.clone(),
                    NotificationRecord {
                        job_id: job_id.clone(),
                        bot_id: bot_id.clone(),
                        thread_id: thread.clone(),
                        inbox_id: notification_id.clone(),
                        state: ToolNotificationState::Pending,
                        wake: true,
                        item: None,
                    },
                );
                if let Some(child) = child
                    && let Some(sub) = state.subagents.get_mut(&child)
                {
                    sub.info.notification_id = Some(notification_id);
                    sub.info.notification_state = ToolNotificationState::Pending;
                }
                state.emissions.push_back(ToolEmission::Event {
                    bot_id,
                    thread_id: thread,
                    payload: EventPayload::JobBackgrounded(payload),
                });
                backgrounded.push(job_id);
            }
        }
        if !backgrounded.is_empty() {
            self.inner.cv.notify_all();
            self.flush();
        }
        BackgroundOutcome { backgrounded }
    }

    pub(crate) fn wait_foreground(&self, job_id: &ToolCallId) -> ForegroundOutcome {
        let mut state = self.lock();
        loop {
            let Some(entry) = state.jobs.get(job_id) else {
                return ForegroundOutcome::Failed(
                    ToolError::new(format!("job {job_id} disappeared"))
                        .with_code(error::JOB_NOT_FOUND),
                );
            };
            if entry.info.converted_from_foreground {
                return ForegroundOutcome::Running;
            }
            match entry.info.status {
                JobStatus::Running => {
                    state = self
                        .inner
                        .cv
                        .wait(state)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                JobStatus::Completed => {
                    return ForegroundOutcome::Completed(
                        entry
                            .info
                            .execution
                            .clone()
                            .unwrap_or_else(|| ToolExecution::ok("")),
                    );
                }
                JobStatus::Error => {
                    if let Some(execution) = entry.info.execution.clone() {
                        return ForegroundOutcome::Completed(execution);
                    }
                    return ForegroundOutcome::Failed(
                        entry
                            .info
                            .error
                            .clone()
                            .unwrap_or_else(|| ToolError::new("job failed")),
                    );
                }
                JobStatus::Cancelled => {
                    return ForegroundOutcome::Failed(entry.info.error.clone().unwrap_or_else(
                        || ToolError::new("job cancelled").with_code(error::CANCELLED),
                    ));
                }
            }
        }
    }

    fn wake_waiters(&self) {
        self.inner.cv.notify_all();
    }

    /// Wait for one own Job terminal result or timeout.
    pub fn wait_job(
        &self,
        owner_thread: &ThreadId,
        wait_call: &ToolCallId,
        job_id: &ToolCallId,
        timeout_ms: Option<u64>,
        cancel: Option<&CancellationToken>,
    ) -> Result<WaitResult, ToolError> {
        let deadline = timeout_ms.map(|ms| Instant::now() + Duration::from_millis(ms));
        if let Some(token) = cancel {
            let engine = self.clone();
            token.on_cancel(move || engine.wake_waiters());
        }
        let mut state = self.lock();
        let Some(entry) = state.jobs.get(job_id) else {
            return Err(
                ToolError::new(format!("job {job_id} not found")).with_code(error::JOB_NOT_FOUND)
            );
        };
        if &entry.info.thread_id != owner_thread {
            return Err(ToolError::new(format!(
                "wait on job {job_id} is not owned by thread {owner_thread}"
            ))
            .with_code(error::WAIT_REJECTED));
        }
        if let Some(entry) = state.jobs.get_mut(job_id) {
            entry.waiters.insert(wait_call.clone());
            entry.active_waits = entry.active_waits.saturating_add(1);
        }
        self.inner.cv.notify_all();
        let result = loop {
            let Some(entry) = state.jobs.get(job_id) else {
                break Err(ToolError::new(format!("job {job_id} not found"))
                    .with_code(error::JOB_NOT_FOUND));
            };
            let terminal = entry.info.status != JobStatus::Running;
            if terminal {
                let info = state
                    .jobs
                    .get(job_id)
                    .map(|entry| entry.info.clone())
                    .expect("checked job");
                let wait_ids: Vec<ToolCallId> = state
                    .jobs
                    .get_mut(job_id)
                    .map(|entry| {
                        let ids = entry.waiters.iter().cloned().collect();
                        entry.waiters.clear();
                        ids
                    })
                    .unwrap_or_default();
                consume_job_notification_locked(&mut state, job_id, &wait_ids);
                break Ok(wait_result_from_job(&info));
            }
            if let Some(token) = cancel
                && token.is_cancelled()
            {
                if let Some(entry) = state.jobs.get_mut(job_id) {
                    entry.waiters.remove(wait_call);
                }
                break Err(ToolError::new("wait cancelled").with_code(error::CANCELLED));
            }
            if let Some(deadline) = deadline {
                let now = Instant::now();
                if now >= deadline {
                    if let Some(entry) = state.jobs.get_mut(job_id) {
                        entry.waiters.remove(wait_call);
                    }
                    break Ok(WaitResult::timeout(None, None).with_job_id(job_id.clone()));
                }
                let remaining = deadline.saturating_duration_since(now);
                let (guard, _) = self
                    .inner
                    .cv
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(PoisonError::into_inner);
                state = guard;
            } else {
                state = self
                    .inner
                    .cv
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        };
        if let Some(entry) = state.jobs.get_mut(job_id) {
            entry.active_waits = entry.active_waits.saturating_sub(1);
        }
        let _ = prune_locked(&mut state);
        drop(state);
        self.flush();
        result
    }

    /// Register a subagent child record (called by prepare before job creation).
    pub fn register_subagent_child(
        &self,
        parent_thread_id: ThreadId,
        bot_id: BotId,
        child_thread_id: ThreadId,
        job_id: ToolCallId,
    ) -> Result<SubagentInfo, ToolError> {
        let mut state = self.lock();
        if state.subagents.contains_key(&child_thread_id) {
            return Err(ToolError::new(format!(
                "subagent child {child_thread_id} already registered"
            ))
            .with_code(error::WAIT_REJECTED));
        }
        let info = SubagentInfo {
            child_thread_id: child_thread_id.clone(),
            parent_thread_id,
            bot_id,
            job_id,
            status: SubagentStatus::Running,
            output: None,
            result: None,
            error: None,
            notification_id: None,
            notification_state: ToolNotificationState::None,
        };
        state.subagents.insert(
            child_thread_id,
            SubagentEntry {
                info: info.clone(),
                waiters: BTreeSet::new(),
                active_waits: 0,
            },
        );
        Ok(info)
    }

    /// Look up one subagent child snapshot.
    pub fn subagent(&self, child_thread_id: &ThreadId) -> Option<SubagentInfo> {
        self.lock()
            .subagents
            .get(child_thread_id)
            .map(|entry| entry.info.clone())
    }

    /// All subagent children sorted by child thread id.
    pub fn subagents(&self) -> Vec<SubagentInfo> {
        self.lock()
            .subagents
            .values()
            .map(|entry| entry.info.clone())
            .collect()
    }

    /// Complete a subagent child once; late/duplicate outcomes are discarded.
    pub fn complete_subagent_child(
        &self,
        child_thread_id: &ThreadId,
        outcome: SubagentOutcome,
    ) -> bool {
        let changed = {
            let mut state = self.lock();
            let Some(entry) = state.subagents.get_mut(child_thread_id) else {
                return false;
            };
            if entry.info.status != SubagentStatus::Running {
                return false;
            }
            match outcome {
                SubagentOutcome::Completed { output, result } => {
                    entry.info.status = SubagentStatus::Completed;
                    entry.info.output = Some(output);
                    entry.info.result = result;
                    entry.info.error = None;
                }
                SubagentOutcome::Failed { error } => {
                    entry.info.status = SubagentStatus::Failed;
                    entry.info.error = Some(error);
                }
                SubagentOutcome::Cancelled { reason } => {
                    entry.info.status = SubagentStatus::Cancelled;
                    entry.info.error =
                        Some(ToolError::new(reason).with_code(error::CANCELLED.to_owned()));
                }
            }
            let _ = prune_locked(&mut state);
            true
        };
        if changed {
            self.inner.cv.notify_all();
        }
        changed
    }

    /// Convenience: complete a subagent child with text output.
    pub fn complete_subagent(&self, child_thread_id: &ThreadId, output: &str) -> bool {
        self.complete_subagent_child(
            child_thread_id,
            SubagentOutcome::Completed {
                output: output.to_owned(),
                result: None,
            },
        )
    }

    /// Convenience: fail a subagent child.
    pub fn fail_subagent(
        &self,
        child_thread_id: &ThreadId,
        code: Option<&str>,
        message: &str,
    ) -> bool {
        let mut error = ToolError::new(message);
        if let Some(code) = code {
            error = error.with_code(code);
        } else {
            error = error.with_code(error::SUBAGENT_FAILED);
        }
        self.complete_subagent_child(child_thread_id, SubagentOutcome::Failed { error })
    }

    /// Cancel a subagent child and its associated running Job.
    pub fn cancel_subagent(&self, child_thread_id: &ThreadId, reason: &str) -> bool {
        let job_id = {
            let mut state = self.lock();
            let Some(entry) = state.subagents.get_mut(child_thread_id) else {
                return false;
            };
            if entry.info.status != SubagentStatus::Running {
                return false;
            }
            entry.info.status = SubagentStatus::Cancelled;
            entry.info.error = Some(ToolError::new(reason).with_code(error::CANCELLED.to_owned()));
            entry.info.job_id.clone()
        };
        let _ = self.cancel_job_internal(&job_id, reason, true, None);
        {
            let mut state = self.lock();
            let _ = prune_locked(&mut state);
        }
        self.inner.cv.notify_all();
        self.flush();
        true
    }

    pub(crate) fn wait_subagent_for_handler(
        &self,
        child_thread_id: &ThreadId,
        cancel: &CancellationToken,
    ) -> Result<ToolExecution, ToolError> {
        let engine = self.clone();
        cancel.on_cancel(move || engine.wake_waiters());
        let mut state = self.lock();
        let Some(entry) = state.subagents.get_mut(child_thread_id) else {
            return Err(
                ToolError::new(format!("subagent child {child_thread_id} missing"))
                    .with_code(error::SUBAGENT_FAILED),
            );
        };
        entry.active_waits = entry.active_waits.saturating_add(1);
        let result = loop {
            let Some(entry) = state.subagents.get(child_thread_id) else {
                break Err(
                    ToolError::new(format!("subagent child {child_thread_id} missing"))
                        .with_code(error::SUBAGENT_FAILED),
                );
            };
            match entry.info.status {
                SubagentStatus::Running => {}
                SubagentStatus::Completed => {
                    break Ok(entry
                        .info
                        .executed()
                        .unwrap_or_else(|| ToolExecution::ok("")));
                }
                SubagentStatus::Failed => {
                    break Err(entry.info.error.clone().unwrap_or_else(|| {
                        ToolError::new("subagent failed").with_code(error::SUBAGENT_FAILED)
                    }));
                }
                SubagentStatus::Cancelled => {
                    break Err(entry.info.error.clone().unwrap_or_else(|| {
                        ToolError::new("subagent cancelled").with_code(error::CANCELLED)
                    }));
                }
            }
            if cancel.is_cancelled() {
                break Err(ToolError::new("subagent cancelled").with_code(error::CANCELLED));
            }
            state = self
                .inner
                .cv
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        };
        if let Some(entry) = state.subagents.get_mut(child_thread_id) {
            entry.active_waits = entry.active_waits.saturating_sub(1);
        }
        let _ = prune_locked(&mut state);
        result
    }

    /// Wait for one own subagent child result with scheduler wait edge handling.
    pub fn wait_child(
        &self,
        owner_thread: &ThreadId,
        wait_call: &ToolCallId,
        child_thread_id: &ThreadId,
        timeout_ms: Option<u64>,
        host: Option<&dyn ThreadHost>,
        cancel: Option<&CancellationToken>,
    ) -> Result<WaitResult, ToolError> {
        {
            let mut state = self.lock();
            let Some(entry) = state.subagents.get_mut(child_thread_id) else {
                return Err(ToolError::new(format!(
                    "wait target {child_thread_id} is not a known subagent child"
                ))
                .with_code(error::WAIT_REJECTED));
            };
            if &entry.info.parent_thread_id != owner_thread {
                return Err(ToolError::new(format!(
                    "thread {owner_thread} is not the creator parent of {child_thread_id}"
                ))
                .with_code(error::WAIT_REJECTED));
            }
            entry.active_waits = entry.active_waits.saturating_add(1);
        }
        let mut attached = false;
        if let Some(host) = host {
            match host.begin_wait(
                owner_thread.clone(),
                child_thread_id.clone(),
                wait_call.clone(),
            ) {
                agos_thread::WaitOutcome::Attached => attached = true,
                agos_thread::WaitOutcome::Rejected { reason } => {
                    let mut state = self.lock();
                    if let Some(entry) = state.subagents.get_mut(child_thread_id) {
                        entry.active_waits = entry.active_waits.saturating_sub(1);
                    }
                    let _ = prune_locked(&mut state);
                    return Err(ToolError::new(format!("wait rejected: {reason}"))
                        .with_code(error::WAIT_REJECTED));
                }
            }
        }
        let deadline = timeout_ms.map(|ms| Instant::now() + Duration::from_millis(ms));
        if let Some(token) = cancel {
            let engine = self.clone();
            token.on_cancel(move || engine.wake_waiters());
        }
        let result = {
            let mut state = self.lock();
            if let Some(entry) = state.subagents.get_mut(child_thread_id) {
                entry.waiters.insert(wait_call.clone());
            }
            self.inner.cv.notify_all();
            let outcome = loop {
                if !state.subagents.contains_key(child_thread_id) {
                    break Err(ToolError::new(format!(
                        "wait target {child_thread_id} is no longer retained"
                    ))
                    .with_code(error::WAIT_REJECTED));
                }
                let child_terminal = state
                    .subagents
                    .get(child_thread_id)
                    .is_some_and(|entry| entry.info.status != SubagentStatus::Running);
                let job_terminal = state
                    .subagents
                    .get(child_thread_id)
                    .map(|entry| entry.info.job_id.clone())
                    .and_then(|job_id| {
                        state
                            .jobs
                            .get(&job_id)
                            .map(|job| job.info.status != JobStatus::Running)
                    })
                    .unwrap_or(true);
                if child_terminal && job_terminal {
                    let info = state
                        .subagents
                        .get(child_thread_id)
                        .map(|entry| entry.info.clone())
                        .expect("checked child");
                    let wait_ids: Vec<ToolCallId> = state
                        .subagents
                        .get_mut(child_thread_id)
                        .map(|entry| {
                            let ids = entry.waiters.iter().cloned().collect();
                            entry.waiters.clear();
                            ids
                        })
                        .unwrap_or_default();
                    consume_job_notification_locked(&mut state, &info.job_id, &wait_ids);
                    break Ok(wait_result_from_subagent(&info));
                }
                if let Some(token) = cancel
                    && token.is_cancelled()
                {
                    if let Some(entry) = state.subagents.get_mut(child_thread_id) {
                        entry.waiters.remove(wait_call);
                    }
                    break Err(ToolError::new("wait cancelled").with_code(error::CANCELLED));
                }
                if let Some(deadline) = deadline {
                    let now = Instant::now();
                    if now >= deadline {
                        if let Some(entry) = state.subagents.get_mut(child_thread_id) {
                            entry.waiters.remove(wait_call);
                        }
                        break Ok(WaitResult::timeout(None, Some(child_thread_id.clone())));
                    }
                    let remaining = deadline.saturating_duration_since(now);
                    let (guard, _) = self
                        .inner
                        .cv
                        .wait_timeout(state, remaining)
                        .unwrap_or_else(PoisonError::into_inner);
                    state = guard;
                } else {
                    state = self
                        .inner
                        .cv
                        .wait(state)
                        .unwrap_or_else(PoisonError::into_inner);
                }
            };
            if let Some(entry) = state.subagents.get_mut(child_thread_id) {
                entry.active_waits = entry.active_waits.saturating_sub(1);
            }
            let _ = prune_locked(&mut state);
            outcome
        };
        if attached && let Some(host) = host {
            host.end_wait(
                owner_thread.clone(),
                child_thread_id.clone(),
                wait_call.clone(),
            );
        }
        self.flush();
        result
    }

    /// Busy coverage counters used by `ExtensionRuntime`.
    pub fn running_jobs(&self) -> usize {
        self.lock()
            .jobs
            .values()
            .filter(|entry| entry.info.status == JobStatus::Running)
            .count()
    }

    /// Running backgrounded Jobs count.
    pub fn backgrounded_jobs(&self) -> usize {
        self.lock()
            .jobs
            .values()
            .filter(|entry| entry.info.status == JobStatus::Running && entry.info.background)
            .count()
    }

    /// Wait until no Jobs or running subagents remain or timeout expires.
    pub fn wait_idle(&self, timeout: Duration) -> agos_thread::IdleStatus {
        let deadline = Instant::now() + timeout;
        let mut state = self.lock();
        loop {
            if state.shutting_down {
                return agos_thread::IdleStatus::ShuttingDown;
            }
            let running_jobs = state
                .jobs
                .values()
                .filter(|entry| entry.info.status == JobStatus::Running)
                .count();
            let running_subagents = state
                .subagents
                .values()
                .filter(|entry| entry.info.status == SubagentStatus::Running)
                .count();
            if running_jobs == 0 && running_subagents == 0 {
                return agos_thread::IdleStatus::Idle;
            }
            let now = Instant::now();
            if now >= deadline {
                return agos_thread::IdleStatus::Timeout;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (guard, _) = self
                .inner
                .cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            state = guard;
        }
    }

    /// Mark shutdown and cancel all running Jobs with `wake=false` notifications.
    pub fn shutdown(&self) -> Vec<ToolCallId> {
        {
            let mut state = self.lock();
            if state.shutting_down {
                return Vec::new();
            }
            state.shutting_down = true;
        }
        let job_ids: Vec<ToolCallId> = {
            let state = self.lock();
            state
                .job_order
                .iter()
                .filter(|job_id| {
                    state
                        .jobs
                        .get(*job_id)
                        .is_some_and(|entry| entry.info.status == JobStatus::Running)
                })
                .cloned()
                .collect()
        };
        let mut cancelled = Vec::new();
        for job_id in job_ids {
            if self.cancel_job_internal(&job_id, "shutdown", false, None) {
                cancelled.push(job_id);
            }
        }
        self.inner.cv.notify_all();
        cancelled
    }

    /// Busy snapshot for `ExtensionRuntime`.
    pub fn busy_snapshot(&self) -> agos_thread::BusySnapshot {
        let state = self.lock();
        let pending = state
            .notifications
            .values()
            .filter(|record| record.state == ToolNotificationState::Pending)
            .count();
        let active = state
            .jobs
            .values()
            .filter(|entry| entry.info.status == JobStatus::Running)
            .count()
            + state
                .subagents
                .values()
                .filter(|entry| entry.info.status == SubagentStatus::Running)
                .count();
        agos_thread::BusySnapshot {
            pending,
            active,
            retiring: 0,
        }
    }

    /// Synchronize recovered Job facts into the engine without rerunning work.
    ///
    /// Imported running Jobs are marked cancelled and terminal Jobs are reused
    /// untouched. No new events are emitted because thread recovery owns the
    /// persisted `job.completed`/notification events (at-most-once).
    pub fn apply_recovery(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
        jobs: &[RestoredJob],
        open_tools: &[RestoredToolCall],
    ) -> crate::recovery::RecoveryReport {
        self.apply_recovery_with_notification_states(
            bot_id,
            thread_id,
            jobs,
            open_tools,
            &BTreeMap::new(),
        )
    }

    /// Apply recovery facts while rebuilding exact notification states.
    ///
    /// `notification_states` maps notification inbox ids to their persisted
    /// tool-side state (for example `Delivered` or `ConsumedByWait`); entries
    /// absent from the map fall back to `notification_active` interpretation.
    /// Imported `Pending` notifications keep a rebuilt wake=false item so the
    /// kernel can re-enqueue them and confirm via `mark_notification_admitted`
    /// or `mark_notification_delivered`.
    pub fn apply_recovery_with_notification_states(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
        jobs: &[RestoredJob],
        open_tools: &[RestoredToolCall],
        notification_states: &BTreeMap<MessageId, ToolNotificationState>,
    ) -> crate::recovery::RecoveryReport {
        let mut plan: crate::recovery::RecoveryReport =
            crate::recovery::plan_tool_recovery(open_tools, jobs).into();
        for notification in &mut plan.notifications {
            notification.thread_id = Some(thread_id.clone());
        }
        let now = self.timestamp();
        {
            let mut state = self.lock();
            for job in jobs {
                if let Some(existing) = state.jobs.get_mut(&job.job_id) {
                    if existing.info.status == JobStatus::Running {
                        existing.info.status = JobStatus::Cancelled;
                        existing.info.error = Some(
                            ToolError::new("cancelled by recovery")
                                .with_code(error::CANCELLED.to_owned()),
                        );
                        existing.info.execution = None;
                    } else {
                        continue;
                    }
                    let notification_state = existing.info.notification_state;
                    let child = existing.info.child_thread_id.clone();
                    if let Some(child) = child
                        && let Some(sub) = state.subagents.get_mut(&child)
                        && sub.info.status == SubagentStatus::Running
                    {
                        sub.info.status = SubagentStatus::Cancelled;
                        sub.info.error = Some(
                            ToolError::new("cancelled by recovery")
                                .with_code(error::CANCELLED.to_owned()),
                        );
                        sub.info.notification_state = notification_state;
                    }
                    continue;
                }
                let (status, error, output) = match job.status {
                    JobStatus::Running => (
                        JobStatus::Cancelled,
                        Some(
                            ToolError::new("cancelled by recovery")
                                .with_code(error::CANCELLED.to_owned()),
                        ),
                        None,
                    ),
                    JobStatus::Completed => (JobStatus::Completed, None, job.output.clone()),
                    JobStatus::Error => (
                        JobStatus::Error,
                        Some(ToolError::new("failed before recovery")),
                        job.output.clone(),
                    ),
                    JobStatus::Cancelled => (
                        JobStatus::Cancelled,
                        Some(
                            ToolError::new("cancelled by recovery")
                                .with_code(error::CANCELLED.to_owned()),
                        ),
                        None,
                    ),
                };
                let notification_state = match &job.notification_id {
                    Some(notification_id) if job.background => {
                        if let Some(explicit) = notification_states.get(notification_id) {
                            *explicit
                        } else if job.notification_active {
                            ToolNotificationState::Pending
                        } else if job.status == JobStatus::Running {
                            ToolNotificationState::Cancelled
                        } else {
                            ToolNotificationState::Delivered
                        }
                    }
                    _ => ToolNotificationState::None,
                };
                let recovered_wake =
                    !matches!(job.status, JobStatus::Running | JobStatus::Cancelled);
                let info = JobInfo {
                    job_id: job.job_id.clone(),
                    call_id: job.call_id.clone(),
                    bot_id: bot_id.clone(),
                    thread_id: thread_id.clone(),
                    turn_id: job.turn_id.clone(),
                    reply_message_id: job.reply_message_id.clone(),
                    tool_name: job.tool_name.clone(),
                    job_type: job.job_type,
                    input: JsonValue::Null,
                    background: job.background,
                    status,
                    notification_id: job.notification_id.clone(),
                    notification_state,
                    child_thread_id: job.child_thread_id.clone(),
                    execution: None,
                    output,
                    error,
                    timeout: None,
                    notification_suppressed_by_wait: Some(
                        job.status == JobStatus::Running && !job.notification_active,
                    )
                    .filter(|value| *value),
                    converted_from_foreground: false,
                };
                state.jobs.insert(
                    job.job_id.clone(),
                    JobEntry {
                        info: info.clone(),
                        cancel: CancellationToken::new(),
                        waiters: BTreeSet::new(),
                        active_waits: 0,
                        notification_wake: false,
                    },
                );
                state.job_order.push(job.job_id.clone());
                if let Some(notification_id) = &job.notification_id {
                    // Explicit degrade: a notification build failure leaves the
                    // recovered record without an item and marked delivered below.
                    let item = if notification_state == ToolNotificationState::Pending {
                        build_notification_item(&info, notification_id, recovered_wake, now).ok()
                    } else {
                        None
                    };
                    let effective_state =
                        if notification_state == ToolNotificationState::Pending && item.is_none() {
                            ToolNotificationState::Delivered
                        } else {
                            notification_state
                        };
                    state.notifications.insert(
                        notification_id.clone(),
                        NotificationRecord {
                            job_id: job.job_id.clone(),
                            bot_id: bot_id.clone(),
                            thread_id: thread_id.clone(),
                            inbox_id: notification_id.clone(),
                            state: effective_state,
                            wake: recovered_wake,
                            item,
                        },
                    );
                }
                if let Some(child) = &job.child_thread_id {
                    let status = match info.status {
                        JobStatus::Completed => SubagentStatus::Completed,
                        JobStatus::Error => SubagentStatus::Failed,
                        JobStatus::Running | JobStatus::Cancelled => SubagentStatus::Cancelled,
                    };
                    state.subagents.insert(
                        child.clone(),
                        SubagentEntry {
                            info: SubagentInfo {
                                child_thread_id: child.clone(),
                                parent_thread_id: thread_id.clone(),
                                bot_id: bot_id.clone(),
                                job_id: job.job_id.clone(),
                                status,
                                output: None,
                                result: None,
                                error: info.error.clone(),
                                notification_id: job.notification_id.clone(),
                                notification_state,
                            },
                            waiters: BTreeSet::new(),
                            active_waits: 0,
                        },
                    );
                }
            }
            let _ = prune_locked(&mut state);
            let _ = now;
        }
        self.inner.cv.notify_all();
        plan
    }
}
