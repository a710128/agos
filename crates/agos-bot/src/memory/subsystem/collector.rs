//! Memory subsystem collector worker: per-Bot serial queue, pending-first
//! dispatch, corrections, backoff, parking, and source-settled ingress.
//!
//! Spec: docs/architecture/memory-retrieval.md

use super::{CoreState, Inner, correction_item, task_instruction_item};
use crate::memory::batch::{Batch, BatchActor, StatePatch};
use crate::memory::collect::{self, COLLECT_TASK_TAG};
use crate::memory::prompts::COLLECT_PROMPT_VERSION;
use crate::memory::queue::{BusySlot, CollectorJob, JobStage, ParkedJob};
use crate::memory::store::{BotStore, MemoryViewHandle, StoreError};
use crate::memory::tools::MemoryTools;
use agos_domain::{
    BotId, CorrectionTaskRef, TaskInstructionKind, TaskTag, ThreadId, ThreadOrigin, Timestamp,
    TurnOutcome, TurnSettled,
};
use agos_thread::{
    Durability, ForkOptions, Ownership, PriorityPolicy, TaskBudgets, TaskOrigin, TaskSpec,
    ToolPolicy,
};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

const COLLECT_MAX_TOOL_STEPS: u32 = 8;
const COLLECT_MAX_MODEL_CALLS: u32 = 16;

impl Inner {
    pub(crate) fn schedule_worker_if_needed(self: &Arc<Self>, bot_id: &BotId) {
        let spawn = {
            let mut state = self.lock_state();
            if state.shutting_down {
                return;
            }
            let Some(slot) = state.bots.get_mut(bot_id) else {
                return;
            };
            if slot.deleted
                || slot.worker_running
                || (slot.jobs.is_empty() && slot.tidy_job.is_none())
            {
                false
            } else {
                slot.worker_running = true;
                state.workers_running += 1;
                true
            }
        };
        if !spawn {
            return;
        }
        let inner = Arc::clone(self);
        let bot = bot_id.clone();
        Self::spawn_async(move || inner.worker_loop(bot));
    }

    fn worker_loop(self: Arc<Self>, bot_id: BotId) {
        loop {
            enum Action {
                Stop,
                Queued(u64),
                Result(u64),
                TidyReady(u64),
                TidyResult(u64),
            }
            let action = {
                let mut state = self.lock_state();
                if state.shutting_down {
                    Action::Stop
                } else if let Some(slot) = state.bots.get_mut(&bot_id) {
                    if slot.deleted {
                        Action::Stop
                    } else if slot
                        .jobs
                        .iter()
                        .any(|job| matches!(job.stage, JobStage::AwaitingTask { .. }))
                    {
                        // Concurrency is one active collector task per Bot.
                        Action::Stop
                    } else {
                        let mut ordered: Vec<(u64, usize)> = slot
                            .jobs
                            .iter()
                            .enumerate()
                            .map(|(index, job)| (job.order, index))
                            .collect();
                        ordered.sort_by_key(|(order, _)| *order);
                        let mut selected = None;
                        for (_, index) in ordered {
                            let job = &slot.jobs[index];
                            let blocked = slot.jobs.iter().any(|other| {
                                other.thread_id == job.thread_id && other.order < job.order
                            });
                            if blocked {
                                continue;
                            }
                            match job.stage {
                                JobStage::Queued => {
                                    selected = Some(Action::Queued(job.id));
                                    break;
                                }
                                JobStage::ResultReady { .. } => {
                                    selected = Some(Action::Result(job.id));
                                    break;
                                }
                                JobStage::Backoff { .. } | JobStage::AwaitingTask { .. } => {}
                            }
                        }
                        if let Some(action) = selected {
                            action
                        } else if slot.jobs.is_empty() {
                            match slot.tidy_job.as_ref().map(|job| (&job.stage, job.id)) {
                                Some((crate::memory::queue::TidyStage::Ready, id)) => {
                                    Action::TidyReady(id)
                                }
                                Some((crate::memory::queue::TidyStage::ResultReady { .. }, id)) => {
                                    Action::TidyResult(id)
                                }
                                _ => Action::Stop,
                            }
                        } else {
                            Action::Stop
                        }
                    }
                } else {
                    Action::Stop
                }
            };
            match action {
                Action::Stop => {
                    let mut state = self.lock_state();
                    if let Some(slot) = state.bots.get_mut(&bot_id) {
                        slot.worker_running = false;
                    }
                    state.workers_running = state.workers_running.saturating_sub(1);
                    self.cv.notify_all();
                    return;
                }
                Action::Queued(job_id) => {
                    self.process_queued_job(&bot_id, job_id);
                }
                Action::Result(job_id) => {
                    self.process_result_job(&bot_id, job_id);
                }
                Action::TidyReady(job_id) => {
                    self.process_tidy_ready(&bot_id, job_id);
                }
                Action::TidyResult(job_id) => {
                    self.process_tidy_result(&bot_id, job_id);
                }
            }
        }
    }

    fn snapshot_job(&self, bot_id: &BotId, job_id: u64) -> Option<SnapshotJob> {
        let state = self.lock_state();
        if state.shutting_down {
            return None;
        }
        let slot = state.bots.get(bot_id)?;
        if slot.deleted {
            return None;
        }
        let job = slot.jobs.iter().find(|job| job.id == job_id)?.clone();
        Some((job, Arc::clone(&slot.store), slot.view.clone()))
    }

    fn process_queued_job(self: &Arc<Self>, bot_id: &BotId, job_id: u64) {
        let Some((mut job, store, _view)) = self.snapshot_job(bot_id, job_id) else {
            return;
        };
        // Resolve manifest roles/outcome from authoritative history.
        if job.manifest.is_none() || job.outcome.is_none() {
            let history = match self.history.thread_history(&job.bot_id, &job.thread_id) {
                Ok(history) => history,
                Err(error) => {
                    self.park_job(bot_id, job_id, format!("history_unavailable: {error}"));
                    return;
                }
            };
            let manifest = match job.manifest.clone() {
                Some(manifest) => manifest,
                None => {
                    let Some(settled) = job.settled.clone() else {
                        self.park_job(bot_id, job_id, "missing_manifest_and_turn".to_owned());
                        return;
                    };
                    let fallback = self.host.ids().next_turn_id();
                    collect::manifest_from_settled(&settled, &history, &job.date, fallback)
                }
            };
            let outcome = match job.outcome {
                Some(outcome) => outcome,
                None => match &job.settled {
                    Some(settled) => settled.outcome,
                    None => collect::derive_outcome(
                        &history,
                        &job.root,
                        &manifest.turn_ids,
                        manifest.reply_message_id.as_ref(),
                    ),
                },
            };
            job.manifest = Some(manifest.clone());
            job.outcome = Some(outcome);
            {
                let mut state = self.lock_state();
                if state.shutting_down {
                    return;
                }
                let Some(slot) = state.bots.get_mut(bot_id) else {
                    return;
                };
                if slot.deleted {
                    return;
                }
                let Some(target) = slot.jobs.iter_mut().find(|item| item.id == job_id) else {
                    return;
                };
                target.manifest = Some(manifest);
                target.outcome = Some(outcome);
            }
        }
        let Some(manifest_base) = job.manifest.clone() else {
            self.park_job(bot_id, job_id, "missing_manifest".to_owned());
            return;
        };
        if job.attempts >= self.config.collector_max_dispatch {
            self.park_job(
                bot_id,
                job_id,
                format!("max_dispatch_exhausted: attempts={}", job.attempts),
            );
            return;
        }
        let new_attempts = job.attempts.saturating_add(1);
        let mut manifest = manifest_base.clone();
        manifest.attempts = new_attempts;
        match self.persist_pending(&store, &manifest) {
            Ok(()) => {}
            Err(message) => {
                self.schedule_job_failure(
                    bot_id,
                    job_id,
                    format!("pending_persist_failed: {message}"),
                );
                return;
            }
        }
        {
            let mut state = self.lock_state();
            if state.shutting_down {
                return;
            }
            let Some(slot) = state.bots.get_mut(bot_id) else {
                return;
            };
            if slot.deleted {
                return;
            }
            let Some(target) = slot.jobs.iter_mut().find(|item| item.id == job_id) else {
                return;
            };
            target.attempts = new_attempts;
            target.manifest = Some(manifest.clone());
            target.persisted = true;
            target.failures = 0;
        }
        let today = self.date_now();
        let instruction = collect::build_instruction(&self.config, &manifest, &today);
        let spec = TaskSpec {
            bot_id: job.bot_id.clone(),
            title: format!("internal/collect {}", manifest.root_turn_id),
            origin: TaskOrigin::ForkFrom {
                source: job.thread_id.clone(),
            },
            options: ForkOptions {
                origin: ThreadOrigin::Automated,
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                priority: PriorityPolicy::LowFloor(200),
                driver: None,
                tool_policy: ToolPolicy::Allow(MemoryTools::read_only_tool_names()),
                task_tag: Some(TaskTag::new(COLLECT_TASK_TAG)),
                budgets: TaskBudgets {
                    max_tool_steps: Some(COLLECT_MAX_TOOL_STEPS),
                    max_model_calls: Some(COLLECT_MAX_MODEL_CALLS),
                    deadline_ms: None,
                },
                // Full task instruction is delivered exactly once by the wake
                // message below; no hint/task-instruction duplicate.
                hint: None,
            },
        };
        // Prefer a previously captured committed fork point when available;
        // live TurnSettled capture conflicts with the unpublished observation
        // preview and falls back to lane ForkFrom (sealed published head).
        let task_result = match job.fork_point.clone() {
            Some(point) => self.host.spawn_task_thread_at(point, spec),
            None => self.host.spawn_task_thread(spec),
        };
        let task_thread = match task_result {
            Ok(task_thread) => task_thread,
            Err(error) => {
                self.schedule_job_failure(bot_id, job_id, format!("task_spawn_failed: {error}"));
                return;
            }
        };
        let registered = {
            let mut state = self.lock_state();
            if state.shutting_down {
                false
            } else if let Some(slot) = state.bots.get_mut(bot_id) {
                if slot.deleted {
                    false
                } else {
                    let job_found = slot.jobs.iter().any(|item| item.id == job_id);
                    if job_found {
                        if let Some(target) = slot.jobs.iter_mut().find(|item| item.id == job_id) {
                            target.task_thread = Some(task_thread.clone());
                            target.stage = JobStage::AwaitingTask {
                                task_thread: task_thread.clone(),
                            };
                            let old = target.busy;
                            target.busy = BusySlot::Active;
                            state.move_busy(old, BusySlot::Active);
                        }
                        state
                            .collect_by_task
                            .insert(task_thread.clone(), (bot_id.clone(), job_id));
                        self.cv.notify_all();
                        true
                    } else {
                        false
                    }
                }
            } else {
                false
            }
        };
        if !registered {
            let _ = self.host.interrupt_thread(&task_thread);
            let _ = self.host.retire_thread(&task_thread);
            return;
        }
        let now = self.host.now();
        let item = match task_instruction_item(
            self.host.ids().next_message_id(),
            TaskInstructionKind::Collect,
            COLLECT_PROMPT_VERSION,
            instruction,
            format!("collect:{}:{}", manifest.root_turn_id, now.as_unix_millis()),
            now,
        ) {
            Ok(item) => item,
            Err(error) => {
                self.fail_collect_task(
                    bot_id,
                    job_id,
                    &task_thread,
                    format!("task_instruction_failed: {error}"),
                );
                return;
            }
        };
        if let Err(error) = self
            .host
            .wake_thread(&task_thread, agos_thread::WakeInput::new(item))
        {
            self.fail_collect_task(
                bot_id,
                job_id,
                &task_thread,
                format!("task_wake_failed: {error}"),
            );
        }
    }

    fn process_result_job(self: &Arc<Self>, bot_id: &BotId, job_id: u64) {
        let Some((job, store, _view)) = self.snapshot_job(bot_id, job_id) else {
            return;
        };
        let JobStage::ResultReady {
            collected,
            task_thread,
        } = job.stage.clone()
        else {
            return;
        };
        let collected = *collected;
        if collected.outcome != TurnOutcome::Completed {
            self.fail_collect_task(
                bot_id,
                job_id,
                &task_thread,
                format!("collector_task_outcome: {:?}", collected.outcome),
            );
            return;
        }
        let history = match self.history.thread_history(&job.bot_id, &task_thread) {
            Ok(history) => history,
            Err(error) => {
                self.fail_collect_task(
                    bot_id,
                    job_id,
                    &task_thread,
                    format!("collector_history_unavailable: {error}"),
                );
                return;
            }
        };
        let reply = crate::memory::recall::final_reply_text(
            &history,
            collected.final_reply_message_id.as_ref(),
        );
        let Some(text) = reply else {
            self.handle_collect_validation_error(
                bot_id,
                job_id,
                &task_thread,
                "collector reply missing text".to_owned(),
            );
            return;
        };
        let Some(manifest) = job.manifest.clone() else {
            self.park_job_with_task(
                bot_id,
                job_id,
                Some(task_thread),
                "missing_manifest".to_owned(),
            );
            return;
        };
        let output = match collect::parse_output(&text, &manifest) {
            Ok(output) => output,
            Err(error) => {
                self.handle_collect_validation_error(bot_id, job_id, &task_thread, error);
                return;
            }
        };
        let outcome = job.outcome.unwrap_or(TurnOutcome::Completed);
        let ts_ms = self.host.now().as_unix_millis();
        enum CommitOutcome {
            Committed,
            Validation(String),
            StoreFailure(String),
        }
        let commit_result = {
            let mut guard = store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.as_mut() {
                None => CommitOutcome::StoreFailure("store_unavailable".to_owned()),
                Some(store) => {
                    let pending: Vec<_> = store
                        .state()
                        .pending
                        .iter()
                        .filter(|item| item.root_turn_id != manifest.root_turn_id)
                        .cloned()
                        .collect();
                    match collect::build_batch(&manifest, output, outcome, ts_ms, pending) {
                        Err(error) => CommitOutcome::Validation(error),
                        Ok(batch) => match store.commit(batch) {
                            Ok(_) => CommitOutcome::Committed,
                            Err(StoreError::Plan(error)) => {
                                CommitOutcome::Validation(error.to_string())
                            }
                            Err(StoreError::DuplicateJournal(_)) => {
                                let pending: Vec<_> = store
                                    .state()
                                    .pending
                                    .iter()
                                    .filter(|item| item.root_turn_id != manifest.root_turn_id)
                                    .cloned()
                                    .collect();
                                let _ = store.commit(Batch::new(BatchActor::Collector).with_state(
                                    StatePatch {
                                        pending: Some(pending),
                                        tidy: None,
                                    },
                                ));
                                CommitOutcome::Committed
                            }
                            Err(error) => CommitOutcome::StoreFailure(error.to_string()),
                        },
                    }
                }
            }
        };
        match commit_result {
            CommitOutcome::Committed => {
                self.finish_collect_job(bot_id, job_id, Some(task_thread));
            }
            CommitOutcome::Validation(error) => {
                self.handle_collect_validation_error(bot_id, job_id, &task_thread, error);
            }
            CommitOutcome::StoreFailure(error) => {
                self.fail_collect_task(
                    bot_id,
                    job_id,
                    &task_thread,
                    format!("commit_failed: {error}"),
                );
            }
        }
    }

    fn finish_collect_job(self: &Arc<Self>, bot_id: &BotId, job_id: u64, task: Option<ThreadId>) {
        let mut busy_slot = None;
        {
            let mut state = self.lock_state();
            if let Some(slot) = state.bots.get_mut(bot_id)
                && let Some(index) = slot.jobs.iter().position(|job| job.id == job_id)
            {
                let job = slot.jobs.remove(index);
                busy_slot = Some(job.busy);
            }
            if let Some(task_id) = &task {
                state.collect_by_task.remove(task_id);
            }
        }
        // Trigger idle tidy scheduling before dropping the busy count so an
        // idle waiter never observes a gap between collector and tidy work.
        self.maybe_start_tidy(bot_id);
        if let Some(task_id) = task {
            if let Some(slot) = busy_slot {
                let mut state = self.lock_state();
                state.dec_busy(slot);
                state.busy_retiring += 1;
                drop(state);
                let _ = self.host.retire_thread(&task_id);
                let mut state = self.lock_state();
                state.busy_retiring = state.busy_retiring.saturating_sub(1);
                self.cv.notify_all();
            } else {
                let _ = self.host.retire_thread(&task_id);
            }
        } else if let Some(slot) = busy_slot {
            let mut state = self.lock_state();
            state.dec_busy(slot);
            self.cv.notify_all();
        } else {
            self.notify();
        }
        self.notify();
    }

    fn handle_collect_validation_error(
        self: &Arc<Self>,
        bot_id: &BotId,
        job_id: u64,
        task_thread: &ThreadId,
        error: String,
    ) {
        let (manifest, corrections, can_correct) = {
            let state = self.lock_state();
            let Some(slot) = state.bots.get(bot_id) else {
                return;
            };
            let Some(job) = slot.jobs.iter().find(|job| job.id == job_id) else {
                return;
            };
            let corrections = job.corrections;
            let can_correct = corrections < self.config.collector_max_corrections;
            (job.manifest.clone(), corrections, can_correct)
        };
        let Some(manifest) = manifest else {
            self.park_job_with_task(
                bot_id,
                job_id,
                Some(task_thread.clone()),
                format!("validation_failed: {error}"),
            );
            return;
        };
        if !can_correct {
            self.park_job_with_task(
                bot_id,
                job_id,
                Some(task_thread.clone()),
                format!("validation_failed_after_corrections: {error}"),
            );
            return;
        }
        {
            let mut state = self.lock_state();
            let Some(slot) = state.bots.get_mut(bot_id) else {
                return;
            };
            if slot.deleted {
                return;
            }
            let Some(job) = slot.jobs.iter_mut().find(|job| job.id == job_id) else {
                return;
            };
            job.corrections = corrections.saturating_add(1);
            job.stage = JobStage::AwaitingTask {
                task_thread: task_thread.clone(),
            };
            self.cv.notify_all();
        }
        let now = self.host.now();
        let item = match correction_item(
            self.host.ids().next_message_id(),
            &error,
            CorrectionTaskRef {
                root_turn_id: manifest.root_turn_id.clone(),
                thread_id: manifest.thread_id.clone(),
                task_tag: Some(TaskTag::new(COLLECT_TASK_TAG)),
            },
            corrections + 1,
            format!("collect:correction:{}:{}", job_id, corrections + 1),
            now,
        ) {
            Ok(item) => item,
            Err(error) => {
                self.park_job_with_task(
                    bot_id,
                    job_id,
                    Some(task_thread.clone()),
                    format!("correction_build_failed: {error}"),
                );
                return;
            }
        };
        if let Err(error) = self
            .host
            .wake_thread(task_thread, agos_thread::WakeInput::new(item))
        {
            self.fail_collect_task(
                bot_id,
                job_id,
                task_thread,
                format!("correction_wake_failed: {error}"),
            );
        }
    }

    pub(super) fn fail_collect_task(
        self: &Arc<Self>,
        bot_id: &BotId,
        job_id: u64,
        task_thread: &ThreadId,
        diagnostic: String,
    ) {
        {
            let mut state = self.lock_state();
            state.collect_by_task.remove(task_thread);
            let Some(slot) = state.bots.get_mut(bot_id) else {
                return;
            };
            if let Some(job) = slot.jobs.iter_mut().find(|job| job.id == job_id) {
                job.task_thread = None;
            }
        }
        let _ = self.host.interrupt_thread(task_thread);
        let _ = self.host.retire_thread(task_thread);
        self.schedule_job_failure(bot_id, job_id, diagnostic);
    }

    fn schedule_job_failure(self: &Arc<Self>, bot_id: &BotId, job_id: u64, diagnostic: String) {
        let mut schedule: Option<(u64, u64)> = None;
        let mut park: Option<String> = None;
        {
            let mut state = self.lock_state();
            state.add_diagnostic(diagnostic.to_string());
            if state.shutting_down {
                return;
            }
            let mut move_busy: Option<(BusySlot, BusySlot)> = None;
            {
                let Some(slot) = state.bots.get_mut(bot_id) else {
                    return;
                };
                if slot.deleted {
                    return;
                }
                let Some(job) = slot.jobs.iter_mut().find(|job| job.id == job_id) else {
                    return;
                };
                job.failures = job.failures.saturating_add(1);
                let should_dispatch = job.attempts < self.config.collector_max_dispatch
                    && job.failures <= self.config.collector_max_dispatch;
                if !should_dispatch {
                    park = Some(diagnostic);
                } else {
                    let exponent = job.failures.saturating_sub(1).min(6);
                    let factor = 1_u64 << exponent;
                    let delay = self
                        .config
                        .collector_backoff_base_ms
                        .saturating_mul(factor)
                        .min(self.config.collector_backoff_max_ms);
                    let retry_at_ms = self.host.now().as_unix_millis().saturating_add(delay);
                    let old = job.busy;
                    job.stage = JobStage::Backoff {
                        retry_at_ms,
                        timer: None,
                    };
                    job.busy = BusySlot::Pending;
                    move_busy = Some((old, BusySlot::Pending));
                    schedule = Some((retry_at_ms, job.id));
                }
            }
            if let Some((from, to)) = move_busy {
                state.move_busy(from, to);
            }
        }
        if let Some(reason) = park {
            self.park_job(bot_id, job_id, reason);
            return;
        }
        if let Some((retry_at_ms, id)) = schedule {
            let weak = Arc::downgrade(self);
            let bid = bot_id.clone();
            let key = self.host.schedule_callback(
                Timestamp::from_unix_millis(retry_at_ms),
                Box::new(move || {
                    if let Some(inner) = weak.upgrade() {
                        inner.on_job_backoff_due(&bid, id);
                    }
                }),
            );
            match key {
                Ok(key) => {
                    let mut state = self.lock_state();
                    if let Some(slot) = state.bots.get_mut(bot_id)
                        && let Some(job) = slot.jobs.iter_mut().find(|job| job.id == id)
                        && let JobStage::Backoff { timer, .. } = &mut job.stage
                    {
                        *timer = Some(key);
                    }
                }
                Err(error) => {
                    self.park_job(bot_id, job_id, format!("timer_schedule_failed: {error}"));
                }
            }
        }
    }

    fn on_job_backoff_due(self: &Arc<Self>, bot_id: &BotId, job_id: u64) {
        let wake = {
            let mut state = self.lock_state();
            if state.shutting_down {
                false
            } else if let Some(slot) = state.bots.get_mut(bot_id) {
                if slot.deleted {
                    false
                } else {
                    match slot.jobs.iter_mut().find(|job| job.id == job_id) {
                        Some(job) => {
                            if matches!(job.stage, JobStage::Backoff { .. }) {
                                job.stage = JobStage::Queued;
                                true
                            } else {
                                false
                            }
                        }
                        None => false,
                    }
                }
            } else {
                false
            }
        };
        if wake {
            self.schedule_worker_if_needed(bot_id);
        }
    }

    fn park_job_with_task(
        self: &Arc<Self>,
        bot_id: &BotId,
        job_id: u64,
        task: Option<ThreadId>,
        diagnostic: String,
    ) {
        self.park_job_internal(bot_id, job_id, diagnostic, task);
    }

    fn park_job(self: &Arc<Self>, bot_id: &BotId, job_id: u64, diagnostic: String) {
        let task = {
            let state = self.lock_state();
            state
                .bots
                .get(bot_id)
                .and_then(|slot| slot.jobs.iter().find(|job| job.id == job_id))
                .and_then(|job| job.task_thread.clone())
        };
        self.park_job_internal(bot_id, job_id, diagnostic, task);
    }

    fn park_job_internal(
        self: &Arc<Self>,
        bot_id: &BotId,
        job_id: u64,
        diagnostic: String,
        task: Option<ThreadId>,
    ) {
        {
            let mut state = self.lock_state();
            state.add_diagnostic(diagnostic.clone());
            let removed = {
                let Some(slot) = state.bots.get_mut(bot_id) else {
                    self.cv.notify_all();
                    return;
                };
                let Some(index) = slot.jobs.iter().position(|job| job.id == job_id) else {
                    self.cv.notify_all();
                    return;
                };
                let job = slot.jobs.remove(index);
                slot.parked.push(ParkedJob {
                    bot_id: bot_id.clone(),
                    root: job.root.clone(),
                    manifest: job.manifest.clone(),
                    diagnostic: diagnostic.clone(),
                });
                (job.busy, job)
            };
            let (busy, job) = removed;
            let _ = job;
            state.dec_busy(busy);
            state.parked += 1;
            if let Some(task_id) = &task {
                state.collect_by_task.remove(task_id);
            }
            self.cv.notify_all();
        }
        if let Some(task) = task {
            let _ = self.host.retire_thread(&task);
        }
        self.notify();
    }

    pub(super) fn persist_pending(
        &self,
        store: &Arc<Mutex<Option<BotStore>>>,
        manifest: &crate::memory::state::PendingManifest,
    ) -> Result<(), String> {
        let mut guard = store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(store) = guard.as_mut() else {
            return Err("store unavailable".to_owned());
        };
        let mut pending = store.state().pending.clone();
        if let Some(existing) = pending
            .iter_mut()
            .find(|item| item.root_turn_id == manifest.root_turn_id)
        {
            *existing = manifest.clone();
        } else {
            pending.push(manifest.clone());
        }
        store
            .commit(Batch::new(BatchActor::Collector).with_state(StatePatch {
                pending: Some(pending),
                tidy: None,
            }))
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    pub(super) fn handle_source_settled(self: &Arc<Self>, settled: &TurnSettled) {
        {
            let mut state = self.lock_state();
            state.turn_snapshots.remove(&settled.root);
            state.recall_results.remove(&settled.root);
            state.recall_seen.remove(&settled.root);
        }
        if settled.origin != ThreadOrigin::User {
            return;
        }
        // Source settlement cancels any embedded retrieval or queue ordering state.
        let mut ingress = false;
        {
            let mut state = self.lock_state();
            if state.shutting_down {
                return;
            }
            let deleted = state
                .bots
                .get(&settled.bot_id)
                .map(|slot| slot.deleted)
                .unwrap_or(true);
            if deleted {
                return;
            }
            let date = self.date_now();
            let (id, order) = state.next_job_ids();
            let job = CollectorJob {
                id,
                order,
                bot_id: settled.bot_id.clone(),
                thread_id: settled.thread_id.clone(),
                root: settled.root.clone(),
                settled: Some(settled.clone()),
                fork_point: self.host.capture_fork_point(&settled.thread_id).ok(),
                manifest: None,
                outcome: Some(settled.outcome),
                date,
                attempts: 0,
                corrections: 0,
                failures: 0,
                stage: JobStage::Queued,
                task_thread: None,
                busy: BusySlot::Pending,
                persisted: false,
            };
            if let Some(slot) = state.bots.get_mut(&settled.bot_id) {
                if slot.deleted
                    || slot
                        .jobs
                        .iter()
                        .any(|existing| existing.root == settled.root)
                    || slot
                        .parked
                        .iter()
                        .any(|existing| existing.root == settled.root)
                {
                    // Idempotent ingress: one collector job per root turn.
                    return;
                }
                slot.jobs.push(job);
                state.busy_pending += 1;
                ingress = true;
                self.cv.notify_all();
            }
        }
        self.cancel_tidy_for_bot(&settled.bot_id, false);
        if ingress {
            self.schedule_worker_if_needed(&settled.bot_id);
        }
    }

    pub(super) fn handle_collect_task_settled(self: &Arc<Self>, settled: &TurnSettled) {
        let task_thread = settled.thread_id.clone();
        let target = {
            let mut state = self.lock_state();
            let Some((bot_id, job_id)) = state.collect_by_task.get(&task_thread).cloned() else {
                return;
            };
            if state.shutting_down {
                return;
            }
            let Some(slot) = state.bots.get_mut(&bot_id) else {
                return;
            };
            if slot.deleted {
                return;
            }
            let Some(job) = slot.jobs.iter_mut().find(|job| job.id == job_id) else {
                return;
            };
            job.stage = JobStage::ResultReady {
                collected: Box::new(settled.clone()),
                task_thread: task_thread.clone(),
            };
            bot_id
        };
        self.schedule_worker_if_needed(&target);
    }
}

type SnapshotJob = (CollectorJob, Arc<Mutex<Option<BotStore>>>, MemoryViewHandle);

pub(in crate::memory) fn clear_bot_collect_tracking(
    state: &mut CoreState,
    bot_id: &BotId,
    extra_tasks: &[ThreadId],
) {
    let mut task_ids: BTreeSet<ThreadId> = state
        .collect_by_task
        .iter()
        .filter(|(_, (bot, _))| bot == bot_id)
        .map(|(task, _)| task.clone())
        .collect();
    task_ids.extend(extra_tasks.iter().cloned());
    state.collect_by_task.retain(|_, (bot, _)| bot != bot_id);
    let _ = task_ids;
}
