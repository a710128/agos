//! Tidy execution runtime: scheduling timers, unit tasks, commits, cancellation,
//! correction/backoff/park, and watermark advancement.
//!
//! Spec: docs/architecture/memory-retrieval.md

use crate::memory::batch::{Batch, BatchActor, StatePatch, mechanical_shard_ops};
use crate::memory::journal;
use crate::memory::queue::{BusySlot, ParkedTidy, TIDY_TASK_TAG, TidyJob, TidyStage};
use crate::memory::recall::final_reply_text;
use crate::memory::state::{TidyRun, TidyState, TidyUnit};
use crate::memory::store::BotStore;
use crate::memory::subsystem::Inner;
use crate::memory::tidy::{
    build_instruction, build_unit_context, correction_instruction, local_date_for,
    next_local_day_ms, next_tidy_check_ms, next_unit, parse_output, previous_date,
    snapshot_max_id_from_next_ids, tidy_budgets, tidy_due,
};
use agos_domain::{
    BotId, ContentBlock, Delivery, InboxItem, ItemType, MessageSource, Provenance, TaskTag,
    ThreadId, ThreadOrigin, Timestamp, TurnOutcome, TurnSettled,
};
use agos_thread::{
    Durability, ForkOptions, Ownership, PriorityPolicy, ProjectionScope, TaskAnchor, TaskOrigin,
    TaskSpec, TaskWindow, ToolPolicy, WakeInput,
};
use std::sync::{Arc, Mutex};

type SnapshotTidyJob = (
    TidyJob,
    Arc<Mutex<Option<BotStore>>>,
    crate::memory::store::MemoryViewHandle,
);

impl Inner {
    pub(super) fn schedule_tidy_check(self: &Arc<Self>, bot_id: &BotId) {
        self.maybe_start_tidy(bot_id);
    }

    fn bot_is_deleted_locked(
        &self,
        state: &crate::memory::subsystem::CoreState,
        bot_id: &BotId,
    ) -> bool {
        state
            .bots
            .get(bot_id)
            .map(|slot| slot.deleted)
            .unwrap_or(true)
    }

    pub(super) fn maybe_start_tidy(self: &Arc<Self>, bot_id: &BotId) {
        let config = self.config.clone();
        let now_ms = self.host.now().as_unix_millis();
        let today = local_date_for(now_ms, &config);
        let store = {
            let state = self.lock_state();
            if state.shutting_down || self.bot_is_deleted_locked(&state, bot_id) {
                return;
            }
            let Some(slot) = state.bots.get(bot_id) else {
                return;
            };
            if !slot.jobs.is_empty() || slot.tidy_job.is_some() {
                return;
            }
            if state
                .recall
                .values()
                .any(|attempt| &attempt.bot_id == bot_id)
            {
                return;
            }
            Arc::clone(&slot.store)
        };
        let (tidy_state, pending_empty) = {
            let guard = store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.as_ref() {
                Some(store) => (store.state().tidy.clone(), store.state().pending.is_empty()),
                None => return,
            }
        };
        if !pending_empty {
            return;
        }
        // Determine due condition and target date.
        let due;
        let mut target_date = previous_date(&today).unwrap_or_else(|| today.clone());
        let mut suppress = false;
        let mut next_at = next_tidy_check_ms(now_ms, &config);
        {
            let mut state = self.lock_state();
            if state.shutting_down || self.bot_is_deleted_locked(&state, bot_id) {
                return;
            }
            if let Some(parked) = state
                .bots
                .get(bot_id)
                .and_then(|slot| slot.tidy_parked.clone())
                && parked.parked_on != today
            {
                if let Some(slot) = state.bots.get_mut(bot_id) {
                    slot.tidy_parked = None;
                }
                state.parked = state.parked.saturating_sub(1);
            }
            let Some(slot) = state.bots.get(bot_id) else {
                return;
            };
            if let Some(run) = &tidy_state.run {
                target_date = run.target_date.clone();
                due = run.target_date.as_str() < today.as_str();
                if !due {
                    next_at = next_tidy_check_ms(now_ms, &config);
                }
            } else {
                due = tidy_due(now_ms, &config, &tidy_state, true);
                if due {
                    target_date = previous_date(&today).unwrap_or_else(|| today.clone());
                }
            }
            if due
                && let Some(parked) = &slot.tidy_parked
                && parked.target_date == target_date
                && parked.parked_on == today
            {
                suppress = true;
                next_at = next_local_day_ms(now_ms, &config);
            }
            if due && !suppress {
                let (id, _order) = state.next_job_ids();
                let busy = BusySlot::Pending;
                state.busy_pending += 1;
                if let Some(slot) = state.bots.get_mut(bot_id) {
                    slot.tidy_job = Some(TidyJob {
                        id,
                        bot_id: bot_id.clone(),
                        stage: TidyStage::Ready,
                        busy,
                        corrections: 0,
                        failures: 0,
                        task_thread: None,
                        run: None,
                        active_phase: None,
                        active_unit: None,
                        active_unit_seq: 0,
                        page_snapshot: None,
                    });
                }
                self.cv.notify_all();
            }
        }
        if due && !suppress {
            self.arm_tidy_timer(bot_id, None);
            self.schedule_worker_if_needed(bot_id);
        } else {
            self.arm_tidy_timer(bot_id, Some(next_at));
        }
    }

    fn arm_tidy_timer(self: &Arc<Self>, bot_id: &BotId, at_ms: Option<u64>) {
        let (old_timer, seq) = {
            let mut state = self.lock_state();
            if state.shutting_down || self.bot_is_deleted_locked(&state, bot_id) {
                return;
            }
            let Some(slot) = state.bots.get_mut(bot_id) else {
                return;
            };
            let old_timer = slot.tidy_timer.take();
            slot.tidy_timer_seq = slot.tidy_timer_seq.wrapping_add(1);
            let seq = slot.tidy_timer_seq;
            if at_ms.is_none() {
                self.cv.notify_all();
            }
            (old_timer, seq)
        };
        if let Some(key) = old_timer {
            let _ = self.host.cancel_callback(key);
        }
        let Some(at_ms) = at_ms else {
            return;
        };
        let weak = Arc::downgrade(self);
        let bid = bot_id.clone();
        let at = Timestamp::from_unix_millis(at_ms);
        match self.host.schedule_callback(
            at,
            Box::new(move || {
                if let Some(inner) = weak.upgrade() {
                    inner.on_tidy_timer(&bid, seq);
                }
            }),
        ) {
            Ok(key) => {
                let mut state = self.lock_state();
                if let Some(slot) = state.bots.get_mut(bot_id)
                    && slot.tidy_timer_seq == seq
                {
                    slot.tidy_timer = Some(key);
                } else {
                    drop(state);
                    let _ = self.host.cancel_callback(key);
                }
            }
            Err(error) => {
                let mut state = self.lock_state();
                state.add_diagnostic(format!("tidy_timer_schedule_failed: {error}"));
            }
        }
    }

    fn on_tidy_timer(self: &Arc<Self>, bot_id: &BotId, seq: u64) {
        {
            let mut state = self.lock_state();
            if state.shutting_down || self.bot_is_deleted_locked(&state, bot_id) {
                return;
            }
            let Some(slot) = state.bots.get_mut(bot_id) else {
                return;
            };
            if slot.tidy_timer_seq != seq {
                return;
            }
            slot.tidy_timer = None;
            self.cv.notify_all();
        }
        self.maybe_start_tidy(bot_id);
    }

    pub(super) fn cancel_tidy_for_bot(self: &Arc<Self>, bot_id: &BotId, clear_parked: bool) {
        let mut tasks: Vec<ThreadId> = Vec::new();
        let mut timers: Vec<agos_thread::TimerKey> = Vec::new();
        {
            let mut state = self.lock_state();
            let (timer, job, had_parked) = {
                let Some(slot) = state.bots.get_mut(bot_id) else {
                    return;
                };
                let timer = slot.tidy_timer.take();
                if timer.is_some() {
                    slot.tidy_timer_seq = slot.tidy_timer_seq.wrapping_add(1);
                }
                let job = slot.tidy_job.take();
                let had_parked = if clear_parked {
                    slot.tidy_parked.take().is_some()
                } else {
                    false
                };
                (timer, job, had_parked)
            };
            if let Some(timer) = timer {
                timers.push(timer);
            }
            let task_ids_for_job: Vec<ThreadId> = state
                .tidy_by_task
                .iter()
                .filter(|(_, (bot, _))| bot == bot_id)
                .map(|(task, _)| task.clone())
                .collect();
            state.tidy_by_task.retain(|_, (bot, _)| bot != bot_id);
            for task in &task_ids_for_job {
                state.corrections.remove(task);
            }
            if let Some(job) = job {
                if let Some(task) = job.task_thread {
                    tasks.push(task);
                }
                if let TidyStage::Backoff { timer, .. } = job.stage
                    && let Some(timer) = timer
                {
                    timers.push(timer);
                }
                state.dec_busy(job.busy);
            }
            for task in tasks.iter() {
                state.tidy_by_task.remove(task);
                state.corrections.remove(task);
            }
            if had_parked {
                state.parked = state.parked.saturating_sub(1);
            }
            self.cv.notify_all();
        }
        for timer in timers {
            let _ = self.host.cancel_callback(timer);
        }
        for task in tasks {
            let _ = self.host.interrupt_thread(&task);
            let _ = self.host.retire_thread(&task);
        }
        self.notify();
    }

    pub(super) fn handle_tidy_task_settled(self: &Arc<Self>, settled: &TurnSettled) {
        let task_thread = settled.thread_id.clone();
        let target = {
            let mut state = self.lock_state();
            let Some((bot_id, job_id)) = state.tidy_by_task.get(&task_thread).cloned() else {
                return;
            };
            state.corrections.remove(&task_thread);
            if state.shutting_down {
                return;
            }
            let Some(slot) = state.bots.get_mut(&bot_id) else {
                return;
            };
            if slot.deleted {
                return;
            }
            let Some(job) = slot.tidy_job.as_mut() else {
                return;
            };
            if job.id != job_id {
                return;
            }
            job.task_thread = Some(task_thread.clone());
            job.stage = TidyStage::ResultReady {
                settled: Box::new(settled.clone()),
                task_thread: task_thread.clone(),
            };
            bot_id
        };
        self.schedule_worker_if_needed(&target);
    }

    fn snapshot_tidy_job(&self, bot_id: &BotId, job_id: u64) -> Option<SnapshotTidyJob> {
        let state = self.lock_state();
        if state.shutting_down {
            return None;
        }
        let slot = state.bots.get(bot_id)?;
        if slot.deleted {
            return None;
        }
        let job = slot.tidy_job.as_ref()?;
        if job.id != job_id {
            return None;
        }
        Some((job.clone(), Arc::clone(&slot.store), slot.view.clone()))
    }

    fn tidy_job_is_active(&self, bot_id: &BotId, job_id: u64) -> bool {
        let state = self.lock_state();
        if state.shutting_down {
            return false;
        }
        state
            .bots
            .get(bot_id)
            .filter(|slot| !slot.deleted)
            .and_then(|slot| slot.tidy_job.as_ref())
            .is_some_and(|job| job.id == job_id)
    }

    fn update_tidy_job<F>(&self, bot_id: &BotId, job_id: u64, update: F) -> bool
    where
        F: FnOnce(&mut TidyJob),
    {
        let mut state = self.lock_state();
        if state.shutting_down {
            return false;
        }
        let Some(slot) = state.bots.get_mut(bot_id) else {
            return false;
        };
        if slot.deleted {
            return false;
        }
        let Some(job) = slot.tidy_job.as_mut() else {
            return false;
        };
        if job.id != job_id {
            return false;
        }
        update(job);
        self.cv.notify_all();
        true
    }

    fn ensure_tidy_run(
        &self,
        job: &TidyJob,
        store: &Arc<Mutex<Option<BotStore>>>,
    ) -> Result<TidyRun, String> {
        if let Some(run) = &job.run {
            return Ok(run.clone());
        }
        let tidy_state = {
            let guard = store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(store) = guard.as_ref() else {
                return Err("store unavailable".to_owned());
            };
            if !store.state().pending.is_empty() {
                return Err("pending collector active".to_owned());
            }
            store.state().tidy.clone()
        };
        if let Some(run) = tidy_state.run {
            return Ok(run);
        }
        let config = &self.config;
        let now_ms = self.host.now().as_unix_millis();
        if !tidy_due(now_ms, config, &tidy_state, true) {
            return Err("not due".to_owned());
        }
        let today = local_date_for(now_ms, config);
        let target_date = previous_date(&today).ok_or_else(|| "invalid local date".to_owned())?;
        let snapshot_max_id = {
            let guard = store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(store) = guard.as_ref() else {
                return Err("store unavailable".to_owned());
            };
            snapshot_max_id_from_next_ids(&store.state().next_ids)
        };
        Ok(TidyRun::new_run(target_date, snapshot_max_id))
    }

    pub(super) fn process_tidy_ready(self: &Arc<Self>, bot_id: &BotId, job_id: u64) {
        let Some((job, store, view_handle)) = self.snapshot_tidy_job(bot_id, job_id) else {
            return;
        };
        if job.stage != TidyStage::Ready {
            return;
        }
        // A collector job or pending manifest always wins over tidy.
        {
            let state = self.lock_state();
            let Some(slot) = state.bots.get(bot_id) else {
                return;
            };
            if !slot.jobs.is_empty() {
                drop(state);
                self.abort_tidy_job(bot_id, job_id);
                return;
            }
        }
        let run = match self.ensure_tidy_run(&job, &store) {
            Ok(run) => run,
            Err(reason) if reason == "not due" || reason == "pending collector active" => {
                self.finish_tidy_job_without_task(bot_id, job_id);
                self.arm_tidy_timer(
                    bot_id,
                    Some(next_tidy_check_ms(
                        self.host.now().as_unix_millis(),
                        &self.config,
                    )),
                );
                return;
            }
            Err(reason) => {
                self.schedule_tidy_failure(
                    bot_id,
                    job_id,
                    format!("tidy_run_prepare_failed: {reason}"),
                );
                return;
            }
        };
        let today = local_date_for(self.host.now().as_unix_millis(), &self.config);
        if run.target_date.as_str() >= today.as_str() {
            self.finish_tidy_job_without_task(bot_id, job_id);
            self.arm_tidy_timer(
                bot_id,
                Some(next_local_day_ms(
                    self.host.now().as_unix_millis(),
                    &self.config,
                )),
            );
            return;
        }
        if !self.update_tidy_job(bot_id, job_id, |job| {
            job.run = Some(run.clone());
        }) {
            return;
        }
        let view = view_handle.snapshot();
        let page_snapshot = if let Some(snapshot) = job.page_snapshot.clone() {
            snapshot
        } else {
            let snapshot: Vec<crate::memory::model::PagePath> = view
                .pages()
                .keys()
                .filter(|path| !path.is_archive())
                .cloned()
                .collect();
            if !self.update_tidy_job(bot_id, job_id, |job| {
                job.page_snapshot = Some(snapshot.clone());
            }) {
                return;
            }
            snapshot
        };
        let memory_root = self.root_for(bot_id);
        let journal_dates = match journal::list_journal_dates(&memory_root) {
            Ok(dates) => dates,
            Err(error) => {
                self.schedule_tidy_failure(
                    bot_id,
                    job_id,
                    format!("tidy_journal_list_failed: {error}"),
                );
                return;
            }
        };
        let watermark = {
            let guard = store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.as_ref() {
                Some(store) => store.state().tidy.watermark.clone(),
                None => {
                    self.schedule_tidy_failure(bot_id, job_id, "store unavailable".to_owned());
                    return;
                }
            }
        };
        let next = match next_unit(
            &run,
            watermark.as_deref(),
            &view,
            &journal_dates,
            Some(page_snapshot.as_slice()),
        ) {
            Ok(next) => next,
            Err(error) => {
                self.schedule_tidy_failure(
                    bot_id,
                    job_id,
                    format!("tidy_unit_enumeration_failed: {error}"),
                );
                return;
            }
        };
        let Some((phase, unit)) = next else {
            self.finalize_tidy_run(bot_id, job_id, &store, &run);
            return;
        };
        let context =
            match build_unit_context(&unit, phase, &view, &memory_root, run.snapshot_max_id) {
                Ok(context) => context,
                Err(error) => {
                    self.schedule_tidy_failure(
                        bot_id,
                        job_id,
                        format!("tidy_unit_context_failed: {error}"),
                    );
                    return;
                }
            };
        let instruction = build_instruction(&self.config, &context, &run, &today, run.unit_seq);
        let spec = TaskSpec {
            bot_id: bot_id.clone(),
            title: format!("internal/tidy {} {}", run.unit_seq, unit.kind.dir_name()),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                origin: ThreadOrigin::Automated,
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                priority: PriorityPolicy::LowFloor(200),
                model_projection: ProjectionScope::TaskScoped(TaskWindow::new(
                    0,
                    TaskAnchor::Fresh,
                )),
                driver: None,
                tool_policy: ToolPolicy::Allow(
                    crate::memory::tools::MemoryTools::read_only_tool_names(),
                ),
                task_tag: Some(TaskTag::new(TIDY_TASK_TAG)),
                budgets: tidy_budgets(),
                // Full task instruction is delivered exactly once by the wake
                // message below; no hint/task-instruction duplicate.
                hint: None,
            },
        };
        let task_thread = match self.host.spawn_task_thread(spec) {
            Ok(task) => task,
            Err(error) => {
                self.schedule_tidy_failure(
                    bot_id,
                    job_id,
                    format!("tidy_task_spawn_failed: {error}"),
                );
                return;
            }
        };
        let registered = {
            let mut state = self.lock_state();
            if state.shutting_down {
                false
            } else if let Some(slot) = state.bots.get_mut(bot_id) {
                if slot.deleted || !slot.jobs.is_empty() {
                    false
                } else if slot.tidy_job.as_ref().is_some_and(|job| job.id == job_id) {
                    let Some(job) = slot.tidy_job.as_mut() else {
                        return;
                    };
                    let old = job.busy;
                    job.stage = TidyStage::AwaitingTask {
                        task_thread: task_thread.clone(),
                    };
                    job.task_thread = Some(task_thread.clone());
                    job.active_phase = Some(phase);
                    job.active_unit = Some(unit.clone());
                    job.active_unit_seq = run.unit_seq;
                    job.run = Some(run.clone());
                    job.busy = BusySlot::Active;
                    state.move_busy(old, BusySlot::Active);
                    state
                        .tidy_by_task
                        .insert(task_thread.clone(), (bot_id.clone(), job_id));
                    state.corrections.remove(&task_thread);
                    self.cv.notify_all();
                    true
                } else {
                    false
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
        let item = InboxItem::from_parts(
            self.host.ids().next_message_id(),
            ItemType::Synthetic,
            Delivery::Steer,
            true,
            MessageSource::System,
            vec![ContentBlock::text(instruction, Provenance::System)],
            format!("tidy:{}:{}:{}", bot_id.as_str(), job_id, run.unit_seq),
            None,
            now,
        );
        if let Err(error) = self.host.wake_thread(&task_thread, WakeInput::new(item)) {
            self.fail_tidy_task(
                bot_id,
                job_id,
                &task_thread,
                format!("tidy_task_wake_failed: {error}"),
            );
        }
    }

    fn finalize_tidy_run(
        self: &Arc<Self>,
        bot_id: &BotId,
        job_id: u64,
        store: &Arc<Mutex<Option<BotStore>>>,
        run: &TidyRun,
    ) {
        let now_ms = self.host.now().as_unix_millis();
        let today = local_date_for(now_ms, &self.config);
        if run.target_date.as_str() >= today.as_str() {
            self.finish_tidy_job_without_task(bot_id, job_id);
            self.arm_tidy_timer(bot_id, Some(next_local_day_ms(now_ms, &self.config)));
            return;
        }
        if !self.tidy_job_is_active(bot_id, job_id) {
            return;
        }
        let commit_result = {
            let mut guard = store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.as_mut() {
                None => Err("store unavailable".to_owned()),
                Some(store) => {
                    if !store.state().pending.is_empty() {
                        Err("pending collector active".to_owned())
                    } else {
                        let old_watermark = store.state().tidy.watermark.clone();
                        let new_watermark = match old_watermark {
                            Some(old) if old.as_str() >= run.target_date.as_str() => Some(old),
                            _ => Some(run.target_date.clone()),
                        };
                        let tidy = TidyState {
                            watermark: new_watermark,
                            run: None,
                        };
                        match store.commit(Batch::new(BatchActor::Tidy).with_state(StatePatch {
                            pending: None,
                            tidy: Some(tidy),
                        })) {
                            Ok(_) => Ok(()),
                            Err(error) => Err(error.to_string()),
                        }
                    }
                }
            }
        };
        match commit_result {
            Ok(()) => self.finish_tidy_job_success(bot_id, job_id),
            Err(error) if error == "pending collector active" => {
                self.cancel_tidy_for_bot(bot_id, false);
            }
            Err(error) => {
                self.schedule_tidy_failure(
                    bot_id,
                    job_id,
                    format!("tidy_finalize_failed: {error}"),
                );
            }
        }
    }

    pub(super) fn process_tidy_result(self: &Arc<Self>, bot_id: &BotId, job_id: u64) {
        let Some((job, store, view_handle)) = self.snapshot_tidy_job(bot_id, job_id) else {
            return;
        };
        let TidyStage::ResultReady {
            settled,
            task_thread,
        } = job.stage.clone()
        else {
            return;
        };
        let collected = *settled;
        if collected.outcome != TurnOutcome::Completed {
            self.fail_tidy_task(
                bot_id,
                job_id,
                &task_thread,
                format!("tidy_task_outcome: {:?}", collected.outcome),
            );
            return;
        }
        let history = match self.history.thread_history(bot_id, &task_thread) {
            Ok(history) => history,
            Err(error) => {
                self.fail_tidy_task(
                    bot_id,
                    job_id,
                    &task_thread,
                    format!("tidy_history_unavailable: {error}"),
                );
                return;
            }
        };
        let reply = final_reply_text(&history, collected.final_reply_message_id.as_ref());
        let (Some(active_unit), Some(active_phase), Some(run)) =
            (job.active_unit.clone(), job.active_phase, job.run.clone())
        else {
            self.park_tidy_job(
                bot_id,
                job_id,
                Some(task_thread),
                "tidy_missing_active_unit".to_owned(),
            );
            return;
        };
        if !self.tidy_job_is_active(bot_id, job_id) {
            return;
        }
        let view = view_handle.snapshot();
        let memory_root = self.root_for(bot_id);
        let context = match build_unit_context(
            &active_unit,
            active_phase,
            &view,
            &memory_root,
            run.snapshot_max_id,
        ) {
            Ok(context) => context,
            Err(error) => {
                self.handle_tidy_validation_error(
                    bot_id,
                    job_id,
                    &task_thread,
                    &active_unit,
                    None,
                    error,
                );
                return;
            }
        };
        let Some(text) = reply else {
            self.handle_tidy_validation_error(
                bot_id,
                job_id,
                &task_thread,
                &active_unit,
                Some(&context),
                "tidy reply missing text".to_owned(),
            );
            return;
        };
        let mut ops = match parse_output(&text, &context, &view, run.snapshot_max_id) {
            Ok(ops) => ops,
            Err(error) => {
                self.handle_tidy_validation_error(
                    bot_id,
                    job_id,
                    &task_thread,
                    &active_unit,
                    Some(&context),
                    error,
                );
                return;
            }
        };
        // Mechanical shard safety valve: even a no-op model response cannot
        // leave the unit page above the hard threshold.
        if ops.is_empty()
            && let Some(page_path) = &active_unit.page
            && let Some(page) = view.page(page_path)
            && let Some(shard_ops) = mechanical_shard_ops(page_path, page, &self.config)
        {
            ops.extend(shard_ops);
        }
        let mut new_run = run.clone();
        new_run.cursor = Some(active_unit.clone());
        new_run.phase = active_phase;
        new_run.unit_seq = run.unit_seq.saturating_add(1);
        if !self.tidy_job_is_active(bot_id, job_id) {
            return;
        }
        // Re-check cancellation (pending arrival) immediately before commit.
        {
            let state = self.lock_state();
            if state.shutting_down
                || state
                    .bots
                    .get(bot_id)
                    .map(|slot| slot.deleted || !slot.jobs.is_empty())
                    .unwrap_or(true)
            {
                return;
            }
        }
        enum Outcome {
            Committed,
            Validation(String),
            StoreFailure(String),
            PendingActive,
        }
        let outcome = {
            let mut guard = store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.as_mut() {
                None => Outcome::StoreFailure("store unavailable".to_owned()),
                Some(store) => {
                    if !store.state().pending.is_empty() {
                        Outcome::PendingActive
                    } else {
                        let watermark = store.state().tidy.watermark.clone();
                        let batch = Batch::new(BatchActor::Tidy)
                            .with_ops(ops.clone())
                            .with_state(StatePatch {
                                pending: None,
                                tidy: Some(TidyState {
                                    watermark,
                                    run: Some(new_run.clone()),
                                }),
                            });
                        match store.commit(batch) {
                            Ok(_) => Outcome::Committed,
                            Err(crate::memory::store::StoreError::Plan(error)) => {
                                Outcome::Validation(error.to_string())
                            }
                            Err(error) => Outcome::StoreFailure(error.to_string()),
                        }
                    }
                }
            }
        };
        match outcome {
            Outcome::Committed => {
                self.complete_tidy_unit(bot_id, job_id, &task_thread, new_run);
            }
            Outcome::Validation(error) => {
                self.handle_tidy_validation_error(
                    bot_id,
                    job_id,
                    &task_thread,
                    &active_unit,
                    Some(&context),
                    error,
                );
            }
            Outcome::StoreFailure(error) => {
                self.fail_tidy_task(
                    bot_id,
                    job_id,
                    &task_thread,
                    format!("tidy_commit_failed: {error}"),
                );
            }
            Outcome::PendingActive => {
                self.cancel_tidy_for_bot(bot_id, false);
            }
        }
    }

    fn complete_tidy_unit(
        self: &Arc<Self>,
        bot_id: &BotId,
        job_id: u64,
        task_thread: &ThreadId,
        new_run: TidyRun,
    ) {
        let updated = self.update_tidy_job(bot_id, job_id, |job| {
            job.run = Some(new_run);
            job.stage = TidyStage::Ready;
            job.task_thread = None;
            job.active_unit = None;
            job.active_phase = None;
            job.active_unit_seq = 0;
            job.corrections = 0;
            job.failures = 0;
        });
        {
            let mut state = self.lock_state();
            state.tidy_by_task.remove(task_thread);
            state.corrections.remove(task_thread);
            self.cv.notify_all();
        }
        let _ = self.host.retire_thread(task_thread);
        if updated {
            // Next Ready action runs in the same worker loop.
            self.schedule_worker_if_needed(bot_id);
        }
    }

    fn handle_tidy_validation_error(
        self: &Arc<Self>,
        bot_id: &BotId,
        job_id: u64,
        task_thread: &ThreadId,
        active_unit: &TidyUnit,
        context: Option<&crate::memory::tidy::TidyUnitContext>,
        error: String,
    ) {
        let (corrections, can_correct, unit_seq) = {
            let state = self.lock_state();
            let Some(slot) = state.bots.get(bot_id) else {
                return;
            };
            let Some(job) = slot.tidy_job.as_ref().filter(|job| job.id == job_id) else {
                return;
            };
            let corrections = job.corrections;
            let can_correct = corrections < self.config.collector_max_corrections;
            (corrections, can_correct, job.active_unit_seq)
        };
        if !can_correct || context.is_none() {
            let reason = if can_correct {
                format!("validation_failed_no_context: {error}")
            } else {
                format!("validation_failed_after_corrections: {error}")
            };
            self.park_tidy_job(bot_id, job_id, Some(task_thread.clone()), reason);
            return;
        }
        let Some(context) = context else {
            return;
        };
        let _ = active_unit;
        let correction = correction_instruction(&error, context, unit_seq);
        let next_corrections = corrections.saturating_add(1);
        let updated = self.update_tidy_job(bot_id, job_id, |job| {
            job.corrections = next_corrections;
            job.stage = TidyStage::AwaitingTask {
                task_thread: task_thread.clone(),
            };
            job.task_thread = Some(task_thread.clone());
        });
        if !updated {
            return;
        }
        {
            let mut state = self.lock_state();
            state
                .corrections
                .insert(task_thread.clone(), correction.clone());
            self.cv.notify_all();
        }
        let now = self.host.now();
        let item = InboxItem::from_parts(
            self.host.ids().next_message_id(),
            ItemType::Synthetic,
            Delivery::Steer,
            true,
            MessageSource::System,
            vec![ContentBlock::text(
                "Correction requested; apply the correction context block above.",
                Provenance::System,
            )],
            format!("tidy:correction:{}:{}", job_id, next_corrections),
            None,
            now,
        );
        if let Err(error) = self.host.wake_thread(task_thread, WakeInput::new(item)) {
            self.fail_tidy_task(
                bot_id,
                job_id,
                task_thread,
                format!("tidy_correction_wake_failed: {error}"),
            );
        }
    }

    fn fail_tidy_task(
        self: &Arc<Self>,
        bot_id: &BotId,
        job_id: u64,
        task_thread: &ThreadId,
        diagnostic: String,
    ) {
        {
            let mut state = self.lock_state();
            state.tidy_by_task.remove(task_thread);
            state.corrections.remove(task_thread);
            if let Some(slot) = state.bots.get_mut(bot_id)
                && let Some(job) = slot.tidy_job.as_mut()
                && job.id == job_id
            {
                job.task_thread = None;
                job.active_unit = None;
                job.active_phase = None;
            }
        }
        let _ = self.host.interrupt_thread(task_thread);
        let _ = self.host.retire_thread(task_thread);
        self.schedule_tidy_failure(bot_id, job_id, diagnostic);
    }

    fn schedule_tidy_failure(self: &Arc<Self>, bot_id: &BotId, job_id: u64, diagnostic: String) {
        let mut schedule: Option<u64> = None;
        let mut park: Option<String> = None;
        {
            let mut state = self.lock_state();
            state.add_diagnostic(diagnostic.clone());
            if state.shutting_down {
                return;
            }
            let Some(slot) = state.bots.get_mut(bot_id) else {
                return;
            };
            if slot.deleted {
                return;
            }
            let Some(job) = slot.tidy_job.as_mut().filter(|job| job.id == job_id) else {
                return;
            };
            job.failures = job.failures.saturating_add(1);
            if job.failures >= self.config.collector_max_dispatch {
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
                job.stage = TidyStage::Backoff {
                    retry_at_ms,
                    timer: None,
                };
                job.busy = BusySlot::Pending;
                state.move_busy(old, BusySlot::Pending);
                schedule = Some(retry_at_ms);
            }
        }
        if let Some(reason) = park {
            self.park_tidy_job(bot_id, job_id, None, reason);
            return;
        }
        if let Some(retry_at_ms) = schedule {
            let weak = Arc::downgrade(self);
            let bid = bot_id.clone();
            let key = self.host.schedule_callback(
                Timestamp::from_unix_millis(retry_at_ms),
                Box::new(move || {
                    if let Some(inner) = weak.upgrade() {
                        inner.on_tidy_backoff_due(&bid, job_id);
                    }
                }),
            );
            match key {
                Ok(key) => {
                    let mut state = self.lock_state();
                    if let Some(slot) = state.bots.get_mut(bot_id)
                        && let Some(job) = slot.tidy_job.as_mut().filter(|job| job.id == job_id)
                        && let TidyStage::Backoff { timer, .. } = &mut job.stage
                    {
                        *timer = Some(key);
                    }
                }
                Err(error) => {
                    self.park_tidy_job(
                        bot_id,
                        job_id,
                        None,
                        format!("timer_schedule_failed: {error}"),
                    );
                }
            }
        }
    }

    fn on_tidy_backoff_due(self: &Arc<Self>, bot_id: &BotId, job_id: u64) {
        let wake = {
            let mut state = self.lock_state();
            if state.shutting_down {
                false
            } else if let Some(slot) = state.bots.get_mut(bot_id) {
                if slot.deleted {
                    false
                } else if let Some(job) = slot.tidy_job.as_mut().filter(|job| job.id == job_id) {
                    if matches!(job.stage, TidyStage::Backoff { .. }) {
                        job.stage = TidyStage::Ready;
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            }
        };
        if wake {
            self.schedule_worker_if_needed(bot_id);
        }
    }

    fn park_tidy_job(
        self: &Arc<Self>,
        bot_id: &BotId,
        job_id: u64,
        task: Option<ThreadId>,
        diagnostic: String,
    ) {
        let safety = {
            let state = self.lock_state();
            if state.shutting_down {
                None
            } else {
                state
                    .bots
                    .get(bot_id)
                    .filter(|slot| !slot.deleted)
                    .map(|slot| (Arc::clone(&slot.store), slot.view.clone()))
            }
        };
        if let Some((store, view_handle)) = &safety
            && self.tidy_job_is_active(bot_id, job_id)
        {
            self.commit_tidy_safety_shards(bot_id, store, view_handle);
        }
        let mut timers: Vec<agos_thread::TimerKey> = Vec::new();
        let mut tasks: Vec<ThreadId> = Vec::new();
        {
            let mut state = self.lock_state();
            state.add_diagnostic(diagnostic.clone());
            let today = local_date_for(self.host.now().as_unix_millis(), &self.config);
            let job = {
                let Some(slot) = state.bots.get_mut(bot_id) else {
                    return;
                };
                if !slot.tidy_job.as_ref().is_some_and(|job| job.id == job_id) {
                    return;
                }
                slot.tidy_job.take()
            };
            let Some(job) = job else {
                return;
            };
            state.dec_busy(job.busy);
            if let TidyStage::Backoff { timer, .. } = job.stage
                && let Some(timer) = timer
            {
                timers.push(timer);
            }
            if let Some(task_thread) = job.task_thread.clone() {
                tasks.push(task_thread.clone());
                state.tidy_by_task.remove(&task_thread);
                state.corrections.remove(&task_thread);
            }
            if let Some(task) = task {
                tasks.push(task.clone());
                state.tidy_by_task.remove(&task);
                state.corrections.remove(&task);
            }
            let task_ids: Vec<ThreadId> = state
                .tidy_by_task
                .iter()
                .filter(|(_, (bot, id))| bot == bot_id && *id == job_id)
                .map(|(task, _)| task.clone())
                .collect();
            for task_id in task_ids {
                state.tidy_by_task.remove(&task_id);
                state.corrections.remove(&task_id);
            }
            let target_date = job
                .run
                .as_ref()
                .map(|run| run.target_date.clone())
                .unwrap_or_else(|| today.clone());
            let was_unparked = if let Some(slot) = state.bots.get_mut(bot_id) {
                let was_unparked = slot.tidy_parked.is_none();
                slot.tidy_parked = Some(ParkedTidy {
                    bot_id: bot_id.clone(),
                    target_date,
                    parked_on: today,
                    diagnostic,
                });
                was_unparked
            } else {
                false
            };
            if was_unparked {
                state.parked += 1;
            }
            self.cv.notify_all();
        }
        for timer in timers {
            let _ = self.host.cancel_callback(timer);
        }
        for task in tasks {
            let _ = self.host.interrupt_thread(&task);
            let _ = self.host.retire_thread(&task);
        }
        self.arm_tidy_timer(
            bot_id,
            Some(next_local_day_ms(
                self.host.now().as_unix_millis(),
                &self.config,
            )),
        );
        self.notify();
    }

    fn commit_tidy_safety_shards(
        self: &Arc<Self>,
        bot_id: &BotId,
        store: &Arc<Mutex<Option<BotStore>>>,
        view_handle: &crate::memory::store::MemoryViewHandle,
    ) {
        let view = view_handle.snapshot();
        let mut shard_ops = Vec::new();
        for (path, page) in view.pages() {
            if path.is_archive() {
                continue;
            }
            if let Some(ops) = mechanical_shard_ops(path, page, &self.config) {
                shard_ops.extend(ops);
            }
        }
        if shard_ops.is_empty() {
            return;
        }
        {
            let state = self.lock_state();
            if state.shutting_down {
                return;
            }
            if state
                .bots
                .get(bot_id)
                .map(|slot| slot.deleted)
                .unwrap_or(true)
            {
                return;
            }
        }
        let result = {
            let mut guard = store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.as_mut() {
                None => Err("store unavailable".to_owned()),
                Some(store) => store
                    .commit(Batch::new(BatchActor::Tidy).with_ops(shard_ops))
                    .map(|_| ())
                    .map_err(|error| error.to_string()),
            }
        };
        if let Err(error) = result {
            let mut state = self.lock_state();
            state.add_diagnostic(format!("tidy_shard_safety_commit_failed: {error}"));
        }
    }

    fn finish_tidy_job_without_task(self: &Arc<Self>, bot_id: &BotId, job_id: u64) {
        let mut task: Option<ThreadId> = None;
        {
            let mut state = self.lock_state();
            let Some(slot) = state.bots.get_mut(bot_id) else {
                return;
            };
            let Some(job) = slot.tidy_job.as_ref().filter(|job| job.id == job_id) else {
                return;
            };
            let _ = job;
            let Some(job) = slot.tidy_job.take() else {
                return;
            };
            state.dec_busy(job.busy);
            if let Some(tid) = job.task_thread {
                task = Some(tid.clone());
                state.tidy_by_task.remove(&tid);
                state.corrections.remove(&tid);
            }
            self.cv.notify_all();
        }
        if let Some(task) = task {
            let _ = self.host.retire_thread(&task);
        }
        self.notify();
    }

    fn finish_tidy_job_success(self: &Arc<Self>, bot_id: &BotId, job_id: u64) {
        {
            let mut state = self.lock_state();
            let (job, had_parked) = {
                let Some(slot) = state.bots.get_mut(bot_id) else {
                    return;
                };
                if !slot.tidy_job.as_ref().is_some_and(|job| job.id == job_id) {
                    return;
                }
                let job = slot.tidy_job.take();
                let had_parked = slot.tidy_parked.take().is_some();
                (job, had_parked)
            };
            let Some(job) = job else {
                return;
            };
            state.dec_busy(job.busy);
            if let Some(tid) = job.task_thread {
                state.tidy_by_task.remove(&tid);
                state.corrections.remove(&tid);
            }
            if had_parked {
                state.parked = state.parked.saturating_sub(1);
            }
            self.cv.notify_all();
        }
        let at = next_tidy_check_ms(self.host.now().as_unix_millis(), &self.config);
        self.arm_tidy_timer(bot_id, Some(at));
        self.notify();
    }

    fn abort_tidy_job(self: &Arc<Self>, bot_id: &BotId, job_id: u64) {
        let mut task: Option<ThreadId> = None;
        {
            let mut state = self.lock_state();
            let Some(slot) = state.bots.get_mut(bot_id) else {
                return;
            };
            if !slot.tidy_job.as_ref().is_some_and(|job| job.id == job_id) {
                return;
            }
            let Some(job) = slot.tidy_job.take() else {
                return;
            };
            state.dec_busy(job.busy);
            if let Some(tid) = job.task_thread {
                task = Some(tid.clone());
                state.tidy_by_task.remove(&tid);
                state.corrections.remove(&tid);
            }
            self.cv.notify_all();
        }
        if let Some(task) = task {
            let _ = self.host.interrupt_thread(&task);
            let _ = self.host.retire_thread(&task);
        }
    }
}
