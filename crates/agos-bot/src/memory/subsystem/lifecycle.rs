//! Memory subsystem lifecycle: bot store open/startup/resume, deletion,
//! termination/cascade convergence, idle wait, and shutdown.
//!
//! Spec: docs/architecture/memory-retrieval.md, docs/architecture/memory-store.md

use super::{BotSlot, Inner, PendingJobPersist, RawShutdownJob, clear_bot_collect_tracking};
use crate::memory::batch::{Batch, BatchActor, EvidenceResolver, StatePatch};
use crate::memory::collect;
use crate::memory::evidence::HistoryEvidenceResolver;
use crate::memory::journal;
use crate::memory::queue::{
    BusySlot, CollectorJob, JobStage, RecallStage, civil_date_from_unix_ms, root_token,
};
use crate::memory::store::BotStore;
use crate::memory::tools::MemoryTools;
use agos_domain::{BotId, RootTurnKey, ThreadId, ThreadOrigin, TurnId};
use agos_thread::{ExtError, IdleStatus};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

impl Inner {
    pub(super) fn open_bot(self: &Arc<Self>, bot_id: &BotId) -> Result<(), ExtError> {
        {
            let state = self.lock_state();
            if state.shutting_down {
                return Err(ExtError::new("memory subsystem is shutting down"));
            }
            if state.bots.contains_key(bot_id) {
                return Ok(());
            }
        }
        let resolver: Arc<dyn EvidenceResolver> =
            Arc::new(HistoryEvidenceResolver::new(Arc::clone(&self.history)));
        let store =
            BotStore::open_with_config(&self.home, bot_id, resolver, self.config.clone())
                .map_err(|error| ExtError::new(format!("failed to open memory store: {error}")))?;
        let view = store.view_handle();
        let tools = Arc::new(MemoryTools::new(
            bot_id.clone(),
            view.clone(),
            Arc::clone(&self.history),
        ));
        let slot = BotSlot {
            bot_id: bot_id.clone(),
            deleted: false,
            view,
            tools,
            store: Arc::new(Mutex::new(Some(store))),
            jobs: Vec::new(),
            parked: Vec::new(),
            worker_running: false,
            tidy_job: None,
            tidy_timer: None,
            tidy_timer_seq: 0,
            tidy_parked: None,
        };
        let mut state = self.lock_state();
        if state.shutting_down {
            return Err(ExtError::new("memory subsystem is shutting down"));
        }
        state.bots.insert(bot_id.clone(), slot);
        Ok(())
    }

    pub(super) fn startup(self: &Arc<Self>, active_bots: &[BotId]) -> Result<(), ExtError> {
        let mut opened: Vec<BotId> = Vec::new();
        for bot_id in active_bots {
            if let Err(error) = self.open_bot(bot_id) {
                for id in opened {
                    let mut state = self.lock_state();
                    if let Some(slot) = state.bots.remove(&id) {
                        state.busy_pending = state
                            .busy_pending
                            .saturating_sub(slot.jobs.len())
                            .saturating_sub(
                                state
                                    .recall
                                    .values()
                                    .filter(|attempt| attempt.bot_id == id)
                                    .count(),
                            );
                    }
                }
                return Err(error);
            }
            opened.push(bot_id.clone());
        }
        let result = (|| -> Result<(), ExtError> {
            for bot_id in active_bots {
                self.resume_bot(bot_id)?;
            }
            Ok(())
        })();
        if result.is_err() {
            for bot_id in &opened {
                self.bot_deleted(bot_id);
            }
        }
        result
    }

    pub(super) fn resume_bot(self: &Arc<Self>, bot_id: &BotId) -> Result<(), ExtError> {
        let store = {
            let state = self.lock_state();
            let Some(slot) = state.bots.get(bot_id) else {
                return Err(ExtError::new("memory bot slot missing during startup"));
            };
            Arc::clone(&slot.store)
        };
        let pending_loaded = {
            let guard = store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(store) = guard.as_ref() else {
                return Err(ExtError::new("memory store missing during startup"));
            };
            store.state().pending.clone()
        };
        let memory_root = self.root_for(bot_id);
        let mut pending_roots: BTreeSet<TurnId> = BTreeSet::new();
        let mut filtered_pending = Vec::new();
        let mut pending_to_clear = Vec::new();
        for manifest in pending_loaded {
            pending_roots.insert(manifest.root_turn_id.clone());
            let exists = journal::journal_contains_root_turn(&memory_root, &manifest.root_turn_id)
                .map_err(|error| ExtError::new(format!("journal scan failed: {error}")))?;
            if exists {
                pending_to_clear.push(manifest.root_turn_id.clone());
                continue;
            }
            filtered_pending.push(manifest);
        }
        if !pending_to_clear.is_empty() {
            let mut guard = store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(store) = guard.as_mut() {
                let mut current = store.state().pending.clone();
                current.retain(|manifest| !pending_to_clear.contains(&manifest.root_turn_id));
                let _ = store.commit(Batch::new(BatchActor::Collector).with_state(StatePatch {
                    pending: Some(current),
                    tidy: None,
                }));
            }
        }
        let mut new_jobs: Vec<CollectorJob> = Vec::new();
        for manifest in filtered_pending {
            pending_roots.insert(manifest.root_turn_id.clone());
            let root = RootTurnKey {
                thread_id: manifest.thread_id.clone(),
                trigger_message_id: manifest.trigger_message_id.clone(),
            };
            let date = manifest.date.clone();
            let attempts = manifest.attempts;
            let mut job = CollectorJob {
                id: 0,
                order: 0,
                bot_id: bot_id.clone(),
                thread_id: manifest.thread_id.clone(),
                root,
                settled: None,
                fork_point: None,
                manifest: Some(manifest),
                outcome: None,
                date,
                attempts,
                corrections: 0,
                failures: 0,
                stage: JobStage::Queued,
                task_thread: None,
                busy: BusySlot::Pending,
                persisted: true,
            };
            let (id, order) = {
                let mut state = self.lock_state();
                state.next_job_ids()
            };
            job.id = id;
            job.order = order;
            new_jobs.push(job);
        }

        // Journal reconciliation: terminal durable root turns lacking a journal line.
        let settled = self
            .history
            .settled_root_turns(bot_id)
            .map_err(|error| ExtError::new(format!("settled turn query failed: {error}")))?;
        let mut reconciled_keys: BTreeSet<String> = BTreeSet::new();
        for turn in settled {
            if turn.task_tag.is_some() || turn.origin != ThreadOrigin::User {
                continue;
            }
            let Some(root_turn_id) = turn.turn_ids.first().cloned() else {
                continue;
            };
            if pending_roots.contains(&root_turn_id) {
                continue;
            }
            let key = format!("{}:{}", turn.thread_id.as_str(), root_turn_id.as_str());
            if !reconciled_keys.insert(key) {
                continue;
            }
            if journal::journal_contains_root_turn(&memory_root, &root_turn_id)
                .map_err(|error| ExtError::new(format!("journal scan failed: {error}")))?
            {
                continue;
            }
            let history = match self.history.thread_history(bot_id, &turn.thread_id) {
                Ok(history) => history,
                Err(error) => {
                    let mut state = self.lock_state();
                    state.add_diagnostic(format!(
                        "reconcile_history_unavailable: {}: {error}",
                        root_token(&turn.root)
                    ));
                    continue;
                }
            };
            let date = history
                .iter_messages()
                .find(|message| message.id == turn.trigger_message_id)
                .map(|message| civil_date_from_unix_ms(message.created_at.as_unix_millis()))
                .unwrap_or_else(|| self.date_now());
            let fallback_turn = self.host.ids().next_turn_id();
            let manifest = collect::manifest_from_settled(&turn, &history, &date, fallback_turn);
            pending_roots.insert(root_turn_id);
            let mut job = CollectorJob {
                id: 0,
                order: 0,
                bot_id: bot_id.clone(),
                thread_id: turn.thread_id.clone(),
                root: turn.root.clone(),
                settled: Some(turn.clone()),
                fork_point: None,
                manifest: Some(manifest),
                outcome: Some(turn.outcome),
                date,
                attempts: 0,
                corrections: 0,
                failures: 0,
                stage: JobStage::Queued,
                task_thread: None,
                busy: BusySlot::Pending,
                persisted: false,
            };
            let (id, order) = {
                let mut state = self.lock_state();
                state.next_job_ids()
            };
            job.id = id;
            job.order = order;
            new_jobs.push(job);
        }
        if !new_jobs.is_empty() {
            let mut state = self.lock_state();
            if state.shutting_down {
                return Ok(());
            }
            let Some(slot) = state.bots.get_mut(bot_id) else {
                return Ok(());
            };
            let count = new_jobs.len();
            slot.jobs.extend(new_jobs);
            slot.jobs.sort_by_key(|job| job.order);
            state.busy_pending += count;
            self.cv.notify_all();
        }
        self.schedule_worker_if_needed(bot_id);
        self.schedule_tidy_check(bot_id);
        Ok(())
    }

    pub(super) fn bot_deleted(self: &Arc<Self>, bot_id: &BotId) {
        self.cancel_tidy_for_bot(bot_id, false);
        let mut to_interrupt: Vec<ThreadId> = Vec::new();
        let mut to_cancel_timer: Vec<agos_thread::TimerKey> = Vec::new();
        let mut jobs_to_persist: Vec<PendingJobPersist> = Vec::new();
        {
            let mut state = self.lock_state();
            let roots_for_bot: Vec<RootTurnKey> = state
                .recall
                .iter()
                .filter(|(_, attempt)| &attempt.bot_id == bot_id)
                .map(|(root, _)| root.clone())
                .collect();
            for root in roots_for_bot {
                if let Some(attempt) = state.recall.remove(&root) {
                    for (task_id, task_root) in state.recall_by_task.iter() {
                        if task_root == &root {
                            let task_id = task_id.clone();
                            if matches!(attempt.stage, RecallStage::Active { .. }) {
                                to_interrupt.push(task_id);
                            }
                            break;
                        }
                    }
                    state
                        .recall_by_task
                        .retain(|_, task_root| task_root != &root);
                    state.recall_results.remove(&root);
                    if let Some(timer) = attempt.timer {
                        to_cancel_timer.push(timer);
                    }
                    state.dec_busy(attempt.busy);
                }
            }
            state
                .turn_snapshots
                .retain(|_, snapshot| &snapshot.bot_id != bot_id);
            let (jobs, parked_len, store) = {
                let Some(slot) = state.bots.get_mut(bot_id) else {
                    self.cv.notify_all();
                    return;
                };
                slot.deleted = true;
                let jobs = std::mem::take(&mut slot.jobs);
                let had_tidy_parked = slot.tidy_parked.take().is_some();
                let parked_len =
                    std::mem::take(&mut slot.parked).len() + usize::from(had_tidy_parked);
                (jobs, parked_len, Arc::clone(&slot.store))
            };
            state.parked = state.parked.saturating_sub(parked_len);
            for job in jobs {
                if let Some(task) = job.task_thread {
                    to_interrupt.push(task);
                }
                if let Some(timer) = match &job.stage {
                    JobStage::Backoff { timer, .. } => *timer,
                    _ => None,
                } {
                    to_cancel_timer.push(timer);
                }
                if let Some(manifest) = job.manifest {
                    jobs_to_persist.push(PendingJobPersist {
                        store: Arc::clone(&store),
                        manifest,
                    });
                }
                state.dec_busy(job.busy);
            }
            clear_bot_collect_tracking(&mut state, bot_id, &to_interrupt);
            state.tidy_by_task.retain(|_, (bot, _)| bot != bot_id);
            self.cv.notify_all();
        }
        // Best-effort persist queued manifests so pending state is not lost.
        for item in jobs_to_persist {
            let _ = self.persist_pending(&item.store, &item.manifest);
        }
        for timer in to_cancel_timer {
            let _ = self.host.cancel_callback(timer);
        }
        for task in to_interrupt {
            let _ = self.host.interrupt_thread(&task);
            let _ = self.host.retire_thread(&task);
        }
        self.notify();
    }

    pub(super) fn converge_closed_threads(self: &Arc<Self>, closed: &[ThreadId]) {
        for thread_id in closed {
            let mut recall_root: Option<RootTurnKey> = None;
            let mut collect_ref: Option<(BotId, u64)> = None;
            {
                let mut state = self.lock_state();
                if let Some(root) = state.recall_by_task.remove(thread_id) {
                    recall_root = Some(root);
                }
                if let Some(item) = state.collect_by_task.remove(thread_id) {
                    collect_ref = Some(item);
                }
                state.corrections.remove(thread_id);
                state
                    .turn_snapshots
                    .retain(|root, _| &root.thread_id != thread_id);
            }
            if let Some(root) = recall_root {
                self.cleanup_recall_closed(&root);
            }
            if let Some((bot_id, job_id)) = collect_ref {
                self.fail_collect_task(
                    &bot_id,
                    job_id,
                    thread_id,
                    "collector task thread closed".to_owned(),
                );
            }
        }
    }

    fn cleanup_recall_closed(self: &Arc<Self>, root: &RootTurnKey) {
        let mut task: Option<ThreadId> = None;
        let mut timer: Option<agos_thread::TimerKey> = None;
        let mut bot_id: Option<BotId> = None;
        {
            let mut state = self.lock_state();
            if let Some(attempt) = state.recall.remove(root) {
                bot_id = Some(attempt.bot_id.clone());
                if let RecallStage::Active { task_thread } = attempt.stage {
                    task = Some(task_thread);
                }
                timer = attempt.timer;
                state.recall_by_task.retain(|_, r| r != root);
                state.recall_results.remove(root);
                state.dec_busy(attempt.busy);
                self.cv.notify_all();
            }
        }
        if let Some(timer) = timer {
            let _ = self.host.cancel_callback(timer);
        }
        if let Some(task) = task {
            let _ = self.host.interrupt_thread(&task);
            let _ = self.host.retire_thread(&task);
        }
        if let Some(bot_id) = bot_id {
            self.maybe_start_tidy(&bot_id);
        }
        self.notify();
    }

    pub(super) fn on_thread_closed(self: &Arc<Self>, bot_id: &BotId, thread_id: &ThreadId) {
        let _ = bot_id;
        let mut recall_root: Option<RootTurnKey> = None;
        {
            let mut state = self.lock_state();
            if let Some(root) = state.recall_by_task.remove(thread_id) {
                recall_root = Some(root);
            }
            state
                .turn_snapshots
                .retain(|root, _| &root.thread_id != thread_id);
        }
        if let Some(root) = recall_root {
            self.cleanup_recall_closed(&root);
        }
        // Source threads closing cancel their pending retrieval attempts.
        let source_roots: Vec<RootTurnKey> = {
            let state = self.lock_state();
            state
                .recall
                .iter()
                .filter(|(root, _)| &root.thread_id == thread_id)
                .map(|(root, _)| root.clone())
                .collect()
        };
        for root in source_roots {
            self.cleanup_recall_closed(&root);
        }
    }

    pub(super) fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        let deadline = Instant::now() + timeout;
        let mut state = self.lock_state();
        loop {
            if state.shutting_down || self.shutting_down.load(Ordering::SeqCst) {
                return IdleStatus::ShuttingDown;
            }
            if state.busy_total() == 0 {
                return if state.parked > 0 {
                    IdleStatus::ParkedRemain {
                        count: state.parked,
                    }
                } else {
                    IdleStatus::Idle
                };
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return IdleStatus::Timeout;
            }
            let (next, _) = self
                .cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state = next;
        }
    }

    pub(super) fn shutdown(self: &Arc<Self>) {
        {
            let mut state = self.lock_state();
            if state.shutting_down {
                return;
            }
            state.shutting_down = true;
            self.shutting_down.store(true, Ordering::SeqCst);
            self.cv.notify_all();
        }
        // Wait briefly for orchestration workers to leave their current step.
        let deadline = Instant::now() + Duration::from_secs(2);
        {
            let mut state = self.lock_state();
            while state.workers_running > 0 {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                let (next, _) = self
                    .cv
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state = next;
            }
        }
        let mut tasks: Vec<ThreadId> = Vec::new();
        let mut timers: Vec<agos_thread::TimerKey> = Vec::new();
        let mut pending_persists: Vec<PendingJobPersist> = Vec::new();
        let mut raw_jobs: Vec<RawShutdownJob> = Vec::new();
        {
            let mut state = self.lock_state();
            for (_, attempt) in std::mem::take(&mut state.recall) {
                if let RecallStage::Active { task_thread } = attempt.stage {
                    tasks.push(task_thread);
                }
                if let Some(timer) = attempt.timer {
                    timers.push(timer);
                }
            }
            state.recall_by_task.clear();
            state.recall_results.clear();
            state.recall_seen.clear();
            state.turn_snapshots.clear();
            state.collect_by_task.clear();
            state.tidy_by_task.clear();
            state.corrections.clear();
            for (_, mut slot) in std::mem::take(&mut state.bots) {
                slot.deleted = true;
                if let Some(job) = slot.tidy_job.take() {
                    if let Some(task) = job.task_thread {
                        tasks.push(task);
                    }
                    if let crate::memory::queue::TidyStage::Backoff { timer, .. } = job.stage
                        && let Some(timer) = timer
                    {
                        timers.push(timer);
                    }
                }
                if let Some(timer) = slot.tidy_timer.take() {
                    timers.push(timer);
                }
                for job in slot.jobs {
                    if let Some(task) = job.task_thread {
                        tasks.push(task);
                    }
                    if let Some(timer) = match &job.stage {
                        JobStage::Backoff { timer, .. } => *timer,
                        _ => None,
                    } {
                        timers.push(timer);
                    }
                    if !job.persisted {
                        if let Some(manifest) = job.manifest {
                            pending_persists.push(PendingJobPersist {
                                store: Arc::clone(&slot.store),
                                manifest,
                            });
                        } else if let Some(settled) = job.settled {
                            raw_jobs.push(RawShutdownJob {
                                store: Arc::clone(&slot.store),
                                settled,
                                date: job.date,
                            });
                        }
                    }
                }
            }
            state.busy_pending = 0;
            state.busy_active = 0;
            state.busy_retiring = 0;
            state.parked = 0;
            self.cv.notify_all();
        }
        for raw in raw_jobs {
            if let Ok(history) = self
                .history
                .thread_history(&raw.settled.bot_id, &raw.settled.thread_id)
            {
                let fallback = self.host.ids().next_turn_id();
                let manifest =
                    collect::manifest_from_settled(&raw.settled, &history, &raw.date, fallback);
                pending_persists.push(PendingJobPersist {
                    store: raw.store,
                    manifest,
                });
            }
        }
        for item in pending_persists {
            let _ = self.persist_pending(&item.store, &item.manifest);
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
}
