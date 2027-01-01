//! `MemorySubsystem` orchestration: hooks bundle, retrieval gate, collector queue,
//! startup reconciliation, busy accounting, and lifecycle runtime.
//!
//! Spec: docs/architecture/memory-retrieval.md, docs/architecture/memory-store.md

use crate::memory::batch::{Batch, BatchActor, EvidenceResolver, StatePatch};
use crate::memory::collect::{self, COLLECT_CORRECTION_MARKER, COLLECT_TASK_TAG};
use crate::memory::config::MemoryConfig;
use crate::memory::evidence::{HistoryEvidenceResolver, HistorySourceAdapter};
use crate::memory::journal;
use crate::memory::queue::{
    BusySlot, CollectorJob, JobStage, ParkedJob, ParkedTidy, RecallAttempt, RecallStage,
    TIDY_TASK_TAG, TidyJob, civil_date_from_unix_ms, root_token,
};
use crate::memory::recall::RECALL_TASK_TAG;
use crate::memory::render::render_memory_tail_block;
use crate::memory::store::{BotStore, MemoryViewHandle, StoreError};
use crate::memory::tools::{HistoryPort, MemoryTools};
use agos_domain::{
    BotId, ContentBlock, Delivery, InboxItem, ItemType, MessageSource, Provenance, RootTurnKey,
    TaskTag, ThreadId, Timestamp, TurnId, TurnOutcome, TurnSettled,
};
use agos_model::{StableMarker, TailBlock};
use agos_thread::{
    BusySnapshot, ContextHook, Durability, ExtError, ExtensionRuntime, ForkOptions, GateDecision,
    HintSpec, HistorySource, HookHost, IdleStatus, LifecycleObserver, Ownership, PreResponseCtx,
    PreResponseGate, PriorityPolicy, ProjectionScope, RestoreCtx, TaskAnchor, TaskBudgets,
    TaskContext, TaskOrigin, TaskSpec, TaskWindow, ThreadHost, ToolCallRequest, ToolError,
    ToolExecution, ToolPolicy, ToolSource, ToolSpec, WorkCounts,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const COLLECT_MAX_TOOL_STEPS: u32 = 8;
const COLLECT_MAX_MODEL_CALLS: u32 = 16;

/// Construction/validation error for [`MemorySubsystem`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemorySubsystemError {
    message: String,
}

impl std::fmt::Display for MemorySubsystemError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for MemorySubsystemError {}

/// Public memory construction surface and hook provider.
pub struct MemorySubsystem {
    inner: Arc<Inner>,
}

pub(super) struct Inner {
    pub(super) config: MemoryConfig,
    pub(super) home: PathBuf,
    pub(super) host: Arc<dyn HookHost>,
    pub(super) history: Arc<dyn HistoryPort>,
    pub(super) state: Mutex<CoreState>,
    pub(super) cv: Condvar,
    pub(super) shutting_down: AtomicBool,
}

pub(super) struct BotSlot {
    pub(super) bot_id: BotId,
    pub(super) deleted: bool,
    pub(super) view: MemoryViewHandle,
    pub(super) tools: Arc<MemoryTools>,
    pub(super) store: Arc<Mutex<Option<BotStore>>>,
    pub(super) jobs: Vec<CollectorJob>,
    pub(super) parked: Vec<ParkedJob>,
    pub(super) worker_running: bool,
    pub(super) tidy_job: Option<TidyJob>,
    pub(super) tidy_timer: Option<agos_thread::TimerKey>,
    pub(super) tidy_timer_seq: u64,
    pub(super) tidy_parked: Option<ParkedTidy>,
}

pub(super) struct CoreState {
    pub(super) bots: BTreeMap<BotId, BotSlot>,
    pub(super) recall: BTreeMap<RootTurnKey, RecallAttempt>,
    pub(super) recall_by_task: BTreeMap<ThreadId, RootTurnKey>,
    pub(super) recall_results: BTreeMap<RootTurnKey, Option<crate::memory::render::RecallResult>>,
    pub(super) recall_seen: BTreeSet<RootTurnKey>,
    pub(super) collect_by_task: BTreeMap<ThreadId, (BotId, u64)>,
    pub(super) tidy_by_task: BTreeMap<ThreadId, (BotId, u64)>,
    pub(super) corrections: BTreeMap<ThreadId, String>,
    pub(super) busy_pending: usize,
    pub(super) busy_active: usize,
    pub(super) busy_retiring: usize,
    pub(super) parked: usize,
    pub(super) shutting_down: bool,
    pub(super) next_job_id: u64,
    pub(super) next_order: u64,
    pub(super) workers_running: usize,
    pub(super) diagnostics: Vec<String>,
}

impl CoreState {
    pub(super) fn new() -> Self {
        Self {
            bots: BTreeMap::new(),
            recall: BTreeMap::new(),
            recall_by_task: BTreeMap::new(),
            recall_results: BTreeMap::new(),
            recall_seen: BTreeSet::new(),
            collect_by_task: BTreeMap::new(),
            tidy_by_task: BTreeMap::new(),
            corrections: BTreeMap::new(),
            busy_pending: 0,
            busy_active: 0,
            busy_retiring: 0,
            parked: 0,
            shutting_down: false,
            next_job_id: 1,
            next_order: 1,
            workers_running: 0,
            diagnostics: Vec::new(),
        }
    }

    pub(super) fn add_diagnostic(&mut self, message: String) {
        if self.diagnostics.iter().any(|existing| existing == &message) {
            return;
        }
        self.diagnostics.push(message);
        if self.diagnostics.len() > 256 {
            self.diagnostics.remove(0);
        }
    }

    pub(super) fn next_job_ids(&mut self) -> (u64, u64) {
        let id = self.next_job_id;
        let order = self.next_order;
        self.next_job_id = self.next_job_id.saturating_add(1);
        self.next_order = self.next_order.saturating_add(1);
        (id, order)
    }
}

impl MemorySubsystem {
    /// Construct a memory subsystem from validated config and phase-one ports.
    pub fn new(
        config: MemoryConfig,
        home: impl Into<PathBuf>,
        host: Arc<dyn HookHost>,
        history: Arc<dyn HistorySource>,
    ) -> Result<Self, MemorySubsystemError> {
        config.validate().map_err(|error| MemorySubsystemError {
            message: error.to_string(),
        })?;
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                home: home.into(),
                host,
                history: Arc::new(HistorySourceAdapter { inner: history }),
                state: Mutex::new(CoreState::new()),
                cv: Condvar::new(),
                shutting_down: AtomicBool::new(false),
            }),
        })
    }

    /// Context hook bundle (registered after tools in the composition root).
    pub fn context_hooks(&self) -> Vec<Arc<dyn ContextHook>> {
        vec![Arc::new(MemoryContextHook {
            inner: Arc::clone(&self.inner),
        })]
    }

    /// Tool hook bundle exposing the five read-only memory tools.
    pub fn tool_hooks(&self) -> Vec<Arc<dyn ToolSource>> {
        vec![Arc::new(MemoryToolHook {
            inner: Arc::clone(&self.inner),
        })]
    }

    /// Lifecycle hook bundle (settled turns, closed threads, restore).
    pub fn lifecycle_hooks(&self) -> Vec<Arc<dyn LifecycleObserver>> {
        vec![Arc::new(MemoryLifecycleHook {
            inner: Arc::clone(&self.inner),
        })]
    }

    /// Pre-response gate bundle (retrieval gate).
    pub fn pre_response_gate(&self) -> Vec<Arc<dyn PreResponseGate>> {
        vec![Arc::new(MemoryGate {
            inner: Arc::clone(&self.inner),
        })]
    }

    /// Extension runtime handle.
    pub fn runtime(&self) -> Arc<dyn ExtensionRuntime> {
        Arc::new(MemoryRuntime {
            inner: Arc::clone(&self.inner),
        })
    }

    /// Current diagnostics snapshot (tests and troubleshooting).
    pub fn diagnostics(&self) -> Vec<String> {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.diagnostics.clone()
    }
}

struct MemoryContextHook {
    inner: Arc<Inner>,
}

impl ContextHook for MemoryContextHook {
    fn on_wake(&self, ctx: &agos_thread::WakeCtx) -> Vec<TailBlock> {
        if ctx.task_context.is_internal() || ctx.task_tag.is_some() {
            let correction = {
                let state = self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.corrections.get(&ctx.thread_id).cloned()
            };
            if let Some(text) = correction {
                return vec![TailBlock::context(
                    Provenance::System,
                    StableMarker::new(COLLECT_CORRECTION_MARKER),
                    text,
                )];
            }
            return Vec::new();
        }
        let (config, view_handle, recall) = {
            let state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.shutting_down {
                return Vec::new();
            }
            let Some(slot) = state.bots.get(&ctx.bot_id) else {
                return Vec::new();
            };
            if slot.deleted {
                return Vec::new();
            }
            let recall = state.recall_results.get(&ctx.root).cloned().flatten();
            (self.inner.config.clone(), slot.view.clone(), recall)
        };
        let view = view_handle.snapshot();
        let today = self.inner.date_now();
        match render_memory_tail_block(&view, &config, &today, recall.as_ref()) {
            Some(block) => vec![block],
            None => Vec::new(),
        }
    }
}

struct MemoryToolHook {
    inner: Arc<Inner>,
}

impl MemoryToolHook {
    fn tools_for(&self, bot_id: &BotId) -> Option<Arc<MemoryTools>> {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .bots
            .get(bot_id)
            .filter(|slot| !slot.deleted)
            .map(|slot| Arc::clone(&slot.tools))
    }
}

impl ToolSource for MemoryToolHook {
    fn specs(&self, ctx: &TaskContext) -> Vec<ToolSpec> {
        match self.tools_for(&ctx.bot_id) {
            Some(tools) => tools.specs(ctx),
            None => Vec::new(),
        }
    }

    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        match self.tools_for(&ctx.bot_id) {
            Some(tools) => tools.start(call, ctx),
            None => Err(ToolError::new("memory tool unavailable").with_code("unavailable")),
        }
    }
}

struct MemoryLifecycleHook {
    inner: Arc<Inner>,
}

impl LifecycleObserver for MemoryLifecycleHook {
    fn on_turn_settled(&self, settled: &TurnSettled) {
        self.inner.on_turn_settled(settled);
    }

    fn on_thread_closed(&self, bot_id: &BotId, thread_id: &ThreadId) {
        self.inner.on_thread_closed(bot_id, thread_id);
    }

    fn on_restore(&self, ctx: &RestoreCtx) {
        let _ = ctx;
    }
}

struct MemoryGate {
    inner: Arc<Inner>,
}

impl PreResponseGate for MemoryGate {
    fn prepare_turn(&self, ctx: &PreResponseCtx, host: &dyn ThreadHost) -> GateDecision {
        self.inner.prepare_turn(ctx, host)
    }
}

struct MemoryRuntime {
    inner: Arc<Inner>,
}

impl ExtensionRuntime for MemoryRuntime {
    fn name(&self) -> &str {
        "memory"
    }

    fn startup(&self, active_bots: &[BotId]) -> Result<(), ExtError> {
        self.inner.startup(active_bots)
    }

    fn restore_thread(&self, _ctx: &RestoreCtx) -> Result<(), ExtError> {
        Ok(())
    }

    fn bot_created(&self, bot_id: &BotId) -> Result<(), ExtError> {
        self.inner.open_bot(bot_id)?;
        self.inner.schedule_worker_if_needed(bot_id);
        self.inner.schedule_tidy_check(bot_id);
        Ok(())
    }

    fn bot_deleted(&self, bot_id: &BotId) -> Result<(), ExtError> {
        self.inner.bot_deleted(bot_id);
        Ok(())
    }

    fn busy_snapshot(&self) -> BusySnapshot {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .busy_snapshot()
    }

    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        self.inner.wait_idle(timeout)
    }

    fn work_counts(&self) -> WorkCounts {
        WorkCounts::default()
    }

    fn converge_closed_threads(&self, closed_threads: &[ThreadId]) -> Result<(), ExtError> {
        self.inner.converge_closed_threads(closed_threads);
        Ok(())
    }

    fn shutdown(&self) -> Result<(), ExtError> {
        self.inner.shutdown();
        Ok(())
    }
}

impl CoreState {
    fn busy_snapshot(&self) -> BusySnapshot {
        BusySnapshot {
            pending: self.busy_pending,
            active: self.busy_active,
            retiring: self.busy_retiring,
        }
    }

    fn busy_total(&self) -> usize {
        self.busy_pending + self.busy_active + self.busy_retiring
    }

    pub(super) fn dec_busy(&mut self, slot: BusySlot) {
        match slot {
            BusySlot::Pending => self.busy_pending = self.busy_pending.saturating_sub(1),
            BusySlot::Active => self.busy_active = self.busy_active.saturating_sub(1),
        }
    }

    pub(super) fn move_busy(&mut self, from: BusySlot, to: BusySlot) {
        if from == to {
            return;
        }
        self.dec_busy(from);
        match to {
            BusySlot::Pending => self.busy_pending += 1,
            BusySlot::Active => self.busy_active += 1,
        }
    }
}

impl Inner {
    pub(super) fn date_now(&self) -> String {
        civil_date_from_unix_ms(self.host.now().as_unix_millis())
    }

    pub(super) fn lock_state(&self) -> std::sync::MutexGuard<'_, CoreState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn notify(&self) {
        self.cv.notify_all();
    }

    pub(super) fn spawn_async<F>(f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let _ = std::thread::Builder::new()
            .name("agos-mem-worker".to_owned())
            .spawn(f);
    }

    fn open_bot(self: &Arc<Self>, bot_id: &BotId) -> Result<(), ExtError> {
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

    fn startup(self: &Arc<Self>, active_bots: &[BotId]) -> Result<(), ExtError> {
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

    fn resume_bot(self: &Arc<Self>, bot_id: &BotId) -> Result<(), ExtError> {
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
            if turn.task_tag.is_some() {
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

    pub(super) fn root_for(&self, bot_id: &BotId) -> PathBuf {
        crate::memory::store::memory_root_for(&self.home, bot_id)
    }

    fn bot_deleted(self: &Arc<Self>, bot_id: &BotId) {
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

    fn converge_closed_threads(self: &Arc<Self>, closed: &[ThreadId]) {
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

    fn on_thread_closed(self: &Arc<Self>, bot_id: &BotId, thread_id: &ThreadId) {
        let _ = bot_id;
        let mut recall_root: Option<RootTurnKey> = None;
        {
            let mut state = self.lock_state();
            if let Some(root) = state.recall_by_task.remove(thread_id) {
                recall_root = Some(root);
            }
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

    pub(super) fn schedule_worker_if_needed(self: &Arc<Self>, bot_id: &BotId) {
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
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                priority: PriorityPolicy::LowFloor(200),
                model_projection: ProjectionScope::TaskScoped(TaskWindow::with_default_recent(
                    TaskAnchor::RootTurn(job.root.clone()),
                )),
                driver: None,
                tool_policy: ToolPolicy::Allow(MemoryTools::read_only_tool_names()),
                task_tag: Some(TaskTag::new(COLLECT_TASK_TAG)),
                budgets: TaskBudgets {
                    max_tool_steps: Some(COLLECT_MAX_TOOL_STEPS),
                    max_model_calls: Some(COLLECT_MAX_MODEL_CALLS),
                    deadline_ms: None,
                },
                hint: Some(HintSpec::new(instruction.clone())),
            },
        };
        let task_result = self.host.spawn_task_thread(spec);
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
        let item = InboxItem::from_parts(
            self.host.ids().next_message_id(),
            ItemType::Synthetic,
            Delivery::Steer,
            true,
            MessageSource::System,
            vec![ContentBlock::text(instruction, Provenance::System)],
            format!("collect:{}:{}", manifest.root_turn_id, now.as_unix_millis()),
            None,
            now,
        );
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
                state.corrections.remove(task_id);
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
        let correction = collect::correction_instruction(&error, &manifest);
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
            vec![ContentBlock::text(correction, Provenance::System)],
            format!("collect:correction:{}:{}", job_id, corrections + 1),
            None,
            now,
        );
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

    fn fail_collect_task(
        self: &Arc<Self>,
        bot_id: &BotId,
        job_id: u64,
        task_thread: &ThreadId,
        diagnostic: String,
    ) {
        {
            let mut state = self.lock_state();
            state.collect_by_task.remove(task_thread);
            state.corrections.remove(task_thread);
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
                state.corrections.remove(task_id);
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

    fn on_turn_settled(self: &Arc<Self>, settled: &TurnSettled) {
        let tag = settled.task_tag.as_ref().map(|tag| tag.as_str());
        match tag {
            Some(RECALL_TASK_TAG) => self.handle_recall_task_settled(settled),
            Some(COLLECT_TASK_TAG) => self.handle_collect_task_settled(settled),
            Some(TIDY_TASK_TAG) => self.handle_tidy_task_settled(settled),
            Some(_) => {}
            None => self.handle_source_settled(settled),
        }
    }

    fn handle_source_settled(self: &Arc<Self>, settled: &TurnSettled) {
        {
            let mut state = self.lock_state();
            state.recall_results.remove(&settled.root);
            state.recall_seen.remove(&settled.root);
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

    fn handle_collect_task_settled(self: &Arc<Self>, settled: &TurnSettled) {
        let task_thread = settled.thread_id.clone();
        let target = {
            let mut state = self.lock_state();
            let Some((bot_id, job_id)) = state.collect_by_task.get(&task_thread).cloned() else {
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

impl Inner {
    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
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

    fn shutdown(self: &Arc<Self>) {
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

type SnapshotJob = (CollectorJob, Arc<Mutex<Option<BotStore>>>, MemoryViewHandle);

struct RawShutdownJob {
    store: Arc<Mutex<Option<BotStore>>>,
    settled: TurnSettled,
    date: String,
}

pub(super) fn clear_bot_collect_tracking(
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
    for task_id in task_ids {
        state.corrections.remove(&task_id);
    }
}

struct PendingJobPersist {
    store: Arc<Mutex<Option<BotStore>>>,
    manifest: crate::memory::state::PendingManifest,
}
