//! `MemorySubsystem` orchestration: hooks bundle, retrieval gate, collector queue,
//! startup reconciliation, busy accounting, and lifecycle runtime.
//!
//! Spec: docs/architecture/memory-retrieval.md, docs/architecture/memory-store.md

use crate::memory::collect::{COLLECT_CORRECTION_MARKER, COLLECT_TASK_TAG};
use crate::memory::config::MemoryConfig;
use crate::memory::evidence::HistorySourceAdapter;
use crate::memory::queue::{
    BusySlot, CollectorJob, ParkedJob, ParkedTidy, RecallAttempt, TIDY_TASK_TAG, TidyJob,
    civil_date_from_unix_ms,
};
use crate::memory::recall::RECALL_TASK_TAG;
use crate::memory::render::{
    ContextMetrics, ContextSize, USAGE_SYSTEM_MARKER, measure_context_size,
    render_memory_tail_block, usage_system_content,
};
use crate::memory::store::{BotStore, MemoryViewHandle};
use crate::memory::tools::{HistoryPort, MemoryTools};
use agos_domain::{BotId, Provenance, RootTurnKey, ThreadId, ThreadOrigin, TurnSettled};
use agos_model::{StableMarker, SystemSection, TailBlock, render_marked_block};
use agos_thread::{
    BusySnapshot, ContextHook, ExtError, ExtensionRuntime, GateDecision, HistorySource, HookHost,
    IdleStatus, LifecycleObserver, PreResponseCtx, PreResponseGate, RestoreCtx, TaskContext,
    ThreadHost, ToolCallRequest, ToolError, ToolExecution, ToolSource, ToolSpec, WorkCounts,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

mod collector;
mod lifecycle;

pub(in crate::memory) use collector::clear_bot_collect_tracking;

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
    pub(super) context_metrics: ContextMetrics,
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

/// Frozen dynamic memory context for one root turn.
#[derive(Debug, Clone)]
pub(super) struct TurnMemorySnapshot {
    pub(super) bot_id: BotId,
    /// Rendered `<agos_memory_context>` bytes; `None` when the frozen snapshot
    /// is empty (no injectable content at materialization time).
    pub(super) content: Option<String>,
    pub(super) size: Option<ContextSize>,
}

pub(super) struct CoreState {
    pub(super) bots: BTreeMap<BotId, BotSlot>,
    pub(super) recall: BTreeMap<RootTurnKey, RecallAttempt>,
    pub(super) recall_by_task: BTreeMap<ThreadId, RootTurnKey>,
    pub(super) recall_results: BTreeMap<RootTurnKey, Option<crate::memory::render::RecallResult>>,
    pub(super) recall_seen: BTreeSet<RootTurnKey>,
    pub(super) turn_snapshots: BTreeMap<RootTurnKey, TurnMemorySnapshot>,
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
            turn_snapshots: BTreeMap::new(),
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
                context_metrics: ContextMetrics::new(),
            }),
        })
    }

    /// Shared runtime observation metrics for generated memory context blocks.
    pub fn context_metrics(&self) -> ContextMetrics {
        self.inner.context_metrics.clone()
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

    /// Number of currently cached per-root-turn frozen memory snapshots.
    pub fn active_turn_snapshot_count(&self) -> usize {
        self.inner.lock_state().turn_snapshots.len()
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

impl MemoryContextHook {
    fn internal_correction(&self, ctx: &agos_thread::WakeCtx) -> Vec<TailBlock> {
        if !(ctx.task_context.is_internal() || ctx.task_tag.is_some()) {
            return Vec::new();
        }
        let correction = {
            let state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.corrections.get(&ctx.thread_id).cloned()
        };
        match correction {
            Some(text) => vec![TailBlock::context(
                Provenance::System,
                StableMarker::new(COLLECT_CORRECTION_MARKER),
                text,
            )],
            None => Vec::new(),
        }
    }

    fn is_user_chat(ctx: &agos_thread::WakeCtx) -> bool {
        ctx.task_context.origin == ThreadOrigin::User
            && !ctx.task_context.is_internal()
            && ctx.task_tag.is_none()
    }
}

impl ContextHook for MemoryContextHook {
    fn on_wake(&self, ctx: &agos_thread::WakeCtx) -> Vec<TailBlock> {
        if !Self::is_user_chat(ctx) {
            // Internal memory tasks keep only their task-local correction
            // block; every other automated thread gets no main memory context.
            return self.internal_correction(ctx);
        }
        let Some(snapshot) = self.inner.ensure_turn_snapshot(&ctx.bot_id, &ctx.root) else {
            return Vec::new();
        };
        let Some(content) = snapshot.content else {
            return Vec::new();
        };
        if let Some(size) = snapshot.size {
            self.inner.context_metrics.record(&ctx.bot_id, size);
        }
        vec![TailBlock::context(
            Provenance::Memory,
            StableMarker::new(agos_model::MEMORY_CONTEXT_MARKER),
            content,
        )]
    }

    fn system_sections(&self, ctx: &agos_thread::WakeCtx) -> Vec<SystemSection> {
        // Static usage is a Bot/config-level static system section: every
        // thread (including Automated forks such as recall/collector) must
        // inherit the exact same system prefix for prompt cache reuse.
        {
            let state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.shutting_down {
                return Vec::new();
            }
            match state.bots.get(&ctx.bot_id) {
                Some(slot) if !slot.deleted => {}
                _ => return Vec::new(),
            }
        }
        // Static usage is identical for every Thread whenever memory is
        // enabled (including empty-memory turns) so provider system prefix
        // bytes stay cache-consistent across source threads and forks.
        let content = usage_system_content();
        let rendered = render_marked_block(USAGE_SYSTEM_MARKER, content);
        self.inner
            .context_metrics
            .record_system_prompt(&ctx.bot_id, measure_context_size(&rendered));
        vec![SystemSection::new(
            Provenance::Memory,
            USAGE_SYSTEM_MARKER,
            content,
        )]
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
        // Visible tools are the same Bot-level registry for every thread and
        // fork; dispatch authorization (not spec filtering) enforces policy.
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
    /// Return the frozen per-root-turn dynamic memory snapshot, materializing
    /// it exactly once at the first request of the root turn.
    pub(super) fn ensure_turn_snapshot(
        self: &Arc<Self>,
        bot_id: &BotId,
        root: &RootTurnKey,
    ) -> Option<TurnMemorySnapshot> {
        let (config, view_handle, recall) = {
            let state = self.lock_state();
            if state.shutting_down {
                return None;
            }
            let slot = state.bots.get(bot_id)?;
            if slot.deleted {
                return None;
            }
            if let Some(snapshot) = state.turn_snapshots.get(root) {
                return Some(snapshot.clone());
            }
            let recall = state.recall_results.get(root).cloned().flatten();
            (self.config.clone(), slot.view.clone(), recall)
        };
        let view = view_handle.snapshot();
        let today = self.date_now();
        let content =
            render_memory_tail_block(&view, &config, &today, recall.as_ref()).map(|b| b.content);
        let size = content.as_deref().map(measure_context_size);
        let snapshot = TurnMemorySnapshot {
            bot_id: bot_id.clone(),
            content,
            size,
        };
        let mut state = self.lock_state();
        if state.shutting_down {
            return None;
        }
        let slot = state.bots.get(bot_id)?;
        if slot.deleted {
            return None;
        }
        if let Some(existing) = state.turn_snapshots.get(root) {
            return Some(existing.clone());
        }
        state.turn_snapshots.insert(root.clone(), snapshot.clone());
        self.context_metrics.record_turn(bot_id, snapshot.size);
        Some(snapshot)
    }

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

    pub(super) fn root_for(&self, bot_id: &BotId) -> PathBuf {
        crate::memory::store::memory_root_for(&self.home, bot_id)
    }

    fn on_turn_settled(self: &Arc<Self>, settled: &TurnSettled) {
        let tag = settled.task_tag.as_ref().map(|tag| tag.as_str());
        match tag {
            Some(RECALL_TASK_TAG) => self.handle_recall_task_settled(settled),
            Some(COLLECT_TASK_TAG) => self.handle_collect_task_settled(settled),
            Some(TIDY_TASK_TAG) => self.handle_tidy_task_settled(settled),
            Some(_) => {}
            None => {
                if settled.origin == ThreadOrigin::User {
                    self.handle_source_settled(settled);
                }
            }
        }
    }
}

struct RawShutdownJob {
    store: Arc<Mutex<Option<BotStore>>>,
    settled: TurnSettled,
    date: String,
}

struct PendingJobPersist {
    store: Arc<Mutex<Option<BotStore>>>,
    manifest: crate::memory::state::PendingManifest,
}
