//! `MemorySubsystem` orchestration: hooks bundle, retrieval gate, collector queue,
//! startup reconciliation, busy accounting, and lifecycle runtime.
//!
//! Spec: docs/architecture/memory-retrieval.md, docs/architecture/memory-store.md

use crate::memory::collect::COLLECT_TASK_TAG;
use crate::memory::config::MemoryConfig;
use crate::memory::evidence::HistorySourceAdapter;
use crate::memory::queue::{
    BusySlot, CollectorJob, ParkedJob, ParkedTidy, RecallAttempt, TIDY_TASK_TAG, TidyJob,
    civil_date_from_unix_ms,
};
use crate::memory::recall::RECALL_TASK_TAG;
use crate::memory::render::{
    ContextMetrics, ContextSize, USAGE_SYSTEM_MARKER, measure_context_size, render_context,
    usage_system_content,
};
use crate::memory::store::{BotStore, MemoryViewHandle};
use crate::memory::tools::{HistoryPort, MemoryTools};
use agos_domain::{
    BotId, ContentBlock, HookStateEntry, HookStateScope, ItemType, JsonValue, MemoryContextPayload,
    MessageSource, Provenance, RootTurnKey, SpecialKind, SpecialPayload, ThreadId, ThreadOrigin,
    TurnSettled,
};
use agos_model::{SystemSection, render_marked_block, render_special, render_special_block};
use agos_thread::{
    BusySnapshot, ContextHook, ExtError, ExtensionRuntime, GateDecision, HistorySource, HookHost,
    IdleStatus, LifecycleObserver, PreResponseCtx, PreResponseGate, RestoreCtx,
    SpecialBlockProposal, SpecialBoundary, TaskContext, ThreadHost, ToolCallRequest, ToolError,
    ToolExecution, ToolSource, ToolSpec, WorkCounts,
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

/// Build one wake=true synthetic inbox item carrying a single `TaskInstruction`.
pub(crate) fn task_instruction_item(
    id: agos_domain::MessageId,
    task_kind: agos_domain::TaskInstructionKind,
    task_version: &str,
    body: String,
    dedup_key: String,
    now: agos_domain::Timestamp,
) -> Result<agos_domain::InboxItem, agos_domain::SpecialBlockError> {
    let payload = SpecialPayload::TaskInstruction(agos_domain::TaskInstructionPayload {
        task_kind,
        task_version: task_version.to_owned(),
        body,
    })
    .sanitize_markers();
    let block = agos_domain::SpecialBlock::new(payload, Provenance::System)?;
    let item = agos_domain::InboxItem::from_parts(
        id,
        agos_domain::ItemType::Synthetic,
        agos_domain::Delivery::Steer,
        true,
        MessageSource::System,
        vec![ContentBlock::special(block)],
        dedup_key,
        None,
        now,
    );
    agos_domain::validate_special_inbox_item(&item)?;
    Ok(item)
}

/// Build one wake=true synthetic inbox item carrying a single `Correction`.
pub(crate) fn correction_item(
    id: agos_domain::MessageId,
    previous_error: &str,
    task_ref: agos_domain::CorrectionTaskRef,
    correction_attempt: u32,
    dedup_key: String,
    now: agos_domain::Timestamp,
) -> Result<agos_domain::InboxItem, agos_domain::SpecialBlockError> {
    let payload = SpecialPayload::Correction(agos_domain::CorrectionPayload {
        previous_error: clean_correction_error(previous_error),
        task_ref,
        correction_attempt,
    })
    .sanitize_markers();
    let block = agos_domain::SpecialBlock::new(payload, Provenance::System)?;
    let item = agos_domain::InboxItem::from_parts(
        id,
        agos_domain::ItemType::Synthetic,
        agos_domain::Delivery::Steer,
        true,
        MessageSource::System,
        vec![ContentBlock::special(block)],
        dedup_key,
        None,
        now,
    );
    agos_domain::validate_special_inbox_item(&item)?;
    Ok(item)
}

fn clean_correction_error(error: &str) -> String {
    let cleaned = error
        .chars()
        .map(|ch| match ch {
            '\n' | '\r' | '\t' => ' ',
            other if other.is_control() => ' ',
            other => other,
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let trimmed: String = cleaned.chars().take(360).collect();
    if trimmed.is_empty() {
        "validation failed".to_owned()
    } else {
        trimmed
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

    /// Tool hook bundle exposing the four read-only memory tools.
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

const MEMORY_REVISION_STATE_KEY: &str = "memory.last_memory_revision";
const MEMORY_CONTEXT_THREAD_STATE_KEY: &str = "memory.last_context";
const MEMORY_CONTEXT_ROOT_STATE_KEY: &str = "memory.context";

fn state_u64(value: Option<&JsonValue>) -> Option<u64> {
    match value {
        Some(JsonValue::Unsigned(value)) => Some(*value),
        Some(JsonValue::Integer(value)) if *value >= 0 => u64::try_from(*value).ok(),
        _ => None,
    }
}

fn body_hash(body: &str) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in body.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

fn context_thread_state_value(hash: &str, body: &str) -> JsonValue {
    JsonValue::Object(BTreeMap::from([
        (
            "chars".to_owned(),
            JsonValue::Integer(body.chars().count() as i64),
        ),
        ("hash".to_owned(), JsonValue::String(hash.to_owned())),
    ]))
}

fn context_turn_state_value(status: &str, hash: Option<&str>) -> JsonValue {
    let mut map = BTreeMap::from([("status".to_owned(), JsonValue::String(status.to_owned()))]);
    if let Some(hash) = hash {
        map.insert("hash".to_owned(), JsonValue::String(hash.to_owned()));
    }
    JsonValue::Object(map)
}

fn state_hash(value: Option<&JsonValue>) -> Option<String> {
    match value {
        Some(JsonValue::Object(map)) => match map.get("hash") {
            Some(JsonValue::String(hash)) => Some(hash.clone()),
            _ => None,
        },
        _ => None,
    }
}

fn revision_state_entry(value: u64) -> Option<HookStateEntry> {
    HookStateEntry::new(
        HookStateScope::Thread,
        MEMORY_REVISION_STATE_KEY,
        JsonValue::Integer(value as i64),
    )
    .ok()
}

struct MemoryContextHook {
    inner: Arc<Inner>,
}

impl MemoryContextHook {
    fn is_user_chat(ctx: &agos_thread::WakeCtx) -> bool {
        ctx.task_context.origin == ThreadOrigin::User
            && !ctx.task_context.is_internal()
            && ctx.task_tag.is_none()
    }

    fn effective_root_trigger(ctx: &agos_thread::WakeCtx) -> agos_domain::MessageId {
        let trigger_is_restart = ctx.history.iter_messages().any(|message| {
            message.id == ctx.root.trigger_message_id
                && message.content.iter().any(|block| match block {
                    ContentBlock::Special(special) => special.kind == SpecialKind::RestartNotice,
                    _ => false,
                })
        });
        if trigger_is_restart {
            ctx.history
                .iter_events()
                .filter_map(|event| match &event.payload {
                    agos_domain::EventPayload::TurnResumed(payload) => {
                        Some(payload.trigger_message_id.clone())
                    }
                    _ => None,
                })
                .last()
                .unwrap_or_else(|| ctx.root.trigger_message_id.clone())
        } else {
            ctx.root.trigger_message_id.clone()
        }
    }

    fn existing_change_to_revision(
        history: &agos_domain::LogicalHistory,
        from: u64,
        to: u64,
    ) -> Option<u64> {
        history.iter_messages().find_map(|message| {
            if message.item_type != Some(ItemType::Synthetic) || message.content.len() != 1 {
                return None;
            }
            let [ContentBlock::Special(special)] = message.content.as_slice() else {
                return None;
            };
            if special.kind != SpecialKind::MemoryChange {
                return None;
            }
            match &special.payload {
                SpecialPayload::MemoryChange(block)
                    if block.from_revision == from && block.to_revision == to =>
                {
                    Some(block.to_revision)
                }
                _ => None,
            }
        })
    }
}

impl MemoryContextHook {
    fn wake_sync_proposals(&self, ctx: &agos_thread::WakeCtx) -> Vec<SpecialBlockProposal> {
        if !Self::is_user_chat(ctx) {
            return Vec::new();
        }
        let view_handle = {
            let state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.shutting_down {
                return Vec::new();
            }
            match state.bots.get(&ctx.bot_id) {
                Some(slot) if !slot.deleted => slot.view.clone(),
                _ => return Vec::new(),
            }
        };
        let view = view_handle.snapshot();
        if !view.is_writable() {
            return Vec::new();
        }
        let current = view.revision();
        let from = state_u64(ctx.hook_state.thread_value(MEMORY_REVISION_STATE_KEY)).unwrap_or(0);
        if current <= from {
            return Vec::new();
        }
        // Conservative recovery guard: if readonly history already contains the
        // exact canonical MemoryChange interval while hook state lags, only
        // advance hook state to that block's to_revision without appending.
        if let Some(to_revision) = Self::existing_change_to_revision(&ctx.history, from, current)
            && let Some(entry) = revision_state_entry(to_revision)
        {
            return vec![SpecialBlockProposal::state_update().with_state_update(entry)];
        }
        let Some(block) = view.memory_change_block(&self.inner.config, from, current) else {
            return Vec::new();
        };
        let payload = SpecialPayload::MemoryChange(block).sanitize_markers();
        if let Ok(rendered) = render_special_block(SpecialKind::MemoryChange, &payload) {
            self.inner.context_metrics.record_special_appended(
                &ctx.bot_id,
                SpecialKind::MemoryChange.as_str(),
                rendered.len() as u64,
            );
        }
        let Some(entry) = revision_state_entry(current) else {
            return Vec::new();
        };
        vec![
            SpecialBlockProposal::new(MessageSource::Memory, Provenance::Memory, payload)
                .with_state_update(entry),
        ]
    }
}

impl ContextHook for MemoryContextHook {
    fn special_proposals(
        &self,
        ctx: &agos_thread::WakeCtx,
        boundary: SpecialBoundary,
    ) -> Vec<SpecialBlockProposal> {
        if boundary == SpecialBoundary::WakeSync {
            return self.wake_sync_proposals(ctx);
        }
        if boundary != SpecialBoundary::FirstModelRequest || !Self::is_user_chat(ctx) {
            return Vec::new();
        }
        let root_trigger = Self::effective_root_trigger(ctx);
        if ctx
            .hook_state
            .root_value(&root_trigger, MEMORY_CONTEXT_ROOT_STATE_KEY)
            .is_some()
        {
            return Vec::new();
        }
        let root_entry = |status: &str, hash: Option<&str>| {
            HookStateEntry::new(
                HookStateScope::RootTurn {
                    trigger_message_id: root_trigger.clone(),
                },
                MEMORY_CONTEXT_ROOT_STATE_KEY,
                context_turn_state_value(status, hash),
            )
            .ok()
        };
        let Some(snapshot) = self.inner.ensure_turn_snapshot(&ctx.bot_id, &ctx.root) else {
            return root_entry("skipped", None)
                .map(|entry| vec![SpecialBlockProposal::state_update().with_state_update(entry)])
                .unwrap_or_default();
        };
        let Some(body) = snapshot.content else {
            return root_entry("skipped", None)
                .map(|entry| vec![SpecialBlockProposal::state_update().with_state_update(entry)])
                .unwrap_or_default();
        };
        let hash = body_hash(&body);
        if state_hash(ctx.hook_state.thread_value(MEMORY_CONTEXT_THREAD_STATE_KEY)).as_deref()
            == Some(hash.as_str())
        {
            self.inner.context_metrics.record_turn_reuse(&ctx.bot_id);
            return root_entry("reused", Some(&hash))
                .map(|entry| vec![SpecialBlockProposal::state_update().with_state_update(entry)])
                .unwrap_or_default();
        }
        self.inner.context_metrics.record_turn_append(&ctx.bot_id);
        let payload = SpecialPayload::MemoryContext(MemoryContextPayload { body: body.clone() })
            .sanitize_markers();
        if let Ok(rendered) = render_special_block(SpecialKind::MemoryContext, &payload) {
            self.inner.context_metrics.record_special_appended(
                &ctx.bot_id,
                SpecialKind::MemoryContext.as_str(),
                rendered.len() as u64,
            );
        }
        let Some(thread_entry) = HookStateEntry::new(
            HookStateScope::Thread,
            MEMORY_CONTEXT_THREAD_STATE_KEY,
            context_thread_state_value(&hash, &body),
        )
        .ok() else {
            return Vec::new();
        };
        let Some(root_entry) = root_entry("appended", Some(&hash)) else {
            return Vec::new();
        };
        vec![
            SpecialBlockProposal::new(MessageSource::Memory, Provenance::Memory, payload)
                .with_state_update(thread_entry)
                .with_state_update(root_entry),
        ]
    }

    fn initial_hook_state(&self, ctx: &TaskContext) -> Vec<HookStateEntry> {
        let view_handle = {
            let state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.shutting_down {
                return Vec::new();
            }
            match state.bots.get(&ctx.bot_id) {
                Some(slot) if !slot.deleted => slot.view.clone(),
                _ => return Vec::new(),
            }
        };
        let view = view_handle.snapshot();
        if !view.is_available() {
            return Vec::new();
        }
        revision_state_entry(view.revision())
            .map(|entry| vec![entry])
            .unwrap_or_default()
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
        // Per-request observation: every model request carrying historical
        // canonical special blocks reports carried block stats; MemoryContext
        // blocks aggregate into the overall carried memory-context size.
        let mut carried: Option<ContextSize> = None;
        for message in ctx.history.iter_messages() {
            for block in &message.content {
                if let ContentBlock::Special(special) = block
                    && let Ok(rendered) = render_special(special)
                {
                    let bytes = rendered.len() as u64;
                    self.inner.context_metrics.record_special_carried(
                        &ctx.bot_id,
                        special.kind.as_str(),
                        bytes,
                    );
                    if special.kind == SpecialKind::MemoryContext {
                        let size = measure_context_size(&rendered);
                        match &mut carried {
                            Some(total) => {
                                total.lines = total.lines.saturating_add(size.lines);
                                total.chars = total.chars.saturating_add(size.chars);
                                total.estimated_tokens =
                                    total.estimated_tokens.saturating_add(size.estimated_tokens);
                            }
                            None => carried = Some(size),
                        }
                    }
                }
            }
        }
        if let Some(size) = carried {
            self.inner.context_metrics.record(&ctx.bot_id, size);
            self.inner.context_metrics.record_turn_sent(&ctx.bot_id);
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
        let content = render_context(&view, &config, &today, recall.as_ref())
            .map(|body| agos_domain::sanitize_special_text(&body));
        let size = content.as_deref().and_then(|body| {
            let payload = MemoryContextPayload {
                body: body.to_owned(),
            };
            render_special_block(
                SpecialKind::MemoryContext,
                &SpecialPayload::MemoryContext(payload),
            )
            .ok()
            .map(|rendered| measure_context_size(&rendered))
        });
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
