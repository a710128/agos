//! Controlled host interface handed to one `(Bot, plugin)` instance.

use agos_domain::{
    BotId, CoreHookExecution, CoreHookScope, CoreHookStage, GateId, HistoryQuery, HistorySnapshot,
    IdGenerator, JsonValue, LogicalHistory, MessageId, PluginId, ThreadId, Timestamp, ToolCallId,
    TurnSettled,
};
use agos_model::ModelDriver;
use agos_thread::plugin_hooks::ThreadInfoView;
use agos_thread::{
    BusySnapshot, ForkPoint, GateOutcome, HostError, IdleStatus, OpaqueRow, SpawnError, TaskSpec,
    TimerKey, ToolSource, WakeInput, WorkCounts,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Options for `PluginHost::enqueue_plugin_block`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnqueueOptions {
    /// Whether the delivered synthetic input wakes the thread.
    pub wake: bool,
    /// Delivery mode (`steer` by default).
    pub delivery: agos_domain::Delivery,
}

impl Default for EnqueueOptions {
    fn default() -> Self {
        Self {
            wake: true,
            delivery: agos_domain::Delivery::Steer,
        }
    }
}

/// Query filter for `PluginHost::hook_ledger` (only own plugin records are returned).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HookLedgerQuery {
    /// Optional scope filter.
    pub scope: Option<CoreHookScope>,
    /// Optional stage filter.
    pub stage: Option<CoreHookStage>,
}

/// Query filter for `PluginHost::own_blocks` (P1b block projection; P1a returns empty).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OwnBlockQuery {
    /// Optional plugin kind filter.
    pub plugin_kind: Option<String>,
    /// Optional limit.
    pub limit: Option<usize>,
}

/// Read-only view of one canonical Plugin block (P1b envelope; defined for stable host API).
#[derive(Debug, Clone, PartialEq)]
pub struct PluginBlockView {
    /// Canonical message identifier.
    pub message_id: MessageId,
    /// Owning plugin identifier.
    pub plugin_id: PluginId,
    /// Documented plugin kind token.
    pub plugin_kind: String,
    /// Plugin block format version.
    pub format_version: u16,
    /// Deterministic rendered marker.
    pub marker: String,
    /// Model-visible body.
    pub body: String,
    /// Optional canonical structured data.
    pub data: Option<JsonValue>,
}

/// Plugin diagnostic report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginDiagnostic {
    /// Reporting plugin.
    pub plugin_id: PluginId,
    /// Diagnostic message.
    pub message: String,
}

impl PluginDiagnostic {
    /// Construct a diagnostic.
    pub fn new(plugin_id: PluginId, message: impl Into<String>) -> Self {
        Self {
            plugin_id,
            message: message.into(),
        }
    }
}

/// Controlled host interface for one `(Bot, plugin)` instance.
///
/// This interface intentionally exposes no DB/SQL handles, no state updates, no
/// arbitrary key-value write API, no plugin event envelope, and no raw lane submission.
pub trait PluginHost: Send + Sync {
    /// Owning Bot identifier.
    fn bot_id(&self) -> &BotId;
    /// Validated plugin config.
    fn config(&self) -> &JsonValue;
    /// Per-plugin data directory (0700, traversal-safe, deleted Bot refuses).
    fn data_dir(&self) -> Result<PathBuf, crate::PluginError>;
    /// Injected current timestamp.
    fn now(&self) -> Timestamp;
    /// Injected identifier generator.
    fn ids(&self) -> &dyn IdGenerator;

    /// Immutable thread metadata view for one Bot-owned thread.
    fn thread_info(&self, thread: &ThreadId) -> Result<ThreadInfoView, HostError>;
    /// List all Bot-owned live/persisted threads metadata.
    fn list_threads(&self) -> Result<Vec<ThreadInfoView>, HostError>;
    /// Logical history snapshot query.
    fn history(&self, thread: &ThreadId, query: HistoryQuery)
    -> Result<HistorySnapshot, HostError>;
    /// Full logical history.
    fn full_history(&self, thread: &ThreadId) -> Result<LogicalHistory, HostError>;
    /// Own Plugin block views (generic envelope; P1a returns empty safely).
    fn own_blocks(
        &self,
        thread: &ThreadId,
        query: &OwnBlockQuery,
    ) -> Result<Vec<PluginBlockView>, HostError>;
    /// Read-only core execution ledger records for this plugin on one thread.
    fn hook_ledger(
        &self,
        thread: &ThreadId,
        query: &HookLedgerQuery,
    ) -> Result<Vec<CoreHookExecution>, HostError>;
    /// Durable terminal root turns for this Bot.
    fn settled_turns(&self) -> Result<Vec<TurnSettled>, HostError>;
    /// Read-only core job/tool ledger rows for recovery adapters.
    fn ledger_rows(&self, thread: &ThreadId) -> Result<Vec<OpaqueRow>, HostError>;

    /// Runtime adjust thread hook mask for this plugin (next safe boundary).
    fn register_thread_hooks(
        &self,
        thread: &ThreadId,
        mask: agos_thread::plugin_hooks::ThreadHookMask,
    ) -> Result<(), HostError>;
    /// Runtime remove thread hook mask for this plugin (next safe boundary).
    fn unregister_thread_hooks(
        &self,
        thread: &ThreadId,
        mask: agos_thread::plugin_hooks::ThreadHookMask,
    ) -> Result<(), HostError>;

    /// Deliver one plugin block draft to a thread owned by this plugin or one with
    /// this plugin's registered hooks (validated by core; P1b block envelope pending).
    fn enqueue_plugin_block(
        &self,
        thread: &ThreadId,
        draft: agos_thread::plugin_hooks::PluginBlockDraft,
        opts: EnqueueOptions,
    ) -> Result<MessageId, HostError>;

    /// Create an owned task thread (Automated, owned_by=plugin).
    fn spawn_task_thread(&self, spec: TaskSpec) -> Result<ThreadId, HostError>;
    /// Capture a fork point through the source lane.
    fn capture_fork_point(&self, thread: &ThreadId) -> Result<ForkPoint, HostError>;
    /// Create an owned task thread from a previously captured fork point.
    fn spawn_task_thread_at(&self, point: ForkPoint, spec: TaskSpec)
    -> Result<ThreadId, HostError>;
    /// Wake/enqueue input to a Bot-owned thread; arbitrary special content rejected.
    fn wake_thread(&self, thread: &ThreadId, input: WakeInput) -> Result<(), HostError>;
    /// Interrupt a Bot-owned thread cooperatively.
    fn interrupt_thread(&self, thread: &ThreadId) -> Result<bool, HostError>;
    /// Retire an ephemeral Bot-owned thread.
    fn retire_thread(&self, thread: &ThreadId) -> Result<(), HostError>;
    /// Complete a pending pre-response gate.
    fn complete_turn_gate(
        &self,
        thread: &ThreadId,
        gate: &GateId,
        outcome: GateOutcome,
    ) -> Result<(), HostError>;
    /// Schedule a callback at an injected timestamp.
    fn schedule_callback(
        &self,
        at: Timestamp,
        callback: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<TimerKey, HostError>;
    /// Cancel a scheduled callback.
    fn cancel_callback(&self, key: TimerKey) -> bool;
    /// Try-spawn blocking work on the shared pool.
    fn spawn_blocking(&self, f: agos_thread::BoxedTask) -> Result<(), SpawnError>;
    /// Background/internal model driver.
    fn background_driver(&self) -> Arc<dyn ModelDriver>;
    /// Report one plugin diagnostic.
    fn diagnostics(&self, diagnostic: PluginDiagnostic);

    // Default plugin health helpers used by kernel adapters.
    #[doc(hidden)]
    fn busy_snapshot(&self) -> BusySnapshot {
        BusySnapshot::default()
    }
    #[doc(hidden)]
    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        let _ = timeout;
        IdleStatus::Idle
    }
    #[doc(hidden)]
    fn work_counts(&self) -> WorkCounts {
        WorkCounts::default()
    }
    #[doc(hidden)]
    fn background_thread(&self, thread: &ThreadId) -> Vec<ToolCallId> {
        let _ = thread;
        Vec::new()
    }
    #[doc(hidden)]
    fn cancel_thread_work(&self, thread: &ThreadId, reason: &str, wake: bool) -> Vec<ToolCallId> {
        let _ = (thread, reason, wake);
        Vec::new()
    }
    #[doc(hidden)]
    fn converge_closed_threads(&self, threads: &[ThreadId]) -> Result<(), HostError> {
        let _ = threads;
        Ok(())
    }
    #[doc(hidden)]
    fn tool_source(&self) -> Option<Arc<dyn ToolSource>> {
        None
    }
}
