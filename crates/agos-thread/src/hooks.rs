//! Generic Thread hook contracts and HookHost capability port.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/tools.md
//!
//! `agos-thread` only defines generic extension points. Concrete extension
//! hooks/runtimes are constructed by the L2 composition root (or L1 memory
//! hooks) and injected into the kernel registry.

use std::collections::{BTreeMap, HashSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use agos_domain::events::EventPayload;
use agos_domain::{
    BotId, ErrorInfo, Message, MessageId, ThreadId, Timestamp, ToolCallId, ToolCallStatus, TurnId,
};
use serde_json::Value;

use crate::clock::IdSource;
use crate::thread::{Thread, ThreadTxn};

/// Generic waitability classification of a tool definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ToolWaitability {
    /// Tool may run as a background/awaitable Job across a Step boundary.
    Waitable,
    /// Tool finishes inside the current Step and is never awaitable.
    NonWaitable,
}

/// Generic tool definition exposed by a `ToolHook`.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolSpec {
    /// Tool name.
    pub name: String,
    /// Optional human-readable description.
    pub description: Option<String>,
    /// JSON-schema parameters object.
    pub parameters: Value,
    /// Current waitability classification (never persisted).
    pub waitability: ToolWaitability,
}

impl ToolSpec {
    /// Construct a tool specification.
    pub fn new(name: impl Into<String>, parameters: Value, waitability: ToolWaitability) -> Self {
        Self {
            name: name.into(),
            description: None,
            parameters,
            waitability,
        }
    }

    /// Attach a description.
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }
}

/// Generic tool call record owned by a Thread.
///
/// Waitability is intentionally absent: it is derived from the current tool
/// registry by tool name and never persisted.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolCallRecord {
    /// Canonical tool call identifier.
    pub call_id: ToolCallId,
    /// Turn that produced the call.
    pub turn_id: TurnId,
    /// Assistant reply message that contained the call block.
    pub reply_message_id: MessageId,
    /// Provider/model call id, if any.
    pub provider_call_id: Option<String>,
    /// Tool name.
    pub tool_name: String,
    /// Structured JSON input.
    pub input: Value,
    /// Bot-scoped idempotency key.
    pub idempotency_key: String,
    /// Generic call lifecycle status.
    pub status: ToolCallStatus,
    /// Structured result JSON for completed `ok` calls.
    pub result: Option<Value>,
    /// Error details for tool/execution failures.
    pub error: Option<ErrorInfo>,
    /// Start timestamp.
    pub started_at: Timestamp,
    /// Terminal timestamp, if terminal.
    pub finished_at: Option<Timestamp>,
}

impl ToolCallRecord {
    /// Return the canonical JSON text of this call input.
    pub fn input_json(&self) -> String {
        serde_json::to_string(&self.input).unwrap_or_else(|_| "{}".to_owned())
    }
}

/// One tool call started by a model response.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolStartRequest {
    /// Allocated canonical call identifier.
    pub call_id: ToolCallId,
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Assistant reply message identifier.
    pub reply_message_id: MessageId,
    /// Provider/model call identifier, if any.
    pub provider_call_id: Option<String>,
    /// Tool name.
    pub tool_name: String,
    /// Structured JSON input.
    pub input: Value,
    /// Bot-scoped idempotency key.
    pub idempotency_key: String,
    /// Attempt number (M2 is always 1).
    pub attempt: u32,
}

/// Context passed to `ToolHook::start_tool_calls`.
#[derive(Debug, Clone)]
pub struct ToolStartContext {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Calls to start in model response order.
    pub calls: Vec<ToolStartRequest>,
}

/// Context passed to `ToolHook::plan_background`.
#[derive(Debug, Clone)]
pub struct BackgroundPlanContext {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Currently started foreground tool calls in start order.
    pub started_calls: Vec<ToolCallRecord>,
}

/// One foreground-to-background conversion planned by a ToolHook.
#[derive(Debug, Clone)]
pub struct BackgroundToolPlan {
    /// Tool call being converted.
    pub call_id: ToolCallId,
    /// Extension event emitted before the running tool completion.
    pub extension_event: EventPayload,
    /// Running result JSON returned as the tool result.
    pub result: Value,
    /// Running result text appended as the tool result message.
    pub content: String,
    /// Synthetic reminder inbox items emitted in the same batch.
    pub inbox_items: Vec<InboxItemSpec>,
}

/// Inbox item data produced by a hook. IDs are allocated by the hook via host.
#[derive(Debug, Clone)]
pub struct InboxItemSpec {
    /// Full durable inbox item to enqueue.
    pub item: agos_domain::InboxItem,
}

/// Close context for one stale/unfinished tool during interrupt/terminate/delete.
#[derive(Debug, Clone)]
pub struct CloseToolContext {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Tool call being closed.
    pub tool_call: ToolCallRecord,
}

/// Context for closing remaining background work after all open tools.
#[derive(Debug, Clone)]
pub struct CloseRemainingContext {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// All closed tool call records in start order.
    pub closed_calls: Vec<ToolCallRecord>,
}

/// Context for recovery cleanup of one stale tool call.
#[derive(Debug, Clone)]
pub struct RecoverStaleToolContext {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Stale tool call being cancelled.
    pub tool_call: ToolCallRecord,
}

/// Context for recovery cleanup of remaining running background work.
#[derive(Debug, Clone)]
pub struct RecoverRemainingContext {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Stale tool calls already closed in this recovery pass.
    pub closed_calls: Vec<ToolCallRecord>,
}

/// Context for recovery reconciliation of extension-owned state.
#[derive(Debug, Clone)]
pub struct RecoverNotificationsContext {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
}

/// Context for lifecycle callbacks after an interrupt/terminate/delete.
#[derive(Debug, Clone)]
pub struct LifecycleEventContext {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Whether the Thread was newly tombstoned by this operation.
    pub affected: bool,
}

/// Context for child turn completion callbacks.
#[derive(Debug, Clone)]
pub struct ChildTurnFinishedContext {
    /// Child Thread that just finished a turn.
    pub thread_id: ThreadId,
    /// Terminal outcome summary.
    pub outcome: ChildTurnOutcome,
}

/// Terminal outcome of a child Thread turn for extension notification hooks.
#[derive(Debug, Clone)]
pub enum ChildTurnOutcome {
    /// Turn completed with concatenated text output.
    Completed {
        /// Final text output.
        output: String,
    },
    /// Turn failed terminally.
    Failed {
        /// Terminal error.
        error: ErrorInfo,
    },
}

/// Wake/context snapshot passed to context hooks.
#[derive(Debug, Clone)]
pub struct WakeContext {
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: ThreadId,
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Trigger message identifier.
    pub trigger_message_id: MessageId,
    /// Canonical messages after input delivery.
    pub messages: Vec<Message>,
}

/// Fork hook context.
#[derive(Debug, Clone)]
pub struct ForkHookContext {
    /// Source Bot.
    pub bot_id: BotId,
    /// Source Thread.
    pub source_thread_id: ThreadId,
    /// Forked Thread.
    pub fork_thread_id: ThreadId,
    /// Copied canonical history snapshot.
    pub messages: Vec<Message>,
}

/// Context contribution produced by a context hook.
#[derive(Debug, Clone)]
pub struct ContextContribution {
    /// Message to append to the model projection tail.
    pub message: Message,
}

/// Generic timer key submitted through [`HookHost`].
///
/// The key carries the owning Thread so extension timers can be routed back to
/// the correct Thread lane without kernel-side business interpretation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ThreadTimerKey {
    /// Extension timer associated with a generic tool call and an extension
    /// supplied timer kind label (opaque to `agos-thread`).
    Tool {
        /// Owning Thread.
        thread_id: ThreadId,
        /// Tool call the timer is associated with.
        call_id: ToolCallId,
        /// Extension-owned timer kind label.
        kind: String,
    },
    /// Opaque custom extension timer scoped to one Thread.
    Custom {
        /// Owning Thread.
        thread_id: ThreadId,
        /// Extension-owned timer key.
        key: String,
    },
}

impl ThreadTimerKey {
    /// Owning Thread for routing timer events back to its lane.
    pub fn thread_id(&self) -> &ThreadId {
        match self {
            Self::Tool { thread_id, .. } | Self::Custom { thread_id, .. } => thread_id,
        }
    }
}

/// A read-only row from the host's extension ledger.
///
/// The row kind label and JSON payload are owned by the extension package;
/// `agos-thread` itself never interprets them.
#[derive(Debug, Clone, PartialEq)]
pub struct HookLedgerRow {
    /// Extension-defined ledger row kind label.
    pub kind: String,
    /// Extension-defined JSON payload.
    pub payload: Value,
}

/// HookHost capability port implemented by the kernel.
///
/// It exposes routing, execution, timers, child creation, clock/ids, and
/// read-only runtime services without leaking storage connections, SQL, wire
/// DTOs, or provider SDKs into Thread or hooks.
pub trait HookHost: Send + Sync {
    /// Execute blocking extension work on the shared executor.
    fn spawn_blocking(&self, name: String, task: Box<dyn FnOnce() + Send + 'static>);

    /// Look up a live Thread handle by id.
    fn thread(&self, thread_id: &ThreadId) -> Option<Arc<Thread>>;

    /// Create a child Thread owned by `parent_thread_id`.
    fn create_child_thread(
        &self,
        parent_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<Arc<Thread>, String>;

    /// Create a fork child Thread from the source Thread's current state.
    fn fork_thread(
        &self,
        source_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<Arc<Thread>, String>;

    /// Register or replace a timer in the kernel global time thread.
    fn schedule_timer(&self, key: ThreadTimerKey, deadline_ms: u64);

    /// Cancel a timer so it can no longer fire.
    fn cancel_timer(&self, key: &ThreadTimerKey);

    /// Whether a timer token is still active for the owning Thread (lane-side
    /// cancellation re-check for already queued timer commands).
    fn timer_active(&self, _key: &ThreadTimerKey) -> bool {
        true
    }

    /// Release host-side bookkeeping for a timer after its lane/hook execution
    /// completes. Implementations must only finish the matching token so a
    /// cancelled or rescheduled timer is not affected.
    fn finish_timer(&self, _key: &ThreadTimerKey, _token: u64) {}

    /// Injected current timestamp.
    fn now(&self) -> Timestamp;

    /// Shared identifier source.
    fn ids(&self) -> IdSource;

    /// Active ModelDriver name.
    fn driver_name(&self) -> String;

    /// Active ModelDriver model/script name.
    fn model_name(&self) -> String;

    /// Read-only extension ledger rows for one Thread (opaque to `agos-thread`).
    fn extension_ledger(&self, _thread_id: &ThreadId) -> Vec<HookLedgerRow> {
        Vec::new()
    }
}

/// Generic extension work counts reported to the kernel scheduler metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExtensionWorkCounts {
    /// Currently running background extension work units.
    pub running: usize,
    /// Currently background-observed extension work units.
    pub backgrounded: usize,
}

/// Generic extension runtime port injected into the kernel by L2 composition.
///
/// `agos-thread` owns only this neutral contract; concrete extension runtimes
/// implement it without exposing tool/Job semantics to the kernel.
pub trait ExtensionRuntime: Send + Sync {
    /// Restore extension-owned state for one Thread before `Thread::restore`.
    fn restore_thread(&self, _thread_id: &ThreadId, _host: &dyn HookHost) {}

    /// Current generic extension work counts for scheduler metrics.
    fn work_counts(&self) -> ExtensionWorkCounts {
        ExtensionWorkCounts::default()
    }

    /// Converge extension work whose child Threads were closed elsewhere.
    fn converge_closed_threads(&self, _host: &dyn HookHost, _affected: &HashSet<ThreadId>) {}

    /// Cancel all in-flight extension work on kernel shutdown.
    fn shutdown(&self) {}
}

/// No-op extension runtime used when no extension runtime is injected.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopExtensionRuntime;

impl ExtensionRuntime for NoopExtensionRuntime {}

/// Read-only extension ledger source injected into the kernel by L2 composition.
///
/// The source returns opaque rows; the kernel forwards them through
/// `HookHost::extension_ledger` without interpreting tool/Job fields.
pub trait HookLedgerSource: Send + Sync {
    /// Read-only ledger rows for one Thread.
    fn ledger_rows(&self, _thread_id: &ThreadId) -> Vec<HookLedgerRow> {
        Vec::new()
    }
}

/// No-op read-only ledger source returning no rows.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopHookLedgerSource;

impl HookLedgerSource for NoopHookLedgerSource {}

/// Context hook extension point invoked in fixed registration order.
pub trait ContextHook: Send + Sync {
    /// Wake-time extension state synchronization placeholder.
    fn on_wake_sync(&self, _ctx: &WakeContext, _host: &dyn HookHost) -> Vec<ContextContribution> {
        Vec::new()
    }

    /// Pre-retrieval fork placeholder invoked after delivery and before model.requested.
    fn pre_retrieval(&self, _ctx: &WakeContext, _host: &dyn HookHost) {}

    /// Context block injection placeholder.
    fn inject_context(&self, _ctx: &WakeContext, _host: &dyn HookHost) -> Vec<ContextContribution> {
        Vec::new()
    }

    /// Fork tail injection placeholder.
    fn on_fork(&self, _ctx: &ForkHookContext, _host: &dyn HookHost) -> Vec<ContextContribution> {
        Vec::new()
    }

    /// Compaction hook placeholder.
    fn on_compact(&self, _ctx: &WakeContext, _host: &dyn HookHost) -> Vec<ContextContribution> {
        Vec::new()
    }
}

/// Tool extension hook invoked by Thread at generic tool call points.
pub trait ToolHook: Send + Sync {
    /// Current tool definitions keyed by name.
    fn tool_specs(&self, _thread_id: &ThreadId) -> Vec<ToolSpec> {
        Vec::new()
    }

    /// Extension-owned historical tool names referenced by restored/forked extension facts.
    fn historical_tool_names(&self, _thread_id: &ThreadId) -> Vec<String> {
        Vec::new()
    }

    /// Start tool calls after the model response batch has been published.
    fn start_tool_calls(&self, _ctx: ToolStartContext, _host: Arc<dyn HookHost>) {}

    /// Plan foreground-to-background conversions for the current Thread.
    fn plan_background(
        &self,
        _ctx: &BackgroundPlanContext,
        _host: &dyn HookHost,
    ) -> Vec<BackgroundToolPlan> {
        Vec::new()
    }

    /// Called after a child Thread's turn reaches a terminal state.
    fn on_child_turn_finished(&self, _ctx: &ChildTurnFinishedContext, _host: &dyn HookHost) {}

    /// Called when a generic extension timer fires in the owning Thread lane.
    ///
    /// The extension interprets [`ThreadTimerKey`] kinds; `agos-thread` does not
    /// assign concrete tool or background-work semantics.
    fn on_timer(
        &self,
        _thread_id: &ThreadId,
        _key: &ThreadTimerKey,
        _tx: &mut ThreadTxn<'_>,
        _host: &dyn HookHost,
    ) {
    }

    /// Called when an extension event should be applied to the Thread lane.
    fn on_extension_event(
        &self,
        _thread_id: &ThreadId,
        _event: &EventPayload,
        _tx: &mut ThreadTxn<'_>,
        _host: &dyn HookHost,
    ) {
    }
}

/// Lifecycle extension hook for close, interrupt, recovery, and cleanup points.
pub trait LifecycleHook: Send + Sync {
    /// Emit extension events associated with closing one tool call.
    fn on_close_tool(
        &self,
        _ctx: &CloseToolContext,
        _tx: &mut ThreadTxn<'_>,
        _host: &dyn HookHost,
    ) {
    }

    /// Emit extension events for remaining running background work.
    fn on_close_remaining(
        &self,
        _ctx: &CloseRemainingContext,
        _tx: &mut ThreadTxn<'_>,
        _host: &dyn HookHost,
    ) {
    }

    /// Emit extension events associated with one stale tool call on restart.
    fn on_recover_stale_tool(
        &self,
        _ctx: &RecoverStaleToolContext,
        _tx: &mut ThreadTxn<'_>,
        _host: &dyn HookHost,
    ) {
    }

    /// Emit extension events for remaining running background work on restart.
    fn on_recover_remaining(
        &self,
        _ctx: &RecoverRemainingContext,
        _tx: &mut ThreadTxn<'_>,
        _host: &dyn HookHost,
    ) {
    }

    /// Reconcile extension-owned pending state on restart.
    fn on_recover_notifications(
        &self,
        _ctx: &RecoverNotificationsContext,
        _tx: &mut ThreadTxn<'_>,
        _host: &dyn HookHost,
    ) {
    }

    /// Best-effort post-interrupt cleanup.
    fn on_interrupt(&self, _ctx: &LifecycleEventContext, _host: &dyn HookHost) {}

    /// Best-effort post-terminate cleanup.
    fn on_terminate(&self, _ctx: &LifecycleEventContext, _host: &dyn HookHost) {}

    /// Best-effort post-delete cleanup.
    fn on_delete(&self, _ctx: &LifecycleEventContext, _host: &dyn HookHost) {}

    /// Whether extension-managed runtime state has active work for this Thread.
    fn has_active_extension_work(&self, _thread_id: &ThreadId, _host: &dyn HookHost) -> bool {
        false
    }
}

/// Fixed-order hook registry.
#[derive(Clone, Default)]
pub struct HookRegistry {
    context: Vec<Arc<dyn ContextHook>>,
    tool: Vec<Arc<dyn ToolHook>>,
    lifecycle: Vec<Arc<dyn LifecycleHook>>,
}

impl HookRegistry {
    /// Construct an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a context hook (append order is invocation order).
    pub fn push_context(&mut self, hook: Arc<dyn ContextHook>) {
        self.context.push(hook);
    }

    /// Register a tool hook (append order is invocation order).
    pub fn push_tool(&mut self, hook: Arc<dyn ToolHook>) {
        self.tool.push(hook);
    }

    /// Register a lifecycle hook (append order is invocation order).
    pub fn push_lifecycle(&mut self, hook: Arc<dyn LifecycleHook>) {
        self.lifecycle.push(hook);
    }

    /// Context hooks in fixed registration order.
    pub fn context_hooks(&self) -> &[Arc<dyn ContextHook>] {
        &self.context
    }

    /// Tool hooks in fixed registration order.
    pub fn tool_hooks(&self) -> &[Arc<dyn ToolHook>] {
        &self.tool
    }

    /// Lifecycle hooks in fixed registration order.
    pub fn lifecycle_hooks(&self) -> &[Arc<dyn LifecycleHook>] {
        &self.lifecycle
    }

    /// Current union of tool specifications by name from all tool hooks.
    pub fn tool_specs(&self, thread_id: &ThreadId) -> BTreeMap<String, ToolSpec> {
        let mut specs = BTreeMap::new();
        for hook in &self.tool {
            if let Ok(returned) = catch_unwind(AssertUnwindSafe(|| hook.tool_specs(thread_id))) {
                for spec in returned {
                    specs.insert(spec.name.clone(), spec);
                }
            }
        }
        specs
    }
}
