//! Thread-side plugin runtime bridge types, lifecycle events, and hook stages.
//!
//! Spec: docs/architecture/plugins.md, docs/architecture/threads.md

use crate::types::{
    BusySnapshot, Durability, ForkPoint, IdleStatus, Ownership, TaskContext, ToolSource, ToolSpec,
    WorkCounts,
};
use agos_domain::{
    BotId, CoreHookExecution, ForkRestore, GateId, HistoryQuery, HistorySnapshot, JsonValue,
    LogicalHistory, Message, MessageId, PluginId, Provenance, RootTurnKey, SpecialPayload, TaskTag,
    ThreadId, ThreadOrigin, Timestamp, ToolCallId, TurnSettled,
};
use agos_model::{ModelDriver, SystemSection};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// Thread visibility metadata derived from origin/durability/task tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadVisibility {
    /// Public thread visible to protocol/server surfaces.
    Public,
    /// Internal task/ephemeral thread hidden from protocol surfaces.
    Internal,
}

impl ThreadVisibility {
    /// Whether this visibility is internal.
    pub fn is_internal(self) -> bool {
        matches!(self, Self::Internal)
    }
}

/// Lifecycle event delivered to Bot plugins for one thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ThreadLifecycleEvent {
    /// New root thread creation before the init batch seals.
    Creating,
    /// Fork creation before the fork init batch seals.
    Forking,
    /// Durable thread restore before hook bindings are rebuilt.
    Restoring,
    /// Existing thread attached to a dynamically registered plugin generation.
    Attached,
}

impl ThreadLifecycleEvent {
    /// Stable lowercase token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Creating => "creating",
            Self::Forking => "forking",
            Self::Restoring => "restoring",
            Self::Attached => "attached",
        }
    }
}

impl fmt::Display for ThreadLifecycleEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Read-only thread metadata passed to plugins on lifecycle and hook calls.
#[derive(Debug, Clone, PartialEq)]
pub struct ThreadInfoView {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Optional thread title.
    pub title: Option<String>,
    /// Ownership parent thread identifier (when owned as a subthread).
    pub parent: Option<ThreadId>,
    /// Thread base priority.
    pub priority: u8,
    /// Immutable thread origin.
    pub origin: ThreadOrigin,
    /// Persistence durability.
    pub durability: Durability,
    /// Ownership relationship.
    pub ownership: Ownership,
    /// Optional task tag.
    pub task_tag: Option<TaskTag>,
    /// Visibility metadata.
    pub visibility: ThreadVisibility,
    /// Source thread identifier when this thread is a fork.
    pub fork_source: Option<ThreadId>,
    /// Fork restore metadata when this thread is a fork.
    pub fork_restore: Option<ForkRestore>,
    /// Plugin that created this thread as an owned task, if any.
    pub created_by_plugin: Option<PluginId>,
    /// Whether this thread is currently Active.
    pub active: bool,
    /// Current root turn trigger message, if a root turn is active.
    pub current_root_trigger: Option<MessageId>,
    /// Whether this thread is an internal task/ephemeral thread.
    pub is_internal: bool,
    /// Whether this thread is a User-origin main chat thread.
    pub is_user_thread: bool,
}

impl ThreadInfoView {
    /// Whether this thread is internal (protocol hidden).
    pub fn is_internal(&self) -> bool {
        self.is_internal
    }

    /// Whether this is a User-origin main chat thread.
    pub fn is_user_thread(&self) -> bool {
        self.is_user_thread
    }

    /// Whether this is an Automated thread.
    pub fn is_automated(&self) -> bool {
        self.origin == ThreadOrigin::Automated
    }
}

/// Read-only fork point summary passed to plugins on `Forking`.
#[derive(Debug, Clone, PartialEq)]
pub struct ForkPointView {
    /// Source thread identifier.
    pub source_thread_id: ThreadId,
    /// Source head segment captured at fork time, if any.
    pub prefix_head_segment_id: Option<agos_domain::SegmentId>,
    /// Active source jobs referenced by the fork (no output).
    pub referenced_active_jobs: Vec<agos_domain::JobSnapshot>,
    /// Number of open source tool calls captured at the fork point.
    pub open_tool_count: usize,
    /// Number of open source turns captured at the fork point.
    pub open_turn_count: usize,
}

impl ForkPointView {
    /// Build a read-only fork summary from a captured [`ForkPoint`].
    pub fn from_point(point: &ForkPoint) -> Self {
        Self {
            source_thread_id: point.source.clone(),
            prefix_head_segment_id: point.head.as_ref().map(|head| head.id.clone()),
            referenced_active_jobs: point.active_jobs.clone(),
            open_tool_count: point.open_tools.len(),
            open_turn_count: point.open_turns.len(),
        }
    }
}

/// Per-thread hook stage registered by a plugin via `ThreadHookRegistrar`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ThreadHookStage {
    /// New root thread init boundary.
    ThreadInit,
    /// Wake sync boundary (may run multiple times per thread).
    WakeSync,
    /// Pre-response gate boundary.
    PreResponseGate,
    /// Fork init boundary.
    ForkInit,
    /// Restart recovery boundary.
    RestartRecovery,
    /// First model request of a root turn (once per root per plugin).
    FirstModelRequest,
    /// Root turn settlement observation (once per root).
    TurnSettled,
    /// Thread close observation (once per thread).
    ThreadClosed,
    /// Inbox delivery observation (once per delivered message).
    InboxDelivered,
}

impl ThreadHookStage {
    /// All stages in canonical bit order.
    pub const ALL: [ThreadHookStage; 9] = [
        Self::ThreadInit,
        Self::WakeSync,
        Self::PreResponseGate,
        Self::ForkInit,
        Self::RestartRecovery,
        Self::FirstModelRequest,
        Self::TurnSettled,
        Self::ThreadClosed,
        Self::InboxDelivered,
    ];

    /// Stable lowercase token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ThreadInit => "thread_init",
            Self::WakeSync => "wake_sync",
            Self::PreResponseGate => "pre_response_gate",
            Self::ForkInit => "fork_init",
            Self::RestartRecovery => "restart_recovery",
            Self::FirstModelRequest => "first_model_request",
            Self::TurnSettled => "turn_settled",
            Self::ThreadClosed => "thread_closed",
            Self::InboxDelivered => "inbox_delivered",
        }
    }

    /// Corresponding core ledger stage, if this stage is ledger-recorded.
    pub const fn core_stage(self) -> Option<agos_domain::CoreHookStage> {
        use agos_domain::CoreHookStage;
        match self {
            Self::ThreadInit => Some(CoreHookStage::ThreadInit),
            Self::ForkInit => Some(CoreHookStage::ForkInit),
            Self::FirstModelRequest => Some(CoreHookStage::FirstModelRequest),
            Self::RestartRecovery => Some(CoreHookStage::RestartRecovery),
            Self::TurnSettled => Some(CoreHookStage::TurnSettled),
            Self::ThreadClosed => Some(CoreHookStage::ThreadClosed),
            Self::InboxDelivered => Some(CoreHookStage::InboxDelivered),
            Self::WakeSync | Self::PreResponseGate => None,
        }
    }

    const fn bit(self) -> u32 {
        1u32 << (self as u32)
    }
}

/// Bitmask of registered `ThreadHookStage`s for one thread and plugin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct ThreadHookMask(u32);

impl ThreadHookMask {
    /// Empty mask (no stages registered).
    pub const fn empty() -> Self {
        Self(0)
    }

    /// Mask containing one stage.
    pub const fn from_stage(stage: ThreadHookStage) -> Self {
        Self(stage.bit())
    }

    /// Mask containing multiple stages.
    pub fn from_stages(stages: impl IntoIterator<Item = ThreadHookStage>) -> Self {
        let mut mask = Self::empty();
        for stage in stages {
            mask.insert(stage);
        }
        mask
    }

    /// Add one stage.
    pub fn insert(&mut self, stage: ThreadHookStage) {
        self.0 |= stage.bit();
    }

    /// Remove one stage.
    pub fn remove(&mut self, stage: ThreadHookStage) {
        self.0 &= !stage.bit();
    }

    /// Union with another mask.
    pub fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Difference (stages in self not in other).
    pub fn difference(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    /// Whether a stage is registered.
    pub const fn contains(self, stage: ThreadHookStage) -> bool {
        self.0 & stage.bit() != 0
    }

    /// Whether the mask is empty.
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Raw bit representation.
    pub const fn bits(self) -> u32 {
        self.0
    }
}

/// Error returned by plugin and hook operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginError {
    /// Machine-readable error kind token.
    pub kind: PluginErrorKind,
    /// Human-readable diagnostic message.
    pub message: String,
}

/// Stable categories of plugin errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PluginErrorKind {
    /// Invalid plugin configuration.
    InvalidConfig,
    /// Capability is reserved/unsupported in v0 (for example `Compaction`).
    UnsupportedCapability,
    /// Plugin open/initialization failed.
    OpenFailed,
    /// Plugin lifecycle operation failed.
    LifecycleFailed,
    /// Plugin hook invocation failed.
    HookFailed,
    /// Requested plugin or thread is not allowed.
    Forbidden,
}

impl PluginError {
    /// Construct a plugin error.
    pub fn new(kind: PluginErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    /// Construct an invalid config error.
    pub fn invalid_config(message: impl Into<String>) -> Self {
        Self::new(PluginErrorKind::InvalidConfig, message)
    }

    /// Construct an unsupported capability error.
    pub fn unsupported_capability(message: impl Into<String>) -> Self {
        Self::new(PluginErrorKind::UnsupportedCapability, message)
    }
}

impl fmt::Display for PluginError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.kind, self.message)
    }
}

impl std::error::Error for PluginError {}

/// Plugin-authored canonical plugin block draft (P1a placeholder until P1b envelope lands).
#[derive(Debug, Clone, PartialEq)]
pub struct PluginBlockDraft {
    /// Documented plugin kind token (for example `example.context`).
    pub plugin_kind: String,
    /// Sanitized non-empty model-visible body.
    pub body: String,
    /// Optional canonical structured data.
    pub data: Option<JsonValue>,
}

impl PluginBlockDraft {
    /// Construct a draft with body only.
    pub fn new(plugin_kind: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            plugin_kind: plugin_kind.into(),
            body: body.into(),
            data: None,
        }
    }

    /// Attach structured data.
    pub fn with_data(mut self, data: JsonValue) -> Self {
        self.data = Some(data);
        self
    }
}

/// Core-owned special block proposal returned by a plugin hook.
#[derive(Debug, Clone, PartialEq)]
pub struct CoreBlockProposal {
    /// Canonical message source matching the core special kind.
    pub source: agos_domain::MessageSource,
    /// Canonical block provenance matching the core special kind.
    pub provenance: Provenance,
    /// Strongly typed core special payload.
    pub payload: SpecialPayload,
}

impl CoreBlockProposal {
    /// Construct a core block proposal.
    pub fn new(
        source: agos_domain::MessageSource,
        provenance: Provenance,
        payload: SpecialPayload,
    ) -> Self {
        Self {
            source,
            provenance,
            payload,
        }
    }
}

/// Blocks proposed by one plugin hook invocation.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ProposalSet {
    /// Generic plugin block proposals (P1b envelope; P1a rejects with diagnostics).
    pub blocks: Vec<PluginBlockDraft>,
    /// Core special block proposals limited by manifest `allowed_core_blocks`.
    pub core_blocks: Vec<CoreBlockProposal>,
}

/// Pre-response gate decision returned by a plugin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PluginGateDecision {
    /// Activation may proceed immediately.
    Proceed,
    /// Activation suspends until the gate id completes.
    Pending(GateId),
}

/// Result of a plugin `ForkInit` hook.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ForkInitResult {
    /// Generic plugin block proposals (P1b).
    pub blocks: Vec<PluginBlockDraft>,
    /// Allowed core block proposals.
    pub core_blocks: Vec<CoreBlockProposal>,
}

/// Output of one plugin thread hook invocation.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum HookOutcome {
    /// No block or decision produced.
    #[default]
    Empty,
    /// Block proposals for this boundary.
    Propose(ProposalSet),
    /// Pre-response gate decision (PreResponseGate stage only).
    Gate(PluginGateDecision),
    /// Fork init result (ForkInit stage only).
    Fork(ForkInitResult),
    /// Observation stage completed without block output.
    Observed,
}

/// Result of invoking one plugin at a hook stage.
#[derive(Debug, Clone, PartialEq)]
pub struct PluginHookResult {
    /// Plugin identifier token.
    pub plugin_id: String,
    /// Outcome returned by the plugin (or Empty when failed/panicked).
    pub outcome: HookOutcome,
    /// Core block kinds the plugin manifest allows this plugin to propose.
    pub allowed_core_blocks: std::collections::BTreeSet<agos_domain::SpecialKind>,
    /// Whether the hook failed or panicked and was isolated.
    pub failed: bool,
    /// Optional diagnostic message for failures or rejected proposals.
    pub diagnostic: Option<String>,
}

/// Read-only hook invocation data passed from the thread lane to the plugin runtime.
pub struct ThreadHookCall<'a> {
    /// Hook stage being invoked.
    pub stage: ThreadHookStage,
    /// Immutable thread metadata view.
    pub thread: &'a ThreadInfoView,
    /// Active root turn key, if any.
    pub root: Option<&'a RootTurnKey>,
    /// Trigger message identifier, if any.
    pub trigger_message_id: Option<&'a MessageId>,
    /// Frozen logical history snapshot.
    pub history: &'a LogicalHistory,
    /// Message ids delivered in the current boundary batch.
    pub delivered_message_ids: &'a [MessageId],
    /// Task context snapshot.
    pub task_context: &'a TaskContext,
    /// Core-owned occurrence for ledger-recorded stages (0 for non-recovery stages).
    pub occurrence: u32,
    /// Plugin ids already recorded for this once stage/scope; must not be invoked again.
    pub executed_plugins: &'a std::collections::BTreeSet<String>,
    /// Injected timestamp.
    pub now: Timestamp,
    /// Terminal turn settlement passed to the TurnSettled observation hook.
    pub turn_settled: Option<&'a TurnSettled>,
    /// Inbox trigger messages passed to the pre-response gate boundary.
    pub trigger_messages: &'a [Message],
}

/// Thread-facing plugin runtime bridge implemented by the kernel plugin manager.
pub trait ThreadPluginRuntime: Send + Sync {
    /// Static Bot-level system sections for the current Bot generation.
    fn system_sections(&self, bot_id: &BotId) -> Vec<SystemSection>;

    /// Static Bot-level system sections with read-only history available for
    /// observation metrics (output remains identical across threads).
    fn system_sections_for_thread(
        &self,
        bot_id: &BotId,
        history: &LogicalHistory,
    ) -> Vec<SystemSection> {
        let _ = history;
        self.system_sections(bot_id)
    }

    /// Bot-level static tool sources for the current Bot generation.
    fn tool_sources(&self, bot_id: &BotId) -> Vec<Arc<dyn ToolSource>>;

    /// Deliver one thread lifecycle event to every plugin registered for the Bot.
    #[allow(clippy::too_many_arguments)]
    fn on_thread_lifecycle(
        &self,
        event: ThreadLifecycleEvent,
        thread: ThreadInfoView,
        source: Option<ThreadInfoView>,
        fork_point: Option<ForkPointView>,
        fork_restore: Option<ForkRestore>,
    ) -> Result<(), PluginError>;

    /// Invoke registered plugins for one stage in plugin order.
    fn invoke_hook(
        &self,
        stage: ThreadHookStage,
        call: &ThreadHookCall<'_>,
    ) -> Vec<PluginHookResult>;
}

/// Optional plugin-specific scheduling/idle defaults surfaced to kernel.
pub trait BotPluginHealth: Send + Sync {
    /// Busy snapshot for idle coordination.
    fn busy_snapshot(&self) -> BusySnapshot {
        BusySnapshot::default()
    }

    /// Wait up to timeout for plugin idle.
    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        let _ = timeout;
        IdleStatus::Idle
    }

    /// Work counters for scheduler metrics.
    fn work_counts(&self) -> WorkCounts {
        WorkCounts::default()
    }

    /// Background foreground work of one thread.
    fn background_thread(&self, thread_id: &ThreadId) -> Vec<ToolCallId> {
        let _ = thread_id;
        Vec::new()
    }

    /// Cancel plugin-owned work of one thread.
    fn cancel_thread_work(
        &self,
        thread_id: &ThreadId,
        reason: &str,
        wake: bool,
    ) -> Vec<ToolCallId> {
        let _ = (thread_id, reason, wake);
        Vec::new()
    }

    /// Converge closed threads.
    fn converge_closed_threads(&self, closed_threads: &[ThreadId]) -> Result<(), PluginError> {
        let _ = closed_threads;
        Ok(())
    }

    /// Default background driver accessor (unused by plugins).
    fn background_driver(&self) -> Option<Arc<dyn ModelDriver>> {
        None
    }

    /// Tool specs helper for plugin tool sources (used in diagnostics).
    fn tool_specs(&self, task: &TaskContext) -> Vec<ToolSpec> {
        let _ = task;
        Vec::new()
    }

    /// Ledger records query helper placeholder for plugin host adapters.
    fn hook_ledger_snapshot(
        &self,
        _thread: &ThreadId,
        _query: &ThreadHookQuery,
    ) -> Vec<CoreHookExecution> {
        Vec::new()
    }

    /// History snapshot helper placeholder for plugin host adapters.
    fn history_snapshot(
        &self,
        _thread: &ThreadId,
        _query: &HistoryQuery,
    ) -> Option<HistorySnapshot> {
        None
    }

    /// Plugin config accessor placeholder for plugin host adapters.
    fn plugin_config(&self) -> Option<&JsonValue> {
        None
    }
}

/// Minimal query placeholder used by optional plugin health helpers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ThreadHookQuery {
    /// Optional stage filter.
    pub stage: Option<ThreadHookStage>,
}
