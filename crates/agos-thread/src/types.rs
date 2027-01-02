//! Shared port traits, task types, and error types owned by the thread crate.
//!
//! Spec: docs/architecture/threads.md

use agos_domain::{
    BotId, ContentBlock, Delivery, EventEnvelope, EventPayload, ForkRestore, HistoryPage,
    HistoryQuery, HistorySnapshot, HookStateEntry, HookStateSnapshot, InboxItem, JobSnapshot,
    JsonValue, LogicalHistory, Message, MessageId, MessageSource, Provenance, RootTurnKey,
    SegmentId, SpecialBlockError, SpecialPayload, TaskTag, ThreadId, ThreadOrigin, Timestamp,
    ToolCallId, TurnId, TurnSettled,
};
use agos_model::{ModelDriver, SystemSection};
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Blocking task accepted by both host spawn ports.
pub type BoxedTask = Box<dyn FnOnce() + Send + 'static>;

/// Stable tool identifier used for policy filtering and owner lookup.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ToolName(String);

impl ToolName {
    /// Construct a tool name.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Borrow the tool name string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ToolName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for ToolName {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl From<String> for ToolName {
    fn from(value: String) -> Self {
        Self(value)
    }
}

/// Current-registry waitability classification; never persisted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Waitability {
    /// Tool can be waited on through explicit wait or child waits.
    Waitable,
    /// Tool runs to completion inside its step.
    NonWaitable,
}

/// Tool surface exposed to the model and used for dispatch.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolSpec {
    /// Stable tool name.
    pub name: ToolName,
    /// Optional human-readable description.
    pub description: Option<String>,
    /// JSON parameter schema.
    pub parameters: JsonValue,
    /// Current-registry waitability classification.
    pub waitability: Waitability,
}

impl ToolSpec {
    /// Construct a tool specification with empty description and non-waitable default.
    pub fn new(name: impl Into<ToolName>, parameters: JsonValue) -> Self {
        Self {
            name: name.into(),
            description: None,
            parameters,
            waitability: Waitability::NonWaitable,
        }
    }

    /// Attach a description.
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Attach a waitability classification.
    pub fn with_waitability(mut self, waitability: Waitability) -> Self {
        self.waitability = waitability;
        self
    }
}

/// Tool visibility and dispatch policy.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ToolPolicy {
    /// All registered tools are dispatchable.
    #[default]
    All,
    /// Only explicitly allowed names are dispatchable.
    Allow(BTreeSet<ToolName>),
    /// No tools are dispatchable.
    None,
}

impl ToolPolicy {
    /// Whether `name` is dispatchable under this policy.
    pub fn allows(&self, name: &ToolName) -> bool {
        match self {
            Self::All => true,
            Self::Allow(names) => names.contains(name),
            Self::None => false,
        }
    }
}

/// One model-requested tool call passed to a tool source.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolCallRequest {
    /// Canonical Agos call identifier.
    pub call_id: ToolCallId,
    /// Turn that produced the call.
    pub turn_id: TurnId,
    /// Reply message that carried the call block.
    pub reply_message_id: MessageId,
    /// Optional provider call identifier.
    pub provider_call_id: Option<String>,
    /// Tool name selected by the model.
    pub tool_name: ToolName,
    /// Arbitrary JSON tool input.
    pub input: JsonValue,
    /// Bot-scoped idempotency key.
    pub idempotency_key: String,
    /// Attempt number; v0 uses 1.
    pub attempt: u32,
}

/// Successful tool execution result, including model-visible tool errors.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolExecution {
    /// Deterministic text content of the canonical tool result message.
    pub content: String,
    /// Optional structured result JSON.
    pub result: Option<JsonValue>,
    /// Whether the result represents a tool-level error.
    pub is_error: bool,
}

impl ToolExecution {
    /// Construct a successful text result.
    pub fn ok(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            result: None,
            is_error: false,
        }
    }

    /// Construct a tool-level error result that is still a normal completion.
    pub fn error(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            result: None,
            is_error: true,
        }
    }

    /// Attach structured JSON to the result.
    pub fn with_result(mut self, result: JsonValue) -> Self {
        self.result = Some(result);
        self
    }
}

/// Failure to dispatch or execute a tool call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolError {
    /// Human-readable failure message.
    pub message: String,
    /// Optional machine-readable error code.
    pub agos_code: Option<String>,
}

impl ToolError {
    /// Construct a tool error.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            agos_code: None,
        }
    }

    /// Attach a machine-readable error code.
    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.agos_code = Some(code.into());
        self
    }
}

impl fmt::Display for ToolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ToolError {}

/// Tool hook providing specs and synchronous/background dispatch.
pub trait ToolSource: Send + Sync {
    /// Return tool specs visible under `ctx` (policy filtered by the source).
    fn specs(&self, ctx: &TaskContext) -> Vec<ToolSpec>;

    /// Start or execute one tool call.
    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError>;
}

/// Active tool call bookkeeping record.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolCallRecord {
    /// Canonical call identifier.
    pub call_id: ToolCallId,
    /// Turn that produced the call.
    pub turn_id: TurnId,
    /// Reply message carrying the tool-call block.
    pub reply_message_id: MessageId,
    /// Optional provider call identifier.
    pub provider_call_id: Option<String>,
    /// Tool name.
    pub tool_name: String,
    /// Tool input.
    pub input: JsonValue,
    /// Idempotency key.
    pub idempotency_key: String,
    /// Attempt number.
    pub attempt: u32,
    /// Injected start timestamp.
    pub started_at: Timestamp,
}

/// Thread persistence durability class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Durability {
    /// Persisted by storage and recoverable.
    Durable,
    /// Non-persistent; disappears on restart and has zero storage rows.
    Ephemeral,
}

/// Ownership relationship of a fork-created thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Ownership {
    /// Owned by the source thread and cascaded with it.
    SourceSubthread,
    /// Detached root owned by the Bot only.
    BotRootDetached,
}

/// Priority resolution rule for a fork-created thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PriorityPolicy {
    /// Equal to the source base (subthread) or Bot base (detached).
    EqualSource,
    /// `max(floor, source-or-bot base)`.
    LowFloor(u8),
    /// Explicit value, clamped so a subthread never outranks its source.
    Fixed(u8),
}

/// Execution budgets for one thread/task.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TaskBudgets {
    /// Maximum tool phases before a terminal budget failure.
    pub max_tool_steps: Option<u32>,
    /// Maximum model calls before a terminal budget failure.
    pub max_model_calls: Option<u32>,
    /// Wall-clock deadline in milliseconds from root activation.
    pub deadline_ms: Option<u64>,
}

/// Optional fork hint title merged into the automatically generated `ForkHint`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HintSpec {
    /// Optional title text merged into `ForkHint.payload.title`.
    pub title: String,
}

impl HintSpec {
    /// Construct a fork hint title.
    pub fn new(title: impl Into<String>) -> Self {
        Self {
            title: title.into(),
        }
    }
}

/// Unified options for fork-created task threads.
///
/// All forks (User fork or fork-of-fork) are cache-compatible with their
/// source thread: static system sections, visible tools/effective tool
/// policy, complete shared prefix, and driver/model/options are inherited
/// unchanged. `ThreadOrigin::Automated` only suppresses extension callbacks
/// for automated threads and never alters the inherited prefix.
pub struct ForkOptions {
    /// Immutable thread origin; defaults to `User` for user-facing forks.
    pub origin: ThreadOrigin,
    /// Persistence durability.
    pub durability: Durability,
    /// Ownership relationship.
    pub ownership: Ownership,
    /// Priority resolution rule.
    pub priority: PriorityPolicy,
    /// Optional driver override; `None` uses the environment default driver.
    pub driver: Option<Arc<dyn ModelDriver>>,
    /// Dispatch authorization policy; never filters the model-visible tools.
    pub tool_policy: ToolPolicy,
    /// Optional opaque task tag.
    pub task_tag: Option<TaskTag>,
    /// Execution budgets.
    pub budgets: TaskBudgets,
    /// Optional injected synthetic hint.
    pub hint: Option<HintSpec>,
}

impl Default for ForkOptions {
    fn default() -> Self {
        Self {
            origin: ThreadOrigin::User,
            durability: Durability::Durable,
            ownership: Ownership::SourceSubthread,
            priority: PriorityPolicy::EqualSource,
            driver: None,
            tool_policy: ToolPolicy::All,
            task_tag: None,
            budgets: TaskBudgets::default(),
            hint: None,
        }
    }
}

/// Origin of a task thread requested through a host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskOrigin {
    /// Fork from an existing source thread.
    ForkFrom {
        /// Source thread identifier.
        source: ThreadId,
    },
    /// Create a fresh detached task thread.
    Fresh,
}

/// Sole request surface for internal task threads.
pub struct TaskSpec {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Optional thread title.
    pub title: String,
    /// Task origin.
    pub origin: TaskOrigin,
    /// Unified fork/task options.
    pub options: ForkOptions,
}

/// Active open tool snapshot captured at a fork point.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenToolSnapshot {
    /// Canonical call identifier.
    pub call_id: ToolCallId,
    /// Turn that started the call.
    pub turn_id: TurnId,
    /// Reply message carrying the call block.
    pub reply_message_id: MessageId,
    /// Optional provider call identifier.
    pub provider_call_id: Option<String>,
    /// Tool name.
    pub tool_name: String,
    /// Tool input.
    pub input: JsonValue,
    /// Idempotency key.
    pub idempotency_key: String,
    /// Attempt number.
    pub attempt: u32,
}

/// Open model-turn state captured at a fork point.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenTurnState {
    /// Model request dispatched without a response yet.
    Requested,
    /// Model responded but the step was not checkpointed yet.
    RespondedUncheckpointed {
        /// Inbox message identifiers consumed by the unfinished step.
        consumed_message_ids: Vec<MessageId>,
    },
}

/// Active open turn snapshot captured at a fork point.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenTurnSnapshot {
    /// Turn identifier.
    pub turn_id: TurnId,
    /// Root trigger message identifier.
    pub trigger_message_id: MessageId,
    /// Allocated reply message identifier.
    pub reply_message_id: MessageId,
    /// Open turn state.
    pub state: OpenTurnState,
}

/// Immutable fork capture produced inside the source lane.
#[derive(Clone)]
pub struct ForkPoint {
    /// Source thread identifier.
    pub source: ThreadId,
    /// Owning Bot identifier.
    pub bot: BotId,
    /// Source chain head capture in O(1).
    pub head: Option<Arc<agos_domain::HistorySegment>>,
    /// Active tool calls in started order.
    pub open_tools: Vec<OpenToolSnapshot>,
    /// Open turns in started order.
    pub open_turns: Vec<OpenTurnSnapshot>,
    /// Active source Jobs referenced by the fork (no output).
    pub active_jobs: Vec<JobSnapshot>,
    /// Source base priority used for priority resolution.
    pub source_base_priority: u8,
    /// Bot base priority used for detached priority resolution.
    pub bot_base_priority: u8,
    /// Thread-scope hook state inherited from the source thread.
    pub hook_state: HookStateSnapshot,
}

impl fmt::Debug for ForkPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ForkPoint")
            .field("source", &self.source)
            .field("bot", &self.bot)
            .field("head", &self.head.as_ref().map(|segment| &segment.id))
            .field("open_tools", &self.open_tools.len())
            .field("open_turns", &self.open_turns.len())
            .field("active_jobs", &self.active_jobs.len())
            .field("source_base_priority", &self.source_base_priority)
            .field("bot_base_priority", &self.bot_base_priority)
            .field("hook_state", &self.hook_state)
            .finish()
    }
}

/// Read-only history source error for extension queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistorySourceError {
    /// Thread or entity was not found.
    NotFound,
    /// Caller identity is not allowed to access the target.
    Forbidden,
    /// History is currently unreadable.
    Unavailable(String),
}

impl fmt::Display for HistorySourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => f.write_str("history target not found"),
            Self::Forbidden => f.write_str("history access forbidden"),
            Self::Unavailable(message) => write!(f, "history unavailable: {message}"),
        }
    }
}

impl std::error::Error for HistorySourceError {}

/// Read-only history query port for extensions.
pub trait HistorySource: Send + Sync {
    /// Load the full logical history view for one Bot-owned Thread.
    fn thread_history(
        &self,
        bot_id: &BotId,
        thread_id: &ThreadId,
    ) -> Result<LogicalHistory, HistorySourceError>;

    /// List Thread identifiers owned by one Bot.
    fn bot_threads(&self, _bot_id: &BotId) -> Result<Vec<ThreadId>, HistorySourceError> {
        Ok(Vec::new())
    }

    /// List durable root turns that already reached terminal settlement.
    fn settled_turns(&self, _bot_id: &BotId) -> Result<Vec<TurnSettled>, HistorySourceError> {
        Ok(Vec::new())
    }
}

/// Pre-response gate decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateDecision {
    /// Activation may proceed immediately.
    Proceed,
    /// Activation is suspended until the gate completes.
    Pending(agos_domain::GateId),
}

/// Completion outcome for a pending pre-response gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GateOutcome {
    /// Continue activation.
    Ready,
    /// Decline activation; pending input remains in the inbox.
    Declined,
    /// Cancel activation; gate state is cleaned up.
    Cancelled,
}

/// Context passed to one pre-response gate invocation.
#[derive(Debug, Clone, PartialEq)]
pub struct PreResponseCtx {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Root turn key that would be activated.
    pub root: RootTurnKey,
    /// Immutable thread origin.
    pub origin: ThreadOrigin,
    /// Optional task tag.
    pub task_tag: Option<TaskTag>,
    /// Injected invocation timestamp.
    pub now: Timestamp,
    /// Pending inbox item identifiers visible at activation time.
    pub pending_inbox_ids: Vec<MessageId>,
    /// Trigger batch messages selected for this activation (not yet delivered).
    pub trigger_messages: Vec<Message>,
}

/// Thread host port implemented by the kernel/runtime layer.
pub trait ThreadHost: Send + Sync {
    /// Route one command to the target thread lane.
    fn submit_lane(&self, thread: ThreadId, cmd: ThreadCommand);
    /// Fire-and-forget blocking work on the shared pool.
    fn spawn_blocking(&self, job: BoxedTask);
    /// Schedule an internal lane timer; dropping the guard cancels it.
    fn schedule_timer(&self, key: TimerKey, at: Instant) -> TimerGuard;
    /// Report that a thread has pending work ready for scheduling.
    fn request_wake(&self, thread: ThreadId);
    /// Report that a model/tool work slot has been released.
    fn slot_released(&self, thread: ThreadId);
    /// Register a parent wait on a child.
    fn begin_wait(&self, parent: ThreadId, child: ThreadId, call: ToolCallId) -> WaitOutcome;
    /// Release a parent wait on a child.
    fn end_wait(&self, parent: ThreadId, child: ThreadId, call: ToolCallId);
    /// Schedule an runtime retry wake.
    fn schedule_retry(&self, thread: ThreadId, at: Instant);
    /// Notify the host that a thread entered its tool execution phase.
    fn begin_tools(&self, thread: ThreadId) {
        let _ = thread;
    }
    /// Notify the host that a thread left its tool execution phase.
    fn end_tools(&self, thread: ThreadId) {
        let _ = thread;
    }
    /// Create a fork thread outside the source lane.
    fn fork_from_point(&self, point: ForkPoint, opts: ForkOptions) -> Result<ThreadId, ForkError>;
    /// Query history through the host.
    fn history(&self, q: HistoryQuery) -> Result<HistoryPage, HistoryError>;
    /// Injected identifier generator.
    fn ids(&self) -> &dyn agos_domain::IdGenerator;
    /// Injected timestamp source.
    fn now(&self) -> Timestamp;
}

/// Result of a parent waiting on a child thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitOutcome {
    /// The wait edge was created or reused.
    Attached,
    /// The wait was rejected without creating an edge.
    Rejected {
        /// Human-readable rejection reason.
        reason: String,
    },
}

/// Extension-facing host port (two-phase construction surface).
pub trait HookHost: Send + Sync {
    /// Request creation of a task/fork thread; reentrant from a source lane.
    fn spawn_task_thread(&self, spec: TaskSpec) -> Result<ThreadId, HostError>;
    /// Capture the source thread's current immutable fork point. Mounted on
    /// the source lane settlement path so an automatic fork can start from the
    /// exact root-turn-end head. Hosts without capture support return an error
    /// and callers fall back to normal `spawn_task_thread`.
    fn capture_fork_point(&self, id: &ThreadId) -> Result<ForkPoint, HostError> {
        let _ = id;
        Err(HostError::Invalid(
            "fork point capture is not supported by this host".to_owned(),
        ))
    }
    /// Spawn a task thread from a previously captured fork point (generic
    /// spawn-at-point used for root-turn-end head capture).
    fn spawn_task_thread_at(
        &self,
        point: ForkPoint,
        spec: TaskSpec,
    ) -> Result<ThreadId, HostError> {
        let _ = (point, spec);
        Err(HostError::Invalid(
            "spawn at captured fork point is not supported by this host".to_owned(),
        ))
    }
    /// Wake or enqueue input to a thread.
    fn wake_thread(&self, id: &ThreadId, input: WakeInput) -> Result<(), HostError>;
    /// Interrupt a thread cooperatively.
    fn interrupt_thread(&self, id: &ThreadId) -> Result<bool, HostError>;
    /// Retire an ephemeral thread in O(1).
    fn retire_thread(&self, id: &ThreadId) -> Result<(), HostError>;
    /// Complete a pending pre-response gate.
    fn complete_turn_gate(
        &self,
        id: &ThreadId,
        g: &agos_domain::GateId,
        o: GateOutcome,
    ) -> Result<(), HostError>;
    /// Query a thread's logical history snapshot.
    fn thread_history(
        &self,
        bot: &BotId,
        id: &ThreadId,
        q: HistoryQuery,
    ) -> Result<HistorySnapshot, HostError>;
    /// Default driver for background/internal tasks.
    fn background_driver(&self) -> Arc<dyn ModelDriver>;
    /// Schedule an extension task deadline.
    fn schedule_deadline(&self, t: DeadlineToken, at: Timestamp) -> Result<(), HostError>;
    /// Cancel an extension task deadline.
    fn cancel_deadline(&self, t: &DeadlineToken) -> Result<(), HostError>;
    /// Try-spawn blocking work; shutdown returns an error instead of dropping.
    fn spawn_blocking(&self, f: BoxedTask) -> Result<(), SpawnError>;
    /// Injected timestamp source.
    fn now(&self) -> Timestamp;
    /// Injected identifier generator.
    fn ids(&self) -> &dyn agos_domain::IdGenerator;
    /// List persisted and live Thread identifiers owned by one Bot.
    fn list_bot_threads(&self, bot: &BotId) -> Result<Vec<ThreadId>, HostError> {
        let _ = bot;
        Err(HostError::Invalid(
            "bot thread enumeration is not supported by this host".to_owned(),
        ))
    }
    /// Load the full logical history view for one Bot-owned Thread.
    fn full_history(&self, bot: &BotId, id: &ThreadId) -> Result<LogicalHistory, HostError> {
        let _ = (bot, id);
        Err(HostError::Invalid(
            "full history lookup is not supported by this host".to_owned(),
        ))
    }
    /// List durable root turns that already reached a terminal settlement.
    fn settled_turns(&self, bot: &BotId) -> Result<Vec<TurnSettled>, HostError> {
        let _ = bot;
        Ok(Vec::new())
    }
    /// Schedule one extension callback at an injected timestamp.
    fn schedule_callback(
        &self,
        at: Timestamp,
        callback: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<TimerKey, HostError> {
        let _ = (at, callback);
        Err(HostError::Invalid(
            "extension callbacks are not supported by this host".to_owned(),
        ))
    }
    /// Cancel a scheduled extension callback; returns whether it was pending.
    fn cancel_callback(&self, key: TimerKey) -> bool {
        let _ = key;
        false
    }
    /// Publish one extension-authored durable event through the owning thread lane.
    fn publish_extension_event(
        &self,
        thread_id: &ThreadId,
        payload: EventPayload,
    ) -> Result<(), HostError> {
        let _ = (thread_id, payload);
        Err(HostError::Invalid(
            "extension event publication is not supported by this host".to_owned(),
        ))
    }
}

/// Wake payload passed through `HookHost::wake_thread`.
#[derive(Debug, Clone, PartialEq)]
pub struct WakeInput {
    /// Inbox item to enqueue and possibly wake the thread.
    pub item: InboxItem,
}

impl WakeInput {
    /// Construct a wake input from an inbox item.
    pub fn new(item: InboxItem) -> Self {
        Self { item }
    }
}

/// Host error returned by extension-facing operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostError {
    /// Called reentrantly from within the source thread lane.
    Reentrant,
    /// Target thread was not found.
    NotFound,
    /// Operation conflicts with current state.
    Conflict(String),
    /// Invalid request.
    Invalid(String),
    /// Host internal failure.
    Internal(String),
}

impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reentrant => f.write_str("reentrant call from source thread lane"),
            Self::NotFound => f.write_str("thread not found"),
            Self::Conflict(message) => write!(f, "conflict: {message}"),
            Self::Invalid(message) => write!(f, "invalid: {message}"),
            Self::Internal(message) => write!(f, "internal: {message}"),
        }
    }
}

impl std::error::Error for HostError {}

/// Error from the try-spawn port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpawnError {
    /// Host is shutting down and rejected new work.
    ShuttingDown,
    /// Host rejected the task for another reason.
    Rejected(String),
}

impl fmt::Display for SpawnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShuttingDown => f.write_str("host is shutting down"),
            Self::Rejected(reason) => write!(f, "spawn rejected: {reason}"),
        }
    }
}

impl std::error::Error for SpawnError {}

/// Error from fork creation/initialization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForkError {
    /// Source thread is unavailable or not active.
    SourceUnavailable,
    /// Options cannot be applied.
    InvalidOptions(String),
    /// Host internal failure.
    Internal(String),
}

impl fmt::Display for ForkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SourceUnavailable => f.write_str("source thread unavailable"),
            Self::InvalidOptions(message) => write!(f, "invalid fork options: {message}"),
            Self::Internal(message) => write!(f, "fork internal error: {message}"),
        }
    }
}

impl std::error::Error for ForkError {}

/// History port error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryError {
    /// Thread or requested message was not found.
    NotFound,
    /// History could not be read.
    Unavailable(String),
}

impl fmt::Display for HistoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => f.write_str("history target not found"),
            Self::Unavailable(message) => write!(f, "history unavailable: {message}"),
        }
    }
}

impl std::error::Error for HistoryError {}

/// Inbox operation error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboxError {
    /// Operation conflicts with the existing item state.
    Conflict,
    /// No pending item with the given identifier exists.
    NotFound,
}

impl fmt::Display for InboxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict => f.write_str("inbox item conflict"),
            Self::NotFound => f.write_str("inbox item not found"),
        }
    }
}

impl std::error::Error for InboxError {}

/// Internal loop timer key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimerKey(u64);

impl TimerKey {
    /// Construct a timer key.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Return the raw key value.
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

/// Guard cancelling an internal lane timer on drop.
pub struct TimerGuard {
    key: TimerKey,
    cancel: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl TimerGuard {
    /// Construct a guard without a cancellation callback.
    pub fn new(key: TimerKey) -> Self {
        Self { key, cancel: None }
    }

    /// Construct a guard that runs `cancel` when dropped.
    pub fn with_cancel<F>(key: TimerKey, cancel: F) -> Self
    where
        F: FnOnce() + Send + Sync + 'static,
    {
        Self {
            key,
            cancel: Some(Box::new(cancel)),
        }
    }

    /// Return the timer key.
    pub fn key(&self) -> TimerKey {
        self.key
    }
}

impl Drop for TimerGuard {
    fn drop(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel();
        }
    }
}

impl fmt::Debug for TimerGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimerGuard")
            .field("key", &self.key)
            .finish()
    }
}

/// Opaque deadline token for extension task deadlines.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DeadlineToken(String);

impl DeadlineToken {
    /// Construct a deadline token.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Borrow the token string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DeadlineToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Busy coverage snapshot reported by an extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BusySnapshot {
    /// Pending ingress work items.
    pub pending: usize,
    /// Active work items.
    pub active: usize,
    /// Retiring work items.
    pub retiring: usize,
}

/// Unified extension idle status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdleStatus {
    /// Extension has no busy work.
    Idle,
    /// Extension still has busy work.
    Busy(BusySnapshot),
    /// Parked work remains after wait timeout.
    ParkedRemain {
        /// Number of remaining parked work items.
        count: usize,
    },
    /// Aggregate wait timed out while busy work remained.
    Timeout,
    /// Kernel is shutting down or has shut down.
    ShuttingDown,
}

/// Extension work counters for scheduler metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WorkCounts {
    /// Running background jobs.
    pub running_jobs: usize,
    /// Backgrounded jobs.
    pub backgrounded_jobs: usize,
}

/// Extension error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtError {
    /// Human-readable failure message.
    pub message: String,
}

impl ExtError {
    /// Construct an extension error.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ExtError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ExtError {}

/// Opaque persisted extension row supplied during restore.
#[derive(Debug, Clone, PartialEq)]
pub struct OpaqueRow {
    /// Extension namespace.
    pub extension: String,
    /// Row key within the namespace.
    pub key: String,
    /// Opaque JSON payload.
    pub payload: JsonValue,
}

/// Read-only ledger source for extension restore.
pub trait LedgerSource: Send + Sync {
    /// Load opaque rows for one extension and thread.
    fn load_rows(
        &self,
        bot: &BotId,
        thread: &ThreadId,
        extension: &str,
    ) -> Result<Vec<OpaqueRow>, ExtError>;
}

/// Restore context passed to extensions.
pub struct RestoreCtx {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Thread chain head segment identifier, if any.
    pub head_segment_id: Option<SegmentId>,
    /// Fork restore metadata, if this thread is a fork.
    pub fork: Option<ForkRestore>,
    /// Optional read-only ledger source.
    pub ledger: Option<Arc<dyn LedgerSource>>,
}

impl fmt::Debug for RestoreCtx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestoreCtx")
            .field("bot_id", &self.bot_id)
            .field("thread_id", &self.thread_id)
            .field("head_segment_id", &self.head_segment_id)
            .field("fork", &self.fork)
            .field("ledger", &self.ledger.is_some())
            .finish()
    }
}

/// Extension runtime lifecycle port implemented by tools/extensions.
pub trait ExtensionRuntime: Send + Sync {
    /// Stable extension name for diagnostics.
    fn name(&self) -> &str {
        "extension"
    }

    /// Start extension work for active bots.
    fn startup(&self, active_bots: &[BotId]) -> Result<(), ExtError> {
        let _ = active_bots;
        Ok(())
    }

    /// Restore extension state for one thread.
    fn restore_thread(&self, ctx: &RestoreCtx) -> Result<(), ExtError> {
        let _ = ctx;
        Ok(())
    }

    /// React to bot creation.
    fn bot_created(&self, bot_id: &BotId) -> Result<(), ExtError> {
        let _ = bot_id;
        Ok(())
    }

    /// React to bot deletion (gate rejection precedes cascade in kernel).
    fn bot_deleted(&self, bot_id: &BotId) -> Result<(), ExtError> {
        let _ = bot_id;
        Ok(())
    }

    /// Snapshot busy coverage.
    fn busy_snapshot(&self) -> BusySnapshot {
        BusySnapshot::default()
    }

    /// Wait for extension idle up to `timeout`.
    fn wait_idle(&self, timeout: Duration) -> IdleStatus {
        let _ = timeout;
        IdleStatus::Idle
    }

    /// Report current Job/work counters.
    fn work_counts(&self) -> WorkCounts {
        WorkCounts::default()
    }

    /// Convert blocking foreground extension work of one thread to background.
    fn background_thread(&self, thread_id: &ThreadId) -> Vec<ToolCallId> {
        let _ = thread_id;
        Vec::new()
    }

    /// Cancel in-flight extension work owned by one thread.
    fn cancel_thread_work(
        &self,
        thread_id: &ThreadId,
        reason: &str,
        wake: bool,
    ) -> Vec<ToolCallId> {
        let _ = (thread_id, reason, wake);
        Vec::new()
    }

    /// Converge extension state for closed threads.
    fn converge_closed_threads(&self, closed_threads: &[ThreadId]) -> Result<(), ExtError> {
        let _ = closed_threads;
        Ok(())
    }

    /// Shut down the extension.
    fn shutdown(&self) -> Result<(), ExtError> {
        Ok(())
    }
}

/// Read-only wake snapshot passed to context hooks outside the state lock.
pub struct WakeCtx {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Root turn key being activated.
    pub root: RootTurnKey,
    /// Triggering message identifier.
    pub trigger_message_id: MessageId,
    /// Optional task tag.
    pub task_tag: Option<TaskTag>,
    /// Task context snapshot.
    pub task_context: TaskContext,
    /// Read-only logical history snapshot (shared segment references).
    pub history: LogicalHistory,
    /// Inbox message identifiers delivered for this projection step.
    pub delivered_message_ids: Vec<MessageId>,
    /// Read-only snapshot of server-owned hook execution state for this thread.
    pub hook_state: HookStateSnapshot,
}

impl fmt::Debug for WakeCtx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WakeCtx")
            .field("bot_id", &self.bot_id)
            .field("thread_id", &self.thread_id)
            .field("root", &self.root)
            .field("trigger_message_id", &self.trigger_message_id)
            .field("task_tag", &self.task_tag)
            .field("segments", &self.history.segments().len())
            .field("delivered_message_ids", &self.delivered_message_ids)
            .field("hook_state", &self.hook_state)
            .finish()
    }
}

/// Fixed Thread boundary at which read-only special-block proposals are collected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SpecialBoundary {
    /// Fork initialization after cancellation cleanup, as the final init-hook
    /// check after the fixed fork init special blocks.
    ForkInit,
    /// Restart recovery after cleanup and before resuming an open root turn.
    RestartRecovery,
    /// Wake trigger before pre-response gates, task forks, and trigger delivery.
    WakeSync,
    /// Gate Ready trigger delivery before the first model request of a root turn.
    FirstModelRequest,
}

/// Semantic special-block or hook-state proposal produced by a read-only hook.
///
/// The proposal carries canonical block semantics (source, provenance, payload)
/// and/or server-owned hook-state updates (Thread/RootTurn/Message scope).
/// Semantic duplicate suppression belongs to the extension hook, which reads
/// its existing hook state and frozen read-only history; the Thread lane
/// validates structure and state entries, then appends any accepted canonical
/// block and writes state updates in one durable batch. Hooks own kind/boundary
/// eligibility and never write Thread state, history, messages, or events.
#[derive(Debug, Clone, PartialEq)]
pub struct SpecialBlockProposal {
    /// Canonical message source matching the special kind.
    pub source: MessageSource,
    /// Canonical block provenance matching the special kind.
    pub provenance: Provenance,
    /// Strongly typed special payload; `None` is a pure hook-state update
    /// proposal that appends no block.
    pub payload: Option<SpecialPayload>,
    /// Server-owned hook-state updates committed atomically with the proposal.
    pub state_updates: Vec<HookStateEntry>,
}

impl SpecialBlockProposal {
    /// Construct a block proposal from source, provenance, and typed payload.
    pub fn new(source: MessageSource, provenance: Provenance, payload: SpecialPayload) -> Self {
        Self {
            source,
            provenance,
            payload: Some(payload),
            state_updates: Vec::new(),
        }
    }

    /// Construct a pure hook-state update proposal (no special block).
    pub fn state_update() -> Self {
        Self {
            source: MessageSource::System,
            provenance: Provenance::System,
            payload: None,
            state_updates: Vec::new(),
        }
    }

    /// Attach one validated hook-state update committed with the proposal.
    pub fn with_state_update(mut self, entry: HookStateEntry) -> Self {
        self.state_updates.push(entry);
        self
    }

    /// Validate the proposal as one canonical special block message and/or a
    /// non-empty hook-state update set.
    pub fn validate(
        &self,
        item_type: Option<agos_domain::ItemType>,
    ) -> Result<(), SpecialBlockError> {
        for entry in &self.state_updates {
            entry.validate().map_err(SpecialBlockError::new)?;
        }
        let Some(payload) = &self.payload else {
            if self.state_updates.is_empty() {
                return Err(SpecialBlockError::new(
                    "state-only proposal must carry at least one hook-state update",
                ));
            }
            return Ok(());
        };
        agos_domain::validate_special_content(
            &self.source,
            item_type,
            &[ContentBlock::special(agos_domain::SpecialBlock::new(
                payload.clone(),
                self.provenance.clone(),
            )?)],
        )
    }
}

/// Context hook returning read-only special-block proposals and static system sections.
pub trait ContextHook: Send + Sync {
    /// Produce special-block proposals from a frozen read-only snapshot at a fixed boundary.
    fn special_proposals(
        &self,
        ctx: &WakeCtx,
        boundary: SpecialBoundary,
    ) -> Vec<SpecialBlockProposal> {
        let _ = (ctx, boundary);
        Vec::new()
    }

    /// Optionally contribute deterministic static system sections for all threads.
    ///
    /// Sections are collected in hook registration order for every thread
    /// (including Automated forks and Fresh tasks) so static prefix bytes stay
    /// identical across source and forks. Runs outside the state lock.
    fn system_sections(&self, ctx: &WakeCtx) -> Vec<SystemSection> {
        let _ = ctx;
        Vec::new()
    }

    /// Optionally contribute initial Thread-scope hook state for a new root thread.
    fn initial_hook_state(&self, ctx: &TaskContext) -> Vec<HookStateEntry> {
        let _ = ctx;
        Vec::new()
    }
}

/// Pre-response gate called before first root activation with new input.
pub trait PreResponseGate: Send + Sync {
    /// Decide whether activation proceeds or waits for a gate completion.
    fn prepare_turn(&self, ctx: &PreResponseCtx, host: &dyn ThreadHost) -> GateDecision;
}

/// Lifecycle observer notified about settled turns and closed threads.
pub trait LifecycleObserver: Send + Sync {
    /// Called exactly once per settled root turn.
    fn on_turn_settled(&self, settled: &TurnSettled);

    /// Called when a thread reaches Terminated or Deleted.
    fn on_thread_closed(&self, bot_id: &BotId, thread_id: &ThreadId) {
        let _ = (bot_id, thread_id);
    }

    /// Called after a pending inbox item was delivered as a canonical message.
    fn on_inbox_delivered(&self, bot_id: &BotId, thread_id: &ThreadId, inbox_id: &MessageId) {
        let _ = (bot_id, thread_id, inbox_id);
    }

    /// Called during thread restore.
    fn on_restore(&self, ctx: &RestoreCtx) {
        let _ = ctx;
    }
}

/// Task context passed to hooks and tool sources.
#[derive(Debug, Clone)]
pub struct TaskContext {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Immutable thread origin.
    pub origin: ThreadOrigin,
    /// Base priority (0 highest, 255 lowest).
    pub base_priority: u8,
    /// Persistence durability.
    pub durability: Durability,
    /// Ownership relationship.
    pub ownership: Ownership,
    /// Tool policy filter.
    pub tool_policy: ToolPolicy,
    /// Optional task tag.
    pub task_tag: Option<TaskTag>,
    /// Execution budgets.
    pub budgets: TaskBudgets,
}

impl TaskContext {
    /// Whether this context represents an internal task surface.
    pub fn is_internal(&self) -> bool {
        self.durability == Durability::Ephemeral || self.task_tag.is_some()
    }

    /// Whether this context represents a user chat thread (durable, untagged,
    /// user-origin).
    pub fn is_user_thread(&self) -> bool {
        self.origin == ThreadOrigin::User && !self.is_internal()
    }
}

/// Commands delivered to a thread lane through the host port.
pub enum ThreadCommand {
    /// Enqueue one durable inbox item.
    EnqueueInbox {
        /// Item to enqueue.
        item: InboxItem,
    },
    /// Wake/enqueue through a wake input.
    Wake(WakeInput),
    /// Cancel any active turn and clear pending gates.
    Interrupt {
        /// Optional reason recorded in `execution.interrupted`.
        reason: Option<String>,
    },
    /// Terminate the thread (idempotent).
    Terminate {
        /// Optional reason recorded in `thread.terminated`.
        reason: Option<String>,
    },
    /// Delete the thread (idempotent, converges through Terminated).
    Delete {
        /// Optional reason recorded in `thread.deleted`.
        reason: Option<String>,
    },
    /// Deliver a gate completion outcome.
    GateComplete {
        /// Gate identifier; validated against the pending gate fence.
        gate_id: agos_domain::GateId,
        /// Completion outcome.
        outcome: GateOutcome,
    },
    /// Cancel one pending inbox item.
    InboxCancel {
        /// Inbox item identifier.
        inbox_id: MessageId,
    },
    /// Change delivery mode of one pending inbox item.
    InboxSetDelivery {
        /// Inbox item identifier.
        inbox_id: MessageId,
        /// New delivery mode.
        delivery: Delivery,
    },
    /// Notify a thread that a scheduled retry is due.
    RetryDue,
    /// Capture a fork point inside the source lane.
    CaptureForkPoint {
        /// Reply channel receiving the immutable capture.
        reply: std::sync::mpsc::SyncSender<ForkPoint>,
    },
    /// Scheduler granted the model slot for the thread's pending request.
    SlotGranted {
        /// Request serial captured at dispatch time; stale grants are released.
        serial: Option<u64>,
    },
    /// Publish one extension-authored durable event in this thread's own segment.
    ExtensionEvent {
        /// Durable event payload to persist and broadcast in FIFO order.
        payload: EventPayload,
    },
}

impl ThreadCommand {
    /// Construct an inbox enqueue command.
    pub fn enqueue(item: InboxItem) -> Self {
        Self::EnqueueInbox { item }
    }

    /// Construct an interrupt command with a reason.
    pub fn interrupt(reason: impl Into<String>) -> Self {
        Self::Interrupt {
            reason: Some(reason.into()),
        }
    }

    /// Construct a terminate command with a reason.
    pub fn terminate(reason: impl Into<String>) -> Self {
        Self::Terminate {
            reason: Some(reason.into()),
        }
    }

    /// Construct a delete command with a reason.
    pub fn delete(reason: impl Into<String>) -> Self {
        Self::Delete {
            reason: Some(reason.into()),
        }
    }
}

/// Build an inbox item for a user or synthetic input.
#[allow(clippy::too_many_arguments)]
pub fn make_inbox_item(
    id: MessageId,
    item_type: agos_domain::ItemType,
    delivery: Delivery,
    wake: bool,
    source: agos_domain::MessageSource,
    content: Vec<ContentBlock>,
    dedup_key: impl Into<String>,
    metadata: Option<JsonValue>,
    created_at: Timestamp,
) -> InboxItem {
    InboxItem::from_parts(
        id, item_type, delivery, wake, source, content, dedup_key, metadata, created_at,
    )
}

/// Construct a thread event envelope for a thread payload.
pub fn thread_event(
    bot_id: &BotId,
    thread_id: &ThreadId,
    now: Timestamp,
    payload: agos_domain::EventPayload,
) -> EventEnvelope {
    EventEnvelope::for_thread(bot_id.clone(), thread_id.clone(), now, payload)
}
