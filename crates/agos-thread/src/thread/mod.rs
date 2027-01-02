//! Thread state machine, lane, inbox delivery, model/tool loop, gate, settled, and fork init.
//!
//! Spec: docs/architecture/threads.md

mod fork;
mod inbox_gate;
mod lifecycle;
mod restore;
mod special;
mod turn;

pub use restore::{
    RestoredCheckpoint, RestoredJob, RestoredToolCall, RestoredTurn, ThreadError, ThreadRestoreData,
};

pub(crate) use restore::RecoveryInput;

use crate::history::{HistoryChain, SubscriptionRegistry};
use crate::json_parse::parse_tool_input;
use crate::plugin_hooks::*;
use crate::projection::{
    ProjectionSnapshot, build_projection_input, permission_denied_message, permission_matches,
    permissions_state, tool_definitions, tool_permissions_payload,
};
use crate::types::*;
use agos_domain::{
    BotId, ContentBlock, CoreHookExecution, CoreHookOutcome, CoreHookOwner, CoreHookScope,
    CoreHookStage, CorePermissionsState, CoreThreadState, CoreToolUnavailableState, Delivery,
    EventEnvelope, EventPayload, ExecutionInterruptedPayload, FinishReason, GateId, HistorySegment,
    InboxDeliveredPayload, InboxDeliveryChangedPayload, InboxEnqueuedPayload, InboxItem, ItemType,
    JobSnapshot, JsonValue, LogicalHistory, Message, MessageId, MessageSource, ModelFailedPayload,
    ModelRequestedPayload, ModelRespondedPayload, PluginId, Provenance, RootTurnKey, SegmentMeta,
    SpecialKind, SpecialPayload, StepCheckpointedPayload, TaskTag, ThreadCoreStateUpdatedPayload,
    ThreadCreatedPayload, ThreadDeletedPayload, ThreadEventBatch, ThreadForkedPayload, ThreadId,
    ThreadOrigin, ThreadSubscriber, ThreadTerminatedPayload, Timestamp, ToolCallCompletedPayload,
    ToolCallFailedPayload, ToolCallId, ToolCallStartedPayload, ToolCompletedStatus,
    TurnBlockStartedPayload, TurnCompletedPayload, TurnFailedPayload, TurnId, TurnOutcome,
    TurnSettled, TurnStartedPayload, TurnTextDeltaPayload,
};
use agos_model::{
    CancellationToken, FinishReason as ModelFinishReason, ModelDriver, ModelError, ModelEvent,
    ModelInput, ModelOptions,
};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex};

thread_local! {
    static ACTIVE_LANES: RefCell<Vec<ThreadId>> = const { RefCell::new(Vec::new()) };
}

/// Whether the current OS thread is executing the lane of `thread_id`.
pub fn in_lane_of(thread_id: &ThreadId) -> bool {
    ACTIVE_LANES.with(|lanes| lanes.borrow().iter().any(|id| id == thread_id))
}

/// Identifier of the thread lane currently executing on this OS thread.
pub fn current_lane_thread() -> Option<ThreadId> {
    ACTIVE_LANES.with(|lanes| lanes.borrow().last().cloned())
}

/// Owner-provided plugin runtime and transitional legacy hooks/tool sources.
#[derive(Default)]
pub struct ThreadHooks {
    /// New plugin runtime bridge (primary path).
    pub plugin_runtime: Option<Arc<dyn ThreadPluginRuntime>>,
    /// Transitional read-only legacy context hooks for adapter/tests.
    pub context_hooks: Vec<Arc<dyn ContextHook>>,
    /// Additional static/legacy tool sources providing specs and dispatch.
    pub tool_sources: Vec<Arc<dyn ToolSource>>,
    /// Transitional lifecycle observers notified about settled turns and closes.
    pub lifecycle_observers: Vec<Arc<dyn LifecycleObserver>>,
    /// Transitional pre-response gates invoked in registration order.
    pub pre_response_gates: Vec<Arc<dyn PreResponseGate>>,
}

impl Clone for ThreadHooks {
    fn clone(&self) -> Self {
        Self {
            plugin_runtime: self.plugin_runtime.clone(),
            context_hooks: self.context_hooks.clone(),
            tool_sources: self.tool_sources.clone(),
            lifecycle_observers: self.lifecycle_observers.clone(),
            pre_response_gates: self.pre_response_gates.clone(),
        }
    }
}

/// Environment services required to construct a thread.
pub struct ThreadEnv {
    /// Host port.
    pub host: Arc<dyn ThreadHost>,
    /// Optional extension host port.
    pub hook_host: Option<Arc<dyn HookHost>>,
    /// Registered hooks and tool sources.
    pub hooks: ThreadHooks,
    /// Default model driver.
    pub driver: Arc<dyn ModelDriver>,
    /// Maximum retryable model error retries per turn inherited by forks.
    pub max_model_retries: u32,
}

impl ThreadEnv {
    /// Construct an environment with no hooks/gates and a default driver.
    pub fn new(host: Arc<dyn ThreadHost>, driver: Arc<dyn ModelDriver>) -> Self {
        Self {
            host,
            hook_host: None,
            hooks: ThreadHooks::default(),
            driver,
            max_model_retries: 3,
        }
    }
}

/// Root thread construction configuration.
pub struct ThreadConfig {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Thread identifier.
    pub thread_id: ThreadId,
    /// Optional thread title.
    pub title: Option<String>,
    /// Optional parent thread identifier.
    pub parent_thread_id: Option<ThreadId>,
    /// Thread base priority (0 highest, 255 lowest).
    pub base_priority: u8,
    /// Bot base priority used for priority resolution snapshots.
    pub bot_base_priority: u8,
    /// Immutable thread origin (`User` for chat roots/user forks, `Automated`
    /// for code forks and internal tasks).
    pub origin: ThreadOrigin,
    /// Persistence durability.
    pub durability: Durability,
    /// Ownership relationship.
    pub ownership: Ownership,
    /// Tool policy.
    pub tool_policy: ToolPolicy,
    /// Optional task tag.
    pub task_tag: Option<TaskTag>,
    /// Execution budgets.
    pub budgets: TaskBudgets,
    /// Maximum retryable model error retries per turn (default 3).
    pub max_model_retries: u32,
    /// Plugin that created this thread as an owned task, if any.
    pub created_by_plugin: Option<PluginId>,
    /// Environment services.
    pub env: ThreadEnv,
}

impl ThreadConfig {
    /// Construct a root config with defaults (priority 128, Durable, Full, All tools).
    pub fn new(
        bot_id: BotId,
        thread_id: ThreadId,
        host: Arc<dyn ThreadHost>,
        driver: Arc<dyn ModelDriver>,
    ) -> Self {
        Self {
            bot_id,
            thread_id,
            title: None,
            parent_thread_id: None,
            base_priority: 128,
            bot_base_priority: 128,
            origin: ThreadOrigin::User,
            durability: Durability::Durable,
            ownership: Ownership::BotRootDetached,
            tool_policy: ToolPolicy::All,
            task_tag: None,
            budgets: TaskBudgets::default(),
            max_model_retries: 3,
            created_by_plugin: None,
            env: ThreadEnv::new(host, driver),
        }
    }
}

/// Durable lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LifecycleState {
    /// Thread is active.
    Active,
    /// Thread is terminated; no new work executes.
    Terminated,
    /// Thread is deleted (idempotent terminal).
    Deleted,
}

/// Runtime execution phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExecutionPhase {
    /// No active root turn and no pending gate.
    Idle,
    /// Activation is waiting for a pre-response gate completion.
    GatePending,
    /// A root turn is actively executing.
    Working,
}

struct InboxRecord {
    item: InboxItem,
    state: InboxState,
}

enum InboxState {
    Pending,
    Delivered,
    Cancelled,
}

#[derive(Default)]
struct InboxStore {
    entries: BTreeMap<MessageId, InboxRecord>,
    pending_order: Vec<MessageId>,
}

impl InboxStore {
    fn enqueue(&mut self, item: InboxItem) -> Result<(InboxItem, bool), InboxError> {
        if let Some(existing) = self.entries.get(&item.id) {
            if existing.item == item {
                return Ok((existing.item.clone(), false));
            }
            return Err(InboxError::Conflict);
        }
        self.pending_order.push(item.id.clone());
        self.entries.insert(
            item.id.clone(),
            InboxRecord {
                item: item.clone(),
                state: InboxState::Pending,
            },
        );
        Ok((item, true))
    }

    fn pending_items(&self) -> Vec<InboxItem> {
        self.pending_order
            .iter()
            .filter_map(|id| self.entries.get(id))
            .filter(|record| matches!(record.state, InboxState::Pending))
            .map(|record| record.item.clone())
            .collect()
    }

    fn take_pending(&mut self, ids: &[MessageId]) -> Result<Vec<InboxItem>, InboxError> {
        let mut items = Vec::new();
        for id in ids {
            let record = self.entries.get_mut(id).ok_or(InboxError::NotFound)?;
            if !matches!(record.state, InboxState::Pending) {
                return Err(InboxError::Conflict);
            }
            record.state = InboxState::Delivered;
            items.push(record.item.clone());
        }
        self.pending_order.retain(|id| !ids.contains(id));
        Ok(items)
    }

    fn cancel(&mut self, id: &MessageId) -> Result<(), InboxError> {
        let Some(record) = self.entries.get_mut(id) else {
            return Err(InboxError::Conflict);
        };
        if !matches!(record.state, InboxState::Pending) {
            return Err(InboxError::Conflict);
        }
        record.state = InboxState::Cancelled;
        self.pending_order.retain(|pending| pending != id);
        Ok(())
    }

    fn set_delivery(&mut self, id: &MessageId, delivery: Delivery) -> Result<bool, InboxError> {
        let Some(record) = self.entries.get_mut(id) else {
            return Err(InboxError::Conflict);
        };
        if !matches!(record.state, InboxState::Pending) {
            return Err(InboxError::Conflict);
        }
        if record.item.delivery == delivery {
            return Ok(false);
        }
        record.item.delivery = delivery;
        Ok(true)
    }

    fn delivered_or_pending_dedup(&self, dedup_key: &str) -> bool {
        if dedup_key.is_empty() {
            return false;
        }
        self.entries.values().any(|record| {
            matches!(record.state, InboxState::Pending | InboxState::Delivered)
                && record.item.dedup_key == dedup_key
        })
    }
}

struct PendingGate {
    gate_id: GateId,
    root: RootTurnKey,
    first_item_id: MessageId,
    batch_ids: Vec<MessageId>,
}

#[derive(Clone)]
struct TurnToolCall {
    call_id: ToolCallId,
    provider_call_id: Option<String>,
    name: String,
    input: JsonValue,
    idempotency_key: String,
    attempt: u32,
}

#[derive(Default)]
struct ToolCallAccum {
    provider_call_id: Option<String>,
    name: Option<String>,
    arguments: String,
}

struct TurnRuntime {
    turn_id: TurnId,
    trigger_message_id: MessageId,
    reply_message_id: MessageId,
    consumed_message_ids: Vec<MessageId>,
    context_message_ids: Vec<MessageId>,
    drive_name: String,
    model_name: String,
    text: String,
    started_emitted: bool,
    block_started: bool,
    tool_accums: BTreeMap<u32, ToolCallAccum>,
    tool_calls: Vec<TurnToolCall>,
    finish_reason: Option<FinishReason>,
    requested_committed: bool,
    responded: bool,
    checkpointed: bool,
}

enum CurrentPhase {
    AwaitingSlot {
        turn: TurnRuntime,
        attempt_serial: u64,
        cancel: CancellationToken,
        retries: u32,
        snapshot: Box<ProjectionSnapshot>,
    },
    ModelInFlight {
        turn: TurnRuntime,
        attempt_serial: u64,
        cancel: CancellationToken,
        retries: u32,
    },
    RetryWait {
        turn: TurnRuntime,
        retries: u32,
    },
    ToolsRunning {
        turn: TurnRuntime,
        pending_calls: Vec<ToolCallId>,
    },
    BetweenSteps,
}

struct ActiveRoot {
    root: RootTurnKey,
    turn_ids: Vec<TurnId>,
    message_ids: Vec<MessageId>,
    tool_call_ids: Vec<ToolCallId>,
    final_reply_message_id: Option<MessageId>,
    started_at: Timestamp,
    tool_steps: u32,
    model_calls: u32,
    consumed_for_new_turn: Vec<MessageId>,
    request_tool_sources: Vec<Arc<dyn ToolSource>>,
    current: CurrentPhase,
}

struct ThreadState {
    id: ThreadId,
    bot_id: BotId,
    title: Option<String>,
    parent_thread_id: Option<ThreadId>,
    base_priority: u8,
    bot_base_priority: u8,
    origin: ThreadOrigin,
    durability: Durability,
    ownership: Ownership,
    tool_policy: ToolPolicy,
    task_tag: Option<TaskTag>,
    budgets: TaskBudgets,
    max_model_retries: u32,
    created_by_plugin: Option<PluginId>,
    fork_source: Option<ThreadId>,
    lifecycle: LifecycleState,
    phase: ExecutionPhase,
    chain: HistoryChain,
    inbox: InboxStore,
    pending_gate: Option<PendingGate>,
    gate_fence: u64,
    active: Option<ActiveRoot>,
    active_tools: Vec<ToolCallRecord>,
    active_jobs: Vec<JobSnapshot>,
    history_only_turns: BTreeSet<TurnId>,
    terminal_error: Option<agos_domain::TerminalErrorRef>,
    pending_error_for_user: Option<agos_domain::TerminalErrorRef>,
    closed_notified: bool,
    stop_fenced: bool,
    attempt_counter: u64,
    core_state: CoreThreadState,
    core_ledger: Vec<CoreHookExecution>,
    inherited_ledger: Vec<CoreHookExecution>,
    recovery: Option<RecoveryInput>,
}

impl ThreadState {
    fn task_context(&self) -> TaskContext {
        TaskContext {
            bot_id: self.bot_id.clone(),
            thread_id: self.id.clone(),
            origin: self.origin,
            base_priority: self.base_priority,
            durability: self.durability,
            ownership: self.ownership,
            tool_policy: self.tool_policy.clone(),
            task_tag: self.task_tag.clone(),
            budgets: self.budgets.clone(),
        }
    }

    fn thread_info(&self) -> ThreadInfoView {
        let is_internal = !(self.origin == ThreadOrigin::User
            && self.durability == Durability::Durable
            && self.task_tag.is_none());
        let visibility = if is_internal {
            ThreadVisibility::Internal
        } else {
            ThreadVisibility::Public
        };
        ThreadInfoView {
            bot_id: self.bot_id.clone(),
            thread_id: self.id.clone(),
            title: self.title.clone(),
            parent: self.parent_thread_id.clone(),
            priority: self.base_priority,
            origin: self.origin,
            durability: self.durability,
            ownership: self.ownership,
            task_tag: self.task_tag.clone(),
            visibility,
            fork_source: self.fork_source.clone(),
            fork_restore: self
                .recovery
                .as_ref()
                .and_then(|recovery| recovery.fork.clone()),
            created_by_plugin: self.created_by_plugin.clone(),
            active: self.lifecycle == LifecycleState::Active,
            current_root_trigger: self
                .active
                .as_ref()
                .map(|active| active.root.trigger_message_id.clone()),
            is_internal,
            is_user_thread: self.origin == ThreadOrigin::User && !is_internal,
        }
    }
}

struct LaneState {
    queue: VecDeque<LaneMessage>,
    draining: bool,
}

enum LaneMessage {
    Command(ThreadCommand),
    Signal(Signal),
    EnqueueReply {
        item: InboxItem,
        reply: SyncSender<Result<InboxItem, InboxError>>,
    },
    CancelInboxReply {
        id: MessageId,
        reply: SyncSender<Result<(), InboxError>>,
    },
    SetDeliveryReply {
        id: MessageId,
        delivery: Delivery,
        reply: SyncSender<Result<(), InboxError>>,
    },
    CaptureReply {
        reply: SyncSender<ForkPoint>,
    },
    TerminateReply {
        reason: Option<String>,
        reply: SyncSender<()>,
    },
    DeleteReply {
        reason: Option<String>,
        reply: SyncSender<()>,
    },
    DeleteTombstoneReply {
        reason: Option<String>,
        reply: SyncSender<()>,
    },
    DeleteTombstone {
        reason: Option<String>,
    },
}

enum Signal {
    ModelEvent {
        attempt_serial: u64,
        turn_id: TurnId,
        event: ModelEvent,
    },
    ModelStreamError {
        attempt_serial: u64,
        turn_id: TurnId,
        error: ModelError,
    },
    ToolResult {
        call_id: ToolCallId,
        turn_id: TurnId,
        result: Result<ToolExecution, ToolError>,
        duration_ms: u64,
    },
}

/// A thread with a single-flight FIFO lane and shared immutable history chain.
pub struct Thread {
    id: ThreadId,
    bot_id: BotId,
    state: Mutex<ThreadState>,
    lane: Mutex<LaneState>,
    subscriptions: SubscriptionRegistry,
    hooks: ThreadHooks,
    host: Arc<dyn ThreadHost>,
    hook_host: Option<Arc<dyn HookHost>>,
    driver: Arc<dyn ModelDriver>,
    initial_batch: Mutex<Option<ThreadEventBatch>>,
}

fn resolve_tool_sources(
    sources: &[Arc<dyn ToolSource>],
    task_context: &TaskContext,
) -> BTreeMap<ToolName, (Arc<dyn ToolSource>, ToolSpec)> {
    let mut owners: BTreeMap<ToolName, (Arc<dyn ToolSource>, ToolSpec)> = BTreeMap::new();
    for source in sources {
        for spec in source.specs(task_context) {
            owners
                .entry(spec.name.clone())
                .or_insert_with(|| (Arc::clone(source), spec));
        }
    }
    owners
}

fn tool_specs_list(owners: &BTreeMap<ToolName, (Arc<dyn ToolSource>, ToolSpec)>) -> Vec<ToolSpec> {
    owners.values().map(|(_, spec)| spec.clone()).collect()
}

impl Thread {
    /// Construct a thread with an empty chain, Active lifecycle, Idle phase, and empty inbox.
    pub fn new(config: ThreadConfig) -> Arc<Self> {
        let state = ThreadState {
            id: config.thread_id.clone(),
            bot_id: config.bot_id.clone(),
            title: config.title,
            parent_thread_id: config.parent_thread_id,
            base_priority: config.base_priority,
            bot_base_priority: config.bot_base_priority,
            origin: config.origin,
            durability: config.durability,
            ownership: config.ownership,
            tool_policy: config.tool_policy,
            task_tag: config.task_tag,
            budgets: config.budgets,
            max_model_retries: config.max_model_retries,
            created_by_plugin: config.created_by_plugin,
            fork_source: None,
            lifecycle: LifecycleState::Active,
            phase: ExecutionPhase::Idle,
            chain: HistoryChain::new(),
            inbox: InboxStore::default(),
            pending_gate: None,
            gate_fence: 0,
            active: None,
            active_tools: Vec::new(),
            active_jobs: Vec::new(),
            history_only_turns: BTreeSet::new(),
            terminal_error: None,
            pending_error_for_user: None,
            closed_notified: false,
            stop_fenced: false,
            attempt_counter: 0,
            core_state: CoreThreadState::new(),
            core_ledger: Vec::new(),
            inherited_ledger: Vec::new(),
            recovery: None,
        };
        let hooks = config.env.hooks;
        Arc::new(Self {
            id: config.thread_id,
            bot_id: config.bot_id,
            state: Mutex::new(state),
            lane: Mutex::new(LaneState {
                queue: VecDeque::new(),
                draining: false,
            }),
            subscriptions: SubscriptionRegistry::new(),
            hooks,
            host: config.env.host,
            hook_host: config.env.hook_host,
            driver: config.env.driver,
            initial_batch: Mutex::new(None),
        })
    }

    /// Construct a root thread and seal its `thread.created` init segment.
    ///
    /// A restricted thread appends its canonical `ToolPermissions` special
    /// block once in the init segment before any model request. Plugin
    /// lifecycle failure is fatal in [`Thread::try_new_root`].
    pub fn new_root(config: ThreadConfig) -> Arc<Self> {
        Self::try_new_root(config).unwrap_or_else(|error| {
            panic!("thread new_root lifecycle failed: {error}");
        })
    }

    /// Fallible root thread construction used by the kernel for fail-closed
    /// plugin lifecycle registration.
    pub fn try_new_root(config: ThreadConfig) -> Result<Arc<Self>, PluginError> {
        let thread = Self::new(config);
        let now = thread.host.now();
        let (title, parent, priority, origin, task_context, tool_policy, context_hooks, info) = {
            let state = thread
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                state.title.clone(),
                state.parent_thread_id.clone(),
                state.base_priority,
                state.origin,
                state.task_context(),
                state.tool_policy.clone(),
                thread.hooks.context_hooks.clone(),
                state.thread_info(),
            )
        };
        for hook in &context_hooks {
            hook.on_legacy_thread_lifecycle(ThreadLifecycleEvent::Creating, &info);
        }
        if let Some(runtime) = &thread.hooks.plugin_runtime {
            runtime.on_thread_lifecycle(
                ThreadLifecycleEvent::Creating,
                info.clone(),
                None,
                None,
                None,
            )?;
        }
        let mut events = vec![thread.event(
            now,
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title,
                parent_thread_id: parent,
                priority,
                origin,
                created_by_plugin: info.created_by_plugin.clone(),
            }),
        )];
        let mut messages = Vec::new();
        let mut core_state_dirty = false;
        let mut tool_sources = thread.hooks.tool_sources.clone();
        if let Some(runtime) = &thread.hooks.plugin_runtime {
            tool_sources.extend(runtime.tool_sources(&thread.bot_id));
        }
        if !matches!(tool_policy, ToolPolicy::All) {
            let owners = resolve_tool_sources(&tool_sources, &task_context);
            let names: Vec<&str> = owners.keys().map(|name| name.as_str()).collect();
            let current_state = {
                let state = thread
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.core_state.clone()
            };
            if !permission_matches(&current_state, &tool_policy, &names)
                && let Some(permissions) = permissions_state(&tool_policy, &names)
                && let Some(payload) = tool_permissions_payload(&tool_policy, &names)
                && let Ok(message) = special::build_special_message(
                    &thread.id,
                    thread.host.ids().next_message_id(),
                    MessageSource::System,
                    Provenance::System,
                    SpecialPayload::ToolPermissions(payload),
                    false,
                    "",
                    None,
                    now,
                )
            {
                let mut state = thread
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.core_state.permissions = Some(permissions);
                core_state_dirty = true;
                drop(state);
                events.push(thread.event(now, EventPayload::MessageAppended(message.clone())));
                messages.push(message);
            }
        }
        // ThreadInit plugin hook boundary: empty history before init seals.
        let empty_history = LogicalHistory::from_head(None);
        let executed = BTreeSet::new();
        let results = thread.invoke_plugin_hooks_raw(
            ThreadHookStage::ThreadInit,
            &empty_history,
            None,
            None,
            &[],
            &task_context,
            0,
            &executed,
            now,
        );
        let previous_batch = messages.clone();
        let (accepted, diagnostics) = special::accept_plugin_results(
            results,
            ThreadHookStage::ThreadInit,
            &thread.id,
            now,
            thread.host.ids(),
            &previous_batch,
        );
        for diagnostic in diagnostics {
            thread.host.record_diagnostic(format!(
                "plugin hook proposal rejected for thread {}: {diagnostic}",
                thread.id
            ));
        }
        let core_block_ids: Vec<MessageId> = messages.iter().map(|m| m.id.clone()).collect();
        let fixed_record = if core_block_ids.is_empty() {
            None
        } else {
            Some(
                Self::build_core_ledger(
                    CoreHookScope::Thread,
                    CoreHookOwner::Core {
                        stage: CoreHookStage::ThreadInit,
                    },
                    CoreHookStage::ThreadInit,
                    0,
                    CoreHookOutcome::Appended,
                    core_block_ids,
                )
                .map_err(|error| {
                    PluginError::new(PluginErrorKind::LifecycleFailed, error.to_string())
                })?,
            )
        };
        let mut plugin_records = Vec::with_capacity(accepted.len());
        for hook in &accepted {
            plugin_records.push(
                Self::build_core_ledger(
                    CoreHookScope::Thread,
                    CoreHookOwner::Plugin {
                        plugin_id: hook.plugin_id.clone(),
                    },
                    CoreHookStage::ThreadInit,
                    0,
                    hook.outcome,
                    hook.block_ids.clone(),
                )
                .map_err(|error| {
                    PluginError::new(PluginErrorKind::LifecycleFailed, error.to_string())
                })?,
            );
        }
        let state_payload = if core_state_dirty {
            let state = thread
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Some(
                ThreadCoreStateUpdatedPayload::new(state.core_state.clone()).map_err(|error| {
                    PluginError::new(PluginErrorKind::LifecycleFailed, error.to_string())
                })?,
            )
        } else {
            None
        };
        {
            let mut state = thread
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(record) = fixed_record {
                thread.push_core_ledger_record(&mut state, &mut events, now, record);
            }
            for (hook, record) in accepted.into_iter().zip(plugin_records) {
                for message in &hook.messages {
                    events.push(thread.event(now, EventPayload::MessageAppended(message.clone())));
                    messages.push(message.clone());
                }
                thread.push_core_ledger_record(&mut state, &mut events, now, record);
            }
            if let Some(payload) = state_payload {
                events.push(thread.event(now, EventPayload::ThreadCoreStateUpdated(payload)));
            }
            let batch = thread.seal_durable(&mut state, events, messages);
            *thread
                .initial_batch
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(batch);
        }
        Ok(thread)
    }

    /// Peek the init batch if it has not been delivered or taken yet.
    pub fn initial_batch(&self) -> Option<ThreadEventBatch> {
        self.initial_batch
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Publish the init batch exactly once to subscribers currently attached.
    ///
    /// S3 wiring: attach the storage subscriber first, then call this method so the
    /// `thread.created`/`thread.forked` init segment is enqueued for persistence once.
    pub fn publish_initial_batch(&self) -> Option<ThreadEventBatch> {
        let batch = self.take_initial_batch()?;
        self.publish(vec![batch.clone()]);
        Some(batch)
    }

    /// Take the init batch without publishing it, returning it at most once.
    pub fn take_initial_batch(&self) -> Option<ThreadEventBatch> {
        self.initial_batch
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// Thread identifier.
    pub fn id(&self) -> &ThreadId {
        &self.id
    }

    /// Owning Bot identifier.
    pub fn bot_id(&self) -> &BotId {
        &self.bot_id
    }

    /// Optional thread title.
    pub fn title(&self) -> Option<String> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .title
            .clone()
    }

    /// Durable lifecycle state.
    pub fn lifecycle_state(&self) -> LifecycleState {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .lifecycle
    }

    /// Current runtime execution phase.
    pub fn execution_phase(&self) -> ExecutionPhase {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .phase
    }

    /// Base priority.
    pub fn base_priority(&self) -> u8 {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .base_priority
    }

    /// Snapshot of core-owned structured state for this thread.
    pub fn core_state(&self) -> CoreThreadState {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .core_state
            .clone()
    }

    /// Snapshot of core-owned hook execution ledger records for this thread.
    pub fn core_ledger(&self) -> Vec<CoreHookExecution> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .core_ledger
            .clone()
    }

    /// Read-only thread metadata view.
    pub fn info_view(&self) -> ThreadInfoView {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .thread_info()
    }

    /// Snapshot of the task context.
    pub fn task_context(&self) -> TaskContext {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .task_context()
    }

    /// Immutable thread origin.
    pub fn origin(&self) -> ThreadOrigin {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .origin
    }

    /// Model driver bound to this thread (source driver inherited by forks
    /// unless `ForkOptions.driver` overrides it).
    pub fn driver(&self) -> Arc<dyn ModelDriver> {
        Arc::clone(&self.driver)
    }

    /// Pending inbox items in delivery order.
    pub fn pending_inbox(&self) -> Vec<InboxItem> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .inbox
            .pending_items()
    }

    /// Whether a new wake input would create a fresh scheduling turn.
    pub fn needs_new_turn_schedule(&self) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.lifecycle == LifecycleState::Active
            && state.phase == ExecutionPhase::Idle
            && state.active.is_none()
            && state.pending_gate.is_none()
    }

    /// Pending gate identifier, if a gate is pending.
    pub fn pending_gate_id(&self) -> Option<GateId> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending_gate
            .as_ref()
            .map(|gate| gate.gate_id.clone())
    }

    /// Snapshot of the current chain head Arc.
    pub fn chain_head(&self) -> Option<Arc<HistorySegment>> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .chain
            .head
            .clone()
    }

    /// Old-to-new logical history sharing segment Arcs.
    pub fn logical_history(&self) -> LogicalHistory {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .chain
            .logical_history()
    }

    /// Canonical messages with `thread_id` viewed as this thread.
    pub fn logical_messages(&self) -> Vec<Message> {
        let history = self.logical_history();
        history
            .iter_messages()
            .map(|message| message.with_thread_id(self.id.clone()))
            .collect()
    }

    /// Number of active tool calls.
    pub fn active_tool_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active_tools
            .len()
    }

    /// Number of inherited active source jobs (always zero for fork threads).
    pub fn active_job_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active_jobs
            .len()
    }

    /// Whether the thread state mutex can currently be acquired (diagnostics/tests).
    pub fn state_lock_available(&self) -> bool {
        self.state.try_lock().is_ok()
    }

    /// Whether the lane currently has no queued messages and no active drain.
    pub fn is_lane_idle(&self) -> bool {
        let lane = self
            .lane
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        lane.queue.is_empty() && !lane.draining
    }

    /// Subscribe a subscriber to synchronously published batches.
    pub fn subscribe(&self, subscriber: Arc<dyn ThreadSubscriber>) -> agos_domain::SubscriptionId {
        let id = self.host.ids().next_subscription_id();
        self.subscriptions.subscribe(id.clone(), subscriber)
    }

    /// Remove a subscription; returns whether it existed.
    pub fn unsubscribe(&self, id: &agos_domain::SubscriptionId) -> bool {
        self.subscriptions.unsubscribe(id)
    }

    /// Current subscriber count.
    pub fn subscriber_count(&self) -> usize {
        self.subscriptions.subscriber_count()
    }

    /// Submit a command to this thread's lane.
    pub fn submit_command(self: &Arc<Self>, command: ThreadCommand) {
        self.push_lane(LaneMessage::Command(command));
    }

    /// Enqueue an inbox item and wait for the lane result.
    pub fn enqueue_inbox_sync(self: &Arc<Self>, item: InboxItem) -> Result<InboxItem, InboxError> {
        let (tx, rx) = sync_channel(1);
        self.push_lane(LaneMessage::EnqueueReply { item, reply: tx });
        rx.recv().expect("lane dropped inbox reply")
    }

    /// Cancel a pending inbox item and wait for the lane result.
    pub fn cancel_inbox_sync(self: &Arc<Self>, id: MessageId) -> Result<(), InboxError> {
        let (tx, rx) = sync_channel(1);
        self.push_lane(LaneMessage::CancelInboxReply { id, reply: tx });
        rx.recv().expect("lane dropped cancel reply")
    }

    /// Change delivery mode of a pending inbox item and wait for the lane result.
    pub fn set_delivery_sync(
        self: &Arc<Self>,
        id: MessageId,
        delivery: Delivery,
    ) -> Result<(), InboxError> {
        let (tx, rx) = sync_channel(1);
        self.push_lane(LaneMessage::SetDeliveryReply {
            id,
            delivery,
            reply: tx,
        });
        rx.recv().expect("lane dropped delivery reply")
    }

    /// Deliver a gate completion outcome to the lane.
    pub fn gate_complete(self: &Arc<Self>, gate_id: GateId, outcome: GateOutcome) {
        self.submit_command(ThreadCommand::GateComplete { gate_id, outcome });
    }

    /// Mark in-flight tool results as fenced until the lane processes the stop.
    pub fn fence_in_flight(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.stop_fenced = true;
    }

    /// Interrupt the thread.
    pub fn interrupt(self: &Arc<Self>) {
        self.submit_command(ThreadCommand::Interrupt { reason: None });
    }

    /// Terminate the thread.
    pub fn terminate(self: &Arc<Self>, reason: Option<String>) {
        self.submit_command(ThreadCommand::Terminate { reason });
    }

    /// Delete the thread.
    pub fn delete(self: &Arc<Self>, reason: Option<String>) {
        self.submit_command(ThreadCommand::Delete { reason });
    }

    /// Delete a thread whose Bot is already deleted (emits only `thread.deleted`).
    pub fn delete_tombstone(self: &Arc<Self>, reason: Option<String>) {
        self.push_lane(LaneMessage::DeleteTombstone { reason });
    }

    /// Terminate through the lane and wait until the terminal batch is published.
    pub fn terminate_and_wait(self: &Arc<Self>, reason: Option<String>) {
        let (tx, rx) = sync_channel(1);
        self.push_lane(LaneMessage::TerminateReply { reason, reply: tx });
        let _ = rx.recv();
    }

    /// Delete through the lane and wait until the terminal batch is published.
    pub fn delete_and_wait(self: &Arc<Self>, reason: Option<String>) {
        let (tx, rx) = sync_channel(1);
        self.push_lane(LaneMessage::DeleteReply { reason, reply: tx });
        let _ = rx.recv();
    }

    /// Delete a thread whose Bot is already deleted (emits only `thread.deleted`).
    pub fn delete_tombstone_and_wait(self: &Arc<Self>, reason: Option<String>) {
        let (tx, rx) = sync_channel(1);
        self.push_lane(LaneMessage::DeleteTombstoneReply { reason, reply: tx });
        let _ = rx.recv();
    }

    /// Find an existing pending inbox or own-tail message id for a dedup key.
    pub fn dedup_message_id(&self, dedup_key: &str) -> Option<MessageId> {
        if dedup_key.is_empty() {
            return None;
        }
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(item) = state
            .inbox
            .pending_items()
            .into_iter()
            .find(|item| item.dedup_key == dedup_key)
        {
            return Some(item.id);
        }
        let own = state.chain.own_history(&state.id);
        own.iter_messages()
            .find(|message| message.dedup_key == dedup_key)
            .map(|message| message.id.clone())
    }

    /// Look up whether a dedup key exists in this thread's own tail (prefix excluded).
    pub fn own_dedup_exists(&self, dedup_key: &str) -> bool {
        if dedup_key.is_empty() {
            return false;
        }
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.inbox.delivered_or_pending_dedup(dedup_key) {
            return true;
        }
        let own = state.chain.own_history(&state.id);
        own.iter_messages()
            .any(|message| message.dedup_key == dedup_key)
    }

    fn push_lane(self: &Arc<Self>, message: LaneMessage) {
        let should_schedule = {
            let mut lane = self
                .lane
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            lane.queue.push_back(message);
            if lane.draining {
                false
            } else {
                lane.draining = true;
                true
            }
        };
        if should_schedule {
            let this = Arc::clone(self);
            self.host.spawn_blocking(Box::new(move || {
                this.drain_lane();
            }));
        }
    }

    fn push_signal(self: &Arc<Self>, signal: Signal) {
        self.push_lane(LaneMessage::Signal(signal));
    }

    fn drain_lane(self: &Arc<Self>) {
        ACTIVE_LANES.with(|lanes| lanes.borrow_mut().push(self.id.clone()));
        loop {
            let message = {
                let mut lane = self
                    .lane
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match lane.queue.pop_front() {
                    Some(message) => message,
                    None => {
                        lane.draining = false;
                        break;
                    }
                }
            };
            self.handle_lane_message(message);
        }
        ACTIVE_LANES.with(|lanes| {
            let mut lanes = lanes.borrow_mut();
            if let Some(index) = lanes.iter().rposition(|id| id == &self.id) {
                lanes.remove(index);
            }
        });
    }

    fn handle_lane_message(self: &Arc<Self>, message: LaneMessage) {
        match message {
            LaneMessage::Command(command) => self.handle_command(command),
            LaneMessage::Signal(signal) => self.handle_signal(signal),
            LaneMessage::EnqueueReply { item, reply } => {
                let result = self.handle_enqueue_inbox(item);
                let _ = reply.send(result);
            }
            LaneMessage::CancelInboxReply { id, reply } => {
                let result = self.handle_cancel_inbox(&id);
                let _ = reply.send(result);
            }
            LaneMessage::SetDeliveryReply {
                id,
                delivery,
                reply,
            } => {
                let result = self.handle_set_delivery(&id, delivery);
                let _ = reply.send(result);
            }
            LaneMessage::CaptureReply { reply } => {
                let point = self.capture_fork_point();
                let _ = reply.send(point);
            }
            LaneMessage::TerminateReply { reason, reply } => {
                self.handle_terminate(reason);
                let _ = reply.send(());
            }
            LaneMessage::DeleteReply { reason, reply } => {
                self.handle_delete(reason);
                let _ = reply.send(());
            }
            LaneMessage::DeleteTombstoneReply { reason, reply } => {
                self.handle_delete_tombstone(reason);
                let _ = reply.send(());
            }
            LaneMessage::DeleteTombstone { reason } => {
                self.handle_delete_tombstone(reason);
            }
        }
    }

    fn handle_command(self: &Arc<Self>, command: ThreadCommand) {
        match command {
            ThreadCommand::EnqueueInbox { item } => {
                let _ = self.handle_enqueue_inbox(item);
            }
            ThreadCommand::Wake(input) => {
                let _ = self.handle_enqueue_inbox(input.item);
            }
            ThreadCommand::Interrupt { reason } => self.handle_interrupt(reason),
            ThreadCommand::Terminate { reason } => self.handle_terminate(reason),
            ThreadCommand::Delete { reason } => self.handle_delete(reason),
            ThreadCommand::GateComplete { gate_id, outcome } => {
                self.handle_gate_complete(gate_id, outcome);
            }
            ThreadCommand::InboxCancel { inbox_id } => {
                let _ = self.handle_cancel_inbox(&inbox_id);
            }
            ThreadCommand::InboxSetDelivery { inbox_id, delivery } => {
                let _ = self.handle_set_delivery(&inbox_id, delivery);
            }
            ThreadCommand::RetryDue => self.handle_retry_due(),
            ThreadCommand::CaptureForkPoint { reply } => {
                let point = self.capture_fork_point();
                let _ = reply.send(point);
            }
            ThreadCommand::SlotGranted { serial } => self.handle_slot_granted(serial),
            ThreadCommand::CoreEvent { payload } => self.handle_extension_event(payload),
        }
    }

    fn handle_extension_event(self: &Arc<Self>, payload: EventPayload) {
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return;
            }
            match &payload {
                EventPayload::InboxCancelled(notice) => {
                    if state.inbox.cancel(&notice.inbox_id).is_err() {
                        return;
                    }
                }
                EventPayload::JobStarted(started) => {
                    let snapshot = JobSnapshot {
                        job_id: started.job_id.clone(),
                        call_id: started.call_id.clone(),
                        tool_name: started.tool_name.clone(),
                        job_type: started.job_type,
                        status: agos_domain::JobStatus::Running,
                        child_thread_id: started.child_thread_id.clone(),
                    };
                    if let Some(existing) = state
                        .active_jobs
                        .iter_mut()
                        .find(|job| job.job_id == started.job_id)
                    {
                        *existing = snapshot;
                    } else {
                        state.active_jobs.push(snapshot);
                    }
                }
                EventPayload::JobCompleted(completed) => {
                    state
                        .active_jobs
                        .retain(|job| job.job_id != completed.job_id);
                }
                _ => {}
            }
            let now = self.host.now();
            let event = self.event(now, payload);
            self.seal_durable(&mut state, vec![event], Vec::new())
        };
        self.publish(vec![batch]);
    }

    fn event(&self, now: Timestamp, payload: EventPayload) -> EventEnvelope {
        EventEnvelope::for_thread(self.bot_id.clone(), self.id.clone(), now, payload)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_core_ledger(
        scope: CoreHookScope,
        owner: CoreHookOwner,
        stage: CoreHookStage,
        occurrence: u32,
        outcome: CoreHookOutcome,
        block_ids: Vec<MessageId>,
    ) -> Result<CoreHookExecution, ThreadError> {
        CoreHookExecution::new(scope, owner, stage, occurrence, outcome, block_ids)
            .map_err(|error| ThreadError::new(format!("invalid core ledger record: {error}")))
    }

    fn push_core_ledger_record(
        &self,
        state: &mut ThreadState,
        events: &mut Vec<EventEnvelope>,
        now: Timestamp,
        record: CoreHookExecution,
    ) {
        if matches!(record.scope, CoreHookScope::Thread) && record.stage.inherits_on_fork() {
            state.inherited_ledger.push(record.clone());
        }
        state.core_ledger.push(record.clone());
        events.push(self.event(now, EventPayload::ThreadHookExecuted(record)));
    }

    fn push_core_state_event(
        &self,
        state: &mut ThreadState,
        events: &mut Vec<EventEnvelope>,
        now: Timestamp,
    ) -> Result<(), ThreadError> {
        let payload = ThreadCoreStateUpdatedPayload::new(state.core_state.clone())
            .map_err(|error| ThreadError::new(format!("invalid core state event: {error}")))?;
        events.push(self.event(now, EventPayload::ThreadCoreStateUpdated(payload)));
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn invoke_plugin_hooks_raw(
        &self,
        stage: ThreadHookStage,
        history: &LogicalHistory,
        root: Option<&RootTurnKey>,
        trigger_message_id: Option<&MessageId>,
        delivered_message_ids: &[MessageId],
        task_context: &TaskContext,
        occurrence: u32,
        executed_plugins: &BTreeSet<String>,
        now: Timestamp,
    ) -> Vec<PluginHookResult> {
        let Some(runtime) = &self.hooks.plugin_runtime else {
            return Vec::new();
        };
        let info = self.info_view();
        let call = ThreadHookCall {
            stage,
            thread: &info,
            root,
            trigger_message_id,
            history,
            delivered_message_ids,
            task_context,
            occurrence,
            executed_plugins,
            now,
            turn_settled: None,
            trigger_messages: &[],
        };
        runtime.invoke_hook(stage, &call)
    }

    fn executed_plugin_ids(
        &self,
        state: &ThreadState,
        scope: &CoreHookScope,
        stage: CoreHookStage,
        occurrence: u32,
    ) -> BTreeSet<String> {
        state
            .core_ledger
            .iter()
            .filter_map(|record| {
                if &record.scope == scope
                    && record.stage == stage
                    && record.occurrence == occurrence
                    && let CoreHookOwner::Plugin { plugin_id } = &record.owner
                {
                    Some(plugin_id.clone())
                } else {
                    None
                }
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn append_accepted_plugin_hooks(
        &self,
        state: &mut ThreadState,
        events: &mut Vec<EventEnvelope>,
        messages: &mut Vec<Message>,
        now: Timestamp,
        scope: CoreHookScope,
        stage: CoreHookStage,
        occurrence: u32,
        accepted: Vec<special::AcceptedPluginHook>,
    ) -> Result<(), ThreadError> {
        let mut records = Vec::with_capacity(accepted.len());
        for hook in &accepted {
            records.push(Self::build_core_ledger(
                scope.clone(),
                CoreHookOwner::Plugin {
                    plugin_id: hook.plugin_id.clone(),
                },
                stage,
                occurrence,
                hook.outcome,
                hook.block_ids.clone(),
            )?);
        }
        for (hook, record) in accepted.into_iter().zip(records) {
            for message in &hook.messages {
                events.push(self.event(now, EventPayload::MessageAppended(message.clone())));
                messages.push(message.clone());
            }
            self.push_core_ledger_record(state, events, now, record);
        }
        Ok(())
    }

    fn seal_durable(
        &self,
        state: &mut ThreadState,
        events: Vec<EventEnvelope>,
        messages: Vec<Message>,
    ) -> ThreadEventBatch {
        let parent_id = state.chain.head.as_ref().map(|head| head.id.clone());
        state.chain.draft.events.extend(events);
        state.chain.draft.messages.extend(messages);
        let (draft_events, draft_messages) = state.chain.draft.take();
        let segment_id = self.host.ids().next_segment_id();
        let parent = state.chain.head.clone();
        let segment = match parent {
            Some(parent) => HistorySegment::append_child(
                &parent,
                segment_id.clone(),
                self.id.clone(),
                draft_events.clone(),
                draft_messages,
            ),
            None => Arc::new(HistorySegment::new(
                segment_id.clone(),
                self.id.clone(),
                None,
                draft_events.clone(),
                draft_messages,
            )),
        };
        state.chain.head = Some(segment);
        let meta = SegmentMeta {
            segment_id,
            parent_segment_id: parent_id,
        };
        ThreadEventBatch::new_durable(self.id.clone(), meta, draft_events)
            .expect("durable thread batch is valid")
    }

    fn seal_volatile(&self, events: Vec<EventEnvelope>) -> Option<ThreadEventBatch> {
        if events.is_empty() {
            return None;
        }
        Some(
            ThreadEventBatch::new_volatile(self.id.clone(), events)
                .expect("volatile thread batch is valid"),
        )
    }

    fn publish(&self, batches: Vec<ThreadEventBatch>) {
        for batch in batches {
            self.subscriptions.publish(&batch, &self.host);
        }
    }

    fn notify_settled(&self, settled: TurnSettled) {
        self.notify_observation_hook(
            ThreadHookStage::TurnSettled,
            CoreHookScope::RootTurn {
                trigger_message_id: settled.root.trigger_message_id.clone(),
            },
            Some(&settled.root),
            Some(&settled.root.trigger_message_id),
            &[],
            Some(&settled),
            &[],
        );
        for observer in &self.hooks.lifecycle_observers {
            observer.on_turn_settled(&settled);
        }
    }

    fn notify_closed(&self) {
        self.notify_observation_hook(
            ThreadHookStage::ThreadClosed,
            CoreHookScope::Thread,
            None,
            None,
            &[],
            None,
            &[],
        );
        for observer in &self.hooks.lifecycle_observers {
            observer.on_thread_closed(&self.bot_id, &self.id);
        }
    }

    fn notify_inbox_delivered(&self, delivered: &[MessageId]) {
        for inbox_id in delivered {
            self.notify_observation_hook(
                ThreadHookStage::InboxDelivered,
                CoreHookScope::Message {
                    message_id: inbox_id.clone(),
                },
                None,
                Some(inbox_id),
                &[],
                None,
                &[],
            );
            for observer in &self.hooks.lifecycle_observers {
                observer.on_inbox_delivered(&self.bot_id, &self.id, inbox_id);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn notify_observation_hook(
        &self,
        stage: ThreadHookStage,
        scope: CoreHookScope,
        root: Option<&RootTurnKey>,
        trigger: Option<&MessageId>,
        delivered: &[MessageId],
        turn_settled: Option<&TurnSettled>,
        trigger_messages: &[Message],
    ) {
        let Some(runtime) = self.hooks.plugin_runtime.clone() else {
            return;
        };
        let Some(core_stage) = stage.core_stage() else {
            return;
        };
        let (history, info, task_context, executed) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                state.chain.logical_history(),
                state.thread_info(),
                state.task_context(),
                self.executed_plugin_ids(&state, &scope, core_stage, 0),
            )
        };
        let now = self.host.now();
        let call = ThreadHookCall {
            stage,
            thread: &info,
            root,
            trigger_message_id: trigger,
            history: &history,
            delivered_message_ids: delivered,
            task_context: &task_context,
            occurrence: 0,
            executed_plugins: &executed,
            now,
            turn_settled,
            trigger_messages,
        };
        let results = runtime.invoke_hook(stage, &call);
        let previous_batch: Vec<Message> = Vec::new();
        let (accepted, diagnostics) = special::accept_plugin_results(
            results,
            stage,
            &self.id,
            now,
            self.host.ids(),
            &previous_batch,
        );
        for diagnostic in diagnostics {
            self.host.record_diagnostic(format!(
                "plugin hook proposal rejected for thread {}: {diagnostic}",
                self.id
            ));
        }
        if accepted.is_empty() {
            return;
        }
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut events = Vec::new();
            let mut messages = Vec::new();
            if let Err(error) = self.append_accepted_plugin_hooks(
                &mut state,
                &mut events,
                &mut messages,
                now,
                scope,
                core_stage,
                0,
                accepted,
            ) {
                self.host.record_diagnostic(format!(
                    "thread {} core observation ledger append rejected: {error}",
                    self.id
                ));
                return;
            }
            if events.is_empty() {
                return;
            }
            self.seal_durable(&mut state, events, messages)
        };
        self.publish(vec![batch]);
    }

    fn settled_from_active(
        state: &ThreadState,
        active: ActiveRoot,
        outcome: TurnOutcome,
    ) -> TurnSettled {
        TurnSettled {
            bot_id: state.bot_id.clone(),
            thread_id: state.id.clone(),
            root: active.root.clone(),
            turn_ids: active.turn_ids,
            trigger_message_id: active.root.trigger_message_id.clone(),
            final_reply_message_id: active.final_reply_message_id,
            message_ids: active.message_ids,
            tool_call_ids: active.tool_call_ids,
            outcome,
            task_tag: state.task_tag.clone(),
            origin: state.origin,
        }
    }
}

// Keep helper methods that are only used by tests/other slices documented here.
impl Thread {
    /// Return the number of core turns currently open in the active ledger.
    pub fn open_turn_count(&self) -> usize {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match state.active.as_ref().map(|active| &active.current) {
            Some(CurrentPhase::AwaitingSlot { .. })
            | Some(CurrentPhase::ModelInFlight { .. })
            | Some(CurrentPhase::RetryWait { .. })
            | Some(CurrentPhase::ToolsRunning { .. }) => 1,
            _ => 0,
        }
    }

    /// Serial of the model request currently waiting for a scheduler slot.
    pub fn slot_request_serial(&self) -> Option<u64> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match state.active.as_ref().map(|active| &active.current) {
            Some(CurrentPhase::AwaitingSlot { attempt_serial, .. }) => Some(*attempt_serial),
            _ => None,
        }
    }

    /// Whether this thread is internal (ephemeral or tagged task).
    pub fn is_internal(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .task_context()
            .is_internal()
    }

    pub(super) fn deadline_token(&self) -> DeadlineToken {
        DeadlineToken::new(self.id.as_str())
    }

    pub(super) fn schedule_root_deadline(&self, now: Timestamp, deadline_ms: u64) {
        let Some(hook_host) = &self.hook_host else {
            return;
        };
        let at = Timestamp::from_unix_millis(now.as_unix_millis().saturating_add(deadline_ms));
        let _ = hook_host.schedule_deadline(self.deadline_token(), at);
    }

    pub(super) fn cancel_root_deadline(&self) {
        let Some(hook_host) = &self.hook_host else {
            return;
        };
        let _ = hook_host.cancel_deadline(&self.deadline_token());
    }

    /// Return the configured per-turn model retry limit.
    pub fn max_model_retries(&self) -> u32 {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .max_model_retries
    }

    /// Return the backing model driver name.
    pub fn driver_name(&self) -> &str {
        self.driver.driver_name()
    }

    /// Return the backing model name.
    pub fn model_name(&self) -> &str {
        self.driver.model_name()
    }

    /// Return the list of history-only turn identifiers from fork init cleanup.
    pub fn history_only_turns(&self) -> Vec<TurnId> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.history_only_turns.iter().cloned().collect()
    }

    /// Return the optional hook host reference.
    pub fn hook_host(&self) -> Option<&Arc<dyn HookHost>> {
        self.hook_host.as_ref()
    }

    /// Return a logical history view from the current head.
    pub fn history_snapshot(&self) -> LogicalHistory {
        self.logical_history()
    }

    /// Return the last recorded terminal error reference, if any.
    pub fn terminal_error(&self) -> Option<agos_domain::TerminalErrorRef> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .terminal_error
            .clone()
    }
}
