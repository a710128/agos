//! Thread state machine, lane, inbox delivery, model/tool loop, gate, settled, and fork init.
//!
//! Spec: docs/architecture/threads.md

use crate::history::{HistoryChain, SubscriptionRegistry};
use crate::json_parse::parse_tool_input;
use crate::projection::{ProjectionSnapshot, build_projection_input, tool_definitions};
use crate::types::*;
use agos_domain::{
    BotId, ContentBlock, Delivery, EventEnvelope, EventPayload, ExecutionInterruptedPayload,
    FinishReason, GateId, HistorySegment, InboxDeliveredPayload, InboxDeliveryChangedPayload,
    InboxEnqueuedPayload, InboxItem, JobSnapshot, JsonValue, LogicalHistory, Message, MessageId,
    MessageSource, ModelFailedPayload, ModelRequestedPayload, ModelRespondedPayload, Provenance,
    RootTurnKey, SegmentMeta, StepCheckpointedPayload, TaskTag, ThreadCreatedPayload,
    ThreadDeletedPayload, ThreadEventBatch, ThreadForkedPayload, ThreadId, ThreadSubscriber,
    ThreadTerminatedPayload, Timestamp, ToolCallCompletedPayload, ToolCallFailedPayload,
    ToolCallId, ToolCallStartedPayload, ToolCompletedStatus, TurnBlockStartedPayload,
    TurnCompletedPayload, TurnFailedPayload, TurnId, TurnOutcome, TurnSettled, TurnStartedPayload,
    TurnTextDeltaPayload,
};
use agos_model::{
    CancellationToken, FinishReason as ModelFinishReason, ModelDriver, ModelError, ModelEvent,
    ModelInput, ModelOptions,
};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex};

const MAX_MODEL_RETRIES: u32 = 3;

thread_local! {
    static ACTIVE_LANES: RefCell<Vec<ThreadId>> = const { RefCell::new(Vec::new()) };
}

/// Whether the current OS thread is executing the lane of `thread_id`.
pub fn in_lane_of(thread_id: &ThreadId) -> bool {
    ACTIVE_LANES.with(|lanes| lanes.borrow().iter().any(|id| id == thread_id))
}

/// Owner-provided hooks and tool sources registered on a thread.
#[derive(Default)]
pub struct ThreadHooks {
    /// Context hooks invoked outside the state lock to produce tail blocks.
    pub context_hooks: Vec<Arc<dyn ContextHook>>,
    /// Tool sources providing specs and dispatch.
    pub tool_sources: Vec<Arc<dyn ToolSource>>,
    /// Lifecycle observers notified about settled turns and closes.
    pub lifecycle_observers: Vec<Arc<dyn LifecycleObserver>>,
    /// Pre-response gates invoked in registration order.
    pub pre_response_gates: Vec<Arc<dyn PreResponseGate>>,
}

impl Clone for ThreadHooks {
    fn clone(&self) -> Self {
        Self {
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
}

impl ThreadEnv {
    /// Construct an environment with no hooks/gates and a default driver.
    pub fn new(host: Arc<dyn ThreadHost>, driver: Arc<dyn ModelDriver>) -> Self {
        Self {
            host,
            hook_host: None,
            hooks: ThreadHooks::default(),
            driver,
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
    /// Persistence durability.
    pub durability: Durability,
    /// Ownership relationship.
    pub ownership: Ownership,
    /// Tool policy.
    pub tool_policy: ToolPolicy,
    /// Model projection scope.
    pub model_projection: ProjectionScope,
    /// Optional task tag.
    pub task_tag: Option<TaskTag>,
    /// Execution budgets.
    pub budgets: TaskBudgets,
    /// Optional synthetic instruction hint.
    pub hint: Option<HintSpec>,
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
            durability: Durability::Durable,
            ownership: Ownership::BotRootDetached,
            tool_policy: ToolPolicy::All,
            model_projection: ProjectionScope::Full,
            task_tag: None,
            budgets: TaskBudgets::default(),
            hint: None,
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
    current: CurrentPhase,
}

struct ThreadState {
    id: ThreadId,
    bot_id: BotId,
    title: Option<String>,
    parent_thread_id: Option<ThreadId>,
    base_priority: u8,
    bot_base_priority: u8,
    durability: Durability,
    ownership: Ownership,
    tool_policy: ToolPolicy,
    model_projection: ProjectionScope,
    task_tag: Option<TaskTag>,
    budgets: TaskBudgets,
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
    error_context: Option<(MessageId, agos_domain::TerminalErrorRef)>,
    closed_notified: bool,
    task_instruction: Option<String>,
    attempt_counter: u64,
}

impl ThreadState {
    fn task_context(&self) -> TaskContext {
        TaskContext {
            bot_id: self.bot_id.clone(),
            thread_id: self.id.clone(),
            base_priority: self.base_priority,
            durability: self.durability,
            ownership: self.ownership,
            tool_policy: self.tool_policy.clone(),
            model_projection: self.model_projection.clone(),
            task_tag: self.task_tag.clone(),
            budgets: self.budgets.clone(),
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
}

fn resolve_priority(point: &ForkPoint, options: &ForkOptions) -> u8 {
    let origin_base = match options.ownership {
        Ownership::SourceSubthread => point.source_base_priority,
        Ownership::BotRootDetached => point.bot_base_priority,
    };
    let resolved = match options.priority {
        PriorityPolicy::EqualSource => origin_base,
        PriorityPolicy::LowFloor(floor) => floor.max(origin_base),
        PriorityPolicy::Fixed(value) => value,
    };
    match options.ownership {
        Ownership::SourceSubthread => resolved.max(point.source_base_priority),
        Ownership::BotRootDetached => resolved,
    }
}

fn resolve_tool_sources(
    sources: &[Arc<dyn ToolSource>],
    task_context: &TaskContext,
) -> BTreeMap<ToolName, (Arc<dyn ToolSource>, ToolSpec)> {
    let mut owners: BTreeMap<ToolName, (Arc<dyn ToolSource>, ToolSpec)> = BTreeMap::new();
    for source in sources {
        for spec in source.specs(task_context) {
            if !task_context.tool_policy.allows(&spec.name) {
                continue;
            }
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
            durability: config.durability,
            ownership: config.ownership,
            tool_policy: config.tool_policy,
            model_projection: config.model_projection,
            task_tag: config.task_tag,
            budgets: config.budgets,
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
            error_context: None,
            closed_notified: false,
            task_instruction: config.hint.as_ref().map(|hint| hint.text.clone()),
            attempt_counter: 0,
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
        })
    }

    /// Construct a root thread and seal its `thread.created` init segment.
    pub fn new_root(config: ThreadConfig) -> Arc<Self> {
        let thread = Self::new(config);
        let now = thread.host.now();
        let (title, parent, priority) = {
            let state = thread
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                state.title.clone(),
                state.parent_thread_id.clone(),
                state.base_priority,
            )
        };
        let event = thread.event(
            now,
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title,
                parent_thread_id: parent,
                priority,
            }),
        );
        {
            let mut state = thread
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let _ = thread.seal_durable(&mut state, vec![event], Vec::new());
        }
        thread
    }

    /// Construct a fork thread from a captured fork point in process-local state.
    pub fn from_fork(
        point: ForkPoint,
        opts: ForkOptions,
        env: ThreadEnv,
    ) -> Result<Arc<Thread>, ForkError> {
        Self::from_fork_titled(point, opts, env, None)
    }

    /// Construct a fork thread with an optional title.
    pub fn from_fork_titled(
        point: ForkPoint,
        opts: ForkOptions,
        env: ThreadEnv,
        title: Option<String>,
    ) -> Result<Arc<Thread>, ForkError> {
        let thread_id = env.host.ids().next_thread_id();
        let created_at = env.host.now();
        let priority = resolve_priority(&point, &opts);
        let driver = opts
            .driver
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(|| Arc::clone(&env.driver));
        let parent_thread_id = match opts.ownership {
            Ownership::SourceSubthread => Some(point.source.clone()),
            Ownership::BotRootDetached => None,
        };
        let mut events = Vec::new();
        let mut messages = Vec::new();
        events.push(EventEnvelope::for_thread(
            point.bot.clone(),
            thread_id.clone(),
            created_at,
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: title.clone(),
                parent_thread_id: parent_thread_id.clone(),
                priority,
            }),
        ));
        events.push(EventEnvelope::for_thread(
            point.bot.clone(),
            thread_id.clone(),
            created_at,
            EventPayload::ThreadForked(ThreadForkedPayload {
                source_thread_id: point.source.clone(),
                prefix_head_segment_id: point.head.as_ref().map(|head| head.id.clone()),
                referenced_active_jobs: point.active_jobs.clone(),
            }),
        ));
        for tool in &point.open_tools {
            let error = agos_domain::TerminalErrorRef::non_retryable(
                Some("cancelled".to_owned()),
                "cancelled by fork",
            );
            events.push(EventEnvelope::for_thread(
                point.bot.clone(),
                thread_id.clone(),
                created_at,
                EventPayload::ToolCallFailed(ToolCallFailedPayload {
                    call_id: tool.call_id.clone(),
                    error: error.clone(),
                }),
            ));
            let message_id = env.host.ids().next_message_id();
            let message = Message::new(
                message_id,
                thread_id.clone(),
                MessageSource::Tool {
                    name: tool.tool_name.clone(),
                },
                vec![ContentBlock::tool_result(
                    tool.call_id.clone(),
                    "cancelled by fork",
                    true,
                    Provenance::Tool {
                        name: tool.tool_name.clone(),
                    },
                )],
                false,
                tool.call_id.as_str().to_owned(),
                created_at,
            );
            messages.push(message.clone());
            events.push(EventEnvelope::for_thread(
                point.bot.clone(),
                thread_id.clone(),
                created_at,
                EventPayload::MessageAppended(message),
            ));
        }
        let mut history_only_turns = BTreeSet::new();
        for turn in &point.open_turns {
            history_only_turns.insert(turn.turn_id.clone());
            match &turn.state {
                OpenTurnState::Requested => {
                    events.push(EventEnvelope::for_thread(
                        point.bot.clone(),
                        thread_id.clone(),
                        created_at,
                        EventPayload::ModelFailed(ModelFailedPayload {
                            turn_id: turn.turn_id.clone(),
                            trigger_message_id: turn.trigger_message_id.clone(),
                            reply_message_id: turn.reply_message_id.clone(),
                            error: agos_domain::TerminalErrorRef::non_retryable(
                                Some("cancelled".to_owned()),
                                "cancelled by fork",
                            ),
                        }),
                    ));
                }
                OpenTurnState::RespondedUncheckpointed {
                    consumed_message_ids,
                } => {
                    events.push(EventEnvelope::for_thread(
                        point.bot.clone(),
                        thread_id.clone(),
                        created_at,
                        EventPayload::StepCheckpointed(StepCheckpointedPayload {
                            turn_id: turn.turn_id.clone(),
                            reply_message_id: turn.reply_message_id.clone(),
                            consumed_message_ids: consumed_message_ids.clone(),
                        }),
                    ));
                }
            }
        }
        if let Some(hint) = &opts.hint {
            let message_id = env.host.ids().next_message_id();
            let metadata = JsonValue::Object(
                [(
                    "notice".to_owned(),
                    JsonValue::String("fork_hint".to_owned()),
                )]
                .into_iter()
                .collect(),
            );
            let message = Message::from_parts(
                message_id,
                thread_id.clone(),
                MessageSource::System,
                Some(agos_domain::ItemType::Synthetic),
                vec![ContentBlock::text(hint.text.clone(), Provenance::System)],
                false,
                "fork_hint",
                Some(metadata),
                created_at,
            );
            messages.push(message.clone());
            events.push(EventEnvelope::for_thread(
                point.bot.clone(),
                thread_id.clone(),
                created_at,
                EventPayload::InboxDelivered(InboxDeliveredPayload {
                    inbox_id: message.id.clone(),
                    item_type: agos_domain::ItemType::Synthetic,
                    message,
                }),
            ));
        }
        let segment_id = env.host.ids().next_segment_id();
        let parent_segment = point.head.clone();
        let parent_id = parent_segment.as_ref().map(|head| head.id.clone());
        let segment = match parent_segment {
            Some(parent) => HistorySegment::append_child(
                &parent,
                segment_id,
                thread_id.clone(),
                events,
                messages,
            ),
            None => Arc::new(HistorySegment::new(
                segment_id,
                thread_id.clone(),
                None,
                events,
                messages,
            )),
        };
        let _ = parent_id;
        let task_instruction = opts.hint.as_ref().map(|hint| hint.text.clone());
        let state = ThreadState {
            id: thread_id.clone(),
            bot_id: point.bot.clone(),
            title,
            parent_thread_id,
            base_priority: priority,
            bot_base_priority: point.bot_base_priority,
            durability: opts.durability,
            ownership: opts.ownership,
            tool_policy: opts.tool_policy,
            model_projection: opts.model_projection,
            task_tag: opts.task_tag,
            budgets: opts.budgets,
            lifecycle: LifecycleState::Active,
            phase: ExecutionPhase::Idle,
            chain: HistoryChain::from_head(Some(segment)),
            inbox: InboxStore::default(),
            pending_gate: None,
            gate_fence: 0,
            active: None,
            active_tools: Vec::new(),
            active_jobs: Vec::new(),
            history_only_turns,
            terminal_error: None,
            pending_error_for_user: None,
            error_context: None,
            closed_notified: false,
            task_instruction,
            attempt_counter: 0,
        };
        let hooks = env.hooks;
        Ok(Arc::new(Self {
            id: thread_id,
            bot_id: point.bot,
            state: Mutex::new(state),
            lane: Mutex::new(LaneState {
                queue: VecDeque::new(),
                draining: false,
            }),
            subscriptions: SubscriptionRegistry::new(),
            hooks,
            host: env.host,
            hook_host: env.hook_host,
            driver,
        }))
    }

    /// Alias for [`Thread::from_fork`].
    pub fn init_from_fork(
        point: ForkPoint,
        opts: ForkOptions,
        env: ThreadEnv,
    ) -> Result<Arc<Thread>, ForkError> {
        Self::from_fork(point, opts, env)
    }

    /// Thread identifier.
    pub fn id(&self) -> &ThreadId {
        &self.id
    }

    /// Owning Bot identifier.
    pub fn bot_id(&self) -> &BotId {
        &self.bot_id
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

    /// Snapshot of the task context.
    pub fn task_context(&self) -> TaskContext {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .task_context()
    }

    /// Pending inbox items in delivery order.
    pub fn pending_inbox(&self) -> Vec<InboxItem> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .inbox
            .pending_items()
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

    /// Capture an immutable fork point from the current state.
    pub fn capture_fork_point(&self) -> ForkPoint {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut open_tools = Vec::new();
        for record in &state.active_tools {
            open_tools.push(OpenToolSnapshot {
                call_id: record.call_id.clone(),
                turn_id: record.turn_id.clone(),
                reply_message_id: record.reply_message_id.clone(),
                provider_call_id: record.provider_call_id.clone(),
                tool_name: record.tool_name.clone(),
                input: record.input.clone(),
                idempotency_key: record.idempotency_key.clone(),
                attempt: record.attempt,
            });
        }
        let mut open_turns = Vec::new();
        if let Some(active) = &state.active {
            match &active.current {
                CurrentPhase::ModelInFlight { turn, .. } | CurrentPhase::RetryWait { turn, .. } => {
                    open_turns.push(OpenTurnSnapshot {
                        turn_id: turn.turn_id.clone(),
                        trigger_message_id: turn.trigger_message_id.clone(),
                        reply_message_id: turn.reply_message_id.clone(),
                        state: OpenTurnState::Requested,
                    });
                }
                CurrentPhase::ToolsRunning { turn, .. } => {
                    open_turns.push(OpenTurnSnapshot {
                        turn_id: turn.turn_id.clone(),
                        trigger_message_id: turn.trigger_message_id.clone(),
                        reply_message_id: turn.reply_message_id.clone(),
                        state: OpenTurnState::RespondedUncheckpointed {
                            consumed_message_ids: turn.consumed_message_ids.clone(),
                        },
                    });
                }
                CurrentPhase::BetweenSteps => {}
            }
        }
        ForkPoint {
            source: state.id.clone(),
            bot: state.bot_id.clone(),
            head: state.chain.head.clone(),
            open_tools,
            open_turns,
            active_jobs: state.active_jobs.clone(),
            source_base_priority: state.base_priority,
            bot_base_priority: state.bot_base_priority,
        }
    }

    /// Capture a fork point through the source lane.
    pub fn capture_fork_point_via_lane(self: &Arc<Self>) -> ForkPoint {
        let (tx, rx) = sync_channel(1);
        self.push_lane(LaneMessage::CaptureReply { reply: tx });
        rx.recv().expect("lane dropped capture reply")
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
        }
    }

    fn event(&self, now: Timestamp, payload: EventPayload) -> EventEnvelope {
        EventEnvelope::for_thread(self.bot_id.clone(), self.id.clone(), now, payload)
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
        for observer in &self.hooks.lifecycle_observers {
            observer.on_turn_settled(&settled);
        }
    }

    fn notify_closed(&self) {
        for observer in &self.hooks.lifecycle_observers {
            observer.on_thread_closed(&self.bot_id, &self.id);
        }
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
        }
    }

    fn handle_enqueue_inbox(self: &Arc<Self>, item: InboxItem) -> Result<InboxItem, InboxError> {
        let (stored, inserted, batch) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return Err(InboxError::Conflict);
            }
            let (stored, inserted) = state.inbox.enqueue(item.clone())?;
            if !inserted {
                return Ok(stored);
            }
            let now = self.host.now();
            let event = self.event(
                now,
                EventPayload::InboxEnqueued(InboxEnqueuedPayload {
                    item: stored.clone(),
                }),
            );
            let batch = self.seal_durable(&mut state, vec![event], Vec::new());
            (stored, true, batch)
        };
        if inserted {
            self.publish(vec![batch]);
        }
        if stored.wake {
            self.try_start_activation(true);
        }
        Ok(stored)
    }

    fn handle_cancel_inbox(self: &Arc<Self>, id: &MessageId) -> Result<(), InboxError> {
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.inbox.cancel(id)?;
            let now = self.host.now();
            let event = self.event(
                now,
                EventPayload::InboxCancelled(agos_domain::InboxCancelledPayload {
                    inbox_id: id.clone(),
                    reason: agos_domain::InboxCancelReason::User,
                }),
            );
            self.seal_durable(&mut state, vec![event], Vec::new())
        };
        self.publish(vec![batch]);
        Ok(())
    }

    fn handle_set_delivery(
        self: &Arc<Self>,
        id: &MessageId,
        delivery: Delivery,
    ) -> Result<(), InboxError> {
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.inbox.set_delivery(id, delivery)? {
                return Ok(());
            }
            let now = self.host.now();
            let event = self.event(
                now,
                EventPayload::InboxDeliveryChanged(InboxDeliveryChangedPayload {
                    inbox_id: id.clone(),
                    delivery,
                }),
            );
            Some(self.seal_durable(&mut state, vec![event], Vec::new()))
        };
        if let Some(batch) = batch {
            self.publish(vec![batch]);
        }
        Ok(())
    }

    fn try_start_activation(self: &Arc<Self>, run_gate: bool) {
        let (ctx, gates, pending_ids) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active
                || state.phase == ExecutionPhase::GatePending
                || state.pending_gate.is_some()
                || state.active.is_some()
            {
                return;
            }
            let pending = state.inbox.pending_items();
            if pending.is_empty() || !pending.iter().any(|item| item.wake) {
                return;
            }
            let trigger = Self::select_root_batch(&pending)
                .into_iter()
                .next()
                .map(|item| item.id.clone());
            let Some(trigger) = trigger else {
                return;
            };
            let root = RootTurnKey {
                thread_id: self.id.clone(),
                trigger_message_id: trigger,
            };
            let ctx = PreResponseCtx {
                bot_id: self.bot_id.clone(),
                thread_id: self.id.clone(),
                root,
                task_tag: state.task_tag.clone(),
                now: self.host.now(),
                pending_inbox_ids: pending.iter().map(|item| item.id.clone()).collect(),
            };
            (ctx, self.hooks.pre_response_gates.clone(), pending)
        };
        let _ = pending_ids;
        if run_gate {
            for gate in gates {
                match gate.prepare_turn(&ctx, &*self.host) {
                    GateDecision::Proceed => {}
                    GateDecision::Pending(gate_id) => {
                        let mut state = self
                            .state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if state.lifecycle == LifecycleState::Active
                            && state.active.is_none()
                            && state.pending_gate.is_none()
                        {
                            state.gate_fence = state.gate_fence.wrapping_add(1);
                            state.pending_gate = Some(PendingGate {
                                gate_id,
                                root: ctx.root.clone(),
                            });
                            state.phase = ExecutionPhase::GatePending;
                        }
                        return;
                    }
                }
            }
        }
        self.activate_root_after_gate(&ctx.root);
    }

    fn select_root_batch(pending: &[InboxItem]) -> Vec<InboxItem> {
        let mut selected: Vec<InboxItem> = pending
            .iter()
            .filter(|item| item.delivery == Delivery::Steer)
            .cloned()
            .collect();
        if let Some(queue_item) = pending.iter().find(|item| item.delivery == Delivery::Queue) {
            selected.push(queue_item.clone());
        }
        if selected.is_empty()
            && let Some(first) = pending.first()
        {
            selected.push(first.clone());
        }
        selected
    }

    fn select_steer_batch(pending: &[InboxItem]) -> Vec<InboxItem> {
        pending
            .iter()
            .filter(|item| item.delivery == Delivery::Steer)
            .cloned()
            .collect()
    }

    fn activate_root_after_gate(self: &Arc<Self>, predicted_root: &RootTurnKey) {
        let (batches, root_trigger) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active
                || state.active.is_some()
                || state.pending_gate.is_some()
            {
                return;
            }
            let pending = state.inbox.pending_items();
            if pending.is_empty() {
                return;
            }
            let selected = Self::select_root_batch(&pending);
            if selected.is_empty() {
                return;
            }
            let trigger_id = selected[0].id.clone();
            let root = RootTurnKey {
                thread_id: self.id.clone(),
                trigger_message_id: trigger_id.clone(),
            };
            let _ = predicted_root;
            let now = self.host.now();
            let mut events = Vec::new();
            let mut messages = Vec::new();
            let mut delivered_ids = Vec::new();
            let ids: Vec<MessageId> = selected.iter().map(|item| item.id.clone()).collect();
            let items = match state.inbox.take_pending(&ids) {
                Ok(items) => items,
                Err(_) => return,
            };
            for item in items {
                let message = Message::from_parts(
                    item.id.clone(),
                    self.id.clone(),
                    item.source.clone(),
                    Some(item.item_type),
                    item.content.clone(),
                    item.wake,
                    item.dedup_key.clone(),
                    item.metadata.clone(),
                    item.created_at,
                );
                if item.item_type == agos_domain::ItemType::User
                    && let Some(error) = state.pending_error_for_user.take()
                {
                    state.error_context = Some((message.id.clone(), error));
                }
                messages.push(message.clone());
                delivered_ids.push(message.id.clone());
                events.push(self.event(
                    now,
                    EventPayload::InboxDelivered(InboxDeliveredPayload {
                        inbox_id: item.id.clone(),
                        item_type: item.item_type,
                        message: message.clone(),
                    }),
                ));
            }
            let batch = self.seal_durable(&mut state, events, messages);
            let active = ActiveRoot {
                root: root.clone(),
                turn_ids: Vec::new(),
                message_ids: delivered_ids.clone(),
                tool_call_ids: Vec::new(),
                final_reply_message_id: None,
                started_at: now,
                tool_steps: 0,
                model_calls: 0,
                consumed_for_new_turn: delivered_ids,
                current: CurrentPhase::BetweenSteps,
            };
            state.active = Some(active);
            state.phase = ExecutionPhase::Working;
            (vec![batch], root)
        };
        let _ = root_trigger;
        self.publish(batches);
        self.host.request_wake(self.id.clone());
        self.begin_model_turn();
    }

    fn handle_gate_complete(self: &Arc<Self>, gate_id: GateId, outcome: GateOutcome) {
        let root = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(pending) = &state.pending_gate else {
                return;
            };
            if pending.gate_id != gate_id {
                return;
            }
            let root = pending.root.clone();
            state.pending_gate = None;
            if state.phase == ExecutionPhase::GatePending {
                state.phase = ExecutionPhase::Idle;
            }
            if state.lifecycle != LifecycleState::Active {
                return;
            }
            root
        };
        match outcome {
            GateOutcome::Ready => {
                if self.active_is_none() {
                    self.activate_root_after_gate(&root);
                }
            }
            GateOutcome::Declined | GateOutcome::Cancelled => {}
        }
    }

    fn active_is_none(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active
            .is_none()
    }

    fn build_snapshot(
        state: &ThreadState,
        hooks: &ThreadHooks,
        root: &RootTurnKey,
        delivered_ids: Vec<MessageId>,
    ) -> ProjectionSnapshot {
        ProjectionSnapshot {
            bot_id: state.bot_id.clone(),
            thread_id: state.id.clone(),
            root: root.clone(),
            trigger_message_id: root.trigger_message_id.clone(),
            task_tag: state.task_tag.clone(),
            task_context: state.task_context(),
            history: state.chain.logical_history(),
            delivered_message_ids: delivered_ids,
            scope: state.model_projection.clone(),
            task_instruction: state.task_instruction.clone(),
            error_context: state.error_context.clone(),
            context_hooks: hooks.context_hooks.clone(),
        }
    }

    fn begin_model_turn(self: &Arc<Self>) {
        enum BeginOutcome {
            Settled {
                batches: Vec<ThreadEventBatch>,
                settled: Box<TurnSettled>,
            },
            StartWorker {
                attempt_serial: u64,
                turn_id: TurnId,
                cancel: CancellationToken,
                snapshot: Box<ProjectionSnapshot>,
                driver: Arc<dyn ModelDriver>,
            },
        }
        let outcome = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return;
            }
            let Some(mut active) = state.active.take() else {
                return;
            };
            if !matches!(active.current, CurrentPhase::BetweenSteps) {
                state.active = Some(active);
                return;
            }
            let now = self.host.now();
            let deadline_exceeded = state.budgets.deadline_ms.is_some_and(|deadline| {
                now.as_unix_millis()
                    .saturating_sub(active.started_at.as_unix_millis())
                    >= deadline
            });
            let tool_budget_exceeded = state
                .budgets
                .max_tool_steps
                .is_some_and(|limit| active.tool_steps >= limit);
            let model_budget_exceeded = state
                .budgets
                .max_model_calls
                .is_some_and(|limit| active.model_calls >= limit);
            let budget_reason = if tool_budget_exceeded {
                Some("tool step budget exceeded")
            } else if model_budget_exceeded {
                Some("model call budget exceeded")
            } else if deadline_exceeded {
                Some("deadline budget exceeded")
            } else {
                None
            };
            if let Some(reason) = budget_reason {
                let turn_id = self.host.ids().next_turn_id();
                let reply_message_id = self.host.ids().next_message_id();
                active.turn_ids.push(turn_id.clone());
                let trigger_message_id = active.root.trigger_message_id.clone();
                let context_ids = state
                    .chain
                    .logical_history()
                    .iter_messages()
                    .map(|message| message.id.clone())
                    .collect::<Vec<_>>();
                let error = agos_domain::TerminalErrorRef::non_retryable(
                    Some("budget_exceeded".to_owned()),
                    reason,
                );
                let events = vec![
                    self.event(
                        now,
                        EventPayload::ModelRequested(ModelRequestedPayload {
                            turn_id: turn_id.clone(),
                            trigger_message_id: trigger_message_id.clone(),
                            reply_message_id: reply_message_id.clone(),
                            message_ids: context_ids,
                        }),
                    ),
                    self.event(
                        now,
                        EventPayload::ModelFailed(ModelFailedPayload {
                            turn_id: turn_id.clone(),
                            trigger_message_id,
                            reply_message_id,
                            error: error.clone(),
                        }),
                    ),
                ];
                let durable = self.seal_durable(&mut state, events, Vec::new());
                let volatile = self
                    .seal_volatile(vec![self.event(
                        now,
                        EventPayload::TurnFailed(TurnFailedPayload {
                            turn_id,
                            error: error.clone(),
                        }),
                    )])
                    .expect("turn failed event exists");
                let settled = Self::settled_from_active(&state, active, TurnOutcome::Failed);
                state.phase = ExecutionPhase::Idle;
                state.active_tools.clear();
                state.active_jobs.clear();
                state.terminal_error = Some(error.clone());
                state.pending_error_for_user = Some(error);
                BeginOutcome::Settled {
                    batches: vec![durable, volatile],
                    settled: Box::new(settled),
                }
            } else {
                let turn_id = self.host.ids().next_turn_id();
                let reply_message_id = self.host.ids().next_message_id();
                let context_message_ids = state
                    .chain
                    .logical_history()
                    .iter_messages()
                    .map(|message| message.id.clone())
                    .collect::<Vec<_>>();
                let consumed_message_ids = active.consumed_for_new_turn.clone();
                active.consumed_for_new_turn.clear();
                active.turn_ids.push(turn_id.clone());
                active.model_calls = active.model_calls.saturating_add(1);
                let turn = TurnRuntime {
                    turn_id: turn_id.clone(),
                    trigger_message_id: active.root.trigger_message_id.clone(),
                    reply_message_id,
                    consumed_message_ids: consumed_message_ids.clone(),
                    context_message_ids,
                    drive_name: self.driver.driver_name().to_owned(),
                    model_name: self.driver.model_name().to_owned(),
                    text: String::new(),
                    started_emitted: false,
                    block_started: false,
                    tool_accums: BTreeMap::new(),
                    tool_calls: Vec::new(),
                    finish_reason: None,
                    requested_committed: false,
                    responded: false,
                    checkpointed: false,
                };
                state.attempt_counter = state.attempt_counter.wrapping_add(1);
                let attempt_serial = state.attempt_counter;
                let cancel = CancellationToken::new();
                let root = active.root.clone();
                let snapshot =
                    Self::build_snapshot(&state, &self.hooks, &root, consumed_message_ids);
                active.current = CurrentPhase::ModelInFlight {
                    turn,
                    attempt_serial,
                    cancel: cancel.clone(),
                    retries: 0,
                };
                state.active = Some(active);
                BeginOutcome::StartWorker {
                    attempt_serial,
                    turn_id,
                    cancel,
                    snapshot: Box::new(snapshot),
                    driver: Arc::clone(&self.driver),
                }
            }
        };
        match outcome {
            BeginOutcome::Settled { batches, settled } => {
                self.publish(batches);
                self.notify_settled(*settled);
                self.try_start_activation(true);
            }
            BeginOutcome::StartWorker {
                attempt_serial,
                turn_id,
                cancel,
                snapshot,
                driver,
            } => {
                self.spawn_model_worker(attempt_serial, turn_id, cancel, *snapshot, driver);
            }
        }
    }

    fn spawn_model_worker(
        self: &Arc<Self>,
        attempt_serial: u64,
        turn_id: TurnId,
        cancel: CancellationToken,
        snapshot: ProjectionSnapshot,
        driver: Arc<dyn ModelDriver>,
    ) {
        let host = Arc::clone(&self.host);
        let worker_host = Arc::clone(&host);
        let thread = Arc::clone(self);
        let sources = self.hooks.tool_sources.clone();
        let thread_id = self.id.clone();
        host.spawn_blocking(Box::new(move || {
            let wake_ctx = snapshot.wake_ctx();
            let mut hook_blocks = Vec::new();
            for hook in &snapshot.context_hooks {
                hook_blocks.extend(hook.on_wake(&wake_ctx));
            }
            let owners = resolve_tool_sources(&sources, &snapshot.task_context);
            let specs = tool_specs_list(&owners);
            let tools = tool_definitions(&specs);
            let input: ModelInput =
                build_projection_input(&snapshot, hook_blocks, tools, ModelOptions::new())
                    .with_cancellation(cancel.clone());
            match driver.stream(input) {
                Ok(mut stream) => loop {
                    if cancel.is_cancelled() {
                        break;
                    }
                    match stream.next_event() {
                        Some(event) => {
                            if cancel.is_cancelled() {
                                break;
                            }
                            let terminal = event.is_terminal();
                            thread.push_signal(Signal::ModelEvent {
                                attempt_serial,
                                turn_id: turn_id.clone(),
                                event,
                            });
                            if terminal {
                                break;
                            }
                        }
                        None => {
                            if !cancel.is_cancelled() {
                                thread.push_signal(Signal::ModelStreamError {
                                    attempt_serial,
                                    turn_id: turn_id.clone(),
                                    error: ModelError::driver(
                                        "model stream ended without a terminal event",
                                    ),
                                });
                            }
                            break;
                        }
                    }
                },
                Err(error) => {
                    if !cancel.is_cancelled() {
                        thread.push_signal(Signal::ModelStreamError {
                            attempt_serial,
                            turn_id: turn_id.clone(),
                            error,
                        });
                    }
                }
            }
            worker_host.slot_released(thread_id);
        }));
    }

    fn handle_signal(self: &Arc<Self>, signal: Signal) {
        match signal {
            Signal::ModelEvent {
                attempt_serial,
                turn_id,
                event,
            } => self.handle_model_event(attempt_serial, turn_id, event),
            Signal::ModelStreamError {
                attempt_serial,
                turn_id,
                error,
            } => self.handle_model_error(attempt_serial, turn_id, error),
            Signal::ToolResult {
                call_id,
                turn_id,
                result,
                duration_ms,
            } => self.handle_tool_result(call_id, turn_id, result, duration_ms),
        }
    }

    fn handle_model_event(
        self: &Arc<Self>,
        attempt_serial: u64,
        turn_id: TurnId,
        event: ModelEvent,
    ) {
        match event {
            ModelEvent::TextDelta { delta } => {
                let (batch, update) = {
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let Some(active) = state.active.as_mut() else {
                        return;
                    };
                    let CurrentPhase::ModelInFlight {
                        turn,
                        attempt_serial: current_serial,
                        ..
                    } = &mut active.current
                    else {
                        return;
                    };
                    if *current_serial != attempt_serial || turn.turn_id != turn_id {
                        return;
                    }
                    let now = self.host.now();
                    let mut events = Vec::new();
                    let reply_id = turn.reply_message_id.clone();
                    if !turn.started_emitted {
                        turn.started_emitted = true;
                        events.push(self.event(
                            now,
                            EventPayload::TurnStarted(TurnStartedPayload {
                                turn_id: turn_id.clone(),
                                trigger_message_id: turn.trigger_message_id.clone(),
                                reply_message_id: reply_id.clone(),
                            }),
                        ));
                    }
                    if !turn.block_started {
                        turn.block_started = true;
                        events.push(self.event(
                            now,
                            EventPayload::TurnBlockStarted(TurnBlockStartedPayload {
                                turn_id: turn_id.clone(),
                                reply_message_id: reply_id.clone(),
                                block_index: 0,
                                block_type: "text".to_owned(),
                            }),
                        ));
                    }
                    turn.text.push_str(&delta);
                    events.push(self.event(
                        now,
                        EventPayload::TurnTextDelta(TurnTextDeltaPayload {
                            turn_id: turn_id.clone(),
                            reply_message_id: reply_id,
                            block_index: 0,
                            delta,
                        }),
                    ));
                    let batch = self.seal_volatile(events);
                    (batch, true)
                };
                let _ = update;
                if let Some(batch) = batch {
                    self.publish(vec![batch]);
                }
            }
            ModelEvent::ReasoningDelta { .. } => {}
            ModelEvent::ToolCallDelta(delta) => {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(active) = state.active.as_mut() else {
                    return;
                };
                let CurrentPhase::ModelInFlight {
                    turn,
                    attempt_serial: current_serial,
                    ..
                } = &mut active.current
                else {
                    return;
                };
                if *current_serial != attempt_serial || turn.turn_id != turn_id {
                    return;
                }
                let entry = turn.tool_accums.entry(delta.index).or_default();
                if let Some(call_id) = delta.call_id {
                    entry.provider_call_id = Some(call_id);
                }
                if let Some(name) = delta.name {
                    entry.name = Some(name);
                }
                entry.arguments.push_str(&delta.arguments_delta);
            }
            ModelEvent::Completed {
                finish_reason,
                usage: _,
            } => {
                self.handle_model_completed(attempt_serial, turn_id, finish_reason);
            }
            ModelEvent::Error(error) => {
                self.handle_model_error(attempt_serial, turn_id, error);
            }
        }
    }

    fn handle_model_completed(
        self: &Arc<Self>,
        attempt_serial: u64,
        turn_id: TurnId,
        finish_reason: ModelFinishReason,
    ) {
        enum CompletedOutcome {
            Settled {
                batches: Vec<ThreadEventBatch>,
                settled: Box<TurnSettled>,
            },
            StartTools {
                batches: Vec<ThreadEventBatch>,
            },
        }
        let outcome = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(mut active) = state.active.take() else {
                return;
            };
            let valid = matches!(
                &active.current,
                CurrentPhase::ModelInFlight {
                    turn,
                    attempt_serial: current_serial,
                    ..
                } if *current_serial == attempt_serial && turn.turn_id == turn_id
            );
            if !valid {
                state.active = Some(active);
                return;
            }
            let CurrentPhase::ModelInFlight { mut turn, .. } =
                std::mem::replace(&mut active.current, CurrentPhase::BetweenSteps)
            else {
                state.active = Some(active);
                return;
            };
            let now = self.host.now();
            let mut blocks = Vec::new();
            if !turn.text.is_empty() {
                blocks.push(ContentBlock::text(
                    turn.text.clone(),
                    Provenance::Model {
                        driver: turn.drive_name.clone(),
                        model: turn.model_name.clone(),
                    },
                ));
            }
            let accums = std::mem::take(&mut turn.tool_accums);
            let mut tool_calls = Vec::new();
            for (_, accum) in accums {
                let Some(name) = accum.name.clone() else {
                    continue;
                };
                let call_id = self.host.ids().next_tool_call_id();
                let input = parse_tool_input(&accum.arguments);
                let model_provenance = Provenance::Model {
                    driver: turn.drive_name.clone(),
                    model: turn.model_name.clone(),
                };
                blocks.push(ContentBlock::tool_call(
                    call_id.clone(),
                    name.clone(),
                    input.clone(),
                    model_provenance,
                ));
                tool_calls.push(TurnToolCall {
                    idempotency_key: call_id.as_str().to_owned(),
                    call_id,
                    provider_call_id: accum.provider_call_id,
                    name,
                    input,
                    attempt: 1,
                });
            }
            let reply_message_id = turn.reply_message_id.clone();
            let response_finish = map_finish_reason(finish_reason);
            let reply = Message::from_parts(
                reply_message_id.clone(),
                self.id.clone(),
                MessageSource::Model,
                None,
                blocks.clone(),
                false,
                "",
                None,
                now,
            );
            let has_tools = !tool_calls.is_empty();
            let mut events = vec![
                self.event(
                    now,
                    EventPayload::ModelRequested(ModelRequestedPayload {
                        turn_id: turn_id.clone(),
                        trigger_message_id: turn.trigger_message_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        message_ids: turn.context_message_ids.clone(),
                    }),
                ),
                self.event(
                    now,
                    EventPayload::ModelResponded(ModelRespondedPayload {
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        content: blocks.clone(),
                        finish_reason: response_finish,
                        usage: None,
                    }),
                ),
                self.event(now, EventPayload::MessageAppended(reply.clone())),
            ];
            active.message_ids.push(reply_message_id.clone());
            turn.requested_committed = true;
            turn.responded = true;
            turn.finish_reason = Some(response_finish);
            if has_tools {
                turn.tool_calls = tool_calls.clone();
                let pending_calls: Vec<ToolCallId> =
                    tool_calls.iter().map(|call| call.call_id.clone()).collect();
                let trigger_message_id = turn.trigger_message_id.clone();
                let started_emitted = turn.started_emitted;
                let block_started = turn.block_started;
                active.current = CurrentPhase::ToolsRunning {
                    turn,
                    pending_calls,
                };
                state.active = Some(active);
                let mut volatile_events = Vec::new();
                if !started_emitted {
                    volatile_events.push(self.event(
                        now,
                        EventPayload::TurnStarted(TurnStartedPayload {
                            turn_id: turn_id.clone(),
                            trigger_message_id,
                            reply_message_id: reply_message_id.clone(),
                        }),
                    ));
                    if !blocks.is_empty() && !block_started {
                        volatile_events.push(self.event(
                            now,
                            EventPayload::TurnBlockStarted(TurnBlockStartedPayload {
                                turn_id: turn_id.clone(),
                                reply_message_id: reply_message_id.clone(),
                                block_index: 0,
                                block_type: if has_tools {
                                    "tool_call".to_owned()
                                } else {
                                    "text".to_owned()
                                },
                            }),
                        ));
                    }
                }
                let durable = self.seal_durable(&mut state, events, vec![reply.clone()]);
                volatile_events.push(self.event(
                    now,
                    EventPayload::TurnCompleted(TurnCompletedPayload {
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        message: reply,
                        finish_reason: response_finish,
                        usage: None,
                    }),
                ));
                let volatile = self.seal_volatile(volatile_events);
                let mut batches = vec![durable];
                if let Some(volatile) = volatile {
                    batches.push(volatile);
                }
                CompletedOutcome::StartTools { batches }
            } else {
                active.final_reply_message_id = Some(reply_message_id.clone());
                events.push(self.event(
                    now,
                    EventPayload::StepCheckpointed(StepCheckpointedPayload {
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        consumed_message_ids: turn.consumed_message_ids.clone(),
                    }),
                ));
                turn.checkpointed = true;
                let volatile = self.seal_volatile(vec![self.event(
                    now,
                    EventPayload::TurnCompleted(TurnCompletedPayload {
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        message: reply.clone(),
                        finish_reason: response_finish,
                        usage: None,
                    }),
                )]);
                let durable = self.seal_durable(&mut state, events, vec![reply]);
                let settled = Self::settled_from_active(&state, active, TurnOutcome::Completed);
                state.phase = ExecutionPhase::Idle;
                state.active_tools.clear();
                state.active_jobs.clear();
                let mut batches = vec![durable];
                if let Some(volatile) = volatile {
                    batches.push(volatile);
                }
                CompletedOutcome::Settled {
                    batches,
                    settled: Box::new(settled),
                }
            }
        };
        match outcome {
            CompletedOutcome::Settled { batches, settled } => {
                self.publish(batches);
                self.notify_settled(*settled);
                self.try_start_activation(true);
            }
            CompletedOutcome::StartTools { batches } => {
                self.publish(batches);
                self.start_tools_dispatch();
            }
        }
    }

    fn handle_model_error(
        self: &Arc<Self>,
        attempt_serial: u64,
        turn_id: TurnId,
        error: ModelError,
    ) {
        enum Action {
            Retry {
                delay_ms: u64,
            },
            Settled {
                batches: Vec<ThreadEventBatch>,
                settled: Box<TurnSettled>,
            },
        }
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(active) = state.active.as_mut() else {
                return;
            };
            let CurrentPhase::ModelInFlight {
                turn,
                attempt_serial: current_serial,
                retries,
                ..
            } = &mut active.current
            else {
                return;
            };
            if *current_serial != attempt_serial || turn.turn_id != turn_id {
                return;
            }
            if error.retryable && *retries < MAX_MODEL_RETRIES {
                *retries += 1;
                let turn = TurnRuntime {
                    turn_id: turn.turn_id.clone(),
                    trigger_message_id: turn.trigger_message_id.clone(),
                    reply_message_id: turn.reply_message_id.clone(),
                    consumed_message_ids: turn.consumed_message_ids.clone(),
                    context_message_ids: turn.context_message_ids.clone(),
                    drive_name: turn.drive_name.clone(),
                    model_name: turn.model_name.clone(),
                    text: String::new(),
                    started_emitted: false,
                    block_started: false,
                    tool_accums: BTreeMap::new(),
                    tool_calls: Vec::new(),
                    finish_reason: None,
                    requested_committed: false,
                    responded: false,
                    checkpointed: false,
                };
                active.current = CurrentPhase::RetryWait {
                    turn,
                    retries: *retries,
                };
                Action::Retry {
                    delay_ms: error.retry_after_ms.unwrap_or(0),
                }
            } else {
                let now = self.host.now();
                let error_ref = agos_domain::TerminalErrorRef::non_retryable(
                    error.agos_code.clone(),
                    error.message.clone(),
                );
                let turn_id_owned = turn.turn_id.clone();
                let trigger_message_id = turn.trigger_message_id.clone();
                let reply_message_id = turn.reply_message_id.clone();
                let context_ids = turn.context_message_ids.clone();
                let durable_events = vec![
                    self.event(
                        now,
                        EventPayload::ModelRequested(ModelRequestedPayload {
                            turn_id: turn_id_owned.clone(),
                            trigger_message_id: trigger_message_id.clone(),
                            reply_message_id: reply_message_id.clone(),
                            message_ids: context_ids,
                        }),
                    ),
                    self.event(
                        now,
                        EventPayload::ModelFailed(ModelFailedPayload {
                            turn_id: turn_id_owned.clone(),
                            trigger_message_id,
                            reply_message_id,
                            error: error_ref.clone(),
                        }),
                    ),
                ];
                let volatile_events = vec![self.event(
                    now,
                    EventPayload::TurnFailed(TurnFailedPayload {
                        turn_id: turn_id_owned,
                        error: error_ref.clone(),
                    }),
                )];
                let turn = match &mut active.current {
                    CurrentPhase::ModelInFlight { turn, .. } => turn,
                    _ => unreachable!("validated model-in-flight phase"),
                };
                turn.requested_committed = true;
                let durable = self.seal_durable(&mut state, durable_events, Vec::new());
                let volatile = self
                    .seal_volatile(volatile_events)
                    .expect("turn failed event exists");
                let active_root = state
                    .active
                    .take()
                    .expect("active root exists at terminal failure");
                let settled = Self::settled_from_active(&state, active_root, TurnOutcome::Failed);
                state.phase = ExecutionPhase::Idle;
                state.active_tools.clear();
                state.active_jobs.clear();
                state.terminal_error = Some(error_ref.clone());
                state.pending_error_for_user = Some(error_ref);
                Action::Settled {
                    batches: vec![durable, volatile],
                    settled: Box::new(settled),
                }
            }
        };
        match action {
            Action::Retry { delay_ms } => {
                let at = std::time::Instant::now()
                    + std::time::Duration::from_millis(delay_ms.min(60_000));
                self.host.schedule_retry(self.id.clone(), at);
            }
            Action::Settled { batches, settled } => {
                self.publish(batches);
                self.notify_settled(*settled);
                self.try_start_activation(true);
            }
        }
    }

    fn handle_retry_due(self: &Arc<Self>) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return;
            }
            let Some(mut active) = state.active.take() else {
                return;
            };
            let CurrentPhase::RetryWait { turn, retries } = &active.current else {
                state.active = Some(active);
                return;
            };
            let retries = *retries;
            let mut turn = TurnRuntime {
                turn_id: turn.turn_id.clone(),
                trigger_message_id: turn.trigger_message_id.clone(),
                reply_message_id: turn.reply_message_id.clone(),
                consumed_message_ids: turn.consumed_message_ids.clone(),
                context_message_ids: turn.context_message_ids.clone(),
                drive_name: self.driver.driver_name().to_owned(),
                model_name: self.driver.model_name().to_owned(),
                text: String::new(),
                started_emitted: false,
                block_started: false,
                tool_accums: BTreeMap::new(),
                tool_calls: Vec::new(),
                finish_reason: None,
                requested_committed: false,
                responded: false,
                checkpointed: false,
            };
            let _ = &mut turn;
            state.attempt_counter = state.attempt_counter.wrapping_add(1);
            let attempt_serial = state.attempt_counter;
            let cancel = CancellationToken::new();
            let root = active.root.clone();
            let consumed = turn.consumed_message_ids.clone();
            let snapshot = Self::build_snapshot(&state, &self.hooks, &root, consumed);
            active.model_calls = active.model_calls.saturating_add(1);
            let turn_id = turn.turn_id.clone();
            active.current = CurrentPhase::ModelInFlight {
                turn,
                attempt_serial,
                cancel: cancel.clone(),
                retries,
            };
            state.active = Some(active);
            Some((attempt_serial, turn_id, snapshot, cancel))
        };
        if let Some((attempt_serial, turn_id, snapshot, cancel)) = action {
            self.spawn_model_worker(
                attempt_serial,
                turn_id,
                cancel,
                snapshot,
                Arc::clone(&self.driver),
            );
        }
    }

    fn start_tools_dispatch(self: &Arc<Self>) {
        let plan = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(active) = state.active.as_ref() else {
                return;
            };
            let CurrentPhase::ToolsRunning { turn, .. } = &active.current else {
                return;
            };
            (
                state.task_context(),
                turn.turn_id.clone(),
                turn.reply_message_id.clone(),
                turn.tool_calls.clone(),
                self.hooks.tool_sources.clone(),
            )
        };
        let (task_context, turn_id, reply_message_id, tool_calls, sources) = plan;
        let owners = resolve_tool_sources(&sources, &task_context);
        let now = self.host.now();
        let (batch, dispatch) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(active) = state.active.as_mut() else {
                return;
            };
            let CurrentPhase::ToolsRunning {
                pending_calls,
                turn,
            } = &mut active.current
            else {
                return;
            };
            if pending_calls.len() != tool_calls.len() {
                return;
            }
            let mut events = Vec::new();
            let mut records = Vec::new();
            let mut dispatch = Vec::new();
            for call in &tool_calls {
                events.push(self.event(
                    now,
                    EventPayload::ToolCallStarted(ToolCallStartedPayload {
                        call_id: call.call_id.clone(),
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        provider_call_id: call.provider_call_id.clone(),
                        tool_name: call.name.clone(),
                        input: call.input.clone(),
                        idempotency_key: call.idempotency_key.clone(),
                        attempt: call.attempt,
                    }),
                ));
                active.tool_call_ids.push(call.call_id.clone());
                records.push(ToolCallRecord {
                    call_id: call.call_id.clone(),
                    turn_id: turn_id.clone(),
                    reply_message_id: reply_message_id.clone(),
                    provider_call_id: call.provider_call_id.clone(),
                    tool_name: call.name.clone(),
                    input: call.input.clone(),
                    idempotency_key: call.idempotency_key.clone(),
                    attempt: call.attempt,
                    started_at: now,
                });
                dispatch.push(call.clone());
            }
            let _ = turn;
            state.active_tools.extend(records);
            let batch = self.seal_durable(&mut state, events, Vec::new());
            (batch, dispatch)
        };
        self.publish(vec![batch]);
        for call in dispatch {
            let tool_name = ToolName::new(call.name.clone());
            let allowed = task_context.tool_policy.allows(&tool_name);
            let source = if allowed {
                owners.get(&tool_name).map(|(source, _)| Arc::clone(source))
            } else {
                None
            };
            let request = ToolCallRequest {
                call_id: call.call_id.clone(),
                turn_id: turn_id.clone(),
                reply_message_id: reply_message_id.clone(),
                provider_call_id: call.provider_call_id.clone(),
                tool_name: tool_name.clone(),
                input: call.input.clone(),
                idempotency_key: call.idempotency_key.clone(),
                attempt: call.attempt,
            };
            let call_id = call.call_id.clone();
            match source {
                None => {
                    let result = Err(if allowed {
                        ToolError::new(format!("unknown tool {}", tool_name.as_str()))
                            .with_code("unknown_tool")
                    } else {
                        ToolError::new(format!("tool {} is not allowed", tool_name.as_str()))
                            .with_code("tool_not_allowed")
                    });
                    self.push_signal(Signal::ToolResult {
                        call_id,
                        turn_id: turn_id.clone(),
                        result,
                        duration_ms: 0,
                    });
                }
                Some(source) => {
                    let thread = Arc::clone(self);
                    let started_at = now;
                    let call_turn_id = turn_id.clone();
                    let ctx = task_context.clone();
                    self.host.spawn_blocking(Box::new(move || {
                        let result = source.start(request, &ctx);
                        let finished_at = thread.host.now();
                        let duration_ms = finished_at
                            .as_unix_millis()
                            .saturating_sub(started_at.as_unix_millis());
                        thread.push_signal(Signal::ToolResult {
                            call_id,
                            turn_id: call_turn_id,
                            result,
                            duration_ms,
                        });
                    }));
                }
            }
        }
    }

    fn handle_tool_result(
        self: &Arc<Self>,
        call_id: ToolCallId,
        turn_id: TurnId,
        result: Result<ToolExecution, ToolError>,
        duration_ms: u64,
    ) {
        let mut checkpoint_batches = Vec::new();
        let (batches, all_done) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(mut active) = state.active.take() else {
                return;
            };
            let valid = matches!(
                &active.current,
                CurrentPhase::ToolsRunning { turn, .. } if turn.turn_id == turn_id
            );
            if !valid {
                state.active = Some(active);
                return;
            }
            let Some(record_index) = state
                .active_tools
                .iter()
                .position(|record| record.call_id == call_id)
            else {
                state.active = Some(active);
                return;
            };
            let record = state.active_tools.remove(record_index);
            let now = self.host.now();
            let (event, message_content, is_error, tool_provenance) = match result {
                Ok(execution) => {
                    let status = if execution.is_error {
                        ToolCompletedStatus::Error
                    } else {
                        ToolCompletedStatus::Ok
                    };
                    (
                        EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
                            call_id: call_id.clone(),
                            status,
                            result: execution.result.clone(),
                            error: None,
                            duration_ms,
                        }),
                        execution.content,
                        execution.is_error,
                        Provenance::Tool {
                            name: record.tool_name.clone(),
                        },
                    )
                }
                Err(error) => {
                    let terminal = agos_domain::TerminalErrorRef::non_retryable(
                        error.agos_code.clone(),
                        error.message.clone(),
                    );
                    (
                        EventPayload::ToolCallFailed(ToolCallFailedPayload {
                            call_id: call_id.clone(),
                            error: terminal,
                        }),
                        error.message,
                        true,
                        Provenance::Tool {
                            name: record.tool_name.clone(),
                        },
                    )
                }
            };
            let result_message = Message::new(
                self.host.ids().next_message_id(),
                self.id.clone(),
                MessageSource::Tool {
                    name: record.tool_name.clone(),
                },
                vec![ContentBlock::tool_result(
                    call_id.clone(),
                    message_content,
                    is_error,
                    tool_provenance,
                )],
                false,
                call_id.as_str().to_owned(),
                now,
            );
            active.message_ids.push(result_message.id.clone());
            let events = vec![
                self.event(now, event),
                self.event(now, EventPayload::MessageAppended(result_message.clone())),
            ];
            let all_done = {
                let CurrentPhase::ToolsRunning {
                    pending_calls,
                    turn,
                } = &mut active.current
                else {
                    unreachable!("validated tools-running phase");
                };
                pending_calls.retain(|pending| pending != &call_id);
                turn.tool_calls.retain(|call| call.call_id != call_id);
                let all_done = pending_calls.is_empty();
                if all_done {
                    turn.checkpointed = true;
                }
                all_done
            };
            let batch = self.seal_durable(&mut state, events, vec![result_message]);
            if all_done {
                let turn_id = match &active.current {
                    CurrentPhase::ToolsRunning { turn, .. } => turn.turn_id.clone(),
                    _ => unreachable!(),
                };
                let reply_id = match &active.current {
                    CurrentPhase::ToolsRunning { turn, .. } => turn.reply_message_id.clone(),
                    _ => unreachable!(),
                };
                let consumed = match &active.current {
                    CurrentPhase::ToolsRunning { turn, .. } => turn.consumed_message_ids.clone(),
                    _ => unreachable!(),
                };
                let checkpoint_event = self.event(
                    now,
                    EventPayload::StepCheckpointed(StepCheckpointedPayload {
                        turn_id,
                        reply_message_id: reply_id,
                        consumed_message_ids: consumed,
                    }),
                );
                let checkpoint_batch =
                    self.seal_durable(&mut state, vec![checkpoint_event], Vec::new());
                checkpoint_batches.push(checkpoint_batch);
                active.tool_steps = active.tool_steps.saturating_add(1);
                active.current = CurrentPhase::BetweenSteps;
            }
            state.active = Some(active);
            (vec![batch], all_done)
        };
        self.publish(batches);
        if all_done {
            self.publish(checkpoint_batches);
            self.deliver_steers_at_boundary();
            self.begin_model_turn();
        }
    }

    fn deliver_steers_at_boundary(self: &Arc<Self>) {
        let batch = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.active.is_none() {
                return;
            }
            let pending = state.inbox.pending_items();
            let selected = Self::select_steer_batch(&pending);
            if selected.is_empty() {
                return;
            }
            let ids: Vec<MessageId> = selected.iter().map(|item| item.id.clone()).collect();
            let items = match state.inbox.take_pending(&ids) {
                Ok(items) => items,
                Err(_) => return,
            };
            let now = self.host.now();
            let mut events = Vec::new();
            let mut messages = Vec::new();
            let mut delivered_ids = Vec::new();
            for item in items {
                let message = Message::from_parts(
                    item.id.clone(),
                    self.id.clone(),
                    item.source.clone(),
                    Some(item.item_type),
                    item.content.clone(),
                    item.wake,
                    item.dedup_key.clone(),
                    item.metadata.clone(),
                    item.created_at,
                );
                if item.item_type == agos_domain::ItemType::User
                    && let Some(error) = state.pending_error_for_user.take()
                {
                    state.error_context = Some((message.id.clone(), error));
                }
                messages.push(message.clone());
                delivered_ids.push(message.id.clone());
                events.push(self.event(
                    now,
                    EventPayload::InboxDelivered(InboxDeliveredPayload {
                        inbox_id: item.id.clone(),
                        item_type: item.item_type,
                        message,
                    }),
                ));
            }
            let batch = self.seal_durable(&mut state, events, messages);
            if let Some(active) = state.active.as_mut() {
                active.message_ids.extend(delivered_ids.clone());
                active.consumed_for_new_turn.extend(delivered_ids);
            }
            batch
        };
        self.publish(vec![batch]);
    }

    fn handle_interrupt(self: &Arc<Self>, reason: Option<String>) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let had_gate = state.pending_gate.take().is_some();
            if state.phase == ExecutionPhase::GatePending {
                state.phase = ExecutionPhase::Idle;
            }
            let Some(active) = state.active.take() else {
                if had_gate {
                    state.phase = ExecutionPhase::Idle;
                }
                return;
            };
            let cancel = match &active.current {
                CurrentPhase::ModelInFlight { cancel, .. } => Some(cancel.clone()),
                _ => None,
            };
            let settled = Self::settled_from_active(&state, active, TurnOutcome::Cancelled);
            state.phase = ExecutionPhase::Idle;
            state.active_tools.clear();
            state.active_jobs.clear();
            let now = self.host.now();
            let event = self.event(
                now,
                EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                    reason: reason.unwrap_or_else(|| "user".to_owned()),
                }),
            );
            let batch = self.seal_durable(&mut state, vec![event], Vec::new());
            Some((vec![batch], settled, cancel))
        };
        if let Some((batches, settled, cancel)) = action {
            if let Some(cancel) = cancel {
                cancel.cancel();
            }
            self.publish(batches);
            self.notify_settled(settled);
        }
    }

    fn handle_terminate(self: &Arc<Self>, reason: Option<String>) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle != LifecycleState::Active {
                return;
            }
            state.pending_gate = None;
            state.lifecycle = LifecycleState::Terminated;
            let active = state.active.take();
            let cancel = active.as_ref().and_then(|active| match &active.current {
                CurrentPhase::ModelInFlight { cancel, .. } => Some(cancel.clone()),
                _ => None,
            });
            let cancelled_open_turns = active
                .as_ref()
                .map(|active| active.turn_ids.clone())
                .unwrap_or_default();
            let settled = active
                .map(|active| Self::settled_from_active(&state, active, TurnOutcome::Cancelled));
            state.phase = ExecutionPhase::Idle;
            state.active_tools.clear();
            state.active_jobs.clear();
            let now = self.host.now();
            let events = vec![
                self.event(
                    now,
                    EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                        reason: "terminate".to_owned(),
                    }),
                ),
                self.event(
                    now,
                    EventPayload::ThreadTerminated(ThreadTerminatedPayload {
                        reason,
                        cancelled_open_turns,
                    }),
                ),
            ];
            let batch = self.seal_durable(&mut state, events, Vec::new());
            let notify_closed = !state.closed_notified;
            state.closed_notified = true;
            Some((vec![batch], settled, cancel, notify_closed))
        };
        if let Some((batches, settled, cancel, notify_closed)) = action {
            if let Some(cancel) = cancel {
                cancel.cancel();
            }
            self.publish(batches);
            if let Some(settled) = settled {
                self.notify_settled(settled);
            }
            if notify_closed {
                self.notify_closed();
            }
        }
    }

    fn handle_delete(self: &Arc<Self>, reason: Option<String>) {
        let action = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.lifecycle == LifecycleState::Deleted {
                return;
            }
            let was_active = state.lifecycle == LifecycleState::Active;
            state.pending_gate = None;
            state.lifecycle = LifecycleState::Deleted;
            let active = state.active.take();
            let cancel = active.as_ref().and_then(|active| match &active.current {
                CurrentPhase::ModelInFlight { cancel, .. } => Some(cancel.clone()),
                _ => None,
            });
            let cancelled_open_turns = active
                .as_ref()
                .map(|active| active.turn_ids.clone())
                .unwrap_or_default();
            let settled = active
                .map(|active| Self::settled_from_active(&state, active, TurnOutcome::Cancelled));
            state.phase = ExecutionPhase::Idle;
            state.active_tools.clear();
            state.active_jobs.clear();
            let now = self.host.now();
            let mut events = Vec::new();
            if was_active {
                events.push(self.event(
                    now,
                    EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                        reason: "delete".to_owned(),
                    }),
                ));
                events.push(self.event(
                    now,
                    EventPayload::ThreadTerminated(ThreadTerminatedPayload {
                        reason: reason.clone(),
                        cancelled_open_turns,
                    }),
                ));
            }
            events.push(self.event(
                now,
                EventPayload::ThreadDeleted(ThreadDeletedPayload { reason }),
            ));
            let batch = self.seal_durable(&mut state, events, Vec::new());
            let notify_closed = !state.closed_notified;
            state.closed_notified = true;
            Some((vec![batch], settled, cancel, notify_closed))
        };
        if let Some((batches, settled, cancel, notify_closed)) = action {
            if let Some(cancel) = cancel {
                cancel.cancel();
            }
            self.publish(batches);
            if let Some(settled) = settled {
                self.notify_settled(settled);
            }
            if notify_closed {
                self.notify_closed();
            }
        }
    }
}

fn map_finish_reason(reason: ModelFinishReason) -> FinishReason {
    match reason {
        ModelFinishReason::Stop => FinishReason::Stop,
        ModelFinishReason::Length => FinishReason::Length,
        ModelFinishReason::ToolCalls => FinishReason::ToolCalls,
        ModelFinishReason::ContentFilter => FinishReason::ContentFilter,
        ModelFinishReason::Error => FinishReason::Error,
        ModelFinishReason::Unknown => FinishReason::Unknown,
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
            Some(CurrentPhase::ModelInFlight { .. })
            | Some(CurrentPhase::RetryWait { .. })
            | Some(CurrentPhase::ToolsRunning { .. }) => 1,
            _ => 0,
        }
    }

    /// Return the backing model driver name.
    pub fn driver_name(&self) -> &str {
        self.driver.driver_name()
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
