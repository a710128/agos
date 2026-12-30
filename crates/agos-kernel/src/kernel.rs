//! Thin kernel composition root: facade, registry, host threads, subscribe
//! wiring, startup recovery assembly, and lifecycle orchestration.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md,
//! docs/architecture/persistence.md, docs/architecture/scheduler.md
//!
//! TODO(S5): migrate the Bot aggregate (create/delete lifecycle, priority and
//! Thread ownership/cascade orchestration) into the minimal `agos-bot` crate.
//! Until WP-S5 lands, kernel directly hosts the transitional Bot/Thread registry
//! and cascade facade; concrete tools/Job/wait/subagent hooks live in the
//! `agos-tools` extension package and are only wired here through HookHost.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock, Weak};
use std::thread::{self, JoinHandle};

use agos_domain::events::{
    BotCreatedPayload, BotDeletedPayload, EventKind, TombstoneCauseKindPayload,
    TombstoneCausePayload,
};
use agos_domain::{
    Bot, BotId, BotStatus, ContentBlock, CopiedFrom, DeliveryMode, EventEnvelope, InboxItem,
    InboxItemType, Message, MessageId, MessageSource, SubscribeOptions, SubscriptionHandle,
    Thread as DomainThread, ThreadId, ThreadStatus, ThreadSubscriber, Timestamp, ToolCallId,
    TurnId,
};
use agos_model::ModelDriver;
use agos_scheduler::{
    DeleteBotCommand, MetricsSnapshotCommand, RegisterBotCommand, RegisterRootThreadCommand,
    RegisterSubthreadCommand, Scheduler, SchedulerApi, SchedulerConfig, SchedulerError,
    SchedulerMetrics, TickCommand,
};
use agos_storage::{EventQuery, NewEvent, RebuildReport, Storage, StorageSubscriber, StoredEvent};
use agos_thread::{
    CloseOperation, HookHost, HookLedgerRow, HookRegistry, IdSource, RecoveryInput,
    RestoredCheckpoint, RestoredTerminalError, RestoredTurn, SendInput, SharedHookRegistry,
    TaskExecutor, Thread, ThreadDeps, ThreadError, ThreadRestoreInput, ThreadTimerKey,
    ToolCallRecord,
};
use agos_tools::ToolRuntime;
use serde_json::{Value, json};

use crate::clock::Clock;
use crate::error::KernelError;
use crate::executor::SharedExecutor;
use crate::port::{NoopPreRetrieval, PreRetrievalHook, PreRetrievalSnapshot};
use crate::scheduler_host::{
    SchedulerHost, scheduler_channel, set_dispatch_sink, spawn_scheduler_thread,
};
use crate::timer::{CoordinatorEvent, TimerHandle, TimerMode, spawn_timer_thread};
use crate::tools_host::{StorageIdempotencyGuard, extension_ledger_rows, job_ledger_from_storage};

const MAX_SUBSCRIBER_QUEUE: usize = 4096;

/// Configuration and injected ports used to construct a [`Kernel`].
pub struct KernelConfig {
    /// Storage engine holding the event log and derived projections.
    pub storage: Storage,
    /// Model driver boundary used for every model request.
    pub driver: Arc<dyn ModelDriver>,
    /// Injected clock used for all timestamps and timer deadlines.
    pub clock: Arc<dyn Clock>,
    /// Injected deterministic identifier generator.
    pub id_generator: Box<dyn agos_domain::IdGenerator + Send>,
    /// Replaceable pre-retrieval extension point (M2 default no-op).
    pub pre_retrieval: Arc<dyn PreRetrievalHook>,
    /// Scheduler policy configuration (slots, pools, retry backoff).
    pub scheduler_config: SchedulerConfig,
    /// Timer thread driving mode.
    pub timer_mode: TimerMode,
}

impl KernelConfig {
    /// Construct a configuration with the M2 no-op pre-retrieval hook and defaults.
    pub fn new(
        storage: Storage,
        driver: Arc<dyn ModelDriver>,
        clock: Arc<dyn Clock>,
        id_generator: Box<dyn agos_domain::IdGenerator + Send>,
    ) -> Self {
        Self {
            storage,
            driver,
            clock,
            id_generator,
            pre_retrieval: Arc::new(NoopPreRetrieval),
            scheduler_config: SchedulerConfig::default(),
            timer_mode: TimerMode::Real,
        }
    }

    /// Replace the pre-retrieval extension point.
    pub fn with_pre_retrieval(mut self, pre_retrieval: Arc<dyn PreRetrievalHook>) -> Self {
        self.pre_retrieval = pre_retrieval;
        self
    }

    /// Replace the scheduler configuration.
    pub fn with_scheduler_config(mut self, scheduler_config: SchedulerConfig) -> Self {
        self.scheduler_config = scheduler_config;
        self
    }

    /// Select real-clock or manual-timer driving.
    pub fn with_timer_mode(mut self, timer_mode: TimerMode) -> Self {
        self.timer_mode = timer_mode;
        self
    }
}

/// Request to enqueue a new Message into a Thread's durable inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendMessageRequest {
    /// Target Thread identifier.
    pub thread_id: ThreadId,
    /// Mandatory Message source.
    pub source: MessageSource,
    /// Content blocks with server-stamped provenance.
    pub content: Vec<ContentBlock>,
    /// Whether delivery wakes the target Thread (defaults to `true`).
    pub wake: bool,
    /// Steer or queue delivery mode (defaults to steer).
    pub delivery: DeliveryMode,
    /// Optional deduplication key; defaults to the new Message id.
    pub dedup_key: Option<String>,
}

impl SendMessageRequest {
    /// Construct a waking steer send request with no explicit dedup key.
    pub fn new(thread_id: ThreadId, source: MessageSource, content: Vec<ContentBlock>) -> Self {
        Self {
            thread_id,
            source,
            content,
            wake: true,
            delivery: DeliveryMode::Steer,
            dedup_key: None,
        }
    }

    /// Set the wake flag.
    pub fn with_wake(mut self, wake: bool) -> Self {
        self.wake = wake;
        self
    }

    /// Set the delivery mode.
    pub fn with_delivery(mut self, delivery: DeliveryMode) -> Self {
        self.delivery = delivery;
        self
    }

    /// Set the deduplication key.
    pub fn with_dedup_key(mut self, dedup_key: impl Into<String>) -> Self {
        self.dedup_key = Some(dedup_key.into());
        self
    }
}

/// Outcome of enqueueing a Message into the durable inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendMessageOutcome {
    /// Newly enqueued Message or the original Message for a duplicate dedup key.
    pub message: Message,
    /// True when the send matched an existing `(thread_id, dedup_key)`.
    pub deduplicated: bool,
}

/// Deferred send result used by transports that must queue a response before
/// waking asynchronous execution starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredSendOutcome {
    /// Enqueue outcome.
    pub outcome: SendMessageOutcome,
    /// Whether the caller should invoke [`Kernel::schedule_pending_after_send`]
    /// after queuing its response.
    pub should_schedule: bool,
}

/// Consistent read view of a Thread and its committed canonical history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadSnapshot {
    /// Thread entity.
    pub thread: DomainThread,
    /// Canonical history messages in append order.
    pub messages: Vec<Message>,
}

/// Lifecycle result returned by terminate/delete/bot.delete.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LifecycleOutcome {
    /// Newly tombstoned Thread identifiers in deterministic order.
    pub affected_thread_ids: Vec<ThreadId>,
}

/// Result of a kernel-internal or test fork operation.
#[derive(Debug, Clone, PartialEq)]
pub struct ForkThreadOutcome {
    /// Newly created fork Thread entity.
    pub thread: DomainThread,
    /// Number of copied source events.
    pub copied_event_count: u32,
    /// Deterministic synthetic fork hint message identifier.
    pub fork_hint_message_id: MessageId,
    /// Domain fork event batch in publication order.
    pub events: Vec<EventEnvelope>,
}

/// Recovery report event DTO carrying the published domain event without any
/// event-level sequence.
#[derive(Debug, Clone, PartialEq)]
pub struct RecoveryEvent {
    /// Event kind.
    pub kind: EventKind,
    /// Owning Bot.
    pub bot_id: BotId,
    /// Owning Thread.
    pub thread_id: Option<ThreadId>,
    /// Domain payload serialized as JSON for report inspection.
    pub payload: Value,
    /// Event timestamp.
    pub created_at: Timestamp,
    /// Fork source marker, if copied.
    pub copied_from: Option<CopiedFrom>,
}

/// Summary of one automatic restart resume attempt.
#[derive(Debug, Clone, PartialEq)]
pub struct ResumeReport {
    /// Top-level Thread resumed.
    pub thread_id: ThreadId,
    /// Trigger message of the resumed cycle.
    pub trigger_message_id: MessageId,
    /// Attempt number (1-based).
    pub attempt: u32,
    /// Restart continuation synthetic notice message id.
    pub notice_message_id: MessageId,
    /// Recovery events emitted for this resume.
    pub events: Vec<RecoveryEvent>,
}

/// Summary of one exhausted automatic resume budget.
#[derive(Debug, Clone, PartialEq)]
pub struct ResumeExhaustedReport {
    /// Top-level Thread whose budget was exhausted.
    pub thread_id: ThreadId,
    /// Trigger message of the cycle.
    pub trigger_message_id: MessageId,
    /// Turn identifier of the terminal model.failed.
    pub turn_id: TurnId,
    /// Reply message identifier of the terminal model.failed.
    pub reply_message_id: MessageId,
    /// Terminal model.failed recovery event.
    pub event: RecoveryEvent,
}

/// Summary of kernel startup recovery.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RestartRecoveryReport {
    /// All recovery events published in deterministic recovery order.
    pub events: Vec<RecoveryEvent>,
    /// Successful automatic resume attempts.
    pub resumed: Vec<ResumeReport>,
    /// Cycles whose resume budget was exhausted.
    pub exhausted: Vec<ResumeExhaustedReport>,
    /// Top-level active Threads with runnable work after recovery.
    pub runnable_thread_ids: Vec<ThreadId>,
}

#[derive(Default)]
struct Registry {
    bots: BTreeMap<BotId, Bot>,
    threads: HashMap<ThreadId, Arc<Thread>>,
}

pub(crate) struct KernelInner {
    storage: Arc<Storage>,
    driver: Arc<dyn ModelDriver>,
    clock: Arc<dyn Clock>,
    ids: IdSource,
    pre_retrieval: Arc<dyn PreRetrievalHook>,
    scheduler: Arc<SchedulerHost>,
    executor: SharedExecutor,
    #[cfg(feature = "test-support")]
    fake_tools: Arc<agos_tools::FakeToolController>,
    tools: ToolRuntime,
    hooks: SharedHookRegistry,
    hook_host: OnceLock<Arc<dyn HookHost>>,
    timer: TimerHandle,
    timer_tokens: Mutex<BTreeMap<ThreadTimerKey, u64>>,
    next_timer_token: AtomicU64,
    coordinator_tx: Sender<CoordinatorEvent>,
    registry: Mutex<Registry>,
    storage_subscriber: Arc<StorageSubscriber>,
    persistence_diagnostics: Arc<Mutex<Vec<String>>>,
    recovery_done: AtomicBool,
    shutdown: AtomicBool,
}

struct RuntimeThreads {
    scheduler: JoinHandle<()>,
    timer: JoinHandle<()>,
    coordinator: JoinHandle<()>,
}

/// Agos kernel facade and thin runtime composition root.
pub struct Kernel {
    inner: Arc<KernelInner>,
    threads: Mutex<Option<RuntimeThreads>>,
}

struct ThreadClock(Arc<dyn Clock>);

impl agos_thread::Clock for ThreadClock {
    fn now(&self) -> Timestamp {
        self.0.now()
    }
}

struct KernelHookHost {
    inner: Weak<KernelInner>,
}

impl HookHost for KernelHookHost {
    fn spawn_blocking(&self, name: String, task: Box<dyn FnOnce() + Send + 'static>) {
        if let Some(inner) = self.inner.upgrade() {
            inner.executor.spawn(name, task);
        }
    }

    fn thread(&self, thread_id: &ThreadId) -> Option<Arc<Thread>> {
        self.inner.upgrade()?.thread_handle(thread_id)
    }

    fn create_child_thread(
        &self,
        parent_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<Arc<Thread>, String> {
        let inner = self
            .inner
            .upgrade()
            .ok_or_else(|| "kernel unavailable".to_owned())?;
        inner
            .create_child_thread_inner(parent_thread_id, title, priority)
            .map_err(|error| error.to_string())
    }

    fn fork_thread(
        &self,
        source_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<Arc<Thread>, String> {
        let inner = self
            .inner
            .upgrade()
            .ok_or_else(|| "kernel unavailable".to_owned())?;
        inner
            .fork_thread_inner(source_thread_id, title, priority)
            .map(|(thread, _)| thread)
            .map_err(|error| error.to_string())
    }

    fn schedule_timer(&self, key: ThreadTimerKey, deadline_ms: u64) {
        if let Some(inner) = self.inner.upgrade() {
            inner.schedule_timer(key, deadline_ms);
        }
    }

    fn cancel_timer(&self, key: &ThreadTimerKey) {
        if let Some(inner) = self.inner.upgrade() {
            inner.cancel_timer(key);
        }
    }

    fn timer_active(&self, key: &ThreadTimerKey) -> bool {
        self.inner
            .upgrade()
            .is_some_and(|inner| inner.timer_active(key))
    }

    fn finish_timer(&self, key: &ThreadTimerKey, token: u64) {
        if let Some(inner) = self.inner.upgrade() {
            inner.finish_timer_token(key, token);
        }
    }

    fn now(&self) -> Timestamp {
        self.inner
            .upgrade()
            .map_or_else(|| Timestamp::from_unix_millis(0), |inner| inner.clock.now())
    }

    fn ids(&self) -> IdSource {
        self.inner.upgrade().map_or_else(
            || IdSource::new(Box::new(agos_domain::DeterministicIdGenerator::new(0))),
            |inner| inner.ids.clone(),
        )
    }

    fn driver_name(&self) -> String {
        self.inner
            .upgrade()
            .map_or_else(String::new, |inner| inner.driver.driver_name().to_owned())
    }

    fn model_name(&self) -> String {
        self.inner
            .upgrade()
            .map_or_else(String::new, |inner| inner.driver.model_name().to_owned())
    }

    fn extension_ledger(&self, thread_id: &ThreadId) -> Vec<HookLedgerRow> {
        self.inner.upgrade().map_or_else(Vec::new, |inner| {
            extension_ledger_rows(inner.storage.as_ref(), thread_id)
        })
    }
}

struct KernelContextHook {
    inner: Weak<KernelInner>,
}

impl agos_thread::ContextHook for KernelContextHook {
    fn pre_retrieval(&self, ctx: &agos_thread::WakeContext, _host: &dyn HookHost) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        inner.pre_retrieval.pre_retrieve(PreRetrievalSnapshot {
            thread_id: &ctx.thread_id,
            turn_id: &ctx.turn_id,
            trigger_message_id: &ctx.trigger_message_id,
            messages: &ctx.messages,
        });
    }
}

impl KernelInner {
    fn thread_handle(&self, thread_id: &ThreadId) -> Option<Arc<Thread>> {
        self.registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .threads
            .get(thread_id)
            .cloned()
    }

    fn now_ms(&self) -> u64 {
        self.clock.now().as_unix_millis()
    }

    fn thread_deps(&self) -> ThreadDeps {
        ThreadDeps {
            clock: Arc::new(ThreadClock(Arc::clone(&self.clock))),
            ids: self.ids.clone(),
            scheduler: Arc::clone(&self.scheduler) as Arc<dyn SchedulerApi>,
            driver: Arc::clone(&self.driver),
            executor: Arc::new(self.executor.clone()) as Arc<dyn TaskExecutor>,
            hooks: Arc::clone(&self.hooks),
            host: self
                .hook_host
                .get()
                .cloned()
                .expect("hook host initialized"),
        }
    }

    fn subscribe_thread(&self, thread: &Arc<Thread>) -> Result<(), ThreadError> {
        let storage_subscriber = Arc::clone(&self.storage_subscriber);
        thread.subscribe(
            SubscribeOptions {
                queue_capacity: Some(MAX_SUBSCRIBER_QUEUE),
            },
            storage_subscriber,
        )?;
        Ok(())
    }

    fn schedule_timer(&self, key: ThreadTimerKey, deadline_ms: u64) {
        let token = self.next_timer_token.fetch_add(1, Ordering::SeqCst) + 1;
        self.timer_tokens
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.clone(), token);
        self.timer.add(key, token, deadline_ms);
    }

    fn cancel_timer(&self, key: &ThreadTimerKey) {
        self.timer_tokens
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(key);
        self.timer.cancel(key.clone());
    }

    fn timer_active(&self, key: &ThreadTimerKey) -> bool {
        self.timer_tokens
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(key)
    }

    fn timer_token_matches(&self, key: &ThreadTimerKey, token: u64) -> bool {
        let tokens = self
            .timer_tokens
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        tokens.get(key).copied() == Some(token)
    }

    fn finish_timer_token(&self, key: &ThreadTimerKey, token: u64) {
        let mut tokens = self
            .timer_tokens
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if tokens.get(key).copied() == Some(token) {
            tokens.remove(key);
        }
    }

    fn persist_global_event_async(&self, event: NewEvent) {
        let storage = Arc::clone(&self.storage);
        let diagnostics = Arc::clone(&self.persistence_diagnostics);
        self.executor.spawn(
            "agos-global-event".to_owned(),
            Box::new(move || {
                if let Err(error) = storage.append_best_effort_event(event) {
                    let mut diagnostics =
                        diagnostics.lock().unwrap_or_else(PoisonError::into_inner);
                    if diagnostics.len() >= 64 {
                        diagnostics.remove(0);
                    }
                    diagnostics.push(format!("global event persist failed: {error}"));
                }
            }),
        );
    }

    fn create_thread_inner(
        self: &Arc<Self>,
        bot_id: &BotId,
        title: Option<String>,
        parent_thread_id: Option<&ThreadId>,
        priority: Option<u8>,
    ) -> Result<Arc<Thread>, KernelError> {
        let bot = {
            let registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
            registry.bots.get(bot_id).cloned()
        }
        .or(self.storage.get_bot(bot_id)?)
        .ok_or_else(|| KernelError::NotFound {
            entity: "bot",
            id: bot_id.to_string(),
        })?;
        if bot.status() != BotStatus::Active {
            return Err(KernelError::Conflict(format!("bot {bot_id} is deleted")));
        }
        let (parent_priority, parent_status) = if let Some(parent_id) = parent_thread_id {
            let parent = self
                .thread_handle(parent_id)
                .ok_or_else(|| KernelError::NotFound {
                    entity: "thread",
                    id: parent_id.to_string(),
                })?;
            let entity = parent.entity()?;
            if entity.bot_id() != bot_id {
                return Err(KernelError::InvalidInput(
                    "parent thread belongs to another bot".to_owned(),
                ));
            }
            if entity.status() != ThreadStatus::Active {
                return Err(KernelError::Conflict(format!(
                    "thread {} is {}",
                    entity.id(),
                    entity.status().as_str()
                )));
            }
            (entity.priority(), entity.status())
        } else {
            (bot.priority(), ThreadStatus::Active)
        };
        let _ = parent_status;
        let resolved_priority = if parent_thread_id.is_some() {
            DomainThread::resolve_child_priority(parent_priority, priority)
                .map_err(KernelError::InvalidInput)?
        } else {
            bot.priority()
        };
        let entity = DomainThread::from_parts(
            self.ids.next_thread_id(),
            bot_id.clone(),
            title,
            parent_thread_id.cloned(),
            resolved_priority,
            ThreadStatus::Active,
            self.clock.now(),
        );
        let thread = Thread::new(entity.clone(), self.thread_deps());
        match parent_thread_id {
            Some(parent_id) => {
                self.scheduler
                    .register_subthread(RegisterSubthreadCommand {
                        thread_id: entity.id().clone(),
                        parent_thread_id: parent_id.clone(),
                        priority: Some(resolved_priority),
                    })
                    .map_err(map_scheduler_error)?;
            }
            None => {
                self.scheduler
                    .register_root_thread(RegisterRootThreadCommand {
                        thread_id: entity.id().clone(),
                        bot_id: bot_id.clone(),
                    })
                    .map_err(map_scheduler_error)?;
            }
        }
        self.subscribe_thread(&thread)?;
        thread.publish_created()?;
        self.registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .threads
            .insert(entity.id().clone(), Arc::clone(&thread));
        Ok(thread)
    }

    fn create_child_thread_inner(
        self: &Arc<Self>,
        parent_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<Arc<Thread>, KernelError> {
        let parent = self
            .thread_handle(parent_thread_id)
            .ok_or_else(|| KernelError::NotFound {
                entity: "thread",
                id: parent_thread_id.to_string(),
            })?;
        let bot_id = parent.entity()?.bot_id().clone();
        self.create_thread_inner(&bot_id, title, Some(parent_thread_id), priority)
    }

    fn fork_thread_inner(
        self: &Arc<Self>,
        source_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<(Arc<Thread>, ForkThreadOutcome), KernelError> {
        let source = self
            .thread_handle(source_thread_id)
            .ok_or_else(|| KernelError::NotFound {
                entity: "thread",
                id: source_thread_id.to_string(),
            })?;
        let source_entity = source.entity()?;
        if source_entity.status() != ThreadStatus::Active {
            return Err(KernelError::Conflict(format!(
                "thread {} is {}",
                source_entity.id(),
                source_entity.status().as_str()
            )));
        }
        let bot = {
            let registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
            registry.bots.get(source_entity.bot_id()).cloned()
        }
        .or(self.storage.get_bot(source_entity.bot_id())?)
        .ok_or_else(|| KernelError::NotFound {
            entity: "bot",
            id: source_entity.bot_id().to_string(),
        })?;
        if bot.status() != BotStatus::Active {
            return Err(KernelError::Conflict(format!(
                "bot {} is deleted",
                bot.id()
            )));
        }
        let resolved = DomainThread::resolve_child_priority(source_entity.priority(), priority)
            .map_err(KernelError::InvalidInput)?;
        let snapshot = source.fork_snapshot()?;
        let fork_entity = DomainThread::from_parts(
            self.ids.next_thread_id(),
            source_entity.bot_id().clone(),
            title,
            Some(source_thread_id.clone()),
            resolved,
            ThreadStatus::Active,
            self.clock.now(),
        );
        let fork_thread = Thread::new(fork_entity.clone(), self.thread_deps());
        self.scheduler
            .register_subthread(RegisterSubthreadCommand {
                thread_id: fork_entity.id().clone(),
                parent_thread_id: source_thread_id.clone(),
                priority: Some(resolved),
            })
            .map_err(map_scheduler_error)?;
        self.subscribe_thread(&fork_thread)?;
        let outcome = fork_thread.populate_from_snapshot(snapshot)?;
        self.registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .threads
            .insert(fork_entity.id().clone(), Arc::clone(&fork_thread));
        let fork_hint_message_id = outcome
            .fork_hint_message_id
            .ok_or_else(|| KernelError::Unavailable("fork hint id missing".to_owned()))?;
        Ok((
            fork_thread,
            ForkThreadOutcome {
                thread: fork_entity,
                copied_event_count: outcome.copied_event_count,
                fork_hint_message_id,
                events: outcome.events,
            },
        ))
    }
}

fn map_scheduler_error(error: SchedulerError) -> KernelError {
    match error {
        SchedulerError::InvalidConfig(message) => KernelError::InvalidInput(message),
        SchedulerError::BotAlreadyExists(_) | SchedulerError::ThreadAlreadyExists(_) => {
            KernelError::Conflict(error.to_string())
        }
        SchedulerError::UnknownBot(bot_id) => KernelError::NotFound {
            entity: "bot",
            id: bot_id.to_string(),
        },
        SchedulerError::UnknownThread(thread_id) => KernelError::NotFound {
            entity: "thread",
            id: thread_id.to_string(),
        },
        SchedulerError::QuotaExceeded { max_queued_turns } => {
            KernelError::QuotaExceeded { max_queued_turns }
        }
        SchedulerError::PriorityHigherThanParent { .. } => {
            KernelError::InvalidInput(error.to_string())
        }
        other => KernelError::Conflict(other.to_string()),
    }
}

impl From<ThreadError> for KernelError {
    fn from(error: ThreadError) -> Self {
        match error {
            ThreadError::InvalidInput(detail) => Self::InvalidInput(detail),
            ThreadError::Conflict(detail) => Self::Conflict(detail),
            ThreadError::InboxConflict(detail) => Self::InboxConflict(detail),
            ThreadError::QuotaExceeded { max_queued_turns } => {
                Self::QuotaExceeded { max_queued_turns }
            }
            ThreadError::Unavailable(detail) => Self::Unavailable(detail),
        }
    }
}

impl Kernel {
    /// Construct and start the kernel host threads and registries.
    pub fn new(config: KernelConfig) -> Self {
        let KernelConfig {
            storage,
            driver,
            clock,
            id_generator,
            pre_retrieval,
            scheduler_config,
            timer_mode,
        } = config;
        let storage = Arc::new(storage);
        let ids = IdSource::new(id_generator);
        let executor = SharedExecutor::new();
        let guard = Arc::new(StorageIdempotencyGuard::new(Arc::clone(&storage)));
        #[cfg(feature = "test-support")]
        let (tool_runtime, fake_tools) = agos_tools::fake::test_runtime(guard);
        #[cfg(not(feature = "test-support"))]
        let tool_runtime = ToolRuntime::new(agos_tools::ToolRegistry::new(), guard);
        let hooks: SharedHookRegistry = Arc::new(RwLock::new(HookRegistry::new()));
        let persistence_diagnostics = Arc::new(Mutex::new(Vec::<String>::new()));
        let clock_for_scheduler = Arc::clone(&clock);
        let (scheduler, sched_rx, sink) =
            scheduler_channel(Arc::new(move || clock_for_scheduler.now().as_unix_millis()));
        let scheduler = Arc::new(scheduler);
        let (timer_tx, timer_rx) = mpsc::channel::<crate::timer::TimerCommand>();
        let timer = TimerHandle::new(timer_tx.clone());
        let (coord_tx, coord_rx) = mpsc::channel::<CoordinatorEvent>();
        let storage_subscriber = Arc::new(StorageSubscriber::new((*storage).clone()));
        let scheduler_policy =
            Scheduler::new(scheduler_config.clone()).expect("validated scheduler configuration");
        let inner = Arc::new(KernelInner {
            storage,
            driver,
            clock: Arc::clone(&clock),
            ids,
            pre_retrieval,
            scheduler,
            executor: executor.clone(),
            #[cfg(feature = "test-support")]
            fake_tools,
            tools: tool_runtime.clone(),
            hooks: Arc::clone(&hooks),
            hook_host: OnceLock::new(),
            timer,
            timer_tokens: Mutex::new(BTreeMap::new()),
            next_timer_token: AtomicU64::new(0),
            coordinator_tx: coord_tx.clone(),
            registry: Mutex::new(Registry::default()),
            storage_subscriber,
            persistence_diagnostics,
            recovery_done: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
        });
        let hook_host: Arc<dyn HookHost> = Arc::new(KernelHookHost {
            inner: Arc::downgrade(&inner),
        });
        let _ = inner.hook_host.set(Arc::clone(&hook_host));
        {
            let mut registry = hooks.write().unwrap_or_else(PoisonError::into_inner);
            registry.push_context(Arc::new(KernelContextHook {
                inner: Arc::downgrade(&inner),
            }));
            registry.push_context(tool_runtime.context_hook());
            registry.push_tool(tool_runtime.tool_hook());
            registry.push_lifecycle(tool_runtime.lifecycle_hook());
        }
        let dispatch_tx = coord_tx.clone();
        set_dispatch_sink(
            &sink,
            Arc::new(move |dispatch: agos_scheduler::DispatchRequest| {
                // Non-blocking command handoff: scheduler host never calls Thread
                // APIs or holds kernel/scheduler locks while forwarding dispatch.
                let _ = dispatch_tx.send(CoordinatorEvent::DispatchModel {
                    thread_id: dispatch.thread_id,
                    request_id: dispatch.request_id,
                    turn_id: dispatch.turn_id,
                });
            }),
        );
        let scheduler_thread = spawn_scheduler_thread(scheduler_policy, sched_rx, sink, timer_tx);
        let timer_thread = spawn_timer_thread(timer_mode, clock, timer_rx, coord_tx);
        let coordinator_inner = Arc::downgrade(&inner);
        let coordinator = thread::Builder::new()
            .name("agos-coordinator".to_owned())
            .spawn(move || coordinator_loop(coordinator_inner, coord_rx))
            .expect("spawning kernel coordinator thread");
        Self {
            inner,
            threads: Mutex::new(Some(RuntimeThreads {
                scheduler: scheduler_thread,
                timer: timer_thread,
                coordinator,
            })),
        }
    }

    /// Borrow the underlying storage for read/query composition.
    pub fn storage(&self) -> &Storage {
        &self.inner.storage
    }

    /// Borrow the fake tool controller for deterministic gate/job control.
    #[cfg(feature = "test-support")]
    pub fn fake_tools(&self) -> Arc<agos_tools::FakeToolController> {
        Arc::clone(&self.inner.fake_tools)
    }

    /// Attach a domain ThreadSubscriber directly to the Thread's volatile stream.
    ///
    /// The kernel performs no field mapping: callers receive raw domain event
    /// batches in publication order without event-level sequence.
    pub fn subscribe_thread(
        &self,
        thread_id: &ThreadId,
        options: SubscribeOptions,
        subscriber: Arc<dyn ThreadSubscriber>,
    ) -> Result<Option<SubscriptionHandle>, KernelError> {
        let Some(thread) = self.inner.thread_handle(thread_id) else {
            return Ok(None);
        };
        Ok(Some(thread.subscribe(options, subscriber)?))
    }

    /// Cancel a protocol/client subscription previously attached to a Thread.
    pub fn unsubscribe_thread(
        &self,
        thread_id: &ThreadId,
        subscription_id: &agos_domain::SubscriptionId,
    ) -> bool {
        self.inner
            .thread_handle(thread_id)
            .is_some_and(|thread| thread.unsubscribe(subscription_id))
    }

    /// Hidden test/temporary injection point for extra domain ToolHooks.
    #[doc(hidden)]
    pub fn add_tool_hook(&self, hook: Arc<dyn agos_thread::ToolHook>) {
        self.inner
            .hooks
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .push_tool(hook);
    }

    /// Best-effort persistence diagnostics collected asynchronously by kernel glue.
    pub fn persistence_diagnostics(&self) -> Vec<String> {
        self.inner
            .persistence_diagnostics
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Hidden test/test-diagnostic helper: currently tracked timer tokens.
    #[doc(hidden)]
    pub fn active_timer_token_count(&self) -> usize {
        self.inner
            .timer_tokens
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Hidden test helper returning a live Thread handle.
    #[doc(hidden)]
    pub fn thread_handle(&self, thread_id: &ThreadId) -> Option<Arc<Thread>> {
        self.inner.thread_handle(thread_id)
    }

    /// Clear derived projections and replay the event log to rebuild them.
    pub fn rebuild_projections(&self) -> Result<RebuildReport, KernelError> {
        Ok(self.inner.storage.rebuild_projections()?)
    }

    /// Read committed events matching `query` in ascending global `seq` order.
    pub fn read_events(&self, query: &EventQuery) -> Result<Vec<StoredEvent>, KernelError> {
        Ok(self.inner.storage.read_events(query)?)
    }

    /// Create a Bot with default priority 128.
    pub fn create_bot(&self, name: Option<String>) -> Result<Bot, KernelError> {
        self.create_bot_with_priority(name, None)
    }

    /// Create a Bot with an optional explicit 0..=255 priority.
    pub fn create_bot_with_priority(
        &self,
        name: Option<String>,
        priority: Option<u8>,
    ) -> Result<Bot, KernelError> {
        let now = self.inner.clock.now();
        let bot = match priority {
            Some(priority) => Bot::with_priority(self.inner.ids.next_bot_id(), name, priority, now),
            None => Bot::new(self.inner.ids.next_bot_id(), name, now),
        };
        let payload = serde_json::to_value(BotCreatedPayload {
            name: bot.name().map(str::to_owned),
            priority: bot.priority(),
        })
        .map_err(|error| KernelError::InvalidInput(error.to_string()))?;
        let event = NewEvent::new(
            EventKind::BotCreated,
            bot.id().clone(),
            None,
            payload,
            bot.created_at(),
        );
        self.inner.persist_global_event_async(event);
        self.inner
            .scheduler
            .register_bot(RegisterBotCommand {
                bot_id: bot.id().clone(),
                priority: bot.priority(),
            })
            .map_err(map_scheduler_error)?;
        self.inner
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .bots
            .insert(bot.id().clone(), bot.clone());
        Ok(bot)
    }

    /// Look up a Bot by identifier.
    pub fn get_bot(&self, bot_id: &BotId) -> Result<Option<Bot>, KernelError> {
        if let Some(bot) = self
            .inner
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .bots
            .get(bot_id)
            .cloned()
        {
            return Ok(Some(bot));
        }
        Ok(self.inner.storage.get_bot(bot_id)?)
    }

    /// Delete a Bot and cascade-delete all non-deleted Threads deterministically.
    pub fn delete_bot(&self, bot_id: &BotId) -> Result<LifecycleOutcome, KernelError> {
        let bot = {
            let registry = self
                .inner
                .registry
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            registry.bots.get(bot_id).cloned()
        };
        let Some(bot) = bot else {
            return Ok(LifecycleOutcome::default());
        };
        if bot.status() == BotStatus::Deleted {
            return Ok(LifecycleOutcome::default());
        }
        let now = self.inner.clock.now();
        let deleted_bot = bot.clone().with_status(BotStatus::Deleted);
        self.inner
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .bots
            .insert(bot_id.clone(), deleted_bot);
        let payload = serde_json::to_value(BotDeletedPayload { reason: None })
            .map_err(|error| KernelError::InvalidInput(error.to_string()))?;
        let bot_event = NewEvent::new(EventKind::BotDeleted, bot_id.clone(), None, payload, now);
        self.inner.persist_global_event_async(bot_event);
        let root_ids = self.bot_forest_preorder(bot_id);
        let cause = TombstoneCausePayload {
            kind: TombstoneCauseKindPayload::BotDelete,
            root_thread_id: None,
            bot_id: Some(bot_id.to_string()),
        };
        let mut affected = Vec::new();
        for root_id in root_ids {
            if let Some(thread) = self.inner.thread_handle(&root_id) {
                if thread.status() == ThreadStatus::Deleted {
                    continue;
                }
                let outcome =
                    self.close_subtree(&root_id, CloseOperation::Delete, cause.clone(), None);
                affected.extend(outcome.affected_thread_ids);
            }
        }
        let _ = self.inner.scheduler.delete_bot(DeleteBotCommand {
            bot_id: bot_id.clone(),
        });
        Ok(LifecycleOutcome {
            affected_thread_ids: affected,
        })
    }

    /// Create a root Thread within a Bot, inheriting the Bot priority.
    pub fn create_thread(
        &self,
        bot_id: &BotId,
        title: Option<String>,
    ) -> Result<DomainThread, KernelError> {
        let thread = self.inner.create_thread_inner(bot_id, title, None, None)?;
        Ok(thread.entity()?)
    }

    /// Internal/test API: create a Subthread owned by `parent_thread_id`.
    pub fn create_subthread(
        &self,
        parent_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<DomainThread, KernelError> {
        let thread = self
            .inner
            .create_child_thread_inner(parent_thread_id, title, priority)?;
        Ok(thread.entity()?)
    }

    /// Internal/test API: fork a Thread's determined history into an active Subthread.
    pub fn fork_thread(
        &self,
        source_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<ForkThreadOutcome, KernelError> {
        Ok(self
            .inner
            .fork_thread_inner(source_thread_id, title, priority)?
            .1)
    }

    /// Look up a Thread by identifier.
    pub fn get_thread(&self, thread_id: &ThreadId) -> Result<Option<DomainThread>, KernelError> {
        if let Some(thread) = self.inner.thread_handle(thread_id) {
            return Ok(Some(thread.entity()?));
        }
        Ok(self.inner.storage.get_thread(thread_id)?)
    }

    /// Load a Thread together with its committed canonical history.
    pub fn thread_snapshot(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Option<ThreadSnapshot>, KernelError> {
        let Some(thread) = self.inner.thread_handle(thread_id) else {
            return Ok(None);
        };
        let view = thread.view()?;
        Ok(Some(ThreadSnapshot {
            thread: view.thread,
            messages: view.messages,
        }))
    }

    /// Load the canonical history for a Thread.
    pub fn thread_history(&self, thread_id: &ThreadId) -> Result<Vec<Message>, KernelError> {
        let Some(thread) = self.inner.thread_handle(thread_id) else {
            return Ok(Vec::new());
        };
        Ok(thread.history()?)
    }

    /// Read pending inbox entries for a Thread (including tombstone read-only).
    pub fn thread_inbox(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Vec<agos_storage::InboxEntry>, KernelError> {
        let Some(thread) = self.inner.thread_handle(thread_id) else {
            return Err(KernelError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            });
        };
        let bot_id = thread.bot_id().clone();
        let items = thread.inbox()?;
        Ok(items
            .into_iter()
            .enumerate()
            .map(|(index, item)| agos_storage::InboxEntry {
                enqueue_seq: (index as u64) + 1,
                bot_id: bot_id.clone(),
                item,
            })
            .collect())
    }

    fn send_impl(
        &self,
        request: SendMessageRequest,
        defer_schedule: bool,
    ) -> Result<(SendMessageOutcome, bool), KernelError> {
        let thread = self
            .inner
            .thread_handle(&request.thread_id)
            .ok_or_else(|| KernelError::NotFound {
                entity: "thread",
                id: request.thread_id.to_string(),
            })?;
        let bot_id = thread.entity()?.bot_id().clone();
        let bot = self
            .inner
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .bots
            .get(&bot_id)
            .cloned()
            .or(self.inner.storage.get_bot(&bot_id)?);
        if let Some(bot) = bot
            && bot.status() != BotStatus::Active
        {
            return Err(KernelError::Conflict(format!(
                "bot {} is deleted",
                bot.id()
            )));
        }
        let input = SendInput {
            source: request.source,
            content: request.content,
            wake: request.wake,
            delivery: request.delivery,
            dedup_key: request.dedup_key,
        };
        let outcome = thread.send_message(input, defer_schedule)?;
        Ok((
            SendMessageOutcome {
                message: outcome.message,
                deduplicated: outcome.deduplicated,
            },
            outcome.should_schedule,
        ))
    }

    /// Enqueue a Message into the durable inbox and wake when applicable.
    pub fn send_message(
        &self,
        request: SendMessageRequest,
    ) -> Result<SendMessageOutcome, KernelError> {
        Ok(self.send_impl(request, false)?.0)
    }

    /// Enqueue the message but defer scheduling until
    /// [`Kernel::schedule_pending_after_send`] is called.
    pub fn send_message_deferred(
        &self,
        request: SendMessageRequest,
    ) -> Result<DeferredSendOutcome, KernelError> {
        let (outcome, should_schedule) = self.send_impl(request, true)?;
        Ok(DeferredSendOutcome {
            outcome,
            should_schedule,
        })
    }

    /// Schedule pending waking work after a deferred send response is queued.
    pub fn schedule_pending_after_send(&self, thread_id: &ThreadId) -> Result<(), KernelError> {
        let Some(thread) = self.inner.thread_handle(thread_id) else {
            return Ok(());
        };
        thread.schedule_pending_after_send()?;
        Ok(())
    }

    /// Enqueue a synthetic inbox item owned by kernel machinery.
    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_synthetic(
        &self,
        thread_id: &ThreadId,
        source: MessageSource,
        content: Vec<ContentBlock>,
        delivery: DeliveryMode,
        wake: bool,
        metadata: Option<Value>,
        dedup_key: Option<String>,
    ) -> Result<SendMessageOutcome, KernelError> {
        let thread = self
            .inner
            .thread_handle(thread_id)
            .ok_or_else(|| KernelError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            })?;
        let message_id = self.inner.ids.next_message_id();
        let item = InboxItem::new(
            message_id.clone(),
            InboxItemType::Synthetic,
            delivery,
            wake,
            source,
            content,
            dedup_key.unwrap_or_else(|| message_id.to_string()),
            metadata.map(|value| value.to_string()),
            self.inner.clock.now(),
        );
        let outcome = thread.enqueue_inbox(item, false)?;
        Ok(SendMessageOutcome {
            message: outcome.message,
            deduplicated: outcome.deduplicated,
        })
    }

    /// Cancel a pending inbox item (`reason="user"`).
    pub fn cancel_inbox(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
    ) -> Result<(), KernelError> {
        let thread = self
            .inner
            .thread_handle(thread_id)
            .ok_or_else(|| KernelError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            })?;
        thread.cancel_inbox(inbox_id)?;
        Ok(())
    }

    /// Change a pending inbox item to `delivery=steer` and trigger wake.
    pub fn steer_inbox(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
    ) -> Result<(), KernelError> {
        let thread = self
            .inner
            .thread_handle(thread_id)
            .ok_or_else(|| KernelError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            })?;
        thread.steer_inbox(inbox_id)?;
        Ok(())
    }

    /// Change a pending inbox item to `delivery=queue` without triggering wake.
    pub fn queue_inbox(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
    ) -> Result<(), KernelError> {
        let thread = self
            .inner
            .thread_handle(thread_id)
            .ok_or_else(|| KernelError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            })?;
        thread.queue_inbox(inbox_id)?;
        Ok(())
    }

    /// Interrupt a Thread subtree and optionally resume on pending steer input.
    pub fn interrupt_thread(
        &self,
        thread_id: &ThreadId,
        resume: bool,
    ) -> Result<bool, KernelError> {
        let Some(root_thread) = self.inner.thread_handle(thread_id) else {
            return Ok(false);
        };
        if root_thread.status() != ThreadStatus::Active {
            return Ok(false);
        }
        let subtree = self.subtree_preorder(thread_id);
        let mut interrupted = false;
        let mut interrupted_ids = HashSet::new();
        for id in &subtree {
            if let Some(thread) = self.inner.thread_handle(id) {
                if thread.status() != ThreadStatus::Active {
                    continue;
                }
                if thread.interrupt()? {
                    interrupted = true;
                    interrupted_ids.insert(id.clone());
                }
            }
        }
        if !interrupted_ids.is_empty()
            && let Some(host) = self.inner.hook_host.get()
        {
            self.inner
                .tools
                .converge_cross_boundary_child_jobs(host.as_ref(), &interrupted_ids);
        }
        if resume {
            let _ = root_thread.resume_steer();
        }
        Ok(interrupted)
    }

    /// Convert currently blocking foreground backgroundable tools to background Jobs.
    pub fn background_thread(&self, thread_id: &ThreadId) -> Result<Vec<ToolCallId>, KernelError> {
        let Some(thread) = self.inner.thread_handle(thread_id) else {
            return Ok(Vec::new());
        };
        Ok(thread.background()?.backgrounded_tool_call_ids)
    }

    /// Terminate a Thread and its active descendants.
    pub fn terminate_thread(&self, thread_id: &ThreadId) -> Result<LifecycleOutcome, KernelError> {
        let Some(root) = self.inner.thread_handle(thread_id) else {
            return Ok(LifecycleOutcome::default());
        };
        if root.status() != ThreadStatus::Active {
            return Ok(LifecycleOutcome::default());
        }
        let cause = TombstoneCausePayload {
            kind: TombstoneCauseKindPayload::ThreadTerminate,
            root_thread_id: Some(thread_id.to_string()),
            bot_id: None,
        };
        Ok(self.close_subtree(thread_id, CloseOperation::Terminate, cause, None))
    }

    /// Delete a Thread and its non-deleted descendants.
    pub fn delete_thread(&self, thread_id: &ThreadId) -> Result<LifecycleOutcome, KernelError> {
        let Some(root) = self.inner.thread_handle(thread_id) else {
            return Ok(LifecycleOutcome::default());
        };
        if root.status() == ThreadStatus::Deleted {
            return Ok(LifecycleOutcome::default());
        }
        let cause = TombstoneCausePayload {
            kind: TombstoneCauseKindPayload::ThreadDelete,
            root_thread_id: Some(thread_id.to_string()),
            bot_id: None,
        };
        Ok(self.close_subtree(thread_id, CloseOperation::Delete, cause, None))
    }

    /// Return a deterministic in-memory scheduler metrics snapshot.
    pub fn scheduler_metrics(&self) -> Result<SchedulerMetrics, KernelError> {
        let (running, backgrounded) = self.inner.tools.job_counts();
        self.inner
            .scheduler
            .report_job_counts(agos_scheduler::ReportJobCountsCommand {
                running,
                backgrounded,
            });
        Ok(self
            .inner
            .scheduler
            .metrics_snapshot(MetricsSnapshotCommand {
                now_ms: self.inner.now_ms(),
            }))
    }

    /// Read the scheduler's point-in-time Thread snapshot for diagnostics/tests.
    pub fn scheduler_thread_snapshot(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Option<agos_scheduler::ThreadSnapshot>, KernelError> {
        Ok(self.inner.scheduler.thread_snapshot(thread_id))
    }

    /// Read the sorted active wait call ids on a `(parent, child)` wait edge.
    pub fn scheduler_wait_call_ids(
        &self,
        parent_id: &ThreadId,
        child_id: &ThreadId,
    ) -> Result<Option<Vec<String>>, KernelError> {
        Ok(self.inner.scheduler.wait_call_ids(parent_id, child_id))
    }

    /// Advance the manual timer thread to `now_ms` (no-op for real-clock mode).
    pub fn advance_time_to(&self, now_ms: u64) -> Result<(), KernelError> {
        self.inner
            .timer
            .advance(now_ms)
            .map_err(KernelError::Unavailable)
    }

    fn subtree_preorder(&self, root_id: &ThreadId) -> Vec<ThreadId> {
        let registry = self
            .inner
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut children: HashMap<ThreadId, Vec<ThreadId>> = HashMap::new();
        for (id, thread) in &registry.threads {
            if let Ok(entity) = thread.entity()
                && let Some(parent) = entity.parent_thread_id()
            {
                children.entry(parent.clone()).or_default().push(id.clone());
            }
        }
        for list in children.values_mut() {
            list.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        }
        let mut out = Vec::new();
        fn visit(
            id: &ThreadId,
            children: &HashMap<ThreadId, Vec<ThreadId>>,
            out: &mut Vec<ThreadId>,
        ) {
            out.push(id.clone());
            if let Some(kids) = children.get(id) {
                for kid in kids {
                    visit(kid, children, out);
                }
            }
        }
        visit(root_id, &children, &mut out);
        out
    }

    fn bot_forest_preorder(&self, bot_id: &BotId) -> Vec<ThreadId> {
        let registry = self
            .inner
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut roots = Vec::new();
        let mut children: HashMap<ThreadId, Vec<ThreadId>> = HashMap::new();
        for (id, thread) in &registry.threads {
            if let Ok(entity) = thread.entity() {
                if entity.bot_id() != bot_id {
                    continue;
                }
                if let Some(parent) = entity.parent_thread_id() {
                    children.entry(parent.clone()).or_default().push(id.clone());
                } else {
                    roots.push(id.clone());
                }
            }
        }
        roots.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        for list in children.values_mut() {
            list.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        }
        let mut out = Vec::new();
        fn visit(
            id: &ThreadId,
            children: &HashMap<ThreadId, Vec<ThreadId>>,
            out: &mut Vec<ThreadId>,
        ) {
            out.push(id.clone());
            if let Some(kids) = children.get(id) {
                for kid in kids {
                    visit(kid, children, out);
                }
            }
        }
        for root in roots {
            visit(&root, &children, &mut out);
        }
        out
    }

    fn close_subtree(
        &self,
        root_id: &ThreadId,
        operation: CloseOperation,
        cause: TombstoneCausePayload,
        reason: Option<String>,
    ) -> LifecycleOutcome {
        let Some(root_thread) = self.inner.thread_handle(root_id) else {
            return LifecycleOutcome::default();
        };
        let root_status = root_thread.status();
        match operation {
            CloseOperation::Terminate if root_status != ThreadStatus::Active => {
                return LifecycleOutcome::default();
            }
            CloseOperation::Delete if root_status == ThreadStatus::Deleted => {
                return LifecycleOutcome::default();
            }
            _ => {}
        }
        let subtree = self.subtree_preorder(root_id);
        let mut affected = Vec::new();
        for id in subtree {
            let Some(thread) = self.inner.thread_handle(&id) else {
                continue;
            };
            let status = thread.status();
            let attempt = match operation {
                CloseOperation::Terminate => status == ThreadStatus::Active,
                CloseOperation::Delete => status != ThreadStatus::Deleted,
            };
            if !attempt {
                continue;
            }
            if let Ok(outcome) = thread.close(operation, cause.clone(), reason.clone())
                && outcome.affected
            {
                affected.push(id);
            }
        }
        if !affected.is_empty()
            && let Some(host) = self.inner.hook_host.get()
        {
            let affected_set: HashSet<ThreadId> = affected.iter().cloned().collect();
            self.inner
                .tools
                .converge_cross_boundary_child_jobs(host.as_ref(), &affected_set);
        }
        LifecycleOutcome {
            affected_thread_ids: affected,
        }
    }

    /// Run startup projection rebuild, recovery, scheduler rebuild, tombstone
    /// convergence, and scheduling activation.
    pub fn recover_startup(
        &self,
        max_restart_resume_attempts: u32,
    ) -> Result<RestartRecoveryReport, KernelError> {
        if self.inner.recovery_done.load(Ordering::SeqCst) {
            return Ok(RestartRecoveryReport::default());
        }
        self.inner.storage.rebuild_projections()?;
        self.inner
            .scheduler
            .pause_dispatch()
            .map_err(KernelError::Unavailable)?;
        let now = self.inner.clock.now();
        let bots = self.inner.storage.list_bots()?;
        {
            let mut registry = self
                .inner
                .registry
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for bot in &bots {
                registry.bots.insert(bot.id().clone(), bot.clone());
            }
        }
        for bot in &bots {
            match self.inner.scheduler.register_bot(RegisterBotCommand {
                bot_id: bot.id().clone(),
                priority: bot.priority(),
            }) {
                Ok(()) | Err(SchedulerError::BotAlreadyExists(_)) => {}
                Err(error) => return Err(map_scheduler_error(error)),
            }
        }
        let threads = self.inner.storage.list_all_threads()?;
        let ordered = order_threads_parent_first(&threads);
        let mut registered: HashSet<ThreadId> = HashSet::new();
        let mut restored: Vec<(Arc<Thread>, DomainThread)> = Vec::new();
        for entity in ordered {
            let snapshot = self.inner.storage.thread_recovery_snapshot(entity.id())?;
            self.inner
                .tools
                .restore_jobs(snapshot.jobs.iter().map(job_ledger_from_storage).collect());
            let input = restore_input_from_snapshot(&snapshot);
            let thread = if let Some(existing) = self.inner.thread_handle(entity.id()) {
                // Retry after a partial startup failure reuses already restored
                // registry threads and their existing subscriptions.
                existing
            } else {
                let thread = Thread::restore(input, self.inner.thread_deps())?;
                self.inner.subscribe_thread(&thread)?;
                self.inner
                    .registry
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .threads
                    .insert(entity.id().clone(), Arc::clone(&thread));
                thread
            };
            if entity.status() == ThreadStatus::Active {
                let register: Result<(), SchedulerError> =
                    if let Some(parent_id) = entity.parent_thread_id() {
                        if registered.contains(parent_id) {
                            self.inner
                                .scheduler
                                .register_subthread(RegisterSubthreadCommand {
                                    thread_id: entity.id().clone(),
                                    parent_thread_id: parent_id.clone(),
                                    priority: Some(entity.priority()),
                                })
                                .map(|_| ())
                        } else {
                            Ok(())
                        }
                    } else {
                        self.inner
                            .scheduler
                            .register_root_thread(RegisterRootThreadCommand {
                                thread_id: entity.id().clone(),
                                bot_id: entity.bot_id().clone(),
                            })
                            .map(|_| ())
                    };
                match register {
                    Ok(()) | Err(SchedulerError::ThreadAlreadyExists(_)) => {
                        registered.insert(entity.id().clone());
                    }
                    Err(error) => return Err(map_scheduler_error(error)),
                }
            }
            restored.push((thread, entity));
        }
        // Converge active orphans under persisted tombstones before recovery so
        // doomed descendants never receive recovery/resume events first.
        let convergence_plan = self.tombstone_convergence_plan();
        let converge_ids: HashSet<ThreadId> = convergence_plan
            .iter()
            .map(|(id, _, _)| id.clone())
            .collect();
        self.converge_plan(convergence_plan);
        let mut report = RestartRecoveryReport::default();
        let mut runnable_ids = Vec::new();
        for (thread, entity) in &restored {
            if entity.status() != ThreadStatus::Active || converge_ids.contains(entity.id()) {
                continue;
            }
            let outcome = thread.recover(RecoveryInput {
                now,
                max_restart_resume_attempts,
            })?;
            let thread_events: Vec<RecoveryEvent> = outcome
                .events
                .iter()
                .map(recovery_event_from_envelope)
                .collect();
            report.events.extend(thread_events.clone());
            if let Some(resume) = outcome.resumed {
                let events = thread_events
                    .iter()
                    .filter(|event| {
                        matches!(
                            event.kind,
                            EventKind::TurnResumed | EventKind::InboxEnqueued
                        )
                    })
                    .cloned()
                    .collect();
                report.resumed.push(ResumeReport {
                    thread_id: entity.id().clone(),
                    trigger_message_id: resume.trigger_message_id,
                    attempt: resume.attempt,
                    notice_message_id: resume.notice_message_id,
                    events,
                });
            }
            if let Some(exhausted) = outcome.exhausted
                && let Some(event) = thread_events.iter().find(|event| {
                    event.kind == EventKind::ModelFailed
                        && event.payload.get("turn_id").and_then(Value::as_str)
                            == Some(exhausted.turn_id.as_str())
                })
            {
                report.exhausted.push(ResumeExhaustedReport {
                    thread_id: entity.id().clone(),
                    trigger_message_id: exhausted.trigger_message_id,
                    turn_id: exhausted.turn_id,
                    reply_message_id: exhausted.reply_message_id,
                    event: event.clone(),
                });
            }
            if outcome.runnable {
                runnable_ids.push(entity.id().clone());
            }
        }
        report.runnable_thread_ids = runnable_ids.clone();
        // Schedule recovered runnable roots after convergence, while dispatch is paused.
        for id in runnable_ids {
            if let Some(thread) = self.inner.thread_handle(&id)
                && thread.status() == ThreadStatus::Active
            {
                let _ = thread.schedule_pending_after_send();
            }
        }
        self.inner
            .scheduler
            .resume_dispatch(self.inner.now_ms())
            .map_err(KernelError::Unavailable)?;
        self.inner.recovery_done.store(true, Ordering::SeqCst);
        Ok(report)
    }

    /// Alias for [`Kernel::recover_startup`].
    pub fn recover_after_restart(
        &self,
        max_restart_resume_attempts: u32,
    ) -> Result<RestartRecoveryReport, KernelError> {
        self.recover_startup(max_restart_resume_attempts)
    }

    fn tombstone_convergence_plan(&self) -> Vec<(ThreadId, CloseOperation, TombstoneCausePayload)> {
        let registry_snapshot: Vec<(ThreadId, DomainThread)> = {
            let registry = self
                .inner
                .registry
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            registry
                .threads
                .iter()
                .filter_map(|(id, thread)| thread.entity().ok().map(|entity| (id.clone(), entity)))
                .collect()
        };
        let bots: BTreeMap<BotId, Bot> = {
            let registry = self
                .inner
                .registry
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            registry.bots.clone()
        };
        let by_id: HashMap<ThreadId, DomainThread> = registry_snapshot.iter().cloned().collect();
        let mut required: Vec<(ThreadId, CloseOperation, TombstoneCausePayload)> = Vec::new();
        for (_, entity) in &registry_snapshot {
            if entity.status() != ThreadStatus::Active {
                continue;
            }
            let mut cursor = entity.parent_thread_id().cloned();
            let mut required_op: Option<(CloseOperation, TombstoneCausePayload)> = None;
            let bot = bots.get(entity.bot_id());
            if bot.is_some_and(|bot| bot.status() == BotStatus::Deleted) {
                required_op = Some((
                    CloseOperation::Delete,
                    TombstoneCausePayload {
                        kind: TombstoneCauseKindPayload::BotDelete,
                        root_thread_id: None,
                        bot_id: Some(entity.bot_id().to_string()),
                    },
                ));
            }
            while required_op.is_none() {
                let Some(parent_id) = cursor else {
                    break;
                };
                let Some(parent) = by_id.get(&parent_id) else {
                    break;
                };
                match parent.status() {
                    ThreadStatus::Deleted => {
                        required_op = Some((
                            CloseOperation::Delete,
                            TombstoneCausePayload {
                                kind: TombstoneCauseKindPayload::ThreadDelete,
                                root_thread_id: Some(parent_id.to_string()),
                                bot_id: None,
                            },
                        ));
                        break;
                    }
                    ThreadStatus::Terminated => {
                        required_op = Some((
                            CloseOperation::Terminate,
                            TombstoneCausePayload {
                                kind: TombstoneCauseKindPayload::ThreadTerminate,
                                root_thread_id: Some(parent_id.to_string()),
                                bot_id: None,
                            },
                        ));
                        break;
                    }
                    ThreadStatus::Active => cursor = parent.parent_thread_id().cloned(),
                }
            }
            if let Some((operation, cause)) = required_op {
                required.push((entity.id().clone(), operation, cause));
            }
        }
        // Deterministic forest preorder: roots sorted by thread_id, then children
        // sorted by thread_id, parents before children.
        let mut children: HashMap<ThreadId, Vec<ThreadId>> = HashMap::new();
        let mut roots = Vec::new();
        for (id, entity) in &registry_snapshot {
            if let Some(parent) = entity.parent_thread_id()
                && by_id.contains_key(parent)
            {
                children.entry(parent.clone()).or_default().push(id.clone());
            } else {
                roots.push(id.clone());
            }
        }
        roots.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        for list in children.values_mut() {
            list.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        }
        let mut order = Vec::new();
        fn visit(
            id: &ThreadId,
            children: &HashMap<ThreadId, Vec<ThreadId>>,
            order: &mut Vec<ThreadId>,
        ) {
            order.push(id.clone());
            if let Some(kids) = children.get(id) {
                for kid in kids {
                    visit(kid, children, order);
                }
            }
        }
        for root in roots {
            visit(&root, &children, &mut order);
        }
        let position: HashMap<ThreadId, usize> = order
            .into_iter()
            .enumerate()
            .map(|(index, id)| (id, index))
            .collect();
        required.sort_by_key(|(id, _, _)| position.get(id).copied().unwrap_or(usize::MAX));
        required
    }

    fn converge_plan(&self, plan: Vec<(ThreadId, CloseOperation, TombstoneCausePayload)>) {
        for (id, operation, cause) in plan {
            let _ = self.close_subtree(&id, operation, cause, None);
        }
    }
}

fn restore_input_from_snapshot(
    snapshot: &agos_storage::ThreadRecoverySnapshot,
) -> ThreadRestoreInput {
    let messages = snapshot.messages.clone();
    let pending_inbox = snapshot.pending_inbox.clone();
    let tool_calls = snapshot
        .tool_calls
        .iter()
        .map(thread_tool_record_from_storage)
        .collect::<Vec<_>>();
    let turns = snapshot
        .turns
        .iter()
        .map(|turn| RestoredTurn {
            turn_id: turn.turn_id.clone(),
            trigger_message_id: turn.trigger_message_id.clone(),
            reply_message_id: turn.reply_message_id.clone(),
            message_ids: turn.message_ids.clone(),
            requested: turn.requested,
            responded: turn.responded,
            failed: turn.failed,
            failed_error: turn.failed_error.clone(),
            checkpointed: turn.checkpointed,
        })
        .collect();
    let checkpoints = snapshot
        .checkpoints
        .iter()
        .map(|checkpoint| RestoredCheckpoint {
            turn_id: checkpoint.turn_id.clone(),
            reply_message_id: checkpoint.reply_message_id.clone(),
            consumed_message_ids: checkpoint.consumed_message_ids.clone(),
        })
        .collect();
    let terminal_error = snapshot
        .terminal_error
        .as_ref()
        .map(|error| RestoredTerminalError {
            error: error.error.clone(),
            target_message_id: error.target_message_id.clone(),
        });
    ThreadRestoreInput {
        thread: snapshot.thread.clone(),
        messages,
        events: snapshot.events.clone(),
        pending_inbox,
        tool_calls,
        turns,
        checkpoints,
        resume_counts: snapshot.resume_counts.clone(),
        terminal_error,
        interrupted_suspended: snapshot.interrupted_suspended,
        steer_changed_inbox_ids: snapshot.steer_changed_inbox_ids.clone(),
    }
}

fn thread_tool_record_from_storage(record: &agos_storage::ToolCallRecord) -> ToolCallRecord {
    let input: Value = serde_json::from_str(&record.input_json).unwrap_or_else(|_| json!({}));
    let result = record.result().ok().flatten();
    let error = record.error().ok().flatten();
    ToolCallRecord {
        call_id: record.call_id.clone(),
        turn_id: record.turn_id.clone(),
        reply_message_id: record.reply_message_id.clone(),
        provider_call_id: record.provider_call_id.clone(),
        tool_name: record.tool_name.clone(),
        input,
        idempotency_key: record.idempotency_key.clone(),
        status: record.status,
        result,
        error,
        started_at: record.started_at,
        finished_at: record.finished_at,
    }
}

fn order_threads_parent_first(threads: &[DomainThread]) -> Vec<DomainThread> {
    let mut remaining: Vec<DomainThread> = threads.to_vec();
    let mut ordered = Vec::with_capacity(remaining.len());
    let mut seen: HashSet<ThreadId> = HashSet::new();
    loop {
        let before = remaining.len();
        let mut next_remaining = Vec::new();
        for thread in remaining {
            let ready = thread
                .parent_thread_id()
                .is_none_or(|parent| seen.contains(parent));
            if ready {
                seen.insert(thread.id().clone());
                ordered.push(thread);
            } else {
                next_remaining.push(thread);
            }
        }
        remaining = next_remaining;
        if remaining.is_empty() || remaining.len() == before {
            ordered.extend(remaining);
            break;
        }
    }
    ordered
}

fn recovery_event_from_envelope(event: &EventEnvelope) -> RecoveryEvent {
    RecoveryEvent {
        kind: event.kind,
        bot_id: event.bot_id.clone(),
        thread_id: event.thread_id.clone(),
        payload: serde_json::to_value(&event.payload).unwrap_or(Value::Null),
        created_at: event.created_at,
        copied_from: event.copied_from.clone(),
    }
}

fn coordinator_loop(inner: Weak<KernelInner>, rx: Receiver<CoordinatorEvent>) {
    while let Ok(event) = rx.recv() {
        let Some(inner) = inner.upgrade() else {
            break;
        };
        if matches!(event, CoordinatorEvent::Shutdown) {
            break;
        }
        if inner.shutdown.load(Ordering::SeqCst) {
            continue;
        }
        match event {
            CoordinatorEvent::Shutdown => break,
            CoordinatorEvent::RetryDue { now_ms } => {
                let _ = inner.scheduler.tick(TickCommand { now_ms });
            }
            CoordinatorEvent::TimerFired { key, token } => {
                if !inner.timer_token_matches(&key, token) {
                    continue;
                }
                // Non-blocking lane command enqueue: coordinator holds no kernel
                // or Thread state lock and never blocks on Thread work.
                if let Some(thread) = inner.thread_handle(key.thread_id()) {
                    thread.on_extension_timer_with_token(key, Some(token));
                } else {
                    inner.finish_timer_token(&key, token);
                }
            }
            CoordinatorEvent::DispatchModel {
                thread_id,
                request_id,
                turn_id,
            } => {
                // Non-blocking lane command enqueue; scheduler host already
                // released its command slot before reaching this coordinator.
                if let Some(thread) = inner.thread_handle(&thread_id) {
                    thread.on_model_dispatched(request_id, turn_id);
                }
            }
        }
    }
}
impl Drop for Kernel {
    fn drop(&mut self) {
        self.inner.shutdown.store(true, Ordering::SeqCst);
        let threads: Vec<Arc<Thread>> = self
            .inner
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .threads
            .values()
            .cloned()
            .collect();
        for thread in &threads {
            thread.cancel_active_model_tokens();
        }
        self.inner.tools.cancel_all_tokens();
        for thread in &threads {
            thread.shutdown();
        }
        let _ = self.inner.coordinator_tx.send(CoordinatorEvent::Shutdown);
        self.inner.scheduler.shutdown();
        self.inner.timer.shutdown();
        let runtime = self
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(runtime) = runtime {
            let _ = runtime.scheduler.join();
            let _ = runtime.timer.join();
            let _ = runtime.coordinator.join();
        }
        self.inner.executor.shutdown();
        let mut registry = self
            .inner
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        registry.threads.clear();
    }
}
