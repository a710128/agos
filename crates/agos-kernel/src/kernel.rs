//! M2 kernel runtime: scheduler integration, inbox/step/model loop, fake tools,
//! wait/background/interrupt/lifecycle, retry, recovery, and event dispatch.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md,
//! docs/architecture/persistence.md, docs/architecture/models.md,
//! docs/architecture/scheduler.md, docs/architecture/tools.md

use crate::clock::Clock;
use crate::error::KernelError;
use crate::event::{ThreadTurnEvent, TurnBlockType, TurnEvent, TurnEventListener, TurnFailure};
use crate::fake::{FakeToolController, GateWait, wait_gate};
use crate::port::{NoopPreRetrieval, PreRetrievalHook, PreRetrievalSnapshot};
use crate::scheduler_host::{CoordinatorEvent, SchedulerHandle, spawn_scheduler_thread};
use crate::timer::{TimerHandle, TimerKey, TimerMode, spawn_timer_thread};
use agos_domain::{
    Bot, BotId, BotStatus, ContentBlock, DeliveryMode, ErrorInfo, FinishReason, IdGenerator,
    InboxItem, InboxItemType, Message, MessageId, MessageSource, Provenance, Thread, ThreadId,
    ThreadStatus, Timestamp, ToolCallId, ToolCallStatus, TurnId,
};
use agos_model::{
    CancellationToken, ModelDriver, ModelError, ModelErrorKind, ModelEvent, ModelRequest,
    ToolCallDelta, ToolDefinition,
};
use agos_scheduler::{
    DispatchRequest, ModelCompletion, RequestId, RetryErrorInfo, RetryFailureOutcome,
    RetryFailureReport, Scheduler, SchedulerConfig, SchedulerError, SchedulerMetrics, ThreadPhase,
    TurnRequest,
};
use agos_storage::{
    BackgroundJobQuery, BackgroundJobRecord, BackgroundJobStartWithCompletionRequest,
    CompleteToolCall, ConsumeWaitResultRequest, EventEnvelope, EventKind, EventQuery, FailToolCall,
    ForkThreadOutcome, ForkThreadRequest, InboxCancelReason, InboxEntry, JobCompletionRequest,
    JobCompletionWithOriginRequest, JobStartRecord, MessageProjection, ModelFailedError,
    ModelFailedRecord, ModelRequestRecord, ModelResponseCommit, OriginToolCompletion,
    RebuildReport, ResolveWaitTimeoutRequest, RestartRecoveryReport, RestartRecoveryRequest,
    StepCheckpointInput, Storage, ToolCallStartSpec, ToolCompletionStatus, WaitTargetError,
    WaitTimeoutOutcome, WaitToolCompletion,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};

const FAKE_ECHO: &str = "fake_echo";
const LOOKUP: &str = "lookup";
const FAKE_GATE: &str = "fake_gate";
const FAKE_SHELL: &str = "fake_shell";
const FAKE_SUBAGENT: &str = "fake_subagent";
const WAIT_TOOL: &str = "wait";
const DEFAULT_FOREGROUND_SHELL_TIMEOUT_MS: u64 = 120_000;
const DEFAULT_ECHO_TRUNCATE: usize = 1024;

/// Configuration and injected ports used to construct a [`Kernel`].
pub struct KernelConfig {
    /// Storage engine holding the event log and derived projections.
    pub storage: Storage,
    /// Model driver boundary used for every model request.
    pub driver: Arc<dyn ModelDriver>,
    /// Injected clock used for all timestamps and timer deadlines.
    pub clock: Arc<dyn Clock>,
    /// Injected deterministic identifier generator.
    pub id_generator: Box<dyn IdGenerator + Send>,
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
        id_generator: Box<dyn IdGenerator + Send>,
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
    pub thread: Thread,
    /// Committed canonical history messages in append order.
    pub messages: Vec<Message>,
}

/// Lifecycle result returned by terminate/delete/bot.delete.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LifecycleOutcome {
    /// Newly tombstoned Thread identifiers in event order.
    pub affected_thread_ids: Vec<ThreadId>,
}

/// Result of one synchronous wake execution attempt (compatibility helper).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeOutcome {
    /// No pending waking message existed; no model request was made.
    Idle,
    /// A turn completed and its authoritative Step was committed.
    Completed {
        /// Turn identifier.
        turn_id: TurnId,
        /// Message that triggered this wake turn.
        trigger_message_id: MessageId,
        /// Reply Message identifier.
        reply_message_id: MessageId,
        /// Persisted authoritative reply Message.
        message: Message,
        /// Normalized closed finish reason.
        finish_reason: FinishReason,
        /// Optional opaque usage data.
        usage: Option<Value>,
    },
    /// A model call failed without producing a valid completion response.
    Failed {
        /// Turn identifier.
        turn_id: TurnId,
        /// Message that triggered this wake turn.
        trigger_message_id: MessageId,
        /// Normalized failure details.
        error: TurnFailure,
    },
}

enum EmitterMessage {
    Event(Box<ThreadTurnEvent>),
    Shutdown,
}

struct RuntimeThreads {
    scheduler: JoinHandle<()>,
    coordinator: JoinHandle<()>,
    timer: JoinHandle<()>,
    emitter: JoinHandle<()>,
}

#[derive(Clone)]
struct TurnMeta {
    thread_id: ThreadId,
    trigger_message_id: MessageId,
    reply_message_id: MessageId,
    consumed_message_ids: Vec<MessageId>,
    delivery: DeliveryModeKind,
    fixed_trigger: bool,
    prepared: bool,
    model_requested_seq: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DeliveryModeKind {
    Initial,
    Continuation,
}

struct StepState {
    turn_id: TurnId,
    reply_message_id: MessageId,
    consumed_message_ids: Vec<MessageId>,
    pending: BTreeSet<ToolCallId>,
}

struct ModelLease {
    thread_id: ThreadId,
    cancellation: CancellationToken,
}

struct WorkLease {
    thread_id: ThreadId,
    cancellation: CancellationToken,
}

#[derive(Clone)]
struct WaitEntry {
    call_id: ToolCallId,
    thread_id: ThreadId,
    job_id: ToolCallId,
    child_thread_id: Option<ThreadId>,
    started_ms: u64,
    timeout_key: Option<TimerKey>,
}

struct ShellTimeoutInfo {
    timeout_ms: u64,
}

#[derive(Default)]
struct RuntimeState {
    turn_metas: BTreeMap<TurnId, TurnMeta>,
    step_states: BTreeMap<ThreadId, StepState>,
    model_leases: BTreeMap<RequestId, ModelLease>,
    tool_leases: BTreeMap<ToolCallId, WorkLease>,
    wait_entries: BTreeMap<ToolCallId, WaitEntry>,
    subagent_jobs: BTreeMap<ThreadId, ToolCallId>,
    recovered_triggers: HashMap<ThreadId, MessageId>,
    converted_jobs: HashSet<ToolCallId>,
    shell_timeouts: BTreeMap<ToolCallId, ShellTimeoutInfo>,
}

struct Inner {
    storage: Storage,
    driver: Arc<dyn ModelDriver>,
    clock: Arc<dyn Clock>,
    ids: Mutex<Box<dyn IdGenerator + Send>>,
    pre_retrieval: Arc<dyn PreRetrievalHook>,
    listeners: Arc<Mutex<Vec<Arc<dyn TurnEventListener>>>>,
    emitter_tx: Sender<EmitterMessage>,
    state: Mutex<RuntimeState>,
    scheduler: SchedulerHandle,
    timer: TimerHandle,
    coordinator_tx: Sender<CoordinatorEvent>,
    fake_tools: Arc<FakeToolController>,
    scheduler_config: SchedulerConfig,
    shutdown: AtomicBool,
    worker_handles: Mutex<Vec<JoinHandle<()>>>,
}

/// Agos M2 kernel runtime composition root.
pub struct Kernel {
    inner: Arc<Inner>,
    threads: Mutex<Option<RuntimeThreads>>,
}

impl Inner {
    fn now(&self) -> Timestamp {
        self.clock.now()
    }

    fn now_ms(&self) -> u64 {
        self.clock.now().as_unix_millis()
    }

    fn next_bot_id(&self) -> BotId {
        lock(&self.ids).next_bot_id()
    }

    fn next_thread_id(&self) -> ThreadId {
        lock(&self.ids).next_thread_id()
    }

    fn next_message_id(&self) -> MessageId {
        lock(&self.ids).next_message_id()
    }

    fn next_turn_id(&self) -> TurnId {
        lock(&self.ids).next_turn_id()
    }

    fn next_tool_call_id(&self) -> ToolCallId {
        lock(&self.ids).next_tool_call_id()
    }

    fn scheduler_exec<R, F>(&self, command: F) -> Result<R, KernelError>
    where
        F: FnOnce(&mut Scheduler) -> R + Send + 'static,
        R: Send + 'static,
    {
        let now_ms = self.now_ms();
        self.scheduler
            .execute(now_ms, command)
            .map_err(KernelError::Unavailable)
    }

    fn scheduler_phase(&self, thread_id: &ThreadId) -> Result<Option<ThreadPhase>, KernelError> {
        let thread_id = thread_id.clone();
        self.scheduler_exec(move |scheduler| scheduler.phase(&thread_id))
    }

    fn scheduler_metrics_locked(
        &self,
        state: &mut RuntimeState,
    ) -> Result<SchedulerMetrics, KernelError> {
        let jobs = self.storage.background_jobs(&BackgroundJobQuery {
            status: Some(agos_domain::JobStatus::Running),
            background: Some(true),
            ..BackgroundJobQuery::default()
        })?;
        let running = jobs.len();
        let backgrounded = jobs
            .iter()
            .filter(|job| state.converted_jobs.contains(&job.job_id))
            .count();
        state
            .converted_jobs
            .retain(|id| jobs.iter().any(|job| job.job_id == *id));
        let now_ms = self.now_ms();
        self.scheduler_exec(move |scheduler| {
            scheduler.report_job_counts(running, backgrounded);
            scheduler.metrics_snapshot(now_ms)
        })
    }

    fn emit(&self, thread_id: ThreadId, event_seq: u64, event: TurnEvent) {
        let _ = self
            .emitter_tx
            .send(EmitterMessage::Event(Box::new(ThreadTurnEvent {
                thread_id,
                event_seq,
                event,
            })));
    }

    fn spawn_worker<F>(&self, name: String, job: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let mut handles = lock(&self.worker_handles);
        let mut remaining = Vec::with_capacity(handles.len() + 1);
        for handle in handles.drain(..) {
            if handle.is_finished() {
                let _ = handle.join();
            } else {
                remaining.push(handle);
            }
        }
        *handles = remaining;
        let handle = thread::Builder::new()
            .name(name)
            .spawn(job)
            .expect("spawning kernel worker thread");
        handles.push(handle);
    }

    fn spawn_model_dispatch(&self, inner: &Arc<Inner>, dispatch: DispatchRequest) {
        let token = CancellationToken::new();
        {
            let mut state = lock(&self.state);
            state.model_leases.insert(
                dispatch.request_id,
                ModelLease {
                    thread_id: dispatch.thread_id.clone(),
                    cancellation: token.clone(),
                },
            );
        }
        let inner_clone = Arc::clone(inner);
        let request_id = dispatch.request_id;
        let thread_id = dispatch.thread_id.clone();
        let turn_id = dispatch.turn_id.clone();
        self.spawn_worker(format!("agos-model-{thread_id}"), move || {
            let worker_inner = Arc::clone(&inner_clone);
            let worker_thread = thread_id.clone();
            let worker_turn = turn_id.clone();
            let panic_inner = Arc::clone(&inner_clone);
            let panic_thread = thread_id.clone();
            let panic_turn = turn_id.clone();
            let outcome = catch_unwind(AssertUnwindSafe(move || {
                run_model_job(worker_inner, request_id, worker_thread, worker_turn, token);
            }));
            if outcome.is_err() {
                handle_model_worker_panic(&panic_inner, request_id, panic_thread, panic_turn);
            }
        });
    }
}

impl Kernel {
    /// Construct and start the M2 kernel runtime.
    pub fn new(config: KernelConfig) -> Self {
        let scheduler = Scheduler::new(config.scheduler_config.clone())
            .expect("validated scheduler configuration");
        let (event_tx, event_rx) = mpsc::channel::<EmitterMessage>();
        let (sched_tx, sched_rx) = mpsc::channel();
        let (coord_tx, coord_rx) = mpsc::channel::<CoordinatorEvent>();
        let (timer_tx, timer_rx) = mpsc::channel();
        let listeners = Arc::new(Mutex::new(Vec::<Arc<dyn TurnEventListener>>::new()));
        let scheduler_handle = SchedulerHandle::new(sched_tx);
        let timer_handle = TimerHandle::new(timer_tx.clone());
        let fake_tools = Arc::new(FakeToolController::new());
        let inner = Arc::new(Inner {
            storage: config.storage,
            driver: config.driver,
            clock: config.clock,
            ids: Mutex::new(config.id_generator),
            pre_retrieval: config.pre_retrieval,
            listeners: Arc::clone(&listeners),
            emitter_tx: event_tx,
            state: Mutex::new(RuntimeState::default()),
            scheduler: scheduler_handle.clone(),
            timer: timer_handle.clone(),
            coordinator_tx: coord_tx.clone(),
            fake_tools,
            scheduler_config: config.scheduler_config,
            shutdown: AtomicBool::new(false),
            worker_handles: Mutex::new(Vec::new()),
        });
        let scheduler_thread =
            spawn_scheduler_thread(scheduler, sched_rx, coord_tx.clone(), timer_tx);
        let timer_thread = spawn_timer_thread(
            config.timer_mode,
            Arc::clone(&inner.clock),
            timer_rx,
            coord_tx,
        );
        let coord_inner = Arc::clone(&inner);
        let coordinator_thread = thread::Builder::new()
            .name("agos-coordinator".to_owned())
            .spawn(move || coordinator_loop(coord_inner, coord_rx))
            .expect("spawning coordinator thread");
        let emitter_thread = thread::Builder::new()
            .name("agos-event-emitter".to_owned())
            .spawn(move || emitter_loop(event_rx, listeners))
            .expect("spawning event emitter thread");
        Self {
            inner,
            threads: Mutex::new(Some(RuntimeThreads {
                scheduler: scheduler_thread,
                coordinator: coordinator_thread,
                timer: timer_thread,
                emitter: emitter_thread,
            })),
        }
    }

    /// Borrow the underlying storage for read/query composition.
    pub fn storage(&self) -> &Storage {
        &self.inner.storage
    }

    /// Borrow the fake tool controller for deterministic gate/job control.
    pub fn fake_tools(&self) -> Arc<FakeToolController> {
        Arc::clone(&self.inner.fake_tools)
    }

    /// Register a turn event listener invoked asynchronously in emission order.
    pub fn add_turn_listener(&self, listener: Arc<dyn TurnEventListener>) {
        lock(&self.inner.listeners).push(listener);
    }

    /// Clear derived projections and replay the event log to rebuild them.
    pub fn rebuild_projections(&self) -> Result<RebuildReport, KernelError> {
        let _state = lock(&self.inner.state);
        Ok(self.inner.storage.rebuild_projections()?)
    }

    /// Read committed events matching `query` in ascending global `seq` order.
    pub fn read_events(&self, query: &EventQuery) -> Result<Vec<EventEnvelope>, KernelError> {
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
        let bot = match priority {
            Some(priority) => {
                Bot::with_priority(self.inner.next_bot_id(), name, priority, self.inner.now())
            }
            None => Bot::new(self.inner.next_bot_id(), name, self.inner.now()),
        };
        let mut state = lock(&self.inner.state);
        self.inner.storage.create_bot(&bot)?;
        let bot_id = bot.id().clone();
        let priority = bot.priority();
        let _ = self
            .inner
            .scheduler_exec(move |scheduler| scheduler.register_bot(bot_id, priority));
        let _ = &mut *state;
        Ok(bot)
    }

    /// Look up a Bot by identifier.
    pub fn get_bot(&self, bot_id: &BotId) -> Result<Option<Bot>, KernelError> {
        Ok(self.inner.storage.get_bot(bot_id)?)
    }

    /// Delete a Bot and cascade-delete all its Threads in one transaction.
    pub fn delete_bot(&self, bot_id: &BotId) -> Result<LifecycleOutcome, KernelError> {
        let mut state = lock(&self.inner.state);
        let now = self.inner.now();
        let mut ids = lock(&self.inner.ids);
        let outcome = self
            .inner
            .storage
            .delete_bot(bot_id, None, now, &mut **ids)?;
        drop(ids);
        if outcome.affected_thread_ids.is_empty() && outcome.bot_deleted.is_none() {
            return Ok(LifecycleOutcome::default());
        }
        let bot_id_sched = bot_id.clone();
        let _ = self
            .inner
            .scheduler_exec(move |scheduler| scheduler.delete_bot(&bot_id_sched));
        let affected: BTreeSet<ThreadId> = outcome.affected_thread_ids.iter().cloned().collect();
        cleanup_runtime_for_threads(&self.inner, &mut state, &affected);
        reconcile_cross_boundary_events(&self.inner, &mut state, &affected, &outcome.events, now);
        Ok(LifecycleOutcome {
            affected_thread_ids: outcome.affected_thread_ids,
        })
    }

    /// Create a root Thread within a Bot, inheriting the Bot priority.
    pub fn create_thread(
        &self,
        bot_id: &BotId,
        title: Option<String>,
    ) -> Result<Thread, KernelError> {
        let bot = self
            .inner
            .storage
            .get_bot(bot_id)?
            .ok_or_else(|| KernelError::NotFound {
                entity: "bot",
                id: bot_id.to_string(),
            })?;
        if bot.status() != BotStatus::Active {
            return Err(KernelError::Conflict(format!(
                "bot {} is deleted",
                bot.id()
            )));
        }
        let thread = Thread::from_parts(
            self.inner.next_thread_id(),
            bot_id.clone(),
            title,
            None,
            bot.priority(),
            ThreadStatus::Active,
            self.inner.now(),
        );
        let mut state = lock(&self.inner.state);
        self.inner.storage.create_thread(&thread)?;
        let thread_id = thread.id().clone();
        let bot_id_sched = bot_id.clone();
        let _ = self.inner.scheduler_exec(move |scheduler| {
            scheduler.register_root_thread(thread_id, &bot_id_sched)
        });
        let _ = &mut *state;
        Ok(thread)
    }

    /// Internal/test API: create a Subthread owned by `parent_thread_id`.
    pub fn create_subthread(
        &self,
        parent_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<Thread, KernelError> {
        let mut state = lock(&self.inner.state);
        create_subthread_locked(&self.inner, &mut state, parent_thread_id, title, priority)
    }

    /// Internal/test API: fork a Thread's determined history into an active Subthread.
    pub fn fork_thread(
        &self,
        source_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<ForkThreadOutcome, KernelError> {
        let mut state = lock(&self.inner.state);
        let source = self
            .inner
            .storage
            .get_thread(source_thread_id)?
            .ok_or_else(|| KernelError::NotFound {
                entity: "thread",
                id: source_thread_id.to_string(),
            })?;
        if source.status() != ThreadStatus::Active {
            return Err(KernelError::Conflict(format!(
                "thread {} is {}",
                source.id(),
                source.status().as_str()
            )));
        }
        let bot = self
            .inner
            .storage
            .get_bot(source.bot_id())?
            .ok_or_else(|| KernelError::NotFound {
                entity: "bot",
                id: source.bot_id().to_string(),
            })?;
        if bot.status() != BotStatus::Active {
            return Err(KernelError::Conflict(format!(
                "bot {} is deleted",
                bot.id()
            )));
        }
        let resolved_priority = Thread::resolve_child_priority(source.priority(), priority)
            .map_err(KernelError::InvalidInput)?;
        let now = self.inner.now();
        let mut ids = lock(&self.inner.ids);
        let outcome = self.inner.storage.fork_thread(
            ForkThreadRequest {
                source_thread_id: source_thread_id.clone(),
                title,
                priority: Some(resolved_priority),
                created_at: now,
            },
            &mut **ids,
        )?;
        drop(ids);
        let thread_id = outcome.thread.id().clone();
        let parent_id = source_thread_id.clone();
        let requested = Some(resolved_priority);
        let _ = self.inner.scheduler_exec(move |scheduler| {
            scheduler.register_subthread(thread_id, &parent_id, requested)
        });
        let _ = &mut *state;
        Ok(outcome)
    }

    /// Look up a Thread by identifier.
    pub fn get_thread(&self, thread_id: &ThreadId) -> Result<Option<Thread>, KernelError> {
        Ok(self.inner.storage.get_thread(thread_id)?)
    }

    /// Load a Thread together with its committed canonical history.
    pub fn thread_snapshot(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Option<ThreadSnapshot>, KernelError> {
        let Some(thread) = self.inner.storage.get_thread(thread_id)? else {
            return Ok(None);
        };
        let messages = self.inner.storage.thread_history(thread_id)?;
        Ok(Some(ThreadSnapshot { thread, messages }))
    }

    /// Load the committed canonical history for a Thread.
    pub fn thread_history(&self, thread_id: &ThreadId) -> Result<Vec<Message>, KernelError> {
        Ok(self.inner.storage.thread_history(thread_id)?)
    }

    /// Read pending inbox entries for a Thread (including tombstone read-only).
    pub fn thread_inbox(&self, thread_id: &ThreadId) -> Result<Vec<InboxEntry>, KernelError> {
        if self.inner.storage.get_thread(thread_id)?.is_none() {
            return Err(KernelError::NotFound {
                entity: "thread",
                id: thread_id.to_string(),
            });
        }
        Ok(self.inner.storage.inbox_pending(thread_id)?)
    }

    /// Enqueue a Message into the durable inbox and wake when applicable.
    pub fn send_message(
        &self,
        request: SendMessageRequest,
    ) -> Result<SendMessageOutcome, KernelError> {
        let mut state = lock(&self.inner.state);
        let (outcome, should_schedule) = enqueue_send_locked(&self.inner, &mut state, request)?;
        if should_schedule {
            activate_thread_locked(
                &self.inner,
                &mut state,
                &outcome.message.thread_id().clone(),
                false,
                None,
            )?;
        }
        Ok(outcome)
    }

    /// Enqueue the message but defer scheduling until
    /// [`Kernel::schedule_pending_after_send`] is called.
    pub fn send_message_deferred(
        &self,
        request: SendMessageRequest,
    ) -> Result<DeferredSendOutcome, KernelError> {
        let mut state = lock(&self.inner.state);
        let (outcome, should_schedule) = enqueue_send_locked(&self.inner, &mut state, request)?;
        Ok(DeferredSendOutcome {
            outcome,
            should_schedule,
        })
    }

    /// Schedule pending waking work after a deferred send response is queued.
    pub fn schedule_pending_after_send(&self, thread_id: &ThreadId) -> Result<(), KernelError> {
        let mut state = lock(&self.inner.state);
        activate_thread_locked(&self.inner, &mut state, thread_id, false, None)?;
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
        let mut state = lock(&self.inner.state);
        let message_id = self.inner.next_message_id();
        let item = InboxItem::new(
            message_id.clone(),
            InboxItemType::Synthetic,
            delivery,
            wake,
            source,
            content,
            dedup_key.unwrap_or_else(|| message_id.to_string()),
            metadata.map(|value| value.to_string()),
            self.inner.now(),
        );
        let outcome = self.inner.storage.enqueue_inbox(thread_id, item)?;
        if !outcome.deduplicated
            && wake
            && let Err(error) =
                activate_thread_locked(&self.inner, &mut state, thread_id, false, None)
            && !matches!(error, KernelError::QuotaExceeded { .. })
        {
            return Err(error);
        }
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
        let state = lock(&self.inner.state);
        let thread =
            self.inner
                .storage
                .get_thread(thread_id)?
                .ok_or_else(|| KernelError::NotFound {
                    entity: "thread",
                    id: thread_id.to_string(),
                })?;
        if thread.status() != ThreadStatus::Active {
            return Err(KernelError::InboxConflict(format!(
                "thread {thread_id} is {}",
                thread.status().as_str()
            )));
        }
        let pending = self.inner.storage.inbox_pending(thread_id)?;
        if !pending.iter().any(|entry| entry.item.id == *inbox_id) {
            return Err(KernelError::InboxConflict(format!(
                "inbox item {inbox_id} is not pending in thread {thread_id}"
            )));
        }
        self.inner.storage.cancel_inbox(
            thread_id,
            inbox_id,
            InboxCancelReason::User,
            self.inner.now(),
        )?;
        let _ = &state;
        Ok(())
    }

    /// Change a pending inbox item to `delivery=steer` and trigger wake.
    pub fn steer_inbox(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
    ) -> Result<(), KernelError> {
        let mut state = lock(&self.inner.state);
        validate_inbox_control(&self.inner, thread_id, inbox_id, DeliveryMode::Steer)?;
        self.inner.storage.change_inbox_delivery(
            thread_id,
            inbox_id,
            DeliveryMode::Steer,
            self.inner.now(),
        )?;
        activate_thread_locked(&self.inner, &mut state, thread_id, true, None)?;
        Ok(())
    }

    /// Change a pending inbox item to `delivery=queue` without triggering wake.
    pub fn queue_inbox(
        &self,
        thread_id: &ThreadId,
        inbox_id: &MessageId,
    ) -> Result<(), KernelError> {
        let _state = lock(&self.inner.state);
        validate_inbox_control(&self.inner, thread_id, inbox_id, DeliveryMode::Queue)?;
        self.inner.storage.change_inbox_delivery(
            thread_id,
            inbox_id,
            DeliveryMode::Queue,
            self.inner.now(),
        )?;
        Ok(())
    }

    /// Synchronously persist interrupt cancellation, then asynchronously cancel work.
    pub fn interrupt_thread(
        &self,
        thread_id: &ThreadId,
        resume: bool,
    ) -> Result<bool, KernelError> {
        let mut state = lock(&self.inner.state);
        let now = self.inner.now();
        let mut ids = lock(&self.inner.ids);
        let outcome = self
            .inner
            .storage
            .interrupt_thread(thread_id, now, &mut **ids)?;
        drop(ids);
        if !outcome.interrupted {
            return Ok(false);
        }
        let root = thread_id.clone();
        let _ = self
            .inner
            .scheduler_exec(move |scheduler| scheduler.interrupt(&root));
        let affected: BTreeSet<ThreadId> = outcome.affected_thread_ids.iter().cloned().collect();
        cleanup_runtime_for_threads(&self.inner, &mut state, &affected);
        reconcile_cross_boundary_events(&self.inner, &mut state, &affected, &outcome.events, now);
        if resume {
            let _ = activate_thread_locked(&self.inner, &mut state, thread_id, true, None);
        }
        Ok(true)
    }

    /// Convert currently blocking foreground backgroundable tools to background Jobs.
    pub fn background_thread(&self, thread_id: &ThreadId) -> Result<Vec<ToolCallId>, KernelError> {
        let mut state = lock(&self.inner.state);
        let thread =
            self.inner
                .storage
                .get_thread(thread_id)?
                .ok_or_else(|| KernelError::NotFound {
                    entity: "thread",
                    id: thread_id.to_string(),
                })?;
        if thread.status() != ThreadStatus::Active {
            return Ok(Vec::new());
        }
        drop(thread);
        let now = self.inner.now();
        let foreground_jobs = self.inner.storage.background_jobs(&BackgroundJobQuery {
            thread_id: Some(thread_id.clone()),
            status: Some(agos_domain::JobStatus::Running),
            background: Some(false),
            ..BackgroundJobQuery::default()
        })?;
        if foreground_jobs.is_empty() {
            return Ok(Vec::new());
        }
        let planned_call_ids: Vec<ToolCallId> = foreground_jobs
            .iter()
            .map(|job| job.job_id.clone())
            .collect();
        let plan = plan_step_checkpoint(&state, thread_id, &planned_call_ids);
        let mut ids = lock(&self.inner.ids);
        let outcome = self.inner.storage.background_thread_jobs_with_checkpoint(
            thread_id,
            now,
            &mut **ids,
            plan.checkpoint(),
        )?;
        drop(ids);
        if outcome.backgrounded_job_ids.is_empty() {
            return Ok(Vec::new());
        }
        let call_ids: Vec<ToolCallId> = outcome.backgrounded_job_ids.clone();
        plan.apply(&mut state);
        for job_id in &call_ids {
            state.converted_jobs.insert(job_id.clone());
            if state.shell_timeouts.remove(job_id).is_some() {
                self.inner
                    .timer
                    .cancel(TimerKey::ShellTimeout(job_id.clone()));
            }
        }
        for job_id in &call_ids {
            let call = job_id.as_str().to_owned();
            let parent_id = thread_id.clone();
            let _ = self.inner.scheduler_exec(move |scheduler| {
                scheduler.background_foreground_tool(&parent_id, &call)
            });
            let call2 = job_id.as_str().to_owned();
            let parent2 = thread_id.clone();
            let _ = self.inner.scheduler_exec(move |scheduler| {
                scheduler.finish_tool_call(&parent2, &call2, now.as_unix_millis())
            });
        }
        let _ = activate_thread_locked(&self.inner, &mut state, thread_id, false, None);
        Ok(outcome.backgrounded_job_ids)
    }

    /// Terminate a Thread and its active descendants in one transaction.
    pub fn terminate_thread(&self, thread_id: &ThreadId) -> Result<LifecycleOutcome, KernelError> {
        self.lifecycle_thread(thread_id, agos_scheduler::LifecycleOperation::Terminate)
    }

    /// Delete a Thread and its descendants in one transaction.
    pub fn delete_thread(&self, thread_id: &ThreadId) -> Result<LifecycleOutcome, KernelError> {
        self.lifecycle_thread(thread_id, agos_scheduler::LifecycleOperation::Delete)
    }

    fn lifecycle_thread(
        &self,
        thread_id: &ThreadId,
        operation: agos_scheduler::LifecycleOperation,
    ) -> Result<LifecycleOutcome, KernelError> {
        let mut state = lock(&self.inner.state);
        let now = self.inner.now();
        let mut ids = lock(&self.inner.ids);
        let outcome = match operation {
            agos_scheduler::LifecycleOperation::Terminate => self
                .inner
                .storage
                .terminate_thread(thread_id, None, now, &mut **ids)?,
            agos_scheduler::LifecycleOperation::Delete => self
                .inner
                .storage
                .delete_thread(thread_id, None, now, &mut **ids)?,
        };
        drop(ids);
        if outcome.affected_thread_ids.is_empty() {
            return Ok(LifecycleOutcome::default());
        }
        let root = thread_id.clone();
        let _ = self
            .inner
            .scheduler_exec(move |scheduler| scheduler.apply_lifecycle(&root, operation));
        let affected: BTreeSet<ThreadId> = outcome.affected_thread_ids.iter().cloned().collect();
        cleanup_runtime_for_threads(&self.inner, &mut state, &affected);
        reconcile_cross_boundary_events(&self.inner, &mut state, &affected, &outcome.events, now);
        Ok(LifecycleOutcome {
            affected_thread_ids: outcome.affected_thread_ids,
        })
    }

    /// Return a deterministic in-memory scheduler metrics snapshot.
    pub fn scheduler_metrics(&self) -> Result<SchedulerMetrics, KernelError> {
        let mut state = lock(&self.inner.state);
        self.inner.scheduler_metrics_locked(&mut state)
    }

    /// Read the scheduler's point-in-time Thread snapshot for diagnostics/tests.
    pub fn scheduler_thread_snapshot(
        &self,
        thread_id: &ThreadId,
    ) -> Result<Option<agos_scheduler::ThreadSnapshot>, KernelError> {
        let thread_id = thread_id.clone();
        self.inner
            .scheduler_exec(move |scheduler| scheduler.thread_snapshot(&thread_id))
    }

    /// Read the sorted active wait call ids on a `(parent, child)` wait edge.
    pub fn scheduler_wait_call_ids(
        &self,
        parent_id: &ThreadId,
        child_id: &ThreadId,
    ) -> Result<Option<Vec<String>>, KernelError> {
        let parent = parent_id.clone();
        let child = child_id.clone();
        self.inner
            .scheduler_exec(move |scheduler| scheduler.wait_call_ids(&parent, &child))
    }

    /// Advance the manual timer thread to `now_ms` (no-op for real-clock mode).
    pub fn advance_time_to(&self, now_ms: u64) -> Result<(), KernelError> {
        self.inner
            .timer
            .advance(now_ms)
            .map_err(KernelError::Unavailable)
    }

    /// Run startup projection rebuild, M2 recovery, scheduler rebuild, and activation.
    pub fn recover_startup(
        &self,
        max_restart_resume_attempts: u32,
    ) -> Result<RestartRecoveryReport, KernelError> {
        let mut state = lock(&self.inner.state);
        self.inner.storage.rebuild_projections()?;
        let now = self.inner.now();
        let report = {
            let mut ids = lock(&self.inner.ids);
            self.inner.storage.recover_after_restart(
                RestartRecoveryRequest {
                    max_restart_resume_attempts,
                    created_at: now,
                },
                &mut **ids,
            )?
        };
        self.inner
            .scheduler
            .pause_dispatch()
            .map_err(KernelError::Unavailable)?;
        let rebuild_result = (|| -> Result<(), KernelError> {
            // Fresh scheduler state for the recovered process.
            let fresh = Scheduler::new(self.inner.scheduler_config.clone())
                .map_err(|error| KernelError::InvalidInput(error.to_string()))?;
            self.inner.scheduler_exec(move |scheduler| {
                *scheduler = fresh;
            })?;
            let bots = self.inner.storage.list_bots()?;
            for bot in &bots {
                let bot_id = bot.id().clone();
                let priority = bot.priority();
                self.inner
                    .scheduler_exec(move |scheduler| scheduler.register_bot(bot_id, priority))?
                    .map_err(map_scheduler_error)?;
            }
            let threads = self.inner.storage.list_all_threads()?;
            let mut by_parent: HashMap<Option<ThreadId>, Vec<Thread>> = HashMap::new();
            for thread in threads {
                if thread.status() != ThreadStatus::Active {
                    continue;
                }
                by_parent
                    .entry(thread.parent_thread_id().cloned())
                    .or_default()
                    .push(thread);
            }
            let mut ordered = Vec::new();
            let mut stack: Vec<Thread> = by_parent
                .remove(&None)
                .unwrap_or_default()
                .into_iter()
                .collect();
            stack.sort_by(|a, b| a.id().cmp(b.id()));
            stack.reverse();
            while let Some(thread) = stack.pop() {
                let tid = thread.id().clone();
                if let Some(children) = by_parent.remove(&Some(tid.clone())) {
                    let mut children = children;
                    children.sort_by(|a, b| a.id().cmp(b.id()));
                    children.reverse();
                    stack.extend(children);
                }
                ordered.push(thread);
            }
            for thread in &ordered {
                let thread_id = thread.id().clone();
                let priority = thread.priority();
                if let Some(parent_id) = thread.parent_thread_id().cloned() {
                    let parent = parent_id.clone();
                    let requested = Some(priority);
                    self.inner
                        .scheduler_exec(move |scheduler| {
                            scheduler.register_subthread(thread_id, &parent, requested)
                        })?
                        .map_err(map_scheduler_error)?;
                } else {
                    let bot_id = thread.bot_id().clone();
                    self.inner
                        .scheduler_exec(move |scheduler| {
                            scheduler.register_root_thread(thread_id, &bot_id)
                        })?
                        .map_err(map_scheduler_error)?;
                }
            }
            state.recovered_triggers.clear();
            for resumed in &report.resumed {
                state.recovered_triggers.insert(
                    resumed.thread_id.clone(),
                    resumed.trigger_message_id.clone(),
                );
            }
            for resumable in &report.runnable_thread_ids {
                if let Some(trigger) = state.recovered_triggers.get(resumable).cloned() {
                    activate_thread_locked(
                        &self.inner,
                        &mut state,
                        resumable,
                        false,
                        Some(trigger),
                    )?;
                } else {
                    activate_thread_locked(&self.inner, &mut state, resumable, false, None)?;
                }
            }
            Ok(())
        })();
        let resume_now = self.inner.now_ms();
        let resume_result = self
            .inner
            .scheduler
            .resume_dispatch(resume_now)
            .map_err(KernelError::Unavailable);
        rebuild_result?;
        resume_result?;
        Ok(report)
    }

    /// Alias for [`Kernel::recover_startup`].
    pub fn recover_after_restart(
        &self,
        max_restart_resume_attempts: u32,
    ) -> Result<RestartRecoveryReport, KernelError> {
        self.recover_startup(max_restart_resume_attempts)
    }
}

impl Drop for Kernel {
    fn drop(&mut self) {
        self.inner.shutdown.store(true, Ordering::SeqCst);
        {
            let state = lock(&self.inner.state);
            for lease in state.model_leases.values() {
                lease.cancellation.cancel();
            }
            for lease in state.tool_leases.values() {
                lease.cancellation.cancel();
            }
        }
        let _ = self.inner.coordinator_tx.send(CoordinatorEvent::Shutdown);
        let threads = self
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(threads) = threads {
            let _ = threads.coordinator.join();
            let handles = {
                let mut guard = lock(&self.inner.worker_handles);
                std::mem::take(&mut *guard)
            };
            for handle in handles {
                let _ = handle.join();
            }
            self.inner.scheduler.shutdown();
            let _ = threads.scheduler.join();
            self.inner.timer.shutdown();
            let _ = threads.timer.join();
            let _ = self.inner.emitter_tx.send(EmitterMessage::Shutdown);
            let _ = threads.emitter.join();
        }
    }
}

fn emitter_loop(
    rx: Receiver<EmitterMessage>,
    listeners: Arc<Mutex<Vec<Arc<dyn TurnEventListener>>>>,
) {
    while let Ok(message) = rx.recv() {
        match message {
            EmitterMessage::Event(event) => {
                let current = lock(&listeners).clone();
                for listener in current {
                    listener.on_turn_event(&event);
                }
            }
            EmitterMessage::Shutdown => break,
        }
    }
}

fn coordinator_loop(inner: Arc<Inner>, rx: Receiver<CoordinatorEvent>) {
    while let Ok(event) = rx.recv() {
        match event {
            CoordinatorEvent::Shutdown => break,
            CoordinatorEvent::Dispatch(dispatch) => {
                inner.spawn_model_dispatch(&inner, dispatch);
            }
            CoordinatorEvent::WaitTimeout { call_id } => {
                if inner.shutdown.load(Ordering::SeqCst) {
                    continue;
                }
                let inner_clone = Arc::clone(&inner);
                inner.spawn_worker(format!("agos-wait-timeout-{call_id}"), move || {
                    handle_wait_timeout(inner_clone, call_id);
                });
            }
            CoordinatorEvent::ShellTimeout { job_id } => {
                if inner.shutdown.load(Ordering::SeqCst) {
                    continue;
                }
                let inner_clone = Arc::clone(&inner);
                inner.spawn_worker(format!("agos-shell-timeout-{job_id}"), move || {
                    handle_shell_timeout(inner_clone, job_id);
                });
            }
            CoordinatorEvent::RetryDue { now_ms } => {
                if inner.shutdown.load(Ordering::SeqCst) {
                    continue;
                }
                let _state = lock(&inner.state);
                inner.scheduler.execute_detached(now_ms, move |scheduler| {
                    let _ = scheduler.tick(now_ms);
                });
            }
        }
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

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn enqueue_send_locked(
    inner: &Inner,
    state: &mut RuntimeState,
    request: SendMessageRequest,
) -> Result<(SendMessageOutcome, bool), KernelError> {
    for (index, block) in request.content.iter().enumerate() {
        if !matches!(block, ContentBlock::Text { .. }) {
            return Err(KernelError::InvalidInput(format!(
                "content block {index} is not a supported text block"
            )));
        }
    }
    let thread = inner
        .storage
        .get_thread(&request.thread_id)?
        .ok_or_else(|| KernelError::NotFound {
            entity: "thread",
            id: request.thread_id.to_string(),
        })?;
    if thread.status() != ThreadStatus::Active {
        return Err(KernelError::Conflict(format!(
            "thread {} is {}",
            thread.id(),
            thread.status().as_str()
        )));
    }
    let bot = inner
        .storage
        .get_bot(thread.bot_id())?
        .ok_or_else(|| KernelError::NotFound {
            entity: "bot",
            id: thread.bot_id().to_string(),
        })?;
    if bot.status() != BotStatus::Active {
        return Err(KernelError::Conflict(format!(
            "bot {} is deleted",
            bot.id()
        )));
    }
    let message_id = inner.next_message_id();
    let dedup_key = request
        .dedup_key
        .clone()
        .unwrap_or_else(|| message_id.as_str().to_owned());
    let dedup_exists = inner
        .storage
        .inbox_pending(&request.thread_id)?
        .iter()
        .any(|entry| entry.item.id == message_id || entry.item.dedup_key == dedup_key)
        || inner
            .storage
            .thread_history(&request.thread_id)?
            .iter()
            .any(|message| message.id() == &message_id || message.dedup_key() == dedup_key);
    let phase = inner.scheduler_phase(&request.thread_id)?;
    let would_schedule = request.wake && phase == Some(ThreadPhase::Blocked) && !dedup_exists;
    if would_schedule {
        let max_queued = inner.scheduler_config.max_queued_turns;
        let waiting = inner.scheduler_exec(|scheduler| {
            let metrics = scheduler.metrics_snapshot(0);
            metrics.queues.ready + metrics.queues.queued_for_slot
        })?;
        if waiting >= max_queued {
            let dummy_turn = inner.next_turn_id();
            let dummy = TurnRequest {
                turn_id: dummy_turn,
                driver: inner.driver.driver_name().to_owned(),
                model: inner.driver.model_name().to_owned(),
            };
            let thread_id = request.thread_id.clone();
            let _ = inner
                .scheduler_exec(move |scheduler| scheduler.enqueue_turn(&thread_id, dummy, 0))?;
            return Err(KernelError::QuotaExceeded {
                max_queued_turns: max_queued,
            });
        }
    }
    let item = InboxItem::new(
        message_id,
        InboxItemType::User,
        request.delivery,
        request.wake,
        request.source,
        request.content,
        dedup_key,
        None,
        inner.now(),
    );
    let outcome = inner.storage.enqueue_inbox(&request.thread_id, item)?;
    let should_schedule = would_schedule && !outcome.deduplicated;
    if outcome.deduplicated {
        // Keep state borrow alive for caller API symmetry.
        let _ = &*state;
    }
    Ok((
        SendMessageOutcome {
            message: outcome.message,
            deduplicated: outcome.deduplicated,
        },
        should_schedule,
    ))
}

fn activate_thread_locked(
    inner: &Inner,
    state: &mut RuntimeState,
    thread_id: &ThreadId,
    force_steer: bool,
    recovered_trigger: Option<MessageId>,
) -> Result<bool, KernelError> {
    let Some(thread) = inner.storage.get_thread(thread_id)? else {
        return Ok(false);
    };
    if thread.status() != ThreadStatus::Active {
        return Ok(false);
    }
    let Some(bot) = inner.storage.get_bot(thread.bot_id())? else {
        return Ok(false);
    };
    if bot.status() != BotStatus::Active {
        return Ok(false);
    }
    if inner.scheduler_phase(thread_id)? != Some(ThreadPhase::Blocked) {
        return Ok(false);
    }
    let pending = inner.storage.inbox_pending(thread_id)?;
    if pending.is_empty() {
        return Ok(false);
    }
    let has_work = if force_steer {
        pending
            .iter()
            .any(|entry| entry.item.delivery == DeliveryMode::Steer)
    } else {
        !inner.storage.pending_waking_inbox(thread_id)?.is_empty()
    };
    if !has_work {
        return Ok(false);
    }
    let placeholder_trigger = pending
        .iter()
        .rev()
        .find(|entry| entry.item.wake)
        .or_else(|| pending.last())
        .map(|entry| entry.item.id.clone())
        .expect("pending is non-empty");
    let turn_id = inner.next_turn_id();
    let reply_message_id = inner.next_message_id();
    let meta = TurnMeta {
        thread_id: thread_id.clone(),
        trigger_message_id: recovered_trigger
            .clone()
            .unwrap_or_else(|| placeholder_trigger.clone()),
        reply_message_id,
        consumed_message_ids: Vec::new(),
        delivery: DeliveryModeKind::Initial,
        fixed_trigger: recovered_trigger.is_some(),
        prepared: false,
        model_requested_seq: None,
    };
    state.turn_metas.insert(turn_id.clone(), meta);
    let turn_request = TurnRequest {
        turn_id: turn_id.clone(),
        driver: inner.driver.driver_name().to_owned(),
        model: inner.driver.model_name().to_owned(),
    };
    let tid = thread_id.clone();
    let now = inner.now_ms();
    let result =
        inner.scheduler_exec(move |scheduler| scheduler.enqueue_turn(&tid, turn_request, now));
    match result {
        Ok(Ok(_)) => {
            state.recovered_triggers.remove(thread_id);
            Ok(true)
        }
        Ok(Err(_)) | Err(_) => {
            state.turn_metas.remove(&turn_id);
            Ok(false)
        }
    }
}

fn validate_inbox_control(
    inner: &Inner,
    thread_id: &ThreadId,
    inbox_id: &MessageId,
    target: DeliveryMode,
) -> Result<(), KernelError> {
    let thread = inner
        .storage
        .get_thread(thread_id)?
        .ok_or_else(|| KernelError::NotFound {
            entity: "thread",
            id: thread_id.to_string(),
        })?;
    if thread.status() != ThreadStatus::Active {
        return Err(KernelError::InboxConflict(format!(
            "thread {thread_id} is {}",
            thread.status().as_str()
        )));
    }
    let pending = inner.storage.inbox_pending(thread_id)?;
    let entry = pending
        .into_iter()
        .find(|entry| entry.item.id == *inbox_id)
        .ok_or_else(|| {
            KernelError::InboxConflict(format!(
                "inbox item {inbox_id} is not pending in thread {thread_id}"
            ))
        })?;
    if entry.item.delivery == target {
        return Err(KernelError::InboxConflict(format!(
            "inbox item {inbox_id} already has delivery {}",
            target.as_str()
        )));
    }
    Ok(())
}

fn create_subthread_locked(
    inner: &Inner,
    state: &mut RuntimeState,
    parent_thread_id: &ThreadId,
    title: Option<String>,
    priority: Option<u8>,
) -> Result<Thread, KernelError> {
    let parent =
        inner
            .storage
            .get_thread(parent_thread_id)?
            .ok_or_else(|| KernelError::NotFound {
                entity: "thread",
                id: parent_thread_id.to_string(),
            })?;
    if parent.status() != ThreadStatus::Active {
        return Err(KernelError::Conflict(format!(
            "thread {} is {}",
            parent.id(),
            parent.status().as_str()
        )));
    }
    let bot = inner
        .storage
        .get_bot(parent.bot_id())?
        .ok_or_else(|| KernelError::NotFound {
            entity: "bot",
            id: parent.bot_id().to_string(),
        })?;
    if bot.status() != BotStatus::Active {
        return Err(KernelError::Conflict(format!(
            "bot {} is deleted",
            bot.id()
        )));
    }
    let resolved = Thread::resolve_child_priority(parent.priority(), priority)
        .map_err(KernelError::InvalidInput)?;
    let thread = Thread::from_parts(
        inner.next_thread_id(),
        parent.bot_id().clone(),
        title,
        Some(parent_thread_id.clone()),
        resolved,
        ThreadStatus::Active,
        inner.now(),
    );
    inner.storage.create_thread(&thread)?;
    let thread_id = thread.id().clone();
    let parent_id = parent_thread_id.clone();
    let _ = inner.scheduler_exec(move |scheduler| {
        scheduler.register_subthread(thread_id, &parent_id, Some(resolved))
    });
    let _ = &mut *state;
    Ok(thread)
}

struct StepCheckpointPlan {
    thread_id: ThreadId,
    checkpoint: Option<StepCheckpointInput>,
    remaining: Option<BTreeSet<ToolCallId>>,
    had_step: bool,
}

impl StepCheckpointPlan {
    fn checkpoint(&self) -> Option<StepCheckpointInput> {
        self.checkpoint.clone()
    }

    fn apply(self, state: &mut RuntimeState) {
        if !self.had_step {
            return;
        }
        if let Some(checkpoint) = self.checkpoint {
            let _ = checkpoint;
            state.step_states.remove(&self.thread_id);
        } else if let Some(remaining) = self.remaining {
            if remaining.is_empty() {
                state.step_states.remove(&self.thread_id);
            } else if let Some(step) = state.step_states.get_mut(&self.thread_id) {
                step.pending = remaining;
            }
        }
    }
}

fn plan_step_checkpoint(
    state: &RuntimeState,
    thread_id: &ThreadId,
    completed: &[ToolCallId],
) -> StepCheckpointPlan {
    let Some(step) = state.step_states.get(thread_id) else {
        return StepCheckpointPlan {
            thread_id: thread_id.clone(),
            checkpoint: None,
            remaining: None,
            had_step: false,
        };
    };
    let mut remaining = step.pending.clone();
    for call_id in completed {
        remaining.remove(call_id);
    }
    let checkpoint = if remaining.is_empty() {
        Some(StepCheckpointInput {
            turn_id: step.turn_id.clone(),
            reply_message_id: step.reply_message_id.clone(),
            consumed_message_ids: step.consumed_message_ids.clone(),
        })
    } else {
        None
    };
    StepCheckpointPlan {
        thread_id: thread_id.clone(),
        checkpoint,
        remaining: Some(remaining),
        had_step: true,
    }
}

fn cleanup_runtime_for_threads(
    inner: &Inner,
    state: &mut RuntimeState,
    affected: &BTreeSet<ThreadId>,
) {
    for lease in state.model_leases.values() {
        if affected.contains(&lease.thread_id) {
            lease.cancellation.cancel();
        }
    }
    for lease in state.tool_leases.values() {
        if affected.contains(&lease.thread_id) {
            lease.cancellation.cancel();
        }
    }
    let wait_ids: Vec<ToolCallId> = state
        .wait_entries
        .iter()
        .filter(|(_, entry)| affected.contains(&entry.thread_id))
        .map(|(call_id, _)| call_id.clone())
        .collect();
    for call_id in wait_ids {
        if let Some(entry) = state.wait_entries.remove(&call_id)
            && let Some(key) = entry.timeout_key
        {
            inner.timer.cancel(key);
        }
    }
    let shell_jobs: Vec<ToolCallId> = state
        .shell_timeouts
        .keys()
        .filter(|job_id| {
            state
                .tool_leases
                .get(*job_id)
                .is_some_and(|lease| affected.contains(&lease.thread_id))
        })
        .cloned()
        .collect();
    for job_id in shell_jobs {
        state.shell_timeouts.remove(&job_id);
        inner.timer.cancel(TimerKey::ShellTimeout(job_id));
    }
    state
        .step_states
        .retain(|thread_id, _| !affected.contains(thread_id));
    state
        .turn_metas
        .retain(|_, meta| !affected.contains(&meta.thread_id));
    state
        .subagent_jobs
        .retain(|child, _| !affected.contains(child));
    state
        .recovered_triggers
        .retain(|thread_id, _| !affected.contains(thread_id));
}

fn reconcile_cross_boundary_events(
    inner: &Inner,
    state: &mut RuntimeState,
    affected: &BTreeSet<ThreadId>,
    events: &[EventEnvelope],
    now: Timestamp,
) {
    let now_ms = now.as_unix_millis();
    let mut touched: BTreeSet<ThreadId> = BTreeSet::new();
    let mut finished_calls: Vec<(ThreadId, ToolCallId)> = Vec::new();
    for event in events {
        let Some(thread_id) = event.thread_id.as_ref() else {
            continue;
        };
        if affected.contains(thread_id) {
            continue;
        }
        match event.kind {
            EventKind::ToolCallCompleted | EventKind::ToolCallFailed => {
                let Some(call_id) = event
                    .payload
                    .get("call_id")
                    .and_then(Value::as_str)
                    .and_then(|raw| ToolCallId::parse(raw).ok())
                else {
                    continue;
                };
                if let Some(entry) = state.wait_entries.remove(&call_id)
                    && let Some(key) = entry.timeout_key
                {
                    inner.timer.cancel(key);
                }
                if let Some(lease) = state.tool_leases.remove(&call_id) {
                    lease.cancellation.cancel();
                }
                if let Some(step) = state.step_states.get_mut(thread_id) {
                    step.pending.remove(&call_id);
                }
                finished_calls.push((thread_id.clone(), call_id));
                touched.insert(thread_id.clone());
            }
            EventKind::JobCompleted => {
                let Some(job_id) = event
                    .payload
                    .get("job_id")
                    .and_then(Value::as_str)
                    .and_then(|raw| ToolCallId::parse(raw).ok())
                else {
                    continue;
                };
                state.shell_timeouts.remove(&job_id);
                inner.timer.cancel(TimerKey::ShellTimeout(job_id.clone()));
                state.converted_jobs.remove(&job_id);
                if let Some(lease) = state.tool_leases.remove(&job_id) {
                    lease.cancellation.cancel();
                }
                let waiting: Vec<ToolCallId> = state
                    .wait_entries
                    .iter()
                    .filter(|(_, entry)| entry.job_id == job_id)
                    .map(|(call_id, _)| call_id.clone())
                    .collect();
                for call_id in waiting {
                    if let Some(entry) = state.wait_entries.remove(&call_id)
                        && let Some(key) = entry.timeout_key
                    {
                        inner.timer.cancel(key);
                    }
                }
                touched.insert(thread_id.clone());
            }
            EventKind::StepCheckpointed => {
                state.step_states.remove(thread_id);
                touched.insert(thread_id.clone());
            }
            EventKind::InboxEnqueued => {
                touched.insert(thread_id.clone());
            }
            _ => {}
        }
    }
    for (thread_id, call_id) in finished_calls {
        state.subagent_jobs.retain(|_, job_id| job_id != &call_id);
        let tid = thread_id.clone();
        let call = call_id.as_str().to_owned();
        let _ =
            inner.scheduler_exec(move |scheduler| scheduler.finish_tool_call(&tid, &call, now_ms));
    }
    for thread_id in touched {
        let _ = activate_thread_locked(inner, state, &thread_id, false, None);
    }
}

fn project_messages(projections: &[MessageProjection]) -> Vec<Message> {
    projections
        .iter()
        .map(|projection| {
            let message = &projection.message;
            let Some(error) = &projection.error_context else {
                return message.clone();
            };
            let mut content = message.content().to_vec();
            content.push(ContentBlock::text(
                agos_storage::render_error_context(error),
                Provenance::System,
            ));
            Message::from_parts(
                message.id().clone(),
                message.thread_id().clone(),
                message.item_type(),
                message.source().clone(),
                content,
                message.wake(),
                message.dedup_key(),
                message.metadata().map(str::to_owned),
                message.created_at(),
            )
        })
        .collect()
}

fn tool_definitions() -> Vec<ToolDefinition> {
    vec![
        ToolDefinition::new(
            FAKE_ECHO,
            json!({
                "type": "object",
                "properties": {"text": {"type": "string"}},
                "required": ["text"]
            }),
        )
        .with_description("Echo deterministic test text"),
        ToolDefinition::new(
            LOOKUP,
            json!({
                "type": "object",
                "properties": {"key": {"type": "string"}},
                "required": ["key"]
            }),
        )
        .with_description("Look up a deterministic test value"),
        ToolDefinition::new(
            FAKE_GATE,
            json!({
                "type": "object",
                "properties": {
                    "gate_id": {"type": "string"},
                    "open": {"type": "boolean"},
                    "fail": {"type": "boolean"}
                }
            }),
        )
        .with_description("Controllable blocking test tool"),
        ToolDefinition::new(
            FAKE_SHELL,
            json!({
                "type": "object",
                "properties": {
                    "command": {"type": "string"},
                    "workdir": {"type": "string"},
                    "timeout": {"type": "integer", "minimum": 0},
                    "background": {"type": "boolean"}
                },
                "required": ["command"]
            }),
        )
        .with_description("Deterministic fake shell tool"),
        ToolDefinition::new(
            FAKE_SUBAGENT,
            json!({
                "type": "object",
                "properties": {
                    "agent": {"type": "string"},
                    "description": {"type": "string"},
                    "prompt": {"type": "string"},
                    "thread_id": {"type": "string"},
                    "background": {"type": "boolean"},
                    "fork": {"type": "boolean"}
                },
                "required": ["description", "prompt"]
            }),
        )
        .with_description("Deterministic fake subagent tool"),
        ToolDefinition::new(
            WAIT_TOOL,
            json!({
                "type": "object",
                "properties": {
                    "job_id": {"type": "string"},
                    "timeout_ms": {"type": "integer", "minimum": 1}
                },
                "required": ["job_id"]
            }),
        )
        .with_description("Wait for one of the current Thread's background jobs"),
    ]
}

#[derive(Default)]
struct ToolCallAccumulator {
    provider_call_id: Option<String>,
    name: Option<String>,
    arguments: String,
}

#[derive(Clone)]
struct ToolTask {
    call_id: ToolCallId,
    thread_id: ThreadId,
    tool_name: String,
    input: Value,
    turn_id: TurnId,
    reply_message_id: MessageId,
}

fn release_cancelled_model(
    inner: &Inner,
    state: &mut RuntimeState,
    request_id: RequestId,
    turn_id: &TurnId,
) {
    let _ = inner.scheduler_exec(move |scheduler| scheduler.release_model_slot(request_id));
    state.model_leases.remove(&request_id);
    if let Some(meta) = state.turn_metas.get(turn_id)
        && meta.model_requested_seq.is_none()
    {
        state.turn_metas.remove(turn_id);
    }
}

fn run_model_job(
    inner: Arc<Inner>,
    request_id: RequestId,
    thread_id: ThreadId,
    turn_id: TurnId,
    token: CancellationToken,
) {
    // Phase 1: check lease state, prepare/deliver inbox and build context.
    let projected_messages: Vec<Message>;
    let snapshot_messages: Vec<Message>;
    let trigger_message_id: MessageId;
    let reply_message_id: MessageId;
    let request_seq: u64;
    let _first_attempt: bool;
    let mut need_hook = false;
    {
        let mut state = lock(&inner.state);
        if token.is_cancelled() {
            release_cancelled_model(&inner, &mut state, request_id, &turn_id);
            return;
        }
        let running = inner.scheduler_exec(move |scheduler| scheduler.running_request(request_id));
        match running {
            Ok(Some(info)) if !info.cancelled => {}
            _ => {
                release_cancelled_model(&inner, &mut state, request_id, &turn_id);
                return;
            }
        }
        let Some(thread) = inner.storage.get_thread(&thread_id).ok().flatten() else {
            release_cancelled_model(&inner, &mut state, request_id, &turn_id);
            return;
        };
        let bot_active = inner
            .storage
            .get_bot(thread.bot_id())
            .ok()
            .flatten()
            .is_some_and(|bot| bot.status() == BotStatus::Active);
        if thread.status() != ThreadStatus::Active || !bot_active {
            release_cancelled_model(&inner, &mut state, request_id, &turn_id);
            return;
        }
        let Some(mut meta) = state.turn_metas.get(&turn_id).cloned() else {
            release_cancelled_model(&inner, &mut state, request_id, &turn_id);
            return;
        };
        let now = inner.now();
        if meta.model_requested_seq.is_none() {
            if !meta.prepared {
                let pending = match inner.storage.inbox_pending(&thread_id) {
                    Ok(pending) => pending,
                    Err(_) => {
                        release_cancelled_model(&inner, &mut state, request_id, &turn_id);
                        return;
                    }
                };
                let batch_ids: Vec<MessageId> = match meta.delivery {
                    DeliveryModeKind::Continuation => pending
                        .iter()
                        .filter(|entry| entry.item.delivery == DeliveryMode::Steer)
                        .map(|entry| entry.item.id.clone())
                        .collect(),
                    DeliveryModeKind::Initial => {
                        let steer: Vec<MessageId> = pending
                            .iter()
                            .filter(|entry| entry.item.delivery == DeliveryMode::Steer)
                            .map(|entry| entry.item.id.clone())
                            .collect();
                        if !steer.is_empty() {
                            steer
                        } else {
                            let waking = inner
                                .storage
                                .pending_waking_inbox(&thread_id)
                                .unwrap_or_default();
                            if waking.is_empty() {
                                Vec::new()
                            } else {
                                pending
                                    .first()
                                    .map(|entry| vec![entry.item.id.clone()])
                                    .unwrap_or_default()
                            }
                        }
                    }
                };
                if batch_ids.is_empty() && !meta.fixed_trigger {
                    let _ = inner
                        .scheduler_exec(move |scheduler| scheduler.release_model_slot(request_id));
                    state.model_leases.remove(&request_id);
                    state.turn_metas.remove(&turn_id);
                    return;
                }
                let delivery = if batch_ids.is_empty() {
                    None
                } else {
                    match inner
                        .storage
                        .deliver_inbox_batch(&thread_id, &batch_ids, now)
                    {
                        Ok(delivery) => Some(delivery),
                        Err(_) => {
                            release_cancelled_model(&inner, &mut state, request_id, &turn_id);
                            return;
                        }
                    }
                };
                if !meta.fixed_trigger
                    && let Some(delivery) = &delivery
                {
                    let last_wake = delivery
                        .messages
                        .iter()
                        .rev()
                        .find(|message| message.wake())
                        .map(|message| message.id().clone());
                    meta.trigger_message_id = last_wake.unwrap_or_else(|| {
                        batch_ids
                            .last()
                            .cloned()
                            .unwrap_or_else(|| meta.trigger_message_id.clone())
                    });
                }
                meta.consumed_message_ids = batch_ids;
                meta.prepared = true;
                state.turn_metas.insert(turn_id.clone(), meta.clone());
            }
            let projections = match inner.storage.thread_message_projections(&thread_id) {
                Ok(projections) => projections,
                Err(_) => {
                    release_cancelled_model(&inner, &mut state, request_id, &turn_id);
                    return;
                }
            };
            projected_messages = project_messages(&projections);
            snapshot_messages = projections.into_iter().map(|p| p.message).collect();
            trigger_message_id = meta.trigger_message_id.clone();
            reply_message_id = meta.reply_message_id.clone();
            request_seq = 0;
            _first_attempt = true;
            need_hook = true;
        } else {
            let projections = match inner.storage.thread_message_projections(&thread_id) {
                Ok(projections) => projections,
                Err(_) => {
                    release_cancelled_model(&inner, &mut state, request_id, &turn_id);
                    return;
                }
            };
            projected_messages = project_messages(&projections);
            snapshot_messages = projections.into_iter().map(|p| p.message).collect();
            trigger_message_id = meta.trigger_message_id.clone();
            reply_message_id = meta.reply_message_id.clone();
            request_seq = meta.model_requested_seq.unwrap_or(0);
            _first_attempt = false;
        }
    }

    if need_hook {
        inner.pre_retrieval.pre_retrieve(PreRetrievalSnapshot {
            thread_id: &thread_id,
            turn_id: &turn_id,
            trigger_message_id: &trigger_message_id,
            messages: &snapshot_messages,
        });
    }

    // Phase 2: persist model.requested once for the turn and emit turn.started.
    let request_seq = if need_hook {
        let mut state = lock(&inner.state);
        if token.is_cancelled() {
            release_cancelled_model(&inner, &mut state, request_id, &turn_id);
            return;
        }
        let Some(mut meta) = state.turn_metas.get(&turn_id).cloned() else {
            release_cancelled_model(&inner, &mut state, request_id, &turn_id);
            return;
        };
        if let Some(existing) = meta.model_requested_seq {
            existing
        } else {
            let now = inner.now();
            let request_message_ids =
                if meta.fixed_trigger || meta.delivery == DeliveryModeKind::Continuation {
                    Vec::new()
                } else {
                    meta.consumed_message_ids.clone()
                };
            let event = match inner.storage.record_model_request(ModelRequestRecord {
                thread_id: thread_id.clone(),
                turn_id: turn_id.clone(),
                trigger_message_id: meta.trigger_message_id.clone(),
                reply_message_id: meta.reply_message_id.clone(),
                message_ids: request_message_ids,
                created_at: now,
            }) {
                Ok(event) => event,
                Err(_) => {
                    release_cancelled_model(&inner, &mut state, request_id, &turn_id);
                    return;
                }
            };
            meta.model_requested_seq = Some(event.seq);
            let trigger = meta.trigger_message_id.clone();
            let reply = meta.reply_message_id.clone();
            state.turn_metas.insert(turn_id.clone(), meta);
            inner.emit(
                thread_id.clone(),
                event.seq,
                TurnEvent::Started {
                    turn_id: turn_id.clone(),
                    trigger_message_id: trigger,
                    reply_message_id: reply,
                },
            );
            event.seq
        }
    } else {
        request_seq
    };

    let request = ModelRequest::new(projected_messages)
        .with_tools(tool_definitions())
        .with_cancellation(token.clone());
    let driver_name = inner.driver.driver_name().to_owned();
    let model_name = inner.driver.model_name().to_owned();
    let mut stream = match inner.driver.stream(request) {
        Ok(stream) => stream,
        Err(error) => {
            handle_model_failure(&inner, request_id, &thread_id, &turn_id, &token, error);
            return;
        }
    };
    let mut block_started = false;
    let mut text = String::new();
    let mut tool_calls: BTreeMap<u32, ToolCallAccumulator> = BTreeMap::new();
    let terminal: Result<(FinishReason, Option<Value>), ModelError> = loop {
        if token.is_cancelled() {
            let mut state = lock(&inner.state);
            release_cancelled_model(&inner, &mut state, request_id, &turn_id);
            return;
        }
        let event = match stream.next_event() {
            Some(event) => event,
            None => {
                break Err(ModelError::failed(
                    "model stream ended without a terminal event",
                ));
            }
        };
        if token.is_cancelled() {
            let mut state = lock(&inner.state);
            release_cancelled_model(&inner, &mut state, request_id, &turn_id);
            return;
        }
        match event {
            ModelEvent::TextDelta { delta } => {
                if !block_started {
                    block_started = true;
                    inner.emit(
                        thread_id.clone(),
                        request_seq,
                        TurnEvent::BlockStarted {
                            turn_id: turn_id.clone(),
                            reply_message_id: reply_message_id.clone(),
                            block_index: 0,
                            block_type: TurnBlockType::Text,
                        },
                    );
                }
                text.push_str(&delta);
                inner.emit(
                    thread_id.clone(),
                    request_seq,
                    TurnEvent::TextDelta {
                        turn_id: turn_id.clone(),
                        reply_message_id: reply_message_id.clone(),
                        block_index: 0,
                        delta,
                    },
                );
            }
            ModelEvent::ReasoningDelta { .. } => {}
            ModelEvent::ToolCallDelta(delta) => {
                accumulate_tool_call_delta(&mut tool_calls, delta);
            }
            ModelEvent::Completed {
                finish_reason,
                usage,
            } => break Ok((finish_reason, usage)),
            ModelEvent::Error(error) => break Err(error),
            _ => {}
        }
    };
    match terminal {
        Err(error) => {
            handle_model_failure(&inner, request_id, &thread_id, &turn_id, &token, error);
        }
        Ok((finish_reason, usage)) => {
            let provenance = Provenance::Model {
                driver: driver_name,
                model: model_name,
            };
            let mut content = Vec::new();
            if block_started {
                content.push(ContentBlock::text(text, provenance.clone()));
            }
            let mut specs = Vec::new();
            for (_, accumulated) in tool_calls {
                let call_id = inner.next_tool_call_id();
                let name = accumulated.name.unwrap_or_default();
                let input_value: Value = if accumulated.arguments.trim().is_empty() {
                    json!({})
                } else {
                    serde_json::from_str::<Value>(&accumulated.arguments)
                        .unwrap_or_else(|_| Value::String(accumulated.arguments.clone()))
                };
                let input_text =
                    serde_json::to_string(&input_value).unwrap_or_else(|_| "{}".to_owned());
                content.push(ContentBlock::tool_call(
                    call_id.clone(),
                    name.clone(),
                    input_text,
                    provenance.clone(),
                ));
                specs.push(ToolCallStartSpec {
                    call_id,
                    provider_call_id: accumulated.provider_call_id,
                    tool_name: name,
                    input: input_value,
                    idempotency_key: String::new(),
                    attempt: 1,
                });
            }
            for spec in &mut specs {
                if spec.idempotency_key.is_empty() {
                    spec.idempotency_key = spec.call_id.to_string();
                }
            }
            handle_model_success(
                &inner,
                request_id,
                &thread_id,
                &turn_id,
                &token,
                finish_reason,
                usage,
                content,
                specs,
                &reply_message_id,
            );
        }
    }
}

fn handle_model_worker_panic(
    inner: &Arc<Inner>,
    request_id: RequestId,
    thread_id: ThreadId,
    turn_id: TurnId,
) {
    let mut state = lock(&inner.state);
    state.model_leases.remove(&request_id);
    if let Some(meta) = state.turn_metas.get(&turn_id).cloned() {
        if meta.model_requested_seq.is_some() {
            let failure = ErrorInfo::non_retryable(
                "model_driver_panic",
                "model driver panicked while processing the request",
            );
            let now = inner.now();
            finish_terminal_failure(
                inner, &mut state, request_id, &thread_id, &turn_id, &meta, &failure, now,
            );
            return;
        }
        state.turn_metas.remove(&turn_id);
    }
    let _ =
        inner.scheduler_exec(move |scheduler| scheduler.complete_model_fatal_failure(request_id));
}

fn handle_tool_worker_panic(inner: &Arc<Inner>, task: ToolTask) {
    let mut state = lock(&inner.state);
    state.tool_leases.remove(&task.call_id);
    let existing = inner.storage.get_tool_call(&task.call_id);
    if !matches!(existing, Ok(Some(record)) if record.status == ToolCallStatus::Started) {
        return;
    }
    let now = inner.now();
    let plan = plan_step_checkpoint(&state, &task.thread_id, std::slice::from_ref(&task.call_id));
    let result_message = make_tool_result_message(
        inner,
        &task.thread_id,
        &task.tool_name,
        &task.call_id,
        "tool execution panicked",
        true,
        now,
    );
    let failed = inner.storage.fail_tool_call(FailToolCall {
        call_id: task.call_id.clone(),
        error: ErrorInfo::non_retryable("tool_execution_failed", "tool execution panicked"),
        result_message,
        checkpoint: plan.checkpoint(),
        created_at: now,
    });
    if failed.is_err() {
        return;
    }
    plan.apply(&mut state);
    let thread = task.thread_id.clone();
    let call = task.call_id.as_str().to_owned();
    let now_ms = now.as_unix_millis();
    let _ =
        inner.scheduler_exec(move |scheduler| scheduler.finish_tool_call(&thread, &call, now_ms));
    let _ = activate_thread_locked(inner, &mut state, &task.thread_id, false, None);
}

fn accumulate_tool_call_delta(
    accumulators: &mut BTreeMap<u32, ToolCallAccumulator>,
    delta: ToolCallDelta,
) {
    let entry = accumulators.entry(delta.index).or_default();
    if entry.provider_call_id.is_none() {
        entry.provider_call_id = delta.call_id;
    }
    if entry.name.is_none() {
        entry.name = delta.name;
    }
    entry.arguments.push_str(&delta.arguments_delta);
}

#[allow(clippy::too_many_arguments)]
fn handle_model_success(
    inner: &Arc<Inner>,
    request_id: RequestId,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    token: &CancellationToken,
    finish_reason: FinishReason,
    usage: Option<Value>,
    content: Vec<ContentBlock>,
    specs: Vec<ToolCallStartSpec>,
    reply_message_id: &MessageId,
) {
    let mut state = lock(&inner.state);
    if token.is_cancelled() {
        release_cancelled_model(inner, &mut state, request_id, turn_id);
        return;
    }
    let Some(meta) = state.turn_metas.get(turn_id).cloned() else {
        release_cancelled_model(inner, &mut state, request_id, turn_id);
        return;
    };
    if meta.model_requested_seq.is_none() {
        release_cancelled_model(inner, &mut state, request_id, turn_id);
        return;
    }
    let now = inner.now();
    let reply = Message::new(
        reply_message_id.clone(),
        thread_id.clone(),
        MessageSource::Model,
        content,
        false,
        reply_message_id.as_str().to_owned(),
        now,
    );
    let tool_ids: Vec<ToolCallId> = specs.iter().map(|spec| spec.call_id.clone()).collect();
    let continuation_meta = if tool_ids.is_empty() {
        None
    } else {
        let next_turn = inner.next_turn_id();
        let next_reply = inner.next_message_id();
        Some((
            next_turn.clone(),
            next_reply.clone(),
            TurnMeta {
                thread_id: thread_id.clone(),
                trigger_message_id: meta.trigger_message_id.clone(),
                reply_message_id: next_reply,
                consumed_message_ids: Vec::new(),
                delivery: DeliveryModeKind::Continuation,
                fixed_trigger: true,
                prepared: false,
                model_requested_seq: None,
            },
        ))
    };
    let commit = inner.storage.commit_model_response(ModelResponseCommit {
        thread_id: thread_id.clone(),
        turn_id: turn_id.clone(),
        reply: reply.clone(),
        finish_reason,
        usage: usage.clone(),
        tool_calls: specs.clone(),
        consumed_message_ids: meta.consumed_message_ids.clone(),
        created_at: now,
    });
    let commit = match commit {
        Ok(commit) => commit,
        Err(_) => {
            release_cancelled_model(inner, &mut state, request_id, turn_id);
            return;
        }
    };
    inner.emit(
        thread_id.clone(),
        commit.model_responded.seq,
        TurnEvent::Completed {
            turn_id: turn_id.clone(),
            reply_message_id: reply_message_id.clone(),
            message: reply.clone(),
            finish_reason,
            usage,
        },
    );
    if tool_ids.is_empty() {
        let rid = request_id;
        let now_ms = inner.now_ms();
        let completion = match inner.scheduler_exec(move |scheduler| {
            scheduler.complete_model_success(rid, ModelCompletion::Finished, now_ms)
        }) {
            Ok(outcome) => outcome,
            Err(_) => {
                state.model_leases.remove(&request_id);
                state.turn_metas.remove(turn_id);
                return;
            }
        };
        state.model_leases.remove(&request_id);
        state.turn_metas.remove(turn_id);
        if state.subagent_jobs.contains_key(thread_id) {
            let output = reply
                .content()
                .iter()
                .filter_map(ContentBlock::text_content)
                .collect::<String>();
            on_child_turn_finished(
                inner,
                &mut state,
                thread_id,
                ChildTurnEnd::Completed { output },
            );
        } else {
            let _ = activate_thread_locked(inner, &mut state, thread_id, false, None);
        }
        let _ = completion;
        return;
    }
    let (next_turn, next_reply, next_meta) = continuation_meta.expect("tool ids non-empty");
    state.turn_metas.insert(next_turn.clone(), next_meta);
    state.step_states.insert(
        thread_id.clone(),
        StepState {
            turn_id: turn_id.clone(),
            reply_message_id: reply_message_id.clone(),
            consumed_message_ids: meta.consumed_message_ids.clone(),
            pending: tool_ids.iter().cloned().collect(),
        },
    );
    let continuation = TurnRequest {
        turn_id: next_turn,
        driver: inner.driver.driver_name().to_owned(),
        model: inner.driver.model_name().to_owned(),
    };
    let completion_tools: Vec<String> = tool_ids.iter().map(ToString::to_string).collect();
    let rid = request_id;
    let now_ms = inner.now_ms();
    let completion = inner.scheduler_exec(move |scheduler| {
        scheduler.complete_model_success(
            rid,
            ModelCompletion::ToolCalls {
                continuation,
                tool_calls: completion_tools,
            },
            now_ms,
        )
    });
    state.model_leases.remove(&request_id);
    state.turn_metas.remove(turn_id);
    if completion.is_err() {
        return;
    }
    let _ = next_reply;
    let mut tasks: Vec<(ToolTask, CancellationToken)> = Vec::with_capacity(specs.len());
    for spec in &specs {
        let worker_token = CancellationToken::new();
        let task = ToolTask {
            call_id: spec.call_id.clone(),
            thread_id: thread_id.clone(),
            tool_name: spec.tool_name.clone(),
            input: spec.input.clone(),
            turn_id: turn_id.clone(),
            reply_message_id: reply_message_id.clone(),
        };
        state.tool_leases.insert(
            spec.call_id.clone(),
            WorkLease {
                thread_id: thread_id.clone(),
                cancellation: worker_token.clone(),
            },
        );
        tasks.push((task, worker_token));
    }
    drop(state);
    for (task, worker_token) in tasks {
        let inner_clone = Arc::clone(inner);
        let call_id = task.call_id.clone();
        let thread_id_worker = task.thread_id.clone();
        let panic_task = task.clone();
        inner.spawn_worker(format!("agos-tool-{call_id}"), move || {
            let worker_inner = Arc::clone(&inner_clone);
            let panic_inner = Arc::clone(&inner_clone);
            let panic_task_clone = panic_task.clone();
            let outcome = catch_unwind(AssertUnwindSafe(move || {
                run_tool_task(worker_inner, panic_task, worker_token, thread_id_worker);
            }));
            if outcome.is_err() {
                handle_tool_worker_panic(&panic_inner, panic_task_clone);
            }
        });
    }
}

fn handle_model_failure(
    inner: &Arc<Inner>,
    request_id: RequestId,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    token: &CancellationToken,
    error: ModelError,
) {
    let mut state = lock(&inner.state);
    if token.is_cancelled() {
        release_cancelled_model(inner, &mut state, request_id, turn_id);
        return;
    }
    let Some(meta) = state.turn_metas.get(turn_id).cloned() else {
        release_cancelled_model(inner, &mut state, request_id, turn_id);
        return;
    };
    let retryable = error.kind() != ModelErrorKind::Cancelled
        && error.retryable() == Some(true)
        && error.agos_code() != Some("cancelled");
    let agos_code = error
        .agos_code()
        .map(str::to_owned)
        .unwrap_or_else(|| error.kind().to_string());
    let now = inner.now();
    if retryable {
        let report = RetryFailureReport {
            error: RetryErrorInfo {
                agos_code: agos_code.clone(),
                message: error.message().to_owned(),
            },
            retry_after_ms: None,
            is_timeout: error.is_timeout(),
        };
        let rid = request_id;
        let now_ms = now.as_unix_millis();
        let outcome = match inner.scheduler_exec(move |scheduler| {
            scheduler.report_model_retryable_failure(rid, report, now_ms)
        }) {
            Ok(outcome) => outcome,
            Err(_) => {
                state.model_leases.remove(&request_id);
                state.turn_metas.remove(turn_id);
                return;
            }
        };
        match outcome {
            RetryFailureOutcome::Scheduled { .. } => {
                state.model_leases.remove(&request_id);
                return;
            }
            RetryFailureOutcome::Ignored { .. } => {
                state.model_leases.remove(&request_id);
                state.turn_metas.remove(turn_id);
                return;
            }
            RetryFailureOutcome::Exhausted {
                attempt_count,
                last_error,
                ..
            } => {
                let message = format!(
                    "Retry attempts exhausted after {attempt_count} attempts: {}: {}",
                    last_error.agos_code, last_error.message
                );
                let failure = ErrorInfo::non_retryable("retry_exhausted", message);
                finish_terminal_failure(
                    inner, &mut state, request_id, thread_id, turn_id, &meta, &failure, now,
                );
                return;
            }
        }
    }
    let failure = ErrorInfo::non_retryable(agos_code, error.message().to_owned());
    finish_terminal_failure(
        inner, &mut state, request_id, thread_id, turn_id, &meta, &failure, now,
    );
}

#[allow(clippy::too_many_arguments)]
fn finish_terminal_failure(
    inner: &Arc<Inner>,
    state: &mut RuntimeState,
    request_id: RequestId,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    meta: &TurnMeta,
    failure: &ErrorInfo,
    now: Timestamp,
) {
    let event = inner.storage.record_model_failed(ModelFailedRecord {
        thread_id: thread_id.clone(),
        turn_id: turn_id.clone(),
        trigger_message_id: meta.trigger_message_id.clone(),
        reply_message_id: meta.reply_message_id.clone(),
        error: ModelFailedError {
            agos_code: failure.agos_code.clone(),
            message: failure.message.clone(),
            retryable: false,
        },
        created_at: now,
    });
    let rid = request_id;
    let outcome =
        inner.scheduler_exec(move |scheduler| scheduler.complete_model_fatal_failure(rid));
    state.model_leases.remove(&request_id);
    state.turn_metas.remove(turn_id);
    let Ok(event) = event else {
        return;
    };
    inner.emit(
        thread_id.clone(),
        event.seq,
        TurnEvent::Failed {
            turn_id: turn_id.clone(),
            error: TurnFailure {
                agos_code: failure.agos_code.clone(),
                message: failure.message.clone(),
                retryable: false,
            },
        },
    );
    let _ = outcome;
    if state.subagent_jobs.contains_key(thread_id) {
        on_child_turn_finished(
            inner,
            state,
            thread_id,
            ChildTurnEnd::Failed {
                error: failure.clone(),
            },
        );
    } else {
        let _ = activate_thread_locked(inner, state, thread_id, false, None);
    }
}

enum ToolRunOutcome {
    Ok { result: Value, content: String },
    ToolError { error: ErrorInfo, content: String },
    ExecutionFailed { error: ErrorInfo, content: String },
}

#[derive(Clone)]
struct JobToolSpec {
    call_id: ToolCallId,
    status: ToolCompletionStatus,
    result: Option<Value>,
    error: Option<ErrorInfo>,
    content: String,
}

fn make_tool_result_message(
    inner: &Inner,
    thread_id: &ThreadId,
    tool_name: &str,
    call_id: &ToolCallId,
    content: &str,
    is_error: bool,
    created_at: Timestamp,
) -> Message {
    let id = inner.next_message_id();
    Message::new(
        id,
        thread_id.clone(),
        MessageSource::Tool {
            name: tool_name.to_owned(),
        },
        vec![ContentBlock::tool_result(
            call_id.clone(),
            content,
            is_error,
            Provenance::Tool {
                name: tool_name.to_owned(),
            },
        )],
        false,
        call_id.as_str().to_owned(),
        created_at,
    )
}

fn commit_tool_outcome_locked(
    inner: &Inner,
    state: &mut RuntimeState,
    task: &ToolTask,
    outcome: ToolRunOutcome,
    now: Timestamp,
) {
    let existing = match inner.storage.get_tool_call(&task.call_id) {
        Ok(Some(record)) if record.status == ToolCallStatus::Started => record,
        _ => return,
    };
    let _ = existing;
    let plan = plan_step_checkpoint(state, &task.thread_id, std::slice::from_ref(&task.call_id));
    let checkpoint = plan.checkpoint();
    let duration_ms = now.as_unix_millis().saturating_sub(
        inner
            .storage
            .get_tool_call(&task.call_id)
            .ok()
            .flatten()
            .map_or(now.as_unix_millis(), |record| {
                record.started_at.as_unix_millis()
            }),
    );
    let committed = match outcome {
        ToolRunOutcome::Ok { result, content } => {
            let result_message = make_tool_result_message(
                inner,
                &task.thread_id,
                &task.tool_name,
                &task.call_id,
                &content,
                false,
                now,
            );
            inner.storage.complete_tool_call(CompleteToolCall {
                call_id: task.call_id.clone(),
                status: ToolCompletionStatus::Ok,
                result: Some(result),
                error: None,
                duration_ms,
                result_message,
                checkpoint,
                created_at: now,
            })
        }
        ToolRunOutcome::ToolError { error, content } => {
            let result_message = make_tool_result_message(
                inner,
                &task.thread_id,
                &task.tool_name,
                &task.call_id,
                &content,
                true,
                now,
            );
            inner.storage.complete_tool_call(CompleteToolCall {
                call_id: task.call_id.clone(),
                status: ToolCompletionStatus::Error,
                result: None,
                error: Some(error),
                duration_ms,
                result_message,
                checkpoint,
                created_at: now,
            })
        }
        ToolRunOutcome::ExecutionFailed { error, content } => {
            let result_message = make_tool_result_message(
                inner,
                &task.thread_id,
                &task.tool_name,
                &task.call_id,
                &content,
                true,
                now,
            );
            inner.storage.fail_tool_call(FailToolCall {
                call_id: task.call_id.clone(),
                error,
                result_message,
                checkpoint,
                created_at: now,
            })
        }
    };
    if committed.is_err() {
        return;
    }
    plan.apply(state);
    let thread_id = task.thread_id.clone();
    let call = task.call_id.as_str().to_owned();
    let now_ms = now.as_unix_millis();
    let _ = inner
        .scheduler_exec(move |scheduler| scheduler.finish_tool_call(&thread_id, &call, now_ms));
}

fn run_tool_task(inner: Arc<Inner>, task: ToolTask, token: CancellationToken, thread_id: ThreadId) {
    if token.is_cancelled() {
        let mut state = lock(&inner.state);
        state.tool_leases.remove(&task.call_id);
        return;
    }
    match task.tool_name.as_str() {
        FAKE_ECHO | LOOKUP => {
            let outcome = run_fake_lookup_or_echo(&task.tool_name, &task.input);
            finish_immediate_tool(&inner, task, token, outcome);
        }
        FAKE_GATE => {
            let outcome = run_fake_gate(&inner, &task, &token);
            finish_immediate_tool(&inner, task, token, outcome);
        }
        WAIT_TOOL => {
            handle_wait_tool(&inner, task, &token);
        }
        FAKE_SHELL => {
            handle_fake_shell(inner, task, token);
        }
        FAKE_SUBAGENT => {
            handle_fake_subagent(&inner, task, &token);
        }
        other => {
            let message = format!("unknown tool: {other}");
            let outcome = ToolRunOutcome::ToolError {
                error: ErrorInfo::non_retryable("unknown_tool", message.clone()),
                content: message,
            };
            finish_immediate_tool(&inner, task, token, outcome);
        }
    }
    let _ = thread_id;
}

fn finish_immediate_tool(
    inner: &Inner,
    task: ToolTask,
    token: CancellationToken,
    outcome: ToolRunOutcome,
) {
    let mut state = lock(&inner.state);
    state.tool_leases.remove(&task.call_id);
    if token.is_cancelled() || inner.shutdown.load(Ordering::SeqCst) {
        return;
    }
    let now = inner.now();
    commit_tool_outcome_locked(inner, &mut state, &task, outcome, now);
}

fn truncate_output(input: &Value, output: String) -> (String, bool, usize) {
    let limit = input
        .get("max_output")
        .or_else(|| input.get("truncate_to"))
        .and_then(Value::as_u64)
        .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
        .unwrap_or(DEFAULT_ECHO_TRUNCATE);
    let length = output.chars().count();
    if length <= limit {
        return (output, false, length);
    }
    let mut truncated: String = output.chars().take(limit).collect();
    truncated.push_str("\n[output truncated]");
    (truncated, true, length)
}

fn run_fake_lookup_or_echo(tool_name: &str, input: &Value) -> ToolRunOutcome {
    let Some(object) = input.as_object() else {
        let message = format!("{tool_name} input must be a JSON object");
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("invalid_arguments", message.clone()),
            content: message,
        };
    };
    let text = if tool_name == FAKE_ECHO {
        match object.get("text").and_then(Value::as_str) {
            Some(text) => text.to_owned(),
            None => {
                let message = "fake_echo requires a string text argument".to_owned();
                return ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable("invalid_arguments", message.clone()),
                    content: message,
                };
            }
        }
    } else {
        match object.get("key").and_then(Value::as_str) {
            Some(key) => format!("value:{key}"),
            None => {
                let message = "lookup requires a string key argument".to_owned();
                return ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable("invalid_arguments", message.clone()),
                    content: message,
                };
            }
        }
    };
    if tool_name == LOOKUP
        && object
            .get("key")
            .and_then(Value::as_str)
            .is_some_and(|key| key.contains("missing"))
    {
        let message = "lookup key not found".to_owned();
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("not_found", message.clone()),
            content: message,
        };
    }
    if object.get("execution_error").and_then(Value::as_bool) == Some(true)
        || object.get("crash").and_then(Value::as_bool) == Some(true)
        || object.get("panic").and_then(Value::as_bool) == Some(true)
    {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("tool execution failed")
            .to_owned();
        return ToolRunOutcome::ExecutionFailed {
            error: ErrorInfo::non_retryable("tool_execution_failed", message.clone()),
            content: message,
        };
    }
    if let Some(error_flag) = object.get("error")
        && error_flag != &Value::Bool(false)
    {
        let message = error_flag
            .as_str()
            .map(str::to_owned)
            .or_else(|| {
                object
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| format!("{tool_name} tool error"));
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("tool_error", message.clone()),
            content: message,
        };
    }
    if object.get("fail").and_then(Value::as_bool) == Some(true) {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("tool failed")
            .to_owned();
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("tool_error", message.clone()),
            content: message,
        };
    }
    let (content, truncated, original_length) = truncate_output(input, text);
    let result_content = content.clone();
    ToolRunOutcome::Ok {
        result: json!({
            "output": content,
            "content": result_content,
            "truncated": truncated,
            "metadata": {
                "truncated": truncated,
                "original_length": original_length,
            },
        }),
        content,
    }
}

fn run_fake_gate(inner: &Inner, task: &ToolTask, token: &CancellationToken) -> ToolRunOutcome {
    let Some(object) = task.input.as_object() else {
        let message = "fake_gate input must be a JSON object".to_owned();
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("invalid_arguments", message.clone()),
            content: message,
        };
    };
    let gate_id = object
        .get("gate_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| task.call_id.to_string());
    if object.get("execution_error").and_then(Value::as_bool) == Some(true)
        || object.get("crash").and_then(Value::as_bool) == Some(true)
    {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("gate execution failed")
            .to_owned();
        return ToolRunOutcome::ExecutionFailed {
            error: ErrorInfo::non_retryable("tool_execution_failed", message.clone()),
            content: message,
        };
    }
    if object.get("fail").and_then(Value::as_bool) == Some(true) {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("gate failed")
            .to_owned();
        return ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("tool_error", message.clone()),
            content: message,
        };
    }
    if object.get("open").and_then(Value::as_bool) != Some(true) {
        let gate = inner.fake_tools.gate(&gate_id);
        match wait_gate(&gate, token) {
            GateWait::Cancelled => {
                return ToolRunOutcome::ExecutionFailed {
                    error: ErrorInfo::non_retryable("cancelled", "gate cancelled"),
                    content: "gate cancelled".to_owned(),
                };
            }
            GateWait::Failed(message) => {
                return ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable("tool_error", message.clone()),
                    content: message,
                };
            }
            GateWait::Released => {}
        }
    }
    let content = format!("gate {gate_id} released");
    ToolRunOutcome::Ok {
        result: json!({"output": content, "gate_id": gate_id}),
        content,
    }
}

fn finish_tool_error(
    inner: &Inner,
    task: &ToolTask,
    token: &CancellationToken,
    code: &str,
    message: String,
) {
    if token.is_cancelled() {
        let mut state = lock(&inner.state);
        state.tool_leases.remove(&task.call_id);
        return;
    }
    let outcome = ToolRunOutcome::ToolError {
        error: ErrorInfo::non_retryable(code, message.clone()),
        content: message,
    };
    let mut state = lock(&inner.state);
    state.tool_leases.remove(&task.call_id);
    let now = inner.now();
    commit_tool_outcome_locked(inner, &mut state, task, outcome, now);
}

#[allow(clippy::too_many_arguments)]
fn wait_completion_from_job(
    inner: &Inner,
    thread_id: &ThreadId,
    call_id: &ToolCallId,
    status: agos_domain::JobStatus,
    result_value: Option<Value>,
    output: Option<String>,
    error: Option<ErrorInfo>,
    started_ms: u64,
    now: Timestamp,
) -> WaitToolCompletion {
    use agos_domain::JobStatus;
    let now_ms = now.as_unix_millis();
    let duration_ms = now_ms.saturating_sub(started_ms);
    match status {
        JobStatus::Completed => {
            let content = output.unwrap_or_else(|| {
                result_value
                    .as_ref()
                    .and_then(|value| value.get("output"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| {
                        result_value
                            .as_ref()
                            .map(Value::to_string)
                            .unwrap_or_default()
                    })
            });
            let result = result_value.or_else(|| {
                Some(json!({
                    "status": "completed",
                    "output": content,
                    "truncated": false,
                }))
            });
            let result_message = make_tool_result_message(
                inner, thread_id, WAIT_TOOL, call_id, &content, false, now,
            );
            WaitToolCompletion {
                call_id: call_id.clone(),
                status: ToolCompletionStatus::Ok,
                result,
                error: None,
                duration_ms,
                result_message,
            }
        }
        JobStatus::Error | JobStatus::Cancelled | JobStatus::Running => {
            let error = error.unwrap_or_else(|| {
                ErrorInfo::non_retryable(
                    if status == JobStatus::Cancelled {
                        "cancelled"
                    } else {
                        "job_error"
                    },
                    if status == JobStatus::Cancelled {
                        "Job cancelled"
                    } else {
                        "Job failed"
                    },
                )
            });
            let content = error.message.clone();
            let result_message =
                make_tool_result_message(inner, thread_id, WAIT_TOOL, call_id, &content, true, now);
            WaitToolCompletion {
                call_id: call_id.clone(),
                status: ToolCompletionStatus::Error,
                result: None,
                error: Some(error),
                duration_ms,
                result_message,
            }
        }
    }
}

fn complete_wait_terminal_locked(
    inner: &Inner,
    state: &mut RuntimeState,
    task: &ToolTask,
    job: &BackgroundJobRecord,
    wait_entry: Option<WaitEntry>,
    now: Timestamp,
) {
    let plan = plan_step_checkpoint(state, &task.thread_id, std::slice::from_ref(&task.call_id));
    let started_ms = wait_entry
        .as_ref()
        .map_or(job.started_at.as_unix_millis(), |entry| entry.started_ms);
    let result_value = job.result().ok().flatten();
    let output = job.output().ok().flatten();
    let error = job.error().ok().flatten();
    let completion = wait_completion_from_job(
        inner,
        &job.thread_id,
        &task.call_id,
        job.status,
        result_value,
        output,
        error,
        started_ms,
        now,
    );
    let request = ConsumeWaitResultRequest {
        thread_id: job.thread_id.clone(),
        job_id: job.job_id.clone(),
        wait_completions: vec![completion],
        checkpoints: plan.checkpoint().into_iter().collect(),
        created_at: now,
    };
    if inner.storage.consume_wait_result(request).is_err() {
        return;
    }
    plan.apply(state);
    if let Some(entry) = wait_entry {
        if let Some(key) = entry.timeout_key {
            inner.timer.cancel(key);
        }
        state.wait_entries.remove(&task.call_id);
    }
    state.tool_leases.remove(&task.call_id);
    let parent = task.thread_id.clone();
    let call = task.call_id.as_str().to_owned();
    let now_ms = now.as_unix_millis();
    let _ =
        inner.scheduler_exec(move |scheduler| scheduler.finish_tool_call(&parent, &call, now_ms));
    let _ = activate_thread_locked(inner, state, &task.thread_id, false, None);
}

fn handle_wait_tool(inner: &Inner, task: ToolTask, token: &CancellationToken) {
    let Some(object) = task.input.as_object() else {
        finish_tool_error(
            inner,
            &task,
            token,
            "invalid_arguments",
            "wait requires a JSON object input".to_owned(),
        );
        return;
    };
    let Some(raw_job_id) = object.get("job_id").and_then(Value::as_str) else {
        finish_tool_error(
            inner,
            &task,
            token,
            "invalid_arguments",
            "wait requires a string job_id".to_owned(),
        );
        return;
    };
    let job_id = match ToolCallId::parse(raw_job_id) {
        Ok(job_id) => job_id,
        Err(_) => {
            finish_tool_error(
                inner,
                &task,
                token,
                "wait_unavailable",
                "wait target is not available".to_owned(),
            );
            return;
        }
    };
    if object.get("background").and_then(Value::as_bool) == Some(true) {
        finish_tool_error(
            inner,
            &task,
            token,
            "invalid_arguments",
            "wait cannot run in the background".to_owned(),
        );
        return;
    }
    let timeout_ms = match object.get("timeout_ms") {
        None => None,
        Some(value) => match value.as_u64() {
            Some(ms) if ms > 0 => Some(ms),
            _ => {
                finish_tool_error(
                    inner,
                    &task,
                    token,
                    "invalid_arguments",
                    "timeout_ms must be a positive integer".to_owned(),
                );
                return;
            }
        },
    };
    let mut state = lock(&inner.state);
    if token.is_cancelled() {
        state.tool_leases.remove(&task.call_id);
        return;
    }
    let job = match inner.storage.wait_target(&task.thread_id, &job_id) {
        Ok(job) => job,
        Err(WaitTargetError::Unavailable) => {
            state.tool_leases.remove(&task.call_id);
            let now = inner.now();
            commit_tool_outcome_locked(
                inner,
                &mut state,
                &task,
                ToolRunOutcome::ToolError {
                    error: ErrorInfo::non_retryable(
                        "wait_unavailable",
                        "wait target is not available",
                    ),
                    content: "wait target is not available".to_owned(),
                },
                now,
            );
            return;
        }
    };
    let now = inner.now();
    if job.status != agos_domain::JobStatus::Running {
        state.tool_leases.remove(&task.call_id);
        complete_wait_terminal_locked(inner, &mut state, &task, &job, None, now);
        return;
    }
    let child = job.child_thread_id.clone();
    if let Some(child_id) = child.as_ref() {
        let parent = task.thread_id.clone();
        let child = child_id.clone();
        let call = task.call_id.to_string();
        let reg = inner
            .scheduler_exec(move |scheduler| scheduler.begin_child_wait(&parent, &child, call));
        match reg {
            Ok(Ok(_)) => {}
            Ok(Err(
                SchedulerError::WaitChildAlreadyFinished { .. }
                | SchedulerError::WaitChildNotActive { .. },
            )) => {}
            Ok(Err(_)) | Err(_) => {
                state.tool_leases.remove(&task.call_id);
                commit_tool_outcome_locked(
                    inner,
                    &mut state,
                    &task,
                    ToolRunOutcome::ToolError {
                        error: ErrorInfo::non_retryable(
                            "wait_unavailable",
                            "wait target is not available",
                        ),
                        content: "wait target is not available".to_owned(),
                    },
                    now,
                );
                return;
            }
        }
    }
    let now_ms = now.as_unix_millis();
    let timeout_key = timeout_ms.map(|ms| {
        let key = TimerKey::Wait(task.call_id.clone());
        inner.timer.add(key.clone(), now_ms.saturating_add(ms));
        key
    });
    state.wait_entries.insert(
        task.call_id.clone(),
        WaitEntry {
            call_id: task.call_id.clone(),
            thread_id: task.thread_id.clone(),
            job_id,
            child_thread_id: child,
            started_ms: now_ms,
            timeout_key,
        },
    );
    state.tool_leases.remove(&task.call_id);
}

fn handle_wait_timeout(inner: Arc<Inner>, call_id: ToolCallId) {
    let mut state = lock(&inner.state);
    let Some(entry) = state.wait_entries.get(&call_id).cloned() else {
        return;
    };
    let now = inner.now();
    let now_ms = now.as_unix_millis();
    let plan = plan_step_checkpoint(&state, &entry.thread_id, std::slice::from_ref(&call_id));
    let timeout_text = format!(
        "Timed out waiting for background job {}. The job is still running in the background.",
        entry.job_id
    );
    let timeout_result = json!({
        "timed_out": true,
        "job_id": entry.job_id.to_string(),
        "status": "running",
        "metadata": {
            "job_id": entry.job_id.to_string(),
            "status": "running",
        },
        "output": timeout_text,
    });
    let result_message = make_tool_result_message(
        &inner,
        &entry.thread_id,
        WAIT_TOOL,
        &call_id,
        &timeout_text,
        false,
        now,
    );
    let duration_ms = now_ms.saturating_sub(entry.started_ms);
    let outcome = inner
        .storage
        .resolve_wait_timeout(ResolveWaitTimeoutRequest {
            thread_id: entry.thread_id.clone(),
            job_id: entry.job_id.clone(),
            wait_completion: WaitToolCompletion {
                call_id: call_id.clone(),
                status: ToolCompletionStatus::Ok,
                result: Some(timeout_result),
                error: None,
                duration_ms,
                result_message,
            },
            checkpoint: plan.checkpoint(),
            created_at: now,
        });
    match outcome {
        Ok(WaitTimeoutOutcome::TimedOut { .. }) => {
            plan.apply(&mut state);
            if let Some(key) = entry.timeout_key {
                inner.timer.cancel(key);
            }
            state.wait_entries.remove(&call_id);
            if let Some(child_id) = entry.child_thread_id.clone() {
                let parent = entry.thread_id.clone();
                let call = call_id.as_str().to_owned();
                let _ = inner.scheduler_exec(move |scheduler| {
                    scheduler.timeout_child_wait(&parent, &child_id, &call)
                });
            }
            let parent = entry.thread_id.clone();
            let call = call_id.as_str().to_owned();
            let _ = inner.scheduler_exec(move |scheduler| {
                scheduler.finish_tool_call(&parent, &call, now_ms)
            });
            state.tool_leases.remove(&call_id);
            let _ = activate_thread_locked(&inner, &mut state, &entry.thread_id, false, None);
        }
        Ok(WaitTimeoutOutcome::Terminal(job)) => {
            let completion = wait_completion_from_job(
                &inner,
                &job.thread_id,
                &call_id,
                job.status,
                job.result().ok().flatten(),
                job.output().ok().flatten(),
                job.error().ok().flatten(),
                entry.started_ms,
                now,
            );
            let request = ConsumeWaitResultRequest {
                thread_id: entry.thread_id.clone(),
                job_id: entry.job_id.clone(),
                wait_completions: vec![completion],
                checkpoints: plan.checkpoint().into_iter().collect(),
                created_at: now,
            };
            if inner.storage.consume_wait_result(request).is_ok() {
                plan.apply(&mut state);
                if let Some(key) = entry.timeout_key {
                    inner.timer.cancel(key);
                }
                state.wait_entries.remove(&call_id);
                if let Some(child_id) = entry.child_thread_id.clone() {
                    let parent = entry.thread_id.clone();
                    let call = call_id.as_str().to_owned();
                    let _ = inner.scheduler_exec(move |scheduler| {
                        scheduler.timeout_child_wait(&parent, &child_id, &call)
                    });
                }
                let parent = entry.thread_id.clone();
                let call = call_id.as_str().to_owned();
                let _ = inner.scheduler_exec(move |scheduler| {
                    scheduler.finish_tool_call(&parent, &call, now_ms)
                });
                state.tool_leases.remove(&call_id);
                let _ = activate_thread_locked(&inner, &mut state, &entry.thread_id, false, None);
            }
        }
        Err(_) => {}
    }
}

#[allow(clippy::too_many_arguments)]
fn complete_job_locked(
    inner: &Inner,
    state: &mut RuntimeState,
    job: &BackgroundJobRecord,
    job_status: agos_domain::JobStatus,
    result_value: Option<Value>,
    output: Option<String>,
    error: Option<ErrorInfo>,
    timeout: Option<bool>,
    origin_foreground: Option<JobToolSpec>,
    now: Timestamp,
) -> bool {
    let now_ms = now.as_unix_millis();
    let wait_entries: Vec<WaitEntry> = state
        .wait_entries
        .values()
        .filter(|entry| entry.job_id == job.job_id)
        .cloned()
        .collect();
    if !wait_entries.is_empty() {
        let mut completions: Vec<(ToolCallId, WaitToolCompletion)> = wait_entries
            .iter()
            .map(|entry| {
                let completion = wait_completion_from_job(
                    inner,
                    &job.thread_id,
                    &entry.call_id,
                    job_status,
                    result_value.clone(),
                    output.clone(),
                    error.clone(),
                    entry.started_ms,
                    now,
                );
                (entry.call_id.clone(), completion)
            })
            .collect();
        if let Some(spec) = origin_foreground.clone() {
            let is_error = spec.status == ToolCompletionStatus::Error;
            let result_message = make_tool_result_message(
                inner,
                &job.thread_id,
                &job.tool_name,
                &spec.call_id,
                &spec.content,
                is_error,
                now,
            );
            let duration_ms = now_ms.saturating_sub(job.started_at.as_unix_millis());
            completions.push((
                spec.call_id.clone(),
                WaitToolCompletion {
                    call_id: spec.call_id.clone(),
                    status: spec.status,
                    result: spec.result,
                    error: spec.error,
                    duration_ms,
                    result_message,
                },
            ));
        }
        completions.sort_by(|a, b| a.0.cmp(&b.0));
        let call_ids: Vec<ToolCallId> = completions.iter().map(|(id, _)| id.clone()).collect();
        let plan = plan_step_checkpoint(state, &job.thread_id, &call_ids);
        let request = JobCompletionRequest {
            job_id: job.job_id.clone(),
            status: job_status,
            result: result_value,
            output,
            error,
            timeout,
            notification_suppressed_by_wait: false,
            wait_completions: completions.into_iter().map(|(_, c)| c).collect(),
            checkpoints: plan.checkpoint().into_iter().collect(),
            created_at: now,
        };
        if inner.storage.complete_job(request).is_err() {
            return false;
        }
        plan.apply(state);
        for entry in &wait_entries {
            if let Some(key) = &entry.timeout_key {
                inner.timer.cancel(key.clone());
            }
            state.wait_entries.remove(&entry.call_id);
        }
        state.tool_leases.remove(&job.job_id);
        for call_id in &call_ids {
            state.tool_leases.remove(call_id);
        }
        for call_id in call_ids {
            let thread = job.thread_id.clone();
            let call = call_id.as_str().to_owned();
            let _ = inner.scheduler_exec(move |scheduler| {
                scheduler.finish_tool_call(&thread, &call, now_ms)
            });
        }
        let _ = activate_thread_locked(inner, state, &job.thread_id, false, None);
        return true;
    }
    if let Some(spec) = origin_foreground {
        let plan = plan_step_checkpoint(state, &job.thread_id, std::slice::from_ref(&spec.call_id));
        let is_error = spec.status == ToolCompletionStatus::Error;
        let result_message = make_tool_result_message(
            inner,
            &job.thread_id,
            &job.tool_name,
            &spec.call_id,
            &spec.content,
            is_error,
            now,
        );
        let duration_ms = now_ms.saturating_sub(job.started_at.as_unix_millis());
        let request = JobCompletionWithOriginRequest {
            job_id: job.job_id.clone(),
            status: job_status,
            result: result_value,
            output,
            error,
            timeout,
            origin: OriginToolCompletion {
                call_id: spec.call_id.clone(),
                status: spec.status,
                result: spec.result,
                error: spec.error,
                duration_ms,
                result_message,
            },
            checkpoint: plan.checkpoint(),
            notification_suppressed_by_wait: false,
            created_at: now,
        };
        if inner
            .storage
            .complete_job_with_origin_tool(request)
            .is_err()
        {
            return false;
        }
        plan.apply(state);
        state.tool_leases.remove(&spec.call_id);
        state.tool_leases.remove(&job.job_id);
        let thread = job.thread_id.clone();
        let call = spec.call_id.as_str().to_owned();
        let _ = inner
            .scheduler_exec(move |scheduler| scheduler.finish_tool_call(&thread, &call, now_ms));
        let _ = activate_thread_locked(inner, state, &job.thread_id, false, None);
        return true;
    }
    let request = JobCompletionRequest {
        job_id: job.job_id.clone(),
        status: job_status,
        result: result_value,
        output,
        error,
        timeout,
        notification_suppressed_by_wait: false,
        wait_completions: Vec::new(),
        checkpoints: Vec::new(),
        created_at: now,
    };
    if inner.storage.complete_job(request).is_err() {
        return false;
    }
    state.tool_leases.remove(&job.job_id);
    let _ = activate_thread_locked(inner, state, &job.thread_id, false, None);
    true
}

#[derive(Clone)]
struct ShellDescriptor {
    job_id: ToolCallId,
    command: String,
    gate_key: String,
    blocking: bool,
    background: bool,
}

enum ShellCompletion {
    Completed {
        output: String,
        timeout: bool,
        truncated: bool,
    },
    Error {
        error: ErrorInfo,
    },
}

fn handle_fake_shell(inner: Arc<Inner>, task: ToolTask, token: CancellationToken) {
    let Some(object) = task.input.as_object() else {
        finish_tool_error(
            &inner,
            &task,
            &token,
            "invalid_arguments",
            "fake_shell requires a JSON object input".to_owned(),
        );
        return;
    };
    let Some(command) = object.get("command").and_then(Value::as_str) else {
        finish_tool_error(
            &inner,
            &task,
            &token,
            "invalid_arguments",
            "fake_shell requires a string command".to_owned(),
        );
        return;
    };
    let background = match object.get("background") {
        None => false,
        Some(value) => match value.as_bool() {
            Some(flag) => flag,
            None => {
                finish_tool_error(
                    &inner,
                    &task,
                    &token,
                    "invalid_arguments",
                    "background must be a boolean".to_owned(),
                );
                return;
            }
        },
    };
    let explicit_timeout = match object.get("timeout") {
        None => None,
        Some(value) => match value.as_u64() {
            Some(ms) => Some(ms),
            None => {
                finish_tool_error(
                    &inner,
                    &task,
                    &token,
                    "invalid_arguments",
                    "timeout must be a non-negative integer".to_owned(),
                );
                return;
            }
        },
    };
    let timeout_ms = match explicit_timeout {
        Some(0) => None,
        Some(ms) => Some(ms),
        None if background => None,
        None => Some(DEFAULT_FOREGROUND_SHELL_TIMEOUT_MS),
    };
    let gate_key = object
        .get("gate_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| task.call_id.to_string());
    let lower = command.to_ascii_lowercase();
    let blocking = object.get("block").and_then(Value::as_bool) == Some(true)
        || lower.starts_with("sleep")
        || lower.starts_with("block")
        || lower.starts_with("hold")
        || lower.starts_with("wait")
        || lower.starts_with("slow")
        || lower.starts_with("job")
        || lower.contains("sleep");
    let descriptor = ShellDescriptor {
        job_id: task.call_id.clone(),
        command: command.to_owned(),
        gate_key,
        blocking,
        background,
    };
    let mut state = lock(&inner.state);
    if token.is_cancelled() {
        state.tool_leases.remove(&task.call_id);
        return;
    }
    let existing = inner.storage.get_tool_call(&task.call_id);
    let started_at = match existing {
        Ok(Some(record)) if record.status == ToolCallStatus::Started => record.started_at,
        _ => {
            state.tool_leases.remove(&task.call_id);
            return;
        }
    };
    let now = inner.now();
    let now_ms = now.as_unix_millis();
    let notification_id = if background {
        Some(inner.next_message_id())
    } else {
        None
    };
    let description = task
        .input
        .get("description")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let job_record = JobStartRecord {
        thread_id: task.thread_id.clone(),
        job_id: task.call_id.clone(),
        call_id: task.call_id.clone(),
        turn_id: task.turn_id.clone(),
        reply_message_id: task.reply_message_id.clone(),
        tool_name: FAKE_SHELL.to_owned(),
        job_type: agos_domain::JobType::Shell,
        description,
        input: task.input.clone(),
        background,
        notification_id,
        child_thread_id: None,
        created_at: now,
    };
    if background {
        let output = format!(
            "Command moved to the background (shell ID: {})",
            task.call_id
        );
        let result = json!({
            "status": "running",
            "output": output,
            "truncated": false,
            "shellID": task.call_id.to_string(),
        });
        let plan =
            plan_step_checkpoint(&state, &task.thread_id, std::slice::from_ref(&task.call_id));
        let result_message = make_tool_result_message(
            &inner,
            &task.thread_id,
            &task.tool_name,
            &task.call_id,
            &output,
            false,
            now,
        );
        let completion = CompleteToolCall {
            call_id: task.call_id.clone(),
            status: ToolCompletionStatus::Ok,
            result: Some(result),
            error: None,
            duration_ms: now_ms.saturating_sub(started_at.as_unix_millis()),
            result_message,
            checkpoint: plan.checkpoint(),
            created_at: now,
        };
        let started = inner.storage.start_background_job_with_completion(
            BackgroundJobStartWithCompletionRequest {
                job: job_record,
                completion,
            },
        );
        if let Err(error) = started {
            state.tool_leases.remove(&task.call_id);
            let message = format!("failed to start background shell job: {error}");
            commit_tool_outcome_locked(
                &inner,
                &mut state,
                &task,
                ToolRunOutcome::ExecutionFailed {
                    error: ErrorInfo::non_retryable("tool_execution_failed", message.clone()),
                    content: message,
                },
                now,
            );
            return;
        }
        plan.apply(&mut state);
        if let Some(ms) = timeout_ms {
            state
                .shell_timeouts
                .insert(task.call_id.clone(), ShellTimeoutInfo { timeout_ms: ms });
            inner.timer.add(
                TimerKey::ShellTimeout(task.call_id.clone()),
                now_ms.saturating_add(ms),
            );
        }
        let thread_id = task.thread_id.clone();
        let call_id = task.call_id.as_str().to_owned();
        let _ = inner.scheduler_exec(move |scheduler| {
            scheduler.finish_tool_call(&thread_id, &call_id, now_ms)
        });
        drop(state);
        let inner_clone = Arc::clone(&inner);
        let call_id = task.call_id.clone();
        inner.spawn_worker(format!("agos-shell-job-{call_id}"), move || {
            run_shell_job(inner_clone, task, descriptor, token);
        });
        return;
    }
    let started = inner.storage.start_job(job_record);
    if let Err(error) = started {
        state.tool_leases.remove(&task.call_id);
        let message = format!("failed to start shell job: {error}");
        commit_tool_outcome_locked(
            &inner,
            &mut state,
            &task,
            ToolRunOutcome::ExecutionFailed {
                error: ErrorInfo::non_retryable("tool_execution_failed", message.clone()),
                content: message,
            },
            now,
        );
        return;
    }
    if let Some(ms) = timeout_ms {
        state
            .shell_timeouts
            .insert(task.call_id.clone(), ShellTimeoutInfo { timeout_ms: ms });
        inner.timer.add(
            TimerKey::ShellTimeout(task.call_id.clone()),
            now_ms.saturating_add(ms),
        );
    }
    drop(state);
    run_shell_job(Arc::clone(&inner), task, descriptor, token);
}

fn run_shell_job(
    inner: Arc<Inner>,
    task: ToolTask,
    descriptor: ShellDescriptor,
    token: CancellationToken,
) {
    let completion = if descriptor.blocking {
        let gate = inner.fake_tools.gate(&descriptor.gate_key);
        match wait_gate(&gate, &token) {
            GateWait::Cancelled => {
                let mut state = lock(&inner.state);
                state.tool_leases.remove(&task.call_id);
                return;
            }
            GateWait::Failed(message) => ShellCompletion::Error {
                error: ErrorInfo::non_retryable("shell_failed", message),
            },
            GateWait::Released => {
                let (output, truncated, _) =
                    truncate_output(&task.input, format!("{} completed", descriptor.command));
                ShellCompletion::Completed {
                    output,
                    timeout: false,
                    truncated,
                }
            }
        }
    } else if descriptor.command.trim() == "false"
        || descriptor.command.starts_with("fail")
        || task.input.get("fail").and_then(Value::as_bool) == Some(true)
    {
        ShellCompletion::Error {
            error: ErrorInfo::non_retryable(
                "shell_failed",
                format!("command failed: {}", descriptor.command),
            ),
        }
    } else if task.input.get("crash").and_then(Value::as_bool) == Some(true)
        || task.input.get("execution_error").and_then(Value::as_bool) == Some(true)
    {
        ShellCompletion::Error {
            error: ErrorInfo::non_retryable("tool_execution_failed", "shell execution failed"),
        }
    } else {
        let raw_output = if let Some(rest) = descriptor.command.strip_prefix("echo ") {
            rest.to_owned()
        } else if descriptor.command.trim() == "true" {
            String::new()
        } else {
            descriptor.command.clone()
        };
        let (output, truncated, _) = truncate_output(&task.input, raw_output);
        ShellCompletion::Completed {
            output,
            timeout: false,
            truncated,
        }
    };
    if token.is_cancelled() {
        let mut state = lock(&inner.state);
        state.tool_leases.remove(&task.call_id);
        return;
    }
    complete_shell_job_result(&inner, &task, descriptor, completion);
}

fn complete_shell_job_result(
    inner: &Inner,
    task: &ToolTask,
    descriptor: ShellDescriptor,
    completion: ShellCompletion,
) {
    let mut state = lock(&inner.state);
    let now = inner.now();
    let Some(job) = inner
        .storage
        .get_background_job(&descriptor.job_id)
        .ok()
        .flatten()
    else {
        state.tool_leases.remove(&task.call_id);
        return;
    };
    if job.status != agos_domain::JobStatus::Running {
        state.tool_leases.remove(&task.call_id);
        return;
    }
    state.shell_timeouts.remove(&descriptor.job_id);
    inner
        .timer
        .cancel(TimerKey::ShellTimeout(descriptor.job_id.clone()));
    let _ = descriptor.background;
    let (job_status, result_value, output, error, timeout, origin_spec) = match completion {
        ShellCompletion::Completed {
            output,
            timeout,
            truncated,
        } => {
            let mut result = serde_json::Map::new();
            result.insert("status".to_owned(), json!("completed"));
            result.insert("output".to_owned(), json!(output));
            result.insert("truncated".to_owned(), json!(truncated));
            result.insert("shellID".to_owned(), json!(descriptor.job_id.to_string()));
            if timeout {
                result.insert("timeout".to_owned(), json!(true));
            } else {
                result.insert("exit".to_owned(), json!(0));
            }
            let result_value = Value::Object(result);
            let origin = if !job.background {
                Some(JobToolSpec {
                    call_id: job.call_id.clone(),
                    status: ToolCompletionStatus::Ok,
                    result: Some(result_value.clone()),
                    error: None,
                    content: output.clone(),
                })
            } else {
                None
            };
            (
                agos_domain::JobStatus::Completed,
                Some(result_value),
                Some(output),
                None,
                if timeout { Some(true) } else { None },
                origin,
            )
        }
        ShellCompletion::Error { error } => {
            let origin = if !job.background {
                Some(JobToolSpec {
                    call_id: job.call_id.clone(),
                    status: ToolCompletionStatus::Error,
                    result: None,
                    error: Some(error.clone()),
                    content: error.message.clone(),
                })
            } else {
                None
            };
            (
                agos_domain::JobStatus::Error,
                None,
                None,
                Some(error),
                None,
                origin,
            )
        }
    };
    complete_job_locked(
        inner,
        &mut state,
        &job,
        job_status,
        result_value,
        output,
        error,
        timeout,
        origin_spec,
        now,
    );
}

fn handle_shell_timeout(inner: Arc<Inner>, job_id: ToolCallId) {
    let mut state = lock(&inner.state);
    let Some(info) = state.shell_timeouts.remove(&job_id) else {
        return;
    };
    let Some(job) = inner.storage.get_background_job(&job_id).ok().flatten() else {
        return;
    };
    if job.status != agos_domain::JobStatus::Running {
        return;
    }
    if let Some(lease) = state.tool_leases.get(&job_id) {
        lease.cancellation.cancel();
    }
    let now = inner.now();
    let timeout_text = format!(
        "Timed out before completion\nCommand exceeded timeout of {} ms. Retry with a larger timeout or run in the background.",
        info.timeout_ms
    );
    let result_value = json!({
        "status": "completed",
        "output": timeout_text,
        "truncated": false,
        "timeout": true,
        "shellID": job.job_id.to_string(),
    });
    let origin_spec = if !job.background {
        Some(JobToolSpec {
            call_id: job.call_id.clone(),
            status: ToolCompletionStatus::Ok,
            result: Some(result_value.clone()),
            error: None,
            content: timeout_text.clone(),
        })
    } else {
        None
    };
    inner.timer.cancel(TimerKey::ShellTimeout(job_id.clone()));
    complete_job_locked(
        &inner,
        &mut state,
        &job,
        agos_domain::JobStatus::Completed,
        Some(result_value),
        Some(timeout_text),
        None,
        Some(true),
        origin_spec,
        now,
    );
}

fn commit_subagent_tool_error(
    inner: &Inner,
    state: &mut RuntimeState,
    task: &ToolTask,
    message: String,
) {
    state.tool_leases.remove(&task.call_id);
    let now = inner.now();
    commit_tool_outcome_locked(
        inner,
        state,
        task,
        ToolRunOutcome::ToolError {
            error: ErrorInfo::non_retryable("tool_error", message.clone()),
            content: message,
        },
        now,
    );
}

fn enqueue_child_prompt_locked(
    inner: &Inner,
    state: &mut RuntimeState,
    child_id: &ThreadId,
    parent_id: &ThreadId,
    description: &str,
    prompt: &str,
    now: Timestamp,
) -> Result<(), KernelError> {
    let message_id = inner.next_message_id();
    let metadata = json!({
        "subagent": true,
        "parent_thread_id": parent_id.to_string(),
        "description": description,
    })
    .to_string();
    let item = InboxItem::new(
        message_id.clone(),
        InboxItemType::Synthetic,
        DeliveryMode::Steer,
        true,
        MessageSource::System,
        vec![ContentBlock::text(prompt, Provenance::System)],
        message_id.to_string(),
        Some(metadata),
        now,
    );
    inner.storage.enqueue_inbox(child_id, item)?;
    activate_thread_locked(inner, state, child_id, false, None)?;
    Ok(())
}

fn cleanup_failed_subagent_child_locked(
    inner: &Inner,
    state: &mut RuntimeState,
    child_id: &ThreadId,
    newly_created: bool,
    now: Timestamp,
) {
    if !newly_created {
        return;
    }
    state.subagent_jobs.remove(child_id);
    let mut ids = lock(&inner.ids);
    let outcome = inner.storage.delete_thread(child_id, None, now, &mut **ids);
    drop(ids);
    let Ok(outcome) = outcome else {
        return;
    };
    let child = child_id.clone();
    let _ = inner.scheduler_exec(move |scheduler| {
        scheduler.apply_lifecycle(&child, agos_scheduler::LifecycleOperation::Delete)
    });
    let affected: BTreeSet<ThreadId> = outcome.affected_thread_ids.into_iter().collect();
    cleanup_runtime_for_threads(inner, state, &affected);
    reconcile_cross_boundary_events(inner, state, &affected, &outcome.events, now);
}

fn handle_fake_subagent(inner: &Inner, task: ToolTask, token: &CancellationToken) {
    let Some(object) = task.input.as_object() else {
        finish_tool_error(
            inner,
            &task,
            token,
            "invalid_arguments",
            "fake_subagent requires a JSON object input".to_owned(),
        );
        return;
    };
    let Some(description) = object.get("description").and_then(Value::as_str) else {
        finish_tool_error(
            inner,
            &task,
            token,
            "invalid_arguments",
            "fake_subagent requires a string description".to_owned(),
        );
        return;
    };
    let Some(prompt) = object.get("prompt").and_then(Value::as_str) else {
        finish_tool_error(
            inner,
            &task,
            token,
            "invalid_arguments",
            "fake_subagent requires a string prompt".to_owned(),
        );
        return;
    };
    let background = match object.get("background") {
        None => false,
        Some(value) => match value.as_bool() {
            Some(flag) => flag,
            None => {
                finish_tool_error(
                    inner,
                    &task,
                    token,
                    "invalid_arguments",
                    "background must be a boolean".to_owned(),
                );
                return;
            }
        },
    };
    let fork = match object.get("fork") {
        None => false,
        Some(value) => match value.as_bool() {
            Some(flag) => flag,
            None => {
                finish_tool_error(
                    inner,
                    &task,
                    token,
                    "invalid_arguments",
                    "fork must be a boolean".to_owned(),
                );
                return;
            }
        },
    };
    let reuse_thread = match object.get("thread_id") {
        None => None,
        Some(value) => match value.as_str().and_then(|raw| ThreadId::parse(raw).ok()) {
            Some(thread_id) => Some(thread_id),
            None => {
                finish_tool_error(
                    inner,
                    &task,
                    token,
                    "invalid_arguments",
                    "thread_id must be a valid thread id".to_owned(),
                );
                return;
            }
        },
    };
    let description = description.to_owned();
    let prompt = prompt.to_owned();
    let mut state = lock(&inner.state);
    if token.is_cancelled() {
        state.tool_leases.remove(&task.call_id);
        return;
    }
    let existing = inner.storage.get_tool_call(&task.call_id);
    if !matches!(existing, Ok(Some(record)) if record.status == ToolCallStatus::Started) {
        state.tool_leases.remove(&task.call_id);
        return;
    }
    let Some(caller) = inner.storage.get_thread(&task.thread_id).ok().flatten() else {
        commit_subagent_tool_error(
            inner,
            &mut state,
            &task,
            "caller thread is unavailable".to_owned(),
        );
        return;
    };
    let bot_active = inner
        .storage
        .get_bot(caller.bot_id())
        .ok()
        .flatten()
        .is_some_and(|bot| bot.status() == BotStatus::Active);
    if caller.status() != ThreadStatus::Active || !bot_active {
        commit_subagent_tool_error(
            inner,
            &mut state,
            &task,
            "caller thread is not active".to_owned(),
        );
        return;
    }
    let now = inner.now();
    let now_ms = now.as_unix_millis();
    let existing_tool = inner.storage.get_tool_call(&task.call_id);
    let started_at = match existing_tool {
        Ok(Some(record)) if record.status == ToolCallStatus::Started => record.started_at,
        _ => {
            state.tool_leases.remove(&task.call_id);
            return;
        }
    };
    let mut newly_created = false;
    let child = if let Some(child_id) = reuse_thread {
        let Some(child) = inner.storage.get_thread(&child_id).ok().flatten() else {
            commit_subagent_tool_error(
                inner,
                &mut state,
                &task,
                "subagent thread is unavailable".to_owned(),
            );
            return;
        };
        if child.status() != ThreadStatus::Active
            || child.bot_id() != caller.bot_id()
            || child.parent_thread_id() != Some(&task.thread_id)
        {
            commit_subagent_tool_error(
                inner,
                &mut state,
                &task,
                "subagent thread is not available to this caller".to_owned(),
            );
            return;
        }
        if state.subagent_jobs.contains_key(&child_id) {
            commit_subagent_tool_error(
                inner,
                &mut state,
                &task,
                "subagent thread is already running".to_owned(),
            );
            return;
        }
        child
    } else if fork {
        let mut ids = lock(&inner.ids);
        let outcome = inner.storage.fork_thread(
            ForkThreadRequest {
                source_thread_id: task.thread_id.clone(),
                title: Some(description.clone()),
                priority: None,
                created_at: now,
            },
            &mut **ids,
        );
        drop(ids);
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                let message = format!("failed to fork subagent thread: {error}");
                commit_subagent_tool_error(inner, &mut state, &task, message);
                return;
            }
        };
        let child_thread_id = outcome.thread.id().clone();
        let parent_id = task.thread_id.clone();
        let child_priority = Some(outcome.thread.priority());
        if let Err(error) = inner
            .scheduler_exec(move |scheduler| {
                scheduler.register_subthread(child_thread_id, &parent_id, child_priority)
            })
            .and_then(|result| result.map_err(map_scheduler_error))
        {
            cleanup_failed_subagent_child_locked(inner, &mut state, outcome.thread.id(), true, now);
            let message = format!("failed to register fork subagent thread: {error}");
            commit_subagent_tool_error(inner, &mut state, &task, message);
            return;
        }
        newly_created = true;
        outcome.thread
    } else {
        match create_subthread_locked(
            inner,
            &mut state,
            &task.thread_id,
            Some(description.clone()),
            None,
        ) {
            Ok(thread) => {
                newly_created = true;
                thread
            }
            Err(error) => {
                let message = format!("failed to create subagent thread: {error}");
                commit_subagent_tool_error(inner, &mut state, &task, message);
                return;
            }
        }
    };
    let notification_id = if background {
        Some(inner.next_message_id())
    } else {
        None
    };
    let job_record = JobStartRecord {
        thread_id: task.thread_id.clone(),
        job_id: task.call_id.clone(),
        call_id: task.call_id.clone(),
        turn_id: task.turn_id.clone(),
        reply_message_id: task.reply_message_id.clone(),
        tool_name: FAKE_SUBAGENT.to_owned(),
        job_type: agos_domain::JobType::Subagent,
        description: Some(description.clone()),
        input: task.input.clone(),
        background,
        notification_id,
        child_thread_id: Some(child.id().clone()),
        created_at: now,
    };
    if background {
        let output = "Subagent moved to the background".to_owned();
        let result = json!({
            "status": "running",
            "thread_id": child.id().to_string(),
            "output": output,
        });
        let plan =
            plan_step_checkpoint(&state, &task.thread_id, std::slice::from_ref(&task.call_id));
        let result_message = make_tool_result_message(
            inner,
            &task.thread_id,
            &task.tool_name,
            &task.call_id,
            &output,
            false,
            now,
        );
        let completion = CompleteToolCall {
            call_id: task.call_id.clone(),
            status: ToolCompletionStatus::Ok,
            result: Some(result),
            error: None,
            duration_ms: now_ms.saturating_sub(started_at.as_unix_millis()),
            result_message,
            checkpoint: plan.checkpoint(),
            created_at: now,
        };
        let started = inner.storage.start_background_job_with_completion(
            BackgroundJobStartWithCompletionRequest {
                job: job_record,
                completion,
            },
        );
        match started {
            Ok(_) => {
                plan.apply(&mut state);
                let tid = task.thread_id.clone();
                let call = task.call_id.as_str().to_owned();
                let _ = inner.scheduler_exec(move |scheduler| {
                    scheduler.finish_tool_call(&tid, &call, now_ms)
                });
            }
            Err(error) => {
                state.tool_leases.remove(&task.call_id);
                let message = format!("failed to start subagent job: {error}");
                cleanup_failed_subagent_child_locked(
                    inner,
                    &mut state,
                    child.id(),
                    newly_created,
                    now,
                );
                commit_tool_outcome_locked(
                    inner,
                    &mut state,
                    &task,
                    ToolRunOutcome::ExecutionFailed {
                        error: ErrorInfo::non_retryable("tool_execution_failed", message.clone()),
                        content: message,
                    },
                    now,
                );
                return;
            }
        }
    } else if let Err(error) = inner.storage.start_job(job_record) {
        state.tool_leases.remove(&task.call_id);
        let message = format!("failed to start subagent job: {error}");
        cleanup_failed_subagent_child_locked(inner, &mut state, child.id(), newly_created, now);
        commit_tool_outcome_locked(
            inner,
            &mut state,
            &task,
            ToolRunOutcome::ExecutionFailed {
                error: ErrorInfo::non_retryable("tool_execution_failed", message.clone()),
                content: message,
            },
            now,
        );
        return;
    }
    state
        .subagent_jobs
        .insert(child.id().clone(), task.call_id.clone());
    if let Err(error) = enqueue_child_prompt_locked(
        inner,
        &mut state,
        child.id(),
        &task.thread_id,
        &description,
        &prompt,
        now,
    ) {
        state.subagent_jobs.remove(child.id());
        state.tool_leases.remove(&task.call_id);
        let message = format!("failed to enqueue subagent prompt: {error}");
        let error_info = ErrorInfo::non_retryable("tool_execution_failed", message.clone());
        if let Ok(Some(job)) = inner.storage.get_background_job(&task.call_id) {
            let origin_spec = if background {
                None
            } else {
                Some(JobToolSpec {
                    call_id: job.call_id.clone(),
                    status: ToolCompletionStatus::Error,
                    result: None,
                    error: Some(error_info.clone()),
                    content: message.clone(),
                })
            };
            let _ = complete_job_locked(
                inner,
                &mut state,
                &job,
                agos_domain::JobStatus::Error,
                None,
                None,
                Some(error_info),
                None,
                origin_spec,
                now,
            );
        }
        cleanup_failed_subagent_child_locked(inner, &mut state, child.id(), newly_created, now);
        return;
    }
    if !background {
        let parent = task.thread_id.clone();
        let child_id = child.id().clone();
        let call = task.call_id.to_string();
        let _ = inner
            .scheduler_exec(move |scheduler| scheduler.begin_child_wait(&parent, &child_id, call));
    }
    state.tool_leases.remove(&task.call_id);
}

enum ChildTurnEnd {
    Completed { output: String },
    Failed { error: ErrorInfo },
}

fn on_child_turn_finished(
    inner: &Inner,
    state: &mut RuntimeState,
    child_id: &ThreadId,
    end: ChildTurnEnd,
) {
    let Some(job_id) = state.subagent_jobs.remove(child_id) else {
        let _ = activate_thread_locked(inner, state, child_id, false, None);
        return;
    };
    let Some(job) = inner.storage.get_background_job(&job_id).ok().flatten() else {
        let _ = activate_thread_locked(inner, state, child_id, false, None);
        return;
    };
    if job.status != agos_domain::JobStatus::Running {
        let _ = activate_thread_locked(inner, state, child_id, false, None);
        return;
    }
    let now = inner.now();
    let (job_status, job_result, job_output, job_error, origin_spec) = match end {
        ChildTurnEnd::Completed { output } => {
            let result_value = json!({
                "thread_id": child_id.to_string(),
                "status": "completed",
                "output": output,
            });
            let origin = if !job.background {
                Some(JobToolSpec {
                    call_id: job.call_id.clone(),
                    status: ToolCompletionStatus::Ok,
                    result: Some(result_value.clone()),
                    error: None,
                    content: output.clone(),
                })
            } else {
                None
            };
            (
                agos_domain::JobStatus::Completed,
                Some(result_value),
                Some(output),
                None,
                origin,
            )
        }
        ChildTurnEnd::Failed { error } => {
            let result_value = json!({
                "thread_id": child_id.to_string(),
                "status": "error",
                "output": error.message,
            });
            let origin = if !job.background {
                Some(JobToolSpec {
                    call_id: job.call_id.clone(),
                    status: ToolCompletionStatus::Error,
                    result: Some(result_value),
                    error: Some(error.clone()),
                    content: error.message.clone(),
                })
            } else {
                None
            };
            (
                agos_domain::JobStatus::Error,
                None,
                None,
                Some(error),
                origin,
            )
        }
    };
    complete_job_locked(
        inner,
        state,
        &job,
        job_status,
        job_result,
        job_output,
        job_error,
        None,
        origin_spec,
        now,
    );
    let _ = activate_thread_locked(inner, state, child_id, false, None);
}
