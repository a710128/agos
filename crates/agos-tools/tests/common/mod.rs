//! Shared test harness for `agos-tools` integration tests.

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use agos_domain::{
    BotId, ContentBlock, DeliveryMode, DeterministicIdGenerator, EventEnvelope, FinishReason,
    IdGenerator, Message, MessageId, MessageSource, Provenance, ThreadId, Timestamp, ToolCallId,
    TurnId,
};
use agos_model::{ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream, ToolCallDelta};
use agos_scheduler::types::{BackgroundOutcome, EnqueuedOutcome, InterruptOutcome};
use agos_scheduler::{
    ApplyLifecycleCommand, BackgroundForegroundToolCommand, BeginChildWaitCommand,
    ChildTurnFinishedCommand, DeleteBotCommand, DispatchCommand, DispatchRequest,
    EndChildWaitCommand, EnqueueTurnCommand, FinishToolCallCommand, InterruptCommand,
    LifecycleOutcome, MetricsSnapshotCommand, ModelCompletionOutcome, ModelFatalFailureCommand,
    ModelSuccessCommand, PriorityUpdateOutcome, RegisterBotCommand, RegisterRootThreadCommand,
    RegisterSubthreadCommand, ReleaseModelSlotCommand, ReportJobCountsCommand, RetryFailureOutcome,
    RetryWaitInfo, RetryableModelFailureCommand, RunningRequestInfo, Scheduler, SchedulerApi,
    SchedulerConfig, SchedulerError, SchedulerMetrics, SetBasePriorityCommand, SlotReleaseOutcome,
    ThreadLifecycle, ThreadPhase, ThreadSnapshot, TickCommand, TickOutcome, ToolFinishOutcome,
    WaitChangeOutcome, WaitRegistration,
};
use agos_thread::{
    Clock, HookHost, HookLedgerRow, HookRegistry, IdSource, SendInput, SharedHookRegistry,
    TaskExecutor, Thread, ThreadDeps, ThreadRestoreInput, ThreadTimerKey, ToolSpec,
};
use agos_tools::{ToolIdempotencyGuard, ToolRegistry, ToolRuntime};
use serde_json::Value;

pub struct TestClock {
    now_ms: AtomicU64,
}

impl TestClock {
    fn new(start: u64) -> Arc<Self> {
        Arc::new(Self {
            now_ms: AtomicU64::new(start),
        })
    }
}

impl agos_thread::Clock for TestClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.now_ms.load(Ordering::SeqCst))
    }
}

#[derive(Default)]
pub struct RecordingExecutor {
    spawns: AtomicUsize,
    in_flight: Arc<AtomicUsize>,
}

impl RecordingExecutor {
    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }
}

struct InFlightGuard(Arc<AtomicUsize>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl TaskExecutor for RecordingExecutor {
    fn spawn(&self, _name: String, task: Box<dyn FnOnce() + Send + 'static>) {
        self.spawns.fetch_add(1, Ordering::SeqCst);
        let in_flight = Arc::clone(&self.in_flight);
        in_flight.fetch_add(1, Ordering::SeqCst);
        std::thread::spawn(move || {
            let _guard = InFlightGuard(in_flight);
            task();
        });
    }
}

pub struct LocalScheduler {
    inner: Mutex<Scheduler>,
    rejected: AtomicU64,
}

impl LocalScheduler {
    fn new(config: SchedulerConfig) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Scheduler::new(config).expect("valid scheduler config")),
            rejected: AtomicU64::new(0),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Scheduler> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn pump(&self, threads: &[Arc<Thread>], now_ms: u64) {
        let dispatches = self.lock().dispatch_ready(now_ms);
        for dispatch in dispatches {
            if let Some(thread) = threads
                .iter()
                .find(|thread| *thread.id() == dispatch.thread_id)
            {
                thread.on_model_dispatched(dispatch.request_id, dispatch.turn_id);
            }
        }
    }
}

impl SchedulerApi for LocalScheduler {
    fn register_bot(&self, command: RegisterBotCommand) -> Result<(), SchedulerError> {
        self.lock().register_bot(command.bot_id, command.priority)
    }
    fn register_root_thread(
        &self,
        command: RegisterRootThreadCommand,
    ) -> Result<u8, SchedulerError> {
        self.lock()
            .register_root_thread(command.thread_id, &command.bot_id)
    }
    fn register_subthread(&self, command: RegisterSubthreadCommand) -> Result<u8, SchedulerError> {
        self.lock().register_subthread(
            command.thread_id,
            &command.parent_thread_id,
            command.priority,
        )
    }
    fn set_base_priority(
        &self,
        command: SetBasePriorityCommand,
    ) -> Result<PriorityUpdateOutcome, SchedulerError> {
        self.lock()
            .set_base_priority(&command.thread_id, command.priority)
    }
    fn enqueue_turn(&self, command: EnqueueTurnCommand) -> Result<EnqueuedOutcome, SchedulerError> {
        self.lock()
            .enqueue_turn(&command.thread_id, command.turn, command.now_ms)
    }
    fn dispatch_ready(&self, command: DispatchCommand) -> Vec<DispatchRequest> {
        self.lock().dispatch_ready(command.now_ms)
    }
    fn complete_model_success(&self, command: ModelSuccessCommand) -> ModelCompletionOutcome {
        self.lock()
            .complete_model_success(command.request_id, command.completion, command.now_ms)
    }
    fn complete_model_fatal_failure(
        &self,
        command: ModelFatalFailureCommand,
    ) -> ModelCompletionOutcome {
        self.lock().complete_model_fatal_failure(command.request_id)
    }
    fn report_model_retryable_failure(
        &self,
        command: RetryableModelFailureCommand,
    ) -> RetryFailureOutcome {
        self.lock().report_model_retryable_failure(
            command.request_id,
            command.report,
            command.now_ms,
        )
    }
    fn release_model_slot(&self, command: ReleaseModelSlotCommand) -> SlotReleaseOutcome {
        self.lock().release_model_slot(command.request_id)
    }
    fn tick(&self, command: TickCommand) -> TickOutcome {
        self.lock().tick(command.now_ms)
    }
    fn begin_child_wait(
        &self,
        command: BeginChildWaitCommand,
    ) -> Result<WaitRegistration, SchedulerError> {
        self.lock()
            .begin_child_wait(&command.parent_id, &command.child_id, &command.call_id)
    }
    fn end_child_wait(
        &self,
        command: EndChildWaitCommand,
    ) -> Result<WaitChangeOutcome, SchedulerError> {
        self.lock()
            .end_child_wait(&command.parent_id, &command.child_id, &command.call_id)
    }
    fn timeout_child_wait(
        &self,
        command: EndChildWaitCommand,
    ) -> Result<WaitChangeOutcome, SchedulerError> {
        self.lock()
            .timeout_child_wait(&command.parent_id, &command.child_id, &command.call_id)
    }
    fn background_foreground_tool(
        &self,
        command: BackgroundForegroundToolCommand,
    ) -> Result<BackgroundOutcome, SchedulerError> {
        self.lock()
            .background_foreground_tool(&command.parent_id, &command.call_id)
    }
    fn notify_child_turn_finished(
        &self,
        command: ChildTurnFinishedCommand,
    ) -> Result<WaitChangeOutcome, SchedulerError> {
        self.lock().notify_child_turn_finished(&command.child_id)
    }
    fn finish_tool_call(
        &self,
        command: FinishToolCallCommand,
    ) -> Result<ToolFinishOutcome, SchedulerError> {
        self.lock()
            .finish_tool_call(&command.thread_id, &command.call_id, command.now_ms)
    }
    fn interrupt(&self, command: InterruptCommand) -> Result<InterruptOutcome, SchedulerError> {
        self.lock().interrupt(&command.thread_id)
    }
    fn apply_lifecycle(
        &self,
        command: ApplyLifecycleCommand,
    ) -> Result<LifecycleOutcome, SchedulerError> {
        self.lock()
            .apply_lifecycle(&command.thread_id, command.operation)
    }
    fn delete_bot(&self, command: DeleteBotCommand) -> Result<LifecycleOutcome, SchedulerError> {
        self.lock().delete_bot(&command.bot_id)
    }
    fn report_job_counts(&self, command: ReportJobCountsCommand) {
        self.lock()
            .report_job_counts(command.running, command.backgrounded);
    }
    fn metrics_snapshot(&self, command: MetricsSnapshotCommand) -> SchedulerMetrics {
        self.lock().metrics_snapshot(command.now_ms)
    }
    fn max_queued_turns(&self) -> usize {
        self.lock().config().max_queued_turns
    }
    fn record_admission_rejected(&self) {
        self.rejected.fetch_add(1, Ordering::SeqCst);
        self.lock().record_admission_rejected();
    }
    fn thread_snapshot(&self, thread_id: &ThreadId) -> Option<ThreadSnapshot> {
        self.lock().thread_snapshot(thread_id)
    }
    fn phase(&self, thread_id: &ThreadId) -> Option<ThreadPhase> {
        self.lock().phase(thread_id)
    }
    fn lifecycle(&self, thread_id: &ThreadId) -> Option<ThreadLifecycle> {
        self.lock().lifecycle(thread_id)
    }
    fn base_priority(&self, thread_id: &ThreadId) -> Option<u8> {
        self.lock().base_priority(thread_id)
    }
    fn effective_priority(&self, thread_id: &ThreadId) -> Option<u8> {
        self.lock().effective_priority(thread_id)
    }
    fn waiting_on(&self, parent_id: &ThreadId) -> Option<Vec<ThreadId>> {
        self.lock().waiting_on(parent_id)
    }
    fn waiters(&self, child_id: &ThreadId) -> Option<ThreadId> {
        self.lock().waiters(child_id)
    }
    fn wait_call_ids(&self, parent_id: &ThreadId, child_id: &ThreadId) -> Option<Vec<String>> {
        self.lock().wait_call_ids(parent_id, child_id)
    }
    fn wait_edge_count(&self) -> usize {
        self.lock().wait_edge_count()
    }
    fn ready_order(&self) -> Vec<ThreadId> {
        self.lock().ready_order()
    }
    fn queued_for_slot_order(&self) -> Vec<ThreadId> {
        self.lock().queued_for_slot_order()
    }
    fn retry_wait_order(&self) -> Vec<ThreadId> {
        self.lock().retry_wait_order()
    }
    fn retry_wait_info(&self, thread_id: &ThreadId) -> Option<RetryWaitInfo> {
        self.lock().retry_wait_info(thread_id)
    }
    fn next_retry_deadline_ms(&self) -> Option<u64> {
        self.lock().next_retry_deadline_ms()
    }
    fn running_request(&self, request_id: agos_scheduler::RequestId) -> Option<RunningRequestInfo> {
        self.lock().running_request(request_id)
    }
    fn in_flight_count(&self) -> usize {
        self.lock().in_flight_count()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    Text(&'static str),
    Tools,
}

pub struct QueueDriver {
    steps: Mutex<VecDeque<Vec<ModelEvent>>>,
    requests: Mutex<Vec<ModelInput>>,
}

impl QueueDriver {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(VecDeque::new()),
            requests: Mutex::new(Vec::new()),
        })
    }

    pub fn push(&self, events: Vec<ModelEvent>) {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(events);
    }

    pub fn push_text(&self, text: &str) {
        self.push(text_events(text));
    }

    pub fn push_tools(&self, calls: Vec<(&str, Value)>) {
        self.push(tool_events(calls));
    }

    pub fn requests(&self) -> Vec<ModelInput> {
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

struct VecStream {
    events: VecDeque<ModelEvent>,
}

impl ModelStream for VecStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop_front()
    }
}

impl ModelDriver for QueueDriver {
    fn driver_name(&self) -> &str {
        "queue"
    }

    fn model_name(&self) -> &str {
        "queue-model"
    }

    fn stream(&self, request: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request);
        let events = self
            .steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .unwrap_or_else(|| text_events("default"));
        Ok(Box::new(VecStream {
            events: events.into(),
        }))
    }
}

pub fn text_events(text: &str) -> Vec<ModelEvent> {
    vec![
        ModelEvent::TextDelta {
            delta: text.to_owned(),
        },
        ModelEvent::Completed {
            finish_reason: FinishReason::Stop,
            usage: None,
        },
    ]
}

pub fn tool_events(calls: Vec<(&str, Value)>) -> Vec<ModelEvent> {
    let mut events = Vec::new();
    for (index, (name, input)) in calls.into_iter().enumerate() {
        events.push(ModelEvent::ToolCallDelta(
            ToolCallDelta::new(index as u32, input.to_string())
                .with_call_id(format!("provider-{index}"))
                .with_name(name),
        ));
    }
    events.push(ModelEvent::Completed {
        finish_reason: FinishReason::ToolCalls,
        usage: None,
    });
    events
}

pub struct HostState {
    pub clock: Arc<TestClock>,
    pub scheduler: Arc<LocalScheduler>,
    pub executor: Arc<RecordingExecutor>,
    pub ids: IdSource,
    pub hooks: OnceLock<SharedHookRegistry>,
    pub driver: Arc<dyn ModelDriver>,
    pub threads: Mutex<HashMap<ThreadId, Arc<Thread>>>,
    pub timers: Mutex<BTreeMap<ThreadTimerKey, u64>>,
    pub ledger: Mutex<HashMap<ThreadId, Vec<HookLedgerRow>>>,
    pub timer_token: AtomicU64,
}

#[derive(Clone)]
pub struct TestHost {
    pub state: Arc<HostState>,
}

impl TestHost {
    pub fn new(
        clock: Arc<TestClock>,
        scheduler: Arc<LocalScheduler>,
        executor: Arc<RecordingExecutor>,
        ids: IdSource,
        driver: Arc<dyn ModelDriver>,
    ) -> Self {
        Self {
            state: Arc::new(HostState {
                clock,
                scheduler,
                executor,
                ids,
                hooks: OnceLock::new(),
                driver,
                threads: Mutex::new(HashMap::new()),
                timers: Mutex::new(BTreeMap::new()),
                ledger: Mutex::new(HashMap::new()),
                timer_token: AtomicU64::new(0),
            }),
        }
    }

    pub fn set_hooks(&self, hooks: SharedHookRegistry) {
        let _ = self.state.hooks.set(hooks);
    }

    fn hooks(&self) -> SharedHookRegistry {
        self.state
            .hooks
            .get()
            .cloned()
            .expect("hooks initialized before thread creation")
    }

    pub fn deps(&self) -> ThreadDeps {
        ThreadDeps {
            clock: Arc::clone(&self.state.clock) as Arc<dyn agos_thread::Clock>,
            ids: self.state.ids.clone(),
            scheduler: Arc::clone(&self.state.scheduler) as Arc<dyn SchedulerApi>,
            driver: Arc::clone(&self.state.driver),
            executor: Arc::clone(&self.state.executor) as Arc<dyn TaskExecutor>,
            hooks: self.hooks(),
            host: Arc::new(self.clone()) as Arc<dyn HookHost>,
        }
    }

    pub fn install_root_thread(&self, bot_id: &agos_domain::BotId, title: &str) -> Arc<Thread> {
        let thread_id = self.state.ids.next_thread_id();
        let entity = agos_domain::Thread::from_parts(
            thread_id.clone(),
            bot_id.clone(),
            Some(title.to_owned()),
            None,
            128,
            agos_domain::ThreadStatus::Active,
            self.state.clock.now(),
        );
        self.state
            .scheduler
            .register_root_thread(RegisterRootThreadCommand {
                thread_id: thread_id.clone(),
                bot_id: bot_id.clone(),
            })
            .expect("register root");
        let thread = Thread::new(entity, self.deps());
        let _ = thread.publish_created();
        self.state
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(thread_id, Arc::clone(&thread));
        thread
    }

    pub fn replace_thread(&self, thread: Arc<Thread>) {
        self.state
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(thread.id().clone(), thread);
    }

    pub fn attach_thread(&self, entity: agos_domain::Thread, deps: ThreadDeps) -> Arc<Thread> {
        let thread = Thread::new(entity.clone(), deps);
        self.state
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(entity.id().clone(), Arc::clone(&thread));
        thread
    }

    pub fn thread_list(&self) -> Vec<Arc<Thread>> {
        self.state
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    pub fn set_clock(&self, now_ms: u64) {
        self.state.clock.set(now_ms);
    }

    pub fn timer_count(&self) -> usize {
        self.state
            .timers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    pub fn in_flight_tasks(&self) -> usize {
        self.state.executor.in_flight()
    }

    pub fn advance_time(&self, now_ms: u64) {
        self.state.clock.set(now_ms);
        let due: Vec<(ThreadTimerKey, u64)> = {
            let mut timers = self
                .state
                .timers
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let keys: Vec<ThreadTimerKey> = timers
                .iter()
                .filter(|(_, deadline)| **deadline <= now_ms)
                .map(|(key, _)| key.clone())
                .collect();
            keys.into_iter()
                .filter_map(|key| timers.remove(&key).map(|deadline| (key, deadline)))
                .collect()
        };
        for (key, _) in due {
            let token = self.state.timer_token.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(thread) = self
                .state
                .threads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(key.thread_id())
                .cloned()
            {
                thread.on_extension_timer_with_token(key, Some(token));
            }
        }
    }

    pub fn set_ledger(&self, thread_id: &ThreadId, rows: Vec<HookLedgerRow>) {
        self.state
            .ledger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(thread_id.clone(), rows);
    }

    pub fn pump(&self, now_ms: u64) {
        let threads = self.thread_list();
        self.state.scheduler.pump(&threads, now_ms);
    }
}

impl HookHost for TestHost {
    fn spawn_blocking(&self, name: String, task: Box<dyn FnOnce() + Send + 'static>) {
        self.state.executor.spawn(name, task);
    }

    fn thread(&self, thread_id: &ThreadId) -> Option<Arc<Thread>> {
        self.state
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(thread_id)
            .cloned()
    }

    fn create_child_thread(
        &self,
        parent_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<Arc<Thread>, String> {
        let parent = self
            .thread(parent_thread_id)
            .ok_or_else(|| "parent missing".to_owned())?;
        let parent_entity = parent.entity().map_err(|e| e.to_string())?;
        let resolved =
            agos_domain::Thread::resolve_child_priority(parent_entity.priority(), priority)?;
        let entity = agos_domain::Thread::from_parts(
            self.state.ids.next_thread_id(),
            parent_entity.bot_id().clone(),
            title,
            Some(parent_thread_id.clone()),
            resolved,
            agos_domain::ThreadStatus::Active,
            self.state.clock.now(),
        );
        self.state
            .scheduler
            .register_subthread(RegisterSubthreadCommand {
                thread_id: entity.id().clone(),
                parent_thread_id: parent_thread_id.clone(),
                priority: Some(resolved),
            })
            .map_err(|e| e.to_string())?;
        let child = Thread::new(entity.clone(), self.deps());
        let _ = child.publish_created();
        self.state
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(entity.id().clone(), Arc::clone(&child));
        Ok(child)
    }

    fn fork_thread(
        &self,
        source_thread_id: &ThreadId,
        title: Option<String>,
        priority: Option<u8>,
    ) -> Result<Arc<Thread>, String> {
        let source = self
            .thread(source_thread_id)
            .ok_or_else(|| "source missing".to_owned())?;
        let source_entity = source.entity().map_err(|e| e.to_string())?;
        let resolved =
            agos_domain::Thread::resolve_child_priority(source_entity.priority(), priority)?;
        let snapshot = source.fork_snapshot().map_err(|e| e.to_string())?;
        let entity = agos_domain::Thread::from_parts(
            self.state.ids.next_thread_id(),
            source_entity.bot_id().clone(),
            title,
            Some(source_thread_id.clone()),
            resolved,
            agos_domain::ThreadStatus::Active,
            self.state.clock.now(),
        );
        self.state
            .scheduler
            .register_subthread(RegisterSubthreadCommand {
                thread_id: entity.id().clone(),
                parent_thread_id: source_thread_id.clone(),
                priority: Some(resolved),
            })
            .map_err(|e| e.to_string())?;
        let child = Thread::new(entity.clone(), self.deps());
        child
            .populate_from_snapshot(snapshot)
            .map_err(|e| e.to_string())?;
        self.state
            .threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(entity.id().clone(), Arc::clone(&child));
        Ok(child)
    }

    fn schedule_timer(&self, key: ThreadTimerKey, deadline_ms: u64) {
        self.state
            .timers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, deadline_ms);
    }

    fn cancel_timer(&self, key: &ThreadTimerKey) {
        self.state
            .timers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(key);
    }

    fn now(&self) -> Timestamp {
        self.state.clock.now()
    }

    fn ids(&self) -> IdSource {
        self.state.ids.clone()
    }

    fn driver_name(&self) -> String {
        "queue".to_owned()
    }

    fn model_name(&self) -> String {
        "queue-model".to_owned()
    }

    fn extension_ledger(&self, thread_id: &ThreadId) -> Vec<HookLedgerRow> {
        self.state
            .ledger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(thread_id)
            .cloned()
            .unwrap_or_default()
    }
}

impl TestClock {
    pub fn set(&self, now_ms: u64) {
        self.now_ms.store(now_ms, Ordering::SeqCst);
    }
}

pub struct Collector {
    events: Mutex<Vec<EventEnvelope>>,
}

impl Collector {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
        })
    }
    pub fn events(&self) -> Vec<EventEnvelope> {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl agos_domain::ThreadSubscriber for Collector {
    fn on_delivery(&self, delivery: &agos_domain::ThreadEventDelivery) {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(delivery.batch.events.iter().cloned());
    }
}

pub struct Env {
    pub host: TestHost,
    pub clock: Arc<TestClock>,
    pub scheduler: Arc<LocalScheduler>,
    pub driver: Arc<QueueDriver>,
    pub runtime: ToolRuntime,
    pub hooks: SharedHookRegistry,
    pub bot_id: agos_domain::BotId,
    pub thread: Arc<Thread>,
    pub collector: Arc<Collector>,
    pub fake: Option<Arc<agos_tools::fake::FakeToolController>>,
}

pub fn make_env(guard: Arc<dyn ToolIdempotencyGuard>, use_fake: bool) -> Env {
    if use_fake {
        let (runtime, controller) = agos_tools::fake::test_runtime(guard);
        make_env_with_runtime(runtime, Some(controller))
    } else {
        make_env_with_runtime(ToolRuntime::new(ToolRegistry::new(), guard), None)
    }
}

pub fn make_env_with_registry(registry: ToolRegistry, guard: Arc<dyn ToolIdempotencyGuard>) -> Env {
    make_env_with_runtime(ToolRuntime::new(registry, guard), None)
}

fn make_env_with_runtime(
    runtime: ToolRuntime,
    fake: Option<Arc<agos_tools::fake::FakeToolController>>,
) -> Env {
    let clock = TestClock::new(1_700_000_000_000);
    let executor = Arc::new(RecordingExecutor::default());
    let scheduler = LocalScheduler::new(SchedulerConfig::default());
    let driver = QueueDriver::new();
    let mut ids_gen = DeterministicIdGenerator::new(1_700_000_000_000);
    let bot_id = ids_gen.next_bot_id();
    scheduler
        .register_bot(RegisterBotCommand {
            bot_id: bot_id.clone(),
            priority: 128,
        })
        .expect("register bot");
    let ids = IdSource::new(Box::new(DeterministicIdGenerator::new(1_700_000_000_500)));
    let host = TestHost::new(
        Arc::clone(&clock),
        Arc::clone(&scheduler),
        executor,
        ids,
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
    );
    let mut registry = HookRegistry::new();
    registry.push_tool(runtime.tool_hook());
    registry.push_lifecycle(runtime.lifecycle_hook());
    let hooks: SharedHookRegistry = Arc::new(std::sync::RwLock::new(registry));
    host.set_hooks(Arc::clone(&hooks));
    let thread = host.install_root_thread(&bot_id, "root");
    let collector = Collector::new();
    thread
        .subscribe(
            agos_domain::SubscribeOptions {
                queue_capacity: Some(1024),
            },
            collector.clone(),
        )
        .expect("subscribe");
    Env {
        host,
        clock,
        scheduler,
        driver,
        runtime,
        hooks,
        bot_id,
        thread,
        collector,
        fake,
    }
}

pub fn env_with_fake_tools() -> Env {
    make_env(Arc::new(agos_tools::FreshIdempotencyGuard), true)
}

impl Env {
    pub fn send(&self, thread: &Arc<Thread>, text: &str) {
        thread
            .send_message(
                SendInput {
                    source: MessageSource::Client {
                        client_id: "test".to_owned(),
                    },
                    content: vec![ContentBlock::text(
                        text,
                        Provenance::Client {
                            client_id: "test".to_owned(),
                        },
                    )],
                    wake: true,
                    delivery: DeliveryMode::Steer,
                    dedup_key: None,
                },
                false,
            )
            .expect("send");
    }

    pub fn pump(&self) {
        let now_ms = self.clock.now().as_unix_millis();
        self.host
            .state
            .scheduler
            .pump(&self.host.thread_list(), now_ms);
    }

    pub fn wait_until(&self, what: &str, mut check: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            self.pump();
            if check() {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    pub fn wait_until_no_pump(&self, what: &str, mut check: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if check() {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Wait until a subscriber delivery contains an event matching `predicate`.
    ///
    /// Hub subscription delivery is asynchronous, so tests that inspect the
    /// collector must synchronize on the delivered event rather than only on
    /// Thread state or history.
    pub fn wait_for_event(
        &self,
        what: &str,
        mut predicate: impl FnMut(&agos_domain::EventEnvelope) -> bool,
    ) {
        self.wait_until_no_pump(what, || self.collector.events().iter().any(&mut predicate));
    }
}

pub fn tool_invoker_registry() -> ToolRegistry {
    ToolRegistry::new()
}

pub fn static_spec(name: &str, waitability: agos_thread::ToolWaitability) -> ToolSpec {
    ToolSpec::new(name, serde_json::json!({}), waitability)
}

pub fn history_has_text(thread: &Arc<Thread>, needle: &str) -> bool {
    thread
        .history()
        .map(|messages| {
            messages.iter().any(|message| {
                message.content().iter().any(|block| {
                    block
                        .text_content()
                        .is_some_and(|text| text.contains(needle))
                })
            })
        })
        .unwrap_or(false)
}

pub fn tool_call_records(thread: &Arc<Thread>) -> Vec<agos_thread::ToolCallRecord> {
    thread.tool_calls().unwrap_or_default()
}

pub fn ledger_job_for_tool(thread_id: &ThreadId, tool_name: &str) -> agos_tools::JobLedgerRecord {
    let call_id = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d").expect("call");
    agos_tools::JobLedgerRecord {
        job_id: call_id.clone(),
        bot_id: BotId::parse("bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5a").expect("bot"),
        thread_id: thread_id.clone(),
        call_id,
        turn_id: TurnId::parse("turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("turn"),
        reply_message_id: MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c")
            .expect("msg"),
        job_started_seq: 1,
        tool_name: tool_name.to_owned(),
        job_type: agos_domain::JobType::Shell,
        description: None,
        input_json: "{}".to_owned(),
        child_thread_id: None,
        status: agos_domain::JobStatus::Completed,
        background: true,
        notification_id: None,
        notification_state: agos_domain::NotificationState::None,
        result_json: Some(
            "{\"status\":\"completed\",\"output\":\"ok\",\"truncated\":false}".to_owned(),
        ),
        output_json: Some("\"ok\"".to_owned()),
        error_json: None,
        timeout: None,
        started_at: Timestamp::from_unix_millis(1),
        completed_at: Some(Timestamp::from_unix_millis(2)),
    }
}

pub fn restored_input(
    entity: agos_domain::Thread,
    messages: Vec<Message>,
    tool_calls: Vec<agos_thread::ToolCallRecord>,
) -> ThreadRestoreInput {
    ThreadRestoreInput {
        thread: entity,
        messages,
        events: Vec::new(),
        pending_inbox: Vec::new(),
        tool_calls,
        turns: Vec::new(),
        checkpoints: Vec::new(),
        resume_counts: BTreeMap::new(),
        terminal_error: None,
        interrupted_suspended: false,
        steer_changed_inbox_ids: Vec::new(),
    }
}
