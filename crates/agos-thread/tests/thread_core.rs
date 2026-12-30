//! Focused Thread core tests: lane serialization/parallelism, unified
//! subscribe isolation, hooks order, and tool unavailable projection.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/persistence.md,
//! docs/architecture/tools.md

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use agos_domain::events::{
    ContentBlockPayload, DeliveryPayload, EventKind, EventPayload, InboxDeliveredPayload,
    InboxEnqueuedPayload, InboxItemPayload, ItemTypePayload, MessagePayload, MessageSourcePayload,
    ProvenancePayload, ThreadCreatedPayload, ThreadForkedPayload, TombstoneCauseKindPayload,
    TombstoneCausePayload, ToolCallStartedPayload,
};
use agos_domain::{
    ContentBlock, DeliveryMode, DeterministicIdGenerator, EventEnvelope, FinishReason, IdGenerator,
    InboxItem, InboxItemType, Message, MessageId, MessageItemType, MessageSource, Provenance,
    SubscribeOptions, ThreadEventDelivery, ThreadId, ThreadStatus, ThreadSubscriber, Timestamp,
    ToolCallId, ToolCallStatus, TurnId,
};
use agos_model::{ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream};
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
    Clock, CloseOperation, ContextContribution, ContextHook, HookHost, HookRegistry, IdSource,
    SendInput, SharedHookRegistry, TaskExecutor, Thread, ThreadDeps, ThreadError, ThreadTimerKey,
    ToolCallRecord, ToolHook, ToolSpec, ToolWaitability, WakeContext,
};
use serde_json::json;

struct TestClock {
    now_ms: AtomicU64,
}

impl TestClock {
    fn new(start: u64) -> Arc<Self> {
        Arc::new(Self {
            now_ms: AtomicU64::new(start),
        })
    }
}

impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.now_ms.load(Ordering::SeqCst))
    }
}

#[derive(Default)]
struct RecordingExecutor {
    spawns: AtomicUsize,
}

impl TaskExecutor for RecordingExecutor {
    fn spawn(&self, _name: String, task: Box<dyn FnOnce() + Send + 'static>) {
        self.spawns.fetch_add(1, Ordering::SeqCst);
        std::thread::spawn(task);
    }
}

struct LocalScheduler {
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

struct BlockingDriver {
    entered_tx: Mutex<Option<Sender<()>>>,
    release_rx: Mutex<Option<Receiver<()>>>,
}

struct BlockingStream {
    release: Receiver<()>,
    events: VecDeque<ModelEvent>,
    wait: bool,
}

impl ModelStream for BlockingStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        if self.wait {
            let _ = self.release.recv();
            self.wait = false;
            return Some(ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            });
        }
        self.events.pop_front()
    }
}

impl ModelDriver for BlockingDriver {
    fn driver_name(&self) -> &str {
        "blocking"
    }
    fn model_name(&self) -> &str {
        "blocking"
    }
    fn stream(&self, _request: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        if let Some(tx) = self
            .entered_tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = tx.send(());
        }
        let release = self
            .release_rx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| ModelError::driver("blocking driver used twice"))?;
        Ok(Box::new(BlockingStream {
            release,
            events: VecDeque::new(),
            wait: true,
        }))
    }
}

struct ScriptedDriver {
    steps: Mutex<VecDeque<Vec<ModelEvent>>>,
    requests: Mutex<Vec<ModelInput>>,
}

impl ScriptedDriver {
    fn new(steps: Vec<Vec<ModelEvent>>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            requests: Mutex::new(Vec::new()),
        })
    }
}

struct VecStream(VecDeque<ModelEvent>);

impl ModelStream for VecStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.0.pop_front()
    }
}

impl ModelDriver for ScriptedDriver {
    fn driver_name(&self) -> &str {
        "scripted"
    }
    fn model_name(&self) -> &str {
        "scripted"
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
            .unwrap_or_else(|| {
                vec![
                    ModelEvent::TextDelta {
                        delta: "ok".to_owned(),
                    },
                    ModelEvent::Completed {
                        finish_reason: FinishReason::Stop,
                        usage: None,
                    },
                ]
            });
        Ok(Box::new(VecStream(events.into())))
    }
}

fn text_events(text: &str) -> Vec<ModelEvent> {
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

struct Harness {
    thread: Arc<Thread>,
    scheduler: Arc<LocalScheduler>,
    executor: Arc<RecordingExecutor>,
    deps: ThreadDeps,
}

fn build_thread_with_hooks(
    driver: Arc<dyn ModelDriver>,
    hooks: SharedHookRegistry,
    config: SchedulerConfig,
) -> Harness {
    let clock = TestClock::new(1_700_000_000_000);
    let executor = Arc::new(RecordingExecutor::default());
    let scheduler = LocalScheduler::new(config);
    let mut ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let bot_id = ids.next_bot_id();
    let thread_id = ids.next_thread_id();
    scheduler
        .register_bot(RegisterBotCommand {
            bot_id: bot_id.clone(),
            priority: 128,
        })
        .expect("register bot");
    let entity = agos_domain::Thread::from_parts(
        thread_id.clone(),
        bot_id.clone(),
        Some("test".to_owned()),
        None,
        128,
        ThreadStatus::Active,
        clock.now(),
    );
    scheduler
        .register_root_thread(RegisterRootThreadCommand {
            thread_id: thread_id.clone(),
            bot_id,
        })
        .expect("register thread");
    let ids = IdSource::new(Box::new(DeterministicIdGenerator::new(1_700_000_001_000)));
    let deps = ThreadDeps {
        clock: clock.clone(),
        ids: ids.clone(),
        scheduler: scheduler.clone(),
        driver: Arc::clone(&driver),
        executor: executor.clone(),
        hooks,
        host: Arc::new(()),
    };
    let thread = Thread::new(entity, deps.clone());
    let _ = (&driver, &ids);
    Harness {
        thread,
        scheduler,
        executor,
        deps,
    }
}

fn build_thread(driver: Arc<dyn ModelDriver>) -> Harness {
    build_thread_with_hooks(
        driver,
        Arc::new(std::sync::RwLock::new(HookRegistry::new())),
        SchedulerConfig::default(),
    )
}

fn wait_until(timeout: Duration, what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    loop {
        if check() {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn send_text(thread: &Arc<Thread>, text: &str) -> agos_thread::EnqueueOutcome {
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
                delivery: agos_domain::DeliveryMode::Steer,
                dedup_key: None,
            },
            false,
        )
        .expect("send")
}

#[test]
fn inv_thread_10_no_thread_is_created_on_thread_construction_or_subscribe() {
    // INV-THREAD-10: per-thread lanes are drained by the injected shared
    // executor; construction/subscription never creates per-Thread OS threads.
    let driver = ScriptedDriver::new(Vec::new());
    let harness = build_thread(driver);
    let before = harness.executor.spawns.load(Ordering::SeqCst);
    for _ in 0..16 {
        let _ = harness.thread.subscribe(
            SubscribeOptions {
                queue_capacity: Some(8),
            },
            Arc::new(NoopSubscriber),
        );
    }
    assert_eq!(harness.executor.spawns.load(Ordering::SeqCst), before);
}

struct NoopSubscriber;
impl ThreadSubscriber for NoopSubscriber {}

#[test]
fn inv_thread_10_same_thread_lane_is_serial_and_different_threads_run_in_parallel() {
    // INV-THREAD-10: commands on one Thread lane are strictly serialized; two
    // different Threads use separate lanes and can execute concurrently.
    let driver = ScriptedDriver::new(Vec::new());
    let harness = build_thread(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let thread = harness.thread.clone();
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            std::thread::spawn(move || {
                thread
                    .commit(move |tx| {
                        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        max_active.fetch_max(now, Ordering::SeqCst);
                        std::thread::yield_now();
                        active.fetch_sub(1, Ordering::SeqCst);
                        tx.emit_event(EventPayload::TurnTextDelta(
                            agos_domain::events::TurnTextDeltaPayload {
                                turn_id: "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b".to_owned(),
                                reply_message_id: "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b"
                                    .to_owned(),
                                block_index: 0,
                                delta: "x".to_owned(),
                            },
                        ));
                        Ok(())
                    })
                    .expect("commit");
            })
        })
        .collect();
    for handle in handles {
        handle.join().expect("join");
    }
    assert_eq!(max_active.load(Ordering::SeqCst), 1);

    // Different Threads execute their lane commands concurrently.
    let harness_b = build_thread(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let (entered_tx_a, entered_rx_a) = mpsc::channel();
    let (entered_tx_b, entered_rx_b) = mpsc::channel();
    let (release_tx_a, release_rx_a) = mpsc::channel::<()>();
    let (release_tx_b, release_rx_b) = mpsc::channel::<()>();
    let thread_a = harness.thread.clone();
    let thread_b = harness_b.thread.clone();
    let a = std::thread::spawn(move || {
        thread_a
            .commit(move |_| {
                let _ = entered_tx_a.send(());
                let _ = release_rx_a.recv_timeout(Duration::from_secs(2));
                Ok(())
            })
            .expect("a");
    });
    let b = std::thread::spawn(move || {
        thread_b
            .commit(move |_| {
                let _ = entered_tx_b.send(());
                let _ = release_rx_b.recv_timeout(Duration::from_secs(2));
                Ok(())
            })
            .expect("b");
    });
    entered_rx_a
        .recv_timeout(Duration::from_secs(2))
        .expect("a entered");
    entered_rx_b
        .recv_timeout(Duration::from_secs(2))
        .expect("b entered");
    let _ = release_tx_a.send(());
    let _ = release_tx_b.send(());
    a.join().expect("join a");
    b.join().expect("join b");
}

#[test]
fn inv_thread_10_model_blocking_work_does_not_occupy_lane() {
    // INV-THREAD-10: model work runs off-lane; a blocked model request does not
    // prevent concurrent inbox sends on the same Thread lane from completing.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let driver = Arc::new(BlockingDriver {
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    });
    let harness = build_thread(driver);
    send_text(&harness.thread, "blocked");
    harness
        .scheduler
        .pump(std::slice::from_ref(&harness.thread), 1);
    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("model entered");
    let (done_tx, done_rx) = mpsc::channel();
    let thread = harness.thread.clone();
    std::thread::spawn(move || {
        let outcome = send_text(&thread, "queued while model blocked");
        let _ = done_tx.send(outcome.message.id().clone());
    });
    let queued_id = done_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("send returned while model blocked");
    assert!(
        harness
            .thread
            .inbox()
            .expect("inbox")
            .iter()
            .any(|item| item.id == queued_id)
    );
    let _ = release_tx.send(());
    wait_until(Duration::from_secs(2), "first reply persisted", || {
        harness
            .thread
            .history()
            .expect("history")
            .iter()
            .any(|message| message.source() == &MessageSource::Model)
    });
}

struct SlowSubscriber {
    entered_tx: Mutex<Option<Sender<()>>>,
    release_rx: Mutex<Option<Receiver<()>>>,
    disconnected: AtomicUsize,
}

impl ThreadSubscriber for SlowSubscriber {
    fn on_delivery(&self, _delivery: &ThreadEventDelivery) {
        if let Some(tx) = self
            .entered_tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = tx.send(());
        }
        if let Some(rx) = self
            .release_rx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = rx.recv_timeout(Duration::from_secs(2));
        }
    }

    fn on_disconnected(&self, _subscription_id: &agos_domain::SubscriptionId) {
        self.disconnected.fetch_add(1, Ordering::SeqCst);
    }
}

struct PanicSubscriber {
    disconnected: AtomicUsize,
}

impl ThreadSubscriber for PanicSubscriber {
    fn on_delivery(&self, _delivery: &ThreadEventDelivery) {
        panic!("subscriber panic must be isolated");
    }
    fn on_disconnected(&self, _subscription_id: &agos_domain::SubscriptionId) {
        self.disconnected.fetch_add(1, Ordering::SeqCst);
    }
}

struct CollectorSubscriber {
    batches: Mutex<Vec<ThreadEventDelivery>>,
}

impl ThreadSubscriber for CollectorSubscriber {
    fn on_delivery(&self, delivery: &ThreadEventDelivery) {
        self.batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(delivery.clone());
    }
}

fn emit_delta(thread: &Thread, seq_marker: &str) {
    thread
        .commit({
            let seq_marker = seq_marker.to_owned();
            move |tx| {
                tx.emit_event(EventPayload::TurnTextDelta(
                    agos_domain::events::TurnTextDeltaPayload {
                        turn_id: "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b".to_owned(),
                        reply_message_id: "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b".to_owned(),
                        block_index: 0,
                        delta: seq_marker,
                    },
                ));
                Ok(())
            }
        })
        .expect("delta");
}

#[test]
fn inv_thread_10_and_inv_proto_4_subscriptions_have_independent_bounded_queues_and_isolate_slow_panic()
 {
    // INV-THREAD-10, INV-PROTO-4: every subscription has its own bounded queue
    // and single-flight delivery; slow/full/panicking subscribers are
    // disconnected without blocking Thread or other subscribers; events are
    // delivered in publication push order and handles carry no cursor.
    let driver = ScriptedDriver::new(Vec::new());
    let harness = build_thread(driver);
    let collector = Arc::new(CollectorSubscriber {
        batches: Mutex::new(Vec::new()),
    });
    let handle = harness
        .thread
        .subscribe(
            SubscribeOptions {
                queue_capacity: Some(64),
            },
            collector.clone(),
        )
        .expect("subscribe collector");
    assert!(handle.id().as_str().starts_with("subscription_"));
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let slow = Arc::new(SlowSubscriber {
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
        disconnected: AtomicUsize::new(0),
    });
    harness
        .thread
        .subscribe(
            SubscribeOptions {
                queue_capacity: Some(1),
            },
            slow.clone(),
        )
        .expect("subscribe slow");
    let panic_sub = Arc::new(PanicSubscriber {
        disconnected: AtomicUsize::new(0),
    });
    harness
        .thread
        .subscribe(
            SubscribeOptions {
                queue_capacity: Some(8),
            },
            panic_sub.clone(),
        )
        .expect("subscribe panic");

    let start = Instant::now();
    emit_delta(&harness.thread, "one");
    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("slow subscriber entered");
    emit_delta(&harness.thread, "two");
    emit_delta(&harness.thread, "three");
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "publishing must not block on slow subscribers"
    );
    wait_until(Duration::from_secs(2), "collector got all batches", || {
        let deliveries = collector
            .batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        deliveries.len() == 3
    });
    wait_until(
        Duration::from_secs(2),
        "slow subscriber disconnected",
        || slow.disconnected.load(Ordering::SeqCst) == 1,
    );
    wait_until(
        Duration::from_secs(2),
        "panicking subscriber disconnected",
        || panic_sub.disconnected.load(Ordering::SeqCst) == 1,
    );
    let _ = release_tx.send(());
    let deliveries = collector
        .batches
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let deltas: Vec<String> = deliveries
        .iter()
        .flat_map(|delivery| delivery.batch.events.iter())
        .map(|event| match &event.payload {
            EventPayload::TurnTextDelta(payload) => payload.delta.clone(),
            other => panic!("expected turn.text.delta, got {other:?}"),
        })
        .collect();
    assert_eq!(deltas, vec!["one", "two", "three"]);
}

struct OrderContextHook {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
}

impl ContextHook for OrderContextHook {
    fn on_wake_sync(&self, _ctx: &WakeContext, _host: &dyn HookHost) -> Vec<ContextContribution> {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("sync:{}", self.name));
        Vec::new()
    }
    fn pre_retrieval(&self, _ctx: &WakeContext, _host: &dyn HookHost) {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("pre:{}", self.name));
    }
    fn inject_context(&self, _ctx: &WakeContext, _host: &dyn HookHost) -> Vec<ContextContribution> {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("inject:{}", self.name));
        Vec::new()
    }
}

#[test]
fn inv_thread_10_hooks_run_in_fixed_registration_order() {
    // INV-THREAD-10: hooks are invoked in fixed registration order.
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut registry = HookRegistry::new();
    registry.push_context(Arc::new(OrderContextHook {
        name: "a",
        log: Arc::clone(&log),
    }));
    registry.push_context(Arc::new(OrderContextHook {
        name: "b",
        log: Arc::clone(&log),
    }));
    let driver = ScriptedDriver::new(vec![text_events("done")]);
    let harness = build_thread_with_hooks(
        driver,
        Arc::new(std::sync::RwLock::new(registry)),
        SchedulerConfig::default(),
    );
    send_text(&harness.thread, "hello");
    harness
        .scheduler
        .pump(std::slice::from_ref(&harness.thread), 1);
    wait_until(Duration::from_secs(2), "reply", || {
        harness
            .thread
            .history()
            .expect("history")
            .iter()
            .any(|message| message.source() == &MessageSource::Model)
    });
    let log = log.lock().unwrap_or_else(PoisonError::into_inner).clone();
    assert_eq!(
        log,
        vec!["sync:a", "sync:b", "pre:a", "pre:b", "inject:a", "inject:b"]
    );
}

struct StaticToolHook {
    specs: Vec<ToolSpec>,
}

impl ToolHook for StaticToolHook {
    fn tool_specs(&self, _thread_id: &ThreadId) -> Vec<ToolSpec> {
        self.specs.clone()
    }
}

#[test]
fn inv_tool_3_missing_tool_notice_is_projection_only_and_classification_change_is_silent() {
    // INV-TOOL-3: waitability is not persisted; missing/renamed tools referenced
    // in canonical history trigger a deterministic tail notice only in model
    // projection, while classification changes for the same name are silent.
    let call_id = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d").expect("call id");
    let thread_id = ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("thread id");
    let user_id = MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e").expect("message id");
    let history = vec![
        Message::from_parts(
            user_id.clone(),
            thread_id.clone(),
            Some(agos_domain::MessageItemType::User),
            MessageSource::User,
            vec![ContentBlock::text("run old", Provenance::User)],
            true,
            user_id.to_string(),
            None,
            Timestamp::from_unix_millis(1),
        ),
        Message::new(
            MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f").expect("msg"),
            thread_id.clone(),
            MessageSource::Model,
            vec![ContentBlock::tool_call(
                call_id.clone(),
                "old_tool",
                "{}",
                Provenance::Model {
                    driver: "scripted".to_owned(),
                    model: "scripted".to_owned(),
                },
            )],
            false,
            "reply",
            Timestamp::from_unix_millis(2),
        ),
    ];
    let record = ToolCallRecord {
        call_id: call_id.clone(),
        turn_id: TurnId::parse("turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("turn"),
        reply_message_id: MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f")
            .expect("msg"),
        provider_call_id: None,
        tool_name: "old_tool".to_owned(),
        input: json!({}),
        idempotency_key: call_id.to_string(),
        status: ToolCallStatus::Completed,
        result: Some(json!({"output": "ok"})),
        error: None,
        started_at: Timestamp::from_unix_millis(2),
        finished_at: Some(Timestamp::from_unix_millis(2)),
    };
    let payload = ToolCallStartedPayload {
        call_id: call_id.to_string(),
        turn_id: record.turn_id.to_string(),
        reply_message_id: record.reply_message_id.to_string(),
        provider_call_id: None,
        tool_name: "old_tool".to_owned(),
        input: agos_domain::JsonValue::Object(BTreeMap::new()),
        idempotency_key: call_id.to_string(),
        attempt: 1,
    };
    let serialized = serde_json::to_value(EventPayload::ToolCallStarted(payload)).expect("json");
    assert!(serialized.get("waitability").is_none());

    for (specs, expect_notice) in [
        (
            vec![ToolSpec::new(
                "new_tool",
                json!({}),
                ToolWaitability::Waitable,
            )],
            true,
        ),
        (
            vec![ToolSpec::new(
                "old_tool",
                json!({}),
                ToolWaitability::NonWaitable,
            )],
            false,
        ),
    ] {
        let driver = ScriptedDriver::new(vec![text_events("ok")]);
        let mut registry = HookRegistry::new();
        registry.push_tool(Arc::new(StaticToolHook { specs }));
        let harness = build_thread_with_hooks(
            Arc::clone(&driver) as Arc<dyn ModelDriver>,
            Arc::new(std::sync::RwLock::new(registry)),
            SchedulerConfig::default(),
        );
        let input = agos_thread::ThreadRestoreInput {
            thread: agos_domain::Thread::from_parts(
                harness.thread.id().clone(),
                harness.thread.bot_id().clone(),
                Some("restored".to_owned()),
                None,
                128,
                ThreadStatus::Active,
                Timestamp::from_unix_millis(1),
            ),
            messages: history.clone(),
            events: Vec::new(),
            pending_inbox: Vec::new(),
            tool_calls: vec![record.clone()],
            turns: Vec::new(),
            checkpoints: Vec::new(),
            resume_counts: BTreeMap::new(),
            terminal_error: None,
            interrupted_suspended: false,
            steer_changed_inbox_ids: Vec::new(),
        };
        let thread = Thread::restore(input, harness.deps.clone()).expect("restore");
        send_text(&thread, "continue");
        harness.scheduler.pump(std::slice::from_ref(&thread), 1);
        wait_until(Duration::from_secs(2), "model request captured", || {
            !driver
                .requests
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        });
        let requests = driver
            .requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let request = requests.first().expect("request");
        let projected = request.projected_messages();
        let last = projected.last().expect("last projected message");
        let last_text = last
            .content()
            .iter()
            .filter_map(ContentBlock::text_content)
            .collect::<String>();
        assert_eq!(
            last_text.contains("<agos_tool_unavailable>"),
            expect_notice,
            "unexpected tool unavailable projection: {last_text}"
        );
        if expect_notice {
            assert!(last_text.contains("\"tools\":[\"old_tool\"]"));
            assert_eq!(
                last_text,
                "<agos_tool_unavailable>{\"message\":\"Some tools referenced in conversation history are unavailable in the current tool registry and cannot be called.\",\"tools\":[\"old_tool\"]}</agos_tool_unavailable>"
            );
        }
        // Canonical history prefix is not rewritten by projection-only notices.
        let restored_history = thread.history().expect("history");
        assert_eq!(&restored_history[..2], history.as_slice());
        assert!(restored_history.iter().all(|message| {
            message.content().iter().all(|block| {
                block
                    .text_content()
                    .is_none_or(|text| !text.contains("<agos_tool_unavailable>"))
            })
        }));
    }
}

#[test]
fn restore_with_history_events_does_not_republish_thread_created() {
    // INV-THREAD-4, INV-PERSIST-2: restored durable history implies the
    // initial thread.created was already published; publish_created is a no-op
    // and must not duplicate the creation event.
    let driver = ScriptedDriver::new(Vec::new());
    let harness = build_thread(driver);
    let original_events = Arc::new(CollectorSubscriber {
        batches: Mutex::new(Vec::new()),
    });
    harness
        .thread
        .subscribe(
            SubscribeOptions {
                queue_capacity: Some(64),
            },
            original_events.clone(),
        )
        .expect("subscribe original");
    harness.thread.publish_created().expect("publish created");
    wait_until(Duration::from_secs(2), "created event delivered", || {
        original_events
            .batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .flat_map(|delivery| delivery.batch.events.iter())
            .any(|event| event.kind == EventKind::ThreadCreated)
    });
    let created = original_events
        .batches
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .flat_map(|delivery| delivery.batch.events.iter())
        .find(|event| event.kind == EventKind::ThreadCreated)
        .cloned()
        .expect("thread.created event");
    let input = agos_thread::ThreadRestoreInput {
        thread: harness.thread.entity().expect("entity"),
        messages: Vec::new(),
        events: vec![created],
        pending_inbox: Vec::new(),
        tool_calls: Vec::new(),
        turns: Vec::new(),
        checkpoints: Vec::new(),
        resume_counts: BTreeMap::new(),
        terminal_error: None,
        interrupted_suspended: false,
        steer_changed_inbox_ids: Vec::new(),
    };
    let restored = Thread::restore(input, harness.deps.clone()).expect("restore");
    let restored_events = Arc::new(CollectorSubscriber {
        batches: Mutex::new(Vec::new()),
    });
    restored
        .subscribe(
            SubscribeOptions {
                queue_capacity: Some(64),
            },
            restored_events.clone(),
        )
        .expect("subscribe restored");
    restored.publish_created().expect("publish_created no-op");
    emit_delta(&restored, "after-restore-marker");
    wait_until(Duration::from_secs(2), "restored marker delivered", || {
        restored_events
            .batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .flat_map(|delivery| delivery.batch.events.iter())
            .any(|event| event.kind == EventKind::TurnTextDelta)
    });
    let delivered: Vec<EventKind> = restored_events
        .batches
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .flat_map(|delivery| delivery.batch.events.iter())
        .map(|event| event.kind)
        .collect();
    assert!(
        delivered
            .iter()
            .all(|kind| *kind != EventKind::ThreadCreated),
        "restored thread must not republish thread.created: {delivered:?}"
    );
}

struct ReentrantDisconnectSubscriber {
    thread: Arc<Thread>,
    delivery_entered_tx: Mutex<Option<Sender<()>>>,
    delivery_release_rx: Mutex<Option<Receiver<()>>>,
    disconnect_entered_tx: Mutex<Option<Sender<()>>>,
    disconnect_release_rx: Mutex<Option<Receiver<()>>>,
    observed_status: Mutex<Option<ThreadStatus>>,
    disconnected: AtomicUsize,
}

impl ThreadSubscriber for ReentrantDisconnectSubscriber {
    fn on_delivery(&self, _delivery: &ThreadEventDelivery) {
        if let Some(tx) = self
            .delivery_entered_tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = tx.send(());
        }
        if let Some(rx) = self
            .delivery_release_rx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }
    }

    fn on_disconnected(&self, _subscription_id: &agos_domain::SubscriptionId) {
        self.disconnected.fetch_add(1, Ordering::SeqCst);
        if let Some(tx) = self
            .disconnect_entered_tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = tx.send(());
        }
        if let Some(rx) = self
            .disconnect_release_rx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = rx.recv_timeout(Duration::from_secs(3));
        }
        // Re-enter the Thread API from the subscriber callback: this must not
        // deadlock even though the disconnect originated from a publish/lane.
        *self
            .observed_status
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(self.thread.status());
    }
}

#[test]
fn inv_thread_10_disconnect_callbacks_are_async_isolated_and_reentrant() {
    // INV-THREAD-10, INV-PROTO-4: full-queue disconnect notifications run
    // asynchronously on the injected executor, never under a Thread/registry
    // lock; blocking or re-entering Thread APIs in on_disconnected cannot block
    // publish, shutdown, or other subscribers.
    let harness = build_thread(ScriptedDriver::new(Vec::new()));
    let collector = Arc::new(CollectorSubscriber {
        batches: Mutex::new(Vec::new()),
    });
    harness
        .thread
        .subscribe(
            SubscribeOptions {
                queue_capacity: Some(64),
            },
            collector.clone(),
        )
        .expect("collector subscribe");
    let (delivery_entered_tx, delivery_entered_rx) = mpsc::channel();
    let (delivery_release_tx, delivery_release_rx) = mpsc::channel();
    let (disconnect_entered_tx, disconnect_entered_rx) = mpsc::channel();
    let (disconnect_release_tx, disconnect_release_rx) = mpsc::channel();
    let subscriber = Arc::new(ReentrantDisconnectSubscriber {
        thread: harness.thread.clone(),
        delivery_entered_tx: Mutex::new(Some(delivery_entered_tx)),
        delivery_release_rx: Mutex::new(Some(delivery_release_rx)),
        disconnect_entered_tx: Mutex::new(Some(disconnect_entered_tx)),
        disconnect_release_rx: Mutex::new(Some(disconnect_release_rx)),
        observed_status: Mutex::new(None),
        disconnected: AtomicUsize::new(0),
    });
    harness
        .thread
        .subscribe(
            SubscribeOptions {
                queue_capacity: Some(1),
            },
            subscriber.clone(),
        )
        .expect("slow subscriber subscribe");
    emit_delta(&harness.thread, "one");
    delivery_entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("first delivery entered slow subscriber");
    emit_delta(&harness.thread, "two");
    let start = Instant::now();
    emit_delta(&harness.thread, "three");
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "queue overflow publish must not block on on_disconnected"
    );
    disconnect_entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("disconnect callback entered asynchronously");
    // Callback is blocked; another publish and collector delivery still complete.
    emit_delta(&harness.thread, "four");
    wait_until(Duration::from_secs(2), "collector unaffected", || {
        collector
            .batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
            == 4
    });
    assert_eq!(subscriber.disconnected.load(Ordering::SeqCst), 1);
    let _ = delivery_release_tx.send(());
    let _ = disconnect_release_tx.send(());
    wait_until(
        Duration::from_secs(2),
        "disconnect reentrant status",
        || {
            subscriber
                .observed_status
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some()
        },
    );
    assert_eq!(
        *subscriber
            .observed_status
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
        Some(ThreadStatus::Active)
    );

    // shutdown/disconnect_all also schedules callbacks asynchronously.
    let (shutdown_entered_tx, shutdown_entered_rx) = mpsc::channel();
    let (shutdown_release_tx, shutdown_release_rx) = mpsc::channel();
    let shutdown_sub = Arc::new(ReentrantDisconnectSubscriber {
        thread: harness.thread.clone(),
        delivery_entered_tx: Mutex::new(None),
        delivery_release_rx: Mutex::new(None),
        disconnect_entered_tx: Mutex::new(Some(shutdown_entered_tx)),
        disconnect_release_rx: Mutex::new(Some(shutdown_release_rx)),
        observed_status: Mutex::new(None),
        disconnected: AtomicUsize::new(0),
    });
    harness
        .thread
        .subscribe(SubscribeOptions::default(), shutdown_sub.clone())
        .expect("shutdown subscriber");
    let start = Instant::now();
    harness.thread.shutdown();
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "shutdown must not synchronously wait on on_disconnected"
    );
    shutdown_entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("shutdown callback entered");
    let _ = shutdown_release_tx.send(());
    wait_until(Duration::from_secs(2), "shutdown callback done", || {
        shutdown_sub.disconnected.load(Ordering::SeqCst) == 1
            && shutdown_sub
                .observed_status
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some()
    });
}

struct ContributionHook;

impl ContextHook for ContributionHook {
    fn on_wake_sync(&self, ctx: &WakeContext, _host: &dyn HookHost) -> Vec<ContextContribution> {
        let id = MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a71").expect("id");
        vec![ContextContribution {
            message: Message::from_parts(
                id,
                ctx.thread_id.clone(),
                None,
                MessageSource::Memory,
                vec![ContentBlock::text(
                    "synchronized memory delta",
                    Provenance::Memory,
                )],
                false,
                "memory-sync",
                None,
                Timestamp::from_unix_millis(10),
            ),
        }]
    }

    fn inject_context(&self, ctx: &WakeContext, _host: &dyn HookHost) -> Vec<ContextContribution> {
        let id = MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a72").expect("id");
        vec![ContextContribution {
            message: Message::from_parts(
                id,
                ctx.thread_id.clone(),
                None,
                MessageSource::Memory,
                vec![ContentBlock::text(
                    "injected memory context",
                    Provenance::Memory,
                )],
                false,
                "memory-context",
                None,
                Timestamp::from_unix_millis(11),
            ),
        }]
    }
}

struct PanicContextHook;

impl ContextHook for PanicContextHook {
    fn on_wake_sync(&self, _ctx: &WakeContext, _host: &dyn HookHost) -> Vec<ContextContribution> {
        panic!("context hook panic must degrade");
    }
}

#[test]
fn inv_thread_10_context_hook_contributions_and_panic_degrade_are_isolated() {
    // INV-THREAD-10: context hook contributions append to model projection
    // tail in wake order; hook panics degrade with diagnostics and never poison
    // the Thread lane.
    let driver = ScriptedDriver::new(vec![text_events("reply")]);
    let mut registry = HookRegistry::new();
    registry.push_context(Arc::new(ContributionHook));
    registry.push_context(Arc::new(PanicContextHook));
    let harness = build_thread_with_hooks(
        Arc::clone(&driver) as Arc<dyn ModelDriver>,
        Arc::new(std::sync::RwLock::new(registry)),
        SchedulerConfig::default(),
    );
    send_text(&harness.thread, "hello");
    harness
        .scheduler
        .pump(std::slice::from_ref(&harness.thread), 1);
    wait_until(Duration::from_secs(2), "model request captured", || {
        !driver
            .requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    });
    {
        let requests = driver
            .requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let request = requests.first().expect("request");
        let texts: Vec<String> = request
            .messages()
            .iter()
            .flat_map(|message| {
                message
                    .content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
            .collect();
        let sync_pos = texts
            .iter()
            .position(|text| text == "synchronized memory delta")
            .expect("on_wake_sync contribution in projection");
        let ctx_pos = texts
            .iter()
            .position(|text| text == "injected memory context")
            .expect("inject_context contribution in projection");
        assert!(
            sync_pos < ctx_pos,
            "wake contribution precedes injected context"
        );
        let last_two: Vec<&Message> = request
            .messages()
            .iter()
            .rev()
            .take(2)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        assert_eq!(last_two[0].source(), &MessageSource::Memory);
        assert_eq!(last_two[1].source(), &MessageSource::Memory);
        assert_eq!(last_two[0].content()[0].provenance(), &Provenance::Memory);
        assert_eq!(last_two[1].content()[0].provenance(), &Provenance::Memory);
    }
    wait_until(Duration::from_secs(2), "model reply", || {
        harness
            .thread
            .history()
            .expect("history")
            .iter()
            .any(|message| message.source() == &MessageSource::Model)
    });
    let diagnostics = harness.thread.hook_diagnostics().expect("diagnostics");
    assert!(
        diagnostics
            .iter()
            .any(|entry| entry.contains("context.on_wake_sync panicked")),
        "diagnostics: {diagnostics:?}"
    );
    // Projection-only contributions do not rewrite canonical history.
    let history = harness.thread.history().expect("history");
    assert!(
        history
            .iter()
            .all(|message| { message.source() != &MessageSource::Memory })
    );
}

#[test]
fn inv_thread_8_and_inv_persist_2_fork_snapshot_copies_events_with_source_marker() {
    // INV-THREAD-8, INV-PERSIST-2, INV-THREAD-4: fork copies determined
    // history events with copied_from carrying only the source Thread marker,
    // preserves prefix/order, excludes thread.forked, and fork-of-fork copies
    // the prior fork's copied history + hint.
    let driver = ScriptedDriver::new(vec![text_events("source reply")]);
    let harness = build_thread(Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let source_events = Arc::new(CollectorSubscriber {
        batches: Mutex::new(Vec::new()),
    });
    harness
        .thread
        .subscribe(
            SubscribeOptions {
                queue_capacity: Some(64),
            },
            source_events.clone(),
        )
        .expect("source subscribe");
    send_text(&harness.thread, "source hello");
    harness
        .scheduler
        .pump(std::slice::from_ref(&harness.thread), 1);
    wait_until(Duration::from_secs(2), "source reply", || {
        harness
            .thread
            .history()
            .expect("history")
            .iter()
            .any(|message| message.source() == &MessageSource::Model)
    });
    let source_kinds: Vec<EventKind> = source_events
        .batches
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .flat_map(|delivery| delivery.batch.events.iter())
        .map(|event| event.kind)
        .collect();
    assert!(
        source_kinds
            .iter()
            .position(|kind| *kind == EventKind::InboxEnqueued)
            .is_some_and(|enqueued| source_kinds
                .iter()
                .position(|kind| *kind == EventKind::InboxDelivered)
                .is_some_and(|delivered| enqueued < delivered))
    );
    let source_snapshot = harness.thread.fork_snapshot().expect("fork snapshot");
    assert_eq!(source_snapshot.bot_id, *harness.thread.bot_id());
    let expected_copied_kinds: Vec<EventKind> = source_snapshot
        .events
        .iter()
        .filter(|event| {
            !matches!(
                event.kind,
                EventKind::ThreadCreated
                    | EventKind::ThreadForked
                    | EventKind::ThreadTerminated
                    | EventKind::ThreadDeleted
                    | EventKind::BotDeleted
            )
        })
        .map(|event| event.kind)
        .collect();
    assert!(!expected_copied_kinds.is_empty());

    let fork_entity = agos_domain::Thread::from_parts(
        harness.deps.ids.next_thread_id(),
        source_snapshot.bot_id.clone(),
        Some("fork".to_owned()),
        Some(harness.thread.id().clone()),
        128,
        ThreadStatus::Active,
        Timestamp::from_unix_millis(1_700_000_000_500),
    );
    let fork = Thread::new(fork_entity.clone(), harness.deps.clone());
    let fork_outcome = fork
        .populate_from_snapshot(source_snapshot.clone())
        .expect("populate fork");
    assert_eq!(
        fork_outcome.events.first().expect("created").kind,
        EventKind::ThreadCreated
    );
    assert_eq!(
        fork_outcome.events.first().expect("created").payload.kind(),
        EventKind::ThreadCreated
    );
    let copied: Vec<_> = fork_outcome
        .events
        .iter()
        .filter(|event| event.copied_from.is_some())
        .collect();
    assert_eq!(copied.len(), fork_outcome.copied_event_count as usize);
    assert!(copied.len() >= 4);
    for event in &copied {
        let copied_from = event.copied_from.as_ref().expect("copied_from");
        assert_eq!(&copied_from.source_thread_id, harness.thread.id());
    }
    let copied_kinds: Vec<EventKind> = copied.iter().map(|event| event.kind).collect();
    assert_eq!(copied_kinds, expected_copied_kinds);
    let forked_event = fork_outcome
        .events
        .iter()
        .find(|event| event.kind == EventKind::ThreadForked)
        .expect("thread.forked");
    match &forked_event.payload {
        EventPayload::ThreadForked(ThreadForkedPayload {
            source_thread_id,
            copied: copied_summary,
            ..
        }) => {
            assert_eq!(source_thread_id, &harness.thread.id().to_string());
            let summary = copied_summary.as_ref().expect("copied summary");
            assert_eq!(summary.event_count, fork_outcome.copied_event_count);
        }
        other => panic!("expected thread.forked, got {other:?}"),
    }
    let fork_hint_id = fork_outcome.fork_hint_message_id.expect("hint id");
    let fork_history = fork.history().expect("fork history");
    let hint = fork_history.last().expect("hint");
    assert_eq!(hint.id(), &fork_hint_id);
    let hint_text = hint.content()[0].text_content().expect("hint text");
    assert!(hint_text.contains(&format!(
        "<agos_forked source_thread_id=\"{}\">",
        harness.thread.id()
    )));
    assert!(!hint_text.contains("source_seq"));
    let hint_metadata: serde_json::Value =
        serde_json::from_str(hint.metadata().expect("hint metadata")).expect("hint metadata JSON");
    assert_eq!(
        hint_metadata["source_thread_id"],
        harness.thread.id().to_string()
    );
    assert!(hint_metadata.get("source_seq").is_none());
    let fork_hint_content = hint.content().to_vec();
    let source_history = harness.thread.history().expect("source history");
    for (source, copied) in source_history
        .iter()
        .zip(&fork_history[..source_history.len()])
    {
        assert_eq!(copied.item_type(), source.item_type());
        assert_eq!(copied.source(), source.source());
        assert_eq!(copied.content(), source.content());
        assert_eq!(copied.wake(), source.wake());
        assert_eq!(copied.thread_id(), fork.id());
    }
    assert!(fork.inbox().expect("fork inbox").is_empty());
    assert!(fork.tool_calls().expect("fork tools").is_empty());

    // Fork-of-fork copies the first fork's history (including its hint) and
    // never copies thread.forked wrappers.
    let fork2_entity = agos_domain::Thread::from_parts(
        harness.deps.ids.next_thread_id(),
        source_snapshot.bot_id.clone(),
        Some("fork2".to_owned()),
        Some(fork.id().clone()),
        128,
        ThreadStatus::Active,
        Timestamp::from_unix_millis(1_700_000_000_600),
    );
    let fork2 = Thread::new(fork2_entity.clone(), harness.deps.clone());
    let fork2_outcome = fork2
        .populate_from_snapshot(fork.fork_snapshot().expect("fork snapshot"))
        .expect("fork of fork");
    assert!(fork2_outcome.events.iter().all(|event| {
        event.kind != EventKind::ThreadForked || event.thread_id.as_ref() == Some(fork2.id())
    }));
    let fork2_copied: Vec<_> = fork2_outcome
        .events
        .iter()
        .filter(|event| event.copied_from.is_some())
        .collect();
    assert!(fork2_copied.iter().all(|event| {
        event
            .copied_from
            .as_ref()
            .is_some_and(|copied| &copied.source_thread_id == fork.id())
    }));
    let fork2_history = fork2.history().expect("fork2 history");
    let copied_hint = fork2_history
        .iter()
        .find(|message| message.content() == fork_hint_content.as_slice())
        .expect("fork2 copies prior fork hint");
    assert_eq!(copied_hint.thread_id(), fork2.id());
    assert_eq!(fork2_history.len(), fork_history.len() + 1);
}

#[test]
fn inv_thread_9_tombstone_rejects_late_extension_and_timer_writes() {
    // INV-THREAD-9: after a tombstone, extension events/timer/late commits must
    // not append any event or message; terminated -> deleted upgrade remains legal.
    let harness = build_thread(ScriptedDriver::new(Vec::new()));
    let collector = Arc::new(CollectorSubscriber {
        batches: Mutex::new(Vec::new()),
    });
    harness
        .thread
        .subscribe(SubscribeOptions::default(), collector.clone())
        .expect("subscribe");
    let cause = TombstoneCausePayload {
        kind: TombstoneCauseKindPayload::ThreadDelete,
        root_thread_id: Some(harness.thread.id().to_string()),
        bot_id: None,
    };
    let deleted = harness
        .thread
        .close(CloseOperation::Delete, cause, None)
        .expect("delete");
    assert!(deleted.affected);
    assert_eq!(
        deleted.events.last().expect("tombstone").kind,
        EventKind::ThreadDeleted
    );
    wait_until(Duration::from_secs(2), "tombstone delivered", || {
        collector
            .batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .flat_map(|delivery| delivery.batch.events.iter())
            .any(|event| event.kind == EventKind::ThreadDeleted)
    });
    let batches_before = collector
        .batches
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .len();
    let err = harness
        .thread
        .commit(|tx| {
            tx.emit_event(EventPayload::ExecutionInterrupted(
                agos_domain::events::ExecutionInterruptedPayload {
                    reason: "late".to_owned(),
                },
            ));
            Ok(())
        })
        .expect_err("late commit after tombstone must fail");
    assert!(matches!(err, ThreadError::Conflict(_)));
    harness
        .thread
        .on_extension_event(EventPayload::ExecutionInterrupted(
            agos_domain::events::ExecutionInterruptedPayload {
                reason: "late-extension".to_owned(),
            },
        ));
    harness.thread.on_extension_timer(ThreadTimerKey::Custom {
        thread_id: harness.thread.id().clone(),
        key: "late-timer".to_owned(),
    });
    // Barrier: a conflict commit is processed after the async extension events.
    assert!(matches!(
        harness.thread.commit(|_| Ok(())),
        Err(ThreadError::Conflict(_))
    ));
    let batches_after = collector
        .batches
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .len();
    assert_eq!(
        batches_after, batches_before,
        "no events may be published after tombstone"
    );
}

fn test_message_id(n: u16) -> MessageId {
    MessageId::parse(format!("msg_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("message id")
}

fn client_text_item(n: u16, text: &str, wake: bool) -> InboxItem {
    InboxItem::new(
        test_message_id(n),
        InboxItemType::User,
        DeliveryMode::Steer,
        wake,
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        vec![ContentBlock::text(
            text,
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )],
        test_message_id(n).to_string(),
        None,
        Timestamp::from_unix_millis(1_700_000_000_100 + u64::from(n)),
    )
}

fn client_item_payload(item: &InboxItem) -> InboxItemPayload {
    InboxItemPayload {
        id: item.id.to_string(),
        item_type: ItemTypePayload::User,
        delivery: DeliveryPayload::Steer,
        wake: item.wake,
        source: MessageSourcePayload::Client {
            client_id: "cli".to_owned(),
        },
        content: vec![ContentBlockPayload::Text {
            text: item
                .content
                .iter()
                .find_map(ContentBlock::text_content)
                .unwrap_or_default()
                .to_owned(),
            provenance: ProvenancePayload::Client {
                client_id: "cli".to_owned(),
            },
        }],
        dedup_key: item.dedup_key.clone(),
        metadata: None,
        created_at: item.created_at.as_unix_millis(),
    }
}

fn client_message_from_item(thread_id: &ThreadId, item: &InboxItem) -> Message {
    Message::from_parts(
        item.id.clone(),
        thread_id.clone(),
        Some(MessageItemType::User),
        item.source.clone(),
        item.content.clone(),
        item.wake,
        item.dedup_key.clone(),
        item.metadata.clone(),
        item.created_at,
    )
}

fn client_message_payload(message: &Message) -> MessagePayload {
    MessagePayload {
        id: message.id().to_string(),
        thread_id: message.thread_id().to_string(),
        item_type: Some(ItemTypePayload::User),
        source: MessageSourcePayload::Client {
            client_id: "cli".to_owned(),
        },
        content: vec![ContentBlockPayload::Text {
            text: message
                .content()
                .iter()
                .find_map(ContentBlock::text_content)
                .unwrap_or_default()
                .to_owned(),
            provenance: ProvenancePayload::Client {
                client_id: "cli".to_owned(),
            },
        }],
        wake: message.wake(),
        dedup_key: message.dedup_key().to_owned(),
        metadata: None,
        created_at: message.created_at().as_unix_millis(),
    }
}

#[test]
fn inv_persist_5_and_inv_thread_9_marker_only_interrupt_is_idempotent_and_not_recovered() {
    // INV-PERSIST-1/5, INV-THREAD-9: a delivered input with no model.requested
    // is interrupted marker-only (execution.interrupted), preserves pending
    // inbox/history, repeated interrupt and recovery are no-ops, a new wake send
    // clears the suspension and executes, and tombstoned threads reject interrupt.
    let driver = ScriptedDriver::new(vec![text_events("new send reply")]);
    let harness = build_thread(driver);
    let entity = harness.thread.entity().expect("entity");
    let delivered = client_text_item(1, "delivered no request", true);
    let pending = client_text_item(2, "pending keep", true);
    let delivered_message = client_message_from_item(entity.id(), &delivered);
    let created_at = Timestamp::from_unix_millis(1_700_000_000_000);
    let events = vec![
        EventEnvelope {
            kind: EventKind::ThreadCreated,
            bot_id: entity.bot_id().clone(),
            thread_id: Some(entity.id().clone()),
            payload: EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: entity.title().map(str::to_owned),
                parent_thread_id: None,
                priority: entity.priority(),
            }),
            created_at,
            copied_from: None,
        },
        EventEnvelope {
            kind: EventKind::InboxEnqueued,
            bot_id: entity.bot_id().clone(),
            thread_id: Some(entity.id().clone()),
            payload: EventPayload::InboxEnqueued(InboxEnqueuedPayload {
                item: client_item_payload(&delivered),
            }),
            created_at: delivered.created_at,
            copied_from: None,
        },
        EventEnvelope {
            kind: EventKind::InboxDelivered,
            bot_id: entity.bot_id().clone(),
            thread_id: Some(entity.id().clone()),
            payload: EventPayload::InboxDelivered(InboxDeliveredPayload {
                inbox_id: delivered.id.to_string(),
                item_type: ItemTypePayload::User,
                message: client_message_payload(&delivered_message),
            }),
            created_at: delivered.created_at,
            copied_from: None,
        },
        EventEnvelope {
            kind: EventKind::InboxEnqueued,
            bot_id: entity.bot_id().clone(),
            thread_id: Some(entity.id().clone()),
            payload: EventPayload::InboxEnqueued(InboxEnqueuedPayload {
                item: client_item_payload(&pending),
            }),
            created_at: pending.created_at,
            copied_from: None,
        },
    ];
    let restored = Thread::restore(
        agos_thread::ThreadRestoreInput {
            thread: entity.clone(),
            messages: vec![delivered_message.clone()],
            events,
            pending_inbox: vec![pending.clone()],
            tool_calls: Vec::new(),
            turns: Vec::new(),
            checkpoints: Vec::new(),
            resume_counts: BTreeMap::new(),
            terminal_error: None,
            interrupted_suspended: false,
            steer_changed_inbox_ids: Vec::new(),
        },
        harness.deps.clone(),
    )
    .expect("restore");
    let collector = Arc::new(CollectorSubscriber {
        batches: Mutex::new(Vec::new()),
    });
    restored
        .subscribe(
            SubscribeOptions {
                queue_capacity: Some(64),
            },
            collector.clone(),
        )
        .expect("subscribe");
    assert!(restored.interrupt().expect("first interrupt"));
    wait_until(Duration::from_secs(2), "interrupt marker delivered", || {
        !collector
            .batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    });
    let first_events: Vec<EventEnvelope> = collector
        .batches
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .flat_map(|delivery| delivery.batch.events.iter().cloned())
        .collect();
    assert_eq!(first_events.len(), 1);
    assert_eq!(first_events[0].kind, EventKind::ExecutionInterrupted);
    assert_eq!(
        first_events[0].payload,
        EventPayload::ExecutionInterrupted(agos_domain::events::ExecutionInterruptedPayload {
            reason: "user".to_owned(),
        })
    );
    assert_eq!(restored.status(), ThreadStatus::Active);
    assert_eq!(restored.inbox().expect("inbox"), vec![pending.clone()]);
    assert_eq!(
        restored.history().expect("history"),
        vec![delivered_message.clone()]
    );

    // Repeated interrupt is an idempotent no-op with no new events.
    assert!(!restored.interrupt().expect("repeat interrupt"));
    assert_eq!(
        collector
            .batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .flat_map(|delivery| delivery.batch.events.iter())
            .count(),
        1
    );

    // Restart recovery does not resume the interrupted delivered input.
    let recovery = restored
        .recover(agos_thread::RecoveryInput {
            now: Timestamp::from_unix_millis(1_700_000_002_000),
            max_restart_resume_attempts: 10,
        })
        .expect("recover");
    assert!(recovery.events.is_empty());
    assert!(recovery.resumed.is_none());
    assert!(recovery.exhausted.is_none());
    assert!(!recovery.runnable);
    assert_eq!(
        restored.history().expect("history"),
        vec![delivered_message]
    );
    assert_eq!(restored.inbox().expect("inbox"), vec![pending]);

    // A new wake send clears suspension and executes while preserving pending work.
    send_text(&restored, "new send after interrupt");
    harness
        .scheduler
        .pump(std::slice::from_ref(&restored), 1_700_000_003_000);
    wait_until(Duration::from_secs(2), "new send reply", || {
        restored.history().expect("history").iter().any(|message| {
            message
                .content()
                .iter()
                .any(|block| block.text_content() == Some("new send reply"))
        })
    });

    // Tombstoned thread interrupt returns false and appends no events.
    restored
        .close(
            CloseOperation::Delete,
            TombstoneCausePayload {
                kind: TombstoneCauseKindPayload::ThreadDelete,
                root_thread_id: Some(entity.id().to_string()),
                bot_id: None,
            },
            None,
        )
        .expect("close");
    wait_until(Duration::from_secs(2), "tombstone delivered", || {
        collector
            .batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .flat_map(|delivery| delivery.batch.events.iter())
            .any(|event| event.kind == EventKind::ThreadDeleted)
    });
    let count_before = collector
        .batches
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .flat_map(|delivery| delivery.batch.events.iter())
        .count();
    assert!(!restored.interrupt().expect("tombstoned interrupt"));
    let count_after = collector
        .batches
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .flat_map(|delivery| delivery.batch.events.iter())
        .count();
    assert_eq!(count_after, count_before);
}
