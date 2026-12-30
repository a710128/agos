//! M2 kernel runtime integration tests.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md,
//! docs/architecture/persistence.md, docs/architecture/models.md,
//! docs/architecture/scheduler.md, docs/architecture/tools.md
//!
//! The M1-stage INV-KERNEL-5 single-flight guard is superseded in M2 by the
//! complete global+pool slot model (INV-SCHED-1); M2 tests below assert slots
//! directly instead of the retired M1 single-flight behavior.

mod common;

use agos_domain::events::{
    EventPayload, ExecutionInterruptedPayload, ThreadTombstonePayload, TombstoneCauseKindPayload,
    TombstoneCausePayload, TombstoneOperationPayload,
};
use agos_domain::{
    Bot, ContentBlock, CopiedFrom, DeliveryMode, DeterministicIdGenerator, EventEnvelope,
    EventKind, FinishReason, IdGenerator, Message, MessageId, MessageSource, Provenance,
    SubscribeOptions, ThreadEventBatch, ThreadEventDelivery, ThreadId, ThreadSubscriber, Timestamp,
    ToolCallId, ToolCallStatus, TurnId,
};
use agos_kernel::{
    Clock, Kernel, KernelConfig, KernelError, PreRetrievalHook, PreRetrievalSnapshot,
    SchedulerConfig, SendMessageRequest, TimerMode,
};
use agos_model::{
    MockDriver, MockOutcome, MockScript, MockStep, ModelDriver, ModelError, ModelEvent, ModelInput,
    ModelStream, ToolCallDelta,
};
use agos_storage::{EventQuery, Storage};
use agos_thread::{HookHost, ThreadTimerKey, ToolHook, ToolStartContext, ToolWaitability};
use common::{
    SeedToolCall, ToolOkStatus, append_events, event, new_test_kernel, new_test_kernel_with_fake,
    seed_inbox_delivered, seed_inbox_enqueued, seed_model_failed, seed_model_requested,
    seed_model_responded, seed_tool_completed,
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

struct ManualClock {
    now: Arc<AtomicU64>,
}

impl ManualClock {
    fn new(start: u64) -> (Self, Arc<AtomicU64>) {
        let now = Arc::new(AtomicU64::new(start));
        (
            Self {
                now: Arc::clone(&now),
            },
            now,
        )
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.now.load(Ordering::SeqCst))
    }
}

fn make_kernel(storage: Storage, driver: Arc<dyn ModelDriver>) -> (Kernel, Arc<AtomicU64>) {
    make_kernel_with_config(storage, driver, SchedulerConfig::default())
}

fn make_kernel_with_config(
    storage: Storage,
    driver: Arc<dyn ModelDriver>,
    scheduler: SchedulerConfig,
) -> (Kernel, Arc<AtomicU64>) {
    let (clock, now) = ManualClock::new(1_700_000_000_000);
    let kernel = new_test_kernel(
        KernelConfig::new(
            storage,
            driver,
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_000_000)),
        )
        .with_scheduler_config(scheduler)
        .with_timer_mode(TimerMode::Manual),
    );
    (kernel, now)
}

fn make_kernel_with_fake(
    storage: Storage,
    driver: Arc<dyn ModelDriver>,
) -> (Kernel, Arc<AtomicU64>, Arc<agos_tools::FakeToolController>) {
    let (clock, now) = ManualClock::new(1_700_000_000_000);
    let (kernel, controller) = new_test_kernel_with_fake(
        KernelConfig::new(
            storage,
            driver,
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_000_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    (kernel, now, controller)
}

fn wait_until(timeout: Duration, what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    loop {
        if check() {
            return;
        }
        if Instant::now() >= deadline {
            panic!("timed out waiting for {what}");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn send_text(kernel: &Kernel, thread_id: &ThreadId, text: &str, wake: bool) -> Message {
    send_text_with(kernel, thread_id, text, DeliveryMode::Steer, wake)
}

fn send_text_with(
    kernel: &Kernel,
    thread_id: &ThreadId,
    text: &str,
    delivery: DeliveryMode,
    wake: bool,
) -> Message {
    let outcome = kernel
        .send_message(
            SendMessageRequest::new(
                thread_id.clone(),
                MessageSource::Client {
                    client_id: "cli".to_owned(),
                },
                vec![ContentBlock::text(
                    text,
                    Provenance::Client {
                        client_id: "cli".to_owned(),
                    },
                )],
            )
            .with_delivery(delivery)
            .with_wake(wake),
        )
        .expect("send");
    outcome.message
}

#[derive(Default)]
struct Collector {
    events: Mutex<Vec<EventEnvelope>>,
}

impl Collector {
    fn attach(kernel: &Kernel, thread_id: &ThreadId) -> Arc<Self> {
        let collector = Arc::new(Self::default());
        kernel
            .subscribe_thread(
                thread_id,
                SubscribeOptions {
                    queue_capacity: Some(1024),
                },
                collector.clone(),
            )
            .expect("subscribe raw thread stream")
            .expect("thread exists");
        collector
    }
    fn events(&self) -> Vec<EventEnvelope> {
        lock(&self.events).clone()
    }
}

impl ThreadSubscriber for Collector {
    fn on_delivery(&self, delivery: &ThreadEventDelivery) {
        lock(&self.events).extend(delivery.batch.events.iter().cloned());
    }
}

struct PreRetrievalRecord {
    thread_id: ThreadId,
    turn_id: TurnId,
    trigger_message_id: MessageId,
    messages: Vec<Message>,
}

struct RecordingHook {
    records: Arc<Mutex<Vec<PreRetrievalRecord>>>,
    sequence: Arc<Mutex<Vec<String>>>,
}

impl PreRetrievalHook for RecordingHook {
    fn pre_retrieve(&self, snapshot: PreRetrievalSnapshot<'_>) {
        lock(&self.sequence).push("hook".to_owned());
        lock(&self.records).push(PreRetrievalRecord {
            thread_id: snapshot.thread_id.clone(),
            turn_id: snapshot.turn_id.clone(),
            trigger_message_id: snapshot.trigger_message_id.clone(),
            messages: snapshot.messages.to_vec(),
        });
    }
}

fn response(chunks: &[&str], reason: FinishReason) -> MockStep {
    MockStep::new(MockOutcome::response(
        chunks.iter().map(|s| (*s).to_owned()),
        reason,
    ))
}

fn tool_step(calls: Vec<(u32, &str, Value)>) -> MockStep {
    let deltas = calls
        .into_iter()
        .map(|(index, name, input)| {
            ToolCallDelta::new(index, input.to_string())
                .with_call_id(format!("provider-{index}"))
                .with_name(name)
        })
        .collect::<Vec<_>>();
    MockStep::new(
        MockOutcome::response(Vec::<String>::new(), FinishReason::ToolCalls)
            .with_tool_call_deltas(deltas),
    )
}

fn setup_thread(kernel: &Kernel) -> (Bot, agos_domain::Thread) {
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let thread = kernel
        .create_thread(bot.id(), Some("main".to_owned()))
        .expect("thread");
    wait_until(Duration::from_secs(3), "setup bot/thread persisted", || {
        kernel
            .storage()
            .get_bot(bot.id())
            .is_ok_and(|bot| bot.is_some())
            && kernel
                .storage()
                .get_thread(thread.id())
                .is_ok_and(|thread| thread.is_some())
    });
    (bot, thread)
}

#[test]
fn m2_basic_turn_runtime_streams_events_and_publishes_step_best_effort() {
    // INV-THREAD-1, INV-PERSIST-1, INV-MODEL-2: only the neutral ModelDriver
    // boundary is invoked; events publish immediately for subscribers while
    // storage persists asynchronously on a best-effort basis.
    let driver = Arc::new(MockDriver::new(
        MockScript::new(vec![MockStep::new(
            MockOutcome::response(["hel", "lo"], FinishReason::Stop)
                .with_usage(json!({"input_tokens": 3})),
        )])
        .with_name("script-basic"),
    ));
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    let collector = Collector::attach(&kernel, thread.id());
    let input = send_text(&kernel, thread.id(), "hello", true);
    wait_until(Duration::from_secs(3), "basic turn completed", || {
        kernel
            .storage()
            .checkpoints(thread.id())
            .expect("checkpoints")
            .len()
            == 1
    });
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].id(), input.id());
    assert_eq!(
        history[0].item_type(),
        Some(agos_domain::MessageItemType::User)
    );
    assert_eq!(history[1].source(), &MessageSource::Model);
    assert_eq!(history[1].content()[0].text_content(), Some("hello"));
    assert!(matches!(
        history[1].content()[0].provenance(),
        Provenance::Model { driver, model } if driver == "mock" && model == "script-basic"
    ));
    wait_until(Duration::from_secs(2), "turn events", || {
        collector
            .events()
            .iter()
            .any(|event| event.kind == EventKind::TurnCompleted)
    });
    let events = collector.events();
    let turn_events: Vec<&EventEnvelope> = events
        .iter()
        .filter(|event| {
            matches!(
                event.kind,
                EventKind::TurnStarted
                    | EventKind::TurnBlockStarted
                    | EventKind::TurnTextDelta
                    | EventKind::TurnCompleted
                    | EventKind::TurnFailed
            )
        })
        .collect();
    assert_eq!(
        turn_events.first().map(|event| event.kind),
        Some(EventKind::TurnStarted)
    );
    assert_eq!(
        turn_events.last().map(|event| event.kind),
        Some(EventKind::TurnCompleted)
    );
    // Raw stream also carries durable/model/inbox events, not just turn events.
    assert!(
        events
            .iter()
            .any(|event| event.kind == EventKind::InboxDelivered)
    );
    assert!(
        events
            .iter()
            .any(|event| event.kind == EventKind::ModelRequested)
    );
    let checkpoint = kernel
        .storage()
        .latest_checkpoint(thread.id())
        .expect("cp")
        .expect("cp");
    assert_eq!(checkpoint.consumed_message_ids, vec![input.id().clone()]);
    assert_eq!(driver.consumed_steps(), 1);
}

#[test]
fn m2_tool_loop_executes_fake_echo_and_continues_model() {
    let script = MockScript::new(vec![
        tool_step(vec![(0, "fake_echo", json!({"text": "hi"}))]),
        MockStep::new(MockOutcome::response(["done"], FinishReason::Stop)).with_expect(
            agos_model::RequestExpectation::subset(json!({
                "messages": [
                    {"content": [{"type": "text", "text": "go"}]},
                    {"content": [{"type": "tool_call", "name": "fake_echo"}]},
                    {"content": [{"type": "tool_result", "content": "hi"}]}
                ]
            })),
        ),
    ])
    .with_name("tool-loop");
    let driver = Arc::new(MockDriver::new(script));
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "go", true);
    wait_until(Duration::from_secs(3), "tool loop reply", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.source() == &MessageSource::Model
                    && m.content().iter().any(|b| b.text_content() == Some("done"))
            })
    });
    let calls = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(calls[0].tool_name, "fake_echo");
    assert_eq!(calls[0].provider_call_id.as_deref(), Some("provider-0"));
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history.len(), 4);
    let tool_msg = &history[2];
    assert_eq!(
        tool_msg.source(),
        &MessageSource::Tool {
            name: "fake_echo".to_owned()
        }
    );
    assert!(matches!(
        &tool_msg.content()[0],
        ContentBlock::ToolResult {
            is_error: false,
            ..
        }
    ));
    assert_eq!(driver.consumed_steps(), 2);
    wait_until(Duration::from_secs(3), "tool loop trace persisted", || {
        kernel
            .storage()
            .model_trace(thread.id())
            .is_ok_and(|trace| trace.len() == 4)
    });
    let trace = kernel.storage().model_trace(thread.id()).expect("trace");
    assert_eq!(trace.len(), 4);
}

#[test]
fn m2_fake_tools_error_and_execution_failure_and_truncation() {
    let script = MockScript::new(vec![
        tool_step(vec![
            (0, "fake_echo", json!({"text": "abc", "max_output": 2})),
            (1, "fake_echo", json!({"text": "x", "error": "tool bad"})),
            (
                2,
                "fake_gate",
                json!({"open": true, "execution_error": true}),
            ),
        ]),
        response(&["finished"], FinishReason::Stop),
    ]);
    let driver = Arc::new(MockDriver::new(script));
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "run", true);
    wait_until(Duration::from_secs(3), "tools finished", || {
        let calls = kernel
            .storage()
            .tool_calls_for_thread(thread.id())
            .expect("calls");
        calls.len() == 3
            && calls
                .iter()
                .all(|c| c.status != agos_domain::ToolCallStatus::Started)
    });
    let calls = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls");
    let echo = calls
        .iter()
        .find(|c| c.call_id == calls[0].call_id)
        .unwrap();
    assert_eq!(echo.status, agos_domain::ToolCallStatus::Completed);
    let result = echo.result().expect("result").expect("some");
    assert_eq!(result["truncated"], json!(true));
    let error_call = calls
        .iter()
        .find(|c| c.tool_name == "fake_echo" && c.call_id != echo.call_id)
        .expect("error call");
    assert_eq!(error_call.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        error_call.error().expect("error").expect("some").agos_code,
        "tool_error"
    );
    let failed = calls
        .iter()
        .find(|c| c.tool_name == "fake_gate")
        .expect("gate");
    assert_eq!(failed.status, agos_domain::ToolCallStatus::Failed);
    assert_eq!(
        failed.error().expect("error").expect("some").agos_code,
        "tool_execution_failed"
    );
}

use agos_model::{CancellationToken, ToolCallDelta as Delta};
use std::collections::VecDeque;

struct QueueDriver {
    steps: Mutex<VecDeque<Vec<ModelEvent>>>,
    requests: Mutex<Vec<ModelInput>>,
}

impl QueueDriver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(VecDeque::new()),
            requests: Mutex::new(Vec::new()),
        })
    }
    fn push(&self, events: Vec<ModelEvent>) {
        lock(&self.steps).push_back(events);
    }
    fn push_text(&self, text: &str) {
        self.push(text_events(text));
    }
    fn push_tools(&self, calls: Vec<(&str, Value)>) {
        self.push(tool_events(calls));
    }
    fn requests(&self) -> Vec<ModelInput> {
        lock(&self.requests).clone()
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
        lock(&self.requests).push(request.clone());
        let events = lock(&self.steps)
            .pop_front()
            .unwrap_or_else(|| text_events("default"));
        Ok(Box::new(VecStream {
            events: events.into(),
        }))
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

fn tool_events(calls: Vec<(&str, Value)>) -> Vec<ModelEvent> {
    let mut events = Vec::new();
    for (index, (name, input)) in calls.into_iter().enumerate() {
        events.push(ModelEvent::ToolCallDelta(
            Delta::new(index as u32, input.to_string())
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

fn error_event(code: &str, message: &str, retryable: bool) -> Vec<ModelEvent> {
    vec![ModelEvent::Error(
        ModelError::failed(message)
            .with_agos_code(code)
            .with_retryable(retryable),
    )]
}

#[test]
fn m2_retry_backoff_zero_persistence_and_retry_exhausted() {
    // INV-MODEL-3, INV-PERSIST-1/3: retryable failures stay in memory only,
    // retry after deterministic backoff, and reuse the same open turn.
    let retry = agos_kernel::RetryPolicy {
        max_retry_attempts: 2,
        max_timeout_retries: -1,
        initial_delay_ms: 100,
        backoff_multiplier: 1,
        max_delay_ms: 100,
        jitter_fraction: 0.0,
        retry_after_max_ms: 900_000,
    };
    let config = SchedulerConfig {
        retry,
        ..SchedulerConfig::default()
    };
    let driver = QueueDriver::new();
    driver.push(error_event("transient", "first", true));
    driver.push(error_event("transient", "second", true));
    driver.push_text("ok");
    let (kernel, now) = make_kernel_with_config(
        Storage::open_in_memory().expect("storage"),
        driver.clone(),
        config,
    );
    let (_bot, thread) = setup_thread(&kernel);
    let base = now.load(Ordering::SeqCst);
    send_text(&kernel, thread.id(), "hi", true);
    wait_until(Duration::from_secs(3), "first retry scheduled", || {
        kernel
            .scheduler_metrics()
            .expect("metrics")
            .queues
            .retry_wait
            == 1
    });
    let metrics = kernel.scheduler_metrics().expect("metrics");
    assert_eq!(metrics.retry_count, 1);
    wait_until(
        Duration::from_secs(3),
        "initial retry events persisted",
        || {
            kernel
                .read_events(&EventQuery::default())
                .is_ok_and(|events| {
                    events.len() == 5
                        && events.iter().any(|e| e.kind == EventKind::BotCreated)
                        && events.iter().any(|e| e.kind == EventKind::ModelRequested)
                })
        },
    );
    let events = kernel.read_events(&EventQuery::default()).expect("events");
    // Bot global events and Thread durable batches share one FIFO async
    // best-effort storage writer, so bot.created lands before later
    // thread.created while Thread-local event order remains deterministic;
    // storage is still not awaited and no transaction/ack guarantee applies.
    let thread_kinds: Vec<EventKind> = events
        .iter()
        .filter(|e| e.kind != EventKind::BotCreated)
        .map(|e| e.kind)
        .collect();
    assert_eq!(
        thread_kinds,
        vec![
            EventKind::ThreadCreated,
            EventKind::InboxEnqueued,
            EventKind::InboxDelivered,
            EventKind::ModelRequested,
        ]
    );
    let deadline = base + 100;
    now.store(deadline, Ordering::SeqCst);
    kernel.advance_time_to(deadline).expect("advance");
    wait_until(Duration::from_secs(3), "second retry scheduled", || {
        kernel.scheduler_metrics().expect("metrics").retry_count == 2
    });
    let metrics = kernel.scheduler_metrics().expect("metrics");
    assert_eq!(metrics.queues.retry_wait, 1);
    let deadline2 = deadline + 100;
    now.store(deadline2, Ordering::SeqCst);
    kernel.advance_time_to(deadline2).expect("advance 2");
    wait_until(Duration::from_secs(3), "retry succeeds", || {
        kernel.thread_history(thread.id()).expect("history").len() == 2
    });
    let requests = driver.requests();
    assert_eq!(requests.len(), 3);
    wait_until(Duration::from_secs(3), "retry response persisted", || {
        kernel
            .read_events(&EventQuery::default())
            .is_ok_and(|events| {
                events
                    .iter()
                    .filter(|e| e.kind == EventKind::ModelResponded)
                    .count()
                    == 1
                    && events.iter().all(|e| e.kind != EventKind::ModelFailed)
            })
    });
    let events = kernel.read_events(&EventQuery::default()).expect("events");
    assert_eq!(
        events
            .iter()
            .filter(|e| e.kind == EventKind::ModelRequested)
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.kind == EventKind::ModelResponded)
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.kind == EventKind::ModelFailed)
            .count(),
        0
    );
    let trace = kernel.storage().model_trace(thread.id()).expect("trace");
    assert_eq!(trace.len(), 2);
}

#[test]
fn m2_retry_exhausted_and_timeout_subclass_limits() {
    let retry = agos_kernel::RetryPolicy {
        max_retry_attempts: 0,
        max_timeout_retries: 0,
        initial_delay_ms: 10,
        backoff_multiplier: 2,
        max_delay_ms: 100,
        jitter_fraction: 0.2,
        retry_after_max_ms: 900_000,
    };
    let config = SchedulerConfig {
        retry,
        ..SchedulerConfig::default()
    };
    let driver = QueueDriver::new();
    driver.push(error_event("model_unavailable", "boom", true));
    let (kernel, _now) = make_kernel_with_config(
        Storage::open_in_memory().expect("storage"),
        driver.clone(),
        config.clone(),
    );
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "hi", true);
    wait_until(Duration::from_secs(3), "retry exhausted", || {
        kernel
            .storage()
            .read_events(&EventQuery::default())
            .expect("events")
            .iter()
            .any(|e| e.kind == EventKind::ModelFailed)
    });
    let events = kernel.read_events(&EventQuery::default()).expect("events");
    let failed: Vec<_> = events
        .iter()
        .filter(|e| e.kind == EventKind::ModelFailed)
        .collect();
    assert_eq!(failed.len(), 1);
    assert_eq!(
        failed[0].payload["error"]["agos_code"],
        json!("retry_exhausted")
    );
    assert_eq!(failed[0].payload["error"]["retryable"], json!(false));
    assert_eq!(driver.requests().len(), 1);

    // Timeout class limit independently exhausts timeout errors.
    let driver2 = QueueDriver::new();
    driver2.push(error_event("request_timeout", "slow", true));
    let (kernel2, _now2) = make_kernel_with_config(
        Storage::open_in_memory().expect("storage"),
        driver2.clone(),
        config,
    );
    let (_bot2, thread2) = setup_thread(&kernel2);
    send_text(&kernel2, thread2.id(), "hi", true);
    wait_until(Duration::from_secs(3), "timeout exhausted", || {
        kernel2
            .read_events(&EventQuery::default())
            .expect("events")
            .iter()
            .any(|e| e.kind == EventKind::ModelFailed)
    });
    assert_eq!(driver2.requests().len(), 1);
    let failed = kernel2
        .read_events(&EventQuery::default())
        .expect("events")
        .into_iter()
        .find(|e| e.kind == EventKind::ModelFailed)
        .expect("failed");
    assert_eq!(
        failed.payload["error"]["agos_code"],
        json!("retry_exhausted")
    );
}

#[test]
fn m2_wait_background_shell_suppresses_notification_and_returns_result() {
    // INV-SCHED-2, INV-TOOL-1, INV-PERSIST-1/2/4: wait consumes background job
    // result without duplicate synthetic notification.
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "background": true}),
    )]);
    driver.push_text("background started");
    let (kernel, _now, fake_tools) =
        make_kernel_with_fake(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "run", true);
    wait_until(Duration::from_secs(3), "background shell started", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("background started"))
            })
    });
    let calls = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls");
    let shell_call = calls
        .iter()
        .find(|c| c.tool_name == "fake_shell")
        .expect("shell call");
    let job_id = shell_call.call_id.clone();
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Running);
    assert!(job.background);
    let metrics = kernel.scheduler_metrics().expect("metrics");
    assert_eq!(metrics.jobs.running, 1);
    assert_eq!(metrics.slots.global.used, 0);

    driver.push_tools(vec![(
        "wait",
        json!({"job_id": job_id.to_string(), "timeout_ms": 5000}),
    )]);
    driver.push_text("wait handled");
    send_text(&kernel, thread.id(), "wait", true);
    wait_until(Duration::from_secs(3), "wait registered", || {
        let calls = kernel
            .storage()
            .tool_calls_for_thread(thread.id())
            .expect("calls");
        calls.iter().any(|c| c.tool_name == "wait")
    });
    let wait_call = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls")
        .into_iter()
        .find(|c| c.tool_name == "wait")
        .expect("wait");
    assert_eq!(wait_call.status, agos_domain::ToolCallStatus::Started);
    fake_tools.release_job(job_id.as_str());
    wait_until(Duration::from_secs(3), "wait result", || {
        let calls = kernel
            .storage()
            .tool_calls_for_thread(thread.id())
            .expect("calls");
        calls
            .iter()
            .find(|c| c.call_id == wait_call.call_id)
            .is_some_and(|c| c.status != agos_domain::ToolCallStatus::Started)
    });
    let wait_record = kernel
        .storage()
        .get_tool_call(&wait_call.call_id)
        .expect("call")
        .expect("exists");
    assert_eq!(wait_record.status, agos_domain::ToolCallStatus::Completed);
    let result = wait_record.result().expect("result").expect("some");
    assert_eq!(result["status"], json!("completed"));
    assert_eq!(result["output"], json!("block completed"));
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Completed);
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::ConsumedByWait
    );
    assert!(
        kernel
            .thread_inbox(thread.id())
            .expect("inbox")
            .iter()
            .all(|e| e.item.id != job.notification_id.clone().unwrap())
    );
    wait_until(Duration::from_secs(3), "continuation after wait", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("wait handled"))
            })
    });
}

#[test]
fn m2_wait_timeout_returns_success_and_keeps_job_running() {
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "background": true}),
    )]);
    driver.push_text("bg");
    let (kernel, now, fake_tools) =
        make_kernel_with_fake(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "run", true);
    wait_until(Duration::from_secs(3), "bg started", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| m.content().iter().any(|b| b.text_content() == Some("bg")))
    });
    let job_id = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls")
        .into_iter()
        .find(|c| c.tool_name == "fake_shell")
        .expect("shell")
        .call_id;
    driver.push_tools(vec![(
        "wait",
        json!({"job_id": job_id.to_string(), "timeout_ms": 100}),
    )]);
    driver.push_text("after timeout");
    send_text(&kernel, thread.id(), "wait", true);
    wait_until(Duration::from_secs(3), "wait registered", || {
        kernel
            .storage()
            .tool_calls_for_thread(thread.id())
            .expect("calls")
            .iter()
            .any(|c| c.tool_name == "wait")
    });
    wait_until(
        Duration::from_secs(3),
        "wait timeout timer scheduled",
        || kernel.active_timer_token_count() > 0,
    );
    let base = now.load(Ordering::SeqCst);
    now.store(base + 100, Ordering::SeqCst);
    kernel.advance_time_to(base + 100).expect("advance");
    wait_until(Duration::from_secs(3), "wait timeout result", || {
        kernel
            .storage()
            .tool_calls_for_thread(thread.id())
            .expect("calls")
            .iter()
            .any(|c| c.tool_name == "wait" && c.status == agos_domain::ToolCallStatus::Completed)
    });
    let wait_call = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls")
        .into_iter()
        .find(|c| c.tool_name == "wait")
        .expect("wait");
    assert_eq!(wait_call.status, agos_domain::ToolCallStatus::Completed);
    let result = wait_call.result().expect("result").expect("some");
    assert_eq!(result["timed_out"], json!(true));
    assert_eq!(result["metadata"]["status"], json!("running"));
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Running);
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::Pending
    );
    wait_until(Duration::from_secs(3), "continuation after timeout", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("after timeout"))
            })
    });
    // After timeout, the job still completes and delivers a synthetic notification.
    driver.push_text("notification handled");
    fake_tools.release_job(job_id.as_str());
    wait_until(Duration::from_secs(3), "job completed", || {
        kernel
            .storage()
            .get_background_job(&job_id)
            .expect("job")
            .expect("exists")
            .status
            == agos_domain::JobStatus::Completed
    });
    wait_until(Duration::from_secs(3), "notification delivered", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.item_type() == Some(agos_domain::MessageItemType::Synthetic)
                    && m.content()
                        .iter()
                        .any(|b| b.text_content().is_some_and(|t| t.contains("<shell")))
            })
    });
}

#[test]
fn m2_wait_invalid_targets_return_tool_errors_without_wait_edges() {
    let driver = QueueDriver::new();
    driver.push_tools(vec![
        (
            "wait",
            json!({"job_id": "call_0190a1b2-c3d4-7e5f-8a9b-000000000001"}),
        ),
        ("wait", json!({"job_id": "not-a-call-id"})),
    ]);
    driver.push_text("done");
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "bad waits", true);
    wait_until(Duration::from_secs(3), "wait errors completed", || {
        let calls = kernel
            .storage()
            .tool_calls_for_thread(thread.id())
            .expect("calls");
        calls.len() == 2
            && calls
                .iter()
                .all(|c| c.status == agos_domain::ToolCallStatus::Completed)
    });
    let calls = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls");
    for call in calls {
        assert_eq!(call.status, agos_domain::ToolCallStatus::Completed);
        assert!(call.error().expect("error").is_some());
    }
    assert!(
        kernel
            .scheduler_wait_call_ids(thread.id(), thread.id())
            .expect("edges")
            .is_none()
    );
    wait_until(Duration::from_secs(3), "reply after errors", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| m.content().iter().any(|b| b.text_content() == Some("done")))
    });
}

#[test]
fn m2_fake_shell_foreground_block_and_thread_background_conversion() {
    let driver = QueueDriver::new();
    driver.push_tools(vec![("fake_shell", json!({"command": "block"}))]);
    driver.push_text("continued");
    let (kernel, _now, fake_tools) =
        make_kernel_with_fake(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "run", true);
    wait_until(
        Duration::from_secs(3),
        "foreground shell job started",
        || {
            kernel
                .storage()
                .running_jobs(thread.id())
                .expect("jobs")
                .len()
                == 1
        },
    );
    let job_id = kernel.storage().running_jobs(thread.id()).expect("jobs")[0]
        .job_id
        .clone();
    let snap = kernel
        .scheduler_thread_snapshot(thread.id())
        .expect("snapshot")
        .expect("thread");
    assert!(matches!(
        snap.phase,
        Some(agos_kernel::ThreadPhase::RunningTools)
    ));
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert!(!job.background);
    let converted = kernel.background_thread(thread.id()).expect("background");
    assert_eq!(converted, vec![job_id.clone()]);
    wait_until(
        Duration::from_secs(3),
        "background conversion persisted",
        || {
            kernel
                .storage()
                .get_background_job(&job_id)
                .ok()
                .flatten()
                .is_some_and(|job| {
                    job.background
                        && job.notification_state == agos_domain::NotificationState::Pending
                })
                && kernel
                    .storage()
                    .get_tool_call(&job_id)
                    .ok()
                    .flatten()
                    .is_some_and(|call| call.status == agos_domain::ToolCallStatus::Completed)
                && kernel
                    .read_events(&EventQuery::default())
                    .is_ok_and(|events| {
                        events
                            .iter()
                            .filter(|e| e.kind == EventKind::JobBackgrounded)
                            .count()
                            == 1
                    })
        },
    );
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert!(job.background);
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::Pending
    );
    let origin = kernel
        .storage()
        .get_tool_call(&job_id)
        .expect("call")
        .expect("exists");
    assert_eq!(origin.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        origin.result().expect("result").expect("some")["status"],
        json!("running")
    );
    // Second background call is an idempotent no-op without conversion events.
    let bg_events_before = kernel
        .read_events(&EventQuery::default())
        .expect("events")
        .iter()
        .filter(|e| e.kind == EventKind::JobBackgrounded)
        .count();
    assert!(
        kernel
            .background_thread(thread.id())
            .expect("again")
            .is_empty()
    );
    assert_eq!(
        kernel
            .read_events(&EventQuery::default())
            .expect("events")
            .iter()
            .filter(|e| e.kind == EventKind::JobBackgrounded)
            .count(),
        bg_events_before
    );
    wait_until(
        Duration::from_secs(3),
        "continuation after background",
        || {
            kernel
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|m| {
                    m.content()
                        .iter()
                        .any(|b| b.text_content() == Some("continued"))
                })
        },
    );
    // Reminder and later completion notification are delivered as synthetic input.
    driver.push_text("notified");
    fake_tools.release_job(job_id.as_str());
    wait_until(Duration::from_secs(3), "background job complete", || {
        kernel
            .storage()
            .get_background_job(&job_id)
            .expect("job")
            .expect("exists")
            .status
            == agos_domain::JobStatus::Completed
    });
    wait_until(Duration::from_secs(3), "notification turn done", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .filter(|m| m.item_type() == Some(agos_domain::MessageItemType::Synthetic))
            .count()
            >= 2
    });
}

#[test]
fn m2_fake_shell_execution_timeout_kills_work_and_returns_success() {
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "timeout": 50}),
    )]);
    driver.push_text("timeout continued");
    let (kernel, now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "run", true);
    wait_until(Duration::from_secs(3), "shell job started", || {
        kernel
            .storage()
            .running_jobs(thread.id())
            .expect("jobs")
            .len()
            == 1
    });
    let job_id = kernel.storage().running_jobs(thread.id()).expect("jobs")[0]
        .job_id
        .clone();
    let base = now.load(Ordering::SeqCst);
    now.store(base + 50, Ordering::SeqCst);
    kernel.advance_time_to(base + 50).expect("advance");
    wait_until(Duration::from_secs(3), "timeout tool result", || {
        kernel
            .storage()
            .get_tool_call(&job_id)
            .expect("call")
            .is_some_and(|c| c.status != agos_domain::ToolCallStatus::Started)
    });
    let call = kernel
        .storage()
        .get_tool_call(&job_id)
        .expect("call")
        .expect("exists");
    assert_eq!(call.status, agos_domain::ToolCallStatus::Completed);
    let result = call.result().expect("result").expect("some");
    assert_eq!(result["timeout"], json!(true));
    let output = result["output"].as_str().expect("output");
    assert!(output.contains("Timed out before completion"), "{output}");
    assert!(
        output.contains("Command exceeded timeout of 50 ms"),
        "{output}"
    );
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Completed);
    assert_eq!(job.timeout, Some(true));
    wait_until(Duration::from_secs(3), "continuation after timeout", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("timeout continued"))
            })
    });
}

#[test]
fn m2_fake_gate_blocks_concurrently_and_interrupt_cancels_without_slot() {
    // INV-THREAD-10: tools in the same Step run concurrently off-lane without
    // occupying the model slot; interrupt still cancels the blocked tool.
    let driver = QueueDriver::new();
    driver.push_tools(vec![
        ("fake_gate", json!({"gate_id": "gate-a"})),
        ("fake_echo", json!({"text": "fast"})),
    ]);
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "run", true);
    wait_until(
        Duration::from_secs(3),
        "echo finished while gate blocks",
        || {
            let calls = kernel
                .storage()
                .tool_calls_for_thread(thread.id())
                .expect("calls");
            calls.iter().any(|c| {
                c.tool_name == "fake_echo" && c.status == agos_domain::ToolCallStatus::Completed
            })
        },
    );
    let calls = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls");
    let gate = calls
        .iter()
        .find(|c| c.tool_name == "fake_gate")
        .expect("gate");
    assert_eq!(gate.status, agos_domain::ToolCallStatus::Started);
    let metrics = kernel.scheduler_metrics().expect("metrics");
    assert_eq!(metrics.slots.global.used, 0);
    assert_eq!(metrics.threads.running_tools, 1);
    // Pending non-waking input is preserved by interrupt while the tool is active.
    let pending = send_text(&kernel, thread.id(), "later", false);
    let interrupted = kernel
        .interrupt_thread(thread.id(), false)
        .expect("interrupt");
    assert!(interrupted);
    wait_until(Duration::from_secs(3), "interrupt persisted", || {
        kernel
            .storage()
            .read_events(&EventQuery {
                thread_id: Some(thread.id().clone()),
                ..EventQuery::default()
            })
            .expect("events")
            .iter()
            .any(|e| e.kind == EventKind::ExecutionInterrupted)
            && kernel
                .storage()
                .get_tool_call(&gate.call_id)
                .ok()
                .flatten()
                .is_some_and(|call| call.status == agos_domain::ToolCallStatus::Failed)
    });
    let gate = kernel
        .storage()
        .get_tool_call(&gate.call_id)
        .expect("call")
        .expect("exists");
    assert_eq!(gate.status, agos_domain::ToolCallStatus::Failed);
    assert_eq!(
        gate.error().expect("error").expect("some").agos_code,
        "cancelled"
    );
    let history = kernel.thread_history(thread.id()).expect("history");
    assert!(history.iter().any(|m| {
        m.source()
            == &MessageSource::Tool {
                name: "fake_gate".to_owned(),
            }
            && matches!(
                &m.content()[0],
                ContentBlock::ToolResult { is_error: true, .. }
            )
    }));
    let inbox = kernel.thread_inbox(thread.id()).expect("inbox");
    assert!(inbox.iter().any(|e| e.item.id == *pending.id()));
    let events = kernel.read_events(&EventQuery::default()).expect("events");
    assert!(
        events
            .iter()
            .any(|e| e.kind == EventKind::ExecutionInterrupted)
    );
    // Repeated interrupt is an idempotent no-op with no new events.
    let seq_before = kernel.storage().last_seq().expect("seq");
    assert!(!kernel.interrupt_thread(thread.id(), false).expect("again"));
    assert_eq!(kernel.storage().last_seq().expect("seq"), seq_before);
    let snapshot = kernel
        .thread_snapshot(thread.id())
        .expect("snap")
        .expect("thread");
    assert_eq!(snapshot.thread.status(), agos_domain::ThreadStatus::Active);
    // New send can start again after interrupt.
    driver.push_text("resumed after send");
    send_text(&kernel, thread.id(), "new", true);
    wait_until(Duration::from_secs(3), "reply after interrupt", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("resumed after send"))
            })
    });
}

type DriverHandler = dyn Fn(&ModelInput, &CancellationToken) -> Vec<ModelEvent> + Send + Sync;

struct FnDriver {
    handler: Arc<DriverHandler>,
    requests: Mutex<Vec<ModelInput>>,
}

impl FnDriver {
    fn new<F>(handler: F) -> Arc<Self>
    where
        F: Fn(&ModelInput, &CancellationToken) -> Vec<ModelEvent> + Send + Sync + 'static,
    {
        Arc::new(Self {
            handler: Arc::new(handler),
            requests: Mutex::new(Vec::new()),
        })
    }
    fn requests(&self) -> Vec<ModelInput> {
        lock(&self.requests).clone()
    }
}

impl ModelDriver for FnDriver {
    fn driver_name(&self) -> &str {
        "fn-driver"
    }
    fn model_name(&self) -> &str {
        "fn-model"
    }
    fn stream(&self, request: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        lock(&self.requests).push(request.clone());
        let events = (self.handler)(&request, request.cancellation());
        Ok(Box::new(VecStream {
            events: events.into(),
        }))
    }
}

#[test]
fn m2_fake_subagent_foreground_wait_edge_priority_and_result() {
    // INV-SCHED-4, INV-THREAD-5, INV-SCHED-2: foreground fake_subagent forms a
    // unique parent->child wait edge, boosts child priority, and holds no slot.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let state = Arc::new(Mutex::new(Some((entered_tx, release_rx))));
    let child_id_holder = Arc::new(Mutex::new(None::<String>));
    let driver = {
        let child_id_holder = Arc::clone(&child_id_holder);
        FnDriver::new(move |request, token| {
            let last = request.messages().last();
            let last_tool = last.and_then(|message| match message.source() {
                MessageSource::Tool { name } => Some(name.clone()),
                _ => None,
            });
            let last_text = last
                .map(|message| {
                    message
                        .content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            if last_tool.as_deref() == Some("fake_subagent") {
                return text_events("parent done");
            }
            if last_text.contains("start parent") {
                let child_id = lock(&child_id_holder).clone().expect("child id");
                return tool_events(vec![(
                    "fake_subagent",
                    json!({"description": "d", "prompt": "child task", "background": false, "thread_id": child_id}),
                )]);
            }
            if last_text.contains("child task") {
                let (entered_tx, release_rx) = {
                    let mut guard = lock(&state);
                    let Some(pair) = guard.take() else {
                        return text_events("child done");
                    };
                    pair
                };
                let _ = entered_tx.send(());
                loop {
                    match release_rx.recv_timeout(Duration::from_millis(5)) {
                        Ok(()) => break,
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                            if token.is_cancelled() {
                                return error_event("cancelled", "cancelled", false);
                            }
                        }
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
                return text_events("child done");
            }
            text_events("parent done")
        })
    };
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let bot = kernel
        .create_bot_with_priority(Some("assistant".to_owned()), Some(50))
        .expect("bot");
    let parent = kernel
        .create_thread(bot.id(), Some("parent".to_owned()))
        .expect("parent");
    let child = kernel
        .create_subthread(parent.id(), Some("child".to_owned()), Some(200))
        .expect("child");
    assert_eq!(child.priority(), 200);
    *lock(&child_id_holder) = Some(child.id().to_string());
    send_text(&kernel, parent.id(), "start parent", true);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("child model entered");
    wait_until(Duration::from_secs(2), "parent WaitingChild", || {
        kernel
            .scheduler_thread_snapshot(parent.id())
            .expect("snap")
            .is_some_and(|snap| {
                snap.phase == Some(agos_kernel::ThreadPhase::WaitingChild)
                    && snap.waiting_on == vec![child.id().clone()]
            })
    });
    let child_snap = kernel
        .scheduler_thread_snapshot(child.id())
        .expect("snap")
        .expect("child");
    assert_eq!(child_snap.waiter, Some(parent.id().clone()));
    assert_eq!(child_snap.effective_priority, 50);
    assert_eq!(child_snap.base_priority, 200);
    assert_eq!(
        child_snap.phase,
        Some(agos_kernel::ThreadPhase::RunningModel)
    );
    let edge = kernel
        .scheduler_wait_call_ids(parent.id(), child.id())
        .expect("edge")
        .expect("edge exists");
    assert_eq!(edge.len(), 1);
    let metrics = kernel.scheduler_metrics().expect("metrics");
    assert_eq!(metrics.threads.waiting_child, 1);
    assert_eq!(metrics.slots.global.used, 1);
    release_tx.send(()).expect("release child");
    wait_until(Duration::from_secs(3), "parent reply", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("parent done"))
            })
    });
    let parent_snap = kernel
        .scheduler_thread_snapshot(parent.id())
        .expect("snap")
        .expect("parent");
    assert_eq!(parent_snap.waiting_on, Vec::<ThreadId>::new());
    let child_snap = kernel
        .scheduler_thread_snapshot(child.id())
        .expect("snap")
        .expect("child");
    assert_eq!(child_snap.effective_priority, 200);
    assert!(
        kernel
            .scheduler_wait_call_ids(parent.id(), child.id())
            .expect("edge")
            .is_none()
    );
    wait_until(
        Duration::from_secs(3),
        "foreground subagent ledger persisted",
        || {
            let calls = kernel
                .storage()
                .tool_calls_for_thread(parent.id())
                .expect("calls");
            calls
                .iter()
                .find(|c| c.tool_name == "fake_subagent")
                .is_some_and(|call| {
                    call.status == agos_domain::ToolCallStatus::Completed
                        && kernel
                            .storage()
                            .get_background_job(&call.call_id)
                            .ok()
                            .flatten()
                            .is_some_and(|job| job.status == agos_domain::JobStatus::Completed)
                })
        },
    );
    let calls = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls");
    let sub_call = calls
        .iter()
        .find(|c| c.tool_name == "fake_subagent")
        .expect("sub call");
    assert_eq!(sub_call.status, agos_domain::ToolCallStatus::Completed);
    let result = sub_call.result().expect("result").expect("some");
    assert_eq!(result["thread_id"], json!(child.id().to_string()));
    assert_eq!(result["status"], json!("completed"));
    assert_eq!(result["output"], json!("child done"));
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Completed);
    assert!(job.notification_id.is_none());
    // Child model history contains its synthetic prompt and final answer.
    let child_history = kernel.thread_history(child.id()).expect("history");
    assert!(child_history.iter().any(|m| {
        m.content()
            .iter()
            .any(|b| b.text_content() == Some("child task"))
    }));
    assert!(child_history.iter().any(|m| {
        m.content()
            .iter()
            .any(|b| b.text_content() == Some("child done"))
    }));
}

#[test]
fn m2_fake_subagent_background_notification_and_concurrent_waits() {
    // INV-THREAD-5, INV-SCHED-2, INV-TOOL-1: concurrent waits share one edge and
    // wait result suppresses duplicate completion notifications.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let gate = Arc::new(Mutex::new(Some((entered_tx, release_rx))));
    let job_id_holder = Arc::new(Mutex::new(None::<ToolCallId>));
    let driver = {
        let gate = Arc::clone(&gate);
        let job_id_holder = Arc::clone(&job_id_holder);
        FnDriver::new(move |request, token| {
            let last_tool_name =
                request
                    .messages()
                    .last()
                    .and_then(|message| match message.source() {
                        MessageSource::Tool { name } => Some(name.clone()),
                        _ => None,
                    });
            if last_tool_name.as_deref() == Some("wait") {
                return text_events("waited");
            }
            if last_tool_name.as_deref() == Some("fake_subagent") {
                return text_events("bg parent done");
            }
            let last_text = request
                .messages()
                .last()
                .map(|message| {
                    message
                        .content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            if last_text.contains("start bg") {
                return tool_events(vec![(
                    "fake_subagent",
                    json!({"description": "d", "prompt": "child bg", "background": true}),
                )]);
            }
            if last_text.contains("please wait") {
                let job_id = lock(&job_id_holder).clone().expect("job id");
                let input = json!({"job_id": job_id.to_string()});
                return tool_events(vec![("wait", input.clone()), ("wait", input)]);
            }
            if last_text.contains("child bg") {
                let (entered_tx, release_rx) = {
                    let mut guard = lock(&gate);
                    let Some(pair) = guard.take() else {
                        return text_events("child bg done");
                    };
                    pair
                };
                let _ = entered_tx.send(());
                loop {
                    match release_rx.recv_timeout(Duration::from_millis(5)) {
                        Ok(()) => break,
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                            if token.is_cancelled() {
                                return error_event("cancelled", "cancelled", false);
                            }
                        }
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
                return text_events("child bg done");
            }
            text_events("bg parent done")
        })
    };
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, parent) = setup_thread(&kernel);
    send_text(&kernel, parent.id(), "start bg", true);
    wait_until(Duration::from_secs(3), "bg subagent job started", || {
        kernel
            .storage()
            .tool_calls_for_thread(parent.id())
            .expect("calls")
            .iter()
            .any(|c| c.tool_name == "fake_subagent")
            && kernel
                .storage()
                .get_background_job(
                    &kernel
                        .thread_handle(parent.id())
                        .expect("thread")
                        .tool_calls()
                        .expect("calls")
                        .into_iter()
                        .find(|c| c.tool_name == "fake_subagent")
                        .expect("subagent call")
                        .call_id,
                )
                .ok()
                .flatten()
                .is_some()
    });
    let sub_call = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .find(|c| c.tool_name == "fake_subagent")
        .expect("call");
    *lock(&job_id_holder) = Some(sub_call.call_id.clone());
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("child entered");
    wait_until(Duration::from_secs(3), "bg parent continuation", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("bg parent done"))
            })
    });
    // Parent may be idle now; send a new prompt calling two concurrent waits on the job.
    let child_thread = {
        let job = kernel
            .storage()
            .get_background_job(&sub_call.call_id)
            .expect("job")
            .expect("exists");
        job.child_thread_id.expect("child")
    };
    send_text(&kernel, parent.id(), "please wait", true);
    wait_until(
        Duration::from_secs(3),
        "two concurrent waits registered",
        || {
            let calls = kernel
                .storage()
                .tool_calls_for_thread(parent.id())
                .expect("calls");
            calls.iter().filter(|c| c.tool_name == "wait").count() == 2
                && kernel
                    .scheduler_wait_call_ids(parent.id(), &child_thread)
                    .expect("edge")
                    .is_some_and(|ids| ids.len() == 2)
        },
    );
    let waits: Vec<_> = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .filter(|c| c.tool_name == "wait")
        .collect();
    assert_eq!(waits.len(), 2);
    let edge = kernel
        .scheduler_wait_call_ids(parent.id(), &child_thread)
        .expect("edge")
        .expect("edge");
    assert_eq!(edge.len(), 2);
    release_tx.send(()).expect("release child");
    wait_until(Duration::from_secs(3), "two wait completions", || {
        let calls = kernel
            .storage()
            .tool_calls_for_thread(parent.id())
            .expect("calls");
        calls
            .iter()
            .filter(|c| c.tool_name == "wait")
            .all(|c| c.status == agos_domain::ToolCallStatus::Completed)
    });
    let calls = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls");
    for wait_call in calls.iter().filter(|c| c.tool_name == "wait") {
        let result = wait_call.result().expect("result").expect("some");
        assert_eq!(result["status"], json!("completed"));
        assert_eq!(result["output"], json!("child bg done"));
    }
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Completed);
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::ConsumedByWait
    );
    assert!(
        kernel
            .scheduler_wait_call_ids(parent.id(), &child_thread)
            .expect("edge")
            .is_none()
    );
    wait_until(Duration::from_secs(3), "wait continuation", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("waited"))
            })
    });
    let history = kernel.thread_history(parent.id()).expect("history");
    assert!(!history.iter().any(|m| {
        m.item_type() == Some(agos_domain::MessageItemType::Synthetic)
            && m.content()
                .iter()
                .any(|b| b.text_content().is_some_and(|t| t.contains("<subagent")))
    }));
}

#[test]
fn m2_fork_thread_copies_prefix_and_does_not_copy_background_jobs() {
    // INV-THREAD-8, INV-PERSIST-2: fork copies determined history with a stable
    // model prefix and an empty active background ledger.
    let driver = QueueDriver::new();
    driver.push_text("source reply");
    driver.push_text("fork reply");
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, source) = setup_thread(&kernel);
    let user = send_text(&kernel, source.id(), "source hello", true);
    wait_until(Duration::from_secs(3), "source reply", || {
        kernel.thread_history(source.id()).expect("history").len() == 2
    });
    let source_history = kernel.thread_history(source.id()).expect("history");
    let fork = kernel
        .fork_thread(source.id(), Some("fork".to_owned()), None)
        .expect("fork");
    assert_eq!(fork.thread.parent_thread_id(), Some(source.id()));
    let fork_history = kernel.thread_history(fork.thread.id()).expect("history");
    assert!(fork_history.iter().any(|m| {
        m.content()
            .iter()
            .any(|b| b.text_content().is_some_and(|t| t.contains("<agos_forked")))
    }));
    assert!(fork_history.iter().any(|m| {
        m.item_type() == Some(agos_domain::MessageItemType::User)
            && m.content()[0].text_content() == Some("source hello")
    }));
    assert!(
        kernel
            .thread_inbox(fork.thread.id())
            .expect("inbox")
            .is_empty()
    );
    send_text(&kernel, fork.thread.id(), "fork hello", true);
    wait_until(Duration::from_secs(3), "fork reply", || {
        kernel
            .thread_history(fork.thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("fork reply"))
            })
    });
    let requests = driver.requests();
    assert_eq!(requests.len(), 2);
    let source_projection = ModelInput::new(source_history.clone()).normalized_json();
    let fork_projection = requests[1].normalized_json();
    let source_messages = source_projection["messages"].as_array().expect("messages");
    let fork_messages = fork_projection["messages"].as_array().expect("messages");
    assert_eq!(&fork_messages[..source_messages.len()], source_messages);
    assert_eq!(source_history[0].id(), user.id());
    let events = kernel
        .read_events(&EventQuery {
            thread_id: Some(fork.thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert!(events.iter().any(|e| e.kind == EventKind::ThreadForked));
    let fork_jobs = kernel
        .storage()
        .background_jobs(&agos_storage::BackgroundJobQuery {
            thread_id: Some(fork.thread.id().clone()),
            ..Default::default()
        })
        .expect("jobs");
    assert!(fork_jobs.is_empty());
}

#[test]
fn m2_inbox_steer_batch_queue_fifo_controls_and_cancel() {
    let driver = QueueDriver::new();
    driver.push_text("r1");
    driver.push_text("r2");
    driver.push_text("r3");
    driver.push_text("r4");
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    // Steer batch merges all pending steer items in enqueue order.
    let m1 = send_text(&kernel, thread.id(), "before-1", false);
    let m2 = send_text(&kernel, thread.id(), "before-2", false);
    let trigger = send_text(&kernel, thread.id(), "trigger", true);
    wait_until(Duration::from_secs(3), "steer batch reply", || {
        kernel.thread_history(thread.id()).expect("history").len() == 4
    });
    let requests = driver.requests();
    assert_eq!(
        requests[0]
            .messages()
            .iter()
            .filter_map(|m| m.content().iter().find_map(ContentBlock::text_content))
            .collect::<Vec<_>>(),
        vec!["before-1", "before-2", "trigger"]
    );
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history[0].id(), m1.id());
    assert_eq!(history[1].id(), m2.id());
    assert_eq!(history[2].id(), trigger.id());

    // Queue items are promoted one at a time in FIFO order.
    let q1 = send_text_with(&kernel, thread.id(), "q1", DeliveryMode::Queue, true);
    let q2 = send_text_with(&kernel, thread.id(), "q2", DeliveryMode::Queue, true);
    wait_until(Duration::from_secs(3), "queue turns complete", || {
        kernel.thread_history(thread.id()).expect("history").len() == 8
    });
    let requests = driver.requests();
    assert_eq!(requests.len(), 3);
    let q1_texts: Vec<String> = requests[1]
        .messages()
        .iter()
        .filter_map(|m| {
            m.content()
                .iter()
                .find_map(ContentBlock::text_content)
                .map(str::to_owned)
        })
        .collect();
    assert!(q1_texts.contains(&"q1".to_owned()));
    assert!(!q1_texts.contains(&"q2".to_owned()));
    let q2_last = requests[2]
        .messages()
        .last()
        .and_then(|m| m.content().iter().find_map(ContentBlock::text_content))
        .unwrap_or_default();
    assert_eq!(q2_last, "q2");
    let history = kernel.thread_history(thread.id()).expect("history");
    let positions: Vec<MessageId> = history.iter().map(|m| m.id().clone()).collect();
    assert!(
        positions.iter().position(|id| id == q1.id())
            < positions.iter().position(|id| id == q2.id())
    );

    // Cancel pending item, conflicts on repeat/missing.
    let pending = send_text(&kernel, thread.id(), "cancel-me", false);
    kernel
        .cancel_inbox(thread.id(), pending.id())
        .expect("cancel");
    assert!(kernel.thread_inbox(thread.id()).expect("inbox").is_empty());
    assert!(matches!(
        kernel.cancel_inbox(thread.id(), pending.id()),
        Err(KernelError::InboxConflict(_))
    ));
    assert!(matches!(
        kernel.steer_inbox(thread.id(), pending.id()),
        Err(KernelError::InboxConflict(_))
    ));

    // queue -> steer triggers wake; steer -> queue does not; same delivery conflicts.
    let pending_q = send_text_with(&kernel, thread.id(), "q-wake", DeliveryMode::Queue, false);
    assert!(kernel.thread_inbox(thread.id()).expect("inbox").len() == 1);
    assert!(matches!(
        kernel.queue_inbox(thread.id(), pending_q.id()),
        Err(KernelError::InboxConflict(_))
    ));
    kernel
        .steer_inbox(thread.id(), pending_q.id())
        .expect("steer");
    wait_until(Duration::from_secs(3), "steer control reply", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| m.content().iter().any(|b| b.text_content() == Some("r4")))
    });
    // queue control doesn't wake a non-waking item.
    wait_until(
        Duration::from_secs(3),
        "thread blocked before queue",
        || {
            kernel
                .scheduler_thread_snapshot(thread.id())
                .expect("snapshot")
                .is_some_and(|snapshot| snapshot.phase == Some(agos_kernel::ThreadPhase::Blocked))
        },
    );
    let pending_s = send_text(&kernel, thread.id(), "q-me", false);
    kernel
        .queue_inbox(thread.id(), pending_s.id())
        .expect("queue");
    let request_count = driver.requests().len();
    assert_eq!(
        kernel
            .scheduler_thread_snapshot(thread.id())
            .expect("snapshot")
            .and_then(|snapshot| snapshot.phase),
        Some(agos_kernel::ThreadPhase::Blocked)
    );
    assert_eq!(driver.requests().len(), request_count);
    assert!(matches!(
        kernel.steer_inbox(thread.id(), pending_s.id()),
        Ok(())
    ));
}

#[test]
fn m2_inbox_steer_then_queue_during_active_turn_does_not_wake_and_recovers_blocked() {
    // INV-THREAD-3, INV-PERSIST-3: queue control after a steer control clears
    // the forced-steer wake flag for a wake=false item; the item is neither
    // delivered when the active turn ends nor waking after restart recovery.
    let db = TempDb::new("steer-then-queue");
    let path = db.path();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let driver = Arc::new(InterruptDriver {
        calls: AtomicU64::new(0),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    });
    let (clock, _now) = ManualClock::new(1_700_000_003_000);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage"),
            driver.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_003_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "active turn", true);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("model entered");
    let pending = send_text_with(
        &kernel,
        thread.id(),
        "queued-wake-false",
        DeliveryMode::Queue,
        false,
    );
    kernel
        .steer_inbox(thread.id(), pending.id())
        .expect("steer during active turn");
    assert_eq!(
        kernel.thread_inbox(thread.id()).expect("inbox")[0]
            .item
            .delivery,
        DeliveryMode::Steer
    );
    kernel
        .queue_inbox(thread.id(), pending.id())
        .expect("queue back");
    let inbox = kernel.thread_inbox(thread.id()).expect("inbox");
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].item.id, *pending.id());
    assert_eq!(inbox[0].item.delivery, DeliveryMode::Queue);

    release_tx.send(()).expect("release active model");
    wait_until(Duration::from_secs(3), "active turn completes", || {
        kernel.thread_history(thread.id()).expect("history").len() == 2
    });
    wait_until(Duration::from_secs(3), "thread becomes blocked", || {
        kernel
            .scheduler_thread_snapshot(thread.id())
            .expect("snapshot")
            .and_then(|snapshot| snapshot.phase)
            == Some(agos_kernel::ThreadPhase::Blocked)
    });
    assert_eq!(driver.calls.load(Ordering::SeqCst), 1);
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history.len(), 2);
    assert!(history.iter().all(|message| {
        message
            .content()
            .iter()
            .all(|block| block.text_content() != Some("queued-wake-false"))
    }));
    let inbox = kernel.thread_inbox(thread.id()).expect("inbox after turn");
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].item.id, *pending.id());
    assert_eq!(inbox[0].item.delivery, DeliveryMode::Queue);
    wait_until(
        Duration::from_secs(3),
        "steer/queue delivery events persisted",
        || {
            kernel
                .read_events(&EventQuery {
                    thread_id: Some(thread.id().clone()),
                    ..EventQuery::default()
                })
                .is_ok_and(|events| {
                    events
                        .iter()
                        .filter(|event| event.kind == EventKind::InboxDeliveryChanged)
                        .count()
                        == 2
                })
        },
    );
    drop(kernel);

    let recovered_driver = QueueDriver::new();
    recovered_driver.push_text("must not run");
    let (clock, _now) = ManualClock::new(1_700_000_004_000);
    let recovered = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("reopen storage"),
            recovered_driver.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_004_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = recovered.recover_startup(10).expect("recover");
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    assert_eq!(
        recovered
            .scheduler_thread_snapshot(thread.id())
            .expect("snapshot")
            .and_then(|snapshot| snapshot.phase),
        Some(agos_kernel::ThreadPhase::Blocked)
    );
    assert!(recovered_driver.requests().is_empty());
    let inbox = recovered
        .thread_inbox(thread.id())
        .expect("recovered inbox");
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].item.id, *pending.id());
    assert_eq!(inbox[0].item.delivery, DeliveryMode::Queue);
    let history = recovered.thread_history(thread.id()).expect("history");
    assert_eq!(history.len(), 2);
    assert!(history.iter().all(|message| {
        message
            .content()
            .iter()
            .all(|block| block.text_content() != Some("queued-wake-false"))
    }));
}

#[test]
fn m2_error_context_is_injected_only_into_next_user_model_projection() {
    // INV-THREAD-2, INV-THREAD-8, INV-MODEL-3: terminal errors annotate only the
    // next user message projection; persisted history and earlier prefix stay stable.
    let driver = QueueDriver::new();
    driver.push(error_event("bad_request", "boom", false));
    driver.push_text("recovered");
    driver.push_text("synthetic reply");
    driver.push_text("later reply");
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "first", true);
    wait_until(Duration::from_secs(3), "first failure", || {
        kernel
            .read_events(&EventQuery::default())
            .expect("events")
            .iter()
            .any(|e| e.kind == EventKind::ModelFailed)
    });
    send_text(&kernel, thread.id(), "second", true);
    wait_until(Duration::from_secs(3), "recovered reply", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("recovered"))
            })
    });
    let requests = driver.requests();
    assert_eq!(requests.len(), 2);
    let first_projection = requests[0].normalized_json();
    let second_projection = requests[1].normalized_json();
    assert_eq!(
        first_projection["messages"][0], second_projection["messages"][0],
        "earlier message prefix stays byte/value stable"
    );
    let second_user = &second_projection["messages"][1];
    let blocks = second_user["content"].as_array().expect("blocks");
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0]["text"], json!("second"));
    assert_eq!(
        blocks[1]["text"],
        json!(
            "<agos_error_context>{\"agos_code\":\"bad_request\",\"message\":\"boom\",\"retryable\":false}</agos_error_context>"
        )
    );
    assert_eq!(blocks[1]["provenance"], json!({"kind": "system"}));
    // Persisted original user message is unchanged.
    let history = kernel.thread_history(thread.id()).expect("history");
    let second_msg = history
        .iter()
        .find(|m| {
            m.content()
                .iter()
                .any(|b| b.text_content() == Some("second"))
        })
        .expect("second");
    assert_eq!(second_msg.content().len(), 1);
    // New synthetic input is not annotated.
    kernel
        .enqueue_synthetic(
            thread.id(),
            MessageSource::System,
            vec![ContentBlock::text("notice", Provenance::System)],
            DeliveryMode::Steer,
            true,
            None,
            None,
        )
        .expect("synthetic");
    wait_until(Duration::from_secs(3), "synthetic reply", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("synthetic reply"))
            })
    });
    let requests = driver.requests();
    let last = requests.last().expect("request");
    let last_projection = last.normalized_json();
    let last_message = last_projection["messages"]
        .as_array()
        .expect("messages")
        .last()
        .expect("last");
    assert_eq!(last_message["content"].as_array().expect("blocks").len(), 1);
    assert_eq!(last_message["content"][0]["text"], json!("notice"));
}

struct InterruptDriver {
    calls: AtomicU64,
    entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release_rx: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl ModelDriver for InterruptDriver {
    fn driver_name(&self) -> &str {
        "interrupt"
    }
    fn model_name(&self) -> &str {
        "interrupt-model"
    }
    fn stream(&self, _request: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call == 1 {
            if let Some(tx) = lock(&self.entered_tx).take() {
                let _ = tx.send(());
            }
            let release = lock(&self.release_rx).take();
            if let Some(release) = release {
                let _ = release.recv();
            }
            // Deliberately returns a late success response after cancellation.
            return Ok(Box::new(VecStream {
                events: vec![
                    ModelEvent::TextDelta {
                        delta: "late".to_owned(),
                    },
                    ModelEvent::Completed {
                        finish_reason: FinishReason::Stop,
                        usage: None,
                    },
                ]
                .into(),
            }));
        }
        Ok(Box::new(VecStream {
            events: text_events("resumed after interrupt").into(),
        }))
    }
}

#[test]
fn m2_interrupt_publishes_cancel_async_cancel_slot_and_resume_steer() {
    // INV-SCHED-1, INV-SCHED-3, INV-PERSIST-1, INV-PERSIST-4, INV-THREAD-5: interrupt publishes
    // cancellation terminal events and execution.interrupted then returns immediately; storage
    // persistence is asynchronous best-effort; slot is retained until driver returns; late output
    // is discarded; resume=true promotes pending steer only after slot frees.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let driver = Arc::new(InterruptDriver {
        calls: AtomicU64::new(0),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    });
    let config = SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    };
    let (kernel, _now) =
        make_kernel_with_config(Storage::open_in_memory().expect("storage"), driver, config);
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "block model", true);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("model entered");
    let pending = send_text(&kernel, thread.id(), "steer after interrupt", false);
    let interrupted = kernel
        .interrupt_thread(thread.id(), true)
        .expect("interrupt resume");
    assert!(interrupted);
    // Slot is still held until the cancelled driver actually returns.
    let metrics = kernel.scheduler_metrics().expect("metrics");
    assert_eq!(metrics.slots.global.used, 1);
    let snapshot = kernel
        .thread_snapshot(thread.id())
        .expect("snap")
        .expect("thread");
    assert_eq!(snapshot.thread.status(), agos_domain::ThreadStatus::Active);
    wait_until(Duration::from_secs(3), "interrupt events persisted", || {
        let events = kernel
            .read_events(&EventQuery {
                thread_id: Some(thread.id().clone()),
                ..EventQuery::default()
            })
            .expect("events");
        events
            .iter()
            .any(|e| e.kind == EventKind::ExecutionInterrupted)
            && events.iter().any(|e| {
                e.kind == EventKind::ModelFailed
                    && e.payload["error"]["agos_code"] == json!("cancelled")
            })
    });
    let events = kernel
        .read_events(&EventQuery {
            thread_id: Some(thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert!(
        events
            .iter()
            .any(|e| e.kind == EventKind::ExecutionInterrupted)
    );
    assert!(events.iter().any(|e| {
        e.kind == EventKind::ModelFailed && e.payload["error"]["agos_code"] == json!("cancelled")
    }));
    assert!(
        events
            .iter()
            .all(|e| e.kind != EventKind::ThreadTerminated && e.kind != EventKind::ThreadDeleted)
    );
    // Pending steer is preserved.
    assert!(
        kernel
            .thread_inbox(thread.id())
            .expect("inbox")
            .iter()
            .any(|e| e.item.id == *pending.id())
    );
    // Release the old driver; slot frees, then resumed turn runs with pending steer.
    release_tx.send(()).expect("release old driver");
    wait_until(Duration::from_secs(3), "resumed after interrupt", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("resumed after interrupt"))
            })
    });
    let metrics = kernel.scheduler_metrics().expect("metrics");
    assert_eq!(metrics.slots.global.used, 0);
    let history = kernel.thread_history(thread.id()).expect("history");
    assert!(
        history
            .iter()
            .all(|m| { m.content().iter().all(|b| b.text_content() != Some("late")) })
    );
    wait_until(Duration::from_secs(3), "resumed response persisted", || {
        kernel
            .read_events(&EventQuery::default())
            .expect("events")
            .iter()
            .filter(|e| e.kind == EventKind::ModelResponded)
            .count()
            == 1
    });
    let _ = pending;
}

#[test]
fn m2_interrupt_foreground_shell_cancels_job_without_synthetic_notification() {
    let driver = QueueDriver::new();
    driver.push_tools(vec![("fake_shell", json!({"command": "block"}))]);
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "run", true);
    wait_until(Duration::from_secs(3), "shell started", || {
        kernel
            .storage()
            .running_jobs(thread.id())
            .expect("jobs")
            .len()
            == 1
    });
    let job_id = kernel.storage().running_jobs(thread.id()).expect("jobs")[0]
        .job_id
        .clone();
    assert!(
        kernel
            .interrupt_thread(thread.id(), false)
            .expect("interrupt")
    );
    wait_until(
        Duration::from_secs(3),
        "interrupt shell cleanup persisted",
        || {
            let job_ok = kernel
                .storage()
                .get_background_job(&job_id)
                .ok()
                .flatten()
                .is_some_and(|job| job.status == agos_domain::JobStatus::Cancelled);
            let call_ok = kernel
                .storage()
                .get_tool_call(&job_id)
                .ok()
                .flatten()
                .is_some_and(|call| call.status == agos_domain::ToolCallStatus::Failed);
            job_ok && call_ok
        },
    );
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Cancelled);
    assert!(job.notification_id.is_none());
    let call = kernel
        .storage()
        .get_tool_call(&job_id)
        .expect("call")
        .expect("exists");
    assert_eq!(call.status, agos_domain::ToolCallStatus::Failed);
    assert_eq!(
        call.error().expect("error").expect("some").agos_code,
        "cancelled"
    );
    assert!(kernel.thread_inbox(thread.id()).expect("inbox").is_empty());
    let history = kernel.thread_history(thread.id()).expect("history");
    assert!(!history.iter().any(|m| {
        m.item_type() == Some(agos_domain::MessageItemType::Synthetic)
            && m.content()
                .iter()
                .any(|b| b.text_content().is_some_and(|t| t.contains("<shell")))
    }));
}

struct TerminateDriver {
    calls: AtomicU64,
    entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release_rx: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl ModelDriver for TerminateDriver {
    fn driver_name(&self) -> &str {
        "terminate"
    }
    fn model_name(&self) -> &str {
        "terminate-model"
    }
    fn stream(&self, _request: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            if let Some(tx) = lock(&self.entered_tx).take() {
                let _ = tx.send(());
            }
            if let Some(release) = lock(&self.release_rx).take() {
                let _ = release.recv();
            }
            return Ok(Box::new(VecStream {
                events: text_events("late after terminate").into(),
            }));
        }
        Ok(Box::new(VecStream {
            events: text_events("unused").into(),
        }))
    }
}

#[test]
fn m2_lifecycle_terminate_delete_cascade_idempotency_and_late_discard() {
    // INV-THREAD-6, INV-THREAD-9, INV-PERSIST-5: tombstones cascade recursively in one
    // transaction, repeated ops are idempotent, and late model results are dropped.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let driver = Arc::new(TerminateDriver {
        calls: AtomicU64::new(0),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    });
    let config = SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    };
    let (kernel, _now) =
        make_kernel_with_config(Storage::open_in_memory().expect("storage"), driver, config);
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let parent = kernel
        .create_thread(bot.id(), Some("parent".to_owned()))
        .expect("parent");
    let child = kernel
        .create_subthread(parent.id(), Some("child".to_owned()), Some(150))
        .expect("child");
    send_text(&kernel, parent.id(), "start", true);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("entered");
    let pending = send_text(&kernel, child.id(), "pending", false);
    let outcome = kernel.terminate_thread(parent.id()).expect("terminate");
    assert_eq!(
        outcome.affected_thread_ids,
        vec![parent.id().clone(), child.id().clone()]
    );
    let parent_now = kernel
        .get_thread(parent.id())
        .expect("thread")
        .expect("exists");
    let child_now = kernel
        .get_thread(child.id())
        .expect("thread")
        .expect("exists");
    assert_eq!(parent_now.status(), agos_domain::ThreadStatus::Terminated);
    assert_eq!(child_now.status(), agos_domain::ThreadStatus::Terminated);
    // Tombstone Threads reject sends and inbox controls with conflict; pending inbox stays readable.
    assert!(matches!(
        kernel.send_message(SendMessageRequest::new(
            parent.id().clone(),
            MessageSource::Client {
                client_id: "cli".to_owned()
            },
            vec![ContentBlock::text(
                "no",
                Provenance::Client {
                    client_id: "cli".to_owned()
                }
            )],
        )),
        Err(KernelError::Conflict(_))
    ));
    assert!(matches!(
        kernel.cancel_inbox(child.id(), pending.id()),
        Err(KernelError::InboxConflict(_))
    ));
    assert_eq!(kernel.thread_inbox(child.id()).expect("inbox").len(), 1);
    // Tombstone events are last per Thread; wait for asynchronous persistence
    // before asserting stored order or the idempotent no-new-events boundary.
    wait_until(Duration::from_secs(3), "terminate events persisted", || {
        [parent.id(), child.id()].iter().all(|thread_id| {
            kernel
                .read_events(&EventQuery {
                    thread_id: Some((*thread_id).clone()),
                    ..EventQuery::default()
                })
                .is_ok_and(|events| {
                    events
                        .last()
                        .is_some_and(|event| event.kind == EventKind::ThreadTerminated)
                })
        })
    });
    let child_events = kernel
        .read_events(&EventQuery {
            thread_id: Some(child.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert_eq!(
        child_events.last().expect("last").kind,
        EventKind::ThreadTerminated
    );
    // Repeated terminate is idempotent with no events.
    let seq_before = kernel.storage().last_seq().expect("seq");
    assert!(
        kernel
            .terminate_thread(parent.id())
            .expect("again")
            .affected_thread_ids
            .is_empty()
    );
    assert_eq!(kernel.storage().last_seq().expect("seq"), seq_before);
    // Terminated -> deleted upgrade cascades both.
    let deleted = kernel.delete_thread(parent.id()).expect("delete");
    assert_eq!(
        deleted.affected_thread_ids,
        vec![parent.id().clone(), child.id().clone()]
    );
    assert_eq!(
        kernel
            .get_thread(parent.id())
            .expect("thread")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Deleted
    );
    assert_eq!(
        kernel
            .get_thread(child.id())
            .expect("thread")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Deleted
    );
    // Deleted cannot downgrade to terminated.
    assert!(
        kernel
            .terminate_thread(parent.id())
            .expect("terminate deleted")
            .affected_thread_ids
            .is_empty()
    );
    assert!(
        kernel
            .delete_thread(parent.id())
            .expect("delete again")
            .affected_thread_ids
            .is_empty()
    );
    // Slot remains held until driver returns; late output is discarded.
    assert_eq!(
        kernel
            .scheduler_metrics()
            .expect("metrics")
            .slots
            .global
            .used,
        1
    );
    release_tx.send(()).expect("release");
    wait_until(
        Duration::from_secs(3),
        "slot released after terminate",
        || {
            kernel
                .scheduler_metrics()
                .expect("metrics")
                .slots
                .global
                .used
                == 0
        },
    );
    let history = kernel.thread_history(parent.id()).expect("history");
    assert!(history.iter().all(|m| {
        m.content()
            .iter()
            .all(|b| b.text_content() != Some("late after terminate"))
    }));
    assert!(
        kernel
            .read_events(&EventQuery::default())
            .expect("events")
            .iter()
            .all(|e| e.kind != EventKind::ModelResponded)
    );
}

#[test]
fn m2_bot_delete_cascades_and_conflicts() {
    let driver = QueueDriver::new();
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let thread1 = kernel
        .create_thread(bot.id(), Some("t1".to_owned()))
        .expect("t1");
    let child = kernel
        .create_subthread(thread1.id(), Some("child".to_owned()), None)
        .expect("child");
    let thread2 = kernel
        .create_thread(bot.id(), Some("t2".to_owned()))
        .expect("t2");
    let pending = send_text(&kernel, thread2.id(), "pending", false);
    wait_until(
        Duration::from_secs(3),
        "seed persistence before delete",
        || {
            kernel
                .storage()
                .list_all_threads()
                .is_ok_and(|threads| threads.len() == 3)
                && kernel.storage().get_bot(bot.id()).ok().flatten().is_some()
        },
    );
    let deleted = kernel.delete_bot(bot.id()).expect("delete bot");
    assert!(deleted.affected_thread_ids.contains(thread1.id()));
    assert!(deleted.affected_thread_ids.contains(child.id()));
    assert!(deleted.affected_thread_ids.contains(thread2.id()));
    assert_eq!(
        kernel
            .get_bot(bot.id())
            .expect("bot")
            .expect("exists")
            .status(),
        agos_domain::BotStatus::Deleted
    );
    wait_until(
        Duration::from_secs(3),
        "delete tombstones persisted",
        || {
            let threads_deleted =
                [thread1.id(), child.id(), thread2.id()]
                    .iter()
                    .all(|thread_id| {
                        kernel
                            .read_events(&EventQuery {
                                thread_id: Some((*thread_id).clone()),
                                ..EventQuery::default()
                            })
                            .is_ok_and(|events| {
                                events
                                    .last()
                                    .is_some_and(|event| event.kind == EventKind::ThreadDeleted)
                            })
                    });
            let bot_deleted = kernel
                .read_events(&EventQuery::default())
                .is_ok_and(|events| events.iter().any(|e| e.kind == EventKind::BotDeleted));
            threads_deleted && bot_deleted
        },
    );
    // Repeated bot delete is idempotent without new events.
    let seq_before = kernel.storage().last_seq().expect("seq");
    assert!(
        kernel
            .delete_bot(bot.id())
            .expect("again")
            .affected_thread_ids
            .is_empty()
    );
    assert_eq!(kernel.storage().last_seq().expect("seq"), seq_before);
    assert!(matches!(
        kernel.create_thread(bot.id(), None),
        Err(KernelError::Conflict(_))
    ));
    assert!(matches!(
        kernel.send_message(SendMessageRequest::new(
            thread2.id().clone(),
            MessageSource::Client {
                client_id: "cli".to_owned()
            },
            vec![ContentBlock::text(
                "no",
                Provenance::Client {
                    client_id: "cli".to_owned()
                }
            )],
        )),
        Err(KernelError::Conflict(_))
    ));
    assert!(
        kernel
            .thread_inbox(thread2.id())
            .expect("inbox")
            .iter()
            .any(|e| e.item.id == *pending.id())
    );
    for thread_id in [thread1.id(), child.id(), thread2.id()] {
        let events = kernel
            .read_events(&EventQuery {
                thread_id: Some(thread_id.clone()),
                ..EventQuery::default()
            })
            .expect("events");
        assert_eq!(events.last().expect("last").kind, EventKind::ThreadDeleted);
    }
    assert!(
        kernel
            .read_events(&EventQuery::default())
            .expect("events")
            .iter()
            .any(|e| e.kind == EventKind::BotDeleted)
    );
}

#[test]
fn m2_interrupt_recurses_active_child_and_cleans_wait_edges() {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let child_id_holder = Arc::new(Mutex::new(None::<String>));
    let driver = {
        let child_id_holder = Arc::clone(&child_id_holder);
        FnDriver::new(move |request, token| {
            let last = request.messages().last();
            let last_tool = last.and_then(|message| match message.source() {
                MessageSource::Tool { name } => Some(name.clone()),
                _ => None,
            });
            let last_text = last
                .map(|message| {
                    message
                        .content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            if last_tool.as_deref() == Some("fake_subagent") {
                return text_events("parent done");
            }
            if last_text.contains("start parent") {
                let child_id = lock(&child_id_holder).clone().expect("child id");
                return tool_events(vec![(
                    "fake_subagent",
                    json!({"description": "d", "prompt": "child task", "thread_id": child_id}),
                )]);
            }
            if last_text.contains("child task") {
                let _ = entered_tx.send(());
                loop {
                    if token.is_cancelled() {
                        return error_event("cancelled", "cancelled", false);
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            text_events("unused")
        })
    };
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let bot = kernel
        .create_bot_with_priority(Some("assistant".to_owned()), Some(50))
        .expect("bot");
    let parent = kernel
        .create_thread(bot.id(), Some("parent".to_owned()))
        .expect("parent");
    let child = kernel
        .create_subthread(parent.id(), Some("child".to_owned()), Some(200))
        .expect("child");
    *lock(&child_id_holder) = Some(child.id().to_string());
    send_text(&kernel, parent.id(), "start parent", true);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("child entered");
    wait_until(Duration::from_secs(2), "parent waiting child", || {
        kernel
            .scheduler_thread_snapshot(parent.id())
            .expect("snap")
            .is_some_and(|s| s.phase == Some(agos_kernel::ThreadPhase::WaitingChild))
    });
    assert!(
        kernel
            .interrupt_thread(parent.id(), false)
            .expect("interrupt")
    );
    // Both target and active child are closed synchronously; neither becomes a tombstone.
    wait_until(Duration::from_secs(3), "interrupt events persisted", || {
        [parent.id(), child.id()].iter().all(|thread_id| {
            kernel
                .read_events(&EventQuery {
                    thread_id: Some((*thread_id).clone()),
                    ..EventQuery::default()
                })
                .expect("events")
                .iter()
                .any(|e| e.kind == EventKind::ExecutionInterrupted)
        }) && kernel
            .read_events(&EventQuery {
                thread_id: Some(child.id().clone()),
                ..EventQuery::default()
            })
            .expect("events")
            .iter()
            .any(|e| {
                e.kind == EventKind::ModelFailed
                    && e.payload["error"]["agos_code"] == json!("cancelled")
            })
            && kernel
                .read_events(&EventQuery {
                    thread_id: Some(parent.id().clone()),
                    ..EventQuery::default()
                })
                .expect("events")
                .iter()
                .any(|e| e.kind == EventKind::JobCompleted)
    });
    for thread_id in [parent.id(), child.id()] {
        let thread = kernel
            .get_thread(thread_id)
            .expect("thread")
            .expect("exists");
        assert_eq!(thread.status(), agos_domain::ThreadStatus::Active);
        let events = kernel
            .read_events(&EventQuery {
                thread_id: Some(thread_id.clone()),
                ..EventQuery::default()
            })
            .expect("events");
        assert!(
            events
                .iter()
                .any(|e| e.kind == EventKind::ExecutionInterrupted)
        );
        assert!(
            events.iter().all(
                |e| e.kind != EventKind::ThreadTerminated && e.kind != EventKind::ThreadDeleted
            )
        );
    }
    let child_events = kernel
        .read_events(&EventQuery {
            thread_id: Some(child.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert!(child_events.iter().any(|e| {
        e.kind == EventKind::ModelFailed && e.payload["error"]["agos_code"] == json!("cancelled")
    }));
    let parent_events = kernel
        .read_events(&EventQuery {
            thread_id: Some(parent.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert!(parent_events.iter().any(|e| {
        e.kind == EventKind::JobCompleted && e.payload["status"] == json!("cancelled")
    }));
    assert!(
        parent_events
            .iter()
            .any(|e| e.kind == EventKind::ToolCallFailed)
    );
    assert!(
        kernel
            .scheduler_wait_call_ids(parent.id(), child.id())
            .expect("edge")
            .is_none()
    );
    let parent_snap = kernel
        .scheduler_thread_snapshot(parent.id())
        .expect("snap")
        .expect("parent");
    assert_eq!(parent_snap.waiting_on, Vec::<ThreadId>::new());
    let child_snap = kernel
        .scheduler_thread_snapshot(child.id())
        .expect("snap")
        .expect("child");
    assert_eq!(child_snap.effective_priority, 200);
    wait_until(
        Duration::from_secs(3),
        "all slots released after recursive interrupt",
        || {
            kernel
                .scheduler_metrics()
                .expect("metrics")
                .slots
                .global
                .used
                == 0
        },
    );
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDb {
    dir: std::path::PathBuf,
}

impl TempDb {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "agos-kernel-m2-{label}-{}-{}",
            std::process::id(),
            TEMP_COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        Self { dir }
    }

    fn path(&self) -> std::path::PathBuf {
        self.dir.join("agos.db")
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn create_thread_and_drop_kernel(
    path: &std::path::Path,
) -> (agos_domain::Bot, agos_domain::Thread) {
    let driver = QueueDriver::new();
    let (clock, _now) = ManualClock::new(1_700_000_000_000);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(path).expect("storage"),
            driver,
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_000_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let bot = kernel
        .create_bot_with_priority(Some("assistant".to_owned()), Some(100))
        .expect("bot");
    let thread = kernel
        .create_thread(bot.id(), Some("main".to_owned()))
        .expect("thread");
    (bot, thread)
}

#[allow(clippy::too_many_arguments)]
fn seed_checkpointed_continuation(
    storage: &Storage,
    thread: &agos_domain::Thread,
    trigger: &MessageId,
    reply: &MessageId,
    turn: &TurnId,
    call: &ToolCallId,
    result_message_id: &MessageId,
    ts: Timestamp,
) {
    let seeded = item(trigger.clone(), "go", true);
    seed_inbox_enqueued(
        storage,
        thread.bot_id(),
        thread.id(),
        &seeded,
        seeded.created_at,
    );
    seed_inbox_delivered(storage, thread.bot_id(), thread.id(), &seeded, ts);
    seed_model_requested(
        storage,
        thread.bot_id(),
        thread.id(),
        turn,
        trigger,
        reply,
        std::slice::from_ref(trigger),
        ts,
    );
    let provenance = Provenance::Model {
        driver: "mock".to_owned(),
        model: "script".to_owned(),
    };
    let reply_message = Message::new(
        reply.clone(),
        thread.id().clone(),
        MessageSource::Model,
        vec![ContentBlock::tool_call(
            call.clone(),
            "fake_echo".to_owned(),
            json!({"text": "hi"}).to_string(),
            provenance,
        )],
        false,
        reply.as_str().to_owned(),
        ts,
    );
    seed_model_responded(
        storage,
        thread.bot_id(),
        thread.id(),
        turn,
        &reply_message,
        FinishReason::ToolCalls,
        None,
        &[SeedToolCall {
            call_id: call.clone(),
            provider_call_id: Some("provider-0".to_owned()),
            tool_name: "fake_echo".to_owned(),
            input: json!({"text": "hi"}),
            idempotency_key: call.to_string(),
            attempt: 1,
        }],
        &[],
        ts,
    );
    let result_message = Message::new(
        result_message_id.clone(),
        thread.id().clone(),
        MessageSource::Tool {
            name: "fake_echo".to_owned(),
        },
        vec![ContentBlock::tool_result(
            call.clone(),
            "hi",
            false,
            Provenance::Tool {
                name: "fake_echo".to_owned(),
            },
        )],
        false,
        call.to_string(),
        ts,
    );
    seed_tool_completed(
        storage,
        thread.bot_id(),
        thread.id(),
        call,
        ToolOkStatus,
        Some(json!({"output": "hi"})),
        None,
        1,
        &result_message,
        Some((turn, reply, &[])),
        ts,
    );
}

fn item(id: agos_domain::MessageId, text: &str, wake: bool) -> agos_domain::InboxItem {
    agos_domain::InboxItem::new(
        id,
        agos_domain::InboxItemType::User,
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
        text,
        None,
        Timestamp::from_unix_millis(1_700_000_000_100),
    )
}

#[test]
fn m2_startup_recovery_resumes_top_level_open_turn_and_bounds_attempts() {
    // INV-PERSIST-3, INV-PERSIST-4: open top-level turn resumes with restart notice;
    // exceeding max attempts writes resume_exhausted once without calling the model.
    let db = TempDb::new("resume");
    let path = db.path();
    let (_bot, thread) = create_thread_and_drop_kernel(&path);
    let mut ids = DeterministicIdGenerator::new(1_700_000_000_500);
    let trigger = ids.next_message_id();
    let reply = ids.next_message_id();
    let turn = ids.next_turn_id();
    {
        let storage = Storage::open(&path).expect("storage");
        let seeded = item(trigger.clone(), "persist me", true);
        seed_inbox_enqueued(
            &storage,
            thread.bot_id(),
            thread.id(),
            &seeded,
            seeded.created_at,
        );
        seed_inbox_delivered(
            &storage,
            thread.bot_id(),
            thread.id(),
            &seeded,
            Timestamp::from_unix_millis(1_700_000_000_600),
        );
        seed_model_requested(
            &storage,
            thread.bot_id(),
            thread.id(),
            &turn,
            &trigger,
            &reply,
            std::slice::from_ref(&trigger),
            Timestamp::from_unix_millis(1_700_000_000_700),
        );
    }
    // First recovery with attempt cap 0 exhausts instead of calling model.
    let exhaust_driver = QueueDriver::new();
    let (clock, _now) = ManualClock::new(1_700_000_000_800);
    let exhaust_kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage"),
            exhaust_driver.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_000_800)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = exhaust_kernel
        .recover_startup(0)
        .expect("recover exhausted");
    assert_eq!(report.exhausted.len(), 1);
    assert!(report.resumed.is_empty());
    assert_eq!(
        report.exhausted[0].event.payload["error"]["agos_code"],
        json!("resume_exhausted")
    );
    assert_eq!(
        report.exhausted[0].event.payload["error"]["message"],
        json!("Execution was interrupted repeatedly and will not be resumed automatically.")
    );
    assert_eq!(
        exhaust_kernel
            .scheduler_thread_snapshot(thread.id())
            .expect("snapshot")
            .and_then(|snapshot| snapshot.phase),
        Some(agos_kernel::ThreadPhase::Blocked)
    );
    assert!(exhaust_driver.requests().is_empty());
    wait_until(
        Duration::from_secs(3),
        "recovery failures persisted",
        || {
            exhaust_kernel
                .read_events(&EventQuery::default())
                .expect("events")
                .iter()
                .filter(|e| e.kind == EventKind::ModelFailed)
                .count()
                == 2
        },
    );
    let events = exhaust_kernel
        .read_events(&EventQuery::default())
        .expect("events");
    let failed: Vec<_> = events
        .iter()
        .filter(|e| e.kind == EventKind::ModelFailed)
        .collect();
    assert_eq!(failed.len(), 2, "cancelled close + resume_exhausted");
    assert!(
        failed
            .iter()
            .any(|e| e.payload["error"]["agos_code"] == json!("cancelled"))
    );
    assert_eq!(
        failed
            .iter()
            .filter(|e| e.payload["error"]["agos_code"] == json!("resume_exhausted"))
            .count(),
        1
    );
    drop(exhaust_kernel);

    // Fresh state: reopen and verify a real resume path with max=10.
    let db = TempDb::new("resume-ok");
    let path2 = db.path();
    let (_bot2, thread2) = create_thread_and_drop_kernel(&path2);
    let mut ids2 = DeterministicIdGenerator::new(1_700_000_001_000);
    let trigger2 = ids2.next_message_id();
    let reply2 = ids2.next_message_id();
    let turn2 = ids2.next_turn_id();
    {
        let storage = Storage::open(&path2).expect("storage");
        let seeded = item(trigger2.clone(), "resume work", true);
        seed_inbox_enqueued(
            &storage,
            thread2.bot_id(),
            thread2.id(),
            &seeded,
            seeded.created_at,
        );
        seed_inbox_delivered(
            &storage,
            thread2.bot_id(),
            thread2.id(),
            &seeded,
            Timestamp::from_unix_millis(1_700_000_001_100),
        );
        seed_model_requested(
            &storage,
            thread2.bot_id(),
            thread2.id(),
            &turn2,
            &trigger2,
            &reply2,
            std::slice::from_ref(&trigger2),
            Timestamp::from_unix_millis(1_700_000_001_200),
        );
    }
    let driver = QueueDriver::new();
    driver.push_text("after restart resume");
    let (clock, _now) = ManualClock::new(1_700_000_001_300);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path2).expect("storage"),
            driver.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_001_300)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = kernel.recover_startup(10).expect("recover");
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].attempt, 1);
    assert_eq!(report.resumed[0].trigger_message_id, trigger2);
    wait_until(Duration::from_secs(3), "resumed model reply", || {
        kernel
            .thread_history(thread2.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("after restart resume"))
            })
    });
    let history = kernel.thread_history(thread2.id()).expect("history");
    let texts: Vec<String> = history
        .iter()
        .filter_map(|m| {
            m.content()
                .iter()
                .find_map(ContentBlock::text_content)
                .map(str::to_owned)
        })
        .collect();
    assert_eq!(texts[0], "resume work");
    assert_eq!(
        texts[1],
        "The server restarted while you were working. Continue from where you left off without repeating completed work."
    );
    assert_eq!(texts[2], "after restart resume");
    let requests = driver.requests();
    assert_eq!(requests.len(), 1);
    wait_until(Duration::from_secs(3), "resumed trace persisted", || {
        kernel
            .storage()
            .model_trace(thread2.id())
            .is_ok_and(|trace| {
                trace.iter().any(|entry| match entry {
                    agos_storage::ModelTraceEntry::Request(request) => {
                        request.trigger_message_id == trigger2 && request.message_ids.is_empty()
                    }
                    _ => false,
                })
            })
    });
    let trace = kernel.storage().model_trace(thread2.id()).expect("trace");
    let last_request = trace
        .iter()
        .rev()
        .find_map(|entry| match entry {
            agos_storage::ModelTraceEntry::Request(request) => Some(request),
            _ => None,
        })
        .expect("request");
    assert_eq!(last_request.trigger_message_id, trigger2);
    assert!(last_request.message_ids.is_empty());
}

#[test]
fn m2_startup_recovery_does_not_resume_interrupted_threads_and_preserves_pending_inbox() {
    // INV-PERSIST-3: interrupted threads keep pending inbox and do not auto-resume;
    // a later new send is required to continue.
    let db = TempDb::new("interrupted");
    let path = db.path();
    let (_bot, thread) = create_thread_and_drop_kernel(&path);
    let mut ids = DeterministicIdGenerator::new(1_700_000_002_000);
    let first = ids.next_message_id();
    let reply = ids.next_message_id();
    let turn = ids.next_turn_id();
    let pending = ids.next_message_id();
    {
        let storage = Storage::open(&path).expect("storage");
        let seeded = item(first.clone(), "first", true);
        seed_inbox_enqueued(
            &storage,
            thread.bot_id(),
            thread.id(),
            &seeded,
            seeded.created_at,
        );
        seed_inbox_delivered(
            &storage,
            thread.bot_id(),
            thread.id(),
            &seeded,
            Timestamp::from_unix_millis(1_700_000_002_100),
        );
        seed_model_requested(
            &storage,
            thread.bot_id(),
            thread.id(),
            &turn,
            &first,
            &reply,
            std::slice::from_ref(&first),
            Timestamp::from_unix_millis(1_700_000_002_200),
        );
        let pending_item = item(pending.clone(), "pending after interrupt", true);
        seed_inbox_enqueued(
            &storage,
            thread.bot_id(),
            thread.id(),
            &pending_item,
            pending_item.created_at,
        );
        let interrupted_at = Timestamp::from_unix_millis(1_700_000_002_400);
        seed_model_failed(
            &storage,
            thread.bot_id(),
            thread.id(),
            &turn,
            &first,
            &reply,
            &agos_domain::ErrorInfo::non_retryable("cancelled", "interrupted"),
            interrupted_at,
        );
        append_events(
            &storage,
            thread.id(),
            vec![event(
                thread.bot_id(),
                thread.id(),
                EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                    reason: "user".to_owned(),
                }),
                interrupted_at,
            )],
        );
    }
    let driver = QueueDriver::new();
    driver.push_text("new turn reply");
    let (clock, _now) = ManualClock::new(1_700_000_002_500);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage"),
            driver.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_002_500)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = kernel.recover_startup(10).expect("recover");
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    assert_eq!(
        kernel
            .scheduler_thread_snapshot(thread.id())
            .expect("snapshot")
            .and_then(|snapshot| snapshot.phase),
        Some(agos_kernel::ThreadPhase::Blocked)
    );
    assert!(driver.requests().is_empty());
    let inbox = kernel.thread_inbox(thread.id()).expect("inbox");
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].item.id, pending);
    assert_eq!(
        kernel
            .get_thread(thread.id())
            .expect("t")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Active
    );
    // New send resumes delivery of pending + new steer batch.
    send_text(&kernel, thread.id(), "after restart send", true);
    wait_until(Duration::from_secs(3), "new turn reply", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("new turn reply"))
            })
    });
    let texts: Vec<String> = kernel
        .thread_history(thread.id())
        .expect("history")
        .iter()
        .filter_map(|m| {
            m.content()
                .iter()
                .find_map(ContentBlock::text_content)
                .map(str::to_owned)
        })
        .collect();
    assert!(texts.contains(&"pending after interrupt".to_owned()));
    assert!(texts.contains(&"after restart send".to_owned()));
}

#[test]
fn m2_startup_recovery_uses_event_order_and_identities_for_interrupt_and_messages() {
    // INV-PERSIST-3, INV-THREAD-4: recovery derives interrupt/message ordering
    // from ordered durable events and message ids (no local-vs-storage seq
    // comparison): a delivered message before the persisted interrupt marker is
    // not auto-resumed, while the newest delivered message after the marker is
    // selected as the restart-resume trigger.
    let db = TempDb::new("interrupt-event-order");
    let path = db.path();
    let (_bot, thread) = create_thread_and_drop_kernel(&path);
    let mut ids = DeterministicIdGenerator::new(1_700_000_003_000);
    let before_interrupt = ids.next_message_id();
    let after_interrupt = ids.next_message_id();
    {
        let storage = Storage::open(&path).expect("storage");
        let before = item(before_interrupt.clone(), "before interrupt", true);
        seed_inbox_enqueued(
            &storage,
            thread.bot_id(),
            thread.id(),
            &before,
            before.created_at,
        );
        seed_inbox_delivered(
            &storage,
            thread.bot_id(),
            thread.id(),
            &before,
            Timestamp::from_unix_millis(1_700_000_003_100),
        );
        append_events(
            &storage,
            thread.id(),
            vec![event(
                thread.bot_id(),
                thread.id(),
                EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                    reason: "user".to_owned(),
                }),
                Timestamp::from_unix_millis(1_700_000_003_200),
            )],
        );
        let after = item(after_interrupt.clone(), "after interrupt", true);
        seed_inbox_enqueued(
            &storage,
            thread.bot_id(),
            thread.id(),
            &after,
            after.created_at,
        );
        seed_inbox_delivered(
            &storage,
            thread.bot_id(),
            thread.id(),
            &after,
            Timestamp::from_unix_millis(1_700_000_003_300),
        );
    }
    let driver = QueueDriver::new();
    driver.push_text("resumed after interrupt");
    let (clock, _now) = ManualClock::new(1_700_000_003_400);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage"),
            driver.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_003_400)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = kernel.recover_startup(10).expect("recover");
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].trigger_message_id, after_interrupt);
    assert_ne!(report.resumed[0].trigger_message_id, before_interrupt);
    wait_until(
        Duration::from_secs(3),
        "resumed after interrupt reply",
        || {
            kernel
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|message| {
                    message
                        .content()
                        .iter()
                        .any(|block| block.text_content() == Some("resumed after interrupt"))
                })
        },
    );
}

#[test]
fn m2_startup_recovery_cancels_running_background_jobs_and_cleans_children_without_rerun() {
    // INV-PERSIST-4, INV-PERSIST-2: running background shell/subagent jobs are
    // cancelled on restart with one wake=false notification; child not resumed.
    // Shell job crash state.
    let db = TempDb::new("bg-shell");
    let path = db.path();
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "background": true}),
    )]);
    driver.push_text("bg started");
    let (clock, now) = ManualClock::new(1_700_000_003_000);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage"),
            driver.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_003_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let thread = kernel
        .create_thread(bot.id(), Some("main".to_owned()))
        .expect("thread");
    send_text(&kernel, thread.id(), "start bg", true);
    wait_until(Duration::from_secs(3), "bg job running", || {
        kernel
            .storage()
            .running_jobs(thread.id())
            .expect("jobs")
            .len()
            == 1
            && kernel
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|m| {
                    m.content()
                        .iter()
                        .any(|b| b.text_content() == Some("bg started"))
                })
    });
    wait_until(
        Duration::from_secs(3),
        "bg shell parent turn persisted",
        || {
            kernel
                .storage()
                .checkpoints(thread.id())
                .expect("checkpoints")
                .len()
                >= 2
        },
    );
    let job_id = kernel.storage().running_jobs(thread.id()).expect("jobs")[0]
        .job_id
        .clone();
    let history_before = kernel.thread_history(thread.id()).expect("history");
    // Dropping kernel without graceful job completion simulates crash.
    drop(kernel);
    let _ = now;
    let new_driver = QueueDriver::new();
    let (clock2, _now2) = ManualClock::new(1_700_000_004_000);
    let kernel2 = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage2"),
            new_driver.clone(),
            Arc::new(clock2),
            Box::new(DeterministicIdGenerator::new(1_700_000_004_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = kernel2.recover_startup(10).expect("recover");
    assert!(report.resumed.is_empty());
    wait_until(Duration::from_secs(3), "recovery cleanup persisted", || {
        kernel2
            .storage()
            .get_background_job(&job_id)
            .ok()
            .flatten()
            .is_some_and(|job| {
                job.status == agos_domain::JobStatus::Cancelled
                    && job.notification_state == agos_domain::NotificationState::Admitted
            })
    });
    let job = kernel2
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Cancelled);
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::Admitted
    );
    let inbox = kernel2.thread_inbox(thread.id()).expect("inbox");
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].item.id, job.notification_id.clone().expect("nid"));
    assert!(!inbox[0].item.wake);
    let text = inbox[0].item.content[0].text_content().expect("text");
    assert!(
        text.contains("Command cancelled because the server restarted"),
        "{text}"
    );
    assert_eq!(
        kernel2.thread_history(thread.id()).expect("history"),
        history_before
    );
    assert!(new_driver.requests().is_empty());
    // Repeated recovery does not duplicate notification or job terminal.
    let report2 = kernel2.recover_startup(10).expect("recover again");
    assert!(report2.events.is_empty());
    assert_eq!(kernel2.thread_inbox(thread.id()).expect("inbox").len(), 1);
    wait_until(
        Duration::from_secs(3),
        "recovery job terminal persisted",
        || {
            kernel2
                .read_events(&EventQuery {
                    thread_id: Some(thread.id().clone()),
                    ..EventQuery::default()
                })
                .expect("events")
                .iter()
                .filter(|e| e.kind == EventKind::JobCompleted)
                .count()
                == 1
        },
    );
}

#[test]
fn m2_startup_recovery_cleans_running_background_subagent_without_resuming_child() {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let state = Arc::new(Mutex::new(Some((entered_tx,))));
    let job_holder = Arc::new(Mutex::new(None::<ToolCallId>));
    let driver = {
        let state = Arc::clone(&state);
        FnDriver::new(move |request, token| {
            let last = request.messages().last();
            let last_tool = last.and_then(|message| match message.source() {
                MessageSource::Tool { name } => Some(name.clone()),
                _ => None,
            });
            let last_text = last
                .map(|message| {
                    message
                        .content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            if last_tool.as_deref() == Some("fake_subagent") {
                return text_events("parent bg done");
            }
            if last_text.contains("start bg") {
                return tool_events(vec![(
                    "fake_subagent",
                    json!({"description": "d", "prompt": "child bg", "background": true}),
                )]);
            }
            if last_text.contains("child bg") {
                let tx = lock(&state).take().map(|(tx,)| tx);
                if let Some(tx) = tx {
                    let _ = tx.send(());
                }
                loop {
                    if token.is_cancelled() {
                        return error_event("cancelled", "cancelled", false);
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            text_events("unused")
        })
    };
    let db = TempDb::new("bg-subagent");
    let path = db.path();
    let (clock, _now) = ManualClock::new(1_700_000_005_000);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage"),
            driver,
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_005_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let parent = kernel
        .create_thread(bot.id(), Some("parent".to_owned()))
        .expect("parent");
    send_text(&kernel, parent.id(), "start bg", true);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("child entered");
    wait_until(Duration::from_secs(3), "parent bg done", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("parent bg done"))
            })
    });
    wait_until(Duration::from_secs(3), "parent turn persisted", || {
        kernel
            .storage()
            .checkpoints(parent.id())
            .expect("checkpoints")
            .len()
            >= 2
    });
    let sub_call = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .find(|c| c.tool_name == "fake_subagent")
        .expect("sub");
    *lock(&job_holder) = Some(sub_call.call_id.clone());
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    let child_id = job.child_thread_id.clone().expect("child");
    wait_until(
        Duration::from_secs(3),
        "child open request persisted",
        || {
            kernel
                .storage()
                .read_events(&EventQuery {
                    thread_id: Some(child_id.clone()),
                    ..EventQuery::default()
                })
                .expect("events")
                .iter()
                .any(|event| event.kind == EventKind::ModelRequested)
        },
    );
    drop(kernel);

    let new_driver = QueueDriver::new();
    let (clock2, _now2) = ManualClock::new(1_700_000_006_000);
    let kernel2 = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage2"),
            new_driver.clone(),
            Arc::new(clock2),
            Box::new(DeterministicIdGenerator::new(1_700_000_006_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = kernel2.recover_startup(10).expect("recover");
    assert!(report.resumed.is_empty());
    assert!(new_driver.requests().is_empty());
    wait_until(
        Duration::from_secs(3),
        "subagent recovery persisted",
        || {
            let job = kernel2
                .storage()
                .get_background_job(&sub_call.call_id)
                .ok()
                .flatten();
            let job_ok = job.is_some_and(|job| {
                job.status == agos_domain::JobStatus::Cancelled
                    && job.notification_state == agos_domain::NotificationState::Admitted
            });
            let child_ok = kernel2
                .read_events(&EventQuery {
                    thread_id: Some(child_id.clone()),
                    ..EventQuery::default()
                })
                .expect("events")
                .iter()
                .any(|e| {
                    e.kind == EventKind::ModelFailed
                        && e.payload["error"]["agos_code"] == json!("cancelled")
                });
            job_ok && child_ok
        },
    );
    let job = kernel2
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Cancelled);
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::Admitted
    );
    assert_eq!(
        kernel2
            .get_thread(&child_id)
            .expect("child")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Active
    );
    let child_events = kernel2
        .read_events(&EventQuery {
            thread_id: Some(child_id.clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert!(child_events.iter().any(|e| e.kind == EventKind::ModelFailed
        && e.payload["error"]["agos_code"] == json!("cancelled")));
    assert!(
        child_events
            .iter()
            .all(|e| e.kind != EventKind::TurnResumed)
    );
    let inbox = kernel2.thread_inbox(parent.id()).expect("inbox");
    assert_eq!(inbox.len(), 1);
    assert!(!inbox[0].item.wake);
    let text = inbox[0].item.content[0].text_content().expect("text");
    assert!(text.contains("Subagent cancelled"), "{text}");
}

#[test]
fn m2_retry_state_resets_on_restart_from_last_checkpoint() {
    let db = TempDb::new("retry-restart");
    let path = db.path();
    let retry = agos_kernel::RetryPolicy {
        max_retry_attempts: -1,
        max_timeout_retries: -1,
        initial_delay_ms: 1000,
        backoff_multiplier: 2,
        max_delay_ms: 10000,
        jitter_fraction: 0.0,
        retry_after_max_ms: 900_000,
    };
    let config = SchedulerConfig {
        retry,
        ..SchedulerConfig::default()
    };
    let driver1 = QueueDriver::new();
    driver1.push(error_event("transient", "retry me", true));
    let (clock, _now) = ManualClock::new(1_700_000_007_000);
    let kernel1 = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage"),
            driver1.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_007_000)),
        )
        .with_scheduler_config(config.clone())
        .with_timer_mode(TimerMode::Manual),
    );
    let bot = kernel1
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let thread = kernel1
        .create_thread(bot.id(), Some("main".to_owned()))
        .expect("thread");
    send_text(&kernel1, thread.id(), "retry across restart", true);
    wait_until(Duration::from_secs(3), "retry wait scheduled", || {
        kernel1
            .scheduler_metrics()
            .expect("metrics")
            .queues
            .retry_wait
            == 1
    });
    wait_until(Duration::from_secs(3), "retry request persisted", || {
        kernel1
            .read_events(&EventQuery::default())
            .is_ok_and(|events| {
                events
                    .iter()
                    .any(|event| event.kind == EventKind::ModelRequested)
            })
    });
    assert_eq!(driver1.requests().len(), 1);
    let events = kernel1.read_events(&EventQuery::default()).expect("events");
    assert!(events.iter().all(|e| e.kind != EventKind::ModelFailed));
    drop(kernel1);

    let driver2 = QueueDriver::new();
    driver2.push_text("reset and succeeded");
    let (clock2, _now2) = ManualClock::new(1_700_000_008_000);
    let kernel2 = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage2"),
            driver2.clone(),
            Arc::new(clock2),
            Box::new(DeterministicIdGenerator::new(1_700_000_008_000)),
        )
        .with_scheduler_config(config)
        .with_timer_mode(TimerMode::Manual),
    );
    let report = kernel2.recover_startup(10).expect("recover");
    assert_eq!(report.resumed.len(), 1);
    wait_until(
        Duration::from_secs(3),
        "recovered after retry reset",
        || {
            kernel2
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|m| {
                    m.content()
                        .iter()
                        .any(|b| b.text_content() == Some("reset and succeeded"))
                })
        },
    );
    assert_eq!(driver2.requests().len(), 1);
    wait_until(Duration::from_secs(3), "recovered events persisted", || {
        kernel2
            .read_events(&EventQuery::default())
            .is_ok_and(|events| {
                events.iter().any(|e| e.kind == EventKind::TurnResumed)
                    && events
                        .iter()
                        .filter(|e| e.kind == EventKind::ModelRequested)
                        .count()
                        == 2
                    && events.iter().any(|e| e.kind == EventKind::ModelResponded)
            })
    });
    let events = kernel2
        .read_events(&EventQuery::default())
        .expect("events2");
    assert_eq!(
        events
            .iter()
            .filter(|e| e.kind == EventKind::ModelRequested)
            .count(),
        2
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.kind == EventKind::TurnResumed)
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.kind == EventKind::ModelResponded)
            .count(),
        1
    );
    let failed: Vec<_> = events
        .iter()
        .filter(|e| e.kind == EventKind::ModelFailed)
        .collect();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].payload["error"]["agos_code"], json!("cancelled"));
    assert_eq!(kernel2.scheduler_metrics().expect("metrics").retry_count, 0);
}

#[test]
fn m2_send_quota_admission_only_counts_ready_queue_and_rejects_without_events() {
    // INV-SCHED-5/quota: max_queued_turns rejects fresh ready turns without
    // writing inbox/events or consuming message IDs; wake=false is exempt.
    let config = SchedulerConfig {
        max_queued_turns: 0,
        ..SchedulerConfig::default()
    };
    let driver = QueueDriver::new();
    let (kernel, _now) =
        make_kernel_with_config(Storage::open_in_memory().expect("storage"), driver, config);
    let (_bot, thread) = setup_thread(&kernel);
    let seq_before = kernel.storage().last_seq().expect("seq");
    let error = kernel
        .send_message(SendMessageRequest::new(
            thread.id().clone(),
            MessageSource::Client {
                client_id: "cli".to_owned(),
            },
            vec![ContentBlock::text(
                "reject",
                Provenance::Client {
                    client_id: "cli".to_owned(),
                },
            )],
        ))
        .expect_err("quota exceeded");
    assert!(matches!(
        error,
        KernelError::QuotaExceeded {
            max_queued_turns: 0
        }
    ));
    assert_eq!(kernel.storage().last_seq().expect("seq"), seq_before);
    assert!(kernel.thread_inbox(thread.id()).expect("inbox").is_empty());
    assert_eq!(
        kernel
            .scheduler_metrics()
            .expect("metrics")
            .admission_rejected,
        1
    );
    // wake=false enqueue does not create a ready turn and is not rejected.
    let pending = send_text(&kernel, thread.id(), "parked", false);
    assert_eq!(kernel.thread_inbox(thread.id()).expect("inbox").len(), 1);
    assert_eq!(
        kernel
            .scheduler_metrics()
            .expect("metrics")
            .admission_rejected,
        1
    );
    assert!(
        kernel
            .thread_inbox(thread.id())
            .expect("inbox")
            .iter()
            .any(|e| e.item.id == *pending.id())
    );
}

#[test]
fn m2_global_and_pool_slots_limit_concurrency_while_commands_stay_responsive() {
    // INV-SCHED-1, INV-SCHED-2, INV-SCHED-3, INV-THREAD-10: global + model
    // pool permits are acquired atomically and scheduler/lane commands remain
    // responsive on other Threads while one model worker is blocked.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let state = Arc::new(Mutex::new(Some((entered_tx, release_rx))));
    let driver = FnDriver::new(move |request, _token| {
        let last_text = request
            .messages()
            .last()
            .map(|m| {
                m.content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .collect::<String>()
            })
            .unwrap_or_default();
        if last_text.contains("blocker") {
            let pair = {
                let mut guard = lock(&state);
                guard.take()
            };
            if let Some((entered_tx, release_rx)) = pair {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            }
            return text_events("late blocker result");
        }
        text_events(&format!("reply {last_text}"))
    });
    let pool = agos_kernel::ModelPoolConfig::new("fn-pool", "fn-driver", "*", 1);
    let config = SchedulerConfig {
        max_concurrent_requests: 2,
        model_pools: vec![pool],
        ..SchedulerConfig::default()
    };
    let (kernel, _now) = make_kernel_with_config(
        Storage::open_in_memory().expect("storage"),
        driver.clone(),
        config,
    );
    let bot1 = kernel.create_bot(Some("one".to_owned())).expect("bot1");
    let bot2 = kernel.create_bot(Some("two".to_owned())).expect("bot2");
    let t1 = kernel
        .create_thread(bot1.id(), Some("t1".to_owned()))
        .expect("t1");
    let t2 = kernel
        .create_thread(bot2.id(), Some("t2".to_owned()))
        .expect("t2");
    send_text(&kernel, t1.id(), "blocker", true);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("blocker entered");
    send_text(&kernel, t2.id(), "second", true);
    wait_until(
        Duration::from_secs(2),
        "second queued for pool slot",
        || {
            let metrics = kernel.scheduler_metrics().expect("metrics");
            metrics.slots.global.used == 1
                && metrics.slots.pools[0].used == 1
                && metrics.queues.queued_for_slot >= 1
        },
    );
    // Scheduler still answers metrics/commands promptly while worker is blocked.
    let start = Instant::now();
    let _ = kernel.scheduler_metrics().expect("metrics");
    assert!(start.elapsed() < Duration::from_millis(500));
    assert!(
        kernel
            .background_thread(t1.id())
            .expect("background noop")
            .is_empty()
    );
    let start = Instant::now();
    assert!(kernel.interrupt_thread(t1.id(), false).expect("interrupt"));
    assert!(start.elapsed() < Duration::from_millis(500));
    // Slot stays used until blocked worker returns.
    let metrics = kernel.scheduler_metrics().expect("metrics");
    assert_eq!(metrics.slots.global.used, 1);
    assert_eq!(metrics.slots.pools[0].used, 1);
    release_tx.send(()).expect("release blocker");
    wait_until(Duration::from_secs(3), "second thread reply", || {
        kernel
            .thread_history(t2.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("reply second"))
            })
    });
    wait_until(Duration::from_secs(3), "all slots released", || {
        let metrics = kernel.scheduler_metrics().expect("metrics");
        metrics.slots.global.used == 0 && metrics.slots.pools[0].used == 0
    });
    let blocker_history = kernel.thread_history(t1.id()).expect("history");
    assert!(blocker_history.iter().all(|m| {
        m.content()
            .iter()
            .all(|b| b.text_content() != Some("late blocker result"))
    }));
}

#[test]
fn m2_priority_order_and_multi_bot_parallelism() {
    // INV-SCHED-3, INV-SCHED-5: ready candidates dispatch by effective priority
    // ascending with FIFO tie-breaking and no preemption.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let state = Arc::new(Mutex::new(Some((entered_tx, release_rx))));
    let driver = FnDriver::new(move |request, _token| {
        let last_text = request
            .messages()
            .last()
            .map(|m| {
                m.content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .collect::<String>()
            })
            .unwrap_or_default();
        if last_text == "blocker" {
            let pair = lock(&state).take();
            if let Some((tx, rx)) = pair {
                let _ = tx.send(());
                let _ = rx.recv();
            }
            return text_events("blocker reply");
        }
        text_events(&format!("reply {last_text}"))
    });
    let config = SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    };
    let (kernel, _now) = make_kernel_with_config(
        Storage::open_in_memory().expect("storage"),
        driver.clone(),
        config,
    );
    let bot_block = kernel.create_bot(Some("block".to_owned())).expect("b");
    let blocker = kernel
        .create_thread(bot_block.id(), Some("blocker".to_owned()))
        .expect("t");
    send_text(&kernel, blocker.id(), "blocker", true);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("blocker entered");
    let high_bot = kernel
        .create_bot_with_priority(Some("high".to_owned()), Some(20))
        .expect("high");
    let mid_bot = kernel
        .create_bot_with_priority(Some("mid".to_owned()), Some(80))
        .expect("mid");
    let low_bot = kernel
        .create_bot_with_priority(Some("low".to_owned()), Some(200))
        .expect("low");
    let high = kernel
        .create_thread(high_bot.id(), Some("high".to_owned()))
        .expect("h");
    let mid = kernel
        .create_thread(mid_bot.id(), Some("mid".to_owned()))
        .expect("m");
    let low = kernel
        .create_thread(low_bot.id(), Some("low".to_owned()))
        .expect("l");
    // Send low, then high, then mid; effective priority should dispatch high, mid, low.
    send_text(&kernel, low.id(), "low", true);
    let _ = mid.id();
    send_text(&kernel, high.id(), "high", true);
    send_text(&kernel, mid.id(), "mid", true);
    let metrics = kernel.scheduler_metrics().expect("metrics");
    let priorities: Vec<u8> = metrics
        .queues
        .by_priority
        .iter()
        .map(|entry| entry.priority)
        .collect();
    assert_eq!(priorities, vec![20, 80, 200]);
    release_tx.send(()).expect("release blocker");
    wait_until(Duration::from_secs(3), "all three replies", || {
        kernel.thread_history(high.id()).expect("h").len() == 2
            && kernel.thread_history(mid.id()).expect("m").len() == 2
            && kernel.thread_history(low.id()).expect("l").len() == 2
    });
    let requests = driver.requests();
    let texts: Vec<String> = requests
        .iter()
        .map(|request| {
            request
                .messages()
                .last()
                .map(|m| {
                    m.content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default()
        })
        .collect();
    assert_eq!(texts, vec!["blocker", "high", "mid", "low"]);
}

#[test]
fn m2_multiple_bots_run_in_parallel_without_bot_quota() {
    // INV-SCHED-1, INV-THREAD-10: multiple Bots/Threads run in parallel under
    // only global+pool limits.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<String>();
    let release = Arc::new(Mutex::new(Vec::<std::sync::mpsc::Sender<()>>::new()));
    let entered_tx = Arc::new(Mutex::new(entered_tx));
    let driver = {
        let entered_tx = Arc::clone(&entered_tx);
        let release = Arc::clone(&release);
        FnDriver::new(move |request, _token| {
            let last_text = request
                .messages()
                .last()
                .map(|m| {
                    m.content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            let (tx, rx) = std::sync::mpsc::channel();
            lock(&release).push(tx);
            let _ = lock(&entered_tx).send(last_text.clone());
            let _ = rx.recv();
            text_events(&format!("done {last_text}"))
        })
    };
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let bot1 = kernel.create_bot(Some("one".to_owned())).expect("b1");
    let bot2 = kernel.create_bot(Some("two".to_owned())).expect("b2");
    let t1 = kernel
        .create_thread(bot1.id(), Some("t1".to_owned()))
        .expect("t1");
    let t2 = kernel
        .create_thread(bot2.id(), Some("t2".to_owned()))
        .expect("t2");
    send_text(&kernel, t1.id(), "one", true);
    send_text(&kernel, t2.id(), "two", true);
    let first = entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("first entered");
    let second = entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("second entered");
    assert_ne!(first, second);
    let metrics = kernel.scheduler_metrics().expect("metrics");
    assert_eq!(metrics.threads.running_model, 2);
    assert_eq!(metrics.slots.global.used, 2);
    for tx in lock(&release).iter() {
        let _ = tx.send(());
    }
    wait_until(Duration::from_secs(3), "both done", || {
        kernel.thread_history(t1.id()).expect("h1").len() == 2
            && kernel.thread_history(t2.id()).expect("h2").len() == 2
    });
}

#[test]
fn m2_wait_rejects_cross_thread_sibling_grandparent_and_fork_jobs() {
    let job_holder = Arc::new(Mutex::new(None::<ToolCallId>));
    let driver = {
        let job_holder = Arc::clone(&job_holder);
        FnDriver::new(move |request, _token| {
            let last_text = request
                .messages()
                .last()
                .map(|m| {
                    m.content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            if last_text.contains("start bg sub") {
                return tool_events(vec![(
                    "fake_subagent",
                    json!({"description": "d", "prompt": "sub task", "background": true}),
                )]);
            }
            if last_text.contains("wait job") {
                let job_id = lock(&job_holder).clone().expect("job id");
                return tool_events(vec![("wait", json!({"job_id": job_id.to_string()}))]);
            }
            if last_text.contains("sub task") {
                return text_events("sub done");
            }
            text_events("ok")
        })
    };
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let parent = kernel
        .create_thread(bot.id(), Some("parent".to_owned()))
        .expect("parent");
    let child = kernel
        .create_subthread(parent.id(), Some("child".to_owned()), Some(150))
        .expect("child");
    let other = kernel
        .create_thread(bot.id(), Some("other".to_owned()))
        .expect("other");
    send_text(&kernel, child.id(), "start bg sub", true);
    wait_until(Duration::from_secs(3), "job created", || {
        kernel
            .storage()
            .tool_calls_for_thread(child.id())
            .expect("calls")
            .iter()
            .any(|c| c.tool_name == "fake_subagent")
    });
    let job_id = kernel
        .storage()
        .tool_calls_for_thread(child.id())
        .expect("calls")
        .into_iter()
        .find(|c| c.tool_name == "fake_subagent")
        .expect("job")
        .call_id;
    *lock(&job_holder) = Some(job_id.clone());
    let fork = kernel
        .fork_thread(child.id(), Some("fork".to_owned()), None)
        .expect("fork");
    // Wait for background subagent child to finish so job is terminal, still ownership rejected.
    wait_until(Duration::from_secs(3), "job terminal", || {
        kernel
            .storage()
            .get_background_job(&job_id)
            .expect("job")
            .is_some_and(|job| job.status != agos_domain::JobStatus::Running)
    });
    for target in [parent.id(), other.id(), fork.thread.id()] {
        let before = kernel
            .storage()
            .tool_calls_for_thread(target)
            .expect("calls")
            .len();
        send_text(&kernel, target, "wait job", true);
        wait_until(Duration::from_secs(3), "unavailable wait result", || {
            let waits: Vec<_> = kernel
                .storage()
                .tool_calls_for_thread(target)
                .expect("calls")
                .into_iter()
                .filter(|c| c.tool_name == "wait")
                .collect();
            !waits.is_empty()
                && waits
                    .iter()
                    .all(|c| c.status != agos_domain::ToolCallStatus::Started)
        });
        let calls = kernel
            .storage()
            .tool_calls_for_thread(target)
            .expect("calls");
        let wait = calls.iter().find(|c| c.tool_name == "wait").expect("wait");
        assert_eq!(wait.status, agos_domain::ToolCallStatus::Completed);
        assert!(wait.error().expect("error").is_some());
        assert!(calls.len() > before);
        let history = kernel.thread_history(target).expect("history");
        let tool_result = history
            .iter()
            .rev()
            .find(|m| matches!(m.source(), MessageSource::Tool { name } if name == "wait"));
        assert!(tool_result.is_some());
    }
    assert!(
        kernel
            .scheduler_wait_call_ids(parent.id(), child.id())
            .expect("edges")
            .is_none()
    );
}

#[test]
fn m2_wait_on_error_job_returns_tool_error_and_consumes_notification() {
    // INV-TOOL-1, INV-PERSIST-4: wait target error is a tool-level error result
    // and consumes the pending synthetic notification once.
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "background": true}),
    )]);
    driver.push_text("started");
    let (kernel, _now, fake_tools) =
        make_kernel_with_fake(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "start", true);
    wait_until(Duration::from_secs(3), "job running", || {
        kernel
            .storage()
            .running_jobs(thread.id())
            .expect("jobs")
            .len()
            == 1
            && kernel
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|m| {
                    m.content()
                        .iter()
                        .any(|b| b.text_content() == Some("started"))
                })
    });
    let job_id = kernel.storage().running_jobs(thread.id()).expect("jobs")[0]
        .job_id
        .clone();
    driver.push_tools(vec![("wait", json!({"job_id": job_id.to_string()}))]);
    driver.push_text("after error wait");
    send_text(&kernel, thread.id(), "wait", true);
    wait_until(Duration::from_secs(3), "wait registered", || {
        kernel
            .storage()
            .tool_calls_for_thread(thread.id())
            .expect("calls")
            .iter()
            .any(|c| c.tool_name == "wait" && c.status == agos_domain::ToolCallStatus::Started)
    });
    fake_tools.fail_job(job_id.as_str(), "command exploded");
    wait_until(Duration::from_secs(3), "wait error completion", || {
        kernel
            .storage()
            .tool_calls_for_thread(thread.id())
            .expect("calls")
            .iter()
            .any(|c| c.tool_name == "wait" && c.status == agos_domain::ToolCallStatus::Completed)
    });
    let wait_call = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls")
        .into_iter()
        .find(|c| c.tool_name == "wait")
        .expect("wait");
    assert_eq!(wait_call.status, agos_domain::ToolCallStatus::Completed);
    let error = wait_call.error().expect("error").expect("some");
    assert_eq!(error.agos_code, "shell_failed");
    assert!(wait_call.result().expect("result").is_none());
    let history = kernel.thread_history(thread.id()).expect("history");
    assert!(history.iter().any(|m| {
        m.source()
            == &MessageSource::Tool {
                name: "wait".to_owned(),
            }
            && matches!(
                &m.content()[0],
                ContentBlock::ToolResult { is_error: true, .. }
            )
    }));
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::ConsumedByWait
    );
    assert!(
        kernel
            .thread_inbox(thread.id())
            .expect("inbox")
            .iter()
            .all(|e| Some(&e.item.id) != job.notification_id.as_ref())
    );
    assert!(history.iter().all(|m| {
        m.content()
            .iter()
            .all(|b| !b.text_content().is_some_and(|t| t.contains("<shell")))
    }));
}

#[test]
fn m2_wait_timeout_is_cancelled_when_job_completes_first_and_invalid_timeouts_error() {
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "background": true}),
    )]);
    driver.push_text("started");
    let (kernel, now, fake_tools) =
        make_kernel_with_fake(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "start", true);
    wait_until(Duration::from_secs(3), "job running", || {
        kernel
            .storage()
            .running_jobs(thread.id())
            .expect("jobs")
            .len()
            == 1
            && kernel
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|m| {
                    m.content()
                        .iter()
                        .any(|b| b.text_content() == Some("started"))
                })
    });
    let job_id = kernel.storage().running_jobs(thread.id()).expect("jobs")[0]
        .job_id
        .clone();
    driver.push_tools(vec![(
        "wait",
        json!({"job_id": job_id.to_string(), "timeout_ms": 100}),
    )]);
    driver.push_text("waited");
    send_text(&kernel, thread.id(), "wait", true);
    wait_until(Duration::from_secs(3), "wait registered", || {
        kernel
            .storage()
            .tool_calls_for_thread(thread.id())
            .expect("calls")
            .iter()
            .any(|c| c.tool_name == "wait")
    });
    let wait_call = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls")
        .into_iter()
        .find(|c| c.tool_name == "wait")
        .expect("wait");
    fake_tools.release_job(job_id.as_str());
    wait_until(Duration::from_secs(3), "wait got result", || {
        kernel
            .storage()
            .get_tool_call(&wait_call.call_id)
            .expect("call")
            .is_some_and(|c| c.status == agos_domain::ToolCallStatus::Completed)
    });
    let base = now.load(Ordering::SeqCst);
    now.store(base + 1000, Ordering::SeqCst);
    kernel.advance_time_to(base + 1000).expect("advance");
    let completed: Vec<_> = kernel
        .read_events(&EventQuery {
            thread_id: Some(thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("events")
        .into_iter()
        .filter(|e| {
            matches!(
                e.kind,
                EventKind::ToolCallCompleted | EventKind::ToolCallFailed
            ) && e.payload["call_id"] == json!(wait_call.call_id.to_string())
        })
        .collect();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].kind, EventKind::ToolCallCompleted);
    assert!(completed[0].payload["result"]["timed_out"].is_null());
    let wait_record = kernel
        .storage()
        .get_tool_call(&wait_call.call_id)
        .expect("call")
        .expect("exists");
    assert_eq!(
        wait_record.result().expect("result").expect("some")["output"],
        json!("block completed")
    );
    // Invalid timeout values return tool errors.
    driver.push_tools(vec![
        (
            "wait",
            json!({"job_id": job_id.to_string(), "timeout_ms": 0}),
        ),
        (
            "wait",
            json!({"job_id": job_id.to_string(), "timeout_ms": -1}),
        ),
        (
            "wait",
            json!({"job_id": job_id.to_string(), "timeout_ms": 1.5}),
        ),
    ]);
    driver.push_text("invalid done");
    send_text(&kernel, thread.id(), "invalid", true);
    wait_until(Duration::from_secs(3), "invalid wait results", || {
        let waits: Vec<_> = kernel
            .storage()
            .tool_calls_for_thread(thread.id())
            .expect("calls")
            .into_iter()
            .filter(|c| c.tool_name == "wait")
            .collect();
        waits.len() == 4
            && waits
                .iter()
                .all(|c| c.status != agos_domain::ToolCallStatus::Started)
    });
    let waits: Vec<_> = kernel
        .storage()
        .tool_calls_for_thread(thread.id())
        .expect("calls")
        .into_iter()
        .filter(|c| c.tool_name == "wait")
        .collect();
    for call in waits.iter().filter(|c| c.call_id != wait_call.call_id) {
        assert_eq!(call.status, agos_domain::ToolCallStatus::Completed);
        assert_eq!(
            call.error().expect("error").expect("some").agos_code,
            "invalid_arguments"
        );
    }
}

#[test]
fn m2_background_shell_background_true_explicit_timeout_notifies_timeout() {
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "background": true, "timeout": 30}),
    )]);
    driver.push_text("bg");
    let (kernel, now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "start", true);
    wait_until(Duration::from_secs(3), "bg job running", || {
        kernel
            .storage()
            .running_jobs(thread.id())
            .expect("jobs")
            .len()
            == 1
            && kernel
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|m| m.content().iter().any(|b| b.text_content() == Some("bg")))
    });
    let job_id = kernel.storage().running_jobs(thread.id()).expect("jobs")[0]
        .job_id
        .clone();
    let base = now.load(Ordering::SeqCst);
    now.store(base + 30, Ordering::SeqCst);
    kernel.advance_time_to(base + 30).expect("advance");
    wait_until(Duration::from_secs(3), "job timeout completed", || {
        kernel
            .storage()
            .get_background_job(&job_id)
            .expect("job")
            .is_some_and(|job| job.status == agos_domain::JobStatus::Completed)
    });
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.timeout, Some(true));
    assert!(matches!(
        job.notification_state,
        agos_domain::NotificationState::Admitted | agos_domain::NotificationState::Delivered
    ));
    driver.push_text("notified");
    wait_until(
        Duration::from_secs(3),
        "timeout notification delivered",
        || {
            kernel
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|m| {
                    m.item_type() == Some(agos_domain::MessageItemType::Synthetic)
                        && m.content().iter().any(|b| {
                            b.text_content().is_some_and(|t| {
                                t.contains("<shell") && t.contains("Timed out before completion")
                            })
                        })
                })
        },
    );
}

#[test]
fn m2_real_timer_thread_fires_retry_deadline() {
    let driver = QueueDriver::new();
    driver.push(error_event("transient", "once", true));
    driver.push_text("real timer retry ok");
    let retry = agos_kernel::RetryPolicy {
        max_retry_attempts: 1,
        max_timeout_retries: -1,
        initial_delay_ms: 20,
        backoff_multiplier: 1,
        max_delay_ms: 20,
        jitter_fraction: 0.0,
        retry_after_max_ms: 900_000,
    };
    let config = SchedulerConfig {
        retry,
        ..SchedulerConfig::default()
    };
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open_in_memory().expect("storage"),
            driver.clone(),
            Arc::new(agos_kernel::SystemClock),
            Box::new(DeterministicIdGenerator::new(1_700_000_009_000)),
        )
        .with_scheduler_config(config)
        .with_timer_mode(TimerMode::Real),
    );
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "hello timer", true);
    wait_until(Duration::from_secs(3), "real timer retry completed", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("real timer retry ok"))
            })
    });
    assert_eq!(driver.requests().len(), 2);
    assert_eq!(kernel.scheduler_metrics().expect("metrics").retry_count, 1);
}

#[test]
fn m2_duplicate_send_bypasses_quota_and_returns_original_without_events() {
    let config = SchedulerConfig {
        max_queued_turns: 0,
        ..SchedulerConfig::default()
    };
    let driver = QueueDriver::new();
    let (kernel, _now) =
        make_kernel_with_config(Storage::open_in_memory().expect("storage"), driver, config);
    let (_bot, thread) = setup_thread(&kernel);
    // First persisted item is wake=false so it does not need admission.
    let original = kernel
        .send_message(
            SendMessageRequest::new(
                thread.id().clone(),
                MessageSource::Client {
                    client_id: "cli".to_owned(),
                },
                vec![ContentBlock::text(
                    "same",
                    Provenance::Client {
                        client_id: "cli".to_owned(),
                    },
                )],
            )
            .with_wake(false)
            .with_dedup_key("dup-key"),
        )
        .expect("first send");
    wait_until(Duration::from_secs(3), "first send event persisted", || {
        kernel
            .storage()
            .read_events(&EventQuery {
                thread_id: Some(thread.id().clone()),
                ..EventQuery::default()
            })
            .expect("events")
            .iter()
            .any(|event| event.kind == EventKind::InboxEnqueued)
    });
    let seq_before = kernel.storage().last_seq().expect("seq");
    // Duplicate with wake=true must return original and not hit quota admission.
    let duplicate = kernel
        .send_message(
            SendMessageRequest::new(
                thread.id().clone(),
                MessageSource::Client {
                    client_id: "cli".to_owned(),
                },
                vec![ContentBlock::text(
                    "different",
                    Provenance::Client {
                        client_id: "cli".to_owned(),
                    },
                )],
            )
            .with_wake(true)
            .with_dedup_key("dup-key"),
        )
        .expect("duplicate");
    assert!(duplicate.deduplicated);
    assert_eq!(duplicate.message, original.message);
    assert_eq!(kernel.storage().last_seq().expect("seq"), seq_before);
    assert_eq!(
        kernel
            .scheduler_metrics()
            .expect("metrics")
            .admission_rejected,
        0
    );
}

#[test]
fn m2_fake_subagent_foreground_background_conversion_keeps_child_running() {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let gate = Arc::new(Mutex::new(Some((entered_tx, release_rx))));
    let child_id_holder = Arc::new(Mutex::new(None::<String>));
    let driver = {
        let gate = Arc::clone(&gate);
        let child_id_holder = Arc::clone(&child_id_holder);
        FnDriver::new(move |request, token| {
            let last = request.messages().last();
            let last_text = last
                .map(|message| {
                    message
                        .content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            let has_fake_subagent_tool_result = request.messages().iter().any(|message| {
                matches!(message.source(), MessageSource::Tool { name } if name == "fake_subagent")
            });
            if last_text.contains("<subagent") {
                return text_events("notification handled");
            }
            if has_fake_subagent_tool_result {
                return text_events("parent continued");
            }
            if last_text.contains("start parent") {
                let child_id = lock(&child_id_holder).clone().expect("child id");
                return tool_events(vec![(
                    "fake_subagent",
                    json!({"description": "d", "prompt": "child task", "thread_id": child_id}),
                )]);
            }
            if last_text.contains("child task") {
                let pair = lock(&gate).take();
                if let Some((entered_tx, release_rx)) = pair {
                    let _ = entered_tx.send(());
                    loop {
                        match release_rx.recv_timeout(Duration::from_millis(5)) {
                            Ok(()) => break,
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                                if token.is_cancelled() {
                                    return error_event("cancelled", "cancelled", false);
                                }
                            }
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                        }
                    }
                }
                if token.is_cancelled() {
                    return error_event("cancelled", "cancelled", false);
                }
                return text_events("child done");
            }
            text_events("unused")
        })
    };
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let bot = kernel
        .create_bot_with_priority(Some("assistant".to_owned()), Some(60))
        .expect("bot");
    let parent = kernel
        .create_thread(bot.id(), Some("parent".to_owned()))
        .expect("parent");
    let child = kernel
        .create_subthread(parent.id(), Some("child".to_owned()), Some(220))
        .expect("child");
    *lock(&child_id_holder) = Some(child.id().to_string());
    send_text(&kernel, parent.id(), "start parent", true);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("child entered");
    wait_until(Duration::from_secs(2), "waiting child", || {
        kernel
            .scheduler_thread_snapshot(parent.id())
            .expect("snap")
            .is_some_and(|s| s.phase == Some(agos_kernel::ThreadPhase::WaitingChild))
    });
    let converted = kernel.background_thread(parent.id()).expect("background");
    assert_eq!(converted.len(), 1);
    let job_id = converted[0].clone();
    wait_until(
        Duration::from_secs(3),
        "background conversion persisted",
        || {
            kernel
                .storage()
                .get_background_job(&job_id)
                .ok()
                .flatten()
                .is_some_and(|job| job.background)
        },
    );
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert!(job.background);
    assert_eq!(job.child_thread_id, Some(child.id().clone()));
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::Pending
    );
    // Parent continues and its child priority boost is restored while child runs.
    wait_until(
        Duration::from_secs(3),
        "parent continued after conversion",
        || {
            kernel
                .thread_history(parent.id())
                .expect("history")
                .iter()
                .any(|m| {
                    m.content()
                        .iter()
                        .any(|b| b.text_content() == Some("parent continued"))
                })
        },
    );
    let child_snap = kernel
        .scheduler_thread_snapshot(child.id())
        .expect("snap")
        .expect("child");
    assert_eq!(child_snap.effective_priority, 220);
    let parent_snap = kernel
        .scheduler_thread_snapshot(parent.id())
        .expect("snap")
        .expect("parent");
    assert_eq!(parent_snap.phase, Some(agos_kernel::ThreadPhase::Blocked));
    assert!(
        kernel
            .scheduler_wait_call_ids(parent.id(), child.id())
            .expect("edge")
            .is_none()
    );
    let origin = kernel
        .storage()
        .get_tool_call(&job_id)
        .expect("call")
        .expect("exists");
    assert_eq!(origin.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        origin.result().expect("result").expect("some")["status"],
        json!("running")
    );
    // Child finishes as a background job and sends synthetic notification.
    release_tx.send(()).expect("release child");
    wait_until(
        Duration::from_secs(3),
        "subagent notification delivered",
        || {
            kernel
                .thread_history(parent.id())
                .expect("history")
                .iter()
                .any(|m| {
                    m.item_type() == Some(agos_domain::MessageItemType::Synthetic)
                        && m.content()
                            .iter()
                            .any(|b| b.text_content().is_some_and(|t| t.contains("<subagent")))
                })
        },
    );
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Completed);
}

struct PanicDriver {
    calls: AtomicU64,
}

impl ModelDriver for PanicDriver {
    fn driver_name(&self) -> &str {
        "panic"
    }
    fn model_name(&self) -> &str {
        "panic-model"
    }
    fn stream(&self, _request: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            panic!("driver panic");
        }
        Ok(Box::new(VecStream {
            events: text_events("after panic").into(),
        }))
    }
}

#[test]
fn m2_worker_panic_releases_slot_and_persists_terminal_failure() {
    // INV-SCHED-1, INV-PERSIST-1: a panicking worker still releases its slot
    // after exit and never leaks the slot to other Threads.
    let driver = Arc::new(PanicDriver {
        calls: AtomicU64::new(0),
    });
    let config = SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    };
    let (kernel, _now) =
        make_kernel_with_config(Storage::open_in_memory().expect("storage"), driver, config);
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let t1 = kernel
        .create_thread(bot.id(), Some("t1".to_owned()))
        .expect("t1");
    let t2 = kernel
        .create_thread(bot.id(), Some("t2".to_owned()))
        .expect("t2");
    send_text(&kernel, t1.id(), "panic", true);
    wait_until(Duration::from_secs(3), "panic turn terminal", || {
        kernel
            .read_events(&EventQuery {
                thread_id: Some(t1.id().clone()),
                ..EventQuery::default()
            })
            .expect("events")
            .iter()
            .any(|e| e.kind == EventKind::ModelFailed)
    });
    wait_until(Duration::from_secs(3), "slot released after panic", || {
        kernel
            .scheduler_metrics()
            .expect("metrics")
            .slots
            .global
            .used
            == 0
    });
    let events = kernel
        .read_events(&EventQuery {
            thread_id: Some(t1.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    let failed = events
        .iter()
        .find(|e| e.kind == EventKind::ModelFailed)
        .expect("failed");
    assert_eq!(
        failed.payload["error"]["agos_code"],
        json!("model_driver_panic")
    );
    // Another Thread can now use the slot.
    send_text(&kernel, t2.id(), "continue", true);
    wait_until(Duration::from_secs(3), "other thread completes", || {
        kernel
            .thread_history(t2.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("after panic"))
            })
    });
}

#[test]
fn m2_fake_subagent_fork_mode_copies_parent_history_and_runs_child() {
    let driver = FnDriver::new(move |request, _token| {
        let last = request.messages().last();
        let last_tool = last.and_then(|message| match message.source() {
            MessageSource::Tool { name } => Some(name.clone()),
            _ => None,
        });
        let last_text = last
            .map(|message| {
                message
                    .content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .collect::<String>()
            })
            .unwrap_or_default();
        if last_tool.as_deref() == Some("fake_subagent") {
            return text_events("parent fork done");
        }
        if last_text.contains("start fork") {
            return tool_events(vec![(
                "fake_subagent",
                json!({"description": "forked", "prompt": "fork child task", "fork": true}),
            )]);
        }
        if last_text.contains("fork child task") {
            // Forked child context includes copied parent history and fork hint.
            assert!(
                request
                    .messages()
                    .iter()
                    .any(|message| message.content().iter().any(|block| {
                        block
                            .text_content()
                            .is_some_and(|text| text.contains("<agos_forked"))
                    }))
            );
            assert!(
                request
                    .messages()
                    .iter()
                    .any(|message| message.content().iter().any(|block| block
                        .text_content()
                        .is_some_and(|text| text.contains("start fork"))))
            );
            return text_events("fork child done");
        }
        text_events("unused")
    });
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, parent) = setup_thread(&kernel);
    send_text(&kernel, parent.id(), "start fork", true);
    wait_until(Duration::from_secs(3), "parent fork done", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|m| {
                m.content()
                    .iter()
                    .any(|b| b.text_content() == Some("parent fork done"))
            })
            && kernel
                .storage()
                .tool_calls_for_thread(parent.id())
                .expect("calls")
                .iter()
                .any(|call| {
                    call.tool_name == "fake_subagent"
                        && call.status == agos_domain::ToolCallStatus::Completed
                })
    });
    let sub_call = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .find(|c| c.tool_name == "fake_subagent")
        .expect("sub call");
    assert_eq!(sub_call.status, agos_domain::ToolCallStatus::Completed);
    let result = sub_call.result().expect("result").expect("some");
    assert_eq!(result["output"], json!("fork child done"));
    let child_id = agos_domain::ThreadId::parse(result["thread_id"].as_str().expect("thread id"))
        .expect("valid thread id");
    let child = kernel
        .get_thread(&child_id)
        .expect("child")
        .expect("exists");
    assert_eq!(child.parent_thread_id(), Some(parent.id()));
    let child_history = kernel.thread_history(&child_id).expect("history");
    assert!(child_history.iter().any(|m| {
        m.content()
            .iter()
            .any(|b| b.text_content().is_some_and(|t| t.contains("<agos_forked")))
    }));
    assert!(child_history.iter().any(|m| {
        m.content()
            .iter()
            .any(|b| b.text_content().is_some_and(|t| t.contains("start fork")))
    }));
    assert!(child_history.iter().any(|m| {
        m.content()
            .iter()
            .any(|b| b.text_content() == Some("fork child done"))
    }));
}

#[test]
fn m2_streaming_events_have_push_order_block_indices_and_finish_metadata() {
    // INV-PROTO-4/6/7, INV-MODEL-2: streaming block events arrive in single-
    // subscription push order without event-level sequence, start explicitly,
    // have gapless block_index values, and completion carries the persisted
    // reply plus closed finish_reason and opaque usage.
    let driver = Arc::new(MockDriver::new(
        MockScript::new(vec![MockStep::new(
            MockOutcome::response(["a", "b", "c"], FinishReason::Length)
                .with_usage(json!({"output_tokens": 3})),
        )])
        .with_name("streaming"),
    ));
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    let collector = Collector::attach(&kernel, thread.id());
    let input = send_text(&kernel, thread.id(), "stream", true);
    let turn_kinds = |event: &EventEnvelope| {
        matches!(
            event.kind,
            EventKind::TurnStarted
                | EventKind::TurnBlockStarted
                | EventKind::TurnTextDelta
                | EventKind::TurnCompleted
                | EventKind::TurnFailed
        )
    };
    wait_until(Duration::from_secs(3), "stream completed", || {
        collector
            .events()
            .iter()
            .any(|event| event.kind == EventKind::TurnCompleted)
    });
    wait_until(Duration::from_secs(3), "stream events flushed", || {
        collector
            .events()
            .iter()
            .filter(|event| turn_kinds(event))
            .count()
            == 6
    });
    let all_events = collector.events();
    let events: Vec<EventEnvelope> = all_events
        .iter()
        .filter(|event| turn_kinds(event))
        .cloned()
        .collect();
    let stored = kernel
        .read_events(&EventQuery {
            thread_id: Some(thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert!(
        stored
            .iter()
            .any(|event| event.kind == EventKind::ModelRequested)
    );
    assert!(
        stored
            .iter()
            .any(|event| event.kind == EventKind::ModelResponded)
    );
    assert!(stored.iter().all(|event| {
        !matches!(
            event.kind,
            EventKind::TurnStarted
                | EventKind::TurnBlockStarted
                | EventKind::TurnTextDelta
                | EventKind::TurnCompleted
        )
    }));
    let history = kernel.thread_history(thread.id()).expect("history");
    let reply = history
        .iter()
        .find(|message| message.source() == &MessageSource::Model)
        .expect("reply");
    assert!(
        all_events
            .iter()
            .all(|event| event.thread_id.as_ref() == Some(thread.id()))
    );
    let event_kinds: Vec<EventKind> = events.iter().map(|event| event.kind).collect();
    assert_eq!(
        event_kinds,
        vec![
            EventKind::TurnStarted,
            EventKind::TurnBlockStarted,
            EventKind::TurnTextDelta,
            EventKind::TurnTextDelta,
            EventKind::TurnTextDelta,
            EventKind::TurnCompleted,
        ]
    );
    let (turn_id, reply_id) = match &events[0].payload {
        EventPayload::TurnStarted(payload) => {
            assert_eq!(payload.trigger_message_id, input.id().to_string());
            assert_eq!(payload.reply_message_id, reply.id().to_string());
            (payload.turn_id.clone(), payload.reply_message_id.clone())
        }
        other => panic!("expected TurnStarted, got {other:?}"),
    };
    match &events[1].payload {
        EventPayload::TurnBlockStarted(payload) => {
            assert_eq!(payload.turn_id, turn_id);
            assert_eq!(payload.reply_message_id, reply_id);
            assert_eq!(payload.block_index, 0);
            assert_eq!(payload.block_type, "text");
        }
        other => panic!("expected TurnBlockStarted, got {other:?}"),
    }
    let deltas: Vec<&str> = events[2..5]
        .iter()
        .map(|event| match &event.payload {
            EventPayload::TurnTextDelta(payload) => {
                assert_eq!(payload.turn_id, turn_id);
                assert_eq!(payload.reply_message_id, reply_id);
                assert_eq!(payload.block_index, 0);
                payload.delta.as_str()
            }
            other => panic!("expected TurnTextDelta, got {other:?}"),
        })
        .collect();
    assert_eq!(deltas, vec!["a", "b", "c"]);
    match &events[5].payload {
        EventPayload::TurnCompleted(payload) => {
            assert_eq!(payload.turn_id, turn_id);
            assert_eq!(payload.reply_message_id, reply_id);
            let message =
                agos_thread::decode_message_payload(payload.message.clone()).expect("message");
            assert_eq!(&message, reply);
            assert_eq!(payload.finish_reason, FinishReason::Length);
            assert_eq!(
                payload
                    .usage
                    .as_ref()
                    .and_then(|usage| serde_json::to_value(usage).ok()),
                Some(json!({"output_tokens": 3}))
            );
        }
        other => panic!("expected TurnCompleted, got {other:?}"),
    }
}

#[test]
fn m2_pre_retrieval_hook_runs_after_delivery_before_model_request() {
    // INV-KERNEL-4, INV-PERSIST-1/3, INV-MODEL-2: pre-retrieval observes the
    // delivered canonical snapshot once per model turn before the model call.
    let records = Arc::new(Mutex::new(Vec::new()));
    let sequence = Arc::new(Mutex::new(Vec::new()));
    let driver = {
        let sequence = Arc::clone(&sequence);
        FnDriver::new(move |request, _token| {
            lock(&sequence).push("model".to_owned());
            let has_tool_result = request.messages().iter().any(|message| {
                matches!(
                    message.source(),
                    MessageSource::Tool { name } if name == "fake_echo"
                )
            });
            if has_tool_result {
                text_events("done")
            } else {
                tool_events(vec![("fake_echo", json!({"text": "hi"}))])
            }
        })
    };
    let hook = Arc::new(RecordingHook {
        records: Arc::clone(&records),
        sequence: Arc::clone(&sequence),
    });
    let (clock, _now) = ManualClock::new(1_700_000_010_000);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open_in_memory().expect("storage"),
            driver,
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_010_000)),
        )
        .with_pre_retrieval(hook)
        .with_timer_mode(TimerMode::Manual),
    );
    let (_bot, thread) = setup_thread(&kernel);
    let input = send_text(&kernel, thread.id(), "go", true);
    wait_until(Duration::from_secs(3), "tool loop finished", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("done"))
            })
    });
    assert_eq!(
        lock(&sequence).as_slice(),
        ["hook", "model", "hook", "model"]
    );
    let records = lock(&records);
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].thread_id, *thread.id());
    assert_eq!(records[0].trigger_message_id, *input.id());
    assert_eq!(records[1].thread_id, *thread.id());
    assert_eq!(records[1].trigger_message_id, *input.id());
    assert_ne!(records[0].turn_id, records[1].turn_id);
    assert!(records[0].messages.iter().any(|message| {
        message
            .content()
            .iter()
            .any(|block| block.text_content() == Some("go"))
    }));
    assert!(records[1].messages.iter().any(|message| {
        matches!(message.source(), MessageSource::Tool { name } if name == "fake_echo")
            && message.content().iter().any(|block| {
                matches!(
                    block,
                    ContentBlock::ToolResult { content, is_error: false, .. } if content == "hi"
                )
            })
    }));
}

#[test]
fn m2_priority_equal_lower_higher_and_recovery_restore() {
    // INV-SCHED-2, INV-THREAD-5: explicit child/fork priority equal to or lower
    // than the parent is accepted; higher priority is rejected without side
    // effects; restart recovery restores persisted base priorities and clears
    // transient wait relationships.
    let db = TempDb::new("priority");
    let path = db.path();
    let driver = QueueDriver::new();
    let (kernel, _now) = make_kernel(Storage::open(&path).expect("storage"), driver);
    let bot = kernel
        .create_bot_with_priority(Some("assistant".to_owned()), Some(120))
        .expect("bot");
    let parent = kernel
        .create_thread(bot.id(), Some("parent".to_owned()))
        .expect("parent");
    let equal = kernel
        .create_subthread(parent.id(), Some("equal".to_owned()), Some(120))
        .expect("equal priority child");
    assert_eq!(equal.priority(), 120);
    let equal_snap = kernel
        .scheduler_thread_snapshot(equal.id())
        .expect("snapshot")
        .expect("equal");
    assert_eq!(equal_snap.base_priority, 120);
    assert_eq!(equal_snap.effective_priority, 120);
    let lower = kernel
        .create_subthread(parent.id(), Some("lower".to_owned()), Some(200))
        .expect("lower priority child");
    assert_eq!(lower.priority(), 200);
    assert!(matches!(
        kernel.create_subthread(parent.id(), Some("higher".to_owned()), Some(119)),
        Err(KernelError::InvalidInput(_))
    ));
    wait_until(
        Duration::from_secs(3),
        "priority setup threads persisted",
        || {
            kernel
                .storage()
                .list_all_threads()
                .is_ok_and(|threads| threads.len() == 3)
        },
    );
    assert_eq!(
        kernel.storage().list_all_threads().expect("threads").len(),
        3
    );
    let fork_equal = kernel
        .fork_thread(parent.id(), Some("fork-equal".to_owned()), Some(120))
        .expect("fork equal");
    assert_eq!(fork_equal.thread.priority(), 120);
    let fork_lower = kernel
        .fork_thread(parent.id(), Some("fork-lower".to_owned()), Some(180))
        .expect("fork lower");
    assert_eq!(fork_lower.thread.priority(), 180);
    assert!(matches!(
        kernel.fork_thread(parent.id(), Some("fork-higher".to_owned()), Some(119)),
        Err(KernelError::InvalidInput(_))
    ));
    wait_until(
        Duration::from_secs(3),
        "forked priority threads persisted",
        || {
            kernel
                .storage()
                .list_all_threads()
                .is_ok_and(|threads| threads.len() == 5)
        },
    );
    assert_eq!(
        kernel.storage().list_all_threads().expect("threads").len(),
        5
    );
    drop(kernel);

    let (recovered, _now2) =
        make_kernel(Storage::open(&path).expect("storage2"), QueueDriver::new());
    let report = recovered.recover_startup(10).expect("recover");
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    for (thread_id, priority) in [
        (parent.id().clone(), 120u8),
        (equal.id().clone(), 120),
        (lower.id().clone(), 200),
        (fork_equal.thread.id().clone(), 120),
        (fork_lower.thread.id().clone(), 180),
    ] {
        let snapshot = recovered
            .scheduler_thread_snapshot(&thread_id)
            .expect("snapshot")
            .expect("thread snapshot");
        assert_eq!(snapshot.base_priority, priority);
        assert_eq!(snapshot.effective_priority, priority);
        assert!(snapshot.waiter.is_none());
        assert!(snapshot.waiting_on.is_empty());
    }
}

#[test]
fn m2_recovery_enqueues_all_runnable_work_before_priority_and_wake_dispatch() {
    // INV-SCHED-1/3/5, INV-PERSIST-3: startup recovery registers and enqueues
    // every runnable Thread before dispatch so finite slots select by
    // (effective_priority, wake_seq) instead of registration order.
    let db = TempDb::new("recover-order");
    let path = db.path();
    let (first, _now) = make_kernel(Storage::open(&path).expect("storage"), QueueDriver::new());
    let low = first
        .create_bot_with_priority(Some("low".to_owned()), Some(200))
        .expect("low bot");
    let low_thread = first
        .create_thread(low.id(), Some("low".to_owned()))
        .expect("low thread");
    let high = first
        .create_bot_with_priority(Some("high".to_owned()), Some(50))
        .expect("high bot");
    let high_thread = first
        .create_thread(high.id(), Some("high".to_owned()))
        .expect("high thread");
    let same_a = first
        .create_bot_with_priority(Some("same-a".to_owned()), Some(100))
        .expect("same a bot");
    let same_a_thread = first
        .create_thread(same_a.id(), Some("same-a".to_owned()))
        .expect("same a thread");
    let same_b = first
        .create_bot_with_priority(Some("same-b".to_owned()), Some(100))
        .expect("same b bot");
    let same_b_thread = first
        .create_thread(same_b.id(), Some("same-b".to_owned()))
        .expect("same b thread");
    for (thread_id, text) in [
        (low_thread.id(), "low"),
        (high_thread.id(), "high"),
        (same_a_thread.id(), "same-early"),
        (same_b_thread.id(), "same-late"),
    ] {
        let outcome = first
            .send_message_deferred(SendMessageRequest::new(
                thread_id.clone(),
                MessageSource::Client {
                    client_id: "cli".to_owned(),
                },
                vec![ContentBlock::text(
                    text,
                    Provenance::Client {
                        client_id: "cli".to_owned(),
                    },
                )],
            ))
            .expect("deferred send");
        assert!(outcome.should_schedule);
    }
    wait_until(Duration::from_secs(3), "deferred inboxes persisted", || {
        [
            low_thread.id(),
            high_thread.id(),
            same_a_thread.id(),
            same_b_thread.id(),
        ]
        .iter()
        .all(|thread_id| {
            first
                .storage()
                .inbox_pending(thread_id)
                .expect("pending")
                .len()
                == 1
                && first
                    .storage()
                    .get_thread(thread_id)
                    .expect("thread")
                    .is_some()
        })
    });
    drop(first);

    let driver = QueueDriver::new();
    for _ in 0..4 {
        driver.push_text("recovered reply");
    }
    let (clock, _now2) = ManualClock::new(1_700_000_020_000);
    let config = KernelConfig::new(
        Storage::open(&path).expect("storage2"),
        driver.clone(),
        Arc::new(clock),
        Box::new(DeterministicIdGenerator::new(1_700_000_020_000)),
    )
    .with_scheduler_config(SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    })
    .with_timer_mode(TimerMode::Manual);
    let kernel = new_test_kernel(config);
    let report = kernel.recover_startup(10).expect("recover");
    assert_eq!(report.runnable_thread_ids.len(), 4);
    wait_until(
        Duration::from_secs(3),
        "all recovered turns complete",
        || {
            [
                low_thread.id(),
                high_thread.id(),
                same_a_thread.id(),
                same_b_thread.id(),
            ]
            .iter()
            .all(|thread_id| {
                kernel
                    .storage()
                    .checkpoints(thread_id)
                    .expect("checkpoints")
                    .len()
                    == 1
            })
        },
    );
    let requests = driver.requests();
    assert_eq!(requests.len(), 4);
    let order: Vec<String> = requests
        .iter()
        .map(|request| {
            request
                .messages()
                .iter()
                .filter_map(|message| {
                    message
                        .content()
                        .iter()
                        .find_map(ContentBlock::text_content)
                        .map(str::to_owned)
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect();
    assert_eq!(
        order,
        vec![
            "high".to_owned(),
            "same-early".to_owned(),
            "same-late".to_owned(),
            "low".to_owned()
        ]
    );
}

#[test]
fn m2_startup_recovery_resumes_continuation_after_tool_checkpoint() {
    // INV-PERSIST-1/3/4, INV-TOOL-1: a top-level responded tool phase whose
    // final tool result checkpointed is resumed as a continuation after restart.
    let db = TempDb::new("continuation-recovery");
    let path = db.path();
    let (seed, _now) = make_kernel(Storage::open(&path).expect("storage"), QueueDriver::new());
    let bot = seed.create_bot(Some("assistant".to_owned())).expect("bot");
    let thread = seed
        .create_thread(bot.id(), Some("main".to_owned()))
        .expect("thread");
    drop(seed);

    let ts = Timestamp::from_unix_millis(1_700_000_030_000);
    let mut ids = DeterministicIdGenerator::new(1_700_000_030_100);
    let trigger = ids.next_message_id();
    let reply = ids.next_message_id();
    let turn = ids.next_turn_id();
    let call = ids.next_tool_call_id();
    let result_message_id = ids.next_message_id();
    {
        let storage = Storage::open(&path).expect("storage");
        seed_checkpointed_continuation(
            &storage,
            &thread,
            &trigger,
            &reply,
            &turn,
            &call,
            &result_message_id,
            ts,
        );
    }

    let driver = QueueDriver::new();
    driver.push_text("continued after crash");
    let (clock, _now2) = ManualClock::new(1_700_000_030_500);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage2"),
            driver.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_030_500)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = kernel.recover_startup(10).expect("recover");
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].thread_id, *thread.id());
    assert_eq!(report.resumed[0].trigger_message_id, trigger);
    wait_until(Duration::from_secs(3), "continuation reply", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("continued after crash"))
            })
    });
    let requests = driver.requests();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].messages().iter().any(|message| {
        matches!(
            message.source(),
            MessageSource::Tool { name } if name == "fake_echo"
        ) && message.content().iter().any(|block| {
            matches!(
                block,
                ContentBlock::ToolResult { content, is_error: false, .. } if content == "hi"
            )
        })
    }));
    assert!(requests[0].messages().iter().any(|message| {
        message.content().iter().any(|block| {
            block
                .text_content()
                .is_some_and(|text| text.contains("The server restarted"))
        })
    }));
    wait_until(
        Duration::from_secs(3),
        "continuation recovery persisted",
        || {
            let events = kernel.read_events(&EventQuery::default()).expect("events");
            events
                .iter()
                .filter(|event| event.kind == EventKind::TurnResumed)
                .count()
                == 1
                && events
                    .iter()
                    .filter(|event| event.kind == EventKind::ModelRequested)
                    .count()
                    == 2
        },
    );
    let events = kernel.read_events(&EventQuery::default()).expect("events");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::TurnResumed)
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::ModelRequested)
            .count(),
        2
    );
}

#[test]
fn m2_background_start_fault_keeps_job_and_reports_tool_failure() {
    // INV-PERSIST-1, INV-TOOL-1: storage failure during async best-effort
    // persistence never fails or rolls back Thread tool/Job work.
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "echo hi", "background": true}),
    )]);
    driver.push_text("continued after storage fault");
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    kernel.storage().inject_fault("append_domain_batch");
    let sent = send_text(&kernel, thread.id(), "go", true);
    assert!(!sent.id().as_str().is_empty());
    wait_until(
        Duration::from_secs(3),
        "continued after storage fault",
        || {
            kernel
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|message| {
                    message
                        .content()
                        .iter()
                        .any(|block| block.text_content() == Some("continued after storage fault"))
                })
        },
    );
    wait_until(Duration::from_secs(3), "storage fault consumed", || {
        !kernel.storage().fault_pending("append_domain_batch")
    });
    let calls = kernel
        .thread_handle(thread.id())
        .expect("thread")
        .tool_calls()
        .expect("calls");
    let shell_call = calls
        .iter()
        .find(|call| call.tool_name == "fake_shell")
        .expect("shell call");
    assert_eq!(shell_call.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        shell_call.result.as_ref().expect("result")["status"],
        json!("running")
    );
}

#[test]
fn m2_subagent_start_failure_cleans_created_child_and_completes_parent_tool() {
    // INV-PERSIST-1, INV-TOOL-1: storage fault during best-effort persistence
    // does not abort subagent creation or parent tool completion.
    let driver = FnDriver::new(move |request, _token| {
        let last = request.messages().last();
        let last_tool = last.and_then(|message| match message.source() {
            MessageSource::Tool { name } => Some(name.clone()),
            _ => None,
        });
        let last_text = last
            .map(|message| {
                message
                    .content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .collect::<String>()
            })
            .unwrap_or_default();
        if last_tool.as_deref() == Some("fake_subagent") {
            return text_events("parent continued after subagent");
        }
        if last_text.contains("go") {
            return tool_events(vec![(
                "fake_subagent",
                json!({"description": "d", "prompt": "child", "background": false}),
            )]);
        }
        if last_text.contains("child") {
            return text_events("child done");
        }
        text_events("unused")
    });
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, parent) = setup_thread(&kernel);
    kernel.storage().inject_fault("append_domain_batch");
    send_text(&kernel, parent.id(), "go", true);
    wait_until(Duration::from_secs(3), "parent continued", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("parent continued after subagent"))
            })
    });
    wait_until(Duration::from_secs(3), "storage fault consumed", || {
        !kernel.storage().fault_pending("append_domain_batch")
    });
    let calls = kernel
        .thread_handle(parent.id())
        .expect("thread")
        .tool_calls()
        .expect("calls");
    let sub_call = calls
        .iter()
        .find(|call| call.tool_name == "fake_subagent")
        .expect("subagent call");
    assert_eq!(sub_call.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        sub_call.result.as_ref().expect("result")["output"],
        json!("child done")
    );
    let child_id = ThreadId::parse(
        sub_call.result.as_ref().expect("result")["thread_id"]
            .as_str()
            .expect("child thread id"),
    )
    .expect("valid child id");
    let child = kernel
        .get_thread(&child_id)
        .expect("child")
        .expect("exists");
    assert_eq!(child.parent_thread_id(), Some(parent.id()));
}

#[test]
fn m2_subagent_prompt_enqueue_failure_completes_job_and_cleans_child() {
    // INV-PERSIST-1, INV-TOOL-1: best-effort storage failure during background
    // subagent startup never aborts prompt enqueue or synthetic notification.
    let driver = FnDriver::new(move |request, _token| {
        let last = request.messages().last();
        let last_tool = last.and_then(|message| match message.source() {
            MessageSource::Tool { name } => Some(name.clone()),
            _ => None,
        });
        let last_text = last
            .map(|message| {
                message
                    .content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .collect::<String>()
            })
            .unwrap_or_default();
        if last_tool.as_deref() == Some("fake_subagent") {
            return text_events("parent idle");
        }
        if last_text.contains("<subagent") {
            return text_events("parent notified");
        }
        if last_text.contains("go") {
            return tool_events(vec![(
                "fake_subagent",
                json!({"description": "d", "prompt": "child bg", "background": true}),
            )]);
        }
        if last_text.contains("child bg") {
            return text_events("child done");
        }
        text_events("unused")
    });
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, parent) = setup_thread(&kernel);
    kernel.storage().inject_fault("append_domain_batch");
    send_text(&kernel, parent.id(), "go", true);
    wait_until(Duration::from_secs(3), "parent notified", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("parent notified"))
            })
    });
    wait_until(Duration::from_secs(3), "storage fault consumed", || {
        !kernel.storage().fault_pending("append_domain_batch")
    });
    let calls = kernel
        .thread_handle(parent.id())
        .expect("thread")
        .tool_calls()
        .expect("calls");
    let sub_call = calls
        .iter()
        .find(|call| call.tool_name == "fake_subagent")
        .expect("subagent call");
    assert_eq!(sub_call.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        sub_call.result.as_ref().expect("result")["status"],
        json!("running")
    );
}

#[test]
fn m2_child_only_interrupt_converges_parent_foreground_subagent_job() {
    // INV-SCHED-4, INV-PERSIST-1/2/4, INV-TOOL-1: interrupting only the child
    // closes the parent-owned foreground Job/origin tool atomically and
    // reconciling events resumes the parent continuation.
    let driver = FnDriver::new(move |request, _token| {
        let last = request.messages().last();
        let last_tool = last.and_then(|message| match message.source() {
            MessageSource::Tool { name } => Some(name.clone()),
            _ => None,
        });
        let last_text = last
            .map(|message| {
                message
                    .content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .collect::<String>()
            })
            .unwrap_or_default();
        if last_tool.as_deref() == Some("fake_subagent") {
            return text_events("parent recovered after child interrupt");
        }
        if last_text.contains("start parent") {
            return tool_events(vec![(
                "fake_subagent",
                json!({"description": "d", "prompt": "child work", "background": false}),
            )]);
        }
        if last_text.contains("child work") {
            return tool_events(vec![("fake_gate", json!({"gate_id": "child-gate"}))]);
        }
        text_events("unused")
    });
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, parent) = setup_thread(&kernel);
    send_text(&kernel, parent.id(), "start parent", true);
    wait_until(Duration::from_secs(3), "parent subagent started", || {
        let calls = kernel
            .storage()
            .tool_calls_for_thread(parent.id())
            .expect("calls");
        let Some(call) = calls.iter().find(|call| call.tool_name == "fake_subagent") else {
            return false;
        };
        kernel
            .storage()
            .get_background_job(&call.call_id)
            .expect("job")
            .is_some()
    });
    let sub_call = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .find(|call| call.tool_name == "fake_subagent")
        .expect("subagent call");
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    let child_id = job.child_thread_id.expect("child id");
    wait_until(Duration::from_secs(3), "parent waits child", || {
        kernel
            .scheduler_thread_snapshot(parent.id())
            .expect("snapshot")
            .is_some_and(|snapshot| {
                snapshot.phase == Some(agos_kernel::ThreadPhase::WaitingChild)
                    && snapshot.waiting_on == vec![child_id.clone()]
            })
    });
    wait_until(Duration::from_secs(3), "child gate started", || {
        kernel
            .storage()
            .tool_calls_for_thread(&child_id)
            .expect("calls")
            .iter()
            .any(|call| {
                call.tool_name == "fake_gate" && call.status == agos_domain::ToolCallStatus::Started
            })
    });
    assert!(
        kernel
            .interrupt_thread(&child_id, false)
            .expect("interrupt")
    );
    wait_until(Duration::from_secs(3), "parent continuation", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message.content().iter().any(|block| {
                    block.text_content() == Some("parent recovered after child interrupt")
                })
            })
            && kernel
                .storage()
                .get_tool_call(&sub_call.call_id)
                .ok()
                .flatten()
                .is_some_and(|call| call.status == agos_domain::ToolCallStatus::Failed)
            && kernel
                .storage()
                .get_background_job(&sub_call.call_id)
                .ok()
                .flatten()
                .is_some_and(|job| job.status == agos_domain::JobStatus::Cancelled)
            && kernel
                .read_events(&EventQuery {
                    thread_id: Some(child_id.clone()),
                    ..EventQuery::default()
                })
                .expect("events")
                .iter()
                .any(|event| event.kind == EventKind::ExecutionInterrupted)
    });
    let parent_call = kernel
        .storage()
        .get_tool_call(&sub_call.call_id)
        .expect("call")
        .expect("exists");
    assert_eq!(parent_call.status, agos_domain::ToolCallStatus::Failed);
    assert_eq!(
        parent_call.error().expect("error").expect("some").agos_code,
        "cancelled"
    );
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Cancelled);
    assert!(
        kernel
            .scheduler_wait_call_ids(parent.id(), &child_id)
            .expect("edge")
            .is_none()
    );
    let child_events = kernel
        .read_events(&EventQuery {
            thread_id: Some(child_id.clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert!(
        child_events
            .iter()
            .any(|event| event.kind == EventKind::ExecutionInterrupted)
    );
    assert_eq!(
        kernel
            .get_thread(&child_id)
            .expect("child")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Active
    );
}

#[test]
fn m2_child_only_terminate_converges_parent_background_job_wait_and_notification() {
    // INV-SCHED-4, INV-PERSIST-1/2/4, INV-TOOL-1: terminating only the child
    // converges a parent background subagent Job. Without an active wait the
    // parent receives a synthetic cancellation notification; with an active
    // wait the wait tool completes with a cancelled error result and the
    // notification is suppressed.
    let job_holder = Arc::new(Mutex::new(None::<ToolCallId>));
    let driver = {
        let job_holder = Arc::clone(&job_holder);
        FnDriver::new(move |request, _token| {
            let last = request.messages().last();
            let last_tool = last.and_then(|message| match message.source() {
                MessageSource::Tool { name } => Some(name.clone()),
                _ => None,
            });
            let last_text = last
                .map(|message| {
                    message
                        .content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            if last_tool.as_deref() == Some("wait") {
                return text_events("wait converged");
            }
            if last_tool.as_deref() == Some("fake_subagent") {
                return text_events("parent idle");
            }
            if last_text.contains("start bg wait") {
                return tool_events(vec![(
                    "fake_subagent",
                    json!({"description": "bg", "prompt": "child wait work", "background": true}),
                )]);
            }
            if last_text.contains("wait now") {
                let job_id = lock(&job_holder).clone().expect("job id");
                return tool_events(vec![("wait", json!({"job_id": job_id.to_string()}))]);
            }
            if last_text.contains("child wait work") {
                return tool_events(vec![("fake_gate", json!({"gate_id": "child-wait-gate"}))]);
            }
            if last_text.contains("<subagent") {
                return text_events("saw subagent cancel notice");
            }
            text_events("unused")
        })
    };
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, parent) = setup_thread(&kernel);
    send_text(&kernel, parent.id(), "start bg wait", true);
    wait_until(Duration::from_secs(3), "parent idle after bg start", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("parent idle"))
            })
    });
    wait_until(
        Duration::from_secs(3),
        "background subagent persisted",
        || {
            kernel
                .storage()
                .background_jobs(&agos_storage::BackgroundJobQuery {
                    thread_id: Some(parent.id().clone()),
                    ..Default::default()
                })
                .expect("jobs")
                .len()
                == 1
        },
    );
    let sub_call = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .find(|call| call.tool_name == "fake_subagent")
        .expect("subagent call");
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    let child_id = job.child_thread_id.expect("child id");
    *lock(&job_holder) = Some(sub_call.call_id.clone());
    wait_until(Duration::from_secs(3), "child wait gate started", || {
        kernel
            .storage()
            .tool_calls_for_thread(&child_id)
            .expect("calls")
            .iter()
            .any(|call| call.tool_name == "fake_gate")
    });
    send_text(&kernel, parent.id(), "wait now", true);
    wait_until(Duration::from_secs(3), "wait edge registered", || {
        kernel
            .scheduler_wait_call_ids(parent.id(), &child_id)
            .expect("edge")
            .is_some_and(|ids| ids.len() == 1)
    });
    let wait_call = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .find(|call| call.tool_name == "wait")
        .expect("wait call");
    kernel.terminate_thread(&child_id).expect("terminate child");
    wait_until(Duration::from_secs(3), "wait converged", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("wait converged"))
            })
            && kernel
                .storage()
                .get_tool_call(&wait_call.call_id)
                .ok()
                .flatten()
                .is_some_and(|call| call.status == agos_domain::ToolCallStatus::Completed)
            && kernel
                .storage()
                .get_background_job(&sub_call.call_id)
                .ok()
                .flatten()
                .is_some_and(|job| {
                    job.status == agos_domain::JobStatus::Cancelled
                        && job.notification_state == agos_domain::NotificationState::ConsumedByWait
                })
    });
    let wait_record = kernel
        .storage()
        .get_tool_call(&wait_call.call_id)
        .expect("call")
        .expect("exists");
    assert_eq!(wait_record.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        wait_record.error().expect("error").expect("some").agos_code,
        "cancelled"
    );
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Cancelled);
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::ConsumedByWait
    );
    assert!(
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .all(|message| message.item_type() != Some(agos_domain::MessageItemType::Synthetic))
    );
    assert_eq!(
        kernel
            .get_thread(&child_id)
            .expect("child")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Terminated
    );
    assert!(
        kernel
            .scheduler_wait_call_ids(parent.id(), &child_id)
            .expect("edge")
            .is_none()
    );
}

#[test]
fn m2_child_only_terminate_notifies_parent_background_subagent_job() {
    // INV-PERSIST-1/2/4, INV-SCHED-4, INV-TOOL-1: terminating only a child
    // cancels the parent's un-waited background subagent Job and delivers one
    // synthetic notification to the active parent.
    let driver = FnDriver::new(move |request, _token| {
        let last = request.messages().last();
        let last_tool = last.and_then(|message| match message.source() {
            MessageSource::Tool { name } => Some(name.clone()),
            _ => None,
        });
        let last_text = last
            .map(|message| {
                message
                    .content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .collect::<String>()
            })
            .unwrap_or_default();
        if last_tool.as_deref() == Some("fake_subagent") {
            return text_events("parent idle");
        }
        if last_text.contains("start bg notify") {
            return tool_events(vec![(
                "fake_subagent",
                json!({"description": "bg", "prompt": "child notify work", "background": true}),
            )]);
        }
        if last_text.contains("child notify work") {
            return tool_events(vec![("fake_gate", json!({"gate_id": "child-notify-gate"}))]);
        }
        if last_text.contains("<subagent") {
            return text_events("saw subagent cancel notice");
        }
        text_events("unused")
    });
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, parent) = setup_thread(&kernel);
    send_text(&kernel, parent.id(), "start bg notify", true);
    wait_until(Duration::from_secs(3), "parent idle after bg start", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("parent idle"))
            })
    });
    wait_until(
        Duration::from_secs(3),
        "background subagent persisted",
        || {
            kernel
                .storage()
                .background_jobs(&agos_storage::BackgroundJobQuery {
                    thread_id: Some(parent.id().clone()),
                    ..Default::default()
                })
                .expect("jobs")
                .len()
                == 1
        },
    );
    let sub_call = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .find(|call| call.tool_name == "fake_subagent")
        .expect("subagent call");
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    let child_id = job.child_thread_id.clone().expect("child id");
    wait_until(Duration::from_secs(3), "child notify gate started", || {
        kernel
            .storage()
            .tool_calls_for_thread(&child_id)
            .expect("calls")
            .iter()
            .any(|call| call.tool_name == "fake_gate")
    });
    kernel.terminate_thread(&child_id).expect("terminate child");
    wait_until(Duration::from_secs(3), "parent sees cancel notice", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("saw subagent cancel notice"))
            })
            && kernel
                .storage()
                .get_background_job(&sub_call.call_id)
                .ok()
                .flatten()
                .is_some_and(|job| {
                    job.status == agos_domain::JobStatus::Cancelled
                        && job.notification_state == agos_domain::NotificationState::Delivered
                })
    });
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Cancelled);
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::Delivered
    );
    assert!(
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message.item_type() == Some(agos_domain::MessageItemType::Synthetic)
                    && message.content().iter().any(|block| {
                        block.text_content().is_some_and(|text| {
                            text.contains("<subagent") && text.contains("state=\"cancelled\"")
                        })
                    })
            })
    );
    assert_eq!(
        kernel
            .get_thread(&child_id)
            .expect("child")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Terminated
    );
}

#[test]
fn m2_real_timer_mode_ignores_manual_advance() {
    // INV-SCHED-1/4: manual time advancement is a no-op under the real timer
    // mode and must not leave a permanent manual clock that fires deadlines
    // early.
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "background": true, "timeout": 10_000}),
    )]);
    driver.push_text("bg");
    let (clock, now) = ManualClock::new(1_700_000_040_000);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open_in_memory().expect("storage"),
            driver,
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_040_000)),
        )
        .with_timer_mode(TimerMode::Real),
    );
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "start", true);
    wait_until(Duration::from_secs(3), "real timer job running", || {
        kernel
            .storage()
            .running_jobs(thread.id())
            .expect("jobs")
            .len()
            == 1
            && kernel
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|message| {
                    message
                        .content()
                        .iter()
                        .any(|block| block.text_content() == Some("bg"))
                })
    });
    let job_id = kernel.storage().running_jobs(thread.id()).expect("jobs")[0]
        .job_id
        .clone();
    let base = now.load(Ordering::SeqCst);
    kernel
        .advance_time_to(base + 20_000)
        .expect("advance no-op");
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Running);
    assert!(job.timeout.is_none());
}

#[test]
fn m2_background_thread_storage_failure_is_best_effort_for_conversion() {
    // INV-PERSIST-1, INV-TOOL-1: thread.background returns after lane state
    // update/publish; a storage subscriber failure never fails or rolls back
    // background conversion.
    let driver = QueueDriver::new();
    driver.push_tools(vec![("fake_shell", json!({"command": "block"}))]);
    driver.push_text("moved to background");
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "go", true);
    wait_until(Duration::from_secs(3), "foreground job running", || {
        kernel
            .storage()
            .running_jobs(thread.id())
            .expect("jobs")
            .iter()
            .any(|job| job.status == agos_domain::JobStatus::Running && !job.background)
    });
    let shell_call = kernel
        .thread_handle(thread.id())
        .expect("thread")
        .tool_calls()
        .expect("calls")
        .into_iter()
        .find(|call| call.tool_name == "fake_shell")
        .expect("shell call");
    kernel.storage().inject_fault("append_domain_batch");
    let converted = kernel
        .background_thread(thread.id())
        .expect("background conversion is best effort");
    assert_eq!(converted, vec![shell_call.call_id.clone()]);
    wait_until(Duration::from_secs(3), "conversion continuation", || {
        kernel
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("moved to background"))
            })
    });
    wait_until(Duration::from_secs(3), "storage fault consumed", || {
        !kernel.storage().fault_pending("append_domain_batch")
    });
    assert!(
        kernel
            .thread_handle(thread.id())
            .expect("thread")
            .tool_calls()
            .expect("calls")
            .iter()
            .any(|call| call.call_id == shell_call.call_id
                && call.status == agos_domain::ToolCallStatus::Completed)
    );
}

#[test]
fn m2_async_activation_failures_do_not_fail_in_memory_operations() {
    // INV-PERSIST-1, INV-THREAD-1: published in-memory operations and their
    // activation never fail because the asynchronous storage subscriber fails.
    let driver = QueueDriver::new();
    for _ in 0..4 {
        driver.push_text("activated reply");
    }
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let request = |thread_id: &ThreadId, text: &str| {
        SendMessageRequest::new(
            thread_id.clone(),
            MessageSource::Client {
                client_id: "cli".to_owned(),
            },
            vec![ContentBlock::text(
                text,
                Provenance::Client {
                    client_id: "cli".to_owned(),
                },
            )],
        )
    };
    let wait_reply = |thread_id: &ThreadId| {
        wait_until(Duration::from_secs(3), "activated reply", || {
            kernel
                .thread_history(thread_id)
                .expect("history")
                .iter()
                .any(|message| {
                    message
                        .content()
                        .iter()
                        .any(|block| block.text_content() == Some("activated reply"))
                })
        });
    };
    let send_thread = kernel
        .create_thread(bot.id(), Some("send".to_owned()))
        .expect("thread");
    kernel.storage().inject_fault("append_domain_batch");
    kernel
        .send_message(request(send_thread.id(), "send committed"))
        .expect("send must succeed despite storage fault");
    wait_reply(send_thread.id());

    let deferred_thread = kernel
        .create_thread(bot.id(), Some("deferred".to_owned()))
        .expect("thread");
    kernel.storage().inject_fault("append_domain_batch");
    let deferred = kernel
        .send_message_deferred(request(deferred_thread.id(), "deferred committed"))
        .expect("deferred send");
    assert!(deferred.should_schedule);
    kernel
        .schedule_pending_after_send(deferred_thread.id())
        .expect("schedule");
    wait_reply(deferred_thread.id());

    let synthetic_thread = kernel
        .create_thread(bot.id(), Some("synthetic".to_owned()))
        .expect("thread");
    kernel.storage().inject_fault("append_domain_batch");
    kernel
        .enqueue_synthetic(
            synthetic_thread.id(),
            MessageSource::System,
            vec![ContentBlock::text(
                "synthetic committed",
                Provenance::System,
            )],
            DeliveryMode::Steer,
            true,
            None,
            None,
        )
        .expect("synthetic enqueue");
    wait_reply(synthetic_thread.id());

    let steer_thread = kernel
        .create_thread(bot.id(), Some("steer".to_owned()))
        .expect("thread");
    let pending = send_text_with(
        &kernel,
        steer_thread.id(),
        "queued committed",
        DeliveryMode::Queue,
        false,
    );
    kernel.storage().inject_fault("append_domain_batch");
    kernel
        .steer_inbox(steer_thread.id(), pending.id())
        .expect("steer");
    wait_reply(steer_thread.id());
    wait_until(Duration::from_secs(3), "storage faults consumed", || {
        !kernel.storage().fault_pending("append_domain_batch")
    });
}

#[test]
fn m2_foreground_origin_completion_fault_keeps_completion_and_recovers() {
    // INV-PERSIST-1, INV-TOOL-1: foreground Job+origin completion is published
    // in memory before async persistence; a storage fault never rolls it back.
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "gate_id": "fg-rollback"}),
    )]);
    driver.push_text("continued after completion persistence fault");
    let (kernel, _now, fake_tools) =
        make_kernel_with_fake(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "run", true);
    wait_until(
        Duration::from_secs(3),
        "foreground shell job running",
        || {
            kernel
                .thread_handle(thread.id())
                .expect("thread")
                .tool_calls()
                .expect("calls")
                .iter()
                .any(|call| {
                    call.tool_name == "fake_shell"
                        && call.status == agos_domain::ToolCallStatus::Started
                })
        },
    );
    let call_id = kernel
        .thread_handle(thread.id())
        .expect("thread")
        .tool_calls()
        .expect("calls")
        .into_iter()
        .find(|call| call.tool_name == "fake_shell")
        .expect("shell call")
        .call_id;
    kernel.storage().inject_fault("append_domain_batch");
    assert!(fake_tools.release_gate("fg-rollback"));
    wait_until(
        Duration::from_secs(3),
        "continuation after completion fault",
        || {
            kernel
                .thread_history(thread.id())
                .expect("history")
                .iter()
                .any(|message| {
                    message.content().iter().any(|block| {
                        block.text_content() == Some("continued after completion persistence fault")
                    })
                })
        },
    );
    wait_until(Duration::from_secs(3), "storage fault consumed", || {
        !kernel.storage().fault_pending("append_domain_batch")
    });
    let call = kernel
        .thread_handle(thread.id())
        .expect("thread")
        .tool_calls()
        .expect("calls")
        .into_iter()
        .find(|call| call.call_id == call_id)
        .expect("call");
    assert_eq!(call.status, agos_domain::ToolCallStatus::Completed);
}

#[test]
fn m2_child_only_delete_converges_parent_foreground_subagent_job() {
    // INV-PERSIST-1/2/4/5, INV-SCHED-4, INV-TOOL-1: deleting only the child
    // through the kernel converges the parent-owned foreground Job/tool and
    // resumes the parent continuation.
    let driver = FnDriver::new(move |request, _token| {
        let last = request.messages().last();
        let last_tool = last.and_then(|message| match message.source() {
            MessageSource::Tool { name } => Some(name.clone()),
            _ => None,
        });
        let last_text = last
            .map(|message| {
                message
                    .content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .collect::<String>()
            })
            .unwrap_or_default();
        if last_tool.as_deref() == Some("fake_subagent") {
            return text_events("parent recovered after child delete");
        }
        if last_text.contains("start parent") {
            return tool_events(vec![(
                "fake_subagent",
                json!({"description": "d", "prompt": "child work", "background": false}),
            )]);
        }
        if last_text.contains("child work") {
            return tool_events(vec![("fake_gate", json!({"gate_id": "child-delete-gate"}))]);
        }
        text_events("unused")
    });
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, parent) = setup_thread(&kernel);
    send_text(&kernel, parent.id(), "start parent", true);
    wait_until(Duration::from_secs(3), "parent subagent started", || {
        let calls = kernel
            .storage()
            .tool_calls_for_thread(parent.id())
            .expect("calls");
        let Some(call) = calls.iter().find(|call| call.tool_name == "fake_subagent") else {
            return false;
        };
        kernel
            .storage()
            .get_background_job(&call.call_id)
            .expect("job")
            .is_some()
    });
    let sub_call = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .find(|call| call.tool_name == "fake_subagent")
        .expect("subagent call");
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    let child_id = job.child_thread_id.expect("child id");
    wait_until(Duration::from_secs(3), "parent waits child", || {
        kernel
            .scheduler_thread_snapshot(parent.id())
            .expect("snapshot")
            .is_some_and(|snapshot| {
                snapshot.phase == Some(agos_kernel::ThreadPhase::WaitingChild)
                    && snapshot.waiting_on == vec![child_id.clone()]
            })
    });
    wait_until(Duration::from_secs(3), "child gate started", || {
        kernel
            .storage()
            .tool_calls_for_thread(&child_id)
            .expect("calls")
            .iter()
            .any(|call| {
                call.tool_name == "fake_gate" && call.status == agos_domain::ToolCallStatus::Started
            })
    });
    let deleted = kernel.delete_thread(&child_id).expect("delete child");
    assert_eq!(deleted.affected_thread_ids, vec![child_id.clone()]);
    wait_until(Duration::from_secs(3), "parent continuation", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message.content().iter().any(|block| {
                    block.text_content() == Some("parent recovered after child delete")
                })
            })
            && kernel
                .storage()
                .get_tool_call(&sub_call.call_id)
                .ok()
                .flatten()
                .is_some_and(|call| call.status == agos_domain::ToolCallStatus::Failed)
            && kernel
                .storage()
                .get_background_job(&sub_call.call_id)
                .ok()
                .flatten()
                .is_some_and(|job| job.status == agos_domain::JobStatus::Cancelled)
            && kernel
                .read_events(&EventQuery {
                    thread_id: Some(child_id.clone()),
                    ..EventQuery::default()
                })
                .expect("events")
                .iter()
                .any(|event| event.kind == EventKind::ThreadDeleted)
    });
    let parent_call = kernel
        .storage()
        .get_tool_call(&sub_call.call_id)
        .expect("call")
        .expect("exists");
    assert_eq!(parent_call.status, agos_domain::ToolCallStatus::Failed);
    assert_eq!(
        parent_call.error().expect("error").expect("some").agos_code,
        "cancelled"
    );
    let job = kernel
        .storage()
        .get_background_job(&sub_call.call_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Cancelled);
    assert_eq!(
        kernel
            .get_thread(&child_id)
            .expect("child")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Deleted
    );
    assert!(
        kernel
            .scheduler_wait_call_ids(parent.id(), &child_id)
            .expect("edge")
            .is_none()
    );
    let child_events = kernel
        .read_events(&EventQuery {
            thread_id: Some(child_id.clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert!(
        child_events
            .iter()
            .any(|event| event.kind == EventKind::ThreadDeleted)
    );
    assert!(
        child_events
            .iter()
            .all(|event| event.kind != EventKind::ExecutionInterrupted)
    );
}

#[test]
fn m2_background_conversion_crash_then_continuation_recovery() {
    // INV-PERSIST-1/2/4, INV-TOOL-1: after thread.background commits its
    // conversion checkpoint, a crash before the continuation model request
    // recovers as a continuation while the converted Job is cancelled with one
    // restart notification and no duplicate conversion events.
    let db = TempDb::new("background-conversion-crash");
    let path = db.path();
    let child_entered = Arc::new(Mutex::new(false));
    let driver = {
        let child_entered = Arc::clone(&child_entered);
        FnDriver::new(move |request, token| {
            let last = request.messages().last();
            let last_tool = last.and_then(|message| match message.source() {
                MessageSource::Tool { name } => Some(name.clone()),
                _ => None,
            });
            let last_text = last
                .map(|message| {
                    message
                        .content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            if last_text.contains("child blocker") {
                *lock(&child_entered) = true;
                while !token.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(2));
                }
                return error_event("cancelled", "cancelled", false);
            }
            if last_tool.as_deref() == Some("fake_shell") {
                return text_events("continued after conversion");
            }
            if last_text.contains("start shell") {
                return tool_events(vec![(
                    "fake_shell",
                    json!({"command": "block", "gate_id": "fg-convert"}),
                )]);
            }
            text_events("unused")
        })
    };
    let (clock, _now) = ManualClock::new(1_700_000_070_000);
    let config = KernelConfig::new(
        Storage::open(&path).expect("storage"),
        driver,
        Arc::new(clock),
        Box::new(DeterministicIdGenerator::new(1_700_000_070_000)),
    )
    .with_scheduler_config(SchedulerConfig {
        max_concurrent_requests: 1,
        ..SchedulerConfig::default()
    })
    .with_timer_mode(TimerMode::Manual);
    let kernel = new_test_kernel(config);
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("bot");
    let parent = kernel
        .create_thread(bot.id(), Some("parent".to_owned()))
        .expect("parent");
    let child = kernel
        .create_subthread(parent.id(), Some("child".to_owned()), None)
        .expect("child");
    send_text(&kernel, parent.id(), "start shell", true);
    wait_until(
        Duration::from_secs(3),
        "foreground shell job running",
        || {
            kernel
                .storage()
                .running_jobs(parent.id())
                .expect("jobs")
                .iter()
                .any(|job| !job.background)
        },
    );
    let shell_call = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .find(|call| call.tool_name == "fake_shell")
        .expect("shell call");
    send_text(&kernel, child.id(), "child blocker", true);
    wait_until(Duration::from_secs(3), "child holds model slot", || {
        *lock(&child_entered)
            && kernel
                .scheduler_thread_snapshot(child.id())
                .expect("snapshot")
                .is_some_and(|snapshot| {
                    snapshot.phase == Some(agos_kernel::ThreadPhase::RunningModel)
                })
            && kernel
                .scheduler_metrics()
                .expect("metrics")
                .slots
                .global
                .used
                == 1
    });
    let converted = kernel
        .background_thread(parent.id())
        .expect("background conversion");
    assert_eq!(converted, vec![shell_call.call_id.clone()]);
    wait_until(Duration::from_secs(3), "parent continuation queued", || {
        kernel
            .scheduler_thread_snapshot(parent.id())
            .expect("snapshot")
            .is_some_and(|snapshot| snapshot.phase == Some(agos_kernel::ThreadPhase::QueuedForSlot))
    });
    let parent_requests = kernel
        .read_events(&EventQuery {
            thread_id: Some(parent.id().clone()),
            ..EventQuery::default()
        })
        .expect("events")
        .iter()
        .filter(|event| event.kind == EventKind::ModelRequested)
        .count();
    assert_eq!(parent_requests, 1);
    drop(kernel);

    let recovery_driver = QueueDriver::new();
    recovery_driver.push_text("continued after conversion");
    let (clock2, _now2) = ManualClock::new(1_700_000_070_500);
    let recovered = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage2"),
            recovery_driver.clone(),
            Arc::new(clock2),
            Box::new(DeterministicIdGenerator::new(1_700_000_070_500)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = recovered.recover_startup(10).expect("recover");
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].thread_id, *parent.id());
    wait_until(
        Duration::from_secs(3),
        "conversion continuation reply",
        || {
            recovered
                .thread_history(parent.id())
                .expect("history")
                .iter()
                .any(|message| {
                    message
                        .content()
                        .iter()
                        .any(|block| block.text_content() == Some("continued after conversion"))
                })
        },
    );
    let requests = recovery_driver.requests();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].messages().iter().any(|message| {
        matches!(
            message.source(),
            MessageSource::Tool { name } if name == "fake_shell"
        ) && message.content().iter().any(|block| {
            matches!(
                block,
                ContentBlock::ToolResult { content, is_error: false, .. }
                    if content.contains("Command moved to the background")
            )
        })
    }));
    let job = recovered
        .storage()
        .get_background_job(&shell_call.call_id)
        .expect("job")
        .expect("exists");
    assert!(job.background);
    assert_eq!(job.status, agos_domain::JobStatus::Cancelled);
    assert!(matches!(
        job.notification_state,
        agos_domain::NotificationState::Admitted | agos_domain::NotificationState::Delivered
    ));
    let history = recovered.thread_history(parent.id()).expect("history");
    assert!(history.iter().any(|message| {
        message.item_type() == Some(agos_domain::MessageItemType::Synthetic)
            && message.content().iter().any(|block| {
                block.text_content().is_some_and(|text| {
                    text.contains("Command cancelled because the server restarted")
                })
            })
    }));
    let events = recovered
        .read_events(&EventQuery {
            thread_id: Some(parent.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::JobBackgrounded)
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ToolCallCompleted
                    && event.payload["call_id"] == json!(shell_call.call_id.to_string())
            })
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::JobCompleted)
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::TurnResumed)
            .count(),
        1
    );
    assert_eq!(
        recovered
            .get_thread(child.id())
            .expect("child")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Active
    );
}

struct BlockingDriver {
    requests: Mutex<usize>,
}

impl Default for BlockingDriver {
    fn default() -> Self {
        Self {
            requests: Mutex::new(0),
        }
    }
}

struct BlockingStream {
    token: agos_model::CancellationToken,
}

impl ModelStream for BlockingStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        while !self.token.is_cancelled() {
            std::thread::sleep(Duration::from_millis(2));
        }
        None
    }
}

impl ModelDriver for BlockingDriver {
    fn driver_name(&self) -> &str {
        "blocking"
    }
    fn model_name(&self) -> &str {
        "blocking-model"
    }
    fn stream(&self, request: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        *lock(&self.requests) += 1;
        Ok(Box::new(BlockingStream {
            token: request.cancellation().clone(),
        }))
    }
}

fn write_continuation_fixture(path: &std::path::Path, seed: u64) -> (ThreadId, MessageId) {
    let (clock, _now) = ManualClock::new(seed);
    let seed_kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(path).expect("storage"),
            QueueDriver::new(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(seed)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let bot = seed_kernel
        .create_bot(Some("continuation".to_owned()))
        .expect("bot");
    let thread = seed_kernel
        .create_thread(bot.id(), Some("continuation-thread".to_owned()))
        .expect("thread");
    wait_until(
        Duration::from_secs(3),
        "continuation seed persisted",
        || {
            seed_kernel
                .storage()
                .get_bot(bot.id())
                .is_ok_and(|bot| bot.is_some())
                && seed_kernel
                    .storage()
                    .get_thread(thread.id())
                    .is_ok_and(|thread| thread.is_some())
                && seed_kernel
                    .read_events(&EventQuery {
                        thread_id: Some(thread.id().clone()),
                        ..EventQuery::default()
                    })
                    .is_ok_and(|events| {
                        events
                            .iter()
                            .any(|event| event.kind == EventKind::ThreadCreated)
                    })
        },
    );
    drop(seed_kernel);

    let ts = Timestamp::from_unix_millis(seed);
    let mut ids = DeterministicIdGenerator::new(seed + 100);
    let trigger = ids.next_message_id();
    let reply = ids.next_message_id();
    let turn = ids.next_turn_id();
    let call = ids.next_tool_call_id();
    let result_message_id = ids.next_message_id();
    {
        let storage = Storage::open(path).expect("storage");
        seed_checkpointed_continuation(
            &storage,
            &thread,
            &trigger,
            &reply,
            &turn,
            &call,
            &result_message_id,
            ts,
        );
    }
    (thread.id().clone(), trigger)
}

#[test]
fn m2_kernel_continuation_recovery_exhausts_resume_budget_once() {
    // INV-PERSIST-3/4, INV-TOOL-1: repeated kernel restarts after a tool
    // checkpoint resume up to the budget, write one resume_exhausted terminal
    // without further model calls or duplicate events, and leave other threads
    // unaffected.
    let db = TempDb::new("kernel-continuation-exhaust");
    let path = db.path();
    let seed_driver = QueueDriver::new();
    seed_driver.push_text("other done");
    let (seed_kernel, _now) = make_kernel(Storage::open(&path).expect("storage"), seed_driver);
    let (_bot2, other_thread) = setup_thread(&seed_kernel);
    send_text(&seed_kernel, other_thread.id(), "other", true);
    wait_until(Duration::from_secs(3), "other thread done", || {
        let history_done = seed_kernel
            .thread_history(other_thread.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("other done"))
            });
        let persisted = seed_kernel
            .storage()
            .checkpoints(other_thread.id())
            .is_ok_and(|checkpoints| checkpoints.len() == 1)
            && seed_kernel
                .read_events(&EventQuery {
                    thread_id: Some(other_thread.id().clone()),
                    ..EventQuery::default()
                })
                .is_ok_and(|events| {
                    events
                        .iter()
                        .any(|event| event.kind == EventKind::ModelResponded)
                });
        history_done && persisted
    });
    let other_events_before = seed_kernel
        .read_events(&EventQuery {
            thread_id: Some(other_thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    let other_history_before = seed_kernel
        .thread_history(other_thread.id())
        .expect("history");
    drop(seed_kernel);

    let (continuation_thread, trigger) = write_continuation_fixture(&path, 1_700_000_080_000);
    for attempt in 1..=10u32 {
        let driver = Arc::new(BlockingDriver::default());
        let (clock, _now) = ManualClock::new(1_700_000_080_000 + u64::from(attempt) * 100);
        let kernel = new_test_kernel(
            KernelConfig::new(
                Storage::open(&path).expect("storage"),
                driver.clone(),
                Arc::new(clock),
                Box::new(DeterministicIdGenerator::new(
                    1_700_000_080_100 + u64::from(attempt) * 100,
                )),
            )
            .with_timer_mode(TimerMode::Manual),
        );
        let report = kernel.recover_startup(10).expect("recover");
        assert_eq!(report.resumed.len(), 1, "attempt {attempt}");
        assert_eq!(report.resumed[0].thread_id, continuation_thread);
        assert_eq!(report.resumed[0].trigger_message_id, trigger);
        assert_eq!(report.resumed[0].attempt, attempt);
        assert!(report.exhausted.is_empty());
        wait_until(
            Duration::from_secs(3),
            "recovered request persisted",
            || {
                let requested = kernel
                    .read_events(&EventQuery {
                        thread_id: Some(continuation_thread.clone()),
                        ..EventQuery::default()
                    })
                    .expect("events")
                    .iter()
                    .filter(|event| event.kind == EventKind::ModelRequested)
                    .count();
                requested == attempt as usize + 1 && *lock(&driver.requests) >= 1
            },
        );
        drop(kernel);
    }

    let driver = Arc::new(BlockingDriver::default());
    let (clock, _now) = ManualClock::new(1_700_000_082_000);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage"),
            driver.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_082_100)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = kernel.recover_startup(10).expect("recover exhausted");
    assert!(report.resumed.is_empty());
    assert_eq!(report.exhausted.len(), 1);
    assert_eq!(report.exhausted[0].thread_id, continuation_thread);
    assert_eq!(report.exhausted[0].trigger_message_id, trigger);
    assert_eq!(
        report.exhausted[0].event.payload["error"]["agos_code"],
        json!("resume_exhausted")
    );
    assert_eq!(*lock(&driver.requests), 0);
    wait_until(
        Duration::from_secs(3),
        "resume exhausted events persisted",
        || {
            kernel
                .read_events(&EventQuery {
                    thread_id: Some(continuation_thread.clone()),
                    ..EventQuery::default()
                })
                .is_ok_and(|events| {
                    events
                        .iter()
                        .filter(|event| event.kind == EventKind::TurnResumed)
                        .count()
                        == 10
                        && events.iter().any(|event| {
                            event.kind == EventKind::ModelFailed
                                && event.payload["error"]["agos_code"] == json!("resume_exhausted")
                        })
                        && events
                            .iter()
                            .filter(|event| event.kind == EventKind::ModelRequested)
                            .count()
                            == 11
                })
        },
    );
    let events = kernel
        .read_events(&EventQuery {
            thread_id: Some(continuation_thread.clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::TurnResumed)
            .count(),
        10
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ModelFailed
                    && event.payload["error"]["agos_code"] == json!("resume_exhausted")
            })
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::ModelRequested)
            .count(),
        11
    );
    let seq_before = kernel.storage().last_seq().expect("seq");
    let repeat = kernel.recover_startup(10).expect("repeat recover");
    assert!(repeat.events.is_empty());
    assert!(repeat.resumed.is_empty());
    assert!(repeat.exhausted.is_empty());
    assert_eq!(kernel.storage().last_seq().expect("seq"), seq_before);
    assert_eq!(
        kernel
            .scheduler_thread_snapshot(&continuation_thread)
            .expect("snapshot")
            .and_then(|snapshot| snapshot.phase),
        Some(agos_kernel::ThreadPhase::Blocked)
    );
    let other_events_after = kernel
        .read_events(&EventQuery {
            thread_id: Some(other_thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert_eq!(other_events_after, other_events_before);
    assert_eq!(
        kernel.thread_history(other_thread.id()).expect("history"),
        other_history_before
    );
    assert_eq!(
        kernel
            .scheduler_thread_snapshot(other_thread.id())
            .expect("snapshot")
            .and_then(|snapshot| snapshot.phase),
        Some(agos_kernel::ThreadPhase::Blocked)
    );
}

#[test]
fn m2_fork_tail_cancels_open_tool_and_snapshots_background_job() {
    // INV-THREAD-8, INV-PERSIST-2, INV-TOOL-1: fork copies determined history
    // with copied_from carrying only the source Thread marker, appends tail
    // cancellation for open tools/checkpoint, snapshots referenced background
    // jobs without output, leaves source running, and rebuilds projections
    // deterministically.
    let driver = FnDriver::new(move |request, _token| {
        let texts: String = request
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
            .collect::<Vec<_>>()
            .join(" ");
        if texts.contains("start fork tail") {
            tool_events(vec![
                ("fake_gate", json!({"gate_id": "fork-gate"})),
                (
                    "fake_shell",
                    json!({"command": "block", "gate_id": "fork-bg", "background": true}),
                ),
            ])
        } else {
            text_events("done")
        }
    });
    let (kernel, _now, fake_tools) =
        make_kernel_with_fake(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, source) = setup_thread(&kernel);
    send_text(&kernel, source.id(), "start fork tail", true);
    wait_until(
        Duration::from_secs(3),
        "source open tool and bg job",
        || {
            let Some(handle) = kernel.thread_handle(source.id()) else {
                return false;
            };
            let calls = handle.tool_calls().unwrap_or_default();
            let gate_started = calls.iter().any(|call| {
                call.tool_name == "fake_gate" && call.status == ToolCallStatus::Started
            });
            let shell_completed = calls.iter().any(|call| {
                call.tool_name == "fake_shell" && call.status == ToolCallStatus::Completed
            });
            let jobs = kernel
                .storage()
                .background_jobs(&agos_storage::BackgroundJobQuery {
                    thread_id: Some(source.id().clone()),
                    ..Default::default()
                })
                .unwrap_or_default();
            gate_started && shell_completed && !jobs.is_empty()
        },
    );
    let source_calls = kernel
        .thread_handle(source.id())
        .expect("source handle")
        .tool_calls()
        .expect("tools");
    let gate_call_id = source_calls
        .iter()
        .find(|call| call.tool_name == "fake_gate")
        .expect("gate call")
        .call_id
        .clone();
    let shell_call_id = source_calls
        .iter()
        .find(|call| call.tool_name == "fake_shell")
        .expect("shell call")
        .call_id
        .clone();
    let fork = kernel
        .fork_thread(source.id(), Some("fork-tail".to_owned()), None)
        .expect("fork");
    let copied_events: Vec<&EventEnvelope> = fork
        .events
        .iter()
        .filter(|event| event.copied_from.is_some())
        .collect();
    assert_eq!(copied_events.len(), fork.copied_event_count as usize);
    assert!(!copied_events.is_empty());
    let copied_kinds: Vec<EventKind> = copied_events.iter().map(|event| event.kind).collect();
    for event in &copied_events {
        let copied: &CopiedFrom = event.copied_from.as_ref().expect("copied_from");
        assert_eq!(&copied.source_thread_id, source.id());
    }

    let last_copied_index = fork
        .events
        .iter()
        .rposition(|event| event.copied_from.is_some())
        .expect("copied event");
    let forked_index = fork
        .events
        .iter()
        .position(|event| event.kind == EventKind::ThreadForked)
        .expect("thread.forked");
    assert!(last_copied_index < forked_index);
    let tail = &fork.events[last_copied_index + 1..forked_index];
    assert!(!tail.is_empty(), "fork must append tail closure events");
    assert!(tail.iter().all(|event| event.copied_from.is_none()));
    assert!(tail.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ToolCallFailed(payload) if payload.call_id == gate_call_id.to_string()
    )));
    assert!(tail.iter().any(|event| matches!(
        &event.payload,
        EventPayload::MessageAppended(payload)
            if payload.thread_id == fork.thread.id().to_string()
                && payload.content.iter().any(|block| matches!(
                    block,
                    agos_domain::events::ContentBlockPayload::ToolResult {
                        call_id,
                        is_error: true,
                        ..
                    } if call_id == &gate_call_id.to_string()
                ))
    )));
    assert!(tail.iter().any(|event| matches!(
        &event.payload,
        EventPayload::StepCheckpointed(payload) if payload.turn_id.len() > 5
    )));
    let forked_payload = match &fork.events[forked_index].payload {
        EventPayload::ThreadForked(payload) => payload,
        other => panic!("expected thread.forked, got {other:?}"),
    };
    assert_eq!(forked_payload.source_thread_id, source.id().to_string());
    let copied_summary = forked_payload.copied.as_ref().expect("copied summary");
    assert_eq!(copied_summary.event_count, fork.copied_event_count);
    assert_eq!(forked_payload.referenced_background_jobs.len(), 1);
    let job_snapshot = &forked_payload.referenced_background_jobs[0];
    assert_eq!(job_snapshot.job_id, shell_call_id.to_string());
    assert_eq!(job_snapshot.tool_name, "fake_shell");
    assert_eq!(job_snapshot.status, "running");
    assert!(job_snapshot.child_thread_id.is_none());
    assert!(
        fork.events[forked_index..]
            .iter()
            .all(|event| event.copied_from.is_none())
    );

    let fork_history = kernel
        .thread_history(fork.thread.id())
        .expect("fork history");
    assert!(fork_history.iter().any(|message| {
        message.content().iter().any(|block| {
            matches!(
                block,
                ContentBlock::ToolResult {
                    call_id,
                    is_error: true,
                    ..
                } if call_id == &gate_call_id
            )
        })
    }));
    assert!(
        !kernel
            .thread_history(source.id())
            .expect("source history")
            .iter()
            .any(|message| {
                message.content().iter().any(|block| {
                    matches!(
                        block,
                        ContentBlock::ToolResult {
                            call_id,
                            is_error: true,
                            ..
                        } if call_id == &gate_call_id
                    )
                })
            })
    );
    // Release both source workers and verify source completes normally (not cancelled).
    fake_tools.release_gate("fork-gate");
    fake_tools.release_gate("fork-bg");
    wait_until(Duration::from_secs(3), "source gate completes", || {
        kernel
            .thread_history(source.id())
            .expect("source history")
            .iter()
            .any(|message| {
                message.content().iter().any(|block| {
                    matches!(
                        block,
                        ContentBlock::ToolResult {
                            call_id,
                            is_error: false,
                            ..
                        } if call_id == &gate_call_id
                    )
                })
            })
    });
    // Wait for fork persistence, then verify stored copied_from and projection rebuild.
    wait_until(Duration::from_secs(3), "fork history persisted", || {
        kernel
            .storage()
            .thread_history(fork.thread.id())
            .is_ok_and(|history| history.len() == fork_history.len())
    });
    let stored = kernel
        .read_events(&EventQuery {
            thread_id: Some(fork.thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("stored fork events");
    let stored_copied_events = stored
        .iter()
        .filter(|event| event.copied_from.is_some())
        .collect::<Vec<_>>();
    assert_eq!(
        stored_copied_events
            .iter()
            .map(|event| event.kind)
            .collect::<Vec<_>>(),
        copied_kinds
    );
    assert!(stored_copied_events.iter().all(|event| {
        event
            .copied_from
            .as_ref()
            .is_some_and(|copied| &copied.source_thread_id == source.id())
    }));
    kernel.rebuild_projections().expect("rebuild");
    assert_eq!(
        kernel
            .thread_history(fork.thread.id())
            .expect("fork history"),
        fork_history
    );
}

#[test]
fn m2_startup_recovery_snapshot_error_propagates_and_can_retry() {
    // INV-PERSIST-1/2: recovery snapshot read failures are surfaced, not
    // silently skipped; recovery_done is only set after successful completion so
    // retry works after the transient failure.
    let db = TempDb::new("recovery-snapshot-error");
    let path = db.path();
    let (seed, _now) = make_kernel(Storage::open(&path).expect("storage"), QueueDriver::new());
    let bot = seed.create_bot(Some("assistant".to_owned())).expect("bot");
    let parent = seed
        .create_thread(bot.id(), Some("retry".to_owned()))
        .expect("parent");
    let child = seed
        .create_subthread(parent.id(), Some("retry-child".to_owned()), Some(200))
        .expect("child");
    wait_until(Duration::from_secs(3), "seed persisted", || {
        seed.storage().get_bot(bot.id()).ok().flatten().is_some()
            && seed
                .storage()
                .list_all_threads()
                .is_ok_and(|threads| threads.len() == 2)
    });
    drop(seed);

    let storage = Storage::open(&path).expect("storage2");
    // Fail the second Thread snapshot after the parent has already been
    // restored, subscribed, and registered in the registry/scheduler.
    storage.inject_fault_nth("thread_recovery_snapshot", 1);
    let (kernel, _now) = make_kernel(storage, QueueDriver::new());
    let error = kernel
        .recover_startup(0)
        .expect_err("snapshot read fault must propagate");
    assert!(
        matches!(error, KernelError::Storage(_)),
        "expected storage error, got {error:?}"
    );
    let report = kernel.recover_startup(0).expect("retry recovery succeeds");
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    for thread_id in [parent.id(), child.id()] {
        assert!(
            kernel.get_thread(thread_id).expect("get thread").is_some(),
            "thread restored on retry"
        );
        assert_eq!(
            kernel
                .thread_handle(thread_id)
                .expect("thread handle")
                .active_subscription_count(),
            1,
            "retry must not duplicate storage subscriptions"
        );
        assert_eq!(
            kernel
                .scheduler_thread_snapshot(thread_id)
                .expect("snapshot")
                .and_then(|snapshot| snapshot.phase),
            Some(agos_kernel::ThreadPhase::Blocked),
            "retry must idempotently keep scheduler registration for every restored thread"
        );
    }
    let repeat = kernel.recover_startup(0).expect("repeat recovery");
    assert!(repeat.events.is_empty());
    assert!(
        report
            .events
            .iter()
            .all(|event| event.thread_id.is_some() && !event.payload.is_null())
    );
}

struct WaitCancelDriver;

struct WaitCancelStream {
    token: CancellationToken,
}

impl ModelDriver for WaitCancelDriver {
    fn driver_name(&self) -> &str {
        "wait-cancel"
    }
    fn model_name(&self) -> &str {
        "wait-cancel"
    }
    fn stream(&self, request: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        Ok(Box::new(WaitCancelStream {
            token: request.cancellation().clone(),
        }))
    }
}

impl ModelStream for WaitCancelStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        while !self.token.is_cancelled() {
            std::thread::sleep(Duration::from_millis(5));
        }
        Some(ModelEvent::Error(ModelError::cancelled()))
    }
}

#[test]
fn m2_startup_recovery_converges_tombstone_descendants_before_recover_in_order() {
    // INV-THREAD-6/9, INV-PERSIST-5: active descendants under a persisted
    // tombstone parent are converged deterministically before recovery; they do
    // not receive recovery events/resume first.
    let db = TempDb::new("tombstone-recover-order");
    let path = db.path();
    let (seed, _now) = make_kernel(
        Storage::open(&path).expect("storage"),
        Arc::new(WaitCancelDriver),
    );
    let bot = seed.create_bot(Some("assistant".to_owned())).expect("bot");
    let parent = seed
        .create_thread(bot.id(), Some("parent".to_owned()))
        .expect("parent");
    let child_a = seed
        .create_subthread(parent.id(), Some("child-a".to_owned()), Some(128))
        .expect("child a");
    let child_b = seed
        .create_subthread(parent.id(), Some("child-b".to_owned()), Some(128))
        .expect("child b");
    send_text(&seed, child_a.id(), "open turn", true);
    wait_until(Duration::from_secs(3), "child open model persisted", || {
        seed.storage()
            .read_events(&EventQuery {
                thread_id: Some(child_a.id().clone()),
                ..EventQuery::default()
            })
            .is_ok_and(|events| {
                events
                    .iter()
                    .any(|event| event.kind == EventKind::ModelRequested)
            })
    });
    wait_until(
        Duration::from_secs(3),
        "all thread created persisted",
        || {
            seed.storage()
                .list_all_threads()
                .is_ok_and(|threads| threads.len() == 3)
        },
    );
    drop(seed);

    let storage = Storage::open(&path).expect("storage2");
    let now = Timestamp::from_unix_millis(1_700_000_000_500);
    let tombstone = EventPayload::ThreadTerminated(ThreadTombstonePayload {
        operation: TombstoneOperationPayload::Terminate,
        caused_by: TombstoneCausePayload {
            kind: TombstoneCauseKindPayload::ThreadTerminate,
            root_thread_id: Some(parent.id().to_string()),
            bot_id: None,
        },
        reason: None,
        cancelled_open_turns: Vec::new(),
    });
    storage
        .append_domain_batch(&ThreadEventBatch {
            thread_id: parent.id().clone(),
            events: vec![EventEnvelope {
                kind: EventKind::ThreadTerminated,
                bot_id: bot.id().clone(),
                thread_id: Some(parent.id().clone()),
                payload: tombstone,
                created_at: now,
                copied_from: None,
            }],
        })
        .expect("persist parent tombstone batch only");

    let (kernel, _now) = make_kernel(storage, QueueDriver::new());
    let report = kernel.recover_startup(10).expect("recover");
    assert!(
        report.events.is_empty(),
        "tombstone descendants must be skipped by recovery, got {:?}",
        report.events
    );
    for child in [&child_a, &child_b] {
        assert_eq!(
            kernel
                .get_thread(child.id())
                .expect("get child")
                .expect("exists")
                .status(),
            agos_domain::ThreadStatus::Terminated
        );
    }
    let expected_order: Vec<String> = {
        let mut ids = vec![child_a.id().to_string(), child_b.id().to_string()];
        ids.sort();
        ids
    };
    wait_until(Duration::from_secs(3), "child tombstones persisted", || {
        kernel
            .storage()
            .read_events(&EventQuery::default())
            .is_ok_and(|events| {
                let closed: Vec<String> = events
                    .iter()
                    .filter(|event| event.kind == EventKind::ThreadTerminated)
                    .filter_map(|event| event.thread_id.as_ref().map(ToString::to_string))
                    .filter(|id| expected_order.contains(id))
                    .collect();
                closed.len() == 2
            })
    });
    let events = kernel
        .storage()
        .read_events(&EventQuery::default())
        .expect("events");
    let closed_order: Vec<String> = events
        .iter()
        .filter(|event| event.kind == EventKind::ThreadTerminated)
        .filter_map(|event| event.thread_id.as_ref().map(ToString::to_string))
        .filter(|id| expected_order.contains(id))
        .collect();
    assert_eq!(closed_order, expected_order);
}

struct CustomTimerHook {
    scheduled: Arc<Mutex<Vec<ThreadTimerKey>>>,
    fired: Arc<Mutex<Vec<ThreadTimerKey>>>,
}

impl ToolHook for CustomTimerHook {
    fn tool_specs(&self, _thread_id: &ThreadId) -> Vec<agos_thread::ToolSpec> {
        vec![agos_thread::ToolSpec::new(
            "timer_tool",
            json!({}),
            ToolWaitability::NonWaitable,
        )]
    }

    fn start_tool_calls(&self, ctx: ToolStartContext, host: Arc<dyn HookHost>) {
        let now = host.now().as_unix_millis();
        let fired_key = ThreadTimerKey::Custom {
            thread_id: ctx.thread_id.clone(),
            key: "custom-fired".to_owned(),
        };
        let cancelled_key = ThreadTimerKey::Custom {
            thread_id: ctx.thread_id.clone(),
            key: "custom-cancelled".to_owned(),
        };
        host.schedule_timer(fired_key.clone(), now.saturating_add(10));
        host.schedule_timer(cancelled_key.clone(), now.saturating_add(5));
        host.cancel_timer(&cancelled_key);
        let mut scheduled = self.scheduled.lock().unwrap_or_else(|p| p.into_inner());
        scheduled.push(fired_key);
        scheduled.push(cancelled_key);
    }

    fn on_timer(
        &self,
        _thread_id: &ThreadId,
        key: &ThreadTimerKey,
        _tx: &mut agos_thread::ThreadTxn<'_>,
        _host: &dyn HookHost,
    ) {
        self.fired
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(key.clone());
    }
}

#[test]
fn m2_custom_extension_timer_routes_key_and_cancelled_timer_does_not_fire() {
    // INV-KERNEL-1, INV-THREAD-10: HookHost Custom timer keys route back to the
    // owning Thread and hook; cancelled timers do not fire even with queued due
    // processing/token checks.
    let scheduled = Arc::new(Mutex::new(Vec::new()));
    let fired = Arc::new(Mutex::new(Vec::new()));
    let driver = FnDriver::new(move |request, _token| {
        let has_tool_result = request.messages().iter().any(|message| {
            matches!(
                message.source(),
                MessageSource::Tool { name } if name == "timer_tool"
            )
        });
        if has_tool_result {
            text_events("timer tool done")
        } else {
            tool_events(vec![("timer_tool", json!({}))])
        }
    });
    let (kernel, now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    kernel.add_tool_hook(Arc::new(CustomTimerHook {
        scheduled: Arc::clone(&scheduled),
        fired: Arc::clone(&fired),
    }));
    let (_bot, thread) = setup_thread(&kernel);
    send_text(&kernel, thread.id(), "schedule custom timer", true);
    wait_until(Duration::from_secs(3), "custom timers scheduled", || {
        scheduled.lock().unwrap_or_else(|p| p.into_inner()).len() == 2
    });
    let scheduled_keys = scheduled.lock().unwrap_or_else(|p| p.into_inner()).clone();
    assert!(
        scheduled_keys
            .iter()
            .all(|key| key.thread_id() == thread.id())
    );
    kernel
        .advance_time_to(now.load(Ordering::SeqCst).saturating_add(20))
        .expect("advance manual timer");
    wait_until(Duration::from_secs(3), "custom timer fired", || {
        !fired.lock().unwrap_or_else(|p| p.into_inner()).is_empty()
    });
    // Barrier lane commit to ensure any stale cancelled timer event would have
    // been processed by now.
    kernel
        .thread_handle(thread.id())
        .expect("thread handle")
        .commit(|_| Ok(()))
        .expect("lane barrier");
    assert_eq!(
        kernel.active_timer_token_count(),
        0,
        "fired and cancelled timer tokens must be released"
    );
    let fired_keys = fired.lock().unwrap_or_else(|p| p.into_inner()).clone();
    assert_eq!(
        fired_keys,
        vec![ThreadTimerKey::Custom {
            thread_id: thread.id().clone(),
            key: "custom-fired".to_owned(),
        }]
    );
}
#[test]
fn m2_bot_global_events_are_async_best_effort_without_storage_error_paths() {
    // INV-PERSIST-1, INV-KERNEL-1: bot.created/bot.deleted are persisted
    // asynchronously best-effort via the shared executor; storage failures are
    // diagnostics only and never block or fail RPC-facing kernel operations.
    let (kernel, _now) = make_kernel(
        Storage::open_in_memory().expect("storage"),
        QueueDriver::new(),
    );
    kernel.storage().inject_fault("append_best_effort_event");
    let bot = kernel
        .create_bot(Some("async-bot".to_owned()))
        .expect("create_bot succeeds while storage event is best-effort");
    wait_until(
        Duration::from_secs(2),
        "create_bot persist diagnostic",
        || {
            kernel
                .persistence_diagnostics()
                .iter()
                .any(|entry| entry.contains("global event persist failed"))
        },
    );
    let thread = kernel
        .create_thread(bot.id(), Some("child".to_owned()))
        .expect("create thread");
    kernel.storage().inject_fault("append_best_effort_event");
    let deleted = kernel.delete_bot(bot.id()).expect("delete_bot succeeds");
    assert_eq!(deleted.affected_thread_ids, vec![thread.id().clone()]);
    wait_until(
        Duration::from_secs(2),
        "delete_bot persist diagnostic",
        || {
            kernel
                .persistence_diagnostics()
                .iter()
                .filter(|entry| entry.contains("global event persist failed"))
                .count()
                >= 2
        },
    );
    assert_eq!(
        kernel
            .get_bot(bot.id())
            .expect("get bot")
            .expect("exists")
            .status(),
        agos_domain::BotStatus::Deleted
    );
}

#[test]
fn m2_ordered_storage_writer_persists_bot_events_before_thread_batches() {
    // INV-PERSIST-1, INV-PERSIST-5, INV-THREAD-6: Bot global events and Thread
    // durable batches enter the same FIFO async best-effort storage writer, so
    // bot.created lands before later thread.created and bot.deleted lands
    // before its cascade close batches without waiting for storage acks.
    let (kernel, _now) = make_kernel(
        Storage::open_in_memory().expect("storage"),
        QueueDriver::new(),
    );
    let bot = kernel
        .create_bot(Some("ordered".to_owned()))
        .expect("create bot");
    let root = kernel
        .create_thread(bot.id(), Some("root".to_owned()))
        .expect("create root thread");
    let child = kernel
        .create_subthread(root.id(), Some("child".to_owned()), None)
        .expect("create child thread");
    let thread_created_persisted = |events: &[agos_storage::StoredEvent]| {
        events
            .iter()
            .any(|event| event.kind == EventKind::BotCreated && event.bot_id == *bot.id())
            && [root.id(), child.id()].iter().all(|thread_id| {
                events.iter().any(|event| {
                    event.kind == EventKind::ThreadCreated
                        && event.thread_id.as_ref() == Some(*thread_id)
                })
            })
    };
    wait_until(
        Duration::from_secs(3),
        "bot and thread creates persisted",
        || {
            kernel
                .read_events(&EventQuery::default())
                .is_ok_and(|events| thread_created_persisted(&events))
        },
    );
    let events = kernel.read_events(&EventQuery::default()).expect("events");
    let bot_created = events
        .iter()
        .find(|event| event.kind == EventKind::BotCreated && event.bot_id == *bot.id())
        .expect("bot.created persisted");
    for thread_id in [root.id(), child.id()] {
        let thread_created = events
            .iter()
            .find(|event| {
                event.kind == EventKind::ThreadCreated
                    && event.thread_id.as_ref() == Some(thread_id)
            })
            .expect("thread.created persisted");
        assert!(
            bot_created.seq < thread_created.seq,
            "bot.created seq {} must precede thread.created seq {}",
            bot_created.seq,
            thread_created.seq
        );
    }

    let deleted = kernel.delete_bot(bot.id()).expect("delete bot");
    assert_eq!(
        deleted.affected_thread_ids,
        vec![root.id().clone(), child.id().clone()]
    );
    let delete_persisted = |events: &[agos_storage::StoredEvent]| {
        events
            .iter()
            .any(|event| event.kind == EventKind::BotDeleted && event.bot_id == *bot.id())
            && [root.id(), child.id()].iter().all(|thread_id| {
                events.iter().any(|event| {
                    event.kind == EventKind::ThreadDeleted
                        && event.thread_id.as_ref() == Some(*thread_id)
                })
            })
    };
    wait_until(
        Duration::from_secs(3),
        "bot delete batches persisted",
        || {
            kernel
                .read_events(&EventQuery::default())
                .is_ok_and(|events| delete_persisted(&events))
        },
    );
    let events = kernel.read_events(&EventQuery::default()).expect("events");
    let bot_deleted = events
        .iter()
        .find(|event| event.kind == EventKind::BotDeleted && event.bot_id == *bot.id())
        .expect("bot.deleted persisted");
    for thread_id in [root.id(), child.id()] {
        let thread_deleted = events
            .iter()
            .find(|event| {
                event.kind == EventKind::ThreadDeleted
                    && event.thread_id.as_ref() == Some(thread_id)
            })
            .expect("thread.deleted persisted");
        assert!(
            bot_deleted.seq < thread_deleted.seq,
            "bot.deleted seq {} must precede thread.deleted seq {}",
            bot_deleted.seq,
            thread_deleted.seq
        );
    }
}

#[test]
fn m2_fork_empty_source_and_fork_of_fork_are_ordinary_subthreads() {
    // INV-THREAD-4, INV-THREAD-8, INV-PERSIST-2: an empty source fork copies
    // zero events and only appends the synthetic hint; fork-of-fork is an
    // ordinary Subthread that copies the prior fork's hint pair.
    let driver = QueueDriver::new();
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, source) = setup_thread(&kernel);
    let fork = kernel
        .fork_thread(source.id(), None, Some(200))
        .expect("fork empty source");
    assert_eq!(fork.copied_event_count, 0);
    assert_eq!(fork.thread.parent_thread_id(), Some(source.id()));
    assert_eq!(fork.thread.priority(), 200);
    assert_eq!(
        fork.events.first().map(|event| event.kind),
        Some(EventKind::ThreadCreated)
    );
    let forked = fork
        .events
        .iter()
        .find(|event| event.kind == EventKind::ThreadForked)
        .expect("thread.forked");
    match &forked.payload {
        EventPayload::ThreadForked(payload) => {
            assert_eq!(payload.source_thread_id, source.id().to_string());
            assert_eq!(
                payload.copied.as_ref().map(|copied| copied.event_count),
                Some(0)
            );
            assert!(payload.referenced_background_jobs.is_empty());
        }
        other => panic!("expected thread.forked, got {other:?}"),
    }
    let fork_history = kernel
        .thread_history(fork.thread.id())
        .expect("fork history");
    assert_eq!(fork_history.len(), 1);
    assert_eq!(fork_history[0].id(), &fork.fork_hint_message_id);
    assert_eq!(
        fork_history[0].item_type(),
        Some(agos_domain::MessageItemType::Synthetic)
    );
    assert!(!fork_history[0].wake());
    assert!(
        kernel
            .thread_history(source.id())
            .expect("source history")
            .is_empty()
    );

    let second = kernel
        .fork_thread(fork.thread.id(), Some("fork2".to_owned()), Some(210))
        .expect("fork of fork");
    assert_eq!(second.thread.parent_thread_id(), Some(fork.thread.id()));
    assert_eq!(second.copied_event_count, 2);
    let second_history = kernel
        .thread_history(second.thread.id())
        .expect("second history");
    assert_eq!(second_history.len(), 2);
    assert_eq!(second_history[0].content(), fork_history[0].content());
    assert_eq!(second_history[1].id(), &second.fork_hint_message_id);
    assert!(
        second
            .events
            .iter()
            .filter(|event| event.copied_from.is_some())
            .all(|event| {
                event
                    .copied_from
                    .as_ref()
                    .is_some_and(|copied| &copied.source_thread_id == fork.thread.id())
            })
    );
}

#[test]
fn m2_fork_copies_delivered_inbox_pairs_dedup_mapping_and_excludes_child_history() {
    // INV-THREAD-8, INV-PERSIST-2: delivered inbox enqueued+delivered pairs are
    // copied with deterministic mapped IDs and item_type, id-derived dedup keys
    // follow mapped IDs while explicit keys are preserved, and source child
    // thread history is never copied into the fork.
    let driver = QueueDriver::new();
    driver.push_text("child reply");
    driver.push_text("source default reply");
    driver.push_text("source explicit reply");
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, source) = setup_thread(&kernel);
    let child = kernel
        .create_subthread(source.id(), Some("child".to_owned()), None)
        .expect("child");
    send_text(&kernel, child.id(), "child secret history", true);
    wait_until(Duration::from_secs(3), "child reply", || {
        kernel.thread_history(child.id()).expect("history").len() == 2
    });

    let default_outcome = send_text(&kernel, source.id(), "source default", true);
    wait_until(Duration::from_secs(3), "source default reply", || {
        kernel.thread_history(source.id()).expect("history").len() == 2
    });
    let explicit = kernel
        .send_message(
            SendMessageRequest::new(
                source.id().clone(),
                MessageSource::Client {
                    client_id: "cli".to_owned(),
                },
                vec![ContentBlock::text(
                    "source explicit",
                    Provenance::Client {
                        client_id: "cli".to_owned(),
                    },
                )],
            )
            .with_dedup_key("explicit-key"),
        )
        .expect("explicit send")
        .message;
    wait_until(Duration::from_secs(3), "source explicit reply", || {
        kernel.thread_history(source.id()).expect("history").len() == 4
    });
    let source_history = kernel.thread_history(source.id()).expect("source history");
    let source_default_user = source_history
        .iter()
        .find(|message| {
            message.item_type() == Some(agos_domain::MessageItemType::User)
                && message.content()[0].text_content() == Some("source default")
        })
        .expect("source default user");
    let source_explicit_user = source_history
        .iter()
        .find(|message| {
            message.item_type() == Some(agos_domain::MessageItemType::User)
                && message.content()[0].text_content() == Some("source explicit")
        })
        .expect("source explicit user");
    assert_eq!(source_default_user.id(), default_outcome.id());
    assert_eq!(
        source_default_user.dedup_key(),
        default_outcome.id().as_str()
    );
    assert_eq!(source_explicit_user.id(), explicit.id());
    assert_eq!(source_explicit_user.dedup_key(), "explicit-key");

    let fork = kernel
        .fork_thread(source.id(), Some("dedup-fork".to_owned()), Some(128))
        .expect("fork");
    let fork_history = kernel
        .thread_history(fork.thread.id())
        .expect("fork history");
    assert_eq!(fork_history.len(), source_history.len() + 1);
    let copied_default = fork_history
        .iter()
        .find(|message| {
            message.item_type() == Some(agos_domain::MessageItemType::User)
                && message.content()[0].text_content() == Some("source default")
        })
        .expect("copied default user");
    let copied_explicit = fork_history
        .iter()
        .find(|message| {
            message.item_type() == Some(agos_domain::MessageItemType::User)
                && message.content()[0].text_content() == Some("source explicit")
        })
        .expect("copied explicit user");
    assert_ne!(copied_default.id(), source_default_user.id());
    assert_ne!(copied_explicit.id(), source_explicit_user.id());
    assert_eq!(copied_default.dedup_key(), copied_default.id().as_str());
    assert_eq!(copied_explicit.dedup_key(), "explicit-key");

    let copied_enqueued: Vec<_> = fork
        .events
        .iter()
        .filter(|event| event.kind == EventKind::InboxEnqueued && event.copied_from.is_some())
        .collect();
    let copied_delivered: Vec<_> = fork
        .events
        .iter()
        .filter(|event| event.kind == EventKind::InboxDelivered && event.copied_from.is_some())
        .collect();
    assert_eq!(copied_enqueued.len(), 2);
    assert_eq!(copied_delivered.len(), 2);
    for (copied_message, expected_dedup) in [
        (copied_default, copied_default.id().to_string()),
        (copied_explicit, "explicit-key".to_owned()),
    ] {
        let enqueued = copied_enqueued
            .iter()
            .find(|event| {
                matches!(
                    &event.payload,
                    EventPayload::InboxEnqueued(payload)
                        if payload.item.id == copied_message.id().to_string()
                )
            })
            .expect("copied enqueued pair");
        match &enqueued.payload {
            EventPayload::InboxEnqueued(payload) => {
                assert_eq!(
                    payload.item.item_type,
                    agos_domain::events::ItemTypePayload::User
                );
                assert_eq!(payload.item.dedup_key, expected_dedup);
            }
            other => panic!("expected inbox.enqueued, got {other:?}"),
        }
        let delivered = copied_delivered
            .iter()
            .find(|event| {
                matches!(
                    &event.payload,
                    EventPayload::InboxDelivered(payload)
                        if payload.inbox_id == copied_message.id().to_string()
                )
            })
            .expect("copied delivered pair");
        match &delivered.payload {
            EventPayload::InboxDelivered(payload) => {
                assert_eq!(
                    payload.item_type,
                    agos_domain::events::ItemTypePayload::User
                );
                assert_eq!(payload.message.id, copied_message.id().to_string());
                assert_eq!(
                    payload.message.item_type,
                    Some(agos_domain::events::ItemTypePayload::User)
                );
                assert_eq!(payload.message.dedup_key, expected_dedup);
            }
            other => panic!("expected inbox.delivered, got {other:?}"),
        }
    }
    // Child thread history is not copied into fork or its events.
    assert!(fork_history.iter().all(|message| {
        message
            .content()
            .iter()
            .all(|block| block.text_content() != Some("child secret history"))
    }));
    assert!(fork.events.iter().all(|event| {
        !serde_json::to_string(&event.payload)
            .expect("payload json")
            .contains("child secret history")
    }));

    wait_until(Duration::from_secs(3), "fork persisted", || {
        kernel
            .storage()
            .thread_history(fork.thread.id())
            .is_ok_and(|history| history.len() == fork_history.len())
    });
    let stored_events = kernel
        .read_events(&EventQuery {
            thread_id: Some(fork.thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("fork events");
    assert_eq!(
        stored_events
            .iter()
            .filter(|event| event.copied_from.is_some())
            .count() as u32,
        fork.copied_event_count
    );
    kernel.rebuild_projections().expect("rebuild");
    assert_eq!(
        kernel
            .thread_history(fork.thread.id())
            .expect("rebuilt history"),
        fork_history
    );
}

#[test]
fn m2_fork_copies_error_context_and_isolates_source_job_notifications_and_new_jobs() {
    // INV-THREAD-2/8, INV-PERSIST-2/4, INV-TOOL-1: copied terminal errors keep
    // deterministic next-user error context in the fork (hint not annotated),
    // source Job notifications stay on source, and new fork Jobs belong to fork.
    let driver = QueueDriver::new();
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "background": true}),
    )]);
    driver.push_text("source bg ready");
    driver.push(error_event("model_unavailable", "upstream down", false));
    driver.push_tools(vec![(
        "fake_shell",
        json!({"command": "block", "background": true}),
    )]);
    driver.push_text("fork bg ready");
    driver.push_text("source notified job");
    driver.push_text("fork notified job");
    let (kernel, _now, fake_tools) =
        make_kernel_with_fake(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, source) = setup_thread(&kernel);
    send_text(&kernel, source.id(), "start source job", true);
    wait_until(Duration::from_secs(3), "source job ready", || {
        kernel
            .thread_history(source.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("source bg ready"))
            })
            && kernel
                .storage()
                .background_jobs(&agos_storage::BackgroundJobQuery {
                    thread_id: Some(source.id().clone()),
                    ..Default::default()
                })
                .is_ok_and(|jobs| jobs.len() == 1)
    });
    let source_job = kernel
        .storage()
        .background_jobs(&agos_storage::BackgroundJobQuery {
            thread_id: Some(source.id().clone()),
            ..Default::default()
        })
        .expect("source jobs")
        .into_iter()
        .next()
        .expect("source job");
    let source_job_id = source_job.job_id.clone();
    let source_notification_id = source_job.notification_id.clone().expect("notification id");
    assert_eq!(source_job.status, agos_domain::JobStatus::Running);

    send_text(&kernel, source.id(), "first fails", true);
    wait_until(Duration::from_secs(3), "source terminal failure", || {
        kernel
            .storage()
            .read_events(&EventQuery {
                thread_id: Some(source.id().clone()),
                ..EventQuery::default()
            })
            .is_ok_and(|events| {
                events
                    .iter()
                    .any(|event| event.kind == EventKind::ModelFailed)
            })
    });

    let fork = kernel
        .fork_thread(source.id(), Some("fork".to_owned()), None)
        .expect("fork");
    let forked_payload = match &fork
        .events
        .iter()
        .find(|event| event.kind == EventKind::ThreadForked)
        .expect("thread.forked")
        .payload
    {
        EventPayload::ThreadForked(payload) => payload,
        other => panic!("expected thread.forked, got {other:?}"),
    };
    assert_eq!(forked_payload.referenced_background_jobs.len(), 1);
    assert_eq!(
        forked_payload.referenced_background_jobs[0].job_id,
        source_job_id.to_string()
    );
    assert_eq!(
        forked_payload.referenced_background_jobs[0].status,
        "running"
    );
    assert!(
        serde_json::to_value(&forked_payload.referenced_background_jobs[0])
            .expect("snapshot json")
            .get("output")
            .is_none()
    );

    send_text(&kernel, fork.thread.id(), "fork user", true);
    wait_until(Duration::from_secs(3), "fork job ready", || {
        kernel
            .thread_history(fork.thread.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("fork bg ready"))
            })
            && kernel
                .storage()
                .background_jobs(&agos_storage::BackgroundJobQuery {
                    thread_id: Some(fork.thread.id().clone()),
                    ..Default::default()
                })
                .is_ok_and(|jobs| jobs.len() == 1)
    });
    let fork_job = kernel
        .storage()
        .background_jobs(&agos_storage::BackgroundJobQuery {
            thread_id: Some(fork.thread.id().clone()),
            ..Default::default()
        })
        .expect("fork jobs")
        .into_iter()
        .next()
        .expect("fork job");
    assert_ne!(fork_job.job_id, source_job_id);
    assert_eq!(fork_job.thread_id, *fork.thread.id());
    let source_jobs_after = kernel
        .storage()
        .background_jobs(&agos_storage::BackgroundJobQuery {
            thread_id: Some(source.id().clone()),
            ..Default::default()
        })
        .expect("source jobs after");
    assert_eq!(source_jobs_after.len(), 1);
    assert_eq!(source_jobs_after[0].job_id, source_job_id);

    let fork_request = driver
        .requests()
        .into_iter()
        .find(|request| {
            request.messages().last().is_some_and(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("fork user"))
            })
        })
        .expect("fork user request");
    let projection = fork_request.normalized_json();
    let messages = projection["messages"].as_array().expect("messages");
    let fork_user_message = messages
        .iter()
        .find(|message| {
            message["content"].as_array().is_some_and(|blocks| {
                blocks
                    .iter()
                    .any(|block| block["text"] == json!("fork user"))
            })
        })
        .expect("fork user projection");
    let fork_user_blocks = fork_user_message["content"].as_array().expect("blocks");
    assert_eq!(fork_user_blocks.len(), 2);
    assert_eq!(fork_user_blocks[0]["text"], json!("fork user"));
    assert_eq!(
        fork_user_blocks[1]["text"],
        json!(
            "<agos_error_context>{\"agos_code\":\"model_unavailable\",\"message\":\"upstream down\",\"retryable\":false}</agos_error_context>"
        )
    );
    assert_eq!(fork_user_blocks[1]["provenance"], json!({"kind": "system"}));
    let fork_hint_projection = messages
        .iter()
        .find(|message| {
            message["content"].as_array().is_some_and(|blocks| {
                blocks.iter().any(|block| {
                    block["text"]
                        .as_str()
                        .is_some_and(|text| text.contains("<agos_forked"))
                })
            })
        })
        .expect("fork hint projection");
    let hint_blocks = fork_hint_projection["content"]
        .as_array()
        .expect("hint blocks");
    assert_eq!(hint_blocks.len(), 1);
    assert!(
        !hint_blocks[0]["text"]
            .as_str()
            .expect("hint text")
            .contains("<agos_error_context>")
    );
    let fork_user_history = kernel
        .thread_history(fork.thread.id())
        .expect("fork history")
        .into_iter()
        .find(|message| message.content()[0].text_content() == Some("fork user"))
        .expect("persisted fork user");
    assert_eq!(fork_user_history.content().len(), 1);

    // Complete the source job after fork: notification belongs to source only.
    fake_tools.release_job(source_job_id.as_str());
    wait_until(Duration::from_secs(3), "source job completed", || {
        kernel
            .storage()
            .get_background_job(&source_job_id)
            .ok()
            .flatten()
            .is_some_and(|job| job.status == agos_domain::JobStatus::Completed)
    });
    wait_until(
        Duration::from_secs(3),
        "source notification delivered",
        || {
            kernel
                .thread_history(source.id())
                .expect("source history")
                .iter()
                .any(|message| message.id() == &source_notification_id)
                || kernel
                    .thread_inbox(source.id())
                    .expect("source inbox")
                    .iter()
                    .any(|entry| entry.item.id == source_notification_id)
        },
    );
    assert!(
        kernel
            .thread_history(fork.thread.id())
            .expect("fork history")
            .iter()
            .all(|message| message.id() != &source_notification_id)
    );
    assert!(
        kernel
            .thread_inbox(fork.thread.id())
            .expect("fork inbox")
            .iter()
            .all(|entry| entry.item.id != source_notification_id)
    );
    assert!(
        kernel
            .read_events(&EventQuery {
                thread_id: Some(fork.thread.id().clone()),
                ..EventQuery::default()
            })
            .expect("fork events")
            .iter()
            .all(|event| event.kind != EventKind::JobCompleted
                || event.payload["job_id"] != json!(source_job_id.to_string()))
    );

    // Cleanup: release fork job and wait for completion.
    fake_tools.release_job(fork_job.job_id.as_str());
    wait_until(Duration::from_secs(3), "fork job completed", || {
        kernel
            .storage()
            .get_background_job(&fork_job.job_id)
            .ok()
            .flatten()
            .is_some_and(|job| job.status == agos_domain::JobStatus::Completed)
    });
}

#[test]
fn m2_fork_while_source_has_open_turn_closes_fork_turn_and_source_resumes() {
    // INV-THREAD-8, INV-PERSIST-3/4: an open source model.requested is copied
    // and closed as cancelled only in the fork tail; source remains open and is
    // recovered/resumed, while the fork is not auto-resumed after restart.
    let db = TempDb::new("fork-open-turn");
    let path = db.path();
    let (seed, _now) = make_kernel(Storage::open(&path).expect("storage"), QueueDriver::new());
    let bot = seed.create_bot(Some("assistant".to_owned())).expect("bot");
    let source = seed
        .create_thread(bot.id(), Some("main".to_owned()))
        .expect("thread");
    wait_until(Duration::from_secs(3), "seed thread persisted", || {
        seed.storage()
            .list_all_threads()
            .is_ok_and(|threads| threads.len() == 1)
    });
    let bot_id = bot.id().clone();
    let source_id = source.id().clone();
    drop(seed);

    let ts = Timestamp::from_unix_millis(1_700_000_020_000);
    let mut ids = DeterministicIdGenerator::new(1_700_000_020_100);
    let trigger = ids.next_message_id();
    let reply = ids.next_message_id();
    let turn = ids.next_turn_id();
    {
        let storage = Storage::open(&path).expect("storage");
        let seeded = item(trigger.clone(), "resume work", true);
        seed_inbox_enqueued(&storage, &bot_id, &source_id, &seeded, seeded.created_at);
        seed_inbox_delivered(&storage, &bot_id, &source_id, &seeded, ts);
        seed_model_requested(
            &storage,
            &bot_id,
            &source_id,
            &turn,
            &trigger,
            &reply,
            std::slice::from_ref(&trigger),
            ts,
        );
    }

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let entered = Arc::new(Mutex::new(Some(entered_tx)));
    let release = Arc::new(Mutex::new(Some(release_rx)));
    let driver = FnDriver::new(move |request, _token| {
        let text: String = request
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
            .collect::<Vec<_>>()
            .join(" ");
        if text.contains("resume work") {
            if let Some(tx) = lock(&entered).take() {
                let _ = tx.send(());
            }
            if let Some(rx) = lock(&release).take() {
                let _ = rx.recv_timeout(Duration::from_secs(5));
            }
            return text_events("source resumed reply");
        }
        text_events("other")
    });
    let (clock, _now2) = ManualClock::new(1_700_000_020_500);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage2"),
            driver,
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_020_500)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let recovered = kernel.recover_startup(10).expect("recover source");
    assert_eq!(recovered.resumed.len(), 1);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("source model entered");
    wait_until(
        Duration::from_secs(3),
        "source open resumed turn persisted",
        || {
            kernel
                .read_events(&EventQuery {
                    thread_id: Some(source_id.clone()),
                    ..EventQuery::default()
                })
                .is_ok_and(|events| {
                    events
                        .iter()
                        .filter(|event| event.kind == EventKind::ModelRequested)
                        .count()
                        >= 2
                        && events
                            .iter()
                            .filter(|event| event.kind == EventKind::TurnResumed)
                            .count()
                            == 1
                })
        },
    );
    let source_events_before_fork = kernel
        .read_events(&EventQuery {
            thread_id: Some(source_id.clone()),
            ..EventQuery::default()
        })
        .expect("source events");
    let open_turn_id = source_events_before_fork
        .iter()
        .rev()
        .find_map(|event| match &event.payload {
            serde_json::Value::Object(map) if event.kind == EventKind::ModelRequested => map
                .get("turn_id")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            _ => None,
        })
        .expect("open turn id");
    let fork = kernel
        .fork_thread(&source_id, Some("fork".to_owned()), None)
        .expect("fork open source");
    let last_copied_index = fork
        .events
        .iter()
        .rposition(|event| event.copied_from.is_some())
        .expect("copied event");
    let forked_index = fork
        .events
        .iter()
        .position(|event| event.kind == EventKind::ThreadForked)
        .expect("thread.forked");
    let tail = &fork.events[last_copied_index + 1..forked_index];
    assert!(tail.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ModelFailed(payload) if payload.error.agos_code == "cancelled"
    )));
    assert!(
        tail.iter()
            .all(|event| event.kind != EventKind::ModelResponded)
    );
    // Source's latest model.requested remains open (no response/failure for it).
    let source_events_after_fork = kernel
        .read_events(&EventQuery {
            thread_id: Some(source_id.clone()),
            ..EventQuery::default()
        })
        .expect("source events after fork");
    assert!(source_events_after_fork.iter().any(|event| {
        event.kind == EventKind::ModelRequested && event.payload["turn_id"] == json!(open_turn_id)
    }));
    assert!(source_events_after_fork.iter().all(|event| {
        event.payload["turn_id"] != json!(open_turn_id)
            || !matches!(
                event.kind,
                EventKind::ModelResponded | EventKind::ModelFailed
            )
    }));

    let _ = release_tx.send(());
    wait_until(Duration::from_secs(3), "source resumed reply", || {
        kernel
            .thread_history(&source_id)
            .expect("source history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("source resumed reply"))
            })
    });
    wait_until(Duration::from_secs(3), "fork events persisted", || {
        kernel
            .read_events(&EventQuery {
                thread_id: Some(fork.thread.id().clone()),
                ..EventQuery::default()
            })
            .is_ok_and(|events| events.len() == fork.events.len())
    });
    drop(kernel);

    let seq_before_recovery = Storage::open(&path)
        .expect("storage")
        .last_seq()
        .expect("seq");
    let driver2 = QueueDriver::new();
    let (clock2, _now3) = ManualClock::new(1_700_000_021_000);
    let kernel2 = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage3"),
            driver2.clone(),
            Arc::new(clock2),
            Box::new(DeterministicIdGenerator::new(1_700_000_021_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = kernel2.recover_startup(10).expect("recover after fork");
    assert!(report.events.is_empty());
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    assert!(driver2.requests().is_empty());
    assert_eq!(
        kernel2.storage().last_seq().expect("seq after recovery"),
        seq_before_recovery
    );
}

#[test]
fn m2_concurrent_terminal_waits_record_sorted_wait_call_ids_in_one_event() {
    // INV-THREAD-5, INV-SCHED-4, INV-TOOL-1, INV-PERSIST-2: two concurrent wait
    // calls consuming an already-terminal Job record both call ids sorted in one
    // job.wait_consumed event and cancel the pending synthetic notification once.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let entered = Arc::new(Mutex::new(Some(entered_tx)));
    let release = Arc::new(Mutex::new(Some(release_rx)));
    let job_holder = Arc::new(Mutex::new(None::<ToolCallId>));
    let driver = {
        let job_holder = Arc::clone(&job_holder);
        FnDriver::new(move |request, _token| {
            let last = request.messages().last();
            let last_tool = last.and_then(|message| match message.source() {
                MessageSource::Tool { name } => Some(name.clone()),
                _ => None,
            });
            let last_text = last
                .map(|message| {
                    message
                        .content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            if last_text.contains("start wait bg") {
                return tool_events(vec![(
                    "fake_shell",
                    json!({"command": "block", "background": true}),
                )]);
            }
            if last_tool.as_deref() == Some("fake_shell") {
                return text_events("bg ready");
            }
            if last_text.contains("please wait") {
                if let Some(tx) = lock(&entered).take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = lock(&release).take() {
                    let _ = rx.recv_timeout(Duration::from_secs(5));
                }
                let job_id = lock(&job_holder).clone().expect("job id");
                let input = json!({"job_id": job_id.to_string()});
                return tool_events(vec![("wait", input.clone()), ("wait", input)]);
            }
            if last_tool.as_deref() == Some("wait") {
                return text_events("waits done");
            }
            if last_text.contains("<shell") {
                return text_events("notification handled");
            }
            text_events("unused")
        })
    };
    let (kernel, _now, fake_tools) =
        make_kernel_with_fake(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, parent) = setup_thread(&kernel);
    send_text(&kernel, parent.id(), "start wait bg", true);
    wait_until(Duration::from_secs(3), "background shell ready", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("bg ready"))
            })
            && kernel
                .storage()
                .background_jobs(&agos_storage::BackgroundJobQuery {
                    thread_id: Some(parent.id().clone()),
                    ..Default::default()
                })
                .is_ok_and(|jobs| jobs.len() == 1)
    });
    let job = kernel
        .storage()
        .background_jobs(&agos_storage::BackgroundJobQuery {
            thread_id: Some(parent.id().clone()),
            ..Default::default()
        })
        .expect("jobs")
        .into_iter()
        .next()
        .expect("job");
    let job_id = job.job_id.clone();
    let notification_id = job.notification_id.clone().expect("notification id");
    *lock(&job_holder) = Some(job_id.clone());

    send_text(&kernel, parent.id(), "please wait", true);
    entered_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("model entered");
    fake_tools.release_job(job_id.as_str());
    wait_until(
        Duration::from_secs(3),
        "job terminal before waits start",
        || {
            kernel
                .storage()
                .get_background_job(&job_id)
                .ok()
                .flatten()
                .is_some_and(|job| job.status == agos_domain::JobStatus::Completed)
                && kernel
                    .storage()
                    .inbox_pending(parent.id())
                    .is_ok_and(|pending| {
                        pending.iter().any(|entry| entry.item.id == notification_id)
                    })
        },
    );
    let _ = release_tx.send(());
    wait_until(Duration::from_secs(3), "two waits completed", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("waits done"))
            })
            && kernel
                .storage()
                .tool_calls_for_thread(parent.id())
                .expect("calls")
                .iter()
                .filter(|call| call.tool_name == "wait")
                .count()
                == 2
            && kernel
                .storage()
                .tool_calls_for_thread(parent.id())
                .expect("calls")
                .iter()
                .filter(|call| call.tool_name == "wait")
                .all(|call| call.status == agos_domain::ToolCallStatus::Completed)
    });
    let calls = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls");
    let mut wait_ids: Vec<String> = calls
        .iter()
        .filter(|call| call.tool_name == "wait")
        .map(|call| call.call_id.to_string())
        .collect();
    wait_ids.sort();
    assert_eq!(wait_ids.len(), 2);
    for wait_call in calls.iter().filter(|call| call.tool_name == "wait") {
        let result = wait_call.result().expect("result").expect("some");
        assert_eq!(result["status"], json!("completed"));
    }
    let events = kernel
        .read_events(&EventQuery {
            thread_id: Some(parent.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    let wait_consumed: Vec<_> = events
        .iter()
        .filter(|event| event.kind == EventKind::JobWaitConsumed)
        .collect();
    assert_eq!(wait_consumed.len(), 1);
    assert_eq!(wait_consumed[0].payload["wait_call_ids"], json!(wait_ids));
    assert_eq!(
        wait_consumed[0].payload["job_id"],
        json!(job_id.to_string())
    );
    let job = kernel
        .storage()
        .get_background_job(&job_id)
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Completed);
    assert_eq!(
        job.notification_state,
        agos_domain::NotificationState::ConsumedByWait
    );
    assert!(
        kernel
            .storage()
            .inbox_pending(parent.id())
            .expect("pending")
            .iter()
            .all(|entry| entry.item.id != notification_id)
    );
    assert!(events.iter().any(|event| {
        event.kind == EventKind::InboxCancelled
            && event.payload["inbox_id"] == json!(notification_id.to_string())
            && event.payload["reason"] == json!("wait_consumed")
    }));
}

#[test]
fn m2_wait_rejects_terminated_child_job_without_wait_edge() {
    // INV-THREAD-5, INV-SCHED-4, INV-TOOL-1: waiting on a Job whose child
    // Thread is no longer Active returns a tool error and creates no wait edge.
    let job_holder = Arc::new(Mutex::new(None::<ToolCallId>));
    let driver = {
        let job_holder = Arc::clone(&job_holder);
        FnDriver::new(move |request, _token| {
            let last = request.messages().last();
            let last_tool = last.and_then(|message| match message.source() {
                MessageSource::Tool { name } => Some(name.clone()),
                _ => None,
            });
            let last_text = last
                .map(|message| {
                    message
                        .content()
                        .iter()
                        .filter_map(ContentBlock::text_content)
                        .collect::<String>()
                })
                .unwrap_or_default();
            if last_text.contains("start bg sub") {
                return tool_events(vec![(
                    "fake_subagent",
                    json!({"description": "bg", "prompt": "child gate work", "background": true}),
                )]);
            }
            if last_tool.as_deref() == Some("fake_subagent") {
                return text_events("parent idle");
            }
            if last_text.contains("wait stopped") {
                let job_id = lock(&job_holder).clone().expect("job id");
                return tool_events(vec![("wait", json!({"job_id": job_id.to_string()}))]);
            }
            if last_text.contains("child gate work") {
                return tool_events(vec![(
                    "fake_gate",
                    json!({"gate_id": "inactive-child-gate"}),
                )]);
            }
            if last_tool.as_deref() == Some("wait") {
                return text_events("wait rejected done");
            }
            if last_text.contains("<subagent") {
                return text_events("saw subagent cancel");
            }
            text_events("unused")
        })
    };
    let (kernel, _now) = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, parent) = setup_thread(&kernel);
    send_text(&kernel, parent.id(), "start bg sub", true);
    wait_until(
        Duration::from_secs(3),
        "background subagent started",
        || {
            kernel
                .thread_history(parent.id())
                .expect("history")
                .iter()
                .any(|message| {
                    message
                        .content()
                        .iter()
                        .any(|block| block.text_content() == Some("parent idle"))
                })
                && kernel
                    .storage()
                    .background_jobs(&agos_storage::BackgroundJobQuery {
                        thread_id: Some(parent.id().clone()),
                        ..Default::default()
                    })
                    .is_ok_and(|jobs| jobs.len() == 1)
        },
    );
    let job = kernel
        .storage()
        .background_jobs(&agos_storage::BackgroundJobQuery {
            thread_id: Some(parent.id().clone()),
            ..Default::default()
        })
        .expect("jobs")
        .into_iter()
        .next()
        .expect("job");
    let job_id = job.job_id.clone();
    let child_id = job.child_thread_id.clone().expect("child id");
    *lock(&job_holder) = Some(job_id.clone());
    wait_until(Duration::from_secs(3), "child gate started", || {
        kernel
            .storage()
            .tool_calls_for_thread(&child_id)
            .expect("calls")
            .iter()
            .any(|call| call.tool_name == "fake_gate")
    });
    kernel.terminate_thread(&child_id).expect("terminate child");
    wait_until(
        Duration::from_secs(3),
        "child terminated and job converged",
        || {
            kernel
                .get_thread(&child_id)
                .ok()
                .flatten()
                .is_some_and(|thread| thread.status() == agos_domain::ThreadStatus::Terminated)
                && kernel
                    .storage()
                    .get_background_job(&job_id)
                    .ok()
                    .flatten()
                    .is_some_and(|job| job.status == agos_domain::JobStatus::Cancelled)
        },
    );
    send_text(&kernel, parent.id(), "wait stopped", true);
    wait_until(Duration::from_secs(3), "wait rejected", || {
        kernel
            .thread_history(parent.id())
            .expect("history")
            .iter()
            .any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| block.text_content() == Some("wait rejected done"))
            })
    });
    let wait_call = kernel
        .storage()
        .tool_calls_for_thread(parent.id())
        .expect("calls")
        .into_iter()
        .find(|call| call.tool_name == "wait")
        .expect("wait call");
    assert_eq!(wait_call.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        wait_call.error().expect("error").expect("some").agos_code,
        "wait_unavailable"
    );
    assert!(
        kernel
            .scheduler_wait_call_ids(parent.id(), &child_id)
            .expect("edge")
            .is_none()
    );
    let events = kernel
        .read_events(&EventQuery {
            thread_id: Some(parent.id().clone()),
            ..EventQuery::default()
        })
        .expect("events");
    assert!(
        events
            .iter()
            .all(|event| !(event.kind == EventKind::JobWaitConsumed
                && event.payload["job_id"] == json!(job_id.to_string())))
    );
}

#[test]
fn m2_startup_recovery_skips_completed_or_terminal_continuations() {
    // INV-PERSIST-3/4: completed continuation (empty message_ids/consumed) and
    // terminal failure continuations produce no restart notice/events on
    // repeated startup recovery, including after projection rebuild.
    let db = TempDb::new("terminal-continuation");
    let path = db.path();
    let (seed, _now) = make_kernel(Storage::open(&path).expect("storage"), QueueDriver::new());
    let bot = seed.create_bot(Some("assistant".to_owned())).expect("bot");
    let thread_one = seed
        .create_thread(bot.id(), Some("one".to_owned()))
        .expect("thread one");
    let thread_two = seed
        .create_thread(bot.id(), Some("two".to_owned()))
        .expect("thread two");
    wait_until(Duration::from_secs(3), "seed threads persisted", || {
        seed.storage()
            .list_all_threads()
            .is_ok_and(|threads| threads.len() == 2)
    });
    let bot_id = bot.id().clone();
    let thread_one_id = thread_one.id().clone();
    let thread_two_id = thread_two.id().clone();
    drop(seed);

    let mut ids = DeterministicIdGenerator::new(1_700_000_040_100);
    let trigger_one = ids.next_message_id();
    let reply_one = ids.next_message_id();
    let turn_one = ids.next_turn_id();
    let trigger_two = ids.next_message_id();
    let reply_two = ids.next_message_id();
    let turn_two = ids.next_turn_id();
    let ts = Timestamp::from_unix_millis(1_700_000_040_000);
    {
        let storage = Storage::open(&path).expect("storage");
        let item_one = item(trigger_one.clone(), "resume work", true);
        seed_inbox_enqueued(
            &storage,
            &bot_id,
            &thread_one_id,
            &item_one,
            item_one.created_at,
        );
        seed_inbox_delivered(&storage, &bot_id, &thread_one_id, &item_one, ts);
        seed_model_requested(
            &storage,
            &bot_id,
            &thread_one_id,
            &turn_one,
            &trigger_one,
            &reply_one,
            &[],
            ts,
        );
        let reply = Message::new(
            reply_one.clone(),
            thread_one_id.clone(),
            MessageSource::Model,
            vec![ContentBlock::text(
                "done",
                Provenance::Model {
                    driver: "mock".to_owned(),
                    model: "script".to_owned(),
                },
            )],
            false,
            "reply-10",
            ts,
        );
        seed_model_responded(
            &storage,
            &bot_id,
            &thread_one_id,
            &turn_one,
            &reply,
            FinishReason::Stop,
            None,
            &[],
            &[],
            ts,
        );

        let item_two = item(trigger_two.clone(), "go two", true);
        seed_inbox_enqueued(
            &storage,
            &bot_id,
            &thread_two_id,
            &item_two,
            item_two.created_at,
        );
        seed_inbox_delivered(&storage, &bot_id, &thread_two_id, &item_two, ts);
        seed_model_requested(
            &storage,
            &bot_id,
            &thread_two_id,
            &turn_two,
            &trigger_two,
            &reply_two,
            &[],
            ts,
        );
        seed_model_failed(
            &storage,
            &bot_id,
            &thread_two_id,
            &turn_two,
            &trigger_two,
            &reply_two,
            &agos_domain::ErrorInfo::non_retryable("model_unavailable", "down"),
            ts,
        );
    }
    let seq_before = Storage::open(&path)
        .expect("storage")
        .last_seq()
        .expect("seq");

    let driver = QueueDriver::new();
    let (clock, _now2) = ManualClock::new(1_700_000_040_500);
    let kernel = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage2"),
            driver.clone(),
            Arc::new(clock),
            Box::new(DeterministicIdGenerator::new(1_700_000_040_500)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report = kernel.recover_startup(10).expect("recover");
    assert!(report.events.is_empty());
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    assert!(driver.requests().is_empty());
    assert_eq!(
        kernel.storage().last_seq().expect("seq after recover"),
        seq_before
    );
    let history_one = kernel.thread_history(&thread_one_id).expect("history one");
    assert_eq!(history_one.len(), 2);
    assert_eq!(history_one[0].id(), &trigger_one);
    assert_eq!(history_one[1].id(), &reply_one);
    let history_two = kernel.thread_history(&thread_two_id).expect("history two");
    assert_eq!(history_two.len(), 1);
    assert_eq!(history_two[0].id(), &trigger_two);
    drop(kernel);

    {
        let storage = Storage::open(&path).expect("storage3");
        storage.rebuild_projections().expect("rebuild");
    }
    let driver_two = QueueDriver::new();
    let (clock_two, _now3) = ManualClock::new(1_700_000_041_000);
    let kernel_two = new_test_kernel(
        KernelConfig::new(
            Storage::open(&path).expect("storage4"),
            driver_two.clone(),
            Arc::new(clock_two),
            Box::new(DeterministicIdGenerator::new(1_700_000_041_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    );
    let report_after_rebuild = kernel_two
        .recover_startup(10)
        .expect("recover after rebuild");
    assert!(report_after_rebuild.events.is_empty());
    assert!(report_after_rebuild.resumed.is_empty());
    assert!(report_after_rebuild.exhausted.is_empty());
    assert!(driver_two.requests().is_empty());
    assert_eq!(
        kernel_two
            .storage()
            .last_seq()
            .expect("seq after rebuild recover"),
        seq_before
    );
    let events = kernel_two
        .read_events(&EventQuery::default())
        .expect("events");
    assert!(
        events
            .iter()
            .all(|event| event.kind != EventKind::TurnResumed)
    );
}
