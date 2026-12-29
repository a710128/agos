//! Integration tests for the M1 single-turn kernel loop.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md,
//! docs/architecture/persistence.md, docs/architecture/models.md,
//! docs/architecture/protocol.md

use agos_domain::{
    Bot, ContentBlock, DeterministicIdGenerator, FinishReason, Message, MessageId, MessageSource,
    Provenance, Thread, ThreadId, Timestamp, TurnId,
};
use agos_kernel::{
    Clock, Kernel, KernelConfig, KernelError, PreRetrievalHook, PreRetrievalSnapshot,
    SendMessageRequest, ThreadTurnEvent, TurnBlockType, TurnEvent, TurnEventListener, TurnFailure,
    WakeOutcome,
};
use agos_model::{
    MockDriver, MockOutcome, MockScript, MockStep, ModelDriver, ModelError, ModelEvent,
    ModelRequest, ModelStream,
};
use agos_storage::{EventKind, EventQuery, Storage};
use serde_json::json;
use std::collections::{BTreeSet, VecDeque};
use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread;
use std::time::Duration;

static NEXT_TEMP_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let unique = format!(
            "agos-kernel-{label}-{}-{}",
            std::process::id(),
            NEXT_TEMP_DIR.fetch_add(1, Ordering::SeqCst)
        );
        let path = std::env::temp_dir().join(unique);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn db_path(&self) -> PathBuf {
        self.path.join("agos.db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct DeterministicClock {
    next_millis: AtomicU64,
}

impl DeterministicClock {
    fn new(start_millis: u64) -> Self {
        Self {
            next_millis: AtomicU64::new(start_millis),
        }
    }
}

impl Clock for DeterministicClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.next_millis.fetch_add(1, Ordering::SeqCst))
    }
}

fn kernel_config(storage: Storage, driver: Arc<dyn ModelDriver>) -> KernelConfig {
    kernel_config_with_seed(storage, driver, 1_700_000_000_000)
}

fn kernel_config_with_seed(
    storage: Storage,
    driver: Arc<dyn ModelDriver>,
    seed_millis: u64,
) -> KernelConfig {
    KernelConfig::new(
        storage,
        driver,
        Arc::new(DeterministicClock::new(seed_millis)),
        Box::new(DeterministicIdGenerator::new(seed_millis)),
    )
}

fn make_kernel(storage: Storage, driver: Arc<dyn ModelDriver>) -> Kernel {
    Kernel::new(kernel_config(storage, driver))
}

fn response_step(text_chunks: &[&str], finish_reason: FinishReason) -> MockStep {
    MockStep::new(MockOutcome::response(
        text_chunks.iter().map(|chunk| (*chunk).to_owned()),
        finish_reason,
    ))
}

fn expect_message_texts(texts: &[&str]) -> agos_model::RequestExpectation {
    agos_model::RequestExpectation::subset(json!({
        "messages": texts
            .iter()
            .map(|text| json!({"content": [{"type": "text", "text": text}]}))
            .collect::<Vec<_>>(),
    }))
}

fn setup_thread(kernel: &Kernel) -> (Bot, Thread) {
    let bot = kernel
        .create_bot(Some("assistant".to_owned()))
        .expect("create bot");
    let thread = kernel
        .create_thread(bot.id(), Some("main".to_owned()))
        .expect("create thread");
    (bot, thread)
}

fn send_text(kernel: &Kernel, thread_id: &ThreadId, text: &str, wake: bool) -> Message {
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
            .with_wake(wake),
        )
        .expect("send message");
    assert!(!outcome.deduplicated);
    outcome.message
}

fn assert_entry_message(entry: &agos_storage::InboxEntry, message: &Message) {
    assert_eq!(entry.item.id, *message.id());
    assert_eq!(entry.item.source, *message.source());
    assert_eq!(entry.item.content, message.content());
    assert_eq!(entry.item.wake, message.wake());
    assert_eq!(entry.item.dedup_key, message.dedup_key());
    assert_eq!(entry.item.created_at, message.created_at());
}

#[derive(Default)]
struct EventCollector {
    events: Mutex<Vec<ThreadTurnEvent>>,
}

impl EventCollector {
    fn attach(kernel: &Kernel) -> Arc<Self> {
        let collector = Arc::new(Self::default());
        kernel.add_turn_listener(collector.clone());
        collector
    }

    fn events(&self) -> Vec<ThreadTurnEvent> {
        lock_ignore_poison(&self.events).clone()
    }
}

impl TurnEventListener for EventCollector {
    fn on_turn_event(&self, event: &ThreadTurnEvent) {
        lock_ignore_poison(&self.events).push(event.clone());
    }
}

fn model_failed_events(kernel: &Kernel, thread_id: &ThreadId) -> Vec<agos_storage::EventEnvelope> {
    kernel
        .read_events(&EventQuery {
            thread_id: Some(thread_id.clone()),
            ..EventQuery::default()
        })
        .expect("read thread events")
        .into_iter()
        .filter(|event| event.kind == EventKind::ModelFailed)
        .collect()
}

fn started_reply_message_id(events: &[ThreadTurnEvent]) -> MessageId {
    match &events.first().expect("turn must emit events").event {
        TurnEvent::Started {
            reply_message_id, ..
        } => reply_message_id.clone(),
        other => panic!("first event must be turn.started, got {other:?}"),
    }
}

fn assert_model_failed_payload(
    event: &agos_storage::EventEnvelope,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    trigger_message_id: &MessageId,
    reply_message_id: &MessageId,
    error: &TurnFailure,
) {
    assert_eq!(event.kind, EventKind::ModelFailed);
    assert_eq!(event.kind.as_str(), "model.failed");
    assert_eq!(event.thread_id.as_ref(), Some(thread_id));
    assert_eq!(
        event.payload,
        json!({
            "turn_id": turn_id.to_string(),
            "trigger_message_id": trigger_message_id.to_string(),
            "reply_message_id": reply_message_id.to_string(),
            "error": {
                "agos_code": error.agos_code,
                "message": error.message,
                "retryable": error.retryable,
            },
        })
    );
}

fn assert_exactly_one_model_failed(
    kernel: &Kernel,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    trigger_message_id: &MessageId,
    reply_message_id: &MessageId,
    error: &TurnFailure,
) -> agos_storage::EventEnvelope {
    let failed = model_failed_events(kernel, thread_id);
    assert_eq!(failed.len(), 1, "expected exactly one model.failed event");
    let event = failed.into_iter().next().expect("one model.failed event");
    assert_model_failed_payload(
        &event,
        thread_id,
        turn_id,
        trigger_message_id,
        reply_message_id,
        error,
    );
    event
}

struct RecordingDriver {
    inner: MockDriver,
    requests: Mutex<Vec<ModelRequest>>,
    hook_log: Option<Arc<Mutex<Vec<&'static str>>>>,
}

impl RecordingDriver {
    fn new(script: MockScript) -> Self {
        Self {
            inner: MockDriver::new(script),
            requests: Mutex::new(Vec::new()),
            hook_log: None,
        }
    }

    fn with_order_log(script: MockScript, log: Arc<Mutex<Vec<&'static str>>>) -> Self {
        Self {
            inner: MockDriver::new(script),
            requests: Mutex::new(Vec::new()),
            hook_log: Some(log),
        }
    }

    fn requests(&self) -> Vec<ModelRequest> {
        lock_ignore_poison(&self.requests).clone()
    }
}

impl ModelDriver for RecordingDriver {
    fn driver_name(&self) -> &str {
        self.inner.driver_name()
    }

    fn model_name(&self) -> &str {
        self.inner.model_name()
    }

    fn stream(&self, request: ModelRequest) -> Result<Box<dyn ModelStream>, ModelError> {
        if let Some(log) = &self.hook_log {
            lock_ignore_poison(log).push("model_call");
        }
        lock_ignore_poison(&self.requests).push(request.clone());
        self.inner.stream(request)
    }
}

struct OrderHook {
    log: Arc<Mutex<Vec<&'static str>>>,
    snapshots: Mutex<Vec<RecordedSnapshot>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedSnapshot {
    thread_id: ThreadId,
    turn_id: TurnId,
    trigger_message_id: MessageId,
    messages: Vec<Message>,
}

impl PreRetrievalHook for OrderHook {
    fn pre_retrieve(&self, snapshot: PreRetrievalSnapshot<'_>) {
        lock_ignore_poison(&self.log).push("pre_retrieval");
        lock_ignore_poison(&self.snapshots).push(RecordedSnapshot {
            thread_id: snapshot.thread_id.clone(),
            turn_id: snapshot.turn_id.clone(),
            trigger_message_id: snapshot.trigger_message_id.clone(),
            messages: snapshot.messages.to_vec(),
        });
    }
}

fn lock_ignore_poison<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct VecStream {
    events: VecDeque<ModelEvent>,
}

impl ModelStream for VecStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop_front()
    }
}

struct EventsDriver {
    streams: Mutex<VecDeque<Vec<ModelEvent>>>,
}

impl EventsDriver {
    fn new(streams: Vec<Vec<ModelEvent>>) -> Self {
        Self {
            streams: Mutex::new(streams.into()),
        }
    }
}

impl ModelDriver for EventsDriver {
    fn driver_name(&self) -> &str {
        "events"
    }

    fn stream(&self, _request: ModelRequest) -> Result<Box<dyn ModelStream>, ModelError> {
        let events = lock_ignore_poison(&self.streams)
            .pop_front()
            .unwrap_or_default();
        Ok(Box::new(VecStream {
            events: events.into(),
        }))
    }
}

/// Validate M1 streaming block semantics (INV-PROTO-6) over a collected event
/// list for a single completed or failed turn.
fn assert_proto_6_stream(event: &[ThreadTurnEvent]) {
    // INV-PROTO-4: turn event seq values are non-decreasing; ephemeral block
    // events reuse the model.requested high-water seq from turn.started, while
    // terminal events carry the later persisted model.responded/model.failed seq.
    assert!(!event.is_empty(), "turn must emit events");
    let ThreadTurnEvent {
        thread_id,
        event_seq: started_seq,
        event: first,
    } = &event[0];
    let started_seq = *started_seq;
    let (started_turn, started_reply) = match first {
        TurnEvent::Started {
            turn_id,
            reply_message_id,
            ..
        } => (turn_id.clone(), reply_message_id.clone()),
        other => panic!("first event must be turn.started, got {other:?}"),
    };
    let mut next_block_index = 0_u32;
    let mut open_block: Option<u32> = None;
    let mut finished = false;
    let mut previous_seq = started_seq;

    for envelope in &event[1..] {
        assert_eq!(&envelope.thread_id, thread_id);
        assert!(
            envelope.event_seq >= previous_seq,
            "turn event seq must be non-decreasing: {} after {previous_seq}",
            envelope.event_seq
        );
        previous_seq = envelope.event_seq;
        match &envelope.event {
            TurnEvent::Started { .. } => {
                panic!("turn.started must not be emitted twice");
            }
            TurnEvent::BlockStarted {
                turn_id,
                reply_message_id,
                block_index,
                block_type,
            } => {
                assert_eq!(
                    envelope.event_seq, started_seq,
                    "ephemeral block.started must reuse the turn start seq"
                );
                assert!(!finished, "block.started after terminal event");
                assert_eq!(turn_id, &started_turn);
                assert_eq!(reply_message_id, &started_reply);
                assert_eq!(*block_type, TurnBlockType::Text);
                assert_eq!(
                    *block_index, next_block_index,
                    "block_index must be 0-based, strictly increasing, and gapless"
                );
                next_block_index += 1;
                open_block = Some(*block_index);
            }
            TurnEvent::TextDelta {
                turn_id,
                reply_message_id,
                block_index,
                ..
            } => {
                assert_eq!(
                    envelope.event_seq, started_seq,
                    "ephemeral text.delta must reuse the turn start seq"
                );
                assert!(!finished, "delta after terminal event");
                assert_eq!(turn_id, &started_turn);
                assert_eq!(reply_message_id, &started_reply);
                assert_eq!(
                    open_block,
                    Some(*block_index),
                    "delta must target an explicitly started, still-open block"
                );
            }
            TurnEvent::Completed {
                turn_id,
                reply_message_id,
                message,
                ..
            } => {
                assert!(
                    envelope.event_seq > started_seq,
                    "turn.completed must carry the later model.responded seq"
                );
                assert!(!finished, "duplicate terminal event");
                assert_eq!(turn_id, &started_turn);
                assert_eq!(reply_message_id, &started_reply);
                assert_eq!(message.id(), reply_message_id);
                finished = true;
                open_block = None;
            }
            TurnEvent::Failed { turn_id, .. } => {
                assert!(
                    envelope.event_seq > started_seq,
                    "turn.failed must carry the later model.failed seq"
                );
                assert!(!finished, "duplicate terminal event");
                assert_eq!(turn_id, &started_turn);
                finished = true;
                open_block = None;
            }
            _ => {}
        }
    }
    assert!(finished, "turn must end with completed or failed");
}

#[test]
fn m1_single_turn_loop_emits_explicit_turn_events_and_commits_step() {
    // INV-THREAD-7: persisted request and reply messages keep message source and
    // per-block provenance.
    // INV-PROTO-6: blocks are explicitly started with gapless 0-based indices and
    // deltas only reference the started open block.
    // INV-PROTO-7: completed finish_reason is the shared closed enum.
    let usage = json!({"input_tokens": 3, "output_tokens": 2});
    let script = MockScript::new(vec![MockStep::new(
        MockOutcome::response(["hel", "lo"], FinishReason::Stop).with_usage(usage.clone()),
    )])
    .with_name("script-1");
    let driver = Arc::new(MockDriver::new(script));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);

    let input = send_text(&kernel, thread.id(), "hello", true);
    assert_eq!(input.dedup_key(), input.id().as_str());
    let outcome = kernel
        .run_wake_turn(thread.id())
        .expect("wake turn succeeds");
    let WakeOutcome::Completed {
        turn_id,
        trigger_message_id,
        reply_message_id,
        message: reply,
        finish_reason,
        usage: completed_usage,
    } = outcome
    else {
        panic!("expected completed turn, got {outcome:?}");
    };

    assert_eq!(driver.consumed_steps(), 1);
    assert_eq!(trigger_message_id, *input.id());
    assert_eq!(finish_reason, FinishReason::Stop);
    assert_eq!(completed_usage, Some(usage.clone()));
    assert_eq!(reply.id(), &reply_message_id);
    assert_eq!(reply.source(), &MessageSource::Model);
    assert!(!reply.wake());
    assert_eq!(reply.dedup_key(), reply_message_id.as_str());
    assert_eq!(reply.content().len(), 1);
    assert_eq!(reply.content()[0].text_content(), Some("hello"));
    assert_eq!(
        reply.content()[0].provenance(),
        &Provenance::Model {
            driver: "mock".to_owned(),
            model: "script-1".to_owned(),
        }
    );

    let events = collector.events();
    assert_proto_6_stream(&events);
    assert_eq!(events.len(), 5);
    match &events[0].event {
        TurnEvent::Started {
            turn_id: event_turn,
            trigger_message_id: event_trigger,
            reply_message_id: event_reply,
        } => {
            assert_eq!(event_turn, &turn_id);
            assert_eq!(event_trigger, input.id());
            assert_eq!(event_reply, &reply_message_id);
        }
        other => panic!("expected turn.started, got {other:?}"),
    }
    assert!(matches!(
        &events[1].event,
        TurnEvent::BlockStarted {
            block_index: 0,
            block_type: TurnBlockType::Text,
            ..
        }
    ));
    assert!(matches!(
        &events[2].event,
        TurnEvent::TextDelta { block_index: 0, delta, .. } if delta == "hel"
    ));
    assert!(matches!(
        &events[3].event,
        TurnEvent::TextDelta { block_index: 0, delta, .. } if delta == "lo"
    ));
    match &events[4].event {
        TurnEvent::Completed {
            turn_id: event_turn,
            reply_message_id: event_reply,
            message: event_message,
            finish_reason: event_reason,
            usage: event_usage,
        } => {
            assert_eq!(event_turn, &turn_id);
            assert_eq!(event_reply, &reply_message_id);
            assert_eq!(event_message, &reply);
            assert_eq!(*event_reason, FinishReason::Stop);
            assert_eq!(event_usage, &Some(usage.clone()));
        }
        other => panic!("expected turn.completed, got {other:?}"),
    }

    let snapshot = kernel
        .thread_snapshot(thread.id())
        .expect("snapshot")
        .expect("thread exists");
    assert_eq!(snapshot.thread.id(), thread.id());
    assert_eq!(snapshot.thread.bot_id(), bot.id());
    assert_eq!(snapshot.messages, vec![input.clone(), reply.clone()]);
    assert_eq!(snapshot.messages[0].source(), input.source());
    assert_eq!(
        snapshot.messages[0].content()[0].provenance(),
        input.content()[0].provenance()
    );
    assert!(
        kernel
            .storage()
            .inbox_pending(thread.id())
            .expect("pending inbox")
            .is_empty()
    );
    let checkpoints = kernel
        .storage()
        .checkpoints(thread.id())
        .expect("checkpoints");
    assert_eq!(checkpoints.len(), 1);
    assert_eq!(checkpoints[0].reply_message_id, reply_message_id);
    assert_eq!(
        checkpoints[0].consumed_message_ids,
        vec![input.id().clone()]
    );

    let trace = kernel
        .storage()
        .model_trace(thread.id())
        .expect("model trace");
    assert_eq!(trace.len(), 2);
    match (&trace[0], &trace[1]) {
        (
            agos_storage::ModelTraceEntry::Request(request),
            agos_storage::ModelTraceEntry::Response(response),
        ) => {
            assert_eq!(request.turn_id, turn_id);
            assert_eq!(request.message_ids, vec![input.id().clone()]);
            assert_eq!(response.turn_id, turn_id);
            assert_eq!(response.reply_message_id, reply_message_id);
            assert_eq!(response.finish_reason, FinishReason::Stop);
            assert_eq!(response.usage, Some(usage));
        }
        other => panic!("unexpected trace: {other:?}"),
    }

    let event_log = kernel
        .read_events(&EventQuery::default())
        .expect("read events");
    let kinds = event_log.iter().map(|event| event.kind).collect::<Vec<_>>();
    assert_eq!(
        kinds,
        vec![
            EventKind::BotCreated,
            EventKind::ThreadCreated,
            EventKind::InboxEnqueued,
            EventKind::InboxDelivered,
            EventKind::ModelRequested,
            EventKind::ModelResponded,
            EventKind::MessageAppended,
            EventKind::StepCheckpointed,
        ]
    );
    assert!(event_log.windows(2).all(|pair| pair[0].seq < pair[1].seq));

    // INV-PERSIST-1: model.requested carries the turn trigger/reply IDs and is
    // persisted before turn.started is emitted with its global seq.
    let request_event = event_log
        .iter()
        .find(|event| event.kind == EventKind::ModelRequested)
        .expect("model.requested");
    assert_eq!(
        request_event.payload,
        json!({
            "turn_id": turn_id.to_string(),
            "trigger_message_id": input.id().to_string(),
            "reply_message_id": reply_message_id.to_string(),
            "message_ids": [input.id().to_string()],
        })
    );
    assert_eq!(events[0].event_seq, request_event.seq);
    for event in &events[1..4] {
        assert_eq!(event.event_seq, request_event.seq);
    }
    let responded_event = event_log
        .iter()
        .find(|event| event.kind == EventKind::ModelResponded)
        .expect("model.responded");
    assert_eq!(
        responded_event.payload["turn_id"].as_str(),
        Some(turn_id.as_str())
    );
    assert_eq!(
        responded_event.payload["reply_message_id"].as_str(),
        Some(reply_message_id.as_str())
    );
    assert_eq!(events[4].event_seq, responded_event.seq);
}

struct CommitObservingListener {
    kernel: Mutex<Weak<Kernel>>,
    observed: AtomicU64,
}

impl TurnEventListener for CommitObservingListener {
    fn on_turn_event(&self, event: &ThreadTurnEvent) {
        let TurnEvent::Completed { message, .. } = &event.event else {
            return;
        };
        let kernel = lock_ignore_poison(&self.kernel)
            .upgrade()
            .expect("kernel alive during turn");
        let snapshot = kernel
            .thread_snapshot(&event.thread_id)
            .expect("snapshot")
            .expect("thread exists");
        assert!(
            snapshot.messages.iter().any(|item| item == message),
            "turn.completed must fire only after the reply Message is committed"
        );
        let checkpoint = kernel
            .storage()
            .latest_checkpoint(&event.thread_id)
            .expect("checkpoint lookup")
            .expect("checkpoint committed before turn.completed");
        assert_eq!(checkpoint.reply_message_id, *message.id());
        self.observed.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn turn_completed_notification_observes_committed_message_and_checkpoint() {
    // INV-PERSIST-1: turn.completed is emitted only after the commit transaction
    // has made the reply Message and Step checkpoint visible.
    let driver = Arc::new(MockDriver::new(MockScript::new(vec![response_step(
        &["done"],
        FinishReason::Stop,
    )])));
    let kernel = Arc::new(make_kernel(
        Storage::open_in_memory().expect("storage"),
        driver,
    ));
    let (_bot, thread) = setup_thread(&kernel);
    let listener = Arc::new(CommitObservingListener {
        kernel: Mutex::new(Weak::new()),
        observed: AtomicU64::new(0),
    });
    *lock_ignore_poison(&listener.kernel) = Arc::downgrade(&kernel);
    kernel.add_turn_listener(listener.clone());

    send_text(&kernel, thread.id(), "hello", true);
    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    assert!(matches!(outcome, WakeOutcome::Completed { .. }));
    assert_eq!(listener.observed.load(Ordering::SeqCst), 1);
}

struct StartedPersistenceObservingListener {
    kernel: Mutex<Weak<Kernel>>,
    observed: AtomicU64,
}

impl TurnEventListener for StartedPersistenceObservingListener {
    fn on_turn_event(&self, event: &ThreadTurnEvent) {
        let TurnEvent::Started {
            turn_id,
            trigger_message_id,
            reply_message_id,
        } = &event.event
        else {
            return;
        };
        let kernel = lock_ignore_poison(&self.kernel)
            .upgrade()
            .expect("kernel alive during turn");
        let persisted = kernel
            .read_events(&EventQuery {
                thread_id: Some(event.thread_id.clone()),
                ..EventQuery::default()
            })
            .expect("read events during turn.started")
            .into_iter()
            .rev()
            .find(|record| record.kind == EventKind::ModelRequested)
            .expect("model.requested must be committed before turn.started");
        assert_eq!(persisted.seq, event.event_seq);
        assert_eq!(
            persisted.payload["turn_id"].as_str(),
            Some(turn_id.as_str())
        );
        assert_eq!(
            persisted.payload["trigger_message_id"].as_str(),
            Some(trigger_message_id.as_str())
        );
        assert_eq!(
            persisted.payload["reply_message_id"].as_str(),
            Some(reply_message_id.as_str())
        );
        let message_ids = persisted.payload["message_ids"]
            .as_array()
            .expect("message_ids array")
            .iter()
            .map(|id| id.as_str().expect("message id string"))
            .collect::<Vec<_>>();
        assert!(
            message_ids.contains(&trigger_message_id.as_str()),
            "model.requested message_ids must include the trigger message"
        );
        self.observed.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn model_requested_is_persisted_before_turn_started_and_batch_selects_actual_trigger() {
    // INV-PERSIST-1: model.requested commits before turn.started becomes visible.
    // INV-PROTO-4: turn.started carries the model.requested global seq and
    // turn.completed carries the later model.responded global seq.
    let driver = Arc::new(MockDriver::new(MockScript::new(vec![response_step(
        &["answer"],
        FinishReason::Stop,
    )])));
    let kernel = Arc::new(make_kernel(
        Storage::open_in_memory().expect("storage"),
        driver,
    ));
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);
    let listener = Arc::new(StartedPersistenceObservingListener {
        kernel: Mutex::new(Weak::new()),
        observed: AtomicU64::new(0),
    });
    *lock_ignore_poison(&listener.kernel) = Arc::downgrade(&kernel);
    kernel.add_turn_listener(listener.clone());

    let before_one = send_text(&kernel, thread.id(), "before-1", false);
    let before_two = send_text(&kernel, thread.id(), "before-2", false);
    let trigger = send_text(&kernel, thread.id(), "trigger", true);
    let after = send_text(&kernel, thread.id(), "after", false);

    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Completed {
        turn_id,
        trigger_message_id,
        reply_message_id,
        ..
    } = outcome
    else {
        panic!("expected completion, got {outcome:?}");
    };
    assert_eq!(trigger_message_id, *trigger.id());
    assert_eq!(listener.observed.load(Ordering::SeqCst), 1);

    let events = collector.events();
    assert_proto_6_stream(&events);
    let request_event = kernel
        .read_events(&EventQuery {
            thread_id: Some(thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("thread events")
        .into_iter()
        .find(|event| event.kind == EventKind::ModelRequested)
        .expect("model.requested");
    assert_eq!(
        request_event.payload,
        json!({
            "turn_id": turn_id.to_string(),
            "trigger_message_id": trigger.id().to_string(),
            "reply_message_id": reply_message_id.to_string(),
            "message_ids": [
                before_one.id().to_string(),
                before_two.id().to_string(),
                trigger.id().to_string(),
            ],
        })
    );
    assert_eq!(events[0].event_seq, request_event.seq);
    let TurnEvent::Started {
        turn_id: started_turn,
        trigger_message_id: started_trigger,
        reply_message_id: started_reply,
    } = &events[0].event
    else {
        panic!("first event must be turn.started");
    };
    assert_eq!(started_turn, &turn_id);
    assert_eq!(started_trigger, trigger.id());
    assert_eq!(started_reply, &reply_message_id);
    let responded_event = kernel
        .read_events(&EventQuery {
            thread_id: Some(thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("thread events")
        .into_iter()
        .find(|event| event.kind == EventKind::ModelResponded)
        .expect("model.responded");
    assert_eq!(
        responded_event.payload["turn_id"].as_str(),
        Some(turn_id.as_str())
    );
    assert_eq!(
        responded_event.payload["reply_message_id"].as_str(),
        Some(reply_message_id.as_str())
    );
    assert_eq!(
        events.last().expect("terminal event").event_seq,
        responded_event.seq
    );
    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending inbox");
    assert_eq!(pending.len(), 1);
    assert_entry_message(&pending[0], &after);
}

struct FailedPersistenceObservingListener {
    kernel: Mutex<Weak<Kernel>>,
    observed: AtomicU64,
}

impl TurnEventListener for FailedPersistenceObservingListener {
    fn on_turn_event(&self, event: &ThreadTurnEvent) {
        let TurnEvent::Failed { turn_id, error } = &event.event else {
            return;
        };
        let kernel = lock_ignore_poison(&self.kernel)
            .upgrade()
            .expect("kernel alive during turn");
        let failed = model_failed_events(&kernel, &event.thread_id);
        let persisted = failed
            .last()
            .expect("model.failed must be committed before turn.failed is emitted");
        assert_eq!(persisted.seq, event.event_seq);
        assert_eq!(
            persisted.payload["turn_id"].as_str(),
            Some(turn_id.as_str())
        );
        assert_eq!(
            persisted.payload["error"]["agos_code"].as_str(),
            Some(error.agos_code.as_str())
        );
        assert_eq!(
            persisted.payload["error"]["message"].as_str(),
            Some(error.message.as_str())
        );
        assert_eq!(
            persisted.payload["error"]["retryable"].as_bool(),
            Some(error.retryable)
        );
        self.observed.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn model_failed_is_persisted_before_turn_failed_notification_and_replay_visible_by_seq() {
    // INV-PERSIST-1: model.failed commits to the event log before turn.failed is
    // emitted to listeners.
    // INV-PERSIST-2: model.failed stays a readable audit event with a global seq
    // usable by after_seq replay without changing projections.
    let script = MockScript::new(vec![MockStep::new(MockOutcome::error(
        "model_unavailable",
        "upstream down",
        true,
    ))]);
    let driver = Arc::new(MockDriver::new(script));
    let kernel = Arc::new(make_kernel(
        Storage::open_in_memory().expect("storage"),
        driver,
    ));
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);
    let listener = Arc::new(FailedPersistenceObservingListener {
        kernel: Mutex::new(Weak::new()),
        observed: AtomicU64::new(0),
    });
    *lock_ignore_poison(&listener.kernel) = Arc::downgrade(&kernel);
    kernel.add_turn_listener(listener.clone());

    let input = send_text(&kernel, thread.id(), "hello", true);
    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Failed {
        turn_id,
        trigger_message_id,
        error,
    } = outcome
    else {
        panic!("expected failed turn, got {outcome:?}");
    };
    assert_eq!(trigger_message_id, *input.id());
    assert_eq!(listener.observed.load(Ordering::SeqCst), 1);

    let events = collector.events();
    assert_proto_6_stream(&events);
    assert_eq!(events.len(), 2);
    let reply_message_id = started_reply_message_id(&events);
    let failed = assert_exactly_one_model_failed(
        &kernel,
        thread.id(),
        &turn_id,
        input.id(),
        &reply_message_id,
        &error,
    );

    let thread_events = kernel
        .read_events(&EventQuery {
            thread_id: Some(thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("thread events");
    let request = thread_events
        .iter()
        .find(|event| event.kind == EventKind::ModelRequested)
        .expect("model.requested");
    assert_eq!(
        failed.seq,
        request.seq + 1,
        "model.failed must directly follow model.requested in the log"
    );
    assert_eq!(
        request.payload,
        json!({
            "turn_id": turn_id.to_string(),
            "trigger_message_id": input.id().to_string(),
            "reply_message_id": reply_message_id.to_string(),
            "message_ids": [input.id().to_string()],
        })
    );
    assert_eq!(events[0].event_seq, request.seq);
    assert_eq!(events[1].event_seq, failed.seq);
    let replay = kernel
        .read_events(&EventQuery {
            thread_id: Some(thread.id().clone()),
            after_seq: Some(request.seq),
            ..EventQuery::default()
        })
        .expect("replay after request seq");
    assert_eq!(replay, vec![failed.clone()]);

    // M2 node 1: inbox.delivered is committed before model.requested, so the
    // input is already visible history while inbox_pending is empty.
    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending inbox");
    assert!(pending.is_empty());
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].id(), input.id());
    assert!(
        kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .is_none()
    );
}

#[test]
fn failed_turn_keeps_multi_message_batch_pending_and_uses_actual_trigger_in_model_failed() {
    // INV-PERSIST-1: a failed model call persists model.failed without changing
    // any projection or consuming inbox messages.
    // INV-PERSIST-3: unconsumed inbox messages remain pending after failure.
    let script = MockScript::new(vec![MockStep::new(MockOutcome::error(
        "model_unavailable",
        "upstream down",
        true,
    ))]);
    let driver = Arc::new(MockDriver::new(script));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);

    let before = send_text(&kernel, thread.id(), "before", false);
    let trigger = send_text(&kernel, thread.id(), "trigger", true);
    let after = send_text(&kernel, thread.id(), "after", false);

    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Failed {
        turn_id,
        trigger_message_id,
        error,
    } = outcome
    else {
        panic!("expected failed turn, got {outcome:?}");
    };
    assert_eq!(trigger_message_id, *trigger.id());

    let events = collector.events();
    assert_proto_6_stream(&events);
    assert_eq!(events.len(), 2);
    let reply_message_id = started_reply_message_id(&events);
    assert_exactly_one_model_failed(
        &kernel,
        thread.id(),
        &turn_id,
        trigger.id(),
        &reply_message_id,
        &error,
    );

    // M2 node 1 delivers the waking batch up to and including the trigger;
    // later wake=false items remain pending for a later boundary.
    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending inbox");
    assert_eq!(
        pending
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect::<Vec<_>>(),
        vec![after.id().clone()]
    );
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(
        history
            .iter()
            .map(|message| message.id().clone())
            .collect::<Vec<_>>(),
        vec![before.id().clone(), trigger.id().clone()]
    );
    assert!(
        kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .is_none()
    );
    assert!(
        kernel
            .storage()
            .get_message(&reply_message_id)
            .expect("reply lookup")
            .is_none(),
        "failed turn must not create a reply Message"
    );
    let trace = kernel
        .storage()
        .model_trace(thread.id())
        .expect("model trace");
    assert_eq!(trace.len(), 1);
    assert!(matches!(
        trace[0],
        agos_storage::ModelTraceEntry::Request(_)
    ));

    let kinds = kernel
        .read_events(&EventQuery {
            thread_id: Some(thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("thread events")
        .iter()
        .map(|event| event.kind)
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        vec![
            EventKind::ThreadCreated,
            EventKind::InboxEnqueued,
            EventKind::InboxEnqueued,
            EventKind::InboxEnqueued,
            EventKind::InboxDelivered,
            EventKind::InboxDelivered,
            EventKind::ModelRequested,
            EventKind::ModelFailed,
        ]
    );
}

#[test]
fn failed_retries_append_new_model_failed_events_then_success_consumes_pending_message() {
    // INV-PERSIST-1: each failed attempt commits its own model.failed before
    // turn.failed; under M2 delivery the failed input is already committed to
    // history and each new send triggers a fresh turn/trigger cycle.
    // INV-PERSIST-3: unconsumed pending inputs remain durable across turns.
    let script = MockScript::new(vec![
        MockStep::new(MockOutcome::error("first_failure", "first boom", true)),
        MockStep::new(MockOutcome::error("second_failure", "second boom", false)),
        response_step(&["recovered"], FinishReason::Stop),
    ]);
    let driver = Arc::new(MockDriver::new(script));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);
    let input = send_text(&kernel, thread.id(), "hello", true);

    let first = kernel.run_wake_turn(thread.id()).expect("first turn");
    let WakeOutcome::Failed {
        turn_id: first_turn,
        trigger_message_id: first_trigger,
        error: first_error,
    } = first
    else {
        panic!("expected first failure, got {first:?}");
    };
    assert_eq!(first_trigger, *input.id());
    let second_input = send_text(&kernel, thread.id(), "hello-2", true);
    let second = kernel.run_wake_turn(thread.id()).expect("second turn");
    let WakeOutcome::Failed {
        turn_id: second_turn,
        trigger_message_id: second_trigger,
        error: second_error,
    } = second
    else {
        panic!("expected second failure, got {second:?}");
    };
    assert_eq!(second_trigger, *second_input.id());
    assert_ne!(second_turn, first_turn);

    let failed_events = model_failed_events(&kernel, thread.id());
    assert_eq!(failed_events.len(), 2);
    assert!(failed_events[0].seq < failed_events[1].seq);
    assert_ne!(
        failed_events[0].payload["turn_id"],
        failed_events[1].payload["turn_id"]
    );
    assert_ne!(
        failed_events[0].payload["reply_message_id"],
        failed_events[1].payload["reply_message_id"]
    );

    let events = collector.events();
    assert_proto_6_stream(&events[..2]);
    let first_reply = started_reply_message_id(&events[..2]);
    assert_model_failed_payload(
        &failed_events[0],
        thread.id(),
        &first_turn,
        input.id(),
        &first_reply,
        &first_error,
    );
    assert_proto_6_stream(&events[2..]);
    let second_reply = started_reply_message_id(&events[2..]);
    assert_model_failed_payload(
        &failed_events[1],
        thread.id(),
        &second_turn,
        second_input.id(),
        &second_reply,
        &second_error,
    );
    assert!(
        kernel
            .storage()
            .inbox_pending(thread.id())
            .expect("pending")
            .is_empty()
    );

    let third_input = send_text(&kernel, thread.id(), "hello-3", true);
    let third = kernel.run_wake_turn(thread.id()).expect("third turn");
    let WakeOutcome::Completed {
        turn_id: third_turn,
        trigger_message_id,
        message: reply,
        ..
    } = third
    else {
        panic!("expected success, got {third:?}");
    };
    assert_ne!(third_turn, first_turn);
    assert_ne!(third_turn, second_turn);
    assert_eq!(trigger_message_id, *third_input.id());
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(
        history
            .iter()
            .map(|message| message.id().clone())
            .collect::<Vec<_>>(),
        vec![
            input.id().clone(),
            second_input.id().clone(),
            third_input.id().clone(),
            reply.id().clone()
        ]
    );
    assert!(
        kernel
            .storage()
            .inbox_pending(thread.id())
            .expect("pending")
            .is_empty()
    );
    let checkpoint = kernel
        .storage()
        .latest_checkpoint(thread.id())
        .expect("checkpoint")
        .expect("checkpoint committed");
    assert_eq!(
        checkpoint.consumed_message_ids,
        vec![third_input.id().clone()]
    );
    assert_eq!(model_failed_events(&kernel, thread.id()).len(), 2);
}

#[test]
fn clean_restart_and_rebuild_preserve_model_failed_events_and_allow_retry() {
    // INV-PERSIST-2: derived views rebuild from a log containing model.failed
    // without changing projections.
    // INV-PERSIST-3: the unconsumed trigger message survives restart and is
    // consumed by the successful retry.
    let temp = TempDir::new("model-failed-restart");
    let db_path = temp.db_path();

    let (bot, thread, input, failed_turn, failed_reply, error, failed_event) = {
        let driver = Arc::new(MockDriver::new(MockScript::new(vec![MockStep::new(
            MockOutcome::error("model_unavailable", "upstream down", true),
        )])));
        let kernel = make_kernel(Storage::open(&db_path).expect("open storage"), driver);
        let (bot, thread) = setup_thread(&kernel);
        let collector = EventCollector::attach(&kernel);
        let input = send_text(&kernel, thread.id(), "retry-me", true);
        let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
        let WakeOutcome::Failed {
            turn_id,
            trigger_message_id,
            error,
        } = outcome
        else {
            panic!("expected failure, got {outcome:?}");
        };
        assert_eq!(trigger_message_id, *input.id());
        let events = collector.events();
        assert_proto_6_stream(&events);
        let reply_message_id = started_reply_message_id(&events);
        let failed_event = assert_exactly_one_model_failed(
            &kernel,
            thread.id(),
            &turn_id,
            input.id(),
            &reply_message_id,
            &error,
        );
        (
            bot,
            thread,
            input,
            turn_id,
            reply_message_id,
            error,
            failed_event,
        )
    };

    let driver = Arc::new(MockDriver::new(
        MockScript::new(vec![
            MockStep::new(MockOutcome::response(["recovered"], FinishReason::Stop))
                .with_expect(expect_message_texts(&["retry-me", "retry-me-2"])),
        ])
        .with_name("script-retry"),
    ));
    let storage = Storage::open(&db_path).expect("reopen storage");
    let kernel = Kernel::new(kernel_config_with_seed(storage, driver, 1_700_000_001_000));
    let report = kernel.rebuild_projections().expect("rebuild projections");
    assert_eq!(
        report.events_replayed,
        kernel.storage().last_seq().expect("last seq")
    );

    let restored_bot = kernel
        .get_bot(bot.id())
        .expect("get bot")
        .expect("bot restored");
    assert_eq!(restored_bot, bot);
    let snapshot = kernel
        .thread_snapshot(thread.id())
        .expect("snapshot")
        .expect("thread restored");
    assert_eq!(snapshot.thread, thread);
    assert_eq!(snapshot.messages.len(), 1);
    assert_eq!(snapshot.messages[0].id(), input.id());

    let replayed_events = kernel
        .read_events(&EventQuery {
            thread_id: Some(thread.id().clone()),
            ..EventQuery::default()
        })
        .expect("read thread events");
    let replayed_failed = replayed_events
        .iter()
        .filter(|event| event.kind == EventKind::ModelFailed)
        .collect::<Vec<_>>();
    assert_eq!(replayed_failed.len(), 1);
    assert_eq!(replayed_failed[0], &failed_event);
    assert_model_failed_payload(
        replayed_failed[0],
        thread.id(),
        &failed_turn,
        input.id(),
        &failed_reply,
        &error,
    );

    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending inbox");
    assert!(pending.is_empty());
    assert!(
        kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .is_none()
    );

    let retry_input = send_text(&kernel, thread.id(), "retry-me-2", true);
    let outcome = kernel.run_wake_turn(thread.id()).expect("retry turn");
    let WakeOutcome::Completed {
        message: reply,
        trigger_message_id,
        ..
    } = outcome
    else {
        panic!("expected retry completion, got {outcome:?}");
    };
    assert_ne!(reply.id(), &failed_reply);
    assert_eq!(trigger_message_id, *retry_input.id());
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(
        history
            .iter()
            .map(|message| message.id().clone())
            .collect::<Vec<_>>(),
        vec![
            input.id().clone(),
            retry_input.id().clone(),
            reply.id().clone()
        ]
    );
    assert!(
        kernel
            .storage()
            .inbox_pending(thread.id())
            .expect("pending")
            .is_empty()
    );
    let checkpoint = kernel
        .storage()
        .latest_checkpoint(thread.id())
        .expect("checkpoint")
        .expect("checkpoint committed");
    assert_eq!(
        checkpoint.consumed_message_ids,
        vec![retry_input.id().clone()]
    );
    assert_eq!(model_failed_events(&kernel, thread.id()).len(), 1);
}

#[test]
fn inv_thread_3_wake_false_only_enqueues_without_model_call() {
    // INV-THREAD-3: non-waking messages enter the durable inbox but never
    // trigger a model call solely because they were enqueued.
    let driver = Arc::new(MockDriver::new(MockScript::new(vec![response_step(
        &["unused"],
        FinishReason::Stop,
    )])));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);

    let pending = send_text(&kernel, thread.id(), "later", false);
    let outcome = kernel.run_wake_turn(thread.id()).expect("idle wake");
    assert_eq!(outcome, WakeOutcome::Idle);
    assert_eq!(driver.consumed_steps(), 0);
    assert!(collector.events().is_empty());
    assert!(
        kernel
            .thread_history(thread.id())
            .expect("history")
            .is_empty()
    );
    let inbox = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending");
    assert_eq!(inbox.len(), 1);
    assert_entry_message(&inbox[0], &pending);
    assert!(!inbox[0].item.wake);
    let events = kernel.read_events(&EventQuery::default()).expect("events");
    assert!(
        events
            .iter()
            .all(|event| event.kind != EventKind::ModelRequested)
    );
}

#[test]
fn inv_thread_8_wake_batch_is_independent_ordered_and_history_prefix_stays_stable() {
    // INV-THREAD-8: committed canonical history is append-only and each later
    // model request keeps the committed prefix byte/value stable.
    // INV-THREAD-7: independent canonical messages retain their source and block
    // provenance in the model request and committed history.
    // INV-THREAD-1: the kernel and model boundary only pass canonical Agos
    // Message/ContentBlock values, never provider protocol formats.
    let script = MockScript::new(vec![
        MockStep::new(MockOutcome::response(["reply-1"], FinishReason::Stop))
            .with_expect(expect_message_texts(&["before-1", "before-2", "trigger"])),
        MockStep::new(MockOutcome::response(["reply-2"], FinishReason::Stop)).with_expect(
            expect_message_texts(&[
                "before-1",
                "before-2",
                "trigger",
                "reply-1",
                "after-trigger",
                "second-trigger",
            ]),
        ),
    ])
    .with_name("script-1");
    let driver = Arc::new(RecordingDriver::new(script));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);

    let before_one = send_text(&kernel, thread.id(), "before-1", false);
    let before_two = send_text(&kernel, thread.id(), "before-2", false);
    let trigger_one = send_text(&kernel, thread.id(), "trigger", true);
    let after_trigger = send_text(&kernel, thread.id(), "after-trigger", false);

    let first = kernel.run_wake_turn(thread.id()).expect("first turn");
    let WakeOutcome::Completed {
        trigger_message_id: first_trigger,
        message: reply_one,
        ..
    } = first
    else {
        panic!("expected first turn completion");
    };
    assert_eq!(first_trigger, *trigger_one.id());

    let requests = driver.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].messages(),
        &[before_one.clone(), before_two.clone(), trigger_one.clone()]
    );
    assert!(requests[0].tools().is_empty());
    assert!(requests[0].options().is_empty());
    for message in requests[0].messages() {
        assert_eq!(message.source(), before_one.source());
        assert_eq!(
            message.content()[0].provenance(),
            before_one.content()[0].provenance()
        );
    }

    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending after first turn");
    assert_eq!(pending.len(), 1);
    assert_entry_message(&pending[0], &after_trigger);

    let second_trigger = send_text(&kernel, thread.id(), "second-trigger", true);
    let second = kernel.run_wake_turn(thread.id()).expect("second turn");
    let WakeOutcome::Completed {
        trigger_message_id: second_trigger_id,
        message: reply_two,
        ..
    } = second
    else {
        panic!("expected second turn completion");
    };
    assert_eq!(second_trigger_id, *second_trigger.id());

    let requests = driver.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].messages(),
        &[
            before_one.clone(),
            before_two.clone(),
            trigger_one.clone(),
            reply_one.clone(),
            after_trigger.clone(),
            second_trigger.clone(),
        ]
    );
    // The committed history prefix from the first turn stays stable.
    assert_eq!(
        &requests[1].messages()[..requests[0].messages().len()],
        requests[0].messages()
    );

    let snapshot = kernel
        .thread_snapshot(thread.id())
        .expect("snapshot")
        .expect("thread");
    let history_ids = snapshot
        .messages
        .iter()
        .map(|message| message.id().clone())
        .collect::<Vec<_>>();
    assert_eq!(
        history_ids,
        vec![
            before_one.id().clone(),
            before_two.id().clone(),
            trigger_one.id().clone(),
            reply_one.id().clone(),
            after_trigger.id().clone(),
            second_trigger.id().clone(),
            reply_two.id().clone(),
        ]
    );
    assert_eq!(
        &snapshot.messages[..4],
        &[
            before_one.clone(),
            before_two.clone(),
            trigger_one.clone(),
            reply_one.clone()
        ]
    );
    assert!(snapshot.messages[4].source() == before_one.source());
    assert!(
        kernel
            .storage()
            .inbox_pending(thread.id())
            .expect("pending")
            .is_empty()
    );
}

#[test]
fn inv_thread_7_message_source_and_block_provenance_round_trip_through_model_request() {
    // INV-THREAD-7: every content block keeps provenance and every Message keeps
    // source across inbox, model request, history, and reply.
    let driver = Arc::new(RecordingDriver::new(
        MockScript::new(vec![response_step(&["answer"], FinishReason::Stop)])
            .with_name("script-source"),
    ));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    let source = MessageSource::Client {
        client_id: "client-a".to_owned(),
    };
    let content = vec![
        ContentBlock::text(
            "first",
            Provenance::Client {
                client_id: "client-a".to_owned(),
            },
        ),
        ContentBlock::text("second", Provenance::System),
    ];
    let sent = kernel
        .send_message(
            SendMessageRequest::new(thread.id().clone(), source.clone(), content.clone())
                .with_wake(true),
        )
        .expect("send")
        .message;
    assert_eq!(sent.source(), &source);
    assert_eq!(sent.content(), content.as_slice());

    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Completed { message: reply, .. } = outcome else {
        panic!("expected completion");
    };
    let requests = driver.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].messages(), std::slice::from_ref(&sent));
    assert_eq!(requests[0].messages()[0].source(), &source);
    assert_eq!(requests[0].messages()[0].content(), content.as_slice());

    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history, vec![sent, reply.clone()]);
    assert_eq!(history[0].source(), &source);
    assert_eq!(history[0].content(), content.as_slice());
    assert_eq!(reply.source(), &MessageSource::Model);
    assert_eq!(
        reply.content()[0].provenance(),
        &Provenance::Model {
            driver: "mock".to_owned(),
            model: "script-source".to_owned(),
        }
    );
}

#[test]
fn pre_retrieval_hook_is_replaceable_and_runs_before_model_call_without_appending_blocks() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let script =
        MockScript::new(vec![response_step(&["ok"], FinishReason::Stop)]).with_name("script-1");
    let hook = Arc::new(OrderHook {
        log: log.clone(),
        snapshots: Mutex::new(Vec::new()),
    });
    let driver = Arc::new(RecordingDriver::with_order_log(script, log.clone()));
    let config = kernel_config(Storage::open_in_memory().expect("storage"), driver.clone())
        .with_pre_retrieval(hook.clone());
    let kernel = Kernel::new(config);
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);

    let input = send_text(&kernel, thread.id(), "hello", true);
    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Completed {
        turn_id,
        trigger_message_id,
        ..
    } = outcome
    else {
        panic!("expected completion");
    };

    assert_eq!(
        *lock_ignore_poison(&log),
        vec!["pre_retrieval", "model_call"]
    );
    let snapshots = lock_ignore_poison(&hook.snapshots).clone();
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0].thread_id, *thread.id());
    assert_eq!(snapshots[0].turn_id, turn_id);
    assert_eq!(snapshots[0].trigger_message_id, trigger_message_id);
    assert_eq!(snapshots[0].messages, vec![input.clone()]);
    let requests = driver.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].messages(), snapshots[0].messages.as_slice());
    // M1 does not append a memory_context block or hidden system content.
    assert_eq!(requests[0].messages(), &[input]);
    assert!(requests[0].tools().is_empty());
    let events = collector.events();
    assert_proto_6_stream(&events);
}

#[test]
fn inv_proto_7_valid_content_filter_error_and_unknown_finish_reasons_complete() {
    // INV-PROTO-7 / ADR-0011: a valid model response always produces
    // turn.completed even when finish_reason is content_filter/error/unknown;
    // finish_reason stays within the closed six-value enum.
    let all_reasons = [
        FinishReason::Stop,
        FinishReason::Length,
        FinishReason::ToolCalls,
        FinishReason::ContentFilter,
        FinishReason::Error,
        FinishReason::Unknown,
    ];
    for reason in all_reasons {
        let script = MockScript::new(vec![response_step(&["x"], reason)]).with_name("script-1");
        let driver = Arc::new(MockDriver::new(script));
        let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver);
        let (_bot, thread) = setup_thread(&kernel);
        let collector = EventCollector::attach(&kernel);
        send_text(&kernel, thread.id(), "finish", true);
        let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
        let WakeOutcome::Completed {
            finish_reason,
            message: reply,
            ..
        } = outcome
        else {
            panic!("finish_reason {reason} must complete, got {outcome:?}");
        };
        assert_eq!(finish_reason, reason);
        assert_eq!(reply.content()[0].text_content(), Some("x"));
        let events = collector.events();
        assert_proto_6_stream(&events);
        assert!(
            events
                .iter()
                .any(|event| matches!(&event.event, TurnEvent::Completed { finish_reason: emitted, .. } if *emitted == reason))
        );
        assert!(
            events
                .iter()
                .all(|event| !matches!(&event.event, TurnEvent::Failed { .. }))
        );
        let checkpoint = kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .expect("checkpoint committed");
        assert_eq!(checkpoint.reply_message_id, *reply.id());
    }
}

#[test]
fn model_driver_failure_emits_turn_failed_and_keeps_inbox_unconsumed_until_commit() {
    // INV-PERSIST-1: consumption acknowledgement is recorded only in the Step
    // commit transaction after a valid response is committed.
    let script = MockScript::new(vec![
        MockStep::new(MockOutcome::error(
            "model_unavailable",
            "upstream down",
            true,
        )),
        response_step(&["recovered"], FinishReason::Stop),
    ])
    .with_name("script-1");
    let driver = Arc::new(MockDriver::new(script));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);

    let input = send_text(&kernel, thread.id(), "hello", true);
    let first = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Failed {
        turn_id,
        trigger_message_id,
        error,
    } = first
    else {
        panic!("expected failed turn, got {first:?}");
    };
    assert_eq!(trigger_message_id, *input.id());
    assert_eq!(error.agos_code, "model_unavailable");
    assert_eq!(error.message, "upstream down");
    assert!(!error.retryable);
    let events = collector.events();
    assert_proto_6_stream(&events);
    assert_eq!(events.len(), 2);
    assert!(matches!(
        &events[1].event,
        TurnEvent::Failed { turn_id: event_turn, error: event_error }
            if event_turn == &turn_id && event_error == &error
    ));
    let reply_message_id = started_reply_message_id(&events);
    assert_exactly_one_model_failed(
        &kernel,
        thread.id(),
        &turn_id,
        input.id(),
        &reply_message_id,
        &error,
    );

    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending");
    assert!(pending.is_empty());
    assert_eq!(
        kernel.thread_history(thread.id()).expect("history").len(),
        1
    );
    assert!(
        kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .is_none()
    );
    let events_log = kernel.read_events(&EventQuery::default()).expect("log");
    let kinds = events_log
        .iter()
        .map(|event| event.kind)
        .collect::<Vec<_>>();
    assert!(kinds.contains(&EventKind::ModelRequested));
    assert!(kinds.contains(&EventKind::ModelFailed));
    assert!(!kinds.contains(&EventKind::ModelResponded));
    assert!(!kinds.contains(&EventKind::MessageAppended));
    assert!(!kinds.contains(&EventKind::StepCheckpointed));

    // A new waking send starts a fresh turn; the failed input remains in history.
    let retry_input = send_text(&kernel, thread.id(), "hello-2", true);
    let second = kernel.run_wake_turn(thread.id()).expect("retry turn");
    let WakeOutcome::Completed {
        turn_id: retry_turn,
        message: reply,
        ..
    } = second
    else {
        panic!("expected retry completion, got {second:?}");
    };
    assert_ne!(retry_turn, turn_id);
    assert_ne!(reply.id(), input.id());
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(
        history
            .iter()
            .map(|message| message.id().clone())
            .collect::<Vec<_>>(),
        vec![
            input.id().clone(),
            retry_input.id().clone(),
            reply.id().clone()
        ]
    );
    assert!(
        kernel
            .storage()
            .inbox_pending(thread.id())
            .expect("pending")
            .is_empty()
    );
    assert!(
        kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .is_some()
    );
}

#[test]
fn hard_driver_error_becomes_turn_failed_with_driver_code_and_unclassified_retryable_false() {
    let script = MockScript::new(Vec::new());
    let driver = Arc::new(MockDriver::new(script));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);
    let input = send_text(&kernel, thread.id(), "hello", true);

    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Failed {
        turn_id,
        trigger_message_id,
        error,
    } = outcome
    else {
        panic!("expected failure, got {outcome:?}");
    };
    assert_eq!(trigger_message_id, *input.id());
    assert_eq!(error.agos_code, "driver");
    assert!(!error.retryable);
    assert!(error.message.contains("exhausted"), "{}", error.message);
    let events = collector.events();
    assert_proto_6_stream(&events);
    assert!(matches!(
        events.last().map(|event| &event.event),
        Some(TurnEvent::Failed { .. })
    ));
    let reply_message_id = started_reply_message_id(&events);
    assert_exactly_one_model_failed(
        &kernel,
        thread.id(),
        &turn_id,
        input.id(),
        &reply_message_id,
        &error,
    );
}

#[test]
fn cancelled_model_error_maps_to_turn_failed_cancelled() {
    // INV-PERSIST-1: a cancelled model request has no valid completion, commits
    // no Step events, and leaves inbox consumption unacknowledged.
    let driver = Arc::new(EventsDriver::new(vec![vec![ModelEvent::Error(
        ModelError::cancelled(),
    )]]));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);
    let input = send_text(&kernel, thread.id(), "hello", true);

    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Failed {
        turn_id,
        trigger_message_id,
        error,
    } = outcome
    else {
        panic!("expected failure, got {outcome:?}");
    };
    assert_eq!(trigger_message_id, *input.id());
    assert_eq!(error.agos_code, "cancelled");
    assert_eq!(error.message, "model request cancelled");
    assert!(!error.retryable);

    let events = collector.events();
    assert_proto_6_stream(&events);
    assert_eq!(events.len(), 2);
    assert!(matches!(
        &events[1].event,
        TurnEvent::Failed {
            turn_id: event_turn,
            error: event_error
        } if event_turn == &turn_id && event_error == &error
    ));
    let reply_message_id = started_reply_message_id(&events);
    assert_exactly_one_model_failed(
        &kernel,
        thread.id(),
        &turn_id,
        input.id(),
        &reply_message_id,
        &error,
    );
    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending inbox");
    assert!(pending.is_empty());
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].id(), input.id());
    assert!(
        kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .is_none()
    );
}

#[test]
fn unclassified_failed_model_error_defaults_retryable_to_false() {
    // INV-PERSIST-1: an error outcome with no valid completion does not commit
    // a Step or consume the pending trigger.
    let driver = Arc::new(EventsDriver::new(vec![vec![ModelEvent::Error(
        ModelError::failed("boom"),
    )]]));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);
    let input = send_text(&kernel, thread.id(), "hello", true);

    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Failed {
        turn_id,
        trigger_message_id,
        error,
    } = outcome
    else {
        panic!("expected failure, got {outcome:?}");
    };
    assert_eq!(trigger_message_id, *input.id());
    assert_eq!(error.agos_code, "failed");
    assert_eq!(error.message, "boom");
    assert!(!error.retryable);
    let events = collector.events();
    assert_proto_6_stream(&events);
    assert!(matches!(
        events.last().map(|event| &event.event),
        Some(TurnEvent::Failed { .. })
    ));
    let reply_message_id = started_reply_message_id(&events);
    assert_exactly_one_model_failed(
        &kernel,
        thread.id(),
        &turn_id,
        input.id(),
        &reply_message_id,
        &error,
    );
    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending inbox");
    assert!(pending.is_empty());
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].id(), input.id());
}

#[test]
fn stream_without_terminal_event_becomes_turn_failed() {
    // INV-PERSIST-1: an incomplete stream without a terminal event is a failed
    // model call and commits no Step or inbox consumption.
    let driver = Arc::new(EventsDriver::new(vec![Vec::new()]));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);
    let input = send_text(&kernel, thread.id(), "hello", true);

    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Failed {
        turn_id,
        trigger_message_id,
        error,
    } = outcome
    else {
        panic!("expected failure, got {outcome:?}");
    };
    assert_eq!(trigger_message_id, *input.id());
    assert_eq!(error.agos_code, "failed");
    assert!(error.message.contains("terminal"), "{}", error.message);
    assert!(!error.retryable);
    let events = collector.events();
    assert_proto_6_stream(&events);
    assert_eq!(events.len(), 2);
    assert!(matches!(
        events.last().map(|event| &event.event),
        Some(TurnEvent::Failed { .. })
    ));
    let reply_message_id = started_reply_message_id(&events);
    assert_exactly_one_model_failed(
        &kernel,
        thread.id(),
        &turn_id,
        input.id(),
        &reply_message_id,
        &error,
    );
    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending inbox");
    assert!(pending.is_empty());
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].id(), input.id());
    assert!(
        kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .is_none()
    );
}

#[test]
fn text_delta_then_midstream_error_becomes_turn_failed_without_committing_reply() {
    // INV-PROTO-6: partial text deltas only reference the explicitly started open
    // block and the turn still ends with turn.failed when no valid completion
    // arrives.
    // INV-PERSIST-1: a partial stream failure commits no reply, checkpoint, or
    // inbox consumption.
    let driver = Arc::new(EventsDriver::new(vec![vec![
        ModelEvent::TextDelta {
            delta: "par".to_owned(),
        },
        ModelEvent::Error(ModelError::failed("stream broke")),
    ]]));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);
    let input = send_text(&kernel, thread.id(), "hello", true);

    let outcome = kernel.run_wake_turn(thread.id()).expect("turn");
    let WakeOutcome::Failed {
        turn_id,
        trigger_message_id,
        error,
    } = outcome
    else {
        panic!("expected failure, got {outcome:?}");
    };
    assert_eq!(trigger_message_id, *input.id());
    assert_eq!(error.agos_code, "failed");
    assert_eq!(error.message, "stream broke");
    assert!(!error.retryable);

    let events = collector.events();
    assert_proto_6_stream(&events);
    assert_eq!(events.len(), 4);
    assert!(matches!(
        &events[1].event,
        TurnEvent::BlockStarted {
            block_index: 0,
            block_type: TurnBlockType::Text,
            ..
        }
    ));
    assert!(matches!(
        &events[2].event,
        TurnEvent::TextDelta { block_index: 0, delta, .. } if delta == "par"
    ));
    assert!(matches!(&events[3].event, TurnEvent::Failed { .. }));
    let reply_message_id = started_reply_message_id(&events);
    let failed_event = assert_exactly_one_model_failed(
        &kernel,
        thread.id(),
        &turn_id,
        input.id(),
        &reply_message_id,
        &error,
    );

    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending inbox");
    assert!(pending.is_empty());
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].id(), input.id());
    assert!(
        kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .is_none()
    );
    let event_log = kernel.read_events(&EventQuery::default()).expect("events");
    let kinds = event_log.iter().map(|event| event.kind).collect::<Vec<_>>();
    let request = event_log
        .iter()
        .find(|event| event.kind == EventKind::ModelRequested)
        .expect("model.requested");
    assert_eq!(failed_event.seq, request.seq + 1);
    assert_eq!(events[0].event_seq, request.seq);
    assert_eq!(events[1].event_seq, request.seq);
    assert_eq!(events[2].event_seq, request.seq);
    assert_eq!(events[3].event_seq, failed_event.seq);
    assert!(kinds.contains(&EventKind::ModelRequested));
    assert!(kinds.contains(&EventKind::ModelFailed));
    assert!(!kinds.contains(&EventKind::ModelResponded));
    assert!(!kinds.contains(&EventKind::MessageAppended));
    assert!(!kinds.contains(&EventKind::StepCheckpointed));
}

struct PanicOnceDriver {
    calls: AtomicUsize,
}

impl ModelDriver for PanicOnceDriver {
    fn driver_name(&self) -> &str {
        "panic-once"
    }

    fn stream(&self, _request: ModelRequest) -> Result<Box<dyn ModelStream>, ModelError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            panic!("intentional model driver panic");
        }
        Ok(Box::new(VecStream {
            events: VecDeque::from([
                ModelEvent::TextDelta {
                    delta: "ok".to_owned(),
                },
                ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                },
            ]),
        }))
    }
}

#[test]
fn panic_in_model_driver_releases_single_flight_guard() {
    // INV-KERNEL-5: a panic while holding the single-flight guard unwinds and
    // releases it, so later model requests proceed without oversubscription.
    // INV-PERSIST-1: panic is not handled as a model failure and writes no
    // model.failed event or unpersisted turn.failed notification.
    let driver = Arc::new(PanicOnceDriver {
        calls: AtomicUsize::new(0),
    });
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver.clone());
    let (bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);
    let input = send_text(&kernel, thread.id(), "hello", true);

    let panicked = catch_unwind(AssertUnwindSafe(|| kernel.run_wake_turn(thread.id())));
    assert!(panicked.is_err());
    assert_eq!(driver.calls.load(Ordering::SeqCst), 1);
    let events_after_panic = collector.events();
    assert_eq!(events_after_panic.len(), 1);
    assert!(matches!(
        &events_after_panic[0].event,
        TurnEvent::Started { .. }
    ));
    let log_after_panic = kernel
        .read_events(&EventQuery::default())
        .expect("events after panic");
    let request_after_panic = log_after_panic
        .iter()
        .find(|event| event.kind == EventKind::ModelRequested)
        .expect("model.requested persisted before panic");
    assert_eq!(events_after_panic[0].event_seq, request_after_panic.seq);
    assert!(
        log_after_panic
            .iter()
            .all(|event| event.kind != EventKind::ModelFailed),
        "panicking driver must not write model.failed"
    );
    let pending = kernel
        .storage()
        .inbox_pending(thread.id())
        .expect("pending inbox");
    assert!(pending.is_empty());
    assert!(
        kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .is_none()
    );
    let original_history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(original_history.len(), 1);
    assert_eq!(original_history[0].id(), input.id());

    // The single-flight guard is kernel-wide: a different Thread can proceed
    // after the panic without touching the abandoned open turn on `thread`.
    let other_thread = kernel
        .create_thread(bot.id(), Some("other".to_owned()))
        .expect("second thread");
    let retry_input = send_text(&kernel, other_thread.id(), "hello-2", true);
    let retry = kernel
        .run_wake_turn(other_thread.id())
        .expect("single-flight guard released after panic");
    let WakeOutcome::Completed { message: reply, .. } = retry else {
        panic!("expected completed retry, got {retry:?}");
    };
    assert_eq!(driver.calls.load(Ordering::SeqCst), 2);
    assert!(
        kernel
            .read_events(&EventQuery::default())
            .expect("events after retry")
            .iter()
            .all(|event| event.kind != EventKind::ModelFailed)
    );
    let history = kernel.thread_history(other_thread.id()).expect("history");
    assert_eq!(
        history
            .iter()
            .map(|message| message.id().clone())
            .collect::<Vec<_>>(),
        vec![retry_input.id().clone(), reply.id().clone()]
    );
    assert!(
        kernel
            .storage()
            .inbox_pending(other_thread.id())
            .expect("pending inbox")
            .is_empty()
    );
    assert!(
        kernel
            .storage()
            .latest_checkpoint(other_thread.id())
            .expect("checkpoint")
            .is_some()
    );
}

struct Gate {
    state: Mutex<GateState>,
    cv: Condvar,
}

struct GateState {
    entered: bool,
    released: bool,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState {
                entered: false,
                released: false,
            }),
            cv: Condvar::new(),
        })
    }

    fn wait_entered(&self) {
        let mut state = lock_ignore_poison(&self.state);
        while !state.entered {
            state = self.cv.wait(state).expect("wait entered");
        }
    }

    fn release(&self) {
        let mut state = lock_ignore_poison(&self.state);
        state.released = true;
        self.cv.notify_all();
    }
}

struct BlockingDriver {
    inner: MockDriver,
    gate: Arc<Gate>,
}

impl ModelDriver for BlockingDriver {
    fn driver_name(&self) -> &str {
        self.inner.driver_name()
    }

    fn model_name(&self) -> &str {
        self.inner.model_name()
    }

    fn stream(&self, request: ModelRequest) -> Result<Box<dyn ModelStream>, ModelError> {
        {
            let mut state = lock_ignore_poison(&self.gate.state);
            state.entered = true;
            self.gate.cv.notify_all();
            while !state.released {
                state = self.gate.cv.wait(state).expect("wait release");
            }
        }
        self.inner.stream(request)
    }
}

#[test]
fn step_commit_and_inbox_consumption_are_atomic_after_model_response() {
    // INV-PERSIST-1: persistent changes become visible only after events commit;
    // inbox consumption is acknowledged only in the Step commit transaction.
    let gate = Gate::new();
    let driver = Arc::new(BlockingDriver {
        inner: MockDriver::new(
            MockScript::new(vec![response_step(&["reply"], FinishReason::Stop)])
                .with_name("script-1"),
        ),
        gate: gate.clone(),
    });
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), driver);
    let (_bot, thread) = setup_thread(&kernel);
    let collector = EventCollector::attach(&kernel);
    let input = send_text(&kernel, thread.id(), "hello", true);

    let outcome = thread::scope(|scope| {
        let handle = scope.spawn(|| kernel.run_wake_turn(thread.id()));
        gate.wait_entered();

        let pending = kernel
            .storage()
            .inbox_pending(thread.id())
            .expect("pending during model call");
        assert!(pending.is_empty());
        let history_during = kernel
            .thread_history(thread.id())
            .expect("history during model call");
        assert_eq!(history_during.len(), 1);
        assert_eq!(history_during[0].id(), input.id());
        assert!(
            kernel
                .storage()
                .latest_checkpoint(thread.id())
                .expect("checkpoint during model call")
                .is_none()
        );
        let during_kinds = kernel
            .read_events(&EventQuery::default())
            .expect("events during call")
            .iter()
            .map(|event| event.kind)
            .collect::<Vec<_>>();
        assert!(during_kinds.contains(&EventKind::ModelRequested));
        assert!(!during_kinds.contains(&EventKind::ModelResponded));
        assert!(!during_kinds.contains(&EventKind::MessageAppended));
        assert!(!during_kinds.contains(&EventKind::StepCheckpointed));
        let during_events = collector.events();
        assert_eq!(during_events.len(), 1);
        assert!(matches!(&during_events[0].event, TurnEvent::Started { .. }));

        gate.release();
        handle.join().expect("join wake").expect("turn succeeds")
    });

    let WakeOutcome::Completed { message: reply, .. } = outcome else {
        panic!("expected completion");
    };
    assert!(
        kernel
            .storage()
            .inbox_pending(thread.id())
            .expect("pending after commit")
            .is_empty()
    );
    let history = kernel.thread_history(thread.id()).expect("history");
    assert_eq!(history, vec![input.clone(), reply.clone()]);
    let events_log = kernel.read_events(&EventQuery::default()).expect("events");
    let request_seq = events_log
        .iter()
        .find(|event| event.kind == EventKind::ModelRequested)
        .expect("model.requested")
        .seq;
    let committed = events_log
        .iter()
        .filter(|event| {
            matches!(
                event.kind,
                EventKind::MessageAppended
                    | EventKind::ModelResponded
                    | EventKind::StepCheckpointed
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(committed.len(), 3);
    assert!(request_seq < committed[0].seq);
    let kinds = committed.iter().map(|event| event.kind).collect::<Vec<_>>();
    assert_eq!(
        kinds,
        vec![
            EventKind::ModelResponded,
            EventKind::MessageAppended,
            EventKind::StepCheckpointed,
        ]
    );
    let commit_timestamp = committed[0].created_at;
    assert!(
        committed
            .iter()
            .all(|event| event.created_at == commit_timestamp),
        "Step events are committed with one shared timestamp"
    );
    assert!(
        events_log
            .iter()
            .find(|event| event.kind == EventKind::ModelRequested)
            .expect("request")
            .created_at
            < commit_timestamp
    );
}

struct ProbeState {
    calls: usize,
    active: usize,
    max_active: usize,
    first_entered: bool,
    release_first: bool,
    first_event_entered: bool,
    release_first_event: bool,
}

struct ProbeDriver {
    inner: MockDriver,
    state: Arc<(Mutex<ProbeState>, Condvar)>,
}

impl ProbeDriver {
    fn new(inner: MockDriver) -> Self {
        Self {
            inner,
            state: Arc::new((
                Mutex::new(ProbeState {
                    calls: 0,
                    active: 0,
                    max_active: 0,
                    first_entered: false,
                    release_first: false,
                    first_event_entered: false,
                    release_first_event: false,
                }),
                Condvar::new(),
            )),
        }
    }

    fn wait_first_entered(&self) {
        let (lock, cv) = &*self.state;
        let mut state = lock_ignore_poison(lock);
        while !state.first_entered {
            state = cv.wait(state).expect("wait first entered");
        }
    }

    fn release_first(&self) {
        let (lock, cv) = &*self.state;
        let mut state = lock_ignore_poison(lock);
        state.release_first = true;
        cv.notify_all();
    }

    fn wait_first_event_entered(&self) {
        let (lock, cv) = &*self.state;
        let mut state = lock_ignore_poison(lock);
        while !state.first_event_entered {
            state = cv.wait(state).expect("wait first event entered");
        }
    }

    fn release_first_event(&self) {
        let (lock, cv) = &*self.state;
        let mut state = lock_ignore_poison(lock);
        state.release_first_event = true;
        cv.notify_all();
    }

    fn finish_call(&self) {
        let (lock, cv) = &*self.state;
        let mut state = lock_ignore_poison(lock);
        state.active -= 1;
        cv.notify_all();
    }

    fn max_active(&self) -> usize {
        lock_ignore_poison(&self.state.0).max_active
    }

    fn calls(&self) -> usize {
        lock_ignore_poison(&self.state.0).calls
    }
}

struct ProbeStream {
    inner: Box<dyn ModelStream>,
    state: Arc<(Mutex<ProbeState>, Condvar)>,
    call_index: usize,
    event_gate_waited: bool,
    finished: bool,
}

impl ProbeStream {
    fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        let (lock, cv) = &*self.state;
        let mut state = lock_ignore_poison(lock);
        state.active -= 1;
        cv.notify_all();
    }
}

impl ModelStream for ProbeStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        if self.finished {
            return None;
        }
        if self.call_index == 0 && !self.event_gate_waited {
            self.event_gate_waited = true;
            let (lock, cv) = &*self.state;
            let mut state = lock_ignore_poison(lock);
            state.first_event_entered = true;
            cv.notify_all();
            while !state.release_first_event {
                state = cv.wait(state).expect("wait release first event");
            }
        }
        let event = self.inner.next_event();
        let terminal = match &event {
            None => true,
            Some(event) => event.is_terminal(),
        };
        if terminal {
            self.finish();
        }
        event
    }
}

impl Drop for ProbeStream {
    fn drop(&mut self) {
        self.finish();
    }
}

impl ModelDriver for ProbeDriver {
    fn driver_name(&self) -> &str {
        self.inner.driver_name()
    }

    fn model_name(&self) -> &str {
        self.inner.model_name()
    }

    fn stream(&self, request: ModelRequest) -> Result<Box<dyn ModelStream>, ModelError> {
        let (lock, cv) = &*self.state;
        let call_index = {
            let mut state = lock_ignore_poison(lock);
            let call_index = state.calls;
            state.calls += 1;
            state.active += 1;
            if state.active > state.max_active {
                state.max_active = state.active;
            }
            if call_index == 0 {
                state.first_entered = true;
                cv.notify_all();
            }
            call_index
        };
        if call_index == 0 {
            let mut state = lock_ignore_poison(lock);
            while !state.release_first {
                state = cv.wait(state).expect("wait release first");
            }
        }
        match self.inner.stream(request) {
            Ok(stream) => Ok(Box::new(ProbeStream {
                inner: stream,
                state: Arc::clone(&self.state),
                call_index,
                event_gate_waited: false,
                finished: false,
            })),
            Err(error) => {
                self.finish_call();
                Err(error)
            }
        }
    }
}

fn assert_no_second_result_yet(result_rx: &mpsc::Receiver<Result<WakeOutcome, KernelError>>) {
    match result_rx.recv_timeout(Duration::from_millis(100)) {
        Ok(result) => panic!("second model request bypassed single-flight: {result:?}"),
        Err(RecvTimeoutError::Timeout) => {}
        Err(RecvTimeoutError::Disconnected) => panic!("second worker disconnected"),
    }
}

#[test]
fn inv_kernel_5_and_inv_sched_1_partial_single_flight_guard_serializes_concurrent_model_requests() {
    // INV-KERNEL-5: a concurrent wake call blocks behind the in-flight model
    // request; at most one model request is ever in progress, including while
    // the first stream is being consumed via next_event().
    // INV-SCHED-1 (M1 partial): the single-flight guard conservatively covers
    // only the conservative no-oversubscription subset; full slot pool and
    // scheduling semantics belong to M2 and are not claimed here.
    let probe = Arc::new(ProbeDriver::new(MockDriver::new(
        MockScript::new(vec![
            response_step(&["first"], FinishReason::Stop),
            response_step(&["second"], FinishReason::Stop),
        ])
        .with_name("script-1"),
    )));
    let kernel = make_kernel(Storage::open_in_memory().expect("storage"), probe.clone());
    let (_bot, thread_one) = setup_thread(&kernel);
    let (_bot_two, thread_two) = setup_thread(&kernel);
    send_text(&kernel, thread_one.id(), "one", true);
    send_text(&kernel, thread_two.id(), "two", true);

    let (started_tx, started_rx) = mpsc::channel();
    let (result_tx, result_rx) = mpsc::channel();
    thread::scope(|scope| {
        let first = scope.spawn(|| kernel.run_wake_turn(thread_one.id()));
        probe.wait_first_entered();
        let second = scope.spawn(|| {
            started_tx.send(()).expect("signal start");
            result_tx
                .send(kernel.run_wake_turn(thread_two.id()))
                .expect("send second result");
        });
        started_rx.recv().expect("second worker started");
        assert_no_second_result_yet(&result_rx);
        assert!(
            !first.is_finished(),
            "first request must remain in flight while driver.stream is blocked"
        );

        // Release stream() so the kernel starts calling next_event(); the
        // request remains active and the second caller must stay blocked.
        probe.release_first();
        probe.wait_first_event_entered();
        assert_eq!(
            probe.max_active(),
            1,
            "active request count must include stream consumption"
        );
        assert_no_second_result_yet(&result_rx);
        assert!(
            !first.is_finished(),
            "first request must remain in flight while stream.next_event is blocked"
        );

        probe.release_first_event();
        let first_result = first.join().expect("join first").expect("first turn");
        second.join().expect("join second");
        let second_result = result_rx
            .recv()
            .expect("second result")
            .expect("second turn");
        assert!(matches!(first_result, WakeOutcome::Completed { .. }));
        assert!(matches!(second_result, WakeOutcome::Completed { .. }));
    });

    assert_eq!(probe.max_active(), 1);
    assert_eq!(probe.calls(), 2);
}

#[test]
fn clean_restart_rebuilds_views_and_preserves_inbox_history_and_checkpoint() {
    // INV-PERSIST-2: derived views are rebuilt solely from the event log.
    // INV-PERSIST-3 (M1 scope): unconsumed inbox messages are not lost across restart.
    let temp = TempDir::new("restart");
    let db_path = temp.db_path();

    let (bot, thread, first_input, first_reply, pending) = {
        let driver = Arc::new(MockDriver::new(
            MockScript::new(vec![response_step(&["reply-1"], FinishReason::Stop)])
                .with_name("script-1"),
        ));
        let kernel = make_kernel(
            Storage::open(&db_path).expect("open storage"),
            driver.clone(),
        );
        let (bot, thread) = setup_thread(&kernel);
        let first_input = send_text(&kernel, thread.id(), "m1", true);
        let outcome = kernel.run_wake_turn(thread.id()).expect("first turn");
        let WakeOutcome::Completed { message, .. } = outcome else {
            panic!("expected completion");
        };
        let pending = send_text(&kernel, thread.id(), "pending", false);
        let pending_outcome = kernel.run_wake_turn(thread.id()).expect("idle");
        assert_eq!(pending_outcome, WakeOutcome::Idle);
        assert_eq!(driver.consumed_steps(), 1);
        (bot, thread, first_input, message, pending)
    };

    let (reopened_bot, reopened_thread, reopened_messages) = {
        let script = MockScript::new(vec![
            MockStep::new(MockOutcome::response(["reply-2"], FinishReason::Stop)).with_expect(
                expect_message_texts(&["m1", "reply-1", "pending", "trigger"]),
            ),
        ])
        .with_name("script-1");
        let driver = Arc::new(MockDriver::new(script));
        let storage = Storage::open(&db_path).expect("reopen storage");
        let kernel = Kernel::new(kernel_config_with_seed(
            storage,
            driver.clone(),
            1_700_000_001_000,
        ));
        let report = kernel
            .rebuild_projections()
            .expect("rebuild projections after restart");
        assert_eq!(
            report.events_replayed,
            kernel.storage().last_seq().expect("last seq")
        );
        let reopened_bot = kernel
            .get_bot(bot.id())
            .expect("get bot")
            .expect("bot restored");
        let snapshot = kernel
            .thread_snapshot(thread.id())
            .expect("snapshot")
            .expect("thread restored");
        assert_eq!(snapshot.thread, thread);
        assert_eq!(
            snapshot.messages,
            vec![first_input.clone(), first_reply.clone()]
        );
        let pending_entries = kernel
            .storage()
            .inbox_pending(thread.id())
            .expect("pending inbox");
        assert_eq!(pending_entries.len(), 1);
        assert_entry_message(&pending_entries[0], &pending);
        let checkpoint = kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .expect("checkpoint preserved");
        assert_eq!(checkpoint.reply_message_id, *first_reply.id());
        assert_eq!(
            checkpoint.consumed_message_ids,
            vec![first_input.id().clone()]
        );
        assert_eq!(driver.consumed_steps(), 0);
        // INV-PERSIST-2: rebuild/restart preserves replayable request fields and
        // their global seq used as the turn event seq high-water mark.
        let replayed_request = kernel
            .read_events(&EventQuery {
                thread_id: Some(thread.id().clone()),
                ..EventQuery::default()
            })
            .expect("replayed thread events")
            .into_iter()
            .find(|event| event.kind == EventKind::ModelRequested)
            .expect("replayed model.requested");
        assert_eq!(
            replayed_request.payload["trigger_message_id"].as_str(),
            Some(first_input.id().as_str())
        );
        assert_eq!(
            replayed_request.payload["reply_message_id"].as_str(),
            Some(first_reply.id().as_str())
        );
        assert_eq!(
            replayed_request.payload["message_ids"],
            json!([first_input.id().to_string()])
        );

        let collector = EventCollector::attach(&kernel);
        let trigger = send_text(&kernel, thread.id(), "trigger", true);
        let outcome = kernel.run_wake_turn(thread.id()).expect("second turn");
        let WakeOutcome::Completed {
            message: second_reply,
            trigger_message_id,
            ..
        } = outcome
        else {
            panic!("expected second completion");
        };
        assert_eq!(trigger_message_id, *trigger.id());
        assert_eq!(driver.consumed_steps(), 1);
        let second_events = collector.events();
        assert_proto_6_stream(&second_events);
        let second_thread_events = kernel
            .read_events(&EventQuery {
                thread_id: Some(thread.id().clone()),
                ..EventQuery::default()
            })
            .expect("thread events after second turn");
        let second_request = second_thread_events
            .iter()
            .rev()
            .find(|event| event.kind == EventKind::ModelRequested)
            .expect("second model.requested");
        assert_eq!(
            second_request.payload["trigger_message_id"].as_str(),
            Some(trigger.id().as_str())
        );
        assert_eq!(
            second_request.payload["reply_message_id"].as_str(),
            Some(second_reply.id().as_str())
        );
        assert_eq!(
            second_request.payload["message_ids"],
            json!([
                first_input.id().to_string(),
                first_reply.id().to_string(),
                pending.id().to_string(),
                trigger.id().to_string(),
            ])
        );
        assert_eq!(second_events[0].event_seq, second_request.seq);
        let second_responded = second_thread_events
            .iter()
            .rev()
            .find(|event| event.kind == EventKind::ModelResponded)
            .expect("second model.responded");
        assert_eq!(
            second_events.last().expect("terminal event").event_seq,
            second_responded.seq
        );
        let snapshot = kernel
            .thread_snapshot(thread.id())
            .expect("snapshot after turn")
            .expect("thread exists");
        let messages = snapshot.messages;
        assert_eq!(
            messages,
            vec![
                first_input.clone(),
                first_reply.clone(),
                pending.clone(),
                trigger.clone(),
                second_reply,
            ]
        );
        let latest = kernel
            .storage()
            .latest_checkpoint(thread.id())
            .expect("checkpoint")
            .expect("second checkpoint");
        assert_eq!(
            latest.consumed_message_ids,
            vec![pending.id().clone(), trigger.id().clone()]
        );
        assert!(
            kernel
                .storage()
                .inbox_pending(thread.id())
                .expect("pending")
                .is_empty()
        );
        (reopened_bot, snapshot.thread, messages)
    };

    assert_eq!(reopened_bot.id(), bot.id());
    assert_eq!(reopened_thread, thread);
    assert_eq!(reopened_messages.len(), 5);
}

fn dependency_names(manifest: &str, section: &str) -> Option<BTreeSet<String>> {
    let mut current_section = None;
    let mut found = false;
    let mut names = BTreeSet::new();
    for raw_line in manifest.lines() {
        let line = raw_line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        if let Some(header) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            current_section = Some(header.trim().to_owned());
            if current_section.as_deref() == Some(section) {
                found = true;
            }
            continue;
        }
        if current_section.as_deref() == Some(section)
            && let Some((key, _)) = line.split_once('=')
        {
            names.insert(key.trim().trim_matches('"').to_owned());
        }
    }
    found.then_some(names)
}

#[test]
fn inv_kernel_1_manifest_excludes_ui_channel_transport_and_test_crates() {
    // INV-KERNEL-1: the kernel must not include UI, channel ingestion, or
    // userland/transport adapters; its manifest only composes the existing
    // kernel crates and serde_json, and never depends on server/client/cli/
    // protocol/testkit crates.
    let manifest = include_str!("../Cargo.toml");
    let dependencies = dependency_names(manifest, "dependencies")
        .expect("agos-kernel manifest must declare [dependencies]");
    let allowed = ["agos-domain", "agos-model", "agos-storage", "serde_json"]
        .into_iter()
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        dependencies, allowed,
        "agos-kernel runtime dependencies must stay limited to kernel crates and serde_json"
    );
    for forbidden in [
        "agos-server",
        "agos-client",
        "agos-cli",
        "agos-protocol",
        "agos-testkit",
        "agos-model-openai",
        "agos-mcp-adapter",
        "tokio",
    ] {
        assert!(
            !dependencies.contains(forbidden),
            "forbidden dependency {forbidden} in agos-kernel runtime dependencies"
        );
    }
    let build_dependencies = dependency_names(manifest, "build-dependencies").unwrap_or_default();
    assert!(
        build_dependencies.is_empty(),
        "agos-kernel must not declare build dependencies: {build_dependencies:?}"
    );
    for raw_line in manifest.lines() {
        let line = raw_line.split('#').next().unwrap_or("").trim();
        if let Some(header) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            assert!(
                !header.contains("build-dependencies"),
                "agos-kernel must not declare build dependencies: [{header}]"
            );
        }
    }
}
