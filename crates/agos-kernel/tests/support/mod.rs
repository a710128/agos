#![allow(dead_code, missing_docs)]

use agos_domain::*;
use agos_kernel::{Kernel, KernelHooks, KernelPorts, RuntimeHostConfig};
use agos_model::*;
use agos_runtime_host::{HostClock, ManualClock};
use agos_storage::{Storage, StorageOptions};
use agos_thread::*;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

pub const START_MS: u64 = 1_700_000_000_000;

static COUNTER: AtomicU64 = AtomicU64::new(0);

pub struct TempDb {
    pub dir: PathBuf,
    pub path: PathBuf,
}

impl TempDb {
    pub fn new() -> Self {
        let id = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("agos-kernel-test-{}-{}", std::process::id(), id));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp db dir");
        let path = dir.join("agos.db");
        Self { dir, path }
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub fn script_response(chunks: &[&str]) -> MockStep {
    MockStep::new(MockOutcome::response(
        chunks.iter().map(|chunk| chunk.to_string()),
        FinishReason::Stop,
    ))
}

pub fn script_tool_calls(calls: Vec<ToolCallDelta>) -> MockStep {
    MockStep::new(
        MockOutcome::response(Vec::<String>::new(), FinishReason::ToolCalls)
            .with_tool_call_deltas(calls),
    )
}

pub fn tool_delta(index: u32, name: &str, text: &str) -> ToolCallDelta {
    ToolCallDelta::new(index, format!("{{\"text\":\"{text}\"}}"))
        .with_call_id(format!("provider-{index}"))
        .with_name(name)
}

pub fn mock_driver(steps: Vec<MockStep>) -> Arc<dyn ModelDriver> {
    Arc::new(MockDriver::new(MockScript::new(steps)))
}

pub fn new_ports(
    path: &Path,
    driver: Arc<dyn ModelDriver>,
    clock: &Arc<ManualClock>,
    ids: &Arc<DeterministicIdGenerator>,
    config: RuntimeHostConfig,
) -> KernelPorts {
    let storage = Storage::open(path).expect("open storage");
    let clock_trait: Arc<dyn HostClock> = Arc::clone(clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(ids) as Arc<dyn IdGenerator>;
    KernelPorts::new(storage, driver, clock_trait, ids_trait, config)
        .with_background_driver(None)
        .expect("background driver")
}

pub fn new_memory_ports(
    driver: Arc<dyn ModelDriver>,
    clock: &Arc<ManualClock>,
    ids: &Arc<DeterministicIdGenerator>,
    config: RuntimeHostConfig,
) -> KernelPorts {
    let storage =
        Storage::open_in_memory_with_options(StorageOptions::default()).expect("open storage");
    let clock_trait: Arc<dyn HostClock> = Arc::clone(clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(ids) as Arc<dyn IdGenerator>;
    KernelPorts::new(storage, driver, clock_trait, ids_trait, config)
        .with_background_driver(None)
        .expect("background driver")
}

pub fn manual_clock() -> Arc<ManualClock> {
    Arc::new(ManualClock::new(START_MS))
}

pub fn deterministic_ids() -> Arc<DeterministicIdGenerator> {
    Arc::new(DeterministicIdGenerator::new(START_MS))
}

pub fn make_user_item(
    ids: &dyn IdGenerator,
    clock: &ManualClock,
    text: &str,
    delivery: Delivery,
    wake: bool,
) -> InboxItem {
    let id = ids.next_message_id();
    InboxItem::new(
        id.clone(),
        ItemType::User,
        delivery,
        wake,
        MessageSource::Client {
            client_id: "test".to_owned(),
        },
        vec![ContentBlock::text(
            text,
            Provenance::Client {
                client_id: "test".to_owned(),
            },
        )],
        format!("dedup-{}", id.as_str()),
        Timestamp::from_unix_millis(clock.now_ms()),
    )
}

pub fn wait_until<F>(timeout: Duration, mut predicate: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        if predicate() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

pub struct SettledObserver {
    inner: Mutex<Vec<TurnSettled>>,
    cv: Condvar,
    pub closed: Mutex<Vec<(BotId, ThreadId)>>,
    pub restored: Mutex<Vec<RestoreCtx>>,
}

impl SettledObserver {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Vec::new()),
            cv: Condvar::new(),
            closed: Mutex::new(Vec::new()),
            restored: Mutex::new(Vec::new()),
        })
    }

    pub fn wait_count(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut guard = self.inner.lock().unwrap();
        while guard.len() < count {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (next, _) = self.cv.wait_timeout(guard, remaining).unwrap();
            guard = next;
        }
        true
    }

    pub fn settled(&self) -> Vec<TurnSettled> {
        self.inner.lock().unwrap().clone()
    }
}

impl LifecycleObserver for SettledObserver {
    fn on_turn_settled(&self, settled: &TurnSettled) {
        self.inner.lock().unwrap().push(settled.clone());
        self.cv.notify_all();
    }

    fn on_thread_closed(&self, bot_id: &BotId, thread_id: &ThreadId) {
        self.closed
            .lock()
            .unwrap()
            .push((bot_id.clone(), thread_id.clone()));
    }

    fn on_restore(&self, ctx: &RestoreCtx) {
        // RestoreCtx is not Clone; record identity only.
        self.restored.lock().unwrap().push(RestoreCtx {
            bot_id: ctx.bot_id.clone(),
            thread_id: ctx.thread_id.clone(),
            head_segment_id: ctx.head_segment_id.clone(),
            fork: ctx.fork.clone(),
            ledger: None,
        });
    }
}

pub struct RecordingSubscriber {
    pub batches: Mutex<Vec<ThreadEventBatch>>,
}

impl RecordingSubscriber {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            batches: Mutex::new(Vec::new()),
        })
    }

    pub fn events(&self) -> Vec<EventEnvelope> {
        self.batches
            .lock()
            .unwrap()
            .iter()
            .flat_map(|batch| batch.events.iter().cloned())
            .collect()
    }
}

impl ThreadSubscriber for RecordingSubscriber {
    fn on_batch_published(&self, batch: &ThreadEventBatch) {
        self.batches.lock().unwrap().push(batch.clone());
    }
}

pub fn assemble(
    ports: KernelPorts,
    hooks: KernelHooks,
) -> Result<Kernel, agos_kernel::KernelError> {
    Kernel::assemble(ports, hooks)
}

pub fn default_hooks() -> KernelHooks {
    KernelHooks::default()
}

pub fn enqueue_bot_event(
    storage: &Storage,
    bot_id: &BotId,
    kind: &str,
    name: Option<String>,
    priority: u8,
    ts: u64,
) {
    let payload = match kind {
        "created" => EventPayload::BotCreated(BotCreatedPayload {
            name,
            priority,
            plugins: Vec::new(),
        }),
        "deleted" => EventPayload::BotDeleted(BotDeletedPayload {
            reason: Some("deleted".to_owned()),
        }),
        other => panic!("unknown bot event {other}"),
    };
    let batch = BotEventBatch::new(
        bot_id.clone(),
        vec![EventEnvelope::for_bot(
            bot_id.clone(),
            Timestamp::from_unix_millis(ts),
            payload,
        )],
    )
    .unwrap();
    storage.enqueue_bot(batch).unwrap();
}

pub fn enqueue_segment(
    storage: &Storage,
    ids: &DeterministicIdGenerator,
    _bot_id: &BotId,
    thread_id: &ThreadId,
    parent: Option<SegmentId>,
    events: Vec<EventEnvelope>,
    messages: Vec<Message>,
) -> SegmentId {
    let segment_id = ids.next_segment_id();
    let meta = SegmentMeta {
        segment_id: segment_id.clone(),
        parent_segment_id: parent,
    };
    let batch = ThreadEventBatch::new_durable(thread_id.clone(), meta, events).unwrap();
    let _ = messages;
    storage.enqueue_thread(batch).unwrap();
    segment_id
}

pub fn thread_created_event(
    bot_id: &BotId,
    thread_id: &ThreadId,
    parent: Option<ThreadId>,
    priority: u8,
    ts: u64,
) -> EventEnvelope {
    EventEnvelope::for_thread(
        bot_id.clone(),
        thread_id.clone(),
        Timestamp::from_unix_millis(ts),
        EventPayload::ThreadCreated(ThreadCreatedPayload {
            title: Some(thread_id.as_str().to_owned()),
            parent_thread_id: parent,
            priority,
            origin: agos_domain::ThreadOrigin::User,
            created_by_plugin: None,
        }),
    )
}

pub fn thread_deleted_event(bot_id: &BotId, thread_id: &ThreadId, ts: u64) -> EventEnvelope {
    EventEnvelope::for_thread(
        bot_id.clone(),
        thread_id.clone(),
        Timestamp::from_unix_millis(ts),
        EventPayload::ThreadDeleted(ThreadDeletedPayload {
            reason: Some("deleted".to_owned()),
        }),
    )
}

pub fn user_delivery_events(
    ids: &DeterministicIdGenerator,
    clock: &ManualClock,
    bot_id: &BotId,
    thread_id: &ThreadId,
    text: &str,
) -> (MessageId, Message, Vec<EventEnvelope>, Vec<Message>) {
    let item_id = ids.next_message_id();
    let created = clock.now_ms();
    let item = InboxItem::new(
        item_id.clone(),
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::Client {
            client_id: "test".to_owned(),
        },
        vec![ContentBlock::text(
            text,
            Provenance::Client {
                client_id: "test".to_owned(),
            },
        )],
        format!("dedup-{text}"),
        Timestamp::from_unix_millis(created),
    );
    let message = Message::from_parts(
        item_id.clone(),
        thread_id.clone(),
        item.source.clone(),
        Some(ItemType::User),
        item.content.clone(),
        item.wake,
        item.dedup_key.clone(),
        item.metadata.clone(),
        item.created_at,
    );
    let events = vec![
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            Timestamp::from_unix_millis(created),
            EventPayload::InboxEnqueued(InboxEnqueuedPayload { item }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            Timestamp::from_unix_millis(created),
            EventPayload::InboxDelivered(InboxDeliveredPayload {
                inbox_id: item_id.clone(),
                item_type: ItemType::User,
                message: message.clone(),
            }),
        ),
    ];
    (item_id, message.clone(), events, vec![message])
}

pub fn model_requested_event(
    bot_id: &BotId,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    trigger: &MessageId,
    reply: &MessageId,
    ts: u64,
) -> EventEnvelope {
    EventEnvelope::for_thread(
        bot_id.clone(),
        thread_id.clone(),
        Timestamp::from_unix_millis(ts),
        EventPayload::ModelRequested(ModelRequestedPayload {
            turn_id: turn_id.clone(),
            trigger_message_id: trigger.clone(),
            reply_message_id: reply.clone(),
            message_ids: vec![trigger.clone()],
        }),
    )
}
