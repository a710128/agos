#![allow(missing_docs)]
#![allow(dead_code)]

use agos_domain::*;
use agos_model::{MockDriver, MockScript, ModelDriver, ModelError, ModelInput, ModelStream};
use agos_thread::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

pub struct HostInner {
    pub threads: HashMap<ThreadId, Arc<Thread>>,
    pub wakes: Vec<ThreadId>,
    pub retries: Vec<ThreadId>,
    pub slot_releases: usize,
    pub timers: u64,
    pub deadlines: Vec<DeadlineToken>,
    pub active_tasks: usize,
    pub wait_edges: Vec<(ThreadId, ThreadId, ToolCallId)>,
    pub submits: usize,
}

pub struct TestHost {
    inner: Mutex<HostInner>,
    cv: Condvar,
    ids: DeterministicIdGenerator,
    clock: AtomicU64,
    background_driver: Arc<dyn ModelDriver>,
    weak: Mutex<Option<Weak<TestHost>>>,
}

impl TestHost {
    pub fn new(driver: Arc<dyn ModelDriver>) -> Arc<Self> {
        let host = Arc::new(Self {
            inner: Mutex::new(HostInner {
                threads: HashMap::new(),
                wakes: Vec::new(),
                retries: Vec::new(),
                slot_releases: 0,
                timers: 0,
                deadlines: Vec::new(),
                active_tasks: 0,
                wait_edges: Vec::new(),
                submits: 0,
            }),
            cv: Condvar::new(),
            ids: DeterministicIdGenerator::new(1_700_000_000_000),
            clock: AtomicU64::new(1_700_000_000_000),
            background_driver: driver,
            weak: Mutex::new(None),
        });
        *host.weak.lock().unwrap() = Some(Arc::downgrade(&host));
        host
    }

    pub fn upgrade(&self) -> Arc<TestHost> {
        self.weak
            .lock()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
            .expect("host still alive")
    }

    pub fn register(&self, thread: Arc<Thread>) {
        self.inner
            .lock()
            .unwrap()
            .threads
            .insert(thread.id().clone(), thread);
    }

    pub fn get_thread(&self, id: &ThreadId) -> Option<Arc<Thread>> {
        self.inner.lock().unwrap().threads.get(id).cloned()
    }

    pub fn ids(&self) -> &dyn IdGenerator {
        &self.ids
    }

    pub fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.clock.fetch_add(1, Ordering::SeqCst))
    }

    pub fn wait_until<F>(&self, predicate: F) -> bool
    where
        F: Fn(&HostInner) -> bool,
    {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut inner = self.inner.lock().unwrap();
        while !predicate(&inner) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, _) = self.cv.wait_timeout(inner, remaining).unwrap();
            inner = guard;
        }
        true
    }

    pub fn wait_for_retries(&self, count: usize) -> bool {
        self.wait_until(|inner| inner.retries.len() >= count)
    }

    pub fn wait_for_wakes(&self, count: usize) -> bool {
        self.wait_until(|inner| inner.wakes.len() >= count)
    }

    pub fn wait_tasks_idle(&self) -> bool {
        self.wait_until(|inner| inner.active_tasks == 0)
    }

    pub fn wakes(&self) -> Vec<ThreadId> {
        self.inner.lock().unwrap().wakes.clone()
    }

    pub fn retry_count(&self) -> usize {
        self.inner.lock().unwrap().retries.len()
    }

    pub fn slot_releases(&self) -> usize {
        self.inner.lock().unwrap().slot_releases
    }

    pub fn wait_edge_count(&self) -> usize {
        self.inner.lock().unwrap().wait_edges.len()
    }

    pub fn spawn_task(&self, job: Box<dyn FnOnce() + Send + 'static>) {
        <Self as ThreadHost>::spawn_blocking(self, job);
    }
}

impl ThreadHost for TestHost {
    fn submit_lane(&self, thread: ThreadId, cmd: ThreadCommand) {
        if let Some(target) = self.get_thread(&thread) {
            target.submit_command(cmd);
        }
        let mut inner = self.inner.lock().unwrap();
        inner.submits += 1;
        self.cv.notify_all();
    }

    fn spawn_blocking(&self, job: BoxedTask) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.active_tasks += 1;
            self.cv.notify_all();
        }
        let weak = Arc::downgrade(&self.upgrade());
        std::thread::spawn(move || {
            job();
            if let Some(host) = weak.upgrade() {
                let mut inner = host.inner.lock().unwrap();
                inner.active_tasks = inner.active_tasks.saturating_sub(1);
                host.cv.notify_all();
            }
        });
    }

    fn schedule_timer(&self, _key: TimerKey, _at: Instant) -> TimerGuard {
        let mut inner = self.inner.lock().unwrap();
        inner.timers += 1;
        self.cv.notify_all();
        TimerGuard::new(TimerKey::new(inner.timers))
    }

    fn request_wake(&self, thread: ThreadId) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.wakes.push(thread.clone());
            self.cv.notify_all();
        }
        if let Some(target) = self.get_thread(&thread) {
            let serial = target.slot_request_serial();
            target.submit_command(ThreadCommand::SlotGranted { serial });
        }
    }

    fn slot_released(&self, _thread: ThreadId) {
        let mut inner = self.inner.lock().unwrap();
        inner.slot_releases += 1;
        self.cv.notify_all();
    }

    fn begin_wait(&self, parent: ThreadId, child: ThreadId, call: ToolCallId) -> WaitOutcome {
        let mut inner = self.inner.lock().unwrap();
        if inner
            .wait_edges
            .iter()
            .any(|(p, c, id)| p == &parent && c == &child && id == &call)
        {
            return WaitOutcome::Attached;
        }
        inner.wait_edges.push((parent, child, call));
        self.cv.notify_all();
        WaitOutcome::Attached
    }

    fn end_wait(&self, parent: ThreadId, child: ThreadId, call: ToolCallId) {
        let mut inner = self.inner.lock().unwrap();
        inner
            .wait_edges
            .retain(|(p, c, id)| !(p == &parent && c == &child && id == &call));
        self.cv.notify_all();
    }

    fn schedule_retry(&self, thread: ThreadId, _at: Instant) {
        let mut inner = self.inner.lock().unwrap();
        inner.retries.push(thread);
        self.cv.notify_all();
    }

    fn fork_from_point(&self, point: ForkPoint, opts: ForkOptions) -> Result<ThreadId, ForkError> {
        let host = self.upgrade();
        let env = ThreadEnv::new(host.clone(), Arc::clone(&self.background_driver));
        let thread = Thread::from_fork(point, opts, env)?;
        let id = thread.id().clone();
        host.register(thread);
        Ok(id)
    }

    fn history(&self, _q: HistoryQuery) -> Result<HistoryPage, HistoryError> {
        Err(HistoryError::NotFound)
    }

    fn ids(&self) -> &dyn IdGenerator {
        &self.ids
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.clock.fetch_add(1, Ordering::SeqCst))
    }
}

impl HookHost for TestHost {
    fn spawn_task_thread(&self, spec: TaskSpec) -> Result<ThreadId, HostError> {
        match spec.origin {
            TaskOrigin::ForkFrom { source } => {
                if in_lane_of(&source) {
                    return Err(HostError::Reentrant);
                }
                let source_thread = self.get_thread(&source).ok_or(HostError::NotFound)?;
                let point = source_thread.capture_fork_point_via_lane();
                let host = self.upgrade();
                let env = ThreadEnv::new(host.clone(), Arc::clone(&self.background_driver));
                let thread = Thread::from_fork_titled(point, spec.options, env, Some(spec.title))
                    .map_err(|error| HostError::Internal(error.to_string()))?;
                let id = thread.id().clone();
                host.register(thread);
                Ok(id)
            }
            TaskOrigin::Fresh => {
                let host = self.upgrade();
                let thread_id = host.ids().next_thread_id();
                let mut config = ThreadConfig::new(
                    spec.bot_id,
                    thread_id,
                    host.clone(),
                    Arc::clone(&self.background_driver),
                );
                config.title = Some(spec.title);
                let thread = Thread::new_root(config);
                let id = thread.id().clone();
                host.register(thread);
                Ok(id)
            }
        }
    }

    fn wake_thread(&self, id: &ThreadId, input: WakeInput) -> Result<(), HostError> {
        let thread = self.get_thread(id).ok_or(HostError::NotFound)?;
        thread.submit_command(ThreadCommand::Wake(input));
        Ok(())
    }

    fn interrupt_thread(&self, id: &ThreadId) -> Result<bool, HostError> {
        let Some(thread) = self.get_thread(id) else {
            return Ok(false);
        };
        thread.interrupt();
        Ok(true)
    }

    fn retire_thread(&self, id: &ThreadId) -> Result<(), HostError> {
        self.inner.lock().unwrap().threads.remove(id);
        Ok(())
    }

    fn complete_turn_gate(
        &self,
        id: &ThreadId,
        g: &GateId,
        o: GateOutcome,
    ) -> Result<(), HostError> {
        let thread = self.get_thread(id).ok_or(HostError::NotFound)?;
        thread.gate_complete(g.clone(), o);
        Ok(())
    }

    fn thread_history(
        &self,
        bot: &BotId,
        id: &ThreadId,
        q: HistoryQuery,
    ) -> Result<HistorySnapshot, HostError> {
        let thread = self.get_thread(id).ok_or(HostError::NotFound)?;
        if thread.bot_id() != bot {
            return Err(HostError::NotFound);
        }
        let history = thread.logical_history();
        Ok(HistorySnapshot {
            thread_id: id.clone(),
            page: filter_history(&history, &q),
        })
    }

    fn background_driver(&self) -> Arc<dyn ModelDriver> {
        Arc::clone(&self.background_driver)
    }

    fn schedule_deadline(&self, t: DeadlineToken, _at: Timestamp) -> Result<(), HostError> {
        self.inner.lock().unwrap().deadlines.push(t);
        Ok(())
    }

    fn cancel_deadline(&self, _t: &DeadlineToken) -> Result<(), HostError> {
        Ok(())
    }

    fn spawn_blocking(&self, f: BoxedTask) -> Result<(), SpawnError> {
        <Self as ThreadHost>::spawn_blocking(self, f);
        Ok(())
    }

    fn now(&self) -> Timestamp {
        <Self as ThreadHost>::now(self)
    }

    fn ids(&self) -> &dyn IdGenerator {
        &self.ids
    }
}

pub struct RecordingSubscriber {
    pub batches: Mutex<Vec<ThreadEventBatch>>,
    tx: Mutex<Sender<ThreadEventBatch>>,
    pub published: AtomicUsize,
    pub deliveries: AtomicUsize,
}

pub fn recording_subscriber() -> (Arc<RecordingSubscriber>, Receiver<ThreadEventBatch>) {
    let (tx, rx) = channel();
    (
        Arc::new(RecordingSubscriber {
            batches: Mutex::new(Vec::new()),
            tx: Mutex::new(tx),
            published: AtomicUsize::new(0),
            deliveries: AtomicUsize::new(0),
        }),
        rx,
    )
}

impl ThreadSubscriber for RecordingSubscriber {
    fn on_batch_published(&self, batch: &ThreadEventBatch) {
        self.published.fetch_add(1, Ordering::SeqCst);
        self.batches.lock().unwrap().push(batch.clone());
        let _ = self.tx.lock().unwrap().send(batch.clone());
    }

    fn on_delivery(&self, delivery: &ThreadEventDelivery) {
        let _ = delivery;
        self.deliveries.fetch_add(1, Ordering::SeqCst);
    }
}

pub struct SettledObserver {
    tx: Mutex<Sender<TurnSettled>>,
    pub settled: Mutex<Vec<TurnSettled>>,
    pub closed: AtomicUsize,
    pub restored: AtomicUsize,
}

pub fn settled_observer() -> (Arc<SettledObserver>, Receiver<TurnSettled>) {
    let (tx, rx) = channel();
    (
        Arc::new(SettledObserver {
            tx: Mutex::new(tx),
            settled: Mutex::new(Vec::new()),
            closed: AtomicUsize::new(0),
            restored: AtomicUsize::new(0),
        }),
        rx,
    )
}

impl LifecycleObserver for SettledObserver {
    fn on_turn_settled(&self, settled: &TurnSettled) {
        self.settled.lock().unwrap().push(settled.clone());
        let _ = self.tx.lock().unwrap().send(settled.clone());
    }

    fn on_thread_closed(&self, _bot_id: &BotId, _thread_id: &ThreadId) {
        self.closed.fetch_add(1, Ordering::SeqCst);
    }

    fn on_restore(&self, _ctx: &RestoreCtx) {
        self.restored.fetch_add(1, Ordering::SeqCst);
    }
}

pub type Handler =
    Arc<dyn Fn(ToolCallRequest, &TaskContext) -> Result<ToolExecution, ToolError> + Send + Sync>;

pub struct FnToolSource {
    pub specs: Vec<ToolSpec>,
    pub handler: Handler,
}

impl FnToolSource {
    pub fn new(specs: Vec<ToolSpec>, handler: Handler) -> Arc<Self> {
        Arc::new(Self { specs, handler })
    }
}

impl ToolSource for FnToolSource {
    fn specs(&self, ctx: &TaskContext) -> Vec<ToolSpec> {
        self.specs
            .iter()
            .filter(|spec| ctx.tool_policy.allows(&spec.name))
            .cloned()
            .collect()
    }

    fn start(&self, call: ToolCallRequest, ctx: &TaskContext) -> Result<ToolExecution, ToolError> {
        if !ctx.tool_policy.allows(&call.tool_name) {
            return Err(ToolError::new("tool not allowed").with_code("tool_not_allowed"));
        }
        (self.handler)(call, ctx)
    }
}

pub struct RecordingDriver {
    inner: MockDriver,
    name: String,
    pub inputs: Mutex<Vec<ModelInput>>,
}

impl RecordingDriver {
    pub fn new(script: MockScript) -> Arc<Self> {
        Arc::new(Self {
            inner: MockDriver::new(script),
            name: "mock".to_owned(),
            inputs: Mutex::new(Vec::new()),
        })
    }

    pub fn inputs(&self) -> Vec<ModelInput> {
        self.inputs.lock().unwrap().clone()
    }
}

impl ModelDriver for RecordingDriver {
    fn driver_name(&self) -> &str {
        &self.name
    }

    fn model_name(&self) -> &str {
        self.inner.model_name()
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        self.inputs.lock().unwrap().push(input.clone());
        self.inner.stream(input)
    }
}

pub fn input_text(input: &JsonValue) -> String {
    match input {
        JsonValue::String(text) => text.clone(),
        JsonValue::Object(map) => map
            .get("text")
            .or_else(|| map.get("input"))
            .and_then(|value| match value {
                JsonValue::String(text) => Some(text.clone()),
                _ => None,
            })
            .unwrap_or_default(),
        _ => String::new(),
    }
}

pub fn json_object(text: &str) -> JsonValue {
    JsonValue::Object(
        [("text".to_owned(), JsonValue::String(text.to_owned()))]
            .into_iter()
            .collect(),
    )
}

pub fn make_item(host: &TestHost, text: &str, delivery: Delivery, wake: bool) -> InboxItem {
    let id = host.ids().next_message_id();
    let provenance = Provenance::Client {
        client_id: "cli".to_owned(),
    };
    InboxItem::new(
        id.clone(),
        ItemType::User,
        delivery,
        wake,
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        vec![ContentBlock::text(text, provenance)],
        format!("dedup-{}", id.as_str()),
        host.now(),
    )
}

pub fn make_root_thread(
    host: &Arc<TestHost>,
    driver: Arc<dyn ModelDriver>,
    hooks: ThreadHooks,
) -> Arc<Thread> {
    let bot_id = host.ids().next_bot_id();
    let thread_id = host.ids().next_thread_id();
    let mut config = ThreadConfig::new(bot_id, thread_id, host.clone(), driver);
    config.env.hooks = hooks;
    let thread = Thread::new_root(config);
    host.register(thread.clone());
    thread
}

pub fn recv_timeout<T>(rx: &Receiver<T>, timeout_ms: u64) -> Option<T> {
    rx.recv_timeout(Duration::from_millis(timeout_ms)).ok()
}

pub fn wait_for_batch<F>(
    rx: &Receiver<ThreadEventBatch>,
    mut predicate: F,
) -> Option<ThreadEventBatch>
where
    F: FnMut(&ThreadEventBatch) -> bool,
{
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return None;
        }
        let batch = rx.recv_timeout(remaining).ok()?;
        if predicate(&batch) {
            return Some(batch);
        }
    }
}

pub fn all_events(thread: &Thread) -> Vec<EventEnvelope> {
    thread.logical_history().iter_events().cloned().collect()
}
