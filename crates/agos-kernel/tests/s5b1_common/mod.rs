#![allow(dead_code, missing_docs)]

use agos_bot::memory::batch::{
    Batch, BatchActor, EntryDraft, EvidenceResolver, EvidenceSource, MemoryOp,
};
use agos_bot::memory::config::MemoryConfig;
use agos_bot::memory::model::{EntryOrigin, PagePath};
use agos_bot::memory::store::BotStore;
use agos_bot::{MemoryPluginFactory, MemorySubsystem, default_memory_registration};
use agos_domain::*;
use agos_kernel::{Kernel, KernelPorts, RuntimeHostConfig};
use agos_model::*;
use agos_plugin::{PluginFactory, PluginRegistry};
use agos_runtime_host::{HostClock, ManualClock};
use agos_storage::{Storage, StorageOptions};
use agos_thread::*;
use agos_tools::fakes::register_fake_echo;
use agos_tools::{ToolRuntime, ToolsPluginFactory};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

pub const START_MS: u64 = 1_700_000_000_000;
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

pub struct TempHome {
    pub dir: PathBuf,
}

impl TempHome {
    pub fn new() -> Self {
        let id = TEMP_COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("agos-s5b1-test-{}-{}", std::process::id(), id));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp home");
        Self { dir }
    }

    pub fn db_path(&self) -> PathBuf {
        self.dir.join("agos.db")
    }
}

impl Drop for TempHome {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub struct BlockGate {
    state: Mutex<BlockState>,
    cv: Condvar,
}

#[derive(Default)]
struct BlockState {
    entered: bool,
    released: bool,
    cancelled: bool,
}

impl BlockGate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(BlockState::default()),
            cv: Condvar::new(),
        })
    }

    pub fn wait_entered(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap();
        while !state.entered {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (next, _) = self.cv.wait_timeout(state, remaining).unwrap();
            state = next;
        }
        true
    }

    pub fn release(&self) {
        let mut state = self.state.lock().unwrap();
        state.released = true;
        self.cv.notify_all();
    }

    fn enter_and_wait(&self, cancel: &CancellationToken) -> bool {
        {
            let mut state = self.state.lock().unwrap();
            state.entered = true;
            self.cv.notify_all();
        }
        let watcher = Arc::new((Mutex::new(false), Condvar::new()));
        let weak_cancel_state = Arc::clone(&watcher);
        let cancel_state = Arc::clone(&watcher);
        cancel.on_cancel(move || {
            let mut flag = cancel_state.0.lock().unwrap();
            *flag = true;
            cancel_state.1.notify_all();
        });
        let mut state = self.state.lock().unwrap();
        loop {
            let cancelled = cancel.is_cancelled() || *weak_cancel_state.0.lock().unwrap();
            if state.released || cancelled {
                state.cancelled = cancelled;
                return !cancelled;
            }
            let (next, _) = self
                .cv
                .wait_timeout(state, Duration::from_millis(5))
                .unwrap();
            state = next;
        }
    }
}

pub enum TestReply {
    Text(String),
    ToolCalls(Vec<(String, String)>),
    Error(ModelError),
    Block {
        gate: Arc<BlockGate>,
        text: String,
    },
    BlockToolCalls {
        gate: Arc<BlockGate>,
        calls: Vec<(String, String)>,
    },
}

pub struct RoutingDriver {
    pub name: String,
    pub model: String,
    pub roles: Mutex<BTreeMap<String, VecDeque<TestReply>>>,
    pub calls: Mutex<Vec<(String, ModelInput)>>,
}

impl RoutingDriver {
    pub fn new(name: &str) -> Arc<Self> {
        Arc::new(Self {
            name: name.to_owned(),
            model: name.to_owned(),
            roles: Mutex::new(BTreeMap::new()),
            calls: Mutex::new(Vec::new()),
        })
    }

    pub fn push_main(&self, reply: TestReply) {
        self.push("main", reply);
    }

    pub fn push_recall(&self, reply: TestReply) {
        self.push("recall", reply);
    }

    pub fn push_collect(&self, reply: TestReply) {
        self.push("collect", reply);
    }

    pub fn push_tidy(&self, reply: TestReply) {
        self.push("tidy", reply);
    }

    fn push(&self, role: &str, reply: TestReply) {
        self.roles
            .lock()
            .unwrap()
            .entry(role.to_owned())
            .or_default()
            .push_back(reply);
    }

    pub fn call_count(&self, role: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(r, _)| r == role)
            .count()
    }

    pub fn inputs(&self, role: &str) -> Vec<ModelInput> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(r, _)| r == role)
            .map(|(_, input)| input.clone())
            .collect()
    }

    fn classify(input: &ModelInput) -> String {
        for special in special_blocks(input) {
            if let SpecialPayload::TaskInstruction(payload) = &special.payload {
                return match payload.task_kind {
                    TaskInstructionKind::Collect => "collect".to_owned(),
                    TaskInstructionKind::Tidy => "tidy".to_owned(),
                    TaskInstructionKind::Recall => "recall".to_owned(),
                };
            }
        }
        "main".to_owned()
    }
}

/// Test-only routing wrapper: main driver handles main-role requests while
/// background roles use the separate bg driver. Forks inherit the source
/// thread's driver (this wrapper), preserving the same model identity while
/// still routing recall/collector/tidy roles to the scripted bg queues.
pub struct CombinedRoutingDriver {
    main: Arc<RoutingDriver>,
    bg: Arc<RoutingDriver>,
}

impl ModelDriver for CombinedRoutingDriver {
    fn driver_name(&self) -> &str {
        &self.main.name
    }

    fn model_name(&self) -> &str {
        &self.main.model
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let role = RoutingDriver::classify(&input);
        if role == "main" {
            self.main.stream(input)
        } else {
            self.bg.stream(input)
        }
    }
}

impl ModelDriver for RoutingDriver {
    fn driver_name(&self) -> &str {
        &self.name
    }

    fn model_name(&self) -> &str {
        &self.model
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let role = Self::classify(&input);
        let reply = {
            let mut roles = self.roles.lock().unwrap();
            let queue = roles.entry(role.clone()).or_default();
            queue.pop_front()
        };
        self.calls
            .lock()
            .unwrap()
            .push((role.clone(), input.clone()));
        let Some(reply) = reply else {
            return Err(ModelError::driver(format!(
                "no scripted reply for role {role}"
            )));
        };
        let mut events = VecDeque::new();
        let mut gate: Option<Arc<BlockGate>> = None;
        match reply {
            TestReply::Text(text) => {
                events.push_back(ModelEvent::TextDelta { delta: text });
                events.push_back(ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                });
            }
            TestReply::ToolCalls(calls) => {
                for (index, (name, args)) in calls.into_iter().enumerate() {
                    events.push_back(ModelEvent::ToolCallDelta(
                        ToolCallDelta::new(index as u32, args)
                            .with_call_id(format!("provider-{index}"))
                            .with_name(name),
                    ));
                }
                events.push_back(ModelEvent::Completed {
                    finish_reason: FinishReason::ToolCalls,
                    usage: None,
                });
            }
            TestReply::Error(error) => {
                events.push_back(ModelEvent::Error(error));
            }
            TestReply::Block { gate: g, text } => {
                gate = Some(g);
                events.push_back(ModelEvent::TextDelta { delta: text });
                events.push_back(ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                });
            }
            TestReply::BlockToolCalls { gate: g, calls } => {
                gate = Some(g);
                for (index, (name, args)) in calls.into_iter().enumerate() {
                    events.push_back(ModelEvent::ToolCallDelta(
                        ToolCallDelta::new(index as u32, args)
                            .with_call_id(format!("provider-{index}"))
                            .with_name(name),
                    ));
                }
                events.push_back(ModelEvent::Completed {
                    finish_reason: FinishReason::ToolCalls,
                    usage: None,
                });
            }
        }
        let cancel = input.cancellation();
        Ok(Box::new(TestStream {
            events,
            cancelled: false,
            cancel: cancel.clone(),
            gate,
        }))
    }
}

struct TestStream {
    events: VecDeque<ModelEvent>,
    cancelled: bool,
    cancel: CancellationToken,
    gate: Option<Arc<BlockGate>>,
}

impl ModelStream for TestStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        if let Some(gate) = self.gate.take()
            && !gate.enter_and_wait(&self.cancel)
        {
            self.cancelled = true;
            self.events.clear();
            return Some(ModelEvent::Error(ModelError::cancelled()));
        }
        if self.cancel.is_cancelled() && !self.cancelled {
            self.cancelled = true;
            self.events.clear();
            return Some(ModelEvent::Error(ModelError::cancelled()));
        }
        if self.cancelled {
            return None;
        }
        self.events.pop_front()
    }
}

pub struct AcceptAll;

impl EvidenceResolver for AcceptAll {
    fn resolve(&self, _bot_id: &BotId, _evidence: &str) -> EvidenceSource {
        EvidenceSource::UserOrClient
    }
}

pub fn seed_memory(
    home: &Path,
    bot_id: &BotId,
    ids: &DeterministicIdGenerator,
    pages: &[(&str, &str, &str)],
) {
    let evidence = ids.next_message_id().to_string();
    let mut store = BotStore::open(home, bot_id, Arc::new(AcceptAll)).expect("open seed store");
    let mut ops = Vec::new();
    for (page, summary, body) in pages {
        ops.push(MemoryOp::AddEntry {
            target: PagePath::parse(page).expect("page path"),
            draft: EntryDraft::new(
                "2027-01-01",
                EntryOrigin::Collect,
                vec![evidence.clone()],
                format!("{summary}\n{body}"),
            ),
        });
        let _ = summary;
    }
    if !ops.is_empty() {
        store
            .commit(Batch::new(BatchActor::Collector).with_ops(ops))
            .expect("seed commit");
    }
}

pub fn seed_memory_plain(home: &Path, bot_id: &BotId, pages: &[(&str, &str)]) {
    let ids = DeterministicIdGenerator::new(START_MS);
    let evidence = ids.next_message_id().to_string();
    let mut store = BotStore::open(home, bot_id, Arc::new(AcceptAll)).expect("open seed store");
    let mut ops = Vec::new();
    for (page, body) in pages {
        ops.push(MemoryOp::AddEntry {
            target: PagePath::parse(page).expect("page path"),
            draft: EntryDraft::new(
                "2027-01-01",
                EntryOrigin::Collect,
                vec![evidence.clone()],
                *body,
            ),
        });
    }
    store
        .commit(Batch::new(BatchActor::Collector).with_ops(ops))
        .expect("seed commit");
}

pub fn with_tools() -> Arc<ToolRuntime> {
    let mut runtime = ToolRuntime::new();
    assert!(register_fake_echo(&mut runtime));
    Arc::new(runtime)
}

#[allow(clippy::too_many_arguments)]
pub fn assemble_memory(
    home: &TempHome,
    main: Arc<RoutingDriver>,
    bg: Arc<RoutingDriver>,
    clock: &Arc<ManualClock>,
    ids: &Arc<DeterministicIdGenerator>,
    runtime_config: RuntimeHostConfig,
    memory_config: MemoryConfig,
    tools: Option<Arc<ToolRuntime>>,
    history_override: Option<Arc<dyn HistorySource>>,
) -> (Kernel, Arc<MemorySubsystem>) {
    assemble_memory_paths(
        &home.dir,
        &home.db_path(),
        main,
        bg,
        clock,
        ids,
        runtime_config,
        memory_config,
        tools,
        history_override,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn assemble_memory_paths(
    home_dir: &Path,
    db_path: &Path,
    main: Arc<RoutingDriver>,
    bg: Arc<RoutingDriver>,
    clock: &Arc<ManualClock>,
    ids: &Arc<DeterministicIdGenerator>,
    runtime_config: RuntimeHostConfig,
    memory_config: MemoryConfig,
    tools: Option<Arc<ToolRuntime>>,
    history_override: Option<Arc<dyn HistorySource>>,
) -> (Kernel, Arc<MemorySubsystem>) {
    let storage = Storage::open_with_options(
        db_path,
        StorageOptions {
            queue_capacity: 4096,
            manual_writer: false,
        },
    )
    .expect("open storage");
    let clock_trait: Arc<dyn HostClock> = Arc::clone(clock) as Arc<dyn HostClock>;
    let ids_trait: Arc<dyn IdGenerator> = Arc::clone(ids) as Arc<dyn IdGenerator>;
    let combined: Arc<dyn ModelDriver> = Arc::new(CombinedRoutingDriver {
        main: Arc::clone(&main),
        bg: Arc::clone(&bg),
    });
    let ports = KernelPorts::new(
        storage,
        Arc::clone(&combined),
        clock_trait,
        ids_trait,
        runtime_config,
    )
    .with_background_driver(Some(Arc::clone(&combined)))
    .expect("background driver");
    let hook_host = ports.hook_host();
    let history: Arc<dyn HistorySource> = history_override
        .unwrap_or_else(|| Arc::new(ports.history_port()) as Arc<dyn HistorySource>);
    let memory = Arc::new(
        MemorySubsystem::new(memory_config, home_dir.to_path_buf(), hook_host, history)
            .expect("memory"),
    );
    let mut factories: Vec<Arc<dyn PluginFactory>> = Vec::new();
    let mut defaults = Vec::new();
    if let Some(tools) = tools {
        factories.push(ToolsPluginFactory::shared(tools));
        defaults.push(BotPluginRegistration::new(
            PluginId::new("tools").expect("tools plugin id"),
            PluginVersion::new(1, 0, 0),
            JsonValue::Object(Default::default()),
        ));
    }
    factories.push(MemoryPluginFactory::shared(Arc::clone(&memory)));
    defaults.push(default_memory_registration());
    let registry = PluginRegistry::try_from_factories(factories).expect("plugin registry");
    let ports = ports
        .with_plugin_data_root(home_dir.join("plugin-data"))
        .with_default_plugins(defaults);
    let kernel = Kernel::assemble(ports, registry).expect("assemble kernel");
    (kernel, memory)
}

pub fn predicted_bot(ids: &Arc<DeterministicIdGenerator>) -> BotId {
    let clone = (**ids).clone();
    clone.next_bot_id()
}

pub fn make_item(ids: &dyn IdGenerator, clock: &ManualClock, text: &str) -> InboxItem {
    let id = ids.next_message_id();
    InboxItem::new(
        id.clone(),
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
        format!("dedup-{}", id.as_str()),
        Timestamp::from_unix_millis(clock.now_ms()),
    )
}

pub fn wait_until<F: FnMut() -> bool>(timeout: Duration, mut predicate: F) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if predicate() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

pub fn wait_final_text(
    kernel: &Kernel,
    bot_id: &BotId,
    thread_id: &ThreadId,
    expected: &str,
) -> bool {
    wait_until(Duration::from_secs(5), || {
        let Ok(snapshot) = kernel.thread_history(bot_id, thread_id, HistoryQuery::default()) else {
            return false;
        };
        let found = snapshot.page.messages.iter().rev().any(|message| {
            matches!(message.source, MessageSource::Model)
                && message
                    .content
                    .iter()
                    .filter_map(|block| block.text_content())
                    .collect::<String>()
                    .contains(expected)
        });
        found
            && kernel
                .thread_handle(thread_id)
                .is_some_and(|handle| handle.is_lane_idle())
    })
}

pub fn wait_idle(kernel: &Kernel) -> IdleStatus {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = kernel.wait_for_extension_idle(Duration::from_millis(50));
        if matches!(status, IdleStatus::Idle | IdleStatus::ParkedRemain { .. }) {
            return status;
        }
        if Instant::now() >= deadline {
            return status;
        }
    }
}

pub fn memory_root(home: &TempHome, bot_id: &BotId) -> PathBuf {
    agos_bot::memory::store::memory_root_for(&home.dir, bot_id)
}

pub fn journal_lines(
    home: &TempHome,
    bot_id: &BotId,
) -> Vec<agos_bot::memory::journal::JournalLine> {
    let root = memory_root(home, bot_id);
    let mut lines = Vec::new();
    let _ = agos_bot::memory::journal::visit_journal(&root, None, None, |line| {
        lines.push(line.clone());
        true
    });
    lines
}

pub fn open_inspect(home: &TempHome, bot_id: &BotId) -> Option<BotStore> {
    BotStore::open(&home.dir, bot_id, Arc::new(AcceptAll)).ok()
}

pub fn pending_count(home: &TempHome, bot_id: &BotId) -> usize {
    match open_inspect(home, bot_id) {
        Some(store) => store.state().pending.len(),
        None => 0,
    }
}

pub fn json_escape(value: &str) -> String {
    let mut out = String::new();
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other if other.is_control() => out.push(' '),
            other => out.push(other),
        }
    }
    out
}

pub fn noop_collect_json(summary: &str) -> String {
    format!(
        "{{\"summary\":\"{}\",\"writes\":[],\"layout\":null}}",
        json_escape(summary)
    )
}

pub fn add_fact_json(msg_id: &MessageId, summary: &str, body: &str) -> String {
    format!(
        "{{\"summary\":\"{}\",\"writes\":[{{\"op\":\"add\",\"kind\":\"facts\",\"body\":\"{}\\n{}\",\"evidence\":[\"{}\"]}}],\"layout\":null}}",
        json_escape(summary),
        json_escape(summary),
        json_escape(body),
        json_escape(msg_id.as_str())
    )
}

pub fn input_full_text(input: &ModelInput) -> String {
    let mut out = String::new();
    for section in input.system_sections() {
        out.push_str(&section.content);
        out.push('\n');
    }
    for message in input.messages() {
        for block in &message.content {
            if let Some(text) = block.text_content() {
                out.push_str(text);
                out.push('\n');
            }
            if let ContentBlock::ToolResult { content, .. } = block {
                out.push_str(content);
                out.push('\n');
            }
            if let ContentBlock::Special(special) = block
                && let Ok(rendered) = render_special(special)
            {
                out.push_str(&rendered);
                out.push('\n');
            }
        }
    }
    out
}

pub fn special_blocks(input: &ModelInput) -> Vec<&SpecialBlock> {
    input
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) => Some(special),
            _ => None,
        })
        .collect()
}

pub fn special_rendered(input: &ModelInput, kind: SpecialKind) -> Vec<String> {
    special_blocks(input)
        .into_iter()
        .filter(|special| special.kind == kind)
        .filter_map(|special| render_special(special).ok())
        .collect()
}

pub fn latest_memory_context_body(input: &ModelInput) -> Option<String> {
    memory_context_bodies(input).into_iter().last()
}

pub fn memory_context_bodies(input: &ModelInput) -> Vec<String> {
    special_blocks(input)
        .into_iter()
        .filter_map(|special| match &special.payload {
            SpecialPayload::MemoryContext(payload) => Some(payload.body.clone()),
            _ => None,
        })
        .collect()
}

pub fn tool_permissions_messages(input: &ModelInput) -> Vec<String> {
    special_blocks(input)
        .into_iter()
        .filter_map(|special| match &special.payload {
            SpecialPayload::ToolPermissions(payload) => Some(payload.message.clone()),
            _ => None,
        })
        .collect()
}

pub fn marker_count(input: &ModelInput, marker: &str) -> usize {
    input_full_text(input).matches(marker).count()
}

pub fn default_runtime() -> RuntimeHostConfig {
    RuntimeHostConfig::default()
}

pub fn persist_bot_plugin(db_path: &Path, bot_id: &BotId, registration: BotPluginRegistration) {
    let mut storage = Storage::open(db_path).expect("open storage for plugin registration");
    let payload = EventPayload::BotPluginRegistered(BotPluginRegisteredPayload {
        plugin_id: registration.plugin_id,
        version: registration.version,
        config: registration.config,
    });
    let batch = BotEventBatch::new(
        bot_id.clone(),
        vec![EventEnvelope::for_bot(
            bot_id.clone(),
            Timestamp::from_unix_millis(START_MS + 500),
            payload,
        )],
    )
    .expect("plugin registration batch");
    storage.enqueue_bot(batch).expect("enqueue registration");
    storage.flush().expect("flush registration");
    storage.shutdown().expect("shutdown registration storage");
}
