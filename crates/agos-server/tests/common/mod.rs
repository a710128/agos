#![allow(dead_code, missing_docs)]

use agos_cli::Client;
use agos_domain::{ContentBlock, Delivery, FinishReason, MessageSource, Provenance, ThreadId};
use agos_model::{
    MockDriver, MockOutcome, MockScript, MockStep, ModelDriver, ModelError, ModelInput, ModelStream,
};
use agos_protocol::{BotCreateParams, BotInfo, ThreadCreateParams, ThreadGetResult, ThreadInfo};
use agos_server::config::ServerConfig;
use agos_server::{Server, ServerBuilder};
use agos_testkit::TestHome;
use agos_tools::ToolRuntime;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub const TIMEOUT: Duration = Duration::from_secs(5);

pub fn response_text(chunks: &[&str]) -> MockStep {
    MockStep::new(MockOutcome::response(
        chunks.iter().map(|chunk| chunk.to_string()),
        FinishReason::Stop,
    ))
}

pub fn response_tool_calls(calls: Vec<(&str, String)>) -> MockStep {
    use agos_model::ToolCallDelta;
    let deltas: Vec<agos_model::ToolCallDelta> = calls
        .into_iter()
        .enumerate()
        .map(|(index, (name, args))| {
            ToolCallDelta::new(index as u32, args)
                .with_call_id(format!("provider-{index}"))
                .with_name(name)
        })
        .collect();
    MockStep::new(
        MockOutcome::response(Vec::<String>::new(), FinishReason::ToolCalls)
            .with_tool_call_deltas(deltas),
    )
}

pub fn mock_driver(steps: Vec<MockStep>) -> Arc<dyn ModelDriver> {
    Arc::new(MockDriver::new(MockScript::new(steps)))
}

type FnStep = Box<dyn Fn(&ModelInput, usize) -> MockStep + Send + Sync>;
type ToolConfigurator = Box<dyn FnOnce(&mut ToolRuntime) + Send>;

/// Dynamic driver whose next MockStep is derived from each accepted input.
pub struct FnDriver {
    name: String,
    model: String,
    step: FnStep,
    calls: AtomicUsize,
    inputs: Mutex<Vec<ModelInput>>,
}

impl FnDriver {
    pub fn new(
        name: &str,
        step: impl Fn(&ModelInput, usize) -> MockStep + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            name: name.to_owned(),
            model: name.to_owned(),
            step: Box::new(step),
            calls: AtomicUsize::new(0),
            inputs: Mutex::new(Vec::new()),
        })
    }

    pub fn inputs(&self) -> Vec<ModelInput> {
        self.inputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl ModelDriver for FnDriver {
    fn driver_name(&self) -> &str {
        &self.name
    }

    fn model_name(&self) -> &str {
        &self.model
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        self.inputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(input.clone());
        let step = (self.step)(&input, index);
        let driver = MockDriver::new(MockScript::new(vec![step]));
        driver.stream(input)
    }
}

/// Recording wrapper over MockDriver for asserting model inputs/tool schemas.
pub struct RecordingMock {
    inner: MockDriver,
    inputs: Mutex<Vec<ModelInput>>,
}

impl RecordingMock {
    pub fn new(steps: Vec<MockStep>) -> Arc<Self> {
        Arc::new(Self {
            inner: MockDriver::new(MockScript::new(steps)),
            inputs: Mutex::new(Vec::new()),
        })
    }

    pub fn inputs(&self) -> Vec<ModelInput> {
        self.inputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl ModelDriver for RecordingMock {
    fn driver_name(&self) -> &str {
        self.inner.driver_name()
    }

    fn model_name(&self) -> &str {
        self.inner.model_name()
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        self.inputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(input.clone());
        self.inner.stream(input)
    }
}

pub fn base_config(home: &TestHome) -> ServerConfig {
    let mut config = ServerConfig::for_home(home.path());
    config.memory.enabled = false;
    config
}

pub struct TestServer {
    pub home: TestHome,
    pub server: Server,
    pub client: Client,
}

impl TestServer {
    pub fn start(config: ServerConfig, main: Arc<dyn ModelDriver>) -> Self {
        let home = TestHome::new();
        let mut config = config;
        config.home = home.path().to_path_buf();
        let server = ServerBuilder::new(config)
            .main_driver(main)
            .start()
            .expect("start server");
        let client = Client::connect(server.socket_path()).expect("connect client");
        Self {
            home,
            server,
            client,
        }
    }

    pub fn start_with(
        main: Arc<dyn ModelDriver>,
        configure: impl FnOnce(&mut ToolRuntime) + Send + 'static,
    ) -> Self {
        let home = TestHome::new();
        let config = base_config(&home);
        let server = ServerBuilder::new(config)
            .main_driver(main)
            .configure_tools(configure)
            .start()
            .expect("start server");
        let client = Client::connect(server.socket_path()).expect("connect client");
        Self {
            home,
            server,
            client,
        }
    }

    pub fn socket_path(&self) -> PathBuf {
        self.server.socket_path().to_path_buf()
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.server.shutdown();
    }
}

pub fn create_bot(client: &Client, name: Option<&str>, priority: Option<u8>) -> BotInfo {
    client
        .bot_create(
            &BotCreateParams {
                name: name.map(str::to_owned),
                priority,
            },
            Some(TIMEOUT),
        )
        .expect("bot.create")
        .bot
}

pub fn create_thread(
    client: &Client,
    bot_id: &agos_domain::BotId,
    title: Option<&str>,
) -> ThreadInfo {
    client
        .thread_create(
            &ThreadCreateParams {
                bot_id: bot_id.clone(),
                title: title.map(str::to_owned),
                priority: None,
            },
            Some(TIMEOUT),
        )
        .expect("thread.create")
        .thread
}

pub fn send_user(client: &Client, thread_id: &ThreadId, text: &str) -> agos_domain::MessageId {
    client
        .send_text(thread_id, text, None, None, None, Some(TIMEOUT))
        .expect("send")
        .message_id
}

pub fn wait_thread_text(client: &Client, thread_id: &ThreadId, expected: &str) -> bool {
    agos_testkit::wait_until(TIMEOUT, || {
        let Ok(result) = client.thread_get(
            &agos_protocol::ThreadGetParams {
                thread_id: thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        ) else {
            return false;
        };
        result.messages.iter().rev().any(|message| {
            matches!(message.source, MessageSource::Model)
                && message
                    .content
                    .iter()
                    .filter_map(|block| block.text_content())
                    .collect::<String>()
                    .contains(expected)
        })
    })
}

pub fn wait_message_count(
    client: &Client,
    thread_id: &ThreadId,
    count: usize,
) -> Option<ThreadGetResult> {
    let mut last = None;
    let ok = agos_testkit::wait_until(TIMEOUT, || {
        let Ok(result) = client.thread_get(
            &agos_protocol::ThreadGetParams {
                thread_id: thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        ) else {
            return false;
        };
        let enough = result.messages.len() >= count;
        last = Some(result);
        enough
    });
    ok.then_some(last.unwrap())
}

pub fn wait_until<F: FnMut() -> bool>(timeout: Duration, predicate: F) -> bool {
    agos_testkit::wait_until(timeout, predicate)
}

pub fn user_content(text: &str) -> Vec<ContentBlock> {
    vec![ContentBlock::text(text, Provenance::User)]
}

pub fn user_send_params(
    thread_id: &ThreadId,
    text: &str,
    delivery: Option<Delivery>,
    wake: Option<bool>,
) -> agos_protocol::ThreadSendParams {
    agos_protocol::ThreadSendParams {
        thread_id: thread_id.clone(),
        content: user_content(text),
        delivery,
        wake,
        dedup_key: None,
        metadata: None,
    }
}

pub fn start_server(
    home: &TestHome,
    mut config: ServerConfig,
    main: Arc<dyn ModelDriver>,
    background: Option<Arc<dyn ModelDriver>>,
    configure: Option<ToolConfigurator>,
) -> (Server, Client) {
    config.home = home.path().to_path_buf();
    let mut builder = ServerBuilder::new(config).main_driver(main);
    if let Some(background) = background {
        builder = builder.background_driver(background);
    }
    if let Some(configure) = configure {
        builder = builder.configure_tools(configure);
    }
    let server = builder.start().expect("start server");
    let client = Client::connect(server.socket_path()).expect("connect client");
    (server, client)
}

struct BlockingState {
    entered: usize,
    permits: usize,
    open: bool,
}

struct BlockingInner {
    state: Mutex<BlockingState>,
    cv: Condvar,
}

/// Blocking test driver whose streams wait for controlled release permits.
pub struct BlockingDriver {
    inner: Arc<BlockingInner>,
}

impl BlockingDriver {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(BlockingInner {
                state: Mutex::new(BlockingState {
                    entered: 0,
                    permits: 0,
                    open: false,
                }),
                cv: Condvar::new(),
            }),
        })
    }

    pub fn wait_entered(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.inner.state.lock().unwrap();
        while state.entered < count {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, _) = self.inner.cv.wait_timeout(state, remaining).unwrap();
            state = guard;
        }
        true
    }

    pub fn release(&self, count: usize) {
        let mut state = self.inner.state.lock().unwrap();
        state.permits += count;
        self.inner.cv.notify_all();
    }

    pub fn open_all(&self) {
        let mut state = self.inner.state.lock().unwrap();
        state.open = true;
        self.inner.cv.notify_all();
    }

    pub fn entered(&self) -> usize {
        self.inner.state.lock().unwrap().entered
    }
}

impl ModelDriver for BlockingDriver {
    fn driver_name(&self) -> &str {
        "blocking"
    }

    fn model_name(&self) -> &str {
        "blocking"
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        Ok(Box::new(BlockingStream {
            inner: Arc::clone(&self.inner),
            cancellation: input.cancellation().clone(),
            entered: false,
            stage: 0,
        }))
    }
}

struct BlockingStream {
    inner: Arc<BlockingInner>,
    cancellation: agos_model::CancellationToken,
    entered: bool,
    stage: u8,
}

impl ModelStream for BlockingStream {
    fn next_event(&mut self) -> Option<agos_model::ModelEvent> {
        if !self.entered {
            self.entered = true;
            self.inner.state.lock().unwrap().entered += 1;
            self.inner.cv.notify_all();
        }
        if self.stage == 0 {
            let mut state = self.inner.state.lock().unwrap();
            loop {
                if self.cancellation.is_cancelled() {
                    return Some(agos_model::ModelEvent::Error(ModelError::cancelled()));
                }
                if state.open {
                    break;
                }
                if state.permits > 0 {
                    state.permits -= 1;
                    break;
                }
                let (guard, _) = self
                    .inner
                    .cv
                    .wait_timeout(state, Duration::from_millis(5))
                    .unwrap();
                state = guard;
            }
            drop(state);
            self.stage = 1;
            return Some(agos_model::ModelEvent::TextDelta {
                delta: "blocked-ok".to_owned(),
            });
        }
        if self.stage == 1 {
            self.stage = 2;
            return Some(agos_model::ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            });
        }
        None
    }
}
