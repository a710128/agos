//! Scripted replay / live-switch ModelDriver for benchmark traces.
//!
//! Spec: docs/architecture/repository.md, docs/architecture/models.md

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use agos_domain::FinishReason;
use agos_model::{
    ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream, ToolCallDelta, ToolDefinition,
};
use serde_json::Value;

use crate::case::Step;
use crate::retry::{ModelErrorInfo, RetryAttemptRecord, RetryPolicy, is_retryable_error};

/// One scripted tool call produced during trace replay.
#[derive(Debug, Clone, PartialEq)]
pub struct ScriptedToolCall {
    /// Provider-side call id from the trace.
    pub id: String,
    /// Tool name.
    pub name: String,
    /// Tool arguments object.
    pub arguments: Value,
}

/// One scripted assistant response consumed during replay.
#[derive(Debug, Clone, PartialEq)]
pub struct ScriptedResponse {
    /// Optional assistant text.
    pub text: Option<String>,
    /// Tool calls requested by the assistant.
    pub tool_calls: Vec<ScriptedToolCall>,
}

impl ScriptedResponse {
    /// Build a scripted response from an assistant trace step.
    pub fn from_step(step: &Step) -> Self {
        Self {
            text: step.text.clone(),
            tool_calls: step
                .tool_calls
                .iter()
                .map(|call| ScriptedToolCall {
                    id: call.id.clone(),
                    name: call.name.clone(),
                    arguments: call.arguments.clone(),
                })
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DriverMode {
    Scripted,
    Live,
}

struct DriverState {
    mode: DriverMode,
    queue: VecDeque<ScriptedResponse>,
    scripted_requests: u64,
    live_requests: u64,
    live_limit: u64,
    max_steps_exceeded: bool,
    last_live_error: Option<ModelErrorInfo>,
    live_retries: u64,
    retry_events: Vec<RetryAttemptRecord>,
    max_call_attempts: u32,
}

/// Model driver that replays scripted trace responses and can switch to a
/// real driver for the read trace eval turn.
pub struct BenchDriver {
    state: Mutex<DriverState>,
    live: Option<Arc<dyn ModelDriver>>,
    model_name: String,
    retry: RetryPolicy,
}

impl BenchDriver {
    /// Construct a scripted driver with an optional live fallback driver.
    pub fn new(model_name: impl Into<String>, live: Option<Arc<dyn ModelDriver>>) -> Self {
        Self {
            state: Mutex::new(DriverState {
                mode: DriverMode::Scripted,
                queue: VecDeque::new(),
                scripted_requests: 0,
                live_requests: 0,
                live_limit: 0,
                max_steps_exceeded: false,
                last_live_error: None,
                live_retries: 0,
                retry_events: Vec::new(),
                max_call_attempts: 0,
            }),
            live,
            model_name: model_name.into(),
            retry: RetryPolicy::default(),
        }
    }

    /// Replace the live eval retry policy.
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, DriverState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Replace the scripted response queue for the next replay segment.
    pub fn set_scripted(&self, responses: Vec<ScriptedResponse>) {
        let mut state = self.lock();
        state.mode = DriverMode::Scripted;
        state.queue = responses.into_iter().collect();
    }

    /// Switch to the live driver, allowing up to `max_requests` model calls.
    pub fn set_live(&self, max_requests: u64) {
        let mut state = self.lock();
        state.mode = DriverMode::Live;
        state.queue.clear();
        state.live_requests = 0;
        state.live_limit = max_requests;
        state.max_steps_exceeded = false;
        state.last_live_error = None;
        state.live_retries = 0;
        state.retry_events.clear();
        state.max_call_attempts = 0;
    }

    /// Number of logical live model calls issued in the current live phase.
    pub fn live_requests(&self) -> u64 {
        self.lock().live_requests
    }

    /// Number of retry sleeps performed in the current live phase.
    pub fn live_retries(&self) -> u64 {
        self.lock().live_retries
    }

    /// Last terminal live model driver error, if any.
    pub fn last_live_error(&self) -> Option<ModelErrorInfo> {
        self.lock().last_live_error.clone()
    }

    /// Failed live attempt records in attempt order for the current live phase.
    pub fn retry_events(&self) -> Vec<RetryAttemptRecord> {
        self.lock().retry_events.clone()
    }

    /// Maximum attempts made by any single logical live model call (`0` when
    /// no live model call was attempted).
    pub fn max_call_attempts(&self) -> u32 {
        self.lock().max_call_attempts
    }

    /// Whether the live request limit was exceeded.
    pub fn max_steps_exceeded(&self) -> bool {
        self.lock().max_steps_exceeded
    }

    /// Number of scripted model requests served so far.
    pub fn scripted_requests(&self) -> u64 {
        self.lock().scripted_requests
    }

    fn record_live_error(&self, error: &ModelError, attempts: u32, retry_exhausted: bool) {
        self.lock().last_live_error =
            Some(ModelErrorInfo::from_error(error, attempts, retry_exhausted));
    }

    fn record_attempt(
        &self,
        error: &ModelError,
        call_index: u32,
        attempt: u32,
        retried: bool,
        retry_delay_ms: Option<u64>,
    ) {
        let mut state = self.lock();
        state.max_call_attempts = state.max_call_attempts.max(attempt);
        state.retry_events.push(RetryAttemptRecord::from_error(
            error,
            call_index,
            attempt,
            retried,
            retry_delay_ms,
        ));
    }

    fn record_call_success(&self, attempt: u32) {
        let mut state = self.lock();
        state.max_call_attempts = state.max_call_attempts.max(attempt);
    }

    fn attempt_live(
        live: &Arc<dyn ModelDriver>,
        input: &ModelInput,
        aliases: &HashMap<String, String>,
    ) -> Result<Vec<ModelEvent>, ModelError> {
        let mut stream = live.stream(input.clone())?;
        let mut events = Vec::new();
        while let Some(event) = stream.next_event() {
            match event {
                ModelEvent::Error(error) => return Err(error),
                ModelEvent::Completed {
                    finish_reason,
                    usage,
                } => {
                    events.push(ModelEvent::Completed {
                        finish_reason,
                        usage,
                    });
                    return Ok(events);
                }
                other => events.push(map_tool_call_event(other, aliases)),
            }
        }
        Err(
            ModelError::failed("model stream ended before a terminal event")
                .with_agos_code("stream_truncated")
                .with_retryable(true),
        )
    }
}

impl ModelDriver for BenchDriver {
    fn driver_name(&self) -> &str {
        "bench"
    }

    fn model_name(&self) -> &str {
        &self.model_name
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let (live, call_index, is_final_request) = {
            let mut state = self.lock();
            match state.mode {
                DriverMode::Scripted => {
                    state.scripted_requests += 1;
                    let response = state.queue.pop_front().ok_or_else(|| {
                        ModelError::driver("scripted replay exhausted: unexpected model request")
                    })?;
                    return Ok(Box::new(ScriptedStream::new(response)));
                }
                DriverMode::Live => {
                    state.live_requests += 1;
                    if state.live_requests > state.live_limit {
                        state.max_steps_exceeded = true;
                        let message = match &state.last_live_error {
                            Some(error) => format!(
                                "eval max_tool_steps exceeded (last live error: {})",
                                error.summary()
                            ),
                            None => "eval max_tool_steps exceeded".to_owned(),
                        };
                        return Err(
                            ModelError::driver(message).with_agos_code("max_tool_steps_exceeded")
                        );
                    }
                    let call_index = u32::try_from(state.live_requests).unwrap_or(u32::MAX);
                    let is_final_request = state.live_requests >= state.live_limit;
                    let live = self
                        .live
                        .clone()
                        .ok_or_else(|| ModelError::driver("live model driver is not configured"))?;
                    (live, call_index, is_final_request)
                }
            }
        };
        // OpenAI-compatible providers reject function names containing dots,
        // while the benchmark schema uses dotted tool names. Expose
        // provider-safe aliases to the live model and map tool-call names back
        // to the canonical dotted names before they reach the kernel.
        let mut aliases = HashMap::new();
        let tools: Vec<ToolDefinition> = input
            .tools()
            .iter()
            .map(|tool| {
                let alias = provider_tool_name(tool.name());
                if alias != tool.name() {
                    aliases.insert(alias.clone(), tool.name().to_owned());
                }
                let mut definition = ToolDefinition::new(alias, tool.parameters().clone());
                if let Some(description) = tool.description() {
                    definition = definition.with_description(description);
                }
                definition
            })
            .collect();
        let adapted = ModelInput::new(input.messages().to_vec())
            .with_tools(tools)
            .with_annotations(input.annotations().to_vec())
            .with_options(input.options().clone())
            .with_cancellation(input.cancellation().clone());

        let max_attempts = self.retry.max_retries.saturating_add(1);
        let mut attempt: u32 = 1;
        loop {
            if adapted.cancellation().is_cancelled() {
                return Err(ModelError::cancelled());
            }
            match Self::attempt_live(&live, &adapted, &aliases) {
                Ok(events) => {
                    self.record_call_success(attempt);
                    if is_final_request
                        && events
                            .iter()
                            .any(|event| matches!(event, ModelEvent::ToolCallDelta(_)))
                    {
                        self.lock().max_steps_exceeded = true;
                        let message = format!(
                            "eval max_tool_steps exceeded (tool calls returned on final allowed request {call_index})"
                        );
                        return Err(
                            ModelError::driver(message).with_agos_code("max_tool_steps_exceeded")
                        );
                    }
                    return Ok(Box::new(BufferedStream::new(events)));
                }
                Err(error) => {
                    if !is_retryable_error(&error) {
                        self.record_attempt(&error, call_index, attempt, false, None);
                        let returned = if error.retryable() {
                            error.clone().with_retryable(false)
                        } else {
                            error
                        };
                        self.record_live_error(&returned, attempt, false);
                        return Err(returned);
                    }
                    if attempt >= max_attempts {
                        self.record_attempt(&error, call_index, attempt, false, None);
                        let exhausted = retry_exhausted_error(&error, attempt);
                        self.record_live_error(&error, attempt, true);
                        return Err(exhausted);
                    }
                    let delay_ms = self.retry.delay_ms(
                        attempt,
                        self.live_requests()
                            .wrapping_mul(31)
                            .wrapping_add(u64::from(attempt)),
                        error.retry_after_ms(),
                    );
                    self.record_attempt(&error, call_index, attempt, true, Some(delay_ms));
                    {
                        let mut state = self.lock();
                        state.live_retries += 1;
                    }
                    self.retry.sleeper.sleep(Duration::from_millis(delay_ms));
                    if adapted.cancellation().is_cancelled() {
                        return Err(ModelError::cancelled());
                    }
                    attempt += 1;
                }
            }
        }
    }
}

fn retry_exhausted_error(error: &ModelError, attempts: u32) -> ModelError {
    let summary = format!(
        "eval model call failed after {attempts} attempt(s): {} (agos_code={:?}, http_status={:?}, provider_code={:?}, retryable={}, retry_after_ms={:?}, timeout={})",
        error,
        error.agos_code(),
        error.http_status(),
        error.provider_code(),
        error.retryable(),
        error.retry_after_ms(),
        error.is_timeout(),
    );
    let diagnostic = match error.diagnostic() {
        Some(diagnostic) => format!(
            "{diagnostic}; original_agos_code={:?}; attempts={attempts}",
            error.agos_code()
        ),
        None => format!(
            "original_agos_code={:?}; attempts={attempts}",
            error.agos_code()
        ),
    };
    ModelError::failed(summary)
        .with_agos_code("retry_exhausted")
        .with_retryable(false)
        .with_http_status(error.http_status())
        .with_provider_code(error.provider_code().map(str::to_owned))
        .with_retry_after_ms(error.retry_after_ms())
        .with_timeout(error.is_timeout())
        .with_diagnostic(diagnostic)
}

fn provider_tool_name(name: &str) -> String {
    name.chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

fn map_tool_call_event(event: ModelEvent, aliases: &HashMap<String, String>) -> ModelEvent {
    match event {
        ModelEvent::ToolCallDelta(delta) => {
            let mut mapped = ToolCallDelta::new(delta.index, delta.arguments_delta);
            if let Some(call_id) = delta.call_id {
                mapped = mapped.with_call_id(call_id);
            }
            if let Some(name) = delta.name {
                let name = aliases.get(&name).cloned().unwrap_or(name);
                mapped = mapped.with_name(name);
            }
            ModelEvent::ToolCallDelta(mapped)
        }
        other => other,
    }
}

struct BufferedStream {
    events: Vec<ModelEvent>,
}

impl BufferedStream {
    fn new(mut events: Vec<ModelEvent>) -> Self {
        events.reverse();
        Self { events }
    }
}

impl ModelStream for BufferedStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop()
    }
}

struct ScriptedStream {
    events: VecDeque<ModelEvent>,
}

impl ScriptedStream {
    fn new(response: ScriptedResponse) -> Self {
        let mut events = VecDeque::new();
        if let Some(text) = response.text
            && !text.is_empty()
        {
            events.push_back(ModelEvent::TextDelta { delta: text });
        }
        let has_tools = !response.tool_calls.is_empty();
        for (index, call) in response.tool_calls.into_iter().enumerate() {
            events.push_back(ModelEvent::ToolCallDelta(
                ToolCallDelta::new(index as u32, scripted_arguments(&call.arguments))
                    .with_call_id(call.id)
                    .with_name(call.name),
            ));
        }
        events.push_back(ModelEvent::Completed {
            finish_reason: if has_tools {
                FinishReason::ToolCalls
            } else {
                FinishReason::Stop
            },
            usage: None,
        });
        Self { events }
    }
}

fn scripted_arguments(arguments: &Value) -> String {
    if arguments.is_null() {
        "{}".to_owned()
    } else {
        agos_tools::canonical_json(arguments)
    }
}

impl ModelStream for ScriptedStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop_front()
    }
}
