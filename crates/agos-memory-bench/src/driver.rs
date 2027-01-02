//! Scripted / live-switch ModelDriver for benchmark traces.
//!
//! Spec: docs/architecture/testing.md, docs/architecture/models.md, bench/memory/README.md

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use agos_domain::{ContentBlock, FinishReason, Message, MessageSource, Provenance};
use agos_model::{
    CancellationToken, ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream, ProjectedRole,
    ToolCallDelta, ToolDefinition, projected_role,
};
use serde_json::Value;

use crate::case::Step;
use crate::retry::{ModelErrorInfo, RetryAttemptRecord, RetryPolicy, is_retryable_error};

/// One scripted tool call produced during trace playback.
#[derive(Debug, Clone, PartialEq)]
pub struct ScriptedToolCall {
    /// Provider-side call id from the trace.
    pub id: String,
    /// Tool name.
    pub name: String,
    /// Tool arguments object.
    pub arguments: Value,
}

/// One scripted assistant response consumed during trace playback.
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
    EvalScripted,
    Live,
}

struct DriverState {
    mode: DriverMode,
    queue: VecDeque<ScriptedResponse>,
    scripted_requests: u64,
    eval_requests: u64,
    eval_request_limit: u64,
    max_tool_steps: usize,
    max_steps_exceeded: bool,
    last_live_error: Option<ModelErrorInfo>,
    live_retries: u64,
    retry_events: Vec<RetryAttemptRecord>,
    max_call_attempts: u32,
    eval_cancel: Option<CancellationToken>,
}

/// Model driver that plays scripted trace responses and can switch to a
/// live driver for the read trace eval turn.
pub struct BenchDriver {
    state: Mutex<DriverState>,
    live: Option<Arc<dyn ModelDriver>>,
    model_name: String,
    retry: RetryPolicy,
    timeout: Duration,
}

impl BenchDriver {
    /// Construct a scripted driver with an optional live fallback driver.
    pub fn new(model_name: impl Into<String>, live: Option<Arc<dyn ModelDriver>>) -> Self {
        Self {
            state: Mutex::new(DriverState {
                mode: DriverMode::Scripted,
                queue: VecDeque::new(),
                scripted_requests: 0,
                eval_requests: 0,
                eval_request_limit: 0,
                max_tool_steps: 0,
                max_steps_exceeded: false,
                last_live_error: None,
                live_retries: 0,
                retry_events: Vec::new(),
                max_call_attempts: 0,
                eval_cancel: None,
            }),
            live,
            model_name: model_name.into(),
            retry: RetryPolicy::default(),
            timeout: Duration::from_secs(crate::DEFAULT_TIMEOUT_SECS),
        }
    }

    /// Replace the live eval retry policy.
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    /// Replace the per-call timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, DriverState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Replace the scripted response queue for the next trace segment.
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
        state.eval_requests = 0;
        state.eval_request_limit = max_requests;
        state.max_tool_steps = max_requests.saturating_sub(1) as usize;
        state.max_steps_exceeded = false;
        state.last_live_error = None;
        state.live_retries = 0;
        state.retry_events.clear();
        state.max_call_attempts = 0;
        state.eval_cancel = None;
    }

    /// Prepare the live eval turn with the effective tool-step cap.
    pub fn prepare_eval_live(&self, max_tool_steps: usize, cancel: CancellationToken) {
        self.set_live(max_tool_steps as u64 + 1);
        let mut state = self.lock();
        state.max_tool_steps = max_tool_steps;
        state.eval_cancel = Some(cancel);
    }

    /// Prepare a scripted eval turn with the effective tool-step cap.
    pub fn prepare_eval_scripted(
        &self,
        responses: Vec<ScriptedResponse>,
        max_tool_steps: usize,
        cancel: CancellationToken,
    ) {
        let mut state = self.lock();
        state.mode = DriverMode::EvalScripted;
        state.queue = responses.into_iter().collect();
        state.eval_requests = 0;
        state.eval_request_limit = max_tool_steps as u64 + 1;
        state.max_tool_steps = max_tool_steps;
        state.max_steps_exceeded = false;
        state.last_live_error = None;
        state.live_retries = 0;
        state.retry_events.clear();
        state.max_call_attempts = 0;
        state.eval_cancel = Some(cancel);
    }

    /// Number of logical live model calls issued in the current eval phase.
    pub fn live_requests(&self) -> u64 {
        self.lock().eval_requests
    }

    /// Number of retry sleeps performed in the current eval phase.
    pub fn live_retries(&self) -> u64 {
        self.lock().live_retries
    }

    /// Last terminal live model driver error, if any.
    pub fn last_live_error(&self) -> Option<ModelErrorInfo> {
        self.lock().last_live_error.clone()
    }

    /// Failed live attempt records in attempt order for the current eval phase.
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
}

/// Buffer one model stream attempt in a worker thread with a hard timeout and
/// cooperative cancellation. No partial output is returned when the stream
/// fails or ends before its terminal event.
pub(crate) fn attempt_buffered(
    driver: Arc<dyn ModelDriver>,
    input: ModelInput,
    timeout: Duration,
    external_cancel: Option<&CancellationToken>,
) -> Result<Vec<ModelEvent>, ModelError> {
    let kernel_cancel = input.cancellation().clone();
    if kernel_cancel.is_cancelled() || external_cancel.is_some_and(|token| token.is_cancelled()) {
        return Err(ModelError::cancelled());
    }
    let attempt_cancel = CancellationToken::new();
    {
        let token = attempt_cancel.clone();
        kernel_cancel.on_cancel(move || token.cancel());
    }
    if let Some(external) = external_cancel {
        let token = attempt_cancel.clone();
        let external = external.clone();
        external.on_cancel(move || token.cancel());
    }
    let adapted = input.with_cancellation(attempt_cancel.clone());
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let result = (|| -> Result<Vec<ModelEvent>, ModelError> {
            let mut stream = driver.stream(adapted)?;
            let mut events = Vec::new();
            while let Some(event) = stream.next_event() {
                match event {
                    ModelEvent::Error(error) => return Err(error),
                    ModelEvent::Completed { .. } => {
                        events.push(event);
                        return Ok(events);
                    }
                    other => events.push(other),
                }
            }
            Err(
                ModelError::failed("model stream ended before a terminal event")
                    .with_agos_code("stream_truncated")
                    .with_retryable(true),
            )
        })();
        let _ = sender.send(result);
    });
    match receiver.recv_timeout(timeout) {
        Ok(result) => result,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            attempt_cancel.cancel();
            Err(ModelError::failed(format!(
                "model call timed out after {}ms",
                timeout.as_millis()
            ))
            .with_agos_code("timeout")
            .with_timeout(true)
            .with_retryable(true))
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(ModelError::driver(
            "model worker terminated without a result",
        )),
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
        let (mode, call_index, is_final_request, max_tool_steps, eval_cancel, live) = {
            let mut state = self.lock();
            match state.mode {
                DriverMode::Scripted => {
                    state.scripted_requests += 1;
                    let response = state.queue.pop_front().ok_or_else(|| {
                        ModelError::driver("scripted playback exhausted: unexpected model request")
                    })?;
                    return Ok(Box::new(ScriptedStream::new(response)));
                }
                DriverMode::EvalScripted => {
                    state.eval_requests += 1;
                    let call_index = state.eval_requests;
                    let max_tool_steps = state.max_tool_steps;
                    if call_index > state.eval_request_limit {
                        state.max_steps_exceeded = true;
                        let message = format!(
                            "eval max_tool_steps exceeded: exceeded max_tool_steps {max_tool_steps} (request {call_index} beyond final allowed request)"
                        );
                        let error =
                            ModelError::driver(message).with_agos_code("max_tool_steps_exceeded");
                        state.last_live_error = Some(ModelErrorInfo::from_error(&error, 1, false));
                        return Err(error);
                    }
                    let response = state
                        .queue
                        .pop_front()
                        .ok_or_else(|| ModelError::driver("scripted eval responses exhausted"))?;
                    if !response.tool_calls.is_empty() && call_index as usize > max_tool_steps {
                        state.max_steps_exceeded = true;
                        let message = format!(
                            "eval max_tool_steps exceeded: exceeded max_tool_steps {max_tool_steps} (tool calls returned on request {call_index})"
                        );
                        let error =
                            ModelError::driver(message).with_agos_code("max_tool_steps_exceeded");
                        state.last_live_error = Some(ModelErrorInfo::from_error(&error, 1, false));
                        return Err(error);
                    }
                    return Ok(Box::new(ScriptedStream::new(response)));
                }
                DriverMode::Live => {
                    state.eval_requests += 1;
                    let call_index = state.eval_requests;
                    let max_tool_steps = state.max_tool_steps;
                    if call_index > state.eval_request_limit {
                        state.max_steps_exceeded = true;
                        let message = format!(
                            "eval max_tool_steps exceeded: max_tool_steps_exceeded (request {call_index} beyond final allowed request, max_tool_steps {max_tool_steps})"
                        );
                        let error =
                            ModelError::driver(message).with_agos_code("max_tool_steps_exceeded");
                        state.last_live_error = Some(ModelErrorInfo::from_error(&error, 1, false));
                        return Err(error);
                    }
                    let is_final_request = call_index >= state.eval_request_limit;
                    let eval_cancel = state.eval_cancel.clone();
                    let live = self
                        .live
                        .clone()
                        .ok_or_else(|| ModelError::driver("live model driver is not configured"))?;
                    (
                        DriverMode::Live,
                        call_index,
                        is_final_request,
                        max_tool_steps,
                        eval_cancel,
                        live,
                    )
                }
            }
        };
        let _ = mode;
        // Providers may reject function names containing dots, while case tools
        // use dotted names. Expose provider-safe aliases in declarations and
        // historical tool_call/tool_result names, and map returned tool-call
        // names back to canonical names before they reach the kernel.
        let (adapted, aliases) = adapt_provider_input(&input);

        let max_attempts = self.retry.max_retries.saturating_add(1);
        let mut attempt: u32 = 1;
        loop {
            if adapted.cancellation().is_cancelled()
                || eval_cancel
                    .as_ref()
                    .is_some_and(|token| token.is_cancelled())
            {
                return Err(ModelError::cancelled());
            }
            match attempt_buffered(
                Arc::clone(&live),
                adapted.clone(),
                self.timeout,
                eval_cancel.as_ref(),
            ) {
                Ok(events) => {
                    let events: Vec<ModelEvent> = events
                        .into_iter()
                        .map(|event| map_tool_call_event(event, &aliases))
                        .collect();
                    self.record_call_success(attempt);
                    if is_final_request
                        && events
                            .iter()
                            .any(|event| matches!(event, ModelEvent::ToolCallDelta(_)))
                    {
                        self.lock().max_steps_exceeded = true;
                        let message = format!(
                            "eval max_tool_steps exceeded: max_tool_steps_exceeded (tool calls returned on final allowed request {call_index}, max_tool_steps {max_tool_steps})"
                        );
                        let error =
                            ModelError::driver(message).with_agos_code("max_tool_steps_exceeded");
                        self.record_live_error(&error, attempt, false);
                        return Err(error);
                    }
                    return Ok(Box::new(BufferedStream::new(events)));
                }
                Err(error) => {
                    if !is_retryable_error(&error) {
                        self.record_attempt(&error, call_index as u32, attempt, false, None);
                        let returned = if error.retryable() {
                            error.clone().with_retryable(false)
                        } else {
                            error
                        };
                        self.record_live_error(&returned, attempt, false);
                        return Err(returned);
                    }
                    if attempt >= max_attempts {
                        self.record_attempt(&error, call_index as u32, attempt, false, None);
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
                    self.record_attempt(&error, call_index as u32, attempt, true, Some(delay_ms));
                    {
                        let mut state = self.lock();
                        state.live_retries += 1;
                    }
                    let cancel = eval_cancel.clone().unwrap_or_else(CancellationToken::new);
                    self.retry
                        .sleeper
                        .sleep_cancellable(Duration::from_millis(delay_ms), &cancel);
                    if adapted.cancellation().is_cancelled() || cancel.is_cancelled() {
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

pub(crate) fn provider_tool_name(name: &str) -> String {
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

/// Adapt a canonical `ModelInput` to the provider-visible boundary.
///
/// Preserves every `ModelInput` field (messages, static system sections, tail
/// blocks, options, cancellation) while rewriting declared tool names and
/// historical tool-call/tool-result names to the same provider-safe aliases.
/// Returns the adapted input and an alias -> canonical map for mapping returned
/// model tool-call events back to canonical kernel names.
pub(crate) fn adapt_provider_input(input: &ModelInput) -> (ModelInput, HashMap<String, String>) {
    let mut aliases = HashMap::new();
    let mut canonical_to_alias = HashMap::new();
    let tools: Vec<ToolDefinition> = input
        .tools()
        .iter()
        .map(|tool| {
            let alias = provider_tool_name(tool.name());
            if alias != tool.name() {
                aliases.insert(alias.clone(), tool.name().to_owned());
                canonical_to_alias.insert(tool.name().to_owned(), alias.clone());
            }
            let mut definition = ToolDefinition::new(alias, tool.parameters().clone());
            if let Some(description) = tool.description() {
                definition = definition.with_description(description);
            }
            definition
        })
        .collect();
    let messages: Vec<Message> = input
        .messages()
        .iter()
        .filter(|message| !is_empty_assistant_message(message))
        .map(|message| adapt_message_names(message, &canonical_to_alias))
        .collect();
    let adapted = ModelInput::new(messages)
        .with_system_sections(input.system_sections().to_vec())
        .with_tail_blocks(input.tail_blocks().to_vec())
        .with_tools(tools)
        .with_options(input.options().clone())
        .with_cancellation(input.cancellation().clone());
    (adapted, aliases)
}

/// Scripted trace playback can synthesize an empty assistant completion after a
/// tool result when the trace immediately continues to the next user step.
/// Such a message has no provider projection; omit it at the provider boundary.
fn is_empty_assistant_message(message: &Message) -> bool {
    if projected_role(&message.source, message.item_type) != ProjectedRole::Assistant {
        return false;
    }
    !message.content.iter().any(|block| {
        matches!(
            block,
            ContentBlock::Text { .. } | ContentBlock::ToolCall { .. }
        )
    })
}

fn adapt_message_names(message: &Message, canonical_to_alias: &HashMap<String, String>) -> Message {
    let mut adapted = message.clone();
    if let MessageSource::Tool { name } = &mut adapted.source
        && let Some(alias) = canonical_to_alias.get(name.as_str())
    {
        *name = alias.clone();
    }
    for block in &mut adapted.content {
        match block {
            ContentBlock::Text { provenance, .. } => {
                adapt_provenance_name(provenance, canonical_to_alias);
            }
            ContentBlock::ToolCall {
                name, provenance, ..
            } => {
                if let Some(alias) = canonical_to_alias.get(name.as_str()) {
                    *name = alias.clone();
                }
                adapt_provenance_name(provenance, canonical_to_alias);
            }
            ContentBlock::ToolResult { provenance, .. } => {
                adapt_provenance_name(provenance, canonical_to_alias);
            }
            ContentBlock::Special(block) => {
                adapt_provenance_name(&mut block.provenance, canonical_to_alias);
            }
        }
    }
    adapted
}

fn adapt_provenance_name(
    provenance: &mut Provenance,
    canonical_to_alias: &HashMap<String, String>,
) {
    if let Provenance::Tool { name } = provenance
        && let Some(alias) = canonical_to_alias.get(name.as_str())
    {
        *name = alias.clone();
    }
}

pub(crate) fn map_tool_call_event(
    event: ModelEvent,
    aliases: &HashMap<String, String>,
) -> ModelEvent {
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

struct ProviderAliasStream {
    inner: Box<dyn ModelStream>,
    aliases: HashMap<String, String>,
}

impl ModelStream for ProviderAliasStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.inner
            .next_event()
            .map(|event| map_tool_call_event(event, &self.aliases))
    }
}

/// Provider boundary wrapper for drivers that are not already adapted by
/// `BenchDriver` or `ForkAwareDriver` (for example Fresh background tasks).
pub(crate) struct ProviderAdapterDriver {
    inner: Arc<dyn ModelDriver>,
}

impl ProviderAdapterDriver {
    pub(crate) fn new(inner: Arc<dyn ModelDriver>) -> Self {
        Self { inner }
    }
}

impl ModelDriver for ProviderAdapterDriver {
    fn driver_name(&self) -> &str {
        self.inner.driver_name()
    }

    fn model_name(&self) -> &str {
        self.inner.model_name()
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let (adapted, aliases) = adapt_provider_input(&input);
        self.inner.stream(adapted).map(|stream| {
            Box::new(ProviderAliasStream {
                inner: stream,
                aliases,
            }) as Box<dyn ModelStream>
        })
    }
}

struct BufferedStream {
    events: VecDeque<ModelEvent>,
}

impl BufferedStream {
    fn new(events: Vec<ModelEvent>) -> Self {
        Self {
            events: events.into(),
        }
    }
}

impl ModelStream for BufferedStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop_front()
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
        crate::tools::canonical_json(arguments)
    }
}

impl ModelStream for ScriptedStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop_front()
    }
}
