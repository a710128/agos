//! Scripted replay / live-switch ModelDriver for benchmark traces.
//!
//! Spec: docs/architecture/repository.md, docs/architecture/models.md

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use agos_domain::FinishReason;
use agos_model::{
    ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream, ToolCallDelta, ToolDefinition,
};
use serde_json::Value;

use crate::case::Step;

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
    last_live_error: Option<String>,
}

/// Model driver that replays scripted trace responses and can switch to a
/// real driver for the read trace eval turn.
pub struct BenchDriver {
    state: Mutex<DriverState>,
    live: Option<Arc<dyn ModelDriver>>,
    model_name: String,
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
            }),
            live,
            model_name: model_name.into(),
        }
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
    }

    /// Number of live model requests issued in the current live phase.
    pub fn live_requests(&self) -> u64 {
        self.lock().live_requests
    }

    /// Last error returned by the live model driver, if any.
    pub fn last_live_error(&self) -> Option<String> {
        self.lock().last_live_error.clone()
    }

    /// Whether the live request limit was exceeded.
    pub fn max_steps_exceeded(&self) -> bool {
        self.lock().max_steps_exceeded
    }

    /// Number of scripted model requests served so far.
    pub fn scripted_requests(&self) -> u64 {
        self.lock().scripted_requests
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
        let live = {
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
                            Some(error) => {
                                format!("eval max_tool_steps exceeded (last live error: {error})")
                            }
                            None => "eval max_tool_steps exceeded".to_owned(),
                        };
                        return Err(ModelError::driver(message));
                    }
                    self.live
                        .clone()
                        .ok_or_else(|| ModelError::driver("live model driver is not configured"))?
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
        match live.stream(adapted) {
            Ok(stream) => Ok(Box::new(ToolNameMappingStream {
                inner: stream,
                aliases,
            })),
            Err(error) => {
                let mut state = self.lock();
                state.last_live_error = Some(format!(
                    "{error} (agos_code={:?}, http_status={:?}, retryable={}, diagnostic={:?})",
                    error.agos_code(),
                    error.http_status(),
                    error.retryable(),
                    error.diagnostic()
                ));
                Err(error)
            }
        }
    }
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

struct ToolNameMappingStream {
    inner: Box<dyn ModelStream>,
    aliases: HashMap<String, String>,
}

impl ModelStream for ToolNameMappingStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        match self.inner.next_event()? {
            ModelEvent::ToolCallDelta(delta) => {
                let mut mapped = ToolCallDelta::new(delta.index, delta.arguments_delta);
                if let Some(call_id) = delta.call_id {
                    mapped = mapped.with_call_id(call_id);
                }
                if let Some(name) = delta.name {
                    let name = self.aliases.get(&name).cloned().unwrap_or(name);
                    mapped = mapped.with_name(name);
                }
                Some(ModelEvent::ToolCallDelta(mapped))
            }
            other => Some(other),
        }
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
