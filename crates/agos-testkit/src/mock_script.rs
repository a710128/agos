//! Deterministic Mock driver script builders following `models.md`.
//!
//! Spec: docs/architecture/models.md

use agos_protocol::FinishReason;
use serde_json::{Map, Value};

/// Request expectation attached to a Mock script step.
#[derive(Debug, Clone, PartialEq)]
pub enum MockExpectation {
    /// Exact match against `ModelRequest::fingerprint()`.
    Fingerprint(String),
    /// Recursive subset match against the normalized model request JSON.
    Subset(Value),
}

impl MockExpectation {
    fn to_value(&self) -> Value {
        let mut map = Map::new();
        match self {
            Self::Fingerprint(value) => {
                map.insert("fingerprint".to_owned(), Value::String(value.clone()));
            }
            Self::Subset(value) => {
                map.insert("subset".to_owned(), value.clone());
            }
        }
        Value::Object(map)
    }
}

/// A tool call delta entry embedded in a Mock script response step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockToolCallDelta {
    /// Delta index within the tool call stream.
    pub index: u32,
    /// Optional tool call identifier.
    pub call_id: Option<String>,
    /// Optional tool name.
    pub name: Option<String>,
    /// Optional arguments fragment; omitted means empty string in the driver.
    pub arguments_delta: Option<String>,
}

impl MockToolCallDelta {
    /// Start a tool call delta for the given index.
    pub fn new(index: u32) -> Self {
        Self {
            index,
            call_id: None,
            name: None,
            arguments_delta: None,
        }
    }

    /// Attach a tool call identifier.
    pub fn with_call_id(mut self, call_id: impl Into<String>) -> Self {
        self.call_id = Some(call_id.into());
        self
    }

    /// Attach a tool name.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Attach an arguments fragment.
    pub fn with_arguments_delta(mut self, arguments_delta: impl Into<String>) -> Self {
        self.arguments_delta = Some(arguments_delta.into());
        self
    }

    fn to_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("index".to_owned(), Value::from(self.index));
        if let Some(call_id) = &self.call_id {
            map.insert("call_id".to_owned(), Value::String(call_id.clone()));
        }
        if let Some(name) = &self.name {
            map.insert("name".to_owned(), Value::String(name.clone()));
        }
        if let Some(arguments_delta) = &self.arguments_delta {
            map.insert(
                "arguments_delta".to_owned(),
                Value::String(arguments_delta.clone()),
            );
        }
        Value::Object(map)
    }
}

#[derive(Debug, Clone, PartialEq)]
enum MockOutcome {
    Response {
        text_chunks: Vec<String>,
        finish_reason: FinishReason,
        usage: Option<Value>,
        reasoning_deltas: Vec<String>,
        tool_call_deltas: Vec<MockToolCallDelta>,
    },
    Error {
        agos_code: String,
        message: String,
        retryable: bool,
    },
}

/// One strictly ordered step in a Mock driver script.
#[derive(Debug, Clone, PartialEq)]
pub struct MockStep {
    expect: Option<MockExpectation>,
    outcome: MockOutcome,
}

impl MockStep {
    /// Build a successful response step with text chunks and closed finish reason.
    pub fn response<I, S>(text_chunks: I, finish_reason: FinishReason) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            expect: None,
            outcome: MockOutcome::Response {
                text_chunks: text_chunks.into_iter().map(Into::into).collect(),
                finish_reason,
                usage: None,
                reasoning_deltas: Vec::new(),
                tool_call_deltas: Vec::new(),
            },
        }
    }

    /// Build a failing step matching the Mock error contract.
    pub fn error(
        agos_code: impl Into<String>,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self {
            expect: None,
            outcome: MockOutcome::Error {
                agos_code: agos_code.into(),
                message: message.into(),
                retryable,
            },
        }
    }

    /// Require a recursive subset match against the normalized request JSON.
    pub fn with_expect_subset(mut self, subset: Value) -> Self {
        self.expect = Some(MockExpectation::Subset(subset));
        self
    }

    /// Require an exact match against the request fingerprint.
    pub fn with_expect_fingerprint(mut self, fingerprint: impl Into<String>) -> Self {
        self.expect = Some(MockExpectation::Fingerprint(fingerprint.into()));
        self
    }

    /// Attach optional opaque usage JSON to a successful step.
    pub fn with_usage(mut self, usage: Value) -> Self {
        if let MockOutcome::Response { usage: slot, .. } = &mut self.outcome {
            *slot = Some(usage);
        }
        self
    }

    /// Attach reasoning deltas emitted before text chunks.
    pub fn with_reasoning_deltas<I, S>(mut self, reasoning_deltas: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        if let MockOutcome::Response {
            reasoning_deltas: slot,
            ..
        } = &mut self.outcome
        {
            *slot = reasoning_deltas.into_iter().map(Into::into).collect();
        }
        self
    }

    /// Append a tool call delta emitted after text chunks.
    pub fn with_tool_call_delta(mut self, delta: MockToolCallDelta) -> Self {
        if let MockOutcome::Response {
            tool_call_deltas: slot,
            ..
        } = &mut self.outcome
        {
            slot.push(delta);
        }
        self
    }

    /// Serialize this step into the wire JSON object consumed by MockDriver.
    pub fn to_value(&self) -> Value {
        let mut map = Map::new();
        if let Some(expect) = &self.expect {
            map.insert("expect".to_owned(), expect.to_value());
        }
        match &self.outcome {
            MockOutcome::Response {
                text_chunks,
                finish_reason,
                usage,
                reasoning_deltas,
                tool_call_deltas,
            } => {
                map.insert(
                    "text_chunks".to_owned(),
                    Value::Array(
                        text_chunks
                            .iter()
                            .map(|chunk| Value::String(chunk.clone()))
                            .collect(),
                    ),
                );
                map.insert(
                    "finish_reason".to_owned(),
                    Value::String(finish_reason.as_str().to_owned()),
                );
                if let Some(usage) = usage {
                    map.insert("usage".to_owned(), usage.clone());
                }
                if !reasoning_deltas.is_empty() {
                    map.insert(
                        "reasoning_deltas".to_owned(),
                        Value::Array(
                            reasoning_deltas
                                .iter()
                                .map(|delta| Value::String(delta.clone()))
                                .collect(),
                        ),
                    );
                }
                if !tool_call_deltas.is_empty() {
                    map.insert(
                        "tool_call_deltas".to_owned(),
                        Value::Array(
                            tool_call_deltas
                                .iter()
                                .map(MockToolCallDelta::to_value)
                                .collect(),
                        ),
                    );
                }
            }
            MockOutcome::Error {
                agos_code,
                message,
                retryable,
            } => {
                let mut error = Map::new();
                error.insert("agos_code".to_owned(), Value::String(agos_code.clone()));
                error.insert("message".to_owned(), Value::String(message.clone()));
                error.insert("retryable".to_owned(), Value::Bool(*retryable));
                map.insert("error".to_owned(), Value::Object(error));
            }
        }
        Value::Object(map)
    }
}

/// Composable Mock driver script builder.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MockScript {
    name: Option<String>,
    steps: Vec<MockStep>,
}

impl MockScript {
    /// Create an unnamed empty script (add steps before writing it).
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a named script.
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            steps: Vec::new(),
        }
    }

    /// Set or replace the optional script name.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Append one ordered step.
    pub fn with_step(mut self, step: MockStep) -> Self {
        self.steps.push(step);
        self
    }

    /// Append a successful response step with finish reason `stop`.
    pub fn with_response<I, S>(self, text_chunks: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.with_step(MockStep::response(text_chunks, FinishReason::Stop))
    }

    /// Append a failing step with the given error fields.
    pub fn with_error(
        self,
        agos_code: impl Into<String>,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        self.with_step(MockStep::error(agos_code, message, retryable))
    }

    /// Borrow the ordered steps.
    pub fn steps(&self) -> &[MockStep] {
        &self.steps
    }

    /// Serialize the script as a JSON value.
    pub fn to_value(&self) -> Value {
        let mut root = Map::new();
        if let Some(name) = &self.name {
            root.insert("name".to_owned(), Value::String(name.clone()));
        }
        root.insert(
            "steps".to_owned(),
            Value::Array(self.steps.iter().map(MockStep::to_value).collect()),
        );
        Value::Object(root)
    }

    /// Serialize the script as a compact JSON string for file or config input.
    pub fn to_json_string(&self) -> String {
        self.to_value().to_string()
    }
}

/// Build a single-step successful Mock script JSON string (finish reason `stop`).
pub fn mock_response_script(name: &str, chunks: &[&str]) -> String {
    MockScript::named(name)
        .with_step(MockStep::response(
            chunks.iter().copied(),
            FinishReason::Stop,
        ))
        .to_json_string()
}

/// Build a single-step failing Mock script JSON string.
pub fn mock_error_script(agos_code: &str, message: &str, retryable: bool) -> String {
    MockScript::named("error-script")
        .with_error(agos_code, message, retryable)
        .to_json_string()
}
