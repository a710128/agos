//! Deterministic scripted Mock ModelDriver.
//!
//! Spec: docs/architecture/models.md

use crate::cancel::CancellationToken;
use crate::event::{
    ModelDriver, ModelError, ModelErrorKind, ModelEvent, ModelStream, ToolCallDelta,
};
use crate::input::ModelInput;
use agos_domain::FinishReason;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Driver identifier reported by [`MockDriver`].
pub const MOCK_DRIVER_NAME: &str = "mock";

/// Assertion checked against a normalized model request.
#[derive(Debug, Clone, PartialEq)]
pub enum RequestExpectation {
    /// Compare [`ModelInput::fingerprint`] against this exact string.
    Fingerprint(String),
    /// Recursively match normalized request JSON against this subset.
    Subset(Value),
}

impl RequestExpectation {
    /// Expect an exact request fingerprint.
    pub fn fingerprint(fingerprint: impl Into<String>) -> Self {
        Self::Fingerprint(fingerprint.into())
    }

    /// Expect a recursive subset of the normalized request JSON.
    pub fn subset(subset: Value) -> Self {
        Self::Subset(subset)
    }

    fn mismatch(&self, request: &ModelInput) -> Option<String> {
        match self {
            Self::Fingerprint(expected) => {
                let actual = request.fingerprint();
                (actual != *expected)
                    .then(|| format!("fingerprint mismatch: expected {expected:?}, got {actual:?}"))
            }
            Self::Subset(expected) => {
                let actual = request.normalized_json();
                (!json_subset_matches(expected, &actual))
                    .then(|| format!("subset mismatch: expected {expected}, got {actual}"))
            }
        }
    }
}

impl Serialize for RequestExpectation {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(Some(1))?;
        match self {
            Self::Fingerprint(fingerprint) => map.serialize_entry("fingerprint", fingerprint)?,
            Self::Subset(subset) => map.serialize_entry("subset", subset)?,
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for RequestExpectation {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let Some(map) = value.as_object() else {
            return Err(serde::de::Error::custom(
                "expect must be a JSON object with fingerprint or subset",
            ));
        };
        for key in map.keys() {
            if key != "fingerprint" && key != "subset" {
                return Err(serde::de::Error::custom(format!(
                    "unknown expect field {key:?}"
                )));
            }
        }
        match (map.get("fingerprint"), map.get("subset")) {
            (Some(fingerprint), None) => {
                let Some(fingerprint) = fingerprint.as_str() else {
                    return Err(serde::de::Error::custom(
                        "expect.fingerprint must be a string",
                    ));
                };
                Ok(Self::Fingerprint(fingerprint.to_owned()))
            }
            (None, Some(subset)) => Ok(Self::Subset(subset.clone())),
            (Some(_), Some(_)) => Err(serde::de::Error::custom(
                "expect must contain exactly one of fingerprint or subset, not both",
            )),
            (None, None) => Err(serde::de::Error::custom(
                "expect must contain exactly one of fingerprint or subset",
            )),
        }
    }
}

fn json_subset_matches(expected: &Value, actual: &Value) -> bool {
    match (expected, actual) {
        (Value::Object(expected_map), Value::Object(actual_map)) => {
            expected_map.iter().all(|(key, expected_value)| {
                actual_map
                    .get(key)
                    .is_some_and(|actual_value| json_subset_matches(expected_value, actual_value))
            })
        }
        (Value::Array(expected_array), Value::Array(actual_array)) => {
            expected_array.len() == actual_array.len()
                && expected_array
                    .iter()
                    .zip(actual_array)
                    .all(|(expected_value, actual_value)| {
                        json_subset_matches(expected_value, actual_value)
                    })
        }
        _ => expected == actual,
    }
}

/// Outcome of one Mock script step.
#[derive(Debug, Clone, PartialEq)]
pub enum MockOutcome {
    /// A valid completion response.
    Response {
        /// Incremental text chunks in order.
        text_chunks: Vec<String>,
        /// Incremental reasoning chunks in order.
        reasoning_deltas: Vec<String>,
        /// Incremental tool-call argument chunks in order.
        tool_call_deltas: Vec<ToolCallDelta>,
        /// Normalized closed finish reason.
        finish_reason: FinishReason,
        /// Optional opaque usage JSON.
        usage: Option<Value>,
    },
    /// A failed model call with no valid completion response.
    Error {
        /// Coarse error category.
        kind: ModelErrorKind,
        /// Machine-readable failure code when present.
        agos_code: Option<String>,
        /// Failure message.
        message: String,
        /// Retryability classification.
        retryable: bool,
        /// Optional provider retry-after hint in milliseconds.
        retry_after_ms: Option<u64>,
        /// Optional HTTP status.
        http_status: Option<u16>,
        /// Optional provider-specific code.
        provider_code: Option<String>,
        /// Whether this is a timeout-class failure.
        timeout: bool,
    },
}

impl MockOutcome {
    /// Construct a text completion outcome with ordered text chunks.
    pub fn response<I, S>(text_chunks: I, finish_reason: FinishReason) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::Response {
            text_chunks: text_chunks.into_iter().map(Into::into).collect(),
            reasoning_deltas: Vec::new(),
            tool_call_deltas: Vec::new(),
            finish_reason,
            usage: None,
        }
    }

    /// Construct a retryable or non-retryable model failure outcome.
    pub fn error(
        agos_code: impl Into<String>,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self::Error {
            kind: ModelErrorKind::Failed,
            agos_code: Some(agos_code.into()),
            message: message.into(),
            retryable,
            retry_after_ms: None,
            http_status: None,
            provider_code: None,
            timeout: false,
        }
    }

    /// Construct a cancellation outcome.
    pub fn cancelled() -> Self {
        Self::Error {
            kind: ModelErrorKind::Cancelled,
            agos_code: None,
            message: "model request cancelled".to_owned(),
            retryable: false,
            retry_after_ms: None,
            http_status: None,
            provider_code: None,
            timeout: false,
        }
    }

    /// Construct a driver error outcome.
    pub fn driver(message: impl Into<String>) -> Self {
        Self::Error {
            kind: ModelErrorKind::Driver,
            agos_code: None,
            message: message.into(),
            retryable: false,
            retry_after_ms: None,
            http_status: None,
            provider_code: None,
            timeout: false,
        }
    }

    /// Attach opaque usage data to a response outcome.
    pub fn with_usage(mut self, usage: Value) -> Self {
        if let Self::Response { usage: slot, .. } = &mut self {
            *slot = Some(usage);
        }
        self
    }

    /// Attach reasoning deltas to a response outcome.
    pub fn with_reasoning_deltas<I, S>(mut self, deltas: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        if let Self::Response {
            reasoning_deltas, ..
        } = &mut self
        {
            *reasoning_deltas = deltas.into_iter().map(Into::into).collect();
        }
        self
    }

    /// Attach tool-call deltas to a response outcome.
    pub fn with_tool_call_deltas<I>(mut self, deltas: I) -> Self
    where
        I: IntoIterator<Item = ToolCallDelta>,
    {
        if let Self::Response {
            tool_call_deltas, ..
        } = &mut self
        {
            *tool_call_deltas = deltas.into_iter().collect();
        }
        self
    }

    /// Attach a retry-after hint to an error outcome.
    pub fn with_retry_after_ms(mut self, retry_after_ms: u64) -> Self {
        if let Self::Error {
            retry_after_ms: slot,
            ..
        } = &mut self
        {
            *slot = Some(retry_after_ms);
        }
        self
    }

    /// Attach an HTTP status to an error outcome.
    pub fn with_http_status(mut self, http_status: u16) -> Self {
        if let Self::Error {
            http_status: slot, ..
        } = &mut self
        {
            *slot = Some(http_status);
        }
        self
    }

    /// Attach a provider-specific code to an error outcome.
    pub fn with_provider_code(mut self, provider_code: impl Into<String>) -> Self {
        if let Self::Error {
            provider_code: slot,
            ..
        } = &mut self
        {
            *slot = Some(provider_code.into());
        }
        self
    }

    /// Mark an error outcome as timeout-class.
    pub fn with_timeout(mut self, timeout: bool) -> Self {
        if let Self::Error { timeout: slot, .. } = &mut self {
            *slot = timeout;
        }
        self
    }
}

/// One ordered step in a Mock script.
#[derive(Debug, Clone, PartialEq)]
pub struct MockStep {
    /// Optional assertion against the normalized request.
    pub expect: Option<RequestExpectation>,
    /// Response or error returned for the matched request.
    pub outcome: MockOutcome,
    /// Optional delay in milliseconds applied before each emitted event.
    pub delay_ms: u64,
}

impl MockStep {
    /// Construct an unconditional step.
    pub fn new(outcome: MockOutcome) -> Self {
        Self {
            expect: None,
            outcome,
            delay_ms: 0,
        }
    }

    /// Attach a request expectation to this step.
    pub fn with_expect(mut self, expect: RequestExpectation) -> Self {
        self.expect = Some(expect);
        self
    }

    /// Attach a per-event delay in milliseconds.
    pub fn with_delay_ms(mut self, delay_ms: u64) -> Self {
        self.delay_ms = delay_ms;
        self
    }
}

fn error_kind_as_str(kind: ModelErrorKind) -> &'static str {
    match kind {
        ModelErrorKind::Cancelled => "cancelled",
        ModelErrorKind::Failed => "failed",
        ModelErrorKind::Driver => "driver",
    }
}

fn parse_error_kind(value: &str) -> Result<ModelErrorKind, String> {
    match value {
        "cancelled" => Ok(ModelErrorKind::Cancelled),
        "failed" => Ok(ModelErrorKind::Failed),
        "driver" => Ok(ModelErrorKind::Driver),
        other => Err(format!("unknown mock error kind {other:?}")),
    }
}

impl Serialize for MockStep {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut fields = usize::from(self.expect.is_some()) + usize::from(self.delay_ms > 0) + 1;
        match &self.outcome {
            MockOutcome::Response {
                reasoning_deltas,
                tool_call_deltas,
                usage,
                ..
            } => {
                fields += 2
                    + usize::from(usage.is_some())
                    + usize::from(!reasoning_deltas.is_empty())
                    + usize::from(!tool_call_deltas.is_empty());
            }
            MockOutcome::Error { .. } => {}
        }
        let mut map = serializer.serialize_map(Some(fields))?;
        if let Some(expect) = &self.expect {
            map.serialize_entry("expect", expect)?;
        }
        if self.delay_ms > 0 {
            map.serialize_entry("delay_ms", &self.delay_ms)?;
        }
        match &self.outcome {
            MockOutcome::Response {
                text_chunks,
                reasoning_deltas,
                tool_call_deltas,
                finish_reason,
                usage,
            } => {
                map.serialize_entry("text_chunks", text_chunks)?;
                map.serialize_entry("finish_reason", finish_reason)?;
                if let Some(usage) = usage {
                    map.serialize_entry("usage", usage)?;
                }
                if !reasoning_deltas.is_empty() {
                    map.serialize_entry("reasoning_deltas", reasoning_deltas)?;
                }
                if !tool_call_deltas.is_empty() {
                    map.serialize_entry("tool_call_deltas", tool_call_deltas)?;
                }
            }
            MockOutcome::Error {
                kind,
                agos_code,
                message,
                retryable,
                retry_after_ms,
                http_status,
                provider_code,
                timeout,
            } => {
                let mut error = serde_json::Map::new();
                error.insert("message".to_owned(), Value::String(message.clone()));
                error.insert("retryable".to_owned(), Value::Bool(*retryable));
                if *kind != ModelErrorKind::Failed {
                    error.insert(
                        "kind".to_owned(),
                        Value::String(error_kind_as_str(*kind).to_owned()),
                    );
                }
                if let Some(agos_code) = agos_code {
                    error.insert("agos_code".to_owned(), Value::String(agos_code.clone()));
                }
                if let Some(retry_after_ms) = retry_after_ms {
                    error.insert("retry_after_ms".to_owned(), Value::from(*retry_after_ms));
                }
                if let Some(http_status) = http_status {
                    error.insert("http_status".to_owned(), Value::from(*http_status));
                }
                if let Some(provider_code) = provider_code {
                    error.insert(
                        "provider_code".to_owned(),
                        Value::String(provider_code.clone()),
                    );
                }
                if *timeout {
                    error.insert("timeout".to_owned(), Value::Bool(true));
                }
                map.serialize_entry("error", &Value::Object(error))?;
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for MockStep {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let Some(map) = value.as_object() else {
            return Err(serde::de::Error::custom("mock step must be a JSON object"));
        };
        for key in map.keys() {
            if !matches!(
                key.as_str(),
                "expect"
                    | "delay_ms"
                    | "text_chunks"
                    | "finish_reason"
                    | "usage"
                    | "reasoning_deltas"
                    | "tool_call_deltas"
                    | "error"
            ) {
                return Err(serde::de::Error::custom(format!(
                    "unknown mock step field {key:?}"
                )));
            }
        }
        let expect = match map.get("expect") {
            Some(value) => Some(
                serde_json::from_value::<RequestExpectation>(value.clone())
                    .map_err(serde::de::Error::custom)?,
            ),
            None => None,
        };
        let delay_ms = match map.get("delay_ms") {
            Some(value) => {
                serde_json::from_value::<u64>(value.clone()).map_err(serde::de::Error::custom)?
            }
            None => 0,
        };
        if let Some(error_value) = map.get("error") {
            let success_fields = [
                "text_chunks",
                "finish_reason",
                "usage",
                "reasoning_deltas",
                "tool_call_deltas",
            ];
            let combined = success_fields
                .into_iter()
                .filter(|key| map.contains_key(*key))
                .collect::<Vec<_>>();
            if !combined.is_empty() {
                return Err(serde::de::Error::custom(format!(
                    "mock step error cannot be combined with response fields: {}",
                    combined.join(", ")
                )));
            }
            let Some(error_map) = error_value.as_object() else {
                return Err(serde::de::Error::custom(
                    "mock step error must be a JSON object",
                ));
            };
            for key in error_map.keys() {
                if !matches!(
                    key.as_str(),
                    "kind"
                        | "agos_code"
                        | "message"
                        | "retryable"
                        | "retry_after_ms"
                        | "http_status"
                        | "provider_code"
                        | "timeout"
                ) {
                    return Err(serde::de::Error::custom(format!(
                        "unknown mock error field {key:?}"
                    )));
                }
            }
            let Some(message) = error_map.get("message").and_then(Value::as_str) else {
                return Err(serde::de::Error::custom(
                    "mock error requires string message",
                ));
            };
            let kind = match error_map.get("kind") {
                Some(value) => {
                    let Some(kind) = value.as_str() else {
                        return Err(serde::de::Error::custom("mock error kind must be a string"));
                    };
                    parse_error_kind(kind).map_err(serde::de::Error::custom)?
                }
                None => ModelErrorKind::Failed,
            };
            let retryable = match error_map.get("retryable") {
                Some(value) => value.as_bool().ok_or_else(|| {
                    serde::de::Error::custom("mock error retryable must be a bool")
                })?,
                None => false,
            };
            let optional_string = |key: &str| -> Result<Option<String>, D::Error> {
                match error_map.get(key) {
                    Some(Value::String(value)) => Ok(Some(value.clone())),
                    Some(Value::Null) | None => Ok(None),
                    Some(_) => Err(serde::de::Error::custom(format!(
                        "mock error {key} must be a string"
                    ))),
                }
            };
            let optional_u64 = |key: &str| -> Result<Option<u64>, D::Error> {
                match error_map.get(key) {
                    Some(value) => value.as_u64().map(Some).ok_or_else(|| {
                        serde::de::Error::custom(format!(
                            "mock error {key} must be an unsigned integer"
                        ))
                    }),
                    None => Ok(None),
                }
            };
            let http_status = match error_map.get("http_status") {
                Some(value) => Some(
                    value
                        .as_u64()
                        .and_then(|value| u16::try_from(value).ok())
                        .ok_or_else(|| {
                            serde::de::Error::custom("mock error http_status must fit in u16")
                        })?,
                ),
                None => None,
            };
            let timeout = match error_map.get("timeout") {
                Some(value) => value
                    .as_bool()
                    .ok_or_else(|| serde::de::Error::custom("mock error timeout must be a bool"))?,
                None => false,
            };
            return Ok(Self {
                expect,
                delay_ms,
                outcome: MockOutcome::Error {
                    kind,
                    agos_code: optional_string("agos_code")?,
                    message: message.to_owned(),
                    retryable,
                    retry_after_ms: optional_u64("retry_after_ms")?,
                    http_status,
                    provider_code: optional_string("provider_code")?,
                    timeout,
                },
            });
        }
        let Some(text_chunks_value) = map.get("text_chunks") else {
            return Err(serde::de::Error::custom(
                "mock step response requires text_chunks",
            ));
        };
        let Some(finish_reason_value) = map.get("finish_reason") else {
            return Err(serde::de::Error::custom(
                "mock step response requires finish_reason",
            ));
        };
        let text_chunks = serde_json::from_value::<Vec<String>>(text_chunks_value.clone())
            .map_err(serde::de::Error::custom)?;
        let finish_reason = serde_json::from_value::<FinishReason>(finish_reason_value.clone())
            .map_err(serde::de::Error::custom)?;
        let usage = map.get("usage").cloned();
        let reasoning_deltas = match map.get("reasoning_deltas") {
            Some(value) => serde_json::from_value::<Vec<String>>(value.clone())
                .map_err(serde::de::Error::custom)?,
            None => Vec::new(),
        };
        let tool_call_deltas = match map.get("tool_call_deltas") {
            Some(value) => serde_json::from_value::<Vec<ToolCallDelta>>(value.clone())
                .map_err(serde::de::Error::custom)?,
            None => Vec::new(),
        };
        Ok(Self {
            expect,
            delay_ms,
            outcome: MockOutcome::Response {
                text_chunks,
                reasoning_deltas,
                tool_call_deltas,
                finish_reason,
                usage,
            },
        })
    }
}

/// Strict ordered Mock script.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MockScript {
    /// Optional script name used as the Mock `model_name()`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Ordered response steps.
    pub steps: Vec<MockStep>,
}

impl MockScript {
    /// Construct a script from ordered steps.
    pub fn new(steps: Vec<MockStep>) -> Self {
        Self { name: None, steps }
    }

    /// Attach a script name.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Parse a script from JSON using the deterministic format.
    pub fn from_json_str(input: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(input)
    }

    /// Serialize a script to compact deterministic JSON.
    pub fn to_json_string(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}

/// Strict scripted Mock ModelDriver.
///
/// Each request consumes the next script step after its optional expectation
/// matches. Mismatches and exhaustion return hard driver errors.
#[derive(Debug)]
pub struct MockDriver {
    script: Arc<MockScript>,
    next_step: Mutex<usize>,
}

impl MockDriver {
    /// Construct a driver from a script.
    pub fn new(script: MockScript) -> Self {
        Self {
            script: Arc::new(script),
            next_step: Mutex::new(0),
        }
    }

    /// Parse a JSON script and construct a driver.
    pub fn from_json_str(input: &str) -> Result<Self, serde_json::Error> {
        MockScript::from_json_str(input).map(Self::new)
    }

    /// Borrow the configured script.
    pub fn script(&self) -> &MockScript {
        &self.script
    }

    /// Number of script steps not yet consumed.
    pub fn remaining_steps(&self) -> usize {
        let next_step = self
            .next_step
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.script.steps.len().saturating_sub(*next_step)
    }

    /// Number of script steps consumed by accepted requests.
    pub fn consumed_steps(&self) -> usize {
        *self
            .next_step
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl ModelDriver for MockDriver {
    fn driver_name(&self) -> &str {
        MOCK_DRIVER_NAME
    }

    fn model_name(&self) -> &str {
        self.script.name.as_deref().unwrap_or(MOCK_DRIVER_NAME)
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let cancellation = input.cancellation().clone();
        if cancellation.is_cancelled() {
            return Ok(Box::new(MockModelStream::new(
                VecDeque::from([ModelEvent::Error(ModelError::cancelled())]),
                cancellation,
                0,
            )));
        }
        let mut next_step = self
            .next_step
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let step_index = *next_step;
        let Some(step) = self.script.steps.get(step_index) else {
            return Err(ModelError::driver(format!(
                "mock script {:?} exhausted at request {step_index}: {} step(s) configured",
                self.script.name.as_deref().unwrap_or("<unnamed>"),
                self.script.steps.len()
            )));
        };
        if let Some(expect) = &step.expect
            && let Some(detail) = expect.mismatch(&input)
        {
            return Err(ModelError::driver(format!(
                "mock script step {step_index} request mismatch: {detail}"
            )));
        }
        *next_step = step_index + 1;
        let events = build_events(&step.outcome);
        Ok(Box::new(MockModelStream::new(
            events,
            cancellation,
            step.delay_ms,
        )))
    }
}

fn build_events(outcome: &MockOutcome) -> VecDeque<ModelEvent> {
    let mut events = VecDeque::new();
    match outcome {
        MockOutcome::Response {
            text_chunks,
            reasoning_deltas,
            tool_call_deltas,
            finish_reason,
            usage,
        } => {
            for delta in reasoning_deltas {
                events.push_back(ModelEvent::ReasoningDelta {
                    delta: delta.clone(),
                });
            }
            for delta in text_chunks {
                events.push_back(ModelEvent::TextDelta {
                    delta: delta.clone(),
                });
            }
            for delta in tool_call_deltas {
                events.push_back(ModelEvent::ToolCallDelta(delta.clone()));
            }
            events.push_back(ModelEvent::Completed {
                finish_reason: *finish_reason,
                usage: usage.clone(),
            });
        }
        MockOutcome::Error {
            kind,
            agos_code,
            message,
            retryable,
            retry_after_ms,
            http_status,
            provider_code,
            timeout,
        } => {
            let error = ModelError {
                kind: *kind,
                message: message.clone(),
                retryable: *retryable,
                agos_code: agos_code.clone(),
                retry_after_ms: *retry_after_ms,
                http_status: *http_status,
                provider_code: provider_code.clone(),
                timeout: *timeout,
                diagnostic: None,
            };
            events.push_back(ModelEvent::Error(error));
        }
    }
    events
}

fn wait_with_cancel(delay_ms: u64, cancellation: &CancellationToken) -> bool {
    if cancellation.is_cancelled() {
        return true;
    }
    if delay_ms == 0 {
        return false;
    }
    let deadline = Instant::now() + Duration::from_millis(delay_ms);
    loop {
        if cancellation.is_cancelled() {
            return true;
        }
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        let remaining = deadline.saturating_duration_since(now);
        std::thread::sleep(remaining.min(Duration::from_millis(5)));
    }
}

struct MockModelStream {
    events: VecDeque<ModelEvent>,
    cancellation: CancellationToken,
    delay_ms: u64,
    finished: bool,
}

impl MockModelStream {
    fn new(events: VecDeque<ModelEvent>, cancellation: CancellationToken, delay_ms: u64) -> Self {
        Self {
            events,
            cancellation,
            delay_ms,
            finished: false,
        }
    }

    fn finish_cancelled(&mut self) -> Option<ModelEvent> {
        self.finished = true;
        self.events.clear();
        Some(ModelEvent::Error(ModelError::cancelled()))
    }
}

impl ModelStream for MockModelStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        if self.finished {
            return None;
        }
        if self.events.is_empty() {
            self.finished = true;
            return None;
        }
        if wait_with_cancel(self.delay_ms, &self.cancellation) {
            return self.finish_cancelled();
        }
        if self.cancellation.is_cancelled() {
            return self.finish_cancelled();
        }
        let event = self.events.pop_front()?;
        if event.is_terminal() {
            self.finished = true;
            self.events.clear();
        }
        Some(event)
    }
}
