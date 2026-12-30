//! Deterministic strict scripted Mock ModelDriver.
//!
//! Spec: docs/architecture/models.md

use crate::event::{ModelDriver, ModelError, ModelEvent, ModelStream, ToolCallDelta};
use crate::input::ModelInput;
use agos_domain::FinishReason;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// Driver identifier reported by [`MockDriver`].
pub const MOCK_DRIVER_NAME: &str = "mock";

/// Assertion checked against a normalized model request.
///
/// A step expectation is exactly one of an exact request fingerprint or a
/// recursive JSON subset match against [`ModelInput::normalized_json`].
#[derive(Debug, Clone, PartialEq)]
pub enum RequestExpectation {
    /// Compare [`ModelInput::fingerprint`] against this exact string.
    Fingerprint(String),
    /// Recursively match the normalized request JSON against this subset.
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
///
/// In script JSON a step embeds either the success response fields
/// (`text_chunks`, `finish_reason`, and optional fields) or the `error`
/// object directly; the two forms are mutually exclusive.
#[derive(Debug, Clone, PartialEq)]
pub enum MockOutcome {
    /// A valid completion response.
    ///
    /// Events are emitted in deterministic order: reasoning deltas, text
    /// chunks, tool-call deltas, then a terminal `Completed` event carrying
    /// the finish reason and optional opaque usage.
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
        /// Machine-readable failure code forwarded as
        /// [`ModelError::agos_code`].
        agos_code: String,
        /// Failure message.
        message: String,
        /// Retryability classification.
        retryable: bool,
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

    /// Construct an error outcome.
    pub fn error(
        agos_code: impl Into<String>,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self::Error {
            agos_code: agos_code.into(),
            message: message.into(),
            retryable,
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
}

/// One ordered step in a Mock script.
#[derive(Debug, Clone, PartialEq)]
pub struct MockStep {
    /// Optional assertion against the normalized request.
    pub expect: Option<RequestExpectation>,
    /// Response or error returned for the matched request.
    pub outcome: MockOutcome,
}

impl MockStep {
    /// Construct an unconditional step.
    pub fn new(outcome: MockOutcome) -> Self {
        Self {
            expect: None,
            outcome,
        }
    }

    /// Attach a request expectation to this step.
    pub fn with_expect(mut self, expect: RequestExpectation) -> Self {
        self.expect = Some(expect);
        self
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MockErrorWire {
    agos_code: String,
    message: String,
    retryable: bool,
}

#[derive(Serialize)]
struct MockErrorSerialize<'a> {
    agos_code: &'a str,
    message: &'a str,
    retryable: bool,
}

impl Serialize for MockStep {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let outcome_fields = match &self.outcome {
            MockOutcome::Response {
                reasoning_deltas,
                tool_call_deltas,
                usage,
                ..
            } => {
                2 + usize::from(usage.is_some())
                    + usize::from(!reasoning_deltas.is_empty())
                    + usize::from(!tool_call_deltas.is_empty())
            }
            MockOutcome::Error { .. } => 1,
        };
        let len = usize::from(self.expect.is_some()) + outcome_fields;
        let mut map = serializer.serialize_map(Some(len))?;
        if let Some(expect) = &self.expect {
            map.serialize_entry("expect", expect)?;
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
                agos_code,
                message,
                retryable,
            } => {
                map.serialize_entry(
                    "error",
                    &MockErrorSerialize {
                        agos_code,
                        message,
                        retryable: *retryable,
                    },
                )?;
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
        if map.contains_key("error") {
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
            let error_value = map.get("error").expect("checked error key presence");
            let error = serde_json::from_value::<MockErrorWire>(error_value.clone())
                .map_err(serde::de::Error::custom)?;
            return Ok(Self {
                expect,
                outcome: MockOutcome::Error {
                    agos_code: error.agos_code,
                    message: error.message,
                    retryable: error.retryable,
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

fn deserialize_optional_name<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    match Value::deserialize(deserializer)? {
        Value::String(name) => Ok(Some(name)),
        Value::Null => Err(serde::de::Error::custom("name must be a string, not null")),
        _ => Err(serde::de::Error::custom("name must be a string")),
    }
}

/// Strict ordered Mock script.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MockScript {
    /// Optional script name used as the Mock `model_name()`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_name"
    )]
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

    /// Parse a script from JSON using the strict deterministic format.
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
/// matches. Mismatches and exhaustion are hard errors; the driver never falls
/// back to a default response.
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
        let next_step = self.lock_next_step();
        self.script.steps.len().saturating_sub(*next_step)
    }

    /// Number of script steps consumed by accepted requests.
    pub fn consumed_steps(&self) -> usize {
        *self.lock_next_step()
    }

    fn lock_next_step(&self) -> std::sync::MutexGuard<'_, usize> {
        match self.next_step.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

impl ModelDriver for MockDriver {
    fn driver_name(&self) -> &str {
        MOCK_DRIVER_NAME
    }

    fn model_name(&self) -> &str {
        self.script.name.as_deref().unwrap_or(MOCK_DRIVER_NAME)
    }

    fn stream(&self, request: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        if request.cancellation().is_cancelled() {
            return Ok(Box::new(MockModelStream::new(
                VecDeque::from([ModelEvent::Error(ModelError::cancelled())]),
                request.cancellation().clone(),
            )));
        }
        let mut next_step = self.lock_next_step();
        let step_index = *next_step;
        let Some(step) = self.script.steps.get(step_index) else {
            return Err(ModelError::driver(format!(
                "mock script {:?} exhausted at request {step_index}: {} step(s) configured",
                self.script.name.as_deref().unwrap_or("<unnamed>"),
                self.script.steps.len()
            )));
        };
        if let Some(expect) = &step.expect
            && let Some(detail) = expect.mismatch(&request)
        {
            return Err(ModelError::driver(format!(
                "mock script step {step_index} request mismatch: {detail}"
            )));
        }
        *next_step = step_index + 1;
        let events = build_events(&step.outcome);
        Ok(Box::new(MockModelStream::new(
            events,
            request.cancellation().clone(),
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
            agos_code,
            message,
            retryable,
        } => {
            let error = ModelError::failed(message.clone())
                .with_agos_code(agos_code.clone())
                .with_retryable(*retryable)
                .with_timeout({
                    let lowered = agos_code.to_ascii_lowercase();
                    lowered.contains("timeout") || lowered.contains("timed_out")
                });
            events.push_back(ModelEvent::Error(error));
        }
    }
    events
}

struct MockModelStream {
    events: VecDeque<ModelEvent>,
    cancellation: crate::cancel::CancellationToken,
    finished: bool,
}

impl MockModelStream {
    fn new(events: VecDeque<ModelEvent>, cancellation: crate::cancel::CancellationToken) -> Self {
        Self {
            events,
            cancellation,
            finished: false,
        }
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
        if self.cancellation.is_cancelled() {
            self.finished = true;
            self.events.clear();
            return Some(ModelEvent::Error(ModelError::cancelled()));
        }
        let event = self.events.pop_front()?;
        if event.is_terminal() {
            self.finished = true;
            self.events.clear();
        }
        Some(event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn model_name_prefers_script_name_and_falls_back_to_driver_name() {
        let named = MockDriver::new(MockScript::new(Vec::new()).with_name("script-1"));
        assert_eq!(named.driver_name(), MOCK_DRIVER_NAME);
        assert_eq!(named.model_name(), "script-1");
        let unnamed = MockDriver::new(MockScript::new(Vec::new()));
        assert_eq!(unnamed.model_name(), MOCK_DRIVER_NAME);
    }

    #[test]
    fn script_json_round_trips_deterministically() {
        let script = MockScript::new(vec![
            MockStep::new(
                MockOutcome::response(["hel", "lo"], FinishReason::Stop)
                    .with_usage(json!({"input_tokens": 3})),
            )
            .with_expect(RequestExpectation::subset(
                json!({"messages": [{"content": [{"text": "hello"}]}]}),
            )),
            MockStep::new(MockOutcome::error("model_unavailable", "boom", false)),
        ])
        .with_name("fixture");

        let json = script.to_json_string().expect("serialize");
        assert_eq!(
            json,
            r#"{"name":"fixture","steps":[{"expect":{"subset":{"messages":[{"content":[{"text":"hello"}]}]}},"text_chunks":["hel","lo"],"finish_reason":"stop","usage":{"input_tokens":3}},{"error":{"agos_code":"model_unavailable","message":"boom","retryable":false}}]}"#
        );
        let parsed = MockScript::from_json_str(&json).expect("parse");
        assert_eq!(parsed, script);
        assert_eq!(parsed.to_json_string().expect("serialize again"), json);
    }

    #[test]
    fn script_name_accepts_absent_or_string_and_rejects_null() {
        assert_eq!(
            MockScript::from_json_str(r#"{"steps":[]}"#)
                .expect("absent name is valid")
                .name,
            None
        );
        assert_eq!(
            MockScript::from_json_str(r#"{"name":"script-1","steps":[]}"#)
                .expect("string name is valid")
                .name
                .as_deref(),
            Some("script-1")
        );
        let error = MockScript::from_json_str(r#"{"name":null,"steps":[]}"#)
            .expect_err("null name must be rejected");
        assert!(error.to_string().contains("name"), "{error}");
    }

    #[test]
    fn script_rejects_unknown_finish_reason_and_unknown_fields() {
        // INV-MODEL-4: only the closed six-variant finish reason enum is accepted.
        let unknown_reason = r#"{"steps":[{"text_chunks":[],"finish_reason":"end_turn"}]}"#;
        let err = MockScript::from_json_str(unknown_reason).expect_err("reject unknown reason");
        assert!(err.to_string().contains("end_turn"), "{err}");

        let unknown_field = r#"{"steps":[],"unexpected":true}"#;
        assert!(MockScript::from_json_str(unknown_field).is_err());

        let unknown_step_field =
            r#"{"steps":[{"text_chunks":[],"finish_reason":"stop","unexpected":true}]}"#;
        assert!(MockScript::from_json_str(unknown_step_field).is_err());
    }
}
