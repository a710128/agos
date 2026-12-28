//! Deterministic strict scripted Mock ModelDriver.
//!
//! Spec: docs/architecture/models.md

use crate::event::{ModelDriver, ModelError, ModelEvent, ModelStream, ToolCallDelta};
use crate::request::ModelRequest;
use agos_domain::FinishReason;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// Driver identifier reported by [`MockDriver`].
pub const MOCK_DRIVER_NAME: &str = "mock";

/// Optional subset assertions checked against a normalized model request.
///
/// Each populated field must match exactly; unset fields are unconstrained.
/// `{}` therefore matches any request.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestExpectation {
    /// Expected per-message concatenated text sequence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_texts: Option<Vec<String>>,
    /// Expected tool names in order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_names: Option<Vec<String>>,
    /// Expected options JSON object, compared exactly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Value>,
    /// Expected [`ModelRequest::fingerprint`] value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
}

impl RequestExpectation {
    /// Construct an empty expectation that matches any request.
    pub fn new() -> Self {
        Self::default()
    }

    /// Expect exact per-message text values.
    pub fn with_message_texts(mut self, message_texts: Vec<String>) -> Self {
        self.message_texts = Some(message_texts);
        self
    }

    /// Expect exact tool names in order.
    pub fn with_tool_names(mut self, tool_names: Vec<String>) -> Self {
        self.tool_names = Some(tool_names);
        self
    }

    /// Expect an exact options JSON object.
    pub fn with_options(mut self, options: Value) -> Self {
        self.options = Some(options);
        self
    }

    /// Expect an exact request fingerprint.
    pub fn with_fingerprint(mut self, fingerprint: impl Into<String>) -> Self {
        self.fingerprint = Some(fingerprint.into());
        self
    }

    fn mismatch(&self, request: &ModelRequest) -> Option<String> {
        if let Some(expected) = &self.message_texts {
            let actual = request.message_texts();
            if &actual != expected {
                return Some(format!(
                    "message_texts mismatch: expected {expected:?}, got {actual:?}"
                ));
            }
        }
        if let Some(expected) = &self.tool_names {
            let actual = request.tool_names();
            if &actual != expected {
                return Some(format!(
                    "tool_names mismatch: expected {expected:?}, got {actual:?}"
                ));
            }
        }
        if let Some(expected) = &self.options {
            let actual = request.options().as_value();
            if &actual != expected {
                return Some(format!(
                    "options mismatch: expected {expected}, got {actual}"
                ));
            }
        }
        if let Some(expected) = &self.fingerprint {
            let actual = request.fingerprint();
            if &actual != expected {
                return Some(format!(
                    "fingerprint mismatch: expected {expected:?}, got {actual:?}"
                ));
            }
        }
        None
    }
}

/// Outcome of one Mock script step.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MockOutcome {
    /// A valid completion response.
    ///
    /// Events are emitted in deterministic order: reasoning deltas, text
    /// deltas, tool-call deltas, then a terminal `Completed` event carrying
    /// the finish reason and optional opaque usage.
    Response {
        /// Incremental text chunks in order.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        text_deltas: Vec<String>,
        /// Incremental reasoning chunks in order.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        reasoning_deltas: Vec<String>,
        /// Incremental tool-call argument chunks in order.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        tool_call_deltas: Vec<ToolCallDelta>,
        /// Normalized closed finish reason.
        finish_reason: FinishReason,
        /// Optional opaque usage JSON.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<Value>,
    },
    /// A failed model call with no valid completion response.
    Error {
        /// Failure message.
        message: String,
        /// Optional retryability classification (unclassified while `Q-MODEL-3` is open).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retryable: Option<bool>,
        /// Optional internal provider diagnostic detail.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        diagnostic: Option<String>,
    },
}

impl MockOutcome {
    /// Construct a text completion outcome with ordered text deltas.
    pub fn response<I, S>(text_deltas: I, finish_reason: FinishReason) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::Response {
            text_deltas: text_deltas.into_iter().map(Into::into).collect(),
            reasoning_deltas: Vec::new(),
            tool_call_deltas: Vec::new(),
            finish_reason,
            usage: None,
        }
    }

    /// Construct an error outcome.
    pub fn error(message: impl Into<String>) -> Self {
        Self::Error {
            message: message.into(),
            retryable: None,
            diagnostic: None,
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

    /// Attach a retryability classification to an error outcome.
    pub fn with_retryable(mut self, retryable: bool) -> Self {
        if let Self::Error {
            retryable: slot, ..
        } = &mut self
        {
            *slot = Some(retryable);
        }
        self
    }

    /// Attach internal diagnostics to an error outcome.
    pub fn with_diagnostic(mut self, diagnostic: impl Into<String>) -> Self {
        if let Self::Error {
            diagnostic: slot, ..
        } = &mut self
        {
            *slot = Some(diagnostic.into());
        }
        self
    }
}

/// One ordered step in a Mock script.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MockStep {
    /// Optional assertion against the normalized request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<RequestExpectation>,
    /// Response or error returned for the matched request.
    pub response: MockOutcome,
}

impl MockStep {
    /// Construct an unconditional step.
    pub fn new(response: MockOutcome) -> Self {
        Self {
            expect: None,
            response,
        }
    }

    /// Attach a request expectation to this step.
    pub fn with_expect(mut self, expect: RequestExpectation) -> Self {
        self.expect = Some(expect);
        self
    }
}

/// Strict ordered Mock script.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MockScript {
    /// Optional diagnostic script name.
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

    /// Attach a diagnostic script name.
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
    cursor: Mutex<usize>,
}

impl MockDriver {
    /// Construct a driver from a script.
    pub fn new(script: MockScript) -> Self {
        Self {
            script: Arc::new(script),
            cursor: Mutex::new(0),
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
        let cursor = self.lock_cursor();
        self.script.steps.len().saturating_sub(*cursor)
    }

    /// Number of script steps consumed by accepted requests.
    pub fn consumed_steps(&self) -> usize {
        *self.lock_cursor()
    }

    fn lock_cursor(&self) -> std::sync::MutexGuard<'_, usize> {
        match self.cursor.lock() {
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

    fn stream(&self, request: ModelRequest) -> Result<Box<dyn ModelStream>, ModelError> {
        if request.cancellation().is_cancelled() {
            return Ok(Box::new(MockModelStream::new(
                VecDeque::from([ModelEvent::Error(ModelError::cancelled())]),
                request.cancellation().clone(),
            )));
        }
        let mut cursor = self.lock_cursor();
        let step_index = *cursor;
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
        *cursor = step_index + 1;
        let events = build_events(&step.response);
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
            text_deltas,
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
            for delta in text_deltas {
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
            message,
            retryable,
            diagnostic,
        } => {
            let mut error = ModelError::failed(message.clone()).with_optional_retryable(*retryable);
            if let Some(diagnostic) = diagnostic {
                error = error.with_diagnostic(diagnostic.clone());
            }
            events.push_back(ModelEvent::Error(error));
        }
    }
    events
}

struct MockModelStream {
    events: VecDeque<ModelEvent>,
    cancellation: crate::request::CancellationToken,
    finished: bool,
}

impl MockModelStream {
    fn new(events: VecDeque<ModelEvent>, cancellation: crate::request::CancellationToken) -> Self {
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
            .with_expect(RequestExpectation::new().with_message_texts(vec!["hello".to_owned()])),
            MockStep::new(MockOutcome::error("boom").with_retryable(false)),
        ])
        .with_name("fixture");

        let json = script.to_json_string().expect("serialize");
        assert_eq!(
            json,
            r#"{"name":"fixture","steps":[{"expect":{"message_texts":["hello"]},"response":{"kind":"response","text_deltas":["hel","lo"],"finish_reason":"stop","usage":{"input_tokens":3}}},{"response":{"kind":"error","message":"boom","retryable":false}}]}"#
        );
        let parsed = MockScript::from_json_str(&json).expect("parse");
        assert_eq!(parsed, script);
        assert_eq!(parsed.to_json_string().expect("serialize again"), json);
    }

    #[test]
    fn script_rejects_unknown_finish_reason_and_unknown_fields() {
        // INV-MODEL-4: only the closed six-variant finish reason enum is accepted.
        let unknown_reason =
            r#"{"steps":[{"response":{"kind":"response","finish_reason":"end_turn"}}]}"#;
        let err = MockScript::from_json_str(unknown_reason).expect_err("reject unknown reason");
        assert!(err.to_string().contains("end_turn"), "{err}");

        let unknown_field = r#"{"steps":[],"unexpected":true}"#;
        assert!(MockScript::from_json_str(unknown_field).is_err());

        let unknown_outcome_kind = r#"{"steps":[{"response":{"kind":"teleport","message":"x"}}]}"#;
        assert!(MockScript::from_json_str(unknown_outcome_kind).is_err());
    }
}
