//! Test-support fake tools compiled only for the `test-support` feature or tests.
//!
//! Spec: docs/architecture/tools.md

pub mod host;
pub mod shell;
pub mod subagent;

pub use host::FakeHost;
pub use shell::{FakeShell, FakeShellAction, register_fake_shell};
pub use subagent::{FakeSubagent, FakeSubagentAction, register_fake_subagent};

use crate::engine::{ToolEmission, ToolEngineSink};
use crate::runtime::{ToolHandler, ToolRuntime};
use agos_domain::JsonValue;
use agos_thread::{TaskContext, ToolCallRequest, ToolError, ToolExecution, ToolSpec};
use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

fn extract_text(input: &JsonValue) -> String {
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

fn echo_parameters() -> JsonValue {
    let properties = BTreeMap::from([(
        "text".to_owned(),
        JsonValue::Object(BTreeMap::from([(
            "type".to_owned(),
            JsonValue::String("string".to_owned()),
        )])),
    )]);
    JsonValue::Object(BTreeMap::from([
        ("type".to_owned(), JsonValue::String("object".to_owned())),
        ("properties".to_owned(), JsonValue::Object(properties)),
        (
            "required".to_owned(),
            JsonValue::Array(vec![JsonValue::String("text".to_owned())]),
        ),
        ("additionalProperties".to_owned(), JsonValue::Bool(false)),
    ]))
}

/// Build the `fake_echo` tool spec.
pub fn fake_echo_spec() -> ToolSpec {
    ToolSpec::new("fake_echo", echo_parameters()).with_description("Echo input text")
}

/// Build the `fake_echo` handler returning the input text.
pub fn fake_echo_handler() -> ToolHandler {
    Arc::new(|call: &ToolCallRequest, _ctx: &TaskContext| {
        let text = extract_text(&call.input);
        Ok(ToolExecution {
            content: text.clone(),
            result: Some(JsonValue::String(text)),
            is_error: false,
        })
    })
}

/// Return the `fake_echo` spec and handler pair.
pub fn fake_echo() -> (ToolSpec, ToolHandler) {
    (fake_echo_spec(), fake_echo_handler())
}

/// Register `fake_echo` in a runtime; returns whether it became the owner.
pub fn register_fake_echo(runtime: &mut ToolRuntime) -> bool {
    let (spec, handler) = fake_echo();
    runtime.register(spec, handler)
}

struct GateState {
    entered: usize,
    active: usize,
    max_concurrent: usize,
    permits: usize,
    open: bool,
    closed: bool,
}

/// Controllable blocking tool used to exercise concurrency and cancellation.
pub struct FakeGate {
    state: Mutex<GateState>,
    cv: Condvar,
}

impl FakeGate {
    /// Construct a gate with no permits released.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState {
                entered: 0,
                active: 0,
                max_concurrent: 0,
                permits: 0,
                open: false,
                closed: false,
            }),
            cv: Condvar::new(),
        })
    }

    /// Number of calls that entered the gate.
    pub fn entered_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entered
    }

    /// Maximum concurrent calls observed inside the gate.
    pub fn max_concurrent(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .max_concurrent
    }

    /// Current number of active calls inside the gate.
    pub fn active_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .active
    }

    /// Wait until at least `count` calls entered or the timeout expires.
    pub fn wait_entered(&self, count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while state.entered < count {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (guard, _) = self
                .cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            state = guard;
        }
        true
    }

    /// Release one waiting call.
    pub fn release_one(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.permits += 1;
        self.cv.notify_all();
    }

    /// Release all waiting and future calls until closed.
    pub fn release_all(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.open = true;
        self.cv.notify_all();
    }

    /// Close the gate so waiting/future calls fail as cancelled.
    pub fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.closed = true;
        self.cv.notify_all();
    }

    /// Build a permissive tool spec for this gate with the given name.
    pub fn spec(&self, name: impl Into<String>) -> ToolSpec {
        ToolSpec::new(name.into(), JsonValue::Null)
    }

    /// Build the handler that blocks until released.
    pub fn handler(self: &Arc<Self>) -> ToolHandler {
        let gate = Arc::clone(self);
        Arc::new(move |call: &ToolCallRequest, _ctx: &TaskContext| {
            let text = extract_text(&call.input);
            let mut state = gate.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.entered += 1;
            state.active += 1;
            if state.active > state.max_concurrent {
                state.max_concurrent = state.active;
            }
            gate.cv.notify_all();
            loop {
                if state.closed {
                    state.active -= 1;
                    gate.cv.notify_all();
                    return Err(ToolError::new("gate closed").with_code("cancelled"));
                }
                if state.open {
                    break;
                }
                if state.permits > 0 {
                    state.permits -= 1;
                    break;
                }
                state = gate.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
            }
            state.active -= 1;
            gate.cv.notify_all();
            Ok(ToolExecution {
                content: text.clone(),
                result: Some(JsonValue::String(text)),
                is_error: false,
            })
        })
    }

    /// Register a named gate tool in a runtime; returns whether it became the owner.
    pub fn register(self: &Arc<Self>, runtime: &mut ToolRuntime, name: impl Into<String>) -> bool {
        runtime.register(self.spec(name), self.handler())
    }
}

/// Recording sink collecting engine emissions in order.
#[derive(Debug, Default)]
pub struct CollectingSink {
    emissions: Mutex<Vec<ToolEmission>>,
}

impl CollectingSink {
    /// Construct an empty sink.
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Snapshot collected emissions.
    pub fn emissions(&self) -> Vec<ToolEmission> {
        self.emissions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Drain collected emissions.
    pub fn take(&self) -> Vec<ToolEmission> {
        std::mem::take(
            &mut *self
                .emissions
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }
}

impl ToolEngineSink for CollectingSink {
    fn emit(&self, emission: ToolEmission) {
        self.emissions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(emission);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{BotId, ThreadId};
    use agos_thread::{TaskContext, ToolName, ToolPolicy, ToolSource};

    fn context(policy: ToolPolicy) -> TaskContext {
        TaskContext {
            bot_id: BotId::parse("bot_018f0000-0000-7000-8000-000000000000").unwrap(),
            thread_id: ThreadId::parse("thr_018f0000-0000-7000-8000-000000000000").unwrap(),
            base_priority: 128,
            durability: agos_thread::Durability::Durable,
            ownership: agos_thread::Ownership::BotRootDetached,
            tool_policy: policy,
            model_projection: agos_thread::ProjectionScope::Full,
            task_tag: None,
            budgets: agos_thread::TaskBudgets::default(),
            origin: agos_domain::ThreadOrigin::User,
        }
    }

    fn call(name: &str, input: JsonValue) -> ToolCallRequest {
        ToolCallRequest {
            call_id: agos_domain::ToolCallId::parse("call_018f0000-0000-7000-8000-000000000000")
                .unwrap(),
            turn_id: agos_domain::TurnId::parse("turn_018f0000-0000-7000-8000-000000000000")
                .unwrap(),
            reply_message_id: agos_domain::MessageId::parse(
                "msg_018f0000-0000-7000-8000-000000000000",
            )
            .unwrap(),
            provider_call_id: None,
            tool_name: ToolName::new(name),
            input,
            idempotency_key: "call-1".to_owned(),
            attempt: 1,
        }
    }

    #[test]
    fn fake_echo_returns_input_text_and_is_filtered_by_policy() {
        let mut runtime = ToolRuntime::new();
        assert!(register_fake_echo(&mut runtime));
        assert!(!register_fake_echo(&mut runtime));
        assert_eq!(runtime.diagnostics().len(), 1);
        let ctx = context(ToolPolicy::All);
        let specs = runtime.specs(&ctx);
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].name.as_str(), "fake_echo");
        let input = JsonValue::Object(BTreeMap::from([(
            "text".to_owned(),
            JsonValue::String("hello".to_owned()),
        )]));
        let result = runtime.start(call("fake_echo", input), &ctx).expect("echo");
        assert_eq!(result.content, "hello");
        assert!(!result.is_error);
        let denied = context(ToolPolicy::None);
        assert!(runtime.specs(&denied).is_empty());
        assert!(
            runtime
                .start(call("fake_echo", JsonValue::Null), &denied)
                .is_err()
        );
    }

    #[test]
    fn fake_echo_validates_required_arguments() {
        let mut runtime = ToolRuntime::new();
        assert!(register_fake_echo(&mut runtime));
        let ctx = context(ToolPolicy::All);
        let error = runtime
            .start(call("fake_echo", JsonValue::Object(BTreeMap::new())), &ctx)
            .expect_err("missing text");
        assert_eq!(error.agos_code.as_deref(), Some("missing_argument"));
    }

    #[test]
    fn fake_gate_blocks_until_released_and_tracks_concurrency() {
        let gate = FakeGate::new();
        let mut runtime = ToolRuntime::new();
        assert!(gate.register(&mut runtime, "fake_gate"));
        let ctx = context(ToolPolicy::All);
        let ctx_thread = ctx.clone();
        let first = std::thread::spawn(move || {
            runtime.start(
                call("fake_gate", JsonValue::String("a".to_owned())),
                &ctx_thread,
            )
        });
        assert!(gate.wait_entered(1, Duration::from_secs(5)));
        assert_eq!(gate.entered_count(), 1);
        gate.release_one();
        let result = first.join().unwrap().expect("gate result");
        assert_eq!(result.content, "a");
        assert_eq!(gate.max_concurrent(), 1);
        gate.close();
        let mut runtime2 = ToolRuntime::new();
        assert!(gate.register(&mut runtime2, "fake_gate_2"));
        // Closed gate fails as cancelled.
        let err = runtime2
            .start(call("fake_gate_2", JsonValue::Null), &ctx)
            .expect_err("closed gate");
        assert_eq!(err.agos_code.as_deref(), Some("cancelled"));
    }
}
