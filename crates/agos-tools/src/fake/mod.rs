//! M2 deterministic fake tools and controllable gate/Job test controller.
//!
//! Spec: docs/architecture/tools.md
//!
//! This module is compiled only with the `test-support` feature and is not part
//! of the production default tool set.

use std::sync::Arc;

use agos_domain::ErrorInfo;
use agos_thread::{ToolSpec, ToolWaitability};
use serde_json::{Value, json};

use crate::tools::gate::{GateController, GateWait, wait_gate};
use crate::tools::idempotency::ToolIdempotencyGuard;
use crate::tools::runtime::{ToolRuntime, fake_runtime};
use crate::tools::{
    ToolInvocation, ToolInvocationResult, ToolInvoker, ToolKind, ToolRegistry, truncate_output,
};

/// Fake echo tool name.
pub const FAKE_ECHO: &str = "fake_echo";
/// Fake lookup tool name.
pub const LOOKUP: &str = "lookup";
/// Fake gate tool name.
pub const FAKE_GATE: &str = "fake_gate";
/// Fake shell tool name.
pub const FAKE_SHELL: &str = "fake_shell";
/// Fake subagent tool name.
pub const FAKE_SUBAGENT: &str = "fake_subagent";

/// Test controller for deterministic fake gate and fake Job coordination.
#[derive(Clone, Default)]
pub struct FakeToolController {
    gates: Arc<GateController>,
}

impl FakeToolController {
    /// Create an empty controller.
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn gate_controller(&self) -> Arc<GateController> {
        Arc::clone(&self.gates)
    }

    /// Release a blocking `fake_gate` identified by gate id (or call id).
    pub fn release_gate(&self, id: &str) -> bool {
        self.gates.release(id);
        true
    }

    /// Complete a blocking `fake_gate` with a tool-level failure.
    pub fn fail_gate(&self, id: &str, message: impl Into<String>) -> bool {
        self.gates.fail(id, message.into());
        true
    }

    /// Release a blocking backgroundable fake job identified by job/call/gate id.
    pub fn release_job(&self, id: &str) -> bool {
        self.gates.release(id);
        true
    }

    /// Fail a blocking backgroundable fake job identified by job/call/gate id.
    pub fn fail_job(&self, id: &str, message: impl Into<String>) -> bool {
        self.gates.fail(id, message.into());
        true
    }

    /// Alias for [`FakeToolController::release_gate`]/`release_job`.
    pub fn release(&self, id: &str) -> bool {
        self.gates.release(id);
        true
    }

    /// Alias for [`FakeToolController::fail_gate`]/`fail_job`.
    pub fn fail(&self, id: &str, message: impl Into<String>) -> bool {
        self.gates.fail(id, message.into());
        true
    }

    /// Release every currently known gate/job block.
    pub fn release_all(&self) {
        self.gates.release_all();
    }

    /// Fail every currently known gate/job block with `message`.
    pub fn fail_all(&self, message: impl Into<String>) {
        self.gates.fail_all(&message.into());
    }
}

/// Build the test-support runtime and its shared fake controller.
pub fn test_runtime(
    guard: Arc<dyn ToolIdempotencyGuard>,
) -> (ToolRuntime, Arc<FakeToolController>) {
    let controller = Arc::new(FakeToolController::new());
    let gates = controller.gate_controller();
    let runtime = fake_runtime(fake_registry(gates), guard, controller.as_ref());
    (runtime, controller)
}

fn fake_registry(gates: Arc<GateController>) -> ToolRegistry {
    let mut registry = ToolRegistry::new();
    registry.register_invoker(
        ToolSpec::new(
            FAKE_ECHO,
            json!({
                "type": "object",
                "properties": {"text": {"type": "string"}},
                "required": ["text"]
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description("Echo deterministic test text"),
        Arc::new(EchoInvoker),
    );
    registry.register_invoker(
        ToolSpec::new(
            LOOKUP,
            json!({
                "type": "object",
                "properties": {"key": {"type": "string"}},
                "required": ["key"]
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description("Look up a deterministic test value"),
        Arc::new(LookupInvoker),
    );
    registry.register_invoker(
        ToolSpec::new(
            FAKE_GATE,
            json!({
                "type": "object",
                "properties": {
                    "gate_id": {"type": "string"},
                    "open": {"type": "boolean"},
                    "fail": {"type": "boolean"}
                }
            }),
            ToolWaitability::NonWaitable,
        )
        .with_description("Controllable blocking test tool"),
        Arc::new(GateInvoker { gates }),
    );
    registry.register(
        FAKE_SHELL,
        ToolKind::Shell,
        ToolSpec::new(
            FAKE_SHELL,
            json!({
                "type": "object",
                "properties": {
                    "command": {"type": "string"},
                    "workdir": {"type": "string"},
                    "timeout": {"type": "integer", "minimum": 0},
                    "background": {"type": "boolean"}
                },
                "required": ["command"]
            }),
            ToolWaitability::Waitable,
        )
        .with_description("Deterministic fake shell tool"),
    );
    registry.register(
        FAKE_SUBAGENT,
        ToolKind::Subagent,
        crate::subagent::subagent_tool_spec(FAKE_SUBAGENT),
    );
    registry.register(
        crate::wait::WAIT_TOOL_NAME,
        ToolKind::Wait,
        crate::wait::tool_spec(),
    );
    registry
}

struct EchoInvoker;

impl ToolInvoker for EchoInvoker {
    fn invoke(&self, invocation: &ToolInvocation) -> ToolInvocationResult {
        run_fake_lookup_or_echo(FAKE_ECHO, &invocation.input)
    }
}

struct LookupInvoker;

impl ToolInvoker for LookupInvoker {
    fn invoke(&self, invocation: &ToolInvocation) -> ToolInvocationResult {
        run_fake_lookup_or_echo(LOOKUP, &invocation.input)
    }
}

struct GateInvoker {
    gates: Arc<GateController>,
}

impl ToolInvoker for GateInvoker {
    fn invoke(&self, invocation: &ToolInvocation) -> ToolInvocationResult {
        run_fake_gate(&self.gates, invocation)
    }
}

fn run_fake_lookup_or_echo(tool_name: &str, input: &Value) -> ToolInvocationResult {
    let Some(object) = input.as_object() else {
        let message = format!("{tool_name} input must be a JSON object");
        return ToolInvocationResult::tool_error(
            ErrorInfo::non_retryable("invalid_arguments", message.clone()),
            message,
        );
    };
    let text = if tool_name == FAKE_ECHO {
        match object.get("text").and_then(Value::as_str) {
            Some(text) => text.to_owned(),
            None => {
                let message = "fake_echo requires a string text argument".to_owned();
                return ToolInvocationResult::tool_error(
                    ErrorInfo::non_retryable("invalid_arguments", message.clone()),
                    message,
                );
            }
        }
    } else {
        match object.get("key").and_then(Value::as_str) {
            Some(key) => format!("value:{key}"),
            None => {
                let message = "lookup requires a string key argument".to_owned();
                return ToolInvocationResult::tool_error(
                    ErrorInfo::non_retryable("invalid_arguments", message.clone()),
                    message,
                );
            }
        }
    };
    if tool_name == LOOKUP
        && object
            .get("key")
            .and_then(Value::as_str)
            .is_some_and(|key| key.contains("missing"))
    {
        let message = "lookup key not found".to_owned();
        return ToolInvocationResult::tool_error(
            ErrorInfo::non_retryable("not_found", message.clone()),
            message,
        );
    }
    if object.get("execution_error").and_then(Value::as_bool) == Some(true)
        || object.get("crash").and_then(Value::as_bool) == Some(true)
        || object.get("panic").and_then(Value::as_bool) == Some(true)
    {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("tool execution failed")
            .to_owned();
        return ToolInvocationResult::execution_failed(
            ErrorInfo::non_retryable("tool_execution_failed", message.clone()),
            message,
        );
    }
    if let Some(error_flag) = object.get("error")
        && error_flag != &Value::Bool(false)
    {
        let message = error_flag
            .as_str()
            .map(str::to_owned)
            .or_else(|| {
                object
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| format!("{tool_name} tool error"));
        return ToolInvocationResult::tool_error(
            ErrorInfo::non_retryable("tool_error", message.clone()),
            message,
        );
    }
    if object.get("fail").and_then(Value::as_bool) == Some(true) {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("tool failed")
            .to_owned();
        return ToolInvocationResult::tool_error(
            ErrorInfo::non_retryable("tool_error", message.clone()),
            message,
        );
    }
    let (content, truncated, original_length) = truncate_output(input, text);
    let result_content = content.clone();
    ToolInvocationResult::ok(
        json!({
            "output": content,
            "content": result_content,
            "truncated": truncated,
            "metadata": {
                "truncated": truncated,
                "original_length": original_length,
            },
        }),
        content,
    )
}

fn run_fake_gate(gates: &GateController, invocation: &ToolInvocation) -> ToolInvocationResult {
    let Some(object) = invocation.input.as_object() else {
        let message = "fake_gate input must be a JSON object".to_owned();
        return ToolInvocationResult::tool_error(
            ErrorInfo::non_retryable("invalid_arguments", message.clone()),
            message,
        );
    };
    let gate_id = object
        .get("gate_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| invocation.call_id.to_string());
    if object.get("execution_error").and_then(Value::as_bool) == Some(true)
        || object.get("crash").and_then(Value::as_bool) == Some(true)
    {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("gate execution failed")
            .to_owned();
        return ToolInvocationResult::execution_failed(
            ErrorInfo::non_retryable("tool_execution_failed", message.clone()),
            message,
        );
    }
    if object.get("fail").and_then(Value::as_bool) == Some(true) {
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("gate failed")
            .to_owned();
        return ToolInvocationResult::tool_error(
            ErrorInfo::non_retryable("tool_error", message.clone()),
            message,
        );
    }
    if object.get("open").and_then(Value::as_bool) != Some(true) {
        let gate = gates.gate(&gate_id);
        match wait_gate(&gate, &invocation.cancellation) {
            GateWait::Cancelled => {
                return ToolInvocationResult::execution_failed(
                    ErrorInfo::non_retryable("cancelled", "gate cancelled"),
                    "gate cancelled".to_owned(),
                );
            }
            GateWait::Failed(message) => {
                return ToolInvocationResult::tool_error(
                    ErrorInfo::non_retryable("tool_error", message.clone()),
                    message,
                );
            }
            GateWait::Released => {}
        }
    }
    let content = format!("gate {gate_id} released");
    ToolInvocationResult::ok(json!({"output": content, "gate_id": gate_id}), content)
}

/// Public helper to execute `fake_echo`/`lookup` behavior directly in tests.
pub fn echo_lookup_outcome(tool_name: &str, input: &Value) -> ToolInvocationResult {
    run_fake_lookup_or_echo(tool_name, input)
}

/// Public helper to execute fake shell/Lookup through a registry spec list.
pub fn fake_tool_specs() -> Vec<ToolSpec> {
    let controller = Arc::new(FakeToolController::new());
    fake_registry(controller.gate_controller()).specs()
}
