//! Generic tool registry, execution ports, and result classification.
//!
//! Spec: docs/architecture/tools.md

pub(crate) mod gate;
pub mod idempotency;
pub mod runtime;

use std::collections::BTreeMap;
use std::sync::Arc;

use agos_domain::events::ErrorPayload;
use agos_domain::{BotId, ErrorInfo, JsonValue, ThreadId, ToolCallId};
use agos_model::CancellationToken;
use agos_thread::{ToolSpec, ToolWaitability};
use serde_json::Value;

pub use idempotency::{
    FreshIdempotencyGuard, IdempotencyCheck, PersistedToolCall, ToolIdempotencyGuard,
    canonical_json, evaluate_idempotency,
};
pub use runtime::{ToolRuntime, ToolsContextHook, ToolsLifecycleHook, ToolsToolHook};

/// Default output truncation threshold for M2 fake tools.
pub(crate) const DEFAULT_ECHO_TRUNCATE: usize = 1024;

/// Result status of a tool invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolInvocationStatus {
    /// The tool returned a successful result.
    Ok,
    /// The tool returned a model-visible tool-level error result.
    ToolError,
    /// The tool failed at the execution layer (`tool.call.failed`).
    ExecutionFailed,
}

/// One tool invocation passed to a [`ToolInvoker`].
#[derive(Debug, Clone)]
pub struct ToolInvocation {
    /// Canonical Agos tool call identifier.
    pub call_id: ToolCallId,
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Owning Thread identifier.
    pub thread_id: ThreadId,
    /// Tool name.
    pub tool_name: String,
    /// Parsed tool input JSON.
    pub input: Value,
    /// Cooperative cancellation token for tool work.
    pub cancellation: CancellationToken,
}

/// Result of a tool invocation.
#[derive(Debug, Clone)]
pub struct ToolInvocationResult {
    /// Result classification.
    pub status: ToolInvocationStatus,
    /// Structured result JSON for `ok` results.
    pub result: Option<Value>,
    /// Error details for tool/execution errors.
    pub error: Option<ErrorInfo>,
    /// Deterministic text content for the tool result message.
    pub content: String,
}

impl ToolInvocationResult {
    /// Construct a successful invocation result.
    pub fn ok(result: Value, content: String) -> Self {
        Self {
            status: ToolInvocationStatus::Ok,
            result: Some(result),
            error: None,
            content,
        }
    }

    /// Construct a model-visible tool-level error result.
    pub fn tool_error(error: ErrorInfo, content: String) -> Self {
        Self {
            status: ToolInvocationStatus::ToolError,
            result: None,
            error: Some(error),
            content,
        }
    }

    /// Construct an execution-layer failure result.
    pub fn execution_failed(error: ErrorInfo, content: String) -> Self {
        Self {
            status: ToolInvocationStatus::ExecutionFailed,
            result: None,
            error: Some(error),
            content,
        }
    }
}

/// Tool execution port.
pub trait ToolInvoker: Send + Sync {
    /// Execute one canonical tool invocation.
    fn invoke(&self, invocation: &ToolInvocation) -> ToolInvocationResult;
}

/// Internal execution classification used by the hook runtime.
#[derive(Clone)]
pub(crate) enum ToolRunOutcome {
    /// Successful result.
    Ok { result: Value, content: String },
    /// Tool-level error result.
    ToolError { error: ErrorInfo, content: String },
    /// Execution-layer failure.
    ExecutionFailed { error: ErrorInfo, content: String },
}

impl From<ToolInvocationResult> for ToolRunOutcome {
    fn from(result: ToolInvocationResult) -> Self {
        match result.status {
            ToolInvocationStatus::Ok => Self::Ok {
                result: result.result.unwrap_or(Value::Null),
                content: result.content,
            },
            ToolInvocationStatus::ToolError => Self::ToolError {
                error: result.error.unwrap_or_else(|| {
                    ErrorInfo::non_retryable("tool_error", result.content.clone())
                }),
                content: result.content,
            },
            ToolInvocationStatus::ExecutionFailed => Self::ExecutionFailed {
                error: result.error.unwrap_or_else(|| {
                    ErrorInfo::non_retryable("tool_execution_failed", result.content.clone())
                }),
                content: result.content,
            },
        }
    }
}

/// Opaque tool execution dispatch kind owned by the extension registry.
#[cfg_attr(not(feature = "test-support"), allow(dead_code))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolKind {
    /// Ordinary synchronous/invoker tool executed in the current Step.
    Simple,
    /// Computed wait tool handled by the `wait` module.
    Wait,
    /// Backgroundable shell-like tool executed by the Job runtime.
    Shell,
    /// Backgroundable subagent tool executed by the subagent runtime.
    Subagent,
}

/// Registered tool specifications and execution dispatch registry.
#[derive(Clone, Default)]
pub struct ToolRegistry {
    specs: BTreeMap<String, ToolSpec>,
    invokers: BTreeMap<String, Arc<dyn ToolInvoker>>,
    kinds: BTreeMap<String, ToolKind>,
}

impl ToolRegistry {
    /// Create an empty registry (production M2 default: no built-in tools).
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a simple tool with its spec and execution port.
    pub fn register_invoker(&mut self, spec: ToolSpec, invoker: Arc<dyn ToolInvoker>) {
        let name = spec.name.clone();
        self.specs.insert(name.clone(), spec);
        self.kinds.insert(name.clone(), ToolKind::Simple);
        self.invokers.insert(name, invoker);
    }

    #[cfg_attr(not(feature = "test-support"), allow(dead_code))]
    pub(crate) fn register(&mut self, name: &str, kind: ToolKind, spec: ToolSpec) {
        self.specs.insert(name.to_owned(), spec);
        self.kinds.insert(name.to_owned(), kind);
    }

    /// Current tool specifications in deterministic name order.
    pub fn specs(&self) -> Vec<ToolSpec> {
        self.specs.values().cloned().collect()
    }

    /// Look up a tool spec by name.
    pub fn spec(&self, name: &str) -> Option<&ToolSpec> {
        self.specs.get(name)
    }

    pub(crate) fn kind(&self, name: &str) -> Option<ToolKind> {
        self.kinds.get(name).copied()
    }

    pub(crate) fn invoker(&self, name: &str) -> Option<Arc<dyn ToolInvoker>> {
        self.invokers.get(name).cloned()
    }

    /// Tool definitions expressed with the neutral model tool schema.
    pub fn model_tool_definitions(&self) -> Vec<agos_model::ToolDefinition> {
        self.specs
            .values()
            .map(|spec| {
                let mut definition =
                    agos_model::ToolDefinition::new(spec.name.clone(), spec.parameters.clone());
                if let Some(description) = &spec.description {
                    definition = definition.with_description(description.clone());
                }
                definition
            })
            .collect()
    }
}

/// Convenience constructor for a non-waitable tool spec.
pub fn simple_tool_spec(
    name: impl Into<String>,
    description: impl Into<String>,
    parameters: Value,
) -> ToolSpec {
    ToolSpec::new(name, parameters, ToolWaitability::NonWaitable).with_description(description)
}

/// Convert `serde_json::Value` into the pure domain JSON value.
pub(crate) fn value_to_json(value: Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Bool(value) => JsonValue::Bool(value),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                JsonValue::Integer(value)
            } else if let Some(value) = number.as_u64() {
                JsonValue::Unsigned(value)
            } else {
                JsonValue::Float(number.as_f64().unwrap_or(0.0))
            }
        }
        Value::String(value) => JsonValue::String(value),
        Value::Array(values) => JsonValue::Array(values.into_iter().map(value_to_json).collect()),
        Value::Object(entries) => JsonValue::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key, value_to_json(value)))
                .collect(),
        ),
    }
}

/// Convert an `ErrorInfo` into its event payload shape.
pub(crate) fn error_to_payload(error: &ErrorInfo) -> ErrorPayload {
    ErrorPayload {
        agos_code: error.agos_code.clone(),
        message: error.message.clone(),
        retryable: false,
    }
}

/// Deterministic output truncation for fake/M2 tool results.
pub(crate) fn truncate_output(input: &Value, output: String) -> (String, bool, usize) {
    let limit = input
        .get("max_output")
        .or_else(|| input.get("truncate_to"))
        .and_then(Value::as_u64)
        .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
        .unwrap_or(DEFAULT_ECHO_TRUNCATE);
    let length = output.chars().count();
    if length <= limit {
        return (output, false, length);
    }
    let mut truncated: String = output.chars().take(limit).collect();
    truncated.push_str("\n[output truncated]");
    (truncated, true, length)
}
