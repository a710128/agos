//! Replaceable pre-retrieval and tool execution ports.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/memory-retrieval.md,
//! docs/architecture/tools.md

use agos_domain::{BotId, ErrorInfo, Message, MessageId, ThreadId, ToolCallId, TurnId};
use agos_model::CancellationToken;
use serde_json::Value;

/// Read-only context snapshot passed to pre-retrieval before the main model call.
#[derive(Debug, Clone)]
pub struct PreRetrievalSnapshot<'a> {
    /// Target Thread identifier.
    pub thread_id: &'a ThreadId,
    /// Turn identifier allocated for this wake.
    pub turn_id: &'a TurnId,
    /// Message that triggered this wake turn.
    pub trigger_message_id: &'a MessageId,
    /// Canonical context messages in request order.
    pub messages: &'a [Message],
}

/// Replaceable pre-retrieval hook invoked after inbox delivery and before
/// model request persistence in the M2 model loop.
pub trait PreRetrievalHook: Send + Sync {
    /// Observe the read-only snapshot for one wake turn.
    fn pre_retrieve(&self, snapshot: PreRetrievalSnapshot<'_>);
}

/// No-op pre-retrieval implementation (M2 placeholder).
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopPreRetrieval;

impl PreRetrievalHook for NoopPreRetrieval {
    fn pre_retrieve(&self, _snapshot: PreRetrievalSnapshot<'_>) {}
}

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

/// Tool execution port.
pub trait ToolInvoker: Send + Sync {
    /// Execute one canonical tool invocation.
    fn invoke(&self, invocation: &ToolInvocation) -> ToolInvocationResult;
}

/// Tool idempotency guard port prepared from the persisted tool ledger.
pub trait ToolIdempotencyGuard: Send + Sync {
    /// Return whether a call is fresh, cached, or conflicting.
    fn prepare(
        &self,
        bot_id: &BotId,
        idempotency_key: &str,
        tool_name: &str,
        input: &Value,
    ) -> agos_storage::IdempotencyCheck;
}
