//! Tool invocation idempotency ports and canonical-parameter guard logic.
//!
//! Spec: docs/architecture/tools.md

use agos_domain::{BotId, ErrorInfo, ToolCallId, ToolCallStatus};
use serde_json::Value;

/// Canonical persisted tool call facts visible to the idempotency guard.
#[derive(Debug, Clone, PartialEq)]
pub struct PersistedToolCall {
    /// Canonical call identifier of the original call.
    pub call_id: ToolCallId,
    /// Original tool name.
    pub tool_name: String,
    /// Original parsed tool input.
    pub input: Value,
    /// Original ledger status.
    pub status: ToolCallStatus,
    /// Original structured result, when completed successfully.
    pub result: Option<Value>,
    /// Original error, when completed with a tool error or failed.
    pub error: Option<ErrorInfo>,
}

/// Result of an idempotency lookup for `(bot_id, idempotency_key)`.
#[derive(Debug, Clone, PartialEq)]
pub enum IdempotencyCheck {
    /// No existing call uses this key.
    Fresh,
    /// A terminal call with matching canonical parameters exists.
    Cached(PersistedToolCall),
    /// The key conflicts (different parameters or still `started`).
    Conflict(String),
}

/// Read-only idempotency guard port injected by the L2 composition root.
///
/// `agos-server` adapts its read-only storage ledger query to this port;
/// `agos-tools` never depends on storage types or SQL.
pub trait ToolIdempotencyGuard: Send + Sync {
    /// Classify one `(bot_id, idempotency_key, tool_name, input)` lookup.
    fn prepare(
        &self,
        call_id: &ToolCallId,
        bot_id: &BotId,
        idempotency_key: &str,
        tool_name: &str,
        input: &Value,
    ) -> IdempotencyCheck;
}

/// Default guard for callers that have no persisted ledger adapter.
#[derive(Debug, Clone, Copy, Default)]
pub struct FreshIdempotencyGuard;

impl ToolIdempotencyGuard for FreshIdempotencyGuard {
    fn prepare(
        &self,
        _call_id: &ToolCallId,
        _bot_id: &BotId,
        _idempotency_key: &str,
        _tool_name: &str,
        _input: &Value,
    ) -> IdempotencyCheck {
        IdempotencyCheck::Fresh
    }
}

/// Evaluate idempotency from an optional persisted record using canonical JSON.
pub fn evaluate_idempotency(
    record: Option<&PersistedToolCall>,
    tool_name: &str,
    input: &Value,
) -> IdempotencyCheck {
    let Some(record) = record else {
        return IdempotencyCheck::Fresh;
    };
    if record.status == ToolCallStatus::Started {
        return IdempotencyCheck::Conflict(format!(
            "tool call {} with idempotency key is still started",
            record.call_id
        ));
    }
    let same_params =
        record.tool_name == tool_name && canonical_json(&record.input) == canonical_json(input);
    if same_params {
        IdempotencyCheck::Cached(record.clone())
    } else {
        IdempotencyCheck::Conflict(
            "idempotency key already used with different canonical parameters".to_owned(),
        )
    }
}

/// Render deterministic canonical JSON: object keys sorted lexicographically,
/// no insignificant whitespace.
pub fn canonical_json(value: &Value) -> String {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            serde_json::to_string(value).unwrap_or_else(|_| "null".to_owned())
        }
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(canonical_json).collect();
            format!("[{}]", parts.join(","))
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let parts: Vec<String> = keys
                .into_iter()
                .map(|key| {
                    let key_json = serde_json::to_string(key).unwrap_or_else(|_| "\"\"".to_owned());
                    format!("{key_json}:{}", canonical_json(&map[key]))
                })
                .collect();
            format!("{{{}}}", parts.join(","))
        }
    }
}
