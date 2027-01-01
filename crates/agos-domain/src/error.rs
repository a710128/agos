//! Minimal terminal error facts persisted in events and projections.
//!
//! Spec: docs/architecture/models.md, docs/architecture/persistence.md

use serde::{Deserialize, Serialize};

/// Minimal reference to a persisted terminal model/tool error.
///
/// It carries only the facts required for error-context projection and
/// diagnostics; persisted terminal errors are non-retryable (`retryable=false`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalErrorRef {
    /// Optional machine-readable failure code.
    #[serde(default)]
    pub agos_code: Option<String>,
    /// Human-readable failure message.
    pub message: String,
    /// Whether retrying may succeed; persisted terminal errors are always false.
    #[serde(default)]
    pub retryable: bool,
}

impl TerminalErrorRef {
    /// Construct a non-retryable terminal error reference.
    pub fn non_retryable(agos_code: Option<String>, message: impl Into<String>) -> Self {
        Self {
            agos_code,
            message: message.into(),
            retryable: false,
        }
    }
}
