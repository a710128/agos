//! Provider-neutral model stream events, errors, and driver traits.
//!
//! Spec: docs/architecture/models.md

use crate::input::ModelInput;
use agos_domain::FinishReason;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

/// Incremental tool-call argument fragment in a normalized model stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolCallDelta {
    /// Zero-based tool-call index within the model response.
    pub index: u32,
    /// Provider-neutral call identifier when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    /// Tool name when emitted with this fragment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Incremental JSON argument text.
    #[serde(default)]
    pub arguments_delta: String,
}

impl ToolCallDelta {
    /// Construct a tool-call argument delta for `index`.
    pub fn new(index: u32, arguments_delta: impl Into<String>) -> Self {
        Self {
            index,
            call_id: None,
            name: None,
            arguments_delta: arguments_delta.into(),
        }
    }

    /// Attach a provider-neutral call identifier.
    pub fn with_call_id(mut self, call_id: impl Into<String>) -> Self {
        self.call_id = Some(call_id.into());
        self
    }

    /// Attach the tool name.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }
}

/// Coarse failure category for model request errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ModelErrorKind {
    /// The request was cancelled before producing a valid completion.
    Cancelled,
    /// The model call failed without producing a valid completion response.
    Failed,
    /// Driver-side hard error such as invalid input or a mismatched script.
    Driver,
}

impl fmt::Display for ModelErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled => f.write_str("cancelled"),
            Self::Failed => f.write_str("failed"),
            Self::Driver => f.write_str("driver"),
        }
    }
}

/// Neutral error produced by a model call or driver invocation.
///
/// All classifications are final before the error leaves the driver:
/// `retryable` is a boolean defaulting to `false` for unknown/unclassified
/// errors. Diagnostic provider details live only on this internal type and
/// are not wire values. `agos_code` is an optional machine-readable failure
/// code supplied by the driver (for example the Mock script
/// `error.agos_code` or a driver classification such as `rate_limited`);
/// when absent the kernel falls back to the coarse [`ModelErrorKind`] string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelError {
    kind: ModelErrorKind,
    message: String,
    retryable: bool,
    agos_code: Option<String>,
    retry_after_ms: Option<u64>,
    http_status: Option<u16>,
    provider_code: Option<String>,
    timeout: bool,
    diagnostic: Option<String>,
}

impl ModelError {
    fn new(kind: ModelErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            retryable: false,
            agos_code: None,
            retry_after_ms: None,
            http_status: None,
            provider_code: None,
            timeout: false,
            diagnostic: None,
        }
    }

    /// Construct a non-retryable cancellation error.
    pub fn cancelled() -> Self {
        Self::new(ModelErrorKind::Cancelled, "model request cancelled")
    }

    /// Construct a non-retryable model-call failure; unknown failures default
    /// to non-retryable until a driver classifies them.
    pub fn failed(message: impl Into<String>) -> Self {
        Self::new(ModelErrorKind::Failed, message)
    }

    /// Construct a non-retryable hard driver error.
    pub fn driver(message: impl Into<String>) -> Self {
        Self::new(ModelErrorKind::Driver, message)
    }

    /// Set the final retryability classification.
    pub fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable = retryable;
        self
    }

    /// Attach an explicit machine-readable failure code.
    pub fn with_agos_code(mut self, agos_code: impl Into<String>) -> Self {
        self.agos_code = Some(agos_code.into());
        self
    }

    /// Attach an optional machine-readable failure code.
    pub fn with_optional_agos_code(mut self, agos_code: Option<String>) -> Self {
        self.agos_code = agos_code;
        self
    }

    /// Attach a provider's retry-after hint in milliseconds.
    pub fn with_retry_after_ms(mut self, retry_after_ms: Option<u64>) -> Self {
        self.retry_after_ms = retry_after_ms;
        self
    }

    /// Attach an HTTP status when the failure carried one.
    pub fn with_http_status(mut self, http_status: Option<u16>) -> Self {
        self.http_status = http_status;
        self
    }

    /// Attach a provider-specific machine code.
    pub fn with_provider_code(mut self, provider_code: Option<String>) -> Self {
        self.provider_code = provider_code;
        self
    }

    /// Mark whether this failure is a request-timeout class error.
    pub fn with_timeout(mut self, timeout: bool) -> Self {
        self.timeout = timeout;
        self
    }

    /// Attach internal provider diagnostics.
    pub fn with_diagnostic(mut self, diagnostic: impl Into<String>) -> Self {
        self.diagnostic = Some(diagnostic.into());
        self
    }

    /// Coarse error category.
    pub fn kind(&self) -> ModelErrorKind {
        self.kind
    }

    /// Human-readable error message.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Final retryability classification; unknown errors default to `false`.
    pub fn retryable(&self) -> bool {
        self.retryable
    }

    /// Explicit machine-readable failure code when provided by the driver.
    pub fn agos_code(&self) -> Option<&str> {
        self.agos_code.as_deref()
    }

    /// Provider retry-after hint in milliseconds when provided.
    pub fn retry_after_ms(&self) -> Option<u64> {
        self.retry_after_ms
    }

    /// HTTP status when the failure carried one.
    pub fn http_status(&self) -> Option<u16> {
        self.http_status
    }

    /// Provider-specific machine code when available.
    pub fn provider_code(&self) -> Option<&str> {
        self.provider_code.as_deref()
    }

    /// Whether this error is a timeout-class failure subject to
    /// `retry.max_timeout_retries`.
    pub fn is_timeout(&self) -> bool {
        self.timeout
            || self.agos_code.as_deref().is_some_and(contains_timeout_hint)
            || self
                .provider_code
                .as_deref()
                .is_some_and(contains_timeout_hint)
    }

    /// Internal provider diagnostic detail, if any.
    pub fn diagnostic(&self) -> Option<&str> {
        self.diagnostic.as_deref()
    }
}

fn contains_timeout_hint(value: &str) -> bool {
    let lowered = value.to_ascii_lowercase();
    lowered.contains("timeout") || lowered.contains("timed_out")
}

impl fmt::Display for ModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.kind, self.message)
    }
}

impl std::error::Error for ModelError {}

/// Normalized model stream event.
///
/// `Completed` and `Error` are terminal; a stream yields no further events
/// after either.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ModelEvent {
    /// Incremental text content.
    TextDelta {
        /// Incremental text fragment.
        delta: String,
    },
    /// Incremental reasoning/thinking content when the model exposes it.
    ReasoningDelta {
        /// Incremental reasoning fragment.
        delta: String,
    },
    /// Incremental tool-call argument fragment.
    ToolCallDelta(ToolCallDelta),
    /// Terminal completion with a normalized closed finish reason and optional opaque usage.
    Completed {
        /// Normalized closed finish reason.
        finish_reason: FinishReason,
        /// Optional opaque usage JSON; the kernel does not interpret its fields.
        usage: Option<Value>,
    },
    /// Terminal error when no valid completion response was produced.
    Error(ModelError),
}

impl ModelEvent {
    /// Whether this event terminates the stream.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed { .. } | Self::Error(_))
    }
}

/// Provider-neutral model driver boundary.
///
/// Implementations convert canonical [`ModelInput`] values into a provider
/// protocol and normalize provider output into [`ModelEvent`] values. Provider
/// SDKs and wire types stay inside implementations (INV-MODEL-1, INV-MODEL-2).
pub trait ModelDriver: Send + Sync {
    /// Stable driver identifier used for diagnostics and provenance.
    fn driver_name(&self) -> &str;

    /// Stable model or script identifier used for content provenance.
    ///
    /// Drivers that expose a more specific model/script identity should
    /// override this; the default falls back to [`ModelDriver::driver_name`].
    fn model_name(&self) -> &str {
        self.driver_name()
    }

    /// Start one model input and return its normalized event stream.
    ///
    /// Hard driver errors (for example Mock script mismatches or exhaustion)
    /// are returned as `Err`; failures represented by the model as an error
    /// outcome without a valid completion are yielded as [`ModelEvent::Error`].
    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError>;
}

/// Pull-based stream of normalized model events.
pub trait ModelStream: Send {
    /// Return the next normalized event, or `None` once the stream is finished.
    fn next_event(&mut self) -> Option<ModelEvent>;
}
