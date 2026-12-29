//! Provider-neutral model stream events, errors, and driver traits.
//!
//! Spec: docs/architecture/models.md

use crate::request::ModelRequest;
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
///
/// Provider-specific error classification (timeout, rate limit, retryability)
/// remains open in `Q-MODEL-3`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ModelErrorKind {
    /// The request was cancelled before producing a valid completion.
    Cancelled,
    /// The model call failed without producing a valid completion response.
    Failed,
    /// Driver-side hard error such as an invalid or mismatched script.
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

/// Error produced by a model call or driver invocation.
///
/// Diagnostic provider details are kept only on this internal error type and
/// are not a wire value. Retryability is left unclassified while `Q-MODEL-3`
/// is open. `agos_code` is an optional machine-readable failure code supplied
/// by the driver (for example the Mock script `error.agos_code`); when present
/// the kernel maps it to `turn.failed.error.agos_code` instead of the coarse
/// [`ModelErrorKind`] string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelError {
    kind: ModelErrorKind,
    message: String,
    retryable: Option<bool>,
    agos_code: Option<String>,
    timeout: bool,
    diagnostic: Option<String>,
}

impl ModelError {
    fn new(kind: ModelErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            retryable: None,
            agos_code: None,
            timeout: false,
            diagnostic: None,
        }
    }

    /// Construct a cancellation error.
    pub fn cancelled() -> Self {
        Self::new(ModelErrorKind::Cancelled, "model request cancelled")
    }

    /// Construct a model call failure error.
    pub fn failed(message: impl Into<String>) -> Self {
        Self::new(ModelErrorKind::Failed, message)
    }

    /// Construct a hard driver error.
    pub fn driver(message: impl Into<String>) -> Self {
        Self::new(ModelErrorKind::Driver, message)
    }

    /// Attach a retryability classification when one is available.
    pub fn with_optional_retryable(mut self, retryable: Option<bool>) -> Self {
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

    /// Retryability when classified, otherwise `None` while `Q-MODEL-3` is open.
    pub fn retryable(&self) -> Option<bool> {
        self.retryable
    }

    /// Explicit machine-readable failure code when provided by the driver.
    pub fn agos_code(&self) -> Option<&str> {
        self.agos_code.as_deref()
    }

    /// Whether this error is a timeout-class failure subject to
    /// `retry.max_timeout_retries`.
    pub fn is_timeout(&self) -> bool {
        self.timeout
            || self.agos_code().is_some_and(|code| {
                let lowered = code.to_ascii_lowercase();
                lowered.contains("timeout") || lowered.contains("timed_out")
            })
    }

    /// Internal provider diagnostic detail, if any.
    pub fn diagnostic(&self) -> Option<&str> {
        self.diagnostic.as_deref()
    }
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
        /// Optional opaque usage JSON; M1 does not interpret its fields.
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
/// Implementations convert canonical requests into a provider protocol and
/// normalize provider output into [`ModelEvent`] values. Provider SDKs and wire
/// types stay inside implementations (INV-MODEL-1, INV-MODEL-2).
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

    /// Start one model request and return its normalized event stream.
    ///
    /// Hard driver errors (for example Mock script mismatches or exhaustion)
    /// are returned as `Err`; failures represented by the model as an error
    /// outcome without a valid completion are yielded as [`ModelEvent::Error`].
    fn stream(&self, request: ModelRequest) -> Result<Box<dyn ModelStream>, ModelError>;
}

/// Pull-based stream of normalized model events.
pub trait ModelStream: Send {
    /// Return the next normalized event, or `None` once the stream is finished.
    fn next_event(&mut self) -> Option<ModelEvent>;
}
