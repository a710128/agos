//! Error types returned by the Agos protocol client.
//!
//! Spec: docs/architecture/protocol.md

use agos_protocol::{CodecError, RequestId};
use std::fmt;
use std::time::Duration;

/// Structured JSON-RPC error details retained for client callers such as the CLI.
///
/// Standard JSON-RPC errors carry only `code` and `message`; application errors
/// (`-32001`..=`-32004`) additionally carry the validated `agos_code` and
/// `retryable` fields from `error.data`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcErrorDetails {
    /// Numeric JSON-RPC or Agos application error code.
    pub code: i32,
    /// Human-readable error message from the error object.
    pub message: String,
    /// Machine-readable Agos error code for application errors.
    pub agos_code: Option<String>,
    /// Retryability flag for application errors.
    pub retryable: Option<bool>,
}

impl RpcErrorDetails {
    /// Whether this error is an Agos application error with validated data.
    pub fn is_application(&self) -> bool {
        self.agos_code.is_some() && self.retryable.is_some()
    }

    /// Whether the error is retryable; standard errors default to `false`.
    pub fn is_retryable(&self) -> bool {
        self.retryable.unwrap_or(false)
    }
}

/// Errors produced while connecting, encoding, sending, or receiving protocol messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientError {
    /// Operating-system I/O failure while connecting, reading, or writing.
    Io {
        /// Short description of the failed operation.
        operation: &'static str,
        /// OS error message.
        message: String,
    },
    /// Fatal NDJSON framing failure (oversized line, CR/CRLF, or invalid UTF-8).
    Framing(CodecError),
    /// Invalid JSON-RPC message, envelope, result shape, or error data.
    Protocol {
        /// Description of the protocol violation.
        message: String,
    },
    /// A response arrived carrying an id that does not match any pending request.
    UnexpectedResponseId {
        /// Identifier found in the unexpected response.
        id: RequestId,
    },
    /// The caller attempted to reuse a request id that is already in flight.
    DuplicateRequestId {
        /// Conflicting request identifier.
        id: RequestId,
    },
    /// A request did not receive a response within its configured timeout.
    Timeout {
        /// Method of the timed-out request.
        method: String,
        /// Timeout duration that elapsed.
        timeout: Duration,
    },
    /// The connection was closed locally or is no longer usable.
    ConnectionClosed {
        /// Description of why the connection is closed.
        message: String,
    },
    /// The server closed the connection, possibly leaving a partial NDJSON line.
    UnexpectedEof {
        /// Number of bytes buffered without a terminating LF before EOF.
        partial_line_bytes: usize,
    },
    /// JSON-RPC error response (standard or Agos application error).
    Rpc(RpcErrorDetails),
    /// The subscription was already closed or unsubscribed.
    SubscriptionClosed {
        /// Closed `subscription_` identifier.
        subscription_id: String,
    },
}

impl ClientError {
    /// Return structured JSON-RPC error details when this is an RPC error.
    pub fn rpc(&self) -> Option<&RpcErrorDetails> {
        match self {
            Self::Rpc(details) => Some(details),
            _ => None,
        }
    }

    /// Return the JSON-RPC error code when this is an RPC error.
    pub fn code(&self) -> Option<i32> {
        self.rpc().map(|details| details.code)
    }

    /// Return the validated application `agos_code` when this is an application error.
    pub fn agos_code(&self) -> Option<&str> {
        self.rpc().and_then(|details| details.agos_code.as_deref())
    }

    /// Return the application `retryable` flag when this is an application error.
    pub fn retryable(&self) -> Option<bool> {
        self.rpc().and_then(|details| details.retryable)
    }

    /// Return the human-readable error message.
    pub fn message(&self) -> String {
        match self {
            Self::Rpc(details) => details.message.clone(),
            other => other.to_string(),
        }
    }
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { operation, message } => write!(f, "I/O error during {operation}: {message}"),
            Self::Framing(error) => write!(f, "NDJSON framing error: {error}"),
            Self::Protocol { message } => write!(f, "protocol error: {message}"),
            Self::UnexpectedResponseId { id } => {
                write!(f, "received response with unexpected request id {id:?}")
            }
            Self::DuplicateRequestId { id } => {
                write!(f, "request id {id:?} is already in flight")
            }
            Self::Timeout { method, timeout } => {
                write!(f, "request {method} timed out after {timeout:?}")
            }
            Self::ConnectionClosed { message } => write!(f, "connection closed: {message}"),
            Self::UnexpectedEof {
                partial_line_bytes: 0,
            } => f.write_str("connection closed by server (EOF)"),
            Self::UnexpectedEof { partial_line_bytes } => write!(
                f,
                "connection closed by server with {partial_line_bytes} byte(s) of an incomplete NDJSON line"
            ),
            Self::Rpc(details) => match (&details.agos_code, details.retryable) {
                (Some(agos_code), Some(retryable)) => write!(
                    f,
                    "RPC application error {} ({agos_code}, retryable={retryable}): {}",
                    details.code, details.message
                ),
                _ => write!(f, "RPC error {}: {}", details.code, details.message),
            },
            Self::SubscriptionClosed { subscription_id } => {
                write!(f, "subscription {subscription_id} is closed")
            }
        }
    }
}

impl std::error::Error for ClientError {}
