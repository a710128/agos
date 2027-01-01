//! Protocol error codes, JSON-RPC error objects, and codec errors.
//!
//! Spec: docs/architecture/protocol.md

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};
use std::fmt;

/// Semantic Agos error codes mapped onto numeric JSON-RPC 2.0 codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    /// Invalid JSON or frame parse failure (`-32700`).
    ParseError,
    /// Malformed JSON-RPC request/response object (`-32600`).
    InvalidRequest,
    /// Unknown method (`-32601`).
    MethodNotFound,
    /// Method parameter validation failed (`-32602`).
    InvalidParams,
    /// Internal server failure (`-32603`).
    Internal,
    /// Resource does not exist or is not visible (`-32001`).
    NotFound,
    /// State conflict (`-32002`).
    Conflict,
    /// Unsupported operation (`-32003`).
    Unsupported,
    /// Retryable scheduling admission rejection (`-32004`).
    QuotaExceeded,
}

impl ErrorCode {
    /// All error codes in canonical order.
    pub const ALL: [ErrorCode; 9] = [
        Self::ParseError,
        Self::InvalidRequest,
        Self::MethodNotFound,
        Self::InvalidParams,
        Self::Internal,
        Self::NotFound,
        Self::Conflict,
        Self::Unsupported,
        Self::QuotaExceeded,
    ];

    /// Numeric JSON-RPC error code.
    pub const fn json_rpc_code(self) -> i32 {
        match self {
            Self::ParseError => -32700,
            Self::InvalidRequest => -32600,
            Self::MethodNotFound => -32601,
            Self::InvalidParams => -32602,
            Self::Internal => -32603,
            Self::NotFound => -32001,
            Self::Conflict => -32002,
            Self::Unsupported => -32003,
            Self::QuotaExceeded => -32004,
        }
    }

    /// Symbolic wire name carried in `error.data.error_code`.
    pub const fn wire_name(self) -> &'static str {
        match self {
            Self::ParseError => "parse_error",
            Self::InvalidRequest => "invalid_request",
            Self::MethodNotFound => "method_not_found",
            Self::InvalidParams => "invalid_params",
            Self::Internal => "internal",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::Unsupported => "unsupported",
            Self::QuotaExceeded => "quota_exceeded",
        }
    }

    /// Whether clients may retry the failed operation.
    pub const fn is_retryable(self) -> bool {
        matches!(self, Self::QuotaExceeded)
    }

    /// Resolve a symbolic wire name back to a code.
    pub fn from_wire_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|code| code.wire_name() == name)
    }

    /// Resolve a numeric JSON-RPC code back to a semantic code.
    pub fn from_json_rpc_code(code: i32) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|candidate| candidate.json_rpc_code() == code)
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.wire_name())
    }
}

/// JSON-RPC 2.0 error object wire shape `{code, message, data?}`.
#[derive(Debug, Clone, PartialEq)]
pub struct RpcError {
    /// Numeric JSON-RPC error code.
    pub code: i32,
    /// Human-readable error message.
    pub message: String,
    /// Optional structured error data; Agos errors carry `error_code` and `retryable`.
    pub data: Option<Value>,
}

impl RpcError {
    /// Construct an Agos error object with standard data metadata.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        let mut data = Map::new();
        data.insert(
            "error_code".to_owned(),
            Value::String(code.wire_name().to_owned()),
        );
        data.insert("retryable".to_owned(), Value::Bool(code.is_retryable()));
        Self {
            code: code.json_rpc_code(),
            message: message.into(),
            data: Some(Value::Object(data)),
        }
    }

    /// Construct a parse error object.
    pub fn parse_error(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ParseError, message)
    }

    /// Construct an invalid request error object.
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, message)
    }

    /// Construct a method-not-found error object naming the unknown method.
    pub fn method_not_found(method: &str) -> Self {
        Self::new(
            ErrorCode::MethodNotFound,
            format!("unknown method: {method}"),
        )
    }

    /// Construct an invalid-params error object.
    pub fn invalid_params(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidParams, message)
    }

    /// Construct an internal error object.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    /// Construct a not-found error object.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message)
    }

    /// Construct a conflict error object.
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, message)
    }

    /// Construct an unsupported error object.
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unsupported, message)
    }

    /// Construct a retryable quota-exceeded error object.
    pub fn quota_exceeded(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::QuotaExceeded, message)
    }

    /// Resolve the semantic error code from `data.error_code` or the numeric code.
    pub fn error_code(&self) -> Option<ErrorCode> {
        self.data
            .as_ref()
            .and_then(|data| data.get("error_code"))
            .and_then(Value::as_str)
            .and_then(ErrorCode::from_wire_name)
            .or_else(|| ErrorCode::from_json_rpc_code(self.code))
    }

    /// Whether this error is marked retryable.
    pub fn is_retryable(&self) -> bool {
        if self.error_code().is_some_and(ErrorCode::is_retryable) {
            return true;
        }
        self.data
            .as_ref()
            .and_then(|data| data.get("retryable"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    /// Convert this error object into a JSON value.
    pub fn to_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("code".to_owned(), Value::from(self.code));
        map.insert("message".to_owned(), Value::String(self.message.clone()));
        if let Some(data) = &self.data {
            map.insert("data".to_owned(), data.clone());
        }
        Value::Object(map)
    }

    /// Parse and validate an error object from JSON.
    pub fn from_value(value: Value) -> Result<Self, String> {
        let object = value
            .as_object()
            .ok_or_else(|| "error object must be a JSON object".to_owned())?;
        let code = object
            .get("code")
            .ok_or_else(|| "error object missing code".to_owned())?;
        let code = code
            .as_i64()
            .and_then(|value| i32::try_from(value).ok())
            .ok_or_else(|| "error code must be a 32-bit integer".to_owned())?;
        let message = object
            .get("message")
            .and_then(Value::as_str)
            .ok_or_else(|| "error object missing string message".to_owned())?
            .to_owned();
        let data = object.get("data").cloned();
        Ok(Self {
            code,
            message,
            data,
        })
    }
}

impl Serialize for RpcError {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.to_value().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for RpcError {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        Self::from_value(value).map_err(D::Error::custom)
    }
}

/// NDJSON frame and JSON-RPC codec errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    /// A line exceeded the 1MiB limit.
    LineTooLong {
        /// Configured byte limit.
        limit: usize,
    },
    /// A frame line was not valid UTF-8.
    InvalidUtf8,
    /// A line was not valid JSON.
    InvalidJson {
        /// Parser diagnostic.
        message: String,
    },
    /// A JSON value was not a valid JSON-RPC request/notification.
    InvalidRequest {
        /// Validation diagnostic.
        message: String,
    },
    /// A JSON value was not a valid JSON-RPC response.
    InvalidResponse {
        /// Validation diagnostic.
        message: String,
    },
    /// An encoded message exceeded the 1MiB line limit.
    MessageTooLarge {
        /// Encoded byte size.
        size: usize,
        /// Configured byte limit.
        limit: usize,
    },
    /// Serialization failed.
    Serialization {
        /// Serializer diagnostic.
        message: String,
    },
}

impl ProtocolError {
    /// Map this codec error onto a JSON-RPC error object.
    pub fn to_rpc_error(&self) -> RpcError {
        match self {
            Self::InvalidJson { message } | Self::Serialization { message } => {
                RpcError::parse_error(message.clone())
            }
            Self::InvalidUtf8 => RpcError::parse_error("frame line is not valid UTF-8"),
            Self::LineTooLong { limit } => {
                RpcError::invalid_request(format!("line exceeds {limit} bytes"))
            }
            Self::MessageTooLarge { size, limit } => RpcError::invalid_request(format!(
                "encoded message size {size} exceeds {limit} bytes"
            )),
            Self::InvalidRequest { message } | Self::InvalidResponse { message } => {
                RpcError::invalid_request(message.clone())
            }
        }
    }
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LineTooLong { limit } => write!(f, "NDJSON line exceeds {limit} bytes"),
            Self::InvalidUtf8 => f.write_str("NDJSON line is not valid UTF-8"),
            Self::InvalidJson { message } => write!(f, "invalid JSON: {message}"),
            Self::InvalidRequest { message } => write!(f, "invalid JSON-RPC request: {message}"),
            Self::InvalidResponse { message } => write!(f, "invalid JSON-RPC response: {message}"),
            Self::MessageTooLarge { size, limit } => {
                write!(f, "encoded message size {size} exceeds {limit} bytes")
            }
            Self::Serialization { message } => write!(f, "serialization failed: {message}"),
        }
    }
}

impl std::error::Error for ProtocolError {}
