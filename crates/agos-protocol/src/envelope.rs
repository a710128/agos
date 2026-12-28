//! JSON-RPC 2.0 envelopes and error definitions.
//!
//! Spec: docs/architecture/protocol.md

use crate::codec::CodecError;
use serde::de::{self, DeserializeOwned, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Value, to_value};
use std::fmt;

/// JSON-RPC protocol version used by v0, always `"2.0"`.
pub const JSONRPC_VERSION: &str = "2.0";

/// Standard JSON-RPC parse error code.
pub const PARSE_ERROR: i32 = -32700;
/// Standard JSON-RPC invalid request code.
pub const INVALID_REQUEST: i32 = -32600;
/// Standard JSON-RPC method not found code.
pub const METHOD_NOT_FOUND: i32 = -32601;
/// Standard JSON-RPC invalid params code.
pub const INVALID_PARAMS: i32 = -32602;
/// Standard JSON-RPC internal error code.
pub const INTERNAL_ERROR: i32 = -32603;

/// Agos application error code for not found.
pub const APP_NOT_FOUND: i32 = -32001;
/// Agos application error code for conflict.
pub const APP_CONFLICT: i32 = -32002;
/// Agos application error code for forbidden.
pub const APP_FORBIDDEN: i32 = -32003;
/// Agos application error code for unavailable.
pub const APP_UNAVAILABLE: i32 = -32004;

/// Validated JSON-RPC version field, serialized as the string `"2.0"`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JsonRpcVersion;

impl Serialize for JsonRpcVersion {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(JSONRPC_VERSION)
    }
}

impl<'de> Deserialize<'de> for JsonRpcVersion {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct VersionVisitor;

        impl Visitor<'_> for VersionVisitor {
            type Value = JsonRpcVersion;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("JSON-RPC version string \"2.0\"")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if value == JSONRPC_VERSION {
                    Ok(JsonRpcVersion)
                } else {
                    Err(E::custom(format!(
                        "unsupported JSON-RPC version {value:?}; expected \"2.0\""
                    )))
                }
            }
        }

        deserializer.deserialize_str(VersionVisitor)
    }
}

/// JSON-RPC request identifier, echoed unchanged by the Server.
///
/// JSON-RPC permits string, number (including large or fractional numbers), or
/// null identifiers. Numbers use [`serde_json::Number`] so their JSON value is
/// preserved on round-trip.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RequestId {
    /// Null identifier, used by response envelopes when a request id is unknown.
    Null,
    /// String identifier.
    String(String),
    /// JSON number identifier, including large and fractional numbers.
    Number(serde_json::Number),
}

impl Serialize for RequestId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Null => serializer.serialize_unit(),
            Self::String(value) => serializer.serialize_str(value),
            Self::Number(number) => number.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for RequestId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match Value::deserialize(deserializer)? {
            Value::Null => Ok(Self::Null),
            Value::String(value) => Ok(Self::String(value)),
            Value::Number(number) => Ok(Self::Number(number)),
            other => Err(de::Error::custom(format!(
                "invalid JSON-RPC request id: expected string, number, or null, got {other}"
            ))),
        }
    }
}

impl From<&str> for RequestId {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

impl From<String> for RequestId {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<i64> for RequestId {
    fn from(value: i64) -> Self {
        Self::Number(value.into())
    }
}

impl From<u64> for RequestId {
    fn from(value: u64) -> Self {
        Self::Number(value.into())
    }
}

impl From<serde_json::Number> for RequestId {
    fn from(value: serde_json::Number) -> Self {
        Self::Number(value)
    }
}

/// JSON-RPC request envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    /// JSON-RPC version, always `"2.0"`.
    pub jsonrpc: JsonRpcVersion,
    /// Client-provided request identifier.
    pub id: RequestId,
    /// Versioned method name.
    pub method: String,
    /// Optional method parameters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl JsonRpcRequest {
    /// Construct a request from a pre-serialized params value.
    pub fn new(id: RequestId, method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            jsonrpc: JsonRpcVersion,
            id,
            method: method.into(),
            params,
        }
    }

    /// Construct a request by serializing typed params.
    pub fn with_params<T: Serialize>(
        id: RequestId,
        method: impl Into<String>,
        params: &T,
    ) -> Result<Self, serde_json::Error> {
        Ok(Self::new(id, method, Some(to_value(params)?)))
    }

    /// Decode the request params as a typed value.
    pub fn params_as<T: DeserializeOwned>(&self) -> Result<T, CodecError> {
        match &self.params {
            Some(params) => serde_json::from_value(params.clone()).map_err(CodecError::from),
            None => Err(CodecError::Json("request is missing params".to_owned())),
        }
    }
}

/// JSON-RPC notification envelope (a request without an id).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonRpcNotification {
    /// JSON-RPC version, always `"2.0"`.
    pub jsonrpc: JsonRpcVersion,
    /// Versioned method name.
    pub method: String,
    /// Optional notification parameters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl JsonRpcNotification {
    /// Construct a notification from a pre-serialized params value.
    pub fn new(method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            jsonrpc: JsonRpcVersion,
            method: method.into(),
            params,
        }
    }

    /// Construct a notification by serializing typed params.
    pub fn with_params<T: Serialize>(
        method: impl Into<String>,
        params: &T,
    ) -> Result<Self, serde_json::Error> {
        Ok(Self::new(method, Some(to_value(params)?)))
    }

    /// Decode the notification params as a typed value.
    pub fn params_as<T: DeserializeOwned>(&self) -> Result<T, CodecError> {
        match &self.params {
            Some(params) => serde_json::from_value(params.clone()).map_err(CodecError::from),
            None => Err(CodecError::Json(
                "notification is missing params".to_owned(),
            )),
        }
    }
}

/// Structured data required on Agos application errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorData {
    /// Machine-readable Agos error code.
    pub agos_code: String,
    /// Whether retrying the failed operation may succeed.
    pub retryable: bool,
}

/// Error returned when validating an [`RpcError`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcErrorValidationError {
    /// An application error omitted its required `data` object.
    MissingApplicationData,
    /// An application error's `data` did not contain valid `agos_code`/`retryable` fields.
    InvalidApplicationData(String),
    /// Application data was requested for a non-application error.
    NotApplicationError,
}

impl fmt::Display for RpcErrorValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingApplicationData => {
                f.write_str("application error requires error.data with agos_code and retryable")
            }
            Self::InvalidApplicationData(message) => {
                write!(f, "invalid application error data: {message}")
            }
            Self::NotApplicationError => {
                f.write_str("error code is not an Agos application error code")
            }
        }
    }
}

impl std::error::Error for RpcErrorValidationError {}

/// JSON-RPC error object.
///
/// `data` accepts arbitrary JSON for standard JSON-RPC errors. Agos application
/// errors (`-32001`..=`-32004`) must carry an object with string `agos_code` and
/// boolean `retryable`; [`RpcError::validate`] and deserialization enforce this.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RpcError {
    /// Numeric JSON-RPC or application error code.
    pub code: i32,
    /// Human-readable error message.
    pub message: String,
    /// Optional structured error data (arbitrary JSON for standard errors).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl<'de> Deserialize<'de> for RpcError {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        fn deserialize_present_data<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
        where
            D: Deserializer<'de>,
        {
            Value::deserialize(deserializer).map(Some)
        }

        #[derive(Deserialize)]
        struct RawRpcError {
            code: i32,
            message: String,
            #[serde(default, deserialize_with = "deserialize_present_data")]
            data: Option<Value>,
        }

        let raw = RawRpcError::deserialize(deserializer)?;
        let error = Self {
            code: raw.code,
            message: raw.message,
            data: raw.data,
        };
        error.validate().map_err(de::Error::custom)?;
        Ok(error)
    }
}

impl RpcError {
    /// Construct an error without structured data.
    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    /// Construct an error with arbitrary JSON structured data.
    pub fn with_data(code: i32, message: impl Into<String>, data: Value) -> Self {
        Self {
            code,
            message: message.into(),
            data: Some(data),
        }
    }

    /// Construct an application error carrying `agos_code` and `retryable` data.
    pub fn application(
        code: i32,
        message: impl Into<String>,
        agos_code: impl Into<String>,
        retryable: bool,
    ) -> Self {
        let mut data = serde_json::Map::new();
        data.insert("agos_code".to_owned(), Value::String(agos_code.into()));
        data.insert("retryable".to_owned(), Value::Bool(retryable));
        Self {
            code,
            message: message.into(),
            data: Some(Value::Object(data)),
        }
    }

    /// Whether `code` is in the Agos application error code range.
    pub fn is_application_code(code: i32) -> bool {
        (APP_UNAVAILABLE..=APP_NOT_FOUND).contains(&code)
    }

    /// Whether this error uses the Agos application error code range.
    pub fn is_application(&self) -> bool {
        Self::is_application_code(self.code)
    }

    /// Validate application error data requirements.
    ///
    /// Standard/protocol errors may carry any JSON `data`; application errors
    /// require an object containing string `agos_code` and boolean `retryable`.
    pub fn validate(&self) -> Result<(), RpcErrorValidationError> {
        if !self.is_application() {
            return Ok(());
        }
        let data = self
            .data
            .as_ref()
            .ok_or(RpcErrorValidationError::MissingApplicationData)?;
        serde_json::from_value::<ErrorData>(data.clone())
            .map(|_| ())
            .map_err(|error| RpcErrorValidationError::InvalidApplicationData(error.to_string()))
    }

    /// Parse and return the required application error data.
    pub fn application_data(&self) -> Result<ErrorData, RpcErrorValidationError> {
        if !self.is_application() {
            return Err(RpcErrorValidationError::NotApplicationError);
        }
        self.validate()?;
        let data = self
            .data
            .clone()
            .ok_or(RpcErrorValidationError::MissingApplicationData)?;
        serde_json::from_value(data)
            .map_err(|error| RpcErrorValidationError::InvalidApplicationData(error.to_string()))
    }
}

/// JSON-RPC response envelope, carrying either a result or an error.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum JsonRpcResponse {
    /// Successful response carrying a result value.
    Success {
        /// JSON-RPC version, always `"2.0"`.
        jsonrpc: JsonRpcVersion,
        /// Identifier echoed from the request.
        id: RequestId,
        /// Method result value.
        result: Value,
    },
    /// Error response.
    Error {
        /// JSON-RPC version, always `"2.0"`.
        jsonrpc: JsonRpcVersion,
        /// Identifier echoed from the request (or null if unknown).
        id: RequestId,
        /// Error object.
        error: RpcError,
    },
}

impl JsonRpcResponse {
    /// Construct a success response from a pre-serialized result value.
    pub fn success(id: RequestId, result: Value) -> Self {
        Self::Success {
            jsonrpc: JsonRpcVersion,
            id,
            result,
        }
    }

    /// Construct a success response by serializing a typed result.
    pub fn success_typed<T: Serialize>(
        id: RequestId,
        result: &T,
    ) -> Result<Self, serde_json::Error> {
        Ok(Self::success(id, to_value(result)?))
    }

    /// Construct an error response.
    pub fn error(id: RequestId, error: RpcError) -> Self {
        Self::Error {
            jsonrpc: JsonRpcVersion,
            id,
            error,
        }
    }

    /// Return the response's request identifier.
    pub fn id(&self) -> &RequestId {
        match self {
            Self::Success { id, .. } | Self::Error { id, .. } => id,
        }
    }

    /// Decode a successful response result as a typed value.
    ///
    /// Returns a codec error for error responses or when the result does not
    /// match the requested type.
    pub fn result_as<T: DeserializeOwned>(&self) -> Result<T, CodecError> {
        match self {
            Self::Success { result, .. } => {
                serde_json::from_value(result.clone()).map_err(CodecError::from)
            }
            Self::Error { .. } => Err(CodecError::Json(
                "response is a JSON-RPC error, not a success result".to_owned(),
            )),
        }
    }
}

/// Any JSON-RPC envelope carried over one NDJSON connection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum JsonRpcMessage {
    /// Client-to-server request expecting a response.
    Request(JsonRpcRequest),
    /// Server-to-client notification with no response.
    Notification(JsonRpcNotification),
    /// Server-to-client response.
    Response(JsonRpcResponse),
}
