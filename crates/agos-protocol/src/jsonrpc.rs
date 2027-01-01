//! JSON-RPC 2.0 message types and NDJSON line framing.
//!
//! Spec: docs/architecture/protocol.md

use crate::error::{ProtocolError, RpcError};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

/// Maximum NDJSON line payload size: 1 MiB.
pub const MAX_LINE_BYTES: usize = 1024 * 1024;

/// JSON-RPC request/response identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RequestId {
    /// Explicit JSON `null` identifier.
    Null,
    /// Signed 64-bit integer identifier.
    Number(i64),
    /// String identifier.
    String(String),
}

impl RequestId {
    /// Convert the identifier into its JSON value.
    pub fn to_value(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Number(value) => Value::from(*value),
            Self::String(value) => Value::String(value.clone()),
        }
    }

    /// Parse and validate an identifier from JSON.
    pub fn from_value(value: Value) -> Result<Self, String> {
        match value {
            Value::Null => Ok(Self::Null),
            Value::String(value) => Ok(Self::String(value)),
            Value::Number(number) => match number.as_i64() {
                Some(value) => Ok(Self::Number(value)),
                None => Err("request id number must be a signed 64-bit integer".to_owned()),
            },
            _ => Err("request id must be a string, integer, or null".to_owned()),
        }
    }
}

impl From<i64> for RequestId {
    fn from(value: i64) -> Self {
        Self::Number(value)
    }
}

impl From<String> for RequestId {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<&str> for RequestId {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

impl Serialize for RequestId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.to_value().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for RequestId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        Self::from_value(value).map_err(D::Error::custom)
    }
}

/// JSON-RPC 2.0 request with an explicit identifier.
#[derive(Debug, Clone, PartialEq)]
pub struct RpcRequest {
    /// Request identifier.
    pub id: RequestId,
    /// Method name.
    pub method: String,
    /// Optional structured parameters.
    pub params: Option<Value>,
}

impl RpcRequest {
    /// Construct a request.
    pub fn new(id: RequestId, method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            id,
            method: method.into(),
            params,
        }
    }

    /// Construct a request with serialized typed params.
    pub fn with_params<T: Serialize>(
        id: RequestId,
        method: impl Into<String>,
        params: &T,
    ) -> Result<Self, ProtocolError> {
        let params =
            serde_json::to_value(params).map_err(|error| ProtocolError::Serialization {
                message: error.to_string(),
            })?;
        Ok(Self::new(id, method, Some(params)))
    }

    /// Convert to its JSON value.
    pub fn to_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("jsonrpc".to_owned(), Value::String("2.0".to_owned()));
        map.insert("id".to_owned(), self.id.to_value());
        map.insert("method".to_owned(), Value::String(self.method.clone()));
        if let Some(params) = &self.params {
            map.insert("params".to_owned(), params.clone());
        }
        Value::Object(map)
    }
}

/// JSON-RPC 2.0 notification (request without `id`).
#[derive(Debug, Clone, PartialEq)]
pub struct RpcNotification {
    /// Method name.
    pub method: String,
    /// Optional structured parameters.
    pub params: Option<Value>,
}

impl RpcNotification {
    /// Construct a notification.
    pub fn new(method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            method: method.into(),
            params,
        }
    }

    /// Convert to its JSON value.
    pub fn to_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("jsonrpc".to_owned(), Value::String("2.0".to_owned()));
        map.insert("method".to_owned(), Value::String(self.method.clone()));
        if let Some(params) = &self.params {
            map.insert("params".to_owned(), params.clone());
        }
        Value::Object(map)
    }
}

/// Body of a JSON-RPC 2.0 response: exactly one of result or error.
#[derive(Debug, Clone, PartialEq)]
pub enum RpcResponseBody {
    /// Successful result value.
    Result(Value),
    /// JSON-RPC error object.
    Error(RpcError),
}

/// JSON-RPC 2.0 response.
#[derive(Debug, Clone, PartialEq)]
pub struct RpcResponse {
    /// Identifier matching the request.
    pub id: RequestId,
    /// Result or error body.
    pub body: RpcResponseBody,
}

impl RpcResponse {
    /// Construct a success response from a JSON value.
    pub fn from_result(id: RequestId, result: Value) -> Self {
        Self {
            id,
            body: RpcResponseBody::Result(result),
        }
    }

    /// Construct a success response from a serializable result value.
    pub fn ok<T: Serialize>(id: RequestId, result: &T) -> Result<Self, ProtocolError> {
        let value = serde_json::to_value(result).map_err(|error| ProtocolError::Serialization {
            message: error.to_string(),
        })?;
        Ok(Self::from_result(id, value))
    }

    /// Construct an error response.
    pub fn from_error(id: RequestId, error: RpcError) -> Self {
        Self {
            id,
            body: RpcResponseBody::Error(error),
        }
    }

    /// Convert to its JSON value.
    pub fn to_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("jsonrpc".to_owned(), Value::String("2.0".to_owned()));
        map.insert("id".to_owned(), self.id.to_value());
        match &self.body {
            RpcResponseBody::Result(result) => {
                map.insert("result".to_owned(), result.clone());
            }
            RpcResponseBody::Error(error) => {
                map.insert("error".to_owned(), error.to_value());
            }
        }
        Value::Object(map)
    }
}

/// Any JSON-RPC 2.0 message exchanged over an NDJSON frame.
#[derive(Debug, Clone, PartialEq)]
pub enum RpcMessage {
    /// Request with identifier.
    Request(RpcRequest),
    /// Notification without identifier.
    Notification(RpcNotification),
    /// Response with identifier.
    Response(RpcResponse),
}

impl RpcMessage {
    /// Convert to its JSON value.
    pub fn to_value(&self) -> Value {
        match self {
            Self::Request(request) => request.to_value(),
            Self::Notification(notification) => notification.to_value(),
            Self::Response(response) => response.to_value(),
        }
    }

    /// Validate and construct a message from a parsed JSON value.
    ///
    /// Unknown object fields are ignored for additive evolution.
    pub fn from_value(value: Value) -> Result<Self, ProtocolError> {
        let object = value
            .as_object()
            .ok_or_else(|| ProtocolError::InvalidRequest {
                message: "JSON-RPC message must be a JSON object".to_owned(),
            })?;
        if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            return Err(ProtocolError::InvalidRequest {
                message: "jsonrpc field must equal \"2.0\"".to_owned(),
            });
        }
        let has_method = object.contains_key("method");
        let has_id = object.contains_key("id");
        let has_result = object.contains_key("result");
        let has_error = object.contains_key("error");
        if has_method {
            if has_result || has_error {
                return Err(ProtocolError::InvalidRequest {
                    message: "request/notification must not carry result or error".to_owned(),
                });
            }
            let method = object
                .get("method")
                .and_then(Value::as_str)
                .ok_or_else(|| ProtocolError::InvalidRequest {
                    message: "method must be a string".to_owned(),
                })?
                .to_owned();
            let params = match object.get("params") {
                None | Some(Value::Null) => None,
                Some(value @ (Value::Object(_) | Value::Array(_))) => Some(value.clone()),
                Some(_) => {
                    return Err(ProtocolError::InvalidRequest {
                        message: "params must be an object or array".to_owned(),
                    });
                }
            };
            if has_id {
                let id_value = object.get("id").cloned().unwrap_or(Value::Null);
                let id = RequestId::from_value(id_value)
                    .map_err(|message| ProtocolError::InvalidRequest { message })?;
                return Ok(Self::Request(RpcRequest { id, method, params }));
            }
            return Ok(Self::Notification(RpcNotification { method, params }));
        }
        if has_result || has_error {
            if !has_id {
                return Err(ProtocolError::InvalidResponse {
                    message: "response must carry an id".to_owned(),
                });
            }
            if has_result == has_error {
                return Err(ProtocolError::InvalidResponse {
                    message: "response must carry exactly one of result or error".to_owned(),
                });
            }
            let id_value = object.get("id").cloned().unwrap_or(Value::Null);
            let id = RequestId::from_value(id_value)
                .map_err(|message| ProtocolError::InvalidResponse { message })?;
            if let Some(result) = object.get("result") {
                return Ok(Self::Response(RpcResponse {
                    id,
                    body: RpcResponseBody::Result(result.clone()),
                }));
            }
            let error_value = object.get("error").cloned().unwrap_or(Value::Null);
            let error = RpcError::from_value(error_value)
                .map_err(|message| ProtocolError::InvalidResponse { message })?;
            return Ok(Self::Response(RpcResponse {
                id,
                body: RpcResponseBody::Error(error),
            }));
        }
        Err(ProtocolError::InvalidRequest {
            message: "message has neither method nor result/error".to_owned(),
        })
    }

    /// Parse a single JSON-RPC message from a JSON line.
    pub fn parse_line(line: &str) -> Result<Self, ProtocolError> {
        let value: Value =
            serde_json::from_str(line).map_err(|error| ProtocolError::InvalidJson {
                message: error.to_string(),
            })?;
        Self::from_value(value)
    }

    /// Deterministically serialize this message to compact JSON without newline.
    pub fn to_json(&self) -> Result<String, ProtocolError> {
        let json = serde_json::to_string(&self.to_value()).map_err(|error| {
            ProtocolError::Serialization {
                message: error.to_string(),
            }
        })?;
        if json.len() > MAX_LINE_BYTES {
            return Err(ProtocolError::MessageTooLarge {
                size: json.len(),
                limit: MAX_LINE_BYTES,
            });
        }
        Ok(json)
    }

    /// Deterministically serialize this message as one NDJSON frame.
    pub fn to_line(&self) -> Result<String, ProtocolError> {
        let mut line = self.to_json()?;
        line.push('\n');
        Ok(line)
    }
}

/// Encode one message as a length-checked NDJSON frame including trailing newline.
pub fn encode_line(message: &RpcMessage) -> Result<String, ProtocolError> {
    message.to_line()
}

/// Encode one message as compact JSON without trailing newline.
pub fn encode_json(message: &RpcMessage) -> Result<String, ProtocolError> {
    message.to_json()
}

/// Parse one line (without the trailing newline) into a JSON-RPC message.
pub fn parse_line(line: &str) -> Result<RpcMessage, ProtocolError> {
    RpcMessage::parse_line(line)
}

/// Validate and parse a JSON-RPC message from a JSON value.
pub fn message_from_value(value: Value) -> Result<RpcMessage, ProtocolError> {
    RpcMessage::from_value(value)
}

/// Incremental NDJSON decoder over arbitrary chunks.
///
/// Handles partial frames, multiple frames per chunk, and the 1MiB per-line
/// limit (excluding the trailing `\n` terminator). Blank lines are ignored.
#[derive(Debug, Default)]
pub struct LineDecoder {
    buffer: Vec<u8>,
    skipping_line: bool,
}

impl LineDecoder {
    /// Create an empty decoder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed a chunk of bytes and return all complete frames decoded so far.
    pub fn feed(&mut self, bytes: &[u8]) -> Result<Vec<RpcMessage>, ProtocolError> {
        let mut messages = Vec::new();
        let mut first_error: Option<ProtocolError> = None;
        for &byte in bytes {
            if self.skipping_line {
                if byte == b'\n' {
                    self.skipping_line = false;
                }
                continue;
            }
            if byte == b'\n' {
                let mut line = std::mem::take(&mut self.buffer);
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                if line.len() > MAX_LINE_BYTES {
                    if first_error.is_none() {
                        first_error = Some(ProtocolError::LineTooLong {
                            limit: MAX_LINE_BYTES,
                        });
                    }
                    continue;
                }
                if line.iter().all(u8::is_ascii_whitespace) {
                    continue;
                }
                let text = match std::str::from_utf8(&line) {
                    Ok(text) => text,
                    Err(_) => {
                        if first_error.is_none() {
                            first_error = Some(ProtocolError::InvalidUtf8);
                        }
                        continue;
                    }
                };
                match RpcMessage::parse_line(text) {
                    Ok(message) => {
                        if first_error.is_none() {
                            messages.push(message);
                        }
                    }
                    Err(error) => {
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                    }
                }
                continue;
            }
            self.buffer.push(byte);
            if self.buffer.len() > MAX_LINE_BYTES {
                self.buffer.clear();
                self.skipping_line = true;
                if first_error.is_none() {
                    first_error = Some(ProtocolError::LineTooLong {
                        limit: MAX_LINE_BYTES,
                    });
                }
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(messages)
    }

    /// Number of buffered bytes for an incomplete frame.
    pub fn buffered_len(&self) -> usize {
        self.buffer.len()
    }

    /// Drop any buffered partial frame.
    pub fn clear(&mut self) {
        self.buffer.clear();
        self.skipping_line = false;
    }
}
