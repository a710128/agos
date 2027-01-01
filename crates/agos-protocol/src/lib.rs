//! JSON-RPC 2.0 + NDJSON wire protocol, method table and error codes.
//!
//! Spec: docs/architecture/protocol.md

#![forbid(unsafe_code)]

pub mod dto;
pub mod error;
pub mod jsonrpc;
pub mod methods;

pub use dto::*;
pub use error::{ErrorCode, ProtocolError, RpcError};
pub use jsonrpc::{
    LineDecoder, MAX_LINE_BYTES, RequestId, RpcMessage, RpcNotification, RpcRequest, RpcResponse,
    RpcResponseBody, encode_json, encode_line, message_from_value, parse_line,
};
pub use methods::{Method, MethodCall, MethodParams};
