//! v0 JSON-RPC method table and typed parameter validation.
//!
//! Spec: docs/architecture/protocol.md

use crate::dto::*;
use crate::error::{ProtocolError, RpcError};
use crate::jsonrpc::{RpcNotification, RpcRequest};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

/// Every client-callable v0 method.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Method {
    /// `v0.bot.create`.
    BotCreate,
    /// `v0.bot.get`.
    BotGet,
    /// `v0.bot.delete`.
    BotDelete,
    /// `v0.thread.create`.
    ThreadCreate,
    /// `v0.thread.get`.
    ThreadGet,
    /// `v0.thread.send`.
    ThreadSend,
    /// `v0.thread.terminate`.
    ThreadTerminate,
    /// `v0.thread.delete`.
    ThreadDelete,
    /// `v0.thread.interrupt`.
    ThreadInterrupt,
    /// `v0.thread.background`.
    ThreadBackground,
    /// `v0.thread.fork`.
    ThreadFork,
    /// `v0.thread.inbox`.
    ThreadInbox,
    /// `v0.thread.inbox.cancel`.
    ThreadInboxCancel,
    /// `v0.thread.inbox.steer`.
    ThreadInboxSteer,
    /// `v0.thread.inbox.queue`.
    ThreadInboxQueue,
    /// `v0.thread.subscribe`.
    ThreadSubscribe,
    /// `v0.thread.unsubscribe`.
    ThreadUnsubscribe,
    /// `v0.scheduler.metrics`.
    SchedulerMetrics,
}

impl Method {
    /// All v0 methods in canonical table order.
    pub const ALL: [Method; 18] = [
        Self::BotCreate,
        Self::BotGet,
        Self::BotDelete,
        Self::ThreadCreate,
        Self::ThreadGet,
        Self::ThreadSend,
        Self::ThreadTerminate,
        Self::ThreadDelete,
        Self::ThreadInterrupt,
        Self::ThreadBackground,
        Self::ThreadFork,
        Self::ThreadInbox,
        Self::ThreadInboxCancel,
        Self::ThreadInboxSteer,
        Self::ThreadInboxQueue,
        Self::ThreadSubscribe,
        Self::ThreadUnsubscribe,
        Self::SchedulerMetrics,
    ];

    /// Canonical dotted method name.
    pub const fn name(self) -> &'static str {
        match self {
            Self::BotCreate => "v0.bot.create",
            Self::BotGet => "v0.bot.get",
            Self::BotDelete => "v0.bot.delete",
            Self::ThreadCreate => "v0.thread.create",
            Self::ThreadGet => "v0.thread.get",
            Self::ThreadSend => "v0.thread.send",
            Self::ThreadTerminate => "v0.thread.terminate",
            Self::ThreadDelete => "v0.thread.delete",
            Self::ThreadInterrupt => "v0.thread.interrupt",
            Self::ThreadBackground => "v0.thread.background",
            Self::ThreadFork => "v0.thread.fork",
            Self::ThreadInbox => "v0.thread.inbox",
            Self::ThreadInboxCancel => "v0.thread.inbox.cancel",
            Self::ThreadInboxSteer => "v0.thread.inbox.steer",
            Self::ThreadInboxQueue => "v0.thread.inbox.queue",
            Self::ThreadSubscribe => "v0.thread.subscribe",
            Self::ThreadUnsubscribe => "v0.thread.unsubscribe",
            Self::SchedulerMetrics => "v0.scheduler.metrics",
        }
    }

    /// Resolve a method name from the v0 table.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|method| method.name() == name)
    }

    /// Parse and validate method parameters into a typed call.
    pub fn parse_call(name: &str, params: Option<&Value>) -> Result<MethodCall, RpcError> {
        let method = Self::from_name(name).ok_or_else(|| RpcError::method_not_found(name))?;
        let params = method.parse_params(params)?;
        Ok(MethodCall { method, params })
    }

    /// Validate params against this method's DTO.
    pub fn parse_params(self, params: Option<&Value>) -> Result<MethodParams, RpcError> {
        let method_name = self.name();
        let empty = || Value::Object(Map::new());
        let params_value = match params {
            None | Some(Value::Null) => empty(),
            Some(Value::Object(_)) => params.cloned().unwrap_or_else(empty),
            Some(_) => {
                return Err(RpcError::invalid_params(format!(
                    "params for {method_name} must be a JSON object"
                )));
            }
        };
        fn decode<T: DeserializeOwned>(value: Value, method: &str) -> Result<T, RpcError> {
            serde_json::from_value(value).map_err(|error| {
                RpcError::invalid_params(format!("invalid params for {method}: {error}"))
            })
        }
        Ok(match self {
            Self::BotCreate => MethodParams::BotCreate(decode(params_value, method_name)?),
            Self::BotGet => MethodParams::BotGet(decode(params_value, method_name)?),
            Self::BotDelete => MethodParams::BotDelete(decode(params_value, method_name)?),
            Self::ThreadCreate => MethodParams::ThreadCreate(decode(params_value, method_name)?),
            Self::ThreadGet => MethodParams::ThreadGet(decode(params_value, method_name)?),
            Self::ThreadSend => {
                let thread_send: ThreadSendParams = decode(params_value, method_name)?;
                if thread_send.has_special_block() {
                    return Err(RpcError::invalid_params(
                        "v0.thread.send content must not contain special blocks",
                    ));
                }
                if let Some(key) = thread_send.reserved_metadata_key() {
                    return Err(RpcError::invalid_params(format!(
                        "v0.thread.send metadata must not set reserved internal key {key}"
                    )));
                }
                MethodParams::ThreadSend(thread_send)
            }
            Self::ThreadTerminate => {
                MethodParams::ThreadTerminate(decode(params_value, method_name)?)
            }
            Self::ThreadDelete => MethodParams::ThreadDelete(decode(params_value, method_name)?),
            Self::ThreadInterrupt => {
                MethodParams::ThreadInterrupt(decode(params_value, method_name)?)
            }
            Self::ThreadBackground => {
                MethodParams::ThreadBackground(decode(params_value, method_name)?)
            }
            Self::ThreadFork => MethodParams::ThreadFork(decode(params_value, method_name)?),
            Self::ThreadInbox => MethodParams::ThreadInbox(decode(params_value, method_name)?),
            Self::ThreadInboxCancel => {
                MethodParams::ThreadInboxCancel(decode(params_value, method_name)?)
            }
            Self::ThreadInboxSteer => {
                MethodParams::ThreadInboxSteer(decode(params_value, method_name)?)
            }
            Self::ThreadInboxQueue => {
                MethodParams::ThreadInboxQueue(decode(params_value, method_name)?)
            }
            Self::ThreadSubscribe => {
                MethodParams::ThreadSubscribe(decode(params_value, method_name)?)
            }
            Self::ThreadUnsubscribe => {
                MethodParams::ThreadUnsubscribe(decode(params_value, method_name)?)
            }
            Self::SchedulerMetrics => {
                MethodParams::SchedulerMetrics(decode(params_value, method_name)?)
            }
        })
    }
}

/// Typed validated parameter payload for one method.
#[derive(Debug, Clone, PartialEq)]
pub enum MethodParams {
    /// Parameters for `v0.bot.create`.
    BotCreate(BotCreateParams),
    /// Parameters for `v0.bot.get`.
    BotGet(BotGetParams),
    /// Parameters for `v0.bot.delete`.
    BotDelete(BotDeleteParams),
    /// Parameters for `v0.thread.create`.
    ThreadCreate(ThreadCreateParams),
    /// Parameters for `v0.thread.get`.
    ThreadGet(ThreadGetParams),
    /// Parameters for `v0.thread.send`.
    ThreadSend(ThreadSendParams),
    /// Parameters for `v0.thread.terminate`.
    ThreadTerminate(ThreadTerminateParams),
    /// Parameters for `v0.thread.delete`.
    ThreadDelete(ThreadDeleteParams),
    /// Parameters for `v0.thread.interrupt`.
    ThreadInterrupt(ThreadInterruptParams),
    /// Parameters for `v0.thread.background`.
    ThreadBackground(ThreadBackgroundParams),
    /// Parameters for `v0.thread.fork`.
    ThreadFork(ThreadForkParams),
    /// Parameters for `v0.thread.inbox`.
    ThreadInbox(ThreadInboxParams),
    /// Parameters for `v0.thread.inbox.cancel`.
    ThreadInboxCancel(ThreadInboxCancelParams),
    /// Parameters for `v0.thread.inbox.steer`.
    ThreadInboxSteer(ThreadInboxSteerParams),
    /// Parameters for `v0.thread.inbox.queue`.
    ThreadInboxQueue(ThreadInboxQueueParams),
    /// Parameters for `v0.thread.subscribe`.
    ThreadSubscribe(ThreadSubscribeParams),
    /// Parameters for `v0.thread.unsubscribe`.
    ThreadUnsubscribe(ThreadUnsubscribeParams),
    /// Parameters for `v0.scheduler.metrics`.
    SchedulerMetrics(SchedulerMetricsParams),
}

/// Parsed method call ready for server routing.
#[derive(Debug, Clone, PartialEq)]
pub struct MethodCall {
    /// Resolved method.
    pub method: Method,
    /// Validated typed parameters.
    pub params: MethodParams,
}

impl MethodCall {
    /// Parse a JSON-RPC request into a validated method call.
    pub fn from_request(request: &RpcRequest) -> Result<Self, RpcError> {
        Method::parse_call(&request.method, request.params.as_ref())
    }
}

impl MethodCall {
    /// Parse a JSON-RPC notification against the same method table.
    pub fn from_notification(notification: &RpcNotification) -> Result<Self, RpcError> {
        Method::parse_call(&notification.method, notification.params.as_ref())
    }
}

impl MethodParams {
    /// Serialize the typed parameters back into a JSON value.
    pub fn to_value(&self) -> Result<Value, ProtocolError> {
        fn encode<T: Serialize>(value: &T) -> Result<Value, ProtocolError> {
            serde_json::to_value(value).map_err(|error| ProtocolError::Serialization {
                message: error.to_string(),
            })
        }
        match self {
            Self::BotCreate(value) => encode(value),
            Self::BotGet(value) => encode(value),
            Self::BotDelete(value) => encode(value),
            Self::ThreadCreate(value) => encode(value),
            Self::ThreadGet(value) => encode(value),
            Self::ThreadSend(value) => encode(value),
            Self::ThreadTerminate(value) => encode(value),
            Self::ThreadDelete(value) => encode(value),
            Self::ThreadInterrupt(value) => encode(value),
            Self::ThreadBackground(value) => encode(value),
            Self::ThreadFork(value) => encode(value),
            Self::ThreadInbox(value) => encode(value),
            Self::ThreadInboxCancel(value) => encode(value),
            Self::ThreadInboxSteer(value) => encode(value),
            Self::ThreadInboxQueue(value) => encode(value),
            Self::ThreadSubscribe(value) => encode(value),
            Self::ThreadUnsubscribe(value) => encode(value),
            Self::SchedulerMetrics(value) => encode(value),
        }
    }
}
