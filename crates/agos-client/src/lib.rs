//! Client-side implementation of the Agos protocol.
//!
//! Spec: docs/architecture/protocol.md, docs/architecture/kernel.md

#![forbid(unsafe_code)]

mod client;
mod config;
mod error;
mod subscription;
mod transport;

pub use agos_protocol as protocol;
pub use agos_protocol::{
    APP_CONFLICT, APP_FORBIDDEN, APP_NOT_FOUND, APP_UNAVAILABLE, BlockTypeDto, BotCreateParams,
    BotCreateResult, BotDto, BotGetParams, BotGetResult, CodecError, ContentBlockDto, ErrorData,
    INVALID_PARAMS, JsonRpcMessage, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse,
    MAX_LINE_BYTES, METHOD_BOT_CREATE, METHOD_BOT_GET, METHOD_THREAD_CREATE, METHOD_THREAD_EVENT,
    METHOD_THREAD_GET, METHOD_THREAD_REPLAY_COMPLETE, METHOD_THREAD_SEND, METHOD_THREAD_SUBSCRIBE,
    METHOD_THREAD_UNSUBSCRIBE, MessageDto, MessageSourceDto, ProvenanceDto, RequestId, RpcError,
    ThreadCreateParams, ThreadCreateResult, ThreadDto, ThreadEventDto, ThreadEventParams,
    ThreadGetParams, ThreadGetResult, ThreadReplayCompleteParams, ThreadSendParams,
    ThreadSendResult, ThreadSubscribeParams, ThreadSubscribeResult, ThreadUnsubscribeParams,
    ThreadUnsubscribeResult, decode_line, decode_message, encode_line,
};
pub use client::Client;
pub use config::{
    ClientConfig, DEFAULT_REQUEST_TIMEOUT, PathEnv, PathError, default_home_dir, resolve_home,
    resolve_socket_path, resolve_socket_path_from_process, socket_path_for_home,
};
pub use error::{ClientError, RpcErrorDetails};
pub use subscription::{Subscription, SubscriptionEvent};
