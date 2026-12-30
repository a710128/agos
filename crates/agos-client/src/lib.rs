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
    BotCreateResult, BotDeleteParams, BotDeleteResult, BotDto, BotGetParams, BotGetResult,
    BotStatusDto, CodecError, ContentBlockDto, DeliveryModeDto, ErrorData, INVALID_PARAMS,
    InboxItemDto, InboxItemTypeDto, JobMetricsDto, JsonRpcMessage, JsonRpcNotification,
    JsonRpcRequest, JsonRpcResponse, MAX_LINE_BYTES, METHOD_BOT_CREATE, METHOD_BOT_DELETE,
    METHOD_BOT_GET, METHOD_SCHEDULER_METRICS, METHOD_THREAD_BACKGROUND, METHOD_THREAD_CREATE,
    METHOD_THREAD_DELETE, METHOD_THREAD_EVENT, METHOD_THREAD_GET, METHOD_THREAD_INBOX,
    METHOD_THREAD_INBOX_CANCEL, METHOD_THREAD_INBOX_QUEUE, METHOD_THREAD_INBOX_STEER,
    METHOD_THREAD_INTERRUPT, METHOD_THREAD_SEND, METHOD_THREAD_SUBSCRIBE, METHOD_THREAD_TERMINATE,
    METHOD_THREAD_UNSUBSCRIBE, MessageDto, MessageItemTypeDto, MessageSourceDto,
    PoolSlotMetricsDto, PriorityQueueMetricsDto, ProvenanceDto, QueueMetricsDto, RequestId,
    RpcError, SchedulerMetricsDto, SchedulerMetricsParams, SchedulerMetricsResult,
    SlotLimitMetricsDto, SlotMetricsDto, ThreadBackgroundParams, ThreadBackgroundResult,
    ThreadCreateParams, ThreadCreateResult, ThreadDeleteParams, ThreadDeleteResult, ThreadDto,
    ThreadEventDto, ThreadEventParams, ThreadGetParams, ThreadGetResult, ThreadInboxCancelParams,
    ThreadInboxCancelResult, ThreadInboxParams, ThreadInboxQueueParams, ThreadInboxQueueResult,
    ThreadInboxResult, ThreadInboxSteerParams, ThreadInboxSteerResult, ThreadInterruptParams,
    ThreadInterruptResult, ThreadMetricsDto, ThreadSendParams, ThreadSendResult, ThreadStatusDto,
    ThreadSubscribeParams, ThreadSubscribeResult, ThreadTerminateParams, ThreadTerminateResult,
    ThreadUnsubscribeParams, ThreadUnsubscribeResult, WaitMetricsDto, decode_line, decode_message,
    encode_line,
};
pub use client::Client;
pub use config::{
    ClientConfig, DEFAULT_REQUEST_TIMEOUT, PathEnv, PathError, default_home_dir, resolve_home,
    resolve_socket_path, resolve_socket_path_from_process, socket_path_for_home,
};
pub use error::{ClientError, RpcErrorDetails};
pub use subscription::Subscription;
