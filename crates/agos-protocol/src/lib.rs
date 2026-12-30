//! Client-server protocol types and NDJSON codec.
//!
//! Spec: docs/architecture/protocol.md
//!
//! This crate contains only pure wire DTOs, JSON-RPC 2.0 envelopes, NDJSON framing,
//! and explicit conversions to and from `agos-domain` types. It performs no I/O
//! and has no runtime, transport, storage, or model SDK dependencies.

#![forbid(unsafe_code)]

pub mod codec;
pub mod envelope;
pub mod event;
pub mod methods;
pub mod wire;

pub use agos_domain::FinishReason;
pub use codec::{
    CodecError, FrameBatch, LineFramer, MAX_LINE_BYTES, decode_line, decode_message, encode_line,
};
pub use envelope::{
    APP_CONFLICT, APP_FORBIDDEN, APP_NOT_FOUND, APP_UNAVAILABLE, ErrorData, INTERNAL_ERROR,
    INVALID_PARAMS, INVALID_REQUEST, JSONRPC_VERSION, JsonRpcMessage, JsonRpcNotification,
    JsonRpcRequest, JsonRpcResponse, JsonRpcVersion, METHOD_NOT_FOUND, PARSE_ERROR, RequestId,
    RpcError, RpcErrorValidationError,
};
pub use event::{
    BlockTypeDto, ThreadEventDto, ThreadEventParams, TurnFailedErrorDto, TurnStreamError,
    TurnStreamValidator,
};
pub use methods::{
    BotCreateParams, BotCreateResult, BotDeleteParams, BotDeleteResult, BotGetParams, BotGetResult,
    METHOD_BOT_CREATE, METHOD_BOT_DELETE, METHOD_BOT_GET, METHOD_SCHEDULER_METRICS,
    METHOD_THREAD_BACKGROUND, METHOD_THREAD_CREATE, METHOD_THREAD_DELETE, METHOD_THREAD_EVENT,
    METHOD_THREAD_GET, METHOD_THREAD_INBOX, METHOD_THREAD_INBOX_CANCEL, METHOD_THREAD_INBOX_QUEUE,
    METHOD_THREAD_INBOX_STEER, METHOD_THREAD_INTERRUPT, METHOD_THREAD_SEND,
    METHOD_THREAD_SUBSCRIBE, METHOD_THREAD_TERMINATE, METHOD_THREAD_UNSUBSCRIBE,
    SchedulerMetricsParams, SchedulerMetricsResult, ThreadBackgroundParams, ThreadBackgroundResult,
    ThreadCreateParams, ThreadCreateResult, ThreadDeleteParams, ThreadDeleteResult,
    ThreadGetParams, ThreadGetResult, ThreadInboxCancelParams, ThreadInboxCancelResult,
    ThreadInboxParams, ThreadInboxQueueParams, ThreadInboxQueueResult, ThreadInboxResult,
    ThreadInboxSteerParams, ThreadInboxSteerResult, ThreadInterruptParams, ThreadInterruptResult,
    ThreadSendParams, ThreadSendResult, ThreadSubscribeParams, ThreadSubscribeResult,
    ThreadTerminateParams, ThreadTerminateResult, ThreadUnsubscribeParams, ThreadUnsubscribeResult,
    send_result_message,
};
pub use wire::{
    BotDto, BotStatusDto, ContentBlockDto, ConversionError, DeliveryModeDto, InboxItemDto,
    InboxItemTypeDto, JobMetricsDto, MessageDto, MessageItemTypeDto, MessageSourceDto,
    PoolSlotMetricsDto, PriorityQueueMetricsDto, ProvenanceDto, QueueMetricsDto,
    SchedulerMetricsDto, SlotLimitMetricsDto, SlotMetricsDto, ThreadDto, ThreadMetricsDto,
    ThreadStatusDto, WaitMetricsDto,
};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod manifest_tests {
    /// INV-REPO-6: agos-protocol depends only on serde, serde_json, and pure
    /// domain type conversion; it must not depend on tokio, UDS, Server, storage,
    /// or vendor SDK crates. The manifest is checked at compile time.
    #[test]
    fn inv_repo_6_protocol_has_only_allowed_dependencies() {
        let manifest = include_str!("../Cargo.toml");
        let dependencies = manifest
            .split("[dependencies]")
            .nth(1)
            .unwrap_or("")
            .split('[')
            .next()
            .unwrap_or("");
        let allowed = ["agos-domain", "serde", "serde_json"];
        for line in dependencies.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let name = line.split(['=', ' ']).next().unwrap_or(line);
            assert!(
                allowed.contains(&name),
                "unexpected agos-protocol dependency: {name}"
            );
        }
        for forbidden in [
            "tokio",
            "hyper",
            "reqwest",
            "agos-storage",
            "agos-kernel",
            "agos-server",
            "agos-model",
            "agos-client",
        ] {
            assert!(
                !dependencies.contains(forbidden),
                "forbidden dependency {forbidden} found in agos-protocol"
            );
        }
    }
}
