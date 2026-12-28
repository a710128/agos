//! Deterministic protocol DTO fixtures shared by client, CLI, and E2E tests.
//!
//! Spec: docs/architecture/protocol.md

use agos_protocol::{
    BlockTypeDto, BotCreateParams, BotCreateResult, BotDto, BotGetParams, BotGetResult,
    ContentBlockDto, MessageDto, MessageSourceDto, ProvenanceDto, ThreadCreateParams,
    ThreadCreateResult, ThreadDto, ThreadEventDto, ThreadEventParams, ThreadGetParams,
    ThreadGetResult, ThreadReplayCompleteParams, ThreadSendParams, ThreadSendResult,
    ThreadSubscribeResult, TurnFailedErrorDto,
};

/// Deterministic valid `bot_` UUIDv7 identifier.
pub const BOT_ID: &str = "bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b";
/// Deterministic valid `thr_` UUIDv7 identifier.
pub const THREAD_ID: &str = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c";
/// Second deterministic valid `thr_` UUIDv7 identifier.
pub const THREAD_ID_2: &str = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a61";
/// Deterministic valid `msg_` UUIDv7 identifier.
pub const MESSAGE_ID: &str = "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d";
/// Deterministic valid `turn_` UUIDv7 identifier.
pub const TURN_ID: &str = "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e";
/// Deterministic valid reply `msg_` UUIDv7 identifier.
pub const REPLY_MESSAGE_ID: &str = "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f";
/// Deterministic valid `subscription_` identifier.
pub const SUBSCRIPTION_ID: &str = "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60";
/// Second deterministic valid `subscription_` identifier.
pub const SUBSCRIPTION_ID_2: &str = "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a61";
/// Deterministic valid `subscription_` identifier never returned by fixtures.
pub const UNKNOWN_SUBSCRIPTION_ID: &str = "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a9f";

/// Default fixture Bot DTO named `assistant`.
pub fn bot_dto() -> BotDto {
    BotDto {
        id: BOT_ID.to_owned(),
        name: Some("assistant".to_owned()),
        created_at: 1_700_000_000_000,
    }
}

/// Default fixture Thread DTO titled `main`.
pub fn thread_dto() -> ThreadDto {
    ThreadDto {
        id: THREAD_ID.to_owned(),
        bot_id: BOT_ID.to_owned(),
        title: Some("main".to_owned()),
        created_at: 1_700_000_000_001,
    }
}

/// Second fixture Thread DTO for multi-thread tests.
pub fn thread_2_dto() -> ThreadDto {
    ThreadDto {
        id: THREAD_ID_2.to_owned(),
        bot_id: BOT_ID.to_owned(),
        title: Some("other".to_owned()),
        created_at: 1_700_000_000_001,
    }
}

/// Default fixture model-authored Message DTO.
pub fn message_dto() -> MessageDto {
    MessageDto {
        id: MESSAGE_ID.to_owned(),
        thread_id: THREAD_ID.to_owned(),
        source: MessageSourceDto::Model,
        content: vec![ContentBlockDto::Text {
            text: "hello from mock".to_owned(),
            provenance: Some(ProvenanceDto::Model {
                driver: "mock".to_owned(),
                model: "script-1".to_owned(),
            }),
        }],
        wake: true,
        dedup_key: "dedup-1".to_owned(),
        created_at: 1_700_000_000_123,
    }
}

/// Client-submitted text block without provenance.
pub fn content_text(text: &str) -> ContentBlockDto {
    ContentBlockDto::Text {
        text: text.to_owned(),
        provenance: None,
    }
}

/// Server-style text block carrying explicit provenance.
pub fn content_text_with_provenance(text: &str, provenance: ProvenanceDto) -> ContentBlockDto {
    ContentBlockDto::Text {
        text: text.to_owned(),
        provenance: Some(provenance),
    }
}

/// Default `v0.bot.create` params.
pub fn bot_create_params() -> BotCreateParams {
    BotCreateParams {
        name: Some("assistant".to_owned()),
    }
}

/// Default `v0.bot.get` params.
pub fn bot_get_params() -> BotGetParams {
    BotGetParams {
        bot_id: BOT_ID.to_owned(),
    }
}

/// Default `v0.bot.create` result.
pub fn bot_create_result() -> BotCreateResult {
    BotCreateResult { bot: bot_dto() }
}

/// Default `v0.bot.get` result.
pub fn bot_get_result() -> BotGetResult {
    BotGetResult { bot: bot_dto() }
}

/// Default `v0.thread.create` params.
pub fn thread_create_params() -> ThreadCreateParams {
    ThreadCreateParams {
        bot_id: BOT_ID.to_owned(),
        title: Some("main".to_owned()),
    }
}

/// Default `v0.thread.get` params.
pub fn thread_get_params() -> ThreadGetParams {
    ThreadGetParams {
        thread_id: THREAD_ID.to_owned(),
    }
}

/// Default `v0.thread.create` result.
pub fn thread_create_result() -> ThreadCreateResult {
    ThreadCreateResult {
        thread: thread_dto(),
    }
}

/// Default `v0.thread.get` result with one model message.
pub fn thread_get_result() -> ThreadGetResult {
    ThreadGetResult {
        thread: thread_dto(),
        messages: vec![message_dto()],
    }
}

/// Construct `v0.thread.send` params with one client text block.
pub fn thread_send_params(
    thread_id: &str,
    text: &str,
    wake: Option<bool>,
    dedup_key: Option<&str>,
) -> ThreadSendParams {
    ThreadSendParams {
        thread_id: thread_id.to_owned(),
        content: vec![content_text(text)],
        wake,
        dedup_key: dedup_key.map(str::to_owned),
    }
}

/// Default `v0.thread.send` result carrying the fixture message.
pub fn thread_send_result() -> ThreadSendResult {
    ThreadSendResult {
        message: message_dto(),
        deduplicated: false,
    }
}

/// Construct `v0.thread.subscribe` result params.
pub fn thread_subscribe_result(
    subscription_id: &str,
    thread_id: &str,
    cursor: u64,
) -> ThreadSubscribeResult {
    ThreadSubscribeResult {
        subscription_id: subscription_id.to_owned(),
        thread_id: thread_id.to_owned(),
        cursor,
    }
}

/// Construct `v0.thread.event` params with a `turn.started` payload.
pub fn turn_started_params(subscription_id: &str, thread_id: &str, seq: u64) -> ThreadEventParams {
    ThreadEventParams {
        subscription_id: subscription_id.to_owned(),
        thread_id: thread_id.to_owned(),
        seq,
        event: ThreadEventDto::TurnStarted {
            turn_id: TURN_ID.to_owned(),
            trigger_message_id: MESSAGE_ID.to_owned(),
            reply_message_id: REPLY_MESSAGE_ID.to_owned(),
        },
    }
}

/// Construct `v0.thread.event` params with a `turn.block.started` payload.
pub fn turn_block_started_params(
    subscription_id: &str,
    thread_id: &str,
    seq: u64,
    turn_id: &str,
    reply_message_id: &str,
    block_index: u32,
) -> ThreadEventParams {
    ThreadEventParams {
        subscription_id: subscription_id.to_owned(),
        thread_id: thread_id.to_owned(),
        seq,
        event: ThreadEventDto::TurnBlockStarted {
            turn_id: turn_id.to_owned(),
            reply_message_id: reply_message_id.to_owned(),
            block_index,
            block_type: BlockTypeDto::Text,
        },
    }
}

/// Construct `v0.thread.event` params with a `turn.text.delta` payload.
pub fn turn_text_delta_params(
    subscription_id: &str,
    thread_id: &str,
    seq: u64,
    turn_id: &str,
    reply_message_id: &str,
    block_index: u32,
    delta: &str,
) -> ThreadEventParams {
    ThreadEventParams {
        subscription_id: subscription_id.to_owned(),
        thread_id: thread_id.to_owned(),
        seq,
        event: ThreadEventDto::TurnTextDelta {
            turn_id: turn_id.to_owned(),
            reply_message_id: reply_message_id.to_owned(),
            block_index,
            delta: delta.to_owned(),
        },
    }
}

/// Construct `v0.thread.event` params with a `turn.failed` payload.
pub fn turn_failed_params(
    subscription_id: &str,
    thread_id: &str,
    seq: u64,
    turn_id: &str,
    error: TurnFailedErrorDto,
) -> ThreadEventParams {
    ThreadEventParams {
        subscription_id: subscription_id.to_owned(),
        thread_id: thread_id.to_owned(),
        seq,
        event: ThreadEventDto::TurnFailed {
            turn_id: turn_id.to_owned(),
            error,
        },
    }
}

/// Construct `v0.thread.replay_complete` notification params.
pub fn replay_complete_params(
    subscription_id: &str,
    thread_id: &str,
    cursor: u64,
) -> ThreadReplayCompleteParams {
    ThreadReplayCompleteParams {
        subscription_id: subscription_id.to_owned(),
        thread_id: thread_id.to_owned(),
        cursor,
    }
}
