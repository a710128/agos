//! Protocol unit tests for envelopes, fixtures, codec, and conversions.
//!
//! Spec: docs/architecture/protocol.md

use crate::codec::{
    CodecError, LineFramer, MAX_LINE_BYTES, decode_line, decode_message, encode_line,
};
use crate::envelope::{
    APP_CONFLICT, APP_FORBIDDEN, APP_NOT_FOUND, APP_UNAVAILABLE, ErrorData, INTERNAL_ERROR,
    INVALID_PARAMS, INVALID_REQUEST, JsonRpcMessage, JsonRpcNotification, JsonRpcRequest,
    JsonRpcResponse, JsonRpcVersion, METHOD_NOT_FOUND, PARSE_ERROR, RequestId, RpcError,
    RpcErrorValidationError,
};
use crate::event::{
    BlockTypeDto, ThreadEventDto, ThreadEventParams, TurnFailedErrorDto, TurnStreamError,
    TurnStreamValidator,
};
use crate::methods::{
    BotCreateParams, BotCreateResult, BotDeleteParams, BotDeleteResult, BotGetParams, BotGetResult,
    METHOD_BOT_CREATE, METHOD_BOT_DELETE, METHOD_BOT_GET, METHOD_SCHEDULER_METRICS,
    METHOD_THREAD_BACKGROUND, METHOD_THREAD_CREATE, METHOD_THREAD_DELETE, METHOD_THREAD_EVENT,
    METHOD_THREAD_GET, METHOD_THREAD_INBOX, METHOD_THREAD_INBOX_CANCEL, METHOD_THREAD_INBOX_QUEUE,
    METHOD_THREAD_INBOX_STEER, METHOD_THREAD_INTERRUPT, METHOD_THREAD_SEND,
    METHOD_THREAD_SUBSCRIBE, METHOD_THREAD_TERMINATE, METHOD_THREAD_UNSUBSCRIBE,
    SchedulerMetricsParams, ThreadBackgroundParams, ThreadBackgroundResult, ThreadCreateParams,
    ThreadCreateResult, ThreadDeleteParams, ThreadDeleteResult, ThreadGetParams, ThreadGetResult,
    ThreadInboxCancelParams, ThreadInboxCancelResult, ThreadInboxParams, ThreadInboxQueueParams,
    ThreadInboxQueueResult, ThreadInboxResult, ThreadInboxSteerParams, ThreadInboxSteerResult,
    ThreadInterruptParams, ThreadInterruptResult, ThreadSendParams, ThreadSendResult,
    ThreadSubscribeParams, ThreadSubscribeResult, ThreadTerminateParams, ThreadTerminateResult,
    ThreadUnsubscribeParams, ThreadUnsubscribeResult, send_result_message,
};
use crate::wire::{
    BotDto, BotStatusDto, ContentBlockDto, ConversionError, DeliveryModeDto, InboxItemTypeDto,
    JobMetricsDto, MessageDto, MessageItemTypeDto, MessageSourceDto, PoolSlotMetricsDto,
    PriorityQueueMetricsDto, ProvenanceDto, QueueMetricsDto, SchedulerMetricsDto,
    SlotLimitMetricsDto, SlotMetricsDto, ThreadDto, ThreadMetricsDto, ThreadStatusDto,
    WaitMetricsDto,
};
use agos_domain::{
    Bot, BotId, ContentBlock, DeliveryMode, FinishReason, Message, MessageId, MessageSource,
    Provenance, SubscriptionId, Thread, ThreadId, Timestamp,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Number, Value, from_str, from_value, to_value};

const BOT_ID: &str = "bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b";
const THREAD_ID: &str = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c";
const MESSAGE_ID: &str = "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d";
const TURN_ID: &str = "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e";
const REPLY_MESSAGE_ID: &str = "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f";
const SUBSCRIPTION_ID: &str = "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60";

fn json(text: &str) -> Value {
    from_str(text).expect("valid test JSON")
}

fn to_json<T: Serialize>(value: &T) -> Value {
    to_value(value).expect("JSON serialization")
}

fn from_json<T: DeserializeOwned>(value: Value) -> T {
    from_value(value).expect("JSON deserialization")
}

fn model_message() -> Message {
    Message::new(
        MessageId::parse(MESSAGE_ID).expect("valid message id"),
        ThreadId::parse(THREAD_ID).expect("valid thread id"),
        MessageSource::Model,
        vec![ContentBlock::text(
            "hello from mock",
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "script-1".to_owned(),
            },
        )],
        true,
        "dedup-1",
        Timestamp::from_unix_millis(1_700_000_000_123),
    )
}

#[test]
fn request_response_and_notification_envelopes_round_trip() {
    let request = JsonRpcRequest::new(RequestId::from(7_i64), METHOD_THREAD_GET, None);
    assert_eq!(
        to_json(&request),
        json(r#"{"jsonrpc":"2.0","id":7,"method":"v0.thread.get"}"#)
    );
    let decoded: JsonRpcMessage =
        from_json(json(r#"{"jsonrpc":"2.0","id":7,"method":"v0.thread.get"}"#));
    assert_eq!(decoded, JsonRpcMessage::Request(request.clone()));

    let success = JsonRpcResponse::success(RequestId::from("abc"), json(r#"{"ok":true}"#));
    assert_eq!(success.id(), &RequestId::from("abc"));
    assert_eq!(
        to_json(&success),
        json(r#"{"jsonrpc":"2.0","id":"abc","result":{"ok":true}}"#)
    );
    let decoded_success: JsonRpcMessage = from_json(to_json(&success));
    assert_eq!(decoded_success, JsonRpcMessage::Response(success));

    let error = JsonRpcResponse::error(
        RequestId::Null,
        RpcError::application(APP_NOT_FOUND, "missing thread", "thread_not_found", false),
    );
    assert_eq!(
        to_json(&error),
        json(
            r#"{
            "jsonrpc": "2.0",
            "id": null,
            "error": {
                "code": -32001,
                "message": "missing thread",
                "data": {"agos_code": "thread_not_found", "retryable": false}
            }
        }"#
        )
    );
    let decoded_error: JsonRpcResponse = from_json(json(
        r#"{
        "jsonrpc": "2.0",
        "id": null,
        "error": {
            "code": -32001,
            "message": "missing thread",
            "data": {"agos_code": "thread_not_found", "retryable": false}
        }
    }"#,
    ));
    assert_eq!(decoded_error, error);

    let notification = JsonRpcNotification::with_params(
        METHOD_THREAD_SUBSCRIBE,
        &ThreadSubscribeParams {
            thread_id: THREAD_ID.to_owned(),
        },
    )
    .expect("typed notification");
    let decoded_notification: JsonRpcMessage = from_json(to_json(&notification));
    assert_eq!(
        decoded_notification,
        JsonRpcMessage::Notification(notification)
    );
}

#[test]
fn envelope_rejects_wrong_jsonrpc_version_and_tolerates_unknown_fields() {
    let wrong: Result<JsonRpcRequest, _> =
        from_str(r#"{"jsonrpc":"1.0","id":1,"method":"v0.bot.get"}"#);
    assert!(wrong.is_err());
    assert!(from_str::<JsonRpcVersion>(r#""2.0""#).is_ok());

    let decoded: JsonRpcMessage = from_json(json(
        r#"{
        "jsonrpc": "2.0",
        "id": 1,
        "method": "v0.bot.get",
        "future_field": {"ignored": true}
    }"#,
    ));
    assert!(matches!(decoded, JsonRpcMessage::Request(_)));
}

#[test]
fn application_error_codes_and_data_are_stable() {
    assert_eq!(PARSE_ERROR, -32700);
    assert_eq!(INVALID_REQUEST, -32600);
    assert_eq!(METHOD_NOT_FOUND, -32601);
    assert_eq!(INVALID_PARAMS, -32602);
    assert_eq!(INTERNAL_ERROR, -32603);
    assert_eq!(APP_NOT_FOUND, -32001);
    assert_eq!(APP_CONFLICT, -32002);
    assert_eq!(APP_FORBIDDEN, -32003);
    assert_eq!(APP_UNAVAILABLE, -32004);

    for (code, agos_code, retryable) in [
        (APP_NOT_FOUND, "bot_not_found", false),
        (APP_CONFLICT, "dedup_conflict", false),
        (APP_FORBIDDEN, "forbidden", false),
        (APP_UNAVAILABLE, "model_unavailable", true),
    ] {
        let error = RpcError::application(code, "boom", agos_code, retryable);
        assert!(error.is_application());
        let value = to_json(&error);
        assert_eq!(
            value.get("code").and_then(Value::as_i64),
            Some(i64::from(code))
        );
        let data = value.get("data").expect("error data");
        assert_eq!(
            data.get("agos_code").and_then(Value::as_str),
            Some(agos_code)
        );
        assert_eq!(
            data.get("retryable").and_then(Value::as_bool),
            Some(retryable)
        );
        let decoded: RpcError = from_json(value);
        assert_eq!(decoded, error);
    }
    assert!(!RpcError::new(INTERNAL_ERROR, "internal").is_application());
}

#[test]
fn method_params_and_results_round_trip_golden_fixtures() {
    assert_eq!(METHOD_BOT_CREATE, "v0.bot.create");
    assert_eq!(METHOD_BOT_GET, "v0.bot.get");
    assert_eq!(METHOD_THREAD_CREATE, "v0.thread.create");
    assert_eq!(METHOD_THREAD_GET, "v0.thread.get");
    assert_eq!(METHOD_THREAD_SEND, "v0.thread.send");
    assert_eq!(METHOD_THREAD_SUBSCRIBE, "v0.thread.subscribe");
    assert_eq!(METHOD_THREAD_UNSUBSCRIBE, "v0.thread.unsubscribe");
    assert_eq!(METHOD_THREAD_EVENT, "v0.thread.event");

    let bot_dto = BotDto {
        id: BOT_ID.to_owned(),
        name: Some("assistant".to_owned()),
        status: BotStatusDto::Active,
        created_at: 1_700_000_000_000,
    };
    let bot_create = BotCreateResult {
        bot: bot_dto.clone(),
    };
    assert_eq!(
        to_json(&BotCreateParams {
            name: Some("assistant".to_owned()),
            priority: None,
        }),
        json(r#"{"name":"assistant"}"#)
    );
    assert_eq!(
        to_json(&BotCreateParams {
            name: None,
            priority: None
        }),
        json(r#"{}"#)
    );
    let unnamed_params: BotCreateParams = from_json(json(r#"{"name":null}"#));
    assert_eq!(unnamed_params.name, None);
    assert_eq!(
        to_json(&bot_create),
        json(
            r#"{"bot":{"id":"bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b","name":"assistant","status":"active","created_at":1700000000000}}"#
        )
    );
    let unnamed_bot = BotDto {
        id: BOT_ID.to_owned(),
        name: None,
        status: BotStatusDto::Active,
        created_at: 1_700_000_000_000,
    };
    assert_eq!(
        to_json(&unnamed_bot),
        json(
            r#"{"id":"bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b","status":"active","created_at":1700000000000}"#
        )
    );
    let get: BotGetParams = from_json(json(
        r#"{"bot_id":"bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b"}"#,
    ));
    assert_eq!(get.bot_id, BOT_ID);
    let get_result = BotGetResult { bot: bot_dto };
    assert_eq!(from_json::<BotGetResult>(to_json(&get_result)), get_result);

    let thread_dto = ThreadDto {
        id: THREAD_ID.to_owned(),
        bot_id: BOT_ID.to_owned(),
        title: Some("main".to_owned()),
        status: ThreadStatusDto::Active,
        created_at: 1_700_000_000_001,
    };
    assert_eq!(
        to_json(&ThreadCreateParams {
            bot_id: BOT_ID.to_owned(),
            title: None,
        }),
        json(r#"{"bot_id":"bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b"}"#)
    );
    let thread_create = ThreadCreateResult { thread: thread_dto };
    assert_eq!(
        from_json::<ThreadCreateResult>(to_json(&thread_create)),
        thread_create
    );
    let get_thread: ThreadGetParams = from_json(json(
        r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c"}"#,
    ));
    assert_eq!(get_thread.thread_id, THREAD_ID);
    let get_thread_result = ThreadGetResult {
        thread: thread_create.thread.clone(),
        messages: vec![MessageDto::from(&model_message())],
    };
    let get_thread_value = to_json(&get_thread_result);
    assert_eq!(
        get_thread_value
            .get("messages")
            .and_then(Value::as_array)
            .map(Vec::len),
        Some(1)
    );
    assert_eq!(
        from_json::<ThreadGetResult>(get_thread_value),
        get_thread_result
    );

    let send_params: ThreadSendParams = from_json(json(
        r#"{
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "content": [{"type": "text", "text": "hi"}]
    }"#,
    ));
    assert_eq!(send_params.wake, None);
    assert_eq!(send_params.dedup_key, None);
    assert_eq!(
        to_json(&send_params),
        json(
            r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","content":[{"type":"text","text":"hi"}]}"#
        )
    );

    let message_dto = MessageDto::from(&model_message());
    let send_result = ThreadSendResult {
        message: message_dto,
        deduplicated: true,
    };
    let send_result_value = to_json(&send_result);
    assert_eq!(
        send_result_value
            .get("deduplicated")
            .and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        send_result_value
            .get("message")
            .and_then(|message| message.get("id"))
            .and_then(Value::as_str),
        Some(MESSAGE_ID)
    );
    let decoded_result: ThreadSendResult = from_json(send_result_value);
    assert_eq!(decoded_result, send_result);
    assert_eq!(
        send_result_message(decoded_result).expect("send result message"),
        model_message()
    );

    let subscribe = ThreadSubscribeParams {
        thread_id: THREAD_ID.to_owned(),
    };
    assert_eq!(
        to_json(&subscribe),
        json(r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c"}"#)
    );
    let subscribe_result = ThreadSubscribeResult {
        subscription_id: SUBSCRIPTION_ID.to_owned(),
        thread_id: THREAD_ID.to_owned(),
    };
    assert_eq!(
        to_json(&subscribe_result),
        json(
            r#"{"subscription_id":"subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60","thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c"}"#
        )
    );
    assert_eq!(
        from_json::<ThreadSubscribeResult>(to_json(&subscribe_result)),
        subscribe_result
    );
    let subscribe_with_unknown: ThreadSubscribeParams = from_json(json(
        r#"{
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "future_field": {"ignored": true}
    }"#,
    ));
    assert_eq!(subscribe_with_unknown.thread_id, THREAD_ID);
    let result_with_unknown: ThreadSubscribeResult = from_json(json(
        r#"{
        "subscription_id": "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "future_field": true
    }"#,
    ));
    assert_eq!(result_with_unknown, subscribe_result);
    for field in ["subscription_id", "thread_id"] {
        let mut missing = to_json(&subscribe_result)
            .as_object()
            .expect("object")
            .clone();
        missing.remove(field);
        assert!(
            from_value::<ThreadSubscribeResult>(Value::Object(missing)).is_err(),
            "ThreadSubscribeResult accepted missing {field}"
        );
    }

    let unsubscribe = ThreadUnsubscribeParams {
        subscription_id: SUBSCRIPTION_ID.to_owned(),
    };
    assert_eq!(
        to_json(&unsubscribe),
        json(r#"{"subscription_id":"subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60"}"#)
    );
    assert_eq!(to_json(&ThreadUnsubscribeResult::default()), json(r#"{}"#));
    assert_eq!(
        from_json::<ThreadUnsubscribeResult>(json(r#"{"future_field":true}"#)),
        ThreadUnsubscribeResult::default()
    );
}

#[test]
fn turn_event_payloads_round_trip_and_tolerate_unknown_events() {
    let started = ThreadEventDto::TurnStarted {
        turn_id: TURN_ID.to_owned(),
        trigger_message_id: MESSAGE_ID.to_owned(),
        reply_message_id: REPLY_MESSAGE_ID.to_owned(),
    };
    assert_eq!(
        to_json(&started),
        json(
            r#"{"type":"turn.started","turn_id":"turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e","trigger_message_id":"msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d","reply_message_id":"msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f"}"#
        )
    );

    let delta = ThreadEventDto::TurnTextDelta {
        turn_id: TURN_ID.to_owned(),
        reply_message_id: REPLY_MESSAGE_ID.to_owned(),
        block_index: 2,
        delta: "hel".to_owned(),
    };
    assert_eq!(
        to_json(&delta),
        json(
            r#"{"type":"turn.text.delta","turn_id":"turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e","reply_message_id":"msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f","block_index":2,"delta":"hel"}"#
        )
    );

    let completed = ThreadEventDto::TurnCompleted {
        turn_id: TURN_ID.to_owned(),
        reply_message_id: REPLY_MESSAGE_ID.to_owned(),
        message: MessageDto::from(&model_message()),
        finish_reason: FinishReason::Stop,
        usage: None,
    };
    let completed_json = to_json(&completed);
    assert_eq!(
        completed_json.get("type").and_then(Value::as_str),
        Some("turn.completed")
    );
    assert_eq!(
        completed_json.get("finish_reason").and_then(Value::as_str),
        Some("stop")
    );
    assert!(completed_json.get("usage").is_none());
    assert_eq!(
        completed_json
            .get("message")
            .and_then(|message| message.get("source"))
            .and_then(|source| source.get("kind"))
            .and_then(Value::as_str),
        Some("model")
    );
    assert_eq!(
        completed_json
            .get("message")
            .and_then(|message| message.get("content"))
            .and_then(Value::as_array)
            .and_then(|content| content.first())
            .and_then(|block| block.get("provenance")),
        Some(&json(
            r#"{"kind":"model","driver":"mock","model":"script-1"}"#
        ))
    );
    assert_eq!(from_json::<ThreadEventDto>(completed_json), completed);

    let completed_with_usage = ThreadEventDto::TurnCompleted {
        turn_id: TURN_ID.to_owned(),
        reply_message_id: REPLY_MESSAGE_ID.to_owned(),
        message: MessageDto::from(&model_message()),
        finish_reason: FinishReason::Stop,
        usage: Some(json(r#"{"input_tokens":3,"output_tokens":5}"#)),
    };
    let with_usage_json = to_json(&completed_with_usage);
    assert_eq!(
        with_usage_json.get("usage"),
        Some(&json(r#"{"input_tokens":3,"output_tokens":5}"#))
    );
    assert_eq!(
        from_json::<ThreadEventDto>(with_usage_json),
        completed_with_usage
    );

    let failed = ThreadEventDto::TurnFailed {
        turn_id: TURN_ID.to_owned(),
        error: TurnFailedErrorDto {
            agos_code: "model_failed".to_owned(),
            message: "mock script exhausted".to_owned(),
            retryable: false,
        },
    };
    assert_eq!(
        to_json(&failed),
        json(
            r#"{
            "type": "turn.failed",
            "turn_id": "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
            "error": {
                "agos_code": "model_failed",
                "message": "mock script exhausted",
                "retryable": false
            }
        }"#
        )
    );
    assert_eq!(from_json::<ThreadEventDto>(to_json(&failed)), failed);

    let params = ThreadEventParams {
        subscription_id: SUBSCRIPTION_ID.to_owned(),
        thread_id: THREAD_ID.to_owned(),
        event: delta.clone(),
    };
    let notification = params.clone().into_notification().expect("notification");
    assert_eq!(notification.method, METHOD_THREAD_EVENT);
    assert_eq!(
        to_json(&notification),
        json(
            r#"{
            "jsonrpc": "2.0",
            "method": "v0.thread.event",
            "params": {
                "subscription_id": "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60",
                "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
                "event": {
                    "type": "turn.text.delta",
                    "turn_id": "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
                    "reply_message_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f",
                    "block_index": 2,
                    "delta": "hel"
                }
            }
        }"#
        )
    );
    assert!(to_json(&notification)["params"].get("thread_seq").is_none());

    let unknown_value = serde_json::json!({
        "type": "future.event",
        "future_payload": [1, 2, 3]
    });
    let unknown: ThreadEventDto = from_json(unknown_value.clone());
    assert_eq!(unknown, ThreadEventDto::Raw(unknown_value.clone()));

    let params_with_unknown_event: ThreadEventParams = from_json(json(
        r#"{
        "subscription_id": "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "event": {"type": "future.event", "payload": true},
        "future_field": 1
    }"#,
    ));
    assert_eq!(params_with_unknown_event.subscription_id, SUBSCRIPTION_ID);
    assert_eq!(
        params_with_unknown_event.event,
        ThreadEventDto::Raw(serde_json::json!({"type": "future.event", "payload": true}))
    );

    let known_with_unknown_field: ThreadEventDto = from_json(json(
        r#"{
        "type": "turn.started",
        "turn_id": "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
        "trigger_message_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "reply_message_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f",
        "future_field": "ignored"
    }"#,
    ));
    assert_eq!(known_with_unknown_field, started);
}

#[test]
fn raw_thread_events_round_trip_and_event_params_carry_no_event_seq() {
    // INV-PROTO-4: raw Thread domain events (inbox/tool/job/lifecycle) travel
    // through v0.thread.event without event-level sequence and no cursor/replay_complete.
    let raw = ThreadEventDto::from_event(
        agos_domain::EventKind::InboxDelivered,
        &agos_domain::events::EventPayload::InboxDelivered(
            agos_domain::events::InboxDeliveredPayload {
                inbox_id: MESSAGE_ID.to_owned(),
                item_type: agos_domain::events::ItemTypePayload::User,
                message: agos_domain::events::MessagePayload {
                    id: MESSAGE_ID.to_owned(),
                    thread_id: THREAD_ID.to_owned(),
                    item_type: Some(agos_domain::events::ItemTypePayload::User),
                    source: agos_domain::events::MessageSourcePayload::User,
                    content: vec![agos_domain::events::ContentBlockPayload::Text {
                        text: "hello".to_owned(),
                        provenance: agos_domain::events::ProvenancePayload::User,
                    }],
                    wake: true,
                    dedup_key: MESSAGE_ID.to_owned(),
                    metadata: None,
                    created_at: 1,
                },
            },
        ),
    )
    .expect("raw event");
    assert_eq!(raw.event_type(), "inbox.delivered");
    let round_trip: ThreadEventDto = from_json(to_json(&raw));
    assert_eq!(round_trip, raw);

    let params = ThreadEventParams {
        subscription_id: SUBSCRIPTION_ID.to_owned(),
        thread_id: THREAD_ID.to_owned(),
        event: raw,
    };
    let notification = params.clone().into_notification().expect("notification");
    let notification_json = to_json(&notification);
    assert_eq!(notification.method, METHOD_THREAD_EVENT);
    assert!(notification_json["params"].get("thread_seq").is_none());
    assert!(notification_json["params"].get("seq").is_none());
    let decoded_notification: JsonRpcNotification = from_json(notification_json);
    let decoded_params: ThreadEventParams = decoded_notification.params_as().expect("typed params");
    assert_eq!(decoded_params, params);

    // Unknown additive fields are ignored on params and envelope.
    let envelope_with_extra: JsonRpcNotification = from_json(json(
        r#"{
        "jsonrpc": "2.0",
        "method": "v0.thread.event",
        "future_envelope_field": 1,
        "params": {
            "subscription_id": "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60",
            "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            "event": {"type": "turn.started", "turn_id": "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e", "trigger_message_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d", "reply_message_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f", "future_field": true}
        }
    }"#,
    ));
    let event_params: ThreadEventParams =
        envelope_with_extra.params_as().expect("typed event params");
    assert_eq!(event_params.subscription_id, SUBSCRIPTION_ID);
    assert_eq!(event_params.thread_id, THREAD_ID);

    // Required outer fields remain mandatory; sequence fields are neither
    // required nor emitted.
    for invalid in [
        r#"{"subscription_id":"subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60","thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c"}"#,
        r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","event":{"type":"future.event"}}"#,
        r#"{"subscription_id":"subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60","event":{"type":"future.event"}}"#,
    ] {
        assert!(
            from_str::<ThreadEventParams>(invalid).is_err(),
            "invalid thread event params accepted: {invalid}"
        );
    }
}
#[test]
fn typed_envelope_helpers_decode_params_and_results() {
    let request = JsonRpcRequest::with_params(
        RequestId::from(1_i64),
        METHOD_THREAD_SUBSCRIBE,
        &ThreadSubscribeParams {
            thread_id: THREAD_ID.to_owned(),
        },
    )
    .expect("request");
    let params: ThreadSubscribeParams = request.params_as().expect("params");
    assert_eq!(params.thread_id, THREAD_ID);
    assert!(matches!(
        JsonRpcRequest::new(RequestId::Null, METHOD_BOT_GET, None).params_as::<BotGetParams>(),
        Err(CodecError::Json(_))
    ));

    let notification = JsonRpcNotification::with_params(
        METHOD_THREAD_EVENT,
        &ThreadEventParams {
            subscription_id: SUBSCRIPTION_ID.to_owned(),
            thread_id: THREAD_ID.to_owned(),
            event: ThreadEventDto::Raw(serde_json::json!({"type": "thread.deleted"})),
        },
    )
    .expect("notification");
    let event: ThreadEventParams = notification.params_as().expect("event params");
    assert_eq!(event.subscription_id, SUBSCRIPTION_ID);
    assert_eq!(event.thread_id, THREAD_ID);
    assert!(
        JsonRpcNotification::new(METHOD_THREAD_EVENT, None)
            .params_as::<ThreadEventParams>()
            .is_err()
    );

    let response = JsonRpcResponse::success_typed(
        RequestId::from("r"),
        &ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID.to_owned(),
            thread_id: THREAD_ID.to_owned(),
        },
    )
    .expect("response");
    let result: ThreadSubscribeResult = response.result_as().expect("result");
    assert_eq!(result.thread_id, THREAD_ID);
    let error = JsonRpcResponse::error(
        RequestId::Null,
        RpcError::application(APP_NOT_FOUND, "missing", "subscription_not_found", false),
    );
    assert!(error.result_as::<ThreadSubscribeResult>().is_err());
}

#[test]
fn inv_proto_7_finish_reason_is_closed_and_usage_is_opaque() {
    // INV-PROTO-7: closed snake_case finish_reason wire enum and opaque usage.
    let variants = [
        (FinishReason::Stop, "stop"),
        (FinishReason::Length, "length"),
        (FinishReason::ToolCalls, "tool_calls"),
        (FinishReason::ContentFilter, "content_filter"),
        (FinishReason::Error, "error"),
        (FinishReason::Unknown, "unknown"),
    ];
    for (reason, wire) in variants {
        assert_eq!(to_json(&reason), json(&format!("\"{wire}\"")));
        assert_eq!(
            from_json::<FinishReason>(json(&format!("\"{wire}\""))),
            reason
        );
        let completed = ThreadEventDto::TurnCompleted {
            turn_id: TURN_ID.to_owned(),
            reply_message_id: REPLY_MESSAGE_ID.to_owned(),
            message: MessageDto::from(&model_message()),
            finish_reason: reason,
            usage: None,
        };
        let completed_json = to_json(&completed);
        assert_eq!(
            completed_json.get("finish_reason").and_then(Value::as_str),
            Some(wire)
        );
        assert_eq!(from_json::<ThreadEventDto>(completed_json), completed);
    }

    for invalid in [
        r#""vendor_specific""#,
        r#""STOP""#,
        r#""tool-calls""#,
        r#"null"#,
        r#"1"#,
    ] {
        assert!(
            from_str::<FinishReason>(invalid).is_err(),
            "invalid finish_reason accepted: {invalid}"
        );
    }
    let invalid_completed = json(
        r#"{
        "type": "turn.completed",
        "turn_id": "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
        "reply_message_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f",
        "message": {
            "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
            "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            "item_type": null,
            "source": {"kind": "model"},
            "content": [{"type": "text", "text": "x", "provenance": {"kind": "system"}}],
            "wake": true,
            "dedup_key": "",
            "created_at": 1
        },
        "finish_reason": "vendor_specific"
    }"#,
    );
    assert!(from_value::<ThreadEventDto>(invalid_completed).is_err());

    for usage in [
        json(r#"{"input_tokens":3,"output_tokens":5,"nested":{"k":"v"}}"#),
        json(r#"[1,"x",true,null]"#),
        json(r#""opaque""#),
        json("42"),
        json("true"),
    ] {
        let completed = ThreadEventDto::TurnCompleted {
            turn_id: TURN_ID.to_owned(),
            reply_message_id: REPLY_MESSAGE_ID.to_owned(),
            message: MessageDto::from(&model_message()),
            finish_reason: FinishReason::Length,
            usage: Some(usage.clone()),
        };
        let value = to_json(&completed);
        assert_eq!(value.get("usage"), Some(&usage));
        assert_eq!(from_json::<ThreadEventDto>(value), completed);
    }
}

#[test]
fn turn_block_started_round_trips_and_tolerates_future_block_types() {
    let started = ThreadEventDto::TurnBlockStarted {
        turn_id: TURN_ID.to_owned(),
        reply_message_id: REPLY_MESSAGE_ID.to_owned(),
        block_index: 0,
        block_type: BlockTypeDto::Text,
    };
    assert_eq!(
        to_json(&started),
        json(
            r#"{"type":"turn.block.started","turn_id":"turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e","reply_message_id":"msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f","block_index":0,"block_type":"text"}"#
        )
    );
    assert_eq!(from_json::<ThreadEventDto>(to_json(&started)), started);
    assert_eq!(BlockTypeDto::Text.as_str(), "text");
    assert_eq!(BlockTypeDto::from("text"), BlockTypeDto::Text);
    assert_eq!(
        to_json(&ContentBlockDto::Text {
            text: "x".to_owned(),
            provenance: None,
        })
        .get("type")
        .and_then(Value::as_str),
        Some(BlockTypeDto::Text.as_str())
    );

    let unknown_type = from_json::<ThreadEventDto>(json(
        r#"{
        "type": "turn.block.started",
        "turn_id": "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
        "reply_message_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f",
        "block_index": 1,
        "block_type": "future_tool_block"
    }"#,
    ));
    assert_eq!(
        unknown_type,
        ThreadEventDto::TurnBlockStarted {
            turn_id: TURN_ID.to_owned(),
            reply_message_id: REPLY_MESSAGE_ID.to_owned(),
            block_index: 1,
            block_type: BlockTypeDto::Other("future_tool_block".to_owned()),
        }
    );
    assert_eq!(
        to_json(&unknown_type)
            .get("block_type")
            .and_then(Value::as_str),
        Some("future_tool_block")
    );

    let max_index = ThreadEventDto::TurnBlockStarted {
        turn_id: TURN_ID.to_owned(),
        reply_message_id: REPLY_MESSAGE_ID.to_owned(),
        block_index: u32::MAX,
        block_type: BlockTypeDto::Text,
    };
    assert_eq!(from_json::<ThreadEventDto>(to_json(&max_index)), max_index);
    for invalid_index in ["-1", "4294967296", "1.5"] {
        let json_text = format!(
            r#"{{"type":"turn.block.started","turn_id":"{TURN_ID}","reply_message_id":"{REPLY_MESSAGE_ID}","block_index":{invalid_index},"block_type":"text"}}"#
        );
        assert!(
            from_str::<ThreadEventDto>(&json_text).is_err(),
            "invalid block_index accepted: {invalid_index}"
        );
    }
}

#[test]
fn inv_proto_6_turn_stream_validator_enforces_block_declarations_and_deltas() {
    // INV-PROTO-6: explicit block.started declarations, sequential block_index,
    // and text.delta only for the open text block.
    let block_started =
        |block_index: u32, block_type: BlockTypeDto| ThreadEventDto::TurnBlockStarted {
            turn_id: TURN_ID.to_owned(),
            reply_message_id: REPLY_MESSAGE_ID.to_owned(),
            block_index,
            block_type,
        };
    let text_delta = |block_index: u32| ThreadEventDto::TurnTextDelta {
        turn_id: TURN_ID.to_owned(),
        reply_message_id: REPLY_MESSAGE_ID.to_owned(),
        block_index,
        delta: "x".to_owned(),
    };

    let mut validator = TurnStreamValidator::new();
    assert_eq!(
        validator.observe(&text_delta(0)),
        Err(TurnStreamError::UnstartedBlock { block_index: 0 })
    );
    assert_eq!(validator.open_block_index(), None);
    assert_eq!(
        validator.observe(&ThreadEventDto::TurnStarted {
            turn_id: TURN_ID.to_owned(),
            trigger_message_id: MESSAGE_ID.to_owned(),
            reply_message_id: REPLY_MESSAGE_ID.to_owned(),
        }),
        Ok(())
    );
    assert_eq!(
        validator.observe(&block_started(1, BlockTypeDto::Text)),
        Err(TurnStreamError::UnexpectedBlockIndex {
            expected: 0,
            actual: 1,
        })
    );
    assert_eq!(
        validator.observe(&block_started(0, BlockTypeDto::Text)),
        Ok(())
    );
    assert_eq!(validator.next_block_index(), Some(1));
    assert_eq!(validator.open_block_index(), Some(0));
    assert_eq!(validator.observe(&text_delta(0)), Ok(()));
    assert_eq!(
        validator.observe(&text_delta(1)),
        Err(TurnStreamError::UnstartedBlock { block_index: 1 })
    );

    // Starting a later block implicitly closes the previous one.
    assert_eq!(
        validator.observe(&block_started(
            1,
            BlockTypeDto::Other("future_tool_block".to_owned())
        )),
        Ok(())
    );
    assert_eq!(validator.open_block_index(), Some(1));
    assert_eq!(
        validator.observe(&text_delta(0)),
        Err(TurnStreamError::ClosedBlock { block_index: 0 })
    );
    assert_eq!(
        validator.observe(&text_delta(1)),
        Err(TurnStreamError::NotTextBlock { block_index: 1 })
    );
    assert_eq!(
        validator.observe(&block_started(3, BlockTypeDto::Text)),
        Err(TurnStreamError::UnexpectedBlockIndex {
            expected: 2,
            actual: 3,
        })
    );
    assert_eq!(
        validator.observe(&block_started(0, BlockTypeDto::Text)),
        Err(TurnStreamError::UnexpectedBlockIndex {
            expected: 2,
            actual: 0,
        })
    );
    assert_eq!(
        validator.observe(&block_started(2, BlockTypeDto::Text)),
        Ok(())
    );
    assert_eq!(validator.observe(&text_delta(2)), Ok(()));
    assert_eq!(
        validator.observe(&ThreadEventDto::Raw(
            serde_json::json!({"type": "future.event"})
        )),
        Ok(())
    );

    // Turn completion closes the open block and finishes the stream.
    let completed = ThreadEventDto::TurnCompleted {
        turn_id: TURN_ID.to_owned(),
        reply_message_id: REPLY_MESSAGE_ID.to_owned(),
        message: MessageDto::from(&model_message()),
        finish_reason: FinishReason::Stop,
        usage: None,
    };
    assert_eq!(validator.observe(&completed), Ok(()));
    assert!(validator.is_finished());
    assert_eq!(validator.open_block_index(), None);
    assert_eq!(
        validator.observe(&text_delta(2)),
        Err(TurnStreamError::TurnFinished)
    );
    assert_eq!(
        validator.observe(&block_started(3, BlockTypeDto::Text)),
        Err(TurnStreamError::TurnFinished)
    );
}

#[test]
fn inv_proto_6_turn_failed_closes_open_block_and_rejects_later_events() {
    // INV-PROTO-6: turn.failed implicitly closes the open block; no delta or
    // block.started events are allowed afterwards.
    let block_started =
        |block_index: u32, block_type: BlockTypeDto| ThreadEventDto::TurnBlockStarted {
            turn_id: TURN_ID.to_owned(),
            reply_message_id: REPLY_MESSAGE_ID.to_owned(),
            block_index,
            block_type,
        };
    let text_delta = |block_index: u32| ThreadEventDto::TurnTextDelta {
        turn_id: TURN_ID.to_owned(),
        reply_message_id: REPLY_MESSAGE_ID.to_owned(),
        block_index,
        delta: "x".to_owned(),
    };
    let failed = ThreadEventDto::TurnFailed {
        turn_id: TURN_ID.to_owned(),
        error: TurnFailedErrorDto {
            agos_code: "model_failed".to_owned(),
            message: "mock script exhausted".to_owned(),
            retryable: false,
        },
    };

    let mut validator = TurnStreamValidator::new();
    assert_eq!(
        validator.observe(&block_started(0, BlockTypeDto::Text)),
        Ok(())
    );
    assert_eq!(validator.open_block_index(), Some(0));
    assert_eq!(validator.observe(&text_delta(0)), Ok(()));

    // Turn failure closes the open block and finishes the stream.
    assert_eq!(validator.observe(&failed), Ok(()));
    assert!(validator.is_finished());
    assert_eq!(validator.open_block_index(), None);
    assert_eq!(
        validator.observe(&text_delta(0)),
        Err(TurnStreamError::TurnFinished)
    );
    assert_eq!(
        validator.observe(&block_started(1, BlockTypeDto::Text)),
        Err(TurnStreamError::TurnFinished)
    );
    assert_eq!(
        validator.observe(&failed),
        Err(TurnStreamError::TurnFinished)
    );
}

#[test]
fn documented_wire_shapes_reject_old_discriminators_and_missing_fields() {
    assert!(from_str::<MessageSourceDto>(r#"{"type":"model"}"#).is_err());
    assert!(from_str::<ProvenanceDto>(r#"{"type":"system"}"#).is_err());
    assert_eq!(
        from_json::<MessageSourceDto>(json(r#"{"kind":"client","client_id":"cli"}"#)),
        MessageSourceDto::Client {
            client_id: "cli".to_owned()
        }
    );
    assert_eq!(
        from_json::<ProvenanceDto>(json(
            r#"{"kind":"model","driver":"mock","model":"script-1"}"#
        )),
        ProvenanceDto::Model {
            driver: "mock".to_owned(),
            model: "script-1".to_owned(),
        }
    );
    let old_discriminator_message = r#"{
        "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "item_type": null,
        "source": {"type": "model"},
        "content": [{"type": "text", "text": "x", "provenance": {"kind": "system"}}],
        "wake": true,
        "dedup_key": "",
        "created_at": 1
    }"#;
    assert!(from_str::<MessageDto>(old_discriminator_message).is_err());

    assert!(
        from_str::<ThreadSubscribeResult>(
            r#"{"subscription_id":"subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60"}"#
        )
        .is_err()
    );
    assert!(from_str::<ThreadGetResult>(
        r#"{"thread":{"id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","bot_id":"bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b","created_at":1}}"#
    )
    .is_err());
    assert!(from_str::<ThreadEventParams>(
        r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","event":{"type":"future.event"}}"#
    )
    .is_err());
    assert!(from_str::<ThreadEventDto>(
        r#"{"type":"turn.completed","turn_id":"turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e","reply_message_id":"msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f","message":{"id":"msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d","thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","item_type":null,"source":{"kind":"model"},"content":[{"type":"text","text":"x","provenance":{"kind":"system"}}],"wake":true,"dedup_key":"","created_at":1}}"#
    )
    .is_err());
}

#[test]
fn ndjson_codec_frames_lines_and_rejects_invalid_input() {
    let request = JsonRpcRequest::new(RequestId::from(1_i64), METHOD_BOT_GET, None);
    let encoded = encode_line(&request).expect("encode line");
    assert_eq!(
        encoded,
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"v0.bot.get\"}\n"
    );
    let line_without_lf = &encoded[..encoded.len() - 1];
    assert_eq!(
        decode_message(line_without_lf).expect("decode message"),
        JsonRpcMessage::Request(request)
    );

    assert!(matches!(
        decode_line::<JsonRpcMessage>(b"{not json"),
        Err(CodecError::Json(_))
    ));
    assert!(matches!(
        decode_line::<JsonRpcMessage>(b""),
        Err(CodecError::Json(_))
    ));
    assert_eq!(
        decode_line::<JsonRpcMessage>(b"[{\"jsonrpc\":\"2.0\"}]"),
        Err(CodecError::BatchNotSupported)
    );
    assert_eq!(
        encode_line(&Value::Array(vec![json(r#"{"jsonrpc":"2.0"}"#)])),
        Err(CodecError::BatchNotSupported)
    );
    assert_eq!(
        decode_line::<JsonRpcMessage>(&[0xff]),
        Err(CodecError::InvalidUtf8)
    );
    assert_eq!(
        decode_line::<JsonRpcMessage>(b"{\n}"),
        Err(CodecError::EmbeddedNewline)
    );
    assert_eq!(
        decode_line::<JsonRpcMessage>(b"{}\r"),
        Err(CodecError::CrlfNotSupported)
    );

    let oversized = vec![b' '; MAX_LINE_BYTES + 1];
    assert_eq!(
        decode_line::<JsonRpcMessage>(&oversized),
        Err(CodecError::LineTooLong {
            len: MAX_LINE_BYTES + 1
        })
    );

    let max_payload = "a".repeat(MAX_LINE_BYTES - 2);
    let max_line = encode_line(&max_payload).expect("exactly 1 MiB line is allowed");
    assert_eq!(max_line.len(), MAX_LINE_BYTES + 1);
    let too_large_payload = "a".repeat(MAX_LINE_BYTES - 1);
    assert_eq!(
        encode_line(&too_large_payload),
        Err(CodecError::LineTooLong {
            len: MAX_LINE_BYTES + 1
        })
    );
}

#[test]
fn line_framer_handles_chunks_boundaries_and_oversized_lines() {
    let mut framer = LineFramer::new();
    let batch = framer.push(b"{\"a\":1}\n{\"b\"");
    assert_eq!(batch.lines, vec![b"{\"a\":1}".to_vec()]);
    assert_eq!(batch.error, None);
    assert_eq!(framer.buffered(), b"{\"b\"");
    let batch = framer.push(b":2}\n");
    assert_eq!(batch.lines, vec![b"{\"b\":2}".to_vec()]);
    assert_eq!(batch.error, None);
    assert!(framer.buffered().is_empty());

    let max_line = vec![b'a'; MAX_LINE_BYTES];
    let mut framer = LineFramer::new();
    let batch = framer.push(&max_line);
    assert!(batch.lines.is_empty());
    assert_eq!(batch.error, None);
    let batch = framer.push(b"\n");
    assert_eq!(batch.lines, vec![max_line]);
    assert_eq!(batch.error, None);

    let mut framer = LineFramer::new();
    let batch = framer.push(&vec![b'a'; MAX_LINE_BYTES + 1]);
    assert!(batch.lines.is_empty());
    assert_eq!(
        batch.error,
        Some(CodecError::LineTooLong {
            len: MAX_LINE_BYTES + 1
        })
    );
    assert!(framer.buffered().is_empty());

    // Earlier completed lines in the same chunk must not be dropped when a
    // later line is oversized, whether or not the oversized line has an LF.
    let mut framer = LineFramer::new();
    let mut chunk = b"first\nsecond\n".to_vec();
    chunk.extend(std::iter::repeat_n(b'x', MAX_LINE_BYTES + 1));
    let batch = framer.push(&chunk);
    assert_eq!(batch.lines, vec![b"first".to_vec(), b"second".to_vec()]);
    assert_eq!(
        batch.error,
        Some(CodecError::LineTooLong {
            len: MAX_LINE_BYTES + 1
        })
    );
    assert!(framer.buffered().is_empty());

    let mut framer = LineFramer::new();
    let mut chunk = b"ok\n".to_vec();
    chunk.extend(std::iter::repeat_n(b'y', MAX_LINE_BYTES + 1));
    chunk.push(b'\n');
    let batch = framer.push(&chunk);
    assert_eq!(batch.lines, vec![b"ok".to_vec()]);
    assert_eq!(
        batch.error,
        Some(CodecError::LineTooLong {
            len: MAX_LINE_BYTES + 1
        })
    );

    // Chunked oversized line: earlier completed lines and the buffered prefix
    // contribute to the reported length.
    let mut framer = LineFramer::new();
    let batch = framer.push(b"good\nprefix");
    assert_eq!(batch.lines, vec![b"good".to_vec()]);
    assert_eq!(batch.error, None);
    let rest = vec![b'z'; MAX_LINE_BYTES];
    let batch = framer.push(&rest);
    assert!(batch.lines.is_empty());
    assert_eq!(
        batch.error,
        Some(CodecError::LineTooLong {
            len: MAX_LINE_BYTES + 6
        })
    );
    assert!(framer.buffered().is_empty());

    // Protocol uses LF only: CR/CRLF is rejected, preserving earlier lines.
    let mut framer = LineFramer::new();
    let batch = framer.push(b"first\nsecond\r\n");
    assert_eq!(batch.lines, vec![b"first".to_vec()]);
    assert_eq!(batch.error, Some(CodecError::CrlfNotSupported));
    assert!(framer.buffered().is_empty());
}

#[test]
fn inv_proto_2_wire_uses_agos_internal_semantics() {
    // INV-PROTO-2: protocol messages carry Agos internal semantics (message,
    // content blocks, source/provenance), not provider protocol formats.
    let dto = MessageDto::from(&model_message());
    let value = to_json(&dto);
    let object = value.as_object().expect("message is a JSON object");
    assert_eq!(
        object.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![
            "content",
            "created_at",
            "dedup_key",
            "id",
            "item_type",
            "source",
            "thread_id",
            "wake"
        ]
    );
    assert_eq!(value.get("source"), Some(&json(r#"{"kind":"model"}"#)));
    assert_eq!(
        value
            .get("content")
            .and_then(Value::as_array)
            .map(|items| &items[0]),
        Some(&json(
            r#"{
                "type": "text",
                "text": "hello from mock",
                "provenance": {"kind": "model", "driver": "mock", "model": "script-1"}
            }"#
        ))
    );
    for vendor_field in ["role", "choices", "messages", "usage", "finish_reason"] {
        assert!(
            object.get(vendor_field).is_none(),
            "provider field {vendor_field} leaked into wire message"
        );
    }
}

#[test]
fn message_dto_round_trips_and_tolerates_unknown_fields() {
    let message = model_message();
    let dto = MessageDto::from(&message);
    assert_eq!(
        to_json(&dto),
        json(
            r#"{
            "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
            "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            "item_type": null,
            "source": {"kind": "model"},
            "content": [{
                "type": "text",
                "text": "hello from mock",
                "provenance": {"kind": "model", "driver": "mock", "model": "script-1"}
            }],
            "wake": true,
            "dedup_key": "dedup-1",
            "created_at": 1700000000123
        }"#
        )
    );
    let round_trip = Message::try_from(dto).expect("domain conversion");
    assert_eq!(round_trip, message);

    let with_extra: MessageDto = from_json(json(
        r#"{
        "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "item_type": null,
        "source": {"kind": "model", "future_source_field": 1},
        "content": [{
            "type": "text",
            "text": "hello",
            "provenance": {"kind": "system"},
            "future_block_field": true
        }],
        "wake": false,
        "dedup_key": "",
        "created_at": 5,
        "future_message_field": {"ignored": 1, "fractional": 1.25e2}
    }"#,
    ));
    let converted = Message::try_from(with_extra).expect("converted");
    assert!(!converted.wake());
    assert_eq!(converted.dedup_key(), "");
    assert_eq!(converted.created_at(), Timestamp::from_unix_millis(5));
}

#[test]
fn inv_thread_7_server_messages_require_provenance_and_client_blocks_forbid_it() {
    // INV-THREAD-7: every content block carries provenance and every Message
    // carries source; client thread.send accepts only text blocks without provenance.
    let missing_provenance: MessageDto = from_json(json(
        r#"{
        "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "item_type": null,
        "source": {"kind": "model"},
        "content": [
            {"type": "text", "text": "first", "provenance": {"kind": "system"}},
            {"type": "text", "text": "second"}
        ],
        "wake": true,
        "dedup_key": "",
        "created_at": 1
    }"#,
    ));
    assert_eq!(
        Message::try_from(missing_provenance),
        Err(ConversionError::MissingProvenance { block_index: 1 })
    );

    let missing_source = from_str::<MessageDto>(
        r#"{
        "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "item_type": null,
        "content": [{"type": "text", "text": "x", "provenance": {"kind": "system"}}],
        "wake": true,
        "dedup_key": "",
        "created_at": 1
    }"#,
    );
    assert!(missing_source.is_err(), "wire Message must carry source");

    let unknown_block: MessageDto = from_json(json(
        r#"{
        "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "item_type": null,
        "source": {"kind": "user"},
        "content": [{"type": "image", "url": "file:///x"}],
        "wake": true,
        "dedup_key": "",
        "created_at": 1
    }"#,
    ));
    assert_eq!(
        Message::try_from(unknown_block),
        Err(ConversionError::UnsupportedContentBlock { block_index: 0 })
    );

    let client_with_provenance: ThreadSendParams = from_json(json(
        r#"{
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "content": [{
            "type": "text",
            "text": "forged",
            "provenance": {"kind": "user"}
        }]
    }"#,
    ));
    let error = client_with_provenance
        .into_domain(
            MessageId::parse(MESSAGE_ID).expect("message id"),
            MessageSource::User,
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
            Timestamp::from_unix_millis(10),
        )
        .expect_err("client provenance must be rejected");
    assert_eq!(
        error,
        ConversionError::ClientProvenanceForbidden { block_index: 0 }
    );
}

#[test]
fn client_send_params_stamp_provenance_and_apply_defaults() {
    let params: ThreadSendParams = from_json(json(
        r#"{
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "content": [
            {"type": "text", "text": "hello"},
            {"type": "text", "text": "world"}
        ]
    }"#,
    ));
    let provenance = Provenance::Client {
        client_id: "cli".to_owned(),
    };
    let message = params
        .clone()
        .into_domain(
            MessageId::parse(MESSAGE_ID).expect("message id"),
            MessageSource::User,
            provenance.clone(),
            Timestamp::from_unix_millis(99),
        )
        .expect("convert send params");

    assert_eq!(message.id().as_str(), MESSAGE_ID);
    assert_eq!(message.thread_id().as_str(), THREAD_ID);
    assert_eq!(message.source(), &MessageSource::User);
    assert!(message.wake());
    assert_eq!(message.dedup_key(), MESSAGE_ID);
    assert_eq!(message.created_at(), Timestamp::from_unix_millis(99));
    assert_eq!(message.content().len(), 2);
    assert_eq!(message.content()[0].provenance(), &provenance);
    assert_eq!(message.content()[1].provenance(), &provenance);
    assert_eq!(message.content()[0].text_content(), Some("hello"));
    assert_eq!(message.content()[1].text_content(), Some("world"));

    let explicit: ThreadSendParams = from_json(json(
        r#"{
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "content": [{"type": "text", "text": "later"}],
        "wake": false,
        "dedup_key": "client-key"
    }"#,
    ));
    let message = explicit
        .into_domain(
            MessageId::parse(MESSAGE_ID).expect("message id"),
            MessageSource::User,
            provenance.clone(),
            Timestamp::from_unix_millis(100),
        )
        .expect("convert explicit params");
    assert!(!message.wake());
    assert_eq!(message.dedup_key(), "client-key");

    let empty_key: ThreadSendParams = from_json(json(
        r#"{
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "content": [{"type": "text", "text": "empty key"}],
        "dedup_key": ""
    }"#,
    ));
    let message = empty_key
        .into_domain(
            MessageId::parse(MESSAGE_ID).expect("message id"),
            MessageSource::User,
            provenance,
            Timestamp::from_unix_millis(101),
        )
        .expect("convert empty key");
    assert_eq!(message.dedup_key(), "");
}

#[test]
fn client_send_params_reject_invalid_ids_and_unknown_blocks() {
    let bad_thread: ThreadSendParams = from_json(json(
        r#"{
        "thread_id": "bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b",
        "content": [{"type": "text", "text": "x"}]
    }"#,
    ));
    assert_eq!(
        bad_thread.into_domain(
            MessageId::parse(MESSAGE_ID).expect("message id"),
            MessageSource::User,
            Provenance::User,
            Timestamp::from_unix_millis(1),
        ),
        Err(ConversionError::InvalidId {
            field: "params.thread_id"
        })
    );

    let unknown: ThreadSendParams = from_json(json(
        r#"{
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "content": [{"type": "image", "url": "file:///x"}]
    }"#,
    ));
    assert_eq!(
        unknown.into_domain(
            MessageId::parse(MESSAGE_ID).expect("message id"),
            MessageSource::User,
            Provenance::User,
            Timestamp::from_unix_millis(1),
        ),
        Err(ConversionError::UnsupportedContentBlock { block_index: 0 })
    );
}

#[test]
fn source_and_provenance_dto_conversions_cover_every_variant() {
    let thread_id = ThreadId::parse(THREAD_ID).expect("thread id");
    let sources = [
        MessageSource::User,
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        MessageSource::Model,
        MessageSource::Tool {
            name: "search".to_owned(),
        },
        MessageSource::Memory,
        MessageSource::Timer {
            timer_id: "t1".to_owned(),
        },
        MessageSource::Webhook {
            webhook_id: "w1".to_owned(),
        },
        MessageSource::Subthread {
            thread_id: thread_id.clone(),
        },
        MessageSource::System,
    ];
    for source in sources {
        let dto = MessageSourceDto::from(&source);
        let round_trip = MessageSource::try_from(dto.clone()).expect("source conversion");
        assert_eq!(round_trip, source);
        assert_eq!(MessageSourceDto::from(&round_trip), dto);
    }

    let provenances = [
        Provenance::User,
        Provenance::Client {
            client_id: "cli".to_owned(),
        },
        Provenance::Model {
            driver: "mock".to_owned(),
            model: "script".to_owned(),
        },
        Provenance::Tool {
            name: "search".to_owned(),
        },
        Provenance::Memory,
        Provenance::Timer {
            timer_id: "t1".to_owned(),
        },
        Provenance::Webhook {
            webhook_id: "w1".to_owned(),
        },
        Provenance::Subthread {
            thread_id: thread_id.clone(),
        },
        Provenance::System,
    ];
    for provenance in provenances {
        let dto = ProvenanceDto::from(&provenance);
        let round_trip = Provenance::try_from(dto.clone()).expect("provenance conversion");
        assert_eq!(round_trip, provenance);
        assert_eq!(ProvenanceDto::from(&round_trip), dto);
    }

    let unknown_source: MessageSourceDto = from_json(json(r#"{"kind":"future_source"}"#));
    assert_eq!(
        MessageSource::try_from(unknown_source),
        Err(ConversionError::UnknownSource)
    );
    let unknown_provenance: ProvenanceDto = from_json(json(r#"{"kind":"future_provenance"}"#));
    assert_eq!(
        Provenance::try_from(unknown_provenance),
        Err(ConversionError::UnknownProvenance)
    );
    assert_eq!(
        MessageSource::try_from(MessageSourceDto::Subthread {
            thread_id: "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d".to_owned()
        }),
        Err(ConversionError::InvalidId {
            field: "source.thread_id"
        })
    );
    assert_eq!(
        Provenance::try_from(ProvenanceDto::Subthread {
            thread_id: "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d".to_owned()
        }),
        Err(ConversionError::InvalidId {
            field: "provenance.thread_id"
        })
    );
}

#[test]
fn bot_and_thread_dto_round_trip_and_validate_ids() {
    let bot_id = BotId::parse(BOT_ID).expect("bot id");
    let thread_id = ThreadId::parse(THREAD_ID).expect("thread id");
    let bot = Bot::new(
        bot_id.clone(),
        Some("assistant".to_owned()),
        Timestamp::from_unix_millis(1),
    );
    let thread = Thread::new(
        thread_id,
        bot_id,
        Some("main".to_owned()),
        Timestamp::from_unix_millis(2),
    );

    let bot_dto = BotDto::from(&bot);
    assert_eq!(Bot::try_from(bot_dto.clone()).expect("bot convert"), bot);
    assert_eq!(BotDto::from(&bot), bot_dto);

    let thread_dto = ThreadDto::from(&thread);
    assert_eq!(
        Thread::try_from(thread_dto.clone()).expect("thread convert"),
        thread
    );
    assert_eq!(ThreadDto::from(&thread), thread_dto);

    let mut bad_bot = bot_dto;
    bad_bot.id = THREAD_ID.to_owned();
    assert_eq!(
        Bot::try_from(bad_bot),
        Err(ConversionError::InvalidId { field: "bot.id" })
    );
    let mut bad_thread = thread_dto;
    bad_thread.bot_id = THREAD_ID.to_owned();
    assert_eq!(
        Thread::try_from(bad_thread),
        Err(ConversionError::InvalidId {
            field: "thread.bot_id"
        })
    );
}

#[test]
fn content_block_dto_conversion_requires_provenance() {
    let block = ContentBlockDto::Text {
        text: "x".to_owned(),
        provenance: None,
    };
    assert_eq!(
        ContentBlock::try_from(block),
        Err(ConversionError::MissingProvenance { block_index: 0 })
    );
    let block = ContentBlock::text("x", Provenance::System);
    let dto = ContentBlockDto::from(&block);
    assert_eq!(ContentBlock::try_from(dto).expect("block convert"), block);
}

#[test]
fn pure_json_parser_handles_escapes_and_rejects_malformed_documents() {
    let value = json(
        r#"{"a":"line\n\"quote\"\\\/\b\f\r\t","emoji":"\uD83D\uDE00","nums":[-0,1.5,2e3,4E-2]}"#,
    );
    assert_eq!(
        value.get("a").and_then(Value::as_str),
        Some("line\n\"quote\"\\/\u{0008}\u{000c}\r\t")
    );
    assert_eq!(
        value.get("emoji").and_then(Value::as_str),
        Some("\u{1f600}")
    );
    assert_eq!(
        value.get("nums").and_then(Value::as_array).map(Vec::len),
        Some(4)
    );
    assert_eq!(
        from_str::<Value>(&value.to_string()).expect("round-trip JSON text"),
        value
    );

    for malformed in [
        "",
        "{",
        "[1,]",
        "{\"a\":1,}",
        "{\"a\" 1}",
        "01",
        ".5",
        "1.",
        "1e",
        "+1",
        "\"unterminated",
        "\"bad\\xescape\"",
        "\"\\uD800\"",
        "{\"a\":1} trailing",
        "true false",
    ] {
        assert!(
            from_str::<Value>(malformed).is_err(),
            "malformed JSON accepted: {malformed:?}"
        );
    }
    let mut deep = "[".repeat(130);
    deep.push_str(&"]".repeat(130));
    assert!(from_str::<Value>(&deep).is_err());
}

#[test]
fn request_ids_echo_arbitrary_json_values_unchanged() {
    let cases = [
        r#""req-1""#,
        "7",
        "18446744073709551615",
        "-9223372036854775808",
        "123456789012345678901234567890.123456789",
        "1.5",
        "-0.25e10",
        "null",
    ];
    for id_json in cases {
        let request_text = format!(r#"{{"jsonrpc":"2.0","id":{id_json},"method":"v0.bot.get"}}"#);
        let request: JsonRpcRequest = from_str(&request_text).expect("arbitrary id decodes");
        let expected_id: Value = from_str(id_json).expect("valid id JSON value");
        let request_json = to_json(&request);
        assert_eq!(
            request_json.get("id"),
            Some(&expected_id),
            "request id changed for {id_json}"
        );
        let response = JsonRpcResponse::success(request.id.clone(), json(r#"{"ok":true}"#));
        let response_json = to_json(&response);
        assert_eq!(
            response_json.get("id"),
            Some(&expected_id),
            "response id changed for {id_json}"
        );
        let response_text = serde_json::to_string(&response).expect("response text");
        let serialized_response: Value = from_str(&response_text).expect("response JSON");
        assert_eq!(
            serialized_response.get("id"),
            Some(&expected_id),
            "response id JSON changed for {id_json}: {response_text}"
        );
        let round_trip: JsonRpcRequest = from_json(request_json);
        assert_eq!(round_trip.id, request.id);
    }

    let null_id: JsonRpcRequest =
        from_str(r#"{"jsonrpc":"2.0","id":null,"method":"v0.bot.get"}"#).expect("null id");
    assert_eq!(null_id.id, RequestId::Null);

    let fractional: JsonRpcRequest =
        from_str(r#"{"jsonrpc":"2.0","id":1.5,"method":"v0.bot.get"}"#).expect("fractional id");
    assert_eq!(
        fractional.id,
        RequestId::Number(Number::from_f64(1.5).expect("finite"))
    );

    let large: JsonRpcRequest =
        from_str(r#"{"jsonrpc":"2.0","id":18446744073709551615,"method":"v0.bot.get"}"#)
            .expect("large id");
    assert_eq!(large.id, RequestId::from(u64::MAX));

    for invalid in [
        r#"{"jsonrpc":"2.0","id":true,"method":"v0.bot.get"}"#,
        r#"{"jsonrpc":"2.0","id":{},"method":"v0.bot.get"}"#,
        r#"{"jsonrpc":"2.0","id":[],"method":"v0.bot.get"}"#,
    ] {
        assert!(
            from_str::<JsonRpcRequest>(invalid).is_err(),
            "invalid request id accepted: {invalid}"
        );
    }
}

#[test]
fn rpc_error_allows_arbitrary_standard_data_and_validates_application_data() {
    let standard_data = [
        json(r#"{"detail":["x",1,{"k":true}],"retryable":"yes"}"#),
        json(r#""plain string""#),
        json(r#"[1,2,3]"#),
        json(r#"42"#),
        json(r#"null"#),
    ];
    for data in standard_data {
        let error = RpcError::with_data(INVALID_PARAMS, "bad params", data.clone());
        assert!(!error.is_application());
        assert_eq!(error.validate(), Ok(()));
        assert_eq!(
            error.application_data(),
            Err(RpcErrorValidationError::NotApplicationError)
        );
        assert_eq!(to_json(&error).get("data"), Some(&data));
        assert_eq!(from_json::<RpcError>(to_json(&error)), error);
    }
    let no_data = RpcError::new(METHOD_NOT_FOUND, "missing");
    assert_eq!(no_data.validate(), Ok(()));
    assert_eq!(from_json::<RpcError>(to_json(&no_data)), no_data);

    let app = RpcError::application(APP_UNAVAILABLE, "later", "model_unavailable", true);
    assert!(app.is_application());
    assert_eq!(app.validate(), Ok(()));
    assert_eq!(
        app.application_data(),
        Ok(ErrorData {
            agos_code: "model_unavailable".to_owned(),
            retryable: true,
        })
    );
    assert_eq!(from_json::<RpcError>(to_json(&app)), app);

    let extra_data = RpcError::with_data(
        APP_FORBIDDEN,
        "no",
        json(r#"{"agos_code":"forbidden","retryable":false,"extra":{"k":1}}"#),
    );
    assert_eq!(extra_data.validate(), Ok(()));
    assert_eq!(
        extra_data.application_data().expect("application data"),
        ErrorData {
            agos_code: "forbidden".to_owned(),
            retryable: false,
        }
    );
    assert_eq!(from_json::<RpcError>(to_json(&extra_data)), extra_data);

    let missing = RpcError::new(APP_NOT_FOUND, "missing");
    assert_eq!(
        missing.validate(),
        Err(RpcErrorValidationError::MissingApplicationData)
    );
    assert_eq!(
        missing.application_data(),
        Err(RpcErrorValidationError::MissingApplicationData)
    );
    assert!(from_str::<RpcError>(r#"{"code":-32001,"message":"missing"}"#).is_err());
    assert!(from_str::<RpcError>(r#"{"code":-32002,"message":"x","data":null}"#).is_err());

    for invalid_data in [
        json(r#""not-an-object""#),
        json(r#"{"agos_code":"x"}"#),
        json(r#"{"retryable":false}"#),
        json(r#"{"agos_code":1,"retryable":false}"#),
        json(r#"{"agos_code":"x","retryable":"false"}"#),
    ] {
        let error = RpcError::with_data(APP_CONFLICT, "bad", invalid_data);
        assert!(matches!(
            error.validate(),
            Err(RpcErrorValidationError::InvalidApplicationData(_))
        ));
        let serialized = to_json(&error);
        assert!(
            from_str::<RpcError>(&serialized.to_string()).is_err(),
            "invalid application error data accepted on decode"
        );
    }
}

#[test]
fn convert_block_propagates_nested_invalid_ids() {
    let bad_provenance_message: MessageDto = from_json(json(
        r#"{
        "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "item_type": null,
        "source": {"kind": "model"},
        "content": [{
            "type": "text",
            "text": "x",
            "provenance": {
                "kind": "subthread",
                "thread_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d"
            }
        }],
        "wake": true,
        "dedup_key": "",
        "created_at": 1
    }"#,
    ));
    assert_eq!(
        Message::try_from(bad_provenance_message),
        Err(ConversionError::InvalidId {
            field: "provenance.thread_id"
        })
    );

    let bad_block = ContentBlockDto::Text {
        text: "x".to_owned(),
        provenance: Some(ProvenanceDto::Subthread {
            thread_id: MESSAGE_ID.to_owned(),
        }),
    };
    assert_eq!(
        ContentBlock::try_from(bad_block),
        Err(ConversionError::InvalidId {
            field: "provenance.thread_id"
        })
    );

    let unknown_provenance_block = ContentBlockDto::Text {
        text: "x".to_owned(),
        provenance: Some(ProvenanceDto::Unknown),
    };
    assert_eq!(
        ContentBlock::try_from(unknown_provenance_block),
        Err(ConversionError::UnknownProvenance)
    );

    let bad_source_message: MessageDto = from_json(json(
        r#"{
        "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "item_type": null,
        "source": {
            "kind": "subthread",
            "thread_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d"
        },
        "content": [{
            "type": "text",
            "text": "x",
            "provenance": {"kind": "system"}
        }],
        "wake": true,
        "dedup_key": "",
        "created_at": 1
    }"#,
    ));
    assert_eq!(
        Message::try_from(bad_source_message),
        Err(ConversionError::InvalidId {
            field: "source.thread_id"
        })
    );
}

#[test]
fn param_conversions_validate_ids_without_defaulting() {
    let bot_id = BotId::parse(BOT_ID).expect("bot id");
    let thread_id = ThreadId::parse(THREAD_ID).expect("thread id");
    let created = Timestamp::from_unix_millis(55);

    let bot = BotCreateParams {
        name: Some("assistant".to_owned()),
        priority: None,
    }
    .into_domain(bot_id.clone(), created);
    assert_eq!(bot.id(), &bot_id);
    assert_eq!(bot.name(), Some("assistant"));
    assert_eq!(bot.created_at(), created);
    let unnamed_bot = BotCreateParams {
        name: None,
        priority: None,
    }
    .into_domain(bot_id.clone(), created);
    assert_eq!(unnamed_bot.name(), None);

    assert_eq!(
        BotGetParams {
            bot_id: BOT_ID.to_owned(),
        }
        .into_domain(),
        Ok(bot_id.clone())
    );
    assert_eq!(
        BotGetParams {
            bot_id: THREAD_ID.to_owned(),
        }
        .into_domain(),
        Err(ConversionError::InvalidId {
            field: "params.bot_id"
        })
    );

    let thread = ThreadCreateParams {
        bot_id: BOT_ID.to_owned(),
        title: Some("main".to_owned()),
    }
    .into_domain(thread_id.clone(), created)
    .expect("thread conversion");
    assert_eq!(thread.id(), &thread_id);
    assert_eq!(thread.bot_id(), &bot_id);
    assert_eq!(thread.title(), Some("main"));
    assert_eq!(thread.created_at(), created);
    assert_eq!(
        ThreadCreateParams {
            bot_id: "not-a-bot-id".to_owned(),
            title: None,
        }
        .into_domain(thread_id.clone(), created),
        Err(ConversionError::InvalidId {
            field: "params.bot_id"
        })
    );

    assert_eq!(
        ThreadGetParams {
            thread_id: THREAD_ID.to_owned(),
        }
        .into_domain(),
        Ok(thread_id.clone())
    );
    assert_eq!(
        ThreadGetParams {
            thread_id: MESSAGE_ID.to_owned(),
        }
        .into_domain(),
        Err(ConversionError::InvalidId {
            field: "params.thread_id"
        })
    );

    assert_eq!(
        ThreadSubscribeParams {
            thread_id: THREAD_ID.to_owned(),
        }
        .into_domain(),
        Ok(thread_id.clone())
    );
    assert_eq!(
        ThreadSubscribeParams {
            thread_id: "bad-thread-id".to_owned(),
        }
        .into_domain(),
        Err(ConversionError::InvalidId {
            field: "params.thread_id"
        })
    );

    let subscription = ThreadSubscribeResult {
        subscription_id: SUBSCRIPTION_ID.to_owned(),
        thread_id: THREAD_ID.to_owned(),
    }
    .into_domain()
    .expect("valid subscription result");
    assert_eq!(
        subscription,
        (
            SubscriptionId::parse(SUBSCRIPTION_ID).expect("domain subscription id"),
            thread_id.clone(),
        )
    );
    assert_eq!(
        ThreadSubscribeResult {
            subscription_id: "sub_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f".to_owned(),
            thread_id: THREAD_ID.to_owned(),
        }
        .into_domain(),
        Err(ConversionError::InvalidId {
            field: "result.subscription_id"
        })
    );
    assert_eq!(
        ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID.to_owned(),
            thread_id: MESSAGE_ID.to_owned(),
        }
        .into_domain(),
        Err(ConversionError::InvalidId {
            field: "result.thread_id"
        })
    );

    let unsubscribe = ThreadUnsubscribeParams {
        subscription_id: SUBSCRIPTION_ID.to_owned(),
    }
    .into_domain()
    .expect("valid unsubscribe");
    assert_eq!(
        unsubscribe,
        SubscriptionId::parse(SUBSCRIPTION_ID).expect("domain subscription id")
    );
    assert_eq!(
        ThreadUnsubscribeParams {
            subscription_id: "sub_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f".to_owned(),
        }
        .into_domain(),
        Err(ConversionError::InvalidId {
            field: "params.subscription_id"
        })
    );
}

#[test]
fn missing_or_null_required_fields_and_spoofing_are_rejected() {
    let base_message = json(
        r#"{
        "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "item_type": null,
        "source": {"kind": "model"},
        "content": [{"type": "text", "text": "x", "provenance": {"kind": "system"}}],
        "wake": true,
        "dedup_key": "k",
        "created_at": 1
    }"#,
    );
    for field in [
        "id",
        "thread_id",
        "source",
        "content",
        "wake",
        "dedup_key",
        "created_at",
    ] {
        let mut missing = base_message.as_object().expect("object").clone();
        missing.remove(field);
        assert!(
            from_value::<MessageDto>(Value::Object(missing)).is_err(),
            "MessageDto accepted missing {field}"
        );
        let mut null = base_message.as_object().expect("object").clone();
        null.insert(field.to_owned(), Value::Null);
        assert!(
            from_value::<MessageDto>(Value::Object(null)).is_err(),
            "MessageDto accepted null {field}"
        );
    }
    assert!(from_str::<ContentBlockDto>(r#"{"type":"text"}"#).is_err());

    let base_bot = json(
        r#"{"id":"bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b","name":"a","status":"active","created_at":1}"#,
    );
    for field in ["id", "status", "created_at"] {
        let mut missing = base_bot.as_object().expect("object").clone();
        missing.remove(field);
        assert!(from_value::<BotDto>(Value::Object(missing)).is_err());
        let mut null = base_bot.as_object().expect("object").clone();
        null.insert(field.to_owned(), Value::Null);
        assert!(from_value::<BotDto>(Value::Object(null)).is_err());
    }
    let mut unnamed_missing = base_bot.as_object().expect("object").clone();
    unnamed_missing.remove("name");
    assert_eq!(
        from_value::<BotDto>(Value::Object(unnamed_missing))
            .expect("optional bot name missing")
            .name,
        None
    );
    let mut unnamed_null = base_bot.as_object().expect("object").clone();
    unnamed_null.insert("name".to_owned(), Value::Null);
    assert_eq!(
        from_value::<BotDto>(Value::Object(unnamed_null))
            .expect("optional bot name null")
            .name,
        None
    );

    let base_thread = json(
        r#"{"id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","bot_id":"bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b","title":"t","status":"active","created_at":1}"#,
    );
    for field in ["id", "bot_id", "status", "created_at"] {
        let mut missing = base_thread.as_object().expect("object").clone();
        missing.remove(field);
        assert!(from_value::<ThreadDto>(Value::Object(missing)).is_err());
        let mut null = base_thread.as_object().expect("object").clone();
        null.insert(field.to_owned(), Value::Null);
        assert!(from_value::<ThreadDto>(Value::Object(null)).is_err());
    }
    let mut no_title = base_thread.as_object().expect("object").clone();
    no_title.remove("title");
    assert_eq!(
        from_value::<ThreadDto>(Value::Object(no_title))
            .expect("optional title")
            .title,
        None
    );

    let base_send = json(
        r#"{
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "content": [{"type": "text", "text": "x"}]
    }"#,
    );
    for field in ["thread_id", "content"] {
        let mut missing = base_send.as_object().expect("object").clone();
        missing.remove(field);
        assert!(from_value::<ThreadSendParams>(Value::Object(missing)).is_err());
        let mut null = base_send.as_object().expect("object").clone();
        null.insert(field.to_owned(), Value::Null);
        assert!(from_value::<ThreadSendParams>(Value::Object(null)).is_err());
    }
    let optional_null: ThreadSendParams = from_value(Value::Object({
        let mut object = base_send.as_object().expect("object").clone();
        object.insert("wake".to_owned(), Value::Null);
        object.insert("dedup_key".to_owned(), Value::Null);
        object
    }))
    .expect("optional fields accept null");
    assert_eq!(optional_null.wake, None);
    assert_eq!(optional_null.dedup_key, None);

    // Client-supplied provenance on any block is rejected as spoofing.
    for provenance in [
        r#"{"kind":"user"}"#,
        r#"{"kind":"model","driver":"mock","model":"script"}"#,
        r#"{"kind":"future_provenance"}"#,
    ] {
        let params: ThreadSendParams = from_json(json(&format!(
            r#"{{
                "thread_id": "{THREAD_ID}",
                "content": [
                    {{"type": "text", "text": "ok"}},
                    {{"type": "text", "text": "spoof", "provenance": {provenance}}}
                ]
            }}"#
        )));
        assert_eq!(
            params.into_domain(
                MessageId::parse(MESSAGE_ID).expect("message id"),
                MessageSource::User,
                Provenance::Client {
                    client_id: "cli".to_owned(),
                },
                Timestamp::from_unix_millis(1),
            ),
            Err(ConversionError::ClientProvenanceForbidden { block_index: 1 })
        );
    }

    // Client-supplied top-level source/provenance fields are ignored; the server
    // stamps the source and block provenance passed to into_domain.
    let spoof_params: ThreadSendParams = from_json(json(&format!(
        r#"{{
            "thread_id": "{THREAD_ID}",
            "content": [{{"type": "text", "text": "hello"}}],
            "source": {{"kind": "model"}},
            "provenance": {{"kind": "model", "driver": "mock", "model": "fake"}}
        }}"#
    )));
    let message = spoof_params
        .into_domain(
            MessageId::parse(MESSAGE_ID).expect("message id"),
            MessageSource::User,
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
            Timestamp::from_unix_millis(2),
        )
        .expect("server stamps source and provenance");
    assert_eq!(message.source(), &MessageSource::User);
    assert_eq!(
        message.content()[0].provenance(),
        &Provenance::Client {
            client_id: "cli".to_owned()
        }
    );

    // Server messages with null or missing block provenance are rejected.
    let null_provenance: MessageDto = from_json(json(
        r#"{
        "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "item_type": null,
        "source": {"kind": "model"},
        "content": [{"type": "text", "text": "x", "provenance": null}],
        "wake": true,
        "dedup_key": "",
        "created_at": 1
    }"#,
    ));
    assert_eq!(
        Message::try_from(null_provenance),
        Err(ConversionError::MissingProvenance { block_index: 0 })
    );

    // Unknown fields on params/results/messages remain additive-compatible.
    let with_unknown: ThreadSendParams = from_json(json(&format!(
        r#"{{
            "thread_id": "{THREAD_ID}",
            "content": [{{"type": "text", "text": "hello"}}],
            "future_field": {{"nested": [1, 2.5, null]}}
        }}"#
    )));
    let message = with_unknown
        .into_domain(
            MessageId::parse(MESSAGE_ID).expect("message id"),
            MessageSource::User,
            Provenance::User,
            Timestamp::from_unix_millis(3),
        )
        .expect("unknown field ignored");
    assert_eq!(message.content()[0].text_content(), Some("hello"));
}

#[test]
fn new_lifecycle_control_and_metrics_methods_round_trip_wire_shapes() {
    // Methods table constants are stable.
    assert_eq!(METHOD_BOT_DELETE, "v0.bot.delete");
    assert_eq!(METHOD_THREAD_TERMINATE, "v0.thread.terminate");
    assert_eq!(METHOD_THREAD_DELETE, "v0.thread.delete");
    assert_eq!(METHOD_THREAD_INTERRUPT, "v0.thread.interrupt");
    assert_eq!(METHOD_THREAD_BACKGROUND, "v0.thread.background");
    assert_eq!(METHOD_THREAD_INBOX, "v0.thread.inbox");
    assert_eq!(METHOD_THREAD_INBOX_CANCEL, "v0.thread.inbox.cancel");
    assert_eq!(METHOD_THREAD_INBOX_STEER, "v0.thread.inbox.steer");
    assert_eq!(METHOD_THREAD_INBOX_QUEUE, "v0.thread.inbox.queue");
    assert_eq!(METHOD_SCHEDULER_METRICS, "v0.scheduler.metrics");

    let bot_id = BotId::parse(BOT_ID).expect("bot id");
    let delete_bot = BotDeleteParams {
        bot_id: BOT_ID.to_owned(),
    };
    assert_eq!(
        to_json(&delete_bot),
        json(r#"{"bot_id":"bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b"}"#)
    );
    assert_eq!(delete_bot.clone().into_domain(), Ok(bot_id));
    assert_eq!(
        BotDeleteParams {
            bot_id: THREAD_ID.to_owned()
        }
        .into_domain(),
        Err(ConversionError::InvalidId {
            field: "params.bot_id"
        })
    );
    assert_eq!(
        to_json(&BotDeleteResult {
            affected_thread_ids: vec![THREAD_ID.to_owned()]
        }),
        json(r#"{"affected_thread_ids":["thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c"]}"#)
    );
    assert_eq!(
        to_json(&BotDeleteResult {
            affected_thread_ids: vec![]
        }),
        json(r#"{"affected_thread_ids":[]}"#)
    );
    let unknown: BotDeleteResult =
        from_json(json(r#"{"affected_thread_ids":[],"future_field":true}"#));
    assert!(unknown.affected_thread_ids.is_empty());

    let thread_id = ThreadId::parse(THREAD_ID).expect("thread id");
    assert_eq!(
        ThreadTerminateParams {
            thread_id: THREAD_ID.to_owned()
        }
        .into_domain(),
        Ok(thread_id.clone())
    );
    assert_eq!(
        ThreadDeleteParams {
            thread_id: BOT_ID.to_owned()
        }
        .into_domain(),
        Err(ConversionError::InvalidId {
            field: "params.thread_id"
        })
    );
    assert_eq!(
        to_json(&ThreadTerminateResult {
            affected_thread_ids: vec![THREAD_ID.to_owned()]
        }),
        json(r#"{"affected_thread_ids":["thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c"]}"#)
    );
    assert_eq!(
        to_json(&ThreadDeleteResult {
            affected_thread_ids: vec![]
        }),
        json(r#"{"affected_thread_ids":[]}"#)
    );

    let interrupt_default: ThreadInterruptParams = from_json(json(
        r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c"}"#,
    ));
    assert!(!interrupt_default.resume());
    assert_eq!(
        to_json(&interrupt_default),
        json(r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c"}"#)
    );
    let interrupt_resume: ThreadInterruptParams = from_json(json(
        r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","resume":true,"future":1}"#,
    ));
    assert!(interrupt_resume.resume());
    assert_eq!(
        interrupt_resume.into_domain(),
        Ok(ThreadId::parse(THREAD_ID).expect("thread id"))
    );
    assert_eq!(
        to_json(&ThreadInterruptResult { interrupted: true }),
        json(r#"{"interrupted":true}"#)
    );
    assert_eq!(
        to_json(&ThreadInterruptResult { interrupted: false }),
        json(r#"{"interrupted":false}"#)
    );

    let background: ThreadBackgroundParams = from_json(json(
        r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","future_field":true}"#,
    ));
    assert_eq!(
        background.into_domain(),
        Ok(ThreadId::parse(THREAD_ID).expect("thread id"))
    );
    assert_eq!(
        to_json(&ThreadBackgroundResult {
            backgrounded_job_ids: vec!["call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d".to_owned()]
        }),
        json(r#"{"backgrounded_job_ids":["call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d"]}"#)
    );

    // Inbox query item shape includes required type/delivery/source/content and
    // tolerates unknown future item types without treating them as user.
    let inbox: ThreadInboxResult = from_json(json(&format!(
        r#"{{
            "items": [
                {{
                    "id": "{MESSAGE_ID}",
                    "thread_id": "{THREAD_ID}",
                    "type": "synthetic",
                    "delivery": "queue",
                    "wake": false,
                    "source": {{"kind": "system"}},
                    "content": [{{"type": "text", "text": "note", "provenance": {{"kind": "system"}}}}],
                    "dedup_key": "k",
                    "created_at": 5,
                    "metadata": {{"n": 1}},
                    "future_field": true
                }},
                {{
                    "id": "{MESSAGE_ID}",
                    "thread_id": "{THREAD_ID}",
                    "type": "future_control",
                    "delivery": "steer",
                    "wake": true,
                    "source": {{"kind": "user"}},
                    "content": [],
                    "dedup_key": "",
                    "created_at": 6
                }}
            ],
            "future_field": true
        }}"#
    )));
    assert_eq!(inbox.items.len(), 2);
    assert_eq!(inbox.items[0].item_type, InboxItemTypeDto::Synthetic);
    assert_eq!(inbox.items[0].delivery, DeliveryModeDto::Queue);
    assert_eq!(inbox.items[0].metadata, Some(json(r#"{"n":1}"#)));
    assert_eq!(
        inbox.items[1].item_type,
        InboxItemTypeDto::Other("future_control".to_owned())
    );
    assert_ne!(inbox.items[1].item_type, InboxItemTypeDto::User);
    let inbox_json = to_json(&inbox);
    assert_eq!(
        inbox_json["items"][0]["type"],
        serde_json::json!("synthetic")
    );
    assert_eq!(
        inbox_json["items"][1]["type"],
        serde_json::json!("future_control")
    );

    for (thread, inbox_id, field) in [
        (THREAD_ID, BOT_ID, "params.inbox_id"),
        (BOT_ID, MESSAGE_ID, "params.thread_id"),
    ] {
        assert_eq!(
            ThreadInboxCancelParams {
                thread_id: thread.to_owned(),
                inbox_id: inbox_id.to_owned(),
            }
            .into_domain(),
            Err(ConversionError::InvalidId { field })
        );
        assert_eq!(
            ThreadInboxSteerParams {
                thread_id: thread.to_owned(),
                inbox_id: inbox_id.to_owned(),
            }
            .into_domain(),
            Err(ConversionError::InvalidId { field })
        );
        assert_eq!(
            ThreadInboxQueueParams {
                thread_id: thread.to_owned(),
                inbox_id: inbox_id.to_owned(),
            }
            .into_domain(),
            Err(ConversionError::InvalidId { field })
        );
    }
    assert_eq!(
        ThreadInboxCancelParams {
            thread_id: THREAD_ID.to_owned(),
            inbox_id: MESSAGE_ID.to_owned(),
        }
        .into_domain(),
        Ok((
            ThreadId::parse(THREAD_ID).expect("thread id"),
            MessageId::parse(MESSAGE_ID).expect("message id")
        ))
    );
    assert_eq!(to_json(&ThreadInboxCancelResult::default()), json(r#"{}"#));
    assert_eq!(to_json(&ThreadInboxSteerResult::default()), json(r#"{}"#));
    assert_eq!(to_json(&ThreadInboxQueueResult::default()), json(r#"{}"#));
    assert_eq!(
        from_json::<ThreadInboxCancelResult>(json(r#"{"future":1}"#)),
        ThreadInboxCancelResult::default()
    );
    let inbox_params: ThreadInboxParams = from_json(json(
        r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","future":1}"#,
    ));
    assert_eq!(
        inbox_params.into_domain(),
        Ok(ThreadId::parse(THREAD_ID).expect("thread id"))
    );

    // Scheduler metrics params/result serialization matches docs fields exactly.
    assert_eq!(to_json(&SchedulerMetricsParams {}), json(r#"{}"#));
    assert_eq!(
        from_json::<SchedulerMetricsParams>(json(r#"{"future":1}"#)),
        SchedulerMetricsParams {}
    );
    let metrics = SchedulerMetricsDto {
        queues: QueueMetricsDto {
            ready: 2,
            queued_for_slot: 1,
            retry_wait: 0,
            waiting_child: 1,
            by_priority: vec![PriorityQueueMetricsDto {
                priority: 0,
                ready: 2,
                queued_for_slot: 1,
                retry_wait: 0,
            }],
        },
        slots: SlotMetricsDto {
            global: SlotLimitMetricsDto { used: 1, limit: 4 },
            pools: vec![PoolSlotMetricsDto {
                name: "mock".to_owned(),
                used: 1,
                limit: 2,
            }],
        },
        threads: ThreadMetricsDto {
            running_model: 1,
            running_tools: 0,
            waiting_child: 1,
            blocked: 3,
        },
        jobs: JobMetricsDto {
            running: 1,
            backgrounded: 2,
        },
        wait_ms: WaitMetricsDto {
            total: 10,
            max: 7,
            current_max: 3,
        },
        cancel_count: 1,
        interrupt_count: 2,
        retry_count: 3,
        admission_rejected: 4,
    };
    assert_eq!(
        to_json(&metrics),
        json(
            r#"{
            "queues": {"ready": 2, "queued_for_slot": 1, "retry_wait": 0, "waiting_child": 1,
                "by_priority": [{"priority": 0, "ready": 2, "queued_for_slot": 1, "retry_wait": 0}]},
            "slots": {"global": {"used": 1, "limit": 4}, "pools": [{"name": "mock", "used": 1, "limit": 2}]},
            "threads": {"running_model": 1, "running_tools": 0, "waiting_child": 1, "blocked": 3},
            "jobs": {"running": 1, "backgrounded": 2},
            "wait_ms": {"total": 10, "max": 7, "current_max": 3},
            "cancel_count": 1, "interrupt_count": 2, "retry_count": 3, "admission_rejected": 4
        }"#
        )
    );
    assert_eq!(from_json::<SchedulerMetricsDto>(to_json(&metrics)), metrics);
}

#[test]
fn status_item_type_metadata_tool_blocks_and_delivery_dtos_are_strict_where_required() {
    // Bot/Thread status is mandatory on wire and round-trips tombstone states.
    let fixture_bot = BotDto {
        id: BOT_ID.to_owned(),
        name: Some("assistant".to_owned()),
        status: BotStatusDto::Active,
        created_at: 1,
    };
    let fixture_thread = ThreadDto {
        id: THREAD_ID.to_owned(),
        bot_id: BOT_ID.to_owned(),
        title: Some("main".to_owned()),
        status: ThreadStatusDto::Active,
        created_at: 2,
    };
    for (status, wire) in [
        (BotStatusDto::Active, "active"),
        (BotStatusDto::Deleted, "deleted"),
    ] {
        let mut value = to_json(&fixture_bot);
        value["status"] = serde_json::json!(wire);
        let decoded: BotDto = from_json(value.clone());
        assert_eq!(decoded.status, status);
        let domain = Bot::try_from(decoded).expect("bot conversion");
        assert_eq!(BotDto::from(&domain).status, status);
        assert_eq!(
            serde_json::to_value(&fixture_bot)
                .expect("json")
                .get("status")
                .and_then(Value::as_str),
            Some("active")
        );
        let mut missing = value.as_object().expect("object").clone();
        missing.remove("status");
        assert!(from_value::<BotDto>(Value::Object(missing)).is_err());
        value["status"] = serde_json::json!("future_status");
        assert!(from_value::<BotDto>(value).is_err());
    }
    for (status, wire) in [
        (ThreadStatusDto::Active, "active"),
        (ThreadStatusDto::Terminated, "terminated"),
        (ThreadStatusDto::Deleted, "deleted"),
    ] {
        let mut value = to_json(&fixture_thread);
        value["status"] = serde_json::json!(wire);
        let decoded: ThreadDto = from_json(value.clone());
        assert_eq!(decoded.status, status);
        let thread = Thread::try_from(decoded).expect("thread conversion");
        assert_eq!(ThreadDto::from(&thread).status, status);
        let mut missing = value.as_object().expect("object").clone();
        missing.remove("status");
        assert!(from_value::<ThreadDto>(Value::Object(missing)).is_err());
        value["status"] = serde_json::json!("future_status");
        assert!(from_value::<ThreadDto>(value).is_err());
    }

    // item_type is required nullable; metadata is optional arbitrary JSON.
    let base = json(
        r#"{
        "id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
        "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
        "item_type": null,
        "source": {"kind": "model"},
        "content": [{"type": "text", "text": "x", "provenance": {"kind": "system"}}],
        "wake": true,
        "dedup_key": "",
        "created_at": 1
    }"#,
    );
    let message: MessageDto = from_json(base.clone());
    assert_eq!(message.item_type, None);
    assert_eq!(message.metadata, None);
    let mut missing_item_type = base.as_object().expect("object").clone();
    missing_item_type.remove("item_type");
    assert!(from_value::<MessageDto>(Value::Object(missing_item_type)).is_err());
    for invalid in [
        serde_json::json!(1),
        serde_json::json!("future_type"),
        serde_json::json!({}),
    ] {
        let mut value = base.as_object().expect("object").clone();
        value.insert("item_type".to_owned(), invalid);
        assert!(from_value::<MessageDto>(Value::Object(value)).is_err());
    }
    for (wire, expected) in [
        ("user", Some(MessageItemTypeDto::User)),
        ("synthetic", Some(MessageItemTypeDto::Synthetic)),
    ] {
        let mut value = base.as_object().expect("object").clone();
        value.insert("item_type".to_owned(), serde_json::json!(wire));
        value.insert(
            "metadata".to_owned(),
            serde_json::json!({"k": [1, true, null]}),
        );
        let decoded: MessageDto = from_value(Value::Object(value)).expect("message");
        assert_eq!(decoded.item_type, expected);
        assert_eq!(
            decoded.metadata,
            Some(serde_json::json!({"k": [1, true, null]}))
        );
        let domain = Message::try_from(decoded.clone()).expect("domain message");
        assert_eq!(MessageDto::from(&domain), decoded);
    }

    // Server tool blocks convert to/from domain and require provenance.
    let call_id = "call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d";
    let provenance = Provenance::Tool {
        name: "lookup".to_owned(),
    };
    let tool_call = ContentBlockDto::ToolCall {
        call_id: call_id.to_owned(),
        name: "lookup".to_owned(),
        input: serde_json::json!({"q": "x"}),
        provenance: Some(ProvenanceDto::Tool {
            name: "lookup".to_owned(),
        }),
    };
    let domain_call = ContentBlock::try_from(tool_call.clone()).expect("tool call conversion");
    assert_eq!(ContentBlockDto::from(&domain_call), tool_call);
    assert_eq!(
        ContentBlock::try_from(ContentBlockDto::ToolCall {
            call_id: call_id.to_owned(),
            name: "lookup".to_owned(),
            input: serde_json::json!({}),
            provenance: None,
        }),
        Err(ConversionError::MissingProvenance { block_index: 0 })
    );
    let tool_result = ContentBlockDto::ToolResult {
        call_id: call_id.to_owned(),
        content: "ok".to_owned(),
        is_error: true,
        provenance: Some(ProvenanceDto::Tool {
            name: "lookup".to_owned(),
        }),
    };
    let domain_result = ContentBlock::try_from(tool_result.clone()).expect("tool result");
    assert_eq!(ContentBlockDto::from(&domain_result), tool_result);
    assert_eq!(domain_result.provenance(), &provenance);

    // Client thread.send rejects tool blocks and accepts delivery mode/default.
    let client_tool = ThreadSendParams {
        thread_id: THREAD_ID.to_owned(),
        content: vec![tool_call],
        delivery: None,
        wake: None,
        dedup_key: None,
    };
    assert_eq!(client_tool.delivery_mode(), DeliveryMode::Steer);
    assert_eq!(
        client_tool.into_domain(
            MessageId::parse(MESSAGE_ID).expect("message id"),
            MessageSource::User,
            Provenance::User,
            Timestamp::from_unix_millis(1),
        ),
        Err(ConversionError::UnsupportedContentBlock { block_index: 0 })
    );
    let queue_send: ThreadSendParams = from_json(json(
        r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","content":[{"type":"text","text":"q"}],"delivery":"queue"}"#,
    ));
    assert_eq!(queue_send.delivery_mode(), DeliveryMode::Queue);
    assert_eq!(
        to_json(&queue_send),
        json(
            r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","content":[{"type":"text","text":"q"}],"delivery":"queue"}"#
        )
    );
    assert!(from_str::<ThreadSendParams>(
        r#"{"thread_id":"thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c","content":[],"delivery":"future"}"#
    )
    .is_err());

    // Bot create validates priority range and applies it to domain conversion.
    assert!(from_str::<BotCreateParams>(r#"{"priority":256}"#).is_err());
    assert!(from_str::<BotCreateParams>(r#"{"priority":-1}"#).is_err());
    assert!(from_str::<BotCreateParams>(r#"{"priority":1.5}"#).is_err());
    let created = BotCreateParams {
        name: Some("hi".to_owned()),
        priority: Some(0),
    }
    .into_domain(
        BotId::parse(BOT_ID).expect("bot id"),
        Timestamp::from_unix_millis(1),
    );
    assert_eq!(created.priority(), 0);
    assert_eq!(
        BotCreateParams {
            name: None,
            priority: None,
        }
        .into_domain(
            BotId::parse(BOT_ID).expect("bot id"),
            Timestamp::from_unix_millis(1),
        )
        .priority(),
        128
    );
    let priority_json = to_json(&BotCreateParams {
        name: Some("hi".to_owned()),
        priority: Some(255),
    });
    assert_eq!(priority_json, json(r#"{"name":"hi","priority":255}"#));
}
