//! NDJSON frame and JSON-RPC 2.0 codec tests.

use agos_protocol::{
    ErrorCode, LineDecoder, MAX_LINE_BYTES, ProtocolError, RequestId, RpcError, RpcMessage,
    RpcNotification, RpcRequest, RpcResponse, RpcResponseBody, encode_json, encode_line,
    message_from_value, parse_line,
};
use serde_json::{Value, json};

fn request(id: i64, method: &str, params: Option<Value>) -> RpcMessage {
    RpcMessage::Request(RpcRequest::new(RequestId::Number(id), method, params))
}

#[test]
fn request_notification_response_error_roundtrip() {
    let messages = vec![
        request(1, "v0.thread.send", Some(json!({"thread_id": "x"}))),
        RpcMessage::Request(RpcRequest::new(
            RequestId::String("req-1".to_owned()),
            "v0.scheduler.metrics",
            None,
        )),
        RpcMessage::Request(RpcRequest::new(
            RequestId::Null,
            "v0.bot.get",
            Some(json!({"bot_id": "b"})),
        )),
        RpcMessage::Notification(RpcNotification::new(
            "v0.thread.event",
            Some(json!({"subscription_id": "s", "thread_id": "t", "event": {"kind": "x"}})),
        )),
        RpcMessage::Response(RpcResponse::from_result(
            RequestId::Number(7),
            json!({"ok": true}),
        )),
        RpcMessage::Response(RpcResponse::from_error(
            RequestId::String("e".to_owned()),
            RpcError::not_found("missing"),
        )),
    ];
    for message in messages {
        let line = encode_line(&message).expect("encode line");
        assert!(line.ends_with('\n'));
        let parsed = parse_line(line.trim_end_matches('\n')).expect("parse line");
        assert_eq!(parsed, message);
        // JSON encoding is deterministic and contains no raw newline.
        let first = encode_json(&message).expect("encode json");
        let second = encode_json(&message).expect("encode json again");
        assert_eq!(first, second);
        assert!(!first.contains('\n'));
        assert_eq!(format!("{first}\n"), line);
    }
}

#[test]
fn notification_has_no_id_and_null_id_request_is_kept() {
    let notification: Value =
        serde_json::from_str(r#"{"jsonrpc":"2.0","method":"v0.scheduler.metrics"}"#).expect("json");
    let parsed = message_from_value(notification).expect("notification");
    assert!(matches!(parsed, RpcMessage::Notification(_)));

    let null_id: Value =
        serde_json::from_str(r#"{"jsonrpc":"2.0","id":null,"method":"v0.scheduler.metrics"}"#)
            .expect("json");
    let parsed = message_from_value(null_id).expect("request with null id");
    match parsed {
        RpcMessage::Request(request) => assert_eq!(request.id, RequestId::Null),
        other => panic!("expected request, got {other:?}"),
    }
}

#[test]
fn request_id_accepts_string_number_null_and_rejects_other_types() {
    for (raw, expected) in [
        (json!(null), RequestId::Null),
        (json!(42), RequestId::Number(42)),
        (json!(-7), RequestId::Number(-7)),
        (json!("abc"), RequestId::String("abc".to_owned())),
    ] {
        let id = RequestId::from_value(raw.clone()).expect("valid id");
        assert_eq!(id, expected);
        let value = serde_json::to_value(&id).expect("serialize");
        assert_eq!(value, raw);
        let decoded: RequestId = serde_json::from_value(value).expect("deserialize");
        assert_eq!(decoded, expected);
    }
    for raw in [json!(true), json!(1.5), json!([1]), json!({"a": 1})] {
        assert!(RequestId::from_value(raw.clone()).is_err());
        let message = json!({"jsonrpc": "2.0", "id": raw, "method": "v0.scheduler.metrics"});
        assert!(matches!(
            message_from_value(message),
            Err(ProtocolError::InvalidRequest { .. })
        ));
    }
}

#[test]
fn response_validation_requires_id_and_exactly_one_body() {
    let no_id = json!({"jsonrpc": "2.0", "result": 1});
    assert!(matches!(
        message_from_value(no_id),
        Err(ProtocolError::InvalidResponse { .. })
    ));
    let both =
        json!({"jsonrpc": "2.0", "id": 1, "result": 1, "error": {"code": -1, "message": "x"}});
    assert!(matches!(
        message_from_value(both),
        Err(ProtocolError::InvalidResponse { .. })
    ));
    let neither = json!({"jsonrpc": "2.0", "id": 1});
    assert!(matches!(
        message_from_value(neither),
        Err(ProtocolError::InvalidRequest { .. })
    ));
    let request_with_result = json!({"jsonrpc": "2.0", "id": 1, "method": "m", "result": 1});
    assert!(matches!(
        message_from_value(request_with_result),
        Err(ProtocolError::InvalidRequest { .. })
    ));
    let error_without_message = json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32603}});
    assert!(matches!(
        message_from_value(error_without_message),
        Err(ProtocolError::InvalidResponse { .. })
    ));
    let error_without_code = json!({"jsonrpc": "2.0", "id": 1, "error": {"message": "x"}});
    assert!(matches!(
        message_from_value(error_without_code),
        Err(ProtocolError::InvalidResponse { .. })
    ));
    let response_with_null_id = json!({"jsonrpc": "2.0", "id": null, "result": null});
    let parsed = message_from_value(response_with_null_id).expect("null id response");
    match parsed {
        RpcMessage::Response(response) => {
            assert_eq!(response.id, RequestId::Null);
            assert_eq!(response.body, RpcResponseBody::Result(Value::Null));
        }
        other => panic!("expected response, got {other:?}"),
    }
}

#[test]
fn invalid_json_and_structural_requests_are_protocol_errors() {
    assert!(matches!(
        parse_line("{not json"),
        Err(ProtocolError::InvalidJson { .. })
    ));
    let cases = [
        json!([]),
        json!("text"),
        json!({"id": 1, "method": "m"}),
        json!({"jsonrpc": "1.0", "id": 1, "method": "m"}),
        json!({"jsonrpc": "2.0", "id": 1, "method": 5}),
        json!({"jsonrpc": "2.0", "id": 1, "method": "m", "params": 5}),
        json!({"jsonrpc": "2.0", "method": "m", "params": "x"}),
    ];
    for case in cases {
        assert!(
            matches!(
                message_from_value(case.clone()),
                Err(ProtocolError::InvalidRequest { .. })
            ),
            "case should fail: {case}"
        );
    }
    // Unknown fields are tolerated for additive evolution.
    let tolerant = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "m",
        "params": {"a": 1},
        "future_field": {"x": [1, 2]}
    });
    let parsed = message_from_value(tolerant).expect("unknown field tolerated");
    assert!(matches!(parsed, RpcMessage::Request(_)));
}

#[test]
fn error_code_table_maps_to_json_rpc_codes_and_retryable() {
    let expected = [
        (ErrorCode::ParseError, -32700, "parse_error", false),
        (ErrorCode::InvalidRequest, -32600, "invalid_request", false),
        (ErrorCode::MethodNotFound, -32601, "method_not_found", false),
        (ErrorCode::InvalidParams, -32602, "invalid_params", false),
        (ErrorCode::Internal, -32603, "internal", false),
        (ErrorCode::NotFound, -32001, "not_found", false),
        (ErrorCode::Conflict, -32002, "conflict", false),
        (ErrorCode::Unsupported, -32003, "unsupported", false),
        (ErrorCode::QuotaExceeded, -32004, "quota_exceeded", true),
    ];
    assert_eq!(ErrorCode::ALL.len(), expected.len());
    for (code, numeric, wire, retryable) in expected {
        assert_eq!(code.json_rpc_code(), numeric);
        assert_eq!(code.wire_name(), wire);
        assert_eq!(code.is_retryable(), retryable);
        assert_eq!(ErrorCode::from_wire_name(wire), Some(code));
        assert_eq!(ErrorCode::from_json_rpc_code(numeric), Some(code));
    }
}

#[test]
fn error_object_shape_is_code_message_optional_data() {
    let error = RpcError::new(ErrorCode::NotFound, "missing thread");
    let value = error.to_value();
    assert_eq!(value["code"], json!(-32001));
    assert_eq!(value["message"], json!("missing thread"));
    assert_eq!(
        value["data"],
        json!({"error_code": "not_found", "retryable": false})
    );
    assert_eq!(error.error_code(), Some(ErrorCode::NotFound));
    assert!(!error.is_retryable());
    let roundtrip: RpcError = serde_json::from_value(value.clone()).expect("roundtrip");
    assert_eq!(roundtrip, error);

    let quota = RpcError::quota_exceeded("too many queued turns");
    assert!(quota.is_retryable());
    assert_eq!(quota.code, -32004);
    assert_eq!(quota.error_code(), Some(ErrorCode::QuotaExceeded));
    assert_eq!(
        quota.data.as_ref().expect("data")["error_code"],
        json!("quota_exceeded")
    );
    assert_eq!(quota.data.as_ref().expect("data")["retryable"], json!(true));

    // data is optional on the wire; unknown fields are tolerated.
    let bare: RpcError = serde_json::from_value(json!({
        "code": -32602,
        "message": "bad params",
        "extra": true
    }))
    .expect("bare error");
    assert_eq!(bare.data, None);
    assert_eq!(bare.error_code(), Some(ErrorCode::InvalidParams));
    assert!(!bare.is_retryable());

    // data from a non-Agos server is preserved and falls back to numeric code.
    let numeric_only: RpcError = serde_json::from_value(json!({
        "code": -32002,
        "message": "conflict",
        "data": {"detail": "x"}
    }))
    .expect("numeric fallback");
    assert_eq!(numeric_only.error_code(), Some(ErrorCode::Conflict));
}

#[test]
fn protocol_errors_map_to_rpc_errors() {
    assert_eq!(
        ProtocolError::InvalidJson {
            message: "bad".to_owned()
        }
        .to_rpc_error()
        .error_code(),
        Some(ErrorCode::ParseError)
    );
    assert_eq!(
        ProtocolError::LineTooLong { limit: 10 }
            .to_rpc_error()
            .error_code(),
        Some(ErrorCode::InvalidRequest)
    );
    assert_eq!(
        ProtocolError::MessageTooLarge { size: 5, limit: 4 }
            .to_rpc_error()
            .error_code(),
        Some(ErrorCode::InvalidRequest)
    );
    assert_eq!(
        ProtocolError::InvalidRequest {
            message: "x".to_owned()
        }
        .to_rpc_error()
        .error_code(),
        Some(ErrorCode::InvalidRequest)
    );
    assert_eq!(
        ProtocolError::Serialization {
            message: "x".to_owned()
        }
        .to_rpc_error()
        .error_code(),
        Some(ErrorCode::ParseError)
    );
}

#[test]
fn line_decoder_handles_partial_frames_and_multiple_frames() {
    let first = request(1, "v0.scheduler.metrics", None);
    let second = RpcMessage::Notification(RpcNotification::new(
        "v0.thread.event",
        Some(json!({"subscription_id": "s", "thread_id": "t", "event": {}})),
    ));
    let third = RpcMessage::Response(RpcResponse::from_result(
        RequestId::Number(1),
        json!({"ok": true}),
    ));
    let wire = format!(
        "{}{}{}",
        encode_line(&first).expect("first"),
        encode_line(&second).expect("second"),
        encode_line(&third).expect("third")
    );
    let bytes = wire.as_bytes();
    let mut decoder = LineDecoder::new();
    // Multiple frames in one chunk.
    let all = decoder.feed(bytes).expect("decode all");
    assert_eq!(all, vec![first.clone(), second.clone(), third.clone()]);
    assert_eq!(decoder.buffered_len(), 0);

    // Byte-by-byte partial frames.
    let mut decoder = LineDecoder::new();
    let mut collected = Vec::new();
    for byte in bytes {
        let mut decoded = decoder.feed(std::slice::from_ref(byte)).expect("feed byte");
        collected.append(&mut decoded);
    }
    assert_eq!(
        collected,
        vec![first.clone(), second.clone(), third.clone()]
    );

    // Split inside a multi-byte UTF-8 character without corrupting the frame.
    let unicode = request(9, "v0.thread.send", Some(json!({"text": "你好世界"})));
    let unicode_wire = encode_line(&unicode).expect("unicode");
    let unicode_bytes = unicode_wire.as_bytes();
    let split = 20.min(unicode_bytes.len());
    let mut decoder = LineDecoder::new();
    let mut decoded = decoder.feed(&unicode_bytes[..split]).expect("prefix");
    decoded.extend(decoder.feed(&unicode_bytes[split..]).expect("suffix"));
    assert_eq!(decoded, vec![unicode]);

    // Decoder state can be cleared and reused.
    let mut decoder = LineDecoder::new();
    assert!(
        decoder
            .feed(b"{\"jsonrpc\":\"2.0\"")
            .expect("partial")
            .is_empty()
    );
    assert!(decoder.buffered_len() > 0);
    decoder.clear();
    assert_eq!(decoder.buffered_len(), 0);
    let decoded = decoder
        .feed(encode_line(&first).expect("line").as_bytes())
        .expect("decode after clear");
    assert_eq!(decoded, vec![first]);
}

#[test]
fn line_decoder_ignores_blank_lines_and_strips_carriage_return() {
    let line = encode_line(&request(1, "v0.scheduler.metrics", None)).expect("line");
    let wire = format!("\n   \n{}\r\n\r\n", line.trim_end_matches('\n'));
    let mut decoder = LineDecoder::new();
    let decoded = decoder.feed(wire.as_bytes()).expect("decode");
    assert_eq!(decoded, vec![request(1, "v0.scheduler.metrics", None)]);
}

#[test]
fn line_decoder_rejects_invalid_json_and_invalid_utf8() {
    let mut decoder = LineDecoder::new();
    assert!(matches!(
        decoder.feed(b"{broken\n"),
        Err(ProtocolError::InvalidJson { .. })
    ));
    let mut decoder = LineDecoder::new();
    assert!(matches!(
        decoder.feed(&[0xff, 0xfe, b'\n']),
        Err(ProtocolError::InvalidUtf8)
    ));
}

#[test]
fn one_mib_line_limit_boundary_and_errors() {
    let bot_id = "bot_018bcfe5-6800-7000-8000-000000000000";
    let prefix = format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"v0.bot.get\",\"params\":{{\"bot_id\":\"{bot_id}\",\"pad\":\""
    );
    let suffix = "\"}}";
    let pad_len = MAX_LINE_BYTES - prefix.len() - suffix.len();
    let exact_line = format!("{prefix}{}{suffix}", "x".repeat(pad_len));
    assert_eq!(exact_line.len(), MAX_LINE_BYTES);
    // Exactly 1MiB including newline is accepted.
    let mut wire = exact_line.clone();
    wire.push('\n');
    let mut decoder = LineDecoder::new();
    let decoded = decoder.feed(wire.as_bytes()).expect("exact limit accepted");
    assert_eq!(decoded.len(), 1);

    // 1MiB + 1 byte line is rejected both with and without a newline in chunks.
    let too_long = format!("{prefix}{}{suffix}", "x".repeat(pad_len + 1));
    assert_eq!(too_long.len(), MAX_LINE_BYTES + 1);
    let mut decoder = LineDecoder::new();
    assert_eq!(
        decoder.feed(too_long.as_bytes()),
        Err(ProtocolError::LineTooLong {
            limit: MAX_LINE_BYTES
        })
    );
    // Decoder skips the remainder of the overlong line and recovers at newline.
    assert!(decoder.feed(b"tail\n").expect("skip tail").is_empty());
    let recovered = decoder
        .feed(
            encode_line(&request(2, "v0.scheduler.metrics", None))
                .expect("line")
                .as_bytes(),
        )
        .expect("recovered");
    assert_eq!(recovered, vec![request(2, "v0.scheduler.metrics", None)]);

    let mut wire = too_long.clone();
    wire.push('\n');
    let mut decoder = LineDecoder::new();
    assert_eq!(
        decoder.feed(wire.as_bytes()),
        Err(ProtocolError::LineTooLong {
            limit: MAX_LINE_BYTES
        })
    );

    // Encoder enforces the same limit on the JSON payload.
    let base_params = json!({"bot_id": bot_id, "pad": ""});
    let base = request(1, "v0.bot.get", Some(base_params.clone()));
    let base_len = encode_json(&base).expect("base").len();
    let max_pad = MAX_LINE_BYTES - base_len;
    let exact = request(
        1,
        "v0.bot.get",
        Some(json!({"bot_id": bot_id, "pad": "x".repeat(max_pad)})),
    );
    let encoded = encode_json(&exact).expect("exact encode accepted");
    assert_eq!(encoded.len(), MAX_LINE_BYTES);
    let line = encode_line(&exact).expect("exact line");
    assert_eq!(line.len(), MAX_LINE_BYTES + 1);
    let too_large = request(
        1,
        "v0.bot.get",
        Some(json!({"bot_id": bot_id, "pad": "x".repeat(max_pad + 1)})),
    );
    assert_eq!(
        encode_json(&too_large),
        Err(ProtocolError::MessageTooLarge {
            size: MAX_LINE_BYTES + 1,
            limit: MAX_LINE_BYTES,
        })
    );
}

#[test]
fn typed_params_and_ok_response_helpers_serialize_deterministically() {
    let params = json!({"thread_id": "t", "delivery": "queue"});
    let built = RpcRequest::with_params(RequestId::Number(3), "m", &params).expect("params");
    assert_eq!(built.params, Some(params));
    let response = RpcResponse::ok(RequestId::Number(3), &json!({"thread": "x"})).expect("ok");
    let value = response.to_value();
    assert_eq!(value["result"], json!({"thread": "x"}));
    assert_eq!(value["jsonrpc"], json!("2.0"));
}
