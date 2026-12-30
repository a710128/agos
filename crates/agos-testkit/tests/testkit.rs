//! Tests for the shared agos-testkit helpers and fixtures.
//!
//! Spec: docs/architecture/repository.md, docs/architecture/protocol.md,
//! docs/architecture/models.md

use agos_protocol::{
    BlockTypeDto, BotGetResult, ContentBlockDto, FinishReason, JsonRpcMessage, JsonRpcRequest,
    JsonRpcResponse, METHOD_BOT_GET, METHOD_THREAD_EVENT, MessageDto, MessageSourceDto, RequestId,
    ThreadEventDto, ThreadEventParams, TurnFailedErrorDto, decode_message, encode_line,
};
use agos_testkit::{
    BOT_ID, ChildGuard, MockScript, MockStep, MockToolCallDelta, REPLY_MESSAGE_ID, SUBSCRIPTION_ID,
    THREAD_ID, THREAD_ID_2, TURN_ID, TempDir, bot_create_params, bot_create_result, bot_dto,
    bot_get_params, bot_get_result, content_text, content_text_with_provenance, message_dto,
    mock_error_script, mock_response_script, thread_2_dto, thread_create_params,
    thread_create_result, thread_dto, thread_get_params, thread_get_result, thread_send_params,
    thread_send_result, thread_subscribe_result, turn_block_started_params, turn_failed_params,
    turn_started_params, turn_text_delta_params, wait_for_socket, wait_until, write_file,
};
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

fn panic_text(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
        })
        .unwrap_or_default()
}

#[test]
fn inv_repo_8_testkit_manifest_stays_minimal() {
    // INV-REPO-8: agos-testkit runtime dependencies are only agos-protocol and serde_json.
    let manifest = include_str!("../Cargo.toml");
    let dependencies = manifest
        .split("[dependencies]")
        .nth(1)
        .unwrap_or("")
        .split('[')
        .next()
        .unwrap_or("");
    let names = dependencies
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| line.split(['=', ' ']).next().unwrap_or(line))
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["agos-protocol", "serde_json"]);
    assert!(!dependencies.contains("agos-testkit"));
    assert!(
        !manifest.contains("[build-dependencies]"),
        "agos-testkit must not declare build dependencies"
    );
}

#[test]
fn temp_dir_is_private_short_unique_and_cleaned_on_drop() {
    let dir = TempDir::new();
    let path = dir.path().to_path_buf();
    assert!(path.is_dir());
    let mode = fs::metadata(&path)
        .expect("temp dir metadata")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o700);
    let name = path
        .file_name()
        .expect("temp dir name")
        .to_string_lossy()
        .into_owned();
    assert!(name.starts_with("agt-"), "unexpected name {name}");
    assert!(
        path.as_os_str().len() < 60,
        "temp path too long for UDS: {}",
        path.display()
    );

    let file = dir.join("nested/file.txt");
    write_file(&file, "hello");
    assert_eq!(fs::read_to_string(&file).expect("read file"), "hello");

    let home = dir.home();
    assert!(home.is_dir());
    assert!(home.starts_with(&path));
    let home_mode = fs::metadata(&home)
        .expect("home metadata")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(home_mode, 0o700);

    let other = TempDir::new();
    assert_ne!(dir.path(), other.path());

    drop(dir);
    assert!(
        !path.exists(),
        "TempDir drop must remove {}",
        path.display()
    );
}

#[test]
fn wait_until_succeeds_and_times_out_with_description() {
    let start = Instant::now();
    let mut ready = false;
    wait_until(Duration::from_secs(1), "ready flag", || {
        if start.elapsed() >= Duration::from_millis(15) {
            ready = true;
        }
        ready
    });
    assert!(ready);

    let panic = catch_unwind(AssertUnwindSafe(|| {
        wait_until(Duration::from_millis(20), "never ready", || false);
    }))
    .expect_err("timeout must panic");
    let message = panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
        .unwrap_or_default();
    assert!(message.contains("timed out after"), "panic: {message}");
    assert!(message.contains("never ready"), "panic: {message}");
}

#[test]
fn wait_for_socket_accepts_bound_socket_and_times_out_on_missing_path() {
    let dir = TempDir::new();
    let socket_path = dir.join("s.sock");
    let listener = UnixListener::bind(&socket_path).expect("bind listener");
    wait_for_socket(&socket_path, Duration::from_secs(1));
    assert!(
        fs::symlink_metadata(&socket_path)
            .expect("socket metadata")
            .file_type()
            .is_socket()
    );
    drop(listener);
    let _ = fs::remove_file(&socket_path);

    let missing = dir.join("missing.sock");
    let panic = catch_unwind(AssertUnwindSafe(|| {
        wait_for_socket(&missing, Duration::from_millis(20));
    }))
    .expect_err("missing socket must time out");
    let message = panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
        .unwrap_or_default();
    assert!(message.contains("socket at"), "panic: {message}");
    assert!(message.contains("missing.sock"), "panic: {message}");
}

#[test]
fn mock_script_builder_matches_models_contract_shape() {
    let script = MockScript::named("example-script")
        .with_step(
            MockStep::response(["hello", " world"], FinishReason::Stop)
                .with_expect_subset(json!({"messages": [{"content": [{"text": "hello"}]}]}))
                .with_usage(json!({"input_tokens": 3, "output_tokens": 2})),
        )
        .with_step(
            MockStep::response(["tool"], FinishReason::ToolCalls)
                .with_reasoning_deltas(["think"])
                .with_tool_call_delta(
                    MockToolCallDelta::new(0)
                        .with_call_id("call_1")
                        .with_name("lookup")
                        .with_arguments_delta("{}"),
                ),
        )
        .with_step(MockStep::error("model_unavailable", "boom", true));
    assert_eq!(script.steps().len(), 3);
    assert_eq!(
        script.to_value(),
        json!({
            "name": "example-script",
            "steps": [
                {
                    "expect": {"subset": {"messages": [{"content": [{"text": "hello"}]}]}},
                    "text_chunks": ["hello", " world"],
                    "finish_reason": "stop",
                    "usage": {"input_tokens": 3, "output_tokens": 2}
                },
                {
                    "text_chunks": ["tool"],
                    "finish_reason": "tool_calls",
                    "reasoning_deltas": ["think"],
                    "tool_call_deltas": [
                        {
                            "index": 0,
                            "call_id": "call_1",
                            "name": "lookup",
                            "arguments_delta": "{}"
                        }
                    ]
                },
                {
                    "error": {
                        "agos_code": "model_unavailable",
                        "message": "boom",
                        "retryable": true
                    }
                }
            ]
        })
    );
    let parsed: Value =
        serde_json::from_str(&script.to_json_string()).expect("script string is valid JSON");
    assert_eq!(parsed, script.to_value());
}

#[test]
fn mock_script_convenience_helpers_emit_single_step_scripts() {
    let response: Value =
        serde_json::from_str(&mock_response_script("s", &["a", "b"])).expect("response JSON");
    assert_eq!(
        response,
        json!({
            "name": "s",
            "steps": [{"text_chunks": ["a", "b"], "finish_reason": "stop"}]
        })
    );
    let error: Value =
        serde_json::from_str(&mock_error_script("code", "msg", false)).expect("error JSON");
    assert_eq!(
        error,
        json!({
            "name": "error-script",
            "steps": [{"error": {"agos_code": "code", "message": "msg", "retryable": false}}]
        })
    );
    let built = MockScript::new()
        .with_response(["ok"])
        .with_error("code", "msg", true)
        .with_step(
            MockStep::response(["x"], FinishReason::Stop).with_expect_fingerprint("fingerprint-1"),
        );
    assert_eq!(
        built.to_value(),
        json!({
            "steps": [
                {"text_chunks": ["ok"], "finish_reason": "stop"},
                {"error": {"agos_code": "code", "message": "msg", "retryable": true}},
                {
                    "expect": {"fingerprint": "fingerprint-1"},
                    "text_chunks": ["x"],
                    "finish_reason": "stop"
                }
            ]
        })
    );
    let all_reasons = [
        (FinishReason::Stop, "stop"),
        (FinishReason::Length, "length"),
        (FinishReason::ToolCalls, "tool_calls"),
        (FinishReason::ContentFilter, "content_filter"),
        (FinishReason::Error, "error"),
        (FinishReason::Unknown, "unknown"),
    ];
    for (reason, wire) in all_reasons {
        let step = MockStep::response(["x"], reason);
        assert_eq!(step.to_value()["finish_reason"], json!(wire));
    }
}

#[test]
fn protocol_fixtures_round_trip_through_wire_json() {
    let bot = bot_dto();
    assert_eq!(
        serde_json::to_value(&bot).expect("bot JSON"),
        json!({"id": BOT_ID, "name": "assistant", "status": "active", "created_at": 1_700_000_000_000_u64})
    );
    let bot_round: agos_protocol::BotDto =
        serde_json::from_value(serde_json::to_value(&bot).expect("bot JSON")).expect("bot decode");
    assert_eq!(bot_round, bot);
    assert_eq!(bot_create_result().bot, bot_dto());
    assert_eq!(bot_get_result().bot, bot_dto());
    assert_eq!(bot_create_params().name.as_deref(), Some("assistant"));
    assert_eq!(bot_get_params().bot_id, BOT_ID);

    let thread = thread_dto();
    assert_eq!(thread_2_dto().id, THREAD_ID_2);
    assert_eq!(
        serde_json::to_value(&thread).expect("thread JSON"),
        json!({
            "id": THREAD_ID,
            "bot_id": BOT_ID,
            "title": "main",
            "status": "active",
            "created_at": 1_700_000_000_001_u64
        })
    );
    assert_eq!(thread_create_result().thread, thread_dto());
    assert_eq!(thread_create_params().bot_id, BOT_ID);
    assert_eq!(thread_get_params().thread_id, THREAD_ID);
    assert_eq!(thread_get_result().messages, vec![message_dto()]);
    assert_eq!(
        thread_create_result().thread,
        serde_json::from_value(serde_json::to_value(thread_dto()).expect("thread JSON"))
            .expect("thread decode")
    );

    let message = message_dto();
    let message_value = serde_json::to_value(&message).expect("message JSON");
    assert_eq!(message_value["source"], json!({"kind": "model"}));
    assert_eq!(message_value["content"][0]["type"], json!("text"));
    assert_eq!(
        message_value["content"][0]["provenance"],
        json!({"kind": "model", "driver": "mock", "model": "script-1"})
    );
    let message_round: MessageDto = serde_json::from_value(message_value).expect("message decode");
    assert_eq!(message_round, message);
    assert_eq!(message.source, MessageSourceDto::Model);
    assert_eq!(
        content_text("hi"),
        ContentBlockDto::Text {
            text: "hi".to_owned(),
            provenance: None
        }
    );
    assert_eq!(
        serde_json::to_value(content_text("hi")).expect("client block JSON"),
        json!({"type": "text", "text": "hi"})
    );
    assert_eq!(
        content_text_with_provenance(
            "ok",
            agos_protocol::ProvenanceDto::Client {
                client_id: "cli".to_owned()
            }
        ),
        ContentBlockDto::Text {
            text: "ok".to_owned(),
            provenance: Some(agos_protocol::ProvenanceDto::Client {
                client_id: "cli".to_owned()
            })
        }
    );

    let params = thread_send_params(THREAD_ID, "hello", Some(false), Some("k1"));
    assert_eq!(params.thread_id, THREAD_ID);
    assert_eq!(params.wake, Some(false));
    assert_eq!(params.dedup_key.as_deref(), Some("k1"));
    assert_eq!(params.content, vec![content_text("hello")]);
    assert_eq!(thread_send_result().message, message_dto());
    let subscribe_result = thread_subscribe_result(SUBSCRIPTION_ID, THREAD_ID);
    assert_eq!(subscribe_result.subscription_id, SUBSCRIPTION_ID);
    assert_eq!(subscribe_result.thread_id, THREAD_ID);
    let subscribe_value = serde_json::to_value(&subscribe_result).expect("subscribe JSON");
    assert!(subscribe_value.get("cursor").is_none());

    let started = turn_started_params(SUBSCRIPTION_ID, THREAD_ID);
    let started_value = serde_json::to_value(&started).expect("event JSON");
    assert_eq!(started_value["event"]["type"], json!("turn.started"));
    let started_round: ThreadEventParams =
        serde_json::from_value(started_value).expect("event decode");
    assert_eq!(started_round, started);
    let notification = started.clone().into_notification().expect("notification");
    assert_eq!(notification.method, METHOD_THREAD_EVENT);

    let block = turn_block_started_params(SUBSCRIPTION_ID, THREAD_ID, TURN_ID, REPLY_MESSAGE_ID, 0);
    assert_eq!(
        block.event,
        ThreadEventDto::TurnBlockStarted {
            turn_id: TURN_ID.to_owned(),
            reply_message_id: REPLY_MESSAGE_ID.to_owned(),
            block_index: 0,
            block_type: BlockTypeDto::Text,
        }
    );
    let delta = turn_text_delta_params(
        SUBSCRIPTION_ID,
        THREAD_ID,
        TURN_ID,
        REPLY_MESSAGE_ID,
        0,
        "hello",
    );
    assert!(matches!(delta.event, ThreadEventDto::TurnTextDelta { .. }));
    let failed = turn_failed_params(
        SUBSCRIPTION_ID,
        THREAD_ID,
        TURN_ID,
        TurnFailedErrorDto {
            agos_code: "model_unavailable".to_owned(),
            message: "boom".to_owned(),
            retryable: true,
        },
    );
    assert!(matches!(failed.event, ThreadEventDto::TurnFailed { .. }));

    let raw = ThreadEventParams {
        subscription_id: SUBSCRIPTION_ID.to_owned(),
        thread_id: THREAD_ID.to_owned(),
        event: ThreadEventDto::Raw(json!({
            "type": "inbox.delivered",
            "inbox_id": REPLY_MESSAGE_ID,
            "item_type": "user",
        })),
    };
    let raw_round: ThreadEventParams =
        serde_json::from_value(serde_json::to_value(&raw).expect("raw JSON")).expect("raw decode");
    assert_eq!(raw_round, raw);
    assert_eq!(raw_round.event.event_type(), "inbox.delivered");
}

#[test]
fn fake_uds_server_serves_responses_notifications_and_raw_lines() {
    let dir = TempDir::new();
    let socket_path = dir.join("s.sock");
    let server = agos_testkit::FakeUdsServer::start_at(&socket_path, 1, |mut peer, index| {
        assert_eq!(index, 0);
        let request = peer.read_request();
        assert_eq!(request.method, METHOD_BOT_GET);
        let params: agos_protocol::BotGetParams = request.params_as().expect("bot.get params");
        assert_eq!(params.bot_id, BOT_ID);
        let result: BotGetResult = bot_get_result();
        let response =
            JsonRpcResponse::success_typed(request.id.clone(), &result).expect("response");
        peer.write_response(&response);
        let notification = turn_started_params(SUBSCRIPTION_ID, THREAD_ID)
            .into_notification()
            .expect("notification");
        peer.write_notification(&notification);
        peer.write_raw(b"{\"raw\":true}\n").expect("raw write");
        peer.wait_for_eof();
    });
    wait_for_socket(server.path(), Duration::from_secs(1));

    let stream = UnixStream::connect(server.path()).expect("connect fake server");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("read timeout");
    let request =
        JsonRpcRequest::with_params(RequestId::from(1_u64), METHOD_BOT_GET, &bot_get_params())
            .expect("request");
    let mut writer = stream.try_clone().expect("clone stream");
    writer
        .write_all(&encode_line(&request).expect("encode request"))
        .expect("write request");
    writer.flush().expect("flush request");

    let mut reader = BufReader::new(stream);
    let mut response_line = String::new();
    reader.read_line(&mut response_line).expect("read response");
    let response_message: JsonRpcMessage =
        decode_message(response_line.trim_end_matches('\n').as_bytes()).expect("decode response");
    match response_message {
        JsonRpcMessage::Response(response) => {
            assert_eq!(response.id(), &RequestId::from(1_u64));
            let result: BotGetResult = response.result_as().expect("typed result");
            assert_eq!(result, bot_get_result());
        }
        other => panic!("expected response, got {other:?}"),
    }

    let mut notification_line = String::new();
    reader
        .read_line(&mut notification_line)
        .expect("read notification");
    let notification_message: JsonRpcMessage =
        decode_message(notification_line.trim_end_matches('\n').as_bytes())
            .expect("decode notification");
    match notification_message {
        JsonRpcMessage::Notification(notification) => {
            assert_eq!(notification.method, METHOD_THREAD_EVENT);
            let params: ThreadEventParams = notification.params_as().expect("event params");
            assert_eq!(params.subscription_id, SUBSCRIPTION_ID);
            assert_eq!(params.thread_id, THREAD_ID);
        }
        other => panic!("expected notification, got {other:?}"),
    }

    let mut raw = String::new();
    reader.read_line(&mut raw).expect("read raw line");
    assert_eq!(raw, "{\"raw\":true}\n");

    drop(reader);
    drop(writer);
    server.finish();
}

#[test]
fn fake_uds_server_handles_concurrent_connections() {
    let dir = TempDir::new();
    let socket_path = dir.join("multi.sock");
    let server = agos_testkit::FakeUdsServer::start_at(&socket_path, 2, |mut peer, _| {
        let request = peer.read_request();
        let response = JsonRpcResponse::success_typed(request.id.clone(), &bot_get_result())
            .expect("response");
        peer.write_response(&response);
        peer.wait_for_eof();
    });

    let mut first = UnixStream::connect(server.path()).expect("connect first");
    let mut second = UnixStream::connect(server.path()).expect("connect second");
    for (stream, id) in [(&mut first, 1_u64), (&mut second, 2_u64)] {
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("read timeout");
        let request = JsonRpcRequest::new(
            RequestId::from(id),
            METHOD_BOT_GET,
            Some(serde_json::to_value(bot_get_params()).expect("params JSON")),
        );
        stream
            .write_all(&encode_line(&request).expect("encode"))
            .expect("write");
        stream.flush().expect("flush");
    }

    for (stream, id) in [(&mut first, 1_u64), (&mut second, 2_u64)] {
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).expect("read response");
        let message = decode_message(line.trim_end_matches('\n').as_bytes()).expect("decode");
        match message {
            JsonRpcMessage::Response(response) => {
                assert_eq!(response.id(), &RequestId::from(id));
                let result: BotGetResult = response.result_as().expect("result");
                assert_eq!(result, bot_get_result());
            }
            other => panic!("expected response, got {other:?}"),
        }
    }
    drop(first);
    drop(second);
    server.finish();
}

#[test]
fn fake_uds_server_releases_connection_when_handler_returns_while_alive() {
    let dir = TempDir::new();
    let socket_path = dir.join("eof.sock");
    let server = agos_testkit::FakeUdsServer::start_at(&socket_path, 1, |mut peer, _| {
        let request = peer.read_request();
        let response = JsonRpcResponse::success_typed(request.id.clone(), &bot_get_result())
            .expect("response");
        peer.write_response(&response);
        // Return without waiting for client EOF.
    });
    let stream = UnixStream::connect(server.path()).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("read timeout");
    let request =
        JsonRpcRequest::with_params(RequestId::from(1_u64), METHOD_BOT_GET, &bot_get_params())
            .expect("request");
    let mut writer = stream.try_clone().expect("clone stream");
    writer
        .write_all(&encode_line(&request).expect("encode"))
        .expect("write request");
    writer.flush().expect("flush request");
    let mut reader = BufReader::new(stream);
    let mut response_line = String::new();
    reader.read_line(&mut response_line).expect("read response");
    let decoded =
        decode_message(response_line.trim_end_matches('\n').as_bytes()).expect("decode response");
    assert!(matches!(decoded, JsonRpcMessage::Response(_)));

    let started = Instant::now();
    let mut extra = String::new();
    let read = reader
        .read_line(&mut extra)
        .expect("read EOF after handler");
    assert_eq!(read, 0, "expected EOF after handler returns, got {extra:?}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "EOF delayed while server still alive: {:?}",
        started.elapsed()
    );
    drop(writer);
    drop(reader);
    server.finish();
}

#[test]
fn fake_peer_reads_raw_client_bytes_and_detects_eof() {
    let dir = TempDir::new();
    let socket_path = dir.join("raw.sock");
    let server = agos_testkit::FakeUdsServer::start_at(&socket_path, 1, |mut peer, _| {
        let mut bytes = [0_u8; 5];
        peer.stream_mut()
            .read_exact(&mut bytes)
            .expect("read raw bytes");
        assert_eq!(&bytes, b"ping\n");
        peer.try_write_raw(b"pong\n");
        peer.wait_for_eof_timeout(Duration::from_secs(2));
    });

    let mut stream = UnixStream::connect(server.path()).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("read timeout");
    stream.write_all(b"ping\n").expect("write ping");
    stream.flush().expect("flush ping");
    let mut buffer = [0_u8; 5];
    stream.read_exact(&mut buffer).expect("read pong");
    assert_eq!(&buffer, b"pong\n");
    drop(stream);
    server.finish();
}

#[test]
fn fake_peer_handles_partial_lines_and_multiple_lines_per_read() {
    let (server_stream, mut client_stream) = UnixStream::pair().expect("socket pair");
    let mut peer = agos_testkit::FakePeer::new(server_stream);
    let first =
        JsonRpcRequest::with_params(RequestId::from(1_u64), METHOD_BOT_GET, &bot_get_params())
            .expect("first request");
    let second =
        JsonRpcRequest::with_params(RequestId::from(2_u64), METHOD_BOT_GET, &bot_get_params())
            .expect("second request");
    let first_line = encode_line(&first).expect("encode first");
    let second_line = encode_line(&second).expect("encode second");
    let writer = thread::spawn(move || {
        let split = first_line.len() / 2;
        client_stream
            .write_all(&first_line[..split])
            .expect("write partial line");
        client_stream.flush().expect("flush partial line");
        thread::sleep(Duration::from_millis(20));
        let mut rest = first_line[split..].to_vec();
        rest.extend_from_slice(&second_line);
        client_stream
            .write_all(&rest)
            .expect("write rest and second line");
        client_stream.flush().expect("flush rest");
    });
    let got_first = peer.read_request();
    let got_second = peer.read_request();
    writer.join().expect("writer thread");
    assert_eq!(got_first, first);
    assert_eq!(got_second, second);
}

#[test]
fn fake_uds_server_finish_propagates_handler_panic() {
    let dir = TempDir::new();
    let socket_path = dir.join("panic.sock");
    let server = agos_testkit::FakeUdsServer::start_at(&socket_path, 1, |_peer, _| {
        panic!("scripted handler failure");
    });
    let _client = UnixStream::connect(server.path()).expect("connect");
    let result = catch_unwind(AssertUnwindSafe(|| {
        server.finish();
    }));
    let panic = result.expect_err("finish must propagate handler panic");
    let message = panic_text(panic.as_ref());
    assert!(
        message.contains("scripted handler failure"),
        "panic: {message}"
    );
}

#[test]
fn fake_uds_server_drop_without_finish_cleans_socket_and_unblocks_handler() {
    let dir = TempDir::new();
    let socket_path = dir.join("drop.sock");
    let started = Arc::new(AtomicBool::new(false));
    let finished = Arc::new(AtomicBool::new(false));
    let started_handler = Arc::clone(&started);
    let finished_handler = Arc::clone(&finished);
    let mut client;
    {
        let server = agos_testkit::FakeUdsServer::start_at(&socket_path, 1, move |mut peer, _| {
            started_handler.store(true, Ordering::SeqCst);
            let mut buffer = [0_u8; 8];
            let _ = peer.stream_mut().read(&mut buffer);
            finished_handler.store(true, Ordering::SeqCst);
        });
        client = UnixStream::connect(server.path()).expect("connect");
        client
            .set_read_timeout(Some(Duration::from_secs(1)))
            .expect("client read timeout");
        wait_until(Duration::from_secs(1), "handler started", || {
            started.load(Ordering::SeqCst)
        });
    }
    assert!(
        !socket_path.exists(),
        "drop without finish must remove socket"
    );
    wait_until(
        Duration::from_secs(1),
        "handler unblocked after drop",
        || finished.load(Ordering::SeqCst),
    );
    let mut eof = [0_u8; 1];
    assert_eq!(client.read(&mut eof).expect("client sees EOF"), 0);
    drop(client);

    let idle_socket = dir.join("idle.sock");
    let started_at = Instant::now();
    {
        let server = agos_testkit::FakeUdsServer::start_at(&idle_socket, 1, |_, _| {});
        assert!(server.path().exists());
    }
    assert!(!idle_socket.exists(), "idle drop must remove socket");
    assert!(
        started_at.elapsed() < Duration::from_secs(1),
        "drop without finish must stop acceptor promptly, took {:?}",
        started_at.elapsed()
    );
}

#[test]
fn child_guard_collects_output_and_cleans_up_children() {
    let mut output_command = Command::new("sh");
    output_command.args(["-c", "printf out; printf err >&2"]);
    let output = ChildGuard::spawn_piped(output_command)
        .expect("spawn output child")
        .wait_with_output()
        .expect("wait output child");
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(output.stdout, b"out");
    assert_eq!(output.stderr, b"err");

    let mut kill_command = Command::new("sleep");
    kill_command.arg("30");
    let mut killed = ChildGuard::spawn(kill_command).expect("spawn sleep for kill");
    killed.kill().expect("kill sleeper");
    let status = killed.wait().expect("reap killed sleeper");
    assert!(!status.success());

    let mut drop_command = Command::new("sleep");
    drop_command.arg("30");
    let dropped = ChildGuard::spawn(drop_command).expect("spawn sleep for drop");
    let pid = dropped.id();
    drop(dropped);
    let status = Command::new("kill")
        .args(["-0", &pid.to_string()])
        .output()
        .expect("run kill -0");
    assert!(
        !status.status.success(),
        "ChildGuard drop must kill and reap child {pid}"
    );
}
