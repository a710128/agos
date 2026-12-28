//! Integration tests for the UDS protocol client against a local fake server.
//!
//! Spec: docs/architecture/protocol.md, docs/architecture/kernel.md

use agos_client::{
    APP_NOT_FOUND, APP_UNAVAILABLE, BotCreateParams, BotCreateResult, BotDto, BotGetParams,
    BotGetResult, Client, ClientConfig, ClientError, CodecError, ContentBlockDto,
    DEFAULT_REQUEST_TIMEOUT, INVALID_PARAMS, JsonRpcMessage, JsonRpcNotification, JsonRpcRequest,
    JsonRpcResponse, MAX_LINE_BYTES, METHOD_BOT_CREATE, METHOD_BOT_GET, METHOD_THREAD_CREATE,
    METHOD_THREAD_GET, METHOD_THREAD_SEND, METHOD_THREAD_SUBSCRIBE, METHOD_THREAD_UNSUBSCRIBE,
    MessageDto, MessageSourceDto, PathEnv, PathError, ProvenanceDto, RequestId, RpcError,
    ThreadCreateParams, ThreadCreateResult, ThreadDto, ThreadEventDto, ThreadEventParams,
    ThreadGetParams, ThreadGetResult, ThreadReplayCompleteParams, ThreadSendParams,
    ThreadSendResult, ThreadSubscribeParams, ThreadSubscribeResult, ThreadUnsubscribeParams,
    ThreadUnsubscribeResult, decode_message, default_home_dir, encode_line, resolve_home,
    resolve_socket_path, socket_path_for_home,
};
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const BOT_ID: &str = "bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b";
const THREAD_ID: &str = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c";
const THREAD_ID_2: &str = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a61";
const MESSAGE_ID: &str = "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d";
const TURN_ID: &str = "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e";
const REPLY_MESSAGE_ID: &str = "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f";
const SUBSCRIPTION_ID: &str = "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60";
const SUBSCRIPTION_ID_2: &str = "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a61";
const UNKNOWN_SUBSCRIPTION_ID: &str = "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a9f";
const EVENT_TIMEOUT: Duration = Duration::from_secs(2);

static NEXT_TEMP_DIR: AtomicU64 = AtomicU64::new(0);

struct TempSocket {
    dir: PathBuf,
    path: PathBuf,
}

impl TempSocket {
    fn new() -> Self {
        let id = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("agc-{}-{id}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp socket dir");
        let path = dir.join("s.sock");
        Self { dir, path }
    }
}

impl Drop for TempSocket {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct TestServer {
    _socket: Option<TempSocket>,
    path: PathBuf,
    join: Option<JoinHandle<()>>,
}

impl TestServer {
    fn path(&self) -> &Path {
        &self.path
    }

    fn finish(mut self) {
        if let Some(handle) = self.join.take() {
            handle.join().expect("fake server thread panicked");
        }
    }
}

fn start_server<F>(script: F) -> TestServer
where
    F: FnOnce(ServerPeer) + Send + 'static,
{
    let socket = TempSocket::new();
    let listener = UnixListener::bind(&socket.path).expect("bind fake server socket");
    let path = socket.path.clone();
    let handle = thread::spawn(move || {
        let (stream, _) = listener.accept().expect("accept client");
        script(ServerPeer::new(stream));
    });
    TestServer {
        _socket: Some(socket),
        path,
        join: Some(handle),
    }
}

struct ServerPeer {
    stream: UnixStream,
    framer: agos_client::protocol::LineFramer,
    lines: VecDeque<Vec<u8>>,
}

impl ServerPeer {
    fn new(stream: UnixStream) -> Self {
        Self {
            stream,
            framer: agos_client::protocol::LineFramer::new(),
            lines: VecDeque::new(),
        }
    }

    fn read_request(&mut self) -> JsonRpcRequest {
        loop {
            if let Some(line) = self.lines.pop_front() {
                return match decode_message(&line).expect("decode request line") {
                    JsonRpcMessage::Request(request) => request,
                    other => panic!("expected request, got {other:?}"),
                };
            }
            let mut buffer = [0_u8; 8192];
            let read = self.stream.read(&mut buffer).expect("server read");
            assert!(read > 0, "client closed before sending an expected request");
            let batch = self.framer.push(&buffer[..read]);
            assert!(
                batch.error.is_none(),
                "fake server framing error: {:?}",
                batch.error
            );
            self.lines.extend(batch.lines);
        }
    }

    fn write_response(&mut self, response: &JsonRpcResponse) {
        let bytes = encode_line(response).expect("encode response");
        self.write_raw(&bytes).expect("write response");
    }

    fn write_raw(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.stream.write_all(bytes)?;
        self.stream.flush()
    }

    fn try_write_raw(&mut self, bytes: &[u8]) {
        let _ = self.stream.write_all(bytes);
        let _ = self.stream.flush();
    }

    fn wait_for_eof(&mut self) {
        let mut buffer = [0_u8; 64];
        loop {
            match self.stream.read(&mut buffer) {
                Ok(0) => return,
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => return,
            }
        }
    }
}

fn bot_dto() -> BotDto {
    BotDto {
        id: BOT_ID.to_owned(),
        name: Some("assistant".to_owned()),
        created_at: 1_700_000_000_000,
    }
}

fn thread_dto() -> ThreadDto {
    ThreadDto {
        id: THREAD_ID.to_owned(),
        bot_id: BOT_ID.to_owned(),
        title: Some("main".to_owned()),
        created_at: 1_700_000_000_001,
    }
}

fn message_dto() -> MessageDto {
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

fn bot_get_result() -> BotGetResult {
    BotGetResult { bot: bot_dto() }
}

fn thread_get_result() -> ThreadGetResult {
    ThreadGetResult {
        thread: thread_dto(),
        messages: vec![message_dto()],
    }
}

fn turn_started_params(subscription_id: &str, thread_id: &str, seq: u64) -> ThreadEventParams {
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

fn replay_complete_params(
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

fn bot_get_request(id: RequestId) -> JsonRpcRequest {
    JsonRpcRequest::with_params(
        id,
        METHOD_BOT_GET,
        &BotGetParams {
            bot_id: BOT_ID.to_owned(),
        },
    )
    .expect("build bot.get request")
}

#[test]
fn inv_repo_3_client_and_cli_manifests_keep_dependency_boundary() {
    // INV-REPO-3: agos-client depends only on agos-protocol and agos-cli only
    // on agos-client; no kernel, storage, server, CLI, or tokio dependencies.
    // INV-PROTO-1: depending only on the protocol crate means client interaction
    // with the kernel can only flow through the protocol, never storage/kernel APIs.
    let client_manifest = include_str!("../Cargo.toml");
    let client_deps = client_manifest
        .split("[dependencies]")
        .nth(1)
        .unwrap_or("")
        .split('[')
        .next()
        .unwrap_or("");
    let mut client_dep_names = Vec::new();
    for line in client_deps.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let name = line.split(['=', ' ']).next().unwrap_or(line);
        client_dep_names.push(name);
    }
    assert_eq!(client_dep_names, vec!["agos-protocol"]);
    for forbidden in [
        "agos-domain",
        "agos-kernel",
        "agos-storage",
        "agos-server",
        "agos-model",
        "agos-cli",
        "serde_json",
        "tokio",
    ] {
        assert!(
            !client_deps.contains(forbidden),
            "forbidden direct dependency {forbidden} in agos-client"
        );
    }

    let cli_manifest = include_str!("../../agos-cli/Cargo.toml");
    let cli_deps = cli_manifest
        .split("[dependencies]")
        .nth(1)
        .unwrap_or("")
        .split('[')
        .next()
        .unwrap_or("");
    let mut cli_dep_names = Vec::new();
    for line in cli_deps.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let name = line.split(['=', ' ']).next().unwrap_or(line);
        cli_dep_names.push(name);
    }
    assert_eq!(cli_dep_names, vec!["agos-client"]);
}

#[test]
fn typed_rpc_wrappers_round_trip_wire_dtos() {
    let server = start_server(|mut peer| {
        let create = peer.read_request();
        assert_eq!(create.method, METHOD_BOT_CREATE);
        let params: BotCreateParams = create.params_as().expect("bot.create params");
        assert_eq!(params.name.as_deref(), Some("assistant"));
        let result = BotCreateResult { bot: bot_dto() };
        peer.write_response(
            &JsonRpcResponse::success_typed(create.id.clone(), &result).expect("response"),
        );

        let get_bot = peer.read_request();
        assert_eq!(get_bot.method, METHOD_BOT_GET);
        let params: BotGetParams = get_bot.params_as().expect("bot.get params");
        assert_eq!(params.bot_id, BOT_ID);
        peer.write_response(
            &JsonRpcResponse::success_typed(get_bot.id.clone(), &bot_get_result())
                .expect("response"),
        );

        let create_thread = peer.read_request();
        assert_eq!(create_thread.method, METHOD_THREAD_CREATE);
        let params: ThreadCreateParams = create_thread.params_as().expect("thread.create params");
        assert_eq!(params.bot_id, BOT_ID);
        assert_eq!(params.title.as_deref(), Some("main"));
        let thread_result = ThreadCreateResult {
            thread: thread_dto(),
        };
        peer.write_response(
            &JsonRpcResponse::success_typed(create_thread.id.clone(), &thread_result)
                .expect("response"),
        );

        let get_thread = peer.read_request();
        assert_eq!(get_thread.method, METHOD_THREAD_GET);
        let params: ThreadGetParams = get_thread.params_as().expect("thread.get params");
        assert_eq!(params.thread_id, THREAD_ID);
        peer.write_response(
            &JsonRpcResponse::success_typed(get_thread.id.clone(), &thread_get_result())
                .expect("response"),
        );

        let send = peer.read_request();
        assert_eq!(send.method, METHOD_THREAD_SEND);
        let params: ThreadSendParams = send.params_as().expect("thread.send params");
        assert_eq!(params.thread_id, THREAD_ID);
        assert_eq!(params.wake, Some(false));
        assert_eq!(params.dedup_key.as_deref(), Some("k1"));
        assert_eq!(
            params.content,
            vec![ContentBlockDto::Text {
                text: "hello".to_owned(),
                provenance: None,
            }]
        );
        let send_result = ThreadSendResult {
            message: message_dto(),
            deduplicated: false,
        };
        peer.write_response(
            &JsonRpcResponse::success_typed(send.id.clone(), &send_result).expect("response"),
        );

        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    assert_eq!(client.socket_path(), server.path());

    let created = client
        .bot_create(&BotCreateParams {
            name: Some("assistant".to_owned()),
        })
        .expect("bot.create");
    assert_eq!(created.bot.id, BOT_ID);

    let fetched = client
        .bot_get(&BotGetParams {
            bot_id: BOT_ID.to_owned(),
        })
        .expect("bot.get");
    assert_eq!(fetched.bot, bot_dto());

    let thread = client
        .thread_create(&ThreadCreateParams {
            bot_id: BOT_ID.to_owned(),
            title: Some("main".to_owned()),
        })
        .expect("thread.create");
    assert_eq!(thread.thread.id, THREAD_ID);

    let history = client
        .thread_get(&ThreadGetParams {
            thread_id: THREAD_ID.to_owned(),
        })
        .expect("thread.get");
    assert_eq!(history.messages, vec![message_dto()]);

    let sent = client
        .thread_send(&ThreadSendParams {
            thread_id: THREAD_ID.to_owned(),
            content: vec![ContentBlockDto::Text {
                text: "hello".to_owned(),
                provenance: None,
            }],
            wake: Some(false),
            dedup_key: Some("k1".to_owned()),
        })
        .expect("thread.send");
    assert!(!sent.deduplicated);
    assert_eq!(sent.message.id, MESSAGE_ID);

    drop(client);
    server.finish();
}

#[test]
fn single_connection_multiplexes_concurrent_requests_with_interleaved_responses() {
    let server = start_server(|mut peer| {
        let first = peer.read_request();
        let second = peer.read_request();
        assert_ne!(first.id, second.id);
        let requests = [first, second];
        for index in [1_usize, 0] {
            let request = &requests[index];
            let response = match request.method.as_str() {
                METHOD_BOT_GET => {
                    assert_eq!(
                        request
                            .params_as::<BotGetParams>()
                            .expect("bot.get params")
                            .bot_id,
                        BOT_ID
                    );
                    let result = bot_get_result();
                    JsonRpcResponse::success_typed(request.id.clone(), &result).expect("response")
                }
                METHOD_THREAD_GET => {
                    assert_eq!(
                        request
                            .params_as::<ThreadGetParams>()
                            .expect("thread.get params")
                            .thread_id,
                        THREAD_ID
                    );
                    let result = thread_get_result();
                    JsonRpcResponse::success_typed(request.id.clone(), &result).expect("response")
                }
                other => panic!("unexpected method {other}"),
            };
            peer.write_response(&response);
        }
        peer.wait_for_eof();
    });

    let client = Arc::new(Client::connect(server.path()).expect("connect"));
    let bot_client = Arc::clone(&client);
    let bot_thread = thread::spawn(move || {
        bot_client.bot_get(&BotGetParams {
            bot_id: BOT_ID.to_owned(),
        })
    });
    let thread_client = Arc::clone(&client);
    let thread_handle = thread::spawn(move || {
        thread_client.thread_get(&ThreadGetParams {
            thread_id: THREAD_ID.to_owned(),
        })
    });

    assert_eq!(
        bot_thread.join().expect("bot thread").expect("bot.get"),
        bot_get_result()
    );
    assert_eq!(
        thread_handle
            .join()
            .expect("thread handle")
            .expect("thread.get"),
        thread_get_result()
    );

    drop(client);
    server.finish();
}

#[test]
fn request_ids_string_number_and_null_are_echoed_unchanged() {
    let server = start_server(|mut peer| {
        for _ in 0..3 {
            let request = peer.read_request();
            let response = JsonRpcResponse::success_typed(request.id.clone(), &bot_get_result())
                .expect("response");
            peer.write_response(&response);
        }
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let ids = [
        RequestId::from("alpha"),
        RequestId::from(42_u64),
        RequestId::Null,
    ];
    for id in ids {
        let request = bot_get_request(id.clone());
        let response = client.send_request(request).expect("response");
        assert_eq!(response.id(), &id);
        let result: BotGetResult = response.result_as().expect("typed result");
        assert_eq!(result, bot_get_result());
    }

    drop(client);
    server.finish();
}

#[test]
fn standard_and_application_errors_preserve_cli_fields() {
    let server = start_server(|mut peer| {
        let standard = peer.read_request();
        peer.write_response(&JsonRpcResponse::error(
            standard.id.clone(),
            RpcError::new(INVALID_PARAMS, "bad params"),
        ));

        let not_found = peer.read_request();
        peer.write_response(&JsonRpcResponse::error(
            not_found.id.clone(),
            RpcError::application(APP_NOT_FOUND, "missing thread", "thread_not_found", false),
        ));

        let unavailable = peer.read_request();
        peer.write_response(&JsonRpcResponse::error(
            unavailable.id.clone(),
            RpcError::application(
                APP_UNAVAILABLE,
                "model unavailable",
                "model_unavailable",
                true,
            ),
        ));
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");

    let standard = client
        .bot_get(&BotGetParams {
            bot_id: BOT_ID.to_owned(),
        })
        .expect_err("standard error");
    assert_eq!(standard.code(), Some(INVALID_PARAMS));
    assert_eq!(standard.agos_code(), None);
    assert_eq!(standard.retryable(), None);
    assert_eq!(standard.message(), "bad params");
    assert!(
        standard
            .rpc()
            .is_some_and(|details| !details.is_application())
    );

    let not_found = client
        .thread_get(&ThreadGetParams {
            thread_id: THREAD_ID.to_owned(),
        })
        .expect_err("not found error");
    assert_eq!(not_found.code(), Some(APP_NOT_FOUND));
    assert_eq!(not_found.agos_code(), Some("thread_not_found"));
    assert_eq!(not_found.retryable(), Some(false));
    assert_eq!(not_found.message(), "missing thread");
    assert!(
        not_found
            .rpc()
            .is_some_and(|details| details.is_application())
    );
    assert!(!not_found.rpc().expect("rpc").is_retryable());

    let unavailable = client
        .thread_get(&ThreadGetParams {
            thread_id: THREAD_ID.to_owned(),
        })
        .expect_err("unavailable error");
    assert_eq!(unavailable.code(), Some(APP_UNAVAILABLE));
    assert_eq!(unavailable.agos_code(), Some("model_unavailable"));
    assert_eq!(unavailable.retryable(), Some(true));
    assert!(unavailable.rpc().expect("rpc").is_retryable());
    assert!(unavailable.to_string().contains("model_unavailable"));

    drop(client);
    server.finish();
}

fn assert_invalid_application_error_is_protocol_error(error_json: &'static str) {
    let server = start_server(move |mut peer| {
        let request = peer.read_request();
        assert_eq!(request.id, RequestId::from("bad"));
        let line = format!("{{\"jsonrpc\":\"2.0\",\"id\":\"bad\",\"error\":{error_json}}}\n");
        peer.try_write_raw(line.as_bytes());
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let error = client
        .send_request(bot_get_request(RequestId::from("bad")))
        .expect_err("invalid application error must be rejected");
    match error {
        ClientError::Protocol { message } => {
            assert!(
                message.contains("invalid JSON-RPC message")
                    || message.contains("application error data"),
                "unexpected protocol error message: {message}"
            );
        }
        other => panic!("expected protocol error, got {other:?}"),
    }
    drop(client);
    server.finish();
}

#[test]
fn invalid_application_error_data_is_a_protocol_error() {
    for error_json in [
        r#"{"code":-32001,"message":"missing data"}"#,
        r#"{"code":-32001,"message":"null data","data":null}"#,
        r#"{"code":-32001,"message":"missing retryable","data":{"agos_code":"thread_not_found"}}"#,
        r#"{"code":-32001,"message":"missing code","data":{"retryable":false}}"#,
        r#"{"code":-32001,"message":"wrong code type","data":{"agos_code":1,"retryable":false}}"#,
        r#"{"code":-32001,"message":"wrong retryable type","data":{"agos_code":"thread_not_found","retryable":"false"}}"#,
    ] {
        assert_invalid_application_error_is_protocol_error(error_json);
    }
}

#[test]
fn unexpected_response_id_is_rejected_and_closes_connection() {
    let server = start_server(|mut peer| {
        let request = peer.read_request();
        assert_eq!(request.id, RequestId::from("mine"));
        let response = JsonRpcResponse::success_typed(RequestId::from("other"), &bot_get_result())
            .expect("response");
        peer.write_response(&response);
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let error = client
        .send_request(bot_get_request(RequestId::from("mine")))
        .expect_err("unexpected id");
    assert_eq!(
        error,
        ClientError::UnexpectedResponseId {
            id: RequestId::from("other")
        }
    );
    let follow_up = client
        .bot_get(&BotGetParams {
            bot_id: BOT_ID.to_owned(),
        })
        .expect_err("connection is closed");
    assert_eq!(
        follow_up,
        ClientError::UnexpectedResponseId {
            id: RequestId::from("other")
        }
    );

    drop(client);
    server.finish();
}

#[test]
fn duplicate_in_flight_request_id_is_rejected() {
    let (seen_tx, seen_rx): (Sender<()>, Receiver<()>) = mpsc::channel();
    let (release_tx, release_rx): (Sender<()>, Receiver<()>) = mpsc::channel();
    let server = start_server(move |mut peer| {
        let request = peer.read_request();
        assert_eq!(request.id, RequestId::from(7_i64));
        seen_tx.send(()).expect("signal seen");
        release_rx.recv().expect("wait release");
        let response = JsonRpcResponse::success_typed(request.id.clone(), &bot_get_result())
            .expect("response");
        peer.write_response(&response);
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let sender = client.clone();
    let first = thread::spawn(move || sender.send_request(bot_get_request(RequestId::from(7_i64))));
    seen_rx.recv().expect("server saw first request");
    let duplicate = client
        .send_request(bot_get_request(RequestId::from(7_i64)))
        .expect_err("duplicate id");
    assert_eq!(
        duplicate,
        ClientError::DuplicateRequestId {
            id: RequestId::from(7_i64)
        }
    );
    release_tx.send(()).expect("release first response");
    let response = first
        .join()
        .expect("sender thread")
        .expect("first response");
    assert_eq!(response.id(), &RequestId::from(7_i64));

    drop(client);
    server.finish();
}

#[test]
fn timed_out_request_returns_timeout_and_late_response_is_ignored() {
    let timeout = Duration::from_millis(100);
    let (release_tx, release_rx): (Sender<()>, Receiver<()>) = mpsc::channel();
    let (late_tx, late_rx): (Sender<()>, Receiver<()>) = mpsc::channel();
    let server = start_server(move |mut peer| {
        let slow = peer.read_request();
        assert_eq!(slow.id, RequestId::from("slow"));
        release_rx.recv().expect("wait release");
        let late = JsonRpcResponse::success_typed(slow.id.clone(), &bot_get_result())
            .expect("late response");
        peer.write_response(&late);
        late_tx.send(()).expect("signal late write");

        let fast = peer.read_request();
        assert_eq!(fast.id, RequestId::from("fast"));
        let response = JsonRpcResponse::success_typed(fast.id.clone(), &bot_get_result())
            .expect("fast response");
        peer.write_response(&response);
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let error = client
        .send_request_with_timeout(bot_get_request(RequestId::from("slow")), timeout)
        .expect_err("timeout expected");
    match error {
        ClientError::Timeout {
            method,
            timeout: elapsed,
        } => {
            assert_eq!(method, METHOD_BOT_GET);
            assert_eq!(elapsed, timeout);
        }
        other => panic!("expected timeout, got {other:?}"),
    }
    release_tx.send(()).expect("release late response");
    late_rx.recv().expect("late response written");

    let response = client
        .send_request(bot_get_request(RequestId::from("fast")))
        .expect("connection remains usable after timeout");
    assert_eq!(response.id(), &RequestId::from("fast"));

    drop(client);
    server.finish();
}

#[test]
fn ndjson_framing_and_protocol_errors_fail_the_connection() {
    let crlf = single_request_with_raw_response(
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\r\n".to_vec(),
    );
    assert_eq!(crlf, ClientError::Framing(CodecError::CrlfNotSupported));

    let invalid_utf8 = single_request_with_raw_response(b"{\"bad\":\"\xff\"}\n".to_vec());
    assert_eq!(invalid_utf8, ClientError::Framing(CodecError::InvalidUtf8));

    let mut oversized = vec![b' '; MAX_LINE_BYTES + 1];
    oversized.push(b'\n');
    let oversized_error = single_request_with_raw_response(oversized);
    assert!(
        matches!(
            oversized_error,
            ClientError::Framing(CodecError::LineTooLong { len }) if len > MAX_LINE_BYTES
        ),
        "expected line-too-long framing error, got {oversized_error:?}"
    );

    let malformed = single_request_with_raw_response(b"{not json}\n".to_vec());
    assert!(
        matches!(malformed, ClientError::Protocol { .. }),
        "expected protocol error, got {malformed:?}"
    );

    let batch = single_request_with_raw_response(b"[]\n".to_vec());
    assert!(
        matches!(batch, ClientError::Protocol { .. }),
        "expected protocol error for batch array, got {batch:?}"
    );

    let server_request = single_request_with_raw_response(
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"v0.bot.get\",\"params\":{}}\n".to_vec(),
    );
    assert!(
        matches!(server_request, ClientError::Protocol { .. }),
        "expected protocol error for server request, got {server_request:?}"
    );

    let malformed_event = single_request_with_raw_response(
        b"{\"jsonrpc\":\"2.0\",\"method\":\"v0.thread.event\",\"params\":{}}\n".to_vec(),
    );
    assert!(
        matches!(malformed_event, ClientError::Protocol { .. }),
        "expected protocol error for malformed notification, got {malformed_event:?}"
    );
}

fn single_request_with_raw_response(bytes: Vec<u8>) -> ClientError {
    let server = start_server(move |mut peer| {
        let _request = peer.read_request();
        peer.try_write_raw(&bytes);
        peer.wait_for_eof();
    });
    let client = Client::connect(server.path()).expect("connect");
    let error = client
        .send_request(bot_get_request(RequestId::from(1_u64)))
        .expect_err("server bytes must error");
    drop(client);
    server.finish();
    error
}

#[test]
fn oversized_outgoing_request_is_rejected_before_write() {
    let server = start_server(|mut peer| {
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let error = client
        .bot_create(&BotCreateParams {
            name: Some("x".repeat(MAX_LINE_BYTES)),
        })
        .expect_err("oversized request must fail encoding");
    assert!(
        matches!(
            error,
            ClientError::Framing(CodecError::LineTooLong { len }) if len > MAX_LINE_BYTES
        ),
        "expected outgoing framing error, got {error:?}"
    );

    drop(client);
    server.finish();
}

#[test]
fn unknown_notifications_are_ignored_additively() {
    let server = start_server(|mut peer| {
        let request = peer.read_request();
        let unknown = JsonRpcNotification::new("v0.future.notification", None);
        let response = JsonRpcResponse::success_typed(request.id.clone(), &bot_get_result())
            .expect("response");
        let mut bytes = encode_line(&unknown).expect("encode unknown notification");
        bytes.extend(encode_line(&response).expect("encode response"));
        peer.write_raw(&bytes).expect("write notifications");
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let result = client
        .bot_get(&BotGetParams {
            bot_id: BOT_ID.to_owned(),
        })
        .expect("unknown notification ignored");
    assert_eq!(result, bot_get_result());
    drop(client);
    server.finish();
}

#[test]
fn subscribe_delivers_replay_then_replay_complete_then_live_in_order() {
    // INV-PROTO-4: the client preserves server push order for replayed events,
    // the replay_complete control marker, and live events without duplication.
    let server = start_server(|mut peer| {
        let request = peer.read_request();
        assert_eq!(request.method, METHOD_THREAD_SUBSCRIBE);
        let params: ThreadSubscribeParams = request.params_as().expect("subscribe params");
        assert_eq!(params.thread_id, THREAD_ID);
        assert_eq!(params.after_seq, Some(4));
        let result = ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID.to_owned(),
            thread_id: THREAD_ID.to_owned(),
            cursor: 10,
        };
        let response =
            JsonRpcResponse::success_typed(request.id.clone(), &result).expect("response");
        let replay_1 = turn_started_params(SUBSCRIPTION_ID, THREAD_ID, 5)
            .into_notification()
            .expect("notification");
        let replay_2 = turn_started_params(SUBSCRIPTION_ID, THREAD_ID, 8)
            .into_notification()
            .expect("notification");
        let complete = replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 10)
            .into_notification()
            .expect("notification");
        let live = turn_started_params(SUBSCRIPTION_ID, THREAD_ID, 11)
            .into_notification()
            .expect("notification");
        let mut bytes = Vec::new();
        for line in [
            encode_line(&response).expect("response line"),
            encode_line(&replay_1).expect("replay line"),
            encode_line(&replay_2).expect("replay line"),
            encode_line(&complete).expect("complete line"),
            encode_line(&live).expect("live line"),
        ] {
            bytes.extend(line);
        }
        peer.write_raw(&bytes).expect("write subscribe burst");
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let subscription = client
        .subscribe(THREAD_ID, Some(4))
        .expect("subscribe succeeds");
    assert_eq!(subscription.subscription_id(), SUBSCRIPTION_ID);
    assert_eq!(subscription.thread_id(), THREAD_ID);
    assert_eq!(subscription.cursor(), 10);
    assert_eq!(subscription.result().cursor, 10);

    let first = subscription
        .next_event_timeout(EVENT_TIMEOUT)
        .expect("replay 1");
    let first_params = first.as_event().expect("business event");
    assert_eq!(first_params.seq, 5);
    assert_eq!(first_params.subscription_id, SUBSCRIPTION_ID);
    assert!(!first.is_replay_complete());

    let second = subscription
        .next_event_timeout(EVENT_TIMEOUT)
        .expect("replay 2");
    assert_eq!(second.as_event().expect("business event").seq, 8);

    let marker = subscription
        .next_event_timeout(EVENT_TIMEOUT)
        .expect("replay complete");
    assert!(marker.is_replay_complete());
    assert!(marker.as_event().is_none());
    let marker_params = marker.as_replay_complete().expect("control marker");
    assert_eq!(marker_params.subscription_id, SUBSCRIPTION_ID);
    assert_eq!(marker_params.thread_id, THREAD_ID);
    assert_eq!(marker_params.cursor, 10);

    let live = subscription
        .next_event_timeout(EVENT_TIMEOUT)
        .expect("live event");
    assert_eq!(live.as_event().expect("business event").seq, 11);
    assert_eq!(
        live.as_event().expect("business event").event,
        first_params.event
    );

    drop(subscription);
    drop(client);
    server.finish();
}

#[test]
fn subscribe_without_after_seq_still_receives_replay_complete() {
    let server = start_server(|mut peer| {
        let request = peer.read_request();
        let params: ThreadSubscribeParams = request.params_as().expect("subscribe params");
        assert_eq!(params.thread_id, THREAD_ID);
        assert_eq!(params.after_seq, None);
        let result = ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID.to_owned(),
            thread_id: THREAD_ID.to_owned(),
            cursor: 0,
        };
        let response =
            JsonRpcResponse::success_typed(request.id.clone(), &result).expect("response");
        let complete = replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 0)
            .into_notification()
            .expect("notification");
        let mut bytes = encode_line(&response).expect("response line");
        bytes.extend(encode_line(&complete).expect("complete line"));
        peer.write_raw(&bytes).expect("write replay complete");
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let subscription = client.subscribe(THREAD_ID, None).expect("subscribe");
    assert_eq!(subscription.cursor(), 0);
    let marker = subscription
        .next_event_timeout(EVENT_TIMEOUT)
        .expect("empty replay still completes");
    assert_eq!(
        marker.as_replay_complete(),
        Some(&replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 0))
    );
    assert_eq!(
        subscription.try_next_event().expect("no queued event"),
        None
    );

    drop(subscription);
    drop(client);
    server.finish();
}

#[test]
fn subscription_notifications_interleave_with_other_requests() {
    let server = start_server(|mut peer| {
        let subscribe = peer.read_request();
        assert_eq!(subscribe.method, METHOD_THREAD_SUBSCRIBE);
        let result = ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID.to_owned(),
            thread_id: THREAD_ID.to_owned(),
            cursor: 3,
        };
        let response =
            JsonRpcResponse::success_typed(subscribe.id.clone(), &result).expect("response");
        let complete = replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 3)
            .into_notification()
            .expect("notification");
        let mut bytes = encode_line(&response).expect("response line");
        bytes.extend(encode_line(&complete).expect("complete line"));
        peer.write_raw(&bytes).expect("write subscribe response");

        let get_bot = peer.read_request();
        assert_eq!(get_bot.method, METHOD_BOT_GET);
        let live = turn_started_params(SUBSCRIPTION_ID, THREAD_ID, 4)
            .into_notification()
            .expect("notification");
        let response = JsonRpcResponse::success_typed(get_bot.id.clone(), &bot_get_result())
            .expect("response");
        let mut bytes = encode_line(&live).expect("live line");
        bytes.extend(encode_line(&response).expect("response line"));
        peer.write_raw(&bytes).expect("write interleaved burst");
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let subscription = client.subscribe(THREAD_ID, None).expect("subscribe");
    let marker = subscription
        .next_event_timeout(EVENT_TIMEOUT)
        .expect("replay complete");
    assert!(marker.is_replay_complete());

    let bot = client
        .bot_get(&BotGetParams {
            bot_id: BOT_ID.to_owned(),
        })
        .expect("bot.get while subscribed");
    assert_eq!(bot, bot_get_result());

    let live = subscription
        .next_event_timeout(EVENT_TIMEOUT)
        .expect("live event alongside response");
    assert_eq!(live.as_event().expect("event").seq, 4);

    drop(subscription);
    drop(client);
    server.finish();
}

#[test]
fn multiple_subscriptions_route_by_subscription_id() {
    let server = start_server(|mut peer| {
        let first = peer.read_request();
        assert_eq!(
            first
                .params_as::<ThreadSubscribeParams>()
                .expect("first subscribe params")
                .thread_id,
            THREAD_ID
        );
        let first_result = ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID.to_owned(),
            thread_id: THREAD_ID.to_owned(),
            cursor: 1,
        };
        peer.write_response(
            &JsonRpcResponse::success_typed(first.id.clone(), &first_result).expect("response"),
        );

        let second = peer.read_request();
        assert_eq!(
            second
                .params_as::<ThreadSubscribeParams>()
                .expect("second subscribe params")
                .thread_id,
            THREAD_ID_2
        );
        let second_result = ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID_2.to_owned(),
            thread_id: THREAD_ID_2.to_owned(),
            cursor: 1,
        };
        let response =
            JsonRpcResponse::success_typed(second.id.clone(), &second_result).expect("response");
        let a1 = turn_started_params(SUBSCRIPTION_ID, THREAD_ID, 2)
            .into_notification()
            .expect("notification");
        let b1 = turn_started_params(SUBSCRIPTION_ID_2, THREAD_ID_2, 3)
            .into_notification()
            .expect("notification");
        let a2 = turn_started_params(SUBSCRIPTION_ID, THREAD_ID, 4)
            .into_notification()
            .expect("notification");
        let mut bytes = encode_line(&response).expect("response line");
        bytes.extend(encode_line(&a1).expect("a1 line"));
        bytes.extend(encode_line(&b1).expect("b1 line"));
        bytes.extend(encode_line(&a2).expect("a2 line"));
        peer.write_raw(&bytes)
            .expect("write interleaved subscriptions");
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let subscription_a = client.subscribe(THREAD_ID, None).expect("subscribe a");
    let subscription_b = client.subscribe(THREAD_ID_2, None).expect("subscribe b");

    let a1 = subscription_a
        .next_event_timeout(EVENT_TIMEOUT)
        .expect("a1");
    assert_eq!(a1.as_event().expect("a1 event").seq, 2);
    let a2 = subscription_a
        .next_event_timeout(EVENT_TIMEOUT)
        .expect("a2");
    assert_eq!(a2.as_event().expect("a2 event").seq, 4);
    let b1 = subscription_b
        .next_event_timeout(EVENT_TIMEOUT)
        .expect("b1");
    assert_eq!(b1.as_event().expect("b1 event").seq, 3);
    assert_eq!(b1.as_event().expect("b1 event").thread_id, THREAD_ID_2);

    drop(subscription_a);
    drop(subscription_b);
    drop(client);
    server.finish();
}

#[test]
fn unsubscribe_closes_subscription_and_unknown_returns_application_error() {
    let server = start_server(|mut peer| {
        let subscribe = peer.read_request();
        let result = ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID.to_owned(),
            thread_id: THREAD_ID.to_owned(),
            cursor: 0,
        };
        let response =
            JsonRpcResponse::success_typed(subscribe.id.clone(), &result).expect("response");
        let complete = replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 0)
            .into_notification()
            .expect("notification");
        let mut bytes = encode_line(&response).expect("response line");
        bytes.extend(encode_line(&complete).expect("complete line"));
        peer.write_raw(&bytes).expect("write subscribe reply");

        let unsubscribe = peer.read_request();
        assert_eq!(unsubscribe.method, METHOD_THREAD_UNSUBSCRIBE);
        let params: ThreadUnsubscribeParams = unsubscribe.params_as().expect("unsubscribe params");
        assert_eq!(params.subscription_id, SUBSCRIPTION_ID);
        peer.write_response(
            &JsonRpcResponse::success_typed(
                unsubscribe.id.clone(),
                &ThreadUnsubscribeResult::default(),
            )
            .expect("response"),
        );

        let unknown = peer.read_request();
        assert_eq!(unknown.method, METHOD_THREAD_UNSUBSCRIBE);
        let params: ThreadUnsubscribeParams = unknown.params_as().expect("unsubscribe params");
        assert_eq!(params.subscription_id, UNKNOWN_SUBSCRIPTION_ID);
        peer.write_response(&JsonRpcResponse::error(
            unknown.id.clone(),
            RpcError::application(
                APP_NOT_FOUND,
                "unknown subscription",
                "subscription_not_found",
                false,
            ),
        ));
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let subscription = client.subscribe(THREAD_ID, None).expect("subscribe");
    assert!(
        subscription
            .next_event_timeout(EVENT_TIMEOUT)
            .expect("replay complete")
            .is_replay_complete()
    );

    let unsubscribed = subscription.unsubscribe().expect("unsubscribe succeeds");
    assert_eq!(unsubscribed, ThreadUnsubscribeResult::default());
    let closed = subscription
        .next_event_timeout(EVENT_TIMEOUT)
        .expect_err("subscription is closed");
    assert_eq!(
        closed,
        ClientError::SubscriptionClosed {
            subscription_id: SUBSCRIPTION_ID.to_owned()
        }
    );
    let duplicate = subscription
        .unsubscribe()
        .expect_err("already closed subscription");
    assert_eq!(
        duplicate,
        ClientError::SubscriptionClosed {
            subscription_id: SUBSCRIPTION_ID.to_owned()
        }
    );

    let unknown = client
        .unsubscribe(UNKNOWN_SUBSCRIPTION_ID)
        .expect_err("unknown subscription");
    assert_eq!(unknown.code(), Some(APP_NOT_FOUND));
    assert_eq!(unknown.agos_code(), Some("subscription_not_found"));
    assert_eq!(unknown.retryable(), Some(false));
    assert_eq!(unknown.message(), "unknown subscription");

    drop(subscription);
    drop(client);
    server.finish();
}

#[test]
fn clean_eof_fails_pending_request_with_unexpected_eof() {
    let server = start_server(|mut peer| {
        let _request = peer.read_request();
        // Returning drops the stream without writing any response.
    });

    let client = Client::connect(server.path()).expect("connect");
    let error = client
        .send_request(bot_get_request(RequestId::from(1_i64)))
        .expect_err("server closed connection");
    assert_eq!(
        error,
        ClientError::UnexpectedEof {
            partial_line_bytes: 0
        }
    );
    let follow_up = client
        .bot_get(&BotGetParams {
            bot_id: BOT_ID.to_owned(),
        })
        .expect_err("connection remains closed");
    assert_eq!(
        follow_up,
        ClientError::UnexpectedEof {
            partial_line_bytes: 0
        }
    );

    drop(client);
    server.finish();
}

#[test]
fn partial_line_before_eof_is_reported_with_buffered_length() {
    let partial = b"{\"jsonrpc\":\"2.0\",\"id\":1";
    let server = start_server(move |mut peer| {
        let _request = peer.read_request();
        peer.try_write_raw(partial);
        // Returning closes the connection with an unterminated NDJSON line.
    });

    let client = Client::connect(server.path()).expect("connect");
    let error = client
        .send_request(bot_get_request(RequestId::from(1_i64)))
        .expect_err("partial line must error");
    assert_eq!(
        error,
        ClientError::UnexpectedEof {
            partial_line_bytes: partial.len()
        }
    );

    drop(client);
    server.finish();
}

#[test]
fn connection_close_fails_active_subscriptions_and_late_unsubscribe() {
    let (close_tx, close_rx): (Sender<()>, Receiver<()>) = mpsc::channel();
    let server = start_server(move |mut peer| {
        let subscribe = peer.read_request();
        let result = ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID.to_owned(),
            thread_id: THREAD_ID.to_owned(),
            cursor: 0,
        };
        let response =
            JsonRpcResponse::success_typed(subscribe.id.clone(), &result).expect("response");
        let complete = replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 0)
            .into_notification()
            .expect("notification");
        let mut bytes = encode_line(&response).expect("response line");
        bytes.extend(encode_line(&complete).expect("complete line"));
        peer.write_raw(&bytes).expect("write subscribe reply");
        close_rx.recv().expect("wait close signal");
        // Returning closes the stream.
    });

    let client = Client::connect(server.path()).expect("connect");
    let subscription = client.subscribe(THREAD_ID, None).expect("subscribe");
    assert!(
        subscription
            .next_event_timeout(EVENT_TIMEOUT)
            .expect("replay complete")
            .is_replay_complete()
    );
    close_tx.send(()).expect("tell server to close");

    let closed = subscription
        .next_event_timeout(EVENT_TIMEOUT)
        .expect_err("connection closed");
    assert_eq!(
        closed,
        ClientError::UnexpectedEof {
            partial_line_bytes: 0
        }
    );
    let unsubscribe_error = subscription.unsubscribe().expect_err("connection closed");
    assert_eq!(
        unsubscribe_error,
        ClientError::UnexpectedEof {
            partial_line_bytes: 0
        }
    );

    drop(subscription);
    drop(client);
    server.finish();
}

#[test]
fn dropping_client_closes_connection_and_unblocks_server_eof() {
    let (eof_tx, eof_rx): (Sender<()>, Receiver<()>) = mpsc::channel();
    let server = start_server(move |mut peer| {
        let mut buffer = [0_u8; 16];
        let read = peer.stream.read(&mut buffer).expect("read until EOF");
        assert_eq!(read, 0);
        eof_tx.send(()).expect("signal EOF");
    });

    let client = Client::connect(server.path()).expect("connect");
    drop(client);
    eof_rx
        .recv_timeout(EVENT_TIMEOUT)
        .expect("server observes client disconnect");
    server.finish();
}

#[test]
fn subscription_drop_cleans_local_state_without_closing_connection() {
    let server = start_server(|mut peer| {
        let first = peer.read_request();
        assert_eq!(first.method, METHOD_THREAD_SUBSCRIBE);
        let first_params: ThreadSubscribeParams = first.params_as().expect("params");
        assert_eq!(first_params.thread_id, THREAD_ID);
        let first_result = ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID.to_owned(),
            thread_id: THREAD_ID.to_owned(),
            cursor: 0,
        };
        let first_response =
            JsonRpcResponse::success_typed(first.id.clone(), &first_result).expect("response");
        let first_complete = replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 0)
            .into_notification()
            .expect("notification");
        let mut bytes = encode_line(&first_response).expect("response line");
        bytes.extend(encode_line(&first_complete).expect("complete line"));
        peer.write_raw(&bytes).expect("write first subscribe reply");

        let second = peer.read_request();
        assert_eq!(second.method, METHOD_THREAD_SUBSCRIBE);
        let second_params: ThreadSubscribeParams = second.params_as().expect("params");
        assert_eq!(second_params.thread_id, THREAD_ID_2);
        let second_result = ThreadSubscribeResult {
            subscription_id: SUBSCRIPTION_ID_2.to_owned(),
            thread_id: THREAD_ID_2.to_owned(),
            cursor: 0,
        };
        let second_response =
            JsonRpcResponse::success_typed(second.id.clone(), &second_result).expect("response");
        let second_complete = replay_complete_params(SUBSCRIPTION_ID_2, THREAD_ID_2, 0)
            .into_notification()
            .expect("notification");
        let mut bytes = encode_line(&second_response).expect("response line");
        bytes.extend(encode_line(&second_complete).expect("complete line"));
        peer.write_raw(&bytes)
            .expect("write second subscribe reply");

        let get_bot = peer.read_request();
        assert_eq!(get_bot.method, METHOD_BOT_GET);
        peer.write_response(
            &JsonRpcResponse::success_typed(get_bot.id.clone(), &bot_get_result())
                .expect("response"),
        );
        peer.wait_for_eof();
    });

    let client = Client::connect(server.path()).expect("connect");
    let first = client.subscribe(THREAD_ID, None).expect("first subscribe");
    assert_eq!(first.subscription_id(), SUBSCRIPTION_ID);
    drop(first);
    let second = client
        .subscribe(THREAD_ID_2, None)
        .expect("second subscribe");
    assert_eq!(second.subscription_id(), SUBSCRIPTION_ID_2);
    assert!(
        second
            .next_event_timeout(EVENT_TIMEOUT)
            .expect("second replay complete")
            .is_replay_complete()
    );
    let result = client
        .bot_get(&BotGetParams {
            bot_id: BOT_ID.to_owned(),
        })
        .expect("connection stays usable");
    assert_eq!(result, bot_get_result());

    drop(second);
    drop(client);
    server.finish();
}

#[test]
fn socket_path_resolution_follows_cli_env_and_platform_precedence() {
    let env = PathEnv {
        agos_home: Some(PathBuf::from("/env/home")),
        agos_socket: Some(PathBuf::from("/env/run/agos.sock")),
        home_dir: Some(PathBuf::from("/platform/home")),
        xdg_state_home: Some(PathBuf::from("/platform/xdg")),
    };

    assert_eq!(
        resolve_socket_path(
            Some(Path::new("/cli/socket.sock")),
            Some(Path::new("/cli/home")),
            &env,
        )
        .expect("cli socket wins"),
        PathBuf::from("/cli/socket.sock")
    );
    assert_eq!(
        resolve_socket_path(None, Some(Path::new("/cli/home")), &env)
            .expect("AGOS_SOCKET wins over home"),
        PathBuf::from("/env/run/agos.sock")
    );

    let env_no_socket = PathEnv {
        agos_socket: None,
        ..env.clone()
    };
    assert_eq!(
        resolve_socket_path(None, Some(Path::new("/cli/home")), &env_no_socket)
            .expect("cli home derives socket"),
        PathBuf::from("/cli/home/run/agos.sock")
    );
    assert_eq!(
        resolve_socket_path(None, None, &env_no_socket).expect("AGOS_HOME derives socket"),
        PathBuf::from("/env/home/run/agos.sock")
    );
    assert_eq!(
        resolve_home(None, &env_no_socket).expect("AGOS_HOME"),
        PathBuf::from("/env/home")
    );
    assert_eq!(
        resolve_home(Some(Path::new("/cli/home")), &env).expect("--home wins"),
        PathBuf::from("/cli/home")
    );

    let platform_env = PathEnv {
        home_dir: Some(PathBuf::from("/platform/home")),
        xdg_state_home: Some(PathBuf::from("/platform/xdg")),
        ..PathEnv::new()
    };
    let platform_home = default_home_dir(&platform_env).expect("platform default");
    #[cfg(target_os = "macos")]
    assert_eq!(
        platform_home,
        PathBuf::from("/platform/home/Library/Application Support/agos")
    );
    #[cfg(not(target_os = "macos"))]
    assert_eq!(platform_home, PathBuf::from("/platform/xdg/agos"));
    assert_eq!(
        resolve_home(None, &platform_env).expect("platform home"),
        platform_home
    );

    #[cfg(not(target_os = "macos"))]
    {
        let no_xdg = PathEnv {
            home_dir: Some(PathBuf::from("/platform/home")),
            ..PathEnv::new()
        };
        assert_eq!(
            default_home_dir(&no_xdg).expect("linux fallback home"),
            PathBuf::from("/platform/home/.local/state/agos")
        );
    }

    let empty = PathEnv::new();
    assert_eq!(
        resolve_home(None, &empty),
        Err(PathError::MissingHomeDirectory)
    );
    assert_eq!(
        resolve_socket_path(None, None, &empty),
        Err(PathError::MissingHomeDirectory)
    );
    assert_eq!(
        socket_path_for_home(Path::new("/srv/agos")),
        PathBuf::from("/srv/agos/run/agos.sock")
    );

    let config = ClientConfig::new("/tmp/agos.sock");
    assert_eq!(config.socket_path, PathBuf::from("/tmp/agos.sock"));
    assert_eq!(config.request_timeout, Some(DEFAULT_REQUEST_TIMEOUT));
    assert_eq!(config.with_request_timeout(None).request_timeout, None);
}

#[test]
fn connect_to_missing_socket_reports_io_error() {
    let socket = TempSocket::new();
    let error = Client::connect(&socket.path).expect_err("missing socket");
    assert!(
        matches!(
            error,
            ClientError::Io {
                operation: "connect",
                ..
            }
        ),
        "expected connect I/O error, got {error:?}"
    );
    assert!(error.to_string().contains("connect"));
}
