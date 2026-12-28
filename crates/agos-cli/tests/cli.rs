//! End-to-end tests for the `agos` CLI binary against a local fake UDS server.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/protocol.md

use agos_client::protocol::LineFramer;
use agos_client::{
    APP_NOT_FOUND, APP_UNAVAILABLE, BotCreateParams, BotCreateResult, BotDto, BotGetParams,
    BotGetResult, ContentBlockDto, INVALID_PARAMS, JsonRpcMessage, JsonRpcRequest, JsonRpcResponse,
    METHOD_BOT_CREATE, METHOD_BOT_GET, METHOD_THREAD_CREATE, METHOD_THREAD_GET, METHOD_THREAD_SEND,
    METHOD_THREAD_SUBSCRIBE, MessageDto, MessageSourceDto, PathEnv, ProvenanceDto, RpcError,
    ThreadCreateParams, ThreadCreateResult, ThreadDto, ThreadEventDto, ThreadEventParams,
    ThreadGetParams, ThreadGetResult, ThreadReplayCompleteParams, ThreadSendParams,
    ThreadSendResult, ThreadSubscribeParams, ThreadSubscribeResult, decode_message,
    default_home_dir, encode_line, socket_path_for_home,
};
use std::collections::VecDeque;
use std::fs;
use std::io::{Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const BOT_ID: &str = "bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b";
const THREAD_ID: &str = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c";
const MESSAGE_ID: &str = "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d";
const TURN_ID: &str = "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e";
const REPLY_MESSAGE_ID: &str = "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f";
const SUBSCRIPTION_ID: &str = "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60";

static NEXT_TEMP_DIR: AtomicU64 = AtomicU64::new(0);

macro_rules! json_line {
    ($value:expr) => {
        String::from_utf8(encode_line($value).expect("encode expected JSON line"))
            .expect("expected JSON line is valid UTF-8")
    };
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        let id = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("agcli-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct Server {
    join: Option<JoinHandle<()>>,
}

impl Server {
    fn start_at<F>(socket_path: &Path, connections: usize, script: F) -> Self
    where
        F: Fn(ServerPeer, usize) + Send + 'static,
    {
        let listener = UnixListener::bind(socket_path).expect("bind fake server socket");
        listener
            .set_nonblocking(true)
            .expect("set listener nonblocking");
        let join = thread::spawn(move || {
            for index in 0..connections {
                let deadline = Instant::now() + Duration::from_secs(10);
                let stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            stream
                                .set_nonblocking(false)
                                .expect("set accepted stream blocking");
                            break stream;
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            assert!(
                                Instant::now() < deadline,
                                "timed out waiting for CLI connection {index}"
                            );
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(error) => panic!("accept CLI connection: {error}"),
                    }
                };
                script(ServerPeer::new(stream), index);
            }
        });
        Self { join: Some(join) }
    }

    fn finish(mut self) {
        if let Some(handle) = self.join.take() {
            handle.join().expect("fake server thread panicked");
        }
    }
}

struct ServerPeer {
    stream: UnixStream,
    framer: LineFramer,
    lines: VecDeque<Vec<u8>>,
}

impl ServerPeer {
    fn new(stream: UnixStream) -> Self {
        Self {
            stream,
            framer: LineFramer::new(),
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

    fn wait_for_eof(&mut self) {
        self.stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set read timeout");
        let mut buffer = [0_u8; 64];
        loop {
            match self.stream.read(&mut buffer) {
                Ok(0) => return,
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => panic!("expected clean EOF from CLI, got {error}"),
            }
        }
    }
}

fn run_cli(args: &[&str], envs: &[(&str, &str)], cwd: Option<&Path>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_agos"));
    command
        .args(args)
        .env_remove("AGOS_SOCKET")
        .env_remove("AGOS_HOME")
        .env_remove("XDG_STATE_HOME")
        .env("HOME", "/nonexistent-agos-cli-test-home");
    for (key, value) in envs {
        command.env(key, value);
    }
    if let Some(cwd) = cwd {
        command.current_dir(cwd);
    }
    command.output().expect("spawn agos")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is valid UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is valid UTF-8")
}

fn assert_success(output: &Output, expected_stdout: &str) {
    assert_eq!(
        output.status.code(),
        Some(0),
        "expected success, stderr: {}",
        stderr(output)
    );
    assert_eq!(stdout(output), expected_stdout);
    assert_eq!(stderr(output), "");
}

fn path_str(path: &Path) -> &str {
    path.to_str().expect("test path is valid UTF-8")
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

fn start_bot_get_server(socket_path: &Path) -> Server {
    Server::start_at(socket_path, 1, |mut peer, _| {
        let request = peer.read_request();
        assert_eq!(request.method, METHOD_BOT_GET);
        let params: BotGetParams = request.params_as().expect("bot.get params");
        assert_eq!(params.bot_id, BOT_ID);
        let response = JsonRpcResponse::success_typed(request.id.clone(), &bot_get_result())
            .expect("response");
        peer.write_response(&response);
        peer.wait_for_eof();
    })
}

#[test]
fn help_version_and_usage_errors_use_exit_codes() {
    let help = run_cli(&["--help"], &[], None);
    assert_eq!(help.status.code(), Some(0));
    assert!(stdout(&help).starts_with("agos - "));
    assert!(stdout(&help).contains("bot create"));
    assert!(stdout(&help).contains("thread subscribe"));
    assert!(stdout(&help).contains("--socket"));
    assert!(stdout(&help).contains("--home"));
    assert_eq!(stderr(&help), "");

    let sub_help = run_cli(&["bot", "create", "--help"], &[], None);
    assert_eq!(sub_help.status.code(), Some(0));
    assert!(stdout(&sub_help).contains("Usage:"));
    assert_eq!(stderr(&sub_help), "");

    let version = run_cli(&["--version"], &[], None);
    assert_eq!(version.status.code(), Some(0));
    assert_eq!(
        stdout(&version),
        format!("agos {}\n", env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(stderr(&version), "");

    let usage_errors: &[(&[&str], &str)] = &[
        (&[], "missing command"),
        (&["frobnicate"], "unknown command"),
        (
            &["thread", "unsubscribe", THREAD_ID],
            "unknown thread subcommand",
        ),
        (&["bot", "get"], "requires BOT_ID"),
        (&["bot", "create", "--bogus"], "unknown option"),
        (&["thread", "create"], "requires BOT_ID"),
        (&["thread", "get"], "requires THREAD_ID"),
        (&["thread", "send"], "requires THREAD_ID"),
        (
            &["thread", "send", THREAD_ID],
            "requires at least one --text",
        ),
        (&["thread", "send", THREAD_ID, "--text"], "requires a value"),
        (&["thread", "subscribe"], "requires THREAD_ID"),
        (
            &["thread", "subscribe", THREAD_ID, "--after-seq", "abc"],
            "invalid value",
        ),
        (
            &["thread", "subscribe", THREAD_ID, "--after-seq", "-1"],
            "invalid value",
        ),
        (
            &[
                "thread",
                "subscribe",
                THREAD_ID,
                "--after-seq",
                "18446744073709551616",
            ],
            "out of range",
        ),
        (&["--socket"], "requires a value"),
        (&["--home"], "requires a value"),
    ];
    for (args, fragment) in usage_errors {
        let output = run_cli(args, &[], None);
        assert_eq!(
            output.status.code(),
            Some(2),
            "args {args:?} should be a usage error, stderr: {}",
            stderr(&output)
        );
        assert_eq!(stdout(&output), "", "args {args:?} must not write stdout");
        assert!(
            stderr(&output).contains("usage error"),
            "args {args:?} stderr: {}",
            stderr(&output)
        );
        assert!(
            stderr(&output).contains(fragment),
            "args {args:?} stderr missing {fragment:?}: {}",
            stderr(&output)
        );
    }
}

#[test]
fn bot_create_maps_optional_name_and_outputs_result_json() {
    let dir = TempDir::new();
    let socket = dir.path().join("s.sock");
    let result = BotCreateResult { bot: bot_dto() };
    let server_result = result.clone();
    let server = Server::start_at(&socket, 2, move |mut peer, index| {
        let request = peer.read_request();
        assert_eq!(request.method, METHOD_BOT_CREATE);
        let params: BotCreateParams = request.params_as().expect("bot.create params");
        if index == 0 {
            assert_eq!(params.name.as_deref(), Some("assistant"));
        } else {
            assert_eq!(params.name, None);
        }
        let response =
            JsonRpcResponse::success_typed(request.id.clone(), &server_result).expect("response");
        peer.write_response(&response);
        peer.wait_for_eof();
    });

    let with_name = run_cli(
        &[
            "--socket",
            path_str(&socket),
            "bot",
            "create",
            "--name",
            "assistant",
        ],
        &[],
        None,
    );
    let without_name = run_cli(&["--socket", path_str(&socket), "bot", "create"], &[], None);
    server.finish();

    assert_success(&with_name, &json_line!(&result));
    assert_success(&without_name, &json_line!(&result));
}

#[test]
fn bot_get_and_thread_create_get_map_requests_and_outputs() {
    let dir = TempDir::new();
    let socket = dir.path().join("s.sock");
    let bot_result = bot_get_result();
    let thread_result = ThreadCreateResult {
        thread: thread_dto(),
    };
    let history = thread_get_result();
    let server_bot_result = bot_result.clone();
    let server_thread_result = thread_result.clone();
    let server_history = history.clone();
    let server = Server::start_at(&socket, 4, move |mut peer, index| {
        let request = peer.read_request();
        match index {
            0 => {
                assert_eq!(request.method, METHOD_BOT_GET);
                let params: BotGetParams = request.params_as().expect("bot.get params");
                assert_eq!(params.bot_id, BOT_ID);
                let response =
                    JsonRpcResponse::success_typed(request.id.clone(), &server_bot_result)
                        .expect("response");
                peer.write_response(&response);
            }
            1 | 2 => {
                assert_eq!(request.method, METHOD_THREAD_CREATE);
                let params: ThreadCreateParams = request.params_as().expect("thread.create params");
                assert_eq!(params.bot_id, BOT_ID);
                if index == 1 {
                    assert_eq!(params.title.as_deref(), Some("main"));
                } else {
                    assert_eq!(params.title, None);
                }
                let response =
                    JsonRpcResponse::success_typed(request.id.clone(), &server_thread_result)
                        .expect("response");
                peer.write_response(&response);
            }
            3 => {
                assert_eq!(request.method, METHOD_THREAD_GET);
                let params: ThreadGetParams = request.params_as().expect("thread.get params");
                assert_eq!(params.thread_id, THREAD_ID);
                let response = JsonRpcResponse::success_typed(request.id.clone(), &server_history)
                    .expect("response");
                peer.write_response(&response);
            }
            other => panic!("unexpected connection index {other}"),
        }
        peer.wait_for_eof();
    });

    let got_bot = run_cli(
        &["--socket", path_str(&socket), "bot", "get", BOT_ID],
        &[],
        None,
    );
    let created_thread = run_cli(
        &[
            "--socket",
            path_str(&socket),
            "thread",
            "create",
            BOT_ID,
            "--title",
            "main",
        ],
        &[],
        None,
    );
    let created_untitled = run_cli(
        &["--socket", path_str(&socket), "thread", "create", BOT_ID],
        &[],
        None,
    );
    let got_thread = run_cli(
        &["--socket", path_str(&socket), "thread", "get", THREAD_ID],
        &[],
        None,
    );
    server.finish();

    assert_success(&got_bot, &json_line!(&bot_result));
    assert_success(&created_thread, &json_line!(&thread_result));
    assert_success(&created_untitled, &json_line!(&thread_result));
    assert_success(&got_thread, &json_line!(&history));
}

#[test]
fn thread_send_maps_text_blocks_wake_and_dedup_key() {
    let dir = TempDir::new();
    let socket = dir.path().join("s.sock");
    let send_result = ThreadSendResult {
        message: message_dto(),
        deduplicated: false,
    };
    let server_send_result = send_result.clone();
    let server = Server::start_at(&socket, 2, move |mut peer, index| {
        let request = peer.read_request();
        assert_eq!(request.method, METHOD_THREAD_SEND);
        let params: ThreadSendParams = request.params_as().expect("thread.send params");
        assert_eq!(params.thread_id, THREAD_ID);
        if index == 0 {
            assert_eq!(params.wake, Some(false));
            assert_eq!(params.dedup_key.as_deref(), Some("dedup-1"));
            assert_eq!(
                params.content,
                vec![
                    ContentBlockDto::Text {
                        text: "first".to_owned(),
                        provenance: None,
                    },
                    ContentBlockDto::Text {
                        text: "second".to_owned(),
                        provenance: None,
                    },
                ]
            );
        } else {
            assert_eq!(params.wake, Some(true));
            assert_eq!(params.dedup_key, None);
            assert_eq!(
                params.content,
                vec![ContentBlockDto::Text {
                    text: "hello".to_owned(),
                    provenance: None,
                }]
            );
        }
        let response = JsonRpcResponse::success_typed(request.id.clone(), &server_send_result)
            .expect("response");
        peer.write_response(&response);
        peer.wait_for_eof();
    });

    let with_flags = run_cli(
        &[
            "--socket",
            path_str(&socket),
            "thread",
            "send",
            THREAD_ID,
            "--text",
            "first",
            "--text",
            "second",
            "--no-wake",
            "--dedup-key",
            "dedup-1",
        ],
        &[],
        None,
    );
    let with_defaults = run_cli(
        &[
            "--socket",
            path_str(&socket),
            "thread",
            "send",
            THREAD_ID,
            "--text",
            "hello",
        ],
        &[],
        None,
    );
    server.finish();

    assert_success(&with_flags, &json_line!(&send_result));
    assert_success(&with_defaults, &json_line!(&send_result));
}

#[test]
fn thread_subscribe_prints_replay_events_but_not_replay_complete() {
    // INV-PROTO-4: the CLI preserves the server push order of replayed
    // v0.thread.event notifications, treats v0.thread.replay_complete as an
    // internal control marker (never printed to stdout), and without --follow
    // exits immediately after that marker.
    let dir = TempDir::new();
    let socket = dir.path().join("s.sock");
    let result = ThreadSubscribeResult {
        subscription_id: SUBSCRIPTION_ID.to_owned(),
        thread_id: THREAD_ID.to_owned(),
        cursor: 10,
    };
    let replay_1 = turn_started_params(SUBSCRIPTION_ID, THREAD_ID, 5);
    let replay_2 = turn_started_params(SUBSCRIPTION_ID, THREAD_ID, 8);
    let live = turn_started_params(SUBSCRIPTION_ID, THREAD_ID, 11);
    let empty_result = ThreadSubscribeResult {
        subscription_id: SUBSCRIPTION_ID.to_owned(),
        thread_id: THREAD_ID.to_owned(),
        cursor: 0,
    };
    let server_result = result.clone();
    let server_replay_1 = replay_1.clone();
    let server_replay_2 = replay_2.clone();
    let server_live = live.clone();
    let server_empty_result = empty_result.clone();
    let server = Server::start_at(&socket, 2, move |mut peer, index| {
        let request = peer.read_request();
        assert_eq!(request.method, METHOD_THREAD_SUBSCRIBE);
        let params: ThreadSubscribeParams = request.params_as().expect("subscribe params");
        assert_eq!(params.thread_id, THREAD_ID);
        if index == 0 {
            assert_eq!(params.after_seq, Some(4));
            let response = JsonRpcResponse::success_typed(request.id.clone(), &server_result)
                .expect("response");
            let replay_1 = server_replay_1
                .clone()
                .into_notification()
                .expect("notification");
            let replay_2 = server_replay_2
                .clone()
                .into_notification()
                .expect("notification");
            let complete = replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 10)
                .into_notification()
                .expect("notification");
            let live = server_live
                .clone()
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
        } else {
            assert_eq!(params.after_seq, None);
            let response = JsonRpcResponse::success_typed(request.id.clone(), &server_empty_result)
                .expect("response");
            let complete = replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 0)
                .into_notification()
                .expect("notification");
            let mut bytes = encode_line(&response).expect("response line");
            bytes.extend(encode_line(&complete).expect("complete line"));
            peer.write_raw(&bytes).expect("write empty replay burst");
        }
        peer.wait_for_eof();
    });

    let with_after_seq = run_cli(
        &[
            "--socket",
            path_str(&socket),
            "thread",
            "subscribe",
            THREAD_ID,
            "--after-seq",
            "4",
        ],
        &[],
        None,
    );
    let without_after_seq = run_cli(
        &[
            "--socket",
            path_str(&socket),
            "thread",
            "subscribe",
            THREAD_ID,
        ],
        &[],
        None,
    );
    server.finish();

    let expected = format!(
        "{}{}{}",
        json_line!(&result),
        json_line!(&replay_1.clone().into_notification().expect("notification")),
        json_line!(&replay_2.clone().into_notification().expect("notification")),
    );
    assert_success(&with_after_seq, &expected);
    assert!(stdout(&with_after_seq).contains("\"method\":\"v0.thread.event\""));
    assert!(!stdout(&with_after_seq).contains("replay_complete"));
    assert!(!stdout(&with_after_seq).contains("\"seq\":11"));

    assert_success(&without_after_seq, &json_line!(&empty_result));
}

#[test]
fn thread_subscribe_follow_streams_live_events_until_clean_eof() {
    let dir = TempDir::new();
    let socket = dir.path().join("s.sock");
    let result = ThreadSubscribeResult {
        subscription_id: SUBSCRIPTION_ID.to_owned(),
        thread_id: THREAD_ID.to_owned(),
        cursor: 0,
    };
    let live = turn_started_params(SUBSCRIPTION_ID, THREAD_ID, 1);
    let server_result = result.clone();
    let server_live = live.clone();
    let server = Server::start_at(&socket, 3, move |mut peer, index| {
        let request = peer.read_request();
        assert_eq!(request.method, METHOD_THREAD_SUBSCRIBE);
        let params: ThreadSubscribeParams = request.params_as().expect("subscribe params");
        assert_eq!(params.thread_id, THREAD_ID);
        assert_eq!(params.after_seq, None);
        let response =
            JsonRpcResponse::success_typed(request.id.clone(), &server_result).expect("response");
        match index {
            0 => {
                peer.write_response(&response);
                let complete = replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 0)
                    .into_notification()
                    .expect("notification");
                peer.write_raw(&encode_line(&complete).expect("complete line"))
                    .expect("write complete");
                thread::sleep(Duration::from_millis(100));
                let live = server_live
                    .clone()
                    .into_notification()
                    .expect("notification");
                peer.write_raw(&encode_line(&live).expect("live line"))
                    .expect("write live event");
            }
            1 => {
                // EOF before this subscription's replay_complete is an error.
                peer.write_response(&response);
                thread::sleep(Duration::from_millis(100));
            }
            2 => {
                // A partial line after replay_complete is a framing/transport error.
                peer.write_response(&response);
                let complete = replay_complete_params(SUBSCRIPTION_ID, THREAD_ID, 0)
                    .into_notification()
                    .expect("notification");
                peer.write_raw(&encode_line(&complete).expect("complete line"))
                    .expect("write complete");
                peer.write_raw(b"{\"jsonrpc\":\"2.0\"")
                    .expect("write partial");
                thread::sleep(Duration::from_millis(100));
            }
            other => panic!("unexpected connection index {other}"),
        }
    });

    let followed = run_cli(
        &[
            "--socket",
            path_str(&socket),
            "thread",
            "subscribe",
            THREAD_ID,
            "--follow",
        ],
        &[],
        None,
    );
    let early_eof = run_cli(
        &[
            "--socket",
            path_str(&socket),
            "thread",
            "subscribe",
            THREAD_ID,
            "--follow",
        ],
        &[],
        None,
    );
    let partial_eof = run_cli(
        &[
            "--socket",
            path_str(&socket),
            "thread",
            "subscribe",
            THREAD_ID,
            "--follow",
        ],
        &[],
        None,
    );
    server.finish();

    let expected = format!(
        "{}{}",
        json_line!(&result),
        json_line!(&live.clone().into_notification().expect("notification")),
    );
    assert_success(&followed, &expected);
    assert!(!stdout(&followed).contains("replay_complete"));

    assert_eq!(early_eof.status.code(), Some(1));
    assert_eq!(stdout(&early_eof), json_line!(&result));
    assert!(
        stderr(&early_eof).contains("EOF"),
        "stderr: {}",
        stderr(&early_eof)
    );

    assert_eq!(partial_eof.status.code(), Some(1));
    assert_eq!(stdout(&partial_eof), json_line!(&result));
    assert!(
        stderr(&partial_eof).contains("incomplete NDJSON line"),
        "stderr: {}",
        stderr(&partial_eof)
    );
}

#[test]
fn rpc_and_transport_errors_write_stderr_and_exit_one() {
    let dir = TempDir::new();
    let socket = dir.path().join("s.sock");
    let server = Server::start_at(&socket, 3, |mut peer, index| {
        let request = peer.read_request();
        let error = match index {
            0 => RpcError::application(APP_NOT_FOUND, "missing bot", "bot_not_found", false),
            1 => RpcError::application(APP_UNAVAILABLE, "try later", "unavailable", true),
            2 => RpcError::new(INVALID_PARAMS, "bad params"),
            other => panic!("unexpected connection index {other}"),
        };
        peer.write_response(&JsonRpcResponse::error(request.id.clone(), error));
        peer.wait_for_eof();
    });

    let not_found = run_cli(
        &["--socket", path_str(&socket), "bot", "get", BOT_ID],
        &[],
        None,
    );
    let unavailable = run_cli(
        &["--socket", path_str(&socket), "thread", "get", THREAD_ID],
        &[],
        None,
    );
    let standard = run_cli(
        &["--socket", path_str(&socket), "bot", "get", BOT_ID],
        &[],
        None,
    );
    server.finish();

    assert_eq!(not_found.status.code(), Some(1));
    assert_eq!(stdout(&not_found), "");
    let not_found_err = stderr(&not_found);
    assert!(not_found_err.contains("-32001"), "stderr: {not_found_err}");
    assert!(
        not_found_err.contains("agos_code=bot_not_found"),
        "stderr: {not_found_err}"
    );
    assert!(
        not_found_err.contains("retryable=false"),
        "stderr: {not_found_err}"
    );
    assert!(
        not_found_err.contains("missing bot"),
        "stderr: {not_found_err}"
    );

    assert_eq!(unavailable.status.code(), Some(1));
    assert_eq!(stdout(&unavailable), "");
    let unavailable_err = stderr(&unavailable);
    assert!(
        unavailable_err.contains("-32004"),
        "stderr: {unavailable_err}"
    );
    assert!(
        unavailable_err.contains("agos_code=unavailable"),
        "stderr: {unavailable_err}"
    );
    assert!(
        unavailable_err.contains("retryable=true"),
        "stderr: {unavailable_err}"
    );
    assert!(
        unavailable_err.contains("try later"),
        "stderr: {unavailable_err}"
    );

    assert_eq!(standard.status.code(), Some(1));
    assert_eq!(stdout(&standard), "");
    let standard_err = stderr(&standard);
    assert!(standard_err.contains("-32602"), "stderr: {standard_err}");
    assert!(
        standard_err.contains("bad params"),
        "stderr: {standard_err}"
    );
    assert!(
        !standard_err.contains("agos_code"),
        "stderr: {standard_err}"
    );

    let missing_socket = dir.path().join("missing").join("agos.sock");
    let transport = run_cli(
        &["--socket", path_str(&missing_socket), "bot", "get", BOT_ID],
        &[],
        None,
    );
    assert_eq!(transport.status.code(), Some(1));
    assert_eq!(stdout(&transport), "");
    let transport_err = stderr(&transport);
    assert!(
        transport_err.contains("I/O error during connect"),
        "stderr: {transport_err}"
    );
}

#[test]
fn socket_resolution_follows_cli_env_home_and_cwd_precedence() {
    let root = TempDir::new();
    let expected = json_line!(&bot_get_result());
    let missing_home = root.path().join("missing-home");
    let missing_socket = root.path().join("missing-env.sock");

    // --socket wins over AGOS_SOCKET and --home.
    let cli_socket = root.path().join("cli.sock");
    let server = start_bot_get_server(&cli_socket);
    let output = run_cli(
        &[
            "--socket",
            path_str(&cli_socket),
            "--home",
            path_str(&missing_home),
            "bot",
            "get",
            BOT_ID,
        ],
        &[("AGOS_SOCKET", path_str(&missing_socket))],
        None,
    );
    server.finish();
    assert_success(&output, &expected);

    // AGOS_SOCKET wins over --home.
    let env_socket = root.path().join("env.sock");
    let server = start_bot_get_server(&env_socket);
    let output = run_cli(
        &["--home", path_str(&missing_home), "bot", "get", BOT_ID],
        &[("AGOS_SOCKET", path_str(&env_socket))],
        None,
    );
    server.finish();
    assert_success(&output, &expected);

    // --home wins over AGOS_HOME, derives <home>/run/agos.sock, and ignores config.toml.
    let cli_home = root.path().join("cli-home");
    fs::create_dir_all(cli_home.join("run")).expect("create cli home run dir");
    fs::write(
        cli_home.join("config.toml"),
        "socket = \"ignored/config.sock\"\n",
    )
    .expect("write ignored config.toml");
    let cli_home_socket = cli_home.join("run").join("agos.sock");
    let server = start_bot_get_server(&cli_home_socket);
    let output = run_cli(
        &["--home", path_str(&cli_home), "bot", "get", BOT_ID],
        &[("AGOS_HOME", path_str(&root.path().join("env-home-missing")))],
        None,
    );
    server.finish();
    assert_success(&output, &expected);

    // AGOS_HOME derives <home>/run/agos.sock.
    let env_home = root.path().join("env-home");
    fs::create_dir_all(env_home.join("run")).expect("create env home run dir");
    let env_home_socket = env_home.join("run").join("agos.sock");
    let server = start_bot_get_server(&env_home_socket);
    let output = run_cli(
        &["bot", "get", BOT_ID],
        &[("AGOS_HOME", path_str(&env_home))],
        None,
    );
    server.finish();
    assert_success(&output, &expected);

    // Relative --socket resolves against the process current working directory.
    let cwd = root.path().join("cwd");
    fs::create_dir_all(&cwd).expect("create cwd");
    let relative_socket = cwd.join("relative.sock");
    let server = start_bot_get_server(&relative_socket);
    let output = run_cli(
        &["--socket", "relative.sock", "bot", "get", BOT_ID],
        &[("AGOS_SOCKET", path_str(&missing_socket))],
        Some(&cwd),
    );
    server.finish();
    assert_success(&output, &expected);

    // Relative AGOS_SOCKET resolves against cwd and wins over --home.
    let relative_env_socket = cwd.join("env-relative.sock");
    let server = start_bot_get_server(&relative_env_socket);
    let output = run_cli(
        &["--home", path_str(&missing_home), "bot", "get", BOT_ID],
        &[("AGOS_SOCKET", "env-relative.sock")],
        Some(&cwd),
    );
    server.finish();
    assert_success(&output, &expected);

    // Platform default home derives <home>/run/agos.sock. The default path can
    // exceed the UDS path limit on macOS, so assert the attempted path from the
    // connection error instead of binding it.
    let platform_root = TempDir::new();
    let fake_home = platform_root.path().join("home");
    fs::create_dir_all(&fake_home).expect("create fake HOME");
    let default_env = PathEnv {
        agos_home: None,
        agos_socket: None,
        home_dir: Some(fake_home.clone()),
        xdg_state_home: None,
    };
    let default_home = default_home_dir(&default_env).expect("resolve default home");
    let default_socket = socket_path_for_home(&default_home);
    let output = run_cli(
        &["bot", "get", BOT_ID],
        &[("HOME", path_str(&fake_home))],
        None,
    );
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(stdout(&output), "");
    assert!(
        stderr(&output).contains(path_str(&default_socket)),
        "stderr: {}",
        stderr(&output)
    );
}
