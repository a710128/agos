//! End-to-end tests for the `agos` CLI binary against a local fake UDS server.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/protocol.md

use agos_client::{
    APP_NOT_FOUND, APP_UNAVAILABLE, BotCreateParams, BotGetParams, INVALID_PARAMS, JsonRpcResponse,
    METHOD_BOT_CREATE, METHOD_BOT_GET, METHOD_THREAD_CREATE, METHOD_THREAD_GET, METHOD_THREAD_SEND,
    METHOD_THREAD_SUBSCRIBE, PathEnv, RpcError, ThreadCreateParams, ThreadGetParams,
    ThreadSendParams, ThreadSubscribeParams, default_home_dir, encode_line, socket_path_for_home,
};
use agos_testkit::{
    BOT_ID, ChildGuard, FakeUdsServer as Server, MESSAGE_ID, SUBSCRIPTION_ID, THREAD_ID, TempDir,
    bot_create_result, bot_get_result, content_text, thread_create_result, thread_get_result,
    thread_send_result, thread_subscribe_result, turn_started_params, wait_until, write_file,
};
use std::fs;
use std::io::Read;
use std::path::Path;
use std::process::{Command, ExitStatus, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const CLI_TIMEOUT: Duration = Duration::from_secs(10);

macro_rules! json_line {
    ($value:expr) => {
        String::from_utf8(encode_line($value).expect("encode expected JSON line"))
            .expect("expected JSON line is valid UTF-8")
    };
}

fn cli_command(args: &[&str], envs: &[(&str, &str)], cwd: Option<&Path>) -> Command {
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
    command
}

fn lock_bytes(mutex: &Mutex<Vec<u8>>) -> std::sync::MutexGuard<'_, Vec<u8>> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct CapturedCli {
    child: ChildGuard,
    stdout: Arc<Mutex<Vec<u8>>>,
    stderr: Arc<Mutex<Vec<u8>>>,
    stdout_reader: Option<JoinHandle<()>>,
    stderr_reader: Option<JoinHandle<()>>,
}

impl CapturedCli {
    fn spawn(args: &[&str], envs: &[(&str, &str)], cwd: Option<&Path>) -> Self {
        let mut child = ChildGuard::spawn_piped(cli_command(args, envs, cwd)).expect("spawn agos");
        let mut stdout_pipe = child.child_mut().stdout.take().expect("piped stdout");
        let mut stderr_pipe = child.child_mut().stderr.take().expect("piped stderr");
        let stdout = Arc::new(Mutex::new(Vec::new()));
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let stdout_sink = Arc::clone(&stdout);
        let stdout_reader = thread::spawn(move || {
            let mut chunk = [0_u8; 4096];
            while let Ok(read) = stdout_pipe.read(&mut chunk) {
                if read == 0 {
                    break;
                }
                lock_bytes(&stdout_sink).extend_from_slice(&chunk[..read]);
            }
        });
        let stderr_sink = Arc::clone(&stderr);
        let stderr_reader = thread::spawn(move || {
            let mut chunk = [0_u8; 4096];
            while let Ok(read) = stderr_pipe.read(&mut chunk) {
                if read == 0 {
                    break;
                }
                lock_bytes(&stderr_sink).extend_from_slice(&chunk[..read]);
            }
        });
        Self {
            child,
            stdout,
            stderr,
            stdout_reader: Some(stdout_reader),
            stderr_reader: Some(stderr_reader),
        }
    }

    fn wait_for_stdout_line(&self, timeout: Duration, description: &str) {
        wait_until(timeout, description, || {
            lock_bytes(&self.stdout).ends_with(b"\n")
        });
    }

    fn wait_with_timeout(self, timeout: Duration, description: &str) -> Output {
        let CapturedCli {
            mut child,
            stdout,
            stderr,
            stdout_reader,
            stderr_reader,
        } = self;
        let mut status: Option<ExitStatus> = None;
        wait_until(timeout, description, || {
            status = child.try_wait().expect("poll agos child");
            status.is_some()
        });
        let status = status.expect("agos child exit status");
        drop(child);
        if let Some(handle) = stdout_reader {
            handle.join().expect("agos stdout reader");
        }
        if let Some(handle) = stderr_reader {
            handle.join().expect("agos stderr reader");
        }
        let stdout = lock_bytes(&stdout).clone();
        let stderr = lock_bytes(&stderr).clone();
        Output {
            status,
            stdout,
            stderr,
        }
    }
}

fn run_cli(args: &[&str], envs: &[(&str, &str)], cwd: Option<&Path>) -> Output {
    CapturedCli::spawn(args, envs, cwd).wait_with_timeout(CLI_TIMEOUT, "agos CLI command")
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
    assert!(stdout(&help).contains("bot delete"));
    assert!(stdout(&help).contains("thread subscribe"));
    assert!(stdout(&help).contains("thread terminate"));
    assert!(stdout(&help).contains("thread delete"));
    assert!(stdout(&help).contains("thread interrupt"));
    assert!(stdout(&help).contains("thread background"));
    assert!(stdout(&help).contains("thread inbox"));
    assert!(stdout(&help).contains("thread inbox cancel"));
    assert!(stdout(&help).contains("scheduler metrics"));
    assert!(stdout(&help).contains("--priority"));
    assert!(stdout(&help).contains("--delivery"));
    assert!(stdout(&help).contains("--resume"));
    assert!(stdout(&help).contains("--socket"));
    assert!(stdout(&help).contains("--home"));
    assert!(!stdout(&help).contains("after-seq"));
    assert!(!stdout(&help).contains("unsubscribe"));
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
        (
            &[
                "thread",
                "send",
                THREAD_ID,
                "--text",
                "x",
                "--delivery",
                "later",
            ],
            "invalid value 'later' for --delivery",
        ),
        (
            &["bot", "create", "--priority", "256"],
            "invalid value '256' for --priority",
        ),
        (
            &["bot", "create", "--priority", "-1"],
            "invalid value '-1' for --priority",
        ),
        (&["bot", "delete"], "requires BOT_ID"),
        (&["thread", "terminate"], "requires THREAD_ID"),
        (&["thread", "delete"], "requires THREAD_ID"),
        (&["thread", "interrupt"], "requires THREAD_ID"),
        (&["thread", "background"], "requires THREAD_ID"),
        (&["thread", "inbox"], "requires THREAD_ID"),
        (
            &["thread", "inbox", "cancel", THREAD_ID],
            "requires THREAD_ID MESSAGE_ID",
        ),
        (
            &["thread", "inbox", "steer"],
            "requires THREAD_ID MESSAGE_ID",
        ),
        (
            &["thread", "inbox", "queue", THREAD_ID],
            "requires THREAD_ID MESSAGE_ID",
        ),
        (&["scheduler"], "missing scheduler subcommand"),
        (&["scheduler", "unknown"], "unknown scheduler subcommand"),
        (
            &["scheduler", "metrics", "extra"],
            "unexpected argument 'extra'",
        ),
        (&["thread", "subscribe"], "requires THREAD_ID"),
        (
            &["thread", "subscribe", THREAD_ID, "--after-seq", "0"],
            "unknown option '--after-seq'",
        ),
        (
            &[
                "thread",
                "subscribe",
                THREAD_ID,
                "--after-seq",
                "18446744073709551616",
            ],
            "unknown option '--after-seq'",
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
    let socket = dir.join("s.sock");
    let result = bot_create_result();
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
    let socket = dir.join("s.sock");
    let bot_result = bot_get_result();
    let thread_result = thread_create_result();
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
    let socket = dir.join("s.sock");
    let send_result = thread_send_result();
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
                vec![content_text("first"), content_text("second")]
            );
        } else {
            assert_eq!(params.wake, Some(true));
            assert_eq!(params.dedup_key, None);
            assert_eq!(params.content, vec![content_text("hello")]);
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
fn thread_subscribe_prints_live_events_without_replay_and_rejects_after_seq() {
    // INV-PROTO-4: subscribe accepts only thread_id, returns {subscription_id,
    // thread_id} with no cursor, emits no replay_complete, and CLI without
    // --follow exits immediately after the subscribe result.
    let dir = TempDir::new();
    let socket = dir.join("s.sock");
    let result = thread_subscribe_result(SUBSCRIPTION_ID, THREAD_ID);
    let server_result = result.clone();
    let server = Server::start_at(&socket, 1, move |mut peer, _| {
        let request = peer.read_request();
        assert_eq!(request.method, METHOD_THREAD_SUBSCRIBE);
        let params: ThreadSubscribeParams = request.params_as().expect("subscribe params");
        assert_eq!(params.thread_id, THREAD_ID);
        let response =
            JsonRpcResponse::success_typed(request.id.clone(), &server_result).expect("response");
        peer.write_response(&response);
        peer.wait_for_eof();
    });

    let subscribed = run_cli(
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
    server.finish();

    assert_success(&subscribed, &json_line!(&result));
    assert!(!stdout(&subscribed).contains("replay_complete"));
    assert!(!stdout(&subscribed).contains("cursor"));
    assert_eq!(with_after_seq.status.code(), Some(2));
    assert_eq!(stdout(&with_after_seq), "");
    assert!(
        stderr(&with_after_seq).contains("unknown option '--after-seq'"),
        "stderr: {}",
        stderr(&with_after_seq)
    );
}

#[test]
fn thread_subscribe_follow_streams_live_events_until_clean_eof() {
    let dir = TempDir::new();
    let socket = dir.join("s.sock");
    let result = thread_subscribe_result(SUBSCRIPTION_ID, THREAD_ID);
    let live = turn_started_params(SUBSCRIPTION_ID, THREAD_ID);
    let server_result = result.clone();
    let server_live = live.clone();
    let release_follow = Arc::new(AtomicBool::new(false));
    let release_early_eof = Arc::new(AtomicBool::new(false));
    let release_partial_eof = Arc::new(AtomicBool::new(false));
    let server_release_follow = Arc::clone(&release_follow);
    let server_release_early_eof = Arc::clone(&release_early_eof);
    let server_release_partial_eof = Arc::clone(&release_partial_eof);
    let server = Server::start_at(&socket, 3, move |mut peer, index| {
        let request = peer.read_request();
        assert_eq!(request.method, METHOD_THREAD_SUBSCRIBE);
        let params: ThreadSubscribeParams = request.params_as().expect("subscribe params");
        assert_eq!(params.thread_id, THREAD_ID);
        let response =
            JsonRpcResponse::success_typed(request.id.clone(), &server_result).expect("response");
        match index {
            0 => {
                peer.write_response(&response);
                wait_until(
                    CLI_TIMEOUT,
                    "test observed follow subscribe response",
                    || server_release_follow.load(Ordering::SeqCst),
                );
                let live = server_live
                    .clone()
                    .into_notification()
                    .expect("notification");
                peer.write_raw(&encode_line(&live).expect("live line"))
                    .expect("write live event");
            }
            1 => {
                // Clean EOF during volatile follow is success.
                peer.write_response(&response);
                wait_until(
                    CLI_TIMEOUT,
                    "test observed early-eof subscribe response",
                    || server_release_early_eof.load(Ordering::SeqCst),
                );
            }
            2 => {
                // A partial line after subscribe result is a framing/transport error.
                peer.write_response(&response);
                peer.write_raw(b"{\"jsonrpc\":\"2.0\"")
                    .expect("write partial");
                wait_until(
                    CLI_TIMEOUT,
                    "test observed partial-eof subscribe response",
                    || server_release_partial_eof.load(Ordering::SeqCst),
                );
            }
            other => panic!("unexpected connection index {other}"),
        }
    });

    let subscribe_args = [
        "--socket",
        path_str(&socket),
        "thread",
        "subscribe",
        THREAD_ID,
        "--follow",
    ];

    let followed = CapturedCli::spawn(&subscribe_args, &[], None);
    followed.wait_for_stdout_line(CLI_TIMEOUT, "follow CLI printed subscribe response");
    release_follow.store(true, Ordering::SeqCst);
    let followed = followed.wait_with_timeout(CLI_TIMEOUT, "follow CLI exit");

    let early_eof = CapturedCli::spawn(&subscribe_args, &[], None);
    early_eof.wait_for_stdout_line(CLI_TIMEOUT, "early-eof CLI printed subscribe response");
    release_early_eof.store(true, Ordering::SeqCst);
    let early_eof = early_eof.wait_with_timeout(CLI_TIMEOUT, "early-eof CLI exit");

    let partial_eof = CapturedCli::spawn(&subscribe_args, &[], None);
    partial_eof.wait_for_stdout_line(CLI_TIMEOUT, "partial-eof CLI printed subscribe response");
    release_partial_eof.store(true, Ordering::SeqCst);
    let partial_eof = partial_eof.wait_with_timeout(CLI_TIMEOUT, "partial-eof CLI exit");

    server.finish();

    let expected = format!(
        "{}{}",
        json_line!(&result),
        json_line!(&live.clone().into_notification().expect("notification")),
    );
    assert_success(&followed, &expected);
    assert!(!stdout(&followed).contains("replay_complete"));

    // Clean EOF is success for the volatile stream.
    assert_success(&early_eof, &json_line!(&result));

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
    let socket = dir.join("s.sock");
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
    write_file(
        &cli_home.join("config.toml"),
        "socket = \"ignored/config.sock\"\n",
    );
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

#[test]
fn lifecycle_interrupt_background_inbox_and_metrics_commands_output_result_json() {
    let dir = TempDir::new();
    let socket = dir.join("s.sock");

    let bot_delete = agos_client::BotDeleteResult {
        affected_thread_ids: vec![THREAD_ID.to_owned()],
    };
    let terminate = agos_client::ThreadTerminateResult {
        affected_thread_ids: vec![THREAD_ID.to_owned()],
    };
    let delete = agos_client::ThreadDeleteResult {
        affected_thread_ids: vec![],
    };
    let interrupt = agos_client::ThreadInterruptResult { interrupted: true };
    let background = agos_client::ThreadBackgroundResult {
        backgrounded_job_ids: vec!["call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d".to_owned()],
    };
    let inbox_item = agos_client::InboxItemDto {
        id: MESSAGE_ID.to_owned(),
        thread_id: THREAD_ID.to_owned(),
        item_type: agos_client::InboxItemTypeDto::Synthetic,
        delivery: agos_client::DeliveryModeDto::Queue,
        wake: false,
        source: agos_client::MessageSourceDto::System,
        content: vec![agos_client::ContentBlockDto::Text {
            text: "queued".to_owned(),
            provenance: Some(agos_client::ProvenanceDto::System),
        }],
        dedup_key: "k".to_owned(),
        created_at: 12,
        metadata: None,
    };
    let inbox = agos_client::ThreadInboxResult {
        items: vec![inbox_item],
    };
    let cancel_result = agos_client::ThreadInboxCancelResult::default();
    let steer_result = agos_client::ThreadInboxSteerResult::default();
    let queue_result = agos_client::ThreadInboxQueueResult::default();
    let mut metrics = agos_client::SchedulerMetricsDto::default();
    metrics.queues.ready = 2;
    metrics.slots.global.used = 1;
    metrics.slots.pools.push(agos_client::PoolSlotMetricsDto {
        name: "mock".to_owned(),
        used: 1,
        limit: 0,
    });
    metrics.threads.running_model = 1;
    metrics.jobs.running = 1;
    metrics.wait_ms.total = 5;
    metrics.interrupt_count = 1;
    metrics.admission_rejected = 2;

    let server_bot_delete = bot_delete.clone();
    let server_terminate = terminate.clone();
    let server_delete = delete.clone();
    let server_interrupt = interrupt.clone();
    let server_background = background.clone();
    let server_inbox = inbox.clone();
    let server_cancel = cancel_result;
    let server_steer = steer_result;
    let server_queue = queue_result;
    let server_metrics = metrics.clone();
    let server = Server::start_at(&socket, 10, move |mut peer, index| {
        let request = peer.read_request();
        match index {
            0 => {
                assert_eq!(request.method, agos_client::METHOD_BOT_DELETE);
                let params: agos_client::BotDeleteParams =
                    request.params_as().expect("bot.delete params");
                assert_eq!(params.bot_id, BOT_ID);
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_bot_delete)
                        .expect("response"),
                );
            }
            1 => {
                assert_eq!(request.method, agos_client::METHOD_THREAD_TERMINATE);
                let params: agos_client::ThreadTerminateParams =
                    request.params_as().expect("thread.terminate params");
                assert_eq!(params.thread_id, THREAD_ID);
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_terminate)
                        .expect("response"),
                );
            }
            2 => {
                assert_eq!(request.method, agos_client::METHOD_THREAD_DELETE);
                let params: agos_client::ThreadDeleteParams =
                    request.params_as().expect("thread.delete params");
                assert_eq!(params.thread_id, THREAD_ID);
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_delete)
                        .expect("response"),
                );
            }
            3 => {
                assert_eq!(request.method, agos_client::METHOD_THREAD_INTERRUPT);
                let params: agos_client::ThreadInterruptParams =
                    request.params_as().expect("thread.interrupt params");
                assert_eq!(params.thread_id, THREAD_ID);
                assert!(params.resume());
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_interrupt)
                        .expect("response"),
                );
            }
            4 => {
                assert_eq!(request.method, agos_client::METHOD_THREAD_BACKGROUND);
                let params: agos_client::ThreadBackgroundParams =
                    request.params_as().expect("thread.background params");
                assert_eq!(params.thread_id, THREAD_ID);
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_background)
                        .expect("response"),
                );
            }
            5 => {
                assert_eq!(request.method, agos_client::METHOD_THREAD_INBOX);
                let params: agos_client::ThreadInboxParams =
                    request.params_as().expect("thread.inbox params");
                assert_eq!(params.thread_id, THREAD_ID);
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_inbox)
                        .expect("response"),
                );
            }
            6 => {
                assert_eq!(request.method, agos_client::METHOD_THREAD_INBOX_CANCEL);
                let params: agos_client::ThreadInboxCancelParams =
                    request.params_as().expect("inbox.cancel params");
                assert_eq!(params.thread_id, THREAD_ID);
                assert_eq!(params.inbox_id, MESSAGE_ID);
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_cancel)
                        .expect("response"),
                );
            }
            7 => {
                assert_eq!(request.method, agos_client::METHOD_THREAD_INBOX_STEER);
                let params: agos_client::ThreadInboxSteerParams =
                    request.params_as().expect("inbox.steer params");
                assert_eq!(params.thread_id, THREAD_ID);
                assert_eq!(params.inbox_id, MESSAGE_ID);
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_steer)
                        .expect("response"),
                );
            }
            8 => {
                assert_eq!(request.method, agos_client::METHOD_THREAD_INBOX_QUEUE);
                let params: agos_client::ThreadInboxQueueParams =
                    request.params_as().expect("inbox.queue params");
                assert_eq!(params.thread_id, THREAD_ID);
                assert_eq!(params.inbox_id, MESSAGE_ID);
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_queue)
                        .expect("response"),
                );
            }
            9 => {
                assert_eq!(request.method, agos_client::METHOD_SCHEDULER_METRICS);
                let _: agos_client::SchedulerMetricsParams =
                    request.params_as().expect("scheduler.metrics params");
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_metrics)
                        .expect("response"),
                );
            }
            other => panic!("unexpected connection index {other}"),
        }
        peer.wait_for_eof();
    });

    let s = path_str(&socket);
    let bot_delete_out = run_cli(&["--socket", s, "bot", "delete", BOT_ID], &[], None);
    let terminate_out = run_cli(
        &["--socket", s, "thread", "terminate", THREAD_ID],
        &[],
        None,
    );
    let delete_out = run_cli(&["--socket", s, "thread", "delete", THREAD_ID], &[], None);
    let interrupt_out = run_cli(
        &["--socket", s, "thread", "interrupt", THREAD_ID, "--resume"],
        &[],
        None,
    );
    let background_out = run_cli(
        &["--socket", s, "thread", "background", THREAD_ID],
        &[],
        None,
    );
    let inbox_out = run_cli(&["--socket", s, "thread", "inbox", THREAD_ID], &[], None);
    let cancel_out = run_cli(
        &[
            "--socket", s, "thread", "inbox", "cancel", THREAD_ID, MESSAGE_ID,
        ],
        &[],
        None,
    );
    let steer_out = run_cli(
        &[
            "--socket", s, "thread", "inbox", "steer", THREAD_ID, MESSAGE_ID,
        ],
        &[],
        None,
    );
    let queue_out = run_cli(
        &[
            "--socket", s, "thread", "inbox", "queue", THREAD_ID, MESSAGE_ID,
        ],
        &[],
        None,
    );
    let metrics_out = run_cli(&["--socket", s, "scheduler", "metrics"], &[], None);
    server.finish();

    assert_success(&bot_delete_out, &json_line!(&bot_delete));
    assert_success(&terminate_out, &json_line!(&terminate));
    assert_success(&delete_out, &json_line!(&delete));
    assert_success(&interrupt_out, &json_line!(&interrupt));
    assert_success(&background_out, &json_line!(&background));
    assert_success(&inbox_out, &json_line!(&inbox));
    assert_success(&cancel_out, "{}\n");
    assert_success(&steer_out, "{}\n");
    assert_success(&queue_out, "{}\n");
    assert_success(&metrics_out, &json_line!(&metrics));
    // scheduler metrics prints the pure result object, not a named wrapper.
    assert!(stdout(&metrics_out).starts_with("{\"queues\":"));
}

#[test]
fn bot_create_priority_and_thread_send_delivery_map_to_wire_params() {
    let dir = TempDir::new();
    let socket = dir.join("s.sock");
    let bot_result = bot_create_result();
    let send_result = thread_send_result();
    let server_bot = bot_result.clone();
    let server_send = send_result.clone();
    let server = Server::start_at(&socket, 2, move |mut peer, index| {
        let request = peer.read_request();
        match index {
            0 => {
                assert_eq!(request.method, METHOD_BOT_CREATE);
                let params: BotCreateParams = request.params_as().expect("bot.create params");
                assert_eq!(params.name.as_deref(), Some("priority-bot"));
                assert_eq!(params.priority, Some(7));
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_bot)
                        .expect("response"),
                );
            }
            1 => {
                assert_eq!(request.method, METHOD_THREAD_SEND);
                let params: ThreadSendParams = request.params_as().expect("thread.send params");
                assert_eq!(params.delivery, Some(agos_client::DeliveryModeDto::Queue));
                assert_eq!(params.wake, Some(true));
                peer.write_response(
                    &JsonRpcResponse::success_typed(request.id.clone(), &server_send)
                        .expect("response"),
                );
            }
            other => panic!("unexpected connection index {other}"),
        }
        peer.wait_for_eof();
    });

    let s = path_str(&socket);
    let bot_out = run_cli(
        &[
            "--socket",
            s,
            "bot",
            "create",
            "--name",
            "priority-bot",
            "--priority",
            "7",
        ],
        &[],
        None,
    );
    let send_out = run_cli(
        &[
            "--socket",
            s,
            "thread",
            "send",
            THREAD_ID,
            "--text",
            "hello",
            "--delivery",
            "queue",
        ],
        &[],
        None,
    );
    server.finish();

    assert_success(&bot_out, &json_line!(&bot_result));
    assert_success(&send_out, &json_line!(&send_result));
}
