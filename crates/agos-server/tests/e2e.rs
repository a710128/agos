//! Real-binary end-to-end tests: the `agos-server` binary and the `agos` CLI
//! binary communicate over a Unix domain socket using the v0 JSON-RPC protocol.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/protocol.md,
//! docs/architecture/persistence.md, docs/architecture/models.md

use agos_domain::{EventKind, MessageId, ThreadId};
use agos_model::{FinishReason, MockOutcome, MockScript, RequestExpectation};
use agos_protocol::{ThreadEventDto, ThreadEventParams, TurnStreamValidator};
use agos_storage::{EventQuery, Storage};
use agos_testkit::{BOT_ID, ChildGuard, THREAD_ID, TempDir, wait_until, write_file};
use serde_json::{Value, json};
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::unix::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);
const EXAMPLE_MOCK_ECHO: &str = include_str!("../../../examples/mock-echo.json");

struct Binaries {
    server: PathBuf,
    cli: PathBuf,
}

fn discover_binaries() -> Binaries {
    let server = PathBuf::from(env!("CARGO_BIN_EXE_agos-server"));
    assert!(
        server.is_file(),
        "missing agos-server binary at {}; run cargo test --workspace or cargo xtask check to build all workspace binaries first",
        server.display()
    );
    let cli = server
        .parent()
        .expect("agos-server binary path has a parent directory")
        .join(format!("agos{}", std::env::consts::EXE_SUFFIX));
    assert!(
        cli.is_file(),
        "missing agos CLI binary at {} (expected next to {}); build all workspace binaries with cargo test --workspace or cargo xtask check before running cargo test -p agos-server --test e2e",
        cli.display(),
        server.display()
    );
    Binaries { server, cli }
}

fn isolate_env(command: &mut Command, fake_home: &Path) {
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("AGOS_") {
            command.env_remove(key);
        }
    }
    command.env_remove("XDG_STATE_HOME");
    command.env("HOME", fake_home);
}

struct Harness {
    bins: Binaries,
    temp: TempDir,
    home: PathBuf,
    fake_home: PathBuf,
    socket: PathBuf,
}

impl Harness {
    fn new(prefix: &str) -> Self {
        let bins = discover_binaries();
        let temp = TempDir::with_prefix(prefix);
        let home = temp.join("home");
        let fake_home = temp.join("user-home");
        fs::create_dir_all(&fake_home).expect("create fake HOME");
        let socket = home.join("run").join("agos.sock");
        Self {
            bins,
            temp,
            home,
            fake_home,
            socket,
        }
    }

    fn home_arg(&self) -> &str {
        self.home.to_str().expect("temp home path is valid UTF-8")
    }

    fn write_script(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.temp.join(name);
        write_file(&path, contents);
        path
    }

    fn cli_command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(&self.bins.cli);
        isolate_env(&mut command, &self.fake_home);
        command.args(args);
        command
    }

    fn run_cli(&self, args: &[&str]) -> ProcessOutput {
        let description = format!("agos CLI command {args:?}");
        Captured::spawn(self.cli_command(args)).finish(TIMEOUT, &description)
    }

    fn run_cli_env(&self, args: &[&str], envs: &[(&str, &str)]) -> ProcessOutput {
        let mut command = self.cli_command(args);
        for (key, value) in envs {
            command.env(key, value);
        }
        let description = format!("agos CLI command {args:?}");
        Captured::spawn(command).finish(TIMEOUT, &description)
    }

    fn spawn_cli(&self, args: &[&str]) -> Captured {
        Captured::spawn(self.cli_command(args))
    }

    fn cli_success_output(&self, args: &[&str]) -> ProcessOutput {
        let output = self.run_cli(args);
        assert_success_output(&output, &format!("agos {args:?}"));
        output
    }

    fn cli_ok_env_single(&self, args: &[&str], envs: &[(&str, &str)]) -> Value {
        let output = self.run_cli_env(args, envs);
        assert_success_output(&output, &format!("agos {args:?} env {envs:?}"));
        let mut lines = parse_json_lines(&output.stdout);
        assert_eq!(
            lines.len(),
            1,
            "agos {args:?} env {envs:?} expected one JSON result line, got {lines:?}"
        );
        lines.remove(0)
    }

    fn cli_ok(&self, args: &[&str]) -> Vec<Value> {
        parse_json_lines(&self.cli_success_output(args).stdout)
    }

    fn cli_ok_single(&self, args: &[&str]) -> Value {
        let mut lines = self.cli_ok(args);
        assert_eq!(
            lines.len(),
            1,
            "agos {args:?} expected one JSON result line, got {lines:?}"
        );
        lines.remove(0)
    }

    fn assert_cli_error(&self, args: &[&str], expected_code: i32, fragments: &[&str]) -> String {
        let output = self.run_cli(args);
        assert_eq!(
            output.status.code(),
            Some(expected_code),
            "agos {args:?} exit code mismatch; stdout: {:?} stderr: {}",
            output.stdout,
            output.stderr
        );
        assert_eq!(
            output.stdout, "",
            "agos {args:?} error must not write stdout"
        );
        for fragment in fragments {
            assert!(
                output.stderr.contains(fragment),
                "agos {args:?} stderr missing {fragment:?}: {}",
                output.stderr
            );
        }
        output.stderr
    }

    fn wait_history(
        &self,
        thread_id: &str,
        description: &str,
        ready: impl Fn(&Value) -> bool,
    ) -> Value {
        let mut result = Value::Null;
        wait_until(TIMEOUT, description, || {
            let get = self.cli_ok_single(&["--home", self.home_arg(), "thread", "get", thread_id]);
            if ready(&get) {
                result = get;
                true
            } else {
                false
            }
        });
        result
    }

    fn start_server(&self, label: &str, script: &Path) -> TestServer {
        let home = self.home.clone();
        let socket = self.socket.clone();
        let script = script.to_path_buf();
        self.start_server_with(label, &socket, move |command| {
            command.arg("--home").arg(&home);
            command.arg("--mock-script").arg(&script);
        })
    }

    fn start_server_from_config(&self, label: &str) -> TestServer {
        let home = self.home.clone();
        let socket = self.socket.clone();
        self.start_server_with(label, &socket, move |command| {
            command.arg("--home").arg(&home);
        })
    }

    fn start_server_from_env_home(&self, label: &str, script: &Path) -> TestServer {
        let home = self.home.clone();
        let socket = self.socket.clone();
        let script = script.to_path_buf();
        self.start_server_with(label, &socket, move |command| {
            command.env("AGOS_HOME", &home);
            command.env("AGOS_MOCK_SCRIPT", &script);
        })
    }

    fn start_server_with_env_script(
        &self,
        label: &str,
        relative_script: &str,
        cwd: &Path,
    ) -> TestServer {
        let home = self.home.clone();
        let socket = self.socket.clone();
        let relative_script = relative_script.to_owned();
        let cwd = cwd.to_path_buf();
        self.start_server_with(label, &socket, move |command| {
            command.arg("--home").arg(&home);
            command.env("AGOS_MOCK_SCRIPT", relative_script);
            command.current_dir(cwd);
        })
    }

    fn start_server_with(
        &self,
        label: &str,
        socket: &Path,
        configure: impl FnOnce(&mut Command),
    ) -> TestServer {
        let mut command = Command::new(&self.bins.server);
        isolate_env(&mut command, &self.fake_home);
        let stdout_path = self.temp.path().join(format!("{label}.stdout"));
        let stderr_path = self.temp.path().join(format!("{label}.stderr"));
        command
            .stdout(Stdio::from(File::create(&stdout_path).unwrap_or_else(
                |error| {
                    panic!(
                        "create server stdout log {}: {error}",
                        stdout_path.display()
                    )
                },
            )))
            .stderr(Stdio::from(File::create(&stderr_path).unwrap_or_else(
                |error| {
                    panic!(
                        "create server stderr log {}: {error}",
                        stderr_path.display()
                    )
                },
            )));
        configure(&mut command);
        let mut child = ChildGuard::spawn(command)
            .unwrap_or_else(|error| panic!("spawn agos-server {label}: {error}"));
        let description = format!("agos-server {label} listening on {}", socket.display());
        wait_until(TIMEOUT, &description, || {
            match child.try_wait() {
                Ok(Some(status)) => {
                    let stderr = read_log(&stderr_path);
                    panic!("agos-server {label} exited early with {status}; stderr: {stderr}");
                }
                Ok(None) => {}
                Err(error) => panic!("poll agos-server {label}: {error}"),
            }
            std::os::unix::net::UnixStream::connect(socket).is_ok()
        });
        TestServer {
            child,
            socket: socket.to_path_buf(),
            stdout_path,
        }
    }

    fn run_server_once(&self, args: &[&str]) -> ProcessOutput {
        let mut command = Command::new(&self.bins.server);
        isolate_env(&mut command, &self.fake_home);
        command.args(args);
        let description = format!("agos-server one-shot command {args:?}");
        Captured::spawn(command).finish(TIMEOUT, &description)
    }
}

struct TestServer {
    child: ChildGuard,
    socket: PathBuf,
    stdout_path: PathBuf,
}

impl TestServer {
    fn socket_path(&self) -> &Path {
        &self.socket
    }

    fn stdout(&self) -> String {
        read_log(&self.stdout_path)
    }

    fn is_running(&mut self) -> bool {
        self.child
            .try_wait()
            .expect("poll agos-server process")
            .is_none()
    }

    fn kill_hard(&mut self) -> ExitStatus {
        self.child.kill().expect("SIGKILL agos-server");
        let status = self.child.wait().expect("reap agos-server");
        assert!(
            !status.success(),
            "SIGKILLed agos-server must not exit successfully"
        );
        status
    }
}

struct ProcessOutput {
    status: ExitStatus,
    stdout: String,
    stderr: String,
}

struct Captured {
    child: ChildGuard,
    stdout: Arc<Mutex<Vec<u8>>>,
    stderr: Arc<Mutex<Vec<u8>>>,
    stdout_reader: Option<JoinHandle<()>>,
    stderr_reader: Option<JoinHandle<()>>,
}

impl Captured {
    fn spawn(command: Command) -> Self {
        let mut child = ChildGuard::spawn_piped(command)
            .unwrap_or_else(|error| panic!("spawn command: {error}"));
        let stdout_pipe = child.child_mut().stdout.take().expect("piped stdout");
        let stderr_pipe = child.child_mut().stderr.take().expect("piped stderr");
        let stdout = Arc::new(Mutex::new(Vec::new()));
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let stdout_reader = spawn_reader(stdout_pipe, Arc::clone(&stdout));
        let stderr_reader = spawn_reader(stderr_pipe, Arc::clone(&stderr));
        Self {
            child,
            stdout,
            stderr,
            stdout_reader: Some(stdout_reader),
            stderr_reader: Some(stderr_reader),
        }
    }

    fn stdout_snapshot(&self) -> String {
        snapshot(&self.stdout)
    }

    fn stderr_snapshot(&self) -> String {
        snapshot(&self.stderr)
    }

    fn complete_json_lines(&self) -> Vec<Value> {
        let text = self.stdout_snapshot();
        let Some((complete, _partial)) = text.rsplit_once('\n') else {
            return Vec::new();
        };
        complete
            .lines()
            .filter(|line| !line.is_empty())
            .map(parse_json_line)
            .collect()
    }

    fn try_wait(&mut self) -> Option<ExitStatus> {
        self.child.try_wait().expect("poll child process")
    }

    fn finish(mut self, timeout: Duration, description: &str) -> ProcessOutput {
        let mut status = None;
        wait_until(timeout, description, || {
            status = self.child.try_wait().expect("poll child process");
            status.is_some()
        });
        if let Some(reader) = self.stdout_reader.take() {
            reader.join().expect("stdout reader thread");
        }
        if let Some(reader) = self.stderr_reader.take() {
            reader.join().expect("stderr reader thread");
        }
        ProcessOutput {
            status: status.expect("child process exit status"),
            stdout: self.stdout_snapshot(),
            stderr: self.stderr_snapshot(),
        }
    }
}

fn spawn_reader(mut pipe: impl Read + Send + 'static, sink: Arc<Mutex<Vec<u8>>>) -> JoinHandle<()> {
    thread::spawn(move || {
        let mut chunk = [0_u8; 4096];
        loop {
            match pipe.read(&mut chunk) {
                Ok(0) => break,
                Ok(read) => lock_bytes(&sink).extend_from_slice(&chunk[..read]),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
    })
}

fn lock_bytes(mutex: &Mutex<Vec<u8>>) -> MutexGuard<'_, Vec<u8>> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn snapshot(bytes: &Arc<Mutex<Vec<u8>>>) -> String {
    let raw = lock_bytes(bytes).clone();
    String::from_utf8(raw).expect("child process output is valid UTF-8")
}

fn read_log(path: &Path) -> String {
    fs::read_to_string(path)
        .unwrap_or_else(|error| format!("<failed to read {}: {error}>", path.display()))
}

fn parse_json_line(line: &str) -> Value {
    serde_json::from_str(line)
        .unwrap_or_else(|error| panic!("invalid JSON output line {line:?}: {error}"))
}

fn parse_json_lines(stdout: &str) -> Vec<Value> {
    let Some(complete) = stdout.strip_suffix('\n') else {
        panic!("expected newline-terminated NDJSON output, got {stdout:?}");
    };
    if complete.is_empty() {
        return Vec::new();
    }
    complete.split('\n').map(parse_json_line).collect()
}

fn assert_success_output(output: &ProcessOutput, context: &str) {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{context} failed: stderr: {}",
        output.stderr
    );
    assert_eq!(
        output.stderr, "",
        "{context} wrote stderr: {}",
        output.stderr
    );
    assert!(
        !output.stdout.contains('\r'),
        "{context} stdout must be LF-only: {:?}",
        output.stdout
    );
    assert!(
        output.stdout.ends_with('\n'),
        "{context} success stdout must end with LF: {:?}",
        output.stdout
    );
}

fn str_value<'a>(value: &'a Value, context: &str) -> &'a str {
    value
        .as_str()
        .unwrap_or_else(|| panic!("{context} must be a JSON string, got {value}"))
}

fn u64_value(value: &Value, context: &str) -> u64 {
    value
        .as_u64()
        .unwrap_or_else(|| panic!("{context} must be a JSON u64, got {value}"))
}

fn assert_plain_result(value: &Value, context: &str) {
    let object = value
        .as_object()
        .unwrap_or_else(|| panic!("{context} must be a JSON object, got {value}"));
    for forbidden in ["jsonrpc", "method", "params", "result", "error", "id"] {
        assert!(
            !object.contains_key(forbidden),
            "{context} must be a pure CLI result object, got {value}"
        );
    }
}

fn event_params_from_notification(
    notification: &Value,
    expected_subscription_id: &str,
    expected_thread_id: &str,
) -> ThreadEventParams {
    let object = notification
        .as_object()
        .unwrap_or_else(|| panic!("notification must be an object: {notification}"));
    assert_eq!(object.len(), 3, "unexpected envelope keys: {notification}");
    assert_eq!(object.get("jsonrpc"), Some(&json!("2.0")));
    assert_eq!(object.get("method"), Some(&json!("v0.thread.event")));
    assert!(
        !object.contains_key("id"),
        "notifications must not carry an id: {notification}"
    );
    let params = notification["params"].clone();
    let typed: ThreadEventParams = serde_json::from_value(params.clone())
        .unwrap_or_else(|error| panic!("invalid v0.thread.event params {params}: {error}"));
    assert_eq!(typed.subscription_id, expected_subscription_id);
    assert_eq!(typed.thread_id, expected_thread_id);
    assert_eq!(params["subscription_id"], json!(expected_subscription_id));
    assert_eq!(params["thread_id"], json!(expected_thread_id));
    assert!(params.get("thread_seq").is_none());
    assert!(params.get("seq").is_none());
    typed
}

fn assert_no_replay_complete(stdout: &str) {
    assert!(
        !stdout.contains("replay_complete"),
        "replay_complete must never appear: {stdout}"
    );
    assert!(
        !stdout.contains("\"cursor\""),
        "cursor must never appear: {stdout}"
    );
}

fn request_messages_subset(texts: &[&str]) -> Value {
    let messages = texts
        .iter()
        .map(|text| json!({"content": [{"text": *text}]}))
        .collect::<Vec<_>>();
    json!({"messages": messages})
}

fn response_step_with(expect_texts: &[&str], chunks: &[&str], finish_reason: &str) -> Value {
    json!({
        "expect": {"subset": request_messages_subset(expect_texts)},
        "text_chunks": chunks,
        "finish_reason": finish_reason
    })
}

fn response_step(expect_texts: &[&str], chunks: &[&str]) -> Value {
    response_step_with(expect_texts, chunks, "stop")
}

fn create_bot_and_thread(
    harness: &Harness,
    name: &str,
    title: &str,
) -> (Value, Value, String, String) {
    let home = harness.home_arg();
    let bot_result = harness.cli_ok_single(&["--home", home, "bot", "create", "--name", name]);
    assert_plain_result(&bot_result, "bot.create");
    let bot = bot_result["bot"].clone();
    let bot_id = str_value(&bot["id"], "bot.id").to_owned();
    assert!(bot_id.starts_with("bot_"), "unexpected bot id {bot_id}");
    assert_eq!(bot["name"].as_str(), Some(name));
    assert!(u64_value(&bot["created_at"], "bot.created_at") > 0);
    let got_bot = harness.cli_ok_single(&["--home", home, "bot", "get", &bot_id]);
    assert_plain_result(&got_bot, "bot.get");
    assert_eq!(got_bot["bot"], bot);

    let thread_result = harness.cli_ok_single(&[
        "--home", home, "thread", "create", &bot_id, "--title", title,
    ]);
    assert_plain_result(&thread_result, "thread.create");
    let thread = thread_result["thread"].clone();
    let thread_id = str_value(&thread["id"], "thread.id").to_owned();
    assert!(
        thread_id.starts_with("thr_"),
        "unexpected thread id {thread_id}"
    );
    assert_eq!(thread["bot_id"].as_str(), Some(bot_id.as_str()));
    assert_eq!(thread["title"].as_str(), Some(title));
    assert!(u64_value(&thread["created_at"], "thread.created_at") > 0);
    let got_thread = harness.cli_ok_single(&["--home", home, "thread", "get", &thread_id]);
    assert_plain_result(&got_thread, "thread.get");
    assert_eq!(got_thread["thread"], thread);
    assert_eq!(got_thread["messages"], json!([]));
    (bot, thread, bot_id, thread_id)
}

#[test]
fn example_mock_echo_script_matches_mock_contract() {
    let script = MockScript::from_json_str(EXAMPLE_MOCK_ECHO)
        .expect("examples/mock-echo.json must parse under the strict MockScript contract");
    assert_eq!(script.name.as_deref(), Some("agos-example-mock"));
    assert_eq!(script.steps.len(), 1);
    let step = &script.steps[0];
    match step.expect.as_ref().expect("example step expectation") {
        RequestExpectation::Subset(subset) => assert_eq!(
            subset,
            &json!({"messages": [{"content": [{"text": "hello"}]}]})
        ),
        other => panic!("expected subset expectation, got {other:?}"),
    }
    match &step.outcome {
        MockOutcome::Response {
            text_chunks,
            reasoning_deltas,
            tool_call_deltas,
            finish_reason,
            usage,
        } => {
            assert_eq!(text_chunks.len(), 2);
            assert_eq!(text_chunks[0], "hello");
            assert_eq!(text_chunks[1], " from agos");
            assert!(reasoning_deltas.is_empty());
            assert!(tool_call_deltas.is_empty());
            assert_eq!(*finish_reason, FinishReason::Stop);
            assert_eq!(usage, &Some(json!({"input_tokens": 3, "output_tokens": 2})));
        }
        other => panic!("expected response outcome, got {other:?}"),
    }
    let round_trip = script.to_json_string().expect("serialize mock script");
    let reparsed = MockScript::from_json_str(&round_trip).expect("reparse strict script");
    assert_eq!(reparsed, script);
}

#[test]
fn real_binary_cli_surface_turn_and_volatile_subscribe_with_example_script() {
    // INV-KERNEL-2, INV-PROTO-1: bot/thread state changes and subscriptions
    // enter the real agos-server only through the agos CLI over UDS.
    // INV-THREAD-7: authoritative history keeps message source and block provenance.
    // INV-PROTO-4: subscribe returns only {subscription_id, thread_id} and
    // --follow streams live raw Thread events in push order without
    // event-level sequence or cursor/replay_complete until connection EOF.
    let harness = Harness::new("e2e-surface");
    let temp_path = harness.temp.path().to_path_buf();
    let script = harness.write_script("mock-echo.json", EXAMPLE_MOCK_ECHO);
    let mut server = harness.start_server("surface", &script);
    let home = harness.home_arg();

    let (_bot, thread, _bot_id, thread_id) = create_bot_and_thread(&harness, "assistant", "main");
    assert_eq!(thread["title"].as_str(), Some("main"));

    let mut follow = harness.spawn_cli(&[
        "--home",
        home,
        "thread",
        "subscribe",
        &thread_id,
        "--follow",
    ]);
    wait_until(TIMEOUT, "follow CLI printed subscribe result", || {
        if let Some(status) = follow.try_wait() {
            panic!(
                "follow CLI exited before subscribe result: {status}; stderr: {}",
                follow.stderr_snapshot()
            );
        }
        !follow.complete_json_lines().is_empty()
    });
    let initial = follow.complete_json_lines();
    assert_eq!(initial.len(), 1, "unexpected initial lines: {initial:?}");
    let subscribe_result = &initial[0];
    assert_plain_result(subscribe_result, "thread.subscribe result");
    let subscription_id =
        str_value(&subscribe_result["subscription_id"], "subscription_id").to_owned();
    assert!(subscription_id.starts_with("subscription_"));
    assert!(!subscription_id.starts_with("sub_"));
    assert_eq!(
        subscribe_result["thread_id"].as_str(),
        Some(thread_id.as_str())
    );
    assert!(
        subscribe_result.get("cursor").is_none(),
        "volatile subscribe must have no cursor: {subscribe_result}"
    );

    let send = harness.cli_ok_single(&[
        "--home", home, "thread", "send", &thread_id, "--text", "hello",
    ]);
    assert_plain_result(&send, "thread.send");
    let sent_message = send["message"].clone();
    let sent_id = str_value(&sent_message["id"], "sent.id").to_owned();
    assert!(sent_id.starts_with("msg_"));
    assert_eq!(sent_message["thread_id"].as_str(), Some(thread_id.as_str()));
    assert_eq!(
        sent_message["source"],
        json!({"kind": "client", "client_id": "cli"})
    );
    assert_eq!(
        sent_message["content"],
        json!([{
            "type": "text",
            "text": "hello",
            "provenance": {"kind": "client", "client_id": "cli"}
        }])
    );
    assert_eq!(sent_message["wake"], json!(true));
    assert_eq!(sent_message["dedup_key"].as_str(), Some(sent_id.as_str()));
    assert_eq!(send["deduplicated"], json!(false));
    let sent_at = u64_value(&sent_message["created_at"], "sent.created_at");
    assert!(sent_at > 0);

    let history = harness.wait_history(
        &thread_id,
        "model reply committed to thread history",
        |get| {
            get["messages"]
                .as_array()
                .is_some_and(|messages| messages.len() == 2)
        },
    );
    assert_eq!(history["thread"], thread);
    let messages = history["messages"].as_array().expect("messages array");
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0], sent_message);
    let reply = messages[1].clone();
    let reply_id = str_value(&reply["id"], "reply.id").to_owned();
    assert!(reply_id.starts_with("msg_"));
    assert_eq!(reply["thread_id"].as_str(), Some(thread_id.as_str()));
    assert_eq!(reply["source"], json!({"kind": "model"}));
    assert_eq!(
        reply["content"],
        json!([{
            "type": "text",
            "text": "hello from agos",
            "provenance": {
                "kind": "model",
                "driver": "mock",
                "model": "agos-example-mock"
            }
        }])
    );
    assert_eq!(reply["wake"], json!(false));
    assert_eq!(reply["dedup_key"].as_str(), Some(reply_id.as_str()));
    assert!(
        u64_value(&reply["created_at"], "reply.created_at") >= sent_at,
        "reply must not predate its trigger"
    );

    wait_until(TIMEOUT, "follow CLI printed turn.completed", || {
        let lines = follow.complete_json_lines();
        let completed = lines.iter().skip(1).any(|line| {
            line["method"] == json!("v0.thread.event")
                && line["params"]["event"]["type"] == json!("turn.completed")
        });
        if completed {
            return true;
        }
        if let Some(status) = follow.try_wait() {
            panic!(
                "follow CLI exited before turn.completed: {status}; stderr: {}",
                follow.stderr_snapshot()
            );
        }
        false
    });
    let live_lines = follow.complete_json_lines();
    assert_no_replay_complete(&follow.stdout_snapshot());
    let notification_lines = &live_lines[1..];
    let typed_events = notification_lines
        .iter()
        .map(|line| event_params_from_notification(line, &subscription_id, &thread_id))
        .collect::<Vec<_>>();
    assert!(!typed_events.is_empty());
    let raw_types: Vec<&str> = notification_lines
        .iter()
        .map(|line| {
            line["params"]["event"]["type"]
                .as_str()
                .expect("event type string")
        })
        .collect();
    let raw_position = |kind: &str| {
        raw_types
            .iter()
            .position(|candidate| *candidate == kind)
            .unwrap_or_else(|| panic!("missing raw event {kind}: {raw_types:?}"))
    };
    assert!(raw_position("turn.started") < raw_position("turn.block.started"));
    assert!(raw_position("turn.block.started") < raw_position("turn.text.delta"));
    assert!(raw_position("turn.text.delta") < raw_position("turn.completed"));
    for expected in [
        "inbox.enqueued",
        "inbox.delivered",
        "model.requested",
        "turn.started",
        "turn.block.started",
        "turn.text.delta",
        "model.responded",
        "turn.completed",
    ] {
        assert!(
            raw_types.contains(&expected),
            "missing raw live event {expected}: {raw_types:?}"
        );
    }
    let turn_events: Vec<ThreadEventParams> = typed_events
        .iter()
        .filter(|event| !matches!(event.event, ThreadEventDto::Raw(_)))
        .cloned()
        .collect();
    let started = turn_events.first().expect("turn.started live event");
    let completed = turn_events.last().expect("turn.completed live event");
    let (started_turn_id, reply_id_from_event) = match &started.event {
        ThreadEventDto::TurnStarted {
            turn_id,
            trigger_message_id,
            reply_message_id,
        } => {
            assert!(turn_id.starts_with("turn_"));
            assert_eq!(trigger_message_id, &sent_id);
            assert_eq!(reply_message_id, &reply_id);
            (turn_id.clone(), reply_message_id.clone())
        }
        other => panic!("expected turn.started, got {other:?}"),
    };
    assert_eq!(reply_id_from_event, reply_id);
    match &completed.event {
        ThreadEventDto::TurnCompleted {
            turn_id,
            reply_message_id,
            message,
            finish_reason,
            usage,
        } => {
            assert_eq!(turn_id, &started_turn_id);
            assert_eq!(reply_message_id, &reply_id);
            assert_eq!(*finish_reason, FinishReason::Stop);
            assert_eq!(usage, &Some(json!({"input_tokens": 3, "output_tokens": 2})));
            let completed_message =
                serde_json::to_value(message).expect("serialize completed message");
            assert_eq!(completed_message, reply);
        }
        other => panic!("expected turn.completed, got {other:?}"),
    }
    server.kill_hard();
    let follow_output = follow.finish(TIMEOUT, "follow CLI exits cleanly on server EOF");
    assert_eq!(
        follow_output.status.code(),
        Some(0),
        "follow clean EOF must exit 0; stderr: {}",
        follow_output.stderr
    );
    assert_eq!(follow_output.stderr, "");
    assert_no_replay_complete(&follow_output.stdout);
    let final_lines = parse_json_lines(&follow_output.stdout);
    assert_eq!(final_lines, live_lines, "clean EOF must not alter output");
    assert!(
        server.stdout().is_empty(),
        "agos-server stdout must stay clean: {:?}",
        server.stdout()
    );
    let socket = server.socket_path().to_path_buf();
    assert!(
        fs::symlink_metadata(&socket)
            .expect("stale socket metadata")
            .file_type()
            .is_socket(),
        "SIGKILL leaves a stale socket at {}",
        socket.display()
    );
    drop(server);
    drop(harness);
    assert!(
        !temp_path.exists(),
        "TempDir teardown must remove {}",
        temp_path.display()
    );
}

#[test]
fn real_binary_cli_wake_false_and_dedup_key_semantics() {
    // INV-THREAD-3: --no-wake enters the durable inbox without triggering a model turn.
    // INV-PROTO-5: a duplicate (thread_id, dedup_key) send returns the original
    // Message with deduplicated=true and appends no event or history entry.
    // INV-PROTO-4/5: duplicate send appends no event; snapshot history stays stable.
    let harness = Harness::new("e2e-wake");
    let script_text = json!({
        "name": "e2e-wake-dedup",
        "steps": [
            response_step(&["first"], &["first-reply"]),
            response_step(
                &["first", "first-reply", "queued", "wake"],
                &["second-reply"]
            ),
            response_step(
                &[
                    "first",
                    "first-reply",
                    "queued",
                    "wake",
                    "second-reply",
                    "duplicate",
                    "third"
                ],
                &["third-reply"]
            )
        ]
    })
    .to_string();
    let script = harness.write_script("mock.json", &script_text);
    let mut server = harness.start_server("wake", &script);
    let home = harness.home_arg();
    let (_bot, _thread, _bot_id, thread_id) = create_bot_and_thread(&harness, "assistant", "main");

    let first_send = harness.cli_ok_single(&[
        "--home", home, "thread", "send", &thread_id, "--text", "first",
    ]);
    assert_plain_result(&first_send, "first send");
    let first_id = str_value(&first_send["message"]["id"], "first.id").to_owned();
    let history = harness.wait_history(&thread_id, "first turn reply committed", |get| {
        get["messages"]
            .as_array()
            .is_some_and(|messages| messages.len() == 2)
    });
    assert_eq!(
        history["messages"][0]["id"].as_str(),
        Some(first_id.as_str())
    );
    assert_eq!(
        history["messages"][1]["content"][0]["text"],
        json!("first-reply")
    );

    let queued_send = harness.cli_ok_single(&[
        "--home",
        home,
        "thread",
        "send",
        &thread_id,
        "--text",
        "queued",
        "--no-wake",
    ]);
    assert_eq!(queued_send["deduplicated"], json!(false));
    assert_eq!(queued_send["message"]["wake"], json!(false));
    let queued_id = str_value(&queued_send["message"]["id"], "queued.id").to_owned();
    let history_after_no_wake =
        harness.cli_ok_single(&["--home", home, "thread", "get", &thread_id]);
    assert_eq!(
        history_after_no_wake["messages"], history["messages"],
        "a no-wake message must not trigger a model reply"
    );
    let wake_send = harness.cli_ok_single(&[
        "--home", home, "thread", "send", &thread_id, "--text", "wake",
    ]);
    assert_eq!(wake_send["message"]["wake"], json!(true));
    let wake_id = str_value(&wake_send["message"]["id"], "wake.id").to_owned();
    let history_after_second = harness.wait_history(
        &thread_id,
        "queued and wake messages committed in one turn",
        |get| {
            get["messages"]
                .as_array()
                .is_some_and(|messages| messages.len() == 5)
        },
    );
    let messages = history_after_second["messages"]
        .as_array()
        .expect("messages array");
    assert_eq!(messages[0]["id"].as_str(), Some(first_id.as_str()));
    assert_eq!(messages[1]["content"][0]["text"], json!("first-reply"));
    assert_eq!(messages[2]["id"].as_str(), Some(queued_id.as_str()));
    assert_eq!(messages[2]["content"][0]["text"], json!("queued"));
    assert_eq!(messages[2]["wake"], json!(false));
    assert_eq!(messages[3]["id"].as_str(), Some(wake_id.as_str()));
    assert_eq!(messages[3]["content"][0]["text"], json!("wake"));
    assert_eq!(messages[3]["wake"], json!(true));
    assert_eq!(messages[4]["content"][0]["text"], json!("second-reply"));
    assert_eq!(messages[4]["source"], json!({"kind": "model"}));

    let dedup_first = harness.cli_ok_single(&[
        "--home",
        home,
        "thread",
        "send",
        &thread_id,
        "--text",
        "duplicate",
        "--no-wake",
        "--dedup-key",
        "dup-1",
    ]);
    assert_eq!(dedup_first["deduplicated"], json!(false));
    assert_eq!(dedup_first["message"]["wake"], json!(false));
    assert_eq!(dedup_first["message"]["dedup_key"], json!("dup-1"));
    assert_eq!(
        dedup_first["message"]["content"][0]["text"],
        json!("duplicate")
    );
    let dedup_id = str_value(&dedup_first["message"]["id"], "dedup.id").to_owned();
    let db_path = harness.home.join("data/agos.db");
    wait_until(
        TIMEOUT,
        "dedup enqueue event persisted before duplicate check",
        || {
            let Ok(storage) = Storage::open(&db_path) else {
                return false;
            };
            let events = storage
                .read_events(&EventQuery::default())
                .unwrap_or_default();
            events.iter().any(|event| {
                event.kind == EventKind::InboxEnqueued
                    && event.payload["item"]["id"].as_str() == Some(dedup_id.as_str())
            })
        },
    );
    let last_seq_before_duplicate = Storage::open(&db_path)
        .expect("storage before duplicate")
        .last_seq()
        .expect("last seq before duplicate");

    let dedup_duplicate = harness.cli_ok_single(&[
        "--home",
        home,
        "thread",
        "send",
        &thread_id,
        "--text",
        "different-body",
        "--dedup-key",
        "dup-1",
    ]);
    assert_eq!(dedup_duplicate["deduplicated"], json!(true));
    assert_eq!(
        dedup_duplicate["message"], dedup_first["message"],
        "duplicate send returns the original Message"
    );
    assert_eq!(
        Storage::open(&db_path)
            .expect("storage after duplicate")
            .last_seq()
            .expect("last seq after duplicate"),
        last_seq_before_duplicate,
        "deduplicated send must not append any event"
    );
    let history_after_duplicate =
        harness.cli_ok_single(&["--home", home, "thread", "get", &thread_id]);
    assert_eq!(
        history_after_duplicate["messages"], history_after_second["messages"],
        "duplicate send must not change thread history"
    );

    let third_send = harness.cli_ok_single(&[
        "--home", home, "thread", "send", &thread_id, "--text", "third",
    ]);
    assert_eq!(third_send["deduplicated"], json!(false));
    let third_id = str_value(&third_send["message"]["id"], "third.id").to_owned();
    let final_history = harness.wait_history(
        &thread_id,
        "third wake consumes the pending dedup message exactly once",
        |get| {
            get["messages"]
                .as_array()
                .is_some_and(|messages| messages.len() == 8)
        },
    );
    let final_messages = final_history["messages"]
        .as_array()
        .expect("messages array");
    assert_eq!(final_messages[5]["id"].as_str(), Some(dedup_id.as_str()));
    assert_eq!(final_messages[5]["content"][0]["text"], json!("duplicate"));
    assert_eq!(final_messages[5]["wake"], json!(false));
    assert_eq!(final_messages[6]["id"].as_str(), Some(third_id.as_str()));
    assert_eq!(final_messages[6]["content"][0]["text"], json!("third"));
    assert_eq!(final_messages[6]["wake"], json!(true));
    assert_eq!(
        final_messages[7]["content"][0]["text"],
        json!("third-reply")
    );
    assert_eq!(
        final_messages[7]["content"][0]["provenance"],
        json!({"kind": "model", "driver": "mock", "model": "e2e-wake-dedup"})
    );

    wait_until(TIMEOUT, "three turns persisted in event log", || {
        let Ok(storage) = Storage::open(&db_path) else {
            return false;
        };
        let events = storage
            .read_events(&EventQuery::default())
            .unwrap_or_default();
        events
            .iter()
            .filter(|event| event.kind == EventKind::ModelRequested)
            .count()
            == 3
            && events
                .iter()
                .filter(|event| event.kind == EventKind::StepCheckpointed)
                .count()
                == 3
    });
    let final_events = Storage::open(&db_path)
        .expect("storage final")
        .read_events(&EventQuery::default())
        .expect("events final");
    let delivered_duplicate = final_events
        .iter()
        .filter(|event| {
            event.kind == EventKind::InboxDelivered
                && event.payload["inbox_id"].as_str() == Some(dedup_id.as_str())
        })
        .count();
    assert_eq!(delivered_duplicate, 1, "dedup message delivered once");
    assert!(final_events.iter().all(|event| {
        event.payload["item"]["content"][0]["text"].as_str() != Some("different-body")
    }));

    server.kill_hard();
    assert!(server.stdout().is_empty());
}

#[test]
fn real_binary_cli_follow_streams_live_turn_events_and_exits_cleanly_on_eof() {
    // INV-PROTO-4: a live subscription streams raw Thread events in push
    // order without event-level sequence, never prints replay_complete/cursor,
    // stays alive until connection EOF, and treats clean EOF as success.
    // INV-PROTO-6: block.started and delta events form a valid per-turn stream.
    // INV-PROTO-7: turn.completed carries a closed finish_reason enum value.
    let harness = Harness::new("e2e-follow");
    let script_text = json!({
        "name": "e2e-follow",
        "steps": [response_step_with(&["hello"], &["hello", " from agos"], "length")]
    })
    .to_string();
    // Exercise real agos-server resolution of a relative AGOS_MOCK_SCRIPT path
    // against the process current working directory.
    let relative_script = "follow-mock.json";
    write_file(&harness.temp.join(relative_script), &script_text);
    let mut server =
        harness.start_server_with_env_script("follow", relative_script, harness.temp.path());
    let home = harness.home_arg();
    let (_bot, _thread, _bot_id, thread_id) = create_bot_and_thread(&harness, "assistant", "main");

    let mut follow = harness.spawn_cli(&[
        "--home",
        home,
        "thread",
        "subscribe",
        &thread_id,
        "--follow",
    ]);
    wait_until(TIMEOUT, "follow CLI printed subscribe result", || {
        if let Some(status) = follow.try_wait() {
            panic!(
                "follow CLI exited before subscribe result: {status}; stderr: {}",
                follow.stderr_snapshot()
            );
        }
        !follow.complete_json_lines().is_empty()
    });
    let initial_lines = follow.complete_json_lines();
    assert_eq!(
        initial_lines.len(),
        1,
        "only the subscribe result is printed before any event: {initial_lines:?}"
    );
    let subscribe_result = &initial_lines[0];
    assert_plain_result(subscribe_result, "follow subscribe result");
    let subscription_id =
        str_value(&subscribe_result["subscription_id"], "subscription_id").to_owned();
    assert!(subscription_id.starts_with("subscription_"));
    assert_eq!(
        subscribe_result["thread_id"].as_str(),
        Some(thread_id.as_str())
    );
    assert!(
        subscribe_result.get("cursor").is_none(),
        "subscribe result must not carry a cursor: {subscribe_result}"
    );
    assert!(
        follow.try_wait().is_none(),
        "follow must keep waiting until connection EOF"
    );

    let send = harness.cli_ok_single(&[
        "--home", home, "thread", "send", &thread_id, "--text", "hello",
    ]);
    let sent_id = str_value(&send["message"]["id"], "sent.id").to_owned();

    wait_until(TIMEOUT, "follow CLI printed turn.completed", || {
        let lines = follow.complete_json_lines();
        let completed = lines.iter().skip(1).any(|line| {
            line["method"] == json!("v0.thread.event")
                && line["params"]["event"]["type"] == json!("turn.completed")
        });
        if completed {
            return true;
        }
        if let Some(status) = follow.try_wait() {
            panic!(
                "follow CLI exited before turn.completed: {status}; stderr: {}",
                follow.stderr_snapshot()
            );
        }
        false
    });
    assert!(
        follow.try_wait().is_none(),
        "follow must stay alive after turn.completed until connection EOF"
    );
    assert_no_replay_complete(&follow.stdout_snapshot());
    let lines = follow.complete_json_lines();
    assert!(lines.len() >= 6, "unexpected follow lines: {lines:?}");
    let raw_types: Vec<&str> = lines[1..]
        .iter()
        .map(|line| {
            line["params"]["event"]["type"]
                .as_str()
                .expect("event type string")
        })
        .collect();
    for expected in [
        "inbox.enqueued",
        "inbox.delivered",
        "model.requested",
        "turn.started",
        "turn.block.started",
        "turn.text.delta",
        "model.responded",
        "turn.completed",
    ] {
        assert!(
            raw_types.contains(&expected),
            "missing raw live event {expected}: {raw_types:?}"
        );
    }

    let typed_events = lines[1..]
        .iter()
        .map(|line| event_params_from_notification(line, &subscription_id, &thread_id))
        .collect::<Vec<_>>();
    let turn_events: Vec<ThreadEventParams> = typed_events
        .iter()
        .filter(|event| !matches!(event.event, ThreadEventDto::Raw(_)))
        .cloned()
        .collect();
    assert_eq!(
        turn_events.len(),
        5,
        "expected started/block/2 deltas/completed turn events: {turn_events:?}"
    );
    let mut validator = TurnStreamValidator::new();
    for event in &turn_events {
        validator
            .observe(&event.event)
            .expect("server emitted a valid turn stream");
    }
    assert!(validator.is_finished(), "turn.completed closes the stream");

    let started = &turn_events[0];
    let (turn_id, reply_id) = match &started.event {
        ThreadEventDto::TurnStarted {
            turn_id,
            trigger_message_id,
            reply_message_id,
        } => {
            assert!(turn_id.starts_with("turn_"));
            assert_eq!(trigger_message_id, &sent_id);
            assert!(reply_message_id.starts_with("msg_"));
            (turn_id.clone(), reply_message_id.clone())
        }
        other => panic!("expected turn.started, got {other:?}"),
    };
    let mut streamed_text = String::new();
    let mut saw_block_started = false;
    for event in &turn_events {
        match &event.event {
            ThreadEventDto::TurnStarted { .. } => {}
            ThreadEventDto::TurnBlockStarted {
                turn_id: event_turn,
                reply_message_id,
                block_index,
                block_type,
            } => {
                assert_eq!(event_turn, &turn_id);
                assert_eq!(reply_message_id, &reply_id);
                assert_eq!(*block_index, 0);
                assert!(block_type.is_text());
                assert!(!saw_block_started, "only one block in this turn");
                saw_block_started = true;
            }
            ThreadEventDto::TurnTextDelta {
                turn_id: event_turn,
                reply_message_id,
                block_index,
                delta,
            } => {
                assert_eq!(event_turn, &turn_id);
                assert_eq!(reply_message_id, &reply_id);
                assert_eq!(*block_index, 0);
                streamed_text.push_str(delta);
            }
            ThreadEventDto::TurnCompleted { .. } => {}
            other => panic!("unexpected live event {other:?}"),
        }
    }
    assert!(
        saw_block_started,
        "turn.block.started must precede text deltas"
    );
    assert_eq!(streamed_text, "hello from agos");

    let completed = turn_events.last().expect("turn.completed event");
    let authoritative_message = match &completed.event {
        ThreadEventDto::TurnCompleted {
            turn_id: completed_turn,
            reply_message_id,
            message,
            finish_reason,
            usage,
        } => {
            assert_eq!(completed_turn, &turn_id);
            assert_eq!(reply_message_id, &reply_id);
            assert_eq!(*finish_reason, FinishReason::Length);
            assert_eq!(usage, &None);
            let message_json = serde_json::to_value(message).expect("serialize completed message");
            assert_eq!(message_json["id"].as_str(), Some(reply_id.as_str()));
            assert_eq!(message_json["thread_id"].as_str(), Some(thread_id.as_str()));
            assert_eq!(message_json["source"], json!({"kind": "model"}));
            assert_eq!(
                message_json["content"],
                json!([{
                    "type": "text",
                    "text": "hello from agos",
                    "provenance": {
                        "kind": "model",
                        "driver": "mock",
                        "model": "e2e-follow"
                    }
                }])
            );
            message_json
        }
        other => panic!("expected turn.completed, got {other:?}"),
    };
    let history = harness.wait_history(&thread_id, "followed reply committed in history", |get| {
        get["messages"]
            .as_array()
            .is_some_and(|messages| messages.len() == 2)
    });
    assert_eq!(history["messages"][1], authoritative_message);

    server.kill_hard();
    let output = follow.finish(TIMEOUT, "follow CLI exits cleanly on server EOF");
    assert_eq!(
        output.status.code(),
        Some(0),
        "follow clean EOF must exit 0; stderr: {}",
        output.stderr
    );
    assert_eq!(output.stderr, "");
    let final_lines = parse_json_lines(&output.stdout);
    assert_eq!(final_lines, lines, "clean EOF must not add or alter output");
    assert_no_replay_complete(&output.stdout);
    assert!(server.stdout().is_empty());
}

#[test]
fn real_binary_cli_errors_and_server_config_resolution() {
    let harness = Harness::new("e2e-errors");
    write_file(
        &harness.home.join("config.toml"),
        "mock_script = \"mock.json\"\nlog_level = \"info\"\n",
    );
    let script_text = json!({
        "name": "e2e-config",
        "steps": [{"text_chunks": ["unused"], "finish_reason": "stop"}]
    })
    .to_string();
    write_file(&harness.home.join("mock.json"), &script_text);
    let mut server = harness.start_server_from_config("config");
    let home = harness.home_arg();

    let create = harness.cli_ok_single(&["--home", home, "bot", "create", "--name", "assistant"]);
    assert_plain_result(&create, "bot.create");
    assert_eq!(create["bot"]["name"], json!("assistant"));

    // Unknown bot/thread are real server application errors: exit 1 with
    // code, agos_code, and retryable on stderr and empty stdout.
    let bot_err = harness.assert_cli_error(
        &["--home", home, "bot", "get", BOT_ID],
        1,
        &[
            "RPC error:",
            "code=-32001",
            "agos_code=bot_not_found",
            "retryable=false",
            "bot not found",
        ],
    );
    assert!(bot_err.contains(BOT_ID), "stderr: {bot_err}");
    let thread_err = harness.assert_cli_error(
        &["--home", home, "thread", "get", THREAD_ID],
        1,
        &[
            "code=-32001",
            "agos_code=thread_not_found",
            "retryable=false",
            "thread not found",
        ],
    );
    assert!(thread_err.contains(THREAD_ID), "stderr: {thread_err}");
    harness.assert_cli_error(
        &["--home", home, "thread", "send", THREAD_ID, "--text", "hi"],
        1,
        &[
            "code=-32001",
            "agos_code=thread_not_found",
            "retryable=false",
        ],
    );
    let invalid_stderr = harness.assert_cli_error(
        &["--home", home, "bot", "get", "not-a-valid-id"],
        1,
        &["RPC error:", "code=-32602", "invalid params"],
    );
    assert!(
        !invalid_stderr.contains("agos_code"),
        "standard JSON-RPC errors must not carry application data: {invalid_stderr}"
    );

    // CLI usage errors exit 2 without writing stdout.
    harness.assert_cli_error(
        &["--home", home, "thread", "send", THREAD_ID],
        2,
        &["usage error", "requires at least one --text"],
    );
    harness.assert_cli_error(
        &[
            "--home",
            home,
            "thread",
            "subscribe",
            THREAD_ID,
            "--after-seq",
            "0",
        ],
        2,
        &["usage error", "unknown option '--after-seq'"],
    );
    harness.assert_cli_error(&["frobnicate"], 2, &["usage error", "unknown command"]);

    // Missing socket is a transport error: exit 1, clean stdout.
    let missing_socket = harness.temp.join("missing-dir").join("agos.sock");
    let missing_socket = missing_socket.to_str().expect("missing socket path utf8");
    harness.assert_cli_error(
        &["--socket", missing_socket, "bot", "get", BOT_ID],
        1,
        &["I/O error during connect"],
    );

    // Errors do not poison the real server.
    assert!(server.is_running());
    let created_bot = create["bot"].clone();
    let created_bot_id = str_value(&created_bot["id"], "created bot id").to_owned();
    let after_errors = harness.cli_ok_single(&["--home", home, "bot", "get", &created_bot_id]);
    assert_eq!(after_errors["bot"], created_bot);
    server.kill_hard();
    assert!(
        server.stdout().is_empty(),
        "agos-server stdout must stay clean: {:?}",
        server.stdout()
    );
}

#[test]
fn real_binary_cli_and_server_derive_socket_from_agos_home() {
    // Both real binaries derive <home>/run/agos.sock from AGOS_HOME when no
    // --home/--socket flag is given; CLI --home/--socket and AGOS_SOCKET keep
    // their documented precedence over AGOS_HOME in real processes.
    let harness = Harness::new("e2e-home");
    let script_path = harness.write_script(
        "mock.json",
        &json!({
            "name": "e2e-agos-home",
            "steps": [{"text_chunks": ["unused"], "finish_reason": "stop"}]
        })
        .to_string(),
    );
    let mut server = harness.start_server_from_env_home("env-home", &script_path);
    let derived_socket = harness.home.join("run").join("agos.sock");
    assert_eq!(
        harness.socket, derived_socket,
        "expected socket under <home>/run/agos.sock"
    );
    assert_eq!(server.socket_path(), derived_socket.as_path());
    assert!(
        fs::symlink_metadata(server.socket_path())
            .expect("derived socket metadata")
            .file_type()
            .is_socket(),
        "expected socket at {}",
        server.socket_path().display()
    );

    let home = harness.home_arg();
    let agos_home_env = [("AGOS_HOME", home)];
    let created =
        harness.cli_ok_env_single(&["bot", "create", "--name", "home-derived"], &agos_home_env);
    assert_plain_result(&created, "bot.create via AGOS_HOME");
    let created_bot = created["bot"].clone();
    let bot_id = str_value(&created_bot["id"], "bot.id").to_owned();
    assert!(bot_id.starts_with("bot_"));
    assert_eq!(created_bot["name"], json!("home-derived"));
    let fetched = harness.cli_ok_env_single(&["bot", "get", &bot_id], &agos_home_env);
    assert_plain_result(&fetched, "bot.get via AGOS_HOME");
    assert_eq!(fetched["bot"], created_bot);

    let thread = harness.cli_ok_env_single(
        &["thread", "create", &bot_id, "--title", "home-thread"],
        &agos_home_env,
    );
    assert_plain_result(&thread, "thread.create via AGOS_HOME");
    let thread_id = str_value(&thread["thread"]["id"], "thread.id").to_owned();
    let fetched_thread = harness.cli_ok_env_single(&["thread", "get", &thread_id], &agos_home_env);
    assert_plain_result(&fetched_thread, "thread.get via AGOS_HOME");
    assert_eq!(fetched_thread["thread"], thread["thread"]);
    assert_eq!(fetched_thread["messages"], json!([]));

    let wrong_home = harness.temp.path().join("missing-home");
    let wrong_home_str = wrong_home.to_str().expect("wrong home path utf8");
    let socket_str = harness.socket.to_str().expect("socket path utf8");
    let wrong_socket = harness.temp.path().join("missing.sock");
    let wrong_socket_str = wrong_socket.to_str().expect("wrong socket path utf8");

    let via_cli_home = harness.cli_ok_env_single(
        &["--home", home, "bot", "get", &bot_id],
        &[("AGOS_HOME", wrong_home_str)],
    );
    assert_eq!(via_cli_home["bot"], created_bot);

    let via_env_socket = harness.cli_ok_env_single(
        &["bot", "get", &bot_id],
        &[("AGOS_HOME", wrong_home_str), ("AGOS_SOCKET", socket_str)],
    );
    assert_eq!(via_env_socket["bot"], created_bot);
    let via_env_socket_over_home_flag = harness.cli_ok_env_single(
        &["--home", wrong_home_str, "bot", "get", &bot_id],
        &[("AGOS_SOCKET", socket_str)],
    );
    assert_eq!(via_env_socket_over_home_flag["bot"], created_bot);

    let via_cli_socket = harness.cli_ok_env_single(
        &["--socket", socket_str, "bot", "get", &bot_id],
        &[
            ("AGOS_HOME", wrong_home_str),
            ("AGOS_SOCKET", wrong_socket_str),
        ],
    );
    assert_eq!(via_cli_socket["bot"], created_bot);

    let missing_output =
        harness.run_cli_env(&["bot", "get", &bot_id], &[("AGOS_HOME", wrong_home_str)]);
    assert_eq!(missing_output.status.code(), Some(1));
    assert_eq!(missing_output.stdout, "");
    assert!(
        missing_output.stderr.contains("I/O error during connect"),
        "stderr: {}",
        missing_output.stderr
    );
    assert!(
        missing_output.stderr.contains(wrong_home_str),
        "stderr should name the derived socket under wrong AGOS_HOME: {}",
        missing_output.stderr
    );

    server.kill_hard();
    assert!(server.stdout().is_empty());
}

#[test]
fn real_binary_restart_rebuilds_views_and_preserves_inbox_history_checkpoints() {
    // INV-PERSIST-2: after SIGKILL, restarting the real server binary rebuilds
    // derived views from the event log (history snapshot and storage log match).
    // INV-PERSIST-3: a pre-crash wake=false inbox message is durable and is
    // consumed by the next wake turn after restart without loss.
    // INV-PERSIST-1: the completed step checkpoint is persisted with its events.
    let harness = Harness::new("e2e-restart");
    let script_path = harness.temp.join("mock-restart.json");
    let script_one = json!({
        "name": "restart-one",
        "steps": [response_step(&["hello"], &["hello", " from agos"])]
    })
    .to_string();
    write_file(&script_path, &script_one);
    let mut server_one = harness.start_server("server-one", &script_path);
    let home = harness.home_arg();
    let (_bot, _thread, _bot_id, thread_id) = create_bot_and_thread(&harness, "assistant", "main");

    // Single-instance lock: a second real server binary on the same home fails.
    let script_arg = script_path.to_str().expect("script path utf8");
    let lock_attempt = harness.run_server_once(&["--home", home, "--mock-script", script_arg]);
    assert!(
        !lock_attempt.status.success(),
        "second agos-server instance must fail the single-instance lock"
    );
    assert!(lock_attempt.stdout.is_empty());
    assert!(
        lock_attempt.stderr.contains("already running"),
        "stderr: {}",
        lock_attempt.stderr
    );
    assert!(
        server_one.is_running(),
        "first server survives failed second start"
    );

    let hello_send = harness.cli_ok_single(&[
        "--home", home, "thread", "send", &thread_id, "--text", "hello",
    ]);
    let hello_id = str_value(&hello_send["message"]["id"], "hello.id").to_owned();
    let history_before =
        harness.wait_history(&thread_id, "first turn committed before crash", |get| {
            get["messages"]
                .as_array()
                .is_some_and(|messages| messages.len() == 2)
        });
    let reply_id = str_value(&history_before["messages"][1]["id"], "reply.id").to_owned();

    let queued_send = harness.cli_ok_single(&[
        "--home",
        home,
        "thread",
        "send",
        &thread_id,
        "--text",
        "queued",
        "--no-wake",
    ]);
    assert_eq!(queued_send["deduplicated"], json!(false));
    assert_eq!(queued_send["message"]["wake"], json!(false));
    let queued_id = str_value(&queued_send["message"]["id"], "queued.id").to_owned();
    let history_after_queue = harness.cli_ok_single(&["--home", home, "thread", "get", &thread_id]);
    assert_eq!(
        history_after_queue["messages"], history_before["messages"],
        "pending inbox message must not be committed before its wake turn"
    );

    // SIGKILL simulates a crash: no cleanup runs, socket and WAL files remain.
    server_one.kill_hard();
    assert!(
        server_one.stdout().is_empty(),
        "agos-server stdout must stay clean: {:?}",
        server_one.stdout()
    );
    let socket = server_one.socket_path().to_path_buf();
    assert!(
        fs::symlink_metadata(&socket)
            .expect("stale socket after SIGKILL")
            .file_type()
            .is_socket(),
        "SIGKILL must leave the stale socket for the next startup to clean"
    );

    // Inspect persisted state while the server is down.
    let thread_typed = ThreadId::parse(&thread_id).expect("valid thread id");
    let hello_typed = MessageId::parse(&hello_id).expect("valid message id");
    {
        let storage =
            Storage::open(harness.home.join("data/agos.db")).expect("open storage after SIGKILL");
        let checkpoints = storage
            .checkpoints(&thread_typed)
            .expect("checkpoints after SIGKILL");
        assert_eq!(checkpoints.len(), 1);
        assert_eq!(checkpoints[0].reply_message_id.as_str(), reply_id);
        assert_eq!(checkpoints[0].consumed_message_ids, vec![hello_typed]);
        let pending = storage
            .inbox_pending(&thread_typed)
            .expect("pending inbox after SIGKILL");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].item.id.as_str(), queued_id);
        let events = storage
            .read_events(&EventQuery::default())
            .expect("read event log");
        let kinds = events.iter().map(|event| event.kind).collect::<Vec<_>>();
        assert_eq!(
            kinds
                .iter()
                .filter(|kind| **kind == EventKind::StepCheckpointed)
                .count(),
            1
        );
        assert_eq!(
            kinds
                .iter()
                .filter(|kind| **kind == EventKind::ModelRequested)
                .count(),
            1
        );
        assert_eq!(
            kinds
                .iter()
                .filter(|kind| **kind == EventKind::ModelResponded)
                .count(),
            1
        );
        let queued_enqueue_events = events
            .iter()
            .filter(|event| {
                event.kind == EventKind::InboxEnqueued
                    && event.payload["item"]["id"].as_str() == Some(queued_id.as_str())
            })
            .count();
        assert_eq!(queued_enqueue_events, 1);
    }
    let persisted_before_restart = Storage::open(harness.home.join("data/agos.db"))
        .expect("open storage snapshot before restart")
        .read_events(&EventQuery::default())
        .expect("persisted events before restart");

    // Restart the real binary on the same home with a fresh Mock script.
    let script_two = json!({
        "name": "restart-two",
        "steps": [response_step(
            &["hello", "hello from agos", "queued", "trigger"],
            &["recovered", " reply"]
        )]
    })
    .to_string();
    write_file(&script_path, &script_two);
    let mut server_two = harness.start_server("server-two", &script_path);

    let history_after_restart =
        harness.cli_ok_single(&["--home", home, "thread", "get", &thread_id]);
    assert_eq!(
        history_after_restart["messages"], history_before["messages"],
        "committed history must be rebuilt from the event log after restart"
    );
    let persisted_after_restart = Storage::open(harness.home.join("data/agos.db"))
        .expect("open storage snapshot after restart")
        .read_events(&EventQuery::default())
        .expect("persisted events after restart");
    assert_eq!(
        persisted_after_restart, persisted_before_restart,
        "restart must rebuild views without appending events"
    );
    let persisted_kinds: Vec<EventKind> = persisted_after_restart
        .iter()
        .map(|event| event.kind)
        .collect();
    assert_eq!(
        persisted_kinds
            .iter()
            .filter(|kind| **kind == EventKind::ModelResponded)
            .count(),
        1
    );

    let trigger_send = harness.cli_ok_single(&[
        "--home", home, "thread", "send", &thread_id, "--text", "trigger",
    ]);
    let trigger_id = str_value(&trigger_send["message"]["id"], "trigger.id").to_owned();
    let final_history = harness.wait_history(
        &thread_id,
        "post-restart wake consumes pending queued message",
        |get| {
            get["messages"]
                .as_array()
                .is_some_and(|messages| messages.len() == 5)
        },
    );
    let messages = final_history["messages"]
        .as_array()
        .expect("messages array");
    assert_eq!(messages[0], history_before["messages"][0]);
    assert_eq!(messages[1], history_before["messages"][1]);
    assert_eq!(messages[2]["id"].as_str(), Some(queued_id.as_str()));
    assert_eq!(messages[2]["content"][0]["text"], json!("queued"));
    assert_eq!(messages[2]["wake"], json!(false));
    assert_eq!(messages[3]["id"].as_str(), Some(trigger_id.as_str()));
    assert_eq!(messages[3]["content"][0]["text"], json!("trigger"));
    assert_eq!(messages[4]["content"][0]["text"], json!("recovered reply"));
    assert_eq!(messages[4]["source"], json!({"kind": "model"}));
    assert_eq!(
        messages[4]["content"][0]["provenance"],
        json!({"kind": "model", "driver": "mock", "model": "restart-two"})
    );
    let recovered_reply_id = str_value(&messages[4]["id"], "recovered reply id").to_owned();

    wait_until(TIMEOUT, "post-restart turn persisted", || {
        let Ok(storage) = Storage::open(harness.home.join("data/agos.db")) else {
            return false;
        };
        let events = storage
            .read_events(&EventQuery::default())
            .unwrap_or_default();
        events
            .iter()
            .filter(|event| event.kind == EventKind::ModelRequested)
            .count()
            == 2
            && events
                .iter()
                .filter(|event| event.kind == EventKind::ModelResponded)
                .count()
                == 2
    });

    server_two.kill_hard();
    assert!(server_two.stdout().is_empty());
    let storage = Storage::open(harness.home.join("data/agos.db"))
        .expect("open storage after second shutdown");
    let checkpoints = storage.checkpoints(&thread_typed).expect("checkpoints");
    assert_eq!(checkpoints.len(), 2);
    assert_eq!(checkpoints[1].reply_message_id.as_str(), recovered_reply_id);
    let expected_consumed = vec![
        MessageId::parse(&queued_id).expect("valid queued id"),
        MessageId::parse(&trigger_id).expect("valid trigger id"),
    ];
    assert_eq!(checkpoints[1].consumed_message_ids, expected_consumed);
    let pending = storage.inbox_pending(&thread_typed).expect("pending inbox");
    assert!(
        pending.is_empty(),
        "post-restart wake must consume the pending inbox message"
    );
}

#[test]
fn real_binary_cli_lifecycle_inbox_control_and_scheduler_metrics_e2e() {
    // INV-PROTO-4, INV-THREAD-9, INV-SCHED-4: real CLI/server lifecycle,
    // inbox control, interrupt/background, and scheduler.metrics surface.
    let harness = Harness::new("e2e-ops");
    let script = json!({
        "name": "e2e-ops-script",
        "steps": [
            {"text_chunks": ["first reply"], "finish_reason": "stop"},
            {"text_chunks": ["second reply"], "finish_reason": "stop"}
        ]
    })
    .to_string();
    let script = harness.write_script("ops.json", &script);
    let mut server = harness.start_server("ops", &script);
    let home = harness.home_arg();
    let (_bot, thread, bot_id, thread_id) = create_bot_and_thread(&harness, "ops", "main");
    assert_eq!(thread["status"], json!("active"));
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "bot", "get", &bot_id])["bot"]["status"],
        json!("active")
    );

    // Send two non-waking inbox items: default steer and explicit queue.
    let first = harness.cli_ok_single(&[
        "--home",
        home,
        "thread",
        "send",
        &thread_id,
        "--text",
        "alpha",
        "--no-wake",
        "--dedup-key",
        "alpha",
    ]);
    let second = harness.cli_ok_single(&[
        "--home",
        home,
        "thread",
        "send",
        &thread_id,
        "--text",
        "beta",
        "--delivery",
        "queue",
        "--no-wake",
        "--dedup-key",
        "beta",
    ]);
    let first_id = str_value(&first["message"]["id"], "first id").to_owned();
    let second_id = str_value(&second["message"]["id"], "second id").to_owned();

    let inbox = harness.cli_ok_single(&["--home", home, "thread", "inbox", &thread_id]);
    assert_plain_result(&inbox, "thread.inbox");
    let items = inbox["items"].as_array().expect("inbox items");
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["id"], json!(first_id));
    assert_eq!(items[0]["thread_id"], json!(thread_id));
    assert_eq!(items[0]["type"], json!("user"));
    assert_eq!(items[0]["delivery"], json!("steer"));
    assert_eq!(items[0]["wake"], json!(false));
    assert_eq!(items[1]["id"], json!(second_id));
    assert_eq!(items[1]["delivery"], json!("queue"));
    assert_eq!(
        items[0]["source"],
        json!({"kind": "client", "client_id": "cli"})
    );
    assert_eq!(
        items[0]["content"][0]["provenance"],
        json!({"kind": "client", "client_id": "cli"})
    );

    // steer -> queue is {} with no wake; queue -> steer wakes and drains both
    // the steered item and the remaining queued item through two turns.
    let queued = harness.cli_ok_single(&[
        "--home", home, "thread", "inbox", "queue", &thread_id, &first_id,
    ]);
    assert_eq!(queued, json!({}));
    let inbox = harness.cli_ok_single(&["--home", home, "thread", "inbox", &thread_id]);
    assert_eq!(inbox["items"][0]["delivery"], json!("queue"));
    let steered = harness.cli_ok_single(&[
        "--home", home, "thread", "inbox", "steer", &thread_id, &first_id,
    ]);
    assert_eq!(steered, json!({}));
    let history = harness.wait_history(&thread_id, "steered item turn completes", |get| {
        get["messages"]
            .as_array()
            .is_some_and(|messages| messages.len() == 2)
    });
    let messages = history["messages"].as_array().expect("messages");
    assert_eq!(messages[0]["id"], json!(first_id));
    assert_eq!(messages[0]["item_type"], json!("user"));
    let inbox = harness.cli_ok_single(&["--home", home, "thread", "inbox", &thread_id]);
    let items = inbox["items"].as_array().expect("inbox items");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["id"], json!(second_id));
    assert_eq!(items[0]["delivery"], json!("queue"));

    // Cancel pending item succeeds; repeating conflicts with inbox_conflict.
    assert_eq!(
        harness.cli_ok_single(&[
            "--home", home, "thread", "inbox", "cancel", &thread_id, &second_id,
        ]),
        json!({})
    );
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "thread", "inbox", &thread_id])["items"],
        json!([])
    );
    let cancel_error = harness.assert_cli_error(
        &[
            "--home", home, "thread", "inbox", "cancel", &thread_id, &second_id,
        ],
        1,
        &["-32002", "agos_code=inbox_conflict", "retryable=false"],
    );
    assert!(cancel_error.contains("inbox"), "{cancel_error}");

    // Interrupt/background on idle Threads and scheduler.metrics output.
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "thread", "interrupt", &thread_id]),
        json!({"interrupted": false})
    );
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "thread", "background", &thread_id]),
        json!({"backgrounded_job_ids": []})
    );
    let metrics = harness.cli_ok_single(&["--home", home, "scheduler", "metrics"]);
    assert_plain_result(&metrics, "scheduler.metrics");
    assert!(metrics.get("queues").is_some());
    assert!(metrics.get("slots").is_some());
    assert!(metrics.get("threads").is_some());
    assert!(metrics.get("jobs").is_some());
    assert!(metrics.get("wait_ms").is_some());
    assert_eq!(metrics["cancel_count"], json!(0));
    assert_eq!(metrics["interrupt_count"], json!(0));
    assert_eq!(metrics["retry_count"], json!(0));
    assert_eq!(metrics["admission_rejected"], json!(0));

    // Lifecycle: terminate/delete are idempotent and output affected lists.
    let terminated = harness.cli_ok_single(&["--home", home, "thread", "terminate", &thread_id]);
    assert_eq!(terminated, json!({"affected_thread_ids": [thread_id]}));
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "thread", "terminate", &thread_id]),
        json!({"affected_thread_ids": []})
    );
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "thread", "get", &thread_id])["thread"]["status"],
        json!("terminated")
    );
    let deleted = harness.cli_ok_single(&["--home", home, "thread", "delete", &thread_id]);
    assert_eq!(deleted, json!({"affected_thread_ids": [thread_id]}));
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "thread", "delete", &thread_id]),
        json!({"affected_thread_ids": []})
    );
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "thread", "terminate", &thread_id]),
        json!({"affected_thread_ids": []})
    );
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "thread", "get", &thread_id])["thread"]["status"],
        json!("deleted")
    );
    harness.assert_cli_error(
        &[
            "--home", home, "thread", "send", &thread_id, "--text", "blocked",
        ],
        1,
        &["-32002", "agos_code=conflict", "retryable=false"],
    );
    let missing_id = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f";
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "thread", "delete", missing_id]),
        json!({"affected_thread_ids": []})
    );

    // bot.delete cascades a second active thread and marks Bot deleted.
    let second_thread = harness.cli_ok_single(&[
        "--home", home, "thread", "create", &bot_id, "--title", "second",
    ]);
    let second_thread_id = str_value(&second_thread["thread"]["id"], "second thread id").to_owned();
    let bot_deleted = harness.cli_ok_single(&["--home", home, "bot", "delete", &bot_id]);
    assert_eq!(
        bot_deleted,
        json!({"affected_thread_ids": [second_thread_id]})
    );
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "bot", "delete", &bot_id]),
        json!({"affected_thread_ids": []})
    );
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "bot", "get", &bot_id])["bot"]["status"],
        json!("deleted")
    );
    assert_eq!(
        harness.cli_ok_single(&["--home", home, "thread", "get", &second_thread_id])["thread"]["status"],
        json!("deleted")
    );
    harness.assert_cli_error(
        &["--home", home, "thread", "create", &bot_id],
        1,
        &["-32002", "agos_code=conflict", "retryable=false"],
    );

    server.kill_hard();
    assert!(server.stdout().is_empty());
}
