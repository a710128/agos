#![allow(missing_docs)]
mod common;

use agos_server::config::ServerConfig;
use agos_testkit::{TestHome, wait_until};
use common::*;
use serde_json::{Value, json};
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct SharedWriter {
    buffer: Arc<Mutex<Vec<u8>>>,
}

impl Write for SharedWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buffer
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn run_cli(args: &[String]) -> (i32, String, String) {
    let mut out = Vec::new();
    let mut err = Vec::new();
    let code = agos_cli::run_cli(args, &mut out, &mut err);
    (
        code,
        String::from_utf8_lossy(&out).into_owned(),
        String::from_utf8_lossy(&err).into_owned(),
    )
}

fn run_ok(socket: &std::path::Path, args: &[&str]) -> Value {
    let mut full = vec!["--socket".to_owned(), socket.display().to_string()];
    full.extend(args.iter().map(|arg| (*arg).to_owned()));
    let (code, out, err) = run_cli(&full);
    assert_eq!(code, 0, "args {args:?} failed: {err}");
    assert_eq!(out.lines().count(), 1, "single JSON line: {out:?}");
    serde_json::from_str(&out).expect("stdout JSON")
}

#[test]
fn e2e_cli_covers_v0_commands_and_exit_codes() {
    let home = TestHome::new();
    let config = base_config(&home);
    let main = mock_driver(vec![
        response_text(&["cli-reply"]),
        response_text(&["fork-reply"]),
    ]);
    let (server, client) = start_server(&home, config, main, None, None);
    let socket = server.socket_path().to_path_buf();
    let _ = client;

    let created = run_ok(
        &socket,
        &["bot", "create", "--name", "cli-bot", "--priority", "42"],
    );
    let bot_id = created["bot"]["bot_id"]
        .as_str()
        .expect("bot_id")
        .to_owned();
    let fetched = run_ok(&socket, &["bot", "get", &bot_id]);
    assert_eq!(fetched["bot"]["name"], json!("cli-bot"));
    assert_eq!(fetched["bot"]["priority"], json!(42));

    let created_thread = run_ok(
        &socket,
        &["thread", "create", &bot_id, "--title", "cli-thread"],
    );
    let thread_id = created_thread["thread"]["thread_id"]
        .as_str()
        .expect("thread_id")
        .to_owned();
    let sent = run_ok(&socket, &["thread", "send", &thread_id, "hello", "cli"]);
    assert!(sent["message_id"].as_str().is_some());
    let replied = wait_until(Duration::from_secs(5), || {
        let value = run_ok(&socket, &["thread", "get", &thread_id]);
        value["messages"].as_array().is_some_and(|messages| {
            messages.iter().any(|message| {
                message["content"].as_array().is_some_and(|blocks| {
                    blocks
                        .iter()
                        .any(|block| block["text"] == json!("cli-reply"))
                })
            })
        })
    });
    assert!(replied);
    let snapshot = run_ok(&socket, &["thread", "get", &thread_id, "--limit", "2"]);
    assert_eq!(snapshot["messages"].as_array().unwrap().len(), 2);
    let forked = run_ok(
        &socket,
        &[
            "thread",
            "fork",
            &thread_id,
            "--title",
            "cli-branch",
            "--priority",
            "200",
        ],
    );
    let fork_id = forked["thread"]["thread_id"]
        .as_str()
        .expect("fork thread")
        .to_owned();
    assert_eq!(forked["thread"]["priority"], json!(200));

    // Inbox commands on a fresh wake=false thread.
    let quiet_thread = run_ok(&socket, &["thread", "create", &bot_id]);
    let quiet_id = quiet_thread["thread"]["thread_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let pending_a = run_ok(
        &socket,
        &["thread", "send", &quiet_id, "pending-a", "--wake", "false"],
    )["message_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let pending_b = run_ok(
        &socket,
        &[
            "thread",
            "send",
            &quiet_id,
            "pending-b",
            "--wake",
            "false",
            "--delivery",
            "queue",
        ],
    )["message_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let inbox = run_ok(&socket, &["thread", "inbox", &quiet_id]);
    assert_eq!(inbox["items"].as_array().unwrap().len(), 2);
    run_ok(
        &socket,
        &["thread", "inbox", "steer", &quiet_id, &pending_b],
    );
    run_ok(
        &socket,
        &["thread", "inbox", "queue", &quiet_id, &pending_b],
    );
    run_ok(
        &socket,
        &["thread", "inbox", "cancel", &quiet_id, &pending_a],
    );
    let inbox = run_ok(&socket, &["thread", "inbox", &quiet_id]);
    assert_eq!(inbox["items"].as_array().unwrap().len(), 1);
    assert_eq!(inbox["items"][0]["id"], json!(pending_b));

    let background = run_ok(&socket, &["thread", "background", &fork_id]);
    assert_eq!(background["backgrounded"], json!([]));
    let metrics = run_ok(&socket, &["scheduler", "metrics"]);
    assert!(metrics["threads"].is_object());
    assert!(metrics["slots"].is_object());
    run_ok(
        &socket,
        &["thread", "interrupt", &fork_id, "--reason", "stop"],
    );
    run_ok(
        &socket,
        &["thread", "terminate", &fork_id, "--reason", "stop"],
    );
    run_ok(&socket, &["thread", "delete", &fork_id, "--reason", "gone"]);
    run_ok(&socket, &["thread", "unsubscribe", &fork_id]);
    run_ok(&socket, &["bot", "delete", &bot_id]);

    // Usage and runtime errors map to exit codes 2 and 1 with stderr text.
    let (code, out, err) = run_cli(&[
        "--socket".to_owned(),
        socket.display().to_string(),
        "bot".to_owned(),
        "create".to_owned(),
        "--unknown".to_owned(),
    ]);
    assert_eq!(code, 2);
    assert!(out.is_empty());
    assert!(err.contains("unknown argument"));
    let (code, _, err) = run_cli(&["bot".to_owned(), "create".to_owned()]);
    assert_eq!(code, 2);
    assert!(err.contains("--socket"));
    let (code, out, err) = run_cli(&[
        "--socket".to_owned(),
        socket.display().to_string(),
        "bot".to_owned(),
        "get".to_owned(),
        "bot_018f0000-0000-7000-8000-000000000001".to_owned(),
    ]);
    assert_eq!(code, 1);
    assert!(out.is_empty());
    assert!(err.contains("not found"), "stderr: {err}");
    let (code, out, _) = run_cli(&["--help".to_owned()]);
    assert_eq!(code, 0);
    assert!(out.contains("thread fork"));
    let (code, out, _) = run_cli(&["--version".to_owned()]);
    assert_eq!(code, 0);
    assert!(out.contains("agos "));
    server.shutdown().unwrap();
}

#[test]
fn e2e_cli_subscribe_streams_ndjson_until_disconnect() {
    let home = TestHome::new();
    let config = ServerConfig::for_home(home.path());
    let mut config = config;
    config.memory.enabled = false;
    let (server, client) = start_server(&home, config, mock_driver(vec![]), None, None);
    let socket = server.socket_path().to_path_buf();
    let bot = create_bot(&client, None, None);
    let thread = create_thread(&client, &bot.bot_id, None);
    let buffer = Arc::new(Mutex::new(Vec::new()));
    let writer_buffer = Arc::clone(&buffer);
    let args = vec![
        "--socket".to_owned(),
        socket.display().to_string(),
        "thread".to_owned(),
        "subscribe".to_owned(),
        thread.thread_id.as_str().to_owned(),
    ];
    let handle = std::thread::spawn(move || {
        let mut out = SharedWriter {
            buffer: writer_buffer,
        };
        let mut err = Vec::new();
        let code = agos_cli::run_cli(&args, &mut out, &mut err);
        (code, String::from_utf8_lossy(&err).into_owned())
    });
    // Publish once the subscriber is attached; repeated sends make startup ordering deterministic.
    let mut published = false;
    for index in 0..200 {
        client
            .send_text(
                &thread.thread_id,
                format!("event-{index}"),
                None,
                Some(false),
                None,
                Some(TIMEOUT),
            )
            .unwrap();
        let has_output = {
            let data = buffer.lock().unwrap();
            !data.is_empty()
        };
        if has_output {
            published = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(published, "CLI subscribe produced no NDJSON output");
    server.shutdown().unwrap();
    let (code, err) = handle.join().expect("subscribe thread");
    assert_eq!(code, 0, "subscribe CLI failed: {err}");
    let text = String::from_utf8_lossy(&buffer.lock().unwrap()).into_owned();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    assert!(!lines.is_empty());
    for line in lines {
        let value: Value = serde_json::from_str(line).expect("NDJSON frame");
        assert!(value.get("subscription_id").is_some());
        assert!(value.get("thread_id").is_some());
        assert!(value.get("event").is_some());
    }
}
