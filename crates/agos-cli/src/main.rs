//! Agos command-line client entry point.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/protocol.md

#![forbid(unsafe_code)]

mod args;

use agos_client::{
    BotCreateParams, BotDeleteParams, BotGetParams, Client, ClientError, ContentBlockDto,
    DeliveryModeDto, PathEnv, SchedulerMetricsParams, ThreadBackgroundParams, ThreadCreateParams,
    ThreadDeleteParams, ThreadGetParams, ThreadInboxCancelParams, ThreadInboxParams,
    ThreadInboxQueueParams, ThreadInboxSteerParams, ThreadInterruptParams, ThreadSendParams,
    ThreadSubscribeParams, ThreadTerminateParams, encode_line, resolve_socket_path,
};
use args::{Command, Parsed, parse_args};
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::Path;
use std::process::ExitCode;

macro_rules! emit_json {
    ($out:expr, $value:expr) => {{
        let line = encode_line($value)
            .map_err(|error| format!("failed to encode JSON output: {error}"))?;
        write_stdout($out, &line)?;
    }};
}

const USAGE: &str = "\
agos - Agos command-line client

Usage:
  agos [--socket PATH] [--home DIR] <command> [options]

Global options:
  --socket PATH       Unix domain socket path (default: AGOS_SOCKET, then <home>/run/agos.sock)
  --home DIR          Agos home directory (default: AGOS_HOME, then platform default)
  --help, -h          Show this help
  --version           Show version

Commands:
  bot create [--name N] [--priority P]
  bot get BOT_ID
  bot delete BOT_ID
  thread create BOT_ID [--title T]
  thread get THREAD_ID
  thread send THREAD_ID --text TEXT [--text TEXT ...] [--delivery steer|queue] [--no-wake] [--dedup-key K]
  thread terminate THREAD_ID
  thread delete THREAD_ID
  thread interrupt THREAD_ID [--resume]
  thread background THREAD_ID
  thread inbox THREAD_ID
  thread inbox cancel THREAD_ID MESSAGE_ID
  thread inbox steer THREAD_ID MESSAGE_ID
  thread inbox queue THREAD_ID MESSAGE_ID
  thread subscribe THREAD_ID [--follow]
  scheduler metrics

Environment:
  AGOS_SOCKET         Unix domain socket path used when --socket is not given
  AGOS_HOME           Home directory used when --home is not given

Output:
  Successful commands print one deterministic JSON value per stdout line.
  Diagnostics and errors are written to stderr.
";

fn usage() -> &'static str {
    USAGE
}

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let env = PathEnv::from_process();
    let stdout = io::stdout();
    let stderr = io::stderr();
    let mut out = stdout.lock();
    let mut err = stderr.lock();
    ExitCode::from(run(args, &env, &mut out, &mut err))
}

fn run(args: Vec<OsString>, env: &PathEnv, out: &mut impl Write, err: &mut impl Write) -> u8 {
    let parsed = match parse_args(args) {
        Ok(parsed) => parsed,
        Err(message) => {
            let _ = writeln!(err, "agos: usage error: {message}");
            let _ = writeln!(err, "Try 'agos --help' for usage.");
            return 2;
        }
    };
    match parsed {
        Parsed::Help => {
            if out.write_all(usage().as_bytes()).is_err() || out.flush().is_err() {
                return 1;
            }
            0
        }
        Parsed::Version => {
            if writeln!(out, "agos {}", env!("CARGO_PKG_VERSION")).is_err() || out.flush().is_err()
            {
                return 1;
            }
            0
        }
        Parsed::Command {
            socket,
            home,
            command,
        } => match execute(socket.as_deref(), home.as_deref(), command, env, out) {
            Ok(()) => 0,
            Err(message) => {
                let _ = writeln!(err, "agos: {message}");
                1
            }
        },
    }
}

fn execute(
    socket: Option<&Path>,
    home: Option<&Path>,
    command: Command,
    env: &PathEnv,
    out: &mut impl Write,
) -> Result<(), String> {
    let socket_path = resolve_socket_path(socket, home, env)
        .map_err(|error| format!("failed to resolve socket path: {error}"))?;
    let client = Client::connect(&socket_path).map_err(|error| format_client_error(&error))?;
    match command {
        Command::BotCreate { name, priority } => {
            let result = client
                .bot_create(&BotCreateParams { name, priority })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::BotGet { bot_id } => {
            let result = client
                .bot_get(&BotGetParams { bot_id })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::BotDelete { bot_id } => {
            let result = client
                .bot_delete(&BotDeleteParams { bot_id })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadCreate { bot_id, title } => {
            let result = client
                .thread_create(&ThreadCreateParams { bot_id, title })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadGet { thread_id } => {
            let result = client
                .thread_get(&ThreadGetParams { thread_id })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadSend {
            thread_id,
            texts,
            delivery,
            wake,
            dedup_key,
        } => {
            let content = texts
                .into_iter()
                .map(|text| ContentBlockDto::Text {
                    text,
                    provenance: None,
                })
                .collect();
            let delivery = delivery.map(|value| match value.as_str() {
                "queue" => DeliveryModeDto::Queue,
                _ => DeliveryModeDto::Steer,
            });
            let result = client
                .thread_send(&ThreadSendParams {
                    thread_id,
                    content,
                    delivery,
                    wake: Some(wake),
                    dedup_key,
                })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadTerminate { thread_id } => {
            let result = client
                .thread_terminate(&ThreadTerminateParams { thread_id })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadDelete { thread_id } => {
            let result = client
                .thread_delete(&ThreadDeleteParams { thread_id })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadInterrupt { thread_id, resume } => {
            let result = client
                .thread_interrupt(&ThreadInterruptParams {
                    thread_id,
                    resume: Some(resume),
                })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadBackground { thread_id } => {
            let result = client
                .thread_background(&ThreadBackgroundParams { thread_id })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadInbox { thread_id } => {
            let result = client
                .thread_inbox(&ThreadInboxParams { thread_id })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadInboxCancel {
            thread_id,
            message_id,
        } => {
            let result = client
                .inbox_cancel(&ThreadInboxCancelParams {
                    thread_id,
                    inbox_id: message_id,
                })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadInboxSteer {
            thread_id,
            message_id,
        } => {
            let result = client
                .inbox_steer(&ThreadInboxSteerParams {
                    thread_id,
                    inbox_id: message_id,
                })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadInboxQueue {
            thread_id,
            message_id,
        } => {
            let result = client
                .inbox_queue(&ThreadInboxQueueParams {
                    thread_id,
                    inbox_id: message_id,
                })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::SchedulerMetrics => {
            let result = client
                .scheduler_metrics_with_params(&SchedulerMetricsParams {})
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, &result);
        }
        Command::ThreadSubscribe { thread_id, follow } => {
            let subscription = client
                .thread_subscribe(&ThreadSubscribeParams { thread_id })
                .map_err(|error| format_client_error(&error))?;
            emit_json!(out, subscription.result());
            if !follow {
                return Ok(());
            }
            loop {
                match subscription.next_event() {
                    Ok(params) => {
                        let notification = params.into_notification().map_err(|error| {
                            format!("failed to encode v0.thread.event notification: {error}")
                        })?;
                        emit_json!(out, &notification);
                    }
                    Err(error) => {
                        if is_clean_eof(&error) {
                            return Ok(());
                        }
                        return Err(format_client_error(&error));
                    }
                }
            }
        }
    }
    Ok(())
}

fn write_stdout(out: &mut impl Write, line: &[u8]) -> Result<(), String> {
    out.write_all(line)
        .map_err(|error| format!("failed to write stdout: {error}"))?;
    out.flush()
        .map_err(|error| format!("failed to flush stdout: {error}"))
}

fn is_clean_eof(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::UnexpectedEof {
            partial_line_bytes: 0
        }
    )
}

fn format_client_error(error: &ClientError) -> String {
    match error.rpc() {
        Some(details) => {
            let mut formatted = format!(
                "RPC error: code={} message={}",
                details.code, details.message
            );
            if let Some(agos_code) = &details.agos_code {
                formatted.push_str(&format!(" agos_code={agos_code}"));
            }
            if let Some(retryable) = details.retryable {
                formatted.push_str(&format!(" retryable={retryable}"));
            }
            formatted
        }
        None => error.to_string(),
    }
}
