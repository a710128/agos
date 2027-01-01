//! CLI argument parsing and command dispatch over the client library.
//!
//! Spec: docs/architecture/protocol.md

use crate::Client;
use agos_domain::{BotId, Delivery, MessageId, ThreadId};
use agos_protocol::{BotCreateParams, ThreadCreateParams, ThreadForkParams, ThreadGetParams};
use serde::Serialize;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

/// CLI failure classified by exit code.
#[derive(Debug)]
pub enum CliError {
    /// Argument or usage error (exit code 2).
    Usage(String),
    /// Connection, RPC, or output runtime error (exit code 1).
    Runtime(String),
}

impl From<crate::ClientError> for CliError {
    fn from(error: crate::ClientError) -> Self {
        Self::Runtime(error.to_string())
    }
}

fn usage() -> &'static str {
    "usage: agos [--socket <path>] [--timeout-ms <ms>] <command>\n\
\n\
commands:\n\
  bot create [--name <name>] [--priority <0-255>]\n\
  bot get <bot_id>\n\
  bot delete <bot_id>\n\
  thread create <bot_id> [--title <title>] [--priority <0-255>]\n\
  thread get <thread_id> [--after <message_id>] [--limit <n>]\n\
  thread send <thread_id> <content...> [--delivery steer|queue] [--wake true|false] [--dedup-key <key>]\n\
  thread fork <thread_id> [--title <title>] [--priority <0-255>]\n\
  thread terminate <thread_id> [--reason <reason>]\n\
  thread delete <thread_id> [--reason <reason>]\n\
  thread interrupt <thread_id> [--reason <reason>]\n\
  thread background <thread_id>\n\
  thread inbox <thread_id>\n\
  thread inbox cancel|steer|queue <thread_id> <inbox_id>\n\
  thread subscribe <thread_id>\n\
  thread unsubscribe <thread_id>\n\
  scheduler metrics"
}

fn parse_u8(value: &str, name: &str) -> Result<u8, CliError> {
    value
        .parse::<u8>()
        .map_err(|_| CliError::Usage(format!("invalid {name}: {value:?}")))
}

fn parse_u64(value: &str, name: &str) -> Result<u64, CliError> {
    value
        .parse::<u64>()
        .map_err(|_| CliError::Usage(format!("invalid {name}: {value:?}")))
}

fn parse_usize(value: &str, name: &str) -> Result<usize, CliError> {
    value
        .parse::<usize>()
        .map_err(|_| CliError::Usage(format!("invalid {name}: {value:?}")))
}

fn parse_bool(value: &str, name: &str) -> Result<bool, CliError> {
    match value {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(CliError::Usage(format!("invalid {name}: {value:?}"))),
    }
}

fn take_value(args: &[String], index: &mut usize, option: &str) -> Result<String, CliError> {
    *index += 1;
    args.get(*index)
        .cloned()
        .ok_or_else(|| CliError::Usage(format!("{option} requires a value")))
}

fn print_json<T: Serialize>(value: &T, out: &mut dyn Write) -> Result<(), CliError> {
    let text = serde_json::to_string(value)
        .map_err(|error| CliError::Runtime(format!("serialize output: {error}")))?;
    writeln!(out, "{text}").map_err(|error| CliError::Runtime(format!("write output: {error}")))?;
    Ok(())
}

fn run(args: &[String], out: &mut dyn Write) -> Result<(), CliError> {
    let mut socket: Option<PathBuf> = None;
    let mut timeout = Some(Duration::from_secs(30));
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--help" | "-h" => {
                writeln!(out, "{}", usage()).map_err(|e| CliError::Runtime(e.to_string()))?;
                return Ok(());
            }
            "--version" | "-V" => {
                writeln!(out, "agos {}", env!("CARGO_PKG_VERSION"))
                    .map_err(|e| CliError::Runtime(e.to_string()))?;
                return Ok(());
            }
            "--socket" => {
                socket = Some(PathBuf::from(take_value(args, &mut index, "--socket")?));
            }
            "--timeout-ms" => {
                let raw = take_value(args, &mut index, "--timeout-ms")?;
                let millis = parse_u64(&raw, "--timeout-ms")?;
                timeout = if millis == 0 {
                    None
                } else {
                    Some(Duration::from_millis(millis))
                };
            }
            token if token.starts_with('-') => {
                return Err(CliError::Usage(format!("unknown option {token:?}")));
            }
            _ => break,
        }
        index += 1;
    }
    if index >= args.len() {
        return Err(CliError::Usage("missing command".to_owned()));
    }
    let socket = socket
        .or_else(|| std::env::var("AGOS_SOCKET").ok().map(PathBuf::from))
        .ok_or_else(|| CliError::Usage("--socket or AGOS_SOCKET is required".to_owned()))?;
    let client = Client::connect(&socket).map_err(CliError::from)?;
    let command = args[index].as_str();
    let rest = &args[index + 1..];
    match command {
        "bot" => run_bot(&client, rest, timeout, out),
        "thread" => run_thread(&client, rest, timeout, out),
        "subscribe" => run_subscribe(&client, rest, timeout, out),
        "scheduler" => run_scheduler(&client, rest, timeout, out),
        other => Err(CliError::Usage(format!("unknown command {other:?}"))),
    }
}

fn run_bot(
    client: &Client,
    args: &[String],
    timeout: Option<Duration>,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let Some(sub) = args.first() else {
        return Err(CliError::Usage("missing bot subcommand".to_owned()));
    };
    let rest = &args[1..];
    match sub.as_str() {
        "create" => {
            let mut name = None;
            let mut priority = None;
            let mut index = 0;
            while index < rest.len() {
                match rest[index].as_str() {
                    "--name" => name = Some(take_value(rest, &mut index, "--name")?),
                    "--priority" => {
                        let raw = take_value(rest, &mut index, "--priority")?;
                        priority = Some(parse_u8(&raw, "--priority")?);
                    }
                    token => return Err(CliError::Usage(format!("unknown argument {token:?}"))),
                }
                index += 1;
            }
            let result = client.bot_create(&BotCreateParams { name, priority }, timeout)?;
            print_json(&result, out)
        }
        "get" => {
            if rest.len() != 1 {
                return Err(CliError::Usage("usage: agos bot get <bot_id>".to_owned()));
            }
            let bot_id = BotId::parse(&rest[0])
                .map_err(|error| CliError::Usage(format!("invalid bot_id: {error}")))?;
            let result = client.bot_get(&bot_id, timeout)?;
            print_json(&result, out)
        }
        "delete" => {
            if rest.len() != 1 {
                return Err(CliError::Usage(
                    "usage: agos bot delete <bot_id>".to_owned(),
                ));
            }
            let bot_id = BotId::parse(&rest[0])
                .map_err(|error| CliError::Usage(format!("invalid bot_id: {error}")))?;
            let result = client.bot_delete(&bot_id, timeout)?;
            print_json(&result, out)
        }
        other => Err(CliError::Usage(format!("unknown bot subcommand {other:?}"))),
    }
}

fn run_thread(
    client: &Client,
    args: &[String],
    timeout: Option<Duration>,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let Some(sub) = args.first() else {
        return Err(CliError::Usage("missing thread subcommand".to_owned()));
    };
    let rest = &args[1..];
    match sub.as_str() {
        "create" => {
            if rest.is_empty() {
                return Err(CliError::Usage("missing bot_id".to_owned()));
            }
            let bot_id = BotId::parse(&rest[0])
                .map_err(|error| CliError::Usage(format!("invalid bot_id: {error}")))?;
            let mut title = None;
            let mut priority = None;
            let mut index = 1;
            while index < rest.len() {
                match rest[index].as_str() {
                    "--title" => title = Some(take_value(rest, &mut index, "--title")?),
                    "--priority" => {
                        let raw = take_value(rest, &mut index, "--priority")?;
                        priority = Some(parse_u8(&raw, "--priority")?);
                    }
                    token => return Err(CliError::Usage(format!("unknown argument {token:?}"))),
                }
                index += 1;
            }
            let result = client.thread_create(
                &ThreadCreateParams {
                    bot_id,
                    title,
                    priority,
                },
                timeout,
            )?;
            print_json(&result, out)
        }
        "get" => {
            if rest.is_empty() {
                return Err(CliError::Usage("missing thread_id".to_owned()));
            }
            let thread_id = ThreadId::parse(&rest[0])
                .map_err(|error| CliError::Usage(format!("invalid thread_id: {error}")))?;
            let mut after_message_id = None;
            let mut limit = None;
            let mut index = 1;
            while index < rest.len() {
                match rest[index].as_str() {
                    "--after" => {
                        let raw = take_value(rest, &mut index, "--after")?;
                        after_message_id = Some(MessageId::parse(raw).map_err(|error| {
                            CliError::Usage(format!("invalid --after: {error}"))
                        })?);
                    }
                    "--limit" => {
                        let raw = take_value(rest, &mut index, "--limit")?;
                        limit = Some(parse_usize(&raw, "--limit")?);
                    }
                    token => return Err(CliError::Usage(format!("unknown argument {token:?}"))),
                }
                index += 1;
            }
            let result = client.thread_get(
                &ThreadGetParams {
                    thread_id,
                    after_message_id,
                    limit,
                },
                timeout,
            )?;
            print_json(&result, out)
        }
        "send" => run_thread_send(client, rest, timeout, out),
        "fork" => {
            if rest.is_empty() {
                return Err(CliError::Usage("missing thread_id".to_owned()));
            }
            let thread_id = ThreadId::parse(&rest[0])
                .map_err(|error| CliError::Usage(format!("invalid thread_id: {error}")))?;
            let mut title = None;
            let mut priority = None;
            let mut index = 1;
            while index < rest.len() {
                match rest[index].as_str() {
                    "--title" => title = Some(take_value(rest, &mut index, "--title")?),
                    "--priority" => {
                        let raw = take_value(rest, &mut index, "--priority")?;
                        priority = Some(parse_u8(&raw, "--priority")?);
                    }
                    token => return Err(CliError::Usage(format!("unknown argument {token:?}"))),
                }
                index += 1;
            }
            let result = client.thread_fork(
                &ThreadForkParams {
                    thread_id,
                    title,
                    priority,
                },
                timeout,
            )?;
            print_json(&result, out)
        }
        "terminate" | "delete" | "interrupt" => {
            let thread_id = rest
                .first()
                .ok_or_else(|| CliError::Usage("missing thread_id".to_owned()))?;
            let thread_id = ThreadId::parse(thread_id)
                .map_err(|error| CliError::Usage(format!("invalid thread_id: {error}")))?;
            let mut reason = None;
            let mut index = 1;
            while index < rest.len() {
                match rest[index].as_str() {
                    "--reason" => reason = Some(take_value(rest, &mut index, "--reason")?),
                    token => return Err(CliError::Usage(format!("unknown argument {token:?}"))),
                }
                index += 1;
            }
            match sub.as_str() {
                "terminate" => {
                    print_json(&client.thread_terminate(&thread_id, reason, timeout)?, out)
                }
                "delete" => print_json(&client.thread_delete(&thread_id, reason, timeout)?, out),
                _ => print_json(&client.thread_interrupt(&thread_id, reason, timeout)?, out),
            }
        }
        "background" => {
            if rest.len() != 1 {
                return Err(CliError::Usage(
                    "usage: agos thread background <thread_id>".to_owned(),
                ));
            }
            let thread_id = ThreadId::parse(&rest[0])
                .map_err(|error| CliError::Usage(format!("invalid thread_id: {error}")))?;
            print_json(&client.thread_background(&thread_id, timeout)?, out)
        }
        "inbox" => run_thread_inbox(client, rest, timeout, out),
        "subscribe" => run_subscribe(client, rest, timeout, out),
        "unsubscribe" => {
            if rest.len() != 1 {
                return Err(CliError::Usage(
                    "usage: agos thread unsubscribe <thread_id>".to_owned(),
                ));
            }
            let thread_id = ThreadId::parse(&rest[0])
                .map_err(|error| CliError::Usage(format!("invalid thread_id: {error}")))?;
            print_json(&client.thread_unsubscribe(&thread_id, timeout)?, out)
        }
        other => Err(CliError::Usage(format!(
            "unknown thread subcommand {other:?}"
        ))),
    }
}

fn run_thread_send(
    client: &Client,
    rest: &[String],
    timeout: Option<Duration>,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    if rest.is_empty() {
        return Err(CliError::Usage("missing thread_id".to_owned()));
    }
    let thread_id = ThreadId::parse(&rest[0])
        .map_err(|error| CliError::Usage(format!("invalid thread_id: {error}")))?;
    let mut content_parts: Vec<String> = Vec::new();
    let mut delivery = None;
    let mut wake = None;
    let mut dedup_key = None;
    let mut index = 1;
    while index < rest.len() {
        match rest[index].as_str() {
            "--delivery" => {
                let raw = take_value(rest, &mut index, "--delivery")?;
                delivery = Some(match raw.as_str() {
                    "steer" => Delivery::Steer,
                    "queue" => Delivery::Queue,
                    _ => {
                        return Err(CliError::Usage(format!("invalid --delivery: {raw:?}")));
                    }
                });
            }
            "--wake" => {
                let raw = take_value(rest, &mut index, "--wake")?;
                wake = Some(parse_bool(&raw, "--wake")?);
            }
            "--dedup-key" => dedup_key = Some(take_value(rest, &mut index, "--dedup-key")?),
            token if token.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown option {token:?}")));
            }
            token => content_parts.push(token.to_owned()),
        }
        index += 1;
    }
    if content_parts.is_empty() {
        return Err(CliError::Usage("missing message content".to_owned()));
    }
    let text = content_parts.join(" ");
    let result = client.send_text(&thread_id, text, delivery, wake, dedup_key, timeout)?;
    print_json(&result, out)
}

fn run_thread_inbox(
    client: &Client,
    rest: &[String],
    timeout: Option<Duration>,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let Some(first) = rest.first() else {
        return Err(CliError::Usage("missing thread_id".to_owned()));
    };
    match first.as_str() {
        "cancel" | "steer" | "queue" => {
            if rest.len() != 3 {
                return Err(CliError::Usage(format!(
                    "usage: agos thread inbox {first} <thread_id> <inbox_id>"
                )));
            }
            let thread_id = ThreadId::parse(&rest[1])
                .map_err(|error| CliError::Usage(format!("invalid thread_id: {error}")))?;
            let inbox_id = MessageId::parse(&rest[2])
                .map_err(|error| CliError::Usage(format!("invalid inbox_id: {error}")))?;
            match first.as_str() {
                "cancel" => print_json(
                    &client.thread_inbox_cancel(&thread_id, &inbox_id, timeout)?,
                    out,
                ),
                "steer" => print_json(
                    &client.thread_inbox_steer(&thread_id, &inbox_id, timeout)?,
                    out,
                ),
                _ => print_json(
                    &client.thread_inbox_queue(&thread_id, &inbox_id, timeout)?,
                    out,
                ),
            }
        }
        _ => {
            if rest.len() != 1 {
                return Err(CliError::Usage(
                    "usage: agos thread inbox <thread_id>".to_owned(),
                ));
            }
            let thread_id = ThreadId::parse(&rest[0])
                .map_err(|error| CliError::Usage(format!("invalid thread_id: {error}")))?;
            print_json(&client.thread_inbox(&thread_id, timeout)?, out)
        }
    }
}

fn run_subscribe(
    client: &Client,
    rest: &[String],
    timeout: Option<Duration>,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    if rest.len() != 1 {
        return Err(CliError::Usage(
            "usage: agos thread subscribe <thread_id>".to_owned(),
        ));
    }
    let thread_id = ThreadId::parse(&rest[0])
        .map_err(|error| CliError::Usage(format!("invalid thread_id: {error}")))?;
    let subscription = client.thread_subscribe(&thread_id, timeout)?;
    while let Some(event) = subscription.next_event(None) {
        let line = serde_json::to_string(&event)
            .map_err(|error| CliError::Runtime(format!("serialize event: {error}")))?;
        writeln!(out, "{line}").map_err(|error| CliError::Runtime(error.to_string()))?;
        out.flush()
            .map_err(|error| CliError::Runtime(error.to_string()))?;
    }
    Ok(())
}

fn run_scheduler(
    client: &Client,
    args: &[String],
    timeout: Option<Duration>,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    match args.first().map(String::as_str) {
        Some("metrics") if args.len() == 1 => {
            let result = client.scheduler_metrics(timeout)?;
            print_json(&result, out)
        }
        _ => Err(CliError::Usage("usage: agos scheduler metrics".to_owned())),
    }
}

/// Execute CLI arguments against stdout/stderr writers and return the exit code.
pub fn run_cli(args: &[String], out: &mut dyn Write, err: &mut dyn Write) -> i32 {
    match run(args, out) {
        Ok(()) => 0,
        Err(CliError::Usage(message)) => {
            let _ = writeln!(err, "error: {message}");
            2
        }
        Err(CliError::Runtime(message)) => {
            let _ = writeln!(err, "error: {message}");
            1
        }
    }
}
