//! Pure-std argument parsing for the `agos` CLI.
//!
//! Spec: docs/architecture/kernel.md

use std::ffi::{OsStr, OsString};
use std::path::PathBuf;

/// Parsed top-level invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Parsed {
    Help,
    Version,
    Command {
        socket: Option<PathBuf>,
        home: Option<PathBuf>,
        command: Command,
    },
}

/// Supported v0 CLI subcommands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Command {
    BotCreate {
        name: Option<String>,
    },
    BotGet {
        bot_id: String,
    },
    ThreadCreate {
        bot_id: String,
        title: Option<String>,
    },
    ThreadGet {
        thread_id: String,
    },
    ThreadSend {
        thread_id: String,
        texts: Vec<String>,
        wake: bool,
        dedup_key: Option<String>,
    },
    ThreadSubscribe {
        thread_id: String,
        after_seq: Option<u64>,
        follow: bool,
    },
}

enum GlobalOutcome {
    NotOption,
    Consumed,
    Done(Parsed),
}

struct Parser {
    args: Vec<OsString>,
    index: usize,
    socket: Option<PathBuf>,
    home: Option<PathBuf>,
}

impl Parser {
    fn new(args: Vec<OsString>) -> Self {
        Self {
            args,
            index: 0,
            socket: None,
            home: None,
        }
    }

    fn peek(&self) -> Option<&OsStr> {
        self.args.get(self.index).map(OsString::as_os_str)
    }

    fn next_token(&mut self) -> Option<OsString> {
        let token = self.args.get(self.index)?.clone();
        self.index += 1;
        Some(token)
    }

    fn take_os_value(&mut self, flag: &str) -> Result<OsString, String> {
        match self.args.get(self.index) {
            Some(value) => {
                let value = value.clone();
                self.index += 1;
                Ok(value)
            }
            None => Err(format!("option {flag} requires a value")),
        }
    }

    fn take_string_value(&mut self, flag: &str) -> Result<String, String> {
        let value = self.take_os_value(flag)?;
        value
            .into_string()
            .map_err(|_| format!("value for {flag} must be valid UTF-8"))
    }

    fn consume_global(&mut self) -> Result<GlobalOutcome, String> {
        let Some(token) = self.args.get(self.index) else {
            return Ok(GlobalOutcome::NotOption);
        };
        match token.to_str() {
            Some("--socket") => {
                self.index += 1;
                let value = self.take_os_value("--socket")?;
                self.socket = Some(PathBuf::from(value));
                Ok(GlobalOutcome::Consumed)
            }
            Some("--home") => {
                self.index += 1;
                let value = self.take_os_value("--home")?;
                self.home = Some(PathBuf::from(value));
                Ok(GlobalOutcome::Consumed)
            }
            Some("--help") | Some("-h") => {
                self.index += 1;
                Ok(GlobalOutcome::Done(Parsed::Help))
            }
            Some("--version") => {
                self.index += 1;
                Ok(GlobalOutcome::Done(Parsed::Version))
            }
            _ => Ok(GlobalOutcome::NotOption),
        }
    }

    fn finish(&self, command: Command) -> Parsed {
        Parsed::Command {
            socket: self.socket.clone(),
            home: self.home.clone(),
            command,
        }
    }

    fn parse_bot(&mut self) -> Result<Parsed, String> {
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(parsed),
                GlobalOutcome::Consumed => continue,
                GlobalOutcome::NotOption => {}
            }
            let Some(token) = self.peek().map(OsStr::to_os_string) else {
                return Err("missing bot subcommand".to_owned());
            };
            let Some(word) = token.to_str() else {
                return Err("bot subcommand must be valid UTF-8".to_owned());
            };
            match word {
                "create" => {
                    self.index += 1;
                    return self.parse_bot_create();
                }
                "get" => {
                    self.index += 1;
                    return self.parse_bot_get();
                }
                other if other.starts_with('-') => {
                    return Err(format!("unknown option '{other}'"));
                }
                other => return Err(format!("unknown bot subcommand '{other}'")),
            }
        }
    }

    fn parse_bot_create(&mut self) -> Result<Parsed, String> {
        let mut name = None;
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(parsed),
                GlobalOutcome::Consumed => continue,
                GlobalOutcome::NotOption => {}
            }
            let Some(token) = self.next_token() else {
                break;
            };
            let Some(word) = token.to_str() else {
                return Err("argument must be valid UTF-8".to_owned());
            };
            match word {
                "--name" => name = Some(self.take_string_value("--name")?),
                other if other.starts_with('-') => {
                    return Err(format!("unknown option '{other}' for bot create"));
                }
                other => return Err(format!("unexpected argument '{other}' for bot create")),
            }
        }
        Ok(self.finish(Command::BotCreate { name }))
    }

    fn parse_bot_get(&mut self) -> Result<Parsed, String> {
        let mut bot_id = None;
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(parsed),
                GlobalOutcome::Consumed => continue,
                GlobalOutcome::NotOption => {}
            }
            let Some(token) = self.next_token() else {
                break;
            };
            let Some(word) = token.to_str() else {
                return Err("argument must be valid UTF-8".to_owned());
            };
            if word.starts_with('-') {
                return Err(format!("unknown option '{word}' for bot get"));
            }
            if bot_id.is_some() {
                return Err(format!("unexpected argument '{word}' for bot get"));
            }
            bot_id = Some(word.to_owned());
        }
        let bot_id = bot_id.ok_or_else(|| "bot get requires BOT_ID".to_owned())?;
        Ok(self.finish(Command::BotGet { bot_id }))
    }

    fn parse_thread(&mut self) -> Result<Parsed, String> {
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(parsed),
                GlobalOutcome::Consumed => continue,
                GlobalOutcome::NotOption => {}
            }
            let Some(token) = self.peek().map(OsStr::to_os_string) else {
                return Err("missing thread subcommand".to_owned());
            };
            let Some(word) = token.to_str() else {
                return Err("thread subcommand must be valid UTF-8".to_owned());
            };
            match word {
                "create" => {
                    self.index += 1;
                    return self.parse_thread_create();
                }
                "get" => {
                    self.index += 1;
                    return self.parse_thread_get();
                }
                "send" => {
                    self.index += 1;
                    return self.parse_thread_send();
                }
                "subscribe" => {
                    self.index += 1;
                    return self.parse_thread_subscribe();
                }
                other if other.starts_with('-') => {
                    return Err(format!("unknown option '{other}'"));
                }
                other => return Err(format!("unknown thread subcommand '{other}'")),
            }
        }
    }

    fn parse_thread_create(&mut self) -> Result<Parsed, String> {
        let mut bot_id = None;
        let mut title = None;
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(parsed),
                GlobalOutcome::Consumed => continue,
                GlobalOutcome::NotOption => {}
            }
            let Some(token) = self.next_token() else {
                break;
            };
            let Some(word) = token.to_str() else {
                return Err("argument must be valid UTF-8".to_owned());
            };
            match word {
                "--title" => title = Some(self.take_string_value("--title")?),
                other if other.starts_with('-') => {
                    return Err(format!("unknown option '{other}' for thread create"));
                }
                other => {
                    if bot_id.is_some() {
                        return Err(format!("unexpected argument '{other}' for thread create"));
                    }
                    bot_id = Some(other.to_owned());
                }
            }
        }
        let bot_id = bot_id.ok_or_else(|| "thread create requires BOT_ID".to_owned())?;
        Ok(self.finish(Command::ThreadCreate { bot_id, title }))
    }

    fn parse_thread_get(&mut self) -> Result<Parsed, String> {
        let mut thread_id = None;
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(parsed),
                GlobalOutcome::Consumed => continue,
                GlobalOutcome::NotOption => {}
            }
            let Some(token) = self.next_token() else {
                break;
            };
            let Some(word) = token.to_str() else {
                return Err("argument must be valid UTF-8".to_owned());
            };
            if word.starts_with('-') {
                return Err(format!("unknown option '{word}' for thread get"));
            }
            if thread_id.is_some() {
                return Err(format!("unexpected argument '{word}' for thread get"));
            }
            thread_id = Some(word.to_owned());
        }
        let thread_id = thread_id.ok_or_else(|| "thread get requires THREAD_ID".to_owned())?;
        Ok(self.finish(Command::ThreadGet { thread_id }))
    }

    fn parse_thread_send(&mut self) -> Result<Parsed, String> {
        let mut thread_id = None;
        let mut texts = Vec::new();
        let mut wake = true;
        let mut dedup_key = None;
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(parsed),
                GlobalOutcome::Consumed => continue,
                GlobalOutcome::NotOption => {}
            }
            let Some(token) = self.next_token() else {
                break;
            };
            let Some(word) = token.to_str() else {
                return Err("argument must be valid UTF-8".to_owned());
            };
            match word {
                "--text" => texts.push(self.take_string_value("--text")?),
                "--no-wake" => wake = false,
                "--dedup-key" => dedup_key = Some(self.take_string_value("--dedup-key")?),
                other if other.starts_with('-') => {
                    return Err(format!("unknown option '{other}' for thread send"));
                }
                other => {
                    if thread_id.is_some() {
                        return Err(format!("unexpected argument '{other}' for thread send"));
                    }
                    thread_id = Some(other.to_owned());
                }
            }
        }
        let thread_id = thread_id.ok_or_else(|| "thread send requires THREAD_ID".to_owned())?;
        if texts.is_empty() {
            return Err("thread send requires at least one --text".to_owned());
        }
        Ok(self.finish(Command::ThreadSend {
            thread_id,
            texts,
            wake,
            dedup_key,
        }))
    }

    fn parse_thread_subscribe(&mut self) -> Result<Parsed, String> {
        let mut thread_id = None;
        let mut after_seq = None;
        let mut follow = false;
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(parsed),
                GlobalOutcome::Consumed => continue,
                GlobalOutcome::NotOption => {}
            }
            let Some(token) = self.next_token() else {
                break;
            };
            let Some(word) = token.to_str() else {
                return Err("argument must be valid UTF-8".to_owned());
            };
            match word {
                "--after-seq" => {
                    let raw = self.take_string_value("--after-seq")?;
                    after_seq = Some(parse_u64("--after-seq", &raw)?);
                }
                "--follow" => follow = true,
                other if other.starts_with('-') => {
                    return Err(format!("unknown option '{other}' for thread subscribe"));
                }
                other => {
                    if thread_id.is_some() {
                        return Err(format!(
                            "unexpected argument '{other}' for thread subscribe"
                        ));
                    }
                    thread_id = Some(other.to_owned());
                }
            }
        }
        let thread_id =
            thread_id.ok_or_else(|| "thread subscribe requires THREAD_ID".to_owned())?;
        Ok(self.finish(Command::ThreadSubscribe {
            thread_id,
            after_seq,
            follow,
        }))
    }
}

fn parse_u64(flag: &str, raw: &str) -> Result<u64, String> {
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(format!(
            "invalid value '{raw}' for {flag}: expected a non-negative integer"
        ));
    }
    raw.parse::<u64>()
        .map_err(|_| format!("invalid value '{raw}' for {flag}: value is out of range"))
}

/// Parse process arguments (without the binary name).
pub(crate) fn parse_args(args: Vec<OsString>) -> Result<Parsed, String> {
    let mut parser = Parser::new(args);
    loop {
        match parser.consume_global()? {
            GlobalOutcome::Done(parsed) => return Ok(parsed),
            GlobalOutcome::Consumed => continue,
            GlobalOutcome::NotOption => {}
        }
        let Some(token) = parser.peek().map(OsStr::to_os_string) else {
            return Err("missing command".to_owned());
        };
        let Some(word) = token.to_str() else {
            return Err("command must be valid UTF-8".to_owned());
        };
        match word {
            "bot" => {
                parser.index += 1;
                return parser.parse_bot();
            }
            "thread" => {
                parser.index += 1;
                return parser.parse_thread();
            }
            other if other.starts_with('-') => return Err(format!("unknown option '{other}'")),
            other => return Err(format!("unknown command '{other}'")),
        }
    }
}
