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
        priority: Option<u8>,
    },
    BotGet {
        bot_id: String,
    },
    BotDelete {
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
        delivery: Option<String>,
        wake: bool,
        dedup_key: Option<String>,
    },
    ThreadTerminate {
        thread_id: String,
    },
    ThreadDelete {
        thread_id: String,
    },
    ThreadInterrupt {
        thread_id: String,
        resume: bool,
    },
    ThreadBackground {
        thread_id: String,
    },
    ThreadInbox {
        thread_id: String,
    },
    ThreadInboxCancel {
        thread_id: String,
        message_id: String,
    },
    ThreadInboxSteer {
        thread_id: String,
        message_id: String,
    },
    ThreadInboxQueue {
        thread_id: String,
        message_id: String,
    },
    ThreadSubscribe {
        thread_id: String,
        follow: bool,
    },
    SchedulerMetrics,
}

enum GlobalOutcome {
    NotOption,
    Consumed,
    Done(Parsed),
}

enum PositionalOutcome {
    Help(Parsed),
    Values(Vec<String>),
}

enum ThreadInboxAction {
    Cancel,
    Steer,
    Queue,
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
                "delete" => {
                    self.index += 1;
                    return self.parse_bot_delete();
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
        let mut priority = None;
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
                "--priority" => {
                    let value = self.take_string_value("--priority")?;
                    let parsed = value.parse::<u16>().map_err(|_| {
                        format!("invalid value '{value}' for --priority: expected integer 0-255")
                    })?;
                    if parsed > 255 {
                        return Err(format!(
                            "invalid value '{value}' for --priority: expected integer 0-255"
                        ));
                    }
                    priority = Some(parsed as u8);
                }
                other if other.starts_with('-') => {
                    return Err(format!("unknown option '{other}' for bot create"));
                }
                other => return Err(format!("unexpected argument '{other}' for bot create")),
            }
        }
        Ok(self.finish(Command::BotCreate { name, priority }))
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

    fn parse_bot_delete(&mut self) -> Result<Parsed, String> {
        match self.parse_positionals("bot delete", 1, "BOT_ID")? {
            PositionalOutcome::Help(parsed) => Ok(parsed),
            PositionalOutcome::Values(values) => Ok(self.finish(Command::BotDelete {
                bot_id: values[0].clone(),
            })),
        }
    }

    fn parse_positionals(
        &mut self,
        command: &str,
        expected: usize,
        required_names: &str,
    ) -> Result<PositionalOutcome, String> {
        let mut values = Vec::new();
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(PositionalOutcome::Help(parsed)),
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
                return Err(format!("unknown option '{word}' for {command}"));
            }
            if values.len() >= expected {
                return Err(format!("unexpected argument '{word}' for {command}"));
            }
            values.push(word.to_owned());
        }
        if values.len() != expected {
            return Err(format!("{command} requires {required_names}"));
        }
        Ok(PositionalOutcome::Values(values))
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
                "terminate" => {
                    self.index += 1;
                    return self.parse_thread_terminate();
                }
                "delete" => {
                    self.index += 1;
                    return self.parse_thread_delete();
                }
                "interrupt" => {
                    self.index += 1;
                    return self.parse_thread_interrupt();
                }
                "background" => {
                    self.index += 1;
                    return self.parse_thread_background();
                }
                "inbox" => {
                    self.index += 1;
                    return self.parse_thread_inbox();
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
        let mut delivery = None;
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
                "--delivery" => {
                    let value = self.take_string_value("--delivery")?;
                    if value != "steer" && value != "queue" {
                        return Err(format!(
                            "invalid value '{value}' for --delivery: expected steer or queue"
                        ));
                    }
                    delivery = Some(value);
                }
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
            delivery,
            wake,
            dedup_key,
        }))
    }

    fn parse_thread_terminate(&mut self) -> Result<Parsed, String> {
        match self.parse_positionals("thread terminate", 1, "THREAD_ID")? {
            PositionalOutcome::Help(parsed) => Ok(parsed),
            PositionalOutcome::Values(values) => Ok(self.finish(Command::ThreadTerminate {
                thread_id: values[0].clone(),
            })),
        }
    }

    fn parse_thread_delete(&mut self) -> Result<Parsed, String> {
        match self.parse_positionals("thread delete", 1, "THREAD_ID")? {
            PositionalOutcome::Help(parsed) => Ok(parsed),
            PositionalOutcome::Values(values) => Ok(self.finish(Command::ThreadDelete {
                thread_id: values[0].clone(),
            })),
        }
    }

    fn parse_thread_background(&mut self) -> Result<Parsed, String> {
        match self.parse_positionals("thread background", 1, "THREAD_ID")? {
            PositionalOutcome::Help(parsed) => Ok(parsed),
            PositionalOutcome::Values(values) => Ok(self.finish(Command::ThreadBackground {
                thread_id: values[0].clone(),
            })),
        }
    }

    fn parse_thread_interrupt(&mut self) -> Result<Parsed, String> {
        let mut thread_id = None;
        let mut resume = false;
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
                "--resume" => resume = true,
                other if other.starts_with('-') => {
                    return Err(format!("unknown option '{other}' for thread interrupt"));
                }
                other => {
                    if thread_id.is_some() {
                        return Err(format!(
                            "unexpected argument '{other}' for thread interrupt"
                        ));
                    }
                    thread_id = Some(other.to_owned());
                }
            }
        }
        let thread_id =
            thread_id.ok_or_else(|| "thread interrupt requires THREAD_ID".to_owned())?;
        Ok(self.finish(Command::ThreadInterrupt { thread_id, resume }))
    }

    fn parse_thread_inbox(&mut self) -> Result<Parsed, String> {
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(parsed),
                GlobalOutcome::Consumed => continue,
                GlobalOutcome::NotOption => {}
            }
            match self.peek().and_then(OsStr::to_str) {
                Some("cancel") => {
                    self.index += 1;
                    return self.parse_thread_inbox_control(ThreadInboxAction::Cancel);
                }
                Some("steer") => {
                    self.index += 1;
                    return self.parse_thread_inbox_control(ThreadInboxAction::Steer);
                }
                Some("queue") => {
                    self.index += 1;
                    return self.parse_thread_inbox_control(ThreadInboxAction::Queue);
                }
                _ => {
                    return match self.parse_positionals("thread inbox", 1, "THREAD_ID")? {
                        PositionalOutcome::Help(parsed) => Ok(parsed),
                        PositionalOutcome::Values(values) => {
                            Ok(self.finish(Command::ThreadInbox {
                                thread_id: values[0].clone(),
                            }))
                        }
                    };
                }
            }
        }
    }

    fn parse_thread_inbox_control(&mut self, action: ThreadInboxAction) -> Result<Parsed, String> {
        let command = match action {
            ThreadInboxAction::Cancel => "thread inbox cancel",
            ThreadInboxAction::Steer => "thread inbox steer",
            ThreadInboxAction::Queue => "thread inbox queue",
        };
        match self.parse_positionals(command, 2, "THREAD_ID MESSAGE_ID")? {
            PositionalOutcome::Help(parsed) => Ok(parsed),
            PositionalOutcome::Values(values) => {
                let thread_id = values[0].clone();
                let message_id = values[1].clone();
                let command = match action {
                    ThreadInboxAction::Cancel => Command::ThreadInboxCancel {
                        thread_id,
                        message_id,
                    },
                    ThreadInboxAction::Steer => Command::ThreadInboxSteer {
                        thread_id,
                        message_id,
                    },
                    ThreadInboxAction::Queue => Command::ThreadInboxQueue {
                        thread_id,
                        message_id,
                    },
                };
                Ok(self.finish(command))
            }
        }
    }

    fn parse_thread_subscribe(&mut self) -> Result<Parsed, String> {
        let mut thread_id = None;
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
        Ok(self.finish(Command::ThreadSubscribe { thread_id, follow }))
    }

    fn parse_scheduler(&mut self) -> Result<Parsed, String> {
        loop {
            match self.consume_global()? {
                GlobalOutcome::Done(parsed) => return Ok(parsed),
                GlobalOutcome::Consumed => continue,
                GlobalOutcome::NotOption => {}
            }
            let Some(token) = self.peek().map(OsStr::to_os_string) else {
                return Err("missing scheduler subcommand".to_owned());
            };
            let Some(word) = token.to_str() else {
                return Err("scheduler subcommand must be valid UTF-8".to_owned());
            };
            match word {
                "metrics" => {
                    self.index += 1;
                    return self.parse_scheduler_metrics();
                }
                other if other.starts_with('-') => {
                    return Err(format!("unknown option '{other}'"));
                }
                other => return Err(format!("unknown scheduler subcommand '{other}'")),
            }
        }
    }

    fn parse_scheduler_metrics(&mut self) -> Result<Parsed, String> {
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
                return Err(format!("unknown option '{word}' for scheduler metrics"));
            }
            return Err(format!(
                "unexpected argument '{word}' for scheduler metrics"
            ));
        }
        Ok(self.finish(Command::SchedulerMetrics))
    }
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
            "scheduler" => {
                parser.index += 1;
                return parser.parse_scheduler();
            }
            other if other.starts_with('-') => return Err(format!("unknown option '{other}'")),
            other => return Err(format!("unknown command '{other}'")),
        }
    }
}
