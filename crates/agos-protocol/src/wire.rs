//! Wire DTOs for domain objects and explicit domain conversions.
//!
//! Spec: docs/architecture/protocol.md

use agos_domain::{
    Bot, BotId, ContentBlock, Message, MessageId, MessageSource, Provenance, Thread, ThreadId,
    Timestamp,
};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Errors returned when converting wire DTOs into domain values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConversionError {
    /// An identifier field failed validation.
    InvalidId {
        /// Field path that failed validation.
        field: &'static str,
    },
    /// The message source variant is unknown or unsupported.
    UnknownSource,
    /// A content block provenance variant is unknown or unsupported.
    UnknownProvenance,
    /// A server message content block did not carry provenance.
    MissingProvenance {
        /// Index of the offending content block.
        block_index: usize,
    },
    /// A client-submitted content block carried provenance, which is forbidden.
    ClientProvenanceForbidden {
        /// Index of the offending content block.
        block_index: usize,
    },
    /// A content block kind is not supported by M1.
    UnsupportedContentBlock {
        /// Index of the offending content block.
        block_index: usize,
    },
}

impl fmt::Display for ConversionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidId { field } => write!(f, "invalid identifier in field {field}"),
            Self::UnknownSource => f.write_str("unknown message source"),
            Self::UnknownProvenance => f.write_str("unknown content block provenance"),
            Self::MissingProvenance { block_index } => {
                write!(f, "content block {block_index} is missing provenance")
            }
            Self::ClientProvenanceForbidden { block_index } => {
                write!(
                    f,
                    "client content block {block_index} must not carry provenance"
                )
            }
            Self::UnsupportedContentBlock { block_index } => {
                write!(f, "content block {block_index} kind is not supported by M1")
            }
        }
    }
}

impl std::error::Error for ConversionError {}

/// Wire message source shape, discriminated by `kind`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum MessageSourceDto {
    /// A message authored by the user.
    User,
    /// A message submitted by a named client.
    Client {
        /// Stable client identifier.
        client_id: String,
    },
    /// A message produced by a model driver.
    Model,
    /// A message produced by a tool.
    Tool {
        /// Tool name.
        name: String,
    },
    /// A message produced by the memory subsystem.
    Memory,
    /// A message produced by a timer.
    Timer {
        /// Stable timer identifier.
        timer_id: String,
    },
    /// A message delivered by a webhook.
    Webhook {
        /// Stable webhook identifier.
        webhook_id: String,
    },
    /// A message produced by a subthread.
    Subthread {
        /// `thr_` identifier of the producing thread.
        thread_id: String,
    },
    /// An unknown future source variant, ignored for additive compatibility.
    #[serde(other)]
    Unknown,
}

/// Wire provenance shape attached to each content block, discriminated by `kind`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ProvenanceDto {
    /// Written directly by the user.
    User,
    /// Written on behalf of a named client.
    Client {
        /// Stable client identifier.
        client_id: String,
    },
    /// Produced by a model driver.
    Model {
        /// Driver type, for example `mock`.
        driver: String,
        /// Model or script identifier within the driver.
        model: String,
    },
    /// Produced by a tool.
    Tool {
        /// Tool name.
        name: String,
    },
    /// Produced by the memory subsystem.
    Memory,
    /// Produced by a timer.
    Timer {
        /// Stable timer identifier.
        timer_id: String,
    },
    /// Produced by a webhook.
    Webhook {
        /// Stable webhook identifier.
        webhook_id: String,
    },
    /// Produced by a subthread.
    Subthread {
        /// `thr_` identifier of the producing thread.
        thread_id: String,
    },
    /// Injected by kernel/system machinery.
    System,
    /// An unknown future provenance variant.
    #[serde(other)]
    Unknown,
}

/// Wire content block shape.
///
/// Server messages always include provenance. Client `v0.thread.send` blocks
/// must omit provenance; the server stamps it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ContentBlockDto {
    /// A text content block.
    Text {
        /// UTF-8 text payload.
        text: String,
        /// Present on server output, absent on client input.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provenance: Option<ProvenanceDto>,
    },
    /// An unknown future content block kind.
    #[serde(other)]
    Unknown,
}

/// Wire Bot shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BotDto {
    /// `bot_` identifier.
    pub id: String,
    /// Optional human-readable Bot name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Creation timestamp as Unix epoch milliseconds (UTC).
    pub created_at: u64,
}

/// Wire Thread shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadDto {
    /// `thr_` identifier.
    pub id: String,
    /// Owning `bot_` identifier.
    pub bot_id: String,
    /// Optional human-readable title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Creation timestamp as Unix epoch milliseconds (UTC).
    pub created_at: u64,
}

/// Wire Message shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageDto {
    /// `msg_` identifier.
    pub id: String,
    /// Target `thr_` identifier.
    pub thread_id: String,
    /// Mandatory message source.
    pub source: MessageSourceDto,
    /// Content blocks; every block carries provenance on server output.
    pub content: Vec<ContentBlockDto>,
    /// Whether delivery wakes the target Thread.
    pub wake: bool,
    /// Deduplication key within the target Thread; may be empty.
    pub dedup_key: String,
    /// Creation timestamp as Unix epoch milliseconds (UTC).
    pub created_at: u64,
}

impl From<&MessageSource> for MessageSourceDto {
    fn from(source: &MessageSource) -> Self {
        match source {
            MessageSource::User => Self::User,
            MessageSource::Client { client_id } => Self::Client {
                client_id: client_id.clone(),
            },
            MessageSource::Model => Self::Model,
            MessageSource::Tool { name } => Self::Tool { name: name.clone() },
            MessageSource::Memory => Self::Memory,
            MessageSource::Timer { timer_id } => Self::Timer {
                timer_id: timer_id.clone(),
            },
            MessageSource::Webhook { webhook_id } => Self::Webhook {
                webhook_id: webhook_id.clone(),
            },
            MessageSource::Subthread { thread_id } => Self::Subthread {
                thread_id: thread_id.to_string(),
            },
            _ => Self::Unknown,
        }
    }
}

impl From<MessageSource> for MessageSourceDto {
    fn from(source: MessageSource) -> Self {
        Self::from(&source)
    }
}

impl TryFrom<MessageSourceDto> for MessageSource {
    type Error = ConversionError;

    fn try_from(source: MessageSourceDto) -> Result<Self, Self::Error> {
        match source {
            MessageSourceDto::User => Ok(Self::User),
            MessageSourceDto::Client { client_id } => Ok(Self::Client { client_id }),
            MessageSourceDto::Model => Ok(Self::Model),
            MessageSourceDto::Tool { name } => Ok(Self::Tool { name }),
            MessageSourceDto::Memory => Ok(Self::Memory),
            MessageSourceDto::Timer { timer_id } => Ok(Self::Timer { timer_id }),
            MessageSourceDto::Webhook { webhook_id } => Ok(Self::Webhook { webhook_id }),
            MessageSourceDto::Subthread { thread_id } => {
                let thread_id =
                    ThreadId::parse(thread_id).map_err(|_| ConversionError::InvalidId {
                        field: "source.thread_id",
                    })?;
                Ok(Self::Subthread { thread_id })
            }
            MessageSourceDto::Unknown => Err(ConversionError::UnknownSource),
        }
    }
}

impl From<&Provenance> for ProvenanceDto {
    fn from(provenance: &Provenance) -> Self {
        match provenance {
            Provenance::User => Self::User,
            Provenance::Client { client_id } => Self::Client {
                client_id: client_id.clone(),
            },
            Provenance::Model { driver, model } => Self::Model {
                driver: driver.clone(),
                model: model.clone(),
            },
            Provenance::Tool { name } => Self::Tool { name: name.clone() },
            Provenance::Memory => Self::Memory,
            Provenance::Timer { timer_id } => Self::Timer {
                timer_id: timer_id.clone(),
            },
            Provenance::Webhook { webhook_id } => Self::Webhook {
                webhook_id: webhook_id.clone(),
            },
            Provenance::Subthread { thread_id } => Self::Subthread {
                thread_id: thread_id.to_string(),
            },
            Provenance::System => Self::System,
            _ => Self::Unknown,
        }
    }
}

impl From<Provenance> for ProvenanceDto {
    fn from(provenance: Provenance) -> Self {
        Self::from(&provenance)
    }
}

impl TryFrom<ProvenanceDto> for Provenance {
    type Error = ConversionError;

    fn try_from(provenance: ProvenanceDto) -> Result<Self, Self::Error> {
        match provenance {
            ProvenanceDto::User => Ok(Self::User),
            ProvenanceDto::Client { client_id } => Ok(Self::Client { client_id }),
            ProvenanceDto::Model { driver, model } => Ok(Self::Model { driver, model }),
            ProvenanceDto::Tool { name } => Ok(Self::Tool { name }),
            ProvenanceDto::Memory => Ok(Self::Memory),
            ProvenanceDto::Timer { timer_id } => Ok(Self::Timer { timer_id }),
            ProvenanceDto::Webhook { webhook_id } => Ok(Self::Webhook { webhook_id }),
            ProvenanceDto::Subthread { thread_id } => {
                let thread_id =
                    ThreadId::parse(thread_id).map_err(|_| ConversionError::InvalidId {
                        field: "provenance.thread_id",
                    })?;
                Ok(Self::Subthread { thread_id })
            }
            ProvenanceDto::System => Ok(Self::System),
            ProvenanceDto::Unknown => Err(ConversionError::UnknownProvenance),
        }
    }
}

impl From<&ContentBlock> for ContentBlockDto {
    fn from(block: &ContentBlock) -> Self {
        match block {
            ContentBlock::Text { text, provenance } => Self::Text {
                text: text.clone(),
                provenance: Some(ProvenanceDto::from(provenance)),
            },
            _ => Self::Unknown,
        }
    }
}

impl From<ContentBlock> for ContentBlockDto {
    fn from(block: ContentBlock) -> Self {
        Self::from(&block)
    }
}

impl TryFrom<ContentBlockDto> for ContentBlock {
    type Error = ConversionError;

    fn try_from(block: ContentBlockDto) -> Result<Self, Self::Error> {
        convert_block(block, 0)
    }
}

fn convert_block(
    block: ContentBlockDto,
    block_index: usize,
) -> Result<ContentBlock, ConversionError> {
    match block {
        ContentBlockDto::Text { text, provenance } => {
            let provenance =
                provenance.ok_or(ConversionError::MissingProvenance { block_index })?;
            let provenance = Provenance::try_from(provenance)?;
            Ok(ContentBlock::text(text, provenance))
        }
        ContentBlockDto::Unknown => Err(ConversionError::UnsupportedContentBlock { block_index }),
    }
}

/// Convert a client content block while stamping a supplied provenance.
pub(crate) fn convert_client_block(
    block: ContentBlockDto,
    block_index: usize,
    provenance: &Provenance,
) -> Result<ContentBlock, ConversionError> {
    match block {
        ContentBlockDto::Text {
            text,
            provenance: supplied,
        } => {
            if supplied.is_some() {
                return Err(ConversionError::ClientProvenanceForbidden { block_index });
            }
            Ok(ContentBlock::text(text, provenance.clone()))
        }
        ContentBlockDto::Unknown => Err(ConversionError::UnsupportedContentBlock { block_index }),
    }
}

impl From<&Message> for MessageDto {
    fn from(message: &Message) -> Self {
        Self {
            id: message.id().to_string(),
            thread_id: message.thread_id().to_string(),
            source: MessageSourceDto::from(message.source()),
            content: message
                .content()
                .iter()
                .map(ContentBlockDto::from)
                .collect(),
            wake: message.wake(),
            dedup_key: message.dedup_key().to_owned(),
            created_at: message.created_at().as_unix_millis(),
        }
    }
}

impl From<Message> for MessageDto {
    fn from(message: Message) -> Self {
        Self::from(&message)
    }
}

impl TryFrom<&MessageDto> for Message {
    type Error = ConversionError;

    fn try_from(message: &MessageDto) -> Result<Self, Self::Error> {
        Self::try_from(message.clone())
    }
}

impl TryFrom<MessageDto> for Message {
    type Error = ConversionError;

    fn try_from(message: MessageDto) -> Result<Self, Self::Error> {
        let id = MessageId::parse(message.id).map_err(|_| ConversionError::InvalidId {
            field: "message.id",
        })?;
        let thread_id =
            ThreadId::parse(message.thread_id).map_err(|_| ConversionError::InvalidId {
                field: "message.thread_id",
            })?;
        let source = MessageSource::try_from(message.source)?;
        let mut content = Vec::with_capacity(message.content.len());
        for (block_index, block) in message.content.into_iter().enumerate() {
            content.push(convert_block(block, block_index)?);
        }
        Ok(Message::new(
            id,
            thread_id,
            source,
            content,
            message.wake,
            message.dedup_key,
            Timestamp::from_unix_millis(message.created_at),
        ))
    }
}

impl From<&Bot> for BotDto {
    fn from(bot: &Bot) -> Self {
        Self {
            id: bot.id().to_string(),
            name: bot.name().map(str::to_owned),
            created_at: bot.created_at().as_unix_millis(),
        }
    }
}

impl From<Bot> for BotDto {
    fn from(bot: Bot) -> Self {
        Self::from(&bot)
    }
}

impl TryFrom<&BotDto> for Bot {
    type Error = ConversionError;

    fn try_from(bot: &BotDto) -> Result<Self, Self::Error> {
        Self::try_from(bot.clone())
    }
}

impl TryFrom<BotDto> for Bot {
    type Error = ConversionError;

    fn try_from(bot: BotDto) -> Result<Self, Self::Error> {
        let id =
            BotId::parse(bot.id).map_err(|_| ConversionError::InvalidId { field: "bot.id" })?;
        Ok(Self::new(
            id,
            bot.name,
            Timestamp::from_unix_millis(bot.created_at),
        ))
    }
}

impl From<&Thread> for ThreadDto {
    fn from(thread: &Thread) -> Self {
        Self {
            id: thread.id().to_string(),
            bot_id: thread.bot_id().to_string(),
            title: thread.title().map(str::to_owned),
            created_at: thread.created_at().as_unix_millis(),
        }
    }
}

impl From<Thread> for ThreadDto {
    fn from(thread: Thread) -> Self {
        Self::from(&thread)
    }
}

impl TryFrom<&ThreadDto> for Thread {
    type Error = ConversionError;

    fn try_from(thread: &ThreadDto) -> Result<Self, Self::Error> {
        Self::try_from(thread.clone())
    }
}

impl TryFrom<ThreadDto> for Thread {
    type Error = ConversionError;

    fn try_from(thread: ThreadDto) -> Result<Self, Self::Error> {
        let id = ThreadId::parse(thread.id)
            .map_err(|_| ConversionError::InvalidId { field: "thread.id" })?;
        let bot_id = BotId::parse(thread.bot_id).map_err(|_| ConversionError::InvalidId {
            field: "thread.bot_id",
        })?;
        Ok(Self::new(
            id,
            bot_id,
            thread.title,
            Timestamp::from_unix_millis(thread.created_at),
        ))
    }
}
