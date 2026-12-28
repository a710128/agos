//! Internal JSON payload codecs for event log records and canonical messages.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md

use crate::error::StorageError;
use crate::event::EventKind;
use agos_domain::{
    BotId, ContentBlock, FinishReason, Message, MessageId, MessageSource, Provenance, ThreadId,
    Timestamp, TurnId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BotCreatedPayload {
    pub(crate) name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ThreadCreatedPayload {
    pub(crate) title: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ModelRequestPayload {
    pub(crate) turn_id: String,
    pub(crate) trigger_message_id: String,
    pub(crate) reply_message_id: String,
    pub(crate) message_ids: Vec<String>,
}

impl ModelRequestPayload {
    pub(crate) fn parse(
        &self,
    ) -> Result<(TurnId, MessageId, MessageId, Vec<MessageId>), StorageError> {
        let turn_id = TurnId::parse(&self.turn_id)
            .map_err(|error| StorageError::InvalidEvent(format!("invalid turn_id: {error}")))?;
        let trigger_message_id = MessageId::parse(&self.trigger_message_id).map_err(|error| {
            StorageError::InvalidEvent(format!("invalid trigger_message_id: {error}"))
        })?;
        let reply_message_id = MessageId::parse(&self.reply_message_id).map_err(|error| {
            StorageError::InvalidEvent(format!("invalid reply_message_id: {error}"))
        })?;
        let mut message_ids = Vec::with_capacity(self.message_ids.len());
        for id in &self.message_ids {
            message_ids.push(MessageId::parse(id).map_err(|error| {
                StorageError::InvalidEvent(format!("invalid message_id: {error}"))
            })?);
        }
        Ok((turn_id, trigger_message_id, reply_message_id, message_ids))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ModelResponsePayload {
    pub(crate) turn_id: String,
    pub(crate) reply_message_id: String,
    pub(crate) content: Vec<ContentBlockPayload>,
    pub(crate) finish_reason: FinishReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) usage: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ModelFailedPayload {
    pub(crate) turn_id: String,
    pub(crate) trigger_message_id: String,
    pub(crate) reply_message_id: String,
    pub(crate) error: ModelFailedErrorPayload,
}

impl ModelFailedPayload {
    pub(crate) fn parse(&self) -> Result<(TurnId, MessageId, MessageId), StorageError> {
        let turn_id = TurnId::parse(&self.turn_id)
            .map_err(|error| StorageError::InvalidEvent(format!("invalid turn_id: {error}")))?;
        let trigger_message_id = MessageId::parse(&self.trigger_message_id).map_err(|error| {
            StorageError::InvalidEvent(format!("invalid trigger_message_id: {error}"))
        })?;
        let reply_message_id = MessageId::parse(&self.reply_message_id).map_err(|error| {
            StorageError::InvalidEvent(format!("invalid reply_message_id: {error}"))
        })?;
        Ok((turn_id, trigger_message_id, reply_message_id))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ModelFailedErrorPayload {
    pub(crate) agos_code: String,
    pub(crate) message: String,
    pub(crate) retryable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InboxConsumedPayload {
    pub(crate) message_ids: Vec<String>,
}

impl InboxConsumedPayload {
    pub(crate) fn parse_ids(&self) -> Result<Vec<MessageId>, StorageError> {
        self.message_ids
            .iter()
            .map(|id| {
                MessageId::parse(id).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid message_id: {error}"))
                })
            })
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StepCheckpointPayload {
    pub(crate) turn_id: String,
    pub(crate) reply_message_id: String,
    pub(crate) consumed_message_ids: Vec<String>,
}

impl StepCheckpointPayload {
    pub(crate) fn parse(&self) -> Result<(TurnId, MessageId, Vec<MessageId>), StorageError> {
        let turn_id = TurnId::parse(&self.turn_id)
            .map_err(|error| StorageError::InvalidEvent(format!("invalid turn_id: {error}")))?;
        let reply_message_id = MessageId::parse(&self.reply_message_id).map_err(|error| {
            StorageError::InvalidEvent(format!("invalid reply_message_id: {error}"))
        })?;
        let consumed_message_ids = self
            .consumed_message_ids
            .iter()
            .map(|id| {
                MessageId::parse(id).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid message_id: {error}"))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok((turn_id, reply_message_id, consumed_message_ids))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MessagePayload {
    pub(crate) id: String,
    pub(crate) thread_id: String,
    pub(crate) source: MessageSourcePayload,
    pub(crate) content: Vec<ContentBlockPayload>,
    pub(crate) wake: bool,
    pub(crate) dedup_key: String,
    pub(crate) created_at: u64,
}

impl MessagePayload {
    pub(crate) fn from_domain(message: &Message) -> Result<Self, StorageError> {
        let source = MessageSourcePayload::from_domain(message.source())?;
        let content = message
            .content()
            .iter()
            .map(ContentBlockPayload::from_domain)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            id: message.id().to_string(),
            thread_id: message.thread_id().to_string(),
            source,
            content,
            wake: message.wake(),
            dedup_key: message.dedup_key().to_owned(),
            created_at: message.created_at().as_unix_millis(),
        })
    }

    pub(crate) fn into_domain(self) -> Result<Message, StorageError> {
        let id = MessageId::parse(&self.id)
            .map_err(|error| StorageError::InvalidEvent(format!("invalid message id: {error}")))?;
        let thread_id = ThreadId::parse(&self.thread_id).map_err(|error| {
            StorageError::InvalidEvent(format!("invalid message thread_id: {error}"))
        })?;
        let source = self.source.into_domain()?;
        let content = self
            .content
            .into_iter()
            .map(ContentBlockPayload::into_domain)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Message::new(
            id,
            thread_id,
            source,
            content,
            self.wake,
            self.dedup_key,
            Timestamp::from_unix_millis(self.created_at),
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum MessageSourcePayload {
    User,
    Client { client_id: String },
    Model,
    Tool { name: String },
    Memory,
    Timer { timer_id: String },
    Webhook { webhook_id: String },
    Subthread { thread_id: String },
}

impl MessageSourcePayload {
    fn from_domain(source: &MessageSource) -> Result<Self, StorageError> {
        match source {
            MessageSource::User => Ok(Self::User),
            MessageSource::Client { client_id } => Ok(Self::Client {
                client_id: client_id.clone(),
            }),
            MessageSource::Model => Ok(Self::Model),
            MessageSource::Tool { name } => Ok(Self::Tool { name: name.clone() }),
            MessageSource::Memory => Ok(Self::Memory),
            MessageSource::Timer { timer_id } => Ok(Self::Timer {
                timer_id: timer_id.clone(),
            }),
            MessageSource::Webhook { webhook_id } => Ok(Self::Webhook {
                webhook_id: webhook_id.clone(),
            }),
            MessageSource::Subthread { thread_id } => Ok(Self::Subthread {
                thread_id: thread_id.to_string(),
            }),
            _ => Err(StorageError::InvalidEvent(
                "unsupported message source variant".to_owned(),
            )),
        }
    }

    fn into_domain(self) -> Result<MessageSource, StorageError> {
        match self {
            Self::User => Ok(MessageSource::User),
            Self::Client { client_id } => Ok(MessageSource::Client { client_id }),
            Self::Model => Ok(MessageSource::Model),
            Self::Tool { name } => Ok(MessageSource::Tool { name }),
            Self::Memory => Ok(MessageSource::Memory),
            Self::Timer { timer_id } => Ok(MessageSource::Timer { timer_id }),
            Self::Webhook { webhook_id } => Ok(MessageSource::Webhook { webhook_id }),
            Self::Subthread { thread_id } => {
                let thread_id = ThreadId::parse(&thread_id).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid source thread_id: {error}"))
                })?;
                Ok(MessageSource::Subthread { thread_id })
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum ContentBlockPayload {
    Text {
        text: String,
        provenance: ProvenancePayload,
    },
}

impl ContentBlockPayload {
    pub(crate) fn from_domain(block: &ContentBlock) -> Result<Self, StorageError> {
        match block {
            ContentBlock::Text { text, provenance } => Ok(Self::Text {
                text: text.clone(),
                provenance: ProvenancePayload::from_domain(provenance)?,
            }),
            _ => Err(StorageError::InvalidEvent(
                "unsupported content block variant".to_owned(),
            )),
        }
    }

    pub(crate) fn into_domain(self) -> Result<ContentBlock, StorageError> {
        match self {
            Self::Text { text, provenance } => {
                Ok(ContentBlock::text(text, provenance.into_domain()?))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ProvenancePayload {
    User,
    Client { client_id: String },
    Model { driver: String, model: String },
    Tool { name: String },
    Memory,
    Timer { timer_id: String },
    Webhook { webhook_id: String },
    Subthread { thread_id: String },
    System,
}

impl ProvenancePayload {
    fn from_domain(provenance: &Provenance) -> Result<Self, StorageError> {
        match provenance {
            Provenance::User => Ok(Self::User),
            Provenance::Client { client_id } => Ok(Self::Client {
                client_id: client_id.clone(),
            }),
            Provenance::Model { driver, model } => Ok(Self::Model {
                driver: driver.clone(),
                model: model.clone(),
            }),
            Provenance::Tool { name } => Ok(Self::Tool { name: name.clone() }),
            Provenance::Memory => Ok(Self::Memory),
            Provenance::Timer { timer_id } => Ok(Self::Timer {
                timer_id: timer_id.clone(),
            }),
            Provenance::Webhook { webhook_id } => Ok(Self::Webhook {
                webhook_id: webhook_id.clone(),
            }),
            Provenance::Subthread { thread_id } => Ok(Self::Subthread {
                thread_id: thread_id.to_string(),
            }),
            Provenance::System => Ok(Self::System),
            _ => Err(StorageError::InvalidEvent(
                "unsupported provenance variant".to_owned(),
            )),
        }
    }

    fn into_domain(self) -> Result<Provenance, StorageError> {
        match self {
            Self::User => Ok(Provenance::User),
            Self::Client { client_id } => Ok(Provenance::Client { client_id }),
            Self::Model { driver, model } => Ok(Provenance::Model { driver, model }),
            Self::Tool { name } => Ok(Provenance::Tool { name }),
            Self::Memory => Ok(Provenance::Memory),
            Self::Timer { timer_id } => Ok(Provenance::Timer { timer_id }),
            Self::Webhook { webhook_id } => Ok(Provenance::Webhook { webhook_id }),
            Self::Subthread { thread_id } => {
                let thread_id = ThreadId::parse(&thread_id).map_err(|error| {
                    StorageError::InvalidEvent(format!("invalid provenance thread_id: {error}"))
                })?;
                Ok(Provenance::Subthread { thread_id })
            }
            Self::System => Ok(Provenance::System),
        }
    }
}

pub(crate) enum ParsedPayload {
    BotCreated(BotCreatedPayload),
    ThreadCreated(ThreadCreatedPayload),
    MessageEnqueued(MessagePayload),
    ModelRequested(ModelRequestPayload),
    ModelResponded(ModelResponsePayload),
    ModelFailed(ModelFailedPayload),
    MessageAppended(MessagePayload),
    InboxConsumed(InboxConsumedPayload),
    StepCheckpointed(StepCheckpointPayload),
}

pub(crate) fn parse_event_payload(
    kind: EventKind,
    payload: &Value,
) -> Result<ParsedPayload, StorageError> {
    fn parse<T: serde::de::DeserializeOwned>(
        kind: EventKind,
        payload: &Value,
    ) -> Result<T, StorageError> {
        serde_json::from_value(payload.clone()).map_err(|error| {
            StorageError::InvalidEvent(format!("invalid {} payload: {error}", kind.as_str()))
        })
    }

    match kind {
        EventKind::BotCreated => Ok(ParsedPayload::BotCreated(parse(kind, payload)?)),
        EventKind::ThreadCreated => Ok(ParsedPayload::ThreadCreated(parse(kind, payload)?)),
        EventKind::MessageEnqueued => Ok(ParsedPayload::MessageEnqueued(parse(kind, payload)?)),
        EventKind::ModelRequested => {
            if let Some(object) = payload.as_object() {
                let mut missing = Vec::new();
                if !object.contains_key("trigger_message_id") {
                    missing.push("trigger_message_id");
                }
                if !object.contains_key("reply_message_id") {
                    missing.push("reply_message_id");
                }
                if !missing.is_empty() {
                    return Err(StorageError::InvalidEvent(format!(
                        "incompatible old-version database (pre-P5): model.requested payload is missing {}; create a new data directory and restart",
                        missing.join(" and ")
                    )));
                }
            }
            Ok(ParsedPayload::ModelRequested(parse(kind, payload)?))
        }
        EventKind::ModelResponded => Ok(ParsedPayload::ModelResponded(parse(kind, payload)?)),
        EventKind::ModelFailed => Ok(ParsedPayload::ModelFailed(parse(kind, payload)?)),
        EventKind::MessageAppended => Ok(ParsedPayload::MessageAppended(parse(kind, payload)?)),
        EventKind::InboxConsumed => Ok(ParsedPayload::InboxConsumed(parse(kind, payload)?)),
        EventKind::StepCheckpointed => Ok(ParsedPayload::StepCheckpointed(parse(kind, payload)?)),
    }
}

pub(crate) fn effective_dedup_key(message: &Message) -> String {
    if message.dedup_key().is_empty() {
        message.id().to_string()
    } else {
        message.dedup_key().to_owned()
    }
}

pub(crate) fn parse_bot_id(value: &str) -> Result<BotId, StorageError> {
    BotId::parse(value)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid bot_id: {error}")))
}

pub(crate) fn parse_thread_id(value: &str) -> Result<ThreadId, StorageError> {
    ThreadId::parse(value)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid thread_id: {error}")))
}
