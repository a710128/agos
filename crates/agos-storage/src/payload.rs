//! Event payload codecs and strict validation for M2 events.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md

use crate::error::StorageError;
use crate::event::EventKind;
use agos_domain::{
    BotId, ContentBlock, DeliveryMode, ErrorInfo, FinishReason, InboxItem, InboxItemType, Message,
    MessageId, MessageItemType, MessageSource, Provenance, ThreadId, Timestamp, ToolCallId, TurnId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ItemTypePayload {
    User,
    Synthetic,
}

impl ItemTypePayload {
    pub(crate) fn from_domain(value: InboxItemType) -> Self {
        match value {
            InboxItemType::User => Self::User,
            InboxItemType::Synthetic => Self::Synthetic,
        }
    }

    pub(crate) fn into_domain(self) -> InboxItemType {
        match self {
            Self::User => InboxItemType::User,
            Self::Synthetic => InboxItemType::Synthetic,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DeliveryPayload {
    Steer,
    Queue,
}

impl DeliveryPayload {
    pub(crate) fn from_domain(value: DeliveryMode) -> Self {
        match value {
            DeliveryMode::Steer => Self::Steer,
            DeliveryMode::Queue => Self::Queue,
        }
    }

    pub(crate) fn into_domain(self) -> DeliveryMode {
        match self {
            Self::Steer => DeliveryMode::Steer,
            Self::Queue => DeliveryMode::Queue,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BotCreatedPayload {
    pub(crate) name: Option<String>,
    pub(crate) priority: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ThreadCreatedPayload {
    pub(crate) title: Option<String>,
    pub(crate) parent_thread_id: Option<String>,
    pub(crate) priority: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InboxItemPayload {
    pub(crate) id: String,
    #[serde(rename = "type")]
    pub(crate) item_type: ItemTypePayload,
    pub(crate) delivery: DeliveryPayload,
    pub(crate) wake: bool,
    pub(crate) source: MessageSourcePayload,
    pub(crate) content: Vec<ContentBlockPayload>,
    pub(crate) dedup_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) metadata: Option<Value>,
    pub(crate) created_at: u64,
}

impl InboxItemPayload {
    pub(crate) fn from_domain(item: &InboxItem) -> Result<Self, StorageError> {
        Ok(Self {
            id: item.id.to_string(),
            item_type: ItemTypePayload::from_domain(item.item_type),
            delivery: DeliveryPayload::from_domain(item.delivery),
            wake: item.wake,
            source: MessageSourcePayload::from_domain(&item.source)?,
            content: item
                .content
                .iter()
                .map(ContentBlockPayload::from_domain)
                .collect::<Result<Vec<_>, _>>()?,
            dedup_key: item.dedup_key.clone(),
            metadata: parse_metadata(&item.metadata)?,
            created_at: item.created_at.as_unix_millis(),
        })
    }

    pub(crate) fn into_domain(self) -> Result<InboxItem, StorageError> {
        let id = parse_message_id(&self.id)?;
        let source = self.source.into_domain()?;
        let content = self
            .content
            .into_iter()
            .map(ContentBlockPayload::into_domain)
            .collect::<Result<Vec<_>, _>>()?;
        let metadata = encode_metadata(self.metadata)?;
        Ok(InboxItem::new(
            id,
            self.item_type.into_domain(),
            self.delivery.into_domain(),
            self.wake,
            source,
            content,
            self.dedup_key,
            metadata,
            Timestamp::from_unix_millis(self.created_at),
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InboxEnqueuedPayload {
    pub(crate) item: InboxItemPayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InboxDeliveredPayload {
    pub(crate) inbox_id: String,
    pub(crate) item_type: ItemTypePayload,
    pub(crate) message: MessagePayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum InboxCancelReasonPayload {
    User,
    WaitConsumed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InboxCancelledPayload {
    pub(crate) inbox_id: String,
    pub(crate) reason: InboxCancelReasonPayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InboxDeliveryChangedPayload {
    pub(crate) inbox_id: String,
    pub(crate) delivery: DeliveryPayload,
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
        let turn_id = parse_turn_id(&self.turn_id)?;
        let trigger_message_id = parse_message_id(&self.trigger_message_id)?;
        let reply_message_id = parse_message_id(&self.reply_message_id)?;
        let message_ids = self
            .message_ids
            .iter()
            .map(|id| parse_message_id(id))
            .collect::<Result<Vec<_>, _>>()?;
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
    pub(crate) error: ErrorPayload,
}

impl ModelFailedPayload {
    pub(crate) fn parse(&self) -> Result<(TurnId, MessageId, MessageId), StorageError> {
        let turn_id = parse_turn_id(&self.turn_id)?;
        let trigger_message_id = parse_message_id(&self.trigger_message_id)?;
        let reply_message_id = parse_message_id(&self.reply_message_id)?;
        Ok((turn_id, trigger_message_id, reply_message_id))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ErrorPayload {
    pub(crate) agos_code: String,
    pub(crate) message: String,
    pub(crate) retryable: bool,
}

impl ErrorPayload {
    pub(crate) fn from_domain(error: &ErrorInfo) -> Self {
        Self {
            agos_code: error.agos_code.clone(),
            message: error.message.clone(),
            retryable: error.retryable,
        }
    }

    pub(crate) fn into_domain(self) -> Result<ErrorInfo, StorageError> {
        if self.retryable {
            return Err(StorageError::InvalidEvent(
                "persisted terminal error must have retryable=false".to_owned(),
            ));
        }
        if self.agos_code.is_empty() {
            return Err(StorageError::InvalidEvent(
                "persisted error agos_code must not be empty".to_owned(),
            ));
        }
        Ok(ErrorInfo {
            agos_code: self.agos_code,
            message: self.message,
            retryable: self.retryable,
        })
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
        let turn_id = parse_turn_id(&self.turn_id)?;
        let reply_message_id = parse_message_id(&self.reply_message_id)?;
        let consumed_message_ids = self
            .consumed_message_ids
            .iter()
            .map(|id| parse_message_id(id))
            .collect::<Result<Vec<_>, _>>()?;
        Ok((turn_id, reply_message_id, consumed_message_ids))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ExecutionInterruptedPayload {
    pub(crate) reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TurnResumedPayload {
    pub(crate) trigger_message_id: String,
    pub(crate) attempt: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ToolCallStartedPayload {
    pub(crate) call_id: String,
    pub(crate) turn_id: String,
    pub(crate) reply_message_id: String,
    pub(crate) provider_call_id: Option<String>,
    pub(crate) tool_name: String,
    pub(crate) input: Value,
    pub(crate) idempotency_key: String,
    pub(crate) attempt: u32,
}

impl ToolCallStartedPayload {
    pub(crate) fn parse_ids(&self) -> Result<(ToolCallId, TurnId, MessageId), StorageError> {
        Ok((
            parse_tool_call_id(&self.call_id)?,
            parse_turn_id(&self.turn_id)?,
            parse_message_id(&self.reply_message_id)?,
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ToolCompletedStatusPayload {
    Ok,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ToolCallCompletedPayload {
    pub(crate) call_id: String,
    pub(crate) status: ToolCompletedStatusPayload,
    pub(crate) result: Option<Value>,
    pub(crate) error: Option<ErrorPayload>,
    pub(crate) duration_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ToolCallFailedPayload {
    pub(crate) call_id: String,
    pub(crate) error: ErrorPayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum JobTypePayload {
    Shell,
    Subagent,
}

impl JobTypePayload {
    pub(crate) fn into_domain(self) -> agos_domain::JobType {
        match self {
            Self::Shell => agos_domain::JobType::Shell,
            Self::Subagent => agos_domain::JobType::Subagent,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct JobStartedPayload {
    pub(crate) job_id: String,
    pub(crate) call_id: String,
    pub(crate) turn_id: String,
    pub(crate) reply_message_id: String,
    pub(crate) tool_name: String,
    pub(crate) job_type: JobTypePayload,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) description: Option<String>,
    pub(crate) input: Value,
    pub(crate) background: bool,
    pub(crate) notification_id: Option<String>,
    pub(crate) child_thread_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct JobBackgroundedPayload {
    pub(crate) job_id: String,
    pub(crate) notification_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum JobCompletedStatusPayload {
    Completed,
    Error,
    Cancelled,
}

impl JobCompletedStatusPayload {
    pub(crate) fn into_domain(self) -> agos_domain::JobStatus {
        match self {
            Self::Completed => agos_domain::JobStatus::Completed,
            Self::Error => agos_domain::JobStatus::Error,
            Self::Cancelled => agos_domain::JobStatus::Cancelled,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct JobCompletedPayload {
    pub(crate) job_id: String,
    pub(crate) status: JobCompletedStatusPayload,
    pub(crate) result: Option<Value>,
    pub(crate) output: Option<String>,
    pub(crate) error: Option<ErrorPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) timeout: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) notification_suppressed_by_wait: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct JobWaitConsumedPayload {
    pub(crate) job_id: String,
    pub(crate) wait_call_ids: Vec<String>,
    pub(crate) notification_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BotDeletedPayload {
    pub(crate) reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TombstoneOperationPayload {
    Terminate,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TombstoneCauseKindPayload {
    ThreadTerminate,
    ThreadDelete,
    BotDelete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TombstoneCausePayload {
    pub(crate) kind: TombstoneCauseKindPayload,
    pub(crate) root_thread_id: Option<String>,
    pub(crate) bot_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ThreadTombstonePayload {
    pub(crate) operation: TombstoneOperationPayload,
    pub(crate) caused_by: TombstoneCausePayload,
    pub(crate) reason: Option<String>,
    pub(crate) cancelled_open_turns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ThreadForkedBoundaryPayload {
    pub(crate) source_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ReferencedBackgroundJobPayload {
    pub(crate) job_id: String,
    pub(crate) call_id: String,
    pub(crate) tool_name: String,
    pub(crate) job_type: JobTypePayload,
    pub(crate) status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) child_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ThreadForkedCopiedPayload {
    pub(crate) event_count: u32,
    pub(crate) first_source_seq: Option<u64>,
    pub(crate) last_source_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ThreadForkedPayload {
    pub(crate) source_thread_id: String,
    pub(crate) boundary: ThreadForkedBoundaryPayload,
    pub(crate) referenced_background_jobs: Vec<ReferencedBackgroundJobPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) copied: Option<ThreadForkedCopiedPayload>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MessagePayload {
    pub(crate) id: String,
    pub(crate) thread_id: String,
    pub(crate) item_type: Option<ItemTypePayload>,
    pub(crate) source: MessageSourcePayload,
    pub(crate) content: Vec<ContentBlockPayload>,
    pub(crate) wake: bool,
    pub(crate) dedup_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) metadata: Option<Value>,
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
            item_type: message.item_type().map(|item_type| match item_type {
                MessageItemType::User => ItemTypePayload::User,
                MessageItemType::Synthetic => ItemTypePayload::Synthetic,
            }),
            source,
            content,
            wake: message.wake(),
            dedup_key: message.dedup_key().to_owned(),
            metadata: parse_metadata(&message.metadata().map(str::to_owned))?,
            created_at: message.created_at().as_unix_millis(),
        })
    }

    pub(crate) fn into_domain(self) -> Result<Message, StorageError> {
        let id = parse_message_id(&self.id)?;
        let thread_id = parse_thread_id(&self.thread_id)?;
        let item_type = match self.item_type {
            None => None,
            Some(ItemTypePayload::User) => Some(MessageItemType::User),
            Some(ItemTypePayload::Synthetic) => Some(MessageItemType::Synthetic),
        };
        let source = self.source.into_domain()?;
        let content = self
            .content
            .into_iter()
            .map(ContentBlockPayload::into_domain)
            .collect::<Result<Vec<_>, _>>()?;
        let metadata = encode_metadata(self.metadata)?;
        Ok(Message::from_parts(
            id,
            thread_id,
            item_type,
            source,
            content,
            self.wake,
            self.dedup_key,
            metadata,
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
    System,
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
            MessageSource::System => Ok(Self::System),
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
            Self::Subthread { thread_id } => Ok(MessageSource::Subthread {
                thread_id: parse_thread_id(&thread_id)?,
            }),
            Self::System => Ok(MessageSource::System),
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
    ToolCall {
        call_id: String,
        name: String,
        input: Value,
        provenance: ProvenancePayload,
    },
    ToolResult {
        call_id: String,
        content: String,
        is_error: bool,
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
            ContentBlock::ToolCall {
                call_id,
                name,
                input,
                provenance,
            } => {
                let input: Value = serde_json::from_str(input).map_err(|error| {
                    StorageError::InvalidEvent(format!(
                        "tool_call block input is not valid JSON: {error}"
                    ))
                })?;
                Ok(Self::ToolCall {
                    call_id: call_id.to_string(),
                    name: name.clone(),
                    input,
                    provenance: ProvenancePayload::from_domain(provenance)?,
                })
            }
            ContentBlock::ToolResult {
                call_id,
                content,
                is_error,
                provenance,
            } => Ok(Self::ToolResult {
                call_id: call_id.to_string(),
                content: content.clone(),
                is_error: *is_error,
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
            Self::ToolCall {
                call_id,
                name,
                input,
                provenance,
            } => Ok(ContentBlock::tool_call(
                parse_tool_call_id(&call_id)?,
                name,
                serde_json::to_string(&input)?,
                provenance.into_domain()?,
            )),
            Self::ToolResult {
                call_id,
                content,
                is_error,
                provenance,
            } => Ok(ContentBlock::tool_result(
                parse_tool_call_id(&call_id)?,
                content,
                is_error,
                provenance.into_domain()?,
            )),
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
            Self::Subthread { thread_id } => Ok(Provenance::Subthread {
                thread_id: parse_thread_id(&thread_id)?,
            }),
            Self::System => Ok(Provenance::System),
        }
    }
}

pub(crate) enum ParsedPayload {
    BotCreated(BotCreatedPayload),
    ThreadCreated(ThreadCreatedPayload),
    ThreadForked(ThreadForkedPayload),
    InboxEnqueued(InboxEnqueuedPayload),
    InboxDelivered(InboxDeliveredPayload),
    InboxCancelled(InboxCancelledPayload),
    InboxDeliveryChanged(InboxDeliveryChangedPayload),
    ModelRequested(ModelRequestPayload),
    ModelResponded(ModelResponsePayload),
    ModelFailed(ModelFailedPayload),
    MessageAppended(MessagePayload),
    StepCheckpointed(StepCheckpointPayload),
    ExecutionInterrupted(ExecutionInterruptedPayload),
    TurnResumed(TurnResumedPayload),
    ToolCallStarted(ToolCallStartedPayload),
    ToolCallCompleted(ToolCallCompletedPayload),
    ToolCallFailed(ToolCallFailedPayload),
    JobStarted(JobStartedPayload),
    JobBackgrounded(JobBackgroundedPayload),
    JobCompleted(JobCompletedPayload),
    JobWaitConsumed(JobWaitConsumedPayload),
    BotDeleted(BotDeletedPayload),
    ThreadTerminated(ThreadTombstonePayload),
    ThreadDeleted(ThreadTombstonePayload),
}

fn require_object<'a>(
    kind: EventKind,
    payload: &'a Value,
    required: &[&str],
) -> Result<&'a serde_json::Map<String, Value>, StorageError> {
    let object = payload.as_object().ok_or_else(|| {
        StorageError::InvalidEvent(format!("{} payload must be a JSON object", kind.as_str()))
    })?;
    for field in required {
        if !object.contains_key(*field) {
            return Err(StorageError::InvalidEvent(format!(
                "{} payload is missing required field {field}",
                kind.as_str()
            )));
        }
    }
    Ok(object)
}

fn require_nested_object<'a>(
    parent: &'a Value,
    name: &str,
    required: &[&str],
    context: &str,
) -> Result<&'a serde_json::Map<String, Value>, StorageError> {
    let object = parent.get(name).and_then(Value::as_object).ok_or_else(|| {
        StorageError::InvalidEvent(format!("{context}.{name} must be a JSON object"))
    })?;
    for field in required {
        if !object.contains_key(*field) {
            return Err(StorageError::InvalidEvent(format!(
                "{context}.{name} is missing required field {field}"
            )));
        }
    }
    Ok(object)
}

fn require_message_keys(payload: &Value, context: &str) -> Result<(), StorageError> {
    let object = payload
        .as_object()
        .ok_or_else(|| StorageError::InvalidEvent(format!("{context} must be a JSON object")))?;
    for field in [
        "id",
        "thread_id",
        "item_type",
        "source",
        "content",
        "wake",
        "dedup_key",
        "created_at",
    ] {
        if !object.contains_key(field) {
            return Err(StorageError::InvalidEvent(format!(
                "{context} is missing required field {field}"
            )));
        }
    }
    Ok(())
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
        EventKind::BotCreated => {
            require_object(kind, payload, &["name", "priority"])?;
            Ok(ParsedPayload::BotCreated(parse(kind, payload)?))
        }
        EventKind::ThreadCreated => {
            require_object(kind, payload, &["title", "parent_thread_id", "priority"])?;
            Ok(ParsedPayload::ThreadCreated(parse(kind, payload)?))
        }
        EventKind::ThreadForked => {
            let object = require_object(
                kind,
                payload,
                &["source_thread_id", "boundary", "referenced_background_jobs"],
            )?;
            require_nested_object(payload, "boundary", &["source_seq"], "thread.forked")?;
            if let Some(copied) = object.get("copied")
                && !copied.is_null()
            {
                require_nested_object(
                    payload,
                    "copied",
                    &["event_count", "first_source_seq", "last_source_seq"],
                    "thread.forked",
                )?;
            }
            if let Some(referenced) = object
                .get("referenced_background_jobs")
                .and_then(Value::as_array)
            {
                for (index, job) in referenced.iter().enumerate() {
                    require_object(
                        kind,
                        job,
                        &["job_id", "call_id", "tool_name", "job_type", "status"],
                    )
                    .map_err(|error| {
                        StorageError::InvalidEvent(format!(
                            "thread.forked referenced_background_jobs[{index}]: {error}"
                        ))
                    })?;
                }
            }
            Ok(ParsedPayload::ThreadForked(parse(kind, payload)?))
        }
        EventKind::InboxEnqueued => {
            require_object(kind, payload, &["item"])?;
            let item = payload.get("item").expect("checked item presence");
            require_object(
                kind,
                item,
                &[
                    "id",
                    "type",
                    "delivery",
                    "wake",
                    "source",
                    "content",
                    "dedup_key",
                    "created_at",
                ],
            )?;
            Ok(ParsedPayload::InboxEnqueued(parse(kind, payload)?))
        }
        EventKind::InboxDelivered => {
            require_object(kind, payload, &["inbox_id", "item_type", "message"])?;
            let message = payload.get("message").expect("checked message presence");
            require_message_keys(message, "inbox.delivered.message")?;
            Ok(ParsedPayload::InboxDelivered(parse(kind, payload)?))
        }
        EventKind::InboxCancelled => {
            require_object(kind, payload, &["inbox_id", "reason"])?;
            Ok(ParsedPayload::InboxCancelled(parse(kind, payload)?))
        }
        EventKind::InboxDeliveryChanged => {
            require_object(kind, payload, &["inbox_id", "delivery"])?;
            Ok(ParsedPayload::InboxDeliveryChanged(parse(kind, payload)?))
        }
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
            require_object(
                kind,
                payload,
                &[
                    "turn_id",
                    "trigger_message_id",
                    "reply_message_id",
                    "message_ids",
                ],
            )?;
            Ok(ParsedPayload::ModelRequested(parse(kind, payload)?))
        }
        EventKind::ModelResponded => {
            require_object(
                kind,
                payload,
                &["turn_id", "reply_message_id", "content", "finish_reason"],
            )?;
            Ok(ParsedPayload::ModelResponded(parse(kind, payload)?))
        }
        EventKind::ModelFailed => {
            require_object(
                kind,
                payload,
                &["turn_id", "trigger_message_id", "reply_message_id", "error"],
            )?;
            require_nested_object(
                payload,
                "error",
                &["agos_code", "message", "retryable"],
                "model.failed",
            )?;
            Ok(ParsedPayload::ModelFailed(parse(kind, payload)?))
        }
        EventKind::MessageAppended => {
            require_message_keys(payload, "message.appended")?;
            Ok(ParsedPayload::MessageAppended(parse(kind, payload)?))
        }
        EventKind::StepCheckpointed => {
            require_object(
                kind,
                payload,
                &["turn_id", "reply_message_id", "consumed_message_ids"],
            )?;
            Ok(ParsedPayload::StepCheckpointed(parse(kind, payload)?))
        }
        EventKind::ExecutionInterrupted => {
            require_object(kind, payload, &["reason"])?;
            Ok(ParsedPayload::ExecutionInterrupted(parse(kind, payload)?))
        }
        EventKind::TurnResumed => {
            require_object(kind, payload, &["trigger_message_id", "attempt"])?;
            Ok(ParsedPayload::TurnResumed(parse(kind, payload)?))
        }
        EventKind::ToolCallStarted => {
            require_object(
                kind,
                payload,
                &[
                    "call_id",
                    "turn_id",
                    "reply_message_id",
                    "provider_call_id",
                    "tool_name",
                    "input",
                    "idempotency_key",
                    "attempt",
                ],
            )?;
            Ok(ParsedPayload::ToolCallStarted(parse(kind, payload)?))
        }
        EventKind::ToolCallCompleted => {
            require_object(
                kind,
                payload,
                &["call_id", "status", "result", "error", "duration_ms"],
            )?;
            if let Some(error) = payload.get("error")
                && !error.is_null()
            {
                require_nested_object(
                    payload,
                    "error",
                    &["agos_code", "message", "retryable"],
                    "tool.call.completed",
                )?;
            }
            Ok(ParsedPayload::ToolCallCompleted(parse(kind, payload)?))
        }
        EventKind::ToolCallFailed => {
            require_object(kind, payload, &["call_id", "error"])?;
            require_nested_object(
                payload,
                "error",
                &["agos_code", "message", "retryable"],
                "tool.call.failed",
            )?;
            Ok(ParsedPayload::ToolCallFailed(parse(kind, payload)?))
        }
        EventKind::JobStarted => {
            require_object(
                kind,
                payload,
                &[
                    "job_id",
                    "call_id",
                    "turn_id",
                    "reply_message_id",
                    "tool_name",
                    "job_type",
                    "input",
                    "background",
                    "notification_id",
                    "child_thread_id",
                ],
            )?;
            Ok(ParsedPayload::JobStarted(parse(kind, payload)?))
        }
        EventKind::JobBackgrounded => {
            require_object(kind, payload, &["job_id", "notification_id"])?;
            Ok(ParsedPayload::JobBackgrounded(parse(kind, payload)?))
        }
        EventKind::JobCompleted => {
            require_object(
                kind,
                payload,
                &["job_id", "status", "result", "output", "error"],
            )?;
            if let Some(error) = payload.get("error")
                && !error.is_null()
            {
                require_nested_object(
                    payload,
                    "error",
                    &["agos_code", "message", "retryable"],
                    "job.completed",
                )?;
            }
            Ok(ParsedPayload::JobCompleted(parse(kind, payload)?))
        }
        EventKind::JobWaitConsumed => {
            require_object(
                kind,
                payload,
                &["job_id", "wait_call_ids", "notification_id"],
            )?;
            Ok(ParsedPayload::JobWaitConsumed(parse(kind, payload)?))
        }
        EventKind::BotDeleted => {
            require_object(kind, payload, &["reason"])?;
            Ok(ParsedPayload::BotDeleted(parse(kind, payload)?))
        }
        EventKind::ThreadTerminated | EventKind::ThreadDeleted => {
            require_object(
                kind,
                payload,
                &["operation", "caused_by", "reason", "cancelled_open_turns"],
            )?;
            require_nested_object(
                payload,
                "caused_by",
                &["kind", "root_thread_id", "bot_id"],
                kind.as_str(),
            )?;
            let parsed: ThreadTombstonePayload = parse(kind, payload)?;
            if matches!(kind, EventKind::ThreadTerminated) {
                Ok(ParsedPayload::ThreadTerminated(parsed))
            } else {
                Ok(ParsedPayload::ThreadDeleted(parsed))
            }
        }
    }
}

fn parse_metadata(value: &Option<String>) -> Result<Option<Value>, StorageError> {
    value
        .as_deref()
        .map(serde_json::from_str::<Value>)
        .transpose()
        .map_err(|error| StorageError::InvalidEvent(format!("metadata is not valid JSON: {error}")))
}

pub(crate) fn metadata_json_equal(
    left: Option<&str>,
    right: Option<&str>,
) -> Result<bool, StorageError> {
    match (left, right) {
        (None, None) => Ok(true),
        (Some(left), Some(right)) => {
            let left: Value = serde_json::from_str(left).map_err(|error| {
                StorageError::InvalidEvent(format!("metadata is not valid JSON: {error}"))
            })?;
            let right: Value = serde_json::from_str(right).map_err(|error| {
                StorageError::InvalidEvent(format!("metadata is not valid JSON: {error}"))
            })?;
            Ok(left == right)
        }
        _ => Ok(false),
    }
}

fn encode_metadata(value: Option<Value>) -> Result<Option<String>, StorageError> {
    value
        .map(|value| serde_json::to_string(&value))
        .transpose()
        .map_err(Into::into)
}

pub(crate) fn parse_bot_id(value: &str) -> Result<BotId, StorageError> {
    BotId::parse(value)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid bot_id: {error}")))
}

pub(crate) fn parse_thread_id(value: &str) -> Result<ThreadId, StorageError> {
    ThreadId::parse(value)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid thread_id: {error}")))
}

pub(crate) fn parse_message_id(value: &str) -> Result<MessageId, StorageError> {
    MessageId::parse(value)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid message_id: {error}")))
}

pub(crate) fn parse_turn_id(value: &str) -> Result<TurnId, StorageError> {
    TurnId::parse(value)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid turn_id: {error}")))
}

pub(crate) fn parse_tool_call_id(value: &str) -> Result<ToolCallId, StorageError> {
    ToolCallId::parse(value)
        .map_err(|error| StorageError::InvalidEvent(format!("invalid call_id: {error}")))
}
