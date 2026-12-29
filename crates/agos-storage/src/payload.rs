//! Event payload validation and domain/storage conversion helpers.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md
//!
//! Shared payload structures and event kinds live in `agos-domain`; storage
//! owns strict payload validation, JSON persistence conversion, and projection
//! handling.

use crate::error::StorageError;
use agos_domain::{
    BotId, ContentBlock, DeliveryMode, ErrorInfo, InboxItem, InboxItemType, JsonValue, Message,
    MessageId, MessageItemType, MessageSource, Provenance, ThreadId, Timestamp, ToolCallId, TurnId,
};
use serde_json::Value;

use agos_domain::events::{
    ContentBlockPayload, DeliveryPayload, ErrorPayload, EventKind, EventPayload, InboxItemPayload,
    ItemTypePayload, JobCompletedStatusPayload, JobTypePayload, MessagePayload,
    MessageSourcePayload, ModelFailedPayload, ModelRequestPayload, ProvenancePayload,
    StepCheckpointPayload, ThreadTombstonePayload, ToolCallStartedPayload,
};

/// Convert a `serde_json::Value` into the pure domain JSON value.
pub(crate) fn value_to_json(value: Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Bool(value) => JsonValue::Bool(value),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                JsonValue::Integer(value)
            } else if let Some(value) = number.as_u64() {
                JsonValue::Unsigned(value)
            } else {
                JsonValue::Float(number.as_f64().unwrap_or(0.0))
            }
        }
        Value::String(value) => JsonValue::String(value),
        Value::Array(values) => JsonValue::Array(values.into_iter().map(value_to_json).collect()),
        Value::Object(entries) => JsonValue::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key, value_to_json(value)))
                .collect(),
        ),
    }
}

/// Wire/domain conversion for `InboxItemPayload`.
pub(crate) trait InboxItemPayloadCodec {
    /// Convert a canonical inbox item into its wire payload shape.
    fn from_domain(item: &InboxItem) -> Result<Self, StorageError>
    where
        Self: Sized;
    /// Convert the wire payload shape into a canonical inbox item.
    fn into_domain(self) -> Result<InboxItem, StorageError>;
}

impl InboxItemPayloadCodec for InboxItemPayload {
    fn from_domain(item: &InboxItem) -> Result<Self, StorageError> {
        Ok(Self {
            id: item.id.to_string(),
            item_type: match item.item_type {
                InboxItemType::User => ItemTypePayload::User,
                InboxItemType::Synthetic => ItemTypePayload::Synthetic,
            },
            delivery: match item.delivery {
                DeliveryMode::Steer => DeliveryPayload::Steer,
                DeliveryMode::Queue => DeliveryPayload::Queue,
            },
            wake: item.wake,
            source: MessageSourcePayload::from_domain(&item.source)?,
            content: item
                .content
                .iter()
                .map(ContentBlockPayload::from_domain)
                .collect::<Result<Vec<_>, _>>()?,
            dedup_key: item.dedup_key.clone(),
            metadata: parse_metadata(item.metadata.clone())?,
            created_at: item.created_at.as_unix_millis(),
        })
    }

    fn into_domain(self) -> Result<InboxItem, StorageError> {
        let id = parse_message_id(&self.id)?;
        let source = self.source.into_domain()?;
        let content = self
            .content
            .into_iter()
            .map(ContentBlockPayload::into_domain)
            .collect::<Result<Vec<_>, _>>()?;
        let metadata = encode_metadata(self.metadata)?;
        let item_type = match self.item_type {
            ItemTypePayload::User => InboxItemType::User,
            ItemTypePayload::Synthetic => InboxItemType::Synthetic,
        };
        let delivery = match self.delivery {
            DeliveryPayload::Steer => DeliveryMode::Steer,
            DeliveryPayload::Queue => DeliveryMode::Queue,
        };
        Ok(InboxItem::new(
            id,
            item_type,
            delivery,
            self.wake,
            source,
            content,
            self.dedup_key,
            metadata,
            Timestamp::from_unix_millis(self.created_at),
        ))
    }
}

/// Wire/domain conversion for `MessagePayload`.
pub(crate) trait MessagePayloadCodec {
    /// Convert a canonical Message into its event payload shape.
    fn from_domain(message: &Message) -> Result<Self, StorageError>
    where
        Self: Sized;
    /// Convert the event payload shape into a canonical Message.
    fn into_domain(self) -> Result<Message, StorageError>;
}

impl MessagePayloadCodec for MessagePayload {
    fn from_domain(message: &Message) -> Result<Self, StorageError> {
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
            metadata: parse_metadata(message.metadata().map(str::to_owned))?,
            created_at: message.created_at().as_unix_millis(),
        })
    }

    fn into_domain(self) -> Result<Message, StorageError> {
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

/// Wire/domain conversion helpers for payload sub-structures.
pub(crate) trait PayloadPartCodec: Sized {
    /// Convert the domain value into its payload representation.
    fn from_domain(value: &Self::Domain) -> Result<Self, StorageError>;
    /// Convert the payload representation into its domain value.
    fn into_domain(self) -> Result<Self::Domain, StorageError>;

    /// Domain type paired with this payload part.
    type Domain;
}

/// Conversion helpers for inbox item type payloads.
pub(crate) trait ItemTypePayloadCodec {
    /// Convert to the canonical inbox item type.
    fn into_domain(self) -> InboxItemType;
}

impl ItemTypePayloadCodec for ItemTypePayload {
    fn into_domain(self) -> InboxItemType {
        match self {
            Self::User => InboxItemType::User,
            Self::Synthetic => InboxItemType::Synthetic,
        }
    }
}

/// Conversion helpers for delivery mode payloads.
pub(crate) trait DeliveryPayloadCodec {
    /// Convert to the canonical delivery mode.
    fn into_domain(self) -> DeliveryMode;
}

impl DeliveryPayloadCodec for DeliveryPayload {
    fn into_domain(self) -> DeliveryMode {
        match self {
            Self::Steer => DeliveryMode::Steer,
            Self::Queue => DeliveryMode::Queue,
        }
    }
}

impl PayloadPartCodec for ContentBlockPayload {
    type Domain = ContentBlock;

    fn from_domain(block: &ContentBlock) -> Result<Self, StorageError> {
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
                    input: value_to_json(input),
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

    fn into_domain(self) -> Result<ContentBlock, StorageError> {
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

impl PayloadPartCodec for MessageSourcePayload {
    type Domain = MessageSource;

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

impl PayloadPartCodec for ProvenancePayload {
    type Domain = Provenance;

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

/// Validation/conversion for persisted terminal errors.
pub(crate) trait ErrorPayloadCodec {
    /// Convert a domain error into its wire payload shape.
    fn from_domain(error: &ErrorInfo) -> Self;
    /// Validate and convert a persisted terminal error.
    fn into_domain(self) -> Result<ErrorInfo, StorageError>;
}

impl ErrorPayloadCodec for ErrorPayload {
    fn from_domain(error: &ErrorInfo) -> Self {
        Self {
            agos_code: error.agos_code.clone(),
            message: error.message.clone(),
            retryable: error.retryable,
        }
    }

    fn into_domain(self) -> Result<ErrorInfo, StorageError> {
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

/// ID parsing helpers for event payloads.
pub(crate) trait ModelRequestPayloadCodec {
    /// Parse stable turn/message identifiers.
    fn parse(&self) -> Result<(TurnId, MessageId, MessageId, Vec<MessageId>), StorageError>;
}

impl ModelRequestPayloadCodec for ModelRequestPayload {
    fn parse(&self) -> Result<(TurnId, MessageId, MessageId, Vec<MessageId>), StorageError> {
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

/// ID parsing helpers for `model.failed`.
pub(crate) trait ModelFailedPayloadCodec {
    /// Parse stable turn/message identifiers.
    fn parse(&self) -> Result<(TurnId, MessageId, MessageId), StorageError>;
}

impl ModelFailedPayloadCodec for ModelFailedPayload {
    fn parse(&self) -> Result<(TurnId, MessageId, MessageId), StorageError> {
        Ok((
            parse_turn_id(&self.turn_id)?,
            parse_message_id(&self.trigger_message_id)?,
            parse_message_id(&self.reply_message_id)?,
        ))
    }
}

/// ID parsing helpers for `step.checkpointed`.
pub(crate) trait StepCheckpointPayloadCodec {
    /// Parse stable turn/message identifiers.
    fn parse(&self) -> Result<(TurnId, MessageId, Vec<MessageId>), StorageError>;
}

impl StepCheckpointPayloadCodec for StepCheckpointPayload {
    fn parse(&self) -> Result<(TurnId, MessageId, Vec<MessageId>), StorageError> {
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

/// ID parsing helpers for `tool.call.started`.
pub(crate) trait ToolCallStartedPayloadCodec {
    /// Parse stable call/turn/message identifiers.
    fn parse_ids(&self) -> Result<(ToolCallId, TurnId, MessageId), StorageError>;
}

impl ToolCallStartedPayloadCodec for ToolCallStartedPayload {
    fn parse_ids(&self) -> Result<(ToolCallId, TurnId, MessageId), StorageError> {
        Ok((
            parse_tool_call_id(&self.call_id)?,
            parse_turn_id(&self.turn_id)?,
            parse_message_id(&self.reply_message_id)?,
        ))
    }
}

/// Conversion helpers for Job payload enums.
pub(crate) trait JobTypePayloadCodec {
    /// Convert to the canonical Job type.
    fn into_domain(self) -> agos_domain::JobType;
}

impl JobTypePayloadCodec for JobTypePayload {
    fn into_domain(self) -> agos_domain::JobType {
        match self {
            Self::Shell => agos_domain::JobType::Shell,
            Self::Subagent => agos_domain::JobType::Subagent,
        }
    }
}

/// Conversion helpers for Job terminal status payloads.
pub(crate) trait JobCompletedStatusPayloadCodec {
    /// Convert to the canonical Job status.
    fn into_domain(self) -> agos_domain::JobStatus;
}

impl JobCompletedStatusPayloadCodec for JobCompletedStatusPayload {
    fn into_domain(self) -> agos_domain::JobStatus {
        match self {
            Self::Completed => agos_domain::JobStatus::Completed,
            Self::Error => agos_domain::JobStatus::Error,
            Self::Cancelled => agos_domain::JobStatus::Cancelled,
        }
    }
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

/// Strictly deserialize and validate a persisted payload against its kind.
pub(crate) fn parse_event_payload(
    kind: EventKind,
    payload: &Value,
) -> Result<EventPayload, StorageError> {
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
            Ok(EventPayload::BotCreated(parse(kind, payload)?))
        }
        EventKind::ThreadCreated => {
            require_object(kind, payload, &["title", "parent_thread_id", "priority"])?;
            Ok(EventPayload::ThreadCreated(parse(kind, payload)?))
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
            Ok(EventPayload::ThreadForked(parse(kind, payload)?))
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
            Ok(EventPayload::InboxEnqueued(parse(kind, payload)?))
        }
        EventKind::InboxDelivered => {
            require_object(kind, payload, &["inbox_id", "item_type", "message"])?;
            let message = payload.get("message").expect("checked message presence");
            require_message_keys(message, "inbox.delivered.message")?;
            Ok(EventPayload::InboxDelivered(parse(kind, payload)?))
        }
        EventKind::InboxCancelled => {
            require_object(kind, payload, &["inbox_id", "reason"])?;
            Ok(EventPayload::InboxCancelled(parse(kind, payload)?))
        }
        EventKind::InboxDeliveryChanged => {
            require_object(kind, payload, &["inbox_id", "delivery"])?;
            Ok(EventPayload::InboxDeliveryChanged(parse(kind, payload)?))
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
            Ok(EventPayload::ModelRequested(parse(kind, payload)?))
        }
        EventKind::ModelResponded => {
            require_object(
                kind,
                payload,
                &["turn_id", "reply_message_id", "content", "finish_reason"],
            )?;
            Ok(EventPayload::ModelResponded(parse(kind, payload)?))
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
            Ok(EventPayload::ModelFailed(parse(kind, payload)?))
        }
        EventKind::MessageAppended => {
            require_message_keys(payload, "message.appended")?;
            Ok(EventPayload::MessageAppended(parse(kind, payload)?))
        }
        EventKind::StepCheckpointed => {
            require_object(
                kind,
                payload,
                &["turn_id", "reply_message_id", "consumed_message_ids"],
            )?;
            Ok(EventPayload::StepCheckpointed(parse(kind, payload)?))
        }
        EventKind::ExecutionInterrupted => {
            require_object(kind, payload, &["reason"])?;
            Ok(EventPayload::ExecutionInterrupted(parse(kind, payload)?))
        }
        EventKind::TurnResumed => {
            require_object(kind, payload, &["trigger_message_id", "attempt"])?;
            Ok(EventPayload::TurnResumed(parse(kind, payload)?))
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
            Ok(EventPayload::ToolCallStarted(parse(kind, payload)?))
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
            Ok(EventPayload::ToolCallCompleted(parse(kind, payload)?))
        }
        EventKind::ToolCallFailed => {
            require_object(kind, payload, &["call_id", "error"])?;
            require_nested_object(
                payload,
                "error",
                &["agos_code", "message", "retryable"],
                "tool.call.failed",
            )?;
            Ok(EventPayload::ToolCallFailed(parse(kind, payload)?))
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
            Ok(EventPayload::JobStarted(parse(kind, payload)?))
        }
        EventKind::JobBackgrounded => {
            require_object(kind, payload, &["job_id", "notification_id"])?;
            Ok(EventPayload::JobBackgrounded(parse(kind, payload)?))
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
            Ok(EventPayload::JobCompleted(parse(kind, payload)?))
        }
        EventKind::JobWaitConsumed => {
            require_object(
                kind,
                payload,
                &["job_id", "wait_call_ids", "notification_id"],
            )?;
            Ok(EventPayload::JobWaitConsumed(parse(kind, payload)?))
        }
        EventKind::BotDeleted => {
            require_object(kind, payload, &["reason"])?;
            Ok(EventPayload::BotDeleted(parse(kind, payload)?))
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
                Ok(EventPayload::ThreadTerminated(parsed))
            } else {
                Ok(EventPayload::ThreadDeleted(parsed))
            }
        }
        EventKind::TurnStarted
        | EventKind::TurnBlockStarted
        | EventKind::TurnTextDelta
        | EventKind::TurnCompleted
        | EventKind::TurnFailed => Err(StorageError::InvalidEvent(format!(
            "{} is an ephemeral event and must not be persisted",
            kind.as_str()
        ))),
    }
}

fn parse_metadata(value: Option<String>) -> Result<Option<JsonValue>, StorageError> {
    value
        .as_deref()
        .map(serde_json::from_str::<Value>)
        .transpose()
        .map(|value| value.map(value_to_json))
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

fn encode_metadata(value: Option<JsonValue>) -> Result<Option<String>, StorageError> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::events::{
        BotCreatedPayload, EventEnvelope, EventKind as DomainEventKind, EventPayload,
        ThreadCreatedPayload,
    };
    use agos_domain::{DeterministicIdGenerator, IdGenerator, Timestamp};

    fn envelope(kind: DomainEventKind, payload: EventPayload) -> serde_json::Value {
        let mut ids = DeterministicIdGenerator::new(1);
        let envelope = EventEnvelope {
            thread_seq: 1,
            kind,
            bot_id: ids.next_bot_id(),
            thread_id: Some(ids.next_thread_id()),
            payload,
            created_at: Timestamp::from_unix_millis(10),
            copied_from: None,
        };
        serde_json::to_value(&envelope).expect("serialize domain envelope")
    }

    #[test]
    fn inv_persist_1_storage_payload_parser_matches_domain_envelope_json_shapes() {
        // INV-PERSIST-1/INV-REPO-2: storage strict payload parser consumes the
        // same event JSON shape produced by the shared domain envelope types.
        let thread_created = envelope(
            DomainEventKind::ThreadCreated,
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: None,
                parent_thread_id: None,
                priority: 128,
            }),
        );
        let parsed = parse_event_payload(EventKind::ThreadCreated, &thread_created["payload"])
            .expect("storage accepts domain thread.created shape");
        assert_eq!(parsed.kind(), EventKind::ThreadCreated);

        let bot_created = envelope(
            DomainEventKind::BotCreated,
            EventPayload::BotCreated(BotCreatedPayload {
                name: Some("bot".to_owned()),
                priority: 128,
            }),
        );
        let parsed = parse_event_payload(EventKind::BotCreated, &bot_created["payload"])
            .expect("storage accepts domain bot.created shape");
        assert_eq!(parsed.kind(), EventKind::BotCreated);

        // Mismatched kind must fail, not guess via untagged fields.
        assert!(parse_event_payload(EventKind::ThreadCreated, &bot_created["payload"]).is_err());
        assert!(parse_event_payload(EventKind::BotCreated, &thread_created["payload"]).is_err());

        let mut unknown_field = thread_created["payload"].clone();
        unknown_field["extra"] = serde_json::Value::Bool(true);
        assert!(parse_event_payload(EventKind::ThreadCreated, &unknown_field).is_err());

        let ephemeral = envelope(
            DomainEventKind::TurnTextDelta,
            EventPayload::TurnTextDelta(agos_domain::events::TurnTextDeltaPayload {
                turn_id: "turn_1".to_owned(),
                reply_message_id: "msg_2".to_owned(),
                block_index: 0,
                delta: "hi".to_owned(),
            }),
        );
        assert!(parse_event_payload(EventKind::TurnTextDelta, &ephemeral["payload"]).is_err());
    }
}
