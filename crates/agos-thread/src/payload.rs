//! Domain-to-event-payload conversion helpers owned by Thread.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md

use agos_domain::events::{
    ContentBlockPayload, DeliveryPayload, ErrorPayload, InboxItemPayload, ItemTypePayload,
    MessagePayload, MessageSourcePayload, ProvenancePayload,
};
use agos_domain::{
    ContentBlock, DeliveryMode, ErrorInfo, InboxItem, InboxItemType, JsonValue, Message,
    MessageItemType, MessageSource, Provenance,
};
use serde_json::Value;

use crate::error::ThreadError;

/// Convert `serde_json::Value` into the pure domain JSON value.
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

/// Convert the pure domain JSON value into `serde_json::Value`.
pub(crate) fn json_to_value(value: JsonValue) -> Value {
    match value {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(value) => Value::Bool(value),
        JsonValue::Integer(value) => Value::Number(value.into()),
        JsonValue::Unsigned(value) => Value::Number(value.into()),
        JsonValue::Float(value) => serde_json::Number::from_f64(value)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        JsonValue::String(value) => Value::String(value),
        JsonValue::Array(values) => Value::Array(values.into_iter().map(json_to_value).collect()),
        JsonValue::Object(entries) => Value::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key, json_to_value(value)))
                .collect(),
        ),
    }
}

pub(crate) fn source_to_payload(source: &MessageSource) -> MessageSourcePayload {
    match source {
        MessageSource::User => MessageSourcePayload::User,
        MessageSource::Client { client_id } => MessageSourcePayload::Client {
            client_id: client_id.clone(),
        },
        MessageSource::Model => MessageSourcePayload::Model,
        MessageSource::Tool { name } => MessageSourcePayload::Tool { name: name.clone() },
        MessageSource::Memory => MessageSourcePayload::Memory,
        MessageSource::Timer { timer_id } => MessageSourcePayload::Timer {
            timer_id: timer_id.clone(),
        },
        MessageSource::Webhook { webhook_id } => MessageSourcePayload::Webhook {
            webhook_id: webhook_id.clone(),
        },
        MessageSource::Subthread { thread_id } => MessageSourcePayload::Subthread {
            thread_id: thread_id.to_string(),
        },
        _ => MessageSourcePayload::System,
    }
}

pub(crate) fn source_from_payload(source: MessageSourcePayload) -> MessageSource {
    match source {
        MessageSourcePayload::User => MessageSource::User,
        MessageSourcePayload::Client { client_id } => MessageSource::Client { client_id },
        MessageSourcePayload::Model => MessageSource::Model,
        MessageSourcePayload::Tool { name } => MessageSource::Tool { name },
        MessageSourcePayload::Memory => MessageSource::Memory,
        MessageSourcePayload::Timer { timer_id } => MessageSource::Timer { timer_id },
        MessageSourcePayload::Webhook { webhook_id } => MessageSource::Webhook { webhook_id },
        MessageSourcePayload::Subthread { thread_id } => MessageSource::Subthread {
            thread_id: agos_domain::ThreadId::parse(thread_id)
                .unwrap_or_else(|_| unreachable_placeholder_thread()),
        },
        MessageSourcePayload::System => MessageSource::System,
    }
}

fn unreachable_placeholder_thread() -> agos_domain::ThreadId {
    agos_domain::ThreadId::parse("thr_00000000-0000-7000-8000-000000000000")
        .expect("placeholder thread id is valid")
}

pub(crate) fn provenance_to_payload(provenance: &Provenance) -> ProvenancePayload {
    match provenance {
        Provenance::User => ProvenancePayload::User,
        Provenance::Client { client_id } => ProvenancePayload::Client {
            client_id: client_id.clone(),
        },
        Provenance::Model { driver, model } => ProvenancePayload::Model {
            driver: driver.clone(),
            model: model.clone(),
        },
        Provenance::Tool { name } => ProvenancePayload::Tool { name: name.clone() },
        Provenance::Memory => ProvenancePayload::Memory,
        Provenance::Timer { timer_id } => ProvenancePayload::Timer {
            timer_id: timer_id.clone(),
        },
        Provenance::Webhook { webhook_id } => ProvenancePayload::Webhook {
            webhook_id: webhook_id.clone(),
        },
        Provenance::Subthread { thread_id } => ProvenancePayload::Subthread {
            thread_id: thread_id.to_string(),
        },
        _ => ProvenancePayload::System,
    }
}

pub(crate) fn provenance_from_payload(provenance: ProvenancePayload) -> Provenance {
    match provenance {
        ProvenancePayload::User => Provenance::User,
        ProvenancePayload::Client { client_id } => Provenance::Client { client_id },
        ProvenancePayload::Model { driver, model } => Provenance::Model { driver, model },
        ProvenancePayload::Tool { name } => Provenance::Tool { name },
        ProvenancePayload::Memory => Provenance::Memory,
        ProvenancePayload::Timer { timer_id } => Provenance::Timer { timer_id },
        ProvenancePayload::Webhook { webhook_id } => Provenance::Webhook { webhook_id },
        ProvenancePayload::Subthread { thread_id } => Provenance::Subthread {
            thread_id: agos_domain::ThreadId::parse(thread_id)
                .unwrap_or_else(|_| unreachable_placeholder_thread()),
        },
        ProvenancePayload::System => Provenance::System,
    }
}

pub(crate) fn content_to_payload(block: &ContentBlock) -> Result<ContentBlockPayload, ThreadError> {
    Ok(match block {
        ContentBlock::Text { text, provenance } => ContentBlockPayload::Text {
            text: text.clone(),
            provenance: provenance_to_payload(provenance),
        },
        ContentBlock::ToolCall {
            call_id,
            name,
            input,
            provenance,
        } => {
            let input: Value = serde_json::from_str(input).map_err(|error| {
                ThreadError::InvalidInput(format!("tool_call input is not valid JSON: {error}"))
            })?;
            ContentBlockPayload::ToolCall {
                call_id: call_id.to_string(),
                name: name.clone(),
                input: value_to_json(input),
                provenance: provenance_to_payload(provenance),
            }
        }
        ContentBlock::ToolResult {
            call_id,
            content,
            is_error,
            provenance,
        } => ContentBlockPayload::ToolResult {
            call_id: call_id.to_string(),
            content: content.clone(),
            is_error: *is_error,
            provenance: provenance_to_payload(provenance),
        },
        _ => {
            return Err(ThreadError::InvalidInput(
                "unsupported content block variant".to_owned(),
            ));
        }
    })
}

pub(crate) fn content_from_payload(
    block: ContentBlockPayload,
) -> Result<ContentBlock, ThreadError> {
    Ok(match block {
        ContentBlockPayload::Text { text, provenance } => {
            ContentBlock::text(text, provenance_from_payload(provenance))
        }
        ContentBlockPayload::ToolCall {
            call_id,
            name,
            input,
            provenance,
        } => {
            let input = json_to_value(input);
            let input_text = serde_json::to_string(&input)
                .map_err(|error| ThreadError::InvalidInput(error.to_string()))?;
            ContentBlock::tool_call(
                agos_domain::ToolCallId::parse(call_id).map_err(|error| {
                    ThreadError::InvalidInput(format!("invalid tool call id: {error}"))
                })?,
                name,
                input_text,
                provenance_from_payload(provenance),
            )
        }
        ContentBlockPayload::ToolResult {
            call_id,
            content,
            is_error,
            provenance,
        } => ContentBlock::tool_result(
            agos_domain::ToolCallId::parse(call_id).map_err(|error| {
                ThreadError::InvalidInput(format!("invalid tool call id: {error}"))
            })?,
            content,
            is_error,
            provenance_from_payload(provenance),
        ),
    })
}

pub(crate) fn message_to_payload(message: &Message) -> Result<MessagePayload, ThreadError> {
    let metadata = message
        .metadata()
        .map(|raw| {
            serde_json::from_str::<Value>(raw)
                .map(value_to_json)
                .map_err(|error| ThreadError::InvalidInput(error.to_string()))
        })
        .transpose()?;
    Ok(MessagePayload {
        id: message.id().to_string(),
        thread_id: message.thread_id().to_string(),
        item_type: message.item_type().map(|value| match value {
            MessageItemType::User => ItemTypePayload::User,
            MessageItemType::Synthetic => ItemTypePayload::Synthetic,
        }),
        source: source_to_payload(message.source()),
        content: message
            .content()
            .iter()
            .map(content_to_payload)
            .collect::<Result<Vec<_>, _>>()?,
        wake: message.wake(),
        dedup_key: message.dedup_key().to_owned(),
        metadata,
        created_at: message.created_at().as_unix_millis(),
    })
}

/// Decode a domain event `MessagePayload` into a canonical Message.
pub fn message_from_payload(payload: MessagePayload) -> Result<Message, ThreadError> {
    let id = agos_domain::MessageId::parse(payload.id)
        .map_err(|error| ThreadError::InvalidInput(format!("invalid message id: {error}")))?;
    let thread_id = agos_domain::ThreadId::parse(payload.thread_id)
        .map_err(|error| ThreadError::InvalidInput(format!("invalid thread id: {error}")))?;
    let metadata = payload
        .metadata
        .map(|value| serde_json::to_string(&json_to_value(value)))
        .transpose()
        .map_err(|error| ThreadError::InvalidInput(error.to_string()))?;
    Ok(Message::from_parts(
        id,
        thread_id,
        payload.item_type.map(|item_type| match item_type {
            ItemTypePayload::User => MessageItemType::User,
            ItemTypePayload::Synthetic => MessageItemType::Synthetic,
        }),
        source_from_payload(payload.source),
        payload
            .content
            .into_iter()
            .map(content_from_payload)
            .collect::<Result<Vec<_>, _>>()?,
        payload.wake,
        payload.dedup_key,
        metadata,
        agos_domain::Timestamp::from_unix_millis(payload.created_at),
    ))
}

pub(crate) fn inbox_item_to_payload(item: &InboxItem) -> Result<InboxItemPayload, ThreadError> {
    let metadata = item
        .metadata
        .as_deref()
        .map(|raw| {
            serde_json::from_str::<Value>(raw)
                .map(value_to_json)
                .map_err(|error| ThreadError::InvalidInput(error.to_string()))
        })
        .transpose()?;
    Ok(InboxItemPayload {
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
        source: source_to_payload(&item.source),
        content: item
            .content
            .iter()
            .map(content_to_payload)
            .collect::<Result<Vec<_>, _>>()?,
        dedup_key: item.dedup_key.clone(),
        metadata,
        created_at: item.created_at.as_unix_millis(),
    })
}

pub(crate) fn error_to_payload(error: &ErrorInfo) -> ErrorPayload {
    ErrorPayload {
        agos_code: error.agos_code.clone(),
        message: error.message.clone(),
        retryable: false,
    }
}
