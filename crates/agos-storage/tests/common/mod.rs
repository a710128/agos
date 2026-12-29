#![allow(dead_code)]

//! Test-only event construction helpers for event-layer storage tests.

use agos_domain::events::{
    ContentBlockPayload, DeliveryPayload, ErrorPayload, EventEnvelope, EventPayload,
    InboxItemPayload, ItemTypePayload, MessagePayload, MessageSourcePayload, ProvenancePayload,
};
use agos_domain::{
    BotId, ContentBlock, CopiedFrom, DeliveryMode, ErrorInfo, InboxItem, InboxItemType, JsonValue,
    Message, MessageItemType, MessageSource, Provenance, ThreadEventBatch, ThreadId, Timestamp,
};
use agos_storage::{NewEvent, Storage, StorageError};

pub fn event(
    bot_id: &BotId,
    thread_id: Option<&ThreadId>,
    payload: EventPayload,
    created_at: Timestamp,
) -> EventEnvelope {
    EventEnvelope {
        kind: payload.kind(),
        bot_id: bot_id.clone(),
        thread_id: thread_id.cloned(),
        payload,
        created_at,
        copied_from: None,
    }
}

pub fn copied_event(
    bot_id: &BotId,
    thread_id: &ThreadId,
    payload: EventPayload,
    created_at: Timestamp,
    source_thread_id: &ThreadId,
) -> EventEnvelope {
    EventEnvelope {
        kind: payload.kind(),
        bot_id: bot_id.clone(),
        thread_id: Some(thread_id.clone()),
        payload,
        created_at,
        copied_from: Some(CopiedFrom {
            source_thread_id: source_thread_id.clone(),
        }),
    }
}

pub fn new_event(envelope: EventEnvelope) -> NewEvent {
    NewEvent {
        kind: envelope.kind,
        bot_id: envelope.bot_id,
        thread_id: envelope.thread_id,
        payload: serde_json::to_value(&envelope.payload).expect("payload json"),
        created_at: envelope.created_at,
        copied_from: envelope.copied_from,
    }
}

pub fn append(storage: &Storage, envelope: EventEnvelope) -> Result<(), StorageError> {
    match envelope.thread_id.clone() {
        Some(thread_id) => append_batch(storage, thread_id, vec![envelope]),
        None => storage.append_best_effort_event(new_event(envelope)),
    }
}

pub fn append_batch(
    storage: &Storage,
    thread_id: ThreadId,
    events: Vec<EventEnvelope>,
) -> Result<(), StorageError> {
    storage.append_domain_batch(&ThreadEventBatch { thread_id, events })
}

pub fn append_ok(storage: &Storage, envelope: EventEnvelope) {
    append(storage, envelope).expect("append event");
}

pub fn append_batch_ok(storage: &Storage, thread_id: ThreadId, events: Vec<EventEnvelope>) {
    append_batch(storage, thread_id, events).expect("append batch");
}

pub fn json_value(value: serde_json::Value) -> JsonValue {
    serde_json::from_value(value).expect("domain json value")
}

pub fn error_payload(error: &ErrorInfo) -> ErrorPayload {
    ErrorPayload {
        agos_code: error.agos_code.clone(),
        message: error.message.clone(),
        retryable: error.retryable,
    }
}

pub fn source_payload(source: &MessageSource) -> MessageSourcePayload {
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
        MessageSource::System => MessageSourcePayload::System,
        other => panic!("unsupported message source in tests: {other:?}"),
    }
}

pub fn provenance_payload(provenance: &Provenance) -> ProvenancePayload {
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
        Provenance::System => ProvenancePayload::System,
        other => panic!("unsupported provenance in tests: {other:?}"),
    }
}

pub fn block_payload(block: &ContentBlock) -> ContentBlockPayload {
    match block {
        ContentBlock::Text { text, provenance } => ContentBlockPayload::Text {
            text: text.clone(),
            provenance: provenance_payload(provenance),
        },
        ContentBlock::ToolCall {
            call_id,
            name,
            input,
            provenance,
        } => ContentBlockPayload::ToolCall {
            call_id: call_id.to_string(),
            name: name.clone(),
            input: json_value(serde_json::from_str(input).expect("tool call input json")),
            provenance: provenance_payload(provenance),
        },
        ContentBlock::ToolResult {
            call_id,
            content,
            is_error,
            provenance,
        } => ContentBlockPayload::ToolResult {
            call_id: call_id.to_string(),
            content: content.clone(),
            is_error: *is_error,
            provenance: provenance_payload(provenance),
        },
        other => panic!("unsupported content block in tests: {other:?}"),
    }
}

pub fn item_type_payload(item_type: InboxItemType) -> ItemTypePayload {
    match item_type {
        InboxItemType::User => ItemTypePayload::User,
        InboxItemType::Synthetic => ItemTypePayload::Synthetic,
    }
}

pub fn delivery_payload(delivery: DeliveryMode) -> DeliveryPayload {
    match delivery {
        DeliveryMode::Steer => DeliveryPayload::Steer,
        DeliveryMode::Queue => DeliveryPayload::Queue,
    }
}

pub fn inbox_item_payload(item: &InboxItem) -> InboxItemPayload {
    InboxItemPayload {
        id: item.id.to_string(),
        item_type: item_type_payload(item.item_type),
        delivery: delivery_payload(item.delivery),
        wake: item.wake,
        source: source_payload(&item.source),
        content: item.content.iter().map(block_payload).collect(),
        dedup_key: item.dedup_key.clone(),
        metadata: item
            .metadata
            .as_deref()
            .map(|raw| json_value(serde_json::from_str(raw).expect("metadata json"))),
        created_at: item.created_at.as_unix_millis(),
    }
}

pub fn message_payload(message: &Message) -> MessagePayload {
    MessagePayload {
        id: message.id().to_string(),
        thread_id: message.thread_id().to_string(),
        item_type: message.item_type().map(|item_type| match item_type {
            MessageItemType::User => ItemTypePayload::User,
            MessageItemType::Synthetic => ItemTypePayload::Synthetic,
        }),
        source: source_payload(message.source()),
        content: message.content().iter().map(block_payload).collect(),
        wake: message.wake(),
        dedup_key: message.dedup_key().to_owned(),
        metadata: message
            .metadata()
            .map(|raw| json_value(serde_json::from_str(raw).expect("metadata json"))),
        created_at: message.created_at().as_unix_millis(),
    }
}
