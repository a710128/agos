#![allow(dead_code)]

//! Test-only event-batch seeding helpers for server integration tests.

use agos_domain::events::{
    BotCreatedPayload, ContentBlockPayload, DeliveryPayload, EventEnvelope, EventPayload,
    InboxDeliveredPayload, InboxEnqueuedPayload, InboxItemPayload, ItemTypePayload, MessagePayload,
    MessageSourcePayload, ModelRequestPayload, ProvenancePayload, ThreadCreatedPayload,
};
use agos_domain::{
    Bot, BotId, ContentBlock, DeliveryMode, InboxItem, InboxItemType, JsonValue, Message,
    MessageId, MessageItemType, MessageSource, Provenance, Thread, ThreadEventBatch, ThreadId,
    Timestamp, TurnId,
};
use agos_storage::{NewEvent, Storage};

fn json_value(value: serde_json::Value) -> JsonValue {
    serde_json::from_value(value).expect("domain json value")
}

fn event(
    bot_id: &BotId,
    thread_id: &ThreadId,
    payload: EventPayload,
    created_at: Timestamp,
) -> EventEnvelope {
    EventEnvelope {
        kind: payload.kind(),
        bot_id: bot_id.clone(),
        thread_id: Some(thread_id.clone()),
        payload,
        created_at,
        copied_from: None,
    }
}

fn append_batch(storage: &Storage, thread_id: &ThreadId, events: Vec<EventEnvelope>) {
    storage
        .append_domain_batch(&ThreadEventBatch {
            thread_id: thread_id.clone(),
            events,
        })
        .expect("append domain event batch");
}

fn source_payload(source: &MessageSource) -> MessageSourcePayload {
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

fn provenance_payload(provenance: &Provenance) -> ProvenancePayload {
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

fn block_payload(block: &ContentBlock) -> ContentBlockPayload {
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

fn item_type_payload(item_type: InboxItemType) -> ItemTypePayload {
    match item_type {
        InboxItemType::User => ItemTypePayload::User,
        InboxItemType::Synthetic => ItemTypePayload::Synthetic,
    }
}

fn delivery_payload(delivery: DeliveryMode) -> DeliveryPayload {
    match delivery {
        DeliveryMode::Steer => DeliveryPayload::Steer,
        DeliveryMode::Queue => DeliveryPayload::Queue,
    }
}

fn inbox_item_payload(item: &InboxItem) -> InboxItemPayload {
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

fn message_payload(message: &Message) -> MessagePayload {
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

pub fn append_bot_created(storage: &Storage, bot: &Bot) {
    let payload = serde_json::to_value(BotCreatedPayload {
        name: bot.name().map(str::to_owned),
        priority: bot.priority(),
    })
    .expect("bot.created payload");
    storage
        .append_best_effort_event(NewEvent::new(
            agos_domain::EventKind::BotCreated,
            bot.id().clone(),
            None,
            payload,
            bot.created_at(),
        ))
        .expect("append bot.created");
}

pub fn append_thread_created(storage: &Storage, thread: &Thread) {
    append_batch(
        storage,
        thread.id(),
        vec![event(
            thread.bot_id(),
            thread.id(),
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: thread.title().map(str::to_owned),
                parent_thread_id: thread.parent_thread_id().map(ToString::to_string),
                priority: thread.priority(),
            }),
            thread.created_at(),
        )],
    );
}

pub fn append_inbox_enqueued(
    storage: &Storage,
    bot_id: &BotId,
    thread_id: &ThreadId,
    item: &InboxItem,
) {
    append_batch(
        storage,
        thread_id,
        vec![event(
            bot_id,
            thread_id,
            EventPayload::InboxEnqueued(InboxEnqueuedPayload {
                item: inbox_item_payload(item),
            }),
            item.created_at,
        )],
    );
}

pub fn append_inbox_delivered(
    storage: &Storage,
    bot_id: &BotId,
    thread_id: &ThreadId,
    item: &InboxItem,
    created_at: Timestamp,
) {
    let item_type = match item.item_type {
        InboxItemType::User => MessageItemType::User,
        InboxItemType::Synthetic => MessageItemType::Synthetic,
    };
    let message = Message::from_parts(
        item.id.clone(),
        thread_id.clone(),
        Some(item_type),
        item.source.clone(),
        item.content.clone(),
        item.wake,
        item.dedup_key.clone(),
        item.metadata.clone(),
        item.created_at,
    );
    append_batch(
        storage,
        thread_id,
        vec![event(
            bot_id,
            thread_id,
            EventPayload::InboxDelivered(InboxDeliveredPayload {
                inbox_id: item.id.to_string(),
                item_type: item_type_payload(item.item_type),
                message: message_payload(&message),
            }),
            created_at,
        )],
    );
}

#[allow(clippy::too_many_arguments)]
pub fn append_model_requested(
    storage: &Storage,
    bot_id: &BotId,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    trigger_message_id: &MessageId,
    reply_message_id: &MessageId,
    message_ids: &[MessageId],
    created_at: Timestamp,
) {
    append_batch(
        storage,
        thread_id,
        vec![event(
            bot_id,
            thread_id,
            EventPayload::ModelRequested(ModelRequestPayload {
                turn_id: turn_id.to_string(),
                trigger_message_id: trigger_message_id.to_string(),
                reply_message_id: reply_message_id.to_string(),
                message_ids: message_ids.iter().map(ToString::to_string).collect(),
            }),
            created_at,
        )],
    );
}
