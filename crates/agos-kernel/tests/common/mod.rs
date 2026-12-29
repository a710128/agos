#![allow(dead_code)]

//! Test-only event-batch seeding helpers for kernel integration tests.

use agos_domain::events::{
    ContentBlockPayload, DeliveryPayload, ErrorPayload, EventEnvelope, EventPayload,
    InboxDeliveredPayload, InboxEnqueuedPayload, InboxItemPayload, ItemTypePayload, MessagePayload,
    MessageSourcePayload, ModelFailedPayload, ModelRequestPayload, ModelResponsePayload,
    ProvenancePayload, StepCheckpointPayload, ToolCallCompletedPayload, ToolCallFailedPayload,
    ToolCallStartedPayload, ToolCompletedStatusPayload,
};
use agos_domain::{
    BotId, ContentBlock, DeliveryMode, ErrorInfo, FinishReason, InboxItem, InboxItemType,
    JsonValue, Message, MessageId, MessageItemType, MessageSource, Provenance, ThreadEventBatch,
    ThreadId, Timestamp, ToolCallId, TurnId,
};
use agos_storage::Storage;
use serde_json::Value;

pub fn json_value(value: Value) -> JsonValue {
    serde_json::from_value(value).expect("domain json value")
}

pub fn event(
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

pub fn append_events(storage: &Storage, thread_id: &ThreadId, events: Vec<EventEnvelope>) {
    append_batch(storage, thread_id, events);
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

fn message_from_item(thread_id: &ThreadId, item: &InboxItem) -> Message {
    let item_type = match item.item_type {
        InboxItemType::User => MessageItemType::User,
        InboxItemType::Synthetic => MessageItemType::Synthetic,
    };
    Message::from_parts(
        item.id.clone(),
        thread_id.clone(),
        Some(item_type),
        item.source.clone(),
        item.content.clone(),
        item.wake,
        item.dedup_key.clone(),
        item.metadata.clone(),
        item.created_at,
    )
}

pub fn seed_inbox_enqueued(
    storage: &Storage,
    bot_id: &BotId,
    thread_id: &ThreadId,
    item: &InboxItem,
    created_at: Timestamp,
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
            created_at,
        )],
    );
}

pub fn seed_inbox_delivered(
    storage: &Storage,
    bot_id: &BotId,
    thread_id: &ThreadId,
    item: &InboxItem,
    created_at: Timestamp,
) {
    let message = message_from_item(thread_id, item);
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
pub fn seed_model_requested(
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

#[allow(clippy::too_many_arguments)]
pub fn seed_model_failed(
    storage: &Storage,
    bot_id: &BotId,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    trigger_message_id: &MessageId,
    reply_message_id: &MessageId,
    error: &ErrorInfo,
    created_at: Timestamp,
) {
    append_batch(
        storage,
        thread_id,
        vec![event(
            bot_id,
            thread_id,
            EventPayload::ModelFailed(ModelFailedPayload {
                turn_id: turn_id.to_string(),
                trigger_message_id: trigger_message_id.to_string(),
                reply_message_id: reply_message_id.to_string(),
                error: ErrorPayload {
                    agos_code: error.agos_code.clone(),
                    message: error.message.clone(),
                    retryable: error.retryable,
                },
            }),
            created_at,
        )],
    );
}

pub struct SeedToolCall {
    pub call_id: ToolCallId,
    pub provider_call_id: Option<String>,
    pub tool_name: String,
    pub input: Value,
    pub idempotency_key: String,
    pub attempt: u32,
}

#[allow(clippy::too_many_arguments)]
pub fn seed_model_responded(
    storage: &Storage,
    bot_id: &BotId,
    thread_id: &ThreadId,
    turn_id: &TurnId,
    reply: &Message,
    finish_reason: FinishReason,
    usage: Option<Value>,
    tool_calls: &[SeedToolCall],
    consumed_message_ids: &[MessageId],
    created_at: Timestamp,
) {
    let mut events = vec![
        event(
            bot_id,
            thread_id,
            EventPayload::ModelResponded(ModelResponsePayload {
                turn_id: turn_id.to_string(),
                reply_message_id: reply.id().to_string(),
                content: reply.content().iter().map(block_payload).collect(),
                finish_reason,
                usage: usage.map(json_value),
            }),
            created_at,
        ),
        event(
            bot_id,
            thread_id,
            EventPayload::MessageAppended(message_payload(reply)),
            created_at,
        ),
    ];
    if tool_calls.is_empty() {
        events.push(event(
            bot_id,
            thread_id,
            EventPayload::StepCheckpointed(StepCheckpointPayload {
                turn_id: turn_id.to_string(),
                reply_message_id: reply.id().to_string(),
                consumed_message_ids: consumed_message_ids
                    .iter()
                    .map(ToString::to_string)
                    .collect(),
            }),
            created_at,
        ));
    } else {
        for call in tool_calls {
            events.push(event(
                bot_id,
                thread_id,
                EventPayload::ToolCallStarted(ToolCallStartedPayload {
                    call_id: call.call_id.to_string(),
                    turn_id: turn_id.to_string(),
                    reply_message_id: reply.id().to_string(),
                    provider_call_id: call.provider_call_id.clone(),
                    tool_name: call.tool_name.clone(),
                    input: json_value(call.input.clone()),
                    idempotency_key: call.idempotency_key.clone(),
                    attempt: call.attempt,
                }),
                created_at,
            ));
        }
    }
    append_batch(storage, thread_id, events);
}

#[allow(clippy::too_many_arguments)]
pub fn seed_tool_completed(
    storage: &Storage,
    bot_id: &BotId,
    thread_id: &ThreadId,
    call_id: &ToolCallId,
    status: ToolCompletedStatusPayload,
    result: Option<Value>,
    error: Option<&ErrorInfo>,
    duration_ms: u64,
    result_message: &Message,
    checkpoint: Option<(&TurnId, &MessageId, &[MessageId])>,
    created_at: Timestamp,
) {
    let mut events = vec![
        event(
            bot_id,
            thread_id,
            EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
                call_id: call_id.to_string(),
                status,
                result: result.map(json_value),
                error: error.map(|error| ErrorPayload {
                    agos_code: error.agos_code.clone(),
                    message: error.message.clone(),
                    retryable: error.retryable,
                }),
                duration_ms,
            }),
            created_at,
        ),
        event(
            bot_id,
            thread_id,
            EventPayload::MessageAppended(message_payload(result_message)),
            created_at,
        ),
    ];
    if let Some((turn_id, reply_message_id, consumed)) = checkpoint {
        events.push(event(
            bot_id,
            thread_id,
            EventPayload::StepCheckpointed(StepCheckpointPayload {
                turn_id: turn_id.to_string(),
                reply_message_id: reply_message_id.to_string(),
                consumed_message_ids: consumed.iter().map(ToString::to_string).collect(),
            }),
            created_at,
        ));
    }
    append_batch(storage, thread_id, events);
}

#[allow(clippy::too_many_arguments)]
pub fn seed_tool_failed(
    storage: &Storage,
    bot_id: &BotId,
    thread_id: &ThreadId,
    call_id: &ToolCallId,
    error: &ErrorInfo,
    result_message: &Message,
    created_at: Timestamp,
) {
    append_batch(
        storage,
        thread_id,
        vec![
            event(
                bot_id,
                thread_id,
                EventPayload::ToolCallFailed(ToolCallFailedPayload {
                    call_id: call_id.to_string(),
                    error: ErrorPayload {
                        agos_code: error.agos_code.clone(),
                        message: error.message.clone(),
                        retryable: error.retryable,
                    },
                }),
                created_at,
            ),
            event(
                bot_id,
                thread_id,
                EventPayload::MessageAppended(message_payload(result_message)),
                created_at,
            ),
        ],
    );
}

pub use ToolCompletedStatusPayload::Ok as ToolOkStatus;
