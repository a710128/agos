//! Protocol special-block boundary tests (INV-PROTO-5).

use agos_domain::{
    ContentBlock, Delivery, DeterministicIdGenerator, IdGenerator, InboxItem, ItemType,
    MemoryContextPayload, Message, MessageSource, Provenance, SpecialBlock, SpecialKind,
    SpecialPayload, ThreadId, Timestamp,
};
use agos_protocol::*;
use serde_json::{Value, json};

fn ids() -> DeterministicIdGenerator {
    DeterministicIdGenerator::new(1_700_000_000_000)
}

fn thread_id() -> ThreadId {
    ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread id")
}

fn special_content_json() -> Value {
    let block = SpecialBlock::new(
        SpecialPayload::MemoryContext(MemoryContextPayload {
            body: "<memory_rules>r</memory_rules>".to_owned(),
        }),
        Provenance::Memory,
    )
    .expect("block");
    serde_json::to_value(ContentBlock::Special(block)).expect("json")
}

#[test]
fn inv_proto_5_thread_send_rejects_special_blocks_even_when_mixed() {
    // INV-PROTO-5: any client-supplied special block is rejected as invalid_params.
    let thread_id = thread_id();
    let special = special_content_json();
    let pure = json!({
        "thread_id": thread_id,
        "content": [special.clone()]
    });
    let error =
        Method::parse_call("v0.thread.send", Some(&pure)).expect_err("pure special rejected");
    assert_eq!(error.error_code(), Some(ErrorCode::InvalidParams));

    let mixed = json!({
        "thread_id": thread_id,
        "content": [
            ContentBlock::text("hello", Provenance::User),
            special
        ]
    });
    let error =
        Method::parse_call("v0.thread.send", Some(&mixed)).expect_err("mixed special rejected");
    assert_eq!(error.error_code(), Some(ErrorCode::InvalidParams));
    assert!(error.message.contains("special"));

    // Ordinary text still accepted.
    let ok = json!({
        "thread_id": thread_id,
        "content": [ContentBlock::text("hello", Provenance::User)]
    });
    assert!(Method::parse_call("v0.thread.send", Some(&ok)).is_ok());
}

#[test]
fn inv_proto_5_thread_get_preserves_structured_special_and_tolerates_unknown() {
    // INV-PROTO-5: thread.get serializes/deserializes typed special blocks;
    // unknown special kinds/fields/versions are stably ignored by clients.
    let g = ids();
    let block = SpecialBlock::new(
        SpecialPayload::MemoryContext(MemoryContextPayload {
            body: "<memory_rules>r</memory_rules>".to_owned(),
        }),
        Provenance::Memory,
    )
    .expect("block");
    let message = Message::from_parts(
        g.next_message_id(),
        thread_id(),
        MessageSource::Memory,
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block.clone())],
        false,
        "memory-special",
        None,
        Timestamp::from_unix_millis(3),
    );
    let result = ThreadGetResult {
        thread: ThreadInfo {
            thread_id: thread_id(),
            bot_id: g.next_bot_id(),
            parent_thread_id: None,
            title: None,
            priority: 128,
        },
        messages: vec![message],
    };
    let value = serde_json::to_value(&result).expect("serialize result");
    let content = &value["messages"][0]["content"][0];
    assert_eq!(content["type"], json!("special"));
    assert_eq!(content["kind"], json!("MemoryContext"));
    assert_eq!(content["marker"], json!("<agos_memory_context>"));
    assert_eq!(content["provenance"], json!({"kind": "memory"}));
    assert_eq!(content["format_version"], json!(1));
    assert_eq!(
        content["payload"]["body"],
        json!("<memory_rules>r</memory_rules>")
    );
    assert_eq!(value["messages"][0]["item_type"], json!("synthetic"));
    let decoded: ThreadGetResult = serde_json::from_value(value.clone()).expect("decode result");
    assert_eq!(decoded.messages.len(), 1);
    match &decoded.messages[0].content[0] {
        ContentBlock::Special(decoded_block) => {
            assert_eq!(decoded_block.kind, SpecialKind::MemoryContext);
            assert_eq!(decoded_block.marker, "<agos_memory_context>");
        }
        other => panic!("expected structured special block, got {other:?}"),
    }

    // Unknown kind / extra payload field / unsupported version are stably ignored,
    // never converted into user text or failing the whole response.
    for mutated in [
        {
            let mut v = value.clone();
            v["messages"][0]["content"][0]["kind"] = json!("FutureSpecialKind");
            v
        },
        {
            let mut v = value.clone();
            v["messages"][0]["content"][0]["payload"]["future_field"] = json!(true);
            v
        },
        {
            let mut v = value.clone();
            v["messages"][0]["content"][0]["format_version"] = json!(99);
            v
        },
    ] {
        let decoded: ThreadGetResult =
            serde_json::from_value(mutated).expect("tolerant client decode");
        assert!(decoded.messages.is_empty());
        assert!(
            decoded
                .messages
                .iter()
                .all(|message| message.content.iter().all(|block| !block.is_special()))
        );
    }

    // Mixed valid ordinary message + unknown special message: ordinary message stays.
    let mut mixed = value.clone();
    let ordinary = Message::new(
        g.next_message_id(),
        thread_id(),
        MessageSource::User,
        vec![ContentBlock::text("user", Provenance::User)],
        true,
        "user",
        Timestamp::from_unix_millis(4),
    );
    mixed["messages"] = json!([
        serde_json::to_value(&ordinary).unwrap(),
        {
            "id": g.next_message_id().to_string(),
            "thread_id": thread_id().to_string(),
            "source": {"kind": "system"},
            "item_type": "synthetic",
            "content": [{"type": "special", "kind": "FutureSpecialKind", "marker": "<x>", "provenance": {"kind": "system"}, "format_version": 1, "payload": {}}],
            "wake": false,
            "dedup_key": "future",
            "metadata": null,
            "created_at": 1
        }
    ]);
    let decoded: ThreadGetResult = serde_json::from_value(mixed).expect("mixed tolerant decode");
    assert_eq!(decoded.messages.len(), 1);
    assert_eq!(decoded.messages[0].content[0].text_content(), Some("user"));
}

#[test]
fn inv_proto_4_inv_proto_5_event_passthrough_keeps_special_structured() {
    // INV-PROTO-4 / INV-PROTO-5: message.appended event carries structured special block verbatim.
    let g = ids();
    let bot_id = g.next_bot_id();
    let thread_id = thread_id();
    let block = SpecialBlock::new(
        SpecialPayload::MemoryContext(MemoryContextPayload {
            body: "<memory_rules>r</memory_rules>".to_owned(),
        }),
        Provenance::Memory,
    )
    .expect("block");
    let message = Message::from_parts(
        g.next_message_id(),
        thread_id.clone(),
        MessageSource::Memory,
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block)],
        false,
        "memory-special",
        None,
        Timestamp::from_unix_millis(3),
    );
    let envelope = agos_domain::EventEnvelope::for_thread(
        bot_id,
        thread_id.clone(),
        Timestamp::from_unix_millis(5),
        agos_domain::EventPayload::MessageAppended(message),
    );
    let subscription_id = g.next_subscription_id();
    let wrapper = ThreadEventNotification::from_domain_event(subscription_id, thread_id, &envelope)
        .expect("wrapper");
    let event = &wrapper.event;
    assert_eq!(event["kind"], json!("message.appended"));
    assert_eq!(event["payload"]["content"][0]["type"], json!("special"));
    assert_eq!(
        event["payload"]["content"][0]["payload"]["body"],
        json!("<memory_rules>r</memory_rules>")
    );
    let encoded = encode_line(&RpcMessage::Notification(
        wrapper.to_notification().expect("notification"),
    ))
    .expect("encode");
    let parsed = parse_line(encoded.trim_end_matches('\n')).expect("parse");
    match parsed {
        RpcMessage::Notification(notification) => {
            let decoded = ThreadEventNotification::from_notification(&notification)
                .expect("decode notification");
            assert_eq!(
                decoded.event["payload"]["content"][0]["type"],
                json!("special")
            );
        }
        other => panic!("expected notification, got {other:?}"),
    }
}

#[test]
fn inv_proto_5_thread_inbox_tolerates_unknown_special_items() {
    // INV-PROTO-5: client tolerant decode covers thread.inbox items as well as
    // thread.get messages; ordinary items are preserved, unknown special items
    // are stably ignored.
    let g = ids();
    let ordinary = InboxItem::from_parts(
        g.next_message_id(),
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        vec![ContentBlock::text("hello", Provenance::User)],
        "ordinary",
        None,
        Timestamp::from_unix_millis(1),
    );
    let value = serde_json::to_value(ThreadInboxResult {
        items: vec![ordinary.clone()],
    })
    .expect("serialize inbox result");
    let decoded: ThreadInboxResult =
        serde_json::from_value(value.clone()).expect("decode ordinary inbox");
    assert_eq!(decoded.items, vec![ordinary.clone()]);

    for (kind, payload, version) in [
        ("FutureSpecialKind", json!({}), json!(1)),
        ("JobNotification", json!({"future_field": true}), json!(1)),
        ("ToolPermissions", json!({}), json!(99)),
    ] {
        let mut mixed = value.clone();
        mixed["items"] = json!([
            serde_json::to_value(&ordinary).unwrap(),
            {
                "id": g.next_message_id().to_string(),
                "type": "synthetic",
                "delivery": "steer",
                "wake": false,
                "source": {"kind": "system"},
                "content": [{
                    "type": "special",
                    "kind": kind,
                    "marker": "<agos_future>",
                    "provenance": {"kind": "system"},
                    "format_version": version,
                    "payload": payload
                }],
                "dedup_key": "future",
                "metadata": null,
                "created_at": 2
            }
        ]);
        let decoded: ThreadInboxResult =
            serde_json::from_value(mixed).expect("tolerant inbox decode");
        assert_eq!(decoded.items.len(), 1);
        assert_eq!(decoded.items[0].id, ordinary.id);
        assert!(
            decoded.items[0]
                .content
                .iter()
                .all(|block| !block.is_special())
        );
    }
}

#[test]
fn inv_proto_5_thread_send_metadata_is_attached_information_not_control() {
    // INV-PROTO-5 / INV-THR-10: client metadata is ordinary attached
    // information; protocol keeps arbitrary keys (including names that used to
    // be mistaken for internal controls) and never interprets them.
    let thread_id = thread_id();
    for key in ["idempotency_key", "context_root", "notice", "trace_id"] {
        let mut metadata = serde_json::Map::new();
        metadata.insert(key.to_owned(), json!("client-value"));
        let params = json!({
            "thread_id": thread_id,
            "content": [ContentBlock::text("hello", Provenance::User)],
            "metadata": Value::Object(metadata)
        });
        let parsed = Method::parse_call("v0.thread.send", Some(&params))
            .expect("ordinary client metadata accepted");
        match parsed.params {
            MethodParams::ThreadSend(params) => {
                let metadata = params.metadata.expect("metadata attached");
                let value = serde_json::to_value(metadata).expect("metadata json");
                assert_eq!(value.get(key), Some(&json!("client-value")));
            }
            other => panic!("expected thread.send params, got {other:?}"),
        }
    }
}
