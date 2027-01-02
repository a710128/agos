//! Protocol tests for the generic Plugin block envelope (INV-PROTO-4/5, INV-PLG-8).

use agos_domain::{
    ContentBlock, Delivery, DeterministicIdGenerator, IdGenerator, InboxItem, ItemType, JsonValue,
    Message, MessageSource, PLUGIN_BLOCK_MAX_BODY_BYTES, PLUGIN_BLOCK_MAX_DATA_BYTES,
    PluginBlockPayload, Provenance, SpecialBlock, SpecialPayload, ThreadId, Timestamp,
};
use agos_protocol::*;
use serde_json::json;

fn ids() -> DeterministicIdGenerator {
    DeterministicIdGenerator::new(1_700_000_000_000)
}

fn thread_id() -> ThreadId {
    ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("thread id")
}

fn plugin_payload() -> PluginBlockPayload {
    let data = JsonValue::Object(
        [
            ("b".to_owned(), JsonValue::Integer(2)),
            ("a".to_owned(), JsonValue::String("x".to_owned())),
        ]
        .into_iter()
        .collect(),
    );
    PluginBlockPayload::new("probe", "probe.notice", "plugin body", Some(data)).unwrap()
}

fn plugin_message(g: &DeterministicIdGenerator) -> Message {
    let payload = plugin_payload();
    let block = SpecialBlock::new(
        SpecialPayload::Plugin(payload.clone()),
        Provenance::Plugin {
            plugin_id: payload.plugin_id.clone(),
        },
    )
    .unwrap();
    Message::from_parts(
        g.next_message_id(),
        thread_id(),
        MessageSource::Plugin {
            plugin_id: payload.plugin_id,
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block)],
        false,
        "plugin-special",
        None,
        Timestamp::from_unix_millis(3),
    )
}

fn thread_result(g: &DeterministicIdGenerator, message: Message) -> ThreadGetResult {
    ThreadGetResult {
        thread: ThreadInfo {
            thread_id: thread_id(),
            bot_id: g.next_bot_id(),
            parent_thread_id: None,
            title: None,
            priority: 128,
        },
        messages: vec![message],
    }
}

#[test]
fn inv_proto_5_inv_plg_8_thread_send_rejects_plugin_special_blocks() {
    // INV-PROTO-5 / INV-PLG-8: clients cannot forge Plugin special blocks even
    // when mixed with ordinary text.
    let g = ids();
    let block = SpecialBlock::new(
        SpecialPayload::Plugin(plugin_payload()),
        Provenance::Plugin {
            plugin_id: "probe".to_owned(),
        },
    )
    .unwrap();
    let special = serde_json::to_value(ContentBlock::Special(block)).unwrap();
    for content in [
        vec![special.clone()],
        vec![
            serde_json::to_value(ContentBlock::text("hello", Provenance::User)).unwrap(),
            special,
        ],
    ] {
        let params = json!({"thread_id": thread_id(), "content": content});
        let error = Method::parse_call("v0.thread.send", Some(&params))
            .expect_err("client Plugin special rejected");
        assert_eq!(error.error_code(), Some(ErrorCode::InvalidParams));
        assert!(error.message.contains("special"));
    }
    let _ = g;
}

#[test]
fn inv_proto_4_inv_proto_5_plugin_block_structured_passthrough_and_unknown_tolerance() {
    // INV-PROTO-4 / INV-PROTO-5 / INV-PLG-8: known and unknown-plugin Plugin
    // blocks pass through structured; unknown/future payload fields are stably
    // ignored by the tolerant client decoder rather than becoming user text.
    let g = ids();
    let message = plugin_message(&g);
    let result = thread_result(&g, message);
    let value = serde_json::to_value(&result).unwrap();
    let content = &value["messages"][0]["content"][0];
    assert_eq!(content["type"], json!("special"));
    assert_eq!(content["kind"], json!("Plugin"));
    assert_eq!(
        content["marker"],
        json!("<agos_plugin_probe.probe.notice.v1>")
    );
    assert_eq!(
        content["provenance"],
        json!({"kind": "plugin", "plugin_id": "probe"})
    );
    assert_eq!(content["payload"]["plugin_id"], json!("probe"));
    assert_eq!(content["payload"]["plugin_kind"], json!("probe.notice"));
    assert_eq!(content["payload"]["body"], json!("plugin body"));
    assert_eq!(content["payload"]["data"], json!({"a": "x", "b": 2}));
    let decoded: ThreadGetResult = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(decoded.messages.len(), 1);
    match &decoded.messages[0].content[0] {
        ContentBlock::Special(block) => {
            assert_eq!(block.kind, agos_domain::SpecialKind::Plugin);
            assert_eq!(block.marker, "<agos_plugin_probe.probe.notice.v1>");
            assert_eq!(
                block.provenance,
                Provenance::Plugin {
                    plugin_id: "probe".to_owned()
                }
            );
        }
        other => panic!("expected Plugin block, got {other:?}"),
    }

    // Unknown/unregistered plugin_id and kind still decode structured.
    let mut unknown = value.clone();
    unknown["messages"][0]["content"][0]["payload"]["plugin_id"] = json!("future");
    unknown["messages"][0]["content"][0]["payload"]["plugin_kind"] = json!("future.kind");
    unknown["messages"][0]["content"][0]["provenance"] =
        json!({"kind": "plugin", "plugin_id": "future"});
    unknown["messages"][0]["source"] = json!({"kind": "plugin", "plugin_id": "future"});
    unknown["messages"][0]["content"][0]["marker"] = json!("<agos_plugin_future.future.kind.v1>");
    let decoded: ThreadGetResult = serde_json::from_value(unknown).unwrap();
    assert_eq!(decoded.messages.len(), 1);
    match &decoded.messages[0].content[0] {
        ContentBlock::Special(block) => {
            let SpecialPayload::Plugin(payload) = &block.payload else {
                panic!("expected Plugin payload");
            };
            assert_eq!(payload.plugin_id, "future");
            assert_eq!(payload.plugin_kind, "future.kind");
        }
        other => panic!("expected Plugin block, got {other:?}"),
    }

    for mutated in [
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
        let decoded: ThreadGetResult = serde_json::from_value(mutated).expect("tolerant decode");
        assert!(decoded.messages.is_empty());
    }

    // Arbitrary keys inside Plugin data are canonical data, not envelope fields.
    let mut nested_data = value.clone();
    nested_data["messages"][0]["content"][0]["payload"]["data"]["future_nested"] = json!(1);
    let decoded: ThreadGetResult = serde_json::from_value(nested_data).unwrap();
    assert_eq!(decoded.messages.len(), 1);
    match &decoded.messages[0].content[0] {
        ContentBlock::Special(block) => {
            let SpecialPayload::Plugin(payload) = &block.payload else {
                panic!("expected Plugin payload");
            };
            assert!(matches!(
                payload.data.as_ref(),
                Some(JsonValue::Object(map)) if map.contains_key("future_nested")
            ));
        }
        other => panic!("expected Plugin block, got {other:?}"),
    }
}

#[test]
fn inv_proto_5_inv_plg_8_inbox_and_event_plugin_passthrough() {
    // INV-PROTO-5 / INV-PROTO-4: thread.inbox returns structured Plugin items,
    // tolerates future fields, and message.appended events carry Plugin blocks.
    let g = ids();
    let message = plugin_message(&g);
    let item = InboxItem::from_parts(
        message.id.clone(),
        ItemType::Synthetic,
        Delivery::Steer,
        false,
        message.source.clone(),
        message.content.clone(),
        "plugin-inbox",
        None,
        message.created_at,
    );
    let result = ThreadInboxResult { items: vec![item] };
    let value = serde_json::to_value(&result).unwrap();
    assert_eq!(value["items"][0]["content"][0]["kind"], json!("Plugin"));
    assert_eq!(
        value["items"][0]["content"][0]["payload"]["plugin_kind"],
        json!("probe.notice")
    );
    let decoded: ThreadInboxResult = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(decoded.items.len(), 1);
    assert!(decoded.items[0].content[0].is_special());

    let mut future_field = value.clone();
    future_field["items"][0]["content"][0]["payload"]["future_field"] = json!(true);
    let decoded: ThreadInboxResult = serde_json::from_value(future_field).expect("tolerant inbox");
    assert!(decoded.items.is_empty());

    let envelope = agos_domain::EventEnvelope::for_thread(
        g.next_bot_id(),
        thread_id(),
        Timestamp::from_unix_millis(5),
        agos_domain::EventPayload::MessageAppended(message),
    );
    let wrapper = ThreadEventNotification::from_domain_event(
        g.next_subscription_id(),
        thread_id(),
        &envelope,
    )
    .unwrap();
    let event = &wrapper.event;
    assert_eq!(event["kind"], json!("message.appended"));
    assert_eq!(event["payload"]["content"][0]["kind"], json!("Plugin"));
    assert_eq!(
        event["payload"]["content"][0]["payload"]["data"],
        json!({"a": "x", "b": 2})
    );
    let encoded = encode_line(&RpcMessage::Notification(
        wrapper.to_notification().unwrap(),
    ))
    .unwrap();
    let parsed = parse_line(encoded.trim_end_matches('\n')).unwrap();
    match parsed {
        RpcMessage::Notification(notification) => {
            let decoded = ThreadEventNotification::from_notification(&notification).unwrap();
            assert_eq!(
                decoded.event["payload"]["content"][0]["marker"],
                json!("<agos_plugin_probe.probe.notice.v1>")
            );
        }
        other => panic!("expected notification, got {other:?}"),
    }
}

#[test]
fn inv_proto_5_inv_plg_8_max_legal_plugin_blocks_fit_protocol_line_limit_with_worst_escaping() {
    // INV-PROTO-5 / INV-PLG-8: maximum legal Plugin body with worst-case JSON
    // escaping plus maximum canonical data still fits thread.get, inbox, and
    // event notification frames under the 1 MiB NDJSON line limit.
    let g = ids();
    let body = "\u{0}".repeat(PLUGIN_BLOCK_MAX_BODY_BYTES);
    assert_eq!(body.len(), PLUGIN_BLOCK_MAX_BODY_BYTES);
    let data = JsonValue::Object(
        [(
            "p".to_owned(),
            JsonValue::String("z".repeat(PLUGIN_BLOCK_MAX_DATA_BYTES - 8)),
        )]
        .into_iter()
        .collect(),
    );
    let payload = PluginBlockPayload::new("probe", "probe.notice", body, Some(data)).unwrap();
    let block = SpecialBlock::new(
        SpecialPayload::Plugin(payload.clone()),
        Provenance::Plugin {
            plugin_id: "probe".to_owned(),
        },
    )
    .unwrap();
    let message = Message::from_parts(
        g.next_message_id(),
        thread_id(),
        MessageSource::Plugin {
            plugin_id: "probe".to_owned(),
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block)],
        false,
        "max-plugin",
        None,
        Timestamp::from_unix_millis(3),
    );
    let get_line = RpcMessage::Response(
        RpcResponse::ok(RequestId::from(1), &thread_result(&g, message.clone())).unwrap(),
    )
    .to_json()
    .expect("thread.get max plugin response fits");
    assert!(
        get_line.len() <= MAX_LINE_BYTES,
        "get line {} > {}",
        get_line.len(),
        MAX_LINE_BYTES
    );
    let line_value: serde_json::Value = serde_json::from_str(&get_line).unwrap();
    let decoded: ThreadGetResult = serde_json::from_value(line_value["result"].clone()).unwrap();
    match &decoded.messages[0].content[0] {
        ContentBlock::Special(special) => match &special.payload {
            SpecialPayload::Plugin(decoded_payload) => {
                assert_eq!(decoded_payload.body.len(), PLUGIN_BLOCK_MAX_BODY_BYTES);
                assert_eq!(decoded_payload.data, payload.data);
            }
            other => panic!("unexpected payload: {other:?}"),
        },
        other => panic!("unexpected content: {other:?}"),
    }

    let item = InboxItem::from_parts(
        message.id.clone(),
        ItemType::Synthetic,
        Delivery::Steer,
        false,
        message.source.clone(),
        message.content.clone(),
        "max-plugin-inbox",
        None,
        message.created_at,
    );
    let inbox_line = RpcMessage::Response(
        RpcResponse::ok(RequestId::from(2), &ThreadInboxResult { items: vec![item] }).unwrap(),
    )
    .to_json()
    .expect("thread.inbox max plugin response fits");
    assert!(inbox_line.len() <= MAX_LINE_BYTES);

    let envelope = agos_domain::EventEnvelope::for_thread(
        g.next_bot_id(),
        thread_id(),
        Timestamp::from_unix_millis(5),
        agos_domain::EventPayload::MessageAppended(message),
    );
    let wrapper = ThreadEventNotification::from_domain_event(
        g.next_subscription_id(),
        thread_id(),
        &envelope,
    )
    .unwrap();
    let event_line = RpcMessage::Notification(wrapper.to_notification().unwrap())
        .to_json()
        .expect("event max plugin notification fits");
    assert!(
        event_line.len() <= MAX_LINE_BYTES,
        "event line {} > {}",
        event_line.len(),
        MAX_LINE_BYTES
    );
}
