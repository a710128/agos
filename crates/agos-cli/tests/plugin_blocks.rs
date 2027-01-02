//! CLI deterministic JSON passthrough for generic Plugin blocks (INV-PROTO-5 / INV-PLG-8).

use agos_domain::{
    ContentBlock, DeterministicIdGenerator, IdGenerator, ItemType, JsonValue, Message,
    MessageSource, PluginBlockPayload, Provenance, SpecialBlock, SpecialPayload, ThreadId,
    Timestamp,
};
use agos_protocol::{ThreadGetParams, ThreadGetResult, ThreadInfo};
use serde_json::{Value, json};

#[test]
fn inv_proto_5_inv_plg_8_cli_thread_get_plugin_block_json_is_deterministic() {
    let g = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = g.next_thread_id();
    let data = JsonValue::Object(
        [
            ("b".to_owned(), JsonValue::Integer(2)),
            ("a".to_owned(), JsonValue::String("x".to_owned())),
        ]
        .into_iter()
        .collect(),
    );
    let payload =
        PluginBlockPayload::new("probe", "probe.notice", "plugin body", Some(data)).unwrap();
    let block = SpecialBlock::new(
        SpecialPayload::Plugin(payload.clone()),
        Provenance::Plugin {
            plugin_id: "probe".to_owned(),
        },
    )
    .unwrap();
    let message = Message::from_parts(
        g.next_message_id(),
        thread_id.clone(),
        MessageSource::Plugin {
            plugin_id: "probe".to_owned(),
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block)],
        false,
        "plugin-special",
        None,
        Timestamp::from_unix_millis(3),
    );
    let result = ThreadGetResult {
        thread: ThreadInfo {
            thread_id,
            bot_id: g.next_bot_id(),
            parent_thread_id: None,
            title: None,
            priority: 128,
        },
        messages: vec![message],
    };
    let first = serde_json::to_string(&result).expect("serialize");
    let second = serde_json::to_string(&result).expect("serialize again");
    assert_eq!(first, second);
    let value: Value = serde_json::from_str(&first).expect("json");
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
    assert_eq!(
        content["payload"],
        json!({
            "plugin_id": "probe",
            "plugin_kind": "probe.notice",
            "body": "plugin body",
            "data": {"a": "x", "b": 2}
        })
    );
    let decoded: ThreadGetResult = serde_json::from_value(value.clone()).expect("decode");
    assert_eq!(decoded.messages.len(), 1);

    // Unknown future payload field is stably tolerated (ignored) by client decode.
    let mut future = value.clone();
    future["messages"][0]["content"][0]["payload"]["future_field"] = json!(true);
    let decoded: ThreadGetResult = serde_json::from_value(future).expect("tolerant decode");
    assert!(decoded.messages.is_empty());

    let params = ThreadGetParams {
        thread_id: ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").unwrap(),
        after_message_id: None,
        limit: None,
    };
    assert!(serde_json::to_value(params).unwrap().is_object());
}
