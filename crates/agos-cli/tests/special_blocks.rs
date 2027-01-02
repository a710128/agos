//! CLI special block deterministic JSON passthrough tests (INV-PROTO-5).

use agos_domain::{
    ContentBlock, DeterministicIdGenerator, IdGenerator, ItemType, MemoryContextPayload, Message,
    MessageSource, Provenance, SpecialBlock, SpecialPayload, ThreadId, Timestamp,
};
use agos_protocol::{ThreadGetParams, ThreadGetResult, ThreadInfo};
use serde_json::{Value, json};

#[test]
fn inv_proto_5_cli_thread_get_json_is_deterministic_and_keeps_special_fields() {
    let g = DeterministicIdGenerator::new(1_700_000_000_000);
    let thread_id = g.next_thread_id();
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
    assert_eq!(value["messages"][0]["content"][0]["type"], json!("special"));
    assert_eq!(
        value["messages"][0]["content"][0]["kind"],
        json!("MemoryContext")
    );
    assert_eq!(
        value["messages"][0]["content"][0]["marker"],
        json!("<agos_memory_context>")
    );

    // CLI client decode path tolerates unknown special block types without crashing.
    let mut unknown = value.clone();
    unknown["messages"][0]["content"][0]["kind"] = json!("FutureSpecialKind");
    let decoded: ThreadGetResult = serde_json::from_value(unknown).expect("tolerant decode");
    assert!(decoded.messages.is_empty());
    // Params DTO remains available for normal thread.get calls.
    let params = ThreadGetParams {
        thread_id: ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").unwrap(),
        after_message_id: None,
        limit: None,
    };
    assert!(serde_json::to_value(params).unwrap().is_object());
}
