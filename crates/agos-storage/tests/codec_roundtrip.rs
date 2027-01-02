//! Manual JSON codec roundtrip through SQLite for nested/escaped payload data.
//!
//! Covers INV-PERS-4 (event_log rebuild truth) payload fidelity.

mod common;

use agos_domain::events::*;
use agos_domain::*;
use agos_storage::*;
use common::*;
use std::collections::BTreeMap;

fn nested_json() -> JsonValue {
    let mut map = BTreeMap::new();
    map.insert("bool".to_owned(), JsonValue::Bool(true));
    map.insert("float".to_owned(), JsonValue::Float(1.5));
    map.insert("neg".to_owned(), JsonValue::Integer(-42));
    map.insert("null".to_owned(), JsonValue::Null);
    map.insert(
        "strings".to_owned(),
        JsonValue::Array(vec![
            JsonValue::String("quote\" slash\\ line\n tab\t unicode-你好".to_owned()),
            JsonValue::String("\u{1}control".to_owned()),
        ]),
    );
    JsonValue::Object(map)
}

#[test]
fn inv_pers_4_nested_json_payloads_roundtrip_exactly_through_event_log() {
    let storage = open_manual_memory(32);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let u0 = ids.next_message_id();
    let special = "hello \"world\" \\ \n unicode 你好";
    let metadata = nested_json();
    let mut payloads = inbox_payloads(
        &u0,
        &thread_id,
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::Client {
            client_id: "cli\"x".to_owned(),
        },
        text_blocks(special, Provenance::User),
        Some(metadata.clone()),
        &mut clock,
    );
    let turn = ids.next_turn_id();
    let reply = ids.next_message_id();
    let mut turn_payloads = vec![
        EventPayload::ModelRequested(ModelRequestedPayload {
            turn_id: turn.clone(),
            trigger_message_id: u0.clone(),
            reply_message_id: reply.clone(),
            message_ids: vec![u0.clone(), reply.clone()],
        }),
        EventPayload::ModelResponded(ModelRespondedPayload {
            turn_id: turn.clone(),
            reply_message_id: reply.clone(),
            content: vec![ContentBlock::text(
                "reply",
                Provenance::Model {
                    driver: "mock".to_owned(),
                    model: "mock".to_owned(),
                },
            )],
            finish_reason: FinishReason::ToolCalls,
            usage: Some(nested_json()),
        }),
        EventPayload::MessageAppended(Message::from_parts(
            reply.clone(),
            thread_id.clone(),
            MessageSource::Model,
            None,
            vec![ContentBlock::text(
                "reply",
                Provenance::Model {
                    driver: "mock".to_owned(),
                    model: "mock".to_owned(),
                },
            )],
            false,
            "",
            Some(nested_json()),
            clock.next(),
        )),
    ];
    let call = ids.next_tool_call_id();
    turn_payloads.push(EventPayload::ToolCallStarted(ToolCallStartedPayload {
        call_id: call.clone(),
        turn_id: turn.clone(),
        reply_message_id: reply.clone(),
        provider_call_id: Some("pc-1".to_owned()),
        tool_name: "echo".to_owned(),
        input: nested_json(),
        idempotency_key: "idem-echo".to_owned(),
        attempt: 1,
    }));
    turn_payloads.push(EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
        call_id: call.clone(),
        status: ToolCompletedStatus::Error,
        result: Some(nested_json()),
        error: Some(TerminalErrorRef::non_retryable(
            Some("tool_err".to_owned()),
            "tool failed \"quoted\"",
        )),
        duration_ms: 12,
    }));
    payloads.extend(turn_payloads);
    let seg = ids.next_segment_id();
    let mut all = vec![EventPayload::ThreadCreated(ThreadCreatedPayload {
        title: Some("t \"title\"\n".to_owned()),
        parent_thread_id: None,
        priority: 128,

        origin: agos_domain::ThreadOrigin::User,
        created_by_plugin: None,
    })];
    all.extend(payloads);
    let batch = thread_batch(&bot_id, &thread_id, seg, None, all, &mut clock);
    let expected_events = batch.events.clone();
    enqueue_and_flush(&storage, batch);

    let snapshot = storage.thread_recovery_snapshot(&thread_id).unwrap();
    assert_eq!(snapshot.events, expected_events);
    assert_eq!(snapshot.messages.len(), 2);
    assert_eq!(
        snapshot.messages[0].content[0].text_content(),
        Some(special)
    );
    assert_eq!(snapshot.messages[0].metadata, Some(metadata));
    assert_eq!(
        snapshot.messages[0].source,
        MessageSource::Client {
            client_id: "cli\"x".to_owned()
        }
    );
    assert_eq!(snapshot.messages[1].metadata, Some(nested_json()));
    let tools = storage
        .tool_calls_query(&ToolCallQuery {
            thread_id: Some(thread_id.clone()),
            ..ToolCallQuery::default()
        })
        .unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].status, ToolCallStatus::Completed);
    assert!(
        tools[0]
            .error_json
            .as_deref()
            .unwrap()
            .contains("tool failed")
    );
    assert!(
        tools[0]
            .result_json
            .as_deref()
            .unwrap()
            .contains("unicode-你好")
    );

    // Rebuild decodes the same payload JSON from event_log and reproduces rows.
    let before = storage.counts().unwrap();
    storage.rebuild_projections().unwrap();
    assert_eq!(storage.counts().unwrap(), before);
    let snapshot_after = storage.thread_recovery_snapshot(&thread_id).unwrap();
    assert_eq!(snapshot_after.events, expected_events);
}
