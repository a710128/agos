//! Model driver, projection, fingerprint, and cancellation invariant tests.

use agos_domain::{
    ContentBlock, DeterministicIdGenerator, IdGenerator, ItemType, JsonValue, Message,
    MessageSource, Provenance, Timestamp,
};
use agos_model::*;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

fn generator() -> DeterministicIdGenerator {
    DeterministicIdGenerator::new(1_700_000_000_000)
}

fn message(
    g: &DeterministicIdGenerator,
    source: MessageSource,
    item_type: Option<ItemType>,
    text: &str,
    provenance: Provenance,
) -> Message {
    Message::from_parts(
        g.next_message_id(),
        g.next_thread_id(),
        source,
        item_type,
        vec![ContentBlock::text(text, provenance)],
        true,
        "dedup",
        None,
        Timestamp::from_unix_millis(7),
    )
}

fn special_message(
    g: &DeterministicIdGenerator,
    source: MessageSource,
    provenance: Provenance,
    payload: SpecialPayload,
) -> Message {
    let block = SpecialBlock::new(payload, provenance).expect("valid special block");
    Message::from_parts(
        g.next_message_id(),
        g.next_thread_id(),
        source,
        Some(ItemType::Synthetic),
        vec![ContentBlock::special(block)],
        false,
        "special",
        None,
        Timestamp::from_unix_millis(7),
    )
}

fn tool_unavailable_message(g: &DeterministicIdGenerator) -> Message {
    special_message(
        g,
        MessageSource::System,
        Provenance::System,
        SpecialPayload::ToolUnavailable(ToolUnavailablePayload {
            status: ToolUnavailableStatus::Unavailable,
            message: TOOL_UNAVAILABLE_MESSAGE.to_owned(),
            tools: vec!["missing_tool".to_owned()],
        }),
    )
}

fn memory_context_message(g: &DeterministicIdGenerator, body: &str) -> Message {
    special_message(
        g,
        MessageSource::Memory,
        Provenance::Memory,
        SpecialPayload::MemoryContext(MemoryContextPayload {
            body: body.to_owned(),
        }),
    )
}

fn error_context_message(g: &DeterministicIdGenerator) -> Message {
    special_message(
        g,
        MessageSource::System,
        Provenance::System,
        SpecialPayload::ErrorContext(ErrorContextPayload {
            agos_code: None,
            message: "boom".to_owned(),
            retryable: false,
        }),
    )
}

fn assert_no_identity_keys(value: &Value) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                assert!(
                    !matches!(
                        key.as_str(),
                        "id" | "thread_id" | "created_at" | "message_id" | "call_id"
                    ),
                    "identity field leaked into normalized JSON: {key}"
                );
                assert_no_identity_keys(value);
            }
        }
        Value::Array(values) => values.iter().for_each(assert_no_identity_keys),
        _ => {}
    }
}

#[test]
fn inv_mod_1_projection_is_deterministic_and_roles_are_explicit() {
    // INV-MOD-1: identical canonical history, registry, and options produce
    // byte-identical ModelInput projections and fingerprints.
    let g = generator();
    let client_provenance = Provenance::Client {
        client_id: "cli".to_owned(),
    };
    let user = message(
        &g,
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        Some(ItemType::User),
        "hello",
        client_provenance.clone(),
    );
    let model = message(
        &g,
        MessageSource::Model,
        None,
        "world",
        Provenance::Model {
            driver: "mock".to_owned(),
            model: "script".to_owned(),
        },
    );
    let synthetic = message(
        &g,
        MessageSource::System,
        Some(ItemType::Synthetic),
        "notice",
        Provenance::System,
    );
    let system_note = message(
        &g,
        MessageSource::System,
        None,
        "system",
        Provenance::System,
    );
    let tool = message(
        &g,
        MessageSource::Tool {
            name: "fake_echo".to_owned(),
        },
        None,
        "tool result",
        Provenance::Tool {
            name: "fake_echo".to_owned(),
        },
    );

    assert_eq!(
        projected_role(&user.source, user.item_type),
        ProjectedRole::User
    );
    assert_eq!(
        projected_role(&model.source, model.item_type),
        ProjectedRole::Assistant
    );
    assert_eq!(
        projected_role(&synthetic.source, synthetic.item_type),
        ProjectedRole::User
    );
    assert_eq!(
        projected_role(&system_note.source, system_note.item_type),
        ProjectedRole::System
    );
    assert_eq!(
        projected_role(&tool.source, tool.item_type),
        ProjectedRole::User
    );
    assert_eq!(ProjectedRole::Assistant.as_str(), "assistant");

    let unavailable = tool_unavailable_message(&g);
    let memory = memory_context_message(&g, "ctx");
    let messages = vec![
        user,
        model,
        synthetic,
        system_note,
        tool,
        unavailable,
        memory,
    ];
    let tools = vec![
        ToolDefinition::new("lookup", json!({"type": "object"}))
            .with_description("Look up a value"),
        ToolDefinition::new("echo", json!({"type": "object"})),
    ];
    let options = ModelOptions::new().with("temperature", 0);
    let first = assemble_full_input(messages.clone(), tools.clone(), options.clone());
    let second = assemble_full_input(messages, tools, options);
    assert_eq!(first.messages(), second.messages());
    assert_eq!(first.normalized_json(), second.normalized_json());
    assert_eq!(
        serde_json::to_string(&first.normalized_json()).expect("serialize"),
        serde_json::to_string(&second.normalized_json()).expect("serialize")
    );
    assert_eq!(first.fingerprint(), second.fingerprint());
    assert_eq!(fingerprint(&first), first.fingerprint());
    assert_eq!(normalized_json(&first), first.normalized_json());
    assert_eq!(first.fingerprint().len(), 16);
    assert_eq!(
        first.tool_names(),
        vec!["lookup".to_owned(), "echo".to_owned()]
    );
    assert_eq!(
        first.message_texts(),
        vec![
            "hello".to_owned(),
            "world".to_owned(),
            "notice".to_owned(),
            "system".to_owned(),
            "tool result".to_owned(),
            String::new(),
            String::new(),
        ]
    );

    let normalized = first.normalized_json();
    assert_no_identity_keys(&normalized);
    assert_eq!(normalized["messages"][0]["role"], json!("user"));
    assert_eq!(normalized["messages"][1]["role"], json!("assistant"));
    assert_eq!(normalized["messages"][2]["role"], json!("user"));
    assert_eq!(normalized["messages"][3]["role"], json!("system"));
    assert_eq!(normalized["messages"][0]["item_type"], json!("user"));
    assert_eq!(normalized["messages"][5]["role"], json!("user"));
    assert_eq!(
        normalized["messages"][5]["content"][0]["type"],
        json!("special")
    );
    assert_eq!(
        normalized["messages"][5]["content"][0]["kind"],
        json!("ToolUnavailable")
    );
    assert_eq!(
        normalized["messages"][6]["content"][0]["kind"],
        json!("MemoryContext")
    );
    assert_eq!(
        normalized["messages"][6]["content"][0]["marker"],
        json!("<agos_memory_context>")
    );
    assert_eq!(
        normalized["messages"][6]["content"][0]["payload"],
        json!({"body": "ctx"})
    );
    assert_eq!(normalized["options"], json!({"temperature": 0}));
    let provenance_preserved = first.messages()[0].content[0].provenance();
    assert_eq!(
        provenance_preserved,
        &Provenance::Client {
            client_id: "cli".to_owned()
        }
    );
}

#[test]
fn inv_mod_3_normalization_ignores_ids_threads_and_timestamps() {
    // INV-MOD-3: normalized JSON and fingerprint are independent of message
    // IDs, thread IDs, timestamps, and tool-call IDs.
    let g = generator();
    let call_id_a = g.next_tool_call_id();
    let call_id_b = g.next_tool_call_id();
    let first = Message::from_parts(
        g.next_message_id(),
        g.next_thread_id(),
        MessageSource::User,
        Some(ItemType::User),
        vec![
            ContentBlock::text("hello", Provenance::User),
            ContentBlock::tool_call(
                call_id_a,
                "lookup",
                JsonValue::from("q=x"),
                Provenance::Model {
                    driver: "mock".to_owned(),
                    model: "s".to_owned(),
                },
            ),
        ],
        true,
        "dedup-a",
        Some(JsonValue::from("meta-a")),
        Timestamp::from_unix_millis(1),
    );
    let second = Message::from_parts(
        g.next_message_id(),
        g.next_thread_id(),
        MessageSource::User,
        Some(ItemType::User),
        vec![
            ContentBlock::text("hello", Provenance::User),
            ContentBlock::tool_call(
                call_id_b,
                "lookup",
                JsonValue::from("q=x"),
                Provenance::Model {
                    driver: "mock".to_owned(),
                    model: "s".to_owned(),
                },
            ),
        ],
        false,
        "dedup-b",
        Some(JsonValue::from("meta-b")),
        Timestamp::from_unix_millis(999),
    );
    let first_input = ModelInput::new(vec![first]);
    let second_input = ModelInput::new(vec![second]);
    assert_eq!(
        first_input.normalized_json(),
        second_input.normalized_json()
    );
    assert_eq!(first_input.fingerprint(), second_input.fingerprint());
    assert_no_identity_keys(&first_input.normalized_json());

    let subthread_a = Message::new(
        g.next_message_id(),
        g.next_thread_id(),
        MessageSource::Subthread {
            thread_id: g.next_thread_id(),
        },
        vec![ContentBlock::text(
            "result",
            Provenance::Subthread {
                thread_id: g.next_thread_id(),
            },
        )],
        true,
        "",
        Timestamp::from_unix_millis(1),
    );
    let subthread_b = Message::new(
        g.next_message_id(),
        g.next_thread_id(),
        MessageSource::Subthread {
            thread_id: g.next_thread_id(),
        },
        vec![ContentBlock::text(
            "result",
            Provenance::Subthread {
                thread_id: g.next_thread_id(),
            },
        )],
        true,
        "",
        Timestamp::from_unix_millis(2),
    );
    assert_eq!(
        ModelInput::new(vec![subthread_a]).fingerprint(),
        ModelInput::new(vec![subthread_b]).fingerprint()
    );

    let changed = assemble_full_input(
        vec![message(
            &g,
            MessageSource::User,
            Some(ItemType::User),
            "different",
            Provenance::User,
        )],
        vec![],
        ModelOptions::new(),
    );
    let base = assemble_full_input(
        vec![message(
            &g,
            MessageSource::User,
            Some(ItemType::User),
            "hello",
            Provenance::User,
        )],
        vec![],
        ModelOptions::new(),
    );
    assert_ne!(base.fingerprint(), changed.fingerprint());

    let with_tool = base
        .clone()
        .with_tools(vec![ToolDefinition::new("lookup", json!({}))]);
    assert_ne!(base.fingerprint(), with_tool.fingerprint());
    let with_options = base
        .clone()
        .with_options(ModelOptions::new().with("temperature", 1));
    assert_ne!(base.fingerprint(), with_options.fingerprint());
    let mut with_special_messages = base.messages().to_vec();
    with_special_messages.push(error_context_message(&g));
    let with_special = base.clone().with_messages(with_special_messages);
    assert_ne!(base.fingerprint(), with_special.fingerprint());
    let with_system = base.clone().with_system_section(SystemSection::new(
        Provenance::Memory,
        "<agos_memory_usage>",
        "static usage",
    ));
    assert_ne!(base.fingerprint(), with_system.fingerprint());

    let bytes_a = serde_json::to_string(&base.normalized_json()).expect("serialize");
    let bytes_b = serde_json::to_string(&base.normalized_json()).expect("serialize");
    assert_eq!(bytes_a, bytes_b);
}

#[test]
fn inv_mod_1_inv_mod_3_system_sections_are_deterministic_ordered_and_id_independent() {
    // INV-MOD-1 / INV-MOD-3: static system sections are part of normalized
    // JSON and fingerprints; same order/content yields byte-identical output
    // independent of IDs/timestamps, and section order or content changes it.
    let g = generator();
    let user_a = message(
        &g,
        MessageSource::User,
        Some(ItemType::User),
        "hello",
        Provenance::User,
    );
    let user_b = Message::from_parts(
        g.next_message_id(),
        g.next_thread_id(),
        MessageSource::User,
        Some(ItemType::User),
        vec![ContentBlock::text("hello", Provenance::User)],
        true,
        "other-dedup",
        None,
        Timestamp::from_unix_millis(999),
    );
    let sections = vec![
        SystemSection::new(Provenance::Memory, "<agos_memory_usage>", "usage rules"),
        SystemSection::new(Provenance::System, "second", "second rules"),
    ];
    let first = ModelInput::new(vec![user_a]).with_system_sections(sections.clone());
    let second = ModelInput::new(vec![user_b]).with_system_sections(sections.clone());
    assert_eq!(first.normalized_json(), second.normalized_json());
    assert_eq!(first.fingerprint(), second.fingerprint());
    let normalized = first.normalized_json();
    assert_eq!(
        normalized["system_sections"][0]["marker"],
        json!("<agos_memory_usage>")
    );
    assert_eq!(
        normalized["system_sections"][0]["provenance"]["kind"],
        json!("memory")
    );
    assert_eq!(
        normalized["system_sections"][1]["content"],
        json!("second rules")
    );
    assert_no_identity_keys(&normalized);

    let reversed = ModelInput::new(second.messages().to_vec())
        .with_system_sections(vec![sections[1].clone(), sections[0].clone()]);
    assert_ne!(first.fingerprint(), reversed.fingerprint());

    let changed = ModelInput::new(first.messages().to_vec()).with_system_sections(vec![
        SystemSection::new(Provenance::Memory, "<agos_memory_usage>", "changed"),
        sections[1].clone(),
    ]);
    assert_ne!(first.fingerprint(), changed.fingerprint());

    // Marked block rendering is deterministic and uses exact marker wrapping.
    assert_eq!(
        render_marked_block("<agos_memory_usage>", "rules"),
        "<agos_memory_usage>\nrules\n</agos_memory_usage>"
    );
    assert_eq!(
        render_marked_block(
            "<agos_memory_usage>",
            "<agos_memory_usage>x</agos_memory_usage>"
        ),
        "<agos_memory_usage>x</agos_memory_usage>"
    );
    assert_eq!(render_marked_block("<agos_memory_usage>", ""), "");
}

#[test]
fn mock_expectation_observes_static_system_sections() {
    // INV-MOD-1: Mock request matching sees static system sections through
    // normalized JSON and fingerprinting so drivers/tests can assert them.
    let script = MockScript::from_json_str(
        r#"{"steps":[{"expect":{"subset":{"system_sections":[{"provenance":{"kind":"memory"},"marker":"<agos_memory_usage>","content":"rules"}]}},"text_chunks":["ok"],"finish_reason":"stop"}]}"#,
    )
    .expect("script");
    let driver = MockDriver::new(script);
    let g = generator();
    let input = ModelInput::new(vec![message(
        &g,
        MessageSource::User,
        Some(ItemType::User),
        "hello",
        Provenance::User,
    )])
    .with_system_section(SystemSection::new(
        Provenance::Memory,
        "<agos_memory_usage>",
        "rules",
    ));
    let mut stream = driver
        .stream(input)
        .expect("system section expectation matches");
    let mut text = String::new();
    while let Some(event) = stream.next_event() {
        if let ModelEvent::TextDelta { delta } = event {
            text.push_str(&delta);
        }
    }
    assert_eq!(text, "ok");
}

#[test]
fn inv_mod_4_mock_stream_stops_on_cancel_and_drops_late_events() {
    // INV-MOD-4 (driver side): cancellation stops the Mock stream promptly and
    // late events after cancellation are discarded.
    let g = generator();
    let input = ModelInput::new(vec![message(
        &g,
        MessageSource::User,
        Some(ItemType::User),
        "hello",
        Provenance::User,
    )]);
    let token = input.cancellation().clone();
    let script = MockScript::new(vec![MockStep::new(MockOutcome::response(
        ["a", "b", "c"],
        FinishReason::Stop,
    ))]);
    let driver = MockDriver::new(script);
    let mut stream = driver.stream(input.clone()).expect("stream");
    assert_eq!(
        stream.next_event(),
        Some(ModelEvent::TextDelta {
            delta: "a".to_owned()
        })
    );
    token.cancel();
    let cancelled = stream.next_event().expect("cancel event");
    assert!(matches!(
        cancelled,
        ModelEvent::Error(ref error) if error.kind == ModelErrorKind::Cancelled
    ));
    assert!(stream.next_event().is_none());

    let already_cancelled =
        ModelInput::new(input.messages().to_vec()).with_cancellation(token.clone());
    let driver = MockDriver::new(MockScript::new(vec![MockStep::new(MockOutcome::response(
        ["late"],
        FinishReason::Stop,
    ))]));
    let mut stream = driver.stream(already_cancelled).expect("stream");
    let first = stream.next_event().expect("event");
    assert!(matches!(
        first,
        ModelEvent::Error(ref error) if error.kind == ModelErrorKind::Cancelled
    ));
    assert!(stream.next_event().is_none());
    assert_eq!(driver.consumed_steps(), 0);

    let slow_token_input = ModelInput::new(input.messages().to_vec());
    let slow_token = slow_token_input.cancellation().clone();
    let slow_driver = MockDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::response(["late"], FinishReason::Stop)).with_delay_ms(1500),
    ]));
    let mut slow_stream = slow_driver.stream(slow_token_input).expect("stream");
    let canceller = slow_token.clone();
    let handle = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(10));
        canceller.cancel();
    });
    let started = Instant::now();
    let event = slow_stream.next_event().expect("event");
    let elapsed = started.elapsed();
    handle.join().expect("join canceller");
    assert!(matches!(
        event,
        ModelEvent::Error(ref error) if error.kind == ModelErrorKind::Cancelled
    ));
    assert!(elapsed < Duration::from_millis(750), "elapsed: {elapsed:?}");
    assert!(slow_stream.next_event().is_none());
}

#[test]
fn mock_scripts_cover_turns_tools_and_error_classification() {
    let g = generator();
    let input = ModelInput::new(vec![message(
        &g,
        MessageSource::User,
        Some(ItemType::User),
        "hello",
        Provenance::User,
    )]);
    let script = MockScript::new(vec![
        MockStep::new(
            MockOutcome::response(["hi"], FinishReason::Stop)
                .with_reasoning_deltas(["think"])
                .with_usage(json!({"input_tokens": 3})),
        )
        .with_expect(RequestExpectation::subset(
            json!({"messages": [{"content": [{"text": "hello"}]}]}),
        )),
        MockStep::new(
            MockOutcome::response(Vec::<String>::new(), FinishReason::ToolCalls)
                .with_tool_call_deltas(vec![
                    ToolCallDelta::new(0, "{\"x\":")
                        .with_call_id("provider-call")
                        .with_name("lookup"),
                    ToolCallDelta::new(0, "1}"),
                ]),
        ),
        MockStep::new(
            MockOutcome::error("rate_limited", "try later", true)
                .with_retry_after_ms(250)
                .with_http_status(429)
                .with_provider_code("rate_limit")
                .with_timeout(false),
        ),
    ])
    .with_name("script-1");
    let json = script.to_json_string().expect("serialize");
    assert_eq!(MockScript::from_json_str(&json).expect("parse"), script);
    let driver = MockDriver::new(script);
    assert_eq!(driver.driver_name(), "mock");
    assert_eq!(driver.model_name(), "script-1");
    assert_eq!(driver.remaining_steps(), 3);

    let mut stream = driver.stream(input.clone()).expect("stream 1");
    assert_eq!(
        stream.next_event(),
        Some(ModelEvent::ReasoningDelta {
            delta: "think".to_owned()
        })
    );
    assert_eq!(
        stream.next_event(),
        Some(ModelEvent::TextDelta {
            delta: "hi".to_owned()
        })
    );
    let completed = stream.next_event().expect("completed");
    assert!(matches!(
        completed,
        ModelEvent::Completed { finish_reason: FinishReason::Stop, usage: Some(ref usage) }
            if usage == &json!({"input_tokens": 3})
    ));
    assert!(stream.next_event().is_none());

    let mut stream = driver.stream(input.clone()).expect("stream 2");
    assert!(matches!(
        stream.next_event(),
        Some(ModelEvent::ToolCallDelta(ref delta))
            if delta.index == 0 && delta.name.as_deref() == Some("lookup")
    ));
    assert!(matches!(
        stream.next_event(),
        Some(ModelEvent::ToolCallDelta(ref delta))
            if delta.arguments_delta == "1}"
    ));
    assert!(matches!(
        stream.next_event(),
        Some(ModelEvent::Completed {
            finish_reason: FinishReason::ToolCalls,
            ..
        })
    ));

    let mut stream = driver.stream(input).expect("stream 3");
    let error_event = stream.next_event().expect("error event");
    let ModelEvent::Error(error) = error_event else {
        panic!("expected error event");
    };
    assert_eq!(error.kind, ModelErrorKind::Failed);
    assert_eq!(error.message, "try later");
    assert!(error.retryable);
    assert_eq!(error.agos_code.as_deref(), Some("rate_limited"));
    assert_eq!(error.retry_after_ms, Some(250));
    assert_eq!(error.http_status, Some(429));
    assert_eq!(error.provider_code.as_deref(), Some("rate_limit"));
    assert!(!error.is_timeout());
    assert!(driver.remaining_steps() == 0);
    assert_eq!(driver.consumed_steps(), 3);

    let unnamed = MockDriver::new(MockScript::new(vec![]));
    assert_eq!(unnamed.model_name(), "mock");
    assert_eq!(unnamed.driver_name(), MOCK_DRIVER_NAME);

    let timeout_error = MockOutcome::error("timed_out", "slow", true).with_timeout(true);
    let timeout_driver = MockDriver::new(MockScript::new(vec![MockStep::new(timeout_error)]));
    let mut stream = timeout_driver
        .stream(ModelInput::new(vec![]))
        .expect("stream");
    let ModelEvent::Error(error) = stream.next_event().expect("error") else {
        panic!("expected error");
    };
    assert!(error.timeout);
    assert!(error.is_timeout());

    let driver = MockDriver::new(MockScript::new(vec![MockStep::new(MockOutcome::response(
        ["ok"],
        FinishReason::Stop,
    ))]));
    assert!(driver.stream(ModelInput::new(vec![])).is_ok());
    let exhausted = driver
        .stream(ModelInput::new(vec![]))
        .err()
        .expect("exhaustion fails");
    assert_eq!(exhausted.kind, ModelErrorKind::Driver);

    let mismatch_driver = MockDriver::new(MockScript::new(vec![
        MockStep::new(MockOutcome::response(["ok"], FinishReason::Stop)).with_expect(
            RequestExpectation::subset(json!({"messages": [{"role": "user"}]})),
        ),
    ]));
    let mismatch = mismatch_driver
        .stream(ModelInput::new(vec![]))
        .err()
        .expect("mismatch fails");
    assert_eq!(mismatch.kind, ModelErrorKind::Driver);
}

#[test]
fn mock_script_rejects_unknown_fields_and_invalid_error_combinations() {
    assert!(
        MockScript::from_json_str(
            r#"{"steps":[{"text_chunks":[],"finish_reason":"stop","extra":1}]}"#
        )
        .is_err()
    );
    assert!(
        MockScript::from_json_str(r#"{"steps":[{"text_chunks":[],"finish_reason":"end_turn"}]}"#)
            .is_err()
    );
    assert!(
        MockScript::from_json_str(
            r#"{"steps":[{"text_chunks":[],"finish_reason":"stop","error":{"message":"x"}}]}"#
        )
        .is_err()
    );
    let parsed =
        MockScript::from_json_str(r#"{"steps":[{"error":{"message":"boom","retryable":false}}]}"#)
            .expect("minimal error step");
    assert_eq!(
        parsed.steps[0].outcome,
        MockOutcome::Error {
            kind: ModelErrorKind::Failed,
            agos_code: None,
            message: "boom".to_owned(),
            retryable: false,
            retry_after_ms: None,
            http_status: None,
            provider_code: None,
            timeout: false,
        }
    );
}
