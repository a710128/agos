//! Integration tests for the ModelDriver boundary and deterministic Mock driver.
//!
//! Spec: docs/architecture/models.md

use agos_domain::{
    ContentBlock, FinishReason, Message, MessageId, MessageSource, Provenance, ThreadId, Timestamp,
};
use agos_model::{
    CancellationToken, MOCK_DRIVER_NAME, MockDriver, MockOutcome, MockScript, MockStep,
    ModelDriver, ModelErrorKind, ModelEvent, ModelOptions, ModelRequest, ModelStream,
    RequestExpectation, ToolCallDelta, ToolDefinition,
};
use serde_json::{Value, json};

const THREAD_ID: &str = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b";
const MESSAGE_IDS: [&str; 4] = [
    "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
    "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
    "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
    "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f",
];

fn user_message(index: usize, text: &str) -> Message {
    Message::new(
        MessageId::parse(MESSAGE_IDS[index]).expect("valid message id"),
        ThreadId::parse(THREAD_ID).expect("valid thread id"),
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        vec![ContentBlock::text(
            text,
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )],
        true,
        format!("dedup-{index}"),
        Timestamp::from_unix_millis(1_700_000_000_000 + index as u64),
    )
}

fn request_with_texts(texts: &[&str]) -> ModelRequest {
    ModelRequest::new(
        texts
            .iter()
            .enumerate()
            .map(|(index, text)| user_message(index, text))
            .collect(),
    )
}

fn collect(stream: &mut dyn ModelStream) -> Vec<ModelEvent> {
    let mut events = Vec::new();
    while let Some(event) = stream.next_event() {
        events.push(event);
    }
    events
}

fn response_step(text_chunks: &[&str], finish_reason: FinishReason) -> MockStep {
    MockStep::new(MockOutcome::response(
        text_chunks.iter().map(|chunk| (*chunk).to_owned()),
        finish_reason,
    ))
}

fn expect_texts(texts: &[&str]) -> RequestExpectation {
    RequestExpectation::subset(json!({
        "messages": texts
            .iter()
            .map(|text| json!({
                "content": [{"type": "text", "text": text}],
            }))
            .collect::<Vec<_>>(),
    }))
}

#[test]
fn inv_model_2_driver_matches_canonical_request_projection_without_wire_types() {
    // INV-MODEL-2: model protocol conversion happens inside the ModelDriver
    // layer; the boundary request carries canonical Agos content blocks and
    // Mock subset matching uses the deterministic normalized request projection.
    let options = ModelOptions::new().with("temperature", 0);
    let request = request_with_texts(&["hello", "world"])
        .with_tools(vec![
            ToolDefinition::new("lookup", json!({"type": "object"}))
                .with_description("Look up a value"),
            ToolDefinition::new("echo", json!({"type": "object"})),
        ])
        .with_options(options);

    let expect = RequestExpectation::subset(json!({
        "messages": [
            {
                "source": {"kind": "client", "client_id": "cli"},
                "content": [{
                    "type": "text",
                    "text": "hello",
                    "provenance": {"kind": "client", "client_id": "cli"},
                }],
            },
            {
                "source": {"kind": "client", "client_id": "cli"},
                "content": [{
                    "type": "text",
                    "text": "world",
                    "provenance": {"kind": "client", "client_id": "cli"},
                }],
            },
        ],
        "tools": [
            {
                "name": "lookup",
                "description": "Look up a value",
                "parameters": {"type": "object"},
            },
            {
                "name": "echo",
                "parameters": {"type": "object"},
            },
        ],
        "options": {"temperature": 0},
    }));
    let script = MockScript::new(vec![
        response_step(&[], FinishReason::Stop).with_expect(expect),
    ]);
    let driver = MockDriver::new(script);

    let mut stream = driver.stream(request.clone()).expect("expectation matches");
    assert_eq!(
        collect(stream.as_mut()),
        vec![ModelEvent::Completed {
            finish_reason: FinishReason::Stop,
            usage: None,
        }]
    );
    assert_eq!(driver.consumed_steps(), 1);
    assert_eq!(driver.remaining_steps(), 0);
    // Canonical provenance remains intact on the boundary type.
    assert_eq!(
        request.messages()[0].content()[0].provenance(),
        &Provenance::Client {
            client_id: "cli".to_owned()
        }
    );
}

#[test]
fn text_chunks_usage_and_completion_are_yielded_in_order() {
    let usage = json!({
        "input_tokens": 12,
        "output_tokens": 3,
        "nested": {"cache_read": 1}
    });
    let script = MockScript::new(vec![MockStep::new(
        MockOutcome::response(["hel", "lo"], FinishReason::Stop).with_usage(usage.clone()),
    )]);
    let driver = MockDriver::new(script);
    assert_eq!(driver.driver_name(), MOCK_DRIVER_NAME);

    let mut stream = driver
        .stream(request_with_texts(&["say hello"]))
        .expect("stream starts");
    let events = collect(stream.as_mut());
    assert_eq!(
        events,
        vec![
            ModelEvent::TextDelta {
                delta: "hel".to_owned()
            },
            ModelEvent::TextDelta {
                delta: "lo".to_owned()
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: Some(usage),
            },
        ]
    );
    assert!(!events[0].is_terminal());
    assert!(!events[1].is_terminal());
    assert!(events[2].is_terminal());
    assert_eq!(stream.next_event(), None);
    assert_eq!(stream.next_event(), None);
}

#[test]
fn reasoning_text_and_tool_call_deltas_keep_deterministic_order() {
    let script = MockScript::new(vec![MockStep::new(MockOutcome::Response {
        text_chunks: vec!["an".to_owned(), "swer".to_owned()],
        reasoning_deltas: vec!["think".to_owned()],
        tool_call_deltas: vec![
            ToolCallDelta::new(0, "{")
                .with_call_id("call_1")
                .with_name("echo"),
            ToolCallDelta::new(0, "}"),
        ],
        finish_reason: FinishReason::ToolCalls,
        usage: None,
    })]);
    let driver = MockDriver::new(script);
    let mut stream = driver
        .stream(request_with_texts(&["use a tool"]))
        .expect("stream starts");
    let events = collect(stream.as_mut());
    assert_eq!(
        events,
        vec![
            ModelEvent::ReasoningDelta {
                delta: "think".to_owned()
            },
            ModelEvent::TextDelta {
                delta: "an".to_owned()
            },
            ModelEvent::TextDelta {
                delta: "swer".to_owned()
            },
            ModelEvent::ToolCallDelta(ToolCallDelta {
                index: 0,
                call_id: Some("call_1".to_owned()),
                name: Some("echo".to_owned()),
                arguments_delta: "{".to_owned(),
            }),
            ModelEvent::ToolCallDelta(ToolCallDelta {
                index: 0,
                call_id: None,
                name: None,
                arguments_delta: "}".to_owned(),
            }),
            ModelEvent::Completed {
                finish_reason: FinishReason::ToolCalls,
                usage: None,
            },
        ]
    );
}

#[test]
fn script_json_accepts_optional_reasoning_and_tool_call_deltas() {
    let script = MockScript::from_json_str(
        r#"{
            "steps": [{
                "text_chunks": ["answer"],
                "finish_reason": "tool_calls",
                "reasoning_deltas": ["think"],
                "tool_call_deltas": [
                    {"index": 0, "call_id": "call_1", "name": "echo", "arguments_delta": "{}"}
                ]
            }]
        }"#,
    )
    .expect("optional delta fields parse");
    let driver = MockDriver::new(script);
    let mut stream = driver
        .stream(request_with_texts(&["use a tool"]))
        .expect("stream starts");
    assert_eq!(
        collect(stream.as_mut()),
        vec![
            ModelEvent::ReasoningDelta {
                delta: "think".to_owned()
            },
            ModelEvent::TextDelta {
                delta: "answer".to_owned()
            },
            ModelEvent::ToolCallDelta(ToolCallDelta {
                index: 0,
                call_id: Some("call_1".to_owned()),
                name: Some("echo".to_owned()),
                arguments_delta: "{}".to_owned(),
            }),
            ModelEvent::Completed {
                finish_reason: FinishReason::ToolCalls,
                usage: None,
            },
        ]
    );
}

#[test]
fn script_json_defaults_omitted_arguments_delta_to_empty_string() {
    let script = MockScript::from_json_str(
        r#"{
            "steps": [{
                "text_chunks": [],
                "finish_reason": "tool_calls",
                "tool_call_deltas": [{"index": 0, "name": "echo"}]
            }]
        }"#,
    )
    .expect("arguments_delta is optional");
    let driver = MockDriver::new(script);
    let mut stream = driver
        .stream(request_with_texts(&["use a tool"]))
        .expect("stream starts");
    assert_eq!(
        collect(stream.as_mut()),
        vec![
            ModelEvent::ToolCallDelta(ToolCallDelta {
                index: 0,
                call_id: None,
                name: Some("echo".to_owned()),
                arguments_delta: String::new(),
            }),
            ModelEvent::Completed {
                finish_reason: FinishReason::ToolCalls,
                usage: None,
            },
        ]
    );
}

#[test]
fn inv_model_4_all_six_finish_reasons_are_normalized_and_unknown_provider_values_are_rejected() {
    // INV-MODEL-4: normalized finish reason is the shared closed six-variant
    // enum; raw provider strings never flow through as arbitrary wire values.
    let variants = [
        ("stop", FinishReason::Stop),
        ("length", FinishReason::Length),
        ("tool_calls", FinishReason::ToolCalls),
        ("content_filter", FinishReason::ContentFilter),
        ("error", FinishReason::Error),
        ("unknown", FinishReason::Unknown),
    ];
    for (wire, expected) in variants {
        assert_eq!(expected.as_str(), wire);
        let script_json =
            format!(r#"{{"steps":[{{"text_chunks":["x"],"finish_reason":"{wire}"}}]}}"#);
        let driver = MockDriver::from_json_str(&script_json).expect("closed finish reason parses");
        let mut stream = driver
            .stream(request_with_texts(&["finish"]))
            .expect("stream starts");
        assert_eq!(
            collect(stream.as_mut()),
            vec![
                ModelEvent::TextDelta {
                    delta: "x".to_owned()
                },
                ModelEvent::Completed {
                    finish_reason: expected,
                    usage: None,
                },
            ]
        );
    }

    for raw in ["end_turn", "stop_sequence", "max_tokens", "vendor_specific"] {
        let script_json =
            format!(r#"{{"steps":[{{"text_chunks":["x"],"finish_reason":"{raw}"}}]}}"#);
        let error = MockScript::from_json_str(&script_json)
            .expect_err("unrecognized provider finish reason must not leak into the boundary");
        assert!(error.to_string().contains(raw), "{error}");
    }
}

#[test]
fn request_mismatch_is_a_hard_error_and_keeps_the_current_step() {
    let script = MockScript::new(vec![
        response_step(&["matched"], FinishReason::Stop).with_expect(expect_texts(&["expected"])),
    ]);
    let driver = MockDriver::new(script);

    let error = driver
        .stream(request_with_texts(&["actual"]))
        .err()
        .expect("mismatch is a hard error");
    assert_eq!(error.kind(), ModelErrorKind::Driver);
    assert!(error.message().contains("step 0"), "{}", error.message());
    assert!(
        error.message().contains("subset mismatch"),
        "{}",
        error.message()
    );
    assert!(error.message().contains("expected"), "{}", error.message());
    assert!(error.message().contains("actual"), "{}", error.message());
    assert_eq!(driver.consumed_steps(), 0);
    assert_eq!(driver.remaining_steps(), 1);

    let mut stream = driver
        .stream(request_with_texts(&["expected"]))
        .expect("corrected request matches the same step");
    assert_eq!(
        collect(stream.as_mut()),
        vec![
            ModelEvent::TextDelta {
                delta: "matched".to_owned()
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]
    );
    assert_eq!(driver.consumed_steps(), 1);
}

#[test]
fn expectation_mismatch_for_tools_options_arrays_and_scalars_is_hard_error() {
    let base = request_with_texts(&["hello"])
        .with_tools(vec![ToolDefinition::new("echo", json!({"type": "object"}))])
        .with_options(ModelOptions::new().with("temperature", 0));
    let cases = [
        (
            RequestExpectation::subset(json!({"tools": [{"name": "missing"}]})),
            "subset mismatch",
        ),
        (
            RequestExpectation::subset(json!({"options": {"temperature": 1}})),
            "subset mismatch",
        ),
        (
            RequestExpectation::subset(json!({"options": {"missing": true}})),
            "subset mismatch",
        ),
        (
            RequestExpectation::subset(json!({"messages": []})),
            "subset mismatch",
        ),
        (
            RequestExpectation::subset(
                json!({"messages": [{"content": [{"text": "hello"}]}, {"content": []}]}),
            ),
            "subset mismatch",
        ),
        (
            RequestExpectation::fingerprint("deadbeef"),
            "fingerprint mismatch",
        ),
    ];
    for (expect, needle) in cases {
        let script = MockScript::new(vec![
            response_step(&["unused"], FinishReason::Stop).with_expect(expect),
        ]);
        let driver = MockDriver::new(script);
        let error = driver
            .stream(base.clone())
            .err()
            .expect("expectation mismatch is an error");
        assert_eq!(error.kind(), ModelErrorKind::Driver);
        assert!(error.message().contains(needle), "{}", error.message());
    }
}

#[test]
fn subset_matching_is_recursive_with_open_object_keys_and_exact_arrays() {
    let request = request_with_texts(&["hello"])
        .with_tools(vec![
            ToolDefinition::new("lookup", json!({"type": "object"})).with_description("lookup"),
            ToolDefinition::new("echo", json!({"type": "object"})),
        ])
        .with_options(
            ModelOptions::new()
                .with("temperature", 0)
                .with("nested", json!({"a": 1, "b": 2})),
        );

    let matching = MockDriver::new(MockScript::new(vec![
        response_step(&["ok"], FinishReason::Stop).with_expect(RequestExpectation::subset(json!({
            "messages": [{"content": [{"text": "hello"}]}],
            "tools": [{"name": "lookup"}, {"parameters": {"type": "object"}}],
            "options": {"nested": {"a": 1}},
        }))),
    ]));
    let mut stream = matching
        .stream(request.clone())
        .expect("recursive subset matches");
    assert_eq!(
        collect(stream.as_mut()),
        vec![
            ModelEvent::TextDelta {
                delta: "ok".to_owned()
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]
    );

    let mismatches = [
        json!({"messages": [{"content": [{"text": "hello"}]}, {"content": []}]}),
        json!({"messages": [{"content": [{"text": "hello"}, {"text": "extra"}]}]}),
        json!({"tools": [{"name": "lookup"}]}),
        json!({"options": {"nested": {"a": 2}}}),
        json!({"options": {"nested": [1, 2]}}),
    ];
    for expected in mismatches {
        let script = MockScript::new(vec![
            response_step(&["unused"], FinishReason::Stop)
                .with_expect(RequestExpectation::subset(expected.clone())),
        ]);
        let driver = MockDriver::new(script);
        let error = driver
            .stream(request.clone())
            .err()
            .expect("mismatched subset must fail");
        assert_eq!(error.kind(), ModelErrorKind::Driver);
        assert!(
            error.message().contains("subset mismatch"),
            "expected {expected} should not match: {}",
            error.message()
        );
    }

    // Scalar equality at a nested key succeeds even when sibling keys are extra.
    let scalar = MockDriver::new(MockScript::new(vec![
        response_step(&["ok"], FinishReason::Stop).with_expect(RequestExpectation::subset(json!({
            "options": {"nested": {"a": 1, "b": 2}},
        }))),
    ]));
    let mut stream = scalar.stream(request).expect("scalar subset matches");
    assert_eq!(collect(stream.as_mut()).len(), 2);
}

#[test]
fn fingerprint_expectation_matches_exact_request_fingerprint() {
    let request = request_with_texts(&["hello"]);
    let fingerprint = request.fingerprint();

    // INV-MODEL-2: the fingerprint ignores ephemeral message fields and keeps
    // covering the canonical model-relevant projection.
    let same_projection = ModelRequest::new(vec![user_message(1, "hello")]);
    assert_eq!(fingerprint, same_projection.fingerprint());

    let driver = MockDriver::new(MockScript::new(vec![
        response_step(&["ok"], FinishReason::Stop)
            .with_expect(RequestExpectation::fingerprint(fingerprint)),
    ]));
    let mut stream = driver
        .stream(request.clone())
        .expect("fingerprint expectation matches");
    assert_eq!(collect(stream.as_mut()).len(), 2);
    assert_eq!(driver.consumed_steps(), 1);

    let wrong = MockDriver::new(MockScript::new(vec![
        response_step(&["unused"], FinishReason::Stop)
            .with_expect(RequestExpectation::fingerprint("deadbeef")),
    ]));
    let error = wrong
        .stream(request)
        .err()
        .expect("fingerprint mismatch is an error");
    assert_eq!(error.kind(), ModelErrorKind::Driver);
    assert!(
        error.message().contains("fingerprint mismatch"),
        "{}",
        error.message()
    );
    assert_eq!(wrong.consumed_steps(), 0);
}

#[test]
fn script_exhaustion_is_a_hard_error_with_no_silent_default() {
    let script = MockScript::new(vec![response_step(&["only response"], FinishReason::Stop)]);
    let driver = MockDriver::new(script);

    let mut stream = driver
        .stream(request_with_texts(&["first"]))
        .expect("first request consumes the step");
    assert_eq!(collect(stream.as_mut()).len(), 2);

    let error = driver
        .stream(request_with_texts(&["second"]))
        .err()
        .expect("exhaustion is a hard error");
    assert_eq!(error.kind(), ModelErrorKind::Driver);
    assert!(error.message().contains("exhausted"), "{}", error.message());
    assert!(error.message().contains("request 1"), "{}", error.message());
    assert_eq!(driver.consumed_steps(), 1);
    assert_eq!(driver.remaining_steps(), 0);

    let empty_driver = MockDriver::new(MockScript::new(Vec::new()));
    let empty_error = empty_driver
        .stream(request_with_texts(&["anything"]))
        .err()
        .expect("empty script exhausts immediately");
    assert_eq!(empty_error.kind(), ModelErrorKind::Driver);
    assert!(
        empty_error.message().contains("request 0"),
        "{}",
        empty_error.message()
    );
}

#[test]
fn error_outcome_is_terminal_and_preserves_agos_code_and_retryable() {
    let script = MockScript::new(vec![
        MockStep::new(MockOutcome::error(
            "model_unavailable",
            "upstream unavailable",
            false,
        )),
        MockStep::new(MockOutcome::error("rate_limited", "rate limited", true)),
        response_step(&["recovered"], FinishReason::Stop),
    ]);
    let driver = MockDriver::new(script);

    let mut first = driver
        .stream(request_with_texts(&["one"]))
        .expect("stream starts");
    let first_events = collect(first.as_mut());
    assert_eq!(first_events.len(), 1);
    match &first_events[0] {
        ModelEvent::Error(error) => {
            assert_eq!(error.kind(), ModelErrorKind::Failed);
            assert_eq!(error.message(), "upstream unavailable");
            assert_eq!(error.agos_code(), Some("model_unavailable"));
            assert_eq!(error.retryable(), Some(false));
            assert_eq!(error.diagnostic(), None);
        }
        other => panic!("expected terminal error event, got {other:?}"),
    }
    assert!(first_events[0].is_terminal());
    assert_eq!(first.next_event(), None);

    let mut second = driver
        .stream(request_with_texts(&["two"]))
        .expect("script continues after error step");
    let second_events = collect(second.as_mut());
    match &second_events[0] {
        ModelEvent::Error(error) => {
            assert_eq!(error.kind(), ModelErrorKind::Failed);
            assert_eq!(error.message(), "rate limited");
            assert_eq!(error.agos_code(), Some("rate_limited"));
            assert_eq!(error.retryable(), Some(true));
            assert_eq!(error.diagnostic(), None);
        }
        other => panic!("expected error event, got {other:?}"),
    }

    let mut third = driver
        .stream(request_with_texts(&["three"]))
        .expect("script continues to next step");
    assert_eq!(
        collect(third.as_mut()),
        vec![
            ModelEvent::TextDelta {
                delta: "recovered".to_owned()
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]
    );
}

#[test]
fn script_json_error_shape_requires_agos_code_message_and_retryable() {
    let script = MockScript::from_json_str(
        r#"{
            "steps": [{
                "error": {
                    "agos_code": "model_unavailable",
                    "message": "boom",
                    "retryable": true
                }
            }]
        }"#,
    )
    .expect("new error shape parses");
    let driver = MockDriver::new(script);
    let mut stream = driver
        .stream(request_with_texts(&["hello"]))
        .expect("stream starts");
    let events = collect(stream.as_mut());
    assert_eq!(events.len(), 1);
    match &events[0] {
        ModelEvent::Error(error) => {
            assert_eq!(error.kind(), ModelErrorKind::Failed);
            assert_eq!(error.message(), "boom");
            assert_eq!(error.agos_code(), Some("model_unavailable"));
            assert_eq!(error.retryable(), Some(true));
            assert_eq!(error.diagnostic(), None);
        }
        other => panic!("expected error event, got {other:?}"),
    }
}

#[test]
fn script_rejects_unknown_fields_missing_fields_mixed_outcomes_and_invalid_expect() {
    let invalid_scripts = [
        // Old wrapped response/kind/text_deltas shapes are no longer accepted.
        r#"{"steps":[{"response":{"text_chunks":[],"finish_reason":"stop"}}]}"#,
        r#"{"steps":[{"kind":"response","text_chunks":[],"finish_reason":"stop"}]}"#,
        r#"{"steps":[{"text_deltas":[],"finish_reason":"stop"}]}"#,
        // Missing required response fields.
        r#"{"steps":[{"finish_reason":"stop"}]}"#,
        r#"{"steps":[{"text_chunks":[]}]}"#,
        // Success and error fields are mutually exclusive.
        r#"{"steps":[{"text_chunks":[],"finish_reason":"stop","error":{"agos_code":"x","message":"y","retryable":false}}]}"#,
        r#"{"steps":[{"usage":{},"error":{"agos_code":"x","message":"y","retryable":false}}]}"#,
        // Error object requires all three fields and rejects unknown fields
        // including the removed diagnostic field.
        r#"{"steps":[{"error":{"message":"y","retryable":false}}]}"#,
        r#"{"steps":[{"error":{"agos_code":"x","retryable":false}}]}"#,
        r#"{"steps":[{"error":{"agos_code":"x","message":"y"}}]}"#,
        r#"{"steps":[{"error":{"agos_code":"x","message":"y","retryable":false,"diagnostic":"d"}}]}"#,
        r#"{"steps":[{"error":"boom"}]}"#,
        // Expect must be exactly one of fingerprint or subset.
        r#"{"steps":[{"expect":{"fingerprint":"x","subset":{}},"text_chunks":[],"finish_reason":"stop"}]}"#,
        r#"{"steps":[{"expect":{},"text_chunks":[],"finish_reason":"stop"}]}"#,
        r#"{"steps":[{"expect":{"message_texts":["x"]},"text_chunks":[],"finish_reason":"stop"}]}"#,
        r#"{"steps":[{"expect":{"subset":{},"tool_names":[]},"text_chunks":[],"finish_reason":"stop"}]}"#,
        r#"{"steps":[{"expect":{"fingerprint":1},"text_chunks":[],"finish_reason":"stop"}]}"#,
        r#"{"steps":[{"expect":null,"text_chunks":[],"finish_reason":"stop"}]}"#,
        // Top-level shape validation.
        r#"{"name":1,"steps":[]}"#,
        r#"{"name":null,"steps":[]}"#,
        r#"{"steps":[],"unexpected":true}"#,
        r#"{"name":"missing-steps"}"#,
        r#"{"steps":[{"text_chunks":[],"finish_reason":"stop","unexpected":true}]}"#,
    ];
    for script in invalid_scripts {
        assert!(
            MockScript::from_json_str(script).is_err(),
            "script must be rejected: {script}"
        );
    }
}

#[test]
fn script_json_accepts_empty_text_chunks_and_emits_completion() {
    let script =
        MockScript::from_json_str(r#"{"steps":[{"text_chunks":[],"finish_reason":"stop"}]}"#)
            .expect("empty text_chunks is valid");
    let driver = MockDriver::new(script);
    let mut stream = driver
        .stream(request_with_texts(&["hello"]))
        .expect("stream starts");
    assert_eq!(
        collect(stream.as_mut()),
        vec![ModelEvent::Completed {
            finish_reason: FinishReason::Stop,
            usage: None,
        }]
    );
}

#[test]
fn cancellation_mid_stream_emits_cancelled_error_and_drops_pending_events() {
    let script = MockScript::new(vec![
        response_step(&["first", "second"], FinishReason::Stop),
        response_step(&["next"], FinishReason::Stop),
    ]);
    let driver = MockDriver::new(script);

    let token = CancellationToken::new();
    let mut stream = driver
        .stream(request_with_texts(&["first request"]).with_cancellation(token.clone()))
        .expect("stream starts");
    assert_eq!(
        stream.next_event(),
        Some(ModelEvent::TextDelta {
            delta: "first".to_owned()
        })
    );

    token.cancel();
    let cancelled = stream
        .next_event()
        .expect("cancellation yields terminal error");
    match cancelled {
        ModelEvent::Error(error) => {
            assert_eq!(error.kind(), ModelErrorKind::Cancelled);
            assert_eq!(error.retryable(), None);
            assert_eq!(error.agos_code(), None);
        }
        other => panic!("expected cancelled error, got {other:?}"),
    }
    assert_eq!(stream.next_event(), None);
    assert_eq!(driver.consumed_steps(), 1);

    let mut next = driver
        .stream(request_with_texts(&["second request"]))
        .expect("next step is still available");
    assert_eq!(
        collect(next.as_mut()),
        vec![
            ModelEvent::TextDelta {
                delta: "next".to_owned()
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]
    );
}

#[test]
fn pre_cancelled_request_yields_cancelled_error_without_consuming_or_asserting_step() {
    let script = MockScript::new(vec![
        response_step(&["delivered"], FinishReason::Stop).with_expect(expect_texts(&["expected"])),
    ]);
    let driver = MockDriver::new(script);

    let token = CancellationToken::new();
    token.cancel();
    let mut stream = driver
        .stream(request_with_texts(&["cancel early"]).with_cancellation(token))
        .expect("stream starts");
    let events = collect(stream.as_mut());
    assert_eq!(events.len(), 1);
    match &events[0] {
        ModelEvent::Error(error) => assert_eq!(error.kind(), ModelErrorKind::Cancelled),
        other => panic!("expected cancelled error, got {other:?}"),
    }
    assert_eq!(driver.consumed_steps(), 0);
    assert_eq!(driver.remaining_steps(), 1);

    let mut next = driver
        .stream(request_with_texts(&["expected"]))
        .expect("step remains available and matches after cancellation");
    assert_eq!(
        collect(next.as_mut()),
        vec![
            ModelEvent::TextDelta {
                delta: "delivered".to_owned()
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]
    );
    assert_eq!(driver.consumed_steps(), 1);
}

#[test]
fn cancellation_after_completion_does_not_rewrite_finished_stream() {
    let script = MockScript::new(vec![response_step(&["done"], FinishReason::Stop)]);
    let driver = MockDriver::new(script);
    let token = CancellationToken::new();
    let mut stream = driver
        .stream(request_with_texts(&["finish"]).with_cancellation(token.clone()))
        .expect("stream starts");
    assert_eq!(
        stream.next_event(),
        Some(ModelEvent::TextDelta {
            delta: "done".to_owned()
        })
    );
    assert_eq!(
        stream.next_event(),
        Some(ModelEvent::Completed {
            finish_reason: FinishReason::Stop,
            usage: None,
        })
    );
    token.cancel();
    assert_eq!(stream.next_event(), None);
}

#[test]
fn fixture_script_loads_serializes_and_replays_deterministically() {
    let fixture = include_str!("fixtures/echo_script.json");
    let script = MockScript::from_json_str(fixture).expect("fixture parses");
    assert_eq!(script.name.as_deref(), Some("mock-echo-fixture"));
    assert_eq!(script.steps.len(), 3);

    let serialized = script.to_json_string().expect("serialize");
    let reparsed = MockScript::from_json_str(&serialized).expect("reparse");
    assert_eq!(reparsed, script);
    assert_eq!(
        reparsed.to_json_string().expect("serialize again"),
        serialized
    );

    fn run_replay(script: &MockScript) -> Vec<Vec<ModelEvent>> {
        let driver = MockDriver::new(script.clone());
        let requests = [
            request_with_texts(&["hello"]),
            request_with_texts(&["anything"]),
            request_with_texts(&["boom"]),
        ];
        requests
            .into_iter()
            .map(|request| {
                let mut stream = driver.stream(request).expect("request matches fixture");
                collect(stream.as_mut())
            })
            .collect()
    }

    let first = run_replay(&script);
    let second = run_replay(&script);
    assert_eq!(first, second);
    assert_eq!(
        first[0],
        vec![
            ModelEvent::TextDelta {
                delta: "hel".to_owned()
            },
            ModelEvent::TextDelta {
                delta: "lo".to_owned()
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: Some(json!({"input_tokens": 4, "output_tokens": 2})),
            },
        ]
    );
    assert_eq!(
        first[1],
        vec![
            ModelEvent::ReasoningDelta {
                delta: "considering".to_owned()
            },
            ModelEvent::TextDelta {
                delta: "done".to_owned()
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Length,
                usage: None,
            },
        ]
    );
    assert_eq!(first[2].len(), 1);
    match &first[2][0] {
        ModelEvent::Error(error) => {
            assert_eq!(error.kind(), ModelErrorKind::Failed);
            assert_eq!(error.message(), "upstream unavailable");
            assert_eq!(error.agos_code(), Some("model_unavailable"));
            assert_eq!(error.retryable(), Some(true));
            assert_eq!(error.diagnostic(), None);
        }
        other => panic!("expected error event, got {other:?}"),
    }

    let usage: Option<Value> = match &first[0][2] {
        ModelEvent::Completed { usage, .. } => usage.clone(),
        other => panic!("expected completion, got {other:?}"),
    };
    assert_eq!(usage, Some(json!({"input_tokens": 4, "output_tokens": 2})));
}
