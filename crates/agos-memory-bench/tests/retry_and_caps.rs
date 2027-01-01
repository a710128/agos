//! Retry, timeout, and eval tool budget state-machine tests.
//!
//! Spec: docs/architecture/testing.md, docs/architecture/models.md,
//! bench/memory/README.md

mod common;

use std::sync::Arc;
use std::time::Duration;

use agos_memory_bench::{
    DEFAULT_MAX_RETRIES, DEFAULT_RETRY_BASE_MS, DEFAULT_RETRY_MAX_AFTER_MS,
    DEFAULT_RETRY_MAX_DELAY_MS, EvalMode, MemoryMode, ScriptedResponse, ScriptedToolCall, Status,
    run_case,
};
use agos_model::ModelError;
use common::*;

fn tool_round_response(id: &str) -> ScriptedResponse {
    ScriptedResponse {
        text: None,
        tool_calls: vec![ScriptedToolCall {
            id: id.to_owned(),
            name: "notes.read".to_owned(),
            arguments: serde_json::json!({"path":"guide.md"}),
        }],
    }
}

#[test]
fn retryable_429_honors_retry_after_then_passes() {
    let mut case = parse_case(&simple_case("", "null"));
    case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval")
        .max_tool_steps = 1;
    let sleeper = RecordingSleeper::new();
    let driver = ErrorThenAnswerDriver::new(
        2,
        ModelError::failed("rate limited by provider")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true)
            .with_retry_after_ms(Some(1500)),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(3, 100, 5_000, 30_000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error={:?}",
        result.error
    );
    assert_eq!(driver.attempts.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(result.retry_attempts, 2);
    assert_eq!(result.max_attempts_per_call, 3);
    assert_eq!(result.retry_events.len(), 2);
    for (index, event) in result.retry_events.iter().enumerate() {
        assert_eq!(event.call_index, 1);
        assert_eq!(event.attempt, index as u32 + 1);
        assert_eq!(event.http_status, Some(429));
        assert_eq!(event.agos_code.as_deref(), Some("rate_limited"));
        assert!(event.rate_limited);
        assert!(!event.network_error);
        assert!(event.retried);
        assert_eq!(event.retry_delay_ms, Some(1500));
    }
    assert_eq!(
        sleeper.sleeps(),
        vec![Duration::from_millis(1500), Duration::from_millis(1500)]
    );
    assert!(result.model_error.is_none());
}

#[test]
fn retry_events_keep_error_sequence_and_distinguish_call_vs_case_counts() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let driver = ReplyDriver::new(vec![
        ScriptedReply::Error(
            ModelError::failed("connection reset")
                .with_agos_code("network_error")
                .with_retryable(true),
        ),
        ScriptedReply::Error(
            ModelError::failed("slow down")
                .with_agos_code("rate_limited")
                .with_http_status(Some(429))
                .with_retryable(true),
        ),
        ScriptedReply::ToolCall {
            id: "call_read".to_owned(),
            name: "notes.read".to_owned(),
            arguments: serde_json::json!({"path":"guide.md"}),
        },
        ScriptedReply::Error(
            ModelError::failed("unavailable")
                .with_agos_code("provider_unavailable")
                .with_http_status(Some(503))
                .with_retryable(true),
        ),
        ScriptedReply::Error(
            ModelError::failed("slow down again")
                .with_agos_code("rate_limited")
                .with_http_status(Some(429))
                .with_retryable(true),
        ),
        ScriptedReply::Text("9911".to_owned()),
    ]);
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(3, 10, 100, 1_000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error={:?} reason={:?}",
        result.error,
        result.reason
    );
    assert_eq!(result.retry_attempts, 4);
    assert_eq!(result.max_attempts_per_call, 3);
    assert_eq!(result.retry_events.len(), 4);
    let events = &result.retry_events;
    assert_eq!((events[0].call_index, events[0].attempt), (1, 1));
    assert!(events[0].network_error);
    assert_eq!((events[1].call_index, events[1].attempt), (1, 2));
    assert!(events[1].rate_limited);
    assert_eq!((events[2].call_index, events[2].attempt), (2, 1));
    assert_eq!(events[2].http_status, Some(503));
    assert_eq!((events[3].call_index, events[3].attempt), (2, 2));
    assert!(events[3].rate_limited);
    assert_eq!(result.eval_tool_call_count, 1);
    assert_eq!(result.tool_call_count, 1);
    assert!(result.model_error.is_none());
}

#[test]
fn non_retryable_400_fails_immediately_as_error() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let driver = ErrorThenAnswerDriver::new(
        5,
        ModelError::failed("bad request payload")
            .with_agos_code("invalid_request")
            .with_http_status(Some(400))
            .with_retryable(false),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(3, 100, 5_000, 30_000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    assert_eq!(driver.attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(result.retry_attempts, 0);
    assert_eq!(result.max_attempts_per_call, 1);
    assert_eq!(result.retry_events.len(), 1);
    let event = &result.retry_events[0];
    assert_eq!(event.attempt, 1);
    assert_eq!(event.http_status, Some(400));
    assert_eq!(event.agos_code.as_deref(), Some("invalid_request"));
    assert!(!event.rate_limited);
    assert!(!event.retried);
    assert!(sleeper.sleeps().is_empty());
    let error = result.model_error.expect("model error details");
    assert_eq!(error.attempts, 1);
    assert_eq!(error.http_status, Some(400));
    assert_eq!(error.agos_code.as_deref(), Some("invalid_request"));
    assert!(error.message.contains("bad request payload"));
    assert!(!error.retry_exhausted);
    assert!(
        result
            .error
            .as_deref()
            .unwrap_or("")
            .contains("invalid_request")
    );
}

#[test]
fn retry_exhaustion_reports_error_with_http_status_message_and_attempts() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let driver = ErrorThenAnswerDriver::new(
        10,
        ModelError::failed("rate limited by provider")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true)
            .with_retry_after_ms(Some(2000)),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(2, 100, 5_000, 30_000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    assert_eq!(driver.attempts.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(result.retry_attempts, 2);
    assert_eq!(result.max_attempts_per_call, 3);
    assert_eq!(result.retry_events.len(), 3);
    assert_eq!(
        result
            .retry_events
            .iter()
            .map(|event| (event.attempt, event.retried))
            .collect::<Vec<_>>(),
        vec![(1, true), (2, true), (3, false)]
    );
    assert_eq!(
        sleeper.sleeps(),
        vec![Duration::from_millis(2000), Duration::from_millis(2000)]
    );
    let error = result.model_error.expect("model error details");
    assert_eq!(error.attempts, 3);
    assert_eq!(error.http_status, Some(429));
    assert_eq!(error.agos_code.as_deref(), Some("rate_limited"));
    assert!(error.retryable);
    assert!(error.retry_exhausted);
    assert!(error.message.contains("rate limited by provider"));
    let text = result.error.as_deref().unwrap_or("");
    assert!(text.contains("retry_exhausted"), "error={text}");
    assert!(text.contains("3 attempt"), "error={text}");
    assert!(text.contains("http_status=Some(429)"), "error={text}");
    assert!(text.contains("rate limited by provider"), "error={text}");
}

#[test]
fn retryable_in_band_stream_error_retries_without_duplicate_output() {
    // runner-side retry discards the failed stream attempt's partial output.
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let driver = StreamErrorThenAnswerDriver::new(
        ModelError::failed("stream interrupted")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(2, 10, 100, 1_000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error={:?}",
        result.error
    );
    assert_eq!(driver.attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(result.retry_attempts, 1);
    assert_eq!(result.max_attempts_per_call, 2);
    assert_eq!(result.retry_events.len(), 1);
    assert_eq!(result.retry_events[0].http_status, Some(429));
    assert_eq!(result.final_output, "9911");
    assert!(!result.final_output.contains("partial"));
}

#[test]
fn max_tool_steps_caps_case_rounds_without_relaxing_stricter_case() {
    let three_rounds = vec![
        tool_round_response("call_1"),
        tool_round_response("call_2"),
        tool_round_response("call_3"),
        ScriptedResponse {
            text: Some("9911".to_owned()),
            tool_calls: Vec::new(),
        },
    ];
    let mut loose_case = parse_case(&simple_case("", "null"));
    loose_case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval")
        .max_tool_steps = 6;
    let mut capped_cfg = config(MemoryMode::No, EvalMode::Scripted(three_rounds.clone()));
    capped_cfg.max_tool_steps = 2;
    let result = run_case(&loose_case, &capped_cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    assert!(
        result
            .error
            .as_deref()
            .unwrap_or("")
            .contains("exceeded max_tool_steps 2"),
        "error={:?}",
        result.error
    );

    let mut strict_case = parse_case(&simple_case("", "null"));
    strict_case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval")
        .max_tool_steps = 1;
    let mut relaxed_cfg = config(MemoryMode::No, EvalMode::Scripted(three_rounds));
    relaxed_cfg.max_tool_steps = agos_memory_bench::DEFAULT_MAX_TOOL_STEPS;
    let result = run_case(&strict_case, &relaxed_cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    assert!(
        result
            .error
            .as_deref()
            .unwrap_or("")
            .contains("exceeded max_tool_steps 1"),
        "error={:?}",
        result.error
    );
}

#[test]
fn max_tool_calls_caps_parallel_calls_across_rounds_and_can_only_tighten() {
    let mut case = parse_case(&simple_case("", "null"));
    case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval")
        .max_tool_steps = 6;
    let mut responses = Vec::new();
    for round in 0..3 {
        let tool_calls = (0..8)
            .map(|index| ScriptedToolCall {
                id: format!("call_{round}_{index}"),
                name: "notes.read".to_owned(),
                arguments: serde_json::json!({"path":"guide.md"}),
            })
            .collect();
        responses.push(ScriptedResponse {
            text: None,
            tool_calls,
        });
    }
    responses.push(ScriptedResponse {
        text: Some("9911".to_owned()),
        tool_calls: Vec::new(),
    });
    let result = run_case(
        &case,
        &config(MemoryMode::No, EvalMode::Scripted(responses.clone())),
    );
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    let error = result.error.as_deref().unwrap_or("");
    assert!(error.contains("max_tool_calls_exceeded"), "error={error}");
    assert!(error.contains("16"), "error={error}");
    assert_eq!(result.eval_tool_call_count, 16);
    assert_eq!(result.tool_call_count, 16);

    let mut tight_cfg = config(MemoryMode::No, EvalMode::Scripted(responses));
    tight_cfg.max_tool_calls = Some(10);
    let tight = run_case(&case, &tight_cfg);
    assert_eq!(tight.status, Status::Error.as_str(), "result={tight:?}");
    let error = tight.error.as_deref().unwrap_or("");
    assert!(error.contains("max_tool_calls_exceeded"), "error={error}");
    assert!(error.contains("10"), "error={error}");
    assert_eq!(tight.eval_tool_call_count, 10);
}

#[test]
fn live_final_allowed_request_with_tool_calls_fails_without_side_effect() {
    let mut case = parse_case(&simple_case("", "null"));
    case.tools = vec!["notes.write".to_owned()];
    case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval")
        .max_tool_steps = 1;
    let driver = ReplyDriver::new(vec![
        ScriptedReply::ToolCall {
            id: "call_write_1".to_owned(),
            name: "notes.write".to_owned(),
            arguments: serde_json::json!({"path":"first.md","content":"first"}),
        },
        ScriptedReply::ToolCall {
            id: "call_write_2".to_owned(),
            name: "notes.write".to_owned(),
            arguments: serde_json::json!({"path":"second.md","content":"second"}),
        },
    ]);
    let result = run_case(
        &case,
        &config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _)),
    );
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    let error = result.error.as_deref().unwrap_or("");
    assert!(error.contains("max_tool_steps_exceeded"), "error={error}");
    assert!(
        error.contains("final allowed request"),
        "error should identify boundary request: {error}"
    );
    let final_world = result.final_world.expect("final world");
    assert_eq!(final_world["notes"]["first.md"], "first");
    assert!(
        final_world["notes"].get("second.md").is_none(),
        "rejected final request must not execute: {final_world}"
    );
    assert_eq!(result.eval_tool_call_count, 1);
}

#[test]
fn max_tool_calls_rejection_blocks_write_side_effect() {
    let mut case = parse_case(&simple_case("", "null"));
    case.tools = vec!["notes.write".to_owned()];
    case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval")
        .max_tool_steps = 6;
    let write_call = |id: &str, path: &str| ScriptedResponse {
        text: None,
        tool_calls: vec![ScriptedToolCall {
            id: id.to_owned(),
            name: "notes.write".to_owned(),
            arguments: serde_json::json!({"path":path,"content":"data"}),
        }],
    };
    let eval = EvalMode::Scripted(vec![
        write_call("c1", "one.md"),
        write_call("c2", "two.md"),
        write_call("c3", "three.md"),
        ScriptedResponse {
            text: Some("9911".to_owned()),
            tool_calls: Vec::new(),
        },
    ]);
    let mut cfg = config(MemoryMode::No, eval);
    cfg.max_tool_calls = Some(2);
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    let error = result.error.as_deref().unwrap_or("");
    assert!(error.contains("max_tool_calls_exceeded: eval exceeded max_tool_calls (2)"));
    let world = result.final_world.expect("final world");
    assert_eq!(world["notes"]["one.md"], "data");
    assert_eq!(world["notes"]["two.md"], "data");
    assert!(world["notes"].get("three.md").is_none());
    assert_eq!(result.eval_tool_call_count, 2);
}

#[test]
fn rate_limited_429_recovers_across_default_retry_budget() {
    let mut case = parse_case(&simple_case("", "null"));
    case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval")
        .max_tool_steps = 1;
    let sleeper = RecordingSleeper::new();
    let driver = ErrorThenAnswerDriver::new(
        DEFAULT_MAX_RETRIES as usize,
        ModelError::failed("rate limited by provider")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true)
            .with_retry_after_ms(Some(1_000)),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(
        DEFAULT_MAX_RETRIES,
        DEFAULT_RETRY_BASE_MS,
        DEFAULT_RETRY_MAX_DELAY_MS,
        DEFAULT_RETRY_MAX_AFTER_MS,
        Arc::clone(&sleeper),
    );
    let result = run_case(&case, &cfg);
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error={:?}",
        result.error
    );
    assert_eq!(driver.attempts.load(std::sync::atomic::Ordering::SeqCst), 7);
    assert_eq!(result.retry_attempts, 6);
    assert_eq!(result.max_attempts_per_call, 7);
    assert_eq!(result.retry_events.len(), 6);
    assert!(
        result
            .retry_events
            .iter()
            .all(|event| event.retried && event.rate_limited)
    );
    assert_eq!(
        sleeper.sleeps(),
        vec![
            Duration::from_millis(1_000),
            Duration::from_millis(2_000),
            Duration::from_millis(4_000),
            Duration::from_millis(8_000),
            Duration::from_millis(16_000),
            Duration::from_millis(30_000),
        ]
    );
    let waited_ms: u64 = sleeper.sleeps().iter().map(|d| d.as_millis() as u64).sum();
    assert_eq!(waited_ms, 61_000);
    assert!(result.model_error.is_none());
}

#[test]
fn retry_budget_zero_reports_retry_exhausted_without_sleeping() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let driver = ErrorThenAnswerDriver::new(
        5,
        ModelError::failed("rate limited")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(0, 100, 5000, 30000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, "ERROR", "result={result:?}");
    assert_eq!(driver.attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(sleeper.sleeps().is_empty());
    assert_eq!(result.retry_attempts, 0);
    let error = result.model_error.expect("model error");
    assert!(error.retry_exhausted);
    assert_eq!(error.attempts, 1);
    assert!(
        result
            .error
            .as_deref()
            .unwrap_or("")
            .contains("retry_exhausted")
    );
}
