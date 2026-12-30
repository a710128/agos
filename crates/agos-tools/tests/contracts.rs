//! Tool contract, hook, idempotency, and tool-unavailable projection tests.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/threads.md

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use agos_domain::events::{EventPayload, ToolCallStartedPayload};
use agos_domain::{
    BotId, ContentBlock, Message, MessageId, MessageSource, Provenance, ThreadId, ThreadStatus,
    Timestamp, ToolCallId, ToolCallStatus, TurnId,
};
use agos_thread::{Thread, ToolCallRecord, ToolSpec, ToolWaitability};
use agos_tools::fake::{self, FAKE_ECHO, FAKE_GATE, FAKE_SHELL, FAKE_SUBAGENT, LOOKUP};
use agos_tools::{
    FreshIdempotencyGuard, IdempotencyCheck, PersistedToolCall, ToolIdempotencyGuard,
    ToolInvocation, ToolInvocationResult, ToolInvoker, ToolRegistry, canonical_json,
    evaluate_idempotency, simple_tool_spec,
};
use serde_json::{Value, json};

use common::{env_with_fake_tools, make_env_with_registry};

#[test]
fn inv_tool_1_fake_echo_lookup_contracts_and_waitability_declarations() {
    // INV-TOOL-1: fake tool results are deterministic, classified as
    // ok/tool-error/execution-failure, and truncation metadata is exact.
    let ok = fake::echo_lookup_outcome(FAKE_ECHO, &json!({"text": "hi"}));
    assert_eq!(ok.status, agos_tools::ToolInvocationStatus::Ok);
    assert_eq!(ok.content, "hi");
    let result = ok.result.expect("result");
    assert_eq!(result["output"], json!("hi"));
    assert_eq!(result["content"], json!("hi"));
    assert_eq!(result["truncated"], json!(false));
    assert_eq!(result["metadata"]["truncated"], json!(false));

    let truncated =
        fake::echo_lookup_outcome(FAKE_ECHO, &json!({"text": "abcdef", "max_output": 2}));
    assert_eq!(truncated.status, agos_tools::ToolInvocationStatus::Ok);
    let result = truncated.result.expect("truncated result");
    assert_eq!(result["output"], json!("ab\n[output truncated]"));
    assert_eq!(result["truncated"], json!(true));
    assert_eq!(result["metadata"]["truncated"], json!(true));
    assert_eq!(result["metadata"]["original_length"], json!(6));

    let lookup = fake::echo_lookup_outcome(LOOKUP, &json!({"key": "k"}));
    assert_eq!(lookup.status, agos_tools::ToolInvocationStatus::Ok);
    assert_eq!(lookup.content, "value:k");
    assert_eq!(lookup.result.expect("lookup")["output"], json!("value:k"));

    let missing = fake::echo_lookup_outcome(LOOKUP, &json!({"key": "missing-key"}));
    assert_eq!(missing.status, agos_tools::ToolInvocationStatus::ToolError);
    assert_eq!(missing.error.expect("error").agos_code, "not_found");

    let tool_error = fake::echo_lookup_outcome(FAKE_ECHO, &json!({"text": "x", "error": "bad"}));
    assert_eq!(
        tool_error.status,
        agos_tools::ToolInvocationStatus::ToolError
    );
    assert_eq!(tool_error.error.expect("error").agos_code, "tool_error");

    let failed = fake::echo_lookup_outcome(FAKE_ECHO, &json!({"text": "x", "fail": true}));
    assert_eq!(failed.status, agos_tools::ToolInvocationStatus::ToolError);

    let execution =
        fake::echo_lookup_outcome(FAKE_ECHO, &json!({"text": "x", "execution_error": true}));
    assert_eq!(
        execution.status,
        agos_tools::ToolInvocationStatus::ExecutionFailed
    );
    assert_eq!(
        execution.error.expect("error").agos_code,
        "tool_execution_failed"
    );

    let invalid = fake::echo_lookup_outcome(FAKE_ECHO, &json!({}));
    assert_eq!(invalid.status, agos_tools::ToolInvocationStatus::ToolError);
    assert_eq!(invalid.error.expect("error").agos_code, "invalid_arguments");

    let specs = fake::fake_tool_specs();
    let spec = |name: &str| {
        specs
            .iter()
            .find(|spec| spec.name == name)
            .unwrap_or_else(|| panic!("missing spec {name}"))
    };
    assert_eq!(spec(FAKE_SHELL).waitability, ToolWaitability::Waitable);
    assert_eq!(spec(FAKE_SUBAGENT).waitability, ToolWaitability::Waitable);
    assert_eq!(spec(FAKE_ECHO).waitability, ToolWaitability::NonWaitable);
    assert_eq!(spec(LOOKUP).waitability, ToolWaitability::NonWaitable);
    assert_eq!(spec(FAKE_GATE).waitability, ToolWaitability::NonWaitable);
    assert_eq!(
        spec(agos_tools::wait::WAIT_TOOL_NAME).waitability,
        ToolWaitability::NonWaitable
    );

    // INV-TOOL-3: waitability never appears in persisted started payloads.
    let payload = ToolCallStartedPayload {
        call_id: "call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d".to_owned(),
        turn_id: "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b".to_owned(),
        reply_message_id: "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c".to_owned(),
        provider_call_id: None,
        tool_name: FAKE_SHELL.to_owned(),
        input: agos_domain::JsonValue::Object(Default::default()),
        idempotency_key: "key".to_owned(),
        attempt: 1,
    };
    let serialized = serde_json::to_value(EventPayload::ToolCallStarted(payload)).expect("json");
    assert!(serialized.get("waitability").is_none());
}

#[test]
fn inv_tool_1_idempotency_guard_canonical_cache_conflict_and_started_cas() {
    // INV-TOOL-1: canonical parameters decide cache reuse versus conflict;
    // a still-started record is not reusable (CAS-like at-most-once guard).
    let call_id = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d").expect("call");
    assert_eq!(
        canonical_json(&json!({"b": 1, "a": [1, 2]})),
        "{\"a\":[1,2],\"b\":1}"
    );
    assert_eq!(
        evaluate_idempotency(None, "t", &json!({})),
        IdempotencyCheck::Fresh
    );

    let mut record = PersistedToolCall {
        call_id: call_id.clone(),
        tool_name: "t".to_owned(),
        input: json!({"b": 1, "a": 2}),
        status: ToolCallStatus::Completed,
        result: Some(json!({"output": "cached"})),
        error: None,
    };
    assert_eq!(
        evaluate_idempotency(Some(&record), "t", &json!({"a": 2, "b": 1})),
        IdempotencyCheck::Cached(record.clone())
    );
    assert!(matches!(
        evaluate_idempotency(Some(&record), "t", &json!({"a": 2, "b": 2})),
        IdempotencyCheck::Conflict(_)
    ));
    assert!(matches!(
        evaluate_idempotency(Some(&record), "other", &json!({"a": 2, "b": 1})),
        IdempotencyCheck::Conflict(_)
    ));
    record.status = ToolCallStatus::Started;
    assert!(matches!(
        evaluate_idempotency(Some(&record), "t", &json!({"a": 2, "b": 1})),
        IdempotencyCheck::Conflict(_)
    ));
}

struct CountingInvoker {
    calls: Arc<AtomicUsize>,
}

impl ToolInvoker for CountingInvoker {
    fn invoke(&self, invocation: &ToolInvocation) -> ToolInvocationResult {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let output = format!("executed:{}", invocation.input);
        ToolInvocationResult::ok(json!({"output": output}), output)
    }
}

struct FixedGuard {
    check: IdempotencyCheck,
}

impl ToolIdempotencyGuard for FixedGuard {
    fn prepare(
        &self,
        _call_id: &ToolCallId,
        _bot_id: &BotId,
        _idempotency_key: &str,
        _tool_name: &str,
        _input: &Value,
    ) -> IdempotencyCheck {
        self.check.clone()
    }
}

fn registry_with_counting_tool(calls: Arc<AtomicUsize>, name: &str) -> ToolRegistry {
    let mut registry = ToolRegistry::new();
    registry.register_invoker(
        simple_tool_spec(name, "counting tool", json!({"type": "object"})),
        Arc::new(CountingInvoker { calls }),
    );
    registry
}

#[test]
fn inv_tool_1_cached_and_conflict_guard_skip_invoker_execution() {
    // INV-TOOL-1: cached guard results complete the call without invoking the
    // tool, and conflicts return an idempotency_conflict tool error result.
    let calls = Arc::new(AtomicUsize::new(0));
    let cached = PersistedToolCall {
        call_id: ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d").expect("call"),
        tool_name: "custom".to_owned(),
        input: json!({}),
        status: ToolCallStatus::Completed,
        result: Some(json!({"output": "cached"})),
        error: None,
    };
    let env = make_env_with_registry(
        registry_with_counting_tool(Arc::clone(&calls), "custom"),
        Arc::new(FixedGuard {
            check: IdempotencyCheck::Cached(cached),
        }),
    );
    env.driver.push_tools(vec![("custom", json!({}))]);
    env.driver.push_text("after cached");
    env.send(&env.thread, "cached");
    env.wait_until("cached continuation", || {
        common::history_has_text(&env.thread, "after cached")
    });
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let records = common::tool_call_records(&env.thread);
    let record = records
        .iter()
        .find(|record| record.tool_name == "custom")
        .expect("call record");
    assert_eq!(record.status, ToolCallStatus::Completed);
    assert_eq!(
        record.result.as_ref().expect("result")["output"],
        json!("cached")
    );

    let calls = Arc::new(AtomicUsize::new(0));
    let env = make_env_with_registry(
        registry_with_counting_tool(Arc::clone(&calls), "custom"),
        Arc::new(FixedGuard {
            check: IdempotencyCheck::Conflict("same key, different input".to_owned()),
        }),
    );
    env.driver.push_tools(vec![("custom", json!({}))]);
    env.driver.push_text("after conflict");
    env.send(&env.thread, "conflict");
    env.wait_until("conflict continuation", || {
        common::history_has_text(&env.thread, "after conflict")
    });
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let records = common::tool_call_records(&env.thread);
    let record = records
        .iter()
        .find(|record| record.tool_name == "custom")
        .expect("call record");
    assert_eq!(
        record.error.as_ref().expect("error").agos_code,
        "idempotency_conflict"
    );

    let calls = Arc::new(AtomicUsize::new(0));
    let env = make_env_with_registry(
        registry_with_counting_tool(Arc::clone(&calls), "custom"),
        Arc::new(FreshIdempotencyGuard),
    );
    env.driver.push_tools(vec![("custom", json!({"x": 1}))]);
    env.driver.push_text("after fresh");
    env.send(&env.thread, "fresh");
    env.wait_until("fresh continuation", || {
        common::history_has_text(&env.thread, "after fresh")
    });
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn inv_tool_3_and_thread_8_unavailable_notice_missing_rename_and_classification_change() {
    // INV-TOOL-3, INV-THREAD-8: missing/renamed historical tools inject only a
    // deterministic projection-tail notice; same-name classification changes
    // are silent and use the current registry spec.
    let call_id = ToolCallId::parse("call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d").expect("call");
    let user_id = MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e").expect("message");
    let history = vec![
        Message::from_parts(
            user_id.clone(),
            ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("thread"),
            Some(agos_domain::MessageItemType::User),
            MessageSource::User,
            vec![ContentBlock::text("run old", Provenance::User)],
            true,
            user_id.to_string(),
            None,
            Timestamp::from_unix_millis(1),
        ),
        Message::new(
            MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f").expect("msg"),
            ThreadId::parse("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c").expect("thread"),
            MessageSource::Model,
            vec![ContentBlock::tool_call(
                call_id.clone(),
                "old_tool",
                "{}",
                Provenance::Model {
                    driver: "queue".to_owned(),
                    model: "queue-model".to_owned(),
                },
            )],
            false,
            "reply",
            Timestamp::from_unix_millis(2),
        ),
    ];
    let record = ToolCallRecord {
        call_id: call_id.clone(),
        turn_id: TurnId::parse("turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").expect("turn"),
        reply_message_id: MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f")
            .expect("msg"),
        provider_call_id: None,
        tool_name: "old_tool".to_owned(),
        input: json!({}),
        idempotency_key: call_id.to_string(),
        status: ToolCallStatus::Completed,
        result: Some(json!({"output": "ok"})),
        error: None,
        started_at: Timestamp::from_unix_millis(2),
        finished_at: Some(Timestamp::from_unix_millis(2)),
    };

    for (spec_name, expect_notice) in [("renamed_tool", true), ("old_tool", false)] {
        let mut registry = ToolRegistry::new();
        let spec = ToolSpec::new(spec_name, json!({}), ToolWaitability::NonWaitable);
        registry.register_invoker(
            spec,
            Arc::new(CountingInvoker {
                calls: Arc::new(AtomicUsize::new(0)),
            }),
        );
        let env = make_env_with_registry(registry, Arc::new(FreshIdempotencyGuard));
        let entity = agos_domain::Thread::from_parts(
            env.thread.id().clone(),
            env.thread.bot_id().clone(),
            Some("restored".to_owned()),
            None,
            128,
            ThreadStatus::Active,
            Timestamp::from_unix_millis(1),
        );
        let restored = Thread::restore(
            common::restored_input(entity, history.clone(), vec![record.clone()]),
            env.host.deps(),
        )
        .expect("restore thread");
        env.host.replace_thread(Arc::clone(&restored));
        // Hook-side historical tool names also come from restored Job ledger facts.
        env.runtime
            .restore_jobs(vec![common::ledger_job_for_tool(restored.id(), "old_tool")]);
        env.driver.push_text("ok");
        env.send(&restored, "continue");
        env.wait_until("model request captured", || {
            !env.driver.requests().is_empty()
        });
        let requests = env.driver.requests();
        let request = requests.first().expect("request");
        let projected = request.projected_messages();
        let last = projected.last().expect("last message");
        let last_text = last
            .content()
            .iter()
            .filter_map(ContentBlock::text_content)
            .collect::<String>();
        assert_eq!(
            last_text.contains("<agos_tool_unavailable>"),
            expect_notice,
            "{last_text}"
        );
        if expect_notice {
            assert_eq!(
                last_text,
                "<agos_tool_unavailable>{\"message\":\"Some tools referenced in conversation history are unavailable in the current tool registry and cannot be called.\",\"tools\":[\"old_tool\"]}</agos_tool_unavailable>"
            );
        } else {
            assert!(request.tools().iter().any(|tool| tool.name() == "old_tool"));
        }
        // Canonical history prefix is untouched by the projection-only notice.
        let restored_history = restored.history().expect("history");
        assert_eq!(&restored_history[..2], history.as_slice());
    }
}

#[test]
fn inv_tool_1_test_support_feature_enables_fake_controller_and_hooks() {
    // This integration test is compiled with agos-tools/test-support enabled
    // through the crate self dev-dependency; production isolation is asserted
    // statically by agos-domain manifest guards (default feature empty, fake
    // module/export cfg-gated, server tree has no test-support feature).
    let env = env_with_fake_tools();
    let fake = env.fake.as_ref().expect("test-support fake controller");
    assert!(fake.release_gate("no-such-gate"));
    let specs = env.runtime.registry().specs();
    for name in [
        agos_tools::fake::FAKE_ECHO,
        agos_tools::fake::LOOKUP,
        agos_tools::fake::FAKE_GATE,
        agos_tools::fake::FAKE_SHELL,
        agos_tools::fake::FAKE_SUBAGENT,
        agos_tools::wait::WAIT_TOOL_NAME,
    ] {
        assert!(specs.iter().any(|spec| spec.name == name), "missing {name}");
    }
}

#[test]
fn inv_tool_3_active_job_snapshot_uses_current_waitability_and_ledger_port() {
    // INV-TOOL-3: active Job snapshot filters by current registry waitability
    // (classification change uses current spec) and reads facts through the
    // read-only extension ledger port; missing/renamed tools are omitted.
    let row = |tool_name: &str| agos_thread::HookLedgerRow {
        kind: agos_tools::JOB_LEDGER_KIND.to_owned(),
        payload: json!({
            "job_id": "call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
            "bot_id": "bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5a",
            "thread_id": "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c",
            "call_id": "call_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5d",
            "turn_id": "turn_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b",
            "reply_message_id": "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5e",
            "job_started_seq": 1,
            "tool_name": tool_name,
            "job_type": "shell",
            "description": null,
            "input_json": "{}",
            "child_thread_id": null,
            "status": "running",
            "background": true,
            "notification_id": null,
            "notification_state": "none",
            "result_json": null,
            "output_json": null,
            "error_json": null,
            "timeout": null,
            "started_at": 1_700_000_000_000u64,
            "completed_at": null,
        }),
    };
    for (registry_name, tool_name, expect) in [
        (Some("job_tool"), "job_tool", true),
        (None, "job_tool", false),
        (Some("job_tool"), "old_job_tool", false),
    ] {
        let mut registry = ToolRegistry::new();
        if let Some(name) = registry_name {
            registry.register_invoker(
                ToolSpec::new(name, json!({}), ToolWaitability::Waitable),
                Arc::new(CountingInvoker {
                    calls: Arc::new(AtomicUsize::new(0)),
                }),
            );
        }
        let env = make_env_with_registry(registry, Arc::new(FreshIdempotencyGuard));
        env.host.set_ledger(env.thread.id(), vec![row(tool_name)]);
        let snapshot = env.runtime.active_job_snapshot(&env.host, env.thread.id());
        assert_eq!(!snapshot.is_empty(), expect);
        if expect {
            assert_eq!(snapshot[0].tool_name, "job_tool");
        }
    }
    // Classification change from Waitable to NonWaitable is silent and omits
    // the task from the active snapshot.
    let mut registry = ToolRegistry::new();
    registry.register_invoker(
        ToolSpec::new("job_tool", json!({}), ToolWaitability::NonWaitable),
        Arc::new(CountingInvoker {
            calls: Arc::new(AtomicUsize::new(0)),
        }),
    );
    let env = make_env_with_registry(registry, Arc::new(FreshIdempotencyGuard));
    env.host.set_ledger(env.thread.id(), vec![row("job_tool")]);
    assert!(
        env.runtime
            .active_job_snapshot(&env.host, env.thread.id())
            .is_empty()
    );
}
