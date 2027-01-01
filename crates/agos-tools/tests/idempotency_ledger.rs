#![allow(missing_docs)]

use agos_domain::{BotId, JsonValue, MessageId, ThreadId, ToolCallId, TurnId};
use agos_thread::{
    Durability, Ownership, ProjectionScope, TaskBudgets, TaskContext, ToolCallRequest, ToolError,
    ToolExecution, ToolName, ToolPolicy, ToolSpec,
};
use agos_tools::{
    DispatchEnv, DispatchOptions, HookLedgerSource, MemoryHookLedger, MemoryIdempotencyGuard,
    ToolIdempotencyGuard, ToolRuntime,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

fn context(bot_id: &str, policy: ToolPolicy) -> TaskContext {
    TaskContext {
        bot_id: BotId::parse(bot_id).unwrap(),
        thread_id: ThreadId::parse("thr_018f0000-0000-7000-8000-000000000000").unwrap(),
        base_priority: 128,
        durability: Durability::Durable,
        ownership: Ownership::BotRootDetached,
        tool_policy: policy,
        model_projection: ProjectionScope::Full,
        task_tag: None,
        budgets: TaskBudgets::default(),
        origin: agos_domain::ThreadOrigin::User,
    }
}

fn call(name: &str, key: &str, input: JsonValue) -> ToolCallRequest {
    ToolCallRequest {
        call_id: ToolCallId::parse("call_018f0000-0000-7000-8000-000000000000").unwrap(),
        turn_id: TurnId::parse("turn_018f0000-0000-7000-8000-000000000000").unwrap(),
        reply_message_id: MessageId::parse("msg_018f0000-0000-7000-8000-000000000000").unwrap(),
        provider_call_id: None,
        tool_name: ToolName::new(name),
        input,
        idempotency_key: key.to_owned(),
        attempt: 1,
    }
}

fn object(entries: &[(&str, &str)]) -> JsonValue {
    JsonValue::Object(
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), JsonValue::String((*value).to_owned())))
            .collect(),
    )
}

#[test]
fn idempotency_same_key_same_params_cache_and_different_params_conflict() {
    let guard = Arc::new(MemoryIdempotencyGuard::new());
    let mut runtime = ToolRuntime::with_guard(Arc::clone(&guard) as Arc<dyn ToolIdempotencyGuard>);
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_clone = Arc::clone(&calls);
    assert!(runtime.register(
        ToolSpec::new("echo", JsonValue::Null),
        Arc::new(move |call, _| {
            calls_clone.fetch_add(1, Ordering::SeqCst);
            Ok(ToolExecution::ok(format!("ran:{}", call.idempotency_key)))
        })
    ));
    let bot_a = context("bot_018f0000-0000-7000-8000-000000000001", ToolPolicy::All);
    let bot_b = context("bot_018f0000-0000-7000-8000-000000000002", ToolPolicy::All);
    let env = DispatchEnv::new();
    let key = "idem-1";
    let first = runtime
        .dispatch(
            call("echo", key, object(&[("text", "same")])),
            &bot_a,
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    let second = runtime
        .dispatch(
            call("echo", key, object(&[("text", "same")])),
            &bot_a,
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert_eq!(first, second);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let conflict = runtime
        .dispatch(
            call("echo", key, object(&[("text", "different")])),
            &bot_a,
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(conflict.agos_code.as_deref(), Some("idempotency_conflict"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Different tool under same key conflicts too.
    assert!(runtime.register(
        ToolSpec::new("other", JsonValue::Null),
        Arc::new(|_, _| Ok(ToolExecution::ok("other")))
    ));
    let tool_conflict = runtime
        .dispatch(
            call("other", key, object(&[("text", "same")])),
            &bot_a,
            &env,
            DispatchOptions::default(),
        )
        .unwrap_err();
    assert_eq!(
        tool_conflict.agos_code.as_deref(),
        Some("idempotency_conflict")
    );

    // Bot scope is part of the key: same key/params in another bot runs.
    let other_bot = runtime
        .dispatch(
            call("echo", key, object(&[("text", "same")])),
            &bot_b,
            &env,
            DispatchOptions::default(),
        )
        .unwrap();
    assert_eq!(other_bot.content, "ran:idem-1");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(guard.len(), 2);
    let snapshot = guard.snapshot();
    assert_eq!(snapshot.len(), 2);
    assert!(guard.lookup(&bot_a.bot_id, key).unwrap().is_some());
    guard.clear();
    assert!(guard.is_empty());
}

#[test]
fn handler_error_is_cached_under_the_key() {
    let guard = Arc::new(MemoryIdempotencyGuard::new());
    let mut runtime = ToolRuntime::with_guard(guard);
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_clone = Arc::clone(&calls);
    assert!(runtime.register(
        ToolSpec::new("fails", JsonValue::Null),
        Arc::new(move |_, _| {
            calls_clone.fetch_add(1, Ordering::SeqCst);
            Err(ToolError::new("nope").with_code("boom"))
        })
    ));
    let ctx = context("bot_018f0000-0000-7000-8000-000000000003", ToolPolicy::All);
    let env = DispatchEnv::new();
    for _ in 0..2 {
        let error = runtime
            .dispatch(
                call("fails", "fail-key", JsonValue::Null),
                &ctx,
                &env,
                DispatchOptions::default(),
            )
            .unwrap_err();
        assert_eq!(error.agos_code.as_deref(), Some("boom"));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn hook_ledger_is_read_only_opaque_and_filtered() {
    let ledger = Arc::new(MemoryHookLedger::new());
    let bot = BotId::parse("bot_018f0000-0000-7000-8000-000000000010").unwrap();
    let thread = ThreadId::parse("thr_018f0000-0000-7000-8000-000000000010").unwrap();
    let other_thread = ThreadId::parse("thr_018f0000-0000-7000-8000-000000000011").unwrap();
    let payload = JsonValue::Object(BTreeMap::from([
        ("kind".to_owned(), JsonValue::String("job".to_owned())),
        ("opaque".to_owned(), JsonValue::Integer(7)),
    ]));
    ledger.insert(&bot, &thread, "agos-tools", "b", payload.clone());
    ledger.insert(
        &bot,
        &thread,
        "agos-tools",
        "a",
        JsonValue::String("first".to_owned()),
    );
    ledger.insert(&bot, &thread, "other-extension", "c", JsonValue::Bool(true));
    ledger.insert(&bot, &other_thread, "agos-tools", "d", JsonValue::Null);
    assert_eq!(ledger.len(), 4);

    let runtime = ToolRuntime::with_ports(
        Arc::new(MemoryIdempotencyGuard::new()),
        Some(Arc::clone(&ledger) as Arc<dyn HookLedgerSource>),
    );
    let rows = runtime
        .load_ledger_rows(&bot, &thread, "agos-tools")
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].key, "a");
    assert_eq!(rows[1].key, "b");
    assert_eq!(rows[1].payload, payload);
    let other = runtime
        .load_ledger_rows(&bot, &thread, "other-extension")
        .unwrap();
    assert_eq!(other.len(), 1);
    let missing = runtime
        .load_ledger_rows(&bot, &other_thread, "other-extension")
        .unwrap();
    assert!(missing.is_empty());

    // A runtime without a ledger port returns an empty read-only result.
    let no_ledger = ToolRuntime::new();
    assert!(
        no_ledger
            .load_ledger_rows(&bot, &thread, "agos-tools")
            .unwrap()
            .is_empty()
    );
}
