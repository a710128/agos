#![allow(missing_docs)]

use agos_domain::{BotId, MessageId, ThreadId, ToolCallId, TurnId};
use agos_thread::{
    Durability, Ownership, ProjectionScope, TaskBudgets, TaskContext, ToolCallRequest, ToolError,
    ToolExecution, ToolName, ToolPolicy, ToolSource, ToolSpec,
};
use agos_tools::{ToolRuntime, runtime::ToolHandler};
use std::sync::Arc;

fn context(policy: ToolPolicy) -> TaskContext {
    TaskContext {
        bot_id: BotId::parse("bot_018f0000-0000-7000-8000-000000000000").unwrap(),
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

fn call(name: &str) -> ToolCallRequest {
    ToolCallRequest {
        call_id: ToolCallId::parse("call_018f0000-0000-7000-8000-000000000000").unwrap(),
        turn_id: TurnId::parse("turn_018f0000-0000-7000-8000-000000000000").unwrap(),
        reply_message_id: MessageId::parse("msg_018f0000-0000-7000-8000-000000000000").unwrap(),
        provider_call_id: None,
        tool_name: ToolName::new(name),
        input: agos_domain::JsonValue::Null,
        idempotency_key: "call-1".to_owned(),
        attempt: 1,
    }
}

fn handler(label: &'static str) -> ToolHandler {
    Arc::new(move |_call, _ctx| Ok(ToolExecution::ok(label)))
}

#[test]
fn inv_ker_4_single_owner_first_wins_and_specs_dispatch_share_policy() {
    // INV-KER-4 (tool-side mapping): tool_name -> owner is single; duplicates keep
    // the first owner with a diagnostic; specs and dispatch filter the same map.
    let mut runtime = ToolRuntime::new();
    assert!(runtime.register(
        ToolSpec::new("echo", agos_domain::JsonValue::Null),
        handler("first")
    ));
    assert!(!runtime.register(
        ToolSpec::new("echo", agos_domain::JsonValue::Null),
        handler("second")
    ));
    assert!(runtime.register(
        ToolSpec::new("other", agos_domain::JsonValue::Null),
        handler("other")
    ));
    assert_eq!(runtime.tool_count(), 2);
    assert_eq!(runtime.diagnostics().len(), 1);
    assert!(runtime.diagnostics()[0].contains("echo"));

    let all = context(ToolPolicy::All);
    let source: &dyn ToolSource = &runtime;
    let specs: Vec<String> = source
        .specs(&all)
        .into_iter()
        .map(|spec| spec.name.to_string())
        .collect();
    assert_eq!(specs, vec!["echo".to_owned(), "other".to_owned()]);
    assert_eq!(source.start(call("echo"), &all).unwrap().content, "first");

    let allow = context(ToolPolicy::Allow(
        [ToolName::new("echo")].into_iter().collect(),
    ));
    let allowed_specs: Vec<String> = source
        .specs(&allow)
        .into_iter()
        .map(|spec| spec.name.to_string())
        .collect();
    assert_eq!(allowed_specs, vec!["echo".to_owned()]);
    assert!(source.start(call("echo"), &allow).is_ok());
    let err = source.start(call("other"), &allow).unwrap_err();
    assert_eq!(err.agos_code.as_deref(), Some("tool_not_allowed"));

    let none = context(ToolPolicy::None);
    assert!(source.specs(&none).is_empty());
    assert!(source.start(call("echo"), &none).is_err());
    let err = source.start(call("missing"), &all).unwrap_err();
    assert_eq!(err.agos_code.as_deref(), Some("unknown_tool"));
    let _ = ToolError::new("x");
}
