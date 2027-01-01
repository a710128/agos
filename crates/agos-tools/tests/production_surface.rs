//! Default production-build surface test without fake tools.
#![cfg(not(feature = "test-support"))]
#![allow(missing_docs)]

use agos_domain::{BotId, JsonValue, MessageId, ThreadId, ToolCallId, TurnId};
use agos_thread::{
    Durability, Ownership, ProjectionScope, TaskBudgets, TaskContext, ToolCallRequest,
    ToolExecution, ToolName, ToolPolicy, ToolSource, ToolSpec,
};
use agos_tools::ToolRuntime;
use std::sync::Arc;

fn context() -> TaskContext {
    TaskContext {
        bot_id: BotId::parse("bot_018f0000-0000-7000-8000-000000000050").unwrap(),
        thread_id: ThreadId::parse("thr_018f0000-0000-7000-8000-000000000050").unwrap(),
        base_priority: 128,
        durability: Durability::Durable,
        ownership: Ownership::BotRootDetached,
        tool_policy: ToolPolicy::All,
        model_projection: ProjectionScope::Full,
        task_tag: None,
        budgets: TaskBudgets::default(),
        origin: agos_domain::ThreadOrigin::User,
    }
}

#[test]
fn production_build_default_registry_has_no_fake_tools() {
    let mut runtime = ToolRuntime::new();
    assert_eq!(runtime.tool_count(), 0);
    assert!(runtime.specs(&context()).is_empty());
    assert!(runtime.register(
        ToolSpec::new("custom", JsonValue::Null),
        Arc::new(|_, _| Ok(ToolExecution::ok("ok")))
    ));
    let call = ToolCallRequest {
        call_id: ToolCallId::parse("call_018f0000-0000-7000-8000-000000000050").unwrap(),
        turn_id: TurnId::parse("turn_018f0000-0000-7000-8000-000000000050").unwrap(),
        reply_message_id: MessageId::parse("msg_018f0000-0000-7000-8000-000000000050").unwrap(),
        provider_call_id: None,
        tool_name: ToolName::new("custom"),
        input: JsonValue::Null,
        idempotency_key: "k".to_owned(),
        attempt: 1,
    };
    assert_eq!(runtime.start(call, &context()).unwrap().content, "ok");
}
