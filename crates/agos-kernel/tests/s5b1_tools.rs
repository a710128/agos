#![allow(missing_docs)]
mod s5b1_common;

use agos_bot::memory::config::MemoryConfig;
use agos_domain::*;
use agos_thread::*;
use s5b1_common::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

fn context(bot_id: BotId, ids: &DeterministicIdGenerator, policy: ToolPolicy) -> TaskContext {
    TaskContext {
        bot_id,
        thread_id: ids.next_thread_id(),
        base_priority: 128,
        durability: agos_thread::Durability::Durable,
        ownership: Ownership::SourceSubthread,
        tool_policy: policy,
        task_tag: None,
        budgets: TaskBudgets::default(),
        origin: agos_domain::ThreadOrigin::User,
    }
}

fn call(ids: &DeterministicIdGenerator, name: &str) -> ToolCallRequest {
    ToolCallRequest {
        call_id: ids.next_tool_call_id(),
        turn_id: ids.next_turn_id(),
        reply_message_id: ids.next_message_id(),
        provider_call_id: None,
        tool_name: ToolName::new(name),
        input: agos_domain::JsonValue::Object(BTreeMap::new()),
        idempotency_key: format!("key-{name}"),
        attempt: 1,
    }
}

#[test]
fn inv_ker_4_mem_19_specs_are_policy_independent_and_dispatch_is_authorized() {
    // INV-KER-4 / INV-MEM-19: every listed memory tool is visible regardless of
    // dispatch policy, forbidden calls are rejected, and missing/deleted bots
    // expose no tools and reject dispatch.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    let (kernel, memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        default_runtime(),
        MemoryConfig::default(),
        None,
        None,
    );
    let hook = memory
        .tool_hooks()
        .into_iter()
        .next()
        .expect("memory tool hook");
    let bot_id = kernel.create_bot(None, None).unwrap();
    let all_ctx = context(bot_id.clone(), &ids, ToolPolicy::All);
    let specs = hook.specs(&all_ctx);
    let names: BTreeSet<String> = specs
        .iter()
        .map(|spec| spec.name.as_str().to_owned())
        .collect();
    assert_eq!(
        names,
        BTreeSet::from([
            "memory_list".to_owned(),
            "memory_read".to_owned(),
            "memory_read_history".to_owned(),
            "memory_search".to_owned(),
        ])
    );
    for spec in &specs {
        let result = hook.start(call(&ids, spec.name.as_str()), &all_ctx);
        assert!(
            result.is_ok(),
            "listed tool {} must be dispatchable: {:?}",
            spec.name.as_str(),
            result
        );
    }

    let allow = ToolPolicy::Allow(BTreeSet::from([ToolName::new("memory_list")]));
    let allow_ctx = context(bot_id.clone(), &ids, allow);
    let visible_specs = hook.specs(&allow_ctx);
    assert_eq!(
        visible_specs.len(),
        4,
        "visible tools are never filtered by dispatch policy"
    );
    assert!(hook.start(call(&ids, "memory_list"), &allow_ctx).is_ok());
    assert!(
        hook.start(call(&ids, "memory_read"), &allow_ctx).is_err(),
        "forbidden dispatch is rejected without executing"
    );
    let none_ctx = context(bot_id.clone(), &ids, ToolPolicy::None);
    assert_eq!(hook.specs(&none_ctx).len(), 4);
    assert!(hook.start(call(&ids, "memory_list"), &none_ctx).is_err());

    // Missing bot slot: no specs and dispatch fails.
    let missing_bot = kernel.ids().next_bot_id();
    let missing_ctx = context(missing_bot, &ids, ToolPolicy::All);
    assert!(hook.specs(&missing_ctx).is_empty());
    assert!(hook.start(call(&ids, "memory_list"), &missing_ctx).is_err());

    // Deleted bot: gate rejects new tools too.
    kernel.delete_bot(&bot_id, Some("gone".to_owned())).unwrap();
    let deleted_ctx = context(bot_id, &ids, ToolPolicy::All);
    assert!(hook.specs(&deleted_ctx).is_empty());
    assert!(hook.start(call(&ids, "memory_list"), &deleted_ctx).is_err());
    kernel.shutdown().unwrap();
}

fn call_with(
    ids: &DeterministicIdGenerator,
    name: &str,
    input: agos_domain::JsonValue,
) -> ToolCallRequest {
    ToolCallRequest {
        call_id: ids.next_tool_call_id(),
        turn_id: ids.next_turn_id(),
        reply_message_id: ids.next_message_id(),
        provider_call_id: None,
        tool_name: ToolName::new(name),
        input,
        idempotency_key: format!("key-{name}"),
        attempt: 1,
    }
}

fn thread_args(thread_id: Option<&str>) -> agos_domain::JsonValue {
    let mut map = BTreeMap::new();
    if let Some(thread_id) = thread_id {
        map.insert(
            "thread_id".to_owned(),
            agos_domain::JsonValue::String(thread_id.to_owned()),
        );
    }
    agos_domain::JsonValue::Object(map)
}

fn json_string_field(execution: &ToolExecution, key: &str) -> Option<String> {
    match execution.result.as_ref()? {
        agos_domain::JsonValue::Object(map) => match map.get(key)? {
            agos_domain::JsonValue::String(value) => Some(value.clone()),
            _ => None,
        },
        _ => None,
    }
}

#[test]
fn inv_mem_19_memory_read_history_source_constraint_in_real_kernel() {
    // INV-MEM-19 / INV-MEM-5: in a real kernel, memory_read_history reads the
    // current thread freely but rejects unlinked old threads with a generic
    // forbidden error that does not leak their content or existence.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("first-answer".to_owned()));
    main.push_main(TestReply::Text("second-answer".to_owned()));
    for _ in 0..2 {
        bg.push_recall(TestReply::Text(
            r#"{"relevant":[],"missing":null}"#.to_owned(),
        ));
        bg.push_collect(TestReply::Text(noop_collect_json("turn")));
    }
    let (kernel, memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        default_runtime(),
        MemoryConfig::default(),
        Some(with_tools()),
        None,
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let old_thread = kernel
        .create_thread(&bot_id, Some("old".to_owned()), None)
        .unwrap();
    kernel
        .send(
            &old_thread,
            make_item(&*ids, &clock, "w1 secret thread content"),
        )
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &old_thread,
        "first-answer"
    ));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);

    let current_thread = kernel
        .create_thread(&bot_id, Some("current".to_owned()), None)
        .unwrap();
    kernel
        .send(
            &current_thread,
            make_item(&*ids, &clock, "second thread question"),
        )
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &current_thread,
        "second-answer"
    ));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);

    let hook = memory
        .tool_hooks()
        .into_iter()
        .next()
        .expect("memory tool hook");
    let ctx = TaskContext {
        bot_id: bot_id.clone(),
        thread_id: current_thread.clone(),
        origin: ThreadOrigin::User,
        base_priority: 128,
        durability: agos_thread::Durability::Durable,
        ownership: Ownership::SourceSubthread,
        tool_policy: ToolPolicy::Allow(agos_bot::memory::tools::MemoryTools::read_only_tool_names()),
        task_tag: None,
        budgets: TaskBudgets::default(),
    };

    let denied = hook
        .start(
            call_with(
                &ids,
                "memory_read_history",
                thread_args(Some(old_thread.as_str())),
            ),
            &ctx,
        )
        .expect("dispatch denied call");
    assert!(denied.is_error);
    assert_eq!(
        json_string_field(&denied, "error").as_deref(),
        Some("forbidden")
    );
    assert_eq!(
        json_string_field(&denied, "message").as_deref(),
        Some("history target is not accessible")
    );
    assert!(!denied.content.contains("w1 secret thread content"));

    let missing = kernel.ids().next_thread_id();
    let missing_denied = hook
        .start(
            call_with(
                &ids,
                "memory_read_history",
                thread_args(Some(missing.as_str())),
            ),
            &ctx,
        )
        .expect("dispatch missing call");
    assert!(missing_denied.is_error);
    assert_eq!(
        json_string_field(&missing_denied, "error"),
        json_string_field(&denied, "error")
    );
    assert_eq!(
        json_string_field(&missing_denied, "message"),
        json_string_field(&denied, "message")
    );

    let current = hook
        .start(
            call_with(&ids, "memory_read_history", thread_args(None)),
            &ctx,
        )
        .expect("dispatch current call");
    assert!(!current.is_error, "{}", current.content);
    assert_eq!(
        json_string_field(&current, "thread_id").as_deref(),
        Some(current_thread.as_str())
    );
    assert!(current.content.contains("second thread question"));
    assert!(!current.content.contains("w1 secret thread content"));
    kernel.shutdown().unwrap();
}
