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
            "memory_search_journal".to_owned(),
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
        5,
        "visible tools are never filtered by dispatch policy"
    );
    assert!(hook.start(call(&ids, "memory_list"), &allow_ctx).is_ok());
    assert!(
        hook.start(call(&ids, "memory_read"), &allow_ctx).is_err(),
        "forbidden dispatch is rejected without executing"
    );
    let none_ctx = context(bot_id.clone(), &ids, ToolPolicy::None);
    assert_eq!(hook.specs(&none_ctx).len(), 5);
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
