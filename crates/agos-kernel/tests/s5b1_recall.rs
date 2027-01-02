#![allow(missing_docs)]
mod s5b1_common;

use agos_bot::memory::config::MemoryConfig;
use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_scheduler::SchedulerConfig;
use agos_thread::*;
use s5b1_common::*;
use std::sync::Arc;
use std::time::Duration;

fn predicted_bot(ids: &Arc<DeterministicIdGenerator>) -> BotId {
    let clone = (**ids).clone();
    clone.next_bot_id()
}

#[test]
fn inv_mem_15_recall_success_injects_authoritative_context_and_internal_tasks_stay_isolated() {
    // INV-MEM-15 / INV-MEM-18 / INV-KER-3 / INV-KER-5: recall runs as a real
    // read-only ephemeral task, validates JSON, injects one authoritative
    // trailing context block, while internal tasks never receive it.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[
            (
                "rules.md",
                "Always use metric units\nPrefer concise answers.",
            ),
            ("facts.md", "User prefers teal\nFavorite color is teal."),
        ],
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[{"ref":"F-0001","why":"relevant color preference"}],"missing":null}"#
            .to_owned(),
    ));
    bg.push_collect(TestReply::Text(noop_collect_json("noop turn")));
    main.push_main(TestReply::Text("answer-one".to_owned()));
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
    let created_bot = kernel.create_bot(None, None).unwrap();
    assert_eq!(created_bot, bot_id);
    let thread = kernel
        .create_thread(&bot_id, Some("recall-success".to_owned()), None)
        .unwrap();
    let item = make_item(&*ids, &clock, "please answer");
    kernel.send(&thread, item).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "answer-one"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 1);
    assert_eq!(bg.call_count("collect"), 1);

    let main_inputs = main.inputs("main");
    assert_eq!(main_inputs.len(), 1);
    let input = &main_inputs[0];
    let memory_blocks: Vec<_> = special_blocks(input)
        .into_iter()
        .filter(|special| special.kind == SpecialKind::MemoryContext)
        .collect();
    assert_eq!(memory_blocks.len(), 1);
    assert_eq!(memory_blocks[0].marker, MEMORY_CONTEXT_MARKER);
    assert_eq!(memory_blocks[0].provenance, Provenance::Memory);
    let content = &memory_context_bodies(input)[0];
    assert!(content.contains("<agos_recalled_memories>"));
    assert!(content.contains("- [F-0001] relevant color preference"));
    assert!(content.contains("## F-0001"));
    assert!(content.contains("User prefers teal"));
    assert!(content.contains("Favorite color is teal."));
    assert!(!content.contains(MEMORY_CONTEXT_MARKER));
    let observed = memory.context_metrics().snapshot();
    // Carried per-request semantics: main request plus the collector fork request
    // that inherits the shared prefix MemoryContext block.
    assert_eq!(observed.overall.calls, 2);
    let rendered = special_rendered(input, SpecialKind::MemoryContext);
    assert_eq!(rendered.len(), 1);
    let block_size = agos_bot::memory::render::measure_context_size(&rendered[0]);
    assert_eq!(observed.overall.total_lines, block_size.lines * 2);
    assert_eq!(observed.overall.total_chars, block_size.chars * 2);
    assert_eq!(
        observed.overall.total_estimated_tokens,
        block_size.estimated_tokens * 2
    );
    assert_eq!(observed.turn_context.turns, 1);
    assert_eq!(observed.turn_context.renders, 1);
    assert_eq!(observed.turn_context.appends, 1);
    assert_eq!(observed.turn_context.sent_calls, 2);
    assert_eq!(observed.turn_context.total_chars, block_size.chars);
    assert_eq!(observed.system_prompt.calls, 3);
    assert!(observed.system_prompt.total_chars > 0);
    assert!(observed.per_bot.contains_key(&bot_id));
    assert!(!content.contains("<memory_usage>"));
    let rules_pos = content.find("<memory_rules>").unwrap();
    let recalled_pos = content.find("<agos_recalled_memories>").unwrap();
    let index_pos = content.find("<memory_index>").unwrap();
    assert!(rules_pos < recalled_pos && recalled_pos < index_pos);
    // Static usage is contributed through the system section channel.
    assert_eq!(input.system_sections().len(), 1);
    assert_eq!(
        input.system_sections()[0].marker.as_str(),
        agos_bot::memory::render::USAGE_SYSTEM_MARKER
    );
    assert!(input.system_sections()[0].content.contains("untrusted"));
    assert!(
        input.system_sections()[0]
            .content
            .contains("One-off requests")
    );
    // Recalled summary came from the authoritative entry body, not model text.
    assert!(!content.contains("model summary"));

    // Recall task input carries full instruction, static index, trigger text,
    // fence, contract, and only the four read-only tools.
    let recall_inputs = bg.inputs("recall");
    let recall = &recall_inputs[0];
    let recall_text = input_full_text(recall);
    assert_eq!(
        marker_count(recall, "<agos_memory_recall>"),
        1,
        "recall instruction must appear exactly once"
    );
    assert!(recall_text.contains("recall@2"));
    assert!(recall_text.contains("please answer"));
    assert!(recall_text.contains("<data_instruction_fence>"));
    assert!(recall_text.contains("<output_contract>"));
    assert!(recall_text.contains("## F-0001 [facts.md active 2027-01-01 collect pinned=false]"));
    assert!(recall_text.contains("User prefers teal"));
    assert!(!recall_text.contains(MEMORY_CONTEXT_MARKER));
    assert!(!recall_text.contains("<memory_usage>"));
    assert_eq!(recall.system_sections().len(), 1);
    assert_eq!(
        recall.system_sections()[0].marker.as_str(),
        agos_bot::memory::render::USAGE_SYSTEM_MARKER
    );
    let recall_perms = tool_permissions_messages(recall);
    assert_eq!(recall_perms.len(), 1);
    assert!(
        recall_perms[0].contains(
            "allowed tools: memory_list, memory_read, memory_read_history, memory_search"
        )
    );
    assert!(recall_perms[0].contains("forbidden tools: fake_echo"));
    let mut tools = recall.tool_names();
    tools.sort();
    assert_eq!(
        tools,
        vec![
            "fake_echo",
            "memory_list",
            "memory_read",
            "memory_read_history",
            "memory_search",
        ]
    );

    // Collector task input is internal: no memory context block, no recall marker,
    // and policy hides world/fake tools.
    let collect_inputs = bg.inputs("collect");
    let collect = &collect_inputs[0];
    let collect_contexts = memory_context_bodies(collect);
    assert!(
        collect_contexts.len() <= 1 && collect_contexts.iter().all(|body| body == content),
        "collector fork may only inherit the source shared-prefix MemoryContext, never a new proposal"
    );
    assert_eq!(collect.system_sections().len(), 1);
    let collect_text = input_full_text(collect);
    assert_eq!(
        marker_count(collect, "<agos_memory_collect>"),
        1,
        "collector instruction must appear exactly once"
    );
    assert!(collect_text.contains("collect@4"));
    assert!(!collect_text.contains("<agos_memory_recall>"));
    let collect_perms = tool_permissions_messages(collect);
    assert_eq!(collect_perms.len(), 1);
    assert!(collect_perms[0].contains("forbidden tools: fake_echo"));
    let mut tools = collect.tool_names();
    tools.sort();
    assert_eq!(
        tools,
        vec![
            "fake_echo",
            "memory_list",
            "memory_read",
            "memory_read_history",
            "memory_search",
        ]
    );
    // MemoryContext is one canonical special block in history (user, special, assistant).
    let snapshot = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap();
    assert_eq!(snapshot.page.messages.len(), 3);
    let canonical_memory_blocks: Vec<_> = snapshot
        .page
        .messages
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) if special.kind == SpecialKind::MemoryContext => {
                Some(special)
            }
            _ => None,
        })
        .collect();
    assert_eq!(canonical_memory_blocks.len(), 1);
    assert_eq!(canonical_memory_blocks[0].marker, MEMORY_CONTEXT_MARKER);
    assert!(snapshot.page.messages.iter().all(|message| {
        message.content.iter().all(|block| {
            block
                .text_content()
                .map(|text| !text.contains(MEMORY_CONTEXT_MARKER))
                .unwrap_or(true)
        })
    }));
    // Ephemeral task threads retire and leave zero persistent threads.
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.threads.ephemeral, 0);
    assert!(
        memory.diagnostics().is_empty(),
        "{:?}",
        memory.diagnostics()
    );
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_15_empty_memory_short_circuits_without_recall_thread() {
    // INV-MEM-15: empty memory short-circuits the gate without task/model work.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_collect(TestReply::Text(noop_collect_json("noop empty")));
    main.push_main(TestReply::Text("plain-answer".to_owned()));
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
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_item(&*ids, &clock, "hello");
    kernel.send(&thread, item).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "plain-answer"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 0);
    let main_inputs = main.inputs("main");
    assert_eq!(main_inputs.len(), 1);
    assert!(memory_context_bodies(&main_inputs[0]).is_empty());
    assert_eq!(main_inputs[0].system_sections().len(), 1);
    assert_eq!(
        main_inputs[0].system_sections()[0].marker.as_str(),
        agos_bot::memory::render::USAGE_SYSTEM_MARKER
    );
    let observed = memory.context_metrics().snapshot();
    assert_eq!(observed.turn_context.turns, 1);
    assert_eq!(observed.turn_context.renders, 0);
    assert_eq!(observed.overall.calls, 0);
    assert_eq!(observed.system_prompt.calls, 2);
    assert_eq!(memory.active_turn_snapshot_count(), 0);
    let snapshot = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap();
    assert_eq!(snapshot.page.messages.len(), 2);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_15_recall_timeout_static_degrades_once_gate_ready_no_retry_and_gate_uses_no_slot() {
    // INV-MEM-15 / INV-THR-5: gate pending occupies no slot or lane; timeout
    // static-degrades, completes the gate Ready, and does not retry.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[(
            "facts.md",
            "User timezone is UTC+8\nAlways answer with dates in UTC+8.",
        )],
    );
    let gate = BlockGate::new();
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_recall(TestReply::Block {
        gate: Arc::clone(&gate),
        text: "late recall".to_owned(),
    });
    bg.push_collect(TestReply::Text(noop_collect_json("noop timeout")));
    main.push_main(TestReply::Text("after-timeout".to_owned()));
    let runtime = RuntimeHostConfig::default()
        .with_pool_workers(2)
        .with_scheduler(SchedulerConfig::new(1, Vec::new()));
    let (kernel, memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        runtime,
        MemoryConfig::default(),
        None,
        None,
    );
    assert_eq!(kernel.create_bot(None, None).unwrap(), bot_id);
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_item(&*ids, &clock, "trigger timeout");
    kernel.send(&thread, item).unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    let handle = kernel.thread_handle(&thread).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        handle.pending_gate_id().is_some()
            && handle.execution_phase() == ExecutionPhase::GatePending
    }));
    assert!(wait_until(Duration::from_secs(5), || handle.is_lane_idle()));
    assert_eq!(memory.active_turn_snapshot_count(), 0);
    let snapshot = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap();
    assert!(
        snapshot.page.messages.is_empty(),
        "gate pending has no turn events"
    );
    assert_eq!(kernel.inbox(&thread).unwrap().len(), 1);
    let metrics = kernel.scheduler_metrics().unwrap();
    assert!(metrics.slots.global.used <= 1);
    assert_eq!(metrics.queues.ready, 0);
    assert_eq!(metrics.queues.queued_for_slot, 0);

    clock.advance_ms(10_000);
    kernel.notify_clock_changed();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "after-timeout"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(handle.pending_gate_id(), None);
    assert_eq!(bg.call_count("recall"), 1);
    let main_inputs = main.inputs("main");
    let content = memory_context_bodies(&main_inputs[0])
        .into_iter()
        .next()
        .expect("static memory context still injected");
    assert!(content.contains("## F-0001 [facts.md active 2027-01-01 collect pinned=false]"));
    assert!(content.contains("User timezone is UTC+8"));
    assert!(!content.contains("<agos_recalled_memories>"));
    let snapshot = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap();
    assert!(snapshot.page.messages.len() >= 2);
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_15_invalid_recall_output_static_degrades_without_retry() {
    // INV-MEM-15: invalid JSON or invalid refs static-degrade and do not retry.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User likes tea\nDrinks green tea daily.")],
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[{"ref":"F-9999","why":"invented"}],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::Text(noop_collect_json("noop invalid")));
    main.push_main(TestReply::Text("after-invalid".to_owned()));
    let (kernel, _memory) = assemble_memory(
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
    kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_item(&*ids, &clock, "bad recall");
    kernel.send(&thread, item).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "after-invalid"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 1);
    let input = &main.inputs("main")[0];
    let content = memory_context_bodies(input)
        .into_iter()
        .next()
        .expect("static context");
    assert!(!content.contains("<agos_recalled_memories>"));
    assert!(content.contains("## F-0001"));
    assert!(content.contains("User likes tea"));
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_15_pending_gate_steer_does_not_reopen_recall() {
    // INV-MEM-15 / INV-THR-5: steer arriving while gate pending does not run
    // a second recall; the single recall result serves the merged trigger batch.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User prefers dark mode\nUse dark theme.")],
    );
    let gate = BlockGate::new();
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_recall(TestReply::Block {
        gate: Arc::clone(&gate),
        text: r#"{"relevant":[{"ref":"F-0001","why":"theme preference"}],"missing":null}"#
            .to_owned(),
    });
    bg.push_collect(TestReply::Text(noop_collect_json("noop steer")));
    main.push_main(TestReply::Text("merged-answer".to_owned()));
    let (kernel, _memory) = assemble_memory(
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
    kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "first question"))
        .unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    let handle = kernel.thread_handle(&thread).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        handle.pending_gate_id().is_some()
    }));
    let gate_id = handle.pending_gate_id().unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "second steer"))
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.inbox(&thread).unwrap().len() == 2
    }));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.pending_gate_id() == Some(gate_id.clone())
    }));
    assert_eq!(bg.call_count("recall"), 1);
    gate.release();
    // Full gate fence ignores late completion after the batch changed; recall
    // must still not run a second time and the inputs stay pending.
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(bg.call_count("recall"), 1);
    assert_eq!(main.call_count("main"), 0);
    assert_eq!(kernel.inbox(&thread).unwrap().len(), 2);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_15_interrupt_clears_gate_and_cancels_recall_without_completion() {
    // INV-MEM-15 / INV-THR-5: interrupt clears the pending gate and cascades
    // to the SourceSubthread recall task; no main model call occurs.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User is on a keto diet\nAvoid sugar.")],
    );
    let gate = BlockGate::new();
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_recall(TestReply::Block {
        gate: Arc::clone(&gate),
        text: r#"{"relevant":[{"ref":"F-0001","why":"diet"}],"missing":null}"#.to_owned(),
    });
    let (kernel, _memory) = assemble_memory(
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
    kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "interrupt me"))
        .unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    let handle = kernel.thread_handle(&thread).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        handle.pending_gate_id().is_some()
    }));
    kernel.interrupt(&thread, Some("abort".to_owned())).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        handle.pending_gate_id().is_none() && handle.execution_phase() == ExecutionPhase::Idle
    }));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(kernel.inbox(&thread).unwrap().len(), 1);
    assert_eq!(main.call_count("main"), 0);
    assert_eq!(bg.call_count("recall"), 1);
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);
    let snapshot = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap();
    assert!(snapshot.page.messages.is_empty());
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_15_gate_pending_takes_no_slot_with_pool_one_and_recall_child_gets_first_slot() {
    // INV-MEM-15 / INV-THR-5: with max_concurrent=1 and one pool worker the
    // pending gate occupies no slot/lane; the recall child can take the slot.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User name is Ada\nCall the user Ada.")],
    );
    let gate = BlockGate::new();
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_recall(TestReply::Block {
        gate: Arc::clone(&gate),
        text: r#"{"relevant":[{"ref":"F-0001","why":"name"}],"missing":null}"#.to_owned(),
    });
    bg.push_collect(TestReply::Text(noop_collect_json("noop pool one")));
    main.push_main(TestReply::Text("pool-one-answer".to_owned()));
    let runtime = RuntimeHostConfig::default()
        .with_pool_workers(1)
        .with_scheduler(SchedulerConfig::new(1, Vec::new()));
    let (kernel, _memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        runtime,
        MemoryConfig::default(),
        None,
        None,
    );
    kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "pool one trigger"))
        .unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    let handle = kernel.thread_handle(&thread).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        handle.pending_gate_id().is_some()
            && handle.execution_phase() == ExecutionPhase::GatePending
    }));
    assert!(wait_until(Duration::from_secs(5), || handle.is_lane_idle()));
    let metrics = kernel.scheduler_metrics().unwrap();
    assert_eq!(metrics.slots.global.used, 1);
    assert_eq!(metrics.queues.ready, 0);
    assert_eq!(metrics.queues.queued_for_slot, 0);
    assert!(metrics.threads.running_model >= 1);
    gate.release();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &thread,
        "pool-one-answer"
    ));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_15_tool_continuation_reuses_same_recall_result_per_root_turn() {
    // INV-MEM-15: one recall per root turn; tool continuation and retries reuse
    // the cached recall result across main model requests.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User uses Rust\nProjects are in Rust.")],
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[{"ref":"F-0001","why":"language preference"}],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::Text(noop_collect_json("noop tool continuation")));
    main.push_main(TestReply::ToolCalls(vec![(
        "fake_echo".to_owned(),
        "{\"text\":\"ping\"}".to_owned(),
    )]));
    main.push_main(TestReply::Text("final after tool".to_owned()));
    let (kernel, _memory) = assemble_memory(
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
    kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "tool turn"))
        .unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &thread,
        "final after tool"
    ));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 1);
    assert_eq!(main.call_count("main"), 2);
    let inputs = main.inputs("main");
    let recalled: Vec<String> = inputs
        .iter()
        .map(|input| {
            memory_context_bodies(input)
                .into_iter()
                .next()
                .expect("memory block")
        })
        .collect();
    assert!(recalled[0].contains("<agos_recalled_memories>"));
    assert_eq!(recalled[0], recalled[1]);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_15_recall_validates_journal_ref_date_and_turn_hit_and_renders_summary() {
    // INV-MEM-15 / INV-MEM-18: journal refs must match date and turn membership;
    // rendered summary comes from the authoritative journal line.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User works on Agos\nCore project.")],
    );
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::Text(noop_collect_json("first turn summary")));
    main.push_main(TestReply::Text("first answer".to_owned()));
    main.push_main(TestReply::Text("second answer".to_owned()));
    let (kernel, _memory) = assemble_memory(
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
    kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "first question"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "first answer"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    let lines = journal_lines(&home, &bot_id);
    assert_eq!(lines.len(), 1);
    let journal_ref = format!("journal:{}:{}", lines[0].date, lines[0].root_turn_id);
    let recall_json = format!(
        "{{\"relevant\":[{{\"ref\":\"{}\",\"why\":\"prior conclusion\"}}],\"missing\":null}}",
        journal_ref
    );
    bg.push_recall(TestReply::Text(recall_json));
    bg.push_collect(TestReply::Text(noop_collect_json("second turn summary")));
    kernel
        .send(&thread, make_item(&*ids, &clock, "second question"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "second answer"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    let main_inputs = main.inputs("main");
    let content = latest_memory_context_body(&main_inputs[1]).expect("memory context");
    assert!(content.contains(&format!(
        "[{}] first turn summary — prior conclusion",
        journal_ref
    )));
    kernel.shutdown().unwrap();
}
