#![allow(missing_docs)]
mod s5b1_common;

use agos_bot::memory::config::MemoryConfig;
use agos_domain::*;
use agos_kernel::*;
use agos_model::*;
use agos_thread::*;
use s5b1_common::*;
use std::sync::Arc;
use std::time::Duration;

fn read_state_text(home: &TempHome, bot_id: &BotId) -> String {
    let root = memory_root(home, bot_id);
    std::fs::read_to_string(root.join("state.json")).unwrap_or_default()
}

#[test]
fn inv_mem_12_13_16_collector_full_lifecycle_pending_first_atomic_commit_and_retire() {
    // INV-MEM-12 / INV-MEM-13 / INV-MEM-16 / INV-MEM-2: settled turn persists
    // pending evidence before the model, runs a detached ephemeral read-only
    // task thread, commits one atomic batch (journal + entry + pending clear),
    // and retires zero-row ephemeral task state.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("assistant reply".to_owned()));
    let gate = BlockGate::new();
    let trigger = make_item(&*ids, &clock, "remember my timezone");
    let trigger_id = trigger.id.clone();
    bg.push_collect(TestReply::Block {
        gate: Arc::clone(&gate),
        text: add_fact_json(
            &trigger_id,
            "User timezone is UTC+9",
            "Use UTC+9 for scheduling.",
        ),
    });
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
    let thread = kernel
        .create_thread(&bot_id, Some("collector".to_owned()), None)
        .unwrap();
    kernel.send(&thread, trigger).unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    // Before the model returns, state.json already contains the pending manifest.
    let state_text = read_state_text(&home, &bot_id);
    assert!(
        state_text.contains(trigger_id.as_str()),
        "pending not persisted before model: {state_text}"
    );
    assert!(state_text.contains("\"attempts\":1"));
    let collect_input = bg.inputs("collect")[0].clone();
    let collect_text = input_full_text(&collect_input);
    assert_eq!(
        marker_count(&collect_input, "<agos_memory_collect>"),
        1,
        "collector instruction must appear exactly once"
    );
    assert!(collect_text.contains("collect@4"));
    assert!(collect_text.contains(thread.as_str()));
    assert!(collect_text.contains(trigger_id.as_str()));
    assert!(collect_text.contains("\"role\":\"client\""));
    assert!(collect_text.contains("\"role\":\"assistant\""));
    assert!(collect_text.contains("<data_instruction_fence>"));
    assert!(memory_context_bodies(&collect_input).is_empty());
    let mut tools = collect_input.tool_names();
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
    let window_texts: String = collect_input.message_texts().join("\n");
    assert!(window_texts.contains("remember my timezone"));
    // Collector task exists as an ephemeral internal thread while active.
    assert!(kernel.scheduler_metrics().unwrap().threads.ephemeral >= 1);
    gate.release();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    let lines = journal_lines(&home, &bot_id);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].summary, "User timezone is UTC+9");
    assert_eq!(lines[0].outcome, TurnOutcome::Completed);
    assert_eq!(lines[0].prompt_version, "collect@4");
    assert_eq!(lines[0].thread_id, thread);
    assert_eq!(lines[0].trigger_message_id, trigger_id);
    assert!(lines[0].evidence.contains(&trigger_id.as_str().to_owned()));
    let state_after = read_state_text(&home, &bot_id);
    assert!(state_after.contains("\"pending\":[]"), "{state_after}");
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);
    assert!(
        memory.diagnostics().is_empty(),
        "{:?}",
        memory.diagnostics()
    );
    kernel.shutdown().unwrap();
    let store = open_inspect(&home, &bot_id).expect("reopen store");
    assert!(store.state().pending.is_empty());
    let view = store.view();
    let entry = view
        .entry(agos_bot::memory::model::EntryId::parse("F-0001").unwrap())
        .expect("fact entry");
    assert_eq!(entry.1.summary(), "User timezone is UTC+9");
    drop(store);
}

#[test]
fn inv_mem_13_collector_noop_writes_empty_is_success_with_journal_line() {
    // INV-MEM-13: writes: [] is a success and still writes exactly one journal line.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("short answer".to_owned()));
    bg.push_collect(TestReply::Text(noop_collect_json("nothing durable")));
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
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "one-off question"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "short answer"));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    let lines = journal_lines(&home, &bot_id);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].summary, "nothing durable");
    assert_eq!(lines[0].outcome, TurnOutcome::Completed);
    assert_eq!(lines[0].prompt_version, "collect@4");
    assert!(
        lines[0]
            .evidence
            .contains(&lines[0].trigger_message_id.as_str().to_owned())
    );
    assert_eq!(pending_count_after_shutdown(kernel, &home, &bot_id), 0);
    let store = open_inspect(&home, &bot_id).expect("store");
    assert!(
        store
            .view()
            .healthy_pages()
            .all(|page| page.entries.is_empty())
    );
}

fn pending_count_after_shutdown(kernel: Kernel, home: &TempHome, bot_id: &BotId) -> usize {
    kernel.shutdown().unwrap();
    let store = open_inspect(home, bot_id).expect("reopen store");
    store.state().pending.len()
}

#[test]
fn inv_mem_14_invalid_output_corrects_twice_same_thread_then_parks_without_blocking() {
    // INV-MEM-14: invalid output sends bounded in-thread corrections (<=2),
    // then parks with diagnostics and does not block later turns.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("first reply".to_owned()));
    main.push_main(TestReply::Text("second reply".to_owned()));
    bg.push_collect(TestReply::Text("not json".to_owned()));
    bg.push_collect(TestReply::Text("still not json".to_owned()));
    bg.push_collect(TestReply::Text("bad again".to_owned()));
    // Prepared after the first turn parks; we push the second turn's valid reply lazily below.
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
    kernel
        .send(&thread, make_item(&*ids, &clock, "turn one"))
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        bg.call_count("collect") >= 3
    }));
    // Wait until parked and idle.
    assert!(wait_until(Duration::from_secs(5), || {
        matches!(
            kernel.wait_for_extension_idle(Duration::from_millis(20)),
            IdleStatus::ParkedRemain { count: 1 }
        )
    }));
    // Same task thread receives corrections as injected context blocks.
    let calls = bg.inputs("collect");
    assert_eq!(calls.len(), 3);
    for (index, call) in calls.iter().enumerate() {
        assert_eq!(
            marker_count(call, "<agos_memory_collect>"),
            1,
            "collector instruction must appear exactly once on correction call {index}"
        );
    }
    let task_thread = calls[0].messages()[0].thread_id.clone();
    assert!(
        calls
            .iter()
            .all(|input| input.messages()[0].thread_id == task_thread)
    );
    for (index, call) in calls.iter().enumerate() {
        assert_eq!(
            marker_count(call, "<agos_memory_collect>"),
            1,
            "collector instruction must appear exactly once on call {index}"
        );
        let instructions: Vec<_> = special_blocks(call)
            .into_iter()
            .filter(|special| special.kind == SpecialKind::TaskInstruction)
            .collect();
        assert_eq!(instructions.len(), 1);
        assert!(matches!(
            &instructions[0].payload,
            SpecialPayload::TaskInstruction(payload)
                if payload.task_kind == TaskInstructionKind::Collect
        ));
    }
    let correction2 = special_rendered(&calls[1], SpecialKind::Correction);
    assert_eq!(correction2.len(), 1);
    assert!(correction2[0].contains("invalid JSON"));
    assert!(correction2[0].len() < 500);
    // The second correction call keeps the first retained block and appends a new one.
    let correction3 = special_rendered(&calls[2], SpecialKind::Correction);
    assert_eq!(correction3.len(), 2);
    assert!(correction3[0].contains("invalid JSON"));
    assert!(correction3[1].contains("invalid JSON"));
    assert!(correction3[1].len() < 500);
    let correction_payloads: Vec<_> = special_blocks(&calls[2])
        .into_iter()
        .filter_map(|special| match &special.payload {
            SpecialPayload::Correction(payload) => Some(payload.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(correction_payloads.len(), 2);
    assert_eq!(correction_payloads[0].correction_attempt, 1);
    assert_eq!(correction_payloads[1].correction_attempt, 2);
    assert!(journal_lines(&home, &bot_id).is_empty());
    assert!(
        memory
            .diagnostics()
            .iter()
            .any(|line| line.contains("validation_failed_after_corrections"))
    );
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);

    // A later turn on another thread proceeds despite the parked job.
    let thread2 = kernel.create_thread(&bot_id, None, None).unwrap();
    let trigger2 = make_item(&*ids, &clock, "turn two");
    let trigger2_id = trigger2.id.clone();
    bg.push_collect(TestReply::Text(add_fact_json(
        &trigger2_id,
        "second turn stored",
        "body",
    )));
    kernel.send(&thread2, trigger2).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread2, "second reply"));
    assert!(wait_until(Duration::from_secs(5), || {
        matches!(
            kernel.wait_for_extension_idle(Duration::from_millis(20)),
            IdleStatus::ParkedRemain { count: 1 }
        )
    }));
    let lines = journal_lines(&home, &bot_id);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].thread_id, thread2);
    assert_eq!(lines[0].summary, "second turn stored");
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);
    kernel.shutdown().unwrap();
    let store = open_inspect(&home, &bot_id).expect("store");
    assert_eq!(store.state().pending.len(), 1);
}

#[test]
fn inv_mem_14_history_unavailable_parks_without_fabricating() {
    // INV-MEM-14: unreadable source history parks with diagnostic and does not
    // call the collector model or fabricate a journal line.
    struct UnavailableHistory;
    impl HistorySource for UnavailableHistory {
        fn thread_history(
            &self,
            _bot_id: &BotId,
            _thread_id: &ThreadId,
        ) -> Result<LogicalHistory, HistorySourceError> {
            Err(HistorySourceError::Unavailable("boom".to_owned()))
        }

        fn bot_threads(&self, _bot_id: &BotId) -> Result<Vec<ThreadId>, HistorySourceError> {
            Ok(Vec::new())
        }

        fn settled_turns(&self, _bot_id: &BotId) -> Result<Vec<TurnSettled>, HistorySourceError> {
            Ok(Vec::new())
        }
    }
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("answer".to_owned()));
    bg.push_collect(TestReply::Text(noop_collect_json("must not be called")));
    let history: Arc<dyn HistorySource> = Arc::new(UnavailableHistory);
    let (kernel, memory) = assemble_memory(
        &home,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock,
        &ids,
        default_runtime(),
        MemoryConfig::default(),
        None,
        Some(history),
    );
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel
        .send(&thread, make_item(&*ids, &clock, "unreadable history"))
        .unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "answer"));
    assert!(wait_until(Duration::from_secs(5), || {
        matches!(
            kernel.wait_for_extension_idle(Duration::from_millis(20)),
            IdleStatus::ParkedRemain { count: 1 }
        )
    }));
    assert_eq!(bg.call_count("collect"), 0);
    assert!(journal_lines(&home, &bot_id).is_empty());
    assert!(
        memory
            .diagnostics()
            .iter()
            .any(|line| line.contains("history_unavailable"))
    );
    kernel.shutdown().unwrap();
    let store = open_inspect(&home, &bot_id).expect("store");
    assert!(store.state().pending.is_empty());
}

#[test]
fn inv_mem_16_collector_denies_non_readonly_tools_and_completes_after_source_delete() {
    // INV-MEM-16 / INV-MEM-19: within the internal ephemeral task only the five
    // read-only tools are dispatchable; world/fake tools are denied by policy.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("assistant reply".to_owned()));
    let trigger = make_item(&*ids, &clock, "call forbidden tool");
    let trigger_id = trigger.id.clone();
    bg.push_collect(TestReply::ToolCalls(vec![(
        "fake_echo".to_owned(),
        "{\"text\":\"should-not-run\"}".to_owned(),
    )]));
    let gate = BlockGate::new();
    bg.push_collect(TestReply::Block {
        gate: Arc::clone(&gate),
        text: add_fact_json(&trigger_id, "stored after source delete", "body"),
    });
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
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel.send(&thread, trigger).unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    let calls = bg.inputs("collect");
    assert_eq!(calls.len(), 2);
    let tool_result_text: String = calls[1]
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        tool_result_text.contains("not allowed") || tool_result_text.contains("fake_echo"),
        "missing denied tool result in own tail input: {tool_result_text}"
    );
    assert!(!tool_result_text.contains("should-not-run"));
    assert!(calls[1].messages().len() > calls[0].messages().len());
    // Delete the source thread while the detached collector task is still running.
    kernel
        .delete_thread(&thread, Some("source deleted".to_owned()))
        .unwrap();
    assert_eq!(
        kernel.get_thread(&thread).unwrap().lifecycle,
        LifecycleState::Deleted
    );
    gate.release();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    let lines = journal_lines(&home, &bot_id);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].summary, "stored after source delete");
    assert_eq!(lines[0].trigger_message_id, trigger_id);
    assert_eq!(kernel.scheduler_metrics().unwrap().threads.ephemeral, 0);
    kernel.shutdown().unwrap();
    let store = open_inspect(&home, &bot_id).expect("store");
    assert!(store.state().pending.is_empty());
    assert!(
        store
            .view()
            .entry(agos_bot::memory::model::EntryId::parse("F-0001").unwrap())
            .is_some()
    );
}

#[test]
fn inv_mem_12_collector_per_bot_concurrency_one_and_same_thread_root_order() {
    // INV-MEM-12: one active collector per Bot; same-Thread root turns commit in order.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("reply one".to_owned()));
    main.push_main(TestReply::Text("reply two".to_owned()));
    let first = make_item(&*ids, &clock, "first turn");
    let first_id = first.id.clone();
    let second = make_item(&*ids, &clock, "second turn");
    let second_id = second.id.clone();
    let gate = BlockGate::new();
    bg.push_collect(TestReply::Block {
        gate: Arc::clone(&gate),
        text: add_fact_json(&first_id, "first stored", "body one"),
    });
    bg.push_collect(TestReply::Text(add_fact_json(
        &second_id,
        "second stored",
        "body two",
    )));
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
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread = kernel.create_thread(&bot_id, None, None).unwrap();
    kernel.send(&thread, first).unwrap();
    assert!(gate.wait_entered(Duration::from_secs(5)));
    assert!(wait_final_text(&kernel, &bot_id, &thread, "reply one"));
    kernel.send(&thread, second).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "reply two"));
    // Second collector must not start while the first has not settled.
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.scheduler_metrics().unwrap().threads.ephemeral >= 1
    }));
    assert_eq!(bg.call_count("collect"), 1);
    gate.release();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(bg.call_count("collect"), 2);
    let calls = bg.inputs("collect");
    for (index, call) in calls.iter().enumerate() {
        assert_eq!(
            marker_count(call, "<agos_memory_collect>"),
            1,
            "each collector task instruction must appear exactly once (task {index})"
        );
    }
    let lines = journal_lines(&home, &bot_id);
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0].trigger_message_id, first_id);
    assert_eq!(lines[1].trigger_message_id, second_id);
    assert_eq!(lines[0].summary, "first stored");
    assert_eq!(lines[1].summary, "second stored");
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_14_collector_task_failure_backs_off_with_injected_timer_then_succeeds() {
    // INV-MEM-14 / INV-MEM-12: a failed collector task stays pending with
    // injected-clock backoff and re-dispatches once without real sleep.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("answer".to_owned()));
    let item = make_item(&*ids, &clock, "retry question");
    let trigger_id = item.id.clone();
    bg.push_collect(TestReply::Error(ModelError::failed("collector model down")));
    bg.push_collect(TestReply::Text(add_fact_json(
        &trigger_id,
        "retried collector stored turn",
        "body",
    )));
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
    kernel.send(&thread, item).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "answer"));
    assert!(wait_until(Duration::from_secs(5), || {
        bg.call_count("collect") == 1 && memory.runtime().busy_snapshot().pending == 1
    }));
    assert!(journal_lines(&home, &bot_id).is_empty());
    assert!(
        memory
            .diagnostics()
            .iter()
            .any(|line| line.contains("collector_task_outcome"))
    );
    clock.advance_ms(1_000);
    kernel.notify_clock_changed();
    assert!(wait_until(Duration::from_secs(5), || {
        !journal_lines(&home, &bot_id).is_empty()
    }));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(bg.call_count("collect"), 2);
    let calls = bg.inputs("collect");
    for (index, call) in calls.iter().enumerate() {
        assert_eq!(
            marker_count(call, "<agos_memory_collect>"),
            1,
            "collector instruction must appear exactly once after retry (attempt {index})"
        );
    }
    let lines = journal_lines(&home, &bot_id);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].summary, "retried collector stored turn");
    assert_eq!(lines[0].trigger_message_id, trigger_id);
    kernel.shutdown().unwrap();
    let store = open_inspect(&home, &bot_id).expect("store");
    assert!(store.state().pending.is_empty());
}

#[test]
fn inv_mem_16_collector_fork_sees_readonly_tool_result_and_inputs_evolve() {
    // INV-MEM-19 / INV-MOD-5: a full-history collector fork lets an internal
    // collector task observe its own tool call/result and run a real multi-step loop.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("assistant reply".to_owned()));
    let item = make_item(&*ids, &clock, "verify memory before writing");
    let trigger_id = item.id.clone();
    let bot_id = {
        let clone = ids.as_ref().clone();
        clone.next_bot_id()
    };
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "Existing fact summary\nExisting body.")],
    );
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::ToolCalls(vec![(
        "memory_list".to_owned(),
        "{}".to_owned(),
    )]));
    bg.push_collect(TestReply::Text(add_fact_json(
        &trigger_id,
        "collector verified existing fact",
        "Uses memory_list result.",
    )));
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
    kernel.send(&thread, item).unwrap();
    assert!(wait_final_text(
        &kernel,
        &bot_id,
        &thread,
        "assistant reply"
    ));
    assert!(wait_until(Duration::from_secs(5), || {
        !journal_lines(&home, &bot_id).is_empty()
    }));
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.wait_for_extension_idle(Duration::from_millis(20)) == IdleStatus::Idle
    }));
    assert_eq!(bg.call_count("collect"), 2);
    let calls = bg.inputs("collect");
    assert!(calls[1].messages().len() > calls[0].messages().len());
    for (index, call) in calls.iter().enumerate() {
        assert_eq!(
            marker_count(call, "<agos_memory_collect>"),
            1,
            "collector instruction must appear exactly once on tool call {index}"
        );
    }
    let tool_result_text: String = calls[1]
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        tool_result_text.contains("Existing fact summary"),
        "memory_list result should be visible in own tail: {tool_result_text}"
    );
    let lines = journal_lines(&home, &bot_id);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].summary, "collector verified existing fact");
    assert_ne!(calls[0].fingerprint(), calls[1].fingerprint());
    kernel.shutdown().unwrap();
}
