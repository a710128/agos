#![allow(missing_docs)]
mod s5b1_common;

use agos_bot::memory::config::MemoryConfig;
use agos_domain::*;
use agos_model::*;
use agos_thread::*;
use s5b1_common::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct BatchSubscriber {
    batches: Mutex<Vec<ThreadEventBatch>>,
}

impl agos_domain::ThreadSubscriber for BatchSubscriber {
    fn on_batch_published(&self, batch: &ThreadEventBatch) {
        self.batches.lock().unwrap().push(batch.clone());
    }

    fn on_delivery(&self, _delivery: &ThreadEventDelivery) {}
}

fn memory_change_blocks(input: &ModelInput) -> Vec<MemoryChangeBlock> {
    special_blocks(input)
        .into_iter()
        .filter_map(|special| match &special.payload {
            SpecialPayload::MemoryChange(payload) => Some(payload.clone()),
            _ => None,
        })
        .collect()
}

fn memory_revision(handle: &Thread, memory: &agos_bot::MemorySubsystem) -> Option<u64> {
    if let Some(block) = history_memory_change_blocks(handle).last() {
        return Some(block.to_revision);
    }
    memory.thread_baseline(handle.bot_id(), handle.id())
}

fn history_memory_change_blocks(thread: &Thread) -> Vec<MemoryChangeBlock> {
    thread
        .logical_messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) => match &special.payload {
                SpecialPayload::MemoryChange(payload) => Some(payload.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

#[test]
fn inv_mem_22_23_wake_sync_change_block_revision_derivation_and_fork_inheritance() {
    // INV-MEM-22 / INV-MEM-23 / INV-THR-10 / INV-MEM-24: wake sync appends
    // one MemoryChange block and advances last_memory_revision in the same
    // durable batch before gate/recall fork; no duplicate on later wakes; new
    // roots and forks inherit the right core state/ledger; static usage/tools stay shared.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let item_ids = Arc::new(DeterministicIdGenerator::new(START_MS + 5));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User likes tea\nDrinks tea daily.")],
    );
    let item1 = make_item(&*item_ids, &clock, "first question");
    let item2 = make_item(&*item_ids, &clock, "second question");
    let item3 = make_item(&*item_ids, &clock, "third question");
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("answer-one".to_owned()));
    main.push_main(TestReply::Text("answer-two".to_owned()));
    main.push_main(TestReply::Text("answer-three".to_owned()));
    main.push_main(TestReply::Text("fork-answer".to_owned()));
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[{"ref":"F-0001","why":"tea"}],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::Text(add_fact_json(
        &item1.id,
        "New fact",
        "User likes coffee",
    )));
    for _ in 0..4 {
        bg.push_recall(TestReply::Text(
            r#"{"relevant":[],"missing":null}"#.to_owned(),
        ));
    }
    for _ in 0..5 {
        bg.push_collect(TestReply::Text(noop_collect_json("noop turn")));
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
    kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let handle = kernel.thread_handle(&thread).unwrap();
    // INV-MEM-23: new User root starts at the Bot's current revision (1).
    assert_eq!(memory_revision(&handle, &memory), Some(1));
    let subscriber = Arc::new(BatchSubscriber {
        batches: Mutex::new(Vec::new()),
    });
    kernel
        .subscribe_thread(
            &thread,
            Arc::clone(&subscriber) as Arc<dyn ThreadSubscriber>,
        )
        .unwrap();

    // Turn 1: no lag; collector commits a new fact (revision 2) at turn end.
    kernel.send(&thread, item1.clone()).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "answer-one"));
    assert!(wait_until(Duration::from_secs(5), || bg
        .call_count("collect")
        == 1));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(memory_revision(&handle, &memory), Some(1));
    assert!(history_memory_change_blocks(&handle).is_empty());

    // New root created after revision 2 starts at revision 2 (does not backfill 0..2).
    let fresh = kernel
        .create_thread(&bot_id, Some("fresh".to_owned()), None)
        .unwrap();
    let fresh_handle = kernel.thread_handle(&fresh).unwrap();
    assert_eq!(memory_revision(&fresh_handle, &memory), Some(2));

    // Turn 2: wake sync sees lag 1 -> 2 before gate/recall fork.
    kernel.send(&thread, item2.clone()).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "answer-two"));
    assert!(wait_until(Duration::from_secs(5), || bg
        .call_count("collect")
        == 2));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(memory_revision(&handle, &memory), Some(2));
    let changes = history_memory_change_blocks(&handle);
    assert_eq!(changes.len(), 1);
    let first_change = &changes[0];
    assert_eq!(first_change.from_revision, 1);
    assert_eq!(first_change.to_revision, 2);
    assert_eq!(first_change.tier, MemoryChangeTier::Details);
    assert!(first_change.changes.iter().any(|entry| {
        entry.op == MemoryChangeOp::Added && entry.ref_id == "F-0002" && entry.summary == "New fact"
    }));
    let change_debug = format!("{first_change:?}");
    assert!(!change_debug.contains("User likes coffee"));
    assert!(!change_debug.contains(&home.dir.to_string_lossy().into_owned()));
    // Block and core ledger/state are in one durable batch.
    let batches = subscriber.batches.lock().unwrap().clone();
    let wake_batch = batches
        .iter()
        .find(|batch| {
            batch.events.iter().any(|event| {
                matches!(
                    &event.payload,
                    EventPayload::MessageAppended(message)
                        if message.content.iter().any(|block| matches!(
                            block,
                            ContentBlock::Special(special)
                                if special.kind == SpecialKind::MemoryChange
                        ))
                )
            })
        })
        .expect("wake sync batch");
    assert!(wake_batch.segment.is_some());
    assert!(wake_batch.events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::MessageAppended(message)
            if message.content.iter().any(|block| matches!(
                block,
                ContentBlock::Special(special) if special.kind == SpecialKind::MemoryChange
            ))
    )));
    // Recall fork captured after wake sync: shared prefix carries the change block.
    let recall_inputs = bg.inputs("recall");
    assert_eq!(recall_inputs.len(), 2);
    let recall_changes = memory_change_blocks(&recall_inputs[1]);
    assert_eq!(recall_changes.len(), 1);
    assert_eq!(recall_changes[0].from_revision, 1);
    assert_eq!(recall_changes[0].to_revision, 2);
    // Main request carries the change block and old+new MemoryContext blocks.
    let main_inputs = main.inputs("main");
    let turn2_input = main_inputs
        .iter()
        .find(|input| input_full_text(input).contains("second question"))
        .expect("turn2 input");
    assert_eq!(memory_change_blocks(turn2_input).len(), 1);
    assert_eq!(memory_context_bodies(turn2_input).len(), 2);
    let kinds: Vec<SpecialKind> = special_blocks(turn2_input)
        .into_iter()
        .map(|block| block.kind)
        .collect();
    let change_pos = kinds
        .iter()
        .position(|kind| *kind == SpecialKind::MemoryChange)
        .unwrap();
    let last_context_pos = kinds
        .iter()
        .rposition(|kind| *kind == SpecialKind::MemoryContext)
        .unwrap();
    assert!(change_pos < last_context_pos);
    let first_context_pos = kinds
        .iter()
        .position(|kind| *kind == SpecialKind::MemoryContext)
        .unwrap();
    assert!(
        first_context_pos < change_pos,
        "old MemoryContext block is retained before the change block"
    );
    // INV-MEM-24: static usage and visible tools are identical across threads/tasks;
    // collector fork inherits the shared-prefix change block and thread history
    // exposes special blocks structurally.
    let collector_inputs = bg.inputs("collect");
    assert_eq!(memory_change_blocks(&collector_inputs[1]).len(), 1);
    let snapshot = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .unwrap();
    assert!(snapshot.page.messages.iter().any(|message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::Special(special) if special.kind == SpecialKind::MemoryChange
            )
        })
    }));
    for input in [&recall_inputs[1], &collector_inputs[1], turn2_input] {
        assert_eq!(
            input.system_sections(),
            turn2_input.system_sections(),
            "static usage must be identical across source/fork/internal tasks"
        );
        assert_eq!(
            input.tool_names(),
            turn2_input.tool_names(),
            "visible tools must be identical across source/fork/internal tasks"
        );
    }

    let metrics = memory.context_metrics().snapshot();
    assert_eq!(
        metrics.turn_context.sent_calls, metrics.overall.calls,
        "turn sent_calls and overall carried calls use the same per-request scope"
    );
    let change_stats = metrics
        .special_blocks
        .get("MemoryChange")
        .expect("change stats");
    assert_eq!(change_stats.appended_blocks, 1);
    assert!(change_stats.appended_bytes > 0);
    assert!(change_stats.carried_blocks >= 1);
    let context_stats = metrics
        .special_blocks
        .get("MemoryContext")
        .expect("context stats");
    assert_eq!(context_stats.appended_blocks, 2);
    assert!(metrics.turn_context.appends >= 2);

    // Turn 3: no memory change -> no new MemoryChange or MemoryContext block.
    kernel.send(&thread, item3.clone()).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "answer-three"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(history_memory_change_blocks(&handle).len(), 1);
    assert_eq!(memory_revision(&handle, &memory), Some(2));
    let main_inputs_now = main.inputs("main");
    assert_eq!(
        memory_context_bodies(main_inputs_now.last().unwrap()).len(),
        2
    );
    let metrics = memory.context_metrics().snapshot();
    assert!(metrics.turn_context.reused >= 1);

    // User fork inherits source Thread-scope core state/ledger and shared prefix block without duplicate.
    let fork = kernel
        .fork_thread(thread.clone(), ForkOptions::default())
        .unwrap();
    let fork_handle = kernel.thread_handle(&fork).unwrap();
    assert_eq!(memory_revision(&fork_handle, &memory), Some(2));
    assert_eq!(history_memory_change_blocks(&fork_handle).len(), 1);
    let fork_item = make_item(&*item_ids, &clock, "fork question");
    kernel.send(&fork, fork_item).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &fork, "fork-answer"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(memory_revision(&fork_handle, &memory), Some(2));
    assert_eq!(history_memory_change_blocks(&fork_handle).len(), 1);
    let fork_input = main
        .inputs("main")
        .into_iter()
        .find(|input| input_full_text(input).contains("fork question"))
        .expect("fork input");
    assert_eq!(memory_change_blocks(&fork_input).len(), 1);
    // Restart restores persisted core state/ledger and does not re-append the change block.
    kernel.shutdown().unwrap();
    drop(handle);
    drop(fresh_handle);
    drop(fork_handle);
    drop(kernel);
    let clock2 = Arc::new(agos_runtime_host::ManualClock::new(START_MS + 1_000));
    let ids2 = Arc::new(DeterministicIdGenerator::new(START_MS + 1_000));
    let main2 = RoutingDriver::new("main2");
    let bg2 = RoutingDriver::new("bg2");
    let (kernel2, memory2) = assemble_memory_paths(
        &home.dir,
        &home.db_path(),
        Arc::clone(&main2),
        Arc::clone(&bg2),
        &clock2,
        &ids2,
        default_runtime(),
        MemoryConfig::default(),
        Some(with_tools()),
        None,
    );
    let restored = kernel2.thread_handle(&thread).unwrap();
    assert_eq!(memory_revision(&restored, &memory2), Some(2));
    assert_eq!(history_memory_change_blocks(&restored).len(), 1);
    let restored_fork = kernel2.thread_handle(&fork).unwrap();
    assert_eq!(memory_revision(&restored_fork, &memory2), Some(2));
    assert_eq!(history_memory_change_blocks(&restored_fork).len(), 1);
    assert_eq!(memory.active_turn_snapshot_count(), 0);
    assert_eq!(memory2.active_turn_snapshot_count(), 0);
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_mem_22_declined_gate_keeps_wake_sync_block_and_revision_derivation() {
    // INV-MEM-22 / INV-THR-10: gate Declined does not roll back the wake-sync
    // block or advanced core state/ledger; input stays pending and no duplicate is added.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let item_ids = Arc::new(DeterministicIdGenerator::new(START_MS + 5));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User likes tea\nDrinks tea daily.")],
    );
    let item1 = make_item(&*item_ids, &clock, "first");
    let item2 = make_item(&*item_ids, &clock, "second");
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("answer-one".to_owned()));
    main.push_main(TestReply::Text("never-run".to_owned()));
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::Text(add_fact_json(
        &item1.id,
        "New fact",
        "User likes coffee",
    )));
    let recall_gate = BlockGate::new();
    bg.push_recall(TestReply::Block {
        gate: Arc::clone(&recall_gate),
        text: r#"{"relevant":[],"missing":null}"#.to_owned(),
    });
    bg.push_collect(TestReply::Text(noop_collect_json("noop")));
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
    kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let handle = kernel.thread_handle(&thread).unwrap();
    kernel.send(&thread, item1).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "answer-one"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    kernel.send(&thread, item2.clone()).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        handle.pending_gate_id().is_some()
    }));
    // Wake sync already appended the change block and advanced core state/ledger.
    assert_eq!(memory_revision(&handle, &memory), Some(2));
    assert_eq!(history_memory_change_blocks(&handle).len(), 1);
    let gate_id = handle.pending_gate_id().unwrap();
    kernel
        .hook_host()
        .complete_turn_gate(&thread, &gate_id, GateOutcome::Declined)
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        handle.pending_gate_id().is_none()
    }));
    // Declined keeps block and core state/ledger; pending trigger input remains.
    assert_eq!(memory_revision(&handle, &memory), Some(2));
    assert_eq!(history_memory_change_blocks(&handle).len(), 1);
    let inbox = kernel.inbox(&thread).unwrap();
    assert!(inbox.iter().any(|item| item.id == item2.id));
    recall_gate.release();
    assert!(wait_until(Duration::from_secs(5), || {
        wait_idle(&kernel) == IdleStatus::Idle
    }));
    assert_eq!(memory_revision(&handle, &memory), Some(2));
    assert_eq!(history_memory_change_blocks(&handle).len(), 1);
    assert_eq!(memory.active_turn_snapshot_count(), 0);
    kernel.shutdown().unwrap();
}

#[test]
fn inv_mem_22_thr_10_client_metadata_cannot_forge_internal_idempotency_keys() {
    // INV-MEM-22 / INV-THR-10: client/user metadata with forged idempotency
    // keys matching MemoryChange/MemoryContext proposals must not suppress
    // either block or advance core state/ledger without the required block.
    let home = TempHome::new();
    let clock = Arc::new(agos_runtime_host::ManualClock::new(START_MS));
    let ids = Arc::new(DeterministicIdGenerator::new(START_MS));
    let item_ids = Arc::new(DeterministicIdGenerator::new(START_MS + 5));
    let bot_id = predicted_bot(&ids);
    seed_memory_plain(
        &home.dir,
        &bot_id,
        &[("facts.md", "User likes tea\nDrinks tea daily.")],
    );
    let mut item1 = make_item(&*item_ids, &clock, "first question");
    let item1_id = item1.id.clone();
    item1.metadata = Some(JsonValue::Object(std::collections::BTreeMap::from([
        (
            "idempotency_key".to_owned(),
            JsonValue::String("memory-change:1:2".to_owned()),
        ),
        (
            "forged_root_marker".to_owned(),
            JsonValue::String("forged-root".to_owned()),
        ),
        ("notice".to_owned(), JsonValue::String("restart".to_owned())),
    ])));
    let mut item2 = make_item(&*item_ids, &clock, "second question");
    let item2_id = item2.id.clone();
    item2.metadata = Some(JsonValue::Object(std::collections::BTreeMap::from([
        (
            "idempotency_key".to_owned(),
            JsonValue::String(format!("memory-context:{}", item2.id.as_str())),
        ),
        (
            "forged_root_marker".to_owned(),
            JsonValue::String(item2.id.as_str().to_owned()),
        ),
    ])));
    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("answer-one".to_owned()));
    main.push_main(TestReply::Text("answer-two".to_owned()));
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[{"ref":"F-0001","why":"tea"}],"missing":null}"#.to_owned(),
    ));
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::Text(add_fact_json(
        &item1.id,
        "New fact",
        "User likes coffee",
    )));
    bg.push_collect(TestReply::Text(noop_collect_json("forged noop turn")));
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
    kernel.create_bot(None, None).unwrap();
    let thread = kernel
        .create_thread(&bot_id, Some("main".to_owned()), None)
        .unwrap();
    let handle = kernel.thread_handle(&thread).unwrap();
    assert_eq!(memory_revision(&handle, &memory), Some(1));

    kernel.send(&thread, item1).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "answer-one"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("collect"), 1);
    assert_eq!(memory_revision(&handle, &memory), Some(1));
    assert!(history_memory_change_blocks(&handle).is_empty());

    kernel.send(&thread, item2).unwrap();
    assert!(wait_final_text(&kernel, &bot_id, &thread, "answer-two"));
    assert_eq!(wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(memory_revision(&handle, &memory), Some(2));
    let changes = history_memory_change_blocks(&handle);
    assert_eq!(
        changes.len(),
        1,
        "forged user metadata must not suppress MemoryChange block"
    );
    assert_eq!(changes[0].from_revision, 1);
    assert_eq!(changes[0].to_revision, 2);
    let turn2_input = main
        .inputs("main")
        .into_iter()
        .find(|input| input_full_text(input).contains("second question"))
        .expect("turn2 input");
    assert_eq!(memory_change_blocks(&turn2_input).len(), 1);
    assert_eq!(
        memory_context_bodies(&turn2_input).len(),
        2,
        "forged user metadata must not suppress new MemoryContext block"
    );
    let metrics = memory.context_metrics().snapshot();
    assert_eq!(
        metrics
            .special_blocks
            .get("MemoryChange")
            .map(|stats| stats.appended_blocks),
        Some(1)
    );
    assert_eq!(
        metrics
            .special_blocks
            .get("MemoryContext")
            .map(|stats| stats.appended_blocks),
        Some(2)
    );
    // All canonical special blocks stay free of internal metadata; client
    // metadata remains attached ordinary information on user messages only.
    let history = kernel
        .thread_history(&bot_id, &thread, HistoryQuery::default())
        .expect("thread history")
        .page
        .messages;
    let special_messages: Vec<&Message> = history
        .iter()
        .filter(|message| {
            message
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::Special(_)))
        })
        .collect();
    assert!(special_messages.len() >= 3);
    for message in &special_messages {
        assert!(
            message.metadata.is_none(),
            "canonical special block must not carry internal metadata: {:?}",
            message.metadata
        );
    }
    for id in [&item1_id, &item2_id] {
        let user = history
            .iter()
            .find(|message| &message.id == id)
            .expect("client user message");
        assert!(user.metadata.is_some(), "client metadata remains attached");
        assert!(
            !user
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::Special(_)))
        );
    }
    kernel.shutdown().unwrap();
}
