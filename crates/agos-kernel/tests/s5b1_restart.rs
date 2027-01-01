#![allow(missing_docs)]
mod s5b1_common;
mod support;

use agos_bot::memory::config::MemoryConfig;
use agos_domain::*;
use agos_model::*;
use agos_storage::Storage;
use agos_thread::*;
use s5b1_common::{self as common, RoutingDriver, TestReply, noop_collect_json};
use std::sync::Arc;
use support::{
    START_MS, TempDb, deterministic_ids, enqueue_bot_event, enqueue_segment, manual_clock,
    model_requested_event, thread_created_event, user_delivery_events,
};

#[test]
fn inv_mem_15_restart_open_root_static_degrades_and_next_user_turn_runs_gate() {
    // INV-MEM-15: after restart an auto-resumed open root turn gets static
    // degradation (no cached recall result, no recall task); a new user turn
    // runs the normal gate and injects recalled memories.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let bot_id = ids.next_bot_id();
    let thread_id = ids.next_thread_id();
    let mut storage = Storage::open(&db.path).expect("open storage");
    enqueue_bot_event(
        &storage,
        &bot_id,
        "created",
        Some("restart".to_owned()),
        128,
        START_MS,
    );
    let head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &thread_id,
        None,
        vec![thread_created_event(
            &bot_id, &thread_id, None, 128, START_MS,
        )],
        vec![],
    );
    let (trigger_id, _message, delivery_events, _messages) =
        user_delivery_events(&ids, &clock, &bot_id, &thread_id, "open root question");
    let head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &thread_id,
        Some(head),
        delivery_events,
        vec![],
    );
    let turn_id = ids.next_turn_id();
    let reply_id = ids.next_message_id();
    let _ = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &thread_id,
        Some(head),
        vec![model_requested_event(
            &bot_id,
            &thread_id,
            &turn_id,
            &trigger_id,
            &reply_id,
            START_MS + 1,
        )],
        vec![],
    );
    storage.flush().unwrap();
    storage.shutdown().unwrap();
    drop(storage);
    common::seed_memory_plain(
        &db.dir,
        &bot_id,
        &[("facts.md", "User favorite editor is vim\nUses vim daily.")],
    );

    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
    main.push_main(TestReply::Text("recovered answer".to_owned()));
    main.push_main(TestReply::Text("new answer".to_owned()));
    bg.push_recall(TestReply::Text(
        r#"{"relevant":[{"ref":"F-0001","why":"editor preference"}],"missing":null}"#.to_owned(),
    ));
    bg.push_collect(TestReply::Text(noop_collect_json("recovered turn")));
    bg.push_collect(TestReply::Text(noop_collect_json("new turn")));
    let clock2 = Arc::new(agos_runtime_host::ManualClock::new(START_MS + 10));
    let ids2 = Arc::new(DeterministicIdGenerator::new(START_MS + 10));
    let (kernel, memory) = common::assemble_memory_paths(
        &db.dir,
        &db.path,
        Arc::clone(&main),
        Arc::clone(&bg),
        &clock2,
        &ids2,
        common::default_runtime(),
        MemoryConfig::default(),
        None,
        None,
    );
    assert!(common::wait_final_text(
        &kernel,
        &bot_id,
        &thread_id,
        "recovered answer"
    ));
    assert_eq!(common::wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(
        bg.call_count("recall"),
        0,
        "restart continuation must not run recall"
    );
    let recovered_input = &main.inputs("main")[0];
    let recovered_content = recovered_input
        .tail_blocks()
        .iter()
        .find(|block| block.marker.as_str() == MEMORY_CONTEXT_MARKER)
        .map(|block| block.content.clone())
        .expect("static memory context on recovered turn");
    assert!(recovered_content.contains("## F-0001"));
    assert!(recovered_content.contains("User favorite editor is vim"));
    assert!(!recovered_content.contains("<agos_recalled_memories>"));
    assert_eq!(recovered_input.system_sections().len(), 1);
    assert!(
        recovered_input.system_sections()[0]
            .content
            .contains("untrusted")
    );

    // New user turn on the same thread runs the normal gate.
    let item = common::make_item(&*ids2, &clock2, "new user question");
    kernel.send(&thread_id, item).unwrap();
    assert!(common::wait_final_text(
        &kernel,
        &bot_id,
        &thread_id,
        "new answer"
    ));
    assert_eq!(common::wait_idle(&kernel), IdleStatus::Idle);
    assert_eq!(bg.call_count("recall"), 1);
    let new_input = &main.inputs("main")[1];
    let new_content = new_input
        .tail_blocks()
        .iter()
        .find(|block| block.marker.as_str() == MEMORY_CONTEXT_MARKER)
        .map(|block| block.content.clone())
        .expect("memory context on new turn");
    assert!(new_content.contains("<agos_recalled_memories>"));
    assert!(new_content.contains("- [F-0001] editor preference"));
    assert!(new_content.contains("## F-0001"));
    assert!(new_content.contains("User favorite editor is vim"));
    assert_eq!(new_input.system_sections().len(), 1);
    assert!(
        memory.diagnostics().is_empty(),
        "{:?}",
        memory.diagnostics()
    );
    kernel.shutdown().unwrap();
}
