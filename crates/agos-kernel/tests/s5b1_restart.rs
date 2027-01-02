#![allow(missing_docs)]
mod s5b1_common;
mod support;

use agos_bot::memory::config::MemoryConfig;
use agos_domain::*;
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
    common::persist_bot_plugin(&db.path, &bot_id, agos_bot::default_memory_registration());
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
    let recovered_content = common::latest_memory_context_body(recovered_input)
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
    // INV-THR-10 / INV-PERS-8: restart auto-resume delivers exactly one
    // RestartNotice block with fixed text/metadata and no extra snapshot.
    let restart_blocks: Vec<_> = recovered_input
        .messages()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::Special(special) if special.kind == SpecialKind::RestartNotice => {
                Some(special)
            }
            _ => None,
        })
        .collect();
    assert_eq!(restart_blocks.len(), 1);
    match &restart_blocks[0].payload {
        SpecialPayload::RestartNotice(payload) => {
            assert_eq!(payload.attempt, 1);
            assert_eq!(payload.message, agos_model::RESTART_NOTICE_MESSAGE);
        }
        other => panic!("expected RestartNotice payload, got {other:?}"),
    }
    assert!(!recovered_input.messages().iter().any(|message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::Special(special)
                    if special.kind == SpecialKind::BackgroundTaskSnapshot
            )
        })
    }));
    let restart_message = recovered_input
        .messages()
        .iter()
        .find(|message| {
            message.content.iter().any(|block| {
                matches!(
                    block,
                    ContentBlock::Special(special)
                        if special.kind == SpecialKind::RestartNotice
                )
            })
        })
        .expect("RestartNotice message");
    assert_eq!(
        restart_message
            .metadata
            .as_ref()
            .and_then(|metadata| match metadata {
                JsonValue::Object(map) => map.get("notice"),
                _ => None,
            }),
        Some(&JsonValue::String("restart".to_owned()))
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
    let new_content =
        common::latest_memory_context_body(new_input).expect("memory context on new turn");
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

#[test]
fn inv_thr_10_inv_pers_8_subthread_open_turn_does_not_auto_resume_or_add_restart_notice() {
    // INV-THR-10 / INV-PERS-8: only top-level user roots auto-resume; a
    // persisted subthread with an open turn is recovered without RestartNotice
    // and without issuing a model request.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let bot_id = ids.next_bot_id();
    let root_id = ids.next_thread_id();
    let child_id = ids.next_thread_id();
    let mut storage = Storage::open(&db.path).expect("open storage");
    enqueue_bot_event(
        &storage,
        &bot_id,
        "created",
        Some("restart-subthread".to_owned()),
        128,
        START_MS,
    );
    let _ = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &root_id,
        None,
        vec![thread_created_event(&bot_id, &root_id, None, 128, START_MS)],
        vec![],
    );
    let head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &child_id,
        None,
        vec![thread_created_event(
            &bot_id,
            &child_id,
            Some(root_id.clone()),
            128,
            START_MS + 1,
        )],
        vec![],
    );
    let (trigger_id, _message, delivery_events, _messages) =
        user_delivery_events(&ids, &clock, &bot_id, &child_id, "child open question");
    let head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &child_id,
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
        &child_id,
        Some(head),
        vec![model_requested_event(
            &bot_id,
            &child_id,
            &turn_id,
            &trigger_id,
            &reply_id,
            START_MS + 2,
        )],
        vec![],
    );
    storage.flush().unwrap();
    storage.shutdown().unwrap();
    drop(storage);

    let main = RoutingDriver::new("main");
    let bg = RoutingDriver::new("bg");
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
    // Recovery is synchronous during assembly. A subthread must not auto-resume:
    // no model request and no RestartNotice/snapshot in live or persisted state.
    assert_eq!(
        main.call_count("main"),
        0,
        "subthread must not auto-resume into a model request"
    );
    let history = kernel
        .thread_history(&bot_id, &child_id, HistoryQuery::default())
        .expect("child history");
    assert!(
        !history.page.messages.iter().any(|message| {
            message.content.iter().any(|block| {
                matches!(
                    block,
                    ContentBlock::Special(special)
                        if special.kind == SpecialKind::RestartNotice
                            || special.kind == SpecialKind::BackgroundTaskSnapshot
                )
            })
        }),
        "subthread recovery must not add RestartNotice or snapshot blocks"
    );
    assert!(
        memory.diagnostics().is_empty(),
        "{:?}",
        memory.diagnostics()
    );
    kernel.shutdown().unwrap();
    let storage = Storage::open(&db.path).expect("reopen storage");
    let snapshot = storage
        .thread_recovery_snapshot(&child_id)
        .expect("child recovery snapshot");
    assert!(snapshot.pending_inbox.iter().all(|item| {
        !item.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::Special(special) if special.kind == SpecialKind::RestartNotice
            )
        })
    }));
    assert!(!snapshot.events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::InboxEnqueued(InboxEnqueuedPayload { item })
            if item.content.iter().any(|block| matches!(
                block,
                ContentBlock::Special(special) if special.kind == SpecialKind::RestartNotice
            ))
    )));
    assert!(
        snapshot
            .events
            .iter()
            .all(|event| !matches!(event.payload, EventPayload::TurnResumed(_))),
        "subthread must not record turn.resumed"
    );
}
