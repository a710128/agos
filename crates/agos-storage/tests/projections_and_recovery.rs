//! Projection coverage, recovery snapshots, history-only/orphan closure rows,
//! fork validation, and shared prefix invariants.
//!
//! Covers INV-PERS-1, INV-PERS-3, INV-PERS-4, INV-PERS-5, INV-PERS-8,
//! INV-HIST-4, INV-HIST-5, INV-HIST-6, INV-DOM-4.

mod common;

use agos_domain::events::*;
use agos_domain::*;
use agos_storage::*;
use common::*;
use std::collections::BTreeMap;

fn json_input() -> JsonValue {
    JsonValue::Object(BTreeMap::new())
}

fn tool_started(
    call_id: &ToolCallId,
    turn_id: &TurnId,
    reply_id: &MessageId,
    tool_name: &str,
    idem: &str,
) -> EventPayload {
    EventPayload::ToolCallStarted(ToolCallStartedPayload {
        call_id: call_id.clone(),
        turn_id: turn_id.clone(),
        reply_message_id: reply_id.clone(),
        provider_call_id: Some("provider-1".to_owned()),
        tool_name: tool_name.to_owned(),
        input: json_input(),
        idempotency_key: idem.to_owned(),
        attempt: 1,
    })
}

#[test]
fn inv_pers_1_projections_cover_inbox_turns_tools_jobs_checkpoints_and_queries() {
    // INV-PERS-1: one batch transaction writes event_log + segments + projections.
    // INV-DOM-4: tool_calls has no waitability field.
    let storage = open_manual_memory(64);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let u0 = ids.next_message_id();
    let turn1 = ids.next_turn_id();
    let reply1 = ids.next_message_id();
    let call1 = ids.next_tool_call_id();
    let call2 = ids.next_tool_call_id();
    let notif = ids.next_message_id();

    let mut initial = inbox_payloads(
        &u0,
        &thread_id,
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        text_blocks("hello", Provenance::User),
        None,
        &mut clock,
    );
    initial.extend(model_reply_payloads(
        &ids, &mut clock, &thread_id, &u0, &turn1, &reply1, "world", false,
    ));
    initial.push(tool_started(&call1, &turn1, &reply1, "shell", "idem-1"));
    initial.push(EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
        call_id: call1.clone(),
        status: ToolCompletedStatus::Ok,
        result: Some(JsonValue::String("ok".to_owned())),
        error: None,
        duration_ms: 7,
    }));
    initial.push(tool_result_message_payload(
        &ids, &mut clock, &thread_id, &call1, "shell", false,
    ));
    initial.push(EventPayload::StepCheckpointed(StepCheckpointedPayload {
        turn_id: turn1.clone(),
        reply_message_id: reply1.clone(),
        consumed_message_ids: vec![u0.clone()],
    }));
    let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, initial);
    let mut s2 = vec![tool_started(&call2, &turn1, &reply1, "subagent", "idem-2")];
    s2.push(EventPayload::JobStarted(JobStartedPayload {
        job_id: call2.clone(),
        call_id: call2.clone(),
        turn_id: turn1.clone(),
        reply_message_id: reply1.clone(),
        tool_name: "subagent".to_owned(),
        job_type: JobType::Subagent,
        input: json_input(),
        background: true,
        notification_id: Some(notif.clone()),
        child_thread_id: None,
    }));
    s2.push(EventPayload::JobCompleted(JobCompletedPayload {
        job_id: call2.clone(),
        status: JobStatus::Completed,
        result: Some(JsonValue::String("res".to_owned())),
        output: Some("out".to_owned()),
        error: None,
        timeout: Some(false),
        notification_suppressed_by_wait: None,
    }));
    s2.push(EventPayload::JobWaitConsumed(JobWaitConsumedPayload {
        job_id: call2.clone(),
        wait_call_ids: vec![call1.clone()],
        notification_id: Some(notif.clone()),
    }));
    append_thread_payloads(
        &storage, &ids, &mut clock, &bot_id, &thread_id, &mut head, s2,
    );

    let counts = storage.counts().unwrap();
    assert_eq!(counts.event_log, 15);
    assert_eq!(counts.messages, 3);
    assert_eq!(counts.thread_history, 3);
    assert_eq!(counts.inbox_items, 0);
    assert_eq!(counts.turns, 1);
    assert_eq!(counts.model_requests, 1);
    assert_eq!(counts.model_responses, 1);
    assert_eq!(counts.checkpoints, 1);
    assert_eq!(counts.tool_calls, 2);
    assert_eq!(counts.background_jobs, 1);
    assert_eq!(counts.job_wait_consumed, 1);
    assert_eq!(counts.wake_signals, 1);

    let calls = storage
        .tool_calls_query(&ToolCallQuery {
            thread_id: Some(thread_id.clone()),
            ..ToolCallQuery::default()
        })
        .unwrap();
    assert_eq!(calls.len(), 2);
    let call1_row = calls.iter().find(|row| row.call_id == call1).unwrap();
    assert_eq!(call1_row.status, ToolCallStatus::Completed);
    assert_eq!(call1_row.tool_name.as_deref(), Some("shell"));
    assert_eq!(call1_row.result_json.as_deref(), Some("\"ok\""));
    assert!(!call1_row.history_only);
    let call2_row = calls.iter().find(|row| row.call_id == call2).unwrap();
    assert_eq!(call2_row.status, ToolCallStatus::Started);
    assert_eq!(
        storage
            .tool_calls_query(&ToolCallQuery {
                call_id: Some(call2.clone()),
                status: Some(ToolCallStatus::Started),
                ..ToolCallQuery::default()
            })
            .unwrap()
            .len(),
        1
    );

    let jobs = storage
        .background_jobs_query(&BackgroundJobQuery {
            thread_id: Some(thread_id.clone()),
            status: Some(JobStatus::Completed),
            notification_state: Some(NotificationState::ConsumedByWait),
            ..BackgroundJobQuery::default()
        })
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].job_id, call2);
    assert_eq!(jobs[0].output.as_deref(), Some("out"));
    assert_eq!(jobs[0].result_json.as_deref(), Some("\"res\""));
    assert!(jobs[0].background);
    assert_eq!(
        storage
            .job_wait_consumed(&thread_id)
            .unwrap()
            .first()
            .unwrap()
            .wait_call_ids,
        vec![call1.clone()]
    );

    let snapshot = storage.thread_recovery_snapshot(&thread_id).unwrap();
    assert_eq!(snapshot.thread_id, thread_id);
    assert_eq!(snapshot.bot_id, bot_id);
    assert_eq!(snapshot.status, ThreadStatus::Active);
    assert_eq!(snapshot.head_segment_id, Some(head.clone()));
    assert!(snapshot.fork.is_none());
    assert_eq!(snapshot.messages.len(), 3);
    assert_eq!(snapshot.events.len(), counts.event_log as usize - 1);
    assert_eq!(snapshot.pending_inbox.len(), 0);
    assert_eq!(snapshot.tool_calls.len(), 2);
    assert_eq!(snapshot.jobs.len(), 1);
    assert_eq!(snapshot.job_wait_consumed.len(), 1);
    assert_eq!(snapshot.turns.len(), 1);
    assert!(snapshot.turns[0].requested && snapshot.turns[0].responded);
    assert!(snapshot.turns[0].checkpointed);
    assert!(!snapshot.turns[0].history_only);
    assert_eq!(snapshot.checkpoints.len(), 1);
    assert_eq!(snapshot.checkpoints[0].consumed_message_ids, vec![u0]);
    assert!(snapshot.terminal_error.is_none());

    assert_eq!(storage.list_bots().unwrap().len(), 1);
    let threads = storage.list_threads().unwrap();
    assert_eq!(threads.len(), 1);
    assert_eq!(threads[0].thread_id, thread_id);
    let restore = storage.thread_restore_input(&thread_id).unwrap();
    assert_eq!(restore.head_segment_id, Some(head));
    assert!(restore.fork.is_none());
}

#[test]
fn inv_pers_5_history_page_reuses_domain_filter_and_views_fork_prefix_as_viewer() {
    // INV-PERS-5, INV-HIST-4: logical history order and filtering reuse domain
    // filter_history; prefix reads are attributed to viewer without mutating store.
    let storage = open_manual_memory(32);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let (u0, first) = user_message_payloads(&ids, &mut clock, &source_id, "first", true);
    let turn1 = ids.next_turn_id();
    let reply1 = ids.next_message_id();
    let mut initial = first;
    initial.extend(model_reply_payloads(
        &ids, &mut clock, &source_id, &u0, &turn1, &reply1, "second", true,
    ));
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, initial);
    let (fork_id, _fork_seq) =
        fork_init_simple(&storage, &ids, &mut clock, &bot_id, &source_id, Some(head));
    let source_history = storage.thread_history(&source_id).unwrap();
    assert_eq!(source_history.len(), 2);
    assert_eq!(source_history[0].id, u0);
    assert_eq!(source_history[1].id, reply1);

    let page1 = storage
        .thread_history_page(
            &source_id,
            &HistoryQuery {
                limit: Some(1),
                ..HistoryQuery::default()
            },
        )
        .unwrap();
    assert_eq!(page1.messages.len(), 1);
    assert!(page1.has_more);
    assert_eq!(page1.next_after_message_id, Some(u0.clone()));
    let page2 = storage
        .thread_history_page(
            &source_id,
            &HistoryQuery {
                after_message_id: Some(u0.clone()),
                ..HistoryQuery::default()
            },
        )
        .unwrap();
    assert_eq!(page2.messages.len(), 1);
    assert_eq!(page2.messages[0].id, reply1);
    let page_text = storage
        .thread_history_page(
            &source_id,
            &HistoryQuery {
                message_id: Some(reply1.clone()),
                char_offset: 1,
                max_chars: Some(2),
                ..HistoryQuery::default()
            },
        )
        .unwrap();
    assert_eq!(page_text.messages.len(), 1);
    assert_eq!(page_text.text, "ec");
    assert_eq!(page_text.total_chars, 6);

    // Fork view sees shared prefix messages attributed to the fork viewer.
    let fork_history = storage.thread_history(&fork_id).unwrap();
    assert_eq!(fork_history.len(), 3);
    assert_eq!(fork_history[0].id, u0);
    assert_eq!(fork_history[0].thread_id, fork_id);
    assert_eq!(fork_history[0].content, source_history[0].content);
    assert_eq!(fork_history[1].id, reply1);
    assert_eq!(fork_history[1].thread_id, fork_id);
    // Shared segment DTO retains source thread_id and stores prefix once.
    let graph = storage.load_history_graph().unwrap();
    assert_eq!(graph.segments.len(), 2);
    let source_seg = graph
        .segments
        .iter()
        .find(|segment| segment.owner_thread_id == source_id)
        .unwrap();
    assert_eq!(source_seg.messages.len(), 2);
    assert!(
        source_seg
            .messages
            .iter()
            .all(|message| message.thread_id == source_id)
    );
    let fork_seg = graph
        .segments
        .iter()
        .find(|segment| segment.owner_thread_id == fork_id)
        .unwrap();
    assert_eq!(
        fork_seg.parent_segment_id,
        Some(source_seg.segment_id.clone())
    );
    assert_eq!(fork_seg.events.len(), 4);
    assert_eq!(counts_messages_once(&storage), 3);
}

fn counts_messages_once(storage: &Storage) -> u64 {
    // 2 source messages + 1 fork hint message; no prefix copies.
    storage.counts().unwrap().messages
}

#[test]
fn inv_hist_6_fork_init_closure_creates_orphan_terminal_rows_without_touching_active_ledger() {
    // INV-HIST-6, INV-PERS-4: fork init closure tool.call.failed/model.failed/
    // step.checkpointed rows are history-only/orphan, conflict-free, retained by
    // rebuild, and never mutate source or fork active ledgers.
    let storage = open_manual_memory(64);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let u0 = ids.next_message_id();
    let turn1 = ids.next_turn_id();
    let reply1 = ids.next_message_id();
    let call1 = ids.next_tool_call_id();
    let turn2 = ids.next_turn_id();
    let reply2 = ids.next_message_id();

    let mut initial = inbox_payloads(
        &u0,
        &source_id,
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        text_blocks("u0", Provenance::User),
        None,
        &mut clock,
    );
    initial.extend(model_reply_payloads(
        &ids, &mut clock, &source_id, &u0, &turn1, &reply1, "r1", false,
    ));
    initial.push(tool_started(&call1, &turn1, &reply1, "shell", "idem-open"));
    // Open model.requested turn (no response).
    initial.push(EventPayload::ModelRequested(ModelRequestedPayload {
        turn_id: turn2.clone(),
        trigger_message_id: u0.clone(),
        reply_message_id: reply2.clone(),
        message_ids: vec![u0.clone(), reply2.clone()],
    }));
    let source_head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, initial);
    let counts_source = storage.counts().unwrap();
    assert_eq!(counts_source.tool_calls, 1);
    assert_eq!(counts_source.turns, 2);

    let (fork_id, _fork_seg, fork_batch) = fork_init_batch(
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(source_head.clone()),
        true,
        |fork_thread, ids, clock| {
            vec![
                tool_failed_payload(&call1),
                tool_result_message_payload(ids, clock, fork_thread, &call1, "shell", true),
                EventPayload::ModelFailed(ModelFailedPayload {
                    turn_id: turn2.clone(),
                    trigger_message_id: u0.clone(),
                    reply_message_id: reply2.clone(),
                    error: TerminalErrorRef::non_retryable(
                        Some("cancelled".to_owned()),
                        "cancelled",
                    ),
                }),
                EventPayload::StepCheckpointed(StepCheckpointedPayload {
                    turn_id: turn1.clone(),
                    reply_message_id: reply1.clone(),
                    consumed_message_ids: Vec::new(),
                }),
            ]
        },
    );
    enqueue_and_flush(&storage, fork_batch);

    // Source active ledger untouched.
    let source_snapshot = storage.thread_recovery_snapshot(&source_id).unwrap();
    assert_eq!(source_snapshot.tool_calls.len(), 1);
    assert_eq!(source_snapshot.tool_calls[0].call_id, call1);
    assert_eq!(
        source_snapshot.tool_calls[0].status,
        ToolCallStatus::Started
    );
    assert_eq!(source_snapshot.turns.len(), 2);
    assert!(
        source_snapshot
            .turns
            .iter()
            .any(|t| t.requested && !t.responded)
    );
    assert_eq!(source_snapshot.checkpoints.len(), 0);

    // Fork orphan rows are retained as history-only presentation rows and do
    // not enter active snapshot ledgers.
    let fork_snapshot = storage.thread_recovery_snapshot(&fork_id).unwrap();
    assert_eq!(fork_snapshot.messages.len(), 2); // tool result + hint, no prefix
    assert_eq!(fork_snapshot.tool_calls.len(), 0);
    assert_eq!(fork_snapshot.turns.len(), 2);
    assert!(fork_snapshot.turns.iter().all(|turn| turn.history_only));
    assert!(
        fork_snapshot
            .turns
            .iter()
            .all(|turn| !turn.requested && !turn.responded)
    );
    assert_eq!(fork_snapshot.checkpoints.len(), 1);
    assert!(fork_snapshot.checkpoints[0].history_only);
    assert!(
        fork_snapshot
            .messages
            .iter()
            .all(|message| message.thread_id == fork_id)
    );
    assert!(
        fork_snapshot
            .events
            .iter()
            .all(|event| event.kind != EventKind::InboxDelivered
                || event.thread_id.as_ref() == Some(&fork_id))
    );

    // Query retains orphan terminal tool call row with history_only marker while
    // source retains its active started row with the same call_id (no conflict).
    let source_calls = storage
        .tool_calls_query(&ToolCallQuery {
            thread_id: Some(source_id.clone()),
            ..ToolCallQuery::default()
        })
        .unwrap();
    assert_eq!(source_calls.len(), 1);
    assert_eq!(source_calls[0].status, ToolCallStatus::Started);
    let fork_calls = storage
        .tool_calls_query(&ToolCallQuery {
            thread_id: Some(fork_id.clone()),
            history_only: Some(true),
            ..ToolCallQuery::default()
        })
        .unwrap();
    assert_eq!(fork_calls.len(), 1);
    assert_eq!(fork_calls[0].call_id, call1);
    assert_eq!(fork_calls[0].status, ToolCallStatus::Failed);
    assert!(fork_calls[0].history_only);
    assert!(fork_calls[0].tool_name.is_none());

    // Adding a fork user message makes the closure error target it.
    let mut fork_head = storage
        .get_thread(&fork_id)
        .unwrap()
        .unwrap()
        .head_segment_id
        .unwrap();
    let (uf, payloads) = user_message_payloads(&ids, &mut clock, &fork_id, "after-fork", false);
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &fork_id,
        &mut fork_head,
        payloads,
    );
    let terminal = storage
        .thread_terminal_error(&fork_id)
        .unwrap()
        .expect("closure cancelled error targets next fork user message");
    assert_eq!(terminal.error.message, "cancelled");
    assert_eq!(terminal.target_message_id, Some(uf));

    // Rebuild applies the same orphan terminal rules.
    let before_rebuild = storage.counts().unwrap();
    storage.rebuild_projections().unwrap();
    assert_eq!(storage.counts().unwrap(), before_rebuild);
    let fork_calls_after = storage
        .tool_calls_query(&ToolCallQuery {
            thread_id: Some(fork_id.clone()),
            history_only: Some(true),
            ..ToolCallQuery::default()
        })
        .unwrap();
    assert_eq!(fork_calls_after, fork_calls);
    let fork_snapshot_after = storage.thread_recovery_snapshot(&fork_id).unwrap();
    assert!(
        fork_snapshot_after
            .turns
            .iter()
            .all(|turn| turn.history_only)
    );
    assert_eq!(fork_snapshot_after.checkpoints.len(), 1);
    assert!(fork_snapshot_after.checkpoints[0].history_only);
}

#[test]
fn inv_pers_8_persisted_terminal_rows_are_reused_and_duplicate_terminal_append_rejected() {
    // INV-PERS-8 (storage side): persisted terminal state is the source of truth;
    // duplicate terminal append is rejected instead of creating duplicate rows.
    let storage = open_manual_memory(64);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let u0 = ids.next_message_id();
    let turn1 = ids.next_turn_id();
    let reply1 = ids.next_message_id();
    let mut initial = inbox_payloads(
        &u0,
        &thread_id,
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        text_blocks("u0", Provenance::User),
        None,
        &mut clock,
    );
    initial.extend(model_reply_payloads(
        &ids, &mut clock, &thread_id, &u0, &turn1, &reply1, "r1", true,
    ));
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, initial);
    let before = storage.counts().unwrap();
    let seg = ids.next_segment_id();
    let duplicate_terminal = thread_batch(
        &bot_id,
        &thread_id,
        seg,
        Some(head.clone()),
        vec![EventPayload::ModelFailed(ModelFailedPayload {
            turn_id: turn1,
            trigger_message_id: u0,
            reply_message_id: reply1,
            error: TerminalErrorRef::non_retryable(None, "duplicate"),
        })],
        &mut clock,
    );
    storage
        .enqueue_thread(duplicate_terminal)
        .expect("enqueue accepted");
    let step = storage.writer_step().unwrap();
    assert!(matches!(step.outcome, WriteOutcome::Failed(_)));
    assert_eq!(storage.counts().unwrap(), before);
    assert!(storage.is_thread_degraded(&thread_id));
    // Rebuild keeps exactly one terminal turn row.
    storage.rebuild_projections().unwrap();
    assert_eq!(storage.counts().unwrap(), before);
    let snapshot = storage.thread_recovery_snapshot(&thread_id).unwrap();
    assert_eq!(snapshot.turns.len(), 1);
    assert!(snapshot.turns[0].responded && snapshot.turns[0].failed_error.is_none());
    assert_eq!(
        storage
            .get_thread(&thread_id)
            .unwrap()
            .unwrap()
            .head_segment_id,
        Some(head)
    );
}

#[test]
fn inv_pers_3_append_validation_rejects_bad_fork_and_normal_parents_with_zero_rows() {
    // INV-PERS-3: missing/mismatched parent, wrong owner/bot, wrong fork shape
    // reject the whole batch with diagnostics and leave zero rows.
    let dir = TempDir::new();
    let storage = open_manual(&dir.db_path(), 64);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_a = setup_bot(&storage, &ids, &mut clock);
    let bot_b = ids.next_bot_id();
    enqueue_bot_and_flush(&storage, bot_created(&bot_b, &mut clock, 200));

    let source_id = ids.next_thread_id();
    let (_, payloads) = user_message_payloads(&ids, &mut clock, &source_id, "source", true);
    let source_head = create_thread(&storage, &ids, &mut clock, &bot_a, &source_id, payloads);
    let other_id = ids.next_thread_id();
    let (_, other_payloads) = user_message_payloads(&ids, &mut clock, &other_id, "other", true);
    let other_head = create_thread(
        &storage,
        &ids,
        &mut clock,
        &bot_a,
        &other_id,
        other_payloads,
    );
    let source_before = storage.counts().unwrap();
    let source_history_before = storage.thread_history(&source_id).unwrap();

    // 1. fork init with no segment parent while source has a head.
    let bad_thread = ids.next_thread_id();
    let bad_seg = ids.next_segment_id();
    let mut no_parent_batch = fork_init_batch(
        &ids,
        &mut clock,
        &bot_a,
        &source_id,
        Some(source_head.clone()),
        true,
        |_, _, _| Vec::new(),
    )
    .2;
    // Rewrite the segment metadata to parent=None while prefix_head stays Some.
    no_parent_batch.segment = Some(SegmentMeta {
        segment_id: bad_seg.clone(),
        parent_segment_id: None,
    });
    no_parent_batch.thread_id = bad_thread.clone();
    for event in &mut no_parent_batch.events {
        event.thread_id = Some(bad_thread.clone());
    }
    assert_eq!(
        storage.enqueue_thread(no_parent_batch).unwrap(),
        EnqueueOutcome::Accepted
    );
    let step = storage.writer_step().unwrap();
    assert!(matches!(step.outcome, WriteOutcome::Failed(_)));
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::ForkValidation(_))
    ));
    assert!(storage.is_thread_degraded(&bad_thread));
    assert!(storage.get_thread(&bad_thread).unwrap().is_none());

    // 2. fork init parent owned by another thread (not the fork source).
    let bad_parent_thread = ids.next_thread_id();
    let bad_parent_seg = ids.next_segment_id();
    let bad_parent_batch = thread_batch(
        &bot_a,
        &bad_parent_thread,
        bad_parent_seg.clone(),
        Some(other_head.clone()),
        vec![
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: Some("wrong-owner".to_owned()),
                parent_thread_id: Some(source_id.clone()),
                priority: 128,

                origin: agos_domain::ThreadOrigin::User,
                created_by_plugin: None,
            }),
            EventPayload::ThreadForked(ThreadForkedPayload {
                source_thread_id: source_id.clone(),
                prefix_head_segment_id: Some(other_head.clone()),
                referenced_active_jobs: Vec::new(),
            }),
        ],
        &mut clock,
    );
    storage.enqueue_thread(bad_parent_batch).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::ForkValidation(_))
    ));
    assert!(storage.get_thread(&bad_parent_thread).unwrap().is_none());

    // 3. fork init with another bot than source.
    let bad_bot_thread = ids.next_thread_id();
    let bad_bot_seg = ids.next_segment_id();
    let bad_bot_batch = thread_batch(
        &bot_b,
        &bad_bot_thread,
        bad_bot_seg,
        Some(source_head.clone()),
        vec![
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: Some("wrong-bot".to_owned()),
                parent_thread_id: Some(source_id.clone()),
                priority: 200,

                origin: agos_domain::ThreadOrigin::User,
                created_by_plugin: None,
            }),
            EventPayload::ThreadForked(ThreadForkedPayload {
                source_thread_id: source_id.clone(),
                prefix_head_segment_id: Some(source_head.clone()),
                referenced_active_jobs: Vec::new(),
            }),
        ],
        &mut clock,
    );
    storage.enqueue_thread(bad_bot_batch).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::ForkValidation(_))
    ));
    assert!(storage.get_thread(&bad_bot_thread).unwrap().is_none());

    // 4. fork init with thread.created parent_thread_id not equal source.
    let bad_shape_thread = ids.next_thread_id();
    let bad_shape_seg = ids.next_segment_id();
    let bad_shape_batch = thread_batch(
        &bot_a,
        &bad_shape_thread,
        bad_shape_seg,
        Some(source_head.clone()),
        vec![
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: Some("wrong-parent".to_owned()),
                parent_thread_id: None,
                priority: 128,

                origin: agos_domain::ThreadOrigin::User,
                created_by_plugin: None,
            }),
            EventPayload::ThreadForked(ThreadForkedPayload {
                source_thread_id: source_id.clone(),
                prefix_head_segment_id: Some(source_head.clone()),
                referenced_active_jobs: Vec::new(),
            }),
        ],
        &mut clock,
    );
    storage.enqueue_thread(bad_shape_batch).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::ForkValidation(_))
    ));
    assert!(storage.get_thread(&bad_shape_thread).unwrap().is_none());

    // Fork init rejects valid ledger records with non-Thread scope or fork-local
    // ThreadClosed stage (only inherited ThreadInit and own ForkInit allowed).
    let bad_root_trigger = ids.next_message_id();
    let bad_root_record = CoreHookExecution::new(
        CoreHookScope::RootTurn {
            trigger_message_id: bad_root_trigger,
        },
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned(),
        },
        CoreHookStage::FirstModelRequest,
        0,
        CoreHookOutcome::Empty,
        vec![],
    )
    .unwrap();
    let (bad_root_thread, _, bad_root_batch) = fork_init_batch(
        &ids,
        &mut clock,
        &bot_a,
        &source_id,
        Some(source_head.clone()),
        false,
        |_, _, _| vec![EventPayload::ThreadHookExecuted(bad_root_record)],
    );
    storage.enqueue_thread(bad_root_batch).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::ForkValidation(_))
    ));
    assert!(storage.get_thread(&bad_root_thread).unwrap().is_none());

    let bad_local_record = CoreHookExecution::new(
        CoreHookScope::Thread,
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned(),
        },
        CoreHookStage::ThreadClosed,
        0,
        CoreHookOutcome::Observed,
        vec![],
    )
    .unwrap();
    let (bad_local_thread, _, bad_local_batch) = fork_init_batch(
        &ids,
        &mut clock,
        &bot_a,
        &source_id,
        Some(source_head.clone()),
        false,
        |_, _, _| vec![EventPayload::ThreadHookExecuted(bad_local_record)],
    );
    storage.enqueue_thread(bad_local_batch).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::ForkValidation(_))
    ));
    assert!(storage.get_thread(&bad_local_thread).unwrap().is_none());

    // Fork init ledger records inserted before thread.forked are rejected too:
    // the fork init shape must be [thread.created, thread.forked, ...].
    let (bad_pre_thread, _, mut bad_pre_batch) = fork_init_batch(
        &ids,
        &mut clock,
        &bot_a,
        &source_id,
        Some(source_head.clone()),
        false,
        |_, _, _| Vec::new(),
    );
    let bad_pre_record = CoreHookExecution::new(
        CoreHookScope::RootTurn {
            trigger_message_id: ids.next_message_id(),
        },
        CoreHookOwner::Plugin {
            plugin_id: "probe".to_owned(),
        },
        CoreHookStage::FirstModelRequest,
        0,
        CoreHookOutcome::Empty,
        vec![],
    )
    .unwrap();
    bad_pre_batch.events.insert(
        1,
        EventEnvelope::for_thread(
            bot_a.clone(),
            bad_pre_thread.clone(),
            Timestamp::from_unix_millis(1),
            EventPayload::ThreadHookExecuted(bad_pre_record),
        ),
    );
    storage.enqueue_thread(bad_pre_batch).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::ForkValidation(_))
    ));
    assert!(storage.get_thread(&bad_pre_thread).unwrap().is_none());

    // 5. normal batch with wrong parent rejected and rolls back whole batch.
    let mismatch_thread = ids.next_thread_id();
    let (_, mismatch_initial) =
        user_message_payloads(&ids, &mut clock, &mismatch_thread, "base", true);
    let mismatch_head = create_thread(
        &storage,
        &ids,
        &mut clock,
        &bot_a,
        &mismatch_thread,
        mismatch_initial,
    );
    let mismatch_before = storage.counts().unwrap();
    let wrong_seg = ids.next_segment_id();
    let wrong_batch = thread_batch(
        &bot_a,
        &mismatch_thread,
        wrong_seg,
        Some(other_head.clone()),
        user_message_payloads(&ids, &mut clock, &mismatch_thread, "wrong", true).1,
        &mut clock,
    );
    storage.enqueue_thread(wrong_batch).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.counts().unwrap(), mismatch_before);
    assert_eq!(
        storage
            .get_thread(&mismatch_thread)
            .unwrap()
            .unwrap()
            .head_segment_id,
        Some(mismatch_head)
    );
    assert_eq!(storage.thread_history(&mismatch_thread).unwrap().len(), 1);

    // 6. new thread first batch with non-null parent rejected.
    let new_thread = ids.next_thread_id();
    let new_seg = ids.next_segment_id();
    let bad_new_batch = thread_batch(
        &bot_a,
        &new_thread,
        new_seg,
        Some(source_head.clone()),
        vec![EventPayload::ThreadCreated(ThreadCreatedPayload {
            title: None,
            parent_thread_id: None,
            priority: 128,

            origin: agos_domain::ThreadOrigin::User,
            created_by_plugin: None,
        })],
        &mut clock,
    );
    storage.enqueue_thread(bad_new_batch).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::InvalidEvent(_))
    ));
    assert!(storage.get_thread(&new_thread).unwrap().is_none());

    // Source and existing threads were never degraded or modified by rejections.
    assert_eq!(
        storage.thread_history(&source_id).unwrap(),
        source_history_before
    );
    assert!(storage.counts().unwrap().event_log > source_before.event_log);
    storage.validate_history_graph().unwrap();
}

#[test]
fn inv_pers_1_recovery_snapshot_own_controls_pending_inbox_steer_and_interrupt() {
    // INV-PERS-1, INV-PERS-5: recovery snapshot owns pending inbox, steer-change
    // marker, interrupt/resume counters, and never copies shared prefix rows.
    let storage = open_manual_memory(64);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let source_id = ids.next_thread_id();
    let u0 = ids.next_message_id();
    let initial = inbox_payloads(
        &u0,
        &source_id,
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        text_blocks("u0", Provenance::User),
        None,
        &mut clock,
    );
    let source_head = create_thread(&storage, &ids, &mut clock, &bot_id, &source_id, initial);
    let fork_id = ids.next_thread_id();
    let fork_seg = ids.next_segment_id();
    let fork_payloads = vec![
        EventPayload::ThreadCreated(ThreadCreatedPayload {
            title: Some("fork".to_owned()),
            parent_thread_id: Some(source_id.clone()),
            priority: 128,

            origin: agos_domain::ThreadOrigin::User,
            created_by_plugin: None,
        }),
        EventPayload::ThreadForked(ThreadForkedPayload {
            source_thread_id: source_id.clone(),
            prefix_head_segment_id: Some(source_head.clone()),
            referenced_active_jobs: Vec::new(),
        }),
    ];
    enqueue_and_flush(
        &storage,
        thread_batch(
            &bot_id,
            &fork_id,
            fork_seg.clone(),
            Some(source_head),
            fork_payloads,
            &mut clock,
        ),
    );
    let mut fork_head = fork_seg;
    let pending_id = ids.next_message_id();
    let pending_payloads = vec![EventPayload::InboxEnqueued(InboxEnqueuedPayload {
        item: InboxItem::new(
            pending_id.clone(),
            ItemType::User,
            Delivery::Queue,
            true,
            MessageSource::User,
            text_blocks("later", Provenance::User),
            pending_id.as_str(),
            clock.next(),
        ),
    })];
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &fork_id,
        &mut fork_head,
        pending_payloads,
    );
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &fork_id,
        &mut fork_head,
        vec![EventPayload::InboxDeliveryChanged(
            InboxDeliveryChangedPayload {
                inbox_id: pending_id.clone(),
                delivery: Delivery::Steer,
            },
        )],
    );
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &fork_id,
        &mut fork_head,
        vec![EventPayload::ExecutionInterrupted(
            ExecutionInterruptedPayload {
                reason: "user".to_owned(),
            },
        )],
    );
    let snapshot = storage.thread_recovery_snapshot(&fork_id).unwrap();
    assert_eq!(snapshot.messages.len(), 0); // prefix not copied
    assert_eq!(snapshot.events.len(), 5); // own init (2) + 3 control events
    assert_eq!(snapshot.pending_inbox.len(), 1);
    assert_eq!(snapshot.pending_inbox[0].id, pending_id);
    assert_eq!(snapshot.pending_inbox[0].delivery, Delivery::Steer);
    assert_eq!(snapshot.steer_changed_inbox_ids, vec![pending_id.clone()]);
    assert!(snapshot.interrupted_suspended);
    assert!(snapshot.fork.is_some());

    // Turn resumed resets suspended and records resume count.
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &fork_id,
        &mut fork_head,
        vec![EventPayload::TurnResumed(TurnResumedPayload {
            trigger_message_id: u0.clone(),
            attempt: 1,
        })],
    );
    let snapshot = storage.thread_recovery_snapshot(&fork_id).unwrap();
    assert!(!snapshot.interrupted_suspended);
    assert_eq!(snapshot.resume_counts.get(&u0), Some(&1));

    // Cancelling pending inbox removes item and steer marker.
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &fork_id,
        &mut fork_head,
        vec![EventPayload::InboxCancelled(InboxCancelledPayload {
            inbox_id: pending_id,
            reason: InboxCancelReason::User,
        })],
    );
    let snapshot = storage.thread_recovery_snapshot(&fork_id).unwrap();
    assert!(snapshot.pending_inbox.is_empty());
    assert!(snapshot.steer_changed_inbox_ids.is_empty());
    assert_eq!(snapshot.resume_counts.get(&u0), Some(&1));
}
