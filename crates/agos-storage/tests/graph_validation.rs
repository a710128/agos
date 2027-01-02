//! Graph fail-closed validation and remaining projection edge cases.
//!
//! Covers INV-PERS-6, INV-PERS-4, INV-HIST-2, INV-PERS-1, INV-PERS-5,
//! INV-PERS-8 (storage terminal reuse).

mod common;

use agos_domain::events::*;
use agos_domain::*;
use agos_storage::*;
use common::*;
use rusqlite::Connection;

fn raw_connection(path: &std::path::Path) -> Connection {
    let conn = Connection::open(path).expect("open raw sqlite");
    conn.execute_batch(
        "DROP TRIGGER IF EXISTS event_log_no_update;
         DROP TRIGGER IF EXISTS event_log_no_delete;",
    )
    .expect("drop triggers");
    conn
}

fn build_source_with_two_segments(
    dir: &TempDir,
    ids: &DeterministicIdGenerator,
    clock: &mut Clock,
) -> (Storage, BotId, ThreadId, SegmentId, SegmentId) {
    let storage = open_manual(&dir.db_path(), 32);
    let bot_id = setup_bot(&storage, ids, clock);
    let source_id = ids.next_thread_id();
    let (_, first) = user_message_payloads(ids, clock, &source_id, "s1", true);
    let mut head = create_thread(&storage, ids, clock, &bot_id, &source_id, first);
    let s1 = head.clone();
    let (_, second) = user_message_payloads(ids, clock, &source_id, "s2", true);
    append_thread_payloads(&storage, ids, clock, &bot_id, &source_id, &mut head, second);
    let s2 = head;
    (storage, bot_id, source_id, s1, s2)
}

#[test]
fn inv_pers_6_graph_rejects_cycle_branch_head_mismatch_and_wrong_fork_prefix() {
    // Cycle corruption.
    let dir = TempDir::new();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let (mut storage, _bot, source_id, s1, s2) =
        build_source_with_two_segments(&dir, &ids, &mut clock);
    storage.shutdown().unwrap();
    {
        let conn = raw_connection(&dir.db_path());
        conn.execute(
            "UPDATE history_segments SET parent_segment_id = ?1 WHERE segment_id = ?2",
            rusqlite::params![s2.as_str(), s1.as_str()],
        )
        .unwrap();
    }
    let storage = open_manual(&dir.db_path(), 16);
    let error = storage.load_history_graph().unwrap_err();
    assert!(matches!(error, StorageError::CorruptHistory { .. }));
    assert!(error.to_string().contains("cycle"));
    assert!(matches!(
        storage.thread_history(&source_id).unwrap_err(),
        StorageError::CorruptHistory { .. }
    ));

    // Branch corruption on own segments (S1 has S2 and S3 children).
    let dir = TempDir::new();
    let mut clock = Clock::new();
    let (mut storage, bot_id, source_id, s1, s2) =
        build_source_with_two_segments(&dir, &ids, &mut clock);
    let (_, third) = user_message_payloads(&ids, &mut clock, &source_id, "s3", true);
    let mut head = s2.clone();
    let s3 = append_thread_payloads(
        &storage, &ids, &mut clock, &bot_id, &source_id, &mut head, third,
    );
    assert_ne!(s1, s3);
    storage.shutdown().unwrap();
    {
        let conn = raw_connection(&dir.db_path());
        conn.execute(
            "UPDATE history_segments SET parent_segment_id = ?1 WHERE segment_id = ?2",
            rusqlite::params![s1.as_str(), s3.as_str()],
        )
        .unwrap();
        conn.execute(
            "UPDATE event_log SET segment_parent_id = ?1 WHERE segment_id = ?2",
            rusqlite::params![s1.as_str(), s3.as_str()],
        )
        .unwrap();
    }
    let storage = open_manual(&dir.db_path(), 16);
    let error = storage.load_history_graph().unwrap_err();
    assert!(matches!(error, StorageError::CorruptHistory { .. }));
    assert!(error.to_string().contains("branch") || error.to_string().contains("single line"));

    // Head mismatch corruption.
    let dir = TempDir::new();
    let mut clock = Clock::new();
    let (mut storage, _bot, source_id, s1, _s2) =
        build_source_with_two_segments(&dir, &ids, &mut clock);
    storage.shutdown().unwrap();
    {
        let conn = raw_connection(&dir.db_path());
        conn.execute(
            "UPDATE threads SET head_segment_id = ?1 WHERE id = ?2",
            rusqlite::params![s1.as_str(), source_id.as_str()],
        )
        .unwrap();
    }
    let storage = open_manual(&dir.db_path(), 16);
    let error = storage.load_history_graph().unwrap_err();
    assert!(matches!(error, StorageError::CorruptHistory { .. }));
    assert!(error.to_string().contains("head"));
}

#[test]
fn inv_pers_6_graph_rejects_wrong_fork_prefix_and_corrupt_event_payload() {
    let dir = TempDir::new();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let (storage, bot_id, source_id, source_head, _s2) =
        build_source_with_two_segments(&dir, &ids, &mut clock);
    let other_id = ids.next_thread_id();
    let (_, other_payloads) = user_message_payloads(&ids, &mut clock, &other_id, "other", true);
    let other_head = create_thread(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &other_id,
        other_payloads,
    );
    let (fork_id, _fork_head) = fork_init_simple(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &source_id,
        Some(source_head),
    );
    let mut storage = storage;
    storage.shutdown().unwrap();
    {
        let conn = raw_connection(&dir.db_path());
        conn.execute(
            "UPDATE forks SET prefix_head_segment_id = ?1 WHERE thread_id = ?2",
            rusqlite::params![other_head.as_str(), fork_id.as_str()],
        )
        .unwrap();
    }
    let storage = open_manual(&dir.db_path(), 16);
    let error = storage.load_history_graph().unwrap_err();
    assert!(matches!(error, StorageError::CorruptHistory { .. }));
    assert!(error.to_string().contains("prefix") || error.to_string().contains("parent"));

    // Corrupt payload text in event_log fails graph load with thread/segment diag.
    let dir2 = TempDir::new();
    let mut clock = Clock::new();
    let (mut storage2, _bot2, source2, s1, _s2) =
        build_source_with_two_segments(&dir2, &ids, &mut clock);
    storage2.shutdown().unwrap();
    {
        let conn = raw_connection(&dir2.db_path());
        conn.execute(
            "UPDATE event_log SET payload = 'not-json' WHERE segment_id = ?1
             AND seq = (SELECT MIN(seq) FROM event_log WHERE segment_id = ?1)",
            rusqlite::params![s1.as_str()],
        )
        .unwrap();
    }
    let storage2 = open_manual(&dir2.db_path(), 16);
    let error = storage2.load_history_graph().unwrap_err();
    assert!(matches!(error, StorageError::CorruptHistory { .. }));
    assert!(
        error.to_string().contains(s1.as_str()) || error.to_string().contains(source2.as_str())
    );
    assert!(matches!(
        storage2.thread_history(&source2).unwrap_err(),
        StorageError::CorruptHistory { .. }
    ));
}

#[test]
fn inv_pers_5_normal_terminal_error_context_and_tool_failed_job_backgrounded() {
    // Normal (non-fork) model.failed error context + tool.call.failed +
    // job.backgrounded + thread.terminated projections.
    let storage = open_manual_memory(64);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let u0 = ids.next_message_id();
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
    let turn1 = ids.next_turn_id();
    let reply1 = ids.next_message_id();
    initial.extend(model_reply_payloads(
        &ids, &mut clock, &thread_id, &u0, &turn1, &reply1, "r1", false,
    ));
    let call = ids.next_tool_call_id();
    initial.push(EventPayload::ToolCallStarted(ToolCallStartedPayload {
        call_id: call.clone(),
        turn_id: turn1.clone(),
        reply_message_id: reply1.clone(),
        provider_call_id: None,
        tool_name: "shell".to_owned(),
        input: JsonValue::Null,
        idempotency_key: "idem-fail".to_owned(),
        attempt: 1,
    }));
    initial.push(EventPayload::ToolCallFailed(ToolCallFailedPayload {
        call_id: call.clone(),
        error: TerminalErrorRef::non_retryable(Some("cancelled".to_owned()), "tool cancelled"),
    }));
    initial.push(tool_result_message_payload(
        &ids, &mut clock, &thread_id, &call, "shell", true,
    ));
    let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, initial);
    // Job foreground then backgrounded.
    let job_call = ids.next_tool_call_id();
    let turn_job = ids.next_turn_id();
    let reply_job = ids.next_message_id();
    let mut job = model_reply_payloads(
        &ids, &mut clock, &thread_id, &u0, &turn_job, &reply_job, "r2", false,
    );
    job.push(EventPayload::ToolCallStarted(ToolCallStartedPayload {
        call_id: job_call.clone(),
        turn_id: turn_job.clone(),
        reply_message_id: reply_job.clone(),
        provider_call_id: None,
        tool_name: "subagent".to_owned(),
        input: JsonValue::Null,
        idempotency_key: "idem-job".to_owned(),
        attempt: 1,
    }));
    job.push(EventPayload::JobStarted(JobStartedPayload {
        job_id: job_call.clone(),
        call_id: job_call.clone(),
        turn_id: turn_job.clone(),
        reply_message_id: reply_job.clone(),
        tool_name: "subagent".to_owned(),
        job_type: JobType::Subagent,
        input: JsonValue::Null,
        background: false,
        notification_id: None,
        child_thread_id: None,
    }));
    let notification = ids.next_message_id();
    job.push(EventPayload::JobBackgrounded(JobBackgroundedPayload {
        job_id: job_call.clone(),
        notification_id: notification.clone(),
    }));
    job.push(EventPayload::JobCompleted(JobCompletedPayload {
        job_id: job_call.clone(),
        status: JobStatus::Cancelled,
        result: None,
        output: None,
        error: None,
        timeout: Some(false),
        notification_suppressed_by_wait: None,
    }));
    append_thread_payloads(
        &storage, &ids, &mut clock, &bot_id, &thread_id, &mut head, job,
    );
    let jobs = storage
        .background_jobs_query(&BackgroundJobQuery {
            thread_id: Some(thread_id.clone()),
            ..BackgroundJobQuery::default()
        })
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert!(jobs[0].background);
    assert_eq!(jobs[0].status, JobStatus::Cancelled);
    assert_eq!(jobs[0].notification_id, Some(notification));

    let tools = storage
        .tool_calls_query(&ToolCallQuery {
            thread_id: Some(thread_id.clone()),
            ..ToolCallQuery::default()
        })
        .unwrap();
    assert!(tools.iter().any(|tool| tool.call_id == call
        && tool.status == ToolCallStatus::Failed
        && !tool.history_only));
    let error_json = tools
        .iter()
        .find(|tool| tool.call_id == call)
        .unwrap()
        .error_json
        .as_deref()
        .unwrap();
    assert!(error_json.contains("tool cancelled"));

    // Normal model.failed follows model.requested (legal S1b shape) and creates
    // a terminal error targeting the next user message.
    let turn_fail = ids.next_turn_id();
    let reply_fail = ids.next_message_id();
    let fail_payloads = vec![
        EventPayload::ModelRequested(ModelRequestedPayload {
            turn_id: turn_fail.clone(),
            trigger_message_id: u0.clone(),
            reply_message_id: reply_fail.clone(),
            message_ids: vec![u0.clone(), reply_fail.clone()],
        }),
        EventPayload::ModelFailed(ModelFailedPayload {
            turn_id: turn_fail,
            trigger_message_id: u0.clone(),
            reply_message_id: reply_fail,
            error: TerminalErrorRef::non_retryable(Some("model_failed".to_owned()), "boom"),
        }),
    ];
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        fail_payloads,
    );
    let (u1, next_payloads) =
        user_message_payloads(&ids, &mut clock, &thread_id, "next-user", true);
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        next_payloads,
    );
    let error = storage
        .thread_terminal_error(&thread_id)
        .unwrap()
        .expect("normal model.failed targets next user");
    assert_eq!(error.error.message, "boom");
    assert_eq!(error.target_message_id, Some(u1.clone()));
    let projections = storage.message_projections(&thread_id).unwrap();
    assert!(projections.iter().any(|p| p.message.id == u0));
    assert!(
        projections
            .iter()
            .all(|p| !p.message.content.iter().any(|b| b.is_special()))
    );

    // thread.terminated projects status and blocks normal append.
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        vec![EventPayload::ThreadTerminated(ThreadTerminatedPayload {
            reason: Some("closed".to_owned()),
            cancelled_open_turns: Vec::new(),
        })],
    );
    assert_eq!(
        storage.get_thread(&thread_id).unwrap().unwrap().status,
        ThreadStatus::Terminated
    );
    // Rebuild reproduces projections and error context.
    let before = storage.counts().unwrap();
    storage.rebuild_projections().unwrap();
    assert_eq!(storage.counts().unwrap(), before);
    let error_after = storage
        .thread_terminal_error(&thread_id)
        .unwrap()
        .expect("terminal error summary survives rebuild");
    assert_eq!(error_after.error.message, "boom");
    assert_eq!(error_after.target_message_id, Some(u1));
}

#[test]
fn inv_pers_1_3_hist_6_non_fork_orphan_terminal_events_are_rejected_with_zero_rows() {
    // INV-PERS-1, INV-PERS-3, INV-HIST-6: orphan terminal projection rows are
    // only allowed in fork init closure. Non-fork init flows must reject
    // model.failed / tool.call.failed / step.checkpointed without requested/started.
    let storage = open_manual_memory(64);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);

    // model.failed without model.requested
    let thread_a = ids.next_thread_id();
    let (u_a, first_a) = user_message_payloads(&ids, &mut clock, &thread_a, "a", true);
    let head_a = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_a, first_a);
    let before_a = storage.counts().unwrap();
    let seg_a = ids.next_segment_id();
    let batch_a = thread_batch(
        &bot_id,
        &thread_a,
        seg_a,
        Some(head_a.clone()),
        vec![EventPayload::ModelFailed(ModelFailedPayload {
            turn_id: ids.next_turn_id(),
            trigger_message_id: u_a,
            reply_message_id: ids.next_message_id(),
            error: TerminalErrorRef::non_retryable(Some("model_failed".to_owned()), "orphan"),
        })],
        &mut clock,
    );
    storage.enqueue_thread(batch_a).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.counts().unwrap(), before_a);
    assert!(storage.is_thread_degraded(&thread_a));
    assert_eq!(
        storage
            .get_thread(&thread_a)
            .unwrap()
            .unwrap()
            .head_segment_id,
        Some(head_a.clone())
    );

    // tool.call.failed without tool.call.started
    let thread_b = ids.next_thread_id();
    let (_, first_b) = user_message_payloads(&ids, &mut clock, &thread_b, "b", true);
    let head_b = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_b, first_b);
    let before_b = storage.counts().unwrap();
    let seg_b = ids.next_segment_id();
    let batch_b = thread_batch(
        &bot_id,
        &thread_b,
        seg_b,
        Some(head_b.clone()),
        vec![tool_failed_payload(&ids.next_tool_call_id())],
        &mut clock,
    );
    storage.enqueue_thread(batch_b).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.counts().unwrap(), before_b);
    assert!(storage.is_thread_degraded(&thread_b));

    // step.checkpointed without a requested/responded turn
    let thread_c = ids.next_thread_id();
    let (u_c, first_c) = user_message_payloads(&ids, &mut clock, &thread_c, "c", true);
    let head_c = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_c, first_c);
    let before_c = storage.counts().unwrap();
    let seg_c = ids.next_segment_id();
    let batch_c = thread_batch(
        &bot_id,
        &thread_c,
        seg_c,
        Some(head_c.clone()),
        vec![EventPayload::StepCheckpointed(StepCheckpointedPayload {
            turn_id: ids.next_turn_id(),
            reply_message_id: ids.next_message_id(),
            consumed_message_ids: vec![u_c],
        })],
        &mut clock,
    );
    storage.enqueue_thread(batch_c).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.counts().unwrap(), before_c);
    assert!(storage.is_thread_degraded(&thread_c));
    storage.validate_history_graph().unwrap();
    let _ = (head_a, head_b, head_c);
}

#[test]
fn inv_pers_6_graph_rejects_segment_with_missing_middle_event_rows() {
    // INV-PERS-6: segment coverage requires count == last_seq-first_seq+1, not
    // just matching min/max; deleting a middle event row fails closed.
    let dir = TempDir::new();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let storage = open_manual(&dir.db_path(), 16);
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let (_, payloads) = user_message_payloads(&ids, &mut clock, &thread_id, "mid", true);
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, payloads);
    let mut storage = storage;
    storage.shutdown().unwrap();
    {
        let conn = raw_connection(&dir.db_path());
        conn.execute(
            "DELETE FROM event_log
             WHERE segment_id = ?1
               AND seq = (SELECT MIN(seq) + 1 FROM event_log WHERE segment_id = ?1)",
            rusqlite::params![head.as_str()],
        )
        .unwrap();
    }
    let storage = open_manual(&dir.db_path(), 16);
    let error = storage.load_history_graph().unwrap_err();
    assert!(matches!(error, StorageError::CorruptHistory { .. }));
    assert!(error.to_string().contains(head.as_str()));
    assert!(matches!(
        storage.thread_history(&thread_id).unwrap_err(),
        StorageError::CorruptHistory { .. }
    ));
    assert!(matches!(
        storage.rebuild_projections().unwrap_err(),
        StorageError::CorruptHistory { .. }
    ));
}

#[test]
fn inv_pers_1_job_started_must_match_tool_call_turn_and_reply() {
    // INV-PERS-1: job.started projection validates the originating active tool
    // call turn/reply/tool_name consistently with tool call projections.
    let storage = open_manual_memory(64);
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let (u0, mut initial) = user_message_payloads(&ids, &mut clock, &thread_id, "u0", true);
    let turn = ids.next_turn_id();
    let reply = ids.next_message_id();
    initial.extend(model_reply_payloads(
        &ids, &mut clock, &thread_id, &u0, &turn, &reply, "r", false,
    ));
    let call = ids.next_tool_call_id();
    initial.push(EventPayload::ToolCallStarted(ToolCallStartedPayload {
        call_id: call.clone(),
        turn_id: turn.clone(),
        reply_message_id: reply.clone(),
        provider_call_id: None,
        tool_name: "shell".to_owned(),
        input: JsonValue::Null,
        idempotency_key: "idem-job-valid".to_owned(),
        attempt: 1,
    }));
    let head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, initial);
    let before = storage.counts().unwrap();
    let wrong_reply = ids.next_message_id();
    let wrong_job = thread_batch(
        &bot_id,
        &thread_id,
        ids.next_segment_id(),
        Some(head.clone()),
        vec![EventPayload::JobStarted(JobStartedPayload {
            job_id: call.clone(),
            call_id: call.clone(),
            turn_id: turn.clone(),
            reply_message_id: wrong_reply,
            tool_name: "shell".to_owned(),
            job_type: JobType::Shell,
            input: JsonValue::Null,
            background: false,
            notification_id: None,
            child_thread_id: None,
        })],
        &mut clock,
    );
    storage.enqueue_thread(wrong_job).unwrap();
    let step = storage.writer_step().unwrap();
    assert!(matches!(
        step.outcome,
        WriteOutcome::Failed(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.counts().unwrap(), before);
    assert!(storage.is_thread_degraded(&thread_id));
    let _ = head;
}

#[test]
fn inv_pers_6_graph_rejects_invalid_thread_hook_ledger_rows() {
    // INV-PERS-6 / INV-PLG-6: load_history_graph fail-closed validates
    // thread_hook_ledger core-defined fields.
    let dir = TempDir::new();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &thread_id,
        &mut head,
        vec![EventPayload::ThreadHookExecuted(
            CoreHookExecution::new(
                CoreHookScope::Thread,
                CoreHookOwner::Plugin {
                    plugin_id: "memory".to_owned(),
                },
                CoreHookStage::ThreadInit,
                0,
                CoreHookOutcome::Empty,
                vec![],
            )
            .unwrap(),
        )],
    );
    storage.load_history_graph().unwrap();
    storage.shutdown().unwrap();
    {
        let conn = raw_connection(&dir.db_path());
        conn.execute(
            "UPDATE thread_hook_ledger SET owner_id = 'bad plugin id' WHERE thread_id = ?1",
            rusqlite::params![thread_id.as_str()],
        )
        .unwrap();
    }
    let storage = open_manual(&dir.db_path(), 16);
    let error = storage.load_history_graph().unwrap_err();
    assert!(matches!(error, StorageError::CorruptHistory { .. }));
}

#[test]
fn inv_pers_12_storage_rejects_ledger_append_with_unknown_target() {
    // INV-PERS-12 / INV-PLG-6: RootTurn/Message scope targets must already belong
    // to the thread logical history; a hanging target rolls back the durable batch.
    for root_scope in [false, true] {
        let storage = open_manual_memory(16);
        let ids = DeterministicIdGenerator::new(1_700_000_000_000);
        let mut clock = Clock::new();
        let bot_id = setup_bot(&storage, &ids, &mut clock);
        let thread_id = ids.next_thread_id();
        let head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
        let missing = MessageId::parse("msg_018f0000-0000-7000-8000-0000000000fe").unwrap();
        let (scope, stage) = if root_scope {
            (
                CoreHookScope::RootTurn {
                    trigger_message_id: missing.clone(),
                },
                CoreHookStage::FirstModelRequest,
            )
        } else {
            (
                CoreHookScope::Message {
                    message_id: missing.clone(),
                },
                CoreHookStage::InboxDelivered,
            )
        };
        let before = storage.counts().unwrap();
        let outcome = if stage == CoreHookStage::InboxDelivered {
            CoreHookOutcome::Observed
        } else {
            CoreHookOutcome::Empty
        };
        let mut payloads = vec![EventPayload::ThreadHookExecuted(
            CoreHookExecution::new(
                scope,
                CoreHookOwner::Plugin {
                    plugin_id: "memory".to_owned(),
                },
                stage,
                0,
                outcome,
                vec![],
            )
            .unwrap(),
        )];
        if stage == CoreHookStage::InboxDelivered {
            // Observation ledgers must be merged with a real delivery event
            // batch; the dangling Message scope target is still rejected.
            let valid_id = ids.next_message_id();
            payloads.extend(inbox_payloads(
                &valid_id,
                &thread_id,
                ItemType::User,
                Delivery::Steer,
                false,
                MessageSource::User,
                text_blocks("valid delivery", Provenance::User),
                None,
                &mut clock,
            ));
        }
        let batch = thread_batch(
            &bot_id,
            &thread_id,
            ids.next_segment_id(),
            Some(head.clone()),
            payloads,
            &mut clock,
        );
        assert_eq!(
            storage.enqueue_thread(batch).unwrap(),
            EnqueueOutcome::Accepted
        );
        let step = storage.writer_step().unwrap();
        match step.outcome {
            WriteOutcome::Failed(StorageError::InvalidEvent(message)) => {
                assert!(
                    message.contains("not in thread") && message.contains(missing.as_str()),
                    "unexpected error: {message}"
                );
            }
            other => panic!("expected InvalidEvent, got {other:?}"),
        }
        assert_eq!(storage.counts().unwrap(), before);
    }
}

#[test]
fn inv_pers_6_inv_pers_12_graph_and_query_reject_hanging_core_ledger_target() {
    // INV-PERS-6 / INV-PERS-12: graph, thread query, and restore input fail
    // closed when a ledger scope target does not exist in logical history.
    let dir = TempDir::new();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
    let (_, events) = user_message_payloads(&ids, &mut clock, &thread_id, "known", true);
    append_thread_payloads(
        &storage, &ids, &mut clock, &bot_id, &thread_id, &mut head, events,
    );
    storage.shutdown().unwrap();
    let missing = MessageId::parse("msg_018f0000-0000-7000-8000-0000000000fd").unwrap();
    {
        let conn = raw_connection(&dir.db_path());
        conn.execute(
            "INSERT INTO thread_hook_ledger
             (thread_id, scope_kind, scope_id, owner_kind, owner_id, stage, occurrence, outcome, block_ids_json)
             VALUES (?1, 'root_turn', ?2, 'plugin', 'memory', 'first_model_request', 0, 'empty', '[]')",
            rusqlite::params![thread_id.as_str(), missing.as_str()],
        )
        .unwrap();
    }
    let storage = open_manual(&dir.db_path(), 16);
    let graph_error = storage.load_history_graph().unwrap_err();
    assert!(
        matches!(graph_error, StorageError::CorruptHistory { .. }),
        "unexpected error: {graph_error:?}"
    );
    assert!(matches!(
        storage.get_thread(&thread_id),
        Err(StorageError::CorruptHistory { .. })
    ));
    assert!(matches!(
        storage.thread_restore_input(&thread_id),
        Err(StorageError::CorruptHistory { .. })
    ));
    assert!(matches!(
        storage.thread_recovery_snapshot(&thread_id),
        Err(StorageError::CorruptHistory { .. })
    ));
}

#[test]
fn inv_pers_6_inv_pers_12_graph_and_query_reject_cross_thread_core_ledger_target() {
    // INV-PERS-6 / INV-PERS-12: a scope target belonging to another thread is
    // rejected even though the message id itself exists in storage.
    let dir = TempDir::new();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let first = ids.next_thread_id();
    let mut first_head = create_thread(&storage, &ids, &mut clock, &bot_id, &first, vec![]);
    let (_, first_events) = user_message_payloads(&ids, &mut clock, &first, "first", true);
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &first,
        &mut first_head,
        first_events,
    );
    let second = ids.next_thread_id();
    let mut second_head = create_thread(&storage, &ids, &mut clock, &bot_id, &second, vec![]);
    let (second_msg, second_events) =
        user_message_payloads(&ids, &mut clock, &second, "second", true);
    append_thread_payloads(
        &storage,
        &ids,
        &mut clock,
        &bot_id,
        &second,
        &mut second_head,
        second_events,
    );
    storage.shutdown().unwrap();
    {
        let conn = raw_connection(&dir.db_path());
        conn.execute(
            "INSERT INTO thread_hook_ledger
             (thread_id, scope_kind, scope_id, owner_kind, owner_id, stage, occurrence, outcome, block_ids_json)
             VALUES (?1, 'message', ?2, 'plugin', 'memory', 'inbox_delivered', 0, 'observed', '[]')",
            rusqlite::params![first.as_str(), second_msg.as_str()],
        )
        .unwrap();
    }
    let storage = open_manual(&dir.db_path(), 16);
    let graph_error = storage.load_history_graph().unwrap_err();
    assert!(
        matches!(graph_error, StorageError::CorruptHistory { .. }),
        "unexpected error: {graph_error:?}"
    );
    assert!(matches!(
        storage.get_thread(&first),
        Err(StorageError::CorruptHistory { .. })
    ));
    assert!(
        storage.get_thread(&second).unwrap().is_some(),
        "unrelated thread without invalid ledger remains readable"
    );
}

#[test]
fn inv_pers_12_rebuild_fails_closed_on_core_ledger_event_with_dangling_target() {
    // INV-PERS-12 / INV-PERS-4: rebuilding projections from a ledger event
    // whose scope target is absent from thread logical history fails closed and
    // rolls back instead of recreating a dangling ledger row.
    let dir = TempDir::new();
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let mut clock = Clock::new();
    let mut storage = open_manual(&dir.db_path(), 16);
    let bot_id = setup_bot(&storage, &ids, &mut clock);
    let thread_id = ids.next_thread_id();
    let mut head = create_thread(&storage, &ids, &mut clock, &bot_id, &thread_id, vec![]);
    let (msg_id, mut events) = user_message_payloads(&ids, &mut clock, &thread_id, "known", true);
    events.push(EventPayload::ThreadHookExecuted(
        CoreHookExecution::new(
            CoreHookScope::Message {
                message_id: msg_id.clone(),
            },
            CoreHookOwner::Plugin {
                plugin_id: "memory".to_owned(),
            },
            CoreHookStage::InboxDelivered,
            0,
            CoreHookOutcome::Observed,
            vec![],
        )
        .unwrap(),
    ));
    append_thread_payloads(
        &storage, &ids, &mut clock, &bot_id, &thread_id, &mut head, events,
    );
    storage.shutdown().unwrap();
    let missing = MessageId::parse("msg_018f0000-0000-7000-8000-0000000000fb").unwrap();
    {
        let conn = raw_connection(&dir.db_path());
        let payload: String = conn
            .query_row(
                "SELECT payload FROM event_log WHERE kind = 'thread.hook_executed'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let corrupted = payload.replacen(msg_id.as_str(), missing.as_str(), 1);
        assert_ne!(corrupted, payload);
        conn.execute(
            "UPDATE event_log SET payload = ?1 WHERE kind = 'thread.hook_executed'",
            rusqlite::params![corrupted],
        )
        .unwrap();
    }
    let storage = open_manual(&dir.db_path(), 16);
    let before = storage.counts().unwrap();
    let error = storage.rebuild_projections().unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidEvent(_)),
        "unexpected error: {error:?}"
    );
    assert_eq!(storage.counts().unwrap(), before);
}
