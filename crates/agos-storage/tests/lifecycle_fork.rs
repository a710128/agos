//! Lifecycle tombstone cascade, interrupt transaction, and fork tests.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md,
//! docs/architecture/scheduler.md

use agos_domain::{
    Bot, BotId, ContentBlock, DeliveryMode, DeterministicIdGenerator, ErrorInfo, FinishReason,
    InboxItem, InboxItemType, JobStatus, JobType, Message, MessageId, MessageSource,
    NotificationState, Provenance, Thread, ThreadId, ThreadStatus, Timestamp, ToolCallId, TurnId,
};
use agos_domain::{CopiedFrom, EventKind};
use agos_storage::{
    CompleteToolCall, EventQuery, ForkThreadRequest, JobCompletionRequest, JobStartRecord,
    ModelRequestRecord, ModelResponseCommit, RestartRecoveryRequest, Storage, StorageError,
    ToolCallStartSpec, ToolCompletionStatus,
};
use serde_json::{Value, json};

fn bot_id(n: u16) -> BotId {
    BotId::parse(format!("bot_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("bot")
}
fn thread_id(n: u16) -> ThreadId {
    ThreadId::parse(format!("thr_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("thread")
}
fn message_id(n: u16) -> MessageId {
    MessageId::parse(format!("msg_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("message")
}
fn turn_id(n: u16) -> TurnId {
    TurnId::parse(format!("turn_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("turn")
}
fn call_id(n: u16) -> ToolCallId {
    ToolCallId::parse(format!("call_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("call")
}
fn ts(millis: u64) -> Timestamp {
    Timestamp::from_unix_millis(millis)
}

fn create_bot(storage: &Storage) {
    storage
        .create_bot(&Bot::with_priority(
            bot_id(1),
            Some("assistant".to_owned()),
            128,
            ts(100),
        ))
        .expect("bot");
}

fn create_thread(storage: &Storage, n: u16, parent: Option<u16>, priority: u8) {
    let thread = Thread::from_parts(
        thread_id(n),
        bot_id(1),
        Some(format!("thread-{n}")),
        parent.map(thread_id),
        priority,
        ThreadStatus::Active,
        ts(101 + u64::from(n)),
    );
    storage.create_thread(&thread).expect("thread");
}

fn user_item(n: u16, text: &str, wake: bool) -> InboxItem {
    InboxItem::new(
        message_id(n),
        InboxItemType::User,
        DeliveryMode::Steer,
        wake,
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        vec![ContentBlock::text(
            text,
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )],
        format!("d-{n}"),
        None,
        ts(200 + u64::from(n)),
    )
}

fn deliver_user(storage: &Storage, thread: u16, id: u16, text: &str, at: u64) {
    storage
        .enqueue_inbox(&thread_id(thread), user_item(id, text, true))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread_id(thread), &message_id(id), ts(at))
        .expect("deliver");
}

fn result_message(
    thread: u16,
    id: u16,
    call: &ToolCallId,
    tool_name: &str,
    content: &str,
    is_error: bool,
) -> Message {
    Message::new(
        message_id(id),
        thread_id(thread),
        MessageSource::Tool {
            name: tool_name.to_owned(),
        },
        vec![ContentBlock::tool_result(
            call.clone(),
            content,
            is_error,
            Provenance::Tool {
                name: tool_name.to_owned(),
            },
        )],
        false,
        call.to_string(),
        ts(800 + u64::from(id)),
    )
}

fn request_and_respond_tools(
    storage: &Storage,
    thread: u16,
    turn_n: u16,
    reply_n: u16,
    trigger_n: u16,
    tools: &[(u16, &str, Value)],
) {
    let mut content = Vec::new();
    let mut specs = Vec::new();
    for (call_n, name, input) in tools {
        content.push(ContentBlock::tool_call(
            call_id(*call_n),
            *name,
            serde_json::to_string(input).expect("json"),
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "script".to_owned(),
            },
        ));
        specs.push(ToolCallStartSpec {
            call_id: call_id(*call_n),
            provider_call_id: None,
            tool_name: (*name).to_owned(),
            input: input.clone(),
            idempotency_key: call_id(*call_n).to_string(),
            attempt: 1,
        });
    }
    let reply = Message::new(
        message_id(reply_n),
        thread_id(thread),
        MessageSource::Model,
        content,
        false,
        format!("reply-{reply_n}"),
        ts(500 + u64::from(reply_n)),
    );
    let message_ids = if turn_n == 1 {
        vec![message_id(trigger_n)]
    } else {
        Vec::new()
    };
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_id(thread),
            turn_id: turn_id(turn_n),
            trigger_message_id: message_id(trigger_n),
            reply_message_id: message_id(reply_n),
            message_ids,
            created_at: ts(510 + u64::from(turn_n)),
        })
        .expect("request");
    storage
        .commit_model_response(ModelResponseCommit {
            thread_id: thread_id(thread),
            turn_id: turn_id(turn_n),
            reply,
            finish_reason: FinishReason::ToolCalls,
            usage: None,
            tool_calls: specs,
            consumed_message_ids: Vec::new(),
            created_at: ts(520 + u64::from(turn_n)),
        })
        .expect("commit response");
}

fn simple_reply(storage: &Storage, thread: u16, turn_n: u16, reply_n: u16, trigger_n: u16) {
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_id(thread),
            turn_id: turn_id(turn_n),
            trigger_message_id: message_id(trigger_n),
            reply_message_id: message_id(reply_n),
            message_ids: if turn_n == 1 {
                vec![message_id(trigger_n)]
            } else {
                Vec::new()
            },
            created_at: ts(510 + u64::from(turn_n)),
        })
        .expect("request");
    let reply = Message::new(
        message_id(reply_n),
        thread_id(thread),
        MessageSource::Model,
        vec![ContentBlock::text(
            format!("reply-{reply_n}"),
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "script".to_owned(),
            },
        )],
        false,
        format!("reply-{reply_n}"),
        ts(520 + u64::from(reply_n)),
    );
    storage
        .commit_model_response(ModelResponseCommit {
            thread_id: thread_id(thread),
            turn_id: turn_id(turn_n),
            reply,
            finish_reason: FinishReason::Stop,
            usage: None,
            tool_calls: Vec::new(),
            consumed_message_ids: if turn_n == 1 {
                vec![message_id(trigger_n)]
            } else {
                Vec::new()
            },
            created_at: ts(530 + u64::from(turn_n)),
        })
        .expect("commit simple");
}

fn start_job(
    storage: &Storage,
    call: ToolCallId,
    tool_name: &str,
    job_type: JobType,
    background: bool,
    notification: Option<u16>,
    child: Option<ThreadId>,
) {
    let record = storage
        .get_tool_call(&call)
        .expect("get call")
        .expect("call exists");
    storage
        .start_job(JobStartRecord {
            thread_id: record.thread_id.clone(),
            job_id: call.clone(),
            call_id: call.clone(),
            turn_id: record.turn_id.clone(),
            reply_message_id: record.reply_message_id.clone(),
            tool_name: tool_name.to_owned(),
            job_type,
            description: Some("desc".to_owned()),
            input: json!({"command":"cmd","description":"desc"}),
            background,
            notification_id: notification.map(message_id),
            child_thread_id: child,
            created_at: ts(600),
        })
        .expect("start job");
}

#[test]
fn terminate_cascade_writes_deterministic_close_events_and_tombstones_in_one_transaction() {
    // INV-THREAD-6/9 + INV-PERSIST-5: owner termination recursively tombstones all
    // descendants in one transaction with deterministic close order and read-only history.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    create_thread(&storage, 2, Some(1), 128);
    create_thread(&storage, 3, Some(1), 128);
    create_thread(&storage, 4, Some(2), 128);
    // A child of another branch that should not be touched.
    deliver_user(&storage, 1, 1, "hello", 300);
    // Turn 1 responded with two tools; tool 10 is a foreground Job, tool 11 stays started.
    request_and_respond_tools(
        &storage,
        1,
        1,
        2,
        1,
        &[
            (10, "fake_shell", json!({"command":"fg"})),
            (11, "fake_echo", json!({"text":"x"})),
        ],
    );
    start_job(
        &storage,
        call_id(10),
        "fake_shell",
        JobType::Shell,
        false,
        None,
        None,
    );
    // Turn 2 background shell Job running (tool already completed running with checkpoint).
    request_and_respond_tools(
        &storage,
        1,
        2,
        3,
        1,
        &[(12, "fake_shell", json!({"command":"bg"}))],
    );
    start_job(
        &storage,
        call_id(12),
        "fake_shell",
        JobType::Shell,
        true,
        Some(50),
        None,
    );
    storage
        .complete_tool_call(CompleteToolCall {
            call_id: call_id(12),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"status":"running","output":"started"})),
            error: None,
            duration_ms: 1,
            result_message: result_message(1, 30, &call_id(12), "fake_shell", "started", false),
            checkpoint: Some(agos_storage::StepCheckpointInput {
                turn_id: turn_id(2),
                reply_message_id: message_id(3),
                consumed_message_ids: Vec::new(),
            }),
            created_at: ts(610),
        })
        .expect("complete bg tool");
    // Turn 3 open, unresponded model request.
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_id(1),
            turn_id: turn_id(3),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(4),
            message_ids: Vec::new(),
            created_at: ts(620),
        })
        .expect("open turn");
    // Pending inbox item on root must be preserved read-only.
    storage
        .enqueue_inbox(&thread_id(1), user_item(60, "pending", false))
        .expect("pending");
    // Open work on a descendant.
    deliver_user(&storage, 2, 70, "child work", 310);
    simple_reply(&storage, 2, 10, 20, 70);

    let mut ids = DeterministicIdGenerator::new(70_000);
    let outcome = storage
        .terminate_thread(
            &thread_id(1),
            Some("shutdown".to_owned()),
            ts(2000),
            &mut ids,
        )
        .expect("terminate");
    assert_eq!(
        outcome.affected_thread_ids,
        vec![thread_id(1), thread_id(2), thread_id(4), thread_id(3)]
    );
    let kinds: Vec<EventKind> = outcome.events.iter().map(|event| event.kind).collect();
    // Root close order prefix: calls 10 then 11, associated job 10 cancelled, result
    // messages, remaining background job 12 cancelled, open turn 3 failed, tombstone.
    assert_eq!(
        &kinds[..11],
        &[
            EventKind::ToolCallFailed,
            EventKind::JobCompleted,
            EventKind::MessageAppended,
            EventKind::ToolCallFailed,
            EventKind::MessageAppended,
            EventKind::JobCompleted,
            EventKind::ModelFailed,
            EventKind::ThreadTerminated,
            // child 2 has no open work besides simple reply checkpointed
            EventKind::ThreadTerminated,
            EventKind::ThreadTerminated,
            EventKind::ThreadTerminated,
        ]
    );
    assert_eq!(
        outcome.events[0].payload["call_id"],
        call_id(10).to_string()
    );
    assert_eq!(outcome.events[0].payload["error"]["agos_code"], "cancelled");
    assert_eq!(outcome.events[1].payload["job_id"], call_id(10).to_string());
    assert_eq!(outcome.events[1].payload["status"], "cancelled");
    assert_eq!(
        outcome.events[3].payload["call_id"],
        call_id(11).to_string()
    );
    assert_eq!(outcome.events[5].payload["job_id"], call_id(12).to_string());
    assert_eq!(outcome.events[6].payload["turn_id"], turn_id(3).to_string());
    // No synthetic cancellation notifications were enqueued.
    let pending = storage.inbox_pending(&thread_id(1)).expect("pending");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].item.id, message_id(60));
    let tombstone = &outcome.events[7];
    assert_eq!(tombstone.kind, EventKind::ThreadTerminated);
    assert_eq!(tombstone.payload["operation"], "terminate");
    assert_eq!(tombstone.payload["caused_by"]["kind"], "thread_terminate");
    assert_eq!(
        tombstone.payload["caused_by"]["root_thread_id"],
        thread_id(1).to_string()
    );
    assert_eq!(tombstone.payload["caused_by"]["bot_id"], Value::Null);
    assert_eq!(tombstone.payload["reason"], "shutdown");
    assert_eq!(
        tombstone.payload["cancelled_open_turns"],
        json!([turn_id(1).to_string(), turn_id(3).to_string()])
    );
    // Every affected thread is terminated; history/inbox stay readable.
    for id in [1u16, 2, 3, 4] {
        assert_eq!(
            storage
                .get_thread(&thread_id(id))
                .expect("thread")
                .expect("exists")
                .status(),
            ThreadStatus::Terminated
        );
    }
    assert!(
        !storage
            .thread_history(&thread_id(1))
            .expect("history")
            .is_empty()
    );
    assert!(storage.inbox_pending(&thread_id(1)).expect("pending").len() == 1);
    // Tombstone is the last event for each affected thread; further writes rejected.
    let seq_before = storage.last_seq().expect("seq");
    for id in [1u16, 2, 3, 4] {
        let events = storage
            .read_events(&EventQuery {
                thread_id: Some(thread_id(id)),
                ..EventQuery::default()
            })
            .expect("thread events");
        assert_eq!(
            events.last().expect("last").kind,
            EventKind::ThreadTerminated
        );
    }
    assert!(matches!(
        storage.enqueue_inbox(&thread_id(1), user_item(61, "after", true)),
        Err(StorageError::Conflict(_))
    ));
    assert!(matches!(
        storage.cancel_inbox(
            &thread_id(1),
            &message_id(60),
            agos_storage::InboxCancelReason::User,
            ts(2001)
        ),
        Err(StorageError::Conflict(_))
    ));
    let mut late_ids = DeterministicIdGenerator::new(1);
    let repeated = storage
        .terminate_thread(&thread_id(1), None, ts(2002), &mut late_ids)
        .expect("repeat terminate");
    assert!(repeated.affected_thread_ids.is_empty());
    assert!(repeated.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // terminated -> deleted upgrade cascades to all non-deleted descendants.
    let deleted = storage
        .delete_thread(&thread_id(1), None, ts(2003), &mut late_ids)
        .expect("delete upgrade");
    assert_eq!(
        deleted.affected_thread_ids,
        vec![thread_id(1), thread_id(2), thread_id(4), thread_id(3)]
    );
    for event in &deleted.events {
        assert_eq!(event.kind, EventKind::ThreadDeleted);
        assert_eq!(event.payload["operation"], "delete");
        assert_eq!(event.payload["caused_by"]["kind"], "thread_delete");
    }
    for id in [1u16, 2, 3, 4] {
        assert_eq!(
            storage
                .get_thread(&thread_id(id))
                .expect("thread")
                .expect("exists")
                .status(),
            ThreadStatus::Deleted
        );
    }
    let repeated_delete = storage
        .delete_thread(&thread_id(1), None, ts(2004), &mut late_ids)
        .expect("repeat delete");
    assert!(repeated_delete.affected_thread_ids.is_empty());
    assert!(repeated_delete.events.is_empty());
    // Deleted cannot downgrade to terminated.
    let downgrade = storage
        .terminate_thread(&thread_id(1), None, ts(2005), &mut late_ids)
        .expect("terminate deleted");
    assert!(downgrade.affected_thread_ids.is_empty());
    assert!(downgrade.events.is_empty());
    // Creating a child under a tombstoned parent is rejected.
    let child = Thread::from_parts(
        thread_id(9),
        bot_id(1),
        None,
        Some(thread_id(1)),
        128,
        ThreadStatus::Active,
        ts(2006),
    );
    assert!(matches!(
        storage.create_thread(&child),
        Err(StorageError::Conflict(_))
    ));

    // Rebuild keeps tombstone statuses and history.
    let history = storage.thread_history(&thread_id(1)).expect("history");
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        storage.thread_history(&thread_id(1)).expect("history"),
        history
    );
    assert_eq!(
        storage
            .get_thread(&thread_id(1))
            .expect("thread")
            .expect("exists")
            .status(),
        ThreadStatus::Deleted
    );
}

#[test]
fn bot_delete_writes_bot_tombstone_first_then_forest_preorder_and_is_idempotent() {
    // INV-PERSIST-5: bot.delete cascades to all Threads in one transaction without orphans.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 3, None, 128);
    create_thread(&storage, 1, None, 128);
    create_thread(&storage, 2, Some(1), 128);
    create_thread(&storage, 4, Some(3), 128);

    let mut ids = DeterministicIdGenerator::new(80_000);
    let outcome = storage
        .delete_bot(&bot_id(1), Some("bye".to_owned()), ts(2100), &mut ids)
        .expect("delete bot");
    assert_eq!(
        outcome.bot_deleted.as_ref().expect("bot deleted").kind,
        EventKind::BotDeleted
    );
    assert_eq!(outcome.events[0].kind, EventKind::BotDeleted);
    assert_eq!(outcome.events[0].payload["reason"], "bye");
    assert_eq!(
        outcome.affected_thread_ids,
        vec![thread_id(1), thread_id(2), thread_id(3), thread_id(4)]
    );
    let deleted_kinds: Vec<EventKind> = outcome
        .events
        .iter()
        .filter(|event| event.kind == EventKind::ThreadDeleted)
        .map(|event| event.kind)
        .collect();
    assert_eq!(deleted_kinds.len(), 4);
    for event in outcome
        .events
        .iter()
        .filter(|event| event.kind == EventKind::ThreadDeleted)
    {
        assert_eq!(event.payload["operation"], "delete");
        assert_eq!(event.payload["caused_by"]["kind"], "bot_delete");
        assert_eq!(event.payload["caused_by"]["bot_id"], bot_id(1).to_string());
        assert_eq!(event.payload["caused_by"]["root_thread_id"], Value::Null);
    }
    assert_eq!(
        storage
            .get_bot(&bot_id(1))
            .expect("bot")
            .expect("exists")
            .status(),
        agos_domain::BotStatus::Deleted
    );
    for id in [1u16, 2, 3, 4] {
        assert_eq!(
            storage
                .get_thread(&thread_id(id))
                .expect("thread")
                .expect("exists")
                .status(),
            ThreadStatus::Deleted
        );
    }
    // Repeat delete is an idempotent no-op with no events.
    let seq_before = storage.last_seq().expect("seq");
    let repeated = storage
        .delete_bot(&bot_id(1), None, ts(2101), &mut ids)
        .expect("repeat");
    assert!(repeated.bot_deleted.is_none());
    assert!(repeated.affected_thread_ids.is_empty());
    assert!(repeated.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // Deleted Bot refuses thread creation and sends.
    let new_thread = Thread::from_parts(
        thread_id(9),
        bot_id(1),
        None,
        None,
        128,
        ThreadStatus::Active,
        ts(2102),
    );
    assert!(matches!(
        storage.create_thread(&new_thread),
        Err(StorageError::Conflict(_))
    ));
    assert!(matches!(
        storage.enqueue_inbox(&thread_id(1), user_item(9, "x", true)),
        Err(StorageError::Conflict(_))
    ));
}

#[test]
fn interrupt_commits_synchronous_close_order_preserves_inbox_and_is_idempotent() {
    // INV-PERSIST-1/5 + INV-THREAD-9: user interrupt persists cancellation and
    // execution.interrupted in one transaction without tombstones.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    deliver_user(&storage, 1, 1, "work", 300);
    request_and_respond_tools(
        &storage,
        1,
        1,
        2,
        1,
        &[
            (10, "fake_gate", json!({"open": false})),
            (11, "fake_echo", json!({"text":"x"})),
        ],
    );
    start_job(
        &storage,
        call_id(10),
        "fake_gate",
        JobType::Shell,
        false,
        None,
        None,
    );
    storage
        .enqueue_inbox(&thread_id(1), user_item(60, "keep me", true))
        .expect("pending");

    let mut ids = DeterministicIdGenerator::new(90_000);
    let outcome = storage
        .interrupt_thread(&thread_id(1), ts(2200), &mut ids)
        .expect("interrupt");
    assert!(outcome.interrupted);
    assert_eq!(outcome.affected_thread_ids, vec![thread_id(1)]);
    assert_eq!(outcome.cancelled_open_turns, vec![turn_id(1)]);
    let kinds: Vec<EventKind> = outcome.events.iter().map(|event| event.kind).collect();
    assert_eq!(
        kinds,
        vec![
            EventKind::ToolCallFailed,
            EventKind::JobCompleted,
            EventKind::MessageAppended,
            EventKind::ToolCallFailed,
            EventKind::MessageAppended,
            EventKind::StepCheckpointed,
            EventKind::ExecutionInterrupted,
        ]
    );
    assert_eq!(
        outcome.events[0].payload["call_id"],
        call_id(10).to_string()
    );
    assert_eq!(outcome.events[1].payload["job_id"], call_id(10).to_string());
    assert_eq!(outcome.events[2].kind, EventKind::MessageAppended);
    assert_eq!(
        outcome.events[3].payload["call_id"],
        call_id(11).to_string()
    );
    assert_eq!(outcome.events[5].payload["turn_id"], turn_id(1).to_string());
    assert_eq!(outcome.events[6].payload["reason"], "user");
    // Thread remains Active; pending inbox is preserved; no tombstone or notification.
    assert_eq!(
        storage
            .get_thread(&thread_id(1))
            .expect("thread")
            .expect("exists")
            .status(),
        ThreadStatus::Active
    );
    let pending = storage.inbox_pending(&thread_id(1)).expect("pending");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].item.id, message_id(60));
    assert!(pending[0].item.wake);
    // History contains cancelled tool result messages with is_error=true.
    let history = storage.thread_history(&thread_id(1)).expect("history");
    let error_results = history
        .iter()
        .flat_map(|message| message.content())
        .filter(|block| matches!(block, ContentBlock::ToolResult { is_error: true, .. }))
        .count();
    assert_eq!(error_results, 2);
    // Pending wake=true item is suspended by the interrupt marker.
    assert!(
        storage
            .pending_waking_inbox(&thread_id(1))
            .expect("waking")
            .is_empty()
    );
    assert!(
        storage
            .interrupt_mark_suspended(&thread_id(1))
            .expect("suspended")
    );
    // Repeated interrupt is a no-op with no events.
    let seq_before = storage.last_seq().expect("seq");
    let repeated = storage
        .interrupt_thread(&thread_id(1), ts(2201), &mut ids)
        .expect("repeat");
    assert!(!repeated.interrupted);
    assert!(repeated.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    // Recovery after interrupt does not auto resume or create a restart notice.
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(2202),
            },
            &mut ids,
        )
        .expect("recover");
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    assert!(report.events.is_empty());
    // A new waking send clears suspension and makes pending wake items runnable.
    storage
        .enqueue_inbox(&thread_id(1), user_item(61, "new", true))
        .expect("new send");
    let waking = storage
        .pending_waking_inbox(&thread_id(1))
        .expect("waking after");
    assert!(waking.iter().any(|entry| entry.item.id == message_id(61)));
    // Tombstoned Thread interrupt returns false without events.
    storage
        .terminate_thread(&thread_id(1), None, ts(2203), &mut ids)
        .expect("terminate");
    let interrupted_tombstone = storage
        .interrupt_thread(&thread_id(1), ts(2204), &mut ids)
        .expect("interrupt tombstone");
    assert!(!interrupted_tombstone.interrupted);
    assert!(interrupted_tombstone.events.is_empty());
}

#[test]
fn interrupt_recurses_active_descendants_in_root_first_preorder() {
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    create_thread(&storage, 2, Some(1), 128);
    create_thread(&storage, 3, Some(1), 128);
    deliver_user(&storage, 1, 1, "root work", 300);
    // Root open model request.
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_id(1),
            turn_id: turn_id(1),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(2),
            message_ids: vec![message_id(1)],
            created_at: ts(400),
        })
        .expect("root request");
    // Child 2 open model request.
    deliver_user(&storage, 2, 40, "child work", 301);
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_id(2),
            turn_id: turn_id(2),
            trigger_message_id: message_id(40),
            reply_message_id: message_id(41),
            message_ids: vec![message_id(40)],
            created_at: ts(401),
        })
        .expect("child request");

    let mut ids = DeterministicIdGenerator::new(91_000);
    let outcome = storage
        .interrupt_thread(&thread_id(1), ts(2300), &mut ids)
        .expect("interrupt");
    assert!(outcome.interrupted);
    assert_eq!(
        outcome.affected_thread_ids,
        vec![thread_id(1), thread_id(2), thread_id(3)]
    );
    // Every affected thread ends with execution.interrupted in root-first order.
    let markers: Vec<&str> = outcome
        .events
        .iter()
        .filter(|event| event.kind == EventKind::ExecutionInterrupted)
        .filter_map(|event| event.thread_id.as_ref().map(ThreadId::as_str))
        .collect();
    assert_eq!(
        markers,
        vec![
            thread_id(1).as_str(),
            thread_id(2).as_str(),
            thread_id(3).as_str()
        ]
    );
    // Open requests were closed as cancelled model.failed events.
    let model_failed: Vec<&str> = outcome
        .events
        .iter()
        .filter(|event| event.kind == EventKind::ModelFailed)
        .filter_map(|event| {
            event
                .payload
                .get("error")
                .and_then(|e| e.get("agos_code"))
                .and_then(Value::as_str)
        })
        .collect();
    assert_eq!(model_failed, vec!["cancelled", "cancelled"]);
    for id in [1u16, 2, 3] {
        assert_eq!(
            storage
                .get_thread(&thread_id(id))
                .expect("thread")
                .expect("exists")
                .status(),
            ThreadStatus::Active
        );
    }
    // Interrupt model.failed(cancelled) participates in latest-error injection
    // for the next user-delivered message only.
    storage
        .enqueue_inbox(&thread_id(1), user_item(80, "after interrupt", true))
        .expect("enqueue after interrupt");
    storage
        .deliver_inbox(&thread_id(1), &message_id(80), ts(2301))
        .expect("deliver after interrupt");
    let ctx = storage
        .error_context_for_message(&thread_id(1), &message_id(80))
        .expect("ctx")
        .expect("cancelled context");
    assert_eq!(ctx.agos_code, "cancelled");
    assert!(!ctx.retryable);
}

#[test]
fn fork_copies_determined_history_preserves_prefix_appends_tail_and_isolates_ledgers() {
    // INV-THREAD-4/8: fork preserves the complete original history prefix
    // byte-for-byte in model-facing fields and only appends cancellation results
    // or the fork hint after it; original records are never lost.
    // INV-PERSIST-2/4 + INV-TOOL-1: copied events recreate fork history but never
    // enter fork active ledger/idempotency indexes; source ledger is unaffected.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    create_thread(&storage, 2, Some(1), 128);
    // Child thread history must not be copied into the fork.
    deliver_user(&storage, 2, 90, "child history", 301);
    // Source user delivery pair.
    deliver_user(&storage, 1, 1, "hello source", 300);
    // Turn 1 simple response + checkpoint.
    simple_reply(&storage, 1, 1, 2, 1);
    // Turn 2 tool phase: one foreground tool completed, one unterminal, one background Job completed.
    request_and_respond_tools(
        &storage,
        1,
        2,
        3,
        1,
        &[
            (10, "fake_echo", json!({"text":"done"})),
            (11, "fake_gate", json!({"open": false})),
            (12, "fake_shell", json!({"command":"job"})),
        ],
    );
    storage
        .complete_tool_call(CompleteToolCall {
            call_id: call_id(10),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"output":"done"})),
            error: None,
            duration_ms: 2,
            result_message: result_message(1, 20, &call_id(10), "fake_echo", "done", false),
            checkpoint: None,
            created_at: ts(700),
        })
        .expect("complete tool 10");
    start_job(
        &storage,
        call_id(12),
        "fake_shell",
        JobType::Shell,
        true,
        Some(50),
        None,
    );
    storage
        .complete_tool_call(CompleteToolCall {
            call_id: call_id(12),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"status":"running","output":"started"})),
            error: None,
            duration_ms: 1,
            result_message: result_message(1, 21, &call_id(12), "fake_shell", "started", false),
            checkpoint: None,
            created_at: ts(705),
        })
        .expect("complete background tool running");
    storage
        .complete_job(JobCompletionRequest {
            job_id: call_id(12),
            status: JobStatus::Completed,
            result: Some(json!({"status":"completed","output":"job done","truncated":false})),
            output: Some("job done".to_owned()),
            error: None,
            timeout: None,
            notification_suppressed_by_wait: false,
            wait_completions: Vec::new(),
            checkpoints: Vec::new(),
            created_at: ts(710),
        })
        .expect("complete job");
    storage
        .deliver_inbox(&thread_id(1), &message_id(50), ts(711))
        .expect("deliver job notification");
    // Turn 3 open unresponded model request (tail model.failed).
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_id(1),
            turn_id: turn_id(3),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(4),
            message_ids: Vec::new(),
            created_at: ts(720),
        })
        .expect("open turn");
    // Pending inpbox item must not be copied into fork.
    storage
        .enqueue_inbox(&thread_id(1), user_item(60, "pending source", true))
        .expect("pending");

    let source_history = storage
        .thread_history(&thread_id(1))
        .expect("source history");
    let source_calls = storage
        .tool_calls_for_thread(&thread_id(1))
        .expect("source calls");
    let source_jobs = storage
        .background_jobs(&agos_storage::BackgroundJobQuery {
            thread_id: Some(thread_id(1)),
            ..Default::default()
        })
        .expect("source jobs");
    let source_events = storage
        .read_events(&EventQuery {
            thread_id: Some(thread_id(1)),
            ..EventQuery::default()
        })
        .expect("source events");
    let storage_seq_before_fork = storage.last_seq().expect("seq");

    let mut ids = DeterministicIdGenerator::new(100_000);
    let outcome = storage
        .fork_thread(
            ForkThreadRequest {
                source_thread_id: thread_id(1),
                title: Some("forked".to_owned()),
                priority: None,
                created_at: ts(3000),
            },
            &mut ids,
        )
        .expect("fork");
    let fork_id = outcome.thread.id().clone();
    assert_ne!(fork_id, thread_id(1));
    assert_eq!(outcome.thread.parent_thread_id(), Some(&thread_id(1)));
    assert_eq!(outcome.thread.priority(), 128);
    assert_eq!(outcome.copied_event_count, 21);
    assert_eq!(outcome.events[0].kind, EventKind::ThreadCreated);
    assert_eq!(
        outcome.events[0].payload["parent_thread_id"],
        thread_id(1).to_string()
    );

    // Delivered inbox pair copied with consistent mapped IDs and item_type user.
    let copied_delivered: Vec<_> = outcome
        .events
        .iter()
        .filter(|event| event.kind == EventKind::InboxDelivered && event.copied_from.is_some())
        .collect();
    assert_eq!(
        copied_delivered.len(),
        2,
        "user + job synthetic notification pairs"
    );
    let user_delivered = copied_delivered
        .iter()
        .find(|event| event.payload["item_type"] == "user")
        .expect("user delivered copy");
    let copied_message_id = user_delivered.payload["message"]["id"]
        .as_str()
        .expect("id");
    assert_eq!(
        copied_message_id,
        user_delivered.payload["inbox_id"].as_str().expect("id")
    );
    assert_ne!(copied_message_id, message_id(1).as_str());
    let copied_enqueued_user = outcome
        .events
        .iter()
        .filter(|event| event.kind == EventKind::InboxEnqueued && event.copied_from.is_some())
        .find(|event| event.payload["item"]["id"] == copied_message_id)
        .expect("copied enqueued pair");
    assert_eq!(copied_enqueued_user.payload["item"]["type"], "user");
    assert!(
        outcome
            .events
            .iter()
            .filter(|event| event.copied_from.is_some())
            .all(|event| event.payload["item"]["id"] != message_id(60).to_string())
    );

    // Tail events: tool.call.failed(cancelled) call11, error result, model.failed turn3, step.checkpointed turn2.
    let forked_index = outcome
        .events
        .iter()
        .position(|event| event.kind == EventKind::ThreadForked)
        .expect("thread.forked");
    let tail_kinds: Vec<EventKind> = outcome.events[forked_index - 4..forked_index]
        .iter()
        .map(|event| event.kind)
        .collect();
    assert_eq!(
        tail_kinds,
        vec![
            EventKind::ToolCallFailed,
            EventKind::MessageAppended,
            EventKind::ModelFailed,
            EventKind::StepCheckpointed
        ]
    );
    assert_eq!(outcome.events[forked_index].kind, EventKind::ThreadForked);
    let failed_tail = &outcome.events[forked_index - 4];
    assert!(failed_tail.copied_from.is_none());
    assert_eq!(failed_tail.payload["call_id"], call_id(11).to_string());
    assert_eq!(failed_tail.payload["error"]["agos_code"], "cancelled");
    let forked_event = &outcome.events[forked_index];
    assert_eq!(
        forked_event.payload["source_thread_id"],
        thread_id(1).to_string()
    );
    assert!(forked_event.payload.get("boundary").is_none());
    let copied_summary = &forked_event.payload["copied"];
    assert_eq!(copied_summary["event_count"], outcome.copied_event_count);
    assert!(copied_summary.get("first_source_seq").is_none());
    assert!(copied_summary.get("last_source_seq").is_none());
    let referenced = forked_event.payload["referenced_background_jobs"]
        .as_array()
        .expect("referenced");
    assert_eq!(referenced.len(), 1);
    assert_eq!(referenced[0]["job_id"], call_id(12).to_string());
    assert_eq!(referenced[0]["status"], "completed");
    assert!(referenced[0].get("output").is_none());
    assert!(referenced[0].get("result").is_none());

    // Fork hint synthetic message delivered at tail with source system and wake=false.
    let fork_history = storage.thread_history(&fork_id).expect("fork history");
    assert_eq!(fork_history.len(), source_history.len() + 2);
    for (source, copied) in source_history.iter().zip(&fork_history) {
        assert_eq!(copied.item_type(), source.item_type());
        assert_eq!(copied.source(), source.source());
        assert_eq!(copied.content(), source.content());
        assert_eq!(copied.wake(), source.wake());
        assert_eq!(copied.metadata(), source.metadata());
    }
    let hint = fork_history.last().expect("hint");
    assert_eq!(hint.id(), &outcome.fork_hint_message_id);
    assert_eq!(
        hint.item_type(),
        Some(agos_domain::MessageItemType::Synthetic)
    );
    assert_eq!(hint.source(), &MessageSource::System);
    assert!(!hint.wake());
    let hint_text = hint.content()[0].text_content().expect("hint text");
    assert!(hint_text.starts_with(&format!(
        "<agos_forked source_thread_id=\"{}\">",
        thread_id(1)
    )));
    assert!(!hint_text.contains("source_seq"));
    assert!(!hint_text.contains("\"output\""));
    let hint_metadata: Value =
        serde_json::from_str(hint.metadata().expect("hint metadata")).expect("metadata json");
    assert_eq!(hint_metadata["source_thread_id"], thread_id(1).to_string());
    assert!(hint_metadata.get("source_seq").is_none());
    assert!(
        storage
            .inbox_pending(&fork_id)
            .expect("fork pending")
            .is_empty()
    );
    // Fork active ledgers are empty; source ledgers unchanged.
    assert!(
        storage
            .tool_calls_for_thread(&fork_id)
            .expect("fork calls")
            .is_empty()
    );
    assert!(
        storage
            .background_jobs(&agos_storage::BackgroundJobQuery {
                thread_id: Some(fork_id.clone()),
                ..Default::default()
            })
            .expect("fork jobs")
            .is_empty()
    );
    assert_eq!(
        storage.tool_calls_for_thread(&thread_id(1)).expect("calls"),
        source_calls
    );
    assert_eq!(
        storage
            .background_jobs(&agos_storage::BackgroundJobQuery {
                thread_id: Some(thread_id(1)),
                ..Default::default()
            })
            .expect("jobs"),
        source_jobs
    );
    // Source history and pending inbox are unchanged; source events untouched.
    assert_eq!(
        storage
            .thread_history(&thread_id(1))
            .expect("source history after"),
        source_history
    );
    assert_eq!(
        storage
            .inbox_pending(&thread_id(1))
            .expect("source pending")
            .len(),
        1
    );
    let source_events_after: Vec<_> = storage
        .read_events(&EventQuery {
            thread_id: Some(thread_id(1)),
            ..EventQuery::default()
        })
        .expect("source events after");
    assert_eq!(source_events_after, source_events);
    assert!(storage.last_seq().expect("seq") > storage_seq_before_fork);
    // Child thread history was not copied.
    assert!(
        fork_history
            .iter()
            .all(|message| message.content()[0].text_content() != Some("child history"))
    );

    // Rebuild reproduces fork history/ledgers and preserves item_type.
    let fork_events_before = storage
        .read_events(&EventQuery {
            thread_id: Some(fork_id.clone()),
            ..EventQuery::default()
        })
        .expect("fork events");
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        storage
            .thread_history(&fork_id)
            .expect("fork history rebuilt"),
        fork_history
    );
    assert!(
        storage
            .tool_calls_for_thread(&fork_id)
            .expect("calls rebuilt")
            .is_empty()
    );
    let fork_events_after = storage
        .read_events(&EventQuery {
            thread_id: Some(fork_id.clone()),
            ..EventQuery::default()
        })
        .expect("fork events after");
    assert_eq!(fork_events_after, fork_events_before);
    assert_eq!(
        storage
            .thread_history(&thread_id(1))
            .expect("source history rebuilt"),
        source_history
    );
    // Duplicate copied event source marker and duplicate thread.forked are rejected.
    let copied_source_event = fork_events_before
        .iter()
        .find(|event| event.copied_from.is_some())
        .expect("copied event");
    let duplicate_copy = storage.append_event(agos_storage::NewEvent {
        kind: copied_source_event.kind,
        bot_id: bot_id(1),
        thread_id: Some(fork_id.clone()),
        payload: copied_source_event.payload.clone(),
        created_at: ts(3001),
        copied_from: copied_source_event.copied_from.clone(),
    });
    assert!(duplicate_copy.is_err());
    let duplicate_forked = storage.append_event(agos_storage::NewEvent::new(
        EventKind::ThreadForked,
        bot_id(1),
        Some(fork_id.clone()),
        forked_event.payload.clone(),
        ts(3002),
    ));
    assert!(matches!(duplicate_forked, Err(StorageError::Conflict(_))));
    // Fork priority must not be higher than source.
    assert!(
        storage
            .fork_thread(
                ForkThreadRequest {
                    source_thread_id: thread_id(1),
                    title: None,
                    priority: Some(100),
                    created_at: ts(3003),
                },
                &mut ids,
            )
            .is_err()
    );
}

#[test]
fn fork_of_empty_source_creates_only_hint_and_fork_of_fork_is_ordinary_thread() {
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    let mut ids = DeterministicIdGenerator::new(110_000);
    let outcome = storage
        .fork_thread(
            ForkThreadRequest {
                source_thread_id: thread_id(1),
                title: None,
                priority: Some(200),
                created_at: ts(3100),
            },
            &mut ids,
        )
        .expect("fork empty");
    assert_eq!(outcome.copied_event_count, 0);
    let forked_event = outcome
        .events
        .iter()
        .find(|event| event.kind == EventKind::ThreadForked)
        .expect("thread.forked");
    assert!(forked_event.payload.get("boundary").is_none());
    assert_eq!(forked_event.payload["copied"]["event_count"], 0);
    assert!(
        forked_event.payload["copied"]
            .get("first_source_seq")
            .is_none()
    );
    assert!(
        forked_event.payload["copied"]
            .get("last_source_seq")
            .is_none()
    );
    assert_eq!(
        forked_event.payload["referenced_background_jobs"],
        json!([])
    );
    assert_eq!(outcome.thread.priority(), 200);
    let fork_id = outcome.thread.id().clone();
    let history = storage.thread_history(&fork_id).expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].id(), &outcome.fork_hint_message_id);
    // Fork of a fork is an ordinary Subthread with parent set to the fork.
    let second = storage
        .fork_thread(
            ForkThreadRequest {
                source_thread_id: fork_id.clone(),
                title: Some("fork2".to_owned()),
                priority: Some(210),
                created_at: ts(3101),
            },
            &mut ids,
        )
        .expect("fork of fork");
    assert_eq!(second.thread.parent_thread_id(), Some(&fork_id));
    // The second fork copies the first fork's hint message (not its thread.forked wrapper).
    let second_history = storage.thread_history(second.thread.id()).expect("history");
    assert_eq!(second_history.len(), 2);
    assert_eq!(second_history[0].content(), history[0].content());
    assert_eq!(second_history[1].id(), &second.fork_hint_message_id);
}

#[test]
fn fork_while_source_has_open_turn_closes_fork_turn_without_affecting_source() {
    // Source running work: open model.requested is copied and closed as cancelled
    // only in the fork log; source remains open and resumable.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    deliver_user(&storage, 1, 1, "running", 300);
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_id(1),
            turn_id: turn_id(1),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(2),
            message_ids: vec![message_id(1)],
            created_at: ts(400),
        })
        .expect("open request");
    let mut ids = DeterministicIdGenerator::new(120_000);
    let outcome = storage
        .fork_thread(
            ForkThreadRequest {
                source_thread_id: thread_id(1),
                title: None,
                priority: None,
                created_at: ts(3200),
            },
            &mut ids,
        )
        .expect("fork running");
    let fork_id = outcome.thread.id().clone();
    let kinds: Vec<EventKind> = outcome.events.iter().map(|event| event.kind).collect();
    assert!(kinds.contains(&EventKind::ModelFailed));
    let failed = outcome
        .events
        .iter()
        .find(|event| event.kind == EventKind::ModelFailed)
        .expect("tail model.failed");
    assert!(failed.copied_from.is_none());
    assert_eq!(failed.payload["error"]["agos_code"], "cancelled");
    assert!(
        kinds.windows(2).all(
            |pair| !(pair[0] == EventKind::ModelFailed && pair[1] == EventKind::ModelResponded)
        )
    );
    // Source still has its open model.requested and can be recovered/resumed.
    let source_trace = storage.model_trace(&thread_id(1)).expect("trace");
    assert_eq!(source_trace.len(), 1, "source only has model.requested");
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(3201),
            },
            &mut ids,
        )
        .expect("recover source");
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].thread_id, thread_id(1));
    // Fork thread has no open turn: recovery does not resume it.
    assert!(
        report
            .resumed
            .iter()
            .all(|resume| resume.thread_id != fork_id)
    );
    let _ = (ErrorInfo::non_retryable("x", "y"), NotificationState::None);
}

#[test]
fn fork_copies_error_context_and_source_job_isolation_and_fork_new_jobs_belong_to_fork() {
    // INV-THREAD-2/8: error context applies only to the next user-delivered
    // message; copied error events retain deterministic injection in the fork.
    // INV-PERSIST-4 + INV-TOOL-1: source Job notifications stay on source and
    // new Jobs started by the fork belong to the fork ledger.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    deliver_user(&storage, 1, 1, "source input", 300);
    // Turn 1 fails terminally with a model error.
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_id(1),
            turn_id: turn_id(1),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(2),
            message_ids: vec![message_id(1)],
            created_at: ts(400),
        })
        .expect("request");
    storage
        .record_model_failed(agos_storage::ModelFailedRecord {
            thread_id: thread_id(1),
            turn_id: turn_id(1),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(2),
            error: ErrorInfo::non_retryable("model_unavailable", "upstream down"),
            created_at: ts(401),
        })
        .expect("fail");
    // Turn 2 tool call + background shell Job still running at fork time.
    request_and_respond_tools(
        &storage,
        1,
        2,
        3,
        1,
        &[(10, "fake_shell", json!({"command":"sleep"}))],
    );
    start_job(
        &storage,
        call_id(10),
        "fake_shell",
        JobType::Shell,
        true,
        Some(50),
        None,
    );
    storage
        .complete_tool_call(CompleteToolCall {
            call_id: call_id(10),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"status":"running","output":"started"})),
            error: None,
            duration_ms: 1,
            result_message: result_message(1, 30, &call_id(10), "fake_shell", "started", false),
            checkpoint: None,
            created_at: ts(701),
        })
        .expect("complete running tool");
    let source_history = storage.thread_history(&thread_id(1)).expect("history");

    let mut ids = DeterministicIdGenerator::new(130_000);
    let fork = storage
        .fork_thread(
            ForkThreadRequest {
                source_thread_id: thread_id(1),
                title: Some("fork".to_owned()),
                priority: None,
                created_at: ts(3300),
            },
            &mut ids,
        )
        .expect("fork");
    let fork_id = fork.thread.id().clone();
    let forked_event = fork
        .events
        .iter()
        .find(|event| event.kind == EventKind::ThreadForked)
        .expect("thread.forked");
    assert_eq!(
        forked_event.payload["referenced_background_jobs"][0]["job_id"],
        call_id(10).to_string()
    );
    assert_eq!(
        forked_event.payload["referenced_background_jobs"][0]["status"],
        "running"
    );
    // The fork hint is synthetic, so it never receives error context.
    assert_eq!(
        storage
            .error_context_for_message(&fork_id, &fork.fork_hint_message_id)
            .expect("ctx"),
        None
    );
    // Next user message delivered in the fork receives the copied error context.
    storage
        .enqueue_inbox(&fork_id, user_item(80, "fork user", true))
        .expect("fork enqueue");
    storage
        .deliver_inbox(&fork_id, &message_id(80), ts(3301))
        .expect("fork deliver");
    let context = storage
        .error_context_for_message(&fork_id, &message_id(80))
        .expect("ctx")
        .expect("injected");
    assert_eq!(context.agos_code, "model_unavailable");
    let fork_history = storage.thread_history(&fork_id).expect("fork history");
    // Prefix through the copied turn remains byte-identical in model-facing fields.
    for (source, copied) in source_history.iter().zip(&fork_history) {
        assert_eq!(copied.source(), source.source());
        assert_eq!(copied.content(), source.content());
        assert_eq!(copied.metadata(), source.metadata());
    }

    // Source Job completes after fork: notification is delivered only to source.
    storage
        .complete_job(JobCompletionRequest {
            job_id: call_id(10),
            status: JobStatus::Completed,
            result: Some(json!({"status":"completed","output":"source done"})),
            output: Some("source done".to_owned()),
            error: None,
            timeout: None,
            notification_suppressed_by_wait: false,
            wait_completions: Vec::new(),
            checkpoints: Vec::new(),
            created_at: ts(3302),
        })
        .expect("complete source job");
    let source_pending = storage
        .inbox_pending(&thread_id(1))
        .expect("source pending");
    assert!(
        source_pending
            .iter()
            .any(|entry| entry.item.id == message_id(50))
    );
    assert!(
        storage
            .inbox_pending(&fork_id)
            .expect("fork pending")
            .iter()
            .all(|entry| entry.item.id != message_id(50))
    );
    assert!(
        storage
            .thread_history(&fork_id)
            .expect("fork history")
            .iter()
            .all(|message| message.id() != &message_id(50))
    );

    // A new Job started by the fork belongs to the fork ledger and not source.
    let fork_reply = Message::new(
        message_id(12),
        fork_id.clone(),
        MessageSource::Model,
        vec![ContentBlock::tool_call(
            call_id(21),
            "fake_shell",
            json!({"command":"fork job"}).to_string(),
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "script".to_owned(),
            },
        )],
        false,
        "reply-12",
        ts(3310),
    );
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: fork_id.clone(),
            turn_id: turn_id(20),
            trigger_message_id: message_id(80),
            reply_message_id: message_id(12),
            message_ids: vec![message_id(80)],
            created_at: ts(3311),
        })
        .expect("fork request");
    storage
        .commit_model_response(ModelResponseCommit {
            thread_id: fork_id.clone(),
            turn_id: turn_id(20),
            reply: fork_reply,
            finish_reason: FinishReason::ToolCalls,
            usage: None,
            tool_calls: vec![ToolCallStartSpec {
                call_id: call_id(21),
                provider_call_id: None,
                tool_name: "fake_shell".to_owned(),
                input: json!({"command":"fork job"}),
                idempotency_key: call_id(21).to_string(),
                attempt: 1,
            }],
            consumed_message_ids: Vec::new(),
            created_at: ts(3312),
        })
        .expect("fork commit response");
    storage
        .start_job(JobStartRecord {
            thread_id: fork_id.clone(),
            job_id: call_id(21),
            call_id: call_id(21),
            turn_id: turn_id(20),
            reply_message_id: message_id(12),
            tool_name: "fake_shell".to_owned(),
            job_type: JobType::Shell,
            description: Some("fork".to_owned()),
            input: json!({"command":"fork job"}),
            background: true,
            notification_id: Some(message_id(81)),
            child_thread_id: None,
            created_at: ts(3313),
        })
        .expect("fork job");
    let fork_jobs = storage
        .background_jobs(&agos_storage::BackgroundJobQuery {
            thread_id: Some(fork_id.clone()),
            ..Default::default()
        })
        .expect("fork jobs");
    assert_eq!(fork_jobs.len(), 1);
    assert_eq!(fork_jobs[0].job_id, call_id(21));
    let source_jobs = storage
        .background_jobs(&agos_storage::BackgroundJobQuery {
            thread_id: Some(thread_id(1)),
            ..Default::default()
        })
        .expect("source jobs");
    assert_eq!(source_jobs.len(), 1);
    assert_eq!(source_jobs[0].job_id, call_id(10));
}

#[test]
fn interrupt_on_delivered_without_model_request_is_idempotent_and_not_recovered() {
    // INV-PERSIST-1/5 + INV-THREAD-9: interrupt closes the execution intent
    // marker-only for delivered input before model.requested, preserves pending
    // inbox, and repeated interrupt/restart/replay are no-ops.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    deliver_user(&storage, 1, 1, "delivered no request", 300);
    storage
        .enqueue_inbox(&thread_id(1), user_item(2, "pending keep", true))
        .expect("pending");
    let mut ids = DeterministicIdGenerator::new(140_000);
    let first = storage
        .interrupt_thread(&thread_id(1), ts(3400), &mut ids)
        .expect("first interrupt");
    assert!(first.interrupted);
    assert_eq!(first.affected_thread_ids, vec![thread_id(1)]);
    assert!(first.cancelled_open_turns.is_empty());
    assert_eq!(
        first
            .events
            .iter()
            .map(|event| event.kind)
            .collect::<Vec<_>>(),
        vec![EventKind::ExecutionInterrupted]
    );
    assert_eq!(first.events[0].payload["reason"], "user");
    assert_eq!(
        storage
            .get_thread(&thread_id(1))
            .expect("thread")
            .expect("exists")
            .status(),
        ThreadStatus::Active
    );
    let pending_after_first = storage.inbox_pending(&thread_id(1)).expect("pending");
    assert_eq!(pending_after_first.len(), 1);
    assert_eq!(pending_after_first[0].item.id, message_id(2));
    let history_after_first = storage.thread_history(&thread_id(1)).expect("history");
    assert_eq!(history_after_first.len(), 1);
    assert_eq!(history_after_first[0].id(), &message_id(1));
    let seq_after_first = storage.last_seq().expect("seq");
    let marker_count = |storage: &Storage| {
        storage
            .read_events(&EventQuery {
                thread_id: Some(thread_id(1)),
                ..EventQuery::default()
            })
            .expect("events")
            .into_iter()
            .filter(|event| event.kind == EventKind::ExecutionInterrupted)
            .count()
    };
    let model_failed_count = |storage: &Storage| {
        storage
            .read_events(&EventQuery {
                thread_id: Some(thread_id(1)),
                ..EventQuery::default()
            })
            .expect("events")
            .into_iter()
            .filter(|event| event.kind == EventKind::ModelFailed)
            .count()
    };
    assert_eq!(marker_count(&storage), 1);
    assert_eq!(model_failed_count(&storage), 0);
    assert!(
        storage
            .pending_waking_inbox(&thread_id(1))
            .expect("waking")
            .is_empty()
    );
    assert!(
        storage
            .interrupt_mark_suspended(&thread_id(1))
            .expect("suspended")
    );

    // Repeated interrupt is an idempotent no-op with no events or extra results.
    let repeated = storage
        .interrupt_thread(&thread_id(1), ts(3401), &mut ids)
        .expect("repeat interrupt");
    assert!(!repeated.interrupted);
    assert!(repeated.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_after_first);
    assert_eq!(marker_count(&storage), 1);
    assert_eq!(model_failed_count(&storage), 0);
    assert_eq!(
        storage
            .thread_history(&thread_id(1))
            .expect("history")
            .len(),
        1
    );
    assert_eq!(
        storage.inbox_pending(&thread_id(1)).expect("pending").len(),
        1
    );

    // Restart recovery does not resume the interrupted delivered input.
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(3402),
            },
            &mut ids,
        )
        .expect("recover");
    assert!(report.events.is_empty());
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_after_first);
    assert_eq!(marker_count(&storage), 1);
    assert_eq!(model_failed_count(&storage), 0);
    assert_eq!(
        storage
            .thread_history(&thread_id(1))
            .expect("history")
            .len(),
        1
    );
    assert_eq!(
        storage.inbox_pending(&thread_id(1)).expect("pending").len(),
        1
    );

    // Rebuild preserves marker/pending/history; repeat interrupt and recovery
    // remain no-ops.
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(storage.last_seq().expect("seq"), seq_after_first);
    let after_rebuild = storage
        .interrupt_thread(&thread_id(1), ts(3403), &mut ids)
        .expect("interrupt after rebuild");
    assert!(!after_rebuild.interrupted);
    assert!(after_rebuild.events.is_empty());
    let report_again = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(3404),
            },
            &mut ids,
        )
        .expect("recover after rebuild");
    assert!(report_again.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_after_first);
    assert_eq!(marker_count(&storage), 1);
    assert_eq!(
        storage.inbox_pending(&thread_id(1)).expect("pending").len(),
        1
    );
}

#[test]
fn fork_copies_dedup_keys_deterministically_and_rejects_late_copied_events() {
    // INV-THREAD-8 + INV-PERSIST-2: default id-derived dedup keys map to mapped
    // message IDs, explicit dedup keys are preserved per fork Thread, and
    // copied_from events are rejected after thread.forked.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    let default_item = InboxItem::new(
        message_id(1),
        InboxItemType::User,
        DeliveryMode::Steer,
        true,
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        vec![ContentBlock::text(
            "default dedup",
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )],
        "",
        None,
        ts(300),
    );
    let admitted_default = storage
        .enqueue_inbox(&thread_id(1), default_item)
        .expect("enqueue default");
    assert_eq!(admitted_default.item.dedup_key, message_id(1).to_string());
    storage
        .deliver_inbox(&thread_id(1), &message_id(1), ts(301))
        .expect("deliver default");
    let explicit_item = InboxItem::new(
        message_id(2),
        InboxItemType::User,
        DeliveryMode::Steer,
        true,
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        vec![ContentBlock::text(
            "explicit dedup",
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )],
        "explicit-key",
        None,
        ts(302),
    );
    storage
        .enqueue_inbox(&thread_id(1), explicit_item)
        .expect("enqueue explicit");
    storage
        .deliver_inbox(&thread_id(1), &message_id(2), ts(303))
        .expect("deliver explicit");

    let mut ids = DeterministicIdGenerator::new(150_000);
    let fork = storage
        .fork_thread(
            ForkThreadRequest {
                source_thread_id: thread_id(1),
                title: Some("dedup-fork".to_owned()),
                priority: Some(128),
                created_at: ts(3500),
            },
            &mut ids,
        )
        .expect("fork equal priority allowed");
    let fork_id = fork.thread.id().clone();
    let fork_history = storage.thread_history(&fork_id).expect("fork history");
    assert_eq!(fork_history.len(), 3);
    let copied_default_id = fork_history[0].id().clone();
    let copied_explicit_id = fork_history[1].id().clone();
    assert_ne!(copied_default_id, message_id(1));
    assert_ne!(copied_explicit_id, message_id(2));
    assert_eq!(
        fork_history[0].dedup_key(),
        copied_default_id.as_str(),
        "id-derived dedup_key must follow mapped message id"
    );
    assert_eq!(fork_history[1].dedup_key(), "explicit-key");
    // Copied inbox.enqueued and inbox.delivered events carry the same mapped
    // dedup_key values.
    for event in fork
        .events
        .iter()
        .filter(|event| event.copied_from.is_some())
    {
        match event.kind {
            EventKind::InboxEnqueued => {
                let id = event.payload["item"]["id"].as_str().expect("id");
                let dedup = event.payload["item"]["dedup_key"].as_str().expect("dedup");
                if id == copied_default_id.as_str() {
                    assert_eq!(dedup, copied_default_id.as_str());
                } else if id == copied_explicit_id.as_str() {
                    assert_eq!(dedup, "explicit-key");
                }
            }
            EventKind::InboxDelivered => {
                let id = event.payload["message"]["id"].as_str().expect("id");
                let dedup = event.payload["message"]["dedup_key"]
                    .as_str()
                    .expect("dedup");
                if id == copied_default_id.as_str() {
                    assert_eq!(dedup, copied_default_id.as_str());
                } else if id == copied_explicit_id.as_str() {
                    assert_eq!(dedup, "explicit-key");
                }
            }
            _ => {}
        }
    }
    // Source thread dedup keys stay unchanged and fork/new sends with fresh
    // keys do not conflict across Threads.
    let source_history = storage
        .thread_history(&thread_id(1))
        .expect("source history");
    assert_eq!(source_history[0].dedup_key(), message_id(1).as_str());
    assert_eq!(source_history[1].dedup_key(), "explicit-key");
    let fork_fresh = storage
        .enqueue_inbox(&fork_id, user_item(80, "fork fresh", true))
        .expect("fork fresh");
    assert!(!fork_fresh.deduplicated);
    let source_fresh = storage
        .enqueue_inbox(&thread_id(1), user_item(81, "source fresh", true))
        .expect("source fresh");
    assert!(!source_fresh.deduplicated);
    // Rebuild keeps copied dedup keys stable.
    storage.rebuild_projections().expect("rebuild");
    let fork_history_after = storage
        .thread_history(&fork_id)
        .expect("fork history after");
    assert_eq!(fork_history_after, fork_history);

    // A copied_from event appended after thread.forked is rejected.
    let source_after_fork = storage
        .enqueue_inbox(&thread_id(1), user_item(82, "late source", true))
        .expect("late source enqueue");
    let source_event = source_after_fork.event.expect("source event");
    let err = storage
        .append_event(agos_storage::NewEvent {
            kind: EventKind::InboxEnqueued,
            bot_id: bot_id(1),
            thread_id: Some(fork_id.clone()),
            payload: source_event.payload.clone(),
            created_at: ts(3501),
            copied_from: Some(CopiedFrom {
                source_thread_id: thread_id(1),
            }),
        })
        .expect_err("late copied_from must fail");
    assert!(err.to_string().contains("after thread.forked"), "{err}");
}

#[test]
fn thread_active_work_ignores_wake_false_hints_notifications_and_settled_threads() {
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    // A real unfinished turn is active work.
    deliver_user(&storage, 1, 1, "active input", 300);
    assert!(
        storage
            .thread_has_active_work(&thread_id(1))
            .expect("active")
    );
    let mut ids = DeterministicIdGenerator::new(160_000);
    let interrupted = storage
        .interrupt_thread(&thread_id(1), ts(3600), &mut ids)
        .expect("interrupt active");
    assert!(interrupted.interrupted);
    assert!(
        !storage
            .thread_has_active_work(&thread_id(1))
            .expect("settled after interrupt")
    );

    // A completed normal thread is not active work.
    create_thread(&storage, 2, None, 128);
    deliver_user(&storage, 2, 2, "completed input", 301);
    simple_reply(&storage, 2, 1, 3, 2);
    assert!(
        !storage
            .thread_has_active_work(&thread_id(2))
            .expect("completed")
    );
    let idle_interrupt = storage
        .interrupt_thread(&thread_id(2), ts(3601), &mut ids)
        .expect("idle interrupt");
    assert!(!idle_interrupt.interrupted);
    assert!(idle_interrupt.events.is_empty());

    // A delivered wake=false synthetic notification does not make a completed
    // thread active work or schedulable.
    let wake_false_notice = InboxItem::new(
        message_id(60),
        InboxItemType::Synthetic,
        DeliveryMode::Steer,
        false,
        MessageSource::System,
        vec![ContentBlock::text("no wake notice", Provenance::System)],
        "no-wake-notice",
        None,
        ts(302),
    );
    storage
        .enqueue_inbox(&thread_id(2), wake_false_notice)
        .expect("enqueue wake=false notice");
    assert!(
        storage
            .pending_waking_inbox(&thread_id(2))
            .expect("waking")
            .is_empty()
    );
    storage
        .deliver_inbox(&thread_id(2), &message_id(60), ts(303))
        .expect("deliver wake=false notice");
    assert!(
        !storage
            .thread_has_active_work(&thread_id(2))
            .expect("wake=false delivered")
    );
    let interrupt_after_notice = storage
        .interrupt_thread(&thread_id(2), ts(3602), &mut ids)
        .expect("interrupt after wake=false notice");
    assert!(!interrupt_after_notice.interrupted);
    assert!(interrupt_after_notice.events.is_empty());

    // A fork thread whose only delivered message is the wake=false fork hint is
    // not active work and is never auto-resumed.
    create_thread(&storage, 3, None, 128);
    let fork = storage
        .fork_thread(
            ForkThreadRequest {
                source_thread_id: thread_id(3),
                title: Some("idle fork".to_owned()),
                priority: None,
                created_at: ts(3603),
            },
            &mut ids,
        )
        .expect("fork empty source");
    let fork_id = fork.thread.id().clone();
    assert!(!fork_hint_wake(
        &storage,
        &fork_id,
        &fork.fork_hint_message_id
    ));
    assert!(
        !storage
            .thread_has_active_work(&fork_id)
            .expect("fork active")
    );
    assert!(
        storage
            .pending_waking_inbox(&fork_id)
            .expect("fork waking")
            .is_empty()
    );
    assert!(
        storage
            .inbox_pending(&fork_id)
            .expect("fork pending")
            .is_empty()
    );
    let fork_interrupt = storage
        .interrupt_thread(&fork_id, ts(3604), &mut ids)
        .expect("fork interrupt");
    assert!(!fork_interrupt.interrupted);
    assert!(fork_interrupt.events.is_empty());

    let seq_before = storage.last_seq().expect("seq");
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(3605),
            },
            &mut ids,
        )
        .expect("recover settled threads");
    assert!(report.events.is_empty());
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    storage.rebuild_projections().expect("rebuild");
    assert!(!storage.thread_has_active_work(&thread_id(1)).expect("t1"));
    assert!(!storage.thread_has_active_work(&thread_id(2)).expect("t2"));
    assert!(!storage.thread_has_active_work(&fork_id).expect("fork"));
}

fn fork_hint_wake(storage: &Storage, fork_id: &ThreadId, hint_id: &MessageId) -> bool {
    storage
        .thread_history(fork_id)
        .expect("history")
        .into_iter()
        .find(|message| message.id() == hint_id)
        .expect("hint")
        .wake()
}
