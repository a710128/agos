//! Event-layer storage tests for tombstone projection, fork copied events,
//! and recovery snapshot read models.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md

mod common;

use agos_domain::events::{
    EventEnvelope, EventPayload, ExecutionInterruptedPayload, InboxDeliveredPayload,
    InboxDeliveryChangedPayload, InboxEnqueuedPayload, JobStartedPayload, JobTypePayload,
    ModelFailedPayload, ModelRequestPayload, ModelResponsePayload, StepCheckpointPayload,
    ThreadCreatedPayload, ThreadForkedCopiedPayload, ThreadForkedPayload, ThreadTombstonePayload,
    TombstoneCauseKindPayload, TombstoneCausePayload, TombstoneOperationPayload,
    ToolCallCompletedPayload, ToolCallStartedPayload, ToolCompletedStatusPayload,
    TurnResumedPayload,
};
use agos_domain::{
    BotId, ContentBlock, DeliveryMode, ErrorInfo, FinishReason, InboxItem, InboxItemType,
    JobStatus, Message, MessageId, MessageItemType, MessageSource, NotificationState, Provenance,
    ThreadId, Timestamp, ToolCallId, ToolCallStatus, TurnId,
};
use agos_storage::{
    BackgroundJobQuery, EventQuery, InboxEntry, Storage, StorageError, ThreadRecoverySnapshot,
};
use common::*;
use serde_json::json;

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
    append_ok(
        storage,
        event(
            &bot_id(1),
            None,
            EventPayload::BotCreated(agos_domain::events::BotCreatedPayload {
                name: Some("assistant".to_owned()),
                priority: 128,
            }),
            ts(100),
        ),
    );
}

fn create_thread(storage: &Storage, n: u16, parent: Option<u16>, priority: u8) {
    append_ok(
        storage,
        event(
            &bot_id(1),
            Some(&thread_id(n)),
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: Some(format!("thread-{n}")),
                parent_thread_id: parent.map(|p| thread_id(p).to_string()),
                priority,
            }),
            ts(101 + u64::from(n)),
        ),
    );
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

fn message_from_item(thread: u16, item: &InboxItem) -> Message {
    let item_type = match item.item_type {
        InboxItemType::User => MessageItemType::User,
        InboxItemType::Synthetic => MessageItemType::Synthetic,
    };
    Message::from_parts(
        item.id.clone(),
        thread_id(thread),
        Some(item_type),
        item.source.clone(),
        item.content.clone(),
        item.wake,
        item.dedup_key.clone(),
        item.metadata.clone(),
        item.created_at,
    )
}

fn enqueue_event(thread: u16, item: &InboxItem, at: Timestamp) -> EventEnvelope {
    event(
        &bot_id(1),
        Some(&thread_id(thread)),
        EventPayload::InboxEnqueued(InboxEnqueuedPayload {
            item: inbox_item_payload(item),
        }),
        at,
    )
}

fn deliver_event(thread: u16, item: &InboxItem, message: &Message, at: Timestamp) -> EventEnvelope {
    event(
        &bot_id(1),
        Some(&thread_id(thread)),
        EventPayload::InboxDelivered(InboxDeliveredPayload {
            inbox_id: item.id.to_string(),
            item_type: item_type_payload(item.item_type),
            message: message_payload(message),
        }),
        at,
    )
}

fn terminate_payload(_thread: u16, root: u16) -> ThreadTombstonePayload {
    ThreadTombstonePayload {
        operation: TombstoneOperationPayload::Terminate,
        caused_by: TombstoneCausePayload {
            kind: TombstoneCauseKindPayload::ThreadTerminate,
            root_thread_id: Some(thread_id(root).to_string()),
            bot_id: None,
        },
        reason: Some("shutdown".to_owned()),
        cancelled_open_turns: Vec::new(),
    }
}

fn delete_payload(thread: u16, root: u16) -> ThreadTombstonePayload {
    ThreadTombstonePayload {
        operation: TombstoneOperationPayload::Delete,
        caused_by: TombstoneCausePayload {
            kind: TombstoneCauseKindPayload::ThreadDelete,
            root_thread_id: Some(thread_id(root).to_string()),
            bot_id: None,
        },
        reason: None,
        cancelled_open_turns: vec![turn_id(thread).to_string()],
    }
}

#[test]
fn tombstone_events_project_statuses_validate_causes_and_reject_later_writes() {
    // INV-PERSIST-5, INV-THREAD-9: storage persists tombstones, preserves
    // read-only history/pending inbox, rejects writes after terminal status,
    // and rebuilds partial tombstone states without cascade policy.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    create_thread(&storage, 2, Some(1), 128);

    // History and pending inbox survive tombstones read-only.
    let delivered_item = user_item(1, "hello", true);
    append_ok(&storage, enqueue_event(1, &delivered_item, ts(300)));
    append_ok(
        &storage,
        deliver_event(
            1,
            &delivered_item,
            &message_from_item(1, &delivered_item),
            ts(301),
        ),
    );
    let pending = user_item(60, "pending", false);
    append_ok(&storage, enqueue_event(1, &pending, ts(302)));

    // Invalid tombstone kinds/causes/operations are rejected atomically.
    let seq_before = storage.last_seq().expect("seq");
    let invalid_terminate = ThreadTombstonePayload {
        operation: TombstoneOperationPayload::Terminate,
        caused_by: TombstoneCausePayload {
            kind: TombstoneCauseKindPayload::BotDelete,
            root_thread_id: None,
            bot_id: Some(bot_id(1).to_string()),
        },
        reason: None,
        cancelled_open_turns: Vec::new(),
    };
    assert!(matches!(
        append(
            &storage,
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::ThreadTerminated(invalid_terminate),
                ts(400),
            )
        ),
        Err(StorageError::InvalidEvent(_))
    ));
    let wrong_root = terminate_payload(2, 2);
    assert!(matches!(
        append(
            &storage,
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::ThreadTerminated(wrong_root),
                ts(401),
            )
        ),
        Err(StorageError::InvalidEvent(_))
    ));
    let wrong_operation = ThreadTombstonePayload {
        operation: TombstoneOperationPayload::Delete,
        ..terminate_payload(1, 1)
    };
    assert!(matches!(
        append(
            &storage,
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::ThreadTerminated(wrong_operation),
                ts(402),
            )
        ),
        Err(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // Terminate root; status projects and read queries remain available.
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::ThreadTerminated(terminate_payload(1, 1)),
            ts(410),
        ),
    );
    assert_eq!(
        storage
            .get_thread(&thread_id(1))
            .expect("thread")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Terminated
    );
    // A terminated thread rejects ordinary writes but still permits delete.
    assert!(matches!(
        append(
            &storage,
            enqueue_event(1, &user_item(61, "late", true), ts(411))
        ),
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(
        storage.inbox_pending(&thread_id(1)).expect("pending")[0]
            .item
            .id,
        message_id(60)
    );
    assert_eq!(
        storage.thread_history(&thread_id(1)).expect("history")[0].id(),
        &message_id(1)
    );
    // Terminate is idempotent-conflict when already terminal; delete upgrades.
    assert!(matches!(
        append(
            &storage,
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::ThreadTerminated(terminate_payload(1, 1)),
                ts(412),
            )
        ),
        Err(StorageError::Conflict(_))
    ));
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::ThreadDeleted(delete_payload(1, 1)),
            ts(413),
        ),
    );
    // Deleted thread rejects all further events including delete.
    for payload in [
        EventPayload::ThreadDeleted(delete_payload(1, 1)),
        EventPayload::InboxEnqueued(InboxEnqueuedPayload {
            item: inbox_item_payload(&user_item(62, "late", true)),
        }),
        EventPayload::ThreadTerminated(terminate_payload(1, 1)),
    ] {
        assert!(matches!(
            append(
                &storage,
                event(&bot_id(1), Some(&thread_id(1)), payload, ts(414))
            ),
            Err(StorageError::Conflict(_))
        ));
    }
    // History and inbox remain readable on deleted threads; no new writes.
    assert_eq!(
        storage
            .thread_history(&thread_id(1))
            .expect("history")
            .len(),
        1
    );
    assert_eq!(storage.inbox(&thread_id(1)).expect("inbox").len(), 1);

    // bot.deleted followed by thread.deleted with BotDelete cause is valid.
    create_thread(&storage, 3, None, 128);
    append_ok(
        &storage,
        event(
            &bot_id(1),
            None,
            EventPayload::BotDeleted(agos_domain::events::BotDeletedPayload {
                reason: Some("bye".to_owned()),
            }),
            ts(420),
        ),
    );
    let bot_delete_cause = ThreadTombstonePayload {
        operation: TombstoneOperationPayload::Delete,
        caused_by: TombstoneCausePayload {
            kind: TombstoneCauseKindPayload::BotDelete,
            root_thread_id: None,
            bot_id: Some(bot_id(1).to_string()),
        },
        reason: None,
        cancelled_open_turns: Vec::new(),
    };
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(3)),
            EventPayload::ThreadDeleted(bot_delete_cause),
            ts(421),
        ),
    );
    assert_eq!(
        storage
            .get_thread(&thread_id(3))
            .expect("thread")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Deleted
    );
    // Child thread 2 is still Active (partial tombstone accepted and rebuildable).
    assert_eq!(
        storage
            .get_thread(&thread_id(2))
            .expect("thread")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Active
    );
    storage
        .rebuild_projections()
        .expect("rebuild partial tombstones");
    assert_eq!(
        storage
            .get_thread(&thread_id(1))
            .expect("thread")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Deleted
    );
    assert_eq!(
        storage
            .get_thread(&thread_id(2))
            .expect("thread")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Active
    );
    assert_eq!(
        storage
            .get_thread(&thread_id(3))
            .expect("thread")
            .expect("exists")
            .status(),
        agos_domain::ThreadStatus::Deleted
    );
    assert_eq!(
        storage
            .get_bot(&bot_id(1))
            .expect("bot")
            .expect("exists")
            .status(),
        agos_domain::BotStatus::Deleted
    );
}

fn fork_model_message(fork_thread: u16, id: u16) -> Message {
    Message::new(
        message_id(id),
        thread_id(fork_thread),
        MessageSource::Model,
        vec![ContentBlock::text(
            "copied history",
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "script".to_owned(),
            },
        )],
        false,
        format!("copied-{id}"),
        ts(500 + u64::from(id)),
    )
}

fn fork_payload(copied: Option<u32>) -> ThreadForkedPayload {
    ThreadForkedPayload {
        source_thread_id: thread_id(1).to_string(),
        referenced_background_jobs: Vec::new(),
        copied: copied.map(|event_count| ThreadForkedCopiedPayload { event_count }),
    }
}

#[test]
fn fork_copied_events_validate_marker_order_count_and_read_only_projection() {
    // INV-PERSIST-1/2, INV-THREAD-4/8: fork copied events carry only the
    // source-thread marker, must precede thread.forked, validate event_count,
    // dedup via business IDs, and never enter active ledgers; rebuild matches.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);
    let source_item = user_item(1, "source", true);
    append_ok(&storage, enqueue_event(1, &source_item, ts(300)));
    append_ok(
        &storage,
        deliver_event(
            1,
            &source_item,
            &message_from_item(1, &source_item),
            ts(301),
        ),
    );
    // Fork thread is created as a child of source.
    create_thread(&storage, 2, Some(1), 128);

    // Copied marker validation: self-source and lifecycle copies are rejected.
    let copied_message = fork_model_message(2, 20);
    let copied_message_event = copied_event(
        &bot_id(1),
        &thread_id(2),
        EventPayload::MessageAppended(message_payload(&copied_message)),
        ts(310),
        &thread_id(1),
    );
    assert!(matches!(
        append(
            &storage,
            copied_event(
                &bot_id(1),
                &thread_id(2),
                EventPayload::MessageAppended(message_payload(&copied_message)),
                ts(309),
                &thread_id(2),
            )
        ),
        Err(StorageError::InvalidEvent(_))
    ));
    assert!(matches!(
        append(
            &storage,
            copied_event(
                &bot_id(1),
                &thread_id(2),
                EventPayload::ThreadCreated(ThreadCreatedPayload {
                    title: None,
                    parent_thread_id: Some(thread_id(1).to_string()),
                    priority: 128,
                }),
                ts(309),
                &thread_id(1),
            )
        ),
        Err(StorageError::InvalidEvent(_))
    ));
    // First valid copied event establishes the fork source thread.
    append_ok(&storage, copied_message_event.clone());
    assert!(matches!(
        append(
            &storage,
            copied_event(
                &bot_id(1),
                &thread_id(2),
                EventPayload::MessageAppended(message_payload(&fork_model_message(2, 21))),
                ts(311),
                &thread_id(3),
            )
        ),
        Err(StorageError::InvalidEvent(_))
    ));

    // Copied tool call + copied job start are read-only ledger events.
    let copied_tool = copied_event(
        &bot_id(1),
        &thread_id(2),
        EventPayload::ToolCallStarted(ToolCallStartedPayload {
            call_id: call_id(10).to_string(),
            turn_id: turn_id(1).to_string(),
            reply_message_id: message_id(20).to_string(),
            provider_call_id: None,
            tool_name: "fake_shell".to_owned(),
            input: json_value(json!({"command": "copied"})),
            idempotency_key: call_id(10).to_string(),
            attempt: 1,
        }),
        ts(312),
        &thread_id(1),
    );
    let copied_job = copied_event(
        &bot_id(1),
        &thread_id(2),
        EventPayload::JobStarted(JobStartedPayload {
            job_id: call_id(10).to_string(),
            call_id: call_id(10).to_string(),
            turn_id: turn_id(1).to_string(),
            reply_message_id: message_id(20).to_string(),
            tool_name: "fake_shell".to_owned(),
            job_type: JobTypePayload::Shell,
            description: None,
            input: json_value(json!({"command": "copied"})),
            background: false,
            notification_id: None,
            child_thread_id: None,
        }),
        ts(313),
        &thread_id(1),
    );
    append_batch_ok(&storage, thread_id(2), vec![copied_tool, copied_job]);
    // Copied events build canonical history but do not enter active ledgers.
    assert_eq!(
        storage
            .thread_history(&thread_id(2))
            .expect("history")
            .len(),
        1
    );
    assert!(storage.get_tool_call(&call_id(10)).expect("call").is_none());
    assert!(
        storage
            .background_jobs(&BackgroundJobQuery {
                thread_id: Some(thread_id(2)),
                ..BackgroundJobQuery::default()
            })
            .expect("jobs")
            .is_empty()
    );
    // Duplicate copied event conflicting with business ID constraint is rejected.
    assert!(matches!(
        append(&storage, copied_message_event.clone()),
        Err(StorageError::Conflict(_))
    ));

    // Wrong copied.event_count and wrong parent/source are rejected.
    let seq_before = storage.last_seq().expect("seq");
    assert!(matches!(
        append(
            &storage,
            event(
                &bot_id(1),
                Some(&thread_id(2)),
                EventPayload::ThreadForked(fork_payload(Some(99))),
                ts(320),
            )
        ),
        Err(StorageError::InvalidEvent(_))
    ));
    let wrong_parent = ThreadForkedPayload {
        source_thread_id: thread_id(2).to_string(),
        referenced_background_jobs: Vec::new(),
        copied: Some(ThreadForkedCopiedPayload { event_count: 3 }),
    };
    assert!(matches!(
        append(
            &storage,
            event(
                &bot_id(1),
                Some(&thread_id(2)),
                EventPayload::ThreadForked(wrong_parent),
                ts(320),
            )
        ),
        Err(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // Finalize fork with exact copied count; duplicate fork is a conflict.
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(2)),
            EventPayload::ThreadForked(fork_payload(Some(3))),
            ts(330),
        ),
    );
    assert!(matches!(
        append(
            &storage,
            event(
                &bot_id(1),
                Some(&thread_id(2)),
                EventPayload::ThreadForked(fork_payload(Some(3))),
                ts(331),
            )
        ),
        Err(StorageError::Conflict(_))
    ));
    // Copied event after thread.forked is rejected.
    assert!(matches!(
        append(
            &storage,
            copied_event(
                &bot_id(1),
                &thread_id(2),
                EventPayload::MessageAppended(message_payload(&fork_model_message(2, 22))),
                ts(332),
                &thread_id(1),
            )
        ),
        Err(StorageError::InvalidEvent(_))
    ));
    // Non-copied events after fork finalization are regular writable events.
    let hint = user_item(30, "fork hint", false);
    let mut hint = hint;
    hint.item_type = InboxItemType::Synthetic;
    append_ok(&storage, enqueue_event(2, &hint, ts(333)));

    // Rebuild reproduces fork history/projection and keeps active ledgers empty.
    let before_history = storage.thread_history(&thread_id(2)).expect("history");
    let before_jobs = storage
        .background_jobs(&BackgroundJobQuery {
            thread_id: Some(thread_id(2)),
            ..BackgroundJobQuery::default()
        })
        .expect("jobs");
    let before_pending: Vec<InboxEntry> = storage.inbox_pending(&thread_id(2)).expect("pending");
    let before_events = storage.read_events(&EventQuery::default()).expect("events");
    let report = storage.rebuild_projections().expect("rebuild");
    assert_eq!(report.events_replayed, storage.last_seq().expect("seq"));
    assert_eq!(
        storage.thread_history(&thread_id(2)).expect("history"),
        before_history
    );
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery {
                thread_id: Some(thread_id(2)),
                ..BackgroundJobQuery::default()
            })
            .expect("jobs"),
        before_jobs
    );
    assert_eq!(
        storage.inbox_pending(&thread_id(2)).expect("pending"),
        before_pending
    );
    assert!(storage.get_tool_call(&call_id(10)).expect("call").is_none());
    assert_eq!(
        storage.read_events(&EventQuery::default()).expect("events"),
        before_events
    );
    assert_eq!(
        storage
            .get_thread(&thread_id(2))
            .expect("thread")
            .expect("exists")
            .parent_thread_id(),
        Some(&thread_id(1))
    );
}

#[test]
fn thread_recovery_snapshot_reconstructs_projection_read_model() {
    // INV-PERSIST-2/3/4: the storage-owned recovery snapshot is a read-only
    // projection of durable events (messages, inbox, ledgers, turns,
    // checkpoints, resume counts, terminal error, interrupt/steer facts) and
    // stays identical across rebuild.
    let storage = Storage::open_in_memory().expect("open");
    create_bot(&storage);
    create_thread(&storage, 1, None, 128);

    let item1 = user_item(1, "hello", true);
    append_ok(&storage, enqueue_event(1, &item1, ts(300)));
    append_ok(
        &storage,
        deliver_event(1, &item1, &message_from_item(1, &item1), ts(301)),
    );
    let pending = user_item(2, "pending", false);
    append_ok(&storage, enqueue_event(1, &pending, ts(302)));
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::InboxDeliveryChanged(InboxDeliveryChangedPayload {
                inbox_id: message_id(2).to_string(),
                delivery: agos_domain::events::DeliveryPayload::Steer,
            }),
            ts(303),
        ),
    );

    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::ModelRequested(ModelRequestPayload {
                turn_id: turn_id(1).to_string(),
                trigger_message_id: message_id(1).to_string(),
                reply_message_id: message_id(3).to_string(),
                message_ids: vec![message_id(1).to_string()],
            }),
            ts(304),
        ),
    );
    let reply = Message::new(
        message_id(3),
        thread_id(1),
        MessageSource::Model,
        vec![ContentBlock::tool_call(
            call_id(10),
            "fake_echo".to_owned(),
            json!({"text": "hi"}).to_string(),
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "script".to_owned(),
            },
        )],
        false,
        "reply-3",
        ts(305),
    );
    let response_event = event(
        &bot_id(1),
        Some(&thread_id(1)),
        EventPayload::ModelResponded(ModelResponsePayload {
            turn_id: turn_id(1).to_string(),
            reply_message_id: message_id(3).to_string(),
            content: reply.content().iter().map(block_payload).collect(),
            finish_reason: FinishReason::ToolCalls,
            usage: None,
        }),
        ts(305),
    );
    let reply_event = event(
        &bot_id(1),
        Some(&thread_id(1)),
        EventPayload::MessageAppended(message_payload(&reply)),
        ts(305),
    );
    let tool_started = event(
        &bot_id(1),
        Some(&thread_id(1)),
        EventPayload::ToolCallStarted(ToolCallStartedPayload {
            call_id: call_id(10).to_string(),
            turn_id: turn_id(1).to_string(),
            reply_message_id: message_id(3).to_string(),
            provider_call_id: Some("provider-0".to_owned()),
            tool_name: "fake_echo".to_owned(),
            input: json_value(json!({"text": "hi"})),
            idempotency_key: call_id(10).to_string(),
            attempt: 1,
        }),
        ts(306),
    );
    let job_started = event(
        &bot_id(1),
        Some(&thread_id(1)),
        EventPayload::JobStarted(JobStartedPayload {
            job_id: call_id(10).to_string(),
            call_id: call_id(10).to_string(),
            turn_id: turn_id(1).to_string(),
            reply_message_id: message_id(3).to_string(),
            tool_name: "fake_echo".to_owned(),
            job_type: JobTypePayload::Subagent,
            description: Some("foreground".to_owned()),
            input: json_value(json!({"text": "hi"})),
            background: false,
            notification_id: None,
            child_thread_id: None,
        }),
        ts(307),
    );
    append_batch_ok(
        &storage,
        thread_id(1),
        vec![response_event, reply_event, tool_started, job_started],
    );
    let result_message = Message::new(
        message_id(4),
        thread_id(1),
        MessageSource::Tool {
            name: "fake_echo".to_owned(),
        },
        vec![ContentBlock::tool_result(
            call_id(10),
            "hi",
            false,
            Provenance::Tool {
                name: "fake_echo".to_owned(),
            },
        )],
        false,
        call_id(10).to_string(),
        ts(308),
    );
    append_batch_ok(
        &storage,
        thread_id(1),
        vec![
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
                    call_id: call_id(10).to_string(),
                    status: ToolCompletedStatusPayload::Ok,
                    result: Some(json_value(json!({"output": "hi"}))),
                    error: None,
                    duration_ms: 1,
                }),
                ts(308),
            ),
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::MessageAppended(message_payload(&result_message)),
                ts(308),
            ),
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::StepCheckpointed(StepCheckpointPayload {
                    turn_id: turn_id(1).to_string(),
                    reply_message_id: message_id(3).to_string(),
                    consumed_message_ids: vec![message_id(1).to_string()],
                }),
                ts(308),
            ),
        ],
    );

    // Terminal failure turn without a request still projects terminal error.
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::ModelFailed(ModelFailedPayload {
                turn_id: turn_id(2).to_string(),
                trigger_message_id: message_id(1).to_string(),
                reply_message_id: message_id(9).to_string(),
                error: error_payload(&ErrorInfo::non_retryable("boom", "failed")),
            }),
            ts(309),
        ),
    );
    let after_failure = user_item(5, "after failure", true);
    append_ok(&storage, enqueue_event(1, &after_failure, ts(310)));
    append_ok(
        &storage,
        deliver_event(
            1,
            &after_failure,
            &message_from_item(1, &after_failure),
            ts(310),
        ),
    );
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::TurnResumed(TurnResumedPayload {
                trigger_message_id: message_id(1).to_string(),
                attempt: 1,
            }),
            ts(311),
        ),
    );
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                reason: "user".to_owned(),
            }),
            ts(312),
        ),
    );

    let snapshot: ThreadRecoverySnapshot = storage
        .thread_recovery_snapshot(&thread_id(1))
        .expect("snapshot");
    assert_eq!(snapshot.thread.id(), &thread_id(1));
    let message_ids: Vec<_> = snapshot.messages.iter().map(|m| m.id().clone()).collect();
    assert_eq!(
        message_ids,
        vec![message_id(1), message_id(3), message_id(4), message_id(5)]
    );
    assert!(!snapshot.events.is_empty());
    assert!(
        snapshot
            .events
            .iter()
            .all(|e| e.thread_id.as_ref() == Some(&thread_id(1)) && e.bot_id == bot_id(1))
    );
    assert_eq!(snapshot.pending_inbox.len(), 1);
    assert_eq!(snapshot.pending_inbox[0].id, message_id(2));
    assert_eq!(snapshot.tool_calls.len(), 1);
    assert_eq!(snapshot.tool_calls[0].call_id, call_id(10));
    assert_eq!(snapshot.tool_calls[0].status, ToolCallStatus::Completed);
    assert_eq!(snapshot.jobs.len(), 1);
    assert_eq!(snapshot.jobs[0].job_id, call_id(10));
    assert_eq!(snapshot.jobs[0].status, JobStatus::Running);
    assert!(!snapshot.jobs[0].background);
    assert_eq!(snapshot.jobs[0].notification_state, NotificationState::None);
    assert_eq!(snapshot.turns.len(), 2);
    let turn1 = snapshot
        .turns
        .iter()
        .find(|t| t.turn_id == turn_id(1))
        .expect("turn1");
    assert!(turn1.requested && turn1.responded && turn1.checkpointed && !turn1.failed);
    let turn2 = snapshot
        .turns
        .iter()
        .find(|t| t.turn_id == turn_id(2))
        .expect("turn2");
    assert!(turn2.failed && !turn2.requested && !turn2.responded);
    assert_eq!(
        turn2.failed_error.as_ref().map(|e| e.agos_code.as_str()),
        Some("boom")
    );
    assert_eq!(snapshot.checkpoints.len(), 1);
    assert_eq!(snapshot.checkpoints[0].turn_id, turn_id(1));
    assert_eq!(
        snapshot.checkpoints[0].consumed_message_ids,
        vec![message_id(1)]
    );
    assert_eq!(snapshot.resume_counts.get(&message_id(1)), Some(&1));
    assert_eq!(
        storage
            .turn_resume_count(&thread_id(1), &message_id(1))
            .expect("resume count query"),
        1
    );
    assert_eq!(
        storage
            .turn_resume_count(&thread_id(1), &message_id(9))
            .expect("missing resume count query"),
        0
    );
    let terminal = snapshot.terminal_error.as_ref().expect("terminal error");
    assert_eq!(terminal.error.agos_code, "boom");
    assert_eq!(terminal.target_message_id, Some(message_id(5)));
    assert!(snapshot.interrupted_suspended);
    assert_eq!(snapshot.steer_changed_inbox_ids, vec![message_id(2)]);

    // Snapshot query is pure read model: rebuild yields the same core fields.
    storage.rebuild_projections().expect("rebuild");
    let rebuilt = storage
        .thread_recovery_snapshot(&thread_id(1))
        .expect("snapshot after rebuild");
    assert_eq!(rebuilt.messages, snapshot.messages);
    assert_eq!(rebuilt.events, snapshot.events);
    assert_eq!(rebuilt.pending_inbox, snapshot.pending_inbox);
    assert_eq!(rebuilt.tool_calls, snapshot.tool_calls);
    assert_eq!(rebuilt.jobs, snapshot.jobs);
    assert_eq!(rebuilt.turns, snapshot.turns);
    assert_eq!(rebuilt.checkpoints, snapshot.checkpoints);
    assert_eq!(rebuilt.resume_counts, snapshot.resume_counts);
    assert_eq!(rebuilt.terminal_error, snapshot.terminal_error);
    assert_eq!(
        rebuilt.interrupted_suspended,
        snapshot.interrupted_suspended
    );
    assert_eq!(
        rebuilt.steer_changed_inbox_ids,
        snapshot.steer_changed_inbox_ids
    );
}
