//! Event-layer storage tests for tool-call and background Job ledgers,
//! notification states, wait consumption, strict payload validation, and rebuild.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/tools.md

mod common;

use agos_domain::events::{
    EventEnvelope, EventPayload, InboxCancelReasonPayload, InboxCancelledPayload,
    InboxDeliveredPayload, InboxEnqueuedPayload, JobBackgroundedPayload, JobCompletedPayload,
    JobCompletedStatusPayload, JobStartedPayload, JobTypePayload, JobWaitConsumedPayload,
    ModelRequestPayload, ModelResponsePayload, StepCheckpointPayload, ToolCallCompletedPayload,
    ToolCallFailedPayload, ToolCallStartedPayload, ToolCompletedStatusPayload,
};
use agos_domain::{
    BotId, ContentBlock, DeliveryMode, ErrorInfo, FinishReason, InboxItem, InboxItemType, Message,
    MessageId, MessageItemType, MessageSource, NotificationState, Provenance, ThreadId, Timestamp,
    ToolCallId, ToolCallStatus, TurnId,
};
use agos_storage::{BackgroundJobQuery, EventQuery, IdempotencyCheck, Storage, StorageError};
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

fn create_thread(storage: &Storage, n: u16) {
    append_ok(
        storage,
        event(
            &bot_id(1),
            Some(&thread_id(n)),
            EventPayload::ThreadCreated(agos_domain::events::ThreadCreatedPayload {
                title: Some(format!("thread-{n}")),
                parent_thread_id: None,
                priority: 128,
            }),
            ts(101),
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

fn synthetic_item(n: u16, text: &str) -> InboxItem {
    InboxItem::new(
        message_id(n),
        InboxItemType::Synthetic,
        DeliveryMode::Steer,
        false,
        MessageSource::System,
        vec![ContentBlock::text(text, Provenance::System)],
        format!("synthetic-{n}"),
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

fn model_provenance() -> Provenance {
    Provenance::Model {
        driver: "mock".to_owned(),
        model: "script".to_owned(),
    }
}

fn tool_name(n: u16) -> &'static str {
    match n {
        10 | 11 => "fake_echo",
        _ => "fake_shell",
    }
}

fn setup_delivered_turn(storage: &Storage) {
    create_bot(storage);
    create_thread(storage, 1);
    let item = user_item(1, "go", true);
    append_ok(storage, enqueue_event(1, &item, ts(300)));
    append_ok(
        storage,
        deliver_event(1, &item, &message_from_item(1, &item), ts(301)),
    );
}

fn tool_reply(calls: &[(u16, serde_json::Value)]) -> Message {
    let mut blocks = Vec::new();
    for (n, input) in calls {
        blocks.push(ContentBlock::tool_call(
            call_id(*n),
            tool_name(*n).to_owned(),
            input.to_string(),
            model_provenance(),
        ));
    }
    Message::new(
        message_id(2),
        thread_id(1),
        MessageSource::Model,
        blocks,
        false,
        "reply-2",
        ts(305),
    )
}

fn request_and_respond_tools(storage: &Storage, calls: &[(u16, serde_json::Value)]) {
    append_ok(
        storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::ModelRequested(ModelRequestPayload {
                turn_id: turn_id(1).to_string(),
                trigger_message_id: message_id(1).to_string(),
                reply_message_id: message_id(2).to_string(),
                message_ids: vec![message_id(1).to_string()],
            }),
            ts(304),
        ),
    );
    let reply = tool_reply(calls);
    let mut events = vec![
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::ModelResponded(ModelResponsePayload {
                turn_id: turn_id(1).to_string(),
                reply_message_id: message_id(2).to_string(),
                content: reply.content().iter().map(block_payload).collect(),
                finish_reason: FinishReason::ToolCalls,
                usage: None,
            }),
            ts(305),
        ),
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::MessageAppended(message_payload(&reply)),
            ts(305),
        ),
    ];
    for (n, input) in calls {
        events.push(tool_started_event(*n, input, ts(306)));
    }
    append_batch_ok(storage, thread_id(1), events);
}

fn tool_started_event(n: u16, input: &serde_json::Value, at: Timestamp) -> EventEnvelope {
    event(
        &bot_id(1),
        Some(&thread_id(1)),
        EventPayload::ToolCallStarted(ToolCallStartedPayload {
            call_id: call_id(n).to_string(),
            turn_id: turn_id(1).to_string(),
            reply_message_id: message_id(2).to_string(),
            provider_call_id: Some(format!("provider-{n}")),
            tool_name: tool_name(n).to_owned(),
            input: json_value(input.clone()),
            idempotency_key: call_id(n).to_string(),
            attempt: 1,
        }),
        at,
    )
}

fn job_started_event(
    n: u16,
    background: bool,
    notification: Option<u16>,
    at: Timestamp,
) -> EventEnvelope {
    event(
        &bot_id(1),
        Some(&thread_id(1)),
        EventPayload::JobStarted(JobStartedPayload {
            job_id: call_id(n).to_string(),
            call_id: call_id(n).to_string(),
            turn_id: turn_id(1).to_string(),
            reply_message_id: message_id(2).to_string(),
            tool_name: tool_name(n).to_owned(),
            job_type: JobTypePayload::Shell,
            description: Some(format!("job-{n}")),
            input: json_value(json!({"command": format!("cmd-{n}")})),
            background,
            notification_id: notification.map(|m| message_id(m).to_string()),
            child_thread_id: None,
        }),
        at,
    )
}

#[allow(clippy::too_many_arguments)]
fn job_completed_event(
    n: u16,
    status: JobCompletedStatusPayload,
    result: Option<serde_json::Value>,
    output: Option<&str>,
    error: Option<ErrorInfo>,
    timeout: Option<bool>,
    suppressed: Option<bool>,
    at: Timestamp,
) -> EventEnvelope {
    event(
        &bot_id(1),
        Some(&thread_id(1)),
        EventPayload::JobCompleted(JobCompletedPayload {
            job_id: call_id(n).to_string(),
            status,
            result: result.map(json_value),
            output: output.map(str::to_owned),
            error: error.map(|error| error_payload(&error)),
            timeout,
            notification_suppressed_by_wait: suppressed,
        }),
        at,
    )
}

fn result_message(n: u16, call_n: u16, is_error: bool) -> Message {
    Message::new(
        message_id(n),
        thread_id(1),
        MessageSource::Tool {
            name: tool_name(call_n).to_owned(),
        },
        vec![ContentBlock::tool_result(
            call_id(call_n),
            "output",
            is_error,
            Provenance::Tool {
                name: tool_name(call_n).to_owned(),
            },
        )],
        false,
        call_id(call_n).to_string(),
        ts(320),
    )
}

#[test]
fn tool_call_ledger_projection_idempotency_and_strict_validation_rebuild() {
    // INV-PERSIST-2, INV-TOOL-1: tool call events validate turn/key/CAS rules,
    // project idempotency and terminal states, reject malformed result batches
    // atomically, and rebuild identically from the event log.
    let storage = Storage::open_in_memory().expect("open");
    setup_delivered_turn(&storage);
    // Request an open turn without a response; starting a tool call is invalid.
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::ModelRequested(ModelRequestPayload {
                turn_id: turn_id(1).to_string(),
                trigger_message_id: message_id(1).to_string(),
                reply_message_id: message_id(2).to_string(),
                message_ids: vec![message_id(1).to_string()],
            }),
            ts(304),
        ),
    );
    let seq_before = storage.last_seq().expect("seq");
    assert!(matches!(
        append(
            &storage,
            tool_started_event(10, &json!({"text": "hi"}), ts(305))
        ),
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    // Replace setup with a fresh storage to start from a clean turn.
    let storage = Storage::open_in_memory().expect("open");
    setup_delivered_turn(&storage);
    request_and_respond_tools(&storage, &[(10, json!({"text": "hi"}))]);

    let record = storage
        .get_tool_call(&call_id(10))
        .expect("call")
        .expect("exists");
    assert_eq!(record.status, ToolCallStatus::Started);
    assert_eq!(record.tool_name, "fake_echo");
    assert_eq!(record.idempotency_key, call_id(10).to_string());
    assert_eq!(
        storage
            .tool_calls_for_thread(&thread_id(1))
            .expect("thread calls")
            .len(),
        1
    );
    assert_eq!(
        storage
            .tool_calls_for_turn(&thread_id(1), &turn_id(1))
            .expect("turn calls")
            .len(),
        1
    );
    assert_eq!(
        storage
            .unterminal_tool_calls(&thread_id(1))
            .expect("unterminal")
            .len(),
        1
    );
    assert_eq!(
        storage
            .find_tool_call_by_idempotency(&bot_id(1), call_id(10).as_ref())
            .expect("by key")
            .map(|r| r.call_id),
        Some(call_id(10))
    );
    assert!(matches!(
        storage.check_idempotency(
            &bot_id(1),
            call_id(10).as_ref(),
            "fake_echo",
            &json!({"text": "hi"})
        ),
        Err(StorageError::InvalidEvent(_)) | Ok(IdempotencyCheck::Conflict(_))
    ));

    // Duplicate call id and duplicate idempotency key are rejected.
    let seq_before = storage.last_seq().expect("seq");
    assert!(matches!(
        append(
            &storage,
            tool_started_event(10, &json!({"text": "hi"}), ts(307))
        ),
        Err(StorageError::Conflict(_))
    ));
    let mut duplicate_key = tool_started_event(11, &json!({"text": "other"}), ts(307));
    if let EventPayload::ToolCallStarted(payload) = &mut duplicate_key.payload {
        payload.idempotency_key = call_id(10).to_string();
    }
    assert!(matches!(
        append(&storage, duplicate_key),
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // Complete with ok result, result message, and checkpoint in one batch.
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
                    result: Some(json_value(json!({"output": "output"}))),
                    error: None,
                    duration_ms: 3,
                }),
                ts(310),
            ),
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::MessageAppended(message_payload(&result_message(3, 10, false))),
                ts(310),
            ),
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::StepCheckpointed(StepCheckpointPayload {
                    turn_id: turn_id(1).to_string(),
                    reply_message_id: message_id(2).to_string(),
                    consumed_message_ids: vec![message_id(1).to_string()],
                }),
                ts(310),
            ),
        ],
    );
    let record = storage
        .get_tool_call(&call_id(10))
        .expect("call")
        .expect("exists");
    assert_eq!(record.status, ToolCallStatus::Completed);
    assert_eq!(
        record.result().expect("result"),
        Some(json!({"output": "output"}))
    );
    assert!(record.error().expect("error").is_none());
    assert!(record.finished_at.is_some());
    assert!(
        storage
            .unterminal_tool_calls(&thread_id(1))
            .expect("unterminal")
            .is_empty()
    );
    assert!(matches!(
        storage
            .check_idempotency(
                &bot_id(1),
                call_id(10).as_ref(),
                "fake_echo",
                &json!({"text": "hi"})
            )
            .expect("check"),
        IdempotencyCheck::Cached(_)
    ));
    assert!(matches!(
        storage
            .check_idempotency(
                &bot_id(1),
                call_id(10).as_ref(),
                "fake_echo",
                &json!({"text": "different"})
            )
            .expect("check"),
        IdempotencyCheck::Conflict(_)
    ));

    // Second terminal event and malformed tool-result messages are rejected atomically.
    let seq_before = storage.last_seq().expect("seq");
    assert!(matches!(
        append(
            &storage,
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::ToolCallFailed(ToolCallFailedPayload {
                    call_id: call_id(10).to_string(),
                    error: error_payload(&ErrorInfo::non_retryable("cancelled", "x")),
                }),
                ts(311),
            )
        ),
        Err(StorageError::Conflict(_))
    ));
    let valid = result_message(4, 10, false);
    let bad_messages = vec![
        Message::from_parts(
            valid.id().clone(),
            valid.thread_id().clone(),
            valid.item_type(),
            MessageSource::Model,
            valid.content().to_vec(),
            valid.wake(),
            valid.dedup_key(),
            valid.metadata().map(str::to_owned),
            valid.created_at(),
        ),
        Message::from_parts(
            valid.id().clone(),
            valid.thread_id().clone(),
            valid.item_type(),
            valid.source().clone(),
            valid.content().to_vec(),
            true,
            valid.dedup_key(),
            valid.metadata().map(str::to_owned),
            valid.created_at(),
        ),
        Message::from_parts(
            valid.id().clone(),
            valid.thread_id().clone(),
            valid.item_type(),
            valid.source().clone(),
            valid.content().to_vec(),
            valid.wake(),
            "wrong-dedup",
            valid.metadata().map(str::to_owned),
            valid.created_at(),
        ),
        Message::from_parts(
            valid.id().clone(),
            valid.thread_id().clone(),
            valid.item_type(),
            valid.source().clone(),
            vec![
                valid.content()[0].clone(),
                ContentBlock::text("extra", Provenance::System),
            ],
            valid.wake(),
            valid.dedup_key(),
            valid.metadata().map(str::to_owned),
            valid.created_at(),
        ),
        Message::from_parts(
            valid.id().clone(),
            valid.thread_id().clone(),
            valid.item_type(),
            valid.source().clone(),
            vec![ContentBlock::tool_result(
                call_id(10),
                "output",
                true,
                Provenance::Tool {
                    name: "fake_echo".to_owned(),
                },
            )],
            valid.wake(),
            valid.dedup_key(),
            valid.metadata().map(str::to_owned),
            valid.created_at(),
        ),
    ];
    for message in bad_messages {
        assert!(matches!(
            append(
                &storage,
                event(
                    &bot_id(1),
                    Some(&thread_id(1)),
                    EventPayload::MessageAppended(message_payload(&message)),
                    ts(312),
                )
            ),
            Err(StorageError::InvalidEvent(_))
        ));
    }
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    let before_call = storage.get_tool_call(&call_id(10)).expect("call");
    let before_history = storage.thread_history(&thread_id(1)).expect("history");
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        storage.get_tool_call(&call_id(10)).expect("call"),
        before_call
    );
    assert_eq!(
        storage.thread_history(&thread_id(1)).expect("history"),
        before_history
    );
    assert!(
        storage
            .unterminal_tool_calls(&thread_id(1))
            .expect("unterminal")
            .is_empty()
    );
    assert!(matches!(
        storage
            .check_idempotency(
                &bot_id(1),
                call_id(10).as_ref(),
                "fake_echo",
                &json!({"text": "hi"})
            )
            .expect("check"),
        IdempotencyCheck::Cached(_)
    ));
}

#[test]
fn job_ledger_projection_notification_states_and_wait_consumed_rebuild() {
    // INV-PERSIST-2/4, INV-TOOL-1: Job/wait ledger events project lifecycle,
    // structured results, notification states and consumed-by-wait CAS;
    // invalid transitions reject atomically and rebuild matches.
    let storage = Storage::open_in_memory().expect("open");
    setup_delivered_turn(&storage);
    let calls = vec![
        (10, json!({"command": "fg"})),
        (11, json!({"command": "wait"})),
        (12, json!({"command": "suppressed"})),
        (13, json!({"command": "cancelled"})),
        (14, json!({"command": "wait-consumed"})),
    ];
    request_and_respond_tools(&storage, &calls);

    // Start jobs: 10 foreground, 11-14 background with notifications.
    append_ok(&storage, job_started_event(10, false, None, ts(600)));
    append_ok(&storage, job_started_event(11, true, Some(51), ts(601)));
    append_ok(&storage, job_started_event(12, true, Some(52), ts(602)));
    append_ok(&storage, job_started_event(13, true, Some(53), ts(603)));
    append_ok(&storage, job_started_event(14, true, Some(54), ts(604)));

    // Job 10: foreground -> background conversion (pending) -> admitted ->
    // delivered -> completed keeps delivered notification state.
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::JobBackgrounded(JobBackgroundedPayload {
                job_id: call_id(10).to_string(),
                notification_id: message_id(50).to_string(),
            }),
            ts(610),
        ),
    );
    let notification = synthetic_item(50, "done");
    append_ok(&storage, enqueue_event(1, &notification, ts(611)));
    append_ok(
        &storage,
        deliver_event(
            1,
            &notification,
            &message_from_item(1, &notification),
            ts(612),
        ),
    );
    append_ok(
        &storage,
        job_completed_event(
            10,
            JobCompletedStatusPayload::Completed,
            Some(json!({"output": "done"})),
            Some("done"),
            None,
            Some(false),
            Some(false),
            ts(613),
        ),
    );
    let job10 = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(job10.status, agos_domain::JobStatus::Completed);
    assert!(job10.background);
    assert_eq!(job10.notification_state, NotificationState::Delivered);
    assert_eq!(
        job10.result().expect("result"),
        Some(json!({"output": "done"}))
    );
    assert_eq!(job10.output().expect("output"), Some("done".to_owned()));
    assert!(job10.error().expect("error").is_none());
    assert_eq!(job10.timeout, Some(false));
    assert!(job10.completed_at.is_some());

    // Job 11: complete while notification remains pending, then consume the
    // terminal job result from wait.
    append_ok(
        &storage,
        job_completed_event(
            11,
            JobCompletedStatusPayload::Completed,
            Some(json!({"output": "waited"})),
            Some("waited"),
            None,
            None,
            None,
            ts(619),
        ),
    );
    assert_eq!(
        storage
            .get_background_job(&call_id(11))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::Pending
    );
    let wait_consumed = event(
        &bot_id(1),
        Some(&thread_id(1)),
        EventPayload::JobWaitConsumed(JobWaitConsumedPayload {
            job_id: call_id(11).to_string(),
            wait_call_ids: vec![call_id(20).to_string(), call_id(21).to_string()],
            notification_id: Some(message_id(51).to_string()),
        }),
        ts(620),
    );
    append_ok(&storage, wait_consumed.clone());
    assert_eq!(
        storage
            .get_background_job(&call_id(11))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::ConsumedByWait
    );
    let _ = wait_consumed;

    // Job 12: completed with notification_suppressed_by_wait=true.
    append_ok(
        &storage,
        job_completed_event(
            12,
            JobCompletedStatusPayload::Completed,
            Some(json!({"output": "suppressed"})),
            Some("suppressed"),
            None,
            None,
            Some(true),
            ts(621),
        ),
    );
    let job12 = storage
        .get_background_job(&call_id(12))
        .expect("job")
        .expect("exists");
    assert_eq!(job12.status, agos_domain::JobStatus::Completed);
    assert_eq!(job12.notification_state, NotificationState::ConsumedByWait);

    // Job 13: admitted notification cancelled by user -> state cancelled.
    let n13 = synthetic_item(53, "n13");
    append_ok(&storage, enqueue_event(1, &n13, ts(622)));
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::InboxCancelled(InboxCancelledPayload {
                inbox_id: message_id(53).to_string(),
                reason: InboxCancelReasonPayload::User,
            }),
            ts(623),
        ),
    );
    assert_eq!(
        storage
            .get_background_job(&call_id(13))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::Cancelled
    );
    append_ok(
        &storage,
        job_completed_event(
            13,
            JobCompletedStatusPayload::Cancelled,
            None,
            None,
            None,
            None,
            None,
            ts(624),
        ),
    );
    let job13 = storage
        .get_background_job(&call_id(13))
        .expect("job")
        .expect("exists");
    assert_eq!(job13.status, agos_domain::JobStatus::Cancelled);
    assert_eq!(job13.notification_state, NotificationState::Cancelled);

    // Job 14: admitted notification cancelled because wait consumed result.
    let n14 = synthetic_item(54, "n14");
    append_ok(&storage, enqueue_event(1, &n14, ts(625)));
    append_ok(
        &storage,
        event(
            &bot_id(1),
            Some(&thread_id(1)),
            EventPayload::InboxCancelled(InboxCancelledPayload {
                inbox_id: message_id(54).to_string(),
                reason: InboxCancelReasonPayload::WaitConsumed,
            }),
            ts(626),
        ),
    );
    assert_eq!(
        storage
            .get_background_job(&call_id(14))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::ConsumedByWait
    );

    // Invalid transitions reject atomically.
    let seq_before = storage.last_seq().expect("seq");
    assert!(matches!(
        append(&storage, job_started_event(15, true, None, ts(630))),
        Err(StorageError::InvalidEvent(_))
    ));
    assert!(matches!(
        append(
            &storage,
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::JobBackgrounded(JobBackgroundedPayload {
                    job_id: call_id(11).to_string(),
                    notification_id: message_id(99).to_string(),
                }),
                ts(631),
            )
        ),
        Err(StorageError::Conflict(_))
    ));
    assert!(matches!(
        append(
            &storage,
            job_completed_event(
                10,
                JobCompletedStatusPayload::Completed,
                Some(json!({"output": "again"})),
                None,
                None,
                None,
                None,
                ts(632),
            )
        ),
        Err(StorageError::Conflict(_))
    ));
    assert!(matches!(
        append(
            &storage,
            event(
                &bot_id(1),
                Some(&thread_id(1)),
                EventPayload::JobWaitConsumed(JobWaitConsumedPayload {
                    job_id: call_id(10).to_string(),
                    wait_call_ids: vec![call_id(22).to_string()],
                    notification_id: Some(message_id(50).to_string()),
                }),
                ts(633),
            )
        ),
        Err(StorageError::InvalidEvent(_))
    ));
    let late_notification = synthetic_item(51, "late");
    assert!(matches!(
        append(&storage, enqueue_event(1, &late_notification, ts(634))),
        Err(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // Query filters return the projected ledger rows.
    let all = storage
        .background_jobs(&BackgroundJobQuery {
            thread_id: Some(thread_id(1)),
            ..BackgroundJobQuery::default()
        })
        .expect("jobs");
    assert_eq!(all.len(), 5);
    assert_eq!(
        all.iter().map(|job| job.job_id.clone()).collect::<Vec<_>>(),
        (10..=14).map(call_id).collect::<Vec<_>>()
    );
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery {
                thread_id: Some(thread_id(1)),
                turn_id: Some(turn_id(1)),
                reply_message_id: Some(message_id(2)),
                ..BackgroundJobQuery::default()
            })
            .expect("filtered jobs")
            .len(),
        5
    );
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery {
                call_id: Some(call_id(10)),
                ..BackgroundJobQuery::default()
            })
            .expect("call jobs")
            .len(),
        1
    );
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery {
                job_started_seq: Some(all[2].job_started_seq),
                ..BackgroundJobQuery::default()
            })
            .expect("seq jobs")
            .iter()
            .map(|job| job.job_id.clone())
            .collect::<Vec<_>>(),
        vec![call_id(12)]
    );
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery {
                notification_state: Some(NotificationState::ConsumedByWait),
                ..BackgroundJobQuery::default()
            })
            .expect("consumed jobs")
            .len(),
        3
    );
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery {
                status: Some(agos_domain::JobStatus::Running),
                ..BackgroundJobQuery::default()
            })
            .expect("running jobs")
            .len(),
        1
    );
    assert_eq!(
        storage
            .background_job_by_notification_id(&message_id(50))
            .expect("by notification")
            .map(|job| job.job_id),
        Some(call_id(10))
    );
    assert_eq!(
        storage
            .active_background_jobs(&thread_id(1))
            .expect("active")
            .len(),
        1
    );
    assert_eq!(
        storage.running_jobs(&thread_id(1)).expect("running").len(),
        1
    );

    // Rebuild reproduces ledger rows, queries and inbox projection exactly.
    let before_jobs = all;
    let before_calls = storage.tool_calls_for_thread(&thread_id(1)).expect("calls");
    let before_events = storage.read_events(&EventQuery::default()).expect("events");
    let before_pending = storage.inbox_pending(&thread_id(1)).expect("pending");
    let report = storage.rebuild_projections().expect("rebuild");
    assert_eq!(report.events_replayed, storage.last_seq().expect("seq"));
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery {
                thread_id: Some(thread_id(1)),
                ..BackgroundJobQuery::default()
            })
            .expect("jobs"),
        before_jobs
    );
    assert_eq!(
        storage.tool_calls_for_thread(&thread_id(1)).expect("calls"),
        before_calls
    );
    assert_eq!(
        storage.read_events(&EventQuery::default()).expect("events"),
        before_events
    );
    assert_eq!(
        storage.inbox_pending(&thread_id(1)).expect("pending"),
        before_pending
    );
    assert_eq!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::Delivered
    );
}

#[test]
fn job_wait_consumed_duplicate_event_is_projection_replay_idempotent() {
    // INV-PERSIST-1/2, INV-TOOL-1: business side publishes at most one
    // job.wait_consumed per job; storage event validation/projection accepts a
    // duplicate replay event row idempotently without changing state or
    // repeating notification consumption.
    let storage = Storage::open_in_memory().expect("open");
    setup_delivered_turn(&storage);
    request_and_respond_tools(&storage, &[(10, json!({"command": "fg"}))]);
    append_ok(&storage, job_started_event(10, true, Some(50), ts(600)));
    append_ok(
        &storage,
        job_completed_event(
            10,
            JobCompletedStatusPayload::Completed,
            Some(json!({"output": "done"})),
            Some("done"),
            None,
            None,
            None,
            ts(610),
        ),
    );
    assert_eq!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::Pending
    );
    let wait_consumed = event(
        &bot_id(1),
        Some(&thread_id(1)),
        EventPayload::JobWaitConsumed(JobWaitConsumedPayload {
            job_id: call_id(10).to_string(),
            wait_call_ids: vec![call_id(21).to_string(), call_id(22).to_string()],
            notification_id: Some(message_id(50).to_string()),
        }),
        ts(620),
    );
    append_ok(&storage, wait_consumed.clone());
    let first_seq = storage.last_seq().expect("seq");
    assert_eq!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::ConsumedByWait
    );

    // Duplicate replay event is appended as an event log row but projection
    // ignores the transition.
    append_ok(&storage, wait_consumed.clone());
    assert_eq!(storage.last_seq().expect("seq"), first_seq + 1);
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, agos_domain::JobStatus::Completed);
    assert_eq!(job.notification_state, NotificationState::ConsumedByWait);
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery {
                notification_state: Some(NotificationState::ConsumedByWait),
                ..Default::default()
            })
            .expect("filtered")
            .len(),
        1
    );
    assert_eq!(
        storage
            .read_events(&EventQuery::default())
            .expect("events")
            .iter()
            .filter(|event| event.kind == agos_domain::EventKind::JobWaitConsumed)
            .count(),
        2
    );
    storage.rebuild_projections().expect("rebuild");
    let rebuilt = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(rebuilt, job);
    assert_eq!(
        storage
            .read_events(&EventQuery::default())
            .expect("events")
            .iter()
            .filter(|event| event.kind == agos_domain::EventKind::JobWaitConsumed)
            .count(),
        2
    );
}
