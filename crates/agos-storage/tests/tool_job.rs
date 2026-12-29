//! Tool call ledger, Job ledger, wait, thread.background, and restart matrix tests.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/tools.md,
//! docs/architecture/threads.md

use agos_domain::EventKind;
use agos_domain::{
    Bot, BotId, ContentBlock, DeliveryMode, DeterministicIdGenerator, ErrorInfo, FinishReason,
    IdGenerator, InboxItem, InboxItemType, JobStatus, JobType, Message, MessageId, MessageSource,
    NotificationState, Provenance, Thread, ThreadId, ThreadStatus, Timestamp, ToolCallId, TurnId,
};
use agos_storage::{
    BackgroundJobQuery, BackgroundJobStartWithCompletionRequest, CompleteToolCall, EventQuery,
    FailToolCall, IdempotencyCheck, InboxCancelReason, JobCompletionRequest,
    JobCompletionWithOriginRequest, JobStartRecord, ModelFailedRecord, ModelRequestRecord,
    ModelResponseCommit, OriginToolCompletion, ResolveWaitTimeoutRequest, RestartRecoveryRequest,
    StartToolCallRequest, StepCheckpointInput, Storage, StorageError, ToolCallStartSpec,
    ToolCompletionStatus, WaitToolCompletion,
};
use serde_json::{Value, json};

fn bot_id(n: u16) -> BotId {
    BotId::parse(format!("bot_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid bot id")
}
fn thread_id(n: u16) -> ThreadId {
    ThreadId::parse(format!("thr_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid thread id")
}
fn message_id(n: u16) -> MessageId {
    MessageId::parse(format!("msg_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid message id")
}
fn turn_id(n: u16) -> TurnId {
    TurnId::parse(format!("turn_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid turn id")
}
fn call_id(n: u16) -> ToolCallId {
    ToolCallId::parse(format!("call_0190a1b2-c3d4-7e5f-8a9b-{n:012x}")).expect("valid call id")
}
fn ts(millis: u64) -> Timestamp {
    Timestamp::from_unix_millis(millis)
}

fn setup() -> (Storage, BotId, ThreadId) {
    let storage = Storage::open_in_memory().expect("open");
    let bot = Bot::with_priority(bot_id(1), Some("assistant".to_owned()), 128, ts(100));
    storage.create_bot(&bot).expect("bot");
    let thread = Thread::from_parts(
        thread_id(1),
        bot_id(1),
        Some("main".to_owned()),
        None,
        128,
        ThreadStatus::Active,
        ts(101),
    );
    storage.create_thread(&thread).expect("thread");
    (storage, bot_id(1), thread_id(1))
}

fn user_item(id: u16, text: &str) -> InboxItem {
    InboxItem::new(
        message_id(id),
        InboxItemType::User,
        DeliveryMode::Steer,
        true,
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        vec![ContentBlock::text(
            text,
            Provenance::Client {
                client_id: "cli".to_owned(),
            },
        )],
        format!("d-{id}"),
        None,
        ts(200 + u64::from(id)),
    )
}

fn reply_with_tools(id: u16, tools: &[(ToolCallId, &str, Value)]) -> Message {
    let content = tools
        .iter()
        .map(|(call, name, input)| {
            ContentBlock::tool_call(
                call.clone(),
                *name,
                serde_json::to_string(input).expect("json"),
                Provenance::Model {
                    driver: "mock".to_owned(),
                    model: "script".to_owned(),
                },
            )
        })
        .collect();
    Message::new(
        message_id(id),
        thread_id(1),
        MessageSource::Model,
        content,
        false,
        format!("reply-{id}"),
        ts(500 + u64::from(id)),
    )
}

fn start_turn_with_tools(
    storage: &Storage,
    turn_n: u16,
    reply_n: u16,
    trigger_n: u16,
    tools: &[(u16, &str, Value)],
) {
    let specs: Vec<(ToolCallId, &str, Value)> = tools
        .iter()
        .map(|(n, name, input)| (call_id(*n), *name, input.clone()))
        .collect();
    let reply = reply_with_tools(reply_n, &specs);
    let message_ids = if turn_n == 1 {
        vec![message_id(trigger_n)]
    } else {
        Vec::new()
    };
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_id(1),
            turn_id: turn_id(turn_n),
            trigger_message_id: message_id(trigger_n),
            reply_message_id: message_id(reply_n),
            message_ids,
            created_at: ts(600 + u64::from(turn_n)),
        })
        .expect("request");
    storage
        .commit_model_response(ModelResponseCommit {
            thread_id: thread_id(1),
            turn_id: turn_id(turn_n),
            reply,
            finish_reason: FinishReason::ToolCalls,
            usage: None,
            tool_calls: specs
                .iter()
                .map(|(call, name, input)| ToolCallStartSpec {
                    call_id: call.clone(),
                    provider_call_id: Some(format!("provider-{call}")),
                    tool_name: (*name).to_owned(),
                    input: input.clone(),
                    idempotency_key: call.to_string(),
                    attempt: 1,
                })
                .collect(),
            consumed_message_ids: Vec::new(),
            created_at: ts(600 + u64::from(turn_n)),
        })
        .expect("commit tools");
}

fn result_message(
    id: u16,
    call: &ToolCallId,
    tool_name: &str,
    content: &str,
    is_error: bool,
) -> Message {
    Message::new(
        message_id(id),
        thread_id(1),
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
        ts(700 + u64::from(id)),
    )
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
    let call_record = storage
        .get_tool_call(&call)
        .expect("get call")
        .expect("call exists");
    storage
        .start_job(JobStartRecord {
            thread_id: thread_id(1),
            job_id: call.clone(),
            call_id: call.clone(),
            turn_id: call_record.turn_id.clone(),
            reply_message_id: call_record.reply_message_id.clone(),
            tool_name: tool_name.to_owned(),
            job_type,
            description: Some("desc".to_owned()),
            input: json!({"command": "sleep 10", "description": "desc"}),
            background,
            notification_id: notification.map(message_id),
            child_thread_id: child,
            created_at: ts(650),
        })
        .expect("start job");
    if background {
        let suffix = &call.as_str()[call.as_str().len() - 4..];
        let num = u16::from_str_radix(suffix, 16).unwrap_or(0);
        storage
            .complete_tool_call(CompleteToolCall {
                call_id: call.clone(),
                status: ToolCompletionStatus::Ok,
                result: Some(json!({"status": "running", "output": "started"})),
                error: None,
                duration_ms: 0,
                result_message: result_message(900 + num, &call, tool_name, "started", false),
                checkpoint: Some(agos_storage::StepCheckpointInput {
                    turn_id: call_record.turn_id.clone(),
                    reply_message_id: call_record.reply_message_id.clone(),
                    consumed_message_ids: Vec::new(),
                }),
                created_at: ts(651),
            })
            .expect("complete background job tool call");
    }
}

#[test]
fn tool_ledger_idempotency_terminal_and_rebuild() {
    // INV-TOOL-1: tool intents/results persist and replay; terminal states are unique.
    // INV-PERSIST-1/2/4: terminal results are committed atomically and recoverable.
    let (storage, bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[
            (10, "fake_echo", json!({"text": "hi"})),
            (11, "fake_gate", json!({"open": false})),
        ],
    );
    let calls = storage.tool_calls_for_thread(&thread).expect("calls");
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].status, agos_domain::ToolCallStatus::Started);
    assert_eq!(calls[0].turn_id, turn_id(1));
    assert_eq!(calls[0].tool_name, "fake_echo");
    assert_eq!(calls[0].input_json, r#"{"text":"hi"}"#);
    assert_eq!(calls[0].input().expect("input"), json!({"text": "hi"}));

    // Idempotency lookup: fresh, started conflict, cached, parameter mismatch conflict.
    assert!(matches!(
        storage
            .check_idempotency(&bot, "other-key", "fake_echo", &json!({"text": "hi"}))
            .expect("fresh"),
        IdempotencyCheck::Fresh
    ));
    assert!(matches!(
        storage
            .check_idempotency(
                &bot,
                call_id(10).as_str(),
                "fake_echo",
                &json!({"text": "hi"})
            )
            .expect("started"),
        IdempotencyCheck::Conflict(_)
    ));

    let completed = storage
        .complete_tool_call(CompleteToolCall {
            call_id: call_id(10),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"output": "hi"})),
            error: None,
            duration_ms: 5,
            result_message: result_message(20, &call_id(10), "fake_echo", "hi", false),
            checkpoint: None,
            created_at: ts(800),
        })
        .expect("complete tool");
    assert_eq!(completed.terminal_event.kind, EventKind::ToolCallCompleted);
    assert_eq!(
        completed.result_message_event.kind,
        EventKind::MessageAppended
    );
    assert!(matches!(
        storage
            .check_idempotency(&bot, call_id(10).as_str(), "fake_echo", &json!({"text": "hi"}))
            .expect("cached"),
        IdempotencyCheck::Cached(record) if record.call_id == call_id(10)
    ));
    assert!(matches!(
        storage
            .check_idempotency(
                &bot,
                call_id(10).as_str(),
                "fake_echo",
                &json!({"text": "bye"})
            )
            .expect("conflict"),
        IdempotencyCheck::Conflict(_)
    ));
    // Duplicate terminal event is rejected and does not overwrite.
    let seq_before = storage.last_seq().expect("seq");
    assert!(matches!(
        storage.complete_tool_call(CompleteToolCall {
            call_id: call_id(10),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"output": "again"})),
            error: None,
            duration_ms: 6,
            result_message: result_message(21, &call_id(10), "fake_echo", "again", false),
            checkpoint: None,
            created_at: ts(801),
        }),
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // Failure path writes failed ledger + is_error result and requires matching block.
    let bad_fail = storage.fail_tool_call(FailToolCall {
        call_id: call_id(11),
        error: ErrorInfo::non_retryable("tool_execution_failed", "boom"),
        result_message: result_message(22, &call_id(11), "fake_gate", "boom", false),
        checkpoint: None,
        created_at: ts(802),
    });
    assert!(matches!(bad_fail, Err(StorageError::InvalidEvent(_))));
    storage
        .fail_tool_call(FailToolCall {
            call_id: call_id(11),
            error: ErrorInfo::non_retryable("tool_execution_failed", "boom"),
            result_message: result_message(22, &call_id(11), "fake_gate", "boom", true),
            checkpoint: None,
            created_at: ts(802),
        })
        .expect("fail tool");
    let failed = storage
        .get_tool_call(&call_id(11))
        .expect("get")
        .expect("exists");
    assert_eq!(failed.status, agos_domain::ToolCallStatus::Failed);
    assert_eq!(
        failed.error().expect("error").expect("some").agos_code,
        "tool_execution_failed"
    );
    assert!(
        storage
            .unterminal_tool_calls(&thread)
            .expect("unterminal")
            .is_empty()
    );

    // History includes both tool result messages.
    let history = storage.thread_history(&thread).expect("history");
    assert!(
        history
            .iter()
            .any(|message| message.id() == &message_id(20))
    );
    assert!(
        history
            .iter()
            .any(|message| message.id() == &message_id(22))
    );

    let before_calls = storage
        .tool_calls_for_thread(&thread)
        .expect("calls before");
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        storage.tool_calls_for_thread(&thread).expect("calls after"),
        before_calls
    );
    assert_eq!(
        storage.thread_history(&thread).expect("history after"),
        history
    );
}

#[test]
fn standalone_tool_start_requires_responded_turn_and_rejects_duplicate_keys() {
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.clone(),
            turn_id: turn_id(1),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(2),
            message_ids: vec![message_id(1)],
            created_at: ts(301),
        })
        .expect("request");
    // Not yet responded: tool call cannot start.
    assert!(
        storage
            .start_tool_call(StartToolCallRequest {
                thread_id: thread.clone(),
                turn_id: turn_id(1),
                reply_message_id: message_id(2),
                spec: ToolCallStartSpec {
                    call_id: call_id(1),
                    provider_call_id: None,
                    tool_name: "fake_echo".to_owned(),
                    input: json!({"text":"x"}),
                    idempotency_key: "key".to_owned(),
                    attempt: 1,
                },
                created_at: ts(302),
            })
            .is_err()
    );
    let reply = Message::new(
        message_id(2),
        thread.clone(),
        MessageSource::Model,
        vec![ContentBlock::text(
            "ok",
            Provenance::Model {
                driver: "m".to_owned(),
                model: "x".to_owned(),
            },
        )],
        false,
        "reply-2",
        ts(303),
    );
    storage
        .commit_model_response(ModelResponseCommit {
            thread_id: thread.clone(),
            turn_id: turn_id(1),
            reply,
            finish_reason: FinishReason::Stop,
            usage: None,
            tool_calls: Vec::new(),
            consumed_message_ids: vec![message_id(1)],
            created_at: ts(303),
        })
        .expect("commit");
    storage
        .start_tool_call(StartToolCallRequest {
            thread_id: thread.clone(),
            turn_id: turn_id(1),
            reply_message_id: message_id(2),
            spec: ToolCallStartSpec {
                call_id: call_id(1),
                provider_call_id: None,
                tool_name: "fake_echo".to_owned(),
                input: json!({"text":"x"}),
                idempotency_key: "key".to_owned(),
                attempt: 1,
            },
            created_at: ts(304),
        })
        .expect("start");
    // Same idempotency key in same bot rejects even with another call id.
    assert!(matches!(
        storage.append_event(agos_storage::NewEvent::new(
            EventKind::ToolCallStarted,
            bot_id(1),
            Some(thread.clone()),
            json!({
                "call_id": call_id(2).to_string(),
                "turn_id": turn_id(1).to_string(),
                "reply_message_id": message_id(2).to_string(),
                "provider_call_id": null,
                "tool_name": "fake_echo",
                "input": {"text":"x"},
                "idempotency_key": "key",
                "attempt": 1
            }),
            ts(305),
        )),
        Err(StorageError::Conflict(_))
    ));
}

#[test]
fn job_background_conversion_is_atomic_and_rebuilds() {
    // INV-PERSIST-1/2/4: thread.background conversion commits all events together.
    // INV-TOOL-1: Job ledger contains running/result/notification state.
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_shell", json!({"command":"sleep"}))],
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

    let mut ids = DeterministicIdGenerator::new(9_000);
    let outcome = storage
        .background_thread_jobs(&thread, ts(900), &mut ids)
        .expect("background");
    assert_eq!(outcome.backgrounded_job_ids, vec![call_id(10)]);
    let kinds: Vec<EventKind> = outcome.events.iter().map(|event| event.kind).collect();
    assert_eq!(
        kinds,
        vec![
            EventKind::JobBackgrounded,
            EventKind::ToolCallCompleted,
            EventKind::MessageAppended,
            EventKind::InboxEnqueued
        ]
    );
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert!(job.background);
    assert_eq!(job.status, JobStatus::Running);
    assert_eq!(job.notification_state, NotificationState::Pending);
    assert!(job.notification_id.is_some());
    let call = storage
        .get_tool_call(&call_id(10))
        .expect("call")
        .expect("exists");
    assert_eq!(call.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        call.result().expect("result").expect("some"),
        json!({
            "status":"running",
            "output": format!("Command moved to the background (shell ID: {})", call_id(10)),
            "truncated": false,
            "shellID": call_id(10).to_string(),
        })
    );
    let pending = storage.inbox_pending(&thread).expect("pending");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].item_type(), InboxItemType::Synthetic);

    // Second call is a no-op with no events.
    let seq_before = storage.last_seq().expect("seq");
    let again = storage
        .background_thread_jobs(&thread, ts(901), &mut ids)
        .expect("again");
    assert!(again.backgrounded_job_ids.is_empty());
    assert!(again.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    let jobs_before = storage
        .background_jobs(&BackgroundJobQuery {
            thread_id: Some(thread.clone()),
            ..BackgroundJobQuery::default()
        })
        .expect("jobs");
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery {
                thread_id: Some(thread.clone()),
                ..BackgroundJobQuery::default()
            })
            .expect("jobs after"),
        jobs_before
    );
    assert_eq!(
        storage
            .get_tool_call(&call_id(10))
            .expect("call after")
            .expect("exists")
            .status,
        agos_domain::ToolCallStatus::Completed
    );
}

#[test]
fn job_completion_notification_wait_consumption_and_cas() {
    // INV-PERSIST-2/4 + INV-TOOL-1: job.completed projects result/output/error,
    // wait consumption is at-most-once and suppresses duplicate notifications.
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_shell", json!({"command":"job"}))],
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
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(job.notification_id, Some(message_id(50)));
    assert_eq!(job.notification_state, NotificationState::Pending);

    let completed = storage
        .complete_job(JobCompletionRequest {
            job_id: call_id(10),
            status: JobStatus::Completed,
            result: Some(json!({"status":"completed","output":"done","truncated":false,"exit":0})),
            output: Some("done".to_owned()),
            error: None,
            timeout: None,
            notification_suppressed_by_wait: false,
            wait_completions: Vec::new(),
            checkpoints: Vec::new(),
            created_at: ts(1000),
        })
        .expect("complete");
    assert_eq!(completed.job_completed.kind, EventKind::JobCompleted);
    assert!(completed.notification_event.is_some());
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(job.notification_state, NotificationState::Admitted);
    assert_eq!(
        job.result().expect("result"),
        Some(json!({"status":"completed","output":"done","truncated":false,"exit":0}))
    );
    assert_eq!(job.output().expect("output"), Some("done".to_owned()));
    assert_eq!(job.timeout, None);
    // Duplicate Job terminal submission is rejected without overwriting.
    let seq_done = storage.last_seq().expect("seq");
    assert!(matches!(
        storage.complete_job(JobCompletionRequest {
            job_id: call_id(10),
            status: JobStatus::Completed,
            result: Some(json!({"status":"completed","output":"again"})),
            output: Some("again".to_owned()),
            error: None,
            timeout: None,
            notification_suppressed_by_wait: false,
            wait_completions: Vec::new(),
            checkpoints: Vec::new(),
            created_at: ts(1000),
        }),
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_done);
    let pending = storage.inbox_pending(&thread).expect("pending");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].item.id, message_id(50));
    assert_eq!(pending[0].item.item_type, InboxItemType::Synthetic);
    assert!(pending[0].item.wake);
    let text = pending[0].item.content[0].text_content().expect("text");
    assert!(text.contains("<shell id=\""));
    assert!(text.contains("state=\"completed\""));
    assert!(text.contains("done"));

    // A wait call obtains the terminal result: wait_consumed + cancel notification.
    start_turn_with_tools(
        &storage,
        2,
        3,
        1,
        &[(11, "wait", json!({"job_id": call_id(10).to_string()}))],
    );
    let wait_result = storage
        .consume_wait_result(agos_storage::ConsumeWaitResultRequest {
            thread_id: thread.clone(),
            job_id: call_id(10),
            wait_completions: vec![WaitToolCompletion {
                call_id: call_id(11),
                status: ToolCompletionStatus::Ok,
                result: Some(json!({"output":"done","status":"completed"})),
                error: None,
                duration_ms: 2,
                result_message: result_message(30, &call_id(11), "wait", "done", false),
            }],
            checkpoints: Vec::new(),
            created_at: ts(1001),
        })
        .expect("consume wait");
    assert!(wait_result.wait_consumed_event.is_some());
    assert!(wait_result.notification_cancelled_event.is_some());
    assert_eq!(
        wait_result.job.notification_state,
        NotificationState::ConsumedByWait
    );
    assert!(storage.inbox_pending(&thread).expect("pending").is_empty());
    assert_eq!(wait_result.wait_tool_events.len(), 1);

    // Second wait on already consumed notification writes its own result only.
    start_turn_with_tools(
        &storage,
        3,
        4,
        1,
        &[(12, "wait", json!({"job_id": call_id(10).to_string()}))],
    );
    let second = storage
        .consume_wait_result(agos_storage::ConsumeWaitResultRequest {
            thread_id: thread.clone(),
            job_id: call_id(10),
            wait_completions: vec![WaitToolCompletion {
                call_id: call_id(12),
                status: ToolCompletionStatus::Ok,
                result: Some(json!({"output":"done","status":"completed"})),
                error: None,
                duration_ms: 1,
                result_message: result_message(31, &call_id(12), "wait", "done", false),
            }],
            checkpoints: Vec::new(),
            created_at: ts(1002),
        })
        .expect("second wait");
    assert!(second.wait_consumed_event.is_none());
    assert!(second.notification_cancelled_event.is_none());
    assert_eq!(
        second.job.notification_state,
        NotificationState::ConsumedByWait
    );
    assert_eq!(second.wait_tool_events.len(), 1);

    // Wait result suppressed by active wait: no inbox notification is created.
    start_turn_with_tools(
        &storage,
        4,
        5,
        1,
        &[(13, "fake_shell", json!({"command":"x"}))],
    );
    start_job(
        &storage,
        call_id(13),
        "fake_shell",
        JobType::Shell,
        true,
        Some(51),
        None,
    );
    start_turn_with_tools(
        &storage,
        5,
        6,
        1,
        &[(14, "wait", json!({"job_id": call_id(13).to_string()}))],
    );
    let suppressed = storage
        .complete_job(JobCompletionRequest {
            job_id: call_id(13),
            status: JobStatus::Completed,
            result: Some(json!({"status":"completed","output":"ok","truncated":false})),
            output: Some("ok".to_owned()),
            error: None,
            timeout: Some(false),
            notification_suppressed_by_wait: false,
            wait_completions: vec![WaitToolCompletion {
                call_id: call_id(14),
                status: ToolCompletionStatus::Ok,
                result: Some(json!({"output":"ok"})),
                error: None,
                duration_ms: 1,
                result_message: result_message(32, &call_id(14), "wait", "ok", false),
            }],
            checkpoints: Vec::new(),
            created_at: ts(1003),
        })
        .expect("suppressed complete");
    assert!(suppressed.notification_event.is_none());
    let job13 = storage
        .get_background_job(&call_id(13))
        .expect("job")
        .expect("exists");
    assert_eq!(job13.notification_state, NotificationState::ConsumedByWait);
    assert!(
        storage
            .inbox_pending(&thread)
            .expect("pending")
            .iter()
            .all(|entry| entry.item.id != message_id(51))
    );
    assert_eq!(suppressed.wait_tool_events.len(), 1);

    // Rebuild preserves job result/output/error and notification states.
    let jobs_before = storage
        .background_jobs(&BackgroundJobQuery::default())
        .expect("jobs");
    let calls_before = storage.tool_calls_for_thread(&thread).expect("calls");
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery::default())
            .expect("jobs after"),
        jobs_before
    );
    assert_eq!(
        storage.tool_calls_for_thread(&thread).expect("calls after"),
        calls_before
    );
}

#[test]
fn wait_timeout_checks_terminal_state_first_and_does_not_cancel_job() {
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_shell", json!({"command":"slow"}))],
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
    start_turn_with_tools(
        &storage,
        2,
        3,
        1,
        &[(11, "wait", json!({"job_id": call_id(10).to_string()}))],
    );

    // Running job: timeout writes success tool result with timed_out and leaves Job running.
    let timed = storage
        .resolve_wait_timeout(ResolveWaitTimeoutRequest {
            thread_id: thread.clone(),
            job_id: call_id(10),
            wait_completion: WaitToolCompletion {
                call_id: call_id(11),
                status: ToolCompletionStatus::Ok,
                result: Some(json!({"timed_out": true, "job_id": call_id(10).to_string(), "status":"running"})),
                error: None,
                duration_ms: 100,
                result_message: result_message(30, &call_id(11), "wait", "timed out", false),
            },
            checkpoint: None,
            created_at: ts(1100),
        })
        .expect("timeout");
    match timed {
        agos_storage::WaitTimeoutOutcome::TimedOut {
            job, completion, ..
        } => {
            assert_eq!(job.status, JobStatus::Running);
            assert_eq!(job.notification_state, NotificationState::Pending);
            assert_eq!(completion.terminal_event.kind, EventKind::ToolCallCompleted);
        }
        other => panic!("expected timeout, got {other:?}"),
    }
    // Job continues and later completes normally with notification wake=true.
    let completed = storage
        .complete_job(JobCompletionRequest {
            job_id: call_id(10),
            status: JobStatus::Completed,
            result: Some(json!({"status":"completed","output":"slow done","truncated":false})),
            output: Some("slow done".to_owned()),
            error: None,
            timeout: None,
            notification_suppressed_by_wait: false,
            wait_completions: Vec::new(),
            checkpoints: Vec::new(),
            created_at: ts(1101),
        })
        .expect("complete");
    assert!(completed.notification_event.is_some());

    // Second wait timeout when Job is terminal returns Terminal without events.
    start_turn_with_tools(
        &storage,
        3,
        4,
        1,
        &[(12, "wait", json!({"job_id": call_id(10).to_string()}))],
    );
    let seq_before = storage.last_seq().expect("seq");
    let resolved = storage
        .resolve_wait_timeout(ResolveWaitTimeoutRequest {
            thread_id: thread.clone(),
            job_id: call_id(10),
            wait_completion: WaitToolCompletion {
                call_id: call_id(12),
                status: ToolCompletionStatus::Ok,
                result: Some(json!({"timed_out": true})),
                error: None,
                duration_ms: 1,
                result_message: result_message(31, &call_id(12), "wait", "timed out", false),
            },
            checkpoint: None,
            created_at: ts(1102),
        })
        .expect("terminal");
    match resolved {
        agos_storage::WaitTimeoutOutcome::Terminal(job) => {
            assert_eq!(job.status, JobStatus::Completed);
        }
        other => panic!("expected terminal, got {other:?}"),
    }
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // INV-THREAD-5: only the direct creator parent Thread may wait a child
    // subagent Job; sibling/other threads are rejected without establishing edges.
    let child = Thread::from_parts(
        thread_id(2),
        bot_id(1),
        Some("child".to_owned()),
        Some(thread.clone()),
        128,
        ThreadStatus::Active,
        ts(102),
    );
    storage.create_thread(&child).expect("child");
    // Create a fake subagent job owned by thread, with child=thread_id(2).
    start_turn_with_tools(
        &storage,
        4,
        5,
        1,
        &[(13, "fake_subagent", json!({"description":"d"}))],
    );
    start_job(
        &storage,
        call_id(13),
        "fake_subagent",
        JobType::Subagent,
        true,
        Some(52),
        Some(child.id().clone()),
    );
    assert!(storage.wait_target(&thread, &call_id(13)).is_ok());
    assert!(storage.wait_target(&thread_id(2), &call_id(13)).is_err());
    assert!(storage.wait_target(&thread, &call_id(10)).is_ok());
}

#[test]
fn notification_state_user_cancel_delivery_and_wait_cancel() {
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_shell", json!({"command":"a"}))],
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
        .complete_job(JobCompletionRequest {
            job_id: call_id(10),
            status: JobStatus::Completed,
            result: Some(json!({"status":"completed","output":"a"})),
            output: Some("a".to_owned()),
            error: None,
            timeout: None,
            notification_suppressed_by_wait: false,
            wait_completions: Vec::new(),
            checkpoints: Vec::new(),
            created_at: ts(1200),
        })
        .expect("complete");
    assert_eq!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::Admitted
    );
    storage
        .cancel_inbox(&thread, &message_id(50), InboxCancelReason::User, ts(1201))
        .expect("cancel notification");
    assert_eq!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::Cancelled
    );
    // Cancelled notification is not re-enqueued by restart recovery.
    let mut ids = DeterministicIdGenerator::new(1);
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1202),
            },
            &mut ids,
        )
        .expect("recover");
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].thread_id, thread);
    let pending = storage.inbox_pending(&thread).expect("pending");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].item.id, report.resumed[0].notice_message_id);
    assert_ne!(pending[0].item.id, message_id(50));
    assert_eq!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::Cancelled
    );

    // Delivered notification state transitions to delivered and is never duplicated.
    start_turn_with_tools(
        &storage,
        2,
        3,
        1,
        &[(11, "fake_shell", json!({"command":"b"}))],
    );
    start_job(
        &storage,
        call_id(11),
        "fake_shell",
        JobType::Shell,
        true,
        Some(51),
        None,
    );
    storage
        .complete_job(JobCompletionRequest {
            job_id: call_id(11),
            status: JobStatus::Error,
            result: None,
            output: None,
            error: Some(ErrorInfo::non_retryable("tool_failed", "nope")),
            timeout: None,
            notification_suppressed_by_wait: false,
            wait_completions: Vec::new(),
            checkpoints: Vec::new(),
            created_at: ts(1203),
        })
        .expect("complete error");
    storage
        .deliver_inbox(&thread, &message_id(51), ts(1204))
        .expect("deliver notification");
    let job = storage
        .get_background_job(&call_id(11))
        .expect("job")
        .expect("exists");
    assert_eq!(job.notification_state, NotificationState::Delivered);
    assert_eq!(job.status, JobStatus::Error);
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1205),
            },
            &mut ids,
        )
        .expect("recover 2");
    let _ = report;
    assert!(
        storage
            .inbox_pending(&thread)
            .expect("pending")
            .iter()
            .all(|entry| entry.item.id != message_id(51))
    );
    let delivered_messages: usize = storage
        .thread_history(&thread)
        .expect("history")
        .iter()
        .filter(|message| message.id() == &message_id(51))
        .count();
    assert_eq!(delivered_messages, 1);
}

#[test]
fn restart_matrix_cleans_stale_tools_foreground_and_background_jobs_without_rerun() {
    // INV-PERSIST-4: no persisted tool/Job is re-executed after restart.
    // INV-PERSIST-3: top-level open work is resumed once with restart notice.
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    // Turn 1: one ordinary stale tool + one foreground subagent job with child.
    let child = Thread::from_parts(
        thread_id(2),
        bot_id(1),
        Some("child".to_owned()),
        Some(thread.clone()),
        128,
        ThreadStatus::Active,
        ts(102),
    );
    storage.create_thread(&child).expect("child");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[
            (10, "fake_echo", json!({"text":"stale"})),
            (11, "fake_subagent", json!({"description":"fg"})),
        ],
    );
    start_job(
        &storage,
        call_id(11),
        "fake_subagent",
        JobType::Subagent,
        false,
        None,
        Some(child.id().clone()),
    );
    // Child has a delivered trigger and an open model request that must be
    // closed but not resumed.
    storage
        .enqueue_inbox(
            child.id(),
            InboxItem::new(
                message_id(90),
                InboxItemType::User,
                DeliveryMode::Steer,
                true,
                MessageSource::Client {
                    client_id: "cli".to_owned(),
                },
                vec![ContentBlock::text(
                    "child work",
                    Provenance::Client {
                        client_id: "cli".to_owned(),
                    },
                )],
                "child-dedup",
                None,
                ts(390),
            ),
        )
        .expect("child enqueue");
    storage
        .deliver_inbox(child.id(), &message_id(90), ts(391))
        .expect("child deliver");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: child.id().clone(),
            turn_id: turn_id(2),
            trigger_message_id: message_id(90),
            reply_message_id: message_id(3),
            message_ids: vec![message_id(90)],
            created_at: ts(400),
        })
        .expect("child request");

    // Turn 2 on parent: backgrounded shell Job still running.
    start_turn_with_tools(
        &storage,
        3,
        4,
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

    let mut ids = DeterministicIdGenerator::new(20_000);
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1500),
            },
            &mut ids,
        )
        .expect("recover");
    // Parent top-level has open/stale work -> one turn.resumed + restart notice.
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].attempt, 1);
    assert_eq!(report.resumed[0].trigger_message_id, message_id(1));
    assert!(report.exhausted.is_empty());
    // Child thread never gets turn.resumed.
    assert!(
        report
            .resumed
            .iter()
            .all(|resume| resume.thread_id == thread)
    );
    // All stale tools closed as cancelled with error result messages.
    for call in [call_id(10), call_id(11)] {
        let record = storage.get_tool_call(&call).expect("call").expect("exists");
        assert_eq!(record.status, agos_domain::ToolCallStatus::Failed);
        assert_eq!(
            record.error().expect("err").expect("some").agos_code,
            "cancelled"
        );
    }
    // Foreground subagent Job cancelled without notification; child thread stays active with no open turn.
    let fg_job = storage
        .get_background_job(&call_id(11))
        .expect("job")
        .expect("exists");
    assert_eq!(fg_job.status, JobStatus::Cancelled);
    assert_eq!(fg_job.notification_state, NotificationState::None);
    assert_eq!(
        storage
            .get_thread(child.id())
            .expect("thread")
            .expect("exists")
            .status(),
        ThreadStatus::Active
    );
    assert_eq!(
        storage.get_tool_calls_unterminal_for_test(child.id()).len(),
        0
    );
    // Background shell Job cancelled and got exactly one wake=false synthetic notification.
    let bg_job = storage
        .get_background_job(&call_id(12))
        .expect("job")
        .expect("exists");
    assert_eq!(bg_job.status, JobStatus::Cancelled);
    assert_eq!(bg_job.notification_state, NotificationState::Admitted);
    let pending = storage.inbox_pending(&thread).expect("pending");
    let cancel_notice = pending
        .iter()
        .find(|entry| entry.item.id == message_id(50))
        .expect("cancel notification");
    assert_eq!(cancel_notice.item.item_type, InboxItemType::Synthetic);
    assert!(!cancel_notice.item.wake);
    let text = cancel_notice.item.content[0].text_content().expect("text");
    assert_eq!(
        text,
        "<shell id=\"call_0190a1b2-c3d4-7e5f-8a9b-00000000000c\" state=\"cancelled\" command=\"sleep 10\">\nCommand cancelled because the server restarted\n</shell>"
    );
    let notice = pending
        .iter()
        .find(|entry| entry.item.dedup_key == report.resumed[0].notice_message_id.to_string())
        .expect("restart notice");
    assert!(notice.item.wake);
    assert_eq!(
        notice.item.content[0].text_content().expect("text"),
        "The server restarted while you were working. Continue from where you left off without repeating completed work."
    );
    // Step checkpoint closes each responded tool phase once.
    let checkpoints = storage.checkpoints(&thread).expect("checkpoints");
    assert_eq!(
        checkpoints
            .iter()
            .filter(|checkpoint| checkpoint.turn_id == turn_id(1))
            .count(),
        1
    );
    assert_eq!(
        checkpoints
            .iter()
            .filter(|checkpoint| checkpoint.turn_id == turn_id(3))
            .count(),
        1
    );

    // Second recovery is idempotent: no duplicate notifications or resumes.
    let seq_before = storage.last_seq().expect("seq");
    let report2 = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1501),
            },
            &mut ids,
        )
        .expect("recover again");
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    assert!(report2.events.is_empty());
    assert!(report2.resumed.is_empty());
    let _ = thread;
}

#[test]
fn restart_matrix_background_subagent_cancels_child_without_resume_and_notifies_parent() {
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    let child = Thread::from_parts(
        thread_id(2),
        bot_id(1),
        Some("child".to_owned()),
        Some(thread.clone()),
        128,
        ThreadStatus::Active,
        ts(102),
    );
    storage.create_thread(&child).expect("child");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_subagent", json!({"description":"bg"}))],
    );
    start_job(
        &storage,
        call_id(10),
        "fake_subagent",
        JobType::Subagent,
        true,
        Some(50),
        Some(child.id().clone()),
    );
    // Child has a delivered trigger and an open model request that must be
    // closed but not resumed.
    storage
        .enqueue_inbox(
            child.id(),
            InboxItem::new(
                message_id(90),
                InboxItemType::User,
                DeliveryMode::Steer,
                true,
                MessageSource::Client {
                    client_id: "cli".to_owned(),
                },
                vec![ContentBlock::text(
                    "child work",
                    Provenance::Client {
                        client_id: "cli".to_owned(),
                    },
                )],
                "child-dedup",
                None,
                ts(390),
            ),
        )
        .expect("child enqueue");
    storage
        .deliver_inbox(child.id(), &message_id(90), ts(391))
        .expect("child deliver");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: child.id().clone(),
            turn_id: turn_id(2),
            trigger_message_id: message_id(90),
            reply_message_id: message_id(3),
            message_ids: vec![message_id(90)],
            created_at: ts(400),
        })
        .expect("child request");
    let mut ids = DeterministicIdGenerator::new(30_000);
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1600),
            },
            &mut ids,
        )
        .expect("recover");
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].thread_id, thread);
    assert!(
        report
            .resumed
            .iter()
            .all(|resume| resume.thread_id != *child.id()),
        "subagent child must not resume"
    );
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, JobStatus::Cancelled);
    let pending = storage.inbox_pending(&thread).expect("pending");
    let notice = pending
        .iter()
        .find(|entry| entry.item.id == message_id(50))
        .expect("subagent cancel notification");
    assert!(!notice.item.wake);
    let restart_notice = pending
        .iter()
        .find(|entry| entry.item.id == report.resumed[0].notice_message_id)
        .expect("parent restart notice");
    assert!(restart_notice.item.wake);
    let text = notice.item.content[0].text_content().expect("text");
    assert!(text.contains("<subagent "));
    assert!(text.contains("state=\"cancelled\""));
    assert!(text.contains("Subagent cancelled"));
    assert_eq!(
        storage
            .get_thread(child.id())
            .expect("child")
            .expect("exists")
            .status(),
        ThreadStatus::Active
    );
}

#[test]
fn restart_matrix_terminal_job_missing_and_present_notifications_are_idempotent() {
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_shell", json!({"command":"done"}))],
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
    // Construct "job.completed persisted but notification not enqueued" (matrix f).
    storage
        .append_event(agos_storage::NewEvent::new(
            EventKind::JobCompleted,
            bot_id(1),
            Some(thread.clone()),
            json!({
                "job_id": call_id(10).to_string(),
                "status": "completed",
                "result": {"status":"completed","output":"done"},
                "output": "done",
                "error": null
            }),
            ts(1700),
        ))
        .expect("raw job.completed");
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(job.notification_state, NotificationState::Pending);
    let mut ids = DeterministicIdGenerator::new(40_000);
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1701),
            },
            &mut ids,
        )
        .expect("recover");
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].thread_id, thread);
    let pending = storage.inbox_pending(&thread).expect("pending");
    assert_eq!(pending.len(), 2);
    assert!(pending.iter().any(|entry| entry.item.id == message_id(50)));
    assert!(
        pending
            .iter()
            .any(|entry| entry.item.id == report.resumed[0].notice_message_id)
    );
    assert_eq!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists")
            .notification_state,
        NotificationState::Admitted
    );
    // Repeating recovery keeps exactly one pending item and no new event.
    let seq_before = storage.last_seq().expect("seq");
    storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1702),
            },
            &mut ids,
        )
        .expect("recover 2");
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    assert_eq!(storage.inbox_pending(&thread).expect("pending").len(), 2);
}

#[test]
fn restart_resume_budget_exhaustion_writes_resume_exhausted_once() {
    let (storage, _bot, thread) = setup();
    // Thread 1 delivers an input and has an open continuation turn whose
    // model.requested message_ids is empty (so the delivered trigger is not
    // referenced by message_ids) with 10 prior resume attempts.
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    for attempt in 1..=10u32 {
        storage
            .record_turn_resumed(
                &thread,
                &message_id(1),
                attempt,
                ts(1800 + u64::from(attempt)),
            )
            .expect("turn.resumed");
    }
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.clone(),
            turn_id: turn_id(1),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(2),
            message_ids: Vec::new(),
            created_at: ts(1811),
        })
        .expect("request");
    // An independent top-level Thread must still resume normally.
    let other_thread = Thread::from_parts(
        thread_id(2),
        bot_id(1),
        Some("other".to_owned()),
        None,
        128,
        ThreadStatus::Active,
        ts(102),
    );
    storage.create_thread(&other_thread).expect("other thread");
    storage
        .enqueue_inbox(other_thread.id(), user_item(90, "other work"))
        .expect("other enqueue");
    storage
        .deliver_inbox(other_thread.id(), &message_id(90), ts(301))
        .expect("other deliver");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_id(2),
            turn_id: turn_id(10),
            trigger_message_id: message_id(90),
            reply_message_id: message_id(91),
            message_ids: Vec::new(),
            created_at: ts(1812),
        })
        .expect("other request");

    let mut ids = DeterministicIdGenerator::new(50_000);
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1813),
            },
            &mut ids,
        )
        .expect("recover");
    assert_eq!(report.exhausted.len(), 1);
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].thread_id, thread_id(2));
    assert_eq!(report.resumed[0].trigger_message_id, message_id(90));
    assert_eq!(report.resumed[0].attempt, 1);
    let exhausted = &report.exhausted[0];
    assert_eq!(exhausted.thread_id, thread);
    assert_eq!(exhausted.trigger_message_id, message_id(1));
    assert_eq!(exhausted.event.kind, EventKind::ModelFailed);
    assert_eq!(
        exhausted.event.payload["error"]["agos_code"],
        "resume_exhausted"
    );
    assert_eq!(exhausted.event.payload["error"]["retryable"], false);
    assert_eq!(
        exhausted.event.payload["error"]["message"],
        "Execution was interrupted repeatedly and will not be resumed automatically."
    );
    // Exhausted thread has no restart notice; other thread has its notice.
    assert!(
        storage
            .inbox_pending(&thread)
            .expect("pending t1")
            .is_empty()
    );
    let pending_other = storage.inbox_pending(&thread_id(2)).expect("pending t2");
    assert_eq!(pending_other.len(), 1);
    assert_eq!(
        pending_other[0].item.id,
        report.resumed[0].notice_message_id
    );
    assert!(pending_other[0].item.wake);
    let resume_exhausted_count = |storage: &Storage| {
        storage
            .read_events(&EventQuery {
                thread_id: Some(thread.clone()),
                ..EventQuery::default()
            })
            .expect("events")
            .into_iter()
            .filter(|event| {
                event.kind == EventKind::ModelFailed
                    && event.payload["error"]["agos_code"] == "resume_exhausted"
            })
            .count()
    };
    assert_eq!(resume_exhausted_count(&storage), 1);
    let history_before = storage.thread_history(&thread).expect("history");
    assert_eq!(history_before.len(), 1);

    // Rebuild and simulate repeated restarts: no repeated resume_exhausted,
    // no new events, no model request, and no duplicate notice for other thread.
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        storage
            .turn_resume_count(&thread, &message_id(1))
            .expect("resume count"),
        10
    );
    assert_eq!(
        storage
            .turn_resume_count(&thread_id(2), &message_id(90))
            .expect("other resume count"),
        1
    );
    let seq_before = storage.last_seq().expect("seq");
    for round in 0..3 {
        let report = storage
            .recover_after_restart(
                RestartRecoveryRequest {
                    max_restart_resume_attempts: 10,
                    created_at: ts(1814 + round),
                },
                &mut ids,
            )
            .expect("recover repeat");
        assert!(report.events.is_empty(), "round {round} appended events");
        assert!(report.resumed.is_empty());
        assert!(report.exhausted.is_empty());
        assert_eq!(storage.last_seq().expect("seq"), seq_before);
    }
    assert_eq!(resume_exhausted_count(&storage), 1);
    assert_eq!(
        storage.thread_history(&thread).expect("history after"),
        history_before
    );
    assert_eq!(storage.inbox_pending(&thread).expect("pending t1").len(), 0);
    assert_eq!(
        storage
            .inbox_pending(&thread_id(2))
            .expect("pending t2")
            .len(),
        1
    );
    // Interrupting the exhausted thread is an idempotent no-op (terminal
    // resume_exhausted and delivered trigger are both settled).
    let interrupted = storage
        .interrupt_thread(&thread, ts(1820), &mut ids)
        .expect("interrupt exhausted");
    assert!(!interrupted.interrupted);
    assert!(interrupted.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
}

#[test]
fn restart_delivered_input_resumes_once_and_tracks_restart_notice_attempts() {
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "delivered before request"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    let mut ids = DeterministicIdGenerator::new(60_000);
    let first = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1900),
            },
            &mut ids,
        )
        .expect("recover first");
    assert_eq!(first.resumed.len(), 1);
    assert_eq!(first.resumed[0].attempt, 1);
    assert_eq!(first.resumed[0].trigger_message_id, message_id(1));
    let first_notice = first.resumed[0].notice_message_id.clone();
    assert_eq!(
        first
            .events
            .iter()
            .map(|event| event.kind)
            .collect::<Vec<_>>(),
        vec![EventKind::TurnResumed, EventKind::InboxEnqueued]
    );
    assert_eq!(storage.inbox_pending(&thread).expect("pending").len(), 1);
    assert_eq!(
        storage.inbox_pending(&thread).expect("pending")[0].item.id,
        first_notice
    );

    // Repeated recovery while the restart notice is still pending must not
    // duplicate turn.resumed or the notice, even after rebuild.
    let seq_before = storage.last_seq().expect("seq");
    storage.rebuild_projections().expect("rebuild");
    let repeat = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1901),
            },
            &mut ids,
        )
        .expect("recover repeat");
    assert!(repeat.events.is_empty());
    assert!(repeat.resumed.is_empty());
    assert!(repeat.exhausted.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    assert_eq!(storage.inbox_pending(&thread).expect("pending").len(), 1);

    // Delivering the notice and crashing before model.requested continues the
    // same original trigger cycle with attempt 2 (not a fresh cycle).
    storage
        .deliver_inbox(&thread, &first_notice, ts(1902))
        .expect("deliver notice");
    let second = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1903),
            },
            &mut ids,
        )
        .expect("recover second");
    assert_eq!(second.resumed.len(), 1);
    assert_eq!(second.resumed[0].attempt, 2);
    assert_eq!(second.resumed[0].trigger_message_id, message_id(1));
    let second_notice = second.resumed[0].notice_message_id.clone();
    assert_ne!(second_notice, first_notice);
    assert_eq!(storage.inbox_pending(&thread).expect("pending").len(), 1);
    assert_eq!(
        storage.inbox_pending(&thread).expect("pending")[0].item.id,
        second_notice
    );
    assert_eq!(
        storage
            .turn_resume_count(&thread, &message_id(1))
            .expect("count"),
        2
    );
    let history = storage.thread_history(&thread).expect("history");
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].id(), &message_id(1));
    assert_eq!(history[1].id(), &first_notice);
    // Pending waking work is the new notice, and no duplicate old notice exists.
    let waking = storage.pending_waking_inbox(&thread).expect("waking");
    assert_eq!(waking.len(), 1);
    assert_eq!(waking[0].item.id, second_notice);
}

trait TestExt {
    fn get_tool_calls_unterminal_for_test(
        &self,
        thread: &ThreadId,
    ) -> Vec<agos_storage::ToolCallRecord>;
}
impl TestExt for Storage {
    fn get_tool_calls_unterminal_for_test(
        &self,
        thread: &ThreadId,
    ) -> Vec<agos_storage::ToolCallRecord> {
        self.unterminal_tool_calls(thread).expect("unterminal")
    }
}

#[test]
fn wait_target_rejects_wrong_thread_and_delivery_change_conflict() {
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_shell", json!({"command":"x"}))],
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
    assert!(storage.wait_target(&thread, &call_id(10)).is_ok());
    let other = Thread::from_parts(
        thread_id(2),
        bot_id(1),
        None,
        None,
        128,
        ThreadStatus::Active,
        ts(102),
    );
    storage.create_thread(&other).expect("other");
    assert!(storage.wait_target(other.id(), &call_id(10)).is_err());
    // Claim token usage to keep imports deterministic.
    let _ = (
        CompleteToolCall {
            call_id: call_id(1),
            status: ToolCompletionStatus::Ok,
            result: None,
            error: None,
            duration_ms: 0,
            result_message: Message::new(
                message_id(99),
                thread.clone(),
                MessageSource::Model,
                Vec::new(),
                false,
                "x",
                ts(1),
            ),
            checkpoint: None,
            created_at: ts(1),
        },
        ModelFailedRecord {
            thread_id: thread.clone(),
            turn_id: turn_id(9),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(99),
            error: ErrorInfo::non_retryable("x", "y"),
            created_at: ts(1),
        },
        EventQuery::default(),
    );
}

#[test]
fn concurrent_wait_consume_records_sorted_call_ids_and_checkpoint() {
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_shell", json!({"command":"x"}))],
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
        .complete_job(JobCompletionRequest {
            job_id: call_id(10),
            status: JobStatus::Completed,
            result: Some(json!({"status":"completed","output":"ok"})),
            output: Some("ok".to_owned()),
            error: None,
            timeout: None,
            notification_suppressed_by_wait: false,
            wait_completions: Vec::new(),
            checkpoints: Vec::new(),
            created_at: ts(1000),
        })
        .expect("complete");
    // Two concurrent wait calls in the same model step.
    start_turn_with_tools(
        &storage,
        2,
        3,
        1,
        &[
            (21, "wait", json!({"job_id": call_id(10).to_string()})),
            (22, "wait", json!({"job_id": call_id(10).to_string()})),
        ],
    );
    let outcome = storage
        .consume_wait_result(agos_storage::ConsumeWaitResultRequest {
            thread_id: thread.clone(),
            job_id: call_id(10),
            wait_completions: vec![
                WaitToolCompletion {
                    call_id: call_id(22),
                    status: ToolCompletionStatus::Ok,
                    result: Some(json!({"output":"ok"})),
                    error: None,
                    duration_ms: 1,
                    result_message: result_message(40, &call_id(22), "wait", "ok", false),
                },
                WaitToolCompletion {
                    call_id: call_id(21),
                    status: ToolCompletionStatus::Ok,
                    result: Some(json!({"output":"ok"})),
                    error: None,
                    duration_ms: 1,
                    result_message: result_message(41, &call_id(21), "wait", "ok", false),
                },
            ],
            checkpoints: vec![agos_storage::StepCheckpointInput {
                turn_id: turn_id(2),
                reply_message_id: message_id(3),
                consumed_message_ids: Vec::new(),
            }],
            created_at: ts(1001),
        })
        .expect("consume concurrent waits");
    let wait_consumed = outcome.wait_consumed_event.expect("wait_consumed");
    assert_eq!(
        wait_consumed.payload["wait_call_ids"],
        json!([call_id(21).to_string(), call_id(22).to_string()])
    );
    assert_eq!(wait_consumed.payload["job_id"], call_id(10).to_string());
    assert!(outcome.notification_cancelled_event.is_some());
    assert_eq!(outcome.wait_tool_events.len(), 2);
    assert_eq!(outcome.checkpoints.len(), 1);
    assert!(storage.inbox_pending(&thread).expect("pending").is_empty());
    // Rebuild preserves wait_consumed uniqueness and notification state.
    storage.rebuild_projections().expect("rebuild");
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(job.notification_state, NotificationState::ConsumedByWait);
    assert_eq!(
        storage
            .background_jobs(&BackgroundJobQuery {
                thread_id: Some(thread.clone()),
                notification_state: Some(NotificationState::ConsumedByWait),
                ..Default::default()
            })
            .expect("query")
            .len(),
        1
    );
}

#[test]
fn tool_result_message_strict_shape_validation_rolls_back_atomically() {
    // INV-TOOL-1 + INV-PERSIST-1/2: tool result messages must follow the
    // canonical tool result shape and bind to the call ledger atomically.
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_echo", json!({"text":"hi"}))],
    );
    let seq_before = storage.last_seq().expect("seq");
    let valid_block = ContentBlock::tool_result(
        call_id(10),
        "hi",
        false,
        Provenance::Tool {
            name: "fake_echo".to_owned(),
        },
    );
    let make_message = |id: u16,
                        source: MessageSource,
                        content: Vec<ContentBlock>,
                        wake: bool,
                        dedup_key: &str| {
        Message::new(
            message_id(id),
            thread.clone(),
            source,
            content,
            wake,
            dedup_key,
            ts(800 + u64::from(id)),
        )
    };
    let bad_messages = vec![
        // Wrong source.
        make_message(
            21,
            MessageSource::Model,
            vec![valid_block.clone()],
            false,
            call_id(10).as_str(),
        ),
        // Provenance tool name mismatches source tool name.
        make_message(
            22,
            MessageSource::Tool {
                name: "fake_echo".to_owned(),
            },
            vec![ContentBlock::tool_result(
                call_id(10),
                "hi",
                false,
                Provenance::Tool {
                    name: "other_tool".to_owned(),
                },
            )],
            false,
            call_id(10).as_str(),
        ),
        // Source/provenance agree but mismatch the ledger tool_name.
        make_message(
            23,
            MessageSource::Tool {
                name: "other_tool".to_owned(),
            },
            vec![ContentBlock::tool_result(
                call_id(10),
                "hi",
                false,
                Provenance::Tool {
                    name: "other_tool".to_owned(),
                },
            )],
            false,
            call_id(10).as_str(),
        ),
        // wake must be false.
        make_message(
            24,
            MessageSource::Tool {
                name: "fake_echo".to_owned(),
            },
            vec![valid_block.clone()],
            true,
            call_id(10).as_str(),
        ),
        // dedup_key must equal call_id.
        make_message(
            25,
            MessageSource::Tool {
                name: "fake_echo".to_owned(),
            },
            vec![valid_block.clone()],
            false,
            "wrong-dedup",
        ),
        // Exactly one ToolResult block.
        make_message(
            26,
            MessageSource::Tool {
                name: "fake_echo".to_owned(),
            },
            vec![
                valid_block.clone(),
                ContentBlock::text(
                    "extra",
                    Provenance::Tool {
                        name: "fake_echo".to_owned(),
                    },
                ),
            ],
            false,
            call_id(10).as_str(),
        ),
        // Tool result is_error must match completed ok status.
        make_message(
            27,
            MessageSource::Tool {
                name: "fake_echo".to_owned(),
            },
            vec![ContentBlock::tool_result(
                call_id(10),
                "hi",
                true,
                Provenance::Tool {
                    name: "fake_echo".to_owned(),
                },
            )],
            false,
            call_id(10).as_str(),
        ),
    ];
    for message in bad_messages {
        let result = storage.complete_tool_call(CompleteToolCall {
            call_id: call_id(10),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"output":"hi"})),
            error: None,
            duration_ms: 1,
            result_message: message,
            checkpoint: None,
            created_at: ts(850),
        });
        assert!(matches!(result, Err(StorageError::InvalidEvent(_))));
        assert_eq!(storage.last_seq().expect("seq"), seq_before);
        assert_eq!(
            storage
                .get_tool_call(&call_id(10))
                .expect("call")
                .expect("exists")
                .status,
            agos_domain::ToolCallStatus::Started
        );
    }
    // Raw message.appended with canonical tool result shape but unknown call_id
    // is rejected by projection as well.
    let unknown_call_message = Message::new(
        message_id(28),
        thread.clone(),
        MessageSource::Tool {
            name: "fake_echo".to_owned(),
        },
        vec![ContentBlock::tool_result(
            call_id(99),
            "hi",
            false,
            Provenance::Tool {
                name: "fake_echo".to_owned(),
            },
        )],
        false,
        call_id(99).as_str(),
        ts(851),
    );
    assert!(matches!(
        storage.append_message(&unknown_call_message),
        Err(StorageError::InvalidEvent(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // Valid canonical shape succeeds and a duplicate terminal is rejected.
    let valid = make_message(
        29,
        MessageSource::Tool {
            name: "fake_echo".to_owned(),
        },
        vec![valid_block],
        false,
        call_id(10).as_str(),
    );
    storage
        .complete_tool_call(CompleteToolCall {
            call_id: call_id(10),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"output":"hi"})),
            error: None,
            duration_ms: 1,
            result_message: valid.clone(),
            checkpoint: None,
            created_at: ts(852),
        })
        .expect("valid completion");
    let seq_done = storage.last_seq().expect("seq");
    assert!(matches!(
        storage.complete_tool_call(CompleteToolCall {
            call_id: call_id(10),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"output":"again"})),
            error: None,
            duration_ms: 1,
            result_message: make_message(
                30,
                MessageSource::Tool {
                    name: "fake_echo".to_owned(),
                },
                vec![ContentBlock::tool_result(
                    call_id(10),
                    "again",
                    false,
                    Provenance::Tool {
                        name: "fake_echo".to_owned(),
                    },
                )],
                false,
                call_id(10).as_str(),
            ),
            checkpoint: None,
            created_at: ts(853),
        }),
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_done);
}

#[test]
fn restart_notice_after_resume_exhausted_never_repeats_or_revives_trigger() {
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    let mut ids = DeterministicIdGenerator::new(170_000);
    let first = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 1,
                created_at: ts(2000),
            },
            &mut ids,
        )
        .expect("first recover");
    assert_eq!(first.resumed.len(), 1);
    assert_eq!(first.resumed[0].attempt, 1);
    let notice_id = first.resumed[0].notice_message_id.clone();
    storage
        .deliver_inbox(&thread, &notice_id, ts(2001))
        .expect("deliver restart notice");
    // Second recovery exceeds max attempts and writes resume_exhausted once.
    let exhausted_report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 1,
                created_at: ts(2002),
            },
            &mut ids,
        )
        .expect("exhausted recover");
    assert!(exhausted_report.resumed.is_empty());
    assert_eq!(exhausted_report.exhausted.len(), 1);
    assert_eq!(
        exhausted_report.exhausted[0].trigger_message_id,
        message_id(1)
    );
    let exhausted_event_seq = exhausted_report.exhausted[0].event.seq;
    let resume_exhausted_count = |storage: &Storage| {
        storage
            .read_events(&EventQuery {
                thread_id: Some(thread.clone()),
                ..EventQuery::default()
            })
            .expect("events")
            .into_iter()
            .filter(|event| {
                event.kind == EventKind::ModelFailed
                    && event.payload["error"]["agos_code"] == "resume_exhausted"
            })
            .count()
    };
    let requested_count = |storage: &Storage| {
        storage
            .read_events(&EventQuery {
                thread_id: Some(thread.clone()),
                ..EventQuery::default()
            })
            .expect("events")
            .into_iter()
            .filter(|event| event.kind == EventKind::ModelRequested)
            .count()
    };
    assert_eq!(resume_exhausted_count(&storage), 1);
    assert_eq!(requested_count(&storage), 0);
    assert!(!storage.thread_has_active_work(&thread).expect("active"));
    let seq_before = storage.last_seq().expect("seq");
    let history_before = storage.thread_history(&thread).expect("history");

    storage.rebuild_projections().expect("rebuild");
    for round in 0..3 {
        let report = storage
            .recover_after_restart(
                RestartRecoveryRequest {
                    max_restart_resume_attempts: 1,
                    created_at: ts(2003 + round),
                },
                &mut ids,
            )
            .expect("repeat recover");
        assert!(report.events.is_empty(), "round {round}");
        assert!(report.resumed.is_empty());
        assert!(report.exhausted.is_empty());
        assert_eq!(storage.last_seq().expect("seq"), seq_before);
    }
    assert_eq!(resume_exhausted_count(&storage), 1);
    assert_eq!(requested_count(&storage), 0);
    assert_eq!(
        storage.thread_history(&thread).expect("history"),
        history_before
    );
    assert!(
        !storage
            .thread_has_active_work(&thread)
            .expect("active after")
    );
    assert!(storage.inbox_pending(&thread).expect("pending").is_empty());
    let interrupted = storage
        .interrupt_thread(&thread, ts(2010), &mut ids)
        .expect("interrupt");
    assert!(!interrupted.interrupted);
    assert!(interrupted.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    let _ = exhausted_event_seq;
}

#[test]
fn restart_notice_skips_completed_or_terminal_continuations_with_empty_lists() {
    let (storage, _bot, thread) = setup();
    // Thread 1: continuation completes with empty message_ids and consumed lists.
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    let mut ids = DeterministicIdGenerator::new(180_000);
    let first = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(2100),
            },
            &mut ids,
        )
        .expect("recover 1");
    assert_eq!(first.resumed.len(), 1);
    let notice_id = first.resumed[0].notice_message_id.clone();
    storage
        .deliver_inbox(&thread, &notice_id, ts(2101))
        .expect("deliver notice");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.clone(),
            turn_id: turn_id(10),
            trigger_message_id: message_id(1),
            reply_message_id: message_id(10),
            message_ids: Vec::new(),
            created_at: ts(2102),
        })
        .expect("continuation request");
    let reply = Message::new(
        message_id(10),
        thread.clone(),
        MessageSource::Model,
        vec![ContentBlock::text(
            "done",
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "script".to_owned(),
            },
        )],
        false,
        "reply-10",
        ts(2103),
    );
    storage
        .commit_model_response(ModelResponseCommit {
            thread_id: thread.clone(),
            turn_id: turn_id(10),
            reply: reply.clone(),
            finish_reason: FinishReason::Stop,
            usage: None,
            tool_calls: Vec::new(),
            consumed_message_ids: Vec::new(),
            created_at: ts(2104),
        })
        .expect("continuation complete");
    assert!(!storage.thread_has_active_work(&thread).expect("active"));
    let seq_before = storage.last_seq().expect("seq");
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(2105),
            },
            &mut ids,
        )
        .expect("recover completed");
    assert!(report.events.is_empty());
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    storage.rebuild_projections().expect("rebuild");
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(2106),
            },
            &mut ids,
        )
        .expect("recover completed after rebuild");
    assert!(report.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    assert_eq!(
        storage.thread_history(&thread).expect("history"),
        vec![
            storage.get_message(&message_id(1)).expect("m").expect("m1"),
            storage
                .get_message(&notice_id)
                .expect("notice")
                .expect("exists"),
            reply
        ]
    );

    // Thread 2: continuation terminates with a non-retryable failure.
    let thread_two_id = thread_id(2);
    let thread_two = Thread::from_parts(
        thread_two_id.clone(),
        bot_id(1),
        Some("second".to_owned()),
        None,
        128,
        ThreadStatus::Active,
        ts(102),
    );
    storage.create_thread(&thread_two).expect("thread two");
    storage
        .enqueue_inbox(&thread_two_id, user_item(90, "go two"))
        .expect("enqueue two");
    storage
        .deliver_inbox(&thread_two_id, &message_id(90), ts(301))
        .expect("deliver two");
    let second = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(2110),
            },
            &mut ids,
        )
        .expect("recover two");
    assert_eq!(second.resumed.len(), 1);
    assert_eq!(second.resumed[0].thread_id, thread_two.id().clone());
    assert_eq!(second.resumed[0].trigger_message_id, message_id(90));
    let notice_two = second.resumed[0].notice_message_id.clone();
    storage
        .deliver_inbox(&thread_two_id, &notice_two, ts(2111))
        .expect("deliver notice two");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread_two_id.clone(),
            turn_id: turn_id(20),
            trigger_message_id: message_id(90),
            reply_message_id: message_id(91),
            message_ids: Vec::new(),
            created_at: ts(2112),
        })
        .expect("request two");
    storage
        .record_model_failed(agos_storage::ModelFailedRecord {
            thread_id: thread_two_id.clone(),
            turn_id: turn_id(20),
            trigger_message_id: message_id(90),
            reply_message_id: message_id(91),
            error: ErrorInfo::non_retryable("model_unavailable", "down"),
            created_at: ts(2113),
        })
        .expect("fail two");
    assert!(
        !storage
            .thread_has_active_work(&thread_two_id)
            .expect("active two")
    );
    let seq_before_two = storage.last_seq().expect("seq two");
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(2114),
            },
            &mut ids,
        )
        .expect("recover terminal two");
    assert!(report.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq two"), seq_before_two);
    // Thread 1 remains settled as well.
    assert!(!storage.thread_has_active_work(&thread).expect("active one"));
}

#[test]
fn restart_notice_attempt_cap_exhausts_once_and_keeps_other_threads_unaffected() {
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "cap"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    let mut ids = DeterministicIdGenerator::new(190_000);
    let mut attempts = Vec::new();
    for expected_attempt in 1..=2u32 {
        let report = storage
            .recover_after_restart(
                RestartRecoveryRequest {
                    max_restart_resume_attempts: 2,
                    created_at: ts(2200 + u64::from(expected_attempt)),
                },
                &mut ids,
            )
            .expect("recover attempt");
        assert_eq!(report.resumed.len(), 1);
        assert_eq!(report.resumed[0].attempt, expected_attempt);
        assert_eq!(report.resumed[0].trigger_message_id, message_id(1));
        attempts.push(report.resumed[0].attempt);
        let notice = report.resumed[0].notice_message_id.clone();
        storage
            .deliver_inbox(&thread, &notice, ts(2210 + u64::from(expected_attempt)))
            .expect("deliver notice");
    }
    assert_eq!(attempts, vec![1, 2]);
    let exhausted_report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 2,
                created_at: ts(2220),
            },
            &mut ids,
        )
        .expect("exhausted");
    assert!(exhausted_report.resumed.is_empty());
    assert_eq!(exhausted_report.exhausted.len(), 1);
    assert_eq!(
        exhausted_report.exhausted[0].trigger_message_id,
        message_id(1)
    );
    let seq_before = storage.last_seq().expect("seq");
    storage.rebuild_projections().expect("rebuild");
    for round in 0..3 {
        let report = storage
            .recover_after_restart(
                RestartRecoveryRequest {
                    max_restart_resume_attempts: 2,
                    created_at: ts(2221 + round),
                },
                &mut ids,
            )
            .expect("repeat after exhausted");
        assert!(report.events.is_empty());
    }
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    let exhausted_count = storage
        .read_events(&EventQuery {
            thread_id: Some(thread.clone()),
            ..EventQuery::default()
        })
        .expect("events")
        .into_iter()
        .filter(|event| {
            event.kind == EventKind::ModelFailed
                && event.payload["error"]["agos_code"] == "resume_exhausted"
        })
        .count();
    assert_eq!(exhausted_count, 1);
    assert!(!storage.thread_has_active_work(&thread).expect("active"));
}

#[test]
fn complete_job_with_origin_tool_commits_atomically_and_rebuilds() {
    // INV-PERSIST-1/2/4, INV-TOOL-1: foreground Job completion, origin tool
    // completion, result message, and final Step checkpoint commit atomically.
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_shell", json!({"command":"block"}))],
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
    let seq_before = storage.last_seq().expect("seq");
    let mismatched_origin = storage.complete_job_with_origin_tool(JobCompletionWithOriginRequest {
        job_id: call_id(10),
        status: JobStatus::Completed,
        result: Some(json!({"status":"completed","output":"done","truncated":false,"exit":0})),
        output: Some("done".to_owned()),
        error: None,
        timeout: None,
        origin: OriginToolCompletion {
            call_id: call_id(11),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"status":"completed","output":"done"})),
            error: None,
            duration_ms: 5,
            result_message: result_message(30, &call_id(11), "fake_shell", "done", false),
        },
        checkpoint: None,
        notification_suppressed_by_wait: false,
        created_at: ts(999),
    });
    assert!(matches!(
        mismatched_origin,
        Err(StorageError::InvalidArgument(_))
    ));
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    let invalid = storage.complete_job_with_origin_tool(JobCompletionWithOriginRequest {
        job_id: call_id(10),
        status: JobStatus::Completed,
        result: Some(json!({"status":"completed","output":"done","truncated":false,"exit":0})),
        output: Some("done".to_owned()),
        error: None,
        timeout: None,
        origin: OriginToolCompletion {
            call_id: call_id(10),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"status":"completed","output":"done"})),
            error: None,
            duration_ms: 5,
            // Wrong call id fails result-message validation after job.completed
            // was appended inside the transaction, proving rollback.
            result_message: result_message(30, &call_id(99), "fake_shell", "done", false),
        },
        checkpoint: Some(StepCheckpointInput {
            turn_id: turn_id(1),
            reply_message_id: message_id(2),
            consumed_message_ids: Vec::new(),
        }),
        notification_suppressed_by_wait: false,
        created_at: ts(1000),
    });
    assert!(invalid.is_err());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    assert_eq!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists")
            .status,
        JobStatus::Running
    );
    assert_eq!(
        storage
            .get_tool_call(&call_id(10))
            .expect("call")
            .expect("exists")
            .status,
        agos_domain::ToolCallStatus::Started
    );

    let outcome = storage
        .complete_job_with_origin_tool(JobCompletionWithOriginRequest {
            job_id: call_id(10),
            status: JobStatus::Completed,
            result: Some(json!({"status":"completed","output":"done","truncated":false,"exit":0})),
            output: Some("done".to_owned()),
            error: None,
            timeout: None,
            origin: OriginToolCompletion {
                call_id: call_id(10),
                status: ToolCompletionStatus::Ok,
                result: Some(json!({"status":"completed","output":"done"})),
                error: None,
                duration_ms: 7,
                result_message: result_message(31, &call_id(10), "fake_shell", "done", false),
            },
            checkpoint: Some(StepCheckpointInput {
                turn_id: turn_id(1),
                reply_message_id: message_id(2),
                consumed_message_ids: Vec::new(),
            }),
            notification_suppressed_by_wait: false,
            created_at: ts(1001),
        })
        .expect("complete atomically");
    assert_eq!(outcome.job_completed.kind, EventKind::JobCompleted);
    assert!(outcome.notification_event.is_none());
    assert_eq!(outcome.wait_tool_events.len(), 1);
    assert_eq!(
        outcome.wait_tool_events[0].terminal_event.kind,
        EventKind::ToolCallCompleted
    );
    assert_eq!(outcome.checkpoints.len(), 1);
    assert_eq!(outcome.checkpoints[0].kind, EventKind::StepCheckpointed);
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(job.output().expect("output"), Some("done".to_owned()));
    assert_eq!(
        job.result().expect("result"),
        Some(json!({"status":"completed","output":"done","truncated":false,"exit":0}))
    );
    let call = storage
        .get_tool_call(&call_id(10))
        .expect("call")
        .expect("exists");
    assert_eq!(call.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        call.result().expect("result"),
        Some(json!({"status":"completed","output":"done"}))
    );
    let checkpoints = storage.checkpoints(&thread).expect("checkpoints");
    assert_eq!(
        checkpoints
            .iter()
            .filter(|checkpoint| checkpoint.turn_id == turn_id(1))
            .count(),
        1
    );
    let appended: Vec<EventKind> = storage
        .read_events(&EventQuery {
            thread_id: Some(thread.clone()),
            ..EventQuery::default()
        })
        .expect("events")
        .into_iter()
        .filter(|event| event.seq > seq_before)
        .map(|event| event.kind)
        .collect();
    assert_eq!(
        appended,
        vec![
            EventKind::JobCompleted,
            EventKind::ToolCallCompleted,
            EventKind::MessageAppended,
            EventKind::StepCheckpointed
        ]
    );
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists"),
        job
    );
    assert_eq!(
        storage
            .get_tool_call(&call_id(10))
            .expect("call")
            .expect("exists"),
        call
    );
}

#[test]
fn start_background_job_with_completion_commits_atomically_and_rebuilds() {
    // INV-PERSIST-1/2/4, INV-TOOL-1: background=true start commits job.started,
    // running tool completion, result message, and checkpoint in one transaction.
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(
            10,
            "fake_shell",
            json!({"command":"sleep","background":true}),
        )],
    );
    let request = || BackgroundJobStartWithCompletionRequest {
        job: JobStartRecord {
            thread_id: thread.clone(),
            job_id: call_id(10),
            call_id: call_id(10),
            turn_id: turn_id(1),
            reply_message_id: message_id(2),
            tool_name: "fake_shell".to_owned(),
            job_type: JobType::Shell,
            description: None,
            input: json!({"command":"sleep","background":true}),
            background: true,
            notification_id: Some(message_id(50)),
            child_thread_id: None,
            created_at: ts(900),
        },
        completion: CompleteToolCall {
            call_id: call_id(10),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"status":"running","output":"background"})),
            error: None,
            duration_ms: 0,
            result_message: result_message(30, &call_id(10), "fake_shell", "background", false),
            checkpoint: Some(StepCheckpointInput {
                turn_id: turn_id(1),
                reply_message_id: message_id(2),
                consumed_message_ids: Vec::new(),
            }),
            created_at: ts(900),
        },
    };
    let seq_before = storage.last_seq().expect("seq");
    storage.inject_fault("start_background_job_with_completion");
    assert!(
        storage
            .start_background_job_with_completion(request())
            .is_err()
    );
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    assert!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .is_none()
    );
    assert_eq!(
        storage
            .get_tool_call(&call_id(10))
            .expect("call")
            .expect("exists")
            .status,
        agos_domain::ToolCallStatus::Started
    );

    let outcome = storage
        .start_background_job_with_completion(request())
        .expect("start atomically");
    assert_eq!(outcome.job_started.kind, EventKind::JobStarted);
    assert_eq!(
        outcome.tool_outcome.terminal_event.kind,
        EventKind::ToolCallCompleted
    );
    assert_eq!(
        outcome.tool_outcome.result_message_event.kind,
        EventKind::MessageAppended
    );
    assert_eq!(
        outcome
            .tool_outcome
            .checkpoint
            .as_ref()
            .map(|event| event.kind),
        Some(EventKind::StepCheckpointed)
    );
    let appended: Vec<EventKind> = storage
        .read_events(&EventQuery {
            thread_id: Some(thread.clone()),
            ..EventQuery::default()
        })
        .expect("events")
        .into_iter()
        .filter(|event| event.seq > seq_before)
        .map(|event| event.kind)
        .collect();
    assert_eq!(
        appended,
        vec![
            EventKind::JobStarted,
            EventKind::ToolCallCompleted,
            EventKind::MessageAppended,
            EventKind::StepCheckpointed
        ]
    );
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, JobStatus::Running);
    assert!(job.background);
    assert_eq!(job.notification_id, Some(message_id(50)));
    assert_eq!(job.notification_state, NotificationState::Pending);
    let call = storage
        .get_tool_call(&call_id(10))
        .expect("call")
        .expect("exists");
    assert_eq!(call.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        call.result().expect("result"),
        Some(json!({"status":"running","output":"background"}))
    );
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists"),
        job
    );
    assert_eq!(
        storage
            .get_tool_call(&call_id(10))
            .expect("call")
            .expect("exists"),
        call
    );
}

#[test]
fn background_conversion_with_checkpoint_rolls_back_and_commits_atomically() {
    // INV-PERSIST-1/2/4, INV-TOOL-1: thread.background conversion plus final
    // Step checkpoint commit atomically and roll back without partial events.
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_shell", json!({"command":"sleep"}))],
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
    let mut ids = DeterministicIdGenerator::new(9_100);
    let seq_before = storage.last_seq().expect("seq");
    assert!(
        storage
            .background_thread_jobs_with_checkpoint(
                &thread,
                ts(900),
                &mut ids,
                Some(StepCheckpointInput {
                    turn_id: turn_id(1),
                    reply_message_id: message_id(99),
                    consumed_message_ids: Vec::new(),
                }),
            )
            .is_err()
    );
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert!(!job.background);
    assert_eq!(job.status, JobStatus::Running);
    assert_eq!(
        storage
            .get_tool_call(&call_id(10))
            .expect("call")
            .expect("exists")
            .status,
        agos_domain::ToolCallStatus::Started
    );

    let outcome = storage
        .background_thread_jobs_with_checkpoint(
            &thread,
            ts(901),
            &mut ids,
            Some(StepCheckpointInput {
                turn_id: turn_id(1),
                reply_message_id: message_id(2),
                consumed_message_ids: Vec::new(),
            }),
        )
        .expect("background conversion");
    assert_eq!(outcome.backgrounded_job_ids, vec![call_id(10)]);
    let kinds: Vec<EventKind> = outcome.events.iter().map(|event| event.kind).collect();
    assert_eq!(
        kinds,
        vec![
            EventKind::JobBackgrounded,
            EventKind::ToolCallCompleted,
            EventKind::MessageAppended,
            EventKind::InboxEnqueued,
            EventKind::StepCheckpointed
        ]
    );
    assert!(
        storage
            .get_background_job(&call_id(10))
            .expect("job")
            .expect("exists")
            .background
    );
    assert_eq!(storage.checkpoints(&thread).expect("checkpoints").len(), 1);
    storage.rebuild_projections().expect("rebuild");
    assert_eq!(
        storage
            .checkpoints(&thread)
            .expect("checkpoints after")
            .len(),
        1
    );
}

#[test]
fn continuation_recovery_after_tool_checkpoint_is_idempotent_and_bounds_attempts() {
    // INV-PERSIST-3/4, INV-TOOL-1: a checkpointed tool phase resumes once on
    // restart, repeated recovery without new crash activity is idempotent, and
    // repeated resume crashes exhaust at max_restart_resume_attempts.
    let (storage, _bot, thread) = setup();
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_echo", json!({"text":"hi"}))],
    );
    storage
        .complete_tool_call(CompleteToolCall {
            call_id: call_id(10),
            status: ToolCompletionStatus::Ok,
            result: Some(json!({"output":"hi"})),
            error: None,
            duration_ms: 1,
            result_message: result_message(30, &call_id(10), "fake_echo", "hi", false),
            checkpoint: Some(StepCheckpointInput {
                turn_id: turn_id(1),
                reply_message_id: message_id(2),
                consumed_message_ids: Vec::new(),
            }),
            created_at: ts(900),
        })
        .expect("tool checkpoint");
    let mut ids = DeterministicIdGenerator::new(190_000);
    let report = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1000),
            },
            &mut ids,
        )
        .expect("recover continuation");
    assert_eq!(report.resumed.len(), 1);
    assert_eq!(report.resumed[0].thread_id, thread);
    assert_eq!(report.resumed[0].trigger_message_id, message_id(1));
    assert_eq!(report.resumed[0].attempt, 1);
    let pending = storage.inbox_pending(&thread).expect("pending");
    assert!(
        pending
            .iter()
            .any(|entry| entry.item.id == report.resumed[0].notice_message_id && entry.item.wake)
    );
    let seq_before = storage.last_seq().expect("seq");
    let again = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1001),
            },
            &mut ids,
        )
        .expect("recover again");
    assert!(again.events.is_empty());
    assert!(again.resumed.is_empty());
    assert!(again.exhausted.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);
    storage.rebuild_projections().expect("rebuild");
    let after_rebuild = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1002),
            },
            &mut ids,
        )
        .expect("recover after rebuild");
    assert!(after_rebuild.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // Simulate crashes after each resumed model request was persisted.
    for attempt in 2..=10u32 {
        let next_turn = ids.next_turn_id();
        let next_reply = ids.next_message_id();
        storage
            .record_model_request(ModelRequestRecord {
                thread_id: thread.clone(),
                turn_id: next_turn,
                trigger_message_id: message_id(1),
                reply_message_id: next_reply,
                message_ids: Vec::new(),
                created_at: ts(1100 + u64::from(attempt)),
            })
            .expect("resumed request");
        let report = storage
            .recover_after_restart(
                RestartRecoveryRequest {
                    max_restart_resume_attempts: 10,
                    created_at: ts(1200 + u64::from(attempt)),
                },
                &mut ids,
            )
            .expect("recover attempt");
        assert_eq!(report.resumed.len(), 1, "attempt {attempt}");
        assert_eq!(report.resumed[0].attempt, attempt);
        assert_eq!(report.resumed[0].thread_id, thread);
        assert!(report.exhausted.is_empty());
    }
    let final_turn = ids.next_turn_id();
    let final_reply = ids.next_message_id();
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: thread.clone(),
            turn_id: final_turn,
            trigger_message_id: message_id(1),
            reply_message_id: final_reply,
            message_ids: Vec::new(),
            created_at: ts(1350),
        })
        .expect("final open request");
    let exhausted = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1400),
            },
            &mut ids,
        )
        .expect("recover exhausted");
    assert!(exhausted.resumed.is_empty());
    assert_eq!(exhausted.exhausted.len(), 1);
    assert_eq!(exhausted.exhausted[0].trigger_message_id, message_id(1));
    assert_eq!(
        exhausted.exhausted[0].event.payload["error"]["agos_code"],
        json!("resume_exhausted")
    );
    let seq_done = storage.last_seq().expect("seq done");
    let repeat = storage
        .recover_after_restart(
            RestartRecoveryRequest {
                max_restart_resume_attempts: 10,
                created_at: ts(1401),
            },
            &mut ids,
        )
        .expect("recover repeat");
    assert!(repeat.events.is_empty());
    assert!(repeat.resumed.is_empty());
    assert!(repeat.exhausted.is_empty());
    assert_eq!(storage.last_seq().expect("seq done"), seq_done);
}

#[test]
fn child_only_interrupt_and_terminate_converge_parent_jobs_and_waits() {
    // INV-PERSIST-1/2/4/5, INV-SCHED-4, INV-TOOL-1: interrupting or terminating
    // only a child closes parent-owned Jobs/waits atomically so parent work
    // converges without tombstoning the parent.
    let (storage, _bot, thread) = setup();
    let child = Thread::from_parts(
        thread_id(2),
        bot_id(1),
        Some("child".to_owned()),
        Some(thread.clone()),
        128,
        ThreadStatus::Active,
        ts(102),
    );
    storage.create_thread(&child).expect("child");
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_subagent", json!({"description":"d"}))],
    );
    start_job(
        &storage,
        call_id(10),
        "fake_subagent",
        JobType::Subagent,
        false,
        None,
        Some(child.id().clone()),
    );
    storage
        .enqueue_inbox(child.id(), user_item(90, "child work"))
        .expect("child enqueue");
    storage
        .deliver_inbox(child.id(), &message_id(90), ts(390))
        .expect("child deliver");
    storage
        .record_model_request(ModelRequestRecord {
            thread_id: child.id().clone(),
            turn_id: turn_id(20),
            trigger_message_id: message_id(90),
            reply_message_id: message_id(91),
            message_ids: vec![message_id(90)],
            created_at: ts(400),
        })
        .expect("child request");
    let mut ids = DeterministicIdGenerator::new(200_000);
    let interrupted = storage
        .interrupt_thread(child.id(), ts(1000), &mut ids)
        .expect("interrupt child");
    assert!(interrupted.interrupted);
    assert_eq!(interrupted.affected_thread_ids, vec![child.id().clone()]);
    let parent_kinds: Vec<EventKind> = interrupted
        .events
        .iter()
        .filter(|event| event.thread_id.as_ref() == Some(&thread))
        .map(|event| event.kind)
        .collect();
    assert_eq!(
        parent_kinds,
        vec![
            EventKind::ToolCallFailed,
            EventKind::JobCompleted,
            EventKind::MessageAppended,
            EventKind::StepCheckpointed
        ]
    );
    let job = storage
        .get_background_job(&call_id(10))
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, JobStatus::Cancelled);
    assert_eq!(
        storage
            .get_tool_call(&call_id(10))
            .expect("call")
            .expect("exists")
            .status,
        agos_domain::ToolCallStatus::Failed
    );
    assert_eq!(
        storage
            .get_thread(&thread)
            .expect("parent")
            .expect("exists")
            .status(),
        ThreadStatus::Active
    );
    assert!(interrupted.events.iter().any(|event| {
        event.thread_id.as_ref() == Some(child.id())
            && event.kind == EventKind::ExecutionInterrupted
    }));
    let seq_before = storage.last_seq().expect("seq");
    let repeat = storage
        .interrupt_thread(child.id(), ts(1001), &mut ids)
        .expect("interrupt repeat");
    assert!(!repeat.interrupted);
    assert!(repeat.events.is_empty());
    assert_eq!(storage.last_seq().expect("seq"), seq_before);

    // Background subagent Job actively waited by the parent.
    let child3 = Thread::from_parts(
        thread_id(3),
        bot_id(1),
        Some("child3".to_owned()),
        Some(thread.clone()),
        128,
        ThreadStatus::Active,
        ts(103),
    );
    storage.create_thread(&child3).expect("child3");
    start_turn_with_tools(
        &storage,
        2,
        4,
        1,
        &[(12, "fake_subagent", json!({"description":"bg"}))],
    );
    start_job(
        &storage,
        call_id(12),
        "fake_subagent",
        JobType::Subagent,
        true,
        Some(51),
        Some(child3.id().clone()),
    );
    start_turn_with_tools(
        &storage,
        3,
        5,
        1,
        &[(11, "wait", json!({"job_id": call_id(12).to_string()}))],
    );
    let terminated = storage
        .terminate_thread(child3.id(), None, ts(1200), &mut ids)
        .expect("terminate child3");
    assert_eq!(terminated.affected_thread_ids, vec![child3.id().clone()]);
    let wait_kinds: Vec<EventKind> = terminated
        .events
        .iter()
        .filter(|event| event.thread_id.as_ref() == Some(&thread))
        .map(|event| event.kind)
        .collect();
    assert_eq!(
        wait_kinds,
        vec![
            EventKind::JobCompleted,
            EventKind::ToolCallCompleted,
            EventKind::MessageAppended,
            EventKind::StepCheckpointed
        ]
    );
    let job = storage
        .get_background_job(&call_id(12))
        .expect("job")
        .expect("exists");
    assert_eq!(job.status, JobStatus::Cancelled);
    assert_eq!(job.notification_state, NotificationState::ConsumedByWait);
    let wait = storage
        .get_tool_call(&call_id(11))
        .expect("wait")
        .expect("exists");
    assert_eq!(wait.status, agos_domain::ToolCallStatus::Completed);
    assert_eq!(
        wait.error().expect("error").expect("some").agos_code,
        "cancelled"
    );
    assert!(storage.inbox_pending(&thread).expect("pending").is_empty());
    assert!(
        storage
            .checkpoints(&thread)
            .expect("checkpoints")
            .iter()
            .any(|checkpoint| checkpoint.turn_id == turn_id(3))
    );
    assert_eq!(
        storage
            .get_thread(child3.id())
            .expect("child3")
            .expect("exists")
            .status(),
        ThreadStatus::Terminated
    );
}

#[test]
fn wait_target_rejects_inactive_child_thread() {
    // INV-THREAD-5, INV-SCHED-4: wait only targets a running background Job
    // whose child Thread is still Active.
    let (storage, _bot, thread) = setup();
    let child = Thread::from_parts(
        thread_id(2),
        bot_id(1),
        Some("child".to_owned()),
        Some(thread.clone()),
        128,
        ThreadStatus::Active,
        ts(102),
    );
    storage.create_thread(&child).expect("child");
    let mut ids = DeterministicIdGenerator::new(210_000);
    storage
        .terminate_thread(child.id(), None, ts(150), &mut ids)
        .expect("terminate child");
    storage
        .enqueue_inbox(&thread, user_item(1, "go"))
        .expect("enqueue");
    storage
        .deliver_inbox(&thread, &message_id(1), ts(300))
        .expect("deliver");
    start_turn_with_tools(
        &storage,
        1,
        2,
        1,
        &[(10, "fake_subagent", json!({"description":"d"}))],
    );
    start_job(
        &storage,
        call_id(10),
        "fake_subagent",
        JobType::Subagent,
        true,
        Some(50),
        Some(child.id().clone()),
    );
    assert!(storage.wait_target(&thread, &call_id(10)).is_err());
}
