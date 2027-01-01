#![allow(missing_docs)]
mod support;

use agos_domain::*;
use agos_kernel::*;
use agos_model::{ModelDriver, ModelError, ModelInput, ModelStream};
use agos_runtime_host::{HostClock, ManualClock};
use agos_storage::{Storage, StorageError, StorageOptions};
use agos_thread::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use support::*;

struct CountingDriver {
    calls: Arc<AtomicUsize>,
}

impl CountingDriver {
    fn new() -> (Arc<Self>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        (
            Arc::new(Self {
                calls: Arc::clone(&calls),
            }),
            calls,
        )
    }
}

impl ModelDriver for CountingDriver {
    fn driver_name(&self) -> &str {
        "mock"
    }

    fn model_name(&self) -> &str {
        "mock"
    }

    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(ModelError::driver(
            "model must not be called during recovery",
        ))
    }
}

fn open_manual(path: &std::path::Path) -> Storage {
    Storage::open_with_options(
        path,
        StorageOptions {
            queue_capacity: 128,
            manual_writer: true,
        },
    )
    .unwrap()
}

#[test]
fn inv_pers_8_pending_inbox_is_restored_after_restart() {
    // INV-PERS-8: pending inbox is restored from storage after restart.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let kernel = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "queued no wake", Delivery::Queue, false);
    let item_id = item.id.clone();
    kernel.send(&thread_id, item).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel
            .storage_counts()
            .map(|c| c.inbox_items >= 1)
            .unwrap_or(false)
    }));
    kernel.flush_storage().unwrap();
    kernel.shutdown().unwrap();
    drop(kernel);

    let kernel2 = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &manual_clock(),
            &deterministic_ids(),
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    let inbox = kernel2.inbox(&thread_id).unwrap();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].id, item_id);
    assert_eq!(inbox[0].delivery, Delivery::Queue);
    assert!(!inbox[0].wake);
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_pers_8_inv_thr_3_top_level_open_turn_resumes_with_restart_notice_and_limit() {
    // INV-PERS-8 / INV-THR-3: unfinished root turns resume with bounded restart input.
    let db = TempDb::new();
    let ids = DeterministicIdGenerator::new(START_MS);
    let mut storage = open_manual(&db.path);
    let bot_id = ids.next_bot_id();
    let thread_id = ids.next_thread_id();
    let turn_id = ids.next_turn_id();
    let reply_id = ids.next_message_id();
    enqueue_bot_event(&storage, &bot_id, "created", None, 128, START_MS);
    let mut head = enqueue_segment(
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
    let (trigger_id, _message, delivery_events, _) = user_delivery_events(
        &ids,
        &ManualClock::new(START_MS),
        &bot_id,
        &thread_id,
        "work",
    );
    head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &thread_id,
        Some(head),
        delivery_events,
        vec![],
    );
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

    let clock = Arc::new(ManualClock::new(START_MS + 10));
    let ids2 = Arc::new(DeterministicIdGenerator::new(START_MS + 10));
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![script_response(&["resumed"])]),
            &clock,
            &ids2,
            RuntimeHostConfig::default(),
        ),
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    assert_eq!(observer.settled()[0].outcome, TurnOutcome::Completed);
    kernel.flush_storage().unwrap();
    let events: Vec<EventEnvelope> = kernel
        .thread_handle(&thread_id)
        .unwrap()
        .logical_history()
        .iter_events()
        .cloned()
        .collect();
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ModelFailed(payload) if payload.error.agos_code.as_deref() == Some("cancelled")
    )));
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::TurnResumed(payload) if payload.attempt == 1 && payload.trigger_message_id == trigger_id
    )));
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ExecutionInterrupted(payload) if payload.reason == "recovery"
    )));
    let restart_delivered = events.iter().find_map(|event| match &event.payload {
        EventPayload::InboxDelivered(payload)
            if payload.message.metadata.as_ref().is_some_and(|metadata| {
                matches!(
                    metadata,
                    JsonValue::Object(map)
                        if matches!(map.get("notice"), Some(JsonValue::String(value)) if value == "restart")
                )
            }) =>
        {
            Some(payload.message.clone())
        }
        _ => None,
    });
    assert!(restart_delivered.is_some());
    let messages = kernel
        .history(&thread_id, HistoryQuery::default())
        .unwrap()
        .messages;
    assert_eq!(messages.len(), 3);
    let reply: String = messages[2]
        .content
        .iter()
        .filter_map(|block| block.text_content())
        .collect();
    assert_eq!(reply, "resumed");
    kernel.shutdown().unwrap();
    drop(kernel);

    // Seed ten prior resume attempts and verify the bound writes resume_exhausted.
    let db2 = TempDb::new();
    let ids = DeterministicIdGenerator::new(START_MS);
    let mut storage = open_manual(&db2.path);
    let bot_id = ids.next_bot_id();
    let thread_id = ids.next_thread_id();
    let turn_id = ids.next_turn_id();
    let reply_id = ids.next_message_id();
    enqueue_bot_event(&storage, &bot_id, "created", None, 128, START_MS);
    let mut head = enqueue_segment(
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
    let (trigger_id, _message, delivery_events, _) = user_delivery_events(
        &ids,
        &ManualClock::new(START_MS),
        &bot_id,
        &thread_id,
        "work",
    );
    head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &thread_id,
        Some(head),
        delivery_events,
        vec![],
    );
    let resume_events: Vec<EventEnvelope> = (1..=10)
        .map(|attempt| {
            EventEnvelope::for_thread(
                bot_id.clone(),
                thread_id.clone(),
                Timestamp::from_unix_millis(START_MS + u64::from(attempt)),
                EventPayload::TurnResumed(TurnResumedPayload {
                    trigger_message_id: trigger_id.clone(),
                    attempt,
                }),
            )
        })
        .collect();
    head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &thread_id,
        Some(head),
        resume_events,
        vec![],
    );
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
            START_MS + 20,
        )],
        vec![],
    );
    storage.flush().unwrap();
    storage.shutdown().unwrap();
    drop(storage);

    let (driver, calls) = CountingDriver::new();
    let kernel2 = assemble(
        new_ports(
            &db2.path,
            driver as Arc<dyn ModelDriver>,
            &Arc::new(ManualClock::new(START_MS + 100)),
            &Arc::new(DeterministicIdGenerator::new(START_MS + 100)),
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let handle = kernel2.thread_handle(&thread_id).unwrap();
    let error = handle
        .terminal_error()
        .expect("resume_exhausted terminal error");
    assert_eq!(error.agos_code.as_deref(), Some("resume_exhausted"));
    let events: Vec<EventEnvelope> = handle.logical_history().iter_events().cloned().collect();
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ExecutionInterrupted(payload) if payload.reason == "resume_exhausted"
    )));
    assert!(!events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::InboxEnqueued(payload)
            if payload.item.metadata.as_ref().is_some_and(|metadata| matches!(
                metadata,
                JsonValue::Object(map) if matches!(map.get("notice"), Some(JsonValue::String(value)) if value == "restart")
            ))
    )));
    kernel2.shutdown().unwrap();
}

#[test]
fn inv_pers_8_stale_tools_and_jobs_cancel_at_most_once_and_child_does_not_resume() {
    // INV-PERS-8: stale tools/jobs cancel at-most-once; child threads do not auto-resume.
    let db = TempDb::new();
    let ids = DeterministicIdGenerator::new(START_MS);
    let mut storage = open_manual(&db.path);
    let bot_id = ids.next_bot_id();
    let source_id = ids.next_thread_id();
    let child_id = ids.next_thread_id();
    enqueue_bot_event(&storage, &bot_id, "created", None, 128, START_MS);
    let _ = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &source_id,
        None,
        vec![thread_created_event(
            &bot_id, &source_id, None, 128, START_MS,
        )],
        vec![],
    );
    let mut child_head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &child_id,
        None,
        vec![thread_created_event(
            &bot_id,
            &child_id,
            Some(source_id.clone()),
            128,
            START_MS,
        )],
        vec![],
    );
    let (trigger_id, _message, delivery_events, _) = user_delivery_events(
        &ids,
        &ManualClock::new(START_MS),
        &bot_id,
        &child_id,
        "child work",
    );
    child_head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &child_id,
        Some(child_head),
        delivery_events,
        vec![],
    );
    let turn_id = ids.next_turn_id();
    let turn_id_for_check = turn_id.clone();
    let reply_id = ids.next_message_id();
    let call_id = ids.next_tool_call_id();
    let notification_id = ids.next_message_id();
    let tool_call = ContentBlock::tool_call(
        call_id.clone(),
        "slow",
        JsonValue::Null,
        Provenance::Model {
            driver: "mock".to_owned(),
            model: "mock".to_owned(),
        },
    );
    let reply_message = Message::from_parts(
        reply_id.clone(),
        child_id.clone(),
        MessageSource::Model,
        None,
        vec![tool_call.clone()],
        false,
        "",
        None,
        Timestamp::from_unix_millis(START_MS + 1),
    );
    let model_events = vec![
        model_requested_event(
            &bot_id,
            &child_id,
            &turn_id,
            &trigger_id,
            &reply_id,
            START_MS + 1,
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            child_id.clone(),
            Timestamp::from_unix_millis(START_MS + 1),
            EventPayload::ModelResponded(ModelRespondedPayload {
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                content: vec![tool_call],
                finish_reason: FinishReason::ToolCalls,
                usage: None,
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            child_id.clone(),
            Timestamp::from_unix_millis(START_MS + 1),
            EventPayload::MessageAppended(reply_message),
        ),
    ];
    child_head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &child_id,
        Some(child_head),
        model_events,
        vec![],
    );
    let tool_events = vec![
        EventEnvelope::for_thread(
            bot_id.clone(),
            child_id.clone(),
            Timestamp::from_unix_millis(START_MS + 2),
            EventPayload::ToolCallStarted(ToolCallStartedPayload {
                call_id: call_id.clone(),
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                provider_call_id: None,
                tool_name: "slow".to_owned(),
                input: JsonValue::Null,
                idempotency_key: call_id.as_str().to_owned(),
                attempt: 1,
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            child_id.clone(),
            Timestamp::from_unix_millis(START_MS + 2),
            EventPayload::JobStarted(JobStartedPayload {
                job_id: call_id.clone(),
                call_id: call_id.clone(),
                turn_id,
                reply_message_id: reply_id,
                tool_name: "slow".to_owned(),
                job_type: JobType::Shell,
                input: JsonValue::Null,
                background: true,
                notification_id: Some(notification_id.clone()),
                child_thread_id: None,
            }),
        ),
    ];
    let _ = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &child_id,
        Some(child_head),
        tool_events,
        vec![],
    );
    storage.flush().unwrap();
    storage.shutdown().unwrap();
    drop(storage);

    let (driver, calls) = CountingDriver::new();
    let kernel = assemble(
        new_ports(
            &db.path,
            driver as Arc<dyn ModelDriver>,
            &Arc::new(ManualClock::new(START_MS + 10)),
            &Arc::new(DeterministicIdGenerator::new(START_MS + 10)),
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    kernel.flush_storage().unwrap();
    let handle = kernel.thread_handle(&child_id).unwrap();
    let events: Vec<EventEnvelope> = handle.logical_history().iter_events().cloned().collect();
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::ToolCallFailed(payload) if payload.call_id == call_id
            && payload.error.agos_code.as_deref() == Some("cancelled")
    )));
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::JobCompleted(payload) if payload.job_id == call_id
            && payload.status == JobStatus::Cancelled
    )));
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayload::StepCheckpointed(payload) if payload.turn_id == turn_id_for_check
    )));
    let info = kernel.get_thread(&child_id).unwrap();
    assert_eq!(info.lifecycle, LifecycleState::Active);
    let inbox = kernel.inbox(&child_id).unwrap();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].id, notification_id);
    assert!(!inbox[0].wake);
    assert_eq!(inbox[0].item_type, ItemType::Synthetic);
    // No auto resume for a child subthread.
    assert!(
        kernel
            .thread_handle(&child_id)
            .unwrap()
            .logical_history()
            .iter_events()
            .all(|event| !matches!(event.payload, EventPayload::TurnResumed(_)))
    );
    kernel.shutdown().unwrap();
}

#[test]
fn inv_pers_6_corrupt_history_graph_fails_assembly_closed() {
    // INV-PERS-6: missing segment graph fails assembly closed.
    let db = TempDb::new();
    let ids = DeterministicIdGenerator::new(START_MS);
    let mut storage = open_manual(&db.path);
    let bot_id = ids.next_bot_id();
    let thread_id = ids.next_thread_id();
    enqueue_bot_event(&storage, &bot_id, "created", None, 128, START_MS);
    enqueue_segment(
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
    storage.flush().unwrap();
    storage.shutdown().unwrap();
    drop(storage);

    let script = "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('DELETE FROM history_segments'); c.commit(); c.close()";
    let status = std::process::Command::new("python3")
        .arg("-c")
        .arg(script)
        .arg(&db.path)
        .status()
        .expect("run python3 sqlite3");
    assert!(status.success());

    let clock: Arc<dyn HostClock> = Arc::new(ManualClock::new(START_MS + 10));
    let ids_arc: Arc<dyn IdGenerator> = Arc::new(DeterministicIdGenerator::new(START_MS + 10));
    let storage = Storage::open(&db.path).expect("storage opens, graph invalid");
    let ports = KernelPorts::new(
        storage,
        mock_driver(vec![]),
        clock,
        ids_arc,
        RuntimeHostConfig::default(),
    );
    let error = match Kernel::assemble(ports, KernelHooks::default()) {
        Ok(_) => panic!("assembly must fail closed on corrupt history graph"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error,
            KernelError::Storage(StorageError::CorruptHistory { .. })
        ),
        "unexpected error: {error:?}"
    );
}

#[test]
fn inv_pers_8_recovery_persistence_errors_propagate_from_assembly() {
    let db = TempDb::new();
    let ids = DeterministicIdGenerator::new(START_MS);
    let mut storage = open_manual(&db.path);
    let bot_id = ids.next_bot_id();
    let thread_id = ids.next_thread_id();
    let turn_id = ids.next_turn_id();
    let reply_id = ids.next_message_id();
    enqueue_bot_event(&storage, &bot_id, "created", None, 128, START_MS);
    let mut head = enqueue_segment(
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
    let (trigger_id, _message, delivery_events, _) = user_delivery_events(
        &ids,
        &ManualClock::new(START_MS),
        &bot_id,
        &thread_id,
        "work",
    );
    head = enqueue_segment(
        &storage,
        &ids,
        &bot_id,
        &thread_id,
        Some(head),
        delivery_events,
        vec![],
    );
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

    let storage = open_manual(&db.path);
    storage.inject_write_failure();
    let clock: Arc<dyn HostClock> = Arc::new(ManualClock::new(START_MS + 10));
    let ids_arc: Arc<dyn IdGenerator> = Arc::new(DeterministicIdGenerator::new(START_MS + 10));
    let ports = KernelPorts::new(
        storage,
        mock_driver(vec![]),
        clock,
        ids_arc,
        RuntimeHostConfig::default(),
    );
    let error = match Kernel::assemble(ports, KernelHooks::default()) {
        Ok(_) => panic!("recovery persistence failure must fail assembly"),
        Err(error) => error,
    };
    assert!(
        matches!(error, KernelError::Storage(_)),
        "unexpected error: {error:?}"
    );
}
