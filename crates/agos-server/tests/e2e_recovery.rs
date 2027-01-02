#![allow(missing_docs)]
mod common;

use agos_bot::memory::config::MemoryConfig;
use agos_cli::Client;
use agos_domain::*;
use agos_model::ModelDriver;
use agos_protocol::ThreadGetParams;
use agos_server::ServerBuilder;
use agos_server::composition::ensure_home_layout;
use agos_server::config::{MemorySettings, ServerConfig};
use agos_storage::{BackgroundJobQuery, NotificationState, Storage};
use agos_testkit::{TestHome, wait_until};
use common::*;
use std::sync::Arc;
use std::time::Duration;

fn seed_pending_notification_job(home: &TestHome) -> (BotId, ThreadId, MessageId) {
    ensure_home_layout(home.path()).expect("home layout");
    let ids = DeterministicIdGenerator::new(1_700_000_000_000);
    let bot_id = ids.next_bot_id();
    let thread_id = ids.next_thread_id();
    let user_id = ids.next_message_id();
    let notification_id = ids.next_message_id();
    let reply_id = ids.next_message_id();
    let turn_id = ids.next_turn_id();
    let call_id = ids.next_tool_call_id();
    let notification_text = "job call_seed_placeholder completed";
    let _ = notification_text;
    let now = Timestamp::from_unix_millis(1_700_000_000_000);

    let bot_batch = BotEventBatch::new(
        bot_id.clone(),
        vec![EventEnvelope::for_bot(
            bot_id.clone(),
            now,
            EventPayload::BotCreated(BotCreatedPayload {
                name: Some("seed".to_owned()),
                priority: 128,
                plugins: vec![
                    BotPluginRegistration::new(
                        PluginId::new("tools").unwrap(),
                        PluginVersion::new(1, 0, 0),
                        JsonValue::Object(Default::default()),
                    ),
                    agos_bot::default_memory_registration(),
                ],
            }),
        )],
    )
    .expect("bot batch");
    let init_segment = ids.next_segment_id();
    let init_batch = ThreadEventBatch::new_durable(
        thread_id.clone(),
        SegmentMeta {
            segment_id: init_segment.clone(),
            parent_segment_id: None,
        },
        vec![EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: Some("seed".to_owned()),
                parent_thread_id: None,
                priority: 128,

                origin: agos_domain::ThreadOrigin::User,
                created_by_plugin: None,
            }),
        )],
    )
    .expect("init batch");

    let user_content = vec![ContentBlock::text("hello seed", Provenance::User)];
    let inbox_item = InboxItem::from_parts(
        user_id.clone(),
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        user_content.clone(),
        "",
        None,
        now,
    );
    let user_message = Message::from_parts(
        user_id.clone(),
        thread_id.clone(),
        MessageSource::User,
        Some(ItemType::User),
        user_content,
        true,
        "",
        None,
        now,
    );
    let reply_message = Message::new(
        reply_id.clone(),
        thread_id.clone(),
        MessageSource::Model,
        vec![ContentBlock::text(
            "reply",
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "mock".to_owned(),
            },
        )],
        false,
        "",
        now,
    );
    let second_segment = ids.next_segment_id();
    let events = vec![
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::InboxEnqueued(InboxEnqueuedPayload { item: inbox_item }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::InboxDelivered(InboxDeliveredPayload {
                inbox_id: user_id.clone(),
                item_type: ItemType::User,
                message: user_message,
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::ModelRequested(ModelRequestedPayload {
                turn_id: turn_id.clone(),
                trigger_message_id: user_id.clone(),
                reply_message_id: reply_id.clone(),
                message_ids: vec![user_id.clone()],
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::ModelResponded(ModelRespondedPayload {
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                content: vec![ContentBlock::text(
                    "reply",
                    Provenance::Model {
                        driver: "mock".to_owned(),
                        model: "mock".to_owned(),
                    },
                )],
                finish_reason: FinishReason::Stop,
                usage: None,
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::MessageAppended(reply_message),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::ToolCallStarted(ToolCallStartedPayload {
                call_id: call_id.clone(),
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                provider_call_id: None,
                tool_name: "fake_shell".to_owned(),
                input: JsonValue::Object(Default::default()),
                idempotency_key: "seed-key".to_owned(),
                attempt: 1,
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::JobStarted(JobStartedPayload {
                job_id: call_id.clone(),
                call_id: call_id.clone(),
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                tool_name: "fake_shell".to_owned(),
                job_type: JobType::Shell,
                input: JsonValue::Object(Default::default()),
                background: true,
                notification_id: Some(notification_id.clone()),
                child_thread_id: None,
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::JobCompleted(JobCompletedPayload {
                job_id: call_id.clone(),
                status: JobStatus::Completed,
                result: None,
                output: Some("job-output".to_owned()),
                error: None,
                timeout: None,
                notification_suppressed_by_wait: None,
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
                call_id: call_id.clone(),
                status: ToolCompletedStatus::Ok,
                result: None,
                error: None,
                duration_ms: 1,
            }),
        ),
        EventEnvelope::for_thread(
            bot_id.clone(),
            thread_id.clone(),
            now,
            EventPayload::StepCheckpointed(StepCheckpointedPayload {
                turn_id,
                reply_message_id: reply_id,
                consumed_message_ids: vec![user_id.clone()],
            }),
        ),
    ];
    let second_batch = ThreadEventBatch::new_durable(
        thread_id.clone(),
        SegmentMeta {
            segment_id: second_segment,
            parent_segment_id: Some(init_segment),
        },
        events,
    )
    .expect("second batch");
    let mut storage = Storage::open(home.db_path()).expect("open seed storage");
    storage.enqueue_bot(bot_batch).expect("enqueue bot");
    storage.enqueue_thread(init_batch).expect("enqueue init");
    storage
        .enqueue_thread(second_batch)
        .expect("enqueue second");
    storage.flush().expect("flush");
    let diagnostics = storage.diagnostics();
    assert_eq!(diagnostics.failed_batches, 0, "{diagnostics:?}");
    storage.shutdown().expect("shutdown seed storage");
    (bot_id, thread_id, notification_id)
}

#[test]
fn inv_pers_8_inv_ker_3_real_storage_ledger_restores_pending_notification() {
    let home = TestHome::new();
    let (bot_id, thread_id, notification_id) = seed_pending_notification_job(&home);
    let recording = RecordingMock::new(vec![response_text(&["handled-notification"])]);
    let mut config = ServerConfig::for_home(home.path());
    config.memory = MemorySettings {
        enabled: true,
        config: MemoryConfig::default(),
    };
    let server = ServerBuilder::new(config)
        .main_driver(recording.clone() as Arc<dyn ModelDriver>)
        .background_driver(mock_driver(vec![response_text(&[
            "{\"relevant\":[],\"missing\":null}",
        ])]))
        .start()
        .expect("start restored server");
    let client = Client::connect(server.socket_path()).expect("connect");
    let handled = wait_until(Duration::from_secs(10), || {
        let Ok(result) = client.thread_get(
            &ThreadGetParams {
                thread_id: thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        ) else {
            return false;
        };
        result.messages.iter().any(|message| {
            matches!(message.source, MessageSource::Model)
                && message
                    .content
                    .iter()
                    .any(|block| block.text_content() == Some("handled-notification"))
        })
    });
    assert!(
        handled,
        "pending notification was not rebuilt/delivered; driver inputs {}",
        recording.inputs().len()
    );
    let inputs = recording.inputs();
    assert_eq!(
        inputs.len(),
        1,
        "terminal job must be reused without auto-resume"
    );
    let synthetic = inputs[0].messages().iter().any(|message| {
        message.item_type == Some(ItemType::Synthetic)
            && message.content.iter().any(|block| {
                matches!(
                    block,
                    agos_domain::ContentBlock::Special(special)
                        if special.kind == agos_domain::SpecialKind::JobNotification
                            && agos_model::render_special(special)
                                .map(|rendered| rendered.contains("completed"))
                                .unwrap_or(false)
                )
            })
    });
    assert!(
        synthetic,
        "synthetic job notification missing from model input"
    );
    let engine = server.tools().engine();
    assert!(engine.pending_notifications().is_empty());
    let notification = engine
        .notification(&notification_id)
        .expect("notification retained");
    assert_eq!(
        notification.state,
        agos_tools::ToolNotificationState::Delivered
    );
    let restored_job = engine.jobs().into_iter().next().expect("restored job");
    assert_eq!(restored_job.status, JobStatus::Completed);
    assert_eq!(
        restored_job.notification_state,
        agos_tools::ToolNotificationState::Delivered
    );
    let idle = wait_until(Duration::from_secs(5), || {
        matches!(
            server
                .kernel()
                .wait_for_extension_idle(Duration::from_millis(50)),
            agos_thread::IdleStatus::Idle | agos_thread::IdleStatus::ParkedRemain { .. }
        )
    });
    assert!(idle);
    server.shutdown().unwrap();
    drop(client);
    let storage = Storage::open(home.db_path()).expect("reopen storage");
    let jobs = storage
        .background_jobs_query(&BackgroundJobQuery::default())
        .expect("query jobs");
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].notification_state, NotificationState::Delivered);
    drop(storage);
    assert_eq!(bot_id.as_str().split('_').next(), Some("bot"));
}
