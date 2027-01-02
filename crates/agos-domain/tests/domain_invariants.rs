//! Domain wire and invariant tests for IDs, events, batches, and shared types.

use agos_domain::*;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn generator() -> DeterministicIdGenerator {
    DeterministicIdGenerator::new(1_700_000_000_000)
}

fn text_provenance() -> Provenance {
    Provenance::Client {
        client_id: "cli".to_owned(),
    }
}

fn sample_message(g: &DeterministicIdGenerator) -> Message {
    let thread_id = g.next_thread_id();
    Message::new(
        g.next_message_id(),
        thread_id,
        MessageSource::Client {
            client_id: "cli".to_owned(),
        },
        vec![ContentBlock::text("hello", text_provenance())],
        true,
        "dedup",
        Timestamp::from_unix_millis(7),
    )
}

fn sample_job_snapshot(g: &DeterministicIdGenerator) -> JobSnapshot {
    let call_id = g.next_tool_call_id();
    JobSnapshot {
        job_id: call_id.clone(),
        call_id,
        tool_name: "fake_shell".to_owned(),
        job_type: JobType::Shell,
        status: JobStatus::Running,
        child_thread_id: None,
    }
}

fn sample_payloads(g: &DeterministicIdGenerator) -> Vec<(EventKind, EventPayload)> {
    let thread_id = g.next_thread_id();
    let message = sample_message(g);
    let message_id = message.id.clone();
    let reply_id = g.next_message_id();
    let trigger_id = g.next_message_id();
    let turn_id = g.next_turn_id();
    let call_id = g.next_tool_call_id();
    let segment_id = g.next_segment_id();
    let inbox_id = g.next_message_id();
    let error = TerminalErrorRef::non_retryable(Some("model_failed".to_owned()), "boom");
    let inbox_item = InboxItem::new(
        inbox_id.clone(),
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        vec![ContentBlock::text("hi", Provenance::User)],
        "dedup",
        Timestamp::from_unix_millis(5),
    );
    let reply_message = Message::from_parts(
        reply_id.clone(),
        thread_id.clone(),
        MessageSource::Model,
        None,
        vec![ContentBlock::text(
            "response",
            Provenance::Model {
                driver: "mock".to_owned(),
                model: "mock".to_owned(),
            },
        )],
        false,
        "",
        None,
        Timestamp::from_unix_millis(8),
    );
    vec![
        (
            EventKind::BotCreated,
            EventPayload::BotCreated(BotCreatedPayload {
                name: Some("bot".to_owned()),
                priority: 128,
                plugins: Vec::new(),
            }),
        ),
        (
            EventKind::BotDeleted,
            EventPayload::BotDeleted(BotDeletedPayload {
                reason: Some("done".to_owned()),
            }),
        ),
        (
            EventKind::ThreadCreated,
            EventPayload::ThreadCreated(ThreadCreatedPayload {
                title: Some("main".to_owned()),
                parent_thread_id: None,
                priority: 128,

                origin: agos_domain::ThreadOrigin::User,
                created_by_plugin: None,
            }),
        ),
        (
            EventKind::ThreadForked,
            EventPayload::ThreadForked(ThreadForkedPayload {
                source_thread_id: thread_id.clone(),
                prefix_head_segment_id: Some(segment_id.clone()),
                referenced_active_jobs: vec![sample_job_snapshot(g)],
            }),
        ),
        (
            EventKind::BotPluginRegistered,
            EventPayload::BotPluginRegistered(BotPluginRegisteredPayload {
                plugin_id: PluginId::new("memory").unwrap(),
                version: PluginVersion::new(1, 0, 0),
                config: JsonValue::Object(Default::default()),
            }),
        ),
        (
            EventKind::BotPluginUnregistered,
            EventPayload::BotPluginUnregistered(BotPluginUnregisteredPayload {
                plugin_id: PluginId::new("memory").unwrap(),
            }),
        ),
        (
            EventKind::ThreadHookExecuted,
            EventPayload::ThreadHookExecuted(
                CoreHookExecution::new(
                    CoreHookScope::Thread,
                    CoreHookOwner::Plugin {
                        plugin_id: "memory".to_owned(),
                    },
                    CoreHookStage::ThreadInit,
                    0,
                    CoreHookOutcome::Empty,
                    Vec::new(),
                )
                .expect("ledger record"),
            ),
        ),
        (
            EventKind::ThreadCoreStateUpdated,
            EventPayload::ThreadCoreStateUpdated(
                ThreadCoreStateUpdatedPayload::new(CoreThreadState::default()).expect("core state"),
            ),
        ),
        (
            EventKind::ThreadTerminated,
            EventPayload::ThreadTerminated(ThreadTerminatedPayload {
                reason: Some("stop".to_owned()),
                cancelled_open_turns: vec![turn_id.clone()],
            }),
        ),
        (
            EventKind::ThreadDeleted,
            EventPayload::ThreadDeleted(ThreadDeletedPayload {
                reason: Some("delete".to_owned()),
            }),
        ),
        (
            EventKind::InboxEnqueued,
            EventPayload::InboxEnqueued(InboxEnqueuedPayload { item: inbox_item }),
        ),
        (
            EventKind::InboxDelivered,
            EventPayload::InboxDelivered(InboxDeliveredPayload {
                inbox_id: inbox_id.clone(),
                item_type: ItemType::User,
                message: message.clone(),
            }),
        ),
        (
            EventKind::InboxCancelled,
            EventPayload::InboxCancelled(InboxCancelledPayload {
                inbox_id: inbox_id.clone(),
                reason: InboxCancelReason::User,
            }),
        ),
        (
            EventKind::InboxDeliveryChanged,
            EventPayload::InboxDeliveryChanged(InboxDeliveryChangedPayload {
                inbox_id: inbox_id.clone(),
                delivery: Delivery::Queue,
            }),
        ),
        (
            EventKind::ModelRequested,
            EventPayload::ModelRequested(ModelRequestedPayload {
                turn_id: turn_id.clone(),
                trigger_message_id: trigger_id.clone(),
                reply_message_id: reply_id.clone(),
                message_ids: vec![message_id.clone()],
            }),
        ),
        (
            EventKind::ModelResponded,
            EventPayload::ModelResponded(ModelRespondedPayload {
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                content: vec![ContentBlock::text("response", text_provenance())],
                finish_reason: FinishReason::Stop,
                usage: Some(JsonValue::from("usage")),
            }),
        ),
        (
            EventKind::ModelFailed,
            EventPayload::ModelFailed(ModelFailedPayload {
                turn_id: turn_id.clone(),
                trigger_message_id: trigger_id.clone(),
                reply_message_id: reply_id.clone(),
                error: error.clone(),
            }),
        ),
        (
            EventKind::MessageAppended,
            EventPayload::MessageAppended(message.clone()),
        ),
        (
            EventKind::StepCheckpointed,
            EventPayload::StepCheckpointed(StepCheckpointedPayload {
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                consumed_message_ids: vec![message_id.clone()],
            }),
        ),
        (
            EventKind::ExecutionInterrupted,
            EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                reason: "user".to_owned(),
            }),
        ),
        (
            EventKind::TurnResumed,
            EventPayload::TurnResumed(TurnResumedPayload {
                trigger_message_id: trigger_id.clone(),
                attempt: 1,
            }),
        ),
        (
            EventKind::ToolCallStarted,
            EventPayload::ToolCallStarted(ToolCallStartedPayload {
                call_id: call_id.clone(),
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                provider_call_id: Some("provider-call".to_owned()),
                tool_name: "fake_echo".to_owned(),
                input: JsonValue::from("input"),
                idempotency_key: "key".to_owned(),
                attempt: 1,
            }),
        ),
        (
            EventKind::ToolCallCompleted,
            EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
                call_id: call_id.clone(),
                status: ToolCompletedStatus::Ok,
                result: Some(JsonValue::from("ok")),
                error: None,
                duration_ms: 3,
            }),
        ),
        (
            EventKind::ToolCallFailed,
            EventPayload::ToolCallFailed(ToolCallFailedPayload {
                call_id: call_id.clone(),
                error: error.clone(),
            }),
        ),
        (
            EventKind::JobStarted,
            EventPayload::JobStarted(JobStartedPayload {
                job_id: call_id.clone(),
                call_id: call_id.clone(),
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                tool_name: "fake_shell".to_owned(),
                job_type: JobType::Shell,
                input: JsonValue::from("input"),
                background: true,
                notification_id: None,
                child_thread_id: None,
            }),
        ),
        (
            EventKind::JobBackgrounded,
            EventPayload::JobBackgrounded(JobBackgroundedPayload {
                job_id: call_id.clone(),
                notification_id: g.next_message_id(),
            }),
        ),
        (
            EventKind::JobCompleted,
            EventPayload::JobCompleted(JobCompletedPayload {
                job_id: call_id.clone(),
                status: JobStatus::Completed,
                result: Some(JsonValue::from("result")),
                output: Some("output".to_owned()),
                error: None,
                timeout: Some(false),
                notification_suppressed_by_wait: None,
            }),
        ),
        (
            EventKind::JobWaitConsumed,
            EventPayload::JobWaitConsumed(JobWaitConsumedPayload {
                job_id: call_id.clone(),
                wait_call_ids: vec![call_id.clone()],
                notification_id: None,
            }),
        ),
        (
            EventKind::TurnStarted,
            EventPayload::TurnStarted(TurnStartedPayload {
                turn_id: turn_id.clone(),
                trigger_message_id: trigger_id.clone(),
                reply_message_id: reply_id.clone(),
            }),
        ),
        (
            EventKind::TurnBlockStarted,
            EventPayload::TurnBlockStarted(TurnBlockStartedPayload {
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                block_index: 0,
                block_type: "text".to_owned(),
            }),
        ),
        (
            EventKind::TurnTextDelta,
            EventPayload::TurnTextDelta(TurnTextDeltaPayload {
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                block_index: 0,
                delta: "delta".to_owned(),
            }),
        ),
        (
            EventKind::TurnCompleted,
            EventPayload::TurnCompleted(TurnCompletedPayload {
                turn_id: turn_id.clone(),
                reply_message_id: reply_id.clone(),
                message: reply_message.clone(),
                finish_reason: FinishReason::Stop,
                usage: None,
            }),
        ),
        (
            EventKind::TurnFailed,
            EventPayload::TurnFailed(TurnFailedPayload {
                turn_id: turn_id.clone(),
                error: error.clone(),
            }),
        ),
        (
            EventKind::ToolProgress,
            EventPayload::ToolProgress(ToolProgressPayload {
                call_id: call_id.clone(),
                message: "working".to_owned(),
                data: Some(JsonValue::from("progress")),
            }),
        ),
    ]
}

fn assert_no_forbidden_keys(value: &Value) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                let lowered = key.to_lowercase();
                assert!(!lowered.contains("seq"), "sequence-like key leaked: {key}");
                assert!(!lowered.contains("copied"), "copy-source key leaked: {key}");
                assert_parent_free_key(&lowered);
                assert_no_forbidden_keys(value);
            }
        }
        Value::Array(values) => values.iter().for_each(assert_no_forbidden_keys),
        _ => {}
    }
}

fn assert_parent_free_key(key: &str) {
    assert!(!key.contains("waitab"), "waitability key leaked: {key}");
}

fn envelope_for_payload(
    g: &DeterministicIdGenerator,
    kind: EventKind,
    payload: EventPayload,
) -> EventEnvelope {
    let created_at = Timestamp::from_unix_millis(11);
    let bot_id = g.next_bot_id();
    match kind {
        EventKind::BotCreated
        | EventKind::BotDeleted
        | EventKind::BotPluginRegistered
        | EventKind::BotPluginUnregistered => EventEnvelope::for_bot(bot_id, created_at, payload),
        _ => EventEnvelope::for_thread(bot_id, g.next_thread_id(), created_at, payload),
    }
}

#[test]
fn inv_dom_1_events_and_batches_carry_no_sequence_fields() {
    // INV-DOM-1: envelopes, batches, and payloads carry no event-level or
    // thread-level sequence fields.
    let g = generator();
    for (kind, payload) in sample_payloads(&g) {
        assert_eq!(payload.kind(), kind);
        let envelope = envelope_for_payload(&g, kind, payload.clone());
        let value = serde_json::to_value(&envelope).expect("serialize envelope");
        assert_eq!(value["kind"], json!(kind.as_str()));
        assert_no_forbidden_keys(&value);
        assert_eq!(
            value
                .as_object()
                .expect("object")
                .keys()
                .cloned()
                .collect::<Vec<_>>(),
            vec!["bot_id", "created_at", "kind", "payload", "thread_id"]
        );
        let round_trip: EventEnvelope =
            serde_json::from_value(value).expect("deserialize envelope");
        assert_eq!(round_trip, envelope);
        let standalone = serde_json::to_value(&payload).expect("serialize payload");
        assert_eq!(standalone["kind"], json!(kind.as_str()));
        assert!(standalone.get("payload").is_some());
        let payload_round_trip: EventPayload =
            serde_json::from_value(standalone).expect("deserialize payload");
        assert_eq!(payload_round_trip, payload);
    }
    let message = sample_message(&g);
    let thread_id = g.next_thread_id();
    let payload = EventPayload::MessageAppended(message);
    let envelope = EventEnvelope::for_thread(
        g.next_bot_id(),
        thread_id.clone(),
        Timestamp::from_unix_millis(1),
        payload,
    );
    let durable = ThreadEventBatch::new_durable(
        thread_id.clone(),
        SegmentMeta {
            segment_id: g.next_segment_id(),
            parent_segment_id: None,
        },
        vec![envelope],
    )
    .expect("durable batch");
    assert_no_forbidden_keys(&serde_json::to_value(&durable).expect("batch json"));
    let volatile = ThreadEventBatch::new_volatile(
        thread_id,
        vec![EventEnvelope::for_thread(
            g.next_bot_id(),
            g.next_thread_id(),
            Timestamp::from_unix_millis(2),
            EventPayload::TurnFailed(TurnFailedPayload {
                turn_id: g.next_turn_id(),
                error: TerminalErrorRef::non_retryable(None, "x"),
            }),
        )],
    );
    // The helper above intentionally uses a mismatched thread id and must reject it.
    assert!(volatile.is_err());
}

#[test]
fn inv_dom_2_segment_meta_only_on_durable_batches() {
    // INV-DOM-2: SegmentMeta is carried only by batches containing durable
    // events; pure volatile batches have segment = None.
    let g = generator();
    let thread_id = g.next_thread_id();
    let segment = SegmentMeta {
        segment_id: g.next_segment_id(),
        parent_segment_id: Some(g.next_segment_id()),
    };
    let durable_event = EventEnvelope::for_thread(
        g.next_bot_id(),
        thread_id.clone(),
        Timestamp::from_unix_millis(1),
        EventPayload::ThreadCreated(ThreadCreatedPayload {
            title: None,
            parent_thread_id: None,
            priority: 128,

            origin: agos_domain::ThreadOrigin::User,
            created_by_plugin: None,
        }),
    );
    let volatile_event = EventEnvelope::for_thread(
        g.next_bot_id(),
        thread_id.clone(),
        Timestamp::from_unix_millis(2),
        EventPayload::TurnTextDelta(TurnTextDeltaPayload {
            turn_id: g.next_turn_id(),
            reply_message_id: g.next_message_id(),
            block_index: 0,
            delta: "x".to_owned(),
        }),
    );

    let durable = ThreadEventBatch::new_durable(
        thread_id.clone(),
        segment.clone(),
        vec![durable_event.clone()],
    )
    .expect("durable batch");
    assert!(durable.is_durable());
    assert!(!durable.is_pure_volatile());
    let durable_json = serde_json::to_value(&durable).expect("json");
    assert_eq!(
        durable_json["segment"]
            .as_object()
            .expect("segment object")
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        vec!["parent_segment_id", "segment_id"]
    );
    let round_trip: ThreadEventBatch = serde_json::from_value(durable_json).expect("round trip");
    assert_eq!(round_trip, durable);

    let volatile = ThreadEventBatch::new_volatile(thread_id.clone(), vec![volatile_event.clone()])
        .expect("volatile batch");
    assert!(!volatile.is_durable());
    assert!(volatile.is_pure_volatile());
    assert!(volatile.segment.is_none());
    let volatile_json = serde_json::to_value(&volatile).expect("json");
    assert!(volatile_json["segment"].is_null());

    assert_eq!(
        ThreadEventBatch::new_durable(
            thread_id.clone(),
            segment.clone(),
            vec![volatile_event.clone()]
        ),
        Err(BatchError::DurableEventMissing)
    );
    assert_eq!(
        ThreadEventBatch::new_volatile(thread_id.clone(), vec![durable_event.clone()]),
        Err(BatchError::SegmentMissingForDurable)
    );
    let mixed = ThreadEventBatch::new_durable(
        thread_id.clone(),
        segment.clone(),
        vec![durable_event.clone(), volatile_event.clone()],
    )
    .expect("mixed durable batch");
    assert_eq!(mixed.durable_events().count(), 1);

    let mut invalid_null_segment = serde_json::to_value(&durable).expect("json");
    invalid_null_segment["segment"] = Value::Null;
    assert!(serde_json::from_value::<ThreadEventBatch>(invalid_null_segment).is_err());

    let mut invalid_segment_on_volatile = serde_json::to_value(&volatile).expect("json");
    invalid_segment_on_volatile["segment"] = serde_json::to_value(&segment).expect("segment");
    assert!(serde_json::from_value::<ThreadEventBatch>(invalid_segment_on_volatile).is_err());
}

#[test]
fn inv_dom_3_durable_and_volatile_partition_all_event_kinds() {
    // INV-DOM-3: events are strictly partitioned into durable and volatile;
    // volatile events are never persisted and are rejected by durable-only helpers.
    let g = generator();
    let payloads = sample_payloads(&g);
    assert_eq!(payloads.len(), EventKind::ALL.len());
    let listed: std::collections::BTreeSet<&str> = payloads
        .iter()
        .map(|(kind, _)| kind.as_str())
        .chain(EventKind::ALL.iter().map(|kind| kind.as_str()))
        .collect();
    assert_eq!(listed.len(), EventKind::ALL.len());
    assert_eq!(
        DURABLE_EVENT_KINDS.len() + VOLATILE_EVENT_KINDS.len(),
        EventKind::ALL.len()
    );
    for kind in EventKind::ALL {
        assert_ne!(kind.is_durable(), kind.is_volatile());
        match kind.durability() {
            Durability::Durable => assert!(DURABLE_EVENT_KINDS.contains(&kind)),
            Durability::Volatile => assert!(VOLATILE_EVENT_KINDS.contains(&kind)),
        }
        let parsed = EventKind::parse(kind.as_str()).expect("parse kind");
        assert_eq!(parsed, kind);
        assert_eq!(kind.to_string(), kind.as_str());
    }
    let payload_by_kind: BTreeMap<EventKind, EventPayload> = payloads.into_iter().collect();
    let durable_expected = [
        "thread.created",
        "thread.forked",
        "thread.hook_executed",
        "thread.core_state_updated",
        "thread.terminated",
        "thread.deleted",
        "bot.created",
        "bot.deleted",
        "bot.plugin_registered",
        "bot.plugin_unregistered",
        "inbox.enqueued",
        "inbox.delivered",
        "inbox.cancelled",
        "inbox.delivery.changed",
        "model.requested",
        "model.responded",
        "model.failed",
        "message.appended",
        "step.checkpointed",
        "execution.interrupted",
        "turn.resumed",
        "tool.call.started",
        "tool.call.completed",
        "tool.call.failed",
        "job.started",
        "job.backgrounded",
        "job.completed",
        "job.wait_consumed",
    ];
    let volatile_expected = [
        "turn.started",
        "turn.block.started",
        "turn.text.delta",
        "turn.completed",
        "turn.failed",
        "tool.progress",
    ];
    let durable: std::collections::BTreeSet<&str> = DURABLE_EVENT_KINDS
        .iter()
        .map(|kind| kind.as_str())
        .collect();
    let volatile: std::collections::BTreeSet<&str> = VOLATILE_EVENT_KINDS
        .iter()
        .map(|kind| kind.as_str())
        .collect();
    assert_eq!(durable, durable_expected.into_iter().collect());
    assert_eq!(volatile, volatile_expected.into_iter().collect());
    assert_eq!(payload_by_kind.len(), EventKind::ALL.len());
}

#[test]
fn inv_dom_4_tool_call_events_have_no_waitability_field() {
    // INV-DOM-4: tool.call.* payloads carry no waitability field.
    let g = generator();
    for (kind, payload) in sample_payloads(&g) {
        if !kind.as_str().starts_with("tool.call.") {
            continue;
        }
        let envelope = envelope_for_payload(&g, kind, payload.clone());
        let value = serde_json::to_value(&envelope).expect("serialize");
        let text = value.to_string().to_lowercase();
        assert!(!text.contains("waitab"), "{kind} leaked waitability");
        assert_no_forbidden_keys(&value);
        let round_trip: EventEnvelope = serde_json::from_value(value).expect("round trip");
        assert_eq!(round_trip, envelope);
    }
}

#[test]
fn inv_dom_5_bot_events_use_threadless_bot_event_batches() {
    // INV-DOM-5: bot events use BotEventBatch envelopes with thread_id = None.
    let g = generator();
    let bot_id = g.next_bot_id();
    let created = EventEnvelope::for_bot(
        bot_id.clone(),
        Timestamp::from_unix_millis(1),
        EventPayload::BotCreated(BotCreatedPayload {
            name: Some("bot".to_owned()),
            priority: 128,
            plugins: Vec::new(),
        }),
    );
    let deleted = EventEnvelope::for_bot(
        bot_id.clone(),
        Timestamp::from_unix_millis(2),
        EventPayload::BotDeleted(BotDeletedPayload { reason: None }),
    );
    assert!(created.thread_id.is_none());
    assert!(deleted.thread_id.is_none());
    let batch = BotEventBatch::new(bot_id.clone(), vec![created.clone(), deleted.clone()])
        .expect("bot batch");
    let value = serde_json::to_value(&batch).expect("json");
    assert_eq!(value["bot_id"], json!(bot_id.as_str()));
    assert!(value["events"][0]["thread_id"].is_null());
    let round_trip: BotEventBatch = serde_json::from_value(value).expect("round trip");
    assert_eq!(round_trip, batch);

    let threaded = EventEnvelope::for_thread(
        bot_id.clone(),
        g.next_thread_id(),
        Timestamp::from_unix_millis(3),
        EventPayload::BotCreated(BotCreatedPayload {
            name: None,
            priority: 1,
            plugins: Vec::new(),
        }),
    );
    assert_eq!(
        BotEventBatch::new(bot_id.clone(), vec![threaded]),
        Err(BatchError::BotEnvelopeHasThreadId)
    );
    let non_bot = EventEnvelope::for_thread(
        bot_id.clone(),
        g.next_thread_id(),
        Timestamp::from_unix_millis(4),
        EventPayload::ThreadDeleted(ThreadDeletedPayload { reason: None }),
    );
    assert_eq!(
        BotEventBatch::new(bot_id.clone(), vec![non_bot]),
        Err(BatchError::NonBotEventInBotBatch)
    );
    let mut invalid = serde_json::to_value(&batch).expect("json");
    invalid["events"][0]["thread_id"] = json!("thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b");
    assert!(serde_json::from_value::<BotEventBatch>(invalid).is_err());
}

#[test]
fn shared_domain_types_round_trip_and_tolerate_unknown_fields() {
    let g = generator();
    let bot_id = g.next_bot_id();
    let thread_id = g.next_thread_id();
    let root = RootTurnKey {
        thread_id: thread_id.clone(),
        trigger_message_id: g.next_message_id(),
    };
    let settled = TurnSettled {
        bot_id: bot_id.clone(),
        thread_id: thread_id.clone(),
        root: root.clone(),
        turn_ids: vec![g.next_turn_id()],
        trigger_message_id: root.trigger_message_id.clone(),
        final_reply_message_id: Some(g.next_message_id()),
        message_ids: vec![g.next_message_id()],
        tool_call_ids: vec![g.next_tool_call_id()],
        outcome: TurnOutcome::Completed,
        task_tag: Some(TaskTag::new("collector")),

        origin: agos_domain::ThreadOrigin::User,
    };
    let value = serde_json::to_value(&settled).expect("settled json");
    assert_eq!(
        serde_json::from_value::<TurnSettled>(value).expect("round trip"),
        settled
    );
    assert_eq!(
        serde_json::to_string(&TaskTag::new("collector")).expect("tag"),
        "\"collector\""
    );

    let snapshot = sample_job_snapshot(&g);
    let snapshot_value = serde_json::to_value(&snapshot).expect("snapshot json");
    assert!(!snapshot_value.to_string().to_lowercase().contains("output"));
    assert_eq!(
        serde_json::from_value::<JobSnapshot>(snapshot_value).expect("round trip"),
        snapshot
    );
    assert_eq!(
        TurnOutcome::Failed,
        serde_json::from_str("\"failed\"").expect("outcome")
    );
    let err = TerminalErrorRef::non_retryable(Some("x".to_owned()), "m");
    assert!(!err.retryable);

    for reason in [
        FinishReason::Stop,
        FinishReason::Length,
        FinishReason::ToolCalls,
        FinishReason::ContentFilter,
        FinishReason::Error,
        FinishReason::Unknown,
    ] {
        assert_eq!(
            reason.as_str().parse::<FinishReason>().expect("parse"),
            reason
        );
    }
    assert!("vendor_specific".parse::<FinishReason>().is_err());

    let provenance = Provenance::Model {
        driver: "mock".to_owned(),
        model: "script".to_owned(),
    };
    let message = Message::from_parts(
        g.next_message_id(),
        thread_id.clone(),
        MessageSource::User,
        Some(ItemType::User),
        vec![ContentBlock::text("hello", provenance.clone())],
        true,
        "dedup",
        Some(JsonValue::from("metadata")),
        Timestamp::from_unix_millis(7),
    );
    let message_value = serde_json::to_value(&message).expect("message json");
    assert_eq!(
        serde_json::from_value::<Message>(message_value).expect("round trip"),
        message
    );

    let inbox_item = InboxItem::new(
        g.next_message_id(),
        ItemType::Synthetic,
        Delivery::Queue,
        false,
        MessageSource::System,
        vec![ContentBlock::text("note", provenance)],
        "dedup",
        Timestamp::from_unix_millis(9),
    );
    let inbox_value = serde_json::to_value(&inbox_item).expect("inbox json");
    assert_eq!(inbox_value["type"], json!("synthetic"));
    assert_eq!(
        serde_json::from_value::<InboxItem>(inbox_value).expect("round trip"),
        inbox_item
    );

    // Unknown fields are tolerated at both envelope and payload levels.
    let envelope = EventEnvelope::for_thread(
        bot_id,
        thread_id,
        Timestamp::from_unix_millis(5),
        EventPayload::ModelFailed(ModelFailedPayload {
            turn_id: g.next_turn_id(),
            trigger_message_id: g.next_message_id(),
            reply_message_id: g.next_message_id(),
            error: err,
        }),
    );
    let mut envelope_value = serde_json::to_value(&envelope).expect("json");
    envelope_value["future_field"] = json!(true);
    envelope_value["payload"]["future_payload_field"] = json!("ignored");
    let round_trip: EventEnvelope = serde_json::from_value(envelope_value).expect("tolerant");
    assert_eq!(round_trip, envelope);
}

#[test]
fn deterministic_ids_have_prefixes_and_parse_strictly() {
    let g = generator();
    let first = generator();
    assert_eq!(g.next_bot_id(), first.next_bot_id());
    assert_eq!(g.next_thread_id(), first.next_thread_id());
    assert_eq!(g.next_message_id(), first.next_message_id());
    assert_eq!(g.next_turn_id(), first.next_turn_id());
    assert_eq!(g.next_subagent_id(), first.next_subagent_id());
    assert_eq!(g.next_tool_call_id(), first.next_tool_call_id());
    assert_eq!(g.next_subscription_id(), first.next_subscription_id());
    assert_eq!(g.next_segment_id(), first.next_segment_id());
    assert_eq!(g.next_gate_id(), first.next_gate_id());

    let dyn_ids: &dyn IdGenerator = &DeterministicIdGenerator::new(1);
    assert!(dyn_ids.next_bot_id().as_str().starts_with("bot_"));
    assert!(dyn_ids.next_thread_id().as_str().starts_with("thr_"));
    assert!(dyn_ids.next_message_id().as_str().starts_with("msg_"));
    assert!(dyn_ids.next_turn_id().as_str().starts_with("turn_"));
    assert!(dyn_ids.next_subagent_id().as_str().starts_with("sub_"));
    assert!(dyn_ids.next_tool_call_id().as_str().starts_with("call_"));
    assert!(
        dyn_ids
            .next_subscription_id()
            .as_str()
            .starts_with("subscription_")
    );
    assert!(dyn_ids.next_segment_id().as_str().starts_with("seg_"));
    assert!(dyn_ids.next_gate_id().as_str().starts_with("gat_"));
    assert!(GateId::parse("seg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b").is_err());
    assert!(BotId::parse("bot_0190a1b2-c3d4-4e5f-8a9b-0c1d2e3f4a5b").is_err());
}
