//! Domain event envelope/payload serde contract tests.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/protocol.md

use agos_domain::events::{
    BotCreatedPayload, BotDeletedPayload, ContentBlockPayload, CopiedFrom, DeliveryPayload,
    ErrorPayload, EventEnvelope, EventKind, EventPayload, ExecutionInterruptedPayload,
    InboxCancelReasonPayload, InboxCancelledPayload, InboxDeliveredPayload,
    InboxDeliveryChangedPayload, InboxEnqueuedPayload, InboxItemPayload, ItemTypePayload,
    JobBackgroundedPayload, JobCompletedPayload, JobCompletedStatusPayload, JobStartedPayload,
    JobTypePayload, JobWaitConsumedPayload, MessagePayload, MessageSourcePayload,
    ModelFailedPayload, ModelRequestPayload, ModelResponsePayload, ProvenancePayload,
    ReferencedBackgroundJobPayload, StepCheckpointPayload, ThreadCreatedPayload,
    ThreadForkedCopiedPayload, ThreadForkedPayload, ThreadTombstonePayload,
    TombstoneCauseKindPayload, TombstoneCausePayload, TombstoneOperationPayload,
    ToolCallCompletedPayload, ToolCallFailedPayload, ToolCallStartedPayload,
    ToolCompletedStatusPayload, TurnBlockStartedPayload, TurnCompletedPayload, TurnFailedPayload,
    TurnResumedPayload, TurnStartedPayload, TurnTextDeltaPayload,
};
use agos_domain::{BotId, DeterministicIdGenerator, IdGenerator, JsonValue, ThreadId, Timestamp};
use std::collections::BTreeMap;

const ALL_EVENT_KINDS: [EventKind; 29] = [
    EventKind::BotCreated,
    EventKind::ThreadCreated,
    EventKind::ThreadForked,
    EventKind::InboxEnqueued,
    EventKind::InboxDelivered,
    EventKind::InboxCancelled,
    EventKind::InboxDeliveryChanged,
    EventKind::ModelRequested,
    EventKind::ModelResponded,
    EventKind::ModelFailed,
    EventKind::MessageAppended,
    EventKind::StepCheckpointed,
    EventKind::ExecutionInterrupted,
    EventKind::TurnResumed,
    EventKind::ToolCallStarted,
    EventKind::ToolCallCompleted,
    EventKind::ToolCallFailed,
    EventKind::JobStarted,
    EventKind::JobBackgrounded,
    EventKind::JobCompleted,
    EventKind::JobWaitConsumed,
    EventKind::BotDeleted,
    EventKind::ThreadTerminated,
    EventKind::ThreadDeleted,
    EventKind::TurnStarted,
    EventKind::TurnBlockStarted,
    EventKind::TurnTextDelta,
    EventKind::TurnCompleted,
    EventKind::TurnFailed,
];

fn json_object(entries: &[(&str, JsonValue)]) -> JsonValue {
    JsonValue::Object(
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect::<BTreeMap<_, _>>(),
    )
}

fn sample_error() -> ErrorPayload {
    ErrorPayload {
        agos_code: "cancelled".to_owned(),
        message: "stopped".to_owned(),
        retryable: false,
    }
}

fn sample_message() -> MessagePayload {
    MessagePayload {
        id: "msg_0190a1b2-c3d4-7e5f-8a9b-000000000001".to_owned(),
        thread_id: "thr_0190a1b2-c3d4-7e5f-8a9b-000000000002".to_owned(),
        item_type: Some(ItemTypePayload::User),
        source: MessageSourcePayload::Client {
            client_id: "cli".to_owned(),
        },
        content: vec![
            ContentBlockPayload::Text {
                text: "hello".to_owned(),
                provenance: ProvenancePayload::Client {
                    client_id: "cli".to_owned(),
                },
            },
            ContentBlockPayload::ToolCall {
                call_id: "call_0190a1b2-c3d4-7e5f-8a9b-000000000003".to_owned(),
                name: "fake_echo".to_owned(),
                input: json_object(&[("text", JsonValue::String("hi".to_owned()))]),
                provenance: ProvenancePayload::Model {
                    driver: "mock".to_owned(),
                    model: "script".to_owned(),
                },
            },
            ContentBlockPayload::ToolResult {
                call_id: "call_0190a1b2-c3d4-7e5f-8a9b-000000000003".to_owned(),
                content: "hi".to_owned(),
                is_error: false,
                provenance: ProvenancePayload::Tool {
                    name: "fake_echo".to_owned(),
                },
            },
        ],
        wake: true,
        dedup_key: "msg_0190a1b2-c3d4-7e5f-8a9b-000000000001".to_owned(),
        metadata: Some(json_object(&[(
            "source",
            JsonValue::String("test".to_owned()),
        )])),
        created_at: 11,
    }
}

fn sample_inbox_item() -> InboxItemPayload {
    InboxItemPayload {
        id: "msg_0190a1b2-c3d4-7e5f-8a9b-000000000004".to_owned(),
        item_type: ItemTypePayload::Synthetic,
        delivery: DeliveryPayload::Steer,
        wake: false,
        source: MessageSourcePayload::System,
        content: vec![ContentBlockPayload::Text {
            text: "notice".to_owned(),
            provenance: ProvenancePayload::System,
        }],
        dedup_key: "dedup-4".to_owned(),
        metadata: Some(json_object(&[(
            "notice",
            JsonValue::String("restart".to_owned()),
        )])),
        created_at: 12,
    }
}

fn sample_payload(kind: EventKind) -> EventPayload {
    match kind {
        EventKind::BotCreated => EventPayload::BotCreated(BotCreatedPayload {
            name: Some("bot".to_owned()),
            priority: 128,
        }),
        EventKind::ThreadCreated => EventPayload::ThreadCreated(ThreadCreatedPayload {
            title: Some("main".to_owned()),
            parent_thread_id: Some("thr_parent".to_owned()),
            priority: 129,
        }),
        EventKind::ThreadForked => EventPayload::ThreadForked(ThreadForkedPayload {
            source_thread_id: "thr_source".to_owned(),
            referenced_background_jobs: vec![ReferencedBackgroundJobPayload {
                job_id: "call_job".to_owned(),
                call_id: "call_job".to_owned(),
                tool_name: "fake_shell".to_owned(),
                job_type: JobTypePayload::Shell,
                status: "running".to_owned(),
                child_thread_id: None,
                description: Some("desc".to_owned()),
            }],
            copied: Some(ThreadForkedCopiedPayload { event_count: 1 }),
        }),
        EventKind::InboxEnqueued => EventPayload::InboxEnqueued(InboxEnqueuedPayload {
            item: sample_inbox_item(),
        }),
        EventKind::InboxDelivered => EventPayload::InboxDelivered(InboxDeliveredPayload {
            inbox_id: "msg_0190a1b2-c3d4-7e5f-8a9b-000000000001".to_owned(),
            item_type: ItemTypePayload::User,
            message: sample_message(),
        }),
        EventKind::InboxCancelled => EventPayload::InboxCancelled(InboxCancelledPayload {
            inbox_id: "msg_0190a1b2-c3d4-7e5f-8a9b-000000000001".to_owned(),
            reason: InboxCancelReasonPayload::WaitConsumed,
        }),
        EventKind::InboxDeliveryChanged => {
            EventPayload::InboxDeliveryChanged(InboxDeliveryChangedPayload {
                inbox_id: "msg_0190a1b2-c3d4-7e5f-8a9b-000000000001".to_owned(),
                delivery: DeliveryPayload::Queue,
            })
        }
        EventKind::ModelRequested => EventPayload::ModelRequested(ModelRequestPayload {
            turn_id: "turn_1".to_owned(),
            trigger_message_id: "msg_1".to_owned(),
            reply_message_id: "msg_2".to_owned(),
            message_ids: vec!["msg_1".to_owned()],
        }),
        EventKind::ModelResponded => EventPayload::ModelResponded(ModelResponsePayload {
            turn_id: "turn_1".to_owned(),
            reply_message_id: "msg_2".to_owned(),
            content: vec![ContentBlockPayload::Text {
                text: "done".to_owned(),
                provenance: ProvenancePayload::Model {
                    driver: "mock".to_owned(),
                    model: "script".to_owned(),
                },
            }],
            finish_reason: agos_domain::FinishReason::Stop,
            usage: Some(json_object(&[("input_tokens", JsonValue::Integer(1))])),
        }),
        EventKind::ModelFailed => EventPayload::ModelFailed(ModelFailedPayload {
            turn_id: "turn_1".to_owned(),
            trigger_message_id: "msg_1".to_owned(),
            reply_message_id: "msg_2".to_owned(),
            error: sample_error(),
        }),
        EventKind::MessageAppended => EventPayload::MessageAppended(sample_message()),
        EventKind::StepCheckpointed => EventPayload::StepCheckpointed(StepCheckpointPayload {
            turn_id: "turn_1".to_owned(),
            reply_message_id: "msg_2".to_owned(),
            consumed_message_ids: vec!["msg_1".to_owned()],
        }),
        EventKind::ExecutionInterrupted => {
            EventPayload::ExecutionInterrupted(ExecutionInterruptedPayload {
                reason: "user".to_owned(),
            })
        }
        EventKind::TurnResumed => EventPayload::TurnResumed(TurnResumedPayload {
            trigger_message_id: "msg_1".to_owned(),
            attempt: 1,
        }),
        EventKind::ToolCallStarted => EventPayload::ToolCallStarted(ToolCallStartedPayload {
            call_id: "call_1".to_owned(),
            turn_id: "turn_1".to_owned(),
            reply_message_id: "msg_2".to_owned(),
            provider_call_id: Some("provider_1".to_owned()),
            tool_name: "fake_echo".to_owned(),
            input: json_object(&[("text", JsonValue::String("hi".to_owned()))]),
            idempotency_key: "call_1".to_owned(),
            attempt: 1,
        }),
        EventKind::ToolCallCompleted => EventPayload::ToolCallCompleted(ToolCallCompletedPayload {
            call_id: "call_1".to_owned(),
            status: ToolCompletedStatusPayload::Ok,
            result: Some(json_object(&[("text", JsonValue::String("hi".to_owned()))])),
            error: None,
            duration_ms: 5,
        }),
        EventKind::ToolCallFailed => EventPayload::ToolCallFailed(ToolCallFailedPayload {
            call_id: "call_1".to_owned(),
            error: sample_error(),
        }),
        EventKind::JobStarted => EventPayload::JobStarted(JobStartedPayload {
            job_id: "call_2".to_owned(),
            call_id: "call_2".to_owned(),
            turn_id: "turn_1".to_owned(),
            reply_message_id: "msg_2".to_owned(),
            tool_name: "fake_shell".to_owned(),
            job_type: JobTypePayload::Subagent,
            description: Some("desc".to_owned()),
            input: json_object(&[("command", JsonValue::String("echo hi".to_owned()))]),
            background: true,
            notification_id: Some("msg_notify".to_owned()),
            child_thread_id: Some("thr_child".to_owned()),
        }),
        EventKind::JobBackgrounded => EventPayload::JobBackgrounded(JobBackgroundedPayload {
            job_id: "call_2".to_owned(),
            notification_id: "msg_notify".to_owned(),
        }),
        EventKind::JobCompleted => EventPayload::JobCompleted(JobCompletedPayload {
            job_id: "call_2".to_owned(),
            status: JobCompletedStatusPayload::Completed,
            result: Some(json_object(&[(
                "output",
                JsonValue::String("hi".to_owned()),
            )])),
            output: Some("hi".to_owned()),
            error: None,
            timeout: Some(false),
            notification_suppressed_by_wait: Some(true),
        }),
        EventKind::JobWaitConsumed => EventPayload::JobWaitConsumed(JobWaitConsumedPayload {
            job_id: "call_2".to_owned(),
            wait_call_ids: vec!["call_3".to_owned()],
            notification_id: Some("msg_notify".to_owned()),
        }),
        EventKind::BotDeleted => EventPayload::BotDeleted(BotDeletedPayload {
            reason: Some("bye".to_owned()),
        }),
        EventKind::ThreadTerminated => EventPayload::ThreadTerminated(ThreadTombstonePayload {
            operation: TombstoneOperationPayload::Terminate,
            caused_by: TombstoneCausePayload {
                kind: TombstoneCauseKindPayload::ThreadTerminate,
                root_thread_id: Some("thr_root".to_owned()),
                bot_id: None,
            },
            reason: Some("stop".to_owned()),
            cancelled_open_turns: vec!["turn_1".to_owned()],
        }),
        EventKind::ThreadDeleted => EventPayload::ThreadDeleted(ThreadTombstonePayload {
            operation: TombstoneOperationPayload::Delete,
            caused_by: TombstoneCausePayload {
                kind: TombstoneCauseKindPayload::BotDelete,
                root_thread_id: None,
                bot_id: Some("bot_1".to_owned()),
            },
            reason: None,
            cancelled_open_turns: vec![],
        }),
        EventKind::TurnStarted => EventPayload::TurnStarted(TurnStartedPayload {
            turn_id: "turn_1".to_owned(),
            trigger_message_id: "msg_1".to_owned(),
            reply_message_id: "msg_2".to_owned(),
        }),
        EventKind::TurnBlockStarted => EventPayload::TurnBlockStarted(TurnBlockStartedPayload {
            turn_id: "turn_1".to_owned(),
            reply_message_id: "msg_2".to_owned(),
            block_index: 0,
            block_type: "text".to_owned(),
        }),
        EventKind::TurnTextDelta => EventPayload::TurnTextDelta(TurnTextDeltaPayload {
            turn_id: "turn_1".to_owned(),
            reply_message_id: "msg_2".to_owned(),
            block_index: 0,
            delta: "hi".to_owned(),
        }),
        EventKind::TurnCompleted => EventPayload::TurnCompleted(TurnCompletedPayload {
            turn_id: "turn_1".to_owned(),
            reply_message_id: "msg_2".to_owned(),
            message: sample_message(),
            finish_reason: agos_domain::FinishReason::Stop,
            usage: Some(json_object(&[("output_tokens", JsonValue::Integer(2))])),
        }),
        EventKind::TurnFailed => EventPayload::TurnFailed(TurnFailedPayload {
            turn_id: "turn_1".to_owned(),
            error: sample_error(),
        }),
    }
}

fn sample_envelope(kind: EventKind) -> EventEnvelope {
    let mut ids = DeterministicIdGenerator::new(7);
    let bot_id: BotId = ids.next_bot_id();
    let thread_id: ThreadId = ids.next_thread_id();
    EventEnvelope {
        kind,
        bot_id,
        thread_id: Some(thread_id),
        payload: sample_payload(kind),
        created_at: Timestamp::from_unix_millis(123),
        copied_from: if kind == EventKind::MessageAppended {
            Some(CopiedFrom {
                source_thread_id: {
                    let mut ids = DeterministicIdGenerator::new(8);
                    ids.next_thread_id()
                },
            })
        } else {
            None
        },
    }
}

#[test]
fn inv_repo_2_all_event_kind_envelopes_round_trip_with_exact_payload_kind() {
    // INV-REPO-2: every durable and ephemeral EventKind round-trips through
    // serde with EventEnvelope.kind matching payload.kind() exactly.
    for kind in ALL_EVENT_KINDS {
        let envelope = sample_envelope(kind);
        assert_eq!(envelope.kind, kind);
        assert_eq!(envelope.payload.kind(), kind);
        assert_eq!(EventKind::parse(kind.as_str()).expect("kind parse"), kind);
        assert_eq!(
            envelope.kind.durability(),
            if kind.is_ephemeral() {
                agos_domain::Durability::Ephemeral
            } else {
                agos_domain::Durability::Durable
            }
        );
        let value = serde_json::to_value(&envelope).expect("serialize envelope");
        assert_eq!(
            value["kind"],
            serde_json::Value::String(kind.as_str().to_owned())
        );
        assert!(value["payload"].is_object());
        let decoded: EventEnvelope = serde_json::from_value(value).expect("deserialize envelope");
        assert_eq!(decoded.kind, kind);
        assert_eq!(decoded.payload.kind(), kind);
        assert_eq!(decoded, envelope);
    }
}

#[test]
fn inv_repo_2_envelope_deserialization_dispatches_by_kind_not_untagged_guess() {
    // INV-REPO-2: thread.created must never decode as BotCreated; payload
    // fields are parsed using the exact envelope kind discriminator.
    let mut ids = DeterministicIdGenerator::new(1);
    let thread_envelope = EventEnvelope {
        kind: EventKind::ThreadCreated,
        bot_id: ids.next_bot_id(),
        thread_id: Some(ids.next_thread_id()),
        payload: EventPayload::ThreadCreated(ThreadCreatedPayload {
            title: None,
            parent_thread_id: None,
            priority: 128,
        }),
        created_at: Timestamp::from_unix_millis(1),
        copied_from: None,
    };
    let value = serde_json::to_value(&thread_envelope).expect("serialize");
    assert_eq!(value["kind"], "thread.created");
    assert!(value["payload"].get("name").is_none());
    let decoded: EventEnvelope = serde_json::from_value(value).expect("decode");
    assert_eq!(decoded.payload.kind(), EventKind::ThreadCreated);
    assert!(matches!(decoded.payload, EventPayload::ThreadCreated(_)));

    let mut mismatch_thread = serde_json::to_value(&thread_envelope).expect("serialize");
    mismatch_thread["kind"] = serde_json::Value::String("bot.created".to_owned());
    assert!(serde_json::from_value::<EventEnvelope>(mismatch_thread).is_err());

    let mut mismatch_bot = serde_json::to_value(EventEnvelope {
        kind: EventKind::BotCreated,
        bot_id: ids.next_bot_id(),
        thread_id: None,
        payload: EventPayload::BotCreated(BotCreatedPayload {
            name: Some("x".to_owned()),
            priority: 128,
        }),
        created_at: Timestamp::from_unix_millis(1),
        copied_from: None,
    })
    .expect("serialize");
    mismatch_bot["kind"] = serde_json::Value::String("thread.created".to_owned());
    assert!(serde_json::from_value::<EventEnvelope>(mismatch_bot).is_err());
}

#[test]
fn inv_repo_2_envelope_rejects_unknown_kind_unknown_fields_and_missing_fields() {
    // INV-REPO-2: unknown kinds, unknown envelope/payload fields, and missing
    // required fields are explicit deserialization errors rather than guesses.
    let original =
        serde_json::to_value(sample_envelope(EventKind::BotCreated)).expect("serialize sample");

    let mut unknown_kind = original.clone();
    unknown_kind["kind"] = serde_json::Value::String("unknown.event".to_owned());
    assert!(serde_json::from_value::<EventEnvelope>(unknown_kind).is_err());

    let mut unknown_envelope_field = original.clone();
    unknown_envelope_field["extra"] = serde_json::Value::Bool(true);
    assert!(serde_json::from_value::<EventEnvelope>(unknown_envelope_field).is_err());

    let mut unknown_payload_field = original.clone();
    unknown_payload_field["payload"]["extra"] = serde_json::Value::Bool(true);
    assert!(serde_json::from_value::<EventEnvelope>(unknown_payload_field).is_err());

    let mut missing_payload_field = original;
    missing_payload_field["payload"]
        .as_object_mut()
        .expect("payload object")
        .remove("priority");
    assert!(serde_json::from_value::<EventEnvelope>(missing_payload_field).is_err());
}

#[test]
fn inv_repo_2_envelope_fork_payload_and_copied_marker_have_no_sequence_fields() {
    // INV-REPO-2: event envelopes and fork payloads serialize without
    // thread_seq/source_seq/boundary; legacy sequence fields are rejected.
    let envelope = sample_envelope(EventKind::ThreadForked);
    let value = serde_json::to_value(&envelope).expect("serialize fork envelope");
    assert!(value.get("thread_seq").is_none());
    assert!(value["payload"].get("boundary").is_none());
    assert_eq!(
        value["payload"]["copied"],
        serde_json::json!({"event_count": 1})
    );
    let copied_envelope = serde_json::to_value(sample_envelope(EventKind::MessageAppended))
        .expect("serialize copied envelope");
    assert_eq!(
        copied_envelope["copied_from"],
        serde_json::json!({"source_thread_id": DeterministicIdGenerator::new(8).next_thread_id()}),
    );
    let mut legacy_envelope = value.clone();
    legacy_envelope["thread_seq"] = serde_json::json!(1);
    assert!(serde_json::from_value::<EventEnvelope>(legacy_envelope).is_err());
    let mut legacy_copied = copied_envelope;
    legacy_copied["copied_from"]["source_seq"] = serde_json::json!(3);
    assert!(serde_json::from_value::<EventEnvelope>(legacy_copied).is_err());
    let mut legacy_forked = value.clone();
    legacy_forked["payload"]["boundary"] = serde_json::json!({"source_seq": 1});
    assert!(serde_json::from_value::<EventEnvelope>(legacy_forked).is_err());
    let mut legacy_copied_summary = value;
    legacy_copied_summary["payload"]["copied"]["first_source_seq"] = serde_json::json!(1);
    assert!(serde_json::from_value::<EventEnvelope>(legacy_copied_summary).is_err());
}
