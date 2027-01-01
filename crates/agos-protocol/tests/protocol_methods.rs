//! v0 method table, parameter validation, fork mapping and event pass-through tests.

use agos_domain::{
    ContentBlock, Delivery, DeterministicIdGenerator, EventEnvelope, EventPayload, IdGenerator,
    MessageId, MessageSource, Provenance, ThreadId, Timestamp, TurnId, TurnTextDeltaPayload,
};
use agos_protocol::*;
use serde_json::{Value, json};

fn ids() -> DeterministicIdGenerator {
    DeterministicIdGenerator::new(1_700_000_000_000)
}

fn sample_ids() -> (
    agos_domain::BotId,
    ThreadId,
    MessageId,
    agos_domain::SubscriptionId,
) {
    let g = ids();
    (
        g.next_bot_id(),
        g.next_thread_id(),
        g.next_message_id(),
        g.next_subscription_id(),
    )
}

#[test]
fn method_table_covers_every_v0_method_name() {
    let expected = [
        "v0.bot.create",
        "v0.bot.get",
        "v0.bot.delete",
        "v0.thread.create",
        "v0.thread.get",
        "v0.thread.send",
        "v0.thread.terminate",
        "v0.thread.delete",
        "v0.thread.interrupt",
        "v0.thread.background",
        "v0.thread.fork",
        "v0.thread.inbox",
        "v0.thread.inbox.cancel",
        "v0.thread.inbox.steer",
        "v0.thread.inbox.queue",
        "v0.thread.subscribe",
        "v0.thread.unsubscribe",
        "v0.scheduler.metrics",
    ];
    assert_eq!(Method::ALL.len(), expected.len());
    for (method, name) in Method::ALL.into_iter().zip(expected) {
        assert_eq!(method.name(), name);
        assert_eq!(Method::from_name(name), Some(method));
    }
    assert_eq!(Method::from_name("v0.thread.event"), None);
    assert_eq!(Method::from_name("unknown"), None);
}

#[test]
fn every_method_accepts_its_valid_params_and_rejects_bad_params() {
    let (bot_id, thread_id, message_id, _subscription_id) = sample_ids();
    let call_id = ids().next_tool_call_id();
    let valid: Vec<(Method, Value)> = vec![
        (Method::BotCreate, json!({})),
        (Method::BotGet, json!({ "bot_id": bot_id })),
        (Method::BotDelete, json!({ "bot_id": bot_id })),
        (Method::ThreadCreate, json!({ "bot_id": bot_id })),
        (Method::ThreadGet, json!({ "thread_id": thread_id })),
        (
            Method::ThreadSend,
            json!({ "thread_id": thread_id, "content": [
                ContentBlock::text("hello", Provenance::User)
            ] }),
        ),
        (Method::ThreadTerminate, json!({ "thread_id": thread_id })),
        (Method::ThreadDelete, json!({ "thread_id": thread_id })),
        (Method::ThreadInterrupt, json!({ "thread_id": thread_id })),
        (Method::ThreadBackground, json!({ "thread_id": thread_id })),
        (Method::ThreadFork, json!({ "thread_id": thread_id })),
        (Method::ThreadInbox, json!({ "thread_id": thread_id })),
        (
            Method::ThreadInboxCancel,
            json!({ "thread_id": thread_id, "inbox_id": message_id }),
        ),
        (
            Method::ThreadInboxSteer,
            json!({ "thread_id": thread_id, "inbox_id": message_id }),
        ),
        (
            Method::ThreadInboxQueue,
            json!({ "thread_id": thread_id, "inbox_id": message_id }),
        ),
        (Method::ThreadSubscribe, json!({ "thread_id": thread_id })),
        (Method::ThreadUnsubscribe, json!({ "thread_id": thread_id })),
        (Method::SchedulerMetrics, json!({})),
    ];
    assert_eq!(valid.len(), Method::ALL.len());
    for (method, params) in &valid {
        let call = Method::parse_call(method.name(), Some(params))
            .unwrap_or_else(|error| panic!("{} should parse: {error:?}", method.name()));
        assert_eq!(call.method, *method);
        let encoded = call.params.to_value().expect("params to value");
        assert!(encoded.is_object());
    }

    // Request wrapper route.
    let request = RpcRequest::new(
        RequestId::Number(1),
        "v0.thread.background",
        Some(json!({ "thread_id": thread_id })),
    );
    let call = MethodCall::from_request(&request).expect("request call");
    assert_eq!(call.method, Method::ThreadBackground);

    // Missing params on methods with required fields is invalid_params.
    for method in [
        Method::BotGet,
        Method::BotDelete,
        Method::ThreadCreate,
        Method::ThreadGet,
        Method::ThreadSend,
        Method::ThreadTerminate,
        Method::ThreadDelete,
        Method::ThreadInterrupt,
        Method::ThreadBackground,
        Method::ThreadFork,
        Method::ThreadInbox,
        Method::ThreadInboxCancel,
        Method::ThreadInboxSteer,
        Method::ThreadInboxQueue,
        Method::ThreadSubscribe,
        Method::ThreadUnsubscribe,
    ] {
        let error = Method::parse_call(method.name(), None).expect_err("missing params must fail");
        assert_eq!(
            error.error_code(),
            Some(ErrorCode::InvalidParams),
            "{}",
            method.name()
        );
        assert_eq!(error.code, -32602);
    }
    // Empty params methods accept absent/null/{} params.
    for method in [Method::BotCreate, Method::SchedulerMetrics] {
        for params in [None, Some(Value::Null)] {
            Method::parse_call(method.name(), params.as_ref())
                .unwrap_or_else(|error| panic!("{} optional params: {error:?}", method.name()));
        }
    }

    // Type/range errors.
    let over_priority = Method::parse_call("v0.bot.create", Some(&json!({ "priority": 300 })))
        .expect_err("priority out of u8 range");
    assert_eq!(over_priority.error_code(), Some(ErrorCode::InvalidParams));
    let wrong_type = Method::parse_call("v0.thread.get", Some(&json!({ "thread_id": 5 })))
        .expect_err("wrong id type");
    assert_eq!(wrong_type.error_code(), Some(ErrorCode::InvalidParams));
    let bad_id = Method::parse_call("v0.thread.get", Some(&json!({ "thread_id": "not-an-id" })))
        .expect_err("invalid domain id");
    assert_eq!(bad_id.error_code(), Some(ErrorCode::InvalidParams));
    let array_params = Method::parse_call("v0.scheduler.metrics", Some(&json!([])))
        .expect_err("array params not object");
    assert_eq!(array_params.error_code(), Some(ErrorCode::InvalidParams));
    let bad_content = Method::parse_call(
        "v0.thread.send",
        Some(&json!({ "thread_id": thread_id, "content": "text" })),
    )
    .expect_err("content must be array");
    assert_eq!(bad_content.error_code(), Some(ErrorCode::InvalidParams));

    // Unknown method error code.
    let unknown = Method::parse_call("v0.nope", None).expect_err("unknown method");
    assert_eq!(unknown.error_code(), Some(ErrorCode::MethodNotFound));
    assert_eq!(unknown.code, -32601);
    assert!(unknown.message.contains("v0.nope"));

    // Unknown fields are tolerated by typed DTOs.
    let tolerant = Method::parse_call(
        "v0.thread.fork",
        Some(&json!({
            "thread_id": thread_id,
            "title": "branch",
            "future_option": {"a": 1}
        })),
    )
    .expect("unknown field tolerated");
    match tolerant.params {
        MethodParams::ThreadFork(params) => {
            assert_eq!(params.thread_id, thread_id);
            assert_eq!(params.title.as_deref(), Some("branch"));
            assert_eq!(params.priority, None);
        }
        other => panic!("expected fork params, got {other:?}"),
    }

    // Background result roundtrip.
    let result = ThreadBackgroundResult {
        backgrounded: vec![call_id],
    };
    assert_eq!(
        serde_json::to_value(&result).expect("bg"),
        json!({"backgrounded": result.backgrounded})
    );
}

#[test]
fn thread_send_params_defaults_are_steer_wake_true_and_empty_dedup() {
    let (_, thread_id, _, _) = sample_ids();
    let params = ThreadSendParams {
        thread_id,
        content: vec![ContentBlock::text("hi", Provenance::User)],
        delivery: None,
        wake: None,
        dedup_key: None,
        metadata: None,
    };
    assert_eq!(params.resolved_delivery(), Delivery::Steer);
    assert!(params.resolved_wake());
    assert_eq!(params.resolved_dedup_key(), "");
    assert!(matches!(params.resolved_source(), MessageSource::User));

    let custom = ThreadSendParams {
        delivery: Some(Delivery::Queue),
        wake: Some(false),
        dedup_key: Some("k".to_owned()),
        ..params
    };
    assert_eq!(custom.resolved_delivery(), Delivery::Queue);
    assert!(!custom.resolved_wake());
    assert_eq!(custom.resolved_dedup_key(), "k");
}

#[test]
fn bot_create_priority_defaults_to_128_and_echoes_explicit_value() {
    let defaulted: BotCreateParams = serde_json::from_value(json!({})).expect("empty params parse");
    assert_eq!(defaulted.name, None);
    assert_eq!(defaulted.resolved_priority(), 128);
    let explicit: BotCreateParams =
        serde_json::from_value(json!({"name": "a", "priority": 7})).expect("explicit");
    assert_eq!(explicit.resolved_priority(), 7);
    assert_eq!(explicit.name.as_deref(), Some("a"));
}

#[test]
fn thread_fork_mapping_covers_title_priority_and_fixed_options() {
    let (_, thread_id, _, _) = sample_ids();
    let base = ThreadForkParams {
        thread_id: thread_id.clone(),
        title: None,
        priority: None,
    };
    let mapping = base.mapping(128);
    assert_eq!(mapping.priority, ForkPriority::EqualSource);
    assert_eq!(mapping.hint, None);
    assert_eq!(mapping.durability, ForkDurability::Durable);
    assert_eq!(mapping.ownership, ForkOwnership::SourceSubthread);
    assert_eq!(mapping.model_projection, ForkProjectionScope::Full);
    assert_eq!(mapping.tool_policy, ForkToolPolicy::All);
    assert_eq!(mapping.task_tag, None);

    let titled = ThreadForkParams {
        thread_id: thread_id.clone(),
        title: Some("investigate bug".to_owned()),
        priority: None,
    };
    let mapping = titled.mapping(128);
    assert_eq!(
        mapping.hint,
        Some(ForkHint {
            marker: "<agos_forked>".to_owned(),
            title: "investigate bug".to_owned(),
        })
    );
    assert_eq!(mapping.priority, ForkPriority::EqualSource);

    // Priority higher than source base clamps to source base (numerically >=).
    let too_high = ThreadForkParams {
        thread_id: thread_id.clone(),
        title: None,
        priority: Some(10),
    };
    assert_eq!(too_high.mapping(128).priority, ForkPriority::Fixed(128));
    let equal = ThreadForkParams {
        thread_id: thread_id.clone(),
        title: None,
        priority: Some(128),
    };
    assert_eq!(equal.mapping(128).priority, ForkPriority::Fixed(128));
    let lower = ThreadForkParams {
        thread_id: thread_id.clone(),
        title: None,
        priority: Some(200),
    };
    assert_eq!(lower.mapping(128).priority, ForkPriority::Fixed(200));

    // Parse params via the method table, including defaults and validation.
    let call = Method::parse_call("v0.thread.fork", Some(&json!({"thread_id": thread_id})))
        .expect("fork call");
    match call.params {
        MethodParams::ThreadFork(params) => {
            assert_eq!(params.thread_id, thread_id);
            assert_eq!(params.title, None);
            assert_eq!(params.priority, None);
        }
        other => panic!("unexpected params {other:?}"),
    }
    let invalid_priority = Method::parse_call(
        "v0.thread.fork",
        Some(&json!({"thread_id": thread_id, "priority": 256})),
    )
    .expect_err("priority must fit u8");
    assert_eq!(
        invalid_priority.error_code(),
        Some(ErrorCode::InvalidParams)
    );

    // Result shape is {thread}.
    let g = ids();
    let result = ThreadForkResult {
        thread: ThreadInfo {
            thread_id: thread_id.clone(),
            bot_id: g.next_bot_id(),
            parent_thread_id: Some(thread_id),
            title: Some("forked".to_owned()),
            priority: 128,
        },
    };
    let value = serde_json::to_value(&result).expect("result");
    assert!(value.get("thread").is_some());
    assert_eq!(value.as_object().expect("object").len(), 1);
    let parsed: ThreadForkResult = serde_json::from_value(value).expect("parse result");
    assert_eq!(parsed, result);
}

#[test]
fn inv_proto_1_subscribe_wire_carries_only_thread_and_subscription_ids() {
    // INV-PROTO-1: volatile subscription wire shapes use only thread_id for
    // subscribe/unsubscribe and return only {subscription_id, thread_id}; no
    // stream position or revision state fields exist.
    let (_, thread_id, _, subscription_id) = sample_ids();
    let subscribe = Method::parse_call(
        "v0.thread.subscribe",
        Some(&json!({"thread_id": thread_id})),
    )
    .expect("subscribe params");
    match subscribe.params {
        MethodParams::ThreadSubscribe(params) => {
            let value = serde_json::to_value(&params).expect("params value");
            assert_eq!(value.as_object().expect("object").len(), 1);
            assert_eq!(value["thread_id"], json!(thread_id));
        }
        other => panic!("unexpected params {other:?}"),
    }
    let unsubscribe = Method::parse_call(
        "v0.thread.unsubscribe",
        Some(&json!({"thread_id": thread_id})),
    )
    .expect("unsubscribe params");
    match unsubscribe.params {
        MethodParams::ThreadUnsubscribe(params) => {
            assert_eq!(params.thread_id, thread_id);
        }
        other => panic!("unexpected params {other:?}"),
    }
    let result = ThreadSubscribeResult {
        subscription_id,
        thread_id,
    };
    let value = serde_json::to_value(&result).expect("subscribe result");
    let object = value.as_object().expect("object");
    assert_eq!(object.len(), 2);
    assert!(object.contains_key("subscription_id"));
    assert!(object.contains_key("thread_id"));
    assert_eq!(value["thread_id"], json!(result.thread_id));
    assert_eq!(value["subscription_id"], json!(result.subscription_id));
    let parsed: ThreadSubscribeResult = serde_json::from_value(value).expect("parsed");
    assert_eq!(parsed, result);
}

#[test]
fn inv_proto_4_thread_event_passes_domain_event_verbatim_without_mapping() {
    // INV-PROTO-4: v0.thread.event outer wrapper is exactly
    // {subscription_id, thread_id, event}; event is raw domain serde JSON with
    // no field mapping, no sequence number, and unknown fields preserved.
    let g = ids();
    let bot_id = g.next_bot_id();
    let thread_id = g.next_thread_id();
    let reply_id = g.next_message_id();
    let turn_id: TurnId = g.next_turn_id();
    let subscription_id = g.next_subscription_id();
    let envelope = EventEnvelope::for_thread(
        bot_id,
        thread_id.clone(),
        Timestamp::from_unix_millis(1234),
        EventPayload::TurnTextDelta(TurnTextDeltaPayload {
            turn_id,
            reply_message_id: reply_id,
            block_index: 0,
            delta: "hello".to_owned(),
        }),
    );
    let domain_value = serde_json::to_value(&envelope).expect("domain event value");
    let mut event_with_unknown = domain_value.clone();
    event_with_unknown["future_extension"] = json!({"nested": [1, 2, 3]});
    let wrapper = ThreadEventNotification {
        subscription_id: subscription_id.clone(),
        thread_id: thread_id.clone(),
        event: event_with_unknown.clone(),
    };
    assert_eq!(wrapper.event, event_with_unknown);

    // Params object has exactly the three outer fields and no sequence field.
    let params = wrapper.to_params().expect("params");
    let params_object = params.as_object().expect("params object");
    assert_eq!(params_object.len(), 3);
    assert!(params_object.contains_key("subscription_id"));
    assert!(params_object.contains_key("thread_id"));
    assert!(params_object.contains_key("event"));
    assert_eq!(params["event"], event_with_unknown);

    // Wrapper builds a v0.thread.event notification and roundtrips as NDJSON.
    let notification = wrapper.to_notification().expect("notification");
    assert_eq!(notification.method, "v0.thread.event");
    let line = encode_line(&RpcMessage::Notification(notification.clone())).expect("line");
    let parsed = parse_line(line.trim_end_matches('\n')).expect("parse line");
    match parsed {
        RpcMessage::Notification(parsed_notification) => {
            let decoded =
                ThreadEventNotification::from_notification(&parsed_notification).expect("decode");
            assert_eq!(decoded, wrapper);
            assert_eq!(
                decoded.event["future_extension"],
                json!({"nested": [1, 2, 3]})
            );
        }
        other => panic!("expected notification, got {other:?}"),
    }

    // Domain EventEnvelope serialized through the helper is unchanged.
    let from_domain =
        ThreadEventNotification::from_domain_event(subscription_id, thread_id.clone(), &envelope)
            .expect("from domain");
    assert_eq!(from_domain.event, domain_value);
    assert!(
        !from_domain
            .event
            .as_object()
            .expect("object")
            .contains_key("seq")
    );

    // Wrong notification method/params fail validation.
    let wrong_method = RpcNotification::new("v0.other", Some(params.clone()));
    assert!(ThreadEventNotification::from_notification(&wrong_method).is_err());
    let missing_params = RpcNotification::new("v0.thread.event", None);
    assert!(ThreadEventNotification::from_notification(&missing_params).is_err());
}

#[test]
fn scheduler_metrics_result_wire_shape_roundtrips() {
    let result = SchedulerMetricsResult {
        queues: QueueMetricsDto {
            ready: 1,
            queued_for_slot: 2,
            retry_wait: 3,
            waiting_child: 4,
            by_priority: vec![
                PriorityCountDto {
                    priority: 10,
                    count: 1,
                },
                PriorityCountDto {
                    priority: 200,
                    count: 2,
                },
            ],
        },
        slots: SlotMetricsDto {
            global: SlotUsageDto { used: 1, limit: 4 },
            pools: vec![PoolSlotUsageDto {
                driver: "mock".to_owned(),
                model: "mock".to_owned(),
                used: 1,
                limit: 0,
            }],
        },
        threads: ThreadMetricsDto {
            running_model: 1,
            running_tools: 0,
            waiting_child: 1,
            blocked: 2,
            internal: 1,
            ephemeral: 1,
        },
        jobs: JobMetricsDto {
            running: 2,
            backgrounded: 1,
        },
        wait_ms: WaitMetricsDto {
            total: 100,
            max: 60,
            current_max: 40,
        },
        cancel_count: 1,
        interrupt_count: 2,
        retry_count: 3,
        admission_rejected: 4,
    };
    let value = serde_json::to_value(&result).expect("metrics value");
    assert_eq!(value["queues"]["by_priority"][0]["priority"], json!(10));
    assert_eq!(value["slots"]["pools"][0]["limit"], json!(0));
    assert_eq!(value["threads"]["internal"], json!(1));
    assert_eq!(value["threads"]["ephemeral"], json!(1));
    assert_eq!(value["wait_ms"]["current_max"], json!(40));
    let parsed: SchedulerMetricsResult = serde_json::from_value(value).expect("parse");
    assert_eq!(parsed, result);
    let call = Method::parse_call("v0.scheduler.metrics", Some(&json!({}))).expect("metrics");
    assert!(matches!(call.params, MethodParams::SchedulerMetrics(_)));
}

#[test]
fn empty_results_serialize_as_empty_objects_and_parse() {
    let value = serde_json::to_value(BotDeleteResult {}).expect("bot delete");
    assert_eq!(value, json!({}));
    let parsed: BotDeleteResult = serde_json::from_value(json!({"ignored": 1})).expect("parse");
    assert_eq!(parsed, BotDeleteResult {});
    let thread_delete: ThreadDeleteResult = serde_json::from_value(json!({})).expect("parse");
    assert_eq!(thread_delete, ThreadDeleteResult {});
    assert_eq!(
        serde_json::to_value(ThreadUnsubscribeResult {}).expect("unsubscribe"),
        json!({})
    );
}
