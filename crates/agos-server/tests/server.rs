//! End-to-end server tests over UDS using the protocol client and raw sockets.
//!
//! Spec: docs/architecture/protocol.md, docs/architecture/kernel.md,
//! docs/architecture/persistence.md

mod common;

use agos_client::{
    APP_NOT_FOUND, BotCreateParams, BotGetParams, Client, ClientError, ContentBlockDto,
    MessageSourceDto, ProvenanceDto, RpcErrorDetails, Subscription, ThreadCreateParams,
    ThreadEventDto, ThreadEventParams, ThreadGetParams, ThreadSendResult, ThreadSubscribeParams,
    ThreadUnsubscribeParams, ThreadUnsubscribeResult,
};
use agos_domain::{
    Bot, BotId, ContentBlock, DeterministicIdGenerator, EventKind, FinishReason, MessageId,
    MessageSource, Provenance, Thread, ThreadId, Timestamp,
};
use agos_kernel::Clock;
use agos_server::{Server, ServerPorts};
use agos_storage::{EventQuery, Storage};
use agos_testkit::{
    BOT_ID, ChildGuard, MESSAGE_ID, SUBSCRIPTION_ID, THREAD_ID, TURN_ID, TempDir,
    mock_error_script, mock_response_script, thread_send_params, wait_until, write_file,
};
use common::events::{
    append_bot_created, append_inbox_delivered, append_inbox_enqueued, append_model_requested,
    append_thread_created,
};
use common::{config_for, start_config, start_server, test_ports};
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(5);

fn connect(server: &Server) -> Client {
    Client::connect(server.socket_path()).expect("connect client")
}

fn create_bot_thread(client: &Client) -> (String, String) {
    let bot = client
        .bot_create(&BotCreateParams {
            name: Some("assistant".to_owned()),
        })
        .expect("bot.create")
        .bot;
    let thread = client
        .thread_create(&ThreadCreateParams {
            bot_id: bot.id.clone(),
            title: Some("main".to_owned()),
        })
        .expect("thread.create")
        .thread;
    (bot.id, thread.id)
}

fn send_text(
    client: &Client,
    thread_id: &str,
    text: &str,
    wake: Option<bool>,
    dedup_key: Option<&str>,
) -> ThreadSendResult {
    client
        .thread_send(&thread_send_params(thread_id, text, wake, dedup_key))
        .expect("thread.send")
}

fn subscribe_live(client: &Client, thread_id: &str) -> Subscription {
    let subscription = client.subscribe(thread_id).expect("subscribe");
    assert_eq!(subscription.thread_id(), thread_id);
    assert!(subscription.subscription_id().starts_with("subscription_"));
    let result_line =
        String::from_utf8(agos_client::encode_line(subscription.result()).expect("encode result"))
            .expect("valid utf8");
    assert!(!result_line.contains("cursor"));
    subscription
}

fn next_event_params(subscription: &Subscription) -> ThreadEventParams {
    subscription
        .next_event_timeout(TIMEOUT)
        .expect("subscription event")
}

fn is_turn_event(event: &ThreadEventDto) -> bool {
    matches!(
        event,
        ThreadEventDto::TurnStarted { .. }
            | ThreadEventDto::TurnBlockStarted { .. }
            | ThreadEventDto::TurnTextDelta { .. }
            | ThreadEventDto::TurnCompleted { .. }
            | ThreadEventDto::TurnFailed { .. }
    )
}

fn collect_turn_events(subscription: &Subscription) -> Vec<ThreadEventParams> {
    let mut events = Vec::new();
    loop {
        let params = next_event_params(subscription);
        let terminal = matches!(
            params.event,
            ThreadEventDto::TurnCompleted { .. } | ThreadEventDto::TurnFailed { .. }
        );
        if is_turn_event(&params.event) {
            events.push(params);
        }
        if terminal {
            return events;
        }
    }
}

fn collect_turn_raw_events(subscription: &Subscription) -> Vec<ThreadEventParams> {
    let mut events = Vec::new();
    loop {
        let params = next_event_params(subscription);
        let terminal = matches!(
            params.event,
            ThreadEventDto::TurnCompleted { .. } | ThreadEventDto::TurnFailed { .. }
        );
        events.push(params);
        if terminal {
            return events;
        }
    }
}

fn assert_rpc_error(
    error: &ClientError,
    code: i32,
    agos_code: Option<&str>,
    retryable: Option<bool>,
) {
    let details: &RpcErrorDetails = error
        .rpc()
        .unwrap_or_else(|| panic!("expected RPC error, got {error:?}"));
    assert_eq!(details.code, code, "unexpected error code: {error:?}");
    assert_eq!(
        details.agos_code.as_deref(),
        agos_code,
        "unexpected agos_code: {error:?}"
    );
    assert_eq!(
        details.retryable, retryable,
        "unexpected retryable: {error:?}"
    );
}

#[test]
fn end_to_end_turn_stream_and_authoritative_history() {
    // INV-KERNEL-2: all external state changes and event subscriptions enter
    // through the client protocol over the UDS socket.
    // INV-PROTO-6: blocks are explicitly declared with 0-based indices and
    // deltas only reference the open block.
    // INV-PROTO-7: turn.completed carries the closed finish_reason enum.
    let temp = TempDir::with_prefix("e2e");
    let home = temp.join("home");
    let script = r#"{
        "name": "script-e2e",
        "steps": [{
            "expect": {"subset": {"messages": [{"content": [{"text": "hello"}]}]}},
            "text_chunks": ["hello", " from agos"],
            "finish_reason": "stop",
            "usage": {"input_tokens": 3, "output_tokens": 2}
        }]
    }"#;
    let (_script_guard, server) = start_server(&home, script);
    let client = connect(&server);

    let bot = client
        .bot_create(&BotCreateParams {
            name: Some("assistant".to_owned()),
        })
        .expect("bot.create")
        .bot;
    assert!(bot.id.starts_with("bot_"));
    assert_eq!(bot.name.as_deref(), Some("assistant"));
    assert!(bot.created_at > 0);
    let fetched_bot = client
        .bot_get(&BotGetParams {
            bot_id: bot.id.clone(),
        })
        .expect("bot.get")
        .bot;
    assert_eq!(fetched_bot, bot);

    let thread = client
        .thread_create(&ThreadCreateParams {
            bot_id: bot.id.clone(),
            title: Some("main".to_owned()),
        })
        .expect("thread.create")
        .thread;
    assert!(thread.id.starts_with("thr_"));
    assert_eq!(thread.bot_id, bot.id);
    let initial = client
        .thread_get(&ThreadGetParams {
            thread_id: thread.id.clone(),
        })
        .expect("thread.get");
    assert_eq!(initial.thread, thread);
    assert!(initial.messages.is_empty());

    let subscription = subscribe_live(&client, &thread.id);

    let sent = send_text(&client, &thread.id, "hello", Some(true), Some("k1"));
    assert!(!sent.deduplicated);
    assert!(sent.message.id.starts_with("msg_"));
    assert_eq!(
        sent.message.source,
        MessageSourceDto::Client {
            client_id: "cli".to_owned()
        }
    );
    assert_eq!(
        sent.message.content,
        vec![ContentBlockDto::Text {
            text: "hello".to_owned(),
            provenance: Some(ProvenanceDto::Client {
                client_id: "cli".to_owned()
            }),
        }]
    );
    assert!(sent.message.wake);
    assert_eq!(sent.message.dedup_key, "k1");

    let events = collect_turn_events(&subscription);
    assert_eq!(
        events.len(),
        5,
        "expected started/block/two deltas/completed: {events:?}"
    );
    let started = match &events[0].event {
        ThreadEventDto::TurnStarted {
            turn_id,
            trigger_message_id,
            reply_message_id,
        } => {
            assert_eq!(trigger_message_id.as_str(), sent.message.id.as_str());
            assert!(reply_message_id.starts_with("msg_"));
            (turn_id.clone(), reply_message_id.clone())
        }
        other => panic!("expected turn.started, got {other:?}"),
    };
    assert!(events.iter().all(|event| {
        event.subscription_id == subscription.subscription_id() && event.thread_id == thread.id
    }));
    assert_eq!(
        events[1].event,
        ThreadEventDto::TurnBlockStarted {
            turn_id: started.0.clone(),
            reply_message_id: started.1.clone(),
            block_index: 0,
            block_type: agos_protocol::BlockTypeDto::Text,
        }
    );
    assert_eq!(
        events[2].event,
        ThreadEventDto::TurnTextDelta {
            turn_id: started.0.clone(),
            reply_message_id: started.1.clone(),
            block_index: 0,
            delta: "hello".to_owned(),
        }
    );
    assert_eq!(
        events[3].event,
        ThreadEventDto::TurnTextDelta {
            turn_id: started.0.clone(),
            reply_message_id: started.1.clone(),
            block_index: 0,
            delta: " from agos".to_owned(),
        }
    );
    let completed = &events[4];
    let (reply_id, reply_message) = match &completed.event {
        ThreadEventDto::TurnCompleted {
            turn_id,
            reply_message_id,
            message,
            finish_reason,
            usage,
        } => {
            assert_eq!(turn_id.as_str(), started.0.as_str());
            assert_eq!(reply_message_id.as_str(), started.1.as_str());
            assert_eq!(finish_reason, &FinishReason::Stop);
            assert_eq!(usage, &Some(json!({"input_tokens": 3, "output_tokens": 2})));
            assert_eq!(message.id, started.1);
            assert_eq!(message.thread_id, thread.id);
            assert_eq!(message.source, MessageSourceDto::Model);
            assert_eq!(
                message.content,
                vec![ContentBlockDto::Text {
                    text: "hello from agos".to_owned(),
                    provenance: Some(ProvenanceDto::Model {
                        driver: "mock".to_owned(),
                        model: "script-e2e".to_owned(),
                    }),
                }]
            );
            (reply_message_id.clone(), message.clone())
        }
        other => panic!("expected turn.completed, got {other:?}"),
    };
    assert_eq!(reply_id, reply_message.id);

    let history = client
        .thread_get(&ThreadGetParams {
            thread_id: thread.id.clone(),
        })
        .expect("thread.get");
    assert_eq!(history.messages.len(), 2);
    assert_eq!(history.messages[0], sent.message);
    assert_eq!(history.messages[1], reply_message);
    assert_eq!(
        history.messages[0].source,
        MessageSourceDto::Client {
            client_id: "cli".to_owned()
        }
    );
    assert_eq!(
        history.messages[0].content, sent.message.content,
        "consume append preserves canonical message content"
    );

    drop(subscription);
    drop(client);
}

#[test]
fn wake_false_does_not_wake_and_dedup_returns_original_without_events() {
    // INV-THREAD-3: non-waking messages enter durable inbox but never trigger a turn.
    // INV-PROTO-5: duplicate (thread_id, dedup_key) sends append no event/message.
    let temp = TempDir::with_prefix("wake-dedup");
    let home = temp.join("home");
    let script = r#"{
        "name": "wake-dedup-script",
        "steps": [{
            "expect": {"subset": {"messages": [
                {"content": [{"text": "first"}]},
                {"content": [{"text": "second"}]}
            ]}},
            "text_chunks": ["reply"],
            "finish_reason": "stop"
        }, {
            "text_chunks": ["third reply"],
            "finish_reason": "stop"
        }]
    }"#;
    let (_script_guard, server) = start_server(&home, script);
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let subscription = subscribe_live(&client, &thread_id);

    let first = send_text(&client, &thread_id, "first", Some(false), Some("dup"));
    assert!(!first.deduplicated);
    assert!(!first.message.wake);
    assert_eq!(first.message.dedup_key, "dup");
    let history = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    assert!(history.messages.is_empty());

    // The follow-up waking message batches the earlier wake=false message; if
    // the first send had incorrectly triggered a turn the script expectation
    // would fail and no turn.completed would be observed.
    let second = send_text(&client, &thread_id, "second", Some(true), Some("trigger"));
    assert!(!second.deduplicated);
    let events = collect_turn_events(&subscription);
    assert!(matches!(
        events.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));
    let history = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    assert_eq!(history.messages.len(), 3);
    assert_eq!(history.messages[0].id, first.message.id);
    assert_eq!(history.messages[1].id, second.message.id);
    assert!(!history.messages[0].wake);
    assert!(history.messages[1].wake);

    let duplicate = client
        .thread_send(&thread_send_params(
            &thread_id,
            "ignored content",
            Some(true),
            Some("dup"),
        ))
        .expect("duplicate send");
    assert!(duplicate.deduplicated);
    assert_eq!(duplicate.message, first.message);
    let history_after = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    assert_eq!(history_after.messages, history.messages);

    // A subsequent waking send proceeds normally and its turn is triggered by
    // the new message, not by the deduplicated one.
    let third = send_text(&client, &thread_id, "third", Some(true), None);
    let third_events = collect_turn_events(&subscription);
    match &third_events[0].event {
        ThreadEventDto::TurnStarted {
            trigger_message_id, ..
        } => assert_eq!(trigger_message_id, &third.message.id),
        other => panic!("expected turn.started, got {other:?}"),
    }
    assert!(matches!(
        third_events.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));
    let history_final = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    assert_eq!(history_final.messages.len(), 5);
    assert_eq!(history_final.messages[3].id, third.message.id);

    drop(subscription);
    drop(client);
}

#[test]
fn multiple_turns_preserve_live_push_order() {
    // INV-PROTO-4: live events on one subscription arrive in publication push
    // order without any event-level sequence.
    let temp = TempDir::with_prefix("multi-turn");
    let home = temp.join("home");
    let script = r#"{
        "name": "multi-turn-script",
        "steps": [
            {"text_chunks": ["reply one"], "finish_reason": "stop"},
            {"text_chunks": ["reply two"], "finish_reason": "stop"}
        ]
    }"#;
    let (_script_guard, server) = start_server(&home, script);
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let subscription = subscribe_live(&client, &thread_id);

    let m1 = send_text(&client, &thread_id, "message one", None, None);
    assert!(m1.message.wake, "wake defaults to true");
    let turn1 = collect_turn_events(&subscription);
    let m2 = send_text(&client, &thread_id, "message two", None, None);
    let turn2 = collect_turn_events(&subscription);

    for params in turn1.iter().chain(turn2.iter()) {
        assert_eq!(params.thread_id, thread_id);
        assert_eq!(params.subscription_id, subscription.subscription_id());
    }
    let turn_id = |params: &ThreadEventParams| -> String {
        match &params.event {
            ThreadEventDto::TurnStarted { turn_id, .. }
            | ThreadEventDto::TurnBlockStarted { turn_id, .. }
            | ThreadEventDto::TurnTextDelta { turn_id, .. }
            | ThreadEventDto::TurnCompleted { turn_id, .. }
            | ThreadEventDto::TurnFailed { turn_id, .. } => turn_id.clone(),
            other => panic!("expected turn event, got {other:?}"),
        }
    };
    let turn1_id = turn_id(turn1.first().expect("turn1 start"));
    let turn2_id = turn_id(turn2.first().expect("turn2 start"));
    assert_ne!(turn1_id, turn2_id);
    for params in [&turn1, &turn2] {
        let expected = if params == &turn1 {
            &turn1_id
        } else {
            &turn2_id
        };
        assert!(params.iter().all(|event| turn_id(event) == *expected));
    }
    assert!(matches!(
        turn1.first().expect("turn1 start").event,
        ThreadEventDto::TurnStarted { .. }
    ));
    assert!(matches!(
        turn1.last().expect("turn1 terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));
    assert!(matches!(
        turn2.first().expect("turn2 start").event,
        ThreadEventDto::TurnStarted { .. }
    ));
    assert!(matches!(
        turn2.last().expect("turn2 terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));
    let combined_ids: Vec<String> = turn1.iter().chain(turn2.iter()).map(turn_id).collect();
    assert!(combined_ids[..turn1.len()].iter().all(|id| id == &turn1_id));
    assert!(combined_ids[turn1.len()..].iter().all(|id| id == &turn2_id));

    let history = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    assert_eq!(history.messages.len(), 4);
    let contents = history
        .messages
        .iter()
        .map(|message| message.content[0].clone())
        .collect::<Vec<_>>();
    assert!(matches!(
        &contents[0],
        ContentBlockDto::Text { text, .. } if text == "message one"
    ));
    assert!(matches!(
        &contents[1],
        ContentBlockDto::Text { text, .. } if text == "reply one"
    ));
    assert!(matches!(
        &contents[2],
        ContentBlockDto::Text { text, .. } if text == "message two"
    ));
    assert!(matches!(
        &contents[3],
        ContentBlockDto::Text { text, .. } if text == "reply two"
    ));
    assert_eq!(history.messages[0].id, m1.message.id);
    assert_eq!(history.messages[2].id, m2.message.id);

    drop(subscription);
    drop(client);
}

#[test]
fn subscribe_streams_raw_live_events_and_reconnect_uses_snapshot_reconciliation() {
    // INV-PROTO-4: subscribe is a volatile raw Thread stream with no cursor or
    // replay: reconnect never receives historical events; clients reconcile via
    // authoritative snapshots (thread.get/inbox) and then consume live events.
    let temp = TempDir::with_prefix("volatile-sub");
    let home = temp.join("home");
    let script = r#"{
        "name": "volatile-script",
        "steps": [
            {"text_chunks": ["one"], "finish_reason": "stop"},
            {"text_chunks": ["two"], "finish_reason": "length"}
        ]
    }"#;
    let (_script_guard, server) = start_server(&home, script);
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let live = subscribe_live(&client, &thread_id);

    send_text(&client, &thread_id, "a", None, None);
    let raw_turn1 = collect_turn_raw_events(&live);
    let turn_events1: Vec<&ThreadEventParams> = raw_turn1
        .iter()
        .filter(|params| is_turn_event(&params.event))
        .collect();
    assert_eq!(turn_events1.len(), 4);
    assert!(matches!(
        turn_events1[0].event,
        ThreadEventDto::TurnStarted { .. }
    ));
    assert!(matches!(
        turn_events1.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted {
            finish_reason: FinishReason::Stop,
            ..
        }
    ));
    assert!(matches!(
        raw_turn1.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));
    // Raw stream also contains non-turn Thread domain events (inbox/model/etc).
    let kinds: Vec<&str> = raw_turn1
        .iter()
        .map(|params| params.event.event_type())
        .collect();
    assert!(kinds.contains(&"inbox.enqueued"), "raw kinds: {kinds:?}");
    assert!(kinds.contains(&"inbox.delivered"), "raw kinds: {kinds:?}");
    assert!(kinds.contains(&"model.requested"), "raw kinds: {kinds:?}");
    assert!(kinds.contains(&"model.responded"), "raw kinds: {kinds:?}");
    assert!(raw_turn1.iter().all(|params| params.thread_id == thread_id));
    let position = |kind: &str| {
        kinds
            .iter()
            .position(|candidate| *candidate == kind)
            .unwrap_or_else(|| panic!("missing raw kind {kind}: {kinds:?}"))
    };
    assert!(position("inbox.enqueued") < position("inbox.delivered"));
    assert!(position("inbox.delivered") < position("model.requested"));
    assert!(position("model.requested") < position("model.responded"));
    assert!(position("turn.started") < position("turn.completed"));

    // Reconnect with a fresh subscription: no historical replay is sent.
    let reconnect = connect(&server);
    let fresh_sub = reconnect
        .thread_subscribe(&ThreadSubscribeParams {
            thread_id: thread_id.clone(),
        })
        .expect("fresh subscribe");
    let result_line =
        String::from_utf8(agos_client::encode_line(fresh_sub.result()).expect("result line"))
            .expect("utf8");
    assert!(!result_line.contains("cursor"));
    assert_eq!(
        fresh_sub
            .next_event_timeout(Duration::from_millis(200))
            .expect_err("no replay"),
        ClientError::Timeout {
            method: "subscription.next_event".to_owned(),
            timeout: Duration::from_millis(200),
        }
    );
    // Authoritative snapshot reconciliation sees the complete history/inbox.
    let snapshot = reconnect
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get snapshot");
    assert_eq!(snapshot.messages.len(), 2);

    // New live events after reconnect stream in push order from the fresh
    // subscription, independent of the old subscription's history.
    send_text(&reconnect, &thread_id, "b", None, None);
    let raw_turn2 = collect_turn_raw_events(&fresh_sub);
    let turn_events2: Vec<&ThreadEventParams> = raw_turn2
        .iter()
        .filter(|params| is_turn_event(&params.event))
        .collect();
    assert_eq!(turn_events2.len(), 4);
    assert!(matches!(
        turn_events2.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted {
            finish_reason: FinishReason::Length,
            ..
        }
    ));
    assert!(raw_turn2.iter().all(|params| params.thread_id == thread_id));
    let kinds2: Vec<&str> = raw_turn2
        .iter()
        .map(|params| params.event.event_type())
        .collect();
    assert!(kinds2.contains(&"turn.started"));
    assert!(
        kinds2.iter().position(|kind| *kind == "turn.started")
            < kinds2.iter().position(|kind| *kind == "turn.completed")
    );

    drop(fresh_sub);
    drop(reconnect);
    drop(live);
    drop(client);
}

#[test]
fn failed_turn_live_raw_stream_and_authoritative_snapshot() {
    // INV-PERSIST-3: failed turns leave trigger messages pending in durable inbox
    // history; INV-PROTO-4: a reconnect gets volatile live events only and uses
    // thread.get as the authoritative snapshot.
    let temp = TempDir::with_prefix("failed-snapshot");
    let home = temp.join("home");
    let script = mock_error_script("model_unavailable", "boom", false);
    let (_script_guard, server) = start_server(&home, &script);
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let live = subscribe_live(&client, &thread_id);

    send_text(&client, &thread_id, "will fail", None, None);
    let raw = collect_turn_raw_events(&live);
    let events: Vec<&ThreadEventParams> = raw
        .iter()
        .filter(|params| is_turn_event(&params.event))
        .collect();
    assert_eq!(
        events.len(),
        2,
        "failed turn emits only started and failed: {events:?}"
    );
    let turn_id = match &events[0].event {
        ThreadEventDto::TurnStarted { turn_id, .. } => turn_id.clone(),
        other => panic!("expected turn.started, got {other:?}"),
    };
    assert_eq!(
        events[1].event,
        ThreadEventDto::TurnFailed {
            turn_id: turn_id.clone(),
            error: agos_protocol::TurnFailedErrorDto {
                agos_code: "model_unavailable".to_owned(),
                message: "boom".to_owned(),
                retryable: false,
            },
        }
    );
    assert!(
        raw.iter()
            .any(|params| params.event.event_type() == "model.failed")
    );
    assert!(
        raw.iter()
            .any(|params| params.event.event_type() == "inbox.delivered")
    );
    // M2 node 1 delivers the input before model.requested, so the failed turn's
    // input is already committed history while the pending inbox is empty.
    let history = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    assert_eq!(history.messages.len(), 1);
    assert!(matches!(
        &history.messages[0].content[0],
        ContentBlockDto::Text { text, .. } if text == "will fail"
    ));

    let db_path = home.join("data/agos.db");
    wait_until(Duration::from_secs(3), "failed turn persisted", || {
        let Ok(storage) = Storage::open(&db_path) else {
            return false;
        };
        let Ok(stored) = storage.read_events(&EventQuery::default()) else {
            return false;
        };
        stored
            .iter()
            .any(|event| event.kind == EventKind::ModelRequested)
            && stored
                .iter()
                .any(|event| event.kind == EventKind::ModelFailed)
    });
    let replay_client = connect(&server);
    let replay_sub = replay_client
        .thread_subscribe(&ThreadSubscribeParams {
            thread_id: thread_id.clone(),
        })
        .expect("reconnect subscribe");
    // No storage replay is synthesized for the disconnected/reconnected client.
    assert_eq!(
        replay_sub
            .next_event_timeout(Duration::from_millis(200))
            .expect_err("no replay_complete or replay"),
        ClientError::Timeout {
            method: "subscription.next_event".to_owned(),
            timeout: Duration::from_millis(200),
        }
    );
    let snapshot = replay_client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("authoritative snapshot");
    assert_eq!(snapshot.messages.len(), 1);

    drop(replay_sub);
    drop(replay_client);
    drop(live);
    drop(client);
}

#[test]
fn multiple_subscriptions_connections_unsubscribe_and_errors() {
    // INV-PROTO-4: multiple subscriptions per connection and across connections
    // receive ordered events; unsubscribe stops delivery for only that subscription.
    let temp = TempDir::with_prefix("multi-sub");
    let home = temp.join("home");
    let script = r#"{
        "name": "multi-sub-script",
        "steps": [
            {"text_chunks": ["one"], "finish_reason": "stop"},
            {"text_chunks": ["two"], "finish_reason": "stop"},
            {"text_chunks": ["three"], "finish_reason": "stop"}
        ]
    }"#;
    let (_script_guard, server) = start_server(&home, script);
    let client_a = connect(&server);
    let client_b = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client_a);

    let sub_a1 = subscribe_live(&client_a, &thread_id);
    let sub_a2 = subscribe_live(&client_a, &thread_id);
    let sub_b = subscribe_live(&client_b, &thread_id);

    send_text(&client_a, &thread_id, "m1", None, None);
    let events_a1 = collect_turn_events(&sub_a1);
    let events_a2 = collect_turn_events(&sub_a2);
    let events_b = collect_turn_events(&sub_b);
    assert_eq!(events_a1.len(), events_a2.len());
    assert_eq!(events_a1.len(), events_b.len());
    assert_eq!(
        events_a1.last().expect("terminal").event,
        events_b.last().expect("terminal").event
    );

    // Unsubscribe succeeds with {} on the owning connection.
    let unsubscribed: ThreadUnsubscribeResult = sub_a1.unsubscribe().expect("unsubscribe");
    assert_eq!(unsubscribed, ThreadUnsubscribeResult::default());

    // Unknown subscription id on the same connection -> -32001 subscription_not_found.
    let unknown_id = SUBSCRIPTION_ID;
    let error = client_a
        .unsubscribe(unknown_id)
        .expect_err("unknown subscription");
    assert_rpc_error(
        &error,
        APP_NOT_FOUND,
        Some("subscription_not_found"),
        Some(false),
    );

    // Subscription belonging to another connection -> -32001 subscription_not_found.
    let error = client_b
        .thread_unsubscribe(&ThreadUnsubscribeParams {
            subscription_id: sub_a2.subscription_id().to_owned(),
        })
        .expect_err("foreign subscription");
    assert_rpc_error(
        &error,
        APP_NOT_FOUND,
        Some("subscription_not_found"),
        Some(false),
    );

    // Invalid subscription id format is invalid params (-32602).
    let error = client_a
        .thread_unsubscribe(&ThreadUnsubscribeParams {
            subscription_id: "sub_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60".to_owned(),
        })
        .expect_err("invalid subscription id");
    assert_eq!(error.code(), Some(-32602));

    // After unsubscribe, a1 is locally closed and sees no second-turn events; a2 and b still do.
    let closed = sub_a1
        .next_event_timeout(TIMEOUT)
        .expect_err("locally closed subscription");
    assert_eq!(
        closed,
        ClientError::SubscriptionClosed {
            subscription_id: sub_a1.subscription_id().to_owned()
        }
    );
    send_text(&client_a, &thread_id, "m2", None, None);
    let events_a2 = collect_turn_events(&sub_a2);
    let events_b = collect_turn_events(&sub_b);
    assert!(matches!(
        events_a2.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));
    assert_eq!(events_a2.len(), events_b.len());

    // Dropping a connection cleans up its subscriptions; other connections keep working.
    drop(sub_a2);
    drop(client_a);
    send_text(&client_b, &thread_id, "m3", None, None);
    let events_b = collect_turn_events(&sub_b);
    assert!(matches!(
        events_b.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));

    drop(sub_b);
    drop(client_b);
    drop(sub_a1);
}

fn raw_connect(server: &Server) -> UnixStream {
    let stream = UnixStream::connect(server.socket_path()).expect("raw connect");
    stream
        .set_read_timeout(Some(TIMEOUT))
        .expect("read timeout");
    stream
        .set_write_timeout(Some(TIMEOUT))
        .expect("write timeout");
    stream
}

fn raw_send_line(stream: &mut UnixStream, line: &str) {
    stream.write_all(line.as_bytes()).expect("write raw line");
    stream.write_all(b"\n").expect("write newline");
    stream.flush().expect("flush raw line");
}

fn raw_send_bytes(stream: &mut UnixStream, bytes: &[u8]) {
    let _ = stream.write_all(bytes);
    let _ = stream.write_all(b"\n");
    let _ = stream.flush();
}

fn raw_read_value(stream: &mut UnixStream) -> Value {
    let mut buffer = Vec::new();
    let mut byte = [0_u8; 1];
    loop {
        match stream.read(&mut byte) {
            Ok(0) => panic!("connection closed before response line"),
            Ok(_) => {
                if byte[0] == b'\n' {
                    break;
                }
                buffer.push(byte[0]);
            }
            Err(error) => panic!("read raw response failed: {error}"),
        }
    }
    serde_json::from_slice(&buffer).expect("response is JSON")
}

fn raw_read_value_buffered(stream: &mut UnixStream, pending: &mut Vec<u8>) -> Value {
    loop {
        if let Some(position) = pending.iter().position(|byte| *byte == b'\n') {
            let line = pending.drain(..=position).collect::<Vec<_>>();
            let body = &line[..line.len() - 1];
            return serde_json::from_slice(body).expect("buffered response is JSON");
        }
        let mut chunk = [0_u8; 8192];
        match stream.read(&mut chunk) {
            Ok(0) => panic!("connection closed before buffered response line"),
            Ok(read) => pending.extend_from_slice(&chunk[..read]),
            Err(error) => panic!("read buffered response failed: {error}"),
        }
    }
}

fn assert_raw_eof(stream: &mut UnixStream) {
    let mut byte = [0_u8; 1];
    match stream.read(&mut byte) {
        Ok(0) => {}
        other => panic!("expected EOF, got {other:?}"),
    }
}

fn raw_error_code(value: &Value) -> i64 {
    value
        .get("error")
        .and_then(|error| error.get("code"))
        .and_then(Value::as_i64)
        .unwrap_or_else(|| panic!("missing error code in {value}"))
}

#[test]
fn protocol_errors_request_ids_and_notifications() {
    let temp = TempDir::with_prefix("protocol-errors");
    let home = temp.join("home");
    let script = mock_response_script("proto-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);
    let client = connect(&server);
    let (bot_id, thread_id) = create_bot_thread(&client);
    drop(client);

    let mut stream = raw_connect(&server);

    // Invalid JSON -> -32700 parse error (id null), connection continues.
    raw_send_line(&mut stream, "{not valid json");
    let response = raw_read_value(&mut stream);
    assert_eq!(raw_error_code(&response), -32700);
    assert_eq!(response.get("id"), Some(&Value::Null));

    // Connection still usable after non-fatal parse error.
    raw_send_line(
        &mut stream,
        &json!({"jsonrpc": "2.0", "id": "str-id", "method": "v0.bot.get", "params": {"bot_id": bot_id}}).to_string(),
    );
    let response = raw_read_value(&mut stream);
    assert_eq!(response.get("id"), Some(&json!("str-id")));
    assert!(
        response.get("result").is_some(),
        "expected success: {response}"
    );

    // Numeric and null ids are echoed unchanged.
    for id in [
        json!(42),
        json!(1.5),
        json!(18446744073709551615_u64),
        Value::Null,
    ] {
        raw_send_line(
            &mut stream,
            &json!({"jsonrpc": "2.0", "id": id, "method": "v0.bot.get", "params": {"bot_id": bot_id}})
                .to_string(),
        );
        let response = raw_read_value(&mut stream);
        assert_eq!(response.get("id"), Some(&id), "id not echoed: {response}");
    }

    // Batch array -> -32600 invalid request, connection continues.
    raw_send_line(
        &mut stream,
        r#"[{"jsonrpc":"2.0","id":1,"method":"v0.bot.get"}]"#,
    );
    let response = raw_read_value(&mut stream);
    assert_eq!(raw_error_code(&response), -32600);
    assert_eq!(response.get("id"), Some(&Value::Null));

    // Missing method / missing jsonrpc / invalid id type -> -32600.
    raw_send_line(&mut stream, r#"{"jsonrpc":"2.0","id":2}"#);
    assert_eq!(raw_error_code(&raw_read_value(&mut stream)), -32600);
    raw_send_line(&mut stream, r#"{"id":3,"method":"v0.bot.get"}"#);
    assert_eq!(raw_error_code(&raw_read_value(&mut stream)), -32600);
    raw_send_line(
        &mut stream,
        r#"{"jsonrpc":"2.0","id":true,"method":"v0.bot.get"}"#,
    );
    let response = raw_read_value(&mut stream);
    assert_eq!(raw_error_code(&response), -32600);
    assert_eq!(response.get("id"), Some(&Value::Null));

    // Unknown method including explicitly unimplemented v0.thread.inbox -> -32601.
    for method in ["v0.thread.inbox", "v0.unknown.method"] {
        raw_send_line(
            &mut stream,
            &json!({"jsonrpc": "2.0", "id": method, "method": method, "params": {}}).to_string(),
        );
        let response = raw_read_value(&mut stream);
        assert_eq!(raw_error_code(&response), -32601);
        assert_eq!(response.get("id"), Some(&json!(method)));
    }

    // Missing/invalid params -> -32602.
    raw_send_line(
        &mut stream,
        r#"{"jsonrpc":"2.0","id":4,"method":"v0.bot.get"}"#,
    );
    assert_eq!(raw_error_code(&raw_read_value(&mut stream)), -32602);
    raw_send_line(
        &mut stream,
        &json!({"jsonrpc": "2.0", "id": 5, "method": "v0.bot.get", "params": {"bot_id": "bad"}})
            .to_string(),
    );
    assert_eq!(raw_error_code(&raw_read_value(&mut stream)), -32602);

    // Unknown additive subscribe fields are ignored; result has no cursor.
    raw_send_line(
        &mut stream,
        &json!({
            "jsonrpc": "2.0",
            "id": "legacy-after-field",
            "method": "v0.thread.subscribe",
            "params": {"thread_id": thread_id, "after_seq": 7}
        })
        .to_string(),
    );
    let response = raw_read_value(&mut stream);
    assert_eq!(response.get("id"), Some(&json!("legacy-after-field")));
    let result = response.get("result").expect("subscribe result");
    assert!(result.get("subscription_id").is_some());
    assert_eq!(result.get("thread_id"), Some(&json!(thread_id)));
    assert!(result.get("cursor").is_none());
    raw_send_line(
        &mut stream,
        &json!({
            "jsonrpc": "2.0",
            "id": "unsub-after",
            "method": "v0.thread.unsubscribe",
            "params": {"subscription_id": result["subscription_id"]}
        })
        .to_string(),
    );
    let response = raw_read_value(&mut stream);
    assert_eq!(response.get("id"), Some(&json!("unsub-after")));
    assert!(response.get("result").is_some());

    // Client text block carrying provenance is forbidden -> -32602.
    raw_send_line(
        &mut stream,
        &json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "v0.thread.send",
            "params": {
                "thread_id": thread_id,
                "content": [{
                    "type": "text",
                    "text": "spoof",
                    "provenance": {"kind": "user"}
                }]
            }
        })
        .to_string(),
    );
    let response = raw_read_value(&mut stream);
    assert_eq!(raw_error_code(&response), -32602);

    // Application errors carry required {agos_code, retryable} data.
    let unknown_bot = BOT_ID;
    let unknown_thread = THREAD_ID;
    let unknown_subscription = SUBSCRIPTION_ID;
    let cases = [
        (
            json!({"jsonrpc": "2.0", "id": "e1", "method": "v0.bot.get", "params": {"bot_id": unknown_bot}}),
            "bot_not_found",
        ),
        (
            json!({"jsonrpc": "2.0", "id": "e2", "method": "v0.thread.get", "params": {"thread_id": unknown_thread}}),
            "thread_not_found",
        ),
        (
            json!({"jsonrpc": "2.0", "id": "e3", "method": "v0.thread.create", "params": {"bot_id": unknown_bot}}),
            "bot_not_found",
        ),
        (
            json!({"jsonrpc": "2.0", "id": "e4", "method": "v0.thread.subscribe", "params": {"thread_id": unknown_thread}}),
            "thread_not_found",
        ),
        (
            json!({"jsonrpc": "2.0", "id": "e5", "method": "v0.thread.unsubscribe", "params": {"subscription_id": unknown_subscription}}),
            "subscription_not_found",
        ),
    ];
    for (request, expected_code) in cases {
        raw_send_line(&mut stream, &request.to_string());
        let response = raw_read_value(&mut stream);
        assert_eq!(raw_error_code(&response), -32001, "response: {response}");
        let error = response.get("error").expect("error object");
        let data = error.get("data").expect("application error data");
        assert_eq!(data.get("agos_code"), Some(&json!(expected_code)));
        assert_eq!(data.get("retryable"), Some(&json!(false)));
        assert_eq!(response.get("id"), request.get("id"));
    }

    // Notifications (no id) are ignored without response and not executed.
    raw_send_line(
        &mut stream,
        r#"{"jsonrpc":"2.0","method":"v0.bot.create","params":{"name":"ignored"}}"#,
    );
    raw_send_line(
        &mut stream,
        &json!({"jsonrpc": "2.0", "id": "after-notify", "method": "v0.bot.get", "params": {"bot_id": bot_id}}).to_string(),
    );
    let response = raw_read_value(&mut stream);
    assert_eq!(response.get("id"), Some(&json!("after-notify")));
    assert!(response.get("result").is_some());

    drop(stream);
}

#[test]
fn fatal_framing_errors_return_parse_error_then_close_connection() {
    let temp = TempDir::with_prefix("framing");
    let home = temp.join("home");
    let script = mock_response_script("framing-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);

    // CR/CRLF line ending.
    let mut crlf = raw_connect(&server);
    crlf.write_all(
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"v0.bot.create\",\"params\":{}}\r\n",
    )
    .expect("write crlf");
    crlf.flush().expect("flush");
    let response = raw_read_value(&mut crlf);
    assert_eq!(raw_error_code(&response), -32700);
    assert_eq!(response.get("id"), Some(&Value::Null));
    assert_raw_eof(&mut crlf);

    // Invalid UTF-8.
    let mut utf8 = raw_connect(&server);
    utf8.write_all(&[0xff, 0xfe, b'\n']).expect("write utf8");
    utf8.flush().expect("flush");
    let response = raw_read_value(&mut utf8);
    assert_eq!(raw_error_code(&response), -32700);
    assert_eq!(response.get("id"), Some(&Value::Null));
    assert_raw_eof(&mut utf8);

    // Single line over 1 MiB (without needing a trailing newline to trigger).
    let mut oversized = raw_connect(&server);
    let payload = vec![b'a'; agos_protocol::MAX_LINE_BYTES + 1024];
    raw_send_bytes(&mut oversized, &payload);
    let response = raw_read_value(&mut oversized);
    assert_eq!(raw_error_code(&response), -32700);
    assert_eq!(response.get("id"), Some(&Value::Null));
    assert_raw_eof(&mut oversized);
}

#[test]
fn lifecycle_permissions_single_instance_lock_and_socket_cleanup() {
    let temp = TempDir::with_prefix("lifecycle");
    let home = temp.join("home");
    let script = mock_response_script("life-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);

    for directory in [home.clone(), home.join("data"), home.join("run")] {
        let mode = std::fs::metadata(&directory)
            .expect("dir metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode,
            0o700,
            "directory {} mode {mode:o}",
            directory.display()
        );
    }
    let socket = server.socket_path().to_path_buf();
    assert_eq!(
        std::fs::metadata(&socket)
            .expect("socket")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let lock_path = home.join("run/server.lock");
    assert_eq!(
        std::fs::metadata(&lock_path)
            .expect("lock")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let db_path = home.join("data/agos.db");
    assert_eq!(
        std::fs::metadata(&db_path)
            .expect("db")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    for suffix in ["-wal", "-shm"] {
        let path = home.join(format!("data/agos.db{suffix}"));
        if path.exists() {
            assert_eq!(
                std::fs::metadata(&path)
                    .expect("wal/shm")
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }

    // Second instance on the same home fails the single-instance lock.
    let (_script2, second_config) = config_for(&home, &script);
    let error = Server::start_with_ports(second_config, test_ports())
        .expect_err("second instance must fail lock");
    assert!(error.to_string().contains("already running"), "{error}");

    // First server remains healthy after failed second start.
    let client = connect(&server);
    client
        .bot_create(&BotCreateParams { name: None })
        .expect("first server still works");
    drop(client);

    drop(server);
    assert!(!socket.exists(), "server drop must remove socket");
    // Lock is released after drop; a new instance starts on the same home.
    let (_script3, third_config) = config_for(&home, &script);
    let server3 = start_config(third_config);
    assert!(server3.socket_path().exists());
    drop(server3);
}

#[test]
fn stale_socket_is_replaced_and_regular_file_is_refused() {
    let temp = TempDir::with_prefix("stale-socket");
    let home = temp.join("home");
    std::fs::create_dir_all(home.join("run")).expect("run dir");
    let socket_path = home.join("run/agos.sock");
    {
        let listener = UnixListener::bind(&socket_path).expect("old listener");
        drop(listener);
    }
    assert!(
        std::fs::symlink_metadata(&socket_path)
            .unwrap()
            .file_type()
            .is_socket()
    );
    let script = mock_response_script("stale-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);
    assert_eq!(server.socket_path(), socket_path);
    let client = connect(&server);
    client
        .bot_create(&BotCreateParams { name: None })
        .expect("server works after stale socket replacement");
    drop(client);
    drop(server);

    let temp_regular = TempDir::with_prefix("regular-socket");
    let home_regular = temp_regular.join("home");
    std::fs::create_dir_all(home_regular.join("run")).expect("run dir");
    let regular_path = home_regular.join("run/agos.sock");
    write_file(&regular_path, "do not delete");
    let (_script_guard2, config) = config_for(&home_regular, &script);
    let error =
        Server::start_with_ports(config, test_ports()).expect_err("regular file must be refused");
    assert!(
        error.to_string().contains("refusing to remove non-socket"),
        "{error}"
    );
    assert_eq!(
        std::fs::read_to_string(&regular_path).expect("file intact"),
        "do not delete"
    );
}

#[test]
fn restart_rebuilds_projections_and_preserves_inbox_history_checkpoints() {
    // INV-PERSIST-2: projections rebuild from the event log on startup.
    // INV-PERSIST-3: pending inbox messages and history survive restart.
    let temp = TempDir::with_prefix("restart");
    let home = temp.join("home");
    let script_one = r#"{
        "name": "restart-one",
        "steps": [
            {"text_chunks": ["initial"], "finish_reason": "stop"},
            {"error": {"agos_code": "model_unavailable", "message": "boom", "retryable": false}}
        ]
    }"#;
    let (_script_guard, server) = start_server(&home, script_one);
    let client = connect(&server);
    let (bot_id, thread_id) = create_bot_thread(&client);
    let live = subscribe_live(&client, &thread_id);

    send_text(&client, &thread_id, "first", None, None);
    let events = collect_turn_events(&live);
    assert!(matches!(
        events.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));

    let queued = send_text(&client, &thread_id, "queued", Some(false), None);
    send_text(&client, &thread_id, "trigger", Some(true), None);
    let events = collect_turn_events(&live);
    assert!(matches!(
        events.last().expect("terminal").event,
        ThreadEventDto::TurnFailed { .. }
    ));
    let history_before = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get")
        .messages;
    assert_eq!(history_before.len(), 4);
    assert_eq!(
        history_before[0].content[0],
        ContentBlockDto::Text {
            text: "first".to_owned(),
            provenance: Some(ProvenanceDto::Client {
                client_id: "cli".to_owned()
            }),
        }
    );
    assert!(matches!(
        &history_before[1].content[0],
        ContentBlockDto::Text { text, .. } if text == "initial"
    ));
    assert!(matches!(
        &history_before[2].content[0],
        ContentBlockDto::Text { text, .. } if text == "queued"
    ));
    assert!(matches!(
        &history_before[3].content[0],
        ContentBlockDto::Text { text, .. } if text == "trigger"
    ));

    let db_path = home.join("data/agos.db");
    wait_until(
        Duration::from_secs(3),
        "pre-restart state persisted",
        || {
            let Ok(storage) = Storage::open(&db_path) else {
                return false;
            };
            let Ok(thread_id) = thread_id.parse::<ThreadId>() else {
                return false;
            };
            let checkpoints = storage.checkpoints(&thread_id).unwrap_or_default();
            let pending = storage.inbox_pending(&thread_id).unwrap_or_default();
            let events = storage
                .read_events(&EventQuery::default())
                .unwrap_or_default();
            checkpoints.len() == 1
                && pending.is_empty()
                && events
                    .iter()
                    .any(|event| event.kind == EventKind::ModelFailed)
        },
    );
    drop(live);
    drop(client);
    drop(server);

    // Inspect persisted state before restarting the server.
    let storage = Storage::open(home.join("data/agos.db")).expect("open storage");
    let checkpoints = storage
        .checkpoints(&thread_id.parse().expect("thread id"))
        .expect("checkpoints");
    assert_eq!(checkpoints.len(), 1);
    let pending = storage
        .inbox_pending(&thread_id.parse().expect("thread id"))
        .expect("pending inbox");
    assert!(pending.is_empty());
    let _ = queued;
    let events = storage.read_events(&EventQuery::default()).expect("events");
    assert!(
        events
            .iter()
            .any(|event| event.kind == EventKind::ModelFailed)
    );
    drop(storage);

    // Re-write the script so the pending failed batch succeeds after restart.
    let script_two = r#"{
        "name": "restart-two",
        "steps": [
            {"expect": {"subset": {"messages": [
                {"content": [{"text": "first"}]},
                {"content": [{"text": "initial"}]},
                {"content": [{"text": "queued"}]},
                {"content": [{"text": "trigger"}]},
                {"content": [
                    {"text": "new"},
                    {"text": "<agos_error_context>{\"agos_code\":\"model_unavailable\",\"message\":\"boom\",\"retryable\":false}</agos_error_context>"}
                ]}
            ]}}, "text_chunks": ["recovered"], "finish_reason": "stop"},
            {"text_chunks": ["later"], "finish_reason": "stop"}
        ]
    }"#;
    let (_script2, config2) = config_for(&home, script_two);
    let server2 = start_config(config2);
    let client2 = connect(&server2);
    let bot = client2
        .bot_get(&BotGetParams {
            bot_id: bot_id.clone(),
        })
        .expect("bot survives restart");
    assert_eq!(bot.bot.id, bot_id);
    let history = client2
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread survives restart");
    assert_eq!(
        history.messages, history_before,
        "committed history rebuilt from log"
    );

    let live2 = subscribe_live(&client2, &thread_id);
    send_text(&client2, &thread_id, "new", None, None);
    let turn_one = collect_turn_events(&live2);
    assert!(matches!(
        turn_one.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));
    send_text(&client2, &thread_id, "after", None, None);
    let turn_two = collect_turn_events(&live2);
    assert!(matches!(
        turn_two.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));

    let history_after = client2
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    let texts = history_after
        .messages
        .iter()
        .map(|message| match &message.content[0] {
            ContentBlockDto::Text { text, .. } => text.clone(),
            other => panic!("unexpected block {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        texts,
        vec![
            "first",
            "initial",
            "queued",
            "trigger",
            "new",
            "recovered",
            "after",
            "later"
        ]
    );
    let db_path = home.join("data/agos.db");
    wait_until(
        Duration::from_secs(3),
        "post-restart checkpoints persisted",
        || {
            let Ok(storage) = Storage::open(&db_path) else {
                return false;
            };
            let Ok(thread_id) = thread_id.parse::<ThreadId>() else {
                return false;
            };
            storage.checkpoints(&thread_id).unwrap_or_default().len() == 3
        },
    );
    drop(live2);
    drop(client2);
    drop(server2);

    // Checkpoints after restart include the rebuilt original plus new steps.
    let storage = Storage::open(home.join("data/agos.db")).expect("open storage again");
    let checkpoints = storage
        .checkpoints(&thread_id.parse().expect("thread id"))
        .expect("checkpoints");
    assert_eq!(checkpoints.len(), 3);
}

#[test]
fn binary_startup_errors_and_log_level_stderr_contract() {
    let temp = TempDir::with_prefix("binary");
    let home = temp.join("home");
    let bad_script = temp.join("bad.json");
    write_file(&bad_script, "{bad json");

    let output = Command::new(env!("CARGO_BIN_EXE_agos-server"))
        .args([
            "--home",
            home.to_str().expect("home utf8"),
            "--mock-script",
            bad_script.to_str().expect("script utf8"),
        ])
        .env_remove("AGOS_HOME")
        .env_remove("AGOS_SOCKET")
        .env_remove("AGOS_MOCK_SCRIPT")
        .env_remove("AGOS_LOG_LEVEL")
        .output()
        .expect("run binary with bad script");
    assert!(!output.status.success());
    assert!(
        output.stdout.is_empty(),
        "stdout must stay clean: {:?}",
        output.stdout
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("invalid mock script"), "stderr: {stderr}");

    // Explicit missing config also fails cleanly.
    let script = temp.join("ok.json");
    write_file(&script, &mock_response_script("bin-script", &["ok"]));
    let output = Command::new(env!("CARGO_BIN_EXE_agos-server"))
        .args([
            "--home",
            home.to_str().expect("home utf8"),
            "--config",
            temp.join("missing.toml").to_str().expect("config utf8"),
            "--mock-script",
            script.to_str().expect("script utf8"),
        ])
        .env_remove("AGOS_HOME")
        .env_remove("AGOS_SOCKET")
        .env_remove("AGOS_MOCK_SCRIPT")
        .env_remove("AGOS_LOG_LEVEL")
        .output()
        .expect("run binary with missing config");
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("config file not found"));

    // Running server logs only to stderr and honors error vs info log level.
    let socket_path = home.join("run/agos.sock");
    for (level, expect_listening) in [("error", false), ("info", true)] {
        let _ = std::fs::remove_file(&socket_path);
        let stderr_path = temp.join(&format!("server-{level}.stderr"));
        let stderr_file = std::fs::File::create(&stderr_path).expect("create stderr log");
        let mut command = Command::new(env!("CARGO_BIN_EXE_agos-server"));
        command
            .args([
                "--home",
                home.to_str().expect("home utf8"),
                "--mock-script",
                script.to_str().expect("script utf8"),
            ])
            .env("AGOS_LOG_LEVEL", level)
            .env_remove("AGOS_HOME")
            .env_remove("AGOS_SOCKET")
            .env_remove("AGOS_MOCK_SCRIPT")
            .stdout(Stdio::piped())
            .stderr(Stdio::from(stderr_file));
        let mut child = ChildGuard::spawn(command).expect("spawn server binary");
        wait_until(TIMEOUT, "server binary to listen and log", || {
            let connectable = UnixStream::connect(&socket_path).is_ok();
            let log_ready = !expect_listening
                || std::fs::read_to_string(&stderr_path)
                    .map(|log| log.contains("listening on"))
                    .unwrap_or(false);
            connectable && log_ready
        });
        child.kill().expect("kill server");
        let output = child.wait_with_output().expect("wait server");
        assert!(
            output.stdout.is_empty(),
            "stdout must be empty: {:?}",
            output.stdout
        );
        let stderr_bytes = std::fs::read(&stderr_path).expect("read server stderr");
        let stderr = String::from_utf8_lossy(&stderr_bytes);
        assert_eq!(
            stderr.contains("listening on"),
            expect_listening,
            "level={level} stderr={stderr}"
        );
        // SIGKILL leaves the socket; next start cleans it up.
        assert!(socket_path.exists());
    }
}

#[test]
fn server_drop_cleans_subscriptions_and_clients_observe_close() {
    let temp = TempDir::with_prefix("drop");
    let home = temp.join("home");
    let script = mock_response_script("drop-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let subscription = subscribe_live(&client, &thread_id);
    let socket_path = server.socket_path().to_path_buf();

    drop(server);
    assert!(!socket_path.exists());
    let error = subscription
        .next_event_timeout(TIMEOUT)
        .expect_err("connection closed when server drops");
    assert!(
        matches!(
            error,
            ClientError::UnexpectedEof { .. }
                | ClientError::Io { .. }
                | ClientError::ConnectionClosed { .. }
        ),
        "unexpected client error after server drop: {error:?}"
    );
    drop(subscription);
    drop(client);
}

#[test]
fn eof_half_close_drains_queued_responses_without_truncation() {
    // INV-PROTO-1: request/response interactions flow only through wire lines.
    let temp = TempDir::with_prefix("eof-drain");
    let home = temp.join("home");
    let script = mock_response_script("eof-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);

    let long_name = "n".repeat(80_000);
    let mut stream = raw_connect(&server);
    raw_send_line(
        &mut stream,
        &json!({
            "jsonrpc": "2.0",
            "id": "half-close",
            "method": "v0.bot.create",
            "params": {"name": long_name}
        })
        .to_string(),
    );
    stream.shutdown(Shutdown::Write).expect("half-close write");
    let mut pending = Vec::new();
    let response = raw_read_value_buffered(&mut stream, &mut pending);
    assert_eq!(response.get("id"), Some(&json!("half-close")));
    assert_eq!(response["result"]["bot"]["name"], json!(long_name));
    assert!(!response["result"]["bot"]["id"].as_str().unwrap().is_empty());
    assert_raw_eof(&mut stream);
    drop(stream);

    // Pipeline several requests followed immediately by a write-side shutdown;
    // every queued response must arrive complete and in request order.
    let mut stream = raw_connect(&server);
    let mut expected_names = Vec::new();
    let mut payload = String::new();
    for index in 0..6 {
        let name = format!("pipeline-{index}-{}", "p".repeat(80_000));
        expected_names.push(name.clone());
        payload.push_str(
            &json!({
                "jsonrpc": "2.0",
                "id": index,
                "method": "v0.bot.create",
                "params": {"name": name}
            })
            .to_string(),
        );
        payload.push('\n');
    }
    stream
        .write_all(payload.as_bytes())
        .expect("write pipeline");
    stream.flush().expect("flush pipeline");
    stream
        .shutdown(Shutdown::Write)
        .expect("half-close pipeline");
    let mut pending = Vec::new();
    for (index, expected_name) in expected_names.iter().enumerate() {
        let response = raw_read_value_buffered(&mut stream, &mut pending);
        assert_eq!(response.get("id"), Some(&json!(index)));
        assert_eq!(response["result"]["bot"]["name"], json!(expected_name));
    }
    assert_raw_eof(&mut stream);
    drop(stream);
}

#[test]
fn abrupt_disconnect_cleans_up_subscriptions() {
    let temp = TempDir::with_prefix("abrupt-disconnect");
    let home = temp.join("home");
    let script = mock_response_script("disconnect-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);
    let setup_client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&setup_client);
    drop(setup_client);

    let mut stream = raw_connect(&server);
    raw_send_line(
        &mut stream,
        &json!({
            "jsonrpc": "2.0",
            "id": "sub",
            "method": "v0.thread.subscribe",
            "params": {"thread_id": thread_id}
        })
        .to_string(),
    );
    let response = raw_read_value(&mut stream);
    let subscription_id = response["result"]["subscription_id"]
        .as_str()
        .expect("subscription id");
    assert!(subscription_id.starts_with("subscription_"));
    assert_eq!(server.active_subscription_count(), 1);

    // Abruptly close without unsubscribe or orderly client shutdown.
    drop(stream);
    wait_until(
        TIMEOUT,
        "subscription cleanup after abrupt disconnect",
        || server.active_subscription_count() == 0,
    );

    let client = connect(&server);
    client
        .bot_create(&BotCreateParams {
            name: Some("after-disconnect".to_owned()),
        })
        .expect("server remains usable");
    drop(client);
}

#[test]
fn oversized_response_returns_internal_error_and_connection_stays_usable() {
    let temp = TempDir::with_prefix("big-response");
    let home = temp.join("home");
    let script = mock_response_script("big-response-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);
    let client = connect(&server);
    let (bot_id, thread_id) = create_bot_thread(&client);
    let subscription = subscribe_live(&client, &thread_id);
    let filler = "f".repeat(16_000);
    for index in 0..70 {
        let message = format!("{index}-{filler}");
        let sent = send_text(&client, &thread_id, &message, Some(false), None);
        assert!(!sent.deduplicated);
    }
    send_text(&client, &thread_id, "trigger", Some(true), None);
    let events = collect_turn_events(&subscription);
    assert!(matches!(
        events.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));

    let error = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect_err("oversized thread.get response must be rejected");
    assert_eq!(error.code(), Some(-32603), "unexpected error: {error:?}");
    assert_eq!(error.agos_code(), None);
    assert!(
        error.message().contains("1 MiB"),
        "unexpected error message: {}",
        error.message()
    );

    // Same connection remains usable and follows with another request.
    let bot = client
        .bot_get(&BotGetParams {
            bot_id: bot_id.clone(),
        })
        .expect("connection usable after internal error");
    assert_eq!(bot.bot.id, bot_id);

    drop(subscription);
    drop(client);
}

#[test]
fn oversized_live_notification_closes_connection_and_cleans_subscription() {
    let temp = TempDir::with_prefix("big-notification");
    let home = temp.join("home");
    let huge_text = "x".repeat(1_100_000);
    let script = json!({
        "name": "huge-notification-script",
        "steps": [{
            "text_chunks": [huge_text],
            "finish_reason": "stop"
        }]
    })
    .to_string();
    let (_script_guard, server) = start_server(&home, &script);
    let client = connect(&server);
    let (bot_id, thread_id) = create_bot_thread(&client);
    let subscription = subscribe_live(&client, &thread_id);

    let sent = send_text(&client, &thread_id, "go", Some(true), None);
    assert!(!sent.deduplicated);

    let mut closed_error = None;
    for _ in 0..16 {
        match subscription.next_event_timeout(TIMEOUT) {
            Ok(_) => {}
            Err(error) => {
                closed_error = Some(error);
                break;
            }
        }
    }
    let error = closed_error.expect("connection must close on oversized notification");
    assert!(
        matches!(
            error,
            ClientError::UnexpectedEof { .. }
                | ClientError::Io { .. }
                | ClientError::ConnectionClosed { .. }
                | ClientError::SubscriptionClosed { .. }
                | ClientError::Protocol { .. }
        ),
        "unexpected error after oversized notification: {error:?}"
    );
    wait_until(
        TIMEOUT,
        "oversized notification subscription cleanup",
        || server.active_subscription_count() == 0,
    );

    // Server stays alive and serves new connections.
    let other = connect(&server);
    let bot = other
        .bot_get(&BotGetParams {
            bot_id: bot_id.clone(),
        })
        .expect("server usable after oversized notification");
    assert_eq!(bot.bot.id, bot_id);

    drop(subscription);
    drop(client);
    drop(other);
}

#[test]
fn connection_threads_are_reaped() {
    let temp = TempDir::with_prefix("thread-reap");
    let home = temp.join("home");
    let script = mock_response_script("reap-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);
    let setup = connect(&server);
    let (bot_id, _thread_id) = create_bot_thread(&setup);
    drop(setup);

    for _ in 0..25 {
        let client = connect(&server);
        client
            .bot_get(&BotGetParams {
                bot_id: bot_id.clone(),
            })
            .expect("ping");
        drop(client);
    }

    wait_until(TIMEOUT, "connection threads to be reaped", || {
        let probe = connect(&server);
        probe
            .bot_get(&BotGetParams {
                bot_id: bot_id.clone(),
            })
            .expect("probe ping");
        drop(probe);
        server.connection_thread_count() <= 2
    });
    assert!(server.connection_thread_count() <= 2);
}

#[test]
fn legacy_incompatible_database_refuses_startup() {
    // INV-PERSIST-2: startup rebuild from an incompatible pre-P5 log must fail
    // clearly instead of serving stale or partial projections.
    let temp = TempDir::with_prefix("legacy-db");
    let home = temp.join("home");
    let data_dir = home.join("data");
    std::fs::create_dir_all(&data_dir).expect("data dir");
    let db_path = data_dir.join("agos.db");
    let bot_id = BotId::parse(BOT_ID).expect("bot id");
    let thread_id = ThreadId::parse(THREAD_ID).expect("thread id");
    let message_id = MessageId::parse(MESSAGE_ID).expect("message id");
    {
        let storage = Storage::open(&db_path).expect("initialize schema");
        let bot = Bot::new(
            bot_id.clone(),
            Some("assistant".to_owned()),
            Timestamp::from_unix_millis(100),
        );
        append_bot_created(&storage, &bot);
        let thread = Thread::new(
            thread_id.clone(),
            bot_id.clone(),
            Some("main".to_owned()),
            Timestamp::from_unix_millis(101),
        );
        append_thread_created(&storage, &thread);
        let item = agos_domain::InboxItem::new(
            message_id.clone(),
            agos_domain::InboxItemType::User,
            agos_domain::DeliveryMode::Steer,
            true,
            MessageSource::Client {
                client_id: "cli".to_owned(),
            },
            vec![ContentBlock::text(
                "hello",
                Provenance::Client {
                    client_id: "cli".to_owned(),
                },
            )],
            "dedup-1",
            None,
            Timestamp::from_unix_millis(102),
        );
        append_inbox_enqueued(&storage, &bot_id, &thread_id, &item);
    }
    {
        let connection = rusqlite::Connection::open(&db_path).expect("raw open db");
        connection
            .execute(
                "INSERT INTO event_log (seq, kind, bot_id, thread_id, payload, created_at)
                 VALUES (4, 'model.requested', ?1, ?2, ?3, 103)",
                rusqlite::params![
                    bot_id.as_str(),
                    thread_id.as_str(),
                    json!({
                        "turn_id": TURN_ID,
                        "message_ids": [message_id.to_string()]
                    })
                    .to_string()
                ],
            )
            .expect("insert legacy model.requested event");
    }
    let (_script_guard, config) =
        config_for(&home, &mock_response_script("legacy-script", &["ok"]));
    let error = Server::start_with_ports(config, test_ports())
        .expect_err("legacy incompatible database must fail startup");
    let message = error.to_string();
    assert!(
        message.contains("incompatible old-version database"),
        "unexpected error: {message}"
    );
    assert!(message.contains("trigger_message_id"), "{message}");
    assert!(message.contains("reply_message_id"), "{message}");
    assert!(message.contains("new data directory"), "{message}");
    assert!(
        !home.join("run/agos.sock").exists(),
        "startup failure must not leave a socket"
    );
}

struct FixedTestClock {
    millis: u64,
}

impl Clock for FixedTestClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.millis)
    }
}

#[test]
fn injected_clock_and_id_generator_are_deterministic() {
    let temp = TempDir::with_prefix("injected-ports");
    let home = temp.join("home");
    let (_script_guard, config) =
        config_for(&home, &mock_response_script("injected-script", &["ok"]));
    let fixed = 1_700_000_000_000_u64;
    let ports = ServerPorts::new(
        Arc::new(FixedTestClock { millis: fixed }),
        Box::new(DeterministicIdGenerator::new(fixed)),
    );
    let server = Server::start_with_ports(config, ports).expect("start with injected ports");
    let client = connect(&server);
    let bot = client
        .bot_create(&BotCreateParams {
            name: Some("deterministic".to_owned()),
        })
        .expect("bot.create")
        .bot;
    assert_eq!(bot.created_at, fixed);
    assert_eq!(bot.id, "bot_018bcfe5-6800-7000-8000-000000000000");
    let thread = client
        .thread_create(&ThreadCreateParams {
            bot_id: bot.id.clone(),
            title: None,
        })
        .expect("thread.create")
        .thread;
    assert_eq!(thread.created_at, fixed);
    assert_eq!(thread.id, "thr_018bcfe5-6800-7000-8000-000000000001");
    let subscription = client.subscribe(&thread.id).expect("subscribe");
    assert_eq!(
        subscription.subscription_id(),
        "subscription_018bcfe5-6800-7000-8000-000000000003"
    );
    assert!(subscription.subscription_id().starts_with("subscription_"));
    drop(subscription);
    drop(client);
}

#[test]
fn binary_logs_oversized_notification_and_closes_connection() {
    let temp = TempDir::with_prefix("bin-big-notify");
    let home = temp.join("home");
    let script_path = temp.join("huge.json");
    let script = json!({
        "name": "binary-huge-script",
        "steps": [{
            "text_chunks": ["x".repeat(1_100_000)],
            "finish_reason": "stop"
        }]
    })
    .to_string();
    write_file(&script_path, &script);

    let mut command = Command::new(env!("CARGO_BIN_EXE_agos-server"));
    command
        .args([
            "--home",
            home.to_str().expect("home utf8"),
            "--mock-script",
            script_path.to_str().expect("script utf8"),
        ])
        .env("AGOS_LOG_LEVEL", "error")
        .env_remove("AGOS_HOME")
        .env_remove("AGOS_SOCKET")
        .env_remove("AGOS_MOCK_SCRIPT");
    let mut child = ChildGuard::spawn_piped(command).expect("spawn server binary");
    let socket_path = home.join("run/agos.sock");
    let mut connected = None;
    wait_until(
        TIMEOUT,
        "server binary to accept connections",
        || match Client::connect(&socket_path) {
            Ok(client) => {
                connected = Some(client);
                true
            }
            Err(_) => false,
        },
    );
    let client = connected.expect("server binary accepted a connection");
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let subscription = subscribe_live(&client, &thread_id);
    let sent = send_text(&client, &thread_id, "go", Some(true), None);
    assert!(!sent.deduplicated);
    let mut closed = false;
    for _ in 0..16 {
        match subscription.next_event_timeout(TIMEOUT) {
            Ok(_) => {}
            Err(_) => {
                closed = true;
                break;
            }
        }
    }
    assert!(
        closed,
        "client connection must be closed on oversized notification"
    );
    drop(subscription);
    drop(client);

    child.kill().expect("kill server binary");
    let output = child.wait_with_output().expect("wait server binary");
    assert!(output.stdout.is_empty(), "stdout must remain empty");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("exceeds 1 MiB line limit"),
        "stderr must record oversized notification: {stderr}"
    );
    assert!(
        stderr.contains("closing connection"),
        "stderr must record connection close: {stderr}"
    );
}

#[test]
fn startup_recovery_resumes_top_level_open_turn_with_restart_notice() {
    // INV-PERSIST-3: server startup recovery resumes an open top-level turn
    // with a deterministic restart continuation notice and no repeated input consumption.
    let temp = TempDir::with_prefix("server-resume");
    let home = temp.join("home");
    std::fs::create_dir_all(home.join("data")).expect("data dir");
    let db_path = home.join("data/agos.db");
    let bot_id = BotId::parse(BOT_ID).expect("bot id");
    let thread_id = ThreadId::parse(THREAD_ID).expect("thread id");
    let trigger = MessageId::parse(MESSAGE_ID).expect("msg id");
    let reply = MessageId::parse("msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60").expect("reply");
    let turn = agos_domain::TurnId::parse(TURN_ID).expect("turn");
    {
        let storage = Storage::open(&db_path).expect("open storage");
        let bot = Bot::new(
            bot_id.clone(),
            Some("assistant".to_owned()),
            Timestamp::from_unix_millis(100),
        );
        append_bot_created(&storage, &bot);
        let thread = Thread::from_parts(
            thread_id.clone(),
            bot_id.clone(),
            Some("main".to_owned()),
            None,
            128,
            agos_domain::ThreadStatus::Active,
            Timestamp::from_unix_millis(101),
        );
        append_thread_created(&storage, &thread);
        let item = agos_domain::InboxItem::new(
            trigger.clone(),
            agos_domain::InboxItemType::User,
            agos_domain::DeliveryMode::Steer,
            true,
            MessageSource::Client {
                client_id: "cli".to_owned(),
            },
            vec![ContentBlock::text(
                "resume after crash",
                Provenance::Client {
                    client_id: "cli".to_owned(),
                },
            )],
            "resume-1",
            None,
            Timestamp::from_unix_millis(102),
        );
        append_inbox_enqueued(&storage, &bot_id, &thread_id, &item);
        append_inbox_delivered(
            &storage,
            &bot_id,
            &thread_id,
            &item,
            Timestamp::from_unix_millis(103),
        );
        append_model_requested(
            &storage,
            &bot_id,
            &thread_id,
            &turn,
            &trigger,
            &reply,
            std::slice::from_ref(&trigger),
            Timestamp::from_unix_millis(104),
        );
    }
    let script = r#"{
        "name": "server-resume",
        "steps": [{
            "expect": {"subset": {"messages": [
                {"content": [{"text": "resume after crash"}]},
                {"content": [{"text": "The server restarted while you were working. Continue from where you left off without repeating completed work."}]}
            ]}},
            "text_chunks": ["resumed reply"],
            "finish_reason": "stop"
        }]
    }"#;
    let (_script_guard, server) = start_server(&home, script);
    let client = connect(&server);
    wait_until(TIMEOUT, "resumed reply committed", || {
        client
            .thread_get(&ThreadGetParams {
                thread_id: thread_id.to_string(),
            })
            .map(|result| result.messages.len() == 3)
            .unwrap_or(false)
    });
    let history = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.to_string(),
        })
        .expect("thread.get");
    let texts: Vec<String> = history
        .messages
        .iter()
        .filter_map(|message| match message.content.first() {
            Some(ContentBlockDto::Text { text, .. }) => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(texts.len(), 3);
    assert_eq!(texts[0], "resume after crash");
    assert_eq!(
        texts[1],
        "The server restarted while you were working. Continue from where you left off without repeating completed work."
    );
    assert_eq!(texts[2], "resumed reply");
    wait_until(TIMEOUT, "resume recovery events persisted", || {
        let Ok(storage) = Storage::open(&db_path) else {
            return false;
        };
        let events = storage
            .read_events(&EventQuery::default())
            .unwrap_or_default();
        events
            .iter()
            .filter(|event| event.kind == EventKind::TurnResumed)
            .count()
            == 1
            && events
                .iter()
                .filter(|event| event.kind == EventKind::ModelRequested)
                .count()
                == 2
    });
    let events = Storage::open(&db_path)
        .expect("storage after resume")
        .read_events(&EventQuery::default())
        .expect("events");
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::TurnResumed)
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::ModelRequested)
            .count(),
        2
    );
    drop(client);
    drop(server);
}

#[test]
fn server_config_wires_retry_exhaustion_and_quota_admission_errors() {
    // INV-SCHED-5: max_queued_turns=0 rejects fresh ready turns with -32004 quota_exceeded
    // without writing events; retry.max_retry_attempts=0 persists retry_exhausted once.
    let temp = TempDir::with_prefix("server-config-wire");
    let home = temp.join("home");
    std::fs::create_dir_all(&home).expect("home dir");
    write_file(
        &home.join("config.toml"),
        "[scheduler]\nmax_queued_turns = 0\n[retry]\nmax_retry_attempts = 0\ninitial_delay_ms = 1\njitter_fraction = 0.0\n",
    );
    let script = r#"{
        "name": "retry-exhaust",
        "steps": [{"error": {"agos_code": "transient", "message": "boom", "retryable": true}}]
    }"#;
    let (_script_guard, config) = config_for(&home, script);
    let server = start_config(config);
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let error = client
        .thread_send(&thread_send_params(&thread_id, "quota", Some(true), None))
        .expect_err("quota exceeded");
    assert_rpc_error(&error, -32004, Some("quota_exceeded"), Some(true));
    let storage = Storage::open(home.join("data/agos.db")).expect("storage open");
    assert!(
        storage
            .inbox_pending(&thread_id.parse().expect("tid"))
            .expect("pending")
            .is_empty()
    );
    drop(storage);
    // wake=false does not create a ready turn and is admitted.
    let parked = send_text(&client, &thread_id, "parked", Some(false), None);
    assert!(!parked.deduplicated);
    drop(server);
    drop(client);

    // A second server without queue limit retries with max_retry_attempts=0 -> retry_exhausted.
    let home2 = temp.join("home2");
    std::fs::create_dir_all(&home2).expect("home2");
    write_file(
        &home2.join("config.toml"),
        "[retry]\nmax_retry_attempts = 0\ninitial_delay_ms = 1\njitter_fraction = 0.0\n",
    );
    let (_script_guard2, config2) = config_for(&home2, script);
    let server2 = start_config(config2);
    let client2 = connect(&server2);
    let (_bot_id2, thread_id2) = create_bot_thread(&client2);
    let live = subscribe_live(&client2, &thread_id2);
    send_text(&client2, &thread_id2, "will exhaust", None, None);
    let events = collect_turn_events(&live);
    assert_eq!(events.len(), 2);
    match &events.last().expect("terminal").event {
        ThreadEventDto::TurnFailed { error, .. } => {
            assert_eq!(error.agos_code, "retry_exhausted");
            assert!(!error.retryable);
            assert!(error.message.contains("Retry attempts exhausted"));
        }
        other => panic!("expected turn.failed retry_exhausted, got {other:?}"),
    }
    let db_path2 = home2.join("data/agos.db");
    wait_until(Duration::from_secs(3), "retry_exhausted persisted", || {
        let Ok(storage) = Storage::open(&db_path2) else {
            return false;
        };
        storage
            .read_events(&EventQuery::default())
            .unwrap_or_default()
            .iter()
            .filter(|event| event.kind == EventKind::ModelFailed)
            .count()
            == 1
    });
    let storage2 = Storage::open(&db_path2).expect("storage2");
    let failed_events: Vec<_> = storage2
        .read_events(&EventQuery::default())
        .expect("events")
        .into_iter()
        .filter(|event| event.kind == EventKind::ModelFailed)
        .collect();
    assert_eq!(failed_events.len(), 1);
    assert_eq!(
        failed_events[0].payload["error"]["agos_code"],
        json!("retry_exhausted")
    );
}

#[test]
fn server_composition_root_injects_tools_hooks_with_empty_default_registry() {
    // INV-REPO-7, INV-REPO-10, INV-TOOL-1: the L2 server composition root
    // constructs the production agos-tools runtime (empty default registry, no
    // fake feature) and injects its hooks into the L1 kernel. A model tool call
    // therefore executes through the tools hook and yields the model-visible
    // unknown-tool error result before the next turn continues.
    let temp = TempDir::with_prefix("server-composition-tools");
    let home = temp.join("home");
    let script = r#"{
        "name": "unknown-tool-continuation",
        "steps": [
            {
                "tool_call_deltas": [
                    {"index": 0, "call_id": "provider-0", "name": "missing_tool", "arguments_delta": "{}"}
                ],
                "text_chunks": [],
                "finish_reason": "tool_calls"
            },
            {
                "text_chunks": ["recovered"],
                "finish_reason": "stop"
            }
        ]
    }"#;
    let (_script_guard, server) = start_server(&home, script);
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let sent = send_text(&client, &thread_id, "go", Some(true), None);
    assert!(!sent.deduplicated);

    wait_until(
        TIMEOUT,
        "unknown tool result and continuation committed",
        || {
            let Ok(got) = client.thread_get(&ThreadGetParams {
                thread_id: thread_id.clone(),
            }) else {
                return false;
            };
            got.messages.iter().any(|message| {
                message.content.iter().any(|block| {
                    matches!(block, ContentBlockDto::Text { text, .. } if text == "recovered")
                })
            })
        },
    );
    let got = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    let tool_result = got
        .messages
        .iter()
        .find(|message| {
            matches!(
                message.source,
                MessageSourceDto::Tool { ref name } if name == "missing_tool"
            )
        })
        .expect("tool result message from tools hook");
    assert!(
        tool_result
            .content
            .iter()
            .any(|block| matches!(block, ContentBlockDto::Unknown)),
        "tool result block should be present (mapped to Unknown in M2 wire DTO)"
    );
    assert!(
        got.messages.iter().any(|message| {
            message.content.iter().any(
                |block| matches!(block, ContentBlockDto::Text { text, .. } if text == "recovered"),
            )
        }),
        "continuation reply after unknown-tool result must be committed"
    );
    let parsed_thread_id: ThreadId = thread_id.parse().expect("thread id");
    let storage = Storage::open(home.join("data/agos.db")).expect("storage open");
    wait_until(TIMEOUT, "unknown tool ledger row persisted", || {
        storage
            .tool_calls_for_thread(&parsed_thread_id)
            .is_ok_and(|calls| !calls.is_empty())
    });
    let calls = storage
        .tool_calls_for_thread(&parsed_thread_id)
        .expect("tool calls");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].tool_name, "missing_tool");
    assert_eq!(
        calls[0]
            .error()
            .expect("parse error")
            .expect("tool error")
            .agos_code,
        "unknown_tool"
    );
    drop(client);
    drop(server);
}
