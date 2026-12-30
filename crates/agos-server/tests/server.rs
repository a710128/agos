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
use agos_tools::FreshIdempotencyGuard;
use agos_tools::fake::{self, FAKE_SHELL, FAKE_SUBAGENT};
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
            priority: None,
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
            priority: None,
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

    // Unknown methods -> -32601.
    for method in ["v0.scheduler.unknown", "v0.unknown.method"] {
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
        .bot_create(&BotCreateParams {
            name: None,
            priority: None,
        })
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
        .bot_create(&BotCreateParams {
            name: None,
            priority: None,
        })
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
            priority: None,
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
            priority: None,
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
            .any(|block| matches!(block, ContentBlockDto::ToolResult { is_error: true, .. })),
        "tool result block should be present as an authoritative ToolResult block"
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

#[test]
fn server_lifecycle_rpc_is_idempotent_cascades_and_pushes_tombstone_events() {
    // INV-THREAD-6/9, INV-PROTO-4: lifecycle RPCs are infallible/idempotent,
    // cascade deterministically, keep tombstone entities readable, and deliver
    // thread.terminated/thread.deleted as the final subscription events.
    let temp = TempDir::with_prefix("server-lifecycle");
    let home = temp.join("home");
    let script = mock_response_script("lifecycle-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);
    let client = connect(&server);

    let bot = client
        .bot_create(&BotCreateParams {
            name: Some("lifecycle".to_owned()),
            priority: None,
        })
        .expect("bot.create")
        .bot;
    let thread1 = client
        .thread_create(&ThreadCreateParams {
            bot_id: bot.id.clone(),
            title: Some("t1".to_owned()),
        })
        .expect("thread.create")
        .thread;
    let thread2 = client
        .thread_create(&ThreadCreateParams {
            bot_id: bot.id.clone(),
            title: Some("t2".to_owned()),
        })
        .expect("thread.create")
        .thread;

    let sub1 = subscribe_live(&client, &thread1.id);
    let sub2 = subscribe_live(&client, &thread2.id);

    // A pending inbox item survives terminate/delete read-only.
    let pending = client
        .thread_send(&thread_send_params(
            &thread1.id,
            "keep me",
            Some(false),
            None,
        ))
        .expect("send wake=false");
    let pending_id = pending.message.id.clone();
    let queued_event = next_event_params(&sub1);
    assert_eq!(queued_event.event.event_type(), "inbox.enqueued");

    let terminated = client
        .thread_terminate(&agos_client::ThreadTerminateParams {
            thread_id: thread1.id.clone(),
        })
        .expect("thread.terminate");
    assert_eq!(terminated.affected_thread_ids, vec![thread1.id.clone()]);
    let terminated_event = next_event_params(&sub1);
    assert_eq!(terminated_event.event.event_type(), "thread.terminated");
    match &terminated_event.event {
        ThreadEventDto::Raw(value) => {
            assert_eq!(value["operation"], json!("terminate"));
            assert_eq!(value["caused_by"]["kind"], json!("thread_terminate"));
            assert_eq!(value["reason"], Value::Null);
        }
        other => panic!("expected raw thread.terminated, got {other:?}"),
    }
    let snapshot = client
        .thread_get(&ThreadGetParams {
            thread_id: thread1.id.clone(),
        })
        .expect("thread.get terminated");
    assert_eq!(
        snapshot.thread.status,
        agos_client::ThreadStatusDto::Terminated
    );
    let inbox = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread1.id.clone(),
        })
        .expect("thread.inbox tombstone");
    assert_eq!(inbox.items.len(), 1);
    assert_eq!(inbox.items[0].id, pending_id);
    assert_eq!(inbox.items[0].thread_id, thread1.id);
    assert_eq!(
        inbox.items[0].item_type,
        agos_client::InboxItemTypeDto::User
    );
    assert_eq!(inbox.items[0].delivery, agos_client::DeliveryModeDto::Steer);
    assert!(!inbox.items[0].wake);
    assert_eq!(
        inbox.items[0].source,
        MessageSourceDto::Client {
            client_id: "cli".to_owned()
        }
    );

    // Repeated terminate is an idempotent empty success with no events.
    let again = client
        .thread_terminate(&agos_client::ThreadTerminateParams {
            thread_id: thread1.id.clone(),
        })
        .expect("thread.terminate again");
    assert!(again.affected_thread_ids.is_empty());
    assert!(sub1.try_next_event().expect("no event").is_none());

    // terminated upgrades to deleted; deleted does not downgrade.
    let deleted = client
        .thread_delete(&agos_client::ThreadDeleteParams {
            thread_id: thread1.id.clone(),
        })
        .expect("thread.delete upgrade");
    assert_eq!(deleted.affected_thread_ids, vec![thread1.id.clone()]);
    let deleted_event = next_event_params(&sub1);
    assert_eq!(deleted_event.event.event_type(), "thread.deleted");
    match &deleted_event.event {
        ThreadEventDto::Raw(value) => {
            assert_eq!(value["operation"], json!("delete"));
            assert_eq!(value["caused_by"]["kind"], json!("thread_delete"));
        }
        other => panic!("expected raw thread.deleted, got {other:?}"),
    }
    let snapshot = client
        .thread_get(&ThreadGetParams {
            thread_id: thread1.id.clone(),
        })
        .expect("thread.get deleted");
    assert_eq!(
        snapshot.thread.status,
        agos_client::ThreadStatusDto::Deleted
    );
    let inbox = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread1.id.clone(),
        })
        .expect("thread.inbox deleted");
    assert_eq!(inbox.items.len(), 1);
    assert_eq!(inbox.items[0].id, pending_id);
    assert!(
        client
            .thread_delete(&agos_client::ThreadDeleteParams {
                thread_id: thread1.id.clone(),
            })
            .expect("thread.delete again")
            .affected_thread_ids
            .is_empty()
    );
    assert!(
        client
            .thread_terminate(&agos_client::ThreadTerminateParams {
                thread_id: thread1.id.clone(),
            })
            .expect("terminate deleted")
            .affected_thread_ids
            .is_empty()
    );
    assert!(sub1.try_next_event().expect("no event").is_none());

    // Missing lifecycle targets and invalid ids.
    let missing = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f";
    assert!(
        client
            .thread_terminate(&agos_client::ThreadTerminateParams {
                thread_id: missing.to_owned(),
            })
            .expect("terminate missing")
            .affected_thread_ids
            .is_empty()
    );
    assert!(
        client
            .thread_delete(&agos_client::ThreadDeleteParams {
                thread_id: missing.to_owned(),
            })
            .expect("delete missing")
            .affected_thread_ids
            .is_empty()
    );
    let invalid = client
        .thread_terminate(&agos_client::ThreadTerminateParams {
            thread_id: "bad".to_owned(),
        })
        .expect_err("invalid id");
    assert_rpc_error(&invalid, -32602, None, None);
    let invalid = client
        .bot_delete(&agos_client::BotDeleteParams {
            bot_id: "bad".to_owned(),
        })
        .expect_err("invalid id");
    assert_rpc_error(&invalid, -32602, None, None);

    // bot.delete cascades remaining non-deleted threads, marks Bot deleted, and
    // does not push bot.deleted into Thread streams.
    let bot_deleted = client
        .bot_delete(&agos_client::BotDeleteParams {
            bot_id: bot.id.clone(),
        })
        .expect("bot.delete");
    assert_eq!(bot_deleted.affected_thread_ids, vec![thread2.id.clone()]);
    let thread2_deleted = next_event_params(&sub2);
    assert_eq!(thread2_deleted.event.event_type(), "thread.deleted");
    match &thread2_deleted.event {
        ThreadEventDto::Raw(value) => {
            assert_eq!(value["caused_by"]["kind"], json!("bot_delete"));
            assert_eq!(value["caused_by"]["bot_id"], json!(bot.id));
        }
        other => panic!("expected raw thread.deleted, got {other:?}"),
    }
    assert!(sub2.try_next_event().expect("no bot.deleted").is_none());
    let fetched = client
        .bot_get(&BotGetParams {
            bot_id: bot.id.clone(),
        })
        .expect("bot.get deleted")
        .bot;
    assert_eq!(fetched.status, agos_client::BotStatusDto::Deleted);
    let snapshot = client
        .thread_get(&ThreadGetParams {
            thread_id: thread2.id.clone(),
        })
        .expect("thread.get bot deleted");
    assert_eq!(
        snapshot.thread.status,
        agos_client::ThreadStatusDto::Deleted
    );
    assert!(
        client
            .bot_delete(&agos_client::BotDeleteParams {
                bot_id: bot.id.clone(),
            })
            .expect("bot.delete again")
            .affected_thread_ids
            .is_empty()
    );
    assert!(
        client
            .bot_delete(&agos_client::BotDeleteParams {
                bot_id: BOT_ID.to_owned(),
            })
            .expect("bot.delete missing")
            .affected_thread_ids
            .is_empty()
    );
    let error = client
        .thread_create(&ThreadCreateParams {
            bot_id: bot.id.clone(),
            title: None,
        })
        .expect_err("deleted bot create conflict");
    assert_rpc_error(&error, -32002, Some("conflict"), Some(false));
    let error = client
        .thread_send(&thread_send_params(&thread2.id, "blocked", None, None))
        .expect_err("deleted thread send conflict");
    assert_rpc_error(&error, -32002, Some("conflict"), Some(false));

    drop(sub1);
    drop(sub2);
    drop(client);
}

#[test]
fn server_inbox_query_and_controls_follow_delivery_conflict_and_tombstone_rules() {
    // INV-PROTO-4, INV-THREAD-9: inbox query reflects enqueue order, controls
    // append inbox.delivery.changed/inbox.cancelled, conflicts return
    // -32002/inbox_conflict/retryable=false, and tombstones keep read-only inbox.
    let temp = TempDir::with_prefix("server-inbox");
    let home = temp.join("home");
    let script = r#"{
        "name": "inbox-script",
        "steps": [{"text_chunks": ["resumed reply"], "finish_reason": "stop"}]
    }"#;
    let (_script_guard, server) = start_server(&home, script);
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let sub = subscribe_live(&client, &thread_id);

    let first = send_text(&client, &thread_id, "first", Some(false), None);
    let second = client
        .thread_send(&agos_client::ThreadSendParams {
            thread_id: thread_id.clone(),
            content: vec![ContentBlockDto::Text {
                text: "second".to_owned(),
                provenance: None,
            }],
            delivery: Some(agos_client::DeliveryModeDto::Queue),
            wake: Some(false),
            dedup_key: Some("second".to_owned()),
        })
        .expect("send queue");
    let items = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.inbox");
    assert_eq!(items.items.len(), 2);
    assert_eq!(items.items[0].id, first.message.id);
    assert_eq!(items.items[0].delivery, agos_client::DeliveryModeDto::Steer);
    assert_eq!(items.items[1].id, second.message.id);
    assert_eq!(items.items[1].delivery, agos_client::DeliveryModeDto::Queue);
    assert!(items.items.iter().all(|item| item.thread_id == thread_id));
    // Drain the two enqueue notifications.
    for _ in 0..2 {
        let event = next_event_params(&sub);
        assert_eq!(event.event.event_type(), "inbox.enqueued");
    }

    // Same-delivery change is a conflict without events.
    let error = client
        .inbox_queue(&agos_client::ThreadInboxQueueParams {
            thread_id: thread_id.clone(),
            inbox_id: second.message.id.clone(),
        })
        .expect_err("queue -> queue conflict");
    assert_rpc_error(&error, -32002, Some("inbox_conflict"), Some(false));
    assert!(sub.try_next_event().expect("no conflict event").is_none());

    // steer -> queue appends inbox.delivery.changed without waking.
    assert_eq!(
        client
            .inbox_queue(&agos_client::ThreadInboxQueueParams {
                thread_id: thread_id.clone(),
                inbox_id: first.message.id.clone(),
            })
            .expect("steer -> queue"),
        agos_client::ThreadInboxQueueResult {}
    );
    let changed = next_event_params(&sub);
    assert_eq!(changed.event.event_type(), "inbox.delivery.changed");
    match &changed.event {
        ThreadEventDto::Raw(value) => {
            assert_eq!(value["inbox_id"], json!(first.message.id));
            assert_eq!(value["delivery"], json!("queue"));
        }
        other => panic!("expected raw inbox.delivery.changed, got {other:?}"),
    }
    let items = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.inbox after queue");
    assert_eq!(items.items.len(), 2);
    assert_eq!(items.items[0].delivery, agos_client::DeliveryModeDto::Queue);

    // queue -> steer appends inbox.delivery.changed and wakes the Thread.
    client
        .inbox_steer(&agos_client::ThreadInboxSteerParams {
            thread_id: thread_id.clone(),
            inbox_id: first.message.id.clone(),
        })
        .expect("queue -> steer");
    let changed = next_event_params(&sub);
    assert_eq!(changed.event.event_type(), "inbox.delivery.changed");
    match &changed.event {
        ThreadEventDto::Raw(value) => {
            assert_eq!(value["inbox_id"], json!(first.message.id));
            assert_eq!(value["delivery"], json!("steer"));
        }
        other => panic!("expected raw inbox.delivery.changed, got {other:?}"),
    }
    wait_until(TIMEOUT, "steered item delivered and replied", || {
        client
            .thread_get(&ThreadGetParams {
                thread_id: thread_id.clone(),
            })
            .is_ok_and(|snapshot| {
                snapshot.messages.iter().any(|message| {
                    message.content.iter().any(|block| {
                        matches!(block, ContentBlockDto::Text { text, .. } if text == "resumed reply")
                    })
                })
            })
    });

    // Delivered and missing inbox items both conflict.
    for inbox_id in [first.message.id.clone(), MESSAGE_ID.to_owned()] {
        let error = client
            .inbox_cancel(&agos_client::ThreadInboxCancelParams {
                thread_id: thread_id.clone(),
                inbox_id,
            })
            .expect_err("cancel conflict");
        assert_rpc_error(&error, -32002, Some("inbox_conflict"), Some(false));
    }

    // Cancel a pending item writes inbox.cancelled and repeats conflict.
    let third = send_text(&client, &thread_id, "third", Some(false), None);
    let items = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.inbox cancel target");
    assert!(items.items.iter().any(|item| item.id == third.message.id));
    assert_eq!(
        client
            .inbox_cancel(&agos_client::ThreadInboxCancelParams {
                thread_id: thread_id.clone(),
                inbox_id: third.message.id.clone(),
            })
            .expect("cancel pending"),
        agos_client::ThreadInboxCancelResult {}
    );
    let items = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.inbox after cancel");
    assert!(items.items.iter().all(|item| item.id != third.message.id));
    let error = client
        .inbox_cancel(&agos_client::ThreadInboxCancelParams {
            thread_id: thread_id.clone(),
            inbox_id: third.message.id.clone(),
        })
        .expect_err("second cancel conflict");
    assert_rpc_error(&error, -32002, Some("inbox_conflict"), Some(false));

    // Tombstone keeps pending inbox readable and rejects all controls.
    let tomb_pending = send_text(&client, &thread_id, "tombstone", Some(false), None);
    client
        .thread_terminate(&agos_client::ThreadTerminateParams {
            thread_id: thread_id.clone(),
        })
        .expect("terminate");
    let items = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread_id.clone(),
        })
        .expect("inbox tombstone");
    assert!(
        items
            .items
            .iter()
            .any(|item| item.id == tomb_pending.message.id)
    );
    let error = client
        .inbox_steer(&agos_client::ThreadInboxSteerParams {
            thread_id: thread_id.clone(),
            inbox_id: tomb_pending.message.id.clone(),
        })
        .expect_err("tombstone steer conflict");
    assert_rpc_error(&error, -32002, Some("inbox_conflict"), Some(false));
    let error = client
        .inbox_queue(&agos_client::ThreadInboxQueueParams {
            thread_id: thread_id.clone(),
            inbox_id: tomb_pending.message.id.clone(),
        })
        .expect_err("tombstone queue conflict");
    assert_rpc_error(&error, -32002, Some("inbox_conflict"), Some(false));
    let error = client
        .inbox_cancel(&agos_client::ThreadInboxCancelParams {
            thread_id: thread_id.clone(),
            inbox_id: tomb_pending.message.id.clone(),
        })
        .expect_err("tombstone cancel conflict");
    assert_rpc_error(&error, -32002, Some("inbox_conflict"), Some(false));

    // Missing threads / invalid identifiers.
    let unknown_thread = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f";
    let error = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: unknown_thread.to_owned(),
        })
        .expect_err("inbox missing thread");
    assert_rpc_error(&error, -32001, Some("thread_not_found"), Some(false));
    let error = client
        .inbox_cancel(&agos_client::ThreadInboxCancelParams {
            thread_id: unknown_thread.to_owned(),
            inbox_id: MESSAGE_ID.to_owned(),
        })
        .expect_err("inbox control missing thread");
    assert_rpc_error(&error, -32001, Some("thread_not_found"), Some(false));
    let error = client
        .inbox_cancel(&agos_client::ThreadInboxCancelParams {
            thread_id: thread_id.clone(),
            inbox_id: "bad".to_owned(),
        })
        .expect_err("inbox control invalid inbox id");
    assert_rpc_error(&error, -32602, None, None);

    drop(sub);
    drop(client);
}

struct GatedModelDriver {
    calls: std::sync::atomic::AtomicUsize,
    entered: std::sync::mpsc::Sender<usize>,
    release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

struct GatedModelStream {
    release: Option<std::sync::mpsc::Receiver<()>>,
    step: u8,
}

impl agos_model::ModelStream for GatedModelStream {
    fn next_event(&mut self) -> Option<agos_model::ModelEvent> {
        if let Some(release) = self.release.take() {
            let _ = release.recv();
        }
        match self.step {
            0 => {
                self.step = 1;
                Some(agos_model::ModelEvent::TextDelta {
                    delta: "late".to_owned(),
                })
            }
            1 => {
                self.step = 2;
                Some(agos_model::ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                })
            }
            _ => None,
        }
    }
}

struct ImmediateModelStream {
    step: u8,
}

impl agos_model::ModelStream for ImmediateModelStream {
    fn next_event(&mut self) -> Option<agos_model::ModelEvent> {
        match self.step {
            0 => {
                self.step = 1;
                Some(agos_model::ModelEvent::TextDelta {
                    delta: "resumed reply".to_owned(),
                })
            }
            1 => {
                self.step = 2;
                Some(agos_model::ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                })
            }
            _ => None,
        }
    }
}

impl agos_model::ModelDriver for GatedModelDriver {
    fn driver_name(&self) -> &str {
        "gated"
    }

    fn model_name(&self) -> &str {
        "gated"
    }

    fn stream(
        &self,
        _request: agos_model::ModelInput,
    ) -> Result<Box<dyn agos_model::ModelStream>, agos_model::ModelError> {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let _ = self.entered.send(call);
        if call == 0 {
            let release = self
                .release
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take();
            Ok(Box::new(GatedModelStream { release, step: 0 }))
        } else {
            Ok(Box::new(ImmediateModelStream { step: 0 }))
        }
    }
}

struct ReleaseOnDrop(Option<std::sync::mpsc::Sender<()>>);

impl ReleaseOnDrop {
    fn release(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.release();
    }
}

#[test]
fn server_interrupt_is_immediate_repeat_false_preserves_inbox_and_metrics() {
    // INV-PROTO-4, INV-SCHED-4, INV-THREAD-9, ADR-0019: interrupt returns
    // immediately without waiting for model/storage, keeps the Thread active,
    // preserves inbox/history, and idle/repeat/tombstone/missing are false no-ops.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let driver = Arc::new(GatedModelDriver {
        calls: std::sync::atomic::AtomicUsize::new(0),
        entered: entered_tx,
        release: std::sync::Mutex::new(Some(release_rx)),
    });
    let temp = TempDir::with_prefix("server-interrupt");
    let home = temp.join("home");
    let (_script_guard, config) = config_for(
        &home,
        &mock_response_script("interrupt-unused", &["unused"]),
    );
    let server =
        Server::start_with_ports(config, test_ports().with_model_driver(driver)).expect("start");
    let _release_guard = ReleaseOnDrop(Some(release_tx));
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let sub = subscribe_live(&client, &thread_id);

    send_text(&client, &thread_id, "active", Some(true), None);
    let first_call = entered_rx
        .recv_timeout(TIMEOUT)
        .expect("model call entered");
    assert_eq!(first_call, 0);
    let parked = send_text(&client, &thread_id, "parked steer", Some(false), None);

    // The interrupt RPC returns while the model worker is still blocked.
    let interrupted = client
        .thread_interrupt(&agos_client::ThreadInterruptParams {
            thread_id: thread_id.clone(),
            resume: None,
        })
        .expect("thread.interrupt");
    assert!(interrupted.interrupted);

    let snapshot = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get during interrupt");
    assert_eq!(snapshot.thread.status, agos_client::ThreadStatusDto::Active);
    let inbox = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.inbox after interrupt");
    assert!(inbox.items.iter().any(|item| item.id == parked.message.id));

    // Cancellation events arrive in close order with execution.interrupted last.
    let mut saw_model_failed_cancelled = false;
    let deadline = std::time::Instant::now() + TIMEOUT;
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for execution.interrupted"
        );
        let event = next_event_params(&sub);
        let event_type = event.event.event_type();
        if event_type == "model.failed"
            && let ThreadEventDto::Raw(value) = &event.event
            && value["error"]["agos_code"] == json!("cancelled")
        {
            saw_model_failed_cancelled = true;
        }
        if event_type == "execution.interrupted" {
            assert!(
                saw_model_failed_cancelled,
                "model.failed(cancelled) must precede execution.interrupted"
            );
            match &event.event {
                ThreadEventDto::Raw(value) => assert_eq!(value["reason"], json!("user")),
                _ => panic!("expected raw execution.interrupted"),
            }
            break;
        }
    }

    // Repeated interrupt on the interrupted (idle) Thread returns false.
    let idle = client
        .thread_interrupt(&agos_client::ThreadInterruptParams {
            thread_id: thread_id.clone(),
            resume: None,
        })
        .expect("idle interrupt");
    assert!(!idle.interrupted);

    let metrics = client.scheduler_metrics().expect("scheduler.metrics");
    assert_eq!(metrics.interrupt_count, 1);

    // Missing and tombstoned targets are idempotent false no-ops.
    let missing = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f";
    assert!(
        !client
            .thread_interrupt(&agos_client::ThreadInterruptParams {
                thread_id: missing.to_owned(),
                resume: None,
            })
            .expect("missing interrupt")
            .interrupted
    );
    client
        .thread_terminate(&agos_client::ThreadTerminateParams {
            thread_id: thread_id.clone(),
        })
        .expect("terminate");
    assert!(
        !client
            .thread_interrupt(&agos_client::ThreadInterruptParams {
                thread_id: thread_id.clone(),
                resume: Some(true),
            })
            .expect("tombstone interrupt")
            .interrupted
    );
    let invalid = client
        .thread_interrupt(&agos_client::ThreadInterruptParams {
            thread_id: "bad".to_owned(),
            resume: None,
        })
        .expect_err("invalid interrupt id");
    assert_rpc_error(&invalid, -32602, None, None);

    drop(sub);
    drop(client);
}

#[test]
fn server_interrupt_resume_wakes_only_pending_steer_and_keeps_history() {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let driver = Arc::new(GatedModelDriver {
        calls: std::sync::atomic::AtomicUsize::new(0),
        entered: entered_tx,
        release: std::sync::Mutex::new(Some(release_rx)),
    });
    let temp = TempDir::with_prefix("server-interrupt-resume");
    let home = temp.join("home");
    let (_script_guard, config) = config_for(
        &home,
        &mock_response_script("interrupt-resume-unused", &["unused"]),
    );
    let server =
        Server::start_with_ports(config, test_ports().with_model_driver(driver)).expect("start");
    let _release_guard = ReleaseOnDrop(Some(release_tx));
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);

    send_text(&client, &thread_id, "active", Some(true), None);
    entered_rx
        .recv_timeout(TIMEOUT)
        .expect("model call entered");
    let parked = send_text(&client, &thread_id, "parked steer", Some(false), None);

    let interrupted = client
        .thread_interrupt(&agos_client::ThreadInterruptParams {
            thread_id: thread_id.clone(),
            resume: Some(true),
        })
        .expect("thread.interrupt resume");
    assert!(interrupted.interrupted);

    // resume=true starts a new turn from the preserved steer input while the
    // first model worker is still blocked; its late result is discarded.
    wait_until(TIMEOUT, "resumed turn completed", || {
        client
            .thread_get(&ThreadGetParams {
                thread_id: thread_id.clone(),
            })
            .is_ok_and(|snapshot| {
                snapshot.messages.iter().any(|message| {
                    message.content.iter().any(|block| {
                        matches!(block, ContentBlockDto::Text { text, .. } if text == "resumed reply")
                    })
                })
            })
    });
    let snapshot = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get resumed");
    assert_eq!(snapshot.thread.status, agos_client::ThreadStatusDto::Active);
    assert!(
        snapshot
            .messages
            .iter()
            .any(|message| message.id == parked.message.id)
    );
    assert!(snapshot.messages.iter().all(|message| {
        !message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlockDto::Text { text, .. } if text == "late"))
    }));
    let metrics = client.scheduler_metrics().expect("scheduler.metrics");
    assert_eq!(metrics.interrupt_count, 1);
    drop(client);
}

#[test]
fn server_background_and_scheduler_metrics_shapes_and_restart_reset() {
    // INV-SCHED-1/2/4, INV-PROTO-4: background is an idempotent empty result
    // without blocking tools, and scheduler.metrics is deterministic in-memory
    // JSON that resets on restart.
    let temp = TempDir::with_prefix("server-metrics");
    let home = temp.join("home");
    std::fs::create_dir_all(&home).expect("home");
    write_file(
        &home.join("config.toml"),
        "[scheduler]\nmax_queued_turns = 0\n",
    );
    let script = mock_response_script("metrics-script", &["ok"]);
    let (_script_guard, config) = config_for(&home, &script);
    let server = start_config(config);
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);

    let initial = client.scheduler_metrics().expect("metrics initial");
    assert_eq!(initial.cancel_count, 0);
    assert_eq!(initial.interrupt_count, 0);
    assert_eq!(initial.retry_count, 0);
    assert_eq!(initial.admission_rejected, 0);
    assert_eq!(initial.slots.global.used, 0);
    assert_eq!(initial.slots.global.limit, 0);
    assert!(initial.slots.pools.is_empty());
    assert!(initial.queues.by_priority.is_empty());

    // Background on idle/missing/tombstone Threads succeeds empty without events.
    let sub = subscribe_live(&client, &thread_id);
    assert!(
        client
            .thread_background(&agos_client::ThreadBackgroundParams {
                thread_id: thread_id.clone(),
            })
            .expect("background idle")
            .backgrounded_job_ids
            .is_empty()
    );
    let missing = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5f";
    assert!(
        client
            .thread_background(&agos_client::ThreadBackgroundParams {
                thread_id: missing.to_owned(),
            })
            .expect("background missing")
            .backgrounded_job_ids
            .is_empty()
    );
    let invalid = client
        .thread_background(&agos_client::ThreadBackgroundParams {
            thread_id: "bad".to_owned(),
        })
        .expect_err("invalid background id");
    assert_rpc_error(&invalid, -32602, None, None);
    assert!(sub.try_next_event().expect("no background event").is_none());

    // quota rejection increments admission_rejected and is exposed in metrics.
    let error = client
        .thread_send(&thread_send_params(&thread_id, "quota", Some(true), None))
        .expect_err("quota rejected");
    assert_rpc_error(&error, -32004, Some("quota_exceeded"), Some(true));
    let rejected = client.scheduler_metrics().expect("metrics rejected");
    assert_eq!(rejected.admission_rejected, 1);
    assert_eq!(rejected.queues.ready, 0);
    assert_eq!(rejected.queues.queued_for_slot, 0);
    assert_eq!(rejected.queues.retry_wait, 0);
    assert_eq!(rejected.queues.waiting_child, 0);
    assert_eq!(rejected.threads.blocked, 1);

    // Raw response shape matches the documented deterministic object.
    let mut stream = raw_connect(&server);
    raw_send_line(
        &mut stream,
        &json!({
            "jsonrpc": "2.0",
            "id": "metrics",
            "method": "v0.scheduler.metrics",
            "params": {},
            "future_field": true
        })
        .to_string(),
    );
    let response = raw_read_value(&mut stream);
    assert_eq!(response.get("id"), Some(&json!("metrics")));
    let result = response.get("result").expect("metrics result");
    let mut keys: Vec<&str> = result
        .as_object()
        .expect("metrics object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec![
            "admission_rejected",
            "cancel_count",
            "interrupt_count",
            "jobs",
            "queues",
            "retry_count",
            "slots",
            "threads",
            "wait_ms"
        ]
    );
    let mut queue_keys: Vec<&str> = result["queues"]
        .as_object()
        .expect("queues")
        .keys()
        .map(String::as_str)
        .collect();
    queue_keys.sort_unstable();
    assert_eq!(
        queue_keys,
        vec![
            "by_priority",
            "queued_for_slot",
            "ready",
            "retry_wait",
            "waiting_child"
        ]
    );
    let mut slot_keys: Vec<&str> = result["slots"]
        .as_object()
        .expect("slots")
        .keys()
        .map(String::as_str)
        .collect();
    slot_keys.sort_unstable();
    assert_eq!(slot_keys, vec!["global", "pools"]);
    let mut thread_keys: Vec<&str> = result["threads"]
        .as_object()
        .expect("threads")
        .keys()
        .map(String::as_str)
        .collect();
    thread_keys.sort_unstable();
    assert_eq!(
        thread_keys,
        vec!["blocked", "running_model", "running_tools", "waiting_child"]
    );
    let mut job_keys: Vec<&str> = result["jobs"]
        .as_object()
        .expect("jobs")
        .keys()
        .map(String::as_str)
        .collect();
    job_keys.sort_unstable();
    assert_eq!(job_keys, vec!["backgrounded", "running"]);
    let mut wait_keys: Vec<&str> = result["wait_ms"]
        .as_object()
        .expect("wait_ms")
        .keys()
        .map(String::as_str)
        .collect();
    wait_keys.sort_unstable();
    assert_eq!(wait_keys, vec!["current_max", "max", "total"]);
    assert_eq!(result["admission_rejected"], json!(1));
    drop(stream);
    // Invalid params shape is rejected.
    let mut stream = raw_connect(&server);
    raw_send_line(
        &mut stream,
        r#"{"jsonrpc":"2.0","id":"bad","method":"v0.scheduler.metrics","params":[]}"#,
    );
    assert_eq!(raw_error_code(&raw_read_value(&mut stream)), -32602);
    drop(stream);
    drop(sub);
    drop(client);
    drop(server);

    // Restart clears in-memory metrics counters.
    let (_script_guard2, config2) = config_for(&home, &script);
    let server2 = start_config(config2);
    let client2 = connect(&server2);
    let restarted = client2.scheduler_metrics().expect("metrics restarted");
    assert_eq!(restarted.admission_rejected, 0);
    assert_eq!(restarted.cancel_count, 0);
    assert_eq!(restarted.interrupt_count, 0);
    assert_eq!(restarted.retry_count, 0);
    drop(client2);
}

#[test]
fn server_inbox_steer_then_queue_in_active_turn_does_not_wake_and_restart_stays_blocked() {
    // INV-THREAD-3, INV-PERSIST-3: a wake=false queue item that is
    // steered then queued back during an active turn must not be delivered when
    // that turn ends, must not start a new turn, and must not wake after restart.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let driver = Arc::new(GatedModelDriver {
        calls: std::sync::atomic::AtomicUsize::new(0),
        entered: entered_tx,
        release: std::sync::Mutex::new(Some(release_rx)),
    });
    let temp = TempDir::with_prefix("server-steer-queue");
    let home = temp.join("home");
    let (_script_guard, config) = config_for(
        &home,
        &mock_response_script("steer-queue-unused", &["unused"]),
    );
    let server = Server::start_with_ports(config, test_ports().with_model_driver(driver.clone()))
        .expect("start");
    let mut release_guard = ReleaseOnDrop(Some(release_tx));
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);

    send_text(&client, &thread_id, "active turn", Some(true), None);
    let first_call = entered_rx
        .recv_timeout(TIMEOUT)
        .expect("model call entered");
    assert_eq!(first_call, 0);
    let pending = client
        .thread_send(&agos_client::ThreadSendParams {
            thread_id: thread_id.clone(),
            content: vec![ContentBlockDto::Text {
                text: "queued-wake-false".to_owned(),
                provenance: None,
            }],
            delivery: Some(agos_client::DeliveryModeDto::Queue),
            wake: Some(false),
            dedup_key: Some("queued-wake-false".to_owned()),
        })
        .expect("send queue wake=false");
    client
        .inbox_steer(&agos_client::ThreadInboxSteerParams {
            thread_id: thread_id.clone(),
            inbox_id: pending.message.id.clone(),
        })
        .expect("steer during active turn");
    client
        .inbox_queue(&agos_client::ThreadInboxQueueParams {
            thread_id: thread_id.clone(),
            inbox_id: pending.message.id.clone(),
        })
        .expect("queue back");
    let inbox = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread_id.clone(),
        })
        .expect("inbox while active");
    assert_eq!(inbox.items.len(), 1);
    assert_eq!(inbox.items[0].id, pending.message.id);
    assert_eq!(inbox.items[0].delivery, agos_client::DeliveryModeDto::Queue);
    assert!(!inbox.items[0].wake);

    release_guard.release();
    wait_until(TIMEOUT, "active turn completes", || {
        client
            .thread_get(&ThreadGetParams {
                thread_id: thread_id.clone(),
            })
            .is_ok_and(|snapshot| snapshot.messages.len() == 2)
    });
    wait_until(TIMEOUT, "thread becomes blocked without new turn", || {
        client
            .scheduler_metrics()
            .is_ok_and(|metrics| metrics.threads.blocked == 1)
    });
    assert_eq!(driver.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    let history = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("history");
    assert_eq!(history.messages.len(), 2);
    assert!(history.messages.iter().all(|message| {
        message.content.iter().all(|block| {
            !matches!(block, ContentBlockDto::Text { text, .. } if text == "queued-wake-false")
        })
    }));
    let inbox = client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread_id.clone(),
        })
        .expect("inbox after turn");
    assert_eq!(inbox.items.len(), 1);
    assert_eq!(inbox.items[0].id, pending.message.id);
    assert_eq!(inbox.items[0].delivery, agos_client::DeliveryModeDto::Queue);

    // Wait for async best-effort persistence before restarting.
    let parsed_thread: ThreadId = thread_id.parse().expect("thread id");
    wait_until(TIMEOUT, "steer/queue and pending inbox persisted", || {
        let Ok(storage) = Storage::open(home.join("data/agos.db")) else {
            return false;
        };
        let events_changed = storage
            .read_events(&EventQuery {
                thread_id: Some(parsed_thread.clone()),
                ..EventQuery::default()
            })
            .is_ok_and(|events| {
                events
                    .iter()
                    .filter(|event| event.kind == EventKind::InboxDeliveryChanged)
                    .count()
                    == 2
            });
        let pending_id = MessageId::parse(&pending.message.id).expect("pending message id");
        let pending_ok = storage.inbox_pending(&parsed_thread).is_ok_and(|entries| {
            entries.len() == 1
                && entries[0].item.id == pending_id
                && entries[0].item.delivery == agos_domain::DeliveryMode::Queue
        });
        events_changed && pending_ok
    });
    drop(inbox);
    drop(history);
    drop(client);
    drop(server);

    let (_restart_script_guard, restart_config) = config_for(
        &home,
        &mock_response_script("steer-queue-restart", &["must not run"]),
    );
    let restarted = start_config(restart_config);
    let restarted_client = connect(&restarted);
    wait_until(TIMEOUT, "restarted thread stays blocked", || {
        restarted_client
            .scheduler_metrics()
            .is_ok_and(|metrics| metrics.threads.blocked == 1)
    });
    let history = restarted_client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("restart history");
    assert_eq!(history.messages.len(), 2);
    assert!(history.messages.iter().all(|message| {
        message.content.iter().all(|block| {
            !matches!(block, ContentBlockDto::Text { text, .. } if text == "queued-wake-false")
        })
    }));
    let inbox = restarted_client
        .thread_inbox(&agos_client::ThreadInboxParams {
            thread_id: thread_id.clone(),
        })
        .expect("restart inbox");
    assert_eq!(inbox.items.len(), 1);
    assert_eq!(inbox.items[0].id, pending.message.id);
    assert_eq!(inbox.items[0].delivery, agos_client::DeliveryModeDto::Queue);
    drop(restarted_client);
}

#[test]
fn server_foreground_tool_background_conversion_publishes_atomic_lane_batch() {
    // INV-TOOL-1, INV-THREAD-5, INV-SCHED-2, INV-PERSIST-1: a real socket
    // thread.background call converts a running foreground fake_shell job via
    // the injected L2 test runtime, returns its job id, publishes the
    // conversion batch in lane order, and later delivers the synthetic
    // completion notification. Production default registry stays empty.
    let script = r#"{
        "name": "server-background-conversion",
        "steps": [
            {
                "tool_call_deltas": [{
                    "index": 0,
                    "call_id": "provider-bg",
                    "name": "fake_shell",
                    "arguments_delta": "{\"command\":\"block\",\"gate_id\":\"srv-bg\"}"
                }],
                "text_chunks": [],
                "finish_reason": "tool_calls"
            },
            {"text_chunks": ["continued after background"], "finish_reason": "stop"},
            {"text_chunks": ["notification turn"], "finish_reason": "stop"}
        ]
    }"#;
    let (runtime, controller) = fake::test_runtime(Arc::new(FreshIdempotencyGuard));
    let temp = TempDir::with_prefix("server-bg-convert");
    let home = temp.join("home");
    let (_script_guard, config) = config_for(&home, script);
    let server =
        Server::start_with_ports(config, test_ports().with_tool_runtime(runtime)).expect("start");
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let sub = subscribe_live(&client, &thread_id);
    send_text(
        &client,
        &thread_id,
        "start foreground shell",
        Some(true),
        None,
    );

    let job_id = loop {
        let params = next_event_params(&sub);
        if params.event.event_type() != "job.started" {
            continue;
        }
        let ThreadEventDto::Raw(value) = &params.event else {
            panic!("job.started must be a raw event");
        };
        assert_eq!(value["tool_name"], json!(FAKE_SHELL));
        assert_eq!(value["background"], json!(false));
        break value["job_id"].as_str().expect("job id").to_owned();
    };
    let converted = client
        .thread_background(&agos_client::ThreadBackgroundParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.background");
    assert_eq!(converted.backgrounded_job_ids, vec![job_id.clone()]);

    // Read the lane batch up to the synthetic background reminder.
    let mut batch: Vec<(String, Value)> = Vec::new();
    loop {
        let params = next_event_params(&sub);
        let kind = params.event.event_type().to_owned();
        let raw = match &params.event {
            ThreadEventDto::Raw(value) => value.clone(),
            _ => json!({}),
        };
        batch.push((kind, raw));
        if batch.last().is_some_and(|(kind, raw)| {
            kind == "inbox.enqueued" && raw["item"]["metadata"]["kind"] == json!("backgrounded")
        }) {
            break;
        }
    }
    let position = |kind: &str| {
        batch
            .iter()
            .position(|(event_kind, _)| event_kind == kind)
            .unwrap_or_else(|| {
                panic!(
                    "missing {kind} in conversion batch: {:?}",
                    batch.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>()
                )
            })
    };
    assert!(position("job.backgrounded") < position("tool.call.completed"));
    assert!(position("tool.call.completed") < position("message.appended"));
    assert!(position("message.appended") < position("inbox.enqueued"));
    let (_, backgrounded) = &batch[position("job.backgrounded")];
    assert_eq!(backgrounded["job_id"], json!(job_id));
    assert!(backgrounded["notification_id"].as_str().is_some());
    let (_, completed) = &batch[position("tool.call.completed")];
    assert_eq!(completed["call_id"], json!(job_id));
    assert_eq!(completed["status"], json!("ok"));
    assert_eq!(completed["result"]["status"], json!("running"));
    assert!(
        completed["result"]["output"]
            .as_str()
            .is_some_and(|text| text.contains("Command moved to the background"))
    );
    let (_, reminder) = &batch[position("inbox.enqueued")];
    assert_eq!(reminder["item"]["type"], json!("synthetic"));
    assert_eq!(reminder["item"]["metadata"]["job_id"], json!(job_id));

    // Repeating background conversion while already background is an empty
    // idempotent no-op (no second job.backgrounded event is produced).
    assert!(
        client
            .thread_background(&agos_client::ThreadBackgroundParams {
                thread_id: thread_id.clone(),
            })
            .expect("repeat background")
            .backgrounded_job_ids
            .is_empty()
    );
    wait_until(TIMEOUT, "continuation after background", || {
        client
            .thread_get(&ThreadGetParams {
                thread_id: thread_id.clone(),
            })
            .is_ok_and(|history| {
                history.messages.iter().any(|message| {
                    message.content.iter().any(
                        |block| matches!(block, ContentBlockDto::Text { text, .. } if text == "continued after background"),
                    )
                })
            })
    });
    assert!(controller.release_job("srv-bg"));
    wait_until(TIMEOUT, "notification turn after job completion", || {
        client
            .thread_get(&ThreadGetParams {
                thread_id: thread_id.clone(),
            })
            .is_ok_and(|history| {
                history.messages.iter().any(|message| {
                    message.content.iter().any(
                        |block| matches!(block, ContentBlockDto::Text { text, .. } if text == "notification turn"),
                    )
                })
            })
    });
    // The job completion batch must publish job.completed(completed) before a
    // synthetic notification inbox.enqueued (<shell> marker).
    let mut saw_completed = false;
    let mut saw_notification = false;
    while !(saw_completed && saw_notification) {
        let params = next_event_params(&sub);
        let ThreadEventDto::Raw(value) = &params.event else {
            continue;
        };
        match value["type"].as_str() {
            Some("job.completed") if value["status"] == json!("completed") => {
                assert_eq!(value["job_id"], json!(job_id));
                saw_completed = true;
            }
            Some("inbox.enqueued") if saw_completed => {
                assert_eq!(value["item"]["type"], json!("synthetic"));
                saw_notification = true;
            }
            _ => {}
        }
    }
    drop(sub);
    drop(client);
}

struct OrderProbeDriver {
    calls: std::sync::atomic::AtomicUsize,
    entered: std::sync::mpsc::Sender<usize>,
    release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    thread_ids: std::sync::Mutex<Vec<ThreadId>>,
}

impl agos_model::ModelDriver for OrderProbeDriver {
    fn driver_name(&self) -> &str {
        "order-probe"
    }

    fn model_name(&self) -> &str {
        "order-probe"
    }

    fn stream(
        &self,
        request: agos_model::ModelInput,
    ) -> Result<Box<dyn agos_model::ModelStream>, agos_model::ModelError> {
        let thread_id = request
            .messages()
            .first()
            .map(|message| message.thread_id().clone())
            .expect("model request has messages");
        self.thread_ids
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(thread_id);
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let _ = self.entered.send(call);
        if call == 0 {
            let release = self
                .release
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take()
                .expect("blocker release receiver");
            let _ = release.recv();
        }
        Ok(Box::new(VecModelStream(std::collections::VecDeque::from(
            [
                agos_model::ModelEvent::TextDelta {
                    delta: "ok".to_owned(),
                },
                agos_model::ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                },
            ],
        ))))
    }
}

struct VecModelStream(std::collections::VecDeque<agos_model::ModelEvent>);

impl agos_model::ModelStream for VecModelStream {
    fn next_event(&mut self) -> Option<agos_model::ModelEvent> {
        self.0.pop_front()
    }
}

fn text_stream(text: &str) -> Box<dyn agos_model::ModelStream> {
    Box::new(VecModelStream(std::collections::VecDeque::from([
        agos_model::ModelEvent::TextDelta {
            delta: text.to_owned(),
        },
        agos_model::ModelEvent::Completed {
            finish_reason: FinishReason::Stop,
            usage: None,
        },
    ])))
}

fn tool_call_stream(name: &str, input: Value) -> Box<dyn agos_model::ModelStream> {
    Box::new(VecModelStream(std::collections::VecDeque::from([
        agos_model::ModelEvent::ToolCallDelta(
            agos_model::ToolCallDelta::new(0, input.to_string())
                .with_call_id("provider-subagent")
                .with_name(name),
        ),
        agos_model::ModelEvent::Completed {
            finish_reason: FinishReason::ToolCalls,
            usage: None,
        },
    ])))
}

#[test]
fn server_bot_priority_from_rpc_enters_real_scheduler_queue_and_dispatch_order() {
    // INV-SCHED-3, INV-SCHED-5, INV-PROTO-4: bot.create priority reaches the
    // real server scheduler; queued ready turns are ordered by effective
    // priority and dispatched in that order after the slot frees.
    let temp = TempDir::with_prefix("server-priority");
    let home = temp.join("home");
    std::fs::create_dir_all(&home).expect("home dir");
    write_file(
        &home.join("config.toml"),
        "[scheduler]\nmax_concurrent_requests = 1\n",
    );
    let (_script_guard, config) =
        config_for(&home, &mock_response_script("priority-unused", &["unused"]));
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let driver = Arc::new(OrderProbeDriver {
        calls: std::sync::atomic::AtomicUsize::new(0),
        entered: entered_tx,
        release: std::sync::Mutex::new(Some(release_rx)),
        thread_ids: std::sync::Mutex::new(Vec::new()),
    });
    let server = Server::start_with_ports(config, test_ports().with_model_driver(driver.clone()))
        .expect("start");
    let client = connect(&server);
    let blocker_bot = client
        .bot_create(&BotCreateParams {
            priority: None,
            name: Some("blocker".to_owned()),
        })
        .expect("blocker bot")
        .bot;
    let blocker_thread = client
        .thread_create(&ThreadCreateParams {
            bot_id: blocker_bot.id,
            title: Some("blocker".to_owned()),
        })
        .expect("blocker thread")
        .thread;
    let high_bot = client
        .bot_create(&BotCreateParams {
            priority: Some(10),
            name: Some("high".to_owned()),
        })
        .expect("high bot")
        .bot;
    let high_thread = client
        .thread_create(&ThreadCreateParams {
            bot_id: high_bot.id,
            title: Some("high".to_owned()),
        })
        .expect("high thread")
        .thread;
    let low_bot = client
        .bot_create(&BotCreateParams {
            priority: Some(200),
            name: Some("low".to_owned()),
        })
        .expect("low bot")
        .bot;
    let low_thread = client
        .thread_create(&ThreadCreateParams {
            bot_id: low_bot.id,
            title: Some("low".to_owned()),
        })
        .expect("low thread")
        .thread;

    send_text(&client, &blocker_thread.id, "blocker", Some(true), None);
    assert_eq!(
        entered_rx.recv_timeout(TIMEOUT).expect("blocker entered"),
        0
    );
    send_text(&client, &low_thread.id, "low", Some(true), None);
    send_text(&client, &high_thread.id, "high", Some(true), None);
    wait_until(TIMEOUT, "low/high queued at their priorities", || {
        client.scheduler_metrics().is_ok_and(|metrics| {
            let priorities: Vec<u8> = metrics
                .queues
                .by_priority
                .iter()
                .map(|entry| entry.priority)
                .collect();
            let queued: u64 = metrics
                .queues
                .by_priority
                .iter()
                .map(|entry| entry.ready + entry.queued_for_slot + entry.retry_wait)
                .sum();
            priorities == vec![10, 200] && queued == 2
        })
    });
    release_tx.send(()).expect("release blocker");
    assert_eq!(
        entered_rx.recv_timeout(TIMEOUT).expect("second model call"),
        1
    );
    let high_id: ThreadId = high_thread.id.parse().expect("high thread id");
    let low_id: ThreadId = low_thread.id.parse().expect("low thread id");
    let seen = driver
        .thread_ids
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    assert_eq!(seen[1], high_id, "higher priority (10) must dispatch first");
    assert_eq!(
        entered_rx.recv_timeout(TIMEOUT).expect("third model call"),
        2
    );
    let seen = driver
        .thread_ids
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    assert_eq!(
        seen[2], low_id,
        "lower priority (200) dispatches after high"
    );
    for thread in [&blocker_thread.id, &high_thread.id, &low_thread.id] {
        wait_until(TIMEOUT, "priority reply committed", || {
            client
                .thread_get(&ThreadGetParams {
                    thread_id: thread.clone(),
                })
                .is_ok_and(|history| history.messages.len() == 2)
        });
    }
    drop(client);
    drop(server);
}

struct SubagentTestDriver;

impl agos_model::ModelDriver for SubagentTestDriver {
    fn driver_name(&self) -> &str {
        "subagent-test"
    }

    fn model_name(&self) -> &str {
        "subagent-test"
    }

    fn stream(
        &self,
        request: agos_model::ModelInput,
    ) -> Result<Box<dyn agos_model::ModelStream>, agos_model::ModelError> {
        let last = request.messages().last();
        if last.is_some_and(|message| {
            matches!(message.source(), MessageSource::Tool { name } if name == FAKE_SUBAGENT)
        }) {
            return Ok(text_stream("parent continued"));
        }
        let text = last
            .map(|message| {
                message
                    .content()
                    .iter()
                    .filter_map(ContentBlock::text_content)
                    .collect::<String>()
            })
            .unwrap_or_default();
        if text.contains("child work") {
            return Ok(text_stream("child done"));
        }
        if text.contains("start child") {
            return Ok(tool_call_stream(
                FAKE_SUBAGENT,
                json!({
                    "description": "server child",
                    "prompt": "child work",
                    "background": true
                }),
            ));
        }
        Ok(text_stream("parent continued"))
    }
}

#[test]
fn server_subthread_cascade_terminate_delete_and_repeat_are_idempotent() {
    // INV-THREAD-6, INV-THREAD-9, INV-PERSIST-5, INV-PROTO-4: a subthread
    // created by fake_subagent through the real socket server is cascaded by
    // parent terminate/delete in deterministic preorder; repeated calls are
    // infallible idempotent no-ops with no further events; tombstones are
    // delivered as final stream events and remain readable.
    let (runtime, _controller) = fake::test_runtime(Arc::new(FreshIdempotencyGuard));
    let temp = TempDir::with_prefix("server-subthread-cascade");
    let home = temp.join("home");
    let (_script_guard, config) =
        config_for(&home, &mock_response_script("subagent-unused", &["unused"]));
    let server = Server::start_with_ports(
        config,
        test_ports()
            .with_tool_runtime(runtime)
            .with_model_driver(Arc::new(SubagentTestDriver)),
    )
    .expect("start");
    let client = connect(&server);
    let (bot_id, thread_id) = create_bot_thread(&client);
    let parent_sub = subscribe_live(&client, &thread_id);
    send_text(&client, &thread_id, "start child", Some(true), None);

    let child_id = loop {
        let params = next_event_params(&parent_sub);
        if params.event.event_type() != "job.started" {
            continue;
        }
        let ThreadEventDto::Raw(value) = &params.event else {
            panic!("job.started must be raw");
        };
        assert_eq!(value["tool_name"], json!(FAKE_SUBAGENT));
        assert_eq!(value["background"], json!(true));
        break value["child_thread_id"]
            .as_str()
            .expect("child_thread_id")
            .to_owned();
    };
    wait_until(TIMEOUT, "child thread readable", || {
        client
            .thread_get(&ThreadGetParams {
                thread_id: child_id.clone(),
            })
            .is_ok_and(|snapshot| snapshot.thread.status == agos_client::ThreadStatusDto::Active)
    });
    let child_sub = subscribe_live(&client, &child_id);

    let terminated = client
        .thread_terminate(&agos_client::ThreadTerminateParams {
            thread_id: thread_id.clone(),
        })
        .expect("terminate parent");
    assert_eq!(
        terminated.affected_thread_ids,
        vec![thread_id.clone(), child_id.clone()]
    );
    let parent_terminated = drain_to_event(&parent_sub, "thread.terminated");
    let child_terminated = drain_to_event(&child_sub, "thread.terminated");
    for (value, root) in [
        (parent_terminated, thread_id.clone()),
        (child_terminated, thread_id.clone()),
    ] {
        let ThreadEventDto::Raw(value) = value else {
            panic!("terminated must be raw");
        };
        assert_eq!(value["operation"], json!("terminate"));
        assert_eq!(value["caused_by"]["kind"], json!("thread_terminate"));
        assert_eq!(value["caused_by"]["root_thread_id"], json!(root));
    }
    assert!(
        parent_sub
            .try_next_event()
            .expect("no event after tombstone")
            .is_none()
    );
    assert!(
        child_sub
            .try_next_event()
            .expect("no event after tombstone")
            .is_none()
    );
    assert!(
        client
            .thread_terminate(&agos_client::ThreadTerminateParams {
                thread_id: thread_id.clone(),
            })
            .expect("repeat terminate")
            .affected_thread_ids
            .is_empty()
    );
    assert!(
        parent_sub
            .try_next_event()
            .expect("no repeat event")
            .is_none()
    );
    assert_eq!(
        client
            .thread_get(&ThreadGetParams {
                thread_id: child_id.clone(),
            })
            .expect("child get terminated")
            .thread
            .status,
        agos_client::ThreadStatusDto::Terminated
    );

    let deleted = client
        .thread_delete(&agos_client::ThreadDeleteParams {
            thread_id: thread_id.clone(),
        })
        .expect("delete parent upgrades subtree");
    assert_eq!(
        deleted.affected_thread_ids,
        vec![thread_id.clone(), child_id.clone()]
    );
    let parent_deleted = drain_to_event(&parent_sub, "thread.deleted");
    let child_deleted = drain_to_event(&child_sub, "thread.deleted");
    for (value, root) in [
        (parent_deleted, thread_id.clone()),
        (child_deleted, thread_id.clone()),
    ] {
        let ThreadEventDto::Raw(value) = value else {
            panic!("deleted must be raw");
        };
        assert_eq!(value["operation"], json!("delete"));
        assert_eq!(value["caused_by"]["kind"], json!("thread_delete"));
        assert_eq!(value["caused_by"]["root_thread_id"], json!(root));
    }
    assert!(
        parent_sub
            .try_next_event()
            .expect("no event after delete")
            .is_none()
    );
    assert!(
        child_sub
            .try_next_event()
            .expect("no event after delete")
            .is_none()
    );
    for id in [&thread_id, &child_id] {
        let snapshot = client
            .thread_get(&ThreadGetParams {
                thread_id: id.clone(),
            })
            .expect("tombstone get");
        assert_eq!(
            snapshot.thread.status,
            agos_client::ThreadStatusDto::Deleted
        );
        assert!(
            client
                .thread_delete(&agos_client::ThreadDeleteParams {
                    thread_id: id.clone(),
                })
                .expect("repeat delete")
                .affected_thread_ids
                .is_empty()
        );
        assert!(
            client
                .thread_terminate(&agos_client::ThreadTerminateParams {
                    thread_id: id.clone(),
                })
                .expect("terminate deleted")
                .affected_thread_ids
                .is_empty()
        );
    }
    assert!(
        client
            .bot_delete(&agos_client::BotDeleteParams { bot_id })
            .expect("bot delete already deleted subtree")
            .affected_thread_ids
            .is_empty()
    );
    assert!(
        parent_sub
            .try_next_event()
            .expect("no bot delete event")
            .is_none()
    );
    drop(parent_sub);
    drop(child_sub);
    drop(client);
}

fn drain_to_event(sub: &Subscription, wanted: &str) -> ThreadEventDto {
    let deadline = std::time::Instant::now() + TIMEOUT;
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for event {wanted}"
        );
        let params = next_event_params(sub);
        if params.event.event_type() == wanted {
            return params.event;
        }
    }
}
