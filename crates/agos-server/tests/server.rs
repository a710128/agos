//! End-to-end server tests over UDS using the protocol client and raw sockets.
//!
//! Spec: docs/architecture/protocol.md, docs/architecture/kernel.md,
//! docs/architecture/persistence.md

mod common;

use agos_client::{
    APP_NOT_FOUND, BotCreateParams, BotGetParams, Client, ClientError, ContentBlockDto,
    MessageSourceDto, ProvenanceDto, RpcErrorDetails, Subscription, SubscriptionEvent,
    ThreadCreateParams, ThreadEventDto, ThreadEventParams, ThreadGetParams, ThreadSendParams,
    ThreadSendResult, ThreadSubscribeParams, ThreadUnsubscribeParams, ThreadUnsubscribeResult,
};
use agos_domain::FinishReason;
use agos_server::Server;
use agos_storage::{EventKind, EventQuery, Storage};
use common::{TempDir, config_for, error_script, response_script, start_server, write_file};
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::process::Command;
use std::thread;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(5);
const NO_EVENT_TIMEOUT: Duration = Duration::from_millis(250);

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

fn text_params(
    thread_id: &str,
    text: &str,
    wake: Option<bool>,
    dedup_key: Option<&str>,
) -> ThreadSendParams {
    ThreadSendParams {
        thread_id: thread_id.to_owned(),
        content: vec![ContentBlockDto::Text {
            text: text.to_owned(),
            provenance: None,
        }],
        wake,
        dedup_key: dedup_key.map(str::to_owned),
    }
}

fn send_text(
    client: &Client,
    thread_id: &str,
    text: &str,
    wake: Option<bool>,
    dedup_key: Option<&str>,
) -> ThreadSendResult {
    client
        .thread_send(&text_params(thread_id, text, wake, dedup_key))
        .expect("thread.send")
}

fn subscribe_live(client: &Client, thread_id: &str) -> Subscription {
    let subscription = client.subscribe(thread_id, None).expect("subscribe");
    let item = subscription
        .next_event_timeout(TIMEOUT)
        .expect("replay_complete");
    assert!(
        item.is_replay_complete(),
        "expected replay_complete, got {item:?}"
    );
    let complete = item.as_replay_complete().expect("marker params");
    assert_eq!(complete.subscription_id, subscription.subscription_id());
    assert_eq!(complete.thread_id, thread_id);
    assert_eq!(complete.cursor, subscription.cursor());
    subscription
}

fn next_sub_event(subscription: &Subscription) -> SubscriptionEvent {
    subscription
        .next_event_timeout(TIMEOUT)
        .expect("subscription event")
}

fn next_event_params(subscription: &Subscription) -> ThreadEventParams {
    let item = next_sub_event(subscription);
    *match item {
        SubscriptionEvent::Event(params) => params,
        SubscriptionEvent::ReplayComplete(params) => {
            panic!("unexpected replay_complete {params:?}")
        }
    }
}

fn collect_turn_events(subscription: &Subscription) -> Vec<ThreadEventParams> {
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

fn collect_replay(subscription: &Subscription) -> (Vec<ThreadEventParams>, u64) {
    let mut events = Vec::new();
    loop {
        match next_sub_event(subscription) {
            SubscriptionEvent::Event(params) => events.push(*params),
            SubscriptionEvent::ReplayComplete(params) => {
                assert_eq!(params.subscription_id, subscription.subscription_id());
                assert_eq!(params.cursor, subscription.cursor());
                return (events, params.cursor);
            }
        }
    }
}

fn assert_no_event(subscription: &Subscription) {
    match subscription.next_event_timeout(NO_EVENT_TIMEOUT) {
        Err(ClientError::Timeout { .. }) => {}
        other => panic!("expected no event, got {other:?}"),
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
    let temp = TempDir::new("e2e");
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
    assert!(subscription.subscription_id().starts_with("subscription_"));
    assert_eq!(subscription.cursor(), 2);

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
    let started_seq = events[0].seq;
    assert!(started_seq > subscription.cursor());
    assert_eq!(events[1].seq, started_seq);
    assert_eq!(
        events[1].event,
        ThreadEventDto::TurnBlockStarted {
            turn_id: started.0.clone(),
            reply_message_id: started.1.clone(),
            block_index: 0,
            block_type: agos_protocol::BlockTypeDto::Text,
        }
    );
    assert_eq!(events[2].seq, started_seq);
    assert_eq!(
        events[2].event,
        ThreadEventDto::TurnTextDelta {
            turn_id: started.0.clone(),
            reply_message_id: started.1.clone(),
            block_index: 0,
            delta: "hello".to_owned(),
        }
    );
    assert_eq!(events[3].seq, started_seq);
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
    assert!(completed.seq > started_seq);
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
    let temp = TempDir::new("wake-dedup");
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
    assert_no_event(&subscription);
    let history = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    assert!(history.messages.is_empty());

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
        .thread_send(&text_params(
            &thread_id,
            "ignored content",
            Some(true),
            Some("dup"),
        ))
        .expect("duplicate send");
    assert!(duplicate.deduplicated);
    assert_eq!(duplicate.message, first.message);
    assert_no_event(&subscription);
    let history_after = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    assert_eq!(history_after.messages, history.messages);

    drop(subscription);
    drop(client);
}

#[test]
fn multiple_turns_preserve_order_and_non_decreasing_seq() {
    // INV-PROTO-4: live events on a subscription are non-decreasing by global seq.
    let temp = TempDir::new("multi-turn");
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

    let all = turn1.iter().chain(turn2.iter());
    let mut previous_seq = 0;
    for params in all {
        assert!(params.seq >= previous_seq, "seq moved backwards");
        previous_seq = params.seq;
        assert_eq!(params.thread_id, thread_id);
    }
    assert!(turn2[0].seq > turn1.last().expect("turn1 terminal").seq);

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
fn subscribe_after_seq_replays_ordered_replayable_events_and_empty_replay_marker() {
    // INV-PROTO-4: replay is ordered by global seq, bounded by cursor, followed
    // by replay_complete before live events; ephemeral events are not replayed.
    let temp = TempDir::new("replay");
    let home = temp.join("home");
    let script = r#"{
        "name": "replay-script",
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
    let turn1 = collect_turn_events(&live);
    let turn1_completed_seq = turn1.last().expect("terminal").seq;
    send_text(&client, &thread_id, "b", None, None);
    let turn2 = collect_turn_events(&live);
    let turn2_started_seq = turn2[0].seq;
    let turn2_completed_seq = turn2.last().expect("terminal").seq;

    let replay_client = connect(&server);
    let sub_all = replay_client
        .thread_subscribe(&ThreadSubscribeParams {
            thread_id: thread_id.clone(),
            after_seq: Some(0),
        })
        .expect("subscribe after 0");
    let (events, cursor) = collect_replay(&sub_all);
    assert_eq!(
        events.len(),
        4,
        "only replayable started/completed events: {events:?}"
    );
    assert!(
        events
            .iter()
            .all(|params| params.subscription_id == sub_all.subscription_id())
    );
    assert!(events.iter().all(|params| params.thread_id == thread_id));
    let seqs = events.iter().map(|params| params.seq).collect::<Vec<_>>();
    assert!(seqs.windows(2).all(|pair| pair[0] <= pair[1]));
    assert!(seqs.iter().all(|seq| *seq <= cursor));
    assert_eq!(
        seqs,
        vec![
            turn1[0].seq,
            turn1_completed_seq,
            turn2_started_seq,
            turn2_completed_seq
        ]
    );
    assert!(matches!(
        events[0].event,
        ThreadEventDto::TurnStarted { .. }
    ));
    assert!(matches!(
        &events[1].event,
        ThreadEventDto::TurnCompleted {
            finish_reason: FinishReason::Stop,
            ..
        }
    ));
    assert!(matches!(
        events[2].event,
        ThreadEventDto::TurnStarted { .. }
    ));
    assert!(matches!(
        &events[3].event,
        ThreadEventDto::TurnCompleted {
            finish_reason: FinishReason::Length,
            ..
        }
    ));
    drop(sub_all);

    // after_seq filters strictly greater than the supplied sequence.
    let sub_filtered = replay_client
        .thread_subscribe(&ThreadSubscribeParams {
            thread_id: thread_id.clone(),
            after_seq: Some(turn1_completed_seq),
        })
        .expect("subscribe filtered");
    let (filtered, _) = collect_replay(&sub_filtered);
    assert_eq!(
        filtered.iter().map(|params| params.seq).collect::<Vec<_>>(),
        vec![turn2_started_seq, turn2_completed_seq]
    );
    drop(sub_filtered);

    // Empty replay (after_seq beyond cursor) and omitted after_seq both still
    // send replay_complete before live events.
    for after_seq in [turn2_completed_seq, u64::MAX] {
        let sub_empty = replay_client
            .thread_subscribe(&ThreadSubscribeParams {
                thread_id: thread_id.clone(),
                after_seq: Some(after_seq),
            })
            .expect("subscribe empty replay");
        let (empty_events, _) = collect_replay(&sub_empty);
        assert!(empty_events.is_empty());
        assert_eq!(sub_empty.cursor(), cursor);
        drop(sub_empty);
    }
    let sub_default = replay_client
        .thread_subscribe(&ThreadSubscribeParams {
            thread_id: thread_id.clone(),
            after_seq: None,
        })
        .expect("subscribe no replay");
    let (default_events, _) = collect_replay(&sub_default);
    assert!(default_events.is_empty());

    // A live event after cursor arrives after replay_complete on a live sub.
    let mut live_events = 0_usize;
    let sub_live = replay_client
        .thread_subscribe(&ThreadSubscribeParams {
            thread_id: thread_id.clone(),
            after_seq: Some(0),
        })
        .expect("subscribe replay then live");
    let (replayed, live_cursor) = collect_replay(&sub_live);
    assert_eq!(replayed.len(), 4);
    assert_eq!(live_cursor, cursor);
    send_text(&replay_client, &thread_id, "c", None, None);
    let live_events_for_sub = collect_turn_events(&sub_live);
    assert!(
        live_events_for_sub
            .iter()
            .all(|params| params.seq > live_cursor)
    );
    live_events += live_events_for_sub.len();
    assert!(live_events > 0);

    drop(live);
    drop(live_events_for_sub);
    drop(sub_live);
    drop(sub_default);
    drop(replay_client);
    drop(client);
}

#[test]
fn failed_turn_live_and_replay_and_pending_inbox() {
    // INV-PERSIST-3: failed turns leave trigger messages pending in durable inbox.
    // INV-PERSIST-2: failed turn events replay from the event log.
    let temp = TempDir::new("failed-replay");
    let home = temp.join("home");
    let script = error_script("model_unavailable", "boom", true);
    let (_script_guard, server) = start_server(&home, &script);
    let client = connect(&server);
    let (_bot_id, thread_id) = create_bot_thread(&client);
    let live = subscribe_live(&client, &thread_id);

    send_text(&client, &thread_id, "will fail", None, None);
    let events = collect_turn_events(&live);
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
                retryable: true,
            },
        }
    );
    let history = client
        .thread_get(&ThreadGetParams {
            thread_id: thread_id.clone(),
        })
        .expect("thread.get");
    assert!(history.messages.is_empty());

    let replay_client = connect(&server);
    let replay_sub = replay_client
        .thread_subscribe(&ThreadSubscribeParams {
            thread_id: thread_id.clone(),
            after_seq: Some(0),
        })
        .expect("subscribe replay failed");
    let (replayed, cursor) = collect_replay(&replay_sub);
    assert_eq!(replayed.len(), 2);
    assert_eq!(replayed[0].seq, events[0].seq);
    assert_eq!(replayed[1].seq, events[1].seq);
    assert_eq!(replayed[1].event, events[1].event);
    assert_eq!(cursor, replay_sub.cursor());

    drop(replay_sub);
    drop(replay_client);
    drop(live);
    drop(client);
}

#[test]
fn multiple_subscriptions_connections_unsubscribe_and_errors() {
    // INV-PROTO-4: multiple subscriptions per connection and across connections
    // receive ordered events; unsubscribe stops delivery for only that subscription.
    let temp = TempDir::new("multi-sub");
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
    let unknown_id = "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60";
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
        .next_event_timeout(NO_EVENT_TIMEOUT)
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
    let temp = TempDir::new("protocol-errors");
    let home = temp.join("home");
    let script = response_script("proto-script", &["ok"]);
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
    let unknown_bot = "bot_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b";
    let unknown_thread = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c";
    let unknown_subscription = "subscription_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a60";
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
    let temp = TempDir::new("framing");
    let home = temp.join("home");
    let script = response_script("framing-script", &["ok"]);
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
    let temp = TempDir::new("lifecycle");
    let home = temp.join("home");
    let script = response_script("life-script", &["ok"]);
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
    let error = Server::start(second_config).expect_err("second instance must fail lock");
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
    let server3 = Server::start(third_config).expect("restart after drop");
    assert!(server3.socket_path().exists());
    drop(server3);
}

#[test]
fn stale_socket_is_replaced_and_regular_file_is_refused() {
    let temp = TempDir::new("stale-socket");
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
    let script = response_script("stale-script", &["ok"]);
    let (_script_guard, server) = start_server(&home, &script);
    assert_eq!(server.socket_path(), socket_path);
    let client = connect(&server);
    client
        .bot_create(&BotCreateParams { name: None })
        .expect("server works after stale socket replacement");
    drop(client);
    drop(server);

    let temp_regular = TempDir::new("regular-socket");
    let home_regular = temp_regular.join("home");
    std::fs::create_dir_all(home_regular.join("run")).expect("run dir");
    let regular_path = home_regular.join("run/agos.sock");
    write_file(&regular_path, "do not delete");
    let (_script_guard2, config) = config_for(&home_regular, &script);
    let error = Server::start(config).expect_err("regular file must be refused");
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
    let temp = TempDir::new("restart");
    let home = temp.join("home");
    let script_one = r#"{
        "name": "restart-one",
        "steps": [
            {"text_chunks": ["initial"], "finish_reason": "stop"},
            {"error": {"agos_code": "model_unavailable", "message": "boom", "retryable": true}}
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
    assert_eq!(history_before.len(), 2);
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
    assert_eq!(pending.len(), 2);
    assert_eq!(
        pending[0].message.id(),
        &queued.message.id.parse().expect("msg id")
    );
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
                {"content": [{"text": "trigger"}]}
            ]}}, "text_chunks": ["recovered"], "finish_reason": "stop"},
            {"text_chunks": ["later"], "finish_reason": "stop"}
        ]
    }"#;
    let (_script2, config2) = config_for(&home, script_two);
    let server2 = Server::start(config2).expect("restart server");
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
    // One wake signal retries the failed pending batch then drains the new message.
    let turn_one = collect_turn_events(&live2);
    assert!(matches!(
        turn_one.last().expect("terminal").event,
        ThreadEventDto::TurnCompleted { .. }
    ));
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
            "recovered",
            "new",
            "later"
        ]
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
    let temp = TempDir::new("binary");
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
    write_file(&script, &response_script("bin-script", &["ok"]));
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
        let mut child = Command::new(env!("CARGO_BIN_EXE_agos-server"))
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
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn server binary");
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while UnixStream::connect(&socket_path).is_err() {
            assert!(
                std::time::Instant::now() < deadline,
                "server socket did not appear"
            );
            thread::sleep(Duration::from_millis(10));
        }
        child.kill().expect("kill server");
        let output = child.wait_with_output().expect("wait server");
        assert!(
            output.stdout.is_empty(),
            "stdout must be empty: {:?}",
            output.stdout
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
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
    let temp = TempDir::new("drop");
    let home = temp.join("home");
    let script = response_script("drop-script", &["ok"]);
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
