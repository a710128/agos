#![allow(missing_docs)]
mod common;

use agos_cli::{Client, reconcile_snapshot};
use agos_domain::{BotId, Delivery, TaskTag, ThreadId};
use agos_kernel::ThreadVisibility;
use agos_protocol::{
    BotGetParams, ThreadBackgroundParams, ThreadGetParams, ThreadInboxCancelParams,
    ThreadInterruptParams, ThreadSendResult, ThreadSubscribeParams, ThreadTerminateParams,
    ThreadUnsubscribeParams,
};
use agos_server::config::ServerConfig;
use agos_testkit::{RawClient, TestHome, wait_for_socket, wait_until};
use agos_thread::{Durability, ForkOptions, Ownership, TaskOrigin, TaskSpec};
use common::*;
use serde_json::json;
use std::time::Duration;

const UNKNOWN_BOT: &str = "bot_018f0000-0000-7000-8000-000000000001";
const UNKNOWN_THREAD: &str = "thr_018f0000-0000-7000-8000-000000000001";
const UNKNOWN_MESSAGE: &str = "msg_018f0000-0000-7000-8000-000000000001";

fn rpc_error_code(error: &agos_cli::ClientError) -> (Option<&str>, bool) {
    match error {
        agos_cli::ClientError::Rpc(error) => (
            error
                .data
                .as_ref()
                .and_then(|data| data.get("error_code"))
                .and_then(|value| value.as_str()),
            error.is_retryable(),
        ),
        _ => (None, false),
    }
}

#[test]
fn inv_proto_1_inv_proto_4_subscribe_volatile_events_and_outer_shape() {
    let main = mock_driver(vec![response_text(&["reply-one"])]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    let sub = ts
        .client
        .thread_subscribe(&thread.thread_id, Some(TIMEOUT))
        .unwrap();
    assert!(sub.subscription_id().as_str().starts_with("subscription_"));
    assert_eq!(sub.thread_id(), &thread.thread_id);
    send_user(&ts.client, &thread.thread_id, "hello");
    assert!(wait_thread_text(&ts.client, &thread.thread_id, "reply-one"));
    let mut events = Vec::new();
    let ok = wait_until(Duration::from_secs(5), || {
        while let Some(event) = sub.next_event(Some(Duration::from_millis(20))) {
            events.push(event);
        }
        events
            .iter()
            .any(|event| event.event["kind"] == "turn.completed")
    });
    assert!(ok, "events: {events:?}");
    let mut raw_value = serde_json::to_value(&events[0]).unwrap();
    let object = raw_value.as_object_mut().unwrap();
    assert_eq!(object.len(), 3);
    assert!(object.contains_key("subscription_id"));
    assert!(object.contains_key("thread_id"));
    assert!(object.contains_key("event"));
    assert!(!object.contains_key("seq"));
    let event = object.get("event").unwrap().as_object().unwrap();
    assert!(event.contains_key("kind"));
    assert!(event.contains_key("payload"));
    assert!(!event.contains_key("seq"));
    assert!(
        events
            .iter()
            .any(|event| event.event["kind"] == "message.appended")
    );
    let unsubscribe = ts
        .client
        .thread_unsubscribe(&thread.thread_id, Some(TIMEOUT))
        .unwrap();
    assert!(
        serde_json::to_value(unsubscribe)
            .unwrap()
            .as_object()
            .unwrap()
            .is_empty()
    );
    let _ = sub.next_event(Some(Duration::from_millis(10)));
}

#[test]
fn inv_proto_2_fork_snapshot_reconcile_skips_prefix_and_pages_across_boundary() {
    let main = mock_driver(vec![
        response_text(&["source-reply"]),
        response_text(&["fork-reply"]),
        response_text(&["fork2-reply"]),
    ]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let source = ts
        .client
        .thread_create(
            &agos_protocol::ThreadCreateParams {
                bot_id: bot.bot_id.clone(),
                title: Some("source".to_owned()),
                priority: Some(190),
            },
            Some(TIMEOUT),
        )
        .unwrap()
        .thread;
    send_user(&ts.client, &source.thread_id, "source-question");
    assert!(wait_thread_text(
        &ts.client,
        &source.thread_id,
        "source-reply"
    ));
    let source_snapshot = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: source.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(source_snapshot.messages.len(), 2);
    let prefix_first = source_snapshot.messages[0].id.clone();

    ts.server.kernel().flush_storage().unwrap();
    let before = ts.server.kernel().storage_counts().unwrap();
    let fork = ts
        .client
        .thread_fork(
            &agos_protocol::ThreadForkParams {
                thread_id: source.thread_id.clone(),
                title: None,
                priority: Some(10),
            },
            Some(TIMEOUT),
        )
        .unwrap()
        .thread;
    ts.server.kernel().flush_storage().unwrap();
    let after = ts.server.kernel().storage_counts().unwrap();
    assert_eq!(fork.parent_thread_id.as_ref(), Some(&source.thread_id));
    assert_eq!(
        fork.priority, 190,
        "Fixed priority clamps numerically to source base"
    );
    assert_eq!(after.threads, before.threads + 1);
    assert_eq!(after.forks, before.forks + 1);
    assert_eq!(
        after.messages,
        before.messages + 1,
        "untitled fork copies zero prefix rows and adds only its own ForkHint"
    );
    assert!(after.event_log >= before.event_log + 2);

    let sub = ts
        .client
        .thread_subscribe(&fork.thread_id, Some(TIMEOUT))
        .unwrap();
    send_user(&ts.client, &fork.thread_id, "fork-question");
    assert!(wait_thread_text(&ts.client, &fork.thread_id, "fork-reply"));
    let fork_snapshot = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: fork.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(fork_snapshot.messages.len(), 5);
    assert!(
        fork_snapshot
            .messages
            .iter()
            .all(|message| message.thread_id == fork.thread_id)
    );
    let mut buffered = Vec::new();
    let ok = wait_until(Duration::from_secs(5), || {
        buffered.extend(sub.drain());
        buffered
            .iter()
            .any(|event| event.event["kind"] == "turn.completed")
    });
    assert!(ok);
    buffered.extend(sub.drain());
    let reconciled = reconcile_snapshot(&fork_snapshot, &buffered);
    assert_eq!(reconciled.messages.len(), fork_snapshot.messages.len());
    assert_eq!(reconciled.appended, 0);
    assert_eq!(reconciled.skipped_without_event, 3);
    assert!(reconciled.already_present >= 2);

    // Cross-prefix/tail after_message_id paging remains continuous in logical order.
    let paged = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: fork.thread_id.clone(),
                after_message_id: Some(prefix_first),
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(paged.messages.len(), 4);
    assert_eq!(paged.messages[0].id, source_snapshot.messages[1].id);
    assert_eq!(paged.messages[0].thread_id, fork.thread_id);
    assert!(paged.messages[3].content.iter().any(|block| {
        block
            .text_content()
            .is_some_and(|text| text.contains("fork-reply"))
    }));

    // Fork-of-fork shares its parent prefix with zero extra message rows.
    ts.server.kernel().flush_storage().unwrap();
    let before_f2 = ts.server.kernel().storage_counts().unwrap();
    let fork2 = ts
        .client
        .thread_fork(
            &agos_protocol::ThreadForkParams {
                thread_id: fork.thread_id.clone(),
                title: Some("branch".to_owned()),
                priority: None,
            },
            Some(TIMEOUT),
        )
        .unwrap()
        .thread;
    ts.server.kernel().flush_storage().unwrap();
    let after_f2 = ts.server.kernel().storage_counts().unwrap();
    assert_eq!(fork2.parent_thread_id.as_ref(), Some(&fork.thread_id));
    assert_eq!(
        after_f2.messages,
        before_f2.messages + 1,
        "title adds one hint message"
    );
    let fork2_snapshot = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: fork2.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(fork2_snapshot.messages.len(), 6);
    assert!(fork2_snapshot.messages[5].content.iter().any(|block| {
        matches!(
            block,
            agos_domain::ContentBlock::Special(special)
                if special.kind == agos_domain::SpecialKind::ForkHint
                    && matches!(
                        &special.payload,
                        agos_domain::SpecialPayload::ForkHint(payload)
                            if payload.title.as_deref() == Some("branch")
                    )
        )
    }));
    send_user(&ts.client, &fork2.thread_id, "fork2-question");
    assert!(wait_thread_text(
        &ts.client,
        &fork2.thread_id,
        "fork2-reply"
    ));
    let _ = ts.client.thread_unsubscribe(&fork.thread_id, Some(TIMEOUT));
}

#[test]
fn inv_thr_3_inbox_cancel_steer_queue_and_send_dedup() {
    let main = mock_driver(vec![response_text(&["dedup-reply"])]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    let first: ThreadSendResult = ts
        .client
        .send_text(
            &thread.thread_id,
            "first",
            None,
            Some(false),
            Some("k1".to_owned()),
            Some(TIMEOUT),
        )
        .unwrap();
    let again = ts
        .client
        .send_text(
            &thread.thread_id,
            "first",
            None,
            Some(false),
            Some("k1".to_owned()),
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(first.message_id, again.message_id);
    let second = ts
        .client
        .send_text(
            &thread.thread_id,
            "second",
            None,
            Some(false),
            Some("k2".to_owned()),
            Some(TIMEOUT),
        )
        .unwrap();
    let third = ts
        .client
        .send_text(
            &thread.thread_id,
            "third",
            None,
            Some(false),
            None,
            Some(TIMEOUT),
        )
        .unwrap();
    let inbox = ts
        .client
        .thread_inbox(&thread.thread_id, Some(TIMEOUT))
        .unwrap()
        .items;
    assert_eq!(inbox.len(), 3);
    assert_eq!(inbox[0].id, first.message_id);
    assert_eq!(inbox[1].id, second.message_id);
    assert_eq!(inbox[2].id, third.message_id);
    ts.client
        .thread_inbox_queue(&thread.thread_id, &second.message_id, Some(TIMEOUT))
        .unwrap();
    let inbox = ts
        .client
        .thread_inbox(&thread.thread_id, Some(TIMEOUT))
        .unwrap()
        .items;
    assert_eq!(inbox[1].delivery, Delivery::Queue);
    ts.client
        .thread_inbox_steer(&thread.thread_id, &second.message_id, Some(TIMEOUT))
        .unwrap();
    let inbox = ts
        .client
        .thread_inbox(&thread.thread_id, Some(TIMEOUT))
        .unwrap()
        .items;
    assert_eq!(inbox[1].delivery, Delivery::Steer);
    ts.client
        .thread_inbox_cancel(&thread.thread_id, &third.message_id, Some(TIMEOUT))
        .unwrap();
    let inbox = ts
        .client
        .thread_inbox(&thread.thread_id, Some(TIMEOUT))
        .unwrap()
        .items;
    assert_eq!(inbox.len(), 2);
    let err = ts
        .client
        .thread_inbox_cancel(&thread.thread_id, &third.message_id, Some(TIMEOUT))
        .unwrap_err();
    assert_eq!(rpc_error_code(&err).0, Some("conflict"));
    // Delivered dedup key also returns the original id without appending again.
    let delivered = ts
        .client
        .send_text(
            &thread.thread_id,
            "deliver me",
            None,
            None,
            Some("k3".to_owned()),
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "dedup-reply"
    ));
    let repeated = ts
        .client
        .send_text(
            &thread.thread_id,
            "deliver me",
            None,
            None,
            Some("k3".to_owned()),
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(delivered.message_id, repeated.message_id);
    let snapshot = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(
        snapshot
            .messages
            .iter()
            .filter(|message| message.dedup_key == "k3")
            .count(),
        1
    );
}

#[test]
fn e2e_interrupt_terminate_delete_cascade_order_and_idempotent() {
    let main = mock_driver(vec![
        response_text(&["ok-parent"]),
        response_text(&["ok-child"]),
    ]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let parent = create_thread(&ts.client, &bot.bot_id, Some("parent"));
    let child = ts
        .client
        .thread_fork(
            &agos_protocol::ThreadForkParams {
                thread_id: parent.thread_id.clone(),
                title: None,
                priority: None,
            },
            Some(TIMEOUT),
        )
        .unwrap()
        .thread;
    ts.client
        .thread_terminate(&parent.thread_id, Some("stop".to_owned()), Some(TIMEOUT))
        .unwrap();
    ts.client
        .thread_terminate(&parent.thread_id, None, Some(TIMEOUT))
        .unwrap();
    // SourceSubthread cascades to Terminated.
    assert!(
        ts.client
            .thread_get(
                &ThreadGetParams {
                    thread_id: child.thread_id.clone(),
                    after_message_id: None,
                    limit: None,
                },
                Some(TIMEOUT),
            )
            .is_ok()
    );
    ts.client
        .thread_delete(&parent.thread_id, Some("gone".to_owned()), Some(TIMEOUT))
        .unwrap();
    ts.client
        .thread_delete(&parent.thread_id, None, Some(TIMEOUT))
        .unwrap();
    // Missing lifecycle targets remain idempotent success.
    let unknown = ThreadId::parse(UNKNOWN_THREAD).unwrap();
    ts.client
        .thread_terminate(&unknown, None, Some(TIMEOUT))
        .unwrap();
    ts.client
        .thread_delete(&unknown, None, Some(TIMEOUT))
        .unwrap();
    // Interrupt missing is not_found.
    let err = ts
        .client
        .thread_interrupt(&unknown, None, Some(TIMEOUT))
        .unwrap_err();
    assert_eq!(rpc_error_code(&err).0, Some("not_found"));
}

#[test]
fn inv_proto_3_internal_thread_is_not_found_and_counted_in_metrics() {
    let main = mock_driver(vec![response_text(&["ok"])]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let public = create_thread(&ts.client, &bot.bot_id, None);
    let internal = ts
        .server
        .kernel()
        .hook_host()
        .spawn_task_thread(TaskSpec {
            bot_id: bot.bot_id.clone(),
            title: "internal/test".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                task_tag: Some(TaskTag::new("internal/test")),
                ..ForkOptions::default()
            },
        })
        .expect("spawn internal task");
    assert_eq!(
        ts.server.kernel().get_thread(&internal).unwrap().visibility,
        ThreadVisibility::Internal
    );
    let err = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: internal.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap_err();
    assert_eq!(rpc_error_code(&err).0, Some("not_found"));
    let err = ts
        .client
        .send_text(&internal, "nope", None, None, None, Some(TIMEOUT))
        .unwrap_err();
    assert_eq!(rpc_error_code(&err).0, Some("not_found"));
    let err = ts
        .client
        .thread_subscribe(&internal, Some(TIMEOUT))
        .err()
        .unwrap();
    assert_eq!(rpc_error_code(&err).0, Some("not_found"));
    let err = ts
        .client
        .thread_inbox(&internal, Some(TIMEOUT))
        .unwrap_err();
    assert_eq!(rpc_error_code(&err).0, Some("not_found"));
    let err = ts
        .client
        .thread_background(&internal, Some(TIMEOUT))
        .unwrap_err();
    assert_eq!(rpc_error_code(&err).0, Some("not_found"));
    let err = ts
        .client
        .thread_interrupt(&internal, None, Some(TIMEOUT))
        .unwrap_err();
    assert_eq!(rpc_error_code(&err).0, Some("not_found"));
    let err = ts
        .client
        .thread_terminate(&internal, None, Some(TIMEOUT))
        .unwrap_err();
    assert_eq!(rpc_error_code(&err).0, Some("not_found"));
    let err = ts
        .client
        .thread_delete(&internal, None, Some(TIMEOUT))
        .unwrap_err();
    assert_eq!(rpc_error_code(&err).0, Some("not_found"));
    let err = ts
        .client
        .thread_unsubscribe(&internal, Some(TIMEOUT))
        .unwrap_err();
    assert_eq!(rpc_error_code(&err).0, Some("not_found"));
    let headers = ts.client.scheduler_metrics(Some(TIMEOUT)).unwrap();
    assert!(headers.threads.internal >= 1);
    assert!(headers.threads.ephemeral >= 1);
    // Public thread remains visible.
    assert!(
        ts.client
            .thread_get(
                &ThreadGetParams {
                    thread_id: public.thread_id.clone(),
                    after_message_id: None,
                    limit: None,
                },
                Some(TIMEOUT),
            )
            .is_ok()
    );
    let _ = ts.client.bot_delete(&bot.bot_id, Some(TIMEOUT));
}

#[test]
fn e2e_protocol_errors_and_oversized_frame() {
    let main = mock_driver(vec![response_text(&["ok"])]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let deleted = create_bot(&ts.client, None, None);
    ts.client
        .bot_delete(&deleted.bot_id, Some(TIMEOUT))
        .unwrap();
    // Semantic error mappings.
    let unknown_bot = BotId::parse(UNKNOWN_BOT).unwrap();
    let err = ts.client.bot_get(&unknown_bot, Some(TIMEOUT)).unwrap_err();
    assert_eq!(rpc_error_code(&err), (Some("not_found"), false));
    let unknown_thread = ThreadId::parse(UNKNOWN_THREAD).unwrap();
    let err = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: unknown_thread.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap_err();
    assert_eq!(rpc_error_code(&err), (Some("not_found"), false));
    let err = ts
        .client
        .thread_create(
            &agos_protocol::ThreadCreateParams {
                bot_id: deleted.bot_id.clone(),
                title: None,
                priority: None,
            },
            Some(TIMEOUT),
        )
        .unwrap_err();
    assert_eq!(rpc_error_code(&err), (Some("conflict"), false));
    let fork_source = create_thread(&ts.client, &bot.bot_id, None).thread_id;
    let err = ts
        .client
        .raw_request(
            "v0.thread.fork",
            json!({"thread_id": fork_source, "priority": 256}),
            Some(TIMEOUT),
        )
        .unwrap_err();
    assert_eq!(rpc_error_code(&err), (Some("invalid_params"), false));
    let err = ts
        .client
        .raw_request("v0.nope", json!({}), Some(TIMEOUT))
        .unwrap_err();
    assert_eq!(rpc_error_code(&err), (Some("method_not_found"), false));

    // Raw transport/frame errors and tolerance.
    let mut raw = RawClient::connect(ts.server.socket_path()).unwrap();
    raw.write_raw(b"{not-json\n").unwrap();
    let response = raw.read_json(TIMEOUT).unwrap().unwrap();
    assert_eq!(response["error"]["code"], json!(-32700));
    assert_eq!(
        response["error"]["data"]["error_code"],
        json!("parse_error")
    );
    raw.write_line("{\"jsonrpc\":\"2.0\",\"id\":1}").unwrap();
    let response = raw.read_json(TIMEOUT).unwrap().unwrap();
    assert_eq!(response["error"]["code"], json!(-32600));
    assert_eq!(
        response["error"]["data"]["error_code"],
        json!("invalid_request")
    );
    raw.write_raw(&[0xff, b'\n']).unwrap();
    let response = raw.read_json(TIMEOUT).unwrap().unwrap();
    assert_eq!(response["error"]["code"], json!(-32700));
    raw.write_line("\r\n").unwrap();
    raw.write_line("{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"v0.scheduler.metrics\"}\r")
        .unwrap();
    let response = raw.read_json(TIMEOUT).unwrap().unwrap();
    assert_eq!(response["id"], json!(7));
    assert!(response.get("result").is_some());
    raw.write_line("{\"jsonrpc\":\"2.0\",\"id\":8,\"method\":\"v0.thread.get\",\"params\":[]}")
        .unwrap();
    let response = raw.read_json(TIMEOUT).unwrap().unwrap();
    assert_eq!(response["error"]["code"], json!(-32602));
    // Oversized line: 1MiB + extra bytes is rejected and connection stays usable.
    let oversized = format!("{}\n", "a".repeat(1024 * 1024 + 8));
    raw.write_raw(oversized.as_bytes()).unwrap();
    let response = raw.read_json(TIMEOUT).unwrap().unwrap();
    assert_eq!(response["error"]["code"], json!(-32600));
    assert_eq!(
        response["error"]["data"]["error_code"],
        json!("invalid_request")
    );
    raw.write_line("{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"v0.scheduler.metrics\"}")
        .unwrap();
    let response = raw.read_json(TIMEOUT).unwrap().unwrap();
    assert_eq!(response["id"], json!(9));
    assert!(response.get("result").is_some());
    let _ = ts.client.thread_inbox_cancel(
        &ThreadId::parse(UNKNOWN_THREAD).unwrap(),
        &agos_domain::MessageId::parse(UNKNOWN_MESSAGE).unwrap(),
        Some(TIMEOUT),
    );
    let _ = ThreadBackgroundParams {
        thread_id: ThreadId::parse(UNKNOWN_THREAD).unwrap(),
    };
    let _ = ThreadInboxCancelParams {
        thread_id: ThreadId::parse(UNKNOWN_THREAD).unwrap(),
        inbox_id: agos_domain::MessageId::parse(UNKNOWN_MESSAGE).unwrap(),
    };
    let _ = ThreadInterruptParams {
        thread_id: ThreadId::parse(UNKNOWN_THREAD).unwrap(),
        reason: None,
    };
    let _ = ThreadTerminateParams {
        thread_id: ThreadId::parse(UNKNOWN_THREAD).unwrap(),
        reason: None,
    };
    let _ = ThreadSubscribeParams {
        thread_id: ThreadId::parse(UNKNOWN_THREAD).unwrap(),
    };
    let _ = ThreadUnsubscribeParams {
        thread_id: ThreadId::parse(UNKNOWN_THREAD).unwrap(),
    };
    let _ = BotGetParams {
        bot_id: BotId::parse(UNKNOWN_BOT).unwrap(),
    };
}

#[test]
fn e2e_restart_same_home_restores_history_and_continues_send() {
    let home = TestHome::new();
    let config = base_config(&home);
    let (server1, client1) = start_server(
        &home,
        config.clone(),
        mock_driver(vec![response_text(&["first-reply"])]),
        None,
        None,
    );
    let bot = create_bot(&client1, Some("persisted"), Some(99));
    let thread = create_thread(&client1, &bot.bot_id, Some("persisted-thread"));
    send_user(&client1, &thread.thread_id, "first-question");
    assert!(wait_thread_text(&client1, &thread.thread_id, "first-reply"));
    let before = client1
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(before.messages.len(), 2);
    let socket = server1.socket_path().to_path_buf();
    server1.shutdown().unwrap();
    assert!(!socket.exists());
    drop(client1);
    wait_until(Duration::from_secs(2), || !socket.exists());
    let config2 = base_config(&home);
    let (server2, client2) = start_server(
        &home,
        config2,
        mock_driver(vec![response_text(&["second-reply"])]),
        None,
        None,
    );
    assert!(wait_for_socket(server2.socket_path(), TIMEOUT));
    let bot2 = client2.bot_get(&bot.bot_id, Some(TIMEOUT)).unwrap().bot;
    assert_eq!(bot2.name.as_deref(), Some("persisted"));
    assert_eq!(bot2.priority, 99);
    let restored = client2
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(restored.messages.len(), 2);
    assert_eq!(restored.messages[0].id, before.messages[0].id);
    send_user(&client2, &thread.thread_id, "second-question");
    assert!(wait_thread_text(
        &client2,
        &thread.thread_id,
        "second-reply"
    ));
    let after = client2
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(after.messages.len(), 4);
    server2.shutdown().unwrap();
}

#[test]
fn e2e_shutdown_rejects_new_connections_and_is_idempotent() {
    let main = mock_driver(vec![response_text(&["ok"])]);
    let ts = TestServer::start_with(main, |_| {});
    let socket = ts.server.socket_path().to_path_buf();
    let bot = create_bot(&ts.client, None, None);
    assert!(socket.exists());
    ts.server.shutdown().unwrap();
    ts.server.shutdown().unwrap();
    assert!(!socket.exists());
    match Client::connect(&socket) {
        Ok(_) => panic!("closed socket must reject new connections"),
        Err(err) => assert!(matches!(err, agos_cli::ClientError::Io(_))),
    }
    let err = ts
        .client
        .bot_get(&bot.bot_id, Some(Duration::from_millis(500)))
        .unwrap_err();
    assert!(matches!(
        err,
        agos_cli::ClientError::Disconnected | agos_cli::ClientError::Io(_)
    ));
    let _ = ServerConfig::for_home(ts.home.path());
}

#[test]
fn inv_proto_4_internal_core_ledger_and_state_events_are_not_forwarded() {
    // INV-PROTO-4 / INV-PERS-11: internal core ledger/state events never leak to
    // ordinary client subscriptions.
    let main = mock_driver(vec![response_text(&["internal-filter-reply"])]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    let sub = ts
        .client
        .thread_subscribe(&thread.thread_id, Some(TIMEOUT))
        .unwrap();
    send_user(&ts.client, &thread.thread_id, "filter me");
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "internal-filter-reply"
    ));
    let mut events = Vec::new();
    let ok = wait_until(Duration::from_secs(5), || {
        while let Some(event) = sub.next_event(Some(Duration::from_millis(20))) {
            events.push(event);
        }
        events
            .iter()
            .any(|event| event.event["kind"] == "turn.completed")
    });
    assert!(ok, "events: {events:?}");
    assert!(
        events.iter().all(|event| {
            event.event["kind"] != "thread.hook_executed"
                && event.event["kind"] != "thread.core_state_updated"
        }),
        "internal core events leaked: {events:?}"
    );
    let _ = ts
        .client
        .thread_unsubscribe(&thread.thread_id, Some(TIMEOUT))
        .unwrap();
}
