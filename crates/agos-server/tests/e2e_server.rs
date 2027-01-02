#![allow(missing_docs)]
mod common;

use agos_protocol::*;
use agos_testkit::TestHome;
use common::*;

#[test]
fn e2e_bot_thread_send_model_reply_and_get_snapshot() {
    let main = mock_driver(vec![response_text(&["hello from mock"])]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, Some("alpha"), Some(7));
    assert_eq!(bot.name.as_deref(), Some("alpha"));
    assert_eq!(bot.priority, 7);
    let fetched = ts.client.bot_get(&bot.bot_id, Some(TIMEOUT)).unwrap().bot;
    assert_eq!(fetched, bot);
    let thread = create_thread(&ts.client, &bot.bot_id, Some("main"));
    assert_eq!(thread.bot_id, bot.bot_id);
    let msg_id = send_user(&ts.client, &thread.thread_id, "please reply");
    assert!(!msg_id.as_str().is_empty());
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "hello from mock"
    ));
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
    assert_eq!(snapshot.thread.thread_id, thread.thread_id);
    assert_eq!(snapshot.messages.len(), 2);
    assert_eq!(snapshot.messages[0].id, msg_id);
    assert_eq!(snapshot.messages[0].thread_id, thread.thread_id);
    assert_eq!(snapshot.messages[1].thread_id, thread.thread_id);
    let reply_text: String = snapshot.messages[1]
        .content
        .iter()
        .filter_map(|block| block.text_content())
        .collect();
    assert_eq!(reply_text, "hello from mock");
    let metrics = ts.client.scheduler_metrics(Some(TIMEOUT)).unwrap();
    assert_eq!(metrics.jobs.running, 0);
    // Delete is idempotent and thread delete/inbox history still readable.
    ts.client
        .thread_delete(&thread.thread_id, None, Some(TIMEOUT))
        .unwrap();
    ts.client
        .thread_delete(&thread.thread_id, None, Some(TIMEOUT))
        .unwrap();
    ts.client.bot_delete(&bot.bot_id, Some(TIMEOUT)).unwrap();
    ts.client.bot_delete(&bot.bot_id, Some(TIMEOUT)).unwrap();
}

#[test]
fn e2e_chat_bot_public_lifecycle_and_thread_get_history() {
    let main = mock_driver(vec![response_text(&["answer-one"])]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    assert_eq!(bot.priority, 128);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    send_user(&ts.client, &thread.thread_id, "q1");
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "answer-one"
    ));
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
    assert_eq!(snapshot.messages.len(), 2);
}

#[test]
fn e2e_for_public_prefix_and_thread_get() {
    let main = mock_driver(vec![response_text(&["parent-reply"])]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, Some("src"));
    send_user(&ts.client, &thread.thread_id, "source-msg");
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "parent-reply"
    ));
    let fork = ts
        .client
        .thread_fork(
            &ThreadForkParams {
                thread_id: thread.thread_id.clone(),
                title: Some("branch".to_owned()),
                priority: Some(200),
            },
            Some(TIMEOUT),
        )
        .unwrap()
        .thread;
    assert_eq!(fork.parent_thread_id.as_ref(), Some(&thread.thread_id));
    assert_eq!(fork.priority, 200);
    let snapshot = ts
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
    assert!(snapshot.messages.len() >= 3);
    assert!(
        snapshot
            .messages
            .iter()
            .all(|m| m.thread_id == fork.thread_id)
    );
    assert!(snapshot.messages.iter().any(|message| {
        message.content.iter().any(|block| {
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
        })
    }));
}

#[test]
fn e2e_server_lock_socket_permissions_stale_socket_cleanup() {
    use std::os::unix::fs::PermissionsExt;
    let home = TestHome::new();
    let config = base_config(&home);
    agos_server::composition::ensure_home_layout(home.path()).unwrap();
    let stale = home.socket_path();
    std::fs::write(&stale, "stale").unwrap();
    let server = agos_server::Server::start(config.clone()).expect("first server starts");
    let socket_mode = std::fs::metadata(server.socket_path())
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(socket_mode, 0o600);
    for dir in ["", "data", "run", "bots"] {
        let path = if dir.is_empty() {
            home.path().to_path_buf()
        } else {
            home.path().join(dir)
        };
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700, "directory {path:?}");
    }
    let error = agos_server::Server::start(config.clone())
        .err()
        .expect("second instance rejected");
    assert!(error.to_string().contains("another agos-server instance"));
    let socket = server.socket_path().to_path_buf();
    server.shutdown().unwrap();
    assert!(!socket.exists());
    let restarted = agos_server::Server::start(config).expect("lock released after shutdown");
    restarted.shutdown().unwrap();
}

#[test]
fn e2e_thread_send_rejects_reserved_internal_metadata_keys() {
    use agos_domain::JsonValue;
    use std::collections::BTreeMap;
    let main = mock_driver(vec![response_text(&["custom metadata ok"])]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    let content = vec![agos_domain::ContentBlock::text(
        "hello",
        agos_domain::Provenance::User,
    )];
    for key in RESERVED_CLIENT_METADATA_KEYS {
        let error = ts
            .client
            .thread_send(
                &ThreadSendParams {
                    thread_id: thread.thread_id.clone(),
                    content: content.clone(),
                    delivery: None,
                    wake: None,
                    dedup_key: None,
                    metadata: Some(JsonValue::Object(BTreeMap::from([(
                        key.to_owned(),
                        JsonValue::String("forged".to_owned()),
                    )]))),
                },
                Some(TIMEOUT),
            )
            .expect_err("reserved metadata rejected");
        let rpc = error.rpc_error().expect("rpc error");
        assert_eq!(rpc.error_code(), Some(ErrorCode::InvalidParams));
        assert!(rpc.message.contains(key));
    }
    let ok = ts
        .client
        .thread_send(
            &ThreadSendParams {
                thread_id: thread.thread_id.clone(),
                content,
                delivery: None,
                wake: None,
                dedup_key: None,
                metadata: Some(JsonValue::Object(BTreeMap::from([(
                    "trace_id".to_owned(),
                    JsonValue::String("abc".to_owned()),
                )]))),
            },
            Some(TIMEOUT),
        )
        .expect("custom metadata allowed");
    assert!(!ok.message_id.as_str().is_empty());
    assert!(wait_thread_text(
        &ts.client,
        &thread.thread_id,
        "custom metadata ok"
    ));
}
