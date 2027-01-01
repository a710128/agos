#![allow(missing_docs)]
mod common;

use agos_protocol::{ThreadGetParams, ThreadSubscribeParams};
use agos_testkit::{RawClient, ReadOutcome, TestHome, wait_until};
use common::*;
use serde_json::json;
use std::time::Duration;

#[test]
fn e2e_slow_subscriber_disconnects_without_blocking_other_subscriber_or_hub() {
    let home = TestHome::new();
    let mut config = base_config(&home);
    config.server.outbound_queue_capacity = 8;
    let (server, client) = start_server(&home, config, mock_driver(vec![]), None, None);
    let bot = create_bot(&client, None, None);
    let thread = create_thread(&client, &bot.bot_id, None);
    let normal_client = agos_cli::Client::connect(server.socket_path()).unwrap();
    let normal = normal_client
        .thread_subscribe(&thread.thread_id, Some(TIMEOUT))
        .unwrap();

    let mut slow = RawClient::connect(server.socket_path()).unwrap();
    slow.write_line(
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "v0.thread.subscribe",
            "params": {"thread_id": thread.thread_id},
        })
        .to_string(),
    )
    .unwrap();
    let subscribe_response = slow
        .read_json(TIMEOUT)
        .unwrap()
        .expect("subscribe response");
    assert!(subscribe_response.get("result").is_some());

    let payload = "x".repeat(64 * 1024);
    let total = 40usize;
    for index in 0..total {
        client
            .thread_send(
                &agos_protocol::ThreadSendParams {
                    thread_id: thread.thread_id.clone(),
                    content: vec![agos_domain::ContentBlock::text(
                        payload.clone(),
                        agos_domain::Provenance::User,
                    )],
                    delivery: None,
                    wake: Some(false),
                    dedup_key: Some(format!("slow-{index}")),
                    metadata: None,
                },
                Some(Duration::from_secs(10)),
            )
            .unwrap();
    }
    assert!(
        wait_until(Duration::from_secs(10), || normal.pending_len() >= total),
        "normal subscriber buffered {} events",
        normal.pending_len()
    );
    // The slow connection must be closed by the server instead of blocking the hub.
    let mut saw_eof = false;
    let mut slow_lines = 0usize;
    loop {
        match slow.read_status(Duration::from_millis(200)).unwrap() {
            ReadOutcome::Line(_) => slow_lines += 1,
            ReadOutcome::Eof => {
                saw_eof = true;
                break;
            }
            ReadOutcome::Timeout => break,
        }
    }
    assert!(
        saw_eof,
        "slow subscriber was not disconnected (read {slow_lines} lines)"
    );
    let inbox = server.kernel().inbox(&thread.thread_id).unwrap();
    assert_eq!(inbox.len(), total);
    let metrics = client.scheduler_metrics(Some(TIMEOUT)).unwrap();
    assert_eq!(metrics.threads.running_model, 0);
    // Normal subscriber and server remain healthy after the slow connection was dropped.
    let snapshot = client
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(snapshot.messages.len(), 0);
    server.shutdown().unwrap();
}

#[test]
fn e2e_concurrent_clients_and_multi_bot_subscriptions_stay_isolated() {
    let home = TestHome::new();
    let config = base_config(&home);
    let (server, client_a) = start_server(&home, config, mock_driver(vec![]), None, None);
    let client_b = agos_cli::Client::connect(server.socket_path()).unwrap();
    let bot_a = create_bot(&client_a, Some("a"), None);
    let bot_b = create_bot(&client_a, Some("b"), None);
    let thread_a = create_thread(&client_a, &bot_a.bot_id, None);
    let thread_b = create_thread(&client_a, &bot_b.bot_id, None);
    let sub_a = client_a
        .thread_subscribe(&thread_a.thread_id, Some(TIMEOUT))
        .unwrap();
    let sub_b = client_b
        .thread_subscribe(&thread_b.thread_id, Some(TIMEOUT))
        .unwrap();

    client_a
        .send_text(
            &thread_a.thread_id,
            "for-a",
            None,
            Some(false),
            None,
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || sub_a.pending_len() >= 1));
    assert_eq!(
        sub_b.pending_len(),
        0,
        "bot/thread subscriptions must be isolated"
    );
    client_b
        .send_text(
            &thread_b.thread_id,
            "for-b",
            None,
            Some(false),
            None,
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || sub_b.pending_len() >= 1));
    assert_eq!(sub_a.pending_len(), 1);
    let inbox_a = client_a
        .thread_inbox(&thread_a.thread_id, Some(TIMEOUT))
        .unwrap();
    let inbox_b = client_b
        .thread_inbox(&thread_b.thread_id, Some(TIMEOUT))
        .unwrap();
    assert_eq!(inbox_a.items.len(), 1);
    assert_eq!(inbox_b.items.len(), 1);
    let duplicate = client_b
        .thread_subscribe(&thread_b.thread_id, Some(TIMEOUT))
        .err()
        .expect("duplicate subscribe on one connection");
    assert!(matches!(duplicate, agos_cli::ClientError::Rpc(_)));
    let unsub = client_a
        .raw_request(
            "v0.thread.unsubscribe",
            json!({"thread_id": thread_a.thread_id}),
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(unsub.as_object().unwrap().is_empty());
    let _ = ThreadSubscribeParams {
        thread_id: thread_a.thread_id.clone(),
    };
    server.shutdown().unwrap();
}
