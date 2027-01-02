#![allow(missing_docs)]
mod common;

use agos_domain::*;
use agos_protocol::ThreadGetParams;
use agos_server::config::ServerConfig;
use agos_testkit::{TestHome, wait_until};
use common::*;
use serde_json::{Value, json};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(5);

fn run_cli(args: &[String]) -> (i32, String, String) {
    let mut out = Vec::new();
    let mut err = Vec::new();
    let code = agos_cli::run_cli(args, &mut out, &mut err);
    (
        code,
        String::from_utf8_lossy(&out).into_owned(),
        String::from_utf8_lossy(&err).into_owned(),
    )
}

fn max_plugin_message(
    ids: &DeterministicIdGenerator,
    thread_id: &ThreadId,
    dedup: &str,
) -> Message {
    let body = "\u{0}".repeat(PLUGIN_BLOCK_MAX_BODY_BYTES);
    let data = JsonValue::Object(
        [(
            "p".to_owned(),
            JsonValue::String("z".repeat(PLUGIN_BLOCK_MAX_DATA_BYTES - 8)),
        )]
        .into_iter()
        .collect(),
    );
    let payload = PluginBlockPayload::new("probe", "probe.notice", body, Some(data)).unwrap();
    let block = SpecialBlock::new(
        SpecialPayload::Plugin(payload),
        Provenance::Plugin {
            plugin_id: "probe".to_owned(),
        },
    )
    .unwrap();
    Message::from_parts(
        ids.next_message_id(),
        thread_id.clone(),
        MessageSource::Plugin {
            plugin_id: "probe".to_owned(),
        },
        Some(ItemType::Synthetic),
        vec![ContentBlock::Special(block)],
        true,
        dedup,
        None,
        Timestamp::from_unix_millis(1_700_000_000_000),
    )
}

fn plugin_inbox_item(message: &Message, wake: bool) -> InboxItem {
    InboxItem::from_parts(
        message.id.clone(),
        ItemType::Synthetic,
        Delivery::Steer,
        wake,
        message.source.clone(),
        message.content.clone(),
        message.dedup_key.clone(),
        None,
        message.created_at,
    )
}

fn assert_max_payload(message: &Message) {
    let [ContentBlock::Special(special)] = message.content.as_slice() else {
        panic!("expected single special block");
    };
    let SpecialPayload::Plugin(payload) = &special.payload else {
        panic!("expected Plugin payload");
    };
    assert_eq!(payload.body.len(), PLUGIN_BLOCK_MAX_BODY_BYTES);
    assert_eq!(payload.plugin_id, "probe");
    assert_eq!(payload.plugin_kind, "probe.notice");
    assert!(matches!(
        payload.data.as_ref(),
        Some(JsonValue::Object(map)) if map.contains_key("p")
    ));
}

#[test]
fn inv_proto_5_inv_plg_8_max_legal_plugin_block_server_get_inbox_subscribe_and_cli() {
    // INV-PROTO-5 / INV-PLG-8: maximum legal Plugin block (worst-case JSON
    // escaping + max data) transfers through server get/inbox/subscribe and
    // CLI output without exceeding the 1 MiB line limit or disconnecting.
    let main = mock_driver(vec![
        response_text(&["after-max-plugin"]),
        response_text(&["after-inbox"]),
    ]);
    let home = TestHome::new();
    let config = base_config(&home);
    let (server, client) = start_server(&home, config, main, None, None);
    let socket = server.socket_path().to_path_buf();
    let bot = create_bot(&client, None, None);
    let thread = create_thread(&client, &bot.bot_id, None);
    let sub = client
        .thread_subscribe(&thread.thread_id, Some(TIMEOUT))
        .unwrap();
    let ids = DeterministicIdGenerator::new(1_700_000_000_123);
    let message = max_plugin_message(&ids, &thread.thread_id, "max-plugin");
    let message_id = message.id.clone();
    let item = plugin_inbox_item(&message, true);
    server
        .kernel()
        .send(&thread.thread_id, item)
        .expect("kernel accepts max Plugin inbox item");
    assert!(wait_until(Duration::from_secs(5), || {
        client
            .thread_get(
                &ThreadGetParams {
                    thread_id: thread.thread_id.clone(),
                    after_message_id: None,
                    limit: None,
                },
                Some(TIMEOUT),
            )
            .map(|result| result.messages.iter().any(|m| m.id == message_id))
            .unwrap_or(false)
    }));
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
    let fetched = snapshot
        .messages
        .iter()
        .find(|m| m.id == message_id)
        .expect("max plugin message");
    assert_max_payload(fetched);

    let mut saw_plugin_event = false;
    let mut saw_completed = false;
    let mut ok_plugin_event_checked = false;
    let ok = wait_until(Duration::from_secs(5), || {
        while let Some(event) = sub.next_event(Some(Duration::from_millis(20))) {
            let kind = event.event["kind"].as_str().unwrap_or("");
            let message = if let Some(message) = event.event["payload"].get("message") {
                Some(message)
            } else if kind == "message.appended" {
                Some(&event.event["payload"])
            } else {
                None
            };
            if let Some(message) = message
                && message["content"][0]["kind"] == json!("Plugin")
            {
                assert!(
                    message["content"][0]["payload"]["body"]
                        .as_str()
                        .is_some_and(|body| body.len() == PLUGIN_BLOCK_MAX_BODY_BYTES),
                    "max plugin event payload preserved"
                );
                ok_plugin_event_checked = true;
                saw_plugin_event = true;
            }
            if kind == "turn.completed" {
                saw_completed = true;
            }
        }
        saw_plugin_event && saw_completed
    });
    assert!(
        ok && ok_plugin_event_checked,
        "plugin={saw_plugin_event} completed={saw_completed} metrics={:?}",
        client.scheduler_metrics(Some(TIMEOUT)).is_ok()
    );
    // Subscription remains usable after the max-size event.
    send_user(&client, &thread.thread_id, "still-alive");
    assert!(wait_thread_text(&client, &thread.thread_id, "after-inbox"));

    let cli_get = vec![
        "--socket".to_owned(),
        socket.display().to_string(),
        "thread".to_owned(),
        "get".to_owned(),
        thread.thread_id.to_string(),
    ];
    let (code, out, err) = run_cli(&cli_get);
    assert_eq!(code, 0, "CLI thread get failed: {err}");
    let cli_value: Value = serde_json::from_str(&out).expect("CLI JSON");
    assert!(cli_value["messages"].as_array().unwrap().iter().any(|m| {
        m["content"][0]["kind"] == json!("Plugin")
            && m["content"][0]["payload"]["body"]
                .as_str()
                .is_some_and(|body| body.len() == PLUGIN_BLOCK_MAX_BODY_BYTES)
    }));

    // Max legal Plugin item pending in inbox is returned structured and fits.
    let quiet_thread = create_thread(&client, &bot.bot_id, None);
    let quiet_message = max_plugin_message(&ids, &quiet_thread.thread_id, "max-plugin-inbox");
    let quiet_id = quiet_message.id.clone();
    server
        .kernel()
        .send(
            &quiet_thread.thread_id,
            plugin_inbox_item(&quiet_message, false),
        )
        .unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        client
            .thread_inbox(&quiet_thread.thread_id, Some(TIMEOUT))
            .map(|result| result.items.iter().any(|item| item.id == quiet_id))
            .unwrap_or(false)
    }));
    let inbox = client
        .thread_inbox(&quiet_thread.thread_id, Some(TIMEOUT))
        .unwrap();
    let pending = inbox
        .items
        .iter()
        .find(|item| item.id == quiet_id)
        .expect("max plugin inbox item");
    assert!(pending.content[0].is_special());
    let cli_inbox = vec![
        "--socket".to_owned(),
        socket.display().to_string(),
        "thread".to_owned(),
        "inbox".to_owned(),
        quiet_thread.thread_id.to_string(),
    ];
    let (code, out, err) = run_cli(&cli_inbox);
    assert_eq!(code, 0, "CLI thread inbox failed: {err}");
    let inbox_value: Value = serde_json::from_str(&out).expect("CLI inbox JSON");
    assert!(inbox_value["items"].as_array().unwrap().iter().any(|item| {
        item["content"][0]["kind"] == json!("Plugin")
            && item["content"][0]["payload"]["body"]
                .as_str()
                .is_some_and(|body| body.len() == PLUGIN_BLOCK_MAX_BODY_BYTES)
    }));

    // Oversized Plugin block is rejected before persistence with no partial write.
    let body = "x".repeat(PLUGIN_BLOCK_MAX_BODY_BYTES + 1);
    let raw_payload = PluginBlockPayload {
        plugin_id: "probe".to_owned(),
        plugin_kind: "probe.notice".to_owned(),
        body,
        data: None,
    };
    let raw_block = SpecialBlock {
        kind: SpecialKind::Plugin,
        marker: "<agos_plugin_probe.probe.notice.v1>".to_owned(),
        provenance: Provenance::Plugin {
            plugin_id: "probe".to_owned(),
        },
        format_version: 1,
        payload: SpecialPayload::Plugin(raw_payload),
    };
    let oversized_id = ids.next_message_id();
    let oversized = InboxItem::from_parts(
        oversized_id.clone(),
        ItemType::Synthetic,
        Delivery::Steer,
        true,
        MessageSource::Plugin {
            plugin_id: "probe".to_owned(),
        },
        vec![ContentBlock::Special(raw_block)],
        "oversized-plugin",
        None,
        Timestamp::from_unix_millis(1_700_000_000_001),
    );
    assert!(
        server
            .kernel()
            .send(&quiet_thread.thread_id, oversized)
            .is_err()
    );
    assert!(
        !client
            .thread_get(
                &ThreadGetParams {
                    thread_id: quiet_thread.thread_id.clone(),
                    after_message_id: None,
                    limit: None,
                },
                Some(TIMEOUT),
            )
            .unwrap()
            .messages
            .iter()
            .any(|message| message.id == oversized_id)
    );
    // Connection remains usable after rejected oversized item.
    assert!(client.scheduler_metrics(Some(TIMEOUT)).is_ok());
    let _ = client.thread_unsubscribe(&thread.thread_id, Some(TIMEOUT));
}

#[test]
fn inv_proto_5_oversized_get_response_returns_invalid_request_and_keeps_connection() {
    // INV-PROTO-5 / protocol line limit: an oversized response is a structured
    // invalid_request error, not truncation or connection loss; prior history
    // remains intact and the connection stays usable.
    let main = mock_driver(vec![response_text(&["ok"])]);
    let ts = TestServer::start_with(main, |_| {});
    let bot = create_bot(&ts.client, None, None);
    let thread = create_thread(&ts.client, &bot.bot_id, None);
    let ids = DeterministicIdGenerator::new(1_700_000_000_456);
    let huge = Message::new(
        ids.next_message_id(),
        thread.thread_id.clone(),
        MessageSource::User,
        vec![ContentBlock::text(
            "a".repeat(1024 * 1024 + 64),
            Provenance::User,
        )],
        false,
        "huge-user",
        Timestamp::from_unix_millis(1),
    );
    let item = InboxItem::from_parts(
        huge.id.clone(),
        ItemType::User,
        Delivery::Steer,
        true,
        MessageSource::User,
        huge.content.clone(),
        "huge-user",
        None,
        huge.created_at,
    );
    ts.server
        .kernel()
        .send(&thread.thread_id, item)
        .expect("kernel internal send accepts huge message");
    assert!(wait_until(Duration::from_secs(5), || {
        ts.server
            .kernel()
            .history(&thread.thread_id, HistoryQuery::default())
            .map(|page| page.messages.iter().any(|message| message.id == huge.id))
            .unwrap_or(false)
    }));
    let error = ts
        .client
        .thread_get(
            &ThreadGetParams {
                thread_id: thread.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .expect_err("oversized response returns error");
    match error {
        agos_cli::ClientError::Rpc(rpc) => {
            let code = rpc
                .data
                .as_ref()
                .and_then(|data| data.get("error_code"))
                .and_then(|value| value.as_str());
            assert_eq!(code, Some("invalid_request"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
    // Connection remains usable and history is intact (not truncated/partial).
    assert!(ts.client.scheduler_metrics(Some(TIMEOUT)).is_ok());
    let page = ts
        .server
        .kernel()
        .history(&thread.thread_id, HistoryQuery::default())
        .unwrap();
    assert!(page.messages.iter().any(|message| message.id == huge.id));
    let _ = ServerConfig::for_home(ts.home.path());
}
