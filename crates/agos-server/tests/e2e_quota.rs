#![allow(missing_docs)]
mod common;

use agos_protocol::ThreadGetParams;
use agos_server::config::ServerConfig;
use agos_testkit::{TestHome, wait_until};
use common::*;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn e2e_quota_exceeded_rejects_new_turn_and_preserves_no_event_state() {
    let home = TestHome::new();
    let mut config = ServerConfig::for_home(home.path());
    config.memory.enabled = false;
    config.scheduler.max_concurrent_requests = 1;
    config.scheduler.max_queued_turns = 1;
    let driver = BlockingDriver::new();
    let (server, client) = start_server(
        &home,
        config,
        driver.clone() as Arc<dyn agos_model::ModelDriver>,
        None,
        None,
    );
    let bot = create_bot(&client, None, None);
    let running = create_thread(&client, &bot.bot_id, Some("running"));
    let queued = create_thread(&client, &bot.bot_id, Some("queued"));
    let rejected = create_thread(&client, &bot.bot_id, Some("rejected"));

    send_user(&client, &running.thread_id, "run");
    assert!(driver.wait_entered(1, Duration::from_secs(5)));
    send_user(&client, &queued.thread_id, "queue");
    let metrics = client.scheduler_metrics(Some(TIMEOUT)).unwrap();
    assert_eq!(metrics.queues.queued_for_slot, 1);
    assert_eq!(metrics.slots.global.used, 1);
    assert_eq!(metrics.admission_rejected, 0);

    server.kernel().flush_storage().unwrap();
    let counts_before = server.kernel().storage_counts().unwrap();
    let err = client
        .send_text(
            &rejected.thread_id,
            "should-reject",
            None,
            None,
            None,
            Some(TIMEOUT),
        )
        .unwrap_err();
    let agos_cli::ClientError::Rpc(rpc) = &err else {
        panic!("expected rpc error, got {err:?}");
    };
    assert_eq!(rpc.code, -32004);
    assert_eq!(
        rpc.error_code(),
        Some(agos_protocol::ErrorCode::QuotaExceeded)
    );
    assert_eq!(
        rpc.data
            .as_ref()
            .and_then(|d| d.get("error_code"))
            .and_then(|v| v.as_str()),
        Some("quota_exceeded")
    );
    assert_eq!(
        rpc.data
            .as_ref()
            .and_then(|d| d.get("retryable"))
            .and_then(|v| v.as_bool()),
        Some(true)
    );
    let rejected_snapshot = client
        .thread_get(
            &ThreadGetParams {
                thread_id: rejected.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(rejected_snapshot.messages.is_empty());
    assert!(
        client
            .thread_inbox(&rejected.thread_id, Some(TIMEOUT))
            .unwrap()
            .items
            .is_empty()
    );
    server.kernel().flush_storage().unwrap();
    assert_eq!(server.kernel().storage_counts().unwrap(), counts_before);
    let metrics = client.scheduler_metrics(Some(TIMEOUT)).unwrap();
    assert_eq!(metrics.admission_rejected, 1);
    assert_eq!(metrics.queues.queued_for_slot, 1);

    // wake=false does not create a queue entry and is never rejected.
    let quiet = client
        .send_text(
            &rejected.thread_id,
            "quiet",
            None,
            Some(false),
            None,
            Some(TIMEOUT),
        )
        .unwrap();
    assert_eq!(
        client
            .thread_inbox(&rejected.thread_id, Some(TIMEOUT))
            .unwrap()
            .items
            .len(),
        1
    );
    assert_eq!(
        client
            .scheduler_metrics(Some(TIMEOUT))
            .unwrap()
            .admission_rejected,
        1
    );
    let rejected_snapshot = client
        .thread_get(
            &ThreadGetParams {
                thread_id: rejected.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(rejected_snapshot.messages.is_empty());
    let _ = quiet;

    // Appending wake=true to the already queued turn does not create a new entry.
    let appended = client
        .send_text(&queued.thread_id, "append", None, None, None, Some(TIMEOUT))
        .unwrap();
    assert!(
        client
            .thread_inbox(&queued.thread_id, Some(TIMEOUT))
            .unwrap()
            .items
            .iter()
            .any(|item| item.id == appended.message_id)
    );
    assert_eq!(
        client
            .scheduler_metrics(Some(TIMEOUT))
            .unwrap()
            .admission_rejected,
        1
    );

    // Releasing a slot dispatches the queued thread and frees quota for the rejected thread.
    driver.release(1);
    assert!(wait_until(Duration::from_secs(5), || {
        driver.entered() >= 2
            && client
                .scheduler_metrics(Some(TIMEOUT))
                .map(|m| m.queues.queued_for_slot == 0 && m.slots.global.used == 1)
                .unwrap_or(false)
    }));
    client
        .send_text(
            &rejected.thread_id,
            "after-release",
            None,
            None,
            None,
            Some(TIMEOUT),
        )
        .unwrap();
    let metrics = client.scheduler_metrics(Some(TIMEOUT)).unwrap();
    assert_eq!(metrics.queues.queued_for_slot, 1);
    assert_eq!(metrics.admission_rejected, 1);
    let accepted = client
        .thread_get(
            &ThreadGetParams {
                thread_id: rejected.thread_id.clone(),
                after_message_id: None,
                limit: None,
            },
            Some(TIMEOUT),
        )
        .unwrap();
    assert!(accepted.messages.iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| block.text_content() == Some("quiet"))
    }));
    assert!(accepted.messages.iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| block.text_content() == Some("after-release"))
    }));

    driver.open_all();
    let _ = wait_until(Duration::from_secs(5), || {
        client
            .scheduler_metrics(Some(TIMEOUT))
            .map(|m| m.threads.running_model == 0 && m.queues.queued_for_slot == 0)
            .unwrap_or(false)
    });
    server.shutdown().unwrap();
}
