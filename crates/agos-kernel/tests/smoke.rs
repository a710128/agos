#![allow(missing_docs)]
mod support;

use agos_domain::*;
use agos_kernel::*;
use agos_thread::*;
use std::sync::Arc;
use std::time::Duration;
use support::*;

#[test]
fn ordinary_conversation_persists_and_restores() {
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let driver = mock_driver(vec![script_response(&["hel", "lo"])]);
    let observer = SettledObserver::new();
    let hooks = KernelHooks {
        lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
        ..KernelHooks::default()
    };
    let kernel = assemble(
        new_ports(
            &db.path,
            Arc::clone(&driver),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        hooks,
    )
    .expect("assemble");
    assert!(kernel.is_recovery_done());
    let bot_id = kernel.create_bot(Some("b".to_owned()), None).expect("bot");
    assert_eq!(kernel.get_bot(&bot_id).unwrap().priority, 128);
    let thread_id = kernel
        .create_thread(&bot_id, Some("t".to_owned()), None)
        .expect("thread");
    let item = make_user_item(&*ids, &clock, "hello", Delivery::Steer, true);
    let sent = kernel.send(&thread_id, item).expect("send");
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    let settled = observer.settled();
    assert_eq!(settled[0].outcome, TurnOutcome::Completed);
    assert_eq!(settled[0].trigger_message_id, sent.id);
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.storage_counts().unwrap().messages >= 2
    }));
    kernel.flush_storage().expect("flush");
    let counts = kernel.storage_counts().unwrap();
    assert_eq!(counts.bots, 1);
    assert_eq!(counts.threads, 1);
    assert!(counts.history_segments >= 1);
    let snapshot = kernel
        .thread_history(&bot_id, &thread_id, HistoryQuery::default())
        .expect("history");
    assert_eq!(snapshot.page.messages.len(), 2);
    let reply: String = snapshot.page.messages[1]
        .content
        .iter()
        .filter_map(|block| block.text_content())
        .collect();
    assert_eq!(reply, "hello");
    let bot = kernel.get_bot(&bot_id).unwrap();
    assert!(kernel.scheduler_metrics().is_ok());
    kernel.shutdown().expect("shutdown");
    drop(kernel);
    drop(bot);

    // Reopen same storage directory and simulate restart.
    let clock2 = manual_clock();
    let ids2 = deterministic_ids();
    let driver2 = mock_driver(vec![script_response(&["again"])]);
    let observer2 = SettledObserver::new();
    let kernel2 = assemble(
        new_ports(
            &db.path,
            Arc::clone(&driver2),
            &clock2,
            &ids2,
            RuntimeHostConfig::default(),
        ),
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer2) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .expect("reassemble");
    let info = kernel2.get_thread(&thread_id).expect("restored thread");
    assert_eq!(info.lifecycle, LifecycleState::Active);
    assert_eq!(observer2.restored.lock().unwrap().len(), 1);
    let restored_history = kernel2
        .thread_history(&bot_id, &thread_id, HistoryQuery::default())
        .expect("restored history");
    assert_eq!(restored_history.page.messages.len(), 2);
    let item2 = make_user_item(&*ids2, &clock2, "next", Delivery::Steer, true);
    kernel2.send(&thread_id, item2).expect("send after restart");
    assert!(observer2.wait_count(1, Duration::from_secs(5)));
    kernel2.flush_storage().expect("flush2");
    let history2 = kernel2
        .thread_history(&bot_id, &thread_id, HistoryQuery::default())
        .expect("history2");
    assert_eq!(history2.page.messages.len(), 4);
    kernel2.shutdown().expect("shutdown2");
}
