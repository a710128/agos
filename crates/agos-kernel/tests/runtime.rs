#![allow(missing_docs)]
mod support;

use agos_domain::{BotId, Delivery, HistoryQuery, Timestamp, TurnOutcome};
use agos_kernel::*;
use agos_model::*;
use agos_runtime_host::HostClock;
use agos_storage::Storage;
use agos_thread::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;

struct CountingMock {
    inner: MockDriver,
    calls: Arc<AtomicUsize>,
}

impl CountingMock {
    fn new(steps: Vec<MockStep>) -> (Arc<Self>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        (
            Arc::new(Self {
                inner: MockDriver::new(MockScript::new(steps)),
                calls: Arc::clone(&calls),
            }),
            calls,
        )
    }
}

impl ModelDriver for CountingMock {
    fn driver_name(&self) -> &str {
        self.inner.driver_name()
    }

    fn model_name(&self) -> &str {
        self.inner.model_name()
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.stream(input)
    }
}

#[test]
fn retryable_model_error_waits_on_timer_and_resumes() {
    let clock = manual_clock();
    let ids = deterministic_ids();
    let (driver, calls) = CountingMock::new(vec![
        MockStep::new(MockOutcome::error("rate_limited", "busy", true).with_retry_after_ms(10)),
        script_response(&["retry-ok"]),
    ]);
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&driver) as Arc<dyn ModelDriver>,
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "retry please", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.scheduler_metrics().unwrap().queues.retry_wait == 1
    }));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let metrics = kernel.scheduler_metrics().unwrap();
    assert!(metrics.retry_count >= 1);
    clock.advance_ms(100);
    kernel.notify_clock_changed();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    assert_eq!(observer.settled()[0].outcome, TurnOutcome::Completed);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(kernel.scheduler_metrics().unwrap().queues.retry_wait, 0);
    let messages = kernel
        .history(&thread_id, HistoryQuery::default())
        .unwrap()
        .messages;
    assert_eq!(messages.len(), 2);
    let reply: String = messages[1]
        .content
        .iter()
        .filter_map(|block| block.text_content())
        .collect();
    assert_eq!(reply, "retry-ok");
    kernel.shutdown().unwrap();
}

#[test]
fn cancelled_retry_timer_does_not_fire_running_again() {
    let clock = manual_clock();
    let ids = deterministic_ids();
    let (driver, calls) = CountingMock::new(vec![
        MockStep::new(MockOutcome::error("rate_limited", "busy", true).with_retry_after_ms(60_000)),
        script_response(&["should-not-run"]),
    ]);
    let observer = SettledObserver::new();
    let kernel = assemble(
        new_memory_ports(
            Arc::clone(&driver) as Arc<dyn ModelDriver>,
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks {
            lifecycle_hooks: vec![Arc::clone(&observer) as Arc<dyn LifecycleObserver>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "retry then cancel", Delivery::Steer, true);
    kernel.send(&thread_id, item).unwrap();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.scheduler_metrics().unwrap().queues.retry_wait == 1
    }));
    kernel
        .interrupt(&thread_id, Some("stop".to_owned()))
        .unwrap();
    assert!(observer.wait_count(1, Duration::from_secs(5)));
    assert_eq!(observer.settled()[0].outcome, TurnOutcome::Cancelled);
    assert_eq!(kernel.scheduler_metrics().unwrap().queues.retry_wait, 0);
    clock.advance_ms(120_000);
    kernel.notify_clock_changed();
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(observer.settled().len(), 1);
    kernel.shutdown().unwrap();
}

#[test]
fn deadline_fires_interrupt_and_cancelled_deadline_does_not_fire() {
    let clock = manual_clock();
    let ids = deterministic_ids();
    let kernel = assemble(
        new_memory_ports(
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks::default(),
    )
    .unwrap();
    let bot_id = kernel.create_bot(None, None).unwrap();
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let hook_host = kernel.hook_host();
    let token = DeadlineToken::new(thread_id.as_str());
    hook_host
        .schedule_deadline(
            token.clone(),
            Timestamp::from_unix_millis(clock.now_ms() + 10),
        )
        .unwrap();
    hook_host.cancel_deadline(&token).unwrap();
    hook_host
        .cancel_deadline(&token)
        .expect("cancel is idempotent");
    clock.advance_ms(20);
    kernel.notify_clock_changed();
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(kernel.scheduler_metrics().unwrap().interrupt_count, 0);

    let token2 = DeadlineToken::new(thread_id.as_str());
    hook_host
        .schedule_deadline(
            token2.clone(),
            Timestamp::from_unix_millis(clock.now_ms() + 10),
        )
        .unwrap();
    clock.advance_ms(20);
    kernel.notify_clock_changed();
    assert!(wait_until(Duration::from_secs(5), || {
        kernel.scheduler_metrics().unwrap().interrupt_count >= 1
    }));
    hook_host.cancel_deadline(&token2).unwrap();
    kernel.shutdown().unwrap();
}

struct ShutdownProbe {
    log: Arc<Mutex<Vec<String>>>,
    hook_host: Arc<Mutex<Option<Arc<dyn HookHost>>>>,
    bot_id: Arc<Mutex<Option<BotId>>>,
}

impl ExtensionRuntime for ShutdownProbe {
    fn name(&self) -> &str {
        "probe"
    }

    fn shutdown(&self) -> Result<(), ExtError> {
        self.log.lock().unwrap().push("probe:shutdown".to_owned());
        let hook_host = self.hook_host.lock().unwrap().clone().unwrap();
        let bot_id = self.bot_id.lock().unwrap().clone().unwrap();
        match hook_host.spawn_task_thread(TaskSpec {
            bot_id,
            title: "late".to_owned(),
            origin: TaskOrigin::Fresh,
            options: ForkOptions {
                durability: Durability::Ephemeral,
                ownership: Ownership::BotRootDetached,
                ..ForkOptions::default()
            },
        }) {
            Err(_) => self.log.lock().unwrap().push("probe:rejected".to_owned()),
            Ok(_) => self.log.lock().unwrap().push("probe:accepted".to_owned()),
        }
        Ok(())
    }
}

#[test]
fn inv_pers_10_inv_ker_6_shutdown_gate_drains_writer_and_stops_cleanly() {
    // INV-PERS-10 / INV-KER-6: shutdown gate rejects new work, drains writer, stops cleanly.
    let db = TempDb::new();
    let clock = manual_clock();
    let ids = deterministic_ids();
    let log = Arc::new(Mutex::new(Vec::new()));
    let hook_host_slot: Arc<Mutex<Option<Arc<dyn HookHost>>>> = Arc::new(Mutex::new(None));
    let bot_slot: Arc<Mutex<Option<BotId>>> = Arc::new(Mutex::new(None));
    let probe = Arc::new(ShutdownProbe {
        log: Arc::clone(&log),
        hook_host: Arc::clone(&hook_host_slot),
        bot_id: Arc::clone(&bot_slot),
    });
    let kernel = assemble(
        new_ports(
            &db.path,
            mock_driver(vec![]),
            &clock,
            &ids,
            RuntimeHostConfig::default(),
        ),
        KernelHooks {
            extension_runtimes: vec![probe as Arc<dyn ExtensionRuntime>],
            ..KernelHooks::default()
        },
    )
    .unwrap();
    *hook_host_slot.lock().unwrap() = Some(kernel.hook_host());
    let bot_id = kernel.create_bot(None, None).unwrap();
    *bot_slot.lock().unwrap() = Some(bot_id.clone());
    let thread_id = kernel.create_thread(&bot_id, None, None).unwrap();
    let item = make_user_item(&*ids, &clock, "tail to drain", Delivery::Queue, false);
    kernel.send(&thread_id, item).unwrap();
    // Shutdown without explicit flush must drain the writer queue.
    kernel.shutdown().unwrap();
    assert_eq!(
        log.lock().unwrap().as_slice(),
        ["probe:shutdown", "probe:rejected"]
    );
    // Kernel gate rejects new work after shutdown.
    assert!(matches!(
        kernel.create_thread(&bot_id, None, None),
        Err(KernelError::ShuttingDown)
    ));
    let item2 = make_user_item(&*ids, &clock, "late", Delivery::Steer, true);
    assert!(matches!(
        kernel.send(&thread_id, item2),
        Err(KernelError::ShuttingDown)
    ));
    let hook_host = hook_host_slot.lock().unwrap().clone().unwrap();
    assert!(matches!(
        hook_host.spawn_blocking(Box::new(|| {})),
        Err(SpawnError::ShuttingDown)
    ));
    kernel.shutdown().expect("shutdown is idempotent");
    drop(kernel);

    let storage = Storage::open(&db.path).unwrap();
    let counts = storage.counts().unwrap();
    assert_eq!(counts.inbox_items, 1);
    assert!(counts.threads >= 1);
    assert!(counts.event_log > 0);
    drop(storage);
}
