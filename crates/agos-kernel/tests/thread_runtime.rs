//! Cross-cutting Thread/kernel architecture tests for asynchronous best-effort
//! persistence, subscriber visibility, and restart tail-loss recovery.
//!
//! Spec: docs/architecture/persistence.md, docs/architecture/threads.md,
//! docs/architecture/kernel.md

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use agos_domain::{
    ContentBlock, DeterministicIdGenerator, EventEnvelope, EventKind, FinishReason, InboxItemType,
    MessageSource, Provenance, ThreadEventDelivery, ThreadSubscriber, Timestamp,
};
use agos_kernel::{Clock, Kernel, KernelConfig, SendMessageRequest, TimerMode};
use agos_model::{ModelDriver, ModelError, ModelEvent, ModelRequest, ModelStream};
use agos_storage::{EventQuery, Storage};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDb {
    dir: std::path::PathBuf,
}

impl TempDb {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "agos-kernel-s2b-{label}-{}-{}",
            std::process::id(),
            TEMP_COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        Self { dir }
    }

    fn path(&self) -> std::path::PathBuf {
        self.dir.join("agos.db")
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct ManualClock {
    now: Arc<AtomicU64>,
}

impl Clock for ManualClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_unix_millis(self.now.load(Ordering::SeqCst))
    }
}

struct VecStream(VecDeque<ModelEvent>);

impl ModelStream for VecStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.0.pop_front()
    }
}

struct CountingDriver {
    reply: String,
    requests: Mutex<usize>,
}

impl CountingDriver {
    fn new(reply: &str) -> Arc<Self> {
        Arc::new(Self {
            reply: reply.to_owned(),
            requests: Mutex::new(0),
        })
    }

    fn request_count(&self) -> usize {
        *self.requests.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl ModelDriver for CountingDriver {
    fn driver_name(&self) -> &str {
        "counting"
    }
    fn model_name(&self) -> &str {
        "counting"
    }
    fn stream(&self, _request: ModelRequest) -> Result<Box<dyn ModelStream>, ModelError> {
        *self.requests.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        Ok(Box::new(VecStream(
            vec![
                ModelEvent::TextDelta {
                    delta: self.reply.clone(),
                },
                ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                },
            ]
            .into(),
        )))
    }
}

fn wait_until(timeout: Duration, what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    loop {
        if check() {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn make_kernel(path: &std::path::Path, driver: Arc<dyn ModelDriver>) -> Kernel {
    Kernel::new(
        KernelConfig::new(
            Storage::open(path).expect("storage"),
            driver,
            Arc::new(ManualClock {
                now: Arc::new(AtomicU64::new(1_700_000_000_000)),
            }),
            Box::new(DeterministicIdGenerator::new(1_700_000_000_000)),
        )
        .with_timer_mode(TimerMode::Manual),
    )
}

fn send_text(kernel: &Kernel, thread_id: &agos_domain::ThreadId, text: &str, wake: bool) {
    kernel
        .send_message(
            SendMessageRequest::new(
                thread_id.clone(),
                MessageSource::Client {
                    client_id: "cli".to_owned(),
                },
                vec![ContentBlock::text(
                    text,
                    Provenance::Client {
                        client_id: "cli".to_owned(),
                    },
                )],
            )
            .with_wake(wake),
        )
        .expect("send");
}

struct EventCollector {
    events: Mutex<Vec<EventEnvelope>>,
}

impl ThreadSubscriber for EventCollector {
    fn on_delivery(&self, delivery: &ThreadEventDelivery) {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(delivery.batch.events.iter().cloned());
    }
}

#[test]
fn inv_persist_1_2_3_tail_loss_recovers_last_persisted_state_and_events_visible_before_storage() {
    let db = TempDb::new("tail-loss");
    let path = db.path();
    let driver = CountingDriver::new("first reply");
    let first = make_kernel(&path, Arc::clone(&driver) as Arc<dyn ModelDriver>);
    let bot = first.create_bot(Some("assistant".to_owned())).expect("bot");
    let thread = first
        .create_thread(bot.id(), Some("main".to_owned()))
        .expect("thread");
    send_text(&first, thread.id(), "first", true);
    wait_until(Duration::from_secs(3), "first reply rendered", || {
        first
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .any(|message| message.source() == &MessageSource::Model)
    });
    wait_until(
        Duration::from_secs(3),
        "first turn checkpoint persisted",
        || {
            first
                .storage()
                .checkpoints(thread.id())
                .expect("checkpoints")
                .len()
                == 1
                && first
                    .storage()
                    .read_events(&EventQuery {
                        thread_id: Some(thread.id().clone()),
                        ..EventQuery::default()
                    })
                    .expect("events")
                    .iter()
                    .any(|event| event.kind == EventKind::ModelResponded)
        },
    );

    let collector = Arc::new(EventCollector {
        events: Mutex::new(Vec::new()),
    });
    let handle = first.thread_handle(thread.id()).expect("thread handle");
    handle
        .subscribe(
            agos_domain::SubscribeOptions {
                queue_capacity: Some(64),
            },
            collector.clone(),
        )
        .expect("subscribe collector");
    // Next durable batch fails to persist (simulated asynchronous storage
    // failure/tail loss), but the Thread and live subscriber still see it.
    first.storage().inject_fault("append_domain_batch");
    send_text(&first, thread.id(), "tail lost", false);
    wait_until(
        Duration::from_secs(3),
        "live subscriber observed tail inbox event",
        || {
            collector
                .events
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .any(|event| {
                    event.kind == EventKind::InboxEnqueued
                        && serde_json::to_string(&event.payload)
                            .unwrap_or_default()
                            .contains("tail lost")
                })
        },
    );
    wait_until(Duration::from_secs(3), "storage fault consumed", || {
        !first.storage().fault_pending("append_domain_batch")
    });
    assert_eq!(
        first.thread_inbox(thread.id()).expect("inbox")[0]
            .item
            .item_type,
        InboxItemType::User
    );
    drop(first);

    let recovery_driver = CountingDriver::new("second reply");
    let recovered = make_kernel(&path, Arc::clone(&recovery_driver) as Arc<dyn ModelDriver>);
    let report = recovered.recover_startup(10).expect("recover");
    assert!(report.resumed.is_empty());
    assert!(report.exhausted.is_empty());
    assert_eq!(
        recovery_driver.request_count(),
        0,
        "persisted terminal turn must not rerun"
    );
    let history = recovered
        .thread_history(thread.id())
        .expect("recovered history");
    assert_eq!(
        history.len(),
        2,
        "tail batch loss returned to last persisted"
    );
    assert!(
        recovered
            .thread_inbox(thread.id())
            .expect("recovered inbox")
            .is_empty(),
        "unpersisted tail inbox item is accepted as lost"
    );
    send_text(&recovered, thread.id(), "after restart", true);
    wait_until(Duration::from_secs(3), "new turn after recovery", || {
        recovered
            .thread_history(thread.id())
            .expect("history")
            .iter()
            .filter(|message| message.source() == &MessageSource::Model)
            .count()
            == 2
    });
    assert_eq!(recovery_driver.request_count(), 1);
}
