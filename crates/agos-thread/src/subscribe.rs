//! Per-thread unified subscription registry with isolated bounded queues.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/protocol.md
//!
//! Subscribers share one volatile Thread event source. Each subscription has
//! its own bounded FIFO queue and single-flight delivery task executed on the
//! injected shared executor. Slow, full, failing, or panicking subscribers are
//! disconnected without blocking or rolling back the publishing Thread.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use agos_domain::{
    SubscriptionHandle, SubscriptionId, ThreadEventBatch, ThreadEventDelivery, ThreadSubscriber,
};

use crate::clock::IdSource;
use crate::executor::TaskExecutor;

/// Default bounded queue capacity per subscription when options omit one.
pub const DEFAULT_SUBSCRIPTION_QUEUE_CAPACITY: usize = 256;

struct QueueState {
    batches: VecDeque<ThreadEventBatch>,
    draining: bool,
    closed: bool,
}

struct SubscriptionEntry {
    id: SubscriptionId,
    capacity: usize,
    state: Mutex<QueueState>,
    subscriber: Arc<dyn ThreadSubscriber>,
    disconnected: AtomicBool,
}

impl SubscriptionEntry {
    fn disconnect(&self) {
        if !self.disconnected.swap(true, Ordering::SeqCst) {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                self.subscriber.on_disconnected(&self.id);
            }));
        }
    }
}

/// Shared per-Thread subscription registry.
pub(crate) struct SubscriberRegistry {
    executor: Arc<dyn TaskExecutor>,
    ids: IdSource,
    entries: Mutex<Vec<Arc<SubscriptionEntry>>>,
}

impl SubscriberRegistry {
    pub(crate) fn new(executor: Arc<dyn TaskExecutor>, ids: IdSource) -> Self {
        Self {
            executor,
            ids,
            entries: Mutex::new(Vec::new()),
        }
    }

    fn lock_entries(&self) -> MutexGuard<'_, Vec<Arc<SubscriptionEntry>>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn subscribe(
        &self,
        capacity: Option<usize>,
        subscriber: Arc<dyn ThreadSubscriber>,
    ) -> SubscriptionHandle {
        let id = self.ids.next_subscription_id();
        let capacity = capacity
            .unwrap_or(DEFAULT_SUBSCRIPTION_QUEUE_CAPACITY)
            .max(1);
        let entry = Arc::new(SubscriptionEntry {
            id: id.clone(),
            capacity,
            state: Mutex::new(QueueState {
                batches: VecDeque::new(),
                draining: false,
                closed: false,
            }),
            subscriber,
            disconnected: AtomicBool::new(false),
        });
        self.lock_entries().push(entry);
        SubscriptionHandle::new(id)
    }

    pub(crate) fn publish(&self, batch: &ThreadEventBatch) {
        if batch.is_empty() {
            return;
        }
        let entries: Vec<Arc<SubscriptionEntry>> = self.lock_entries().clone();
        for entry in entries {
            if entry.disconnected.load(Ordering::SeqCst) {
                continue;
            }
            let schedule = {
                let mut state = entry.state.lock().unwrap_or_else(PoisonError::into_inner);
                if state.closed {
                    false
                } else if state.batches.len() >= entry.capacity {
                    state.closed = true;
                    state.batches.clear();
                    entry.disconnect();
                    false
                } else {
                    state.batches.push_back(batch.clone());
                    if !state.draining {
                        state.draining = true;
                        true
                    } else {
                        false
                    }
                }
            };
            if schedule {
                self.schedule_drain(Arc::clone(&entry));
            }
        }
        // Drop disconnected entries from the registry.
        self.lock_entries()
            .retain(|entry| !entry.disconnected.load(Ordering::SeqCst));
    }

    fn schedule_drain(&self, entry: Arc<SubscriptionEntry>) {
        let executor = Arc::clone(&self.executor);
        let task_executor = Arc::clone(&self.executor);
        executor.spawn(
            format!("agos-subscription-{}", entry.id),
            Box::new(move || drain_entry(entry, task_executor)),
        );
    }

    pub(crate) fn disconnect_all(&self) {
        let entries = std::mem::take(&mut *self.lock_entries());
        for entry in entries {
            let mut state = entry.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.closed = true;
            state.batches.clear();
            state.draining = false;
            drop(state);
            entry.disconnect();
        }
    }

    pub(crate) fn active_count(&self) -> usize {
        self.lock_entries()
            .iter()
            .filter(|entry| !entry.disconnected.load(Ordering::SeqCst))
            .count()
    }
}

fn drain_entry(entry: Arc<SubscriptionEntry>, executor: Arc<dyn TaskExecutor>) {
    loop {
        let delivery = {
            let mut state = entry.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.closed {
                state.draining = false;
                None
            } else if let Some(batch) = state.batches.pop_front() {
                Some(ThreadEventDelivery {
                    subscription_id: entry.id.clone(),
                    batch,
                })
            } else {
                state.draining = false;
                None
            }
        };
        let Some(delivery) = delivery else {
            break;
        };
        let result = catch_unwind(AssertUnwindSafe(|| {
            entry.subscriber.on_delivery(&delivery);
        }));
        if result.is_err() {
            let mut state = entry.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.closed = true;
            state.batches.clear();
            state.draining = false;
            drop(state);
            entry.disconnect();
            break;
        }
    }
    // Re-check for batches queued between the empty observation and draining=false.
    let reschedule = {
        let mut state = entry.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !state.closed && !state.draining && !state.batches.is_empty() {
            state.draining = true;
            true
        } else {
            false
        }
    };
    if reschedule {
        let task_executor = Arc::clone(&executor);
        executor.spawn(
            format!("agos-subscription-{}", entry.id),
            Box::new(move || drain_entry(entry, task_executor)),
        );
    }
}
