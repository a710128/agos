//! Shared immutable history chain, draft segment state, and subscriptions.
//!
//! Spec: docs/architecture/threads.md

use crate::types::ThreadHost;
use agos_domain::{
    EventEnvelope, HistorySegment, LogicalHistory, Message, SegmentId, SubscriptionId,
    ThreadEventBatch, ThreadEventDelivery, ThreadId, ThreadSubscriber,
};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// Unsealed durable events and messages owned by a thread lane.
#[derive(Debug, Clone, Default)]
pub struct SegmentDraft {
    /// Durable events accumulated since the last sealed segment.
    pub events: Vec<EventEnvelope>,
    /// Canonical messages accumulated since the last sealed segment.
    pub messages: Vec<Message>,
}

impl SegmentDraft {
    /// Whether the draft has no events and no messages.
    pub fn is_empty(&self) -> bool {
        self.events.is_empty() && self.messages.is_empty()
    }

    /// Remove and return all draft content.
    pub fn take(&mut self) -> (Vec<EventEnvelope>, Vec<Message>) {
        (
            std::mem::take(&mut self.events),
            std::mem::take(&mut self.messages),
        )
    }
}

/// Shared immutable segment chain plus lane-exclusive draft.
#[derive(Debug, Clone, Default)]
pub struct HistoryChain {
    /// Current head segment shared by Arc in O(1).
    pub head: Option<Arc<HistorySegment>>,
    /// Lane-exclusive unsealed draft.
    pub draft: SegmentDraft,
}

impl HistoryChain {
    /// Construct an empty chain.
    pub fn new() -> Self {
        Self::default()
    }

    /// Construct a chain whose head is `head` and draft is empty.
    pub fn from_head(head: Option<Arc<HistorySegment>>) -> Self {
        Self {
            head,
            draft: SegmentDraft::default(),
        }
    }

    /// Current head segment identifier, if any.
    pub fn head_segment_id(&self) -> Option<SegmentId> {
        self.head.as_ref().map(|segment| segment.id.clone())
    }

    /// Build an old-to-new logical view sharing segment Arcs (no message copies).
    pub fn logical_history(&self) -> LogicalHistory {
        LogicalHistory::from_head(self.head.clone())
    }

    /// Build a logical view over this thread's own tail segments only.
    ///
    /// Own segments are contiguous from `head` backward while their owner is
    /// `owner`; the shared prefix is never included.
    pub fn own_history(&self, owner: &ThreadId) -> OwnHistory {
        OwnHistory::from_chain(self, owner)
    }
}

/// Old-to-new view over only a thread's own segments.
#[derive(Debug, Clone, Default)]
pub struct OwnHistory {
    segments: Vec<Arc<HistorySegment>>,
}

impl OwnHistory {
    /// Collect own segments contiguous from `head` while owner equals `owner`.
    pub fn from_chain(chain: &HistoryChain, owner: &ThreadId) -> Self {
        let mut segments = Vec::new();
        let mut current = chain.head.clone();
        while let Some(segment) = current {
            if &segment.owner_thread_id != owner {
                break;
            }
            current = segment.parent.clone();
            segments.push(segment);
        }
        segments.reverse();
        Self { segments }
    }

    /// Own segments in old-to-new order.
    pub fn segments(&self) -> &[Arc<HistorySegment>] {
        &self.segments
    }

    /// Iterate own events in old-to-new order.
    pub fn iter_events(&self) -> impl Iterator<Item = &EventEnvelope> {
        self.segments
            .iter()
            .flat_map(|segment| segment.events.iter())
    }

    /// Iterate own messages in old-to-new order.
    pub fn iter_messages(&self) -> impl Iterator<Item = &Message> {
        self.segments
            .iter()
            .flat_map(|segment| segment.messages.iter())
    }
}

struct DeliveryState {
    queue: VecDeque<ThreadEventBatch>,
    running: bool,
}

type SubscriptionTarget = (
    SubscriptionId,
    Arc<dyn ThreadSubscriber>,
    Arc<Mutex<DeliveryState>>,
);

struct SubscriptionEntry {
    id: SubscriptionId,
    subscriber: Arc<dyn ThreadSubscriber>,
    delivery: Arc<Mutex<DeliveryState>>,
}

/// Per-thread subscriber registry mediating sync publish enqueue and single-flight delivery.
#[derive(Default)]
pub(crate) struct SubscriptionRegistry {
    entries: Mutex<Vec<SubscriptionEntry>>,
}

impl SubscriptionRegistry {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn subscribe(
        &self,
        id: SubscriptionId,
        subscriber: Arc<dyn ThreadSubscriber>,
    ) -> SubscriptionId {
        let delivery = Arc::new(Mutex::new(DeliveryState {
            queue: VecDeque::new(),
            running: false,
        }));
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entries.push(SubscriptionEntry {
            id: id.clone(),
            subscriber,
            delivery,
        });
        id
    }

    pub(crate) fn unsubscribe(&self, id: &SubscriptionId) -> bool {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = entries.len();
        entries.retain(|entry| &entry.id != id);
        entries.len() != before
    }

    pub(crate) fn subscriber_count(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    pub(crate) fn publish(&self, batch: &ThreadEventBatch, host: &Arc<dyn ThreadHost>) {
        let targets: Vec<SubscriptionTarget> = {
            let entries = self
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            entries
                .iter()
                .map(|entry| {
                    (
                        entry.id.clone(),
                        Arc::clone(&entry.subscriber),
                        Arc::clone(&entry.delivery),
                    )
                })
                .collect()
        };
        for (id, subscriber, delivery) in targets {
            subscriber.on_batch_published(batch);
            let should_spawn = {
                let mut state = delivery
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.queue.push_back(batch.clone());
                if state.running {
                    false
                } else {
                    state.running = true;
                    true
                }
            };
            if should_spawn {
                let host = Arc::clone(host);
                host.spawn_blocking(Box::new(move || {
                    delivery_worker(id, subscriber, delivery);
                }));
            }
        }
    }
}

fn delivery_worker(
    id: SubscriptionId,
    subscriber: Arc<dyn ThreadSubscriber>,
    delivery: Arc<Mutex<DeliveryState>>,
) {
    loop {
        let batch = {
            let mut state = delivery
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match state.queue.pop_front() {
                Some(batch) => batch,
                None => {
                    state.running = false;
                    return;
                }
            }
        };
        let event = ThreadEventDelivery {
            subscription_id: id.clone(),
            batch,
        };
        subscriber.on_delivery(&event);
    }
}

impl std::fmt::Debug for SubscriptionRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubscriptionRegistry")
            .field("subscribers", &self.subscriber_count())
            .finish()
    }
}
