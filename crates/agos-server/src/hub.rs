//! EventHub: volatile per-connection subscriptions with slow-subscriber isolation.
//!
//! Spec: docs/architecture/protocol.md (INV-PROTO-1, INV-PROTO-3, INV-PROTO-4)

use agos_domain::{
    EventEnvelope, EventKind, SubscriptionId, ThreadEventBatch, ThreadEventDelivery, ThreadId,
    ThreadSubscriber,
};
use agos_protocol::RpcResponse;
use std::collections::BTreeMap;
use std::sync::mpsc::{SyncSender, TrySendError};
use std::sync::{Arc, Mutex, PoisonError};

/// Per-connection outbound item encoded/written by the connection writer thread.
pub enum Outbound {
    /// One subscription's event batch in publication order.
    Events {
        /// Subscription receiving the events.
        subscription_id: SubscriptionId,
        /// Thread that published the events.
        thread_id: ThreadId,
        /// Raw domain events.
        events: Vec<EventEnvelope>,
    },
    /// JSON-RPC response for a client request.
    Response(RpcResponse),
}

type Closer = Arc<dyn Fn() + Send + Sync>;

struct SubscriptionEntry {
    thread_id: ThreadId,
    subscription_id: SubscriptionId,
    sender: SyncSender<Outbound>,
    closer: Closer,
}

#[derive(Default)]
struct HubState {
    by_connection: BTreeMap<(u64, ThreadId), SubscriptionEntry>,
}

/// Hub owning connection subscription routing; locks never span encoding or IO.
pub struct EventHub {
    state: Mutex<HubState>,
}

impl Default for EventHub {
    fn default() -> Self {
        Self::new()
    }
}

impl EventHub {
    /// Construct an empty hub.
    pub fn new() -> Self {
        Self {
            state: Mutex::new(HubState::default()),
        }
    }

    /// Register one subscription for a connection/thread pair.
    pub fn register(
        &self,
        connection_id: u64,
        thread_id: ThreadId,
        subscription_id: SubscriptionId,
        sender: SyncSender<Outbound>,
        closer: Closer,
    ) -> bool {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (connection_id, thread_id.clone());
        if state.by_connection.contains_key(&key) {
            return false;
        }
        state.by_connection.insert(
            key,
            SubscriptionEntry {
                thread_id,
                subscription_id,
                sender,
                closer,
            },
        );
        true
    }

    /// Remove one connection/thread subscription and return its subscription id.
    pub fn remove_subscription(
        &self,
        connection_id: u64,
        thread_id: &ThreadId,
    ) -> Option<SubscriptionId> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .by_connection
            .remove(&(connection_id, thread_id.clone()))
            .map(|entry| entry.subscription_id)
    }

    /// Remove all subscriptions for one connection; returns `(thread_id, subscription_id)`.
    pub fn remove_connection(&self, connection_id: u64) -> Vec<(ThreadId, SubscriptionId)> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let keys: Vec<(u64, ThreadId)> = state
            .by_connection
            .keys()
            .filter(|(conn, _)| *conn == connection_id)
            .cloned()
            .collect();
        let mut removed = Vec::new();
        for key in keys {
            if let Some(entry) = state.by_connection.remove(&key) {
                removed.push((entry.thread_id, entry.subscription_id));
            }
        }
        removed
    }

    /// Publish one thread batch to the matching connection subscription.
    ///
    /// Called synchronously from the thread publish point; only does a
    /// non-blocking bounded enqueue. Slow/dead subscribers are disconnected
    /// without holding the hub lock across encoding or socket IO.
    fn publish_batch(&self, connection_id: u64, thread_id: &ThreadId, batch: &ThreadEventBatch) {
        let target = {
            let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let key = (connection_id, thread_id.clone());
            let Some(entry) = state.by_connection.get(&key) else {
                return;
            };
            let subscription_id = entry.subscription_id.clone();
            let sender = entry.sender.clone();
            let closer = Arc::clone(&entry.closer);
            (key, subscription_id, sender, closer)
        };
        let (key, subscription_id, sender, closer) = target;
        let events: Vec<EventEnvelope> = batch
            .events
            .iter()
            .filter(|event| {
                !matches!(
                    event.kind,
                    EventKind::ThreadHookExecuted | EventKind::ThreadCoreStateUpdated
                )
            })
            .cloned()
            .collect();
        if events.is_empty() {
            return;
        }
        let message = Outbound::Events {
            subscription_id,
            thread_id: thread_id.clone(),
            events,
        };
        let failed = match sender.try_send(message) {
            Ok(()) => false,
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => true,
        };
        let _ = key;
        if failed {
            closer();
        }
    }

    /// Whether a connection currently has a subscription to `thread_id`.
    pub fn has_subscription(&self, connection_id: u64, thread_id: &ThreadId) -> bool {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .by_connection
            .contains_key(&(connection_id, thread_id.clone()))
    }
}

/// Per-subscription subscriber adapter attached to a kernel thread stream.
pub struct HubSubscriber {
    hub: Arc<EventHub>,
    connection_id: u64,
    thread_id: ThreadId,
}

impl HubSubscriber {
    /// Construct a subscriber routing batches into `hub`.
    pub fn new(hub: Arc<EventHub>, connection_id: u64, thread_id: ThreadId) -> Self {
        Self {
            hub,
            connection_id,
            thread_id,
        }
    }
}

impl ThreadSubscriber for HubSubscriber {
    fn on_batch_published(&self, batch: &ThreadEventBatch) {
        self.hub
            .publish_batch(self.connection_id, &self.thread_id, batch);
    }

    fn on_delivery(&self, delivery: &ThreadEventDelivery) {
        let _ = delivery;
    }
}
