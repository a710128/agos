//! Thread event hub: direct domain subscription wiring and volatile live dispatch.
//!
//! Spec: docs/architecture/protocol.md, docs/architecture/persistence.md

use crate::config::LogLevel;
use crate::errors::{internal_error, not_found};
use crate::logging::Logger;
use crate::outbound::{WriterMessage, WriterSender};
use agos_domain::{SubscriptionId, ThreadEventDelivery, ThreadId, ThreadSubscriber};
use agos_kernel::Kernel;
use agos_protocol::{
    CodecError, JsonRpcResponse, RequestId, RpcError, ThreadEventDto, ThreadEventParams,
    ThreadSubscribeResult, encode_line,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

struct SubscriptionEntry {
    thread_id: ThreadId,
    connection_id: u64,
    sender: WriterSender,
    kernel: Weak<Kernel>,
}

#[derive(Default)]
struct HubState {
    subscriptions: HashMap<String, SubscriptionEntry>,
}

/// Error returned by subscription registration.
#[derive(Debug)]
pub enum SubscribeError {
    /// Reply with this JSON-RPC error on the same connection.
    Rpc(RpcError),
    /// The connection was closed while handling the subscription.
    Closed,
}

/// Shared event hub coordinating atomic volatile subscription registration with
/// direct domain `ThreadSubscriber` delivery.
pub struct EventHub {
    state: Arc<Mutex<HubState>>,
    logger: Logger,
}

impl Default for EventHub {
    fn default() -> Self {
        Self::new()
    }
}

impl EventHub {
    /// Construct an empty event hub with production defaults.
    pub fn new() -> Self {
        Self::with_logger(Logger::new(LogLevel::Info))
    }

    /// Construct an empty event hub with an injected logger.
    pub fn with_logger(logger: Logger) -> Self {
        Self {
            state: Arc::new(Mutex::new(HubState::default())),
            logger,
        }
    }

    /// Register a volatile Thread subscription:
    /// attach the hub subscriber directly to the Thread's domain event stream,
    /// queue the subscribe success response first, then activate live delivery.
    #[allow(clippy::too_many_arguments)]
    pub fn subscribe(
        &self,
        kernel: &Arc<Kernel>,
        connection_id: u64,
        sender: WriterSender,
        request_id: RequestId,
        thread_id: ThreadId,
    ) -> Result<(), SubscribeError> {
        let mut state = lock_state(&self.state);
        let subscriber = Arc::new(HubSubscriber {
            state: Arc::clone(&self.state),
            slot: Arc::new(Mutex::new(None)),
            logger: self.logger,
            connection_id,
        });
        let handle = kernel
            .subscribe_thread(
                &thread_id,
                agos_domain::SubscribeOptions {
                    queue_capacity: Some(1024),
                },
                subscriber.clone(),
            )
            .map_err(|error| {
                SubscribeError::Rpc(internal_error(format!(
                    "failed to subscribe thread {thread_id}: {error}"
                )))
            })?
            .ok_or_else(|| {
                SubscribeError::Rpc(not_found(
                    "thread_not_found",
                    format!("thread not found: {thread_id}"),
                ))
            })?;
        let subscription_id = handle.id().to_string();
        let result = ThreadSubscribeResult {
            subscription_id: subscription_id.clone(),
            thread_id: thread_id.to_string(),
        };
        let response = JsonRpcResponse::success_typed(request_id, &result).map_err(|error| {
            let _ = kernel.unsubscribe_thread(&thread_id, handle.id());
            SubscribeError::Rpc(internal_error(format!(
                "failed to encode subscribe result: {error}"
            )))
        })?;
        let response_line = encode_line(&response).map_err(|error| {
            let _ = kernel.unsubscribe_thread(&thread_id, handle.id());
            SubscribeError::Rpc(match &error {
                CodecError::LineTooLong { .. } => {
                    internal_error("response exceeds 1 MiB line limit")
                }
                _ => internal_error(format!("failed to encode response: {error}")),
            })
        })?;
        // Response is queued on the same writer before activation so the
        // registration response always precedes that subscription's events.
        // The hub state lock is held only for this bounded single-response
        // encode/send critical section (the writer channel send is non-blocking).
        if sender.send(WriterMessage::Line(response_line)).is_err() {
            let _ = kernel.unsubscribe_thread(&thread_id, handle.id());
            return Err(SubscribeError::Closed);
        }
        *subscriber
            .slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(subscription_id.clone());
        state.subscriptions.insert(
            subscription_id,
            SubscriptionEntry {
                thread_id,
                connection_id,
                sender,
                kernel: Arc::downgrade(kernel),
            },
        );
        Ok(())
    }

    /// Cancel a subscription only when it belongs to `connection_id`.
    pub fn unsubscribe(&self, connection_id: u64, subscription_id: &str) -> bool {
        let removed = {
            let mut state = lock_state(&self.state);
            match state.subscriptions.get(subscription_id) {
                Some(entry) if entry.connection_id == connection_id => {
                    state.subscriptions.remove(subscription_id)
                }
                _ => None,
            }
        };
        let Some(entry) = removed else {
            return false;
        };
        if let (Ok(id), Some(kernel)) = (
            SubscriptionId::parse(subscription_id),
            entry.kernel.upgrade(),
        ) {
            let _ = kernel.unsubscribe_thread(&entry.thread_id, &id);
        }
        true
    }

    /// Remove all subscriptions owned by a disconnected connection.
    pub fn cleanup_connection(&self, connection_id: u64) {
        let removed = self.take_connection_subscriptions(connection_id);
        unsubscribe_entries(removed);
    }

    fn take_connection_subscriptions(
        &self,
        connection_id: u64,
    ) -> Vec<(String, SubscriptionEntry)> {
        let mut state = lock_state(&self.state);
        let ids: Vec<String> = state
            .subscriptions
            .iter()
            .filter(|(_, entry)| entry.connection_id == connection_id)
            .map(|(id, _)| id.clone())
            .collect();
        ids.into_iter()
            .filter_map(|id| state.subscriptions.remove(&id).map(|entry| (id, entry)))
            .collect()
    }

    /// Number of currently active subscriptions across all connections.
    pub fn active_subscription_count(&self) -> usize {
        lock_state(&self.state).subscriptions.len()
    }
}

fn unsubscribe_entries(entries: Vec<(String, SubscriptionEntry)>) {
    for (subscription_id, entry) in entries {
        if let (Ok(id), Some(kernel)) = (
            SubscriptionId::parse(&subscription_id),
            entry.kernel.upgrade(),
        ) {
            let _ = kernel.unsubscribe_thread(&entry.thread_id, &id);
        }
    }
}

struct HubSubscriber {
    state: Arc<Mutex<HubState>>,
    slot: Arc<Mutex<Option<String>>>,
    logger: Logger,
    connection_id: u64,
}

impl ThreadSubscriber for HubSubscriber {
    fn on_delivery(&self, delivery: &ThreadEventDelivery) {
        // Snapshot the target under the hub state lock only, then encode/send
        // outside the lock. Volatile delivery stays single-flight per Thread
        // subscription, so ordering is preserved without blocking registration
        // or cleanup on writer/codec work.
        let target = {
            let state = lock_state(&self.state);
            let subscription_id = self
                .slot
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let Some(subscription_id) = subscription_id else {
                return;
            };
            let Some(entry) = state.subscriptions.get(&subscription_id) else {
                return;
            };
            (
                subscription_id,
                entry.thread_id.clone(),
                entry.sender.clone(),
            )
        };
        let (subscription_id, thread_id, sender) = target;
        let mut close_connection = false;
        for envelope in &delivery.batch.events {
            let event = match ThreadEventDto::from_event(envelope.kind, &envelope.payload) {
                Ok(event) => event,
                Err(error) => {
                    self.logger.error(format!(
                        "failed to convert {} for thread {thread_id}: {error}; closing connection {}",
                        envelope.kind, self.connection_id
                    ));
                    close_connection = true;
                    break;
                }
            };
            let params = ThreadEventParams {
                subscription_id: subscription_id.clone(),
                thread_id: thread_id.to_string(),
                event,
            };
            let notification = match params.into_notification() {
                Ok(notification) => notification,
                Err(error) => {
                    self.logger.error(format!(
                        "failed to encode v0.thread.event notification for thread {thread_id} on connection {}: {error}; closing connection",
                        self.connection_id
                    ));
                    close_connection = true;
                    break;
                }
            };
            let line = match encode_line(&notification) {
                Ok(line) => line,
                Err(error) => {
                    let detail = match &error {
                        CodecError::LineTooLong { .. } => format!(
                            "{} notification exceeds 1 MiB line limit for thread {thread_id} on connection {}; closing connection",
                            notification.method, self.connection_id
                        ),
                        _ => format!(
                            "failed to encode {} notification for thread {thread_id} on connection {}: {error}; closing connection",
                            notification.method, self.connection_id
                        ),
                    };
                    self.logger.error(detail);
                    close_connection = true;
                    break;
                }
            };
            if sender.send(WriterMessage::Line(line)).is_err() {
                close_connection = true;
                break;
            }
        }
        if close_connection {
            let _ = sender.send(WriterMessage::Close);
            let removed = {
                let mut state = lock_state(&self.state);
                let ids: Vec<String> = state
                    .subscriptions
                    .iter()
                    .filter(|(_, entry)| entry.connection_id == self.connection_id)
                    .map(|(id, _)| id.clone())
                    .collect();
                ids.into_iter()
                    .filter_map(|id| state.subscriptions.remove(&id).map(|entry| (id, entry)))
                    .collect()
            };
            unsubscribe_entries(removed);
        }
    }

    fn on_disconnected(&self, subscription_id: &SubscriptionId) {
        let id = subscription_id.to_string();
        let removed = {
            let mut state = lock_state(&self.state);
            state.subscriptions.remove(&id)
        };
        if let Some(entry) = removed {
            self.logger.warn(format!(
                "subscription {id} for thread {} on connection {} disconnected (slow/full/panic/shutdown); closing connection",
                entry.thread_id, entry.connection_id
            ));
            let _ = entry.sender.send(WriterMessage::Close);
        }
    }
}

fn lock_state(state: &Mutex<HubState>) -> MutexGuard<'_, HubState> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_domain::{ContentBlock, DeterministicIdGenerator, MessageSource, Provenance};
    use agos_kernel::{KernelConfig, SendMessageRequest, SystemClock};
    use agos_model::{
        FinishReason, ModelDriver, ModelError, ModelEvent, ModelRequest, ModelStream,
    };
    use agos_storage::Storage;
    use serde_json::Value;
    use std::sync::mpsc::{self, Receiver};
    use std::time::Duration;

    fn wait_until(timeout: Duration, what: &str, mut check: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if check() {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    struct GateDriver {
        entered: Mutex<Option<mpsc::Sender<()>>>,
        release: Mutex<Option<Receiver<()>>>,
    }

    impl ModelDriver for GateDriver {
        fn driver_name(&self) -> &str {
            "gate"
        }

        fn stream(&self, _request: ModelRequest) -> Result<Box<dyn ModelStream>, ModelError> {
            if let Some(entered) = self
                .entered
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
                let _ = entered.send(());
            }
            let release = self
                .release
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .ok_or_else(|| ModelError::driver("gate already used"))?;
            Ok(Box::new(GatedStream {
                release: Some(release),
                step: 0,
            }))
        }
    }

    struct GatedStream {
        release: Option<Receiver<()>>,
        step: u8,
    }

    impl ModelStream for GatedStream {
        fn next_event(&mut self) -> Option<ModelEvent> {
            if let Some(release) = self.release.take() {
                let _ = release.recv();
            }
            match self.step {
                0 => {
                    self.step = 1;
                    Some(ModelEvent::TextDelta {
                        delta: "gated".to_owned(),
                    })
                }
                1 => {
                    self.step = 2;
                    Some(ModelEvent::Completed {
                        finish_reason: FinishReason::Stop,
                        usage: None,
                    })
                }
                _ => None,
            }
        }
    }

    fn values_push_message(values: &mut Vec<Value>, message: WriterMessage) {
        match message {
            WriterMessage::Line(line) => {
                let body = line.strip_suffix(b"\n").unwrap_or(&line);
                values.push(serde_json::from_slice(body).expect("queued line JSON"));
            }
            WriterMessage::Close => panic!("unexpected writer Close"),
        }
    }

    #[test]
    fn inv_proto_4_subscribe_is_volatile_raw_live_stream_without_cursor_or_replay() {
        // INV-PROTO-4: subscribe attaches directly to raw Thread events,
        // response has no cursor, no replay_complete is emitted, and live
        // turn/inbox events arrive in subscription push order with response first.
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let driver = Arc::new(GateDriver {
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
        });
        let kernel = Arc::new(Kernel::new(KernelConfig::new(
            Storage::open_in_memory().expect("storage"),
            driver,
            Arc::new(SystemClock),
            Box::new(DeterministicIdGenerator::new(1_700_000_000_000)),
        )));
        let bot = kernel.create_bot(None).expect("bot");
        let thread = kernel.create_thread(bot.id(), None).expect("thread");
        let hub = Arc::new(EventHub::with_logger(Logger::new(LogLevel::Error)));
        let message = MessageSource::Client {
            client_id: "cli".to_owned(),
        };
        let provenance = Provenance::Client {
            client_id: "cli".to_owned(),
        };
        let outcome = kernel
            .send_message(SendMessageRequest::new(
                thread.id().clone(),
                message,
                vec![ContentBlock::text("hello", provenance)],
            ))
            .expect("send message");
        assert!(!outcome.deduplicated);

        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("driver entered");
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let stored = kernel
                .read_events(&agos_storage::EventQuery::default())
                .expect("events");
            if stored
                .iter()
                .any(|event| event.kind == agos_domain::EventKind::ModelRequested)
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "model.requested not persisted"
            );
            std::thread::sleep(Duration::from_millis(5));
        }

        let (tx, rx) = mpsc::channel();
        hub.subscribe(&kernel, 1, tx, RequestId::from("sub"), thread.id().clone())
            .expect("subscribe during in-flight turn");
        assert_eq!(hub.active_subscription_count(), 1);
        release_tx.send(()).expect("release driver");
        let mut messages = Vec::new();
        loop {
            match rx.recv_timeout(Duration::from_secs(2)) {
                Ok(message) => {
                    let is_completed = matches!(
                        &message,
                        WriterMessage::Line(line) if {
                            let body = line.strip_suffix(b"\n").unwrap_or(line);
                            let value: Value = serde_json::from_slice(body).expect("line JSON");
                            value["params"]["event"]["type"] == "turn.completed"
                        }
                    );
                    values_push_message(&mut messages, message);
                    if is_completed {
                        break;
                    }
                }
                Err(error) => {
                    panic!("timed out waiting for hub messages: {error}; got {messages:?}")
                }
            }
        }
        assert_eq!(messages[0]["id"], Value::from("sub"));
        let result = &messages[0]["result"];
        assert!(result.get("subscription_id").is_some());
        assert_eq!(result["thread_id"], Value::from(thread.id().to_string()));
        assert!(result.get("cursor").is_none());
        assert!(messages.len() >= 5, "unexpected messages: {messages:?}");
        assert_eq!(messages[1]["method"], Value::from("v0.thread.event"));
        assert!(messages[1]["params"].get("thread_seq").is_none());
        assert!(messages[1]["params"].get("seq").is_none());
        let event_types: Vec<String> = messages[1..]
            .iter()
            .map(|value| {
                value["params"]["event"]["type"]
                    .as_str()
                    .expect("event type")
                    .to_owned()
            })
            .collect();
        for expected in [
            "turn.block.started",
            "turn.text.delta",
            "model.responded",
            "turn.completed",
        ] {
            assert!(
                event_types.iter().any(|event| event == expected),
                "missing live raw event {expected}: {event_types:?}"
            );
        }
        assert!(messages[1..].iter().all(|value| {
            value["method"] == "v0.thread.event"
                && value["params"].get("thread_seq").is_none()
                && value["params"].get("seq").is_none()
        }));
        let block_started = event_types
            .iter()
            .position(|event| event == "turn.block.started")
            .expect("block started");
        let first_delta = event_types
            .iter()
            .position(|event| event == "turn.text.delta")
            .expect("text delta");
        let completed = event_types
            .iter()
            .position(|event| event == "turn.completed")
            .expect("turn completed");
        assert!(block_started < first_delta);
        assert!(first_delta < completed);

        hub.cleanup_connection(1);
        assert_eq!(hub.active_subscription_count(), 0);
    }

    #[test]
    fn inv_proto_4_hub_delivery_failure_unsubscribes_thread_registry() {
        // INV-PROTO-4, INV-PERSIST-1: when a subscription closes because the
        // connection writer is gone, the hub must also remove the subscription
        // from the Thread SubscriberRegistry (no stale slow/full subscriber).
        let (entered_tx, _entered_rx) = mpsc::channel();
        let (_release_tx, release_rx) = mpsc::channel();
        let driver = Arc::new(GateDriver {
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
        });
        let kernel = Arc::new(Kernel::new(KernelConfig::new(
            Storage::open_in_memory().expect("storage"),
            driver,
            Arc::new(SystemClock),
            Box::new(DeterministicIdGenerator::new(1_700_000_000_000)),
        )));
        let bot = kernel.create_bot(None).expect("bot");
        let thread = kernel.create_thread(bot.id(), None).expect("thread");
        let hub = EventHub::with_logger(Logger::new(LogLevel::Error));
        let (tx, rx) = mpsc::channel();
        hub.subscribe(&kernel, 1, tx, RequestId::from("sub"), thread.id().clone())
            .expect("subscribe");
        let handle = kernel.thread_handle(thread.id()).expect("thread handle");
        // Storage subscriber + this hub subscription.
        assert_eq!(handle.active_subscription_count(), 2);
        drop(rx);
        kernel
            .send_message(
                SendMessageRequest::new(
                    thread.id().clone(),
                    MessageSource::Client {
                        client_id: "cli".to_owned(),
                    },
                    vec![ContentBlock::text(
                        "trigger close",
                        Provenance::Client {
                            client_id: "cli".to_owned(),
                        },
                    )],
                )
                .with_wake(false),
            )
            .expect("send");
        wait_until(
            Duration::from_secs(2),
            "hub cleanup on send failure",
            || hub.active_subscription_count() == 0,
        );
        wait_until(Duration::from_secs(2), "thread subscriber removed", || {
            handle.active_subscription_count() == 1
        });
    }
}
