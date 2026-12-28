//! Thread subscription handles and ordered event streams.
//!
//! Spec: docs/architecture/protocol.md

use crate::client::Client;
use crate::error::ClientError;
use crate::transport::{SubscriberItem, subscription_closed_error};
use agos_protocol::{
    ThreadEventParams, ThreadReplayCompleteParams, ThreadSubscribeResult, ThreadUnsubscribeResult,
};
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Ordered subscription output.
///
/// Replay events, the `v0.thread.replay_complete` control marker, and live
/// events are delivered in the order produced by the server. The control marker
/// is a distinct variant and never appears as a `v0.thread.event` payload.
#[derive(Debug, Clone, PartialEq)]
pub enum SubscriptionEvent {
    /// A `v0.thread.event` notification payload (replayed or live).
    Event(Box<ThreadEventParams>),
    /// A `v0.thread.replay_complete` control notification payload.
    ReplayComplete(ThreadReplayCompleteParams),
}

impl SubscriptionEvent {
    /// Return the business event payload, if this is a `v0.thread.event`.
    pub fn as_event(&self) -> Option<&ThreadEventParams> {
        match self {
            Self::Event(params) => Some(params.as_ref()),
            Self::ReplayComplete(_) => None,
        }
    }

    /// Return the control notification payload, if this is `v0.thread.replay_complete`.
    pub fn as_replay_complete(&self) -> Option<&ThreadReplayCompleteParams> {
        match self {
            Self::ReplayComplete(params) => Some(params),
            Self::Event(_) => None,
        }
    }

    /// Whether this item is the `v0.thread.replay_complete` control marker.
    pub fn is_replay_complete(&self) -> bool {
        matches!(self, Self::ReplayComplete(_))
    }
}

/// Active subscription returned by [`Client::subscribe`].
///
/// Events are queued by the connection read thread, so the caller can keep
/// issuing other requests (including `unsubscribe`) on the same client while
/// consuming this stream.
pub struct Subscription {
    client: Client,
    result: ThreadSubscribeResult,
    receiver: Receiver<SubscriberItem>,
    close_state: Arc<Mutex<Option<ClientError>>>,
}

impl Subscription {
    pub(crate) fn new(
        client: Client,
        result: ThreadSubscribeResult,
        receiver: Receiver<SubscriberItem>,
        close_state: Arc<Mutex<Option<ClientError>>>,
    ) -> Self {
        Self {
            client,
            result,
            receiver,
            close_state,
        }
    }

    /// The full `v0.thread.subscribe` success result.
    pub fn result(&self) -> &ThreadSubscribeResult {
        &self.result
    }

    /// Connection-level `subscription_` identifier.
    pub fn subscription_id(&self) -> &str {
        &self.result.subscription_id
    }

    /// Subscribed Thread identifier.
    pub fn thread_id(&self) -> &str {
        &self.result.thread_id
    }

    /// Global `seq` snapshot cursor captured when the subscription was registered.
    pub fn cursor(&self) -> u64 {
        self.result.cursor
    }

    /// Block until the next event or terminal error arrives.
    pub fn next_event(&self) -> Result<SubscriptionEvent, ClientError> {
        match self.receiver.recv() {
            Ok(item) => self.unwrap_item(item),
            Err(_) => Err(self.closed_error()),
        }
    }

    /// Wait for the next event with a timeout.
    ///
    /// Returns [`ClientError::Timeout`] when the timeout elapses before an
    /// event arrives.
    pub fn next_event_timeout(&self, timeout: Duration) -> Result<SubscriptionEvent, ClientError> {
        match self.receiver.recv_timeout(timeout) {
            Ok(item) => self.unwrap_item(item),
            Err(RecvTimeoutError::Timeout) => Err(ClientError::Timeout {
                method: "subscription.next_event".to_owned(),
                timeout,
            }),
            Err(RecvTimeoutError::Disconnected) => Err(self.closed_error()),
        }
    }

    /// Return the next queued item if one is immediately available.
    pub fn try_next_event(&self) -> Result<Option<SubscriptionEvent>, ClientError> {
        match self.receiver.try_recv() {
            Ok(item) => self.unwrap_item(item).map(Some),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(self.closed_error()),
        }
    }

    /// Cancel this subscription via `v0.thread.unsubscribe`.
    ///
    /// Returns [`ClientError::SubscriptionClosed`] if the subscription was
    /// already closed, or the connection error if the connection is closed.
    pub fn unsubscribe(&self) -> Result<ThreadUnsubscribeResult, ClientError> {
        if let Some(error) = self.closed_error_option() {
            return Err(error);
        }
        self.client.unsubscribe(&self.result.subscription_id)
    }

    fn unwrap_item(&self, item: SubscriberItem) -> Result<SubscriptionEvent, ClientError> {
        match item {
            SubscriberItem::Event(event) => Ok(event),
            SubscriberItem::Closed(error) => Err(error),
        }
    }

    fn closed_error(&self) -> ClientError {
        self.closed_error_option()
            .unwrap_or_else(|| subscription_closed_error(&self.result.subscription_id))
    }

    fn closed_error_option(&self) -> Option<ClientError> {
        self.close_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.client
            .detach_subscription(&self.result.subscription_id);
    }
}
