//! Snapshot reconciliation helper skipping shared-prefix messages without events.
//!
//! Spec: docs/architecture/protocol.md (INV-PROTO-2)

use agos_domain::{EventEnvelope, EventPayload, Message, MessageId};
use agos_protocol::{ThreadEventNotification, ThreadGetResult};
use std::collections::BTreeSet;

/// Result of reconciling a `thread.get` snapshot with buffered subscription events.
#[derive(Debug, Clone, PartialEq)]
pub struct ReconcileResult {
    /// Snapshot messages followed by buffered event messages not already present.
    pub messages: Vec<Message>,
    /// Messages appended from buffered events.
    pub appended: usize,
    /// Event messages already present in the snapshot baseline.
    pub already_present: usize,
    /// Snapshot messages with no corresponding subscription event (for example
    /// shared fork-prefix messages); skipped by reconciliation.
    pub skipped_without_event: usize,
}

/// Extract canonical messages carried by durable subscription event payloads.
pub fn event_messages(event: &EventEnvelope) -> Vec<Message> {
    match &event.payload {
        EventPayload::MessageAppended(message) => vec![message.clone()],
        EventPayload::InboxDelivered(payload) => vec![payload.message.clone()],
        _ => Vec::new(),
    }
}

/// Reconcile an authoritative snapshot with events buffered since subscribe.
///
/// Shared-prefix messages have no subscription event and are counted in
/// `skipped_without_event` instead of being treated as missing; buffered event
/// messages missing from the snapshot are appended in event order.
pub fn reconcile_snapshot(
    snapshot: &ThreadGetResult,
    buffered: &[ThreadEventNotification],
) -> ReconcileResult {
    let mut event_messages: Vec<Message> = Vec::new();
    let mut seen_event_ids: BTreeSet<MessageId> = BTreeSet::new();
    for notification in buffered {
        let Ok(event) = serde_json::from_value::<EventEnvelope>(notification.event.clone()) else {
            continue;
        };
        for message in event_messages_for(&event) {
            if seen_event_ids.insert(message.id.clone()) {
                event_messages.push(message);
            }
        }
    }
    let snapshot_ids: BTreeSet<MessageId> = snapshot
        .messages
        .iter()
        .map(|message| message.id.clone())
        .collect();
    let mut skipped_without_event = 0usize;
    let mut already_present = 0usize;
    for message in &snapshot.messages {
        if seen_event_ids.contains(&message.id) {
            already_present += 1;
        } else {
            skipped_without_event += 1;
        }
    }
    let mut messages = snapshot.messages.clone();
    let mut appended = 0usize;
    for message in event_messages {
        if snapshot_ids.contains(&message.id) {
            continue;
        }
        messages.push(message);
        appended += 1;
    }
    ReconcileResult {
        messages,
        appended,
        already_present,
        skipped_without_event,
    }
}

fn event_messages_for(event: &EventEnvelope) -> Vec<Message> {
    event_messages(event)
}
