//! Outbound writer channel message types shared by connections and the hub.
//!
//! Spec: docs/architecture/protocol.md

use std::sync::mpsc::Sender;

/// Message delivered to one connection writer thread in FIFO order.
pub(crate) enum WriterMessage {
    /// One complete NDJSON line including its terminating LF.
    Line(Vec<u8>),
    /// Stop writing, shut down the shared socket, and exit the writer thread.
    Close,
}

/// Channel sender cloned into connection state and active subscriptions.
pub(crate) type WriterSender = Sender<WriterMessage>;
