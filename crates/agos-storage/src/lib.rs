//! SQLite event log, history graph, projections, recovery, and FIFO writer.
//!
//! Spec: docs/architecture/persistence.md

#![forbid(unsafe_code)]

mod adapters;
mod codec;
mod error;
mod graph;
mod json;
mod ledger;
mod projection;
mod projection_events;
mod query;
mod schema;
mod store;
mod view;

pub use adapters::{IdempotencyWrite, StoredIdempotencyRecord, StoredLedgerRow};
pub use error::{Diagnostic, DiagnosticKind, DiagnosticsSnapshot, StorageError};
pub use schema::{CURRENT_SCHEMA_VERSION, schema_version};
pub use store::{Storage, StorageEnqueueHandle, StorageHandle};
pub use view::{
    BackgroundJobQuery, BackgroundJobRecord, BotRecord, BotStatus, DEFAULT_QUEUE_CAPACITY,
    EnqueueOutcome, ForkRecord, HistoryGraph, JobWaitConsumedRecord, MessageProjection,
    NotificationState, RebuildReport, RecoveryCheckpoint, RecoveryTerminalError, RecoveryTurn,
    StepOutcome, StorageCounts, StorageOptions, ThreadRecord, ThreadRecoverySnapshot, ThreadStatus,
    ToolCallQuery, ToolCallRecord, ToolCallStatus, WriteOutcome,
};
