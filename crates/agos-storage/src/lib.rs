//! Event log, derived views, queries, rebuild, and recovery snapshots backed by SQLite WAL.
//!
//! Spec: docs/architecture/persistence.md
//!
//! This crate owns the embedded SQLite engine, schema migrations, the append-only
//! global event log, derived projection validation/application, read queries, and
//! rebuildable views. It does not depend on the protocol, server, thread, or model
//! driver layer, and it does not make business decisions.

#![forbid(unsafe_code)]

pub mod error;
pub mod event;
mod migrations;
mod payload;
mod projection;
pub mod store;
pub mod subscriber;
pub mod view;

pub use error::StorageError;
pub use event::{EventQuery, NewEvent, StoredEvent};
pub use migrations::CURRENT_SCHEMA_VERSION;
pub use store::Storage;
pub use subscriber::StorageSubscriber;
pub use view::{
    BackgroundJobQuery, BackgroundJobRecord, IdempotencyCheck, InboxEntry, MessageProjection,
    ModelRequestEntry, ModelResponseEntry, ModelTraceEntry, RebuildReport, RecoveryCheckpoint,
    RecoveryTerminalError, RecoveryTurn, StepCheckpoint, StoragePragmas, ThreadRecoverySnapshot,
    ToolCallRecord,
};
