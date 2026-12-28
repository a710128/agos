//! Event log, derived views, recovery, and checkpoints backed by SQLite WAL.
//!
//! Spec: docs/architecture/persistence.md
//!
//! This crate owns the embedded SQLite engine, schema migrations, the append-only
//! global event log, and all rebuildable projections. It does not depend on the
//! protocol, server, or model driver layers.

#![forbid(unsafe_code)]

pub mod error;
pub mod event;
mod migrations;
mod payload;
pub mod store;
pub mod view;

pub use error::StorageError;
pub use event::{EventEnvelope, EventKind, EventQuery, NewEvent};
pub use migrations::CURRENT_SCHEMA_VERSION;
pub use store::Storage;
pub use view::{
    CommitStepOutcome, EnqueueOutcome, InboxEntry, ModelFailedError, ModelFailedRecord,
    ModelRequestEntry, ModelRequestRecord, ModelResponseEntry, ModelTraceEntry, RebuildReport,
    StepCheckpoint, StepCommit, StoragePragmas,
};
