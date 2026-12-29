//! Event log, derived views, recovery, and checkpoints backed by SQLite WAL.
//!
//! Spec: docs/architecture/persistence.md
//!
//! This crate owns the embedded SQLite engine, schema migrations, the append-only
//! global event log, and all rebuildable projections. It does not depend on the
//! protocol, server, or model driver layer.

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
pub use store::{Storage, render_error_context};
pub use subscriber::StorageSubscriber;
pub use view::{
    BackgroundJobQuery, BackgroundJobRecord, BackgroundJobStartWithCompletionOutcome,
    BackgroundJobStartWithCompletionRequest, BackgroundThreadOutcome, BotDeleteOutcome,
    CompleteToolCall, ConsumeWaitResultRequest, FailToolCall, ForkThreadOutcome, ForkThreadRequest,
    IdempotencyCheck, InboxCancelReason, InboxDeliveryOutcome, InboxEnqueueOutcome, InboxEntry,
    InterruptOutcome, JobCompletionOutcome, JobCompletionRequest, JobCompletionWithOriginRequest,
    JobStartRecord, LifecycleOutcome, MessageProjection, ModelFailedError, ModelFailedRecord,
    ModelRequestEntry, ModelRequestRecord, ModelResponseCommit, ModelResponseEntry,
    ModelResponseOutcome, ModelTraceEntry, OriginToolCompletion, RebuildReport, RecoveryCheckpoint,
    RecoveryTerminalError, RecoveryTurn, ResolveWaitTimeoutRequest, RestartRecoveryReport,
    RestartRecoveryRequest, ResumeExhaustedReport, ResumeReport, StartToolCallRequest,
    StepCheckpoint, StepCheckpointInput, StoragePragmas, ThreadRecoverySnapshot, ToolCallOutcome,
    ToolCallRecord, ToolCallStartSpec, ToolCompletionStatus, WaitConsumeOutcome, WaitTargetError,
    WaitTimeoutOutcome, WaitToolCompletion,
};
