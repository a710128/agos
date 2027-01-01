//! Storage error and diagnostics types.
//!
//! Spec: docs/architecture/persistence.md

use agos_domain::{BatchError, BotId, ThreadId};
use std::collections::BTreeSet;
use std::fmt;

/// Error returned by storage operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    /// SQLite operation failed.
    Sqlite(String),
    /// JSON payload encoding or decoding failed.
    Json(String),
    /// Domain batch validation failed.
    Batch(BatchError),
    /// The database schema version does not match this v0 binary.
    ///
    /// Old development data directories are rejected explicitly; storage never
    /// migrates or silently reinterprets old schemas.
    UnsupportedSchema {
        /// Raw schema version found in the database, if any (including unparseable text).
        found: Option<String>,
        /// Schema version expected by this binary.
        expected: u32,
    },
    /// A pure volatile batch must never be persisted.
    VolatileBatchNotPersisted,
    /// Event validation failed; the batch was rolled back.
    InvalidEvent(String),
    /// Fork initialization validation failed; the batch was rolled back.
    ForkValidation(String),
    /// Projection uniqueness or state conflict; the batch was rolled back.
    Conflict(String),
    /// Requested entity does not exist.
    NotFound {
        /// Entity kind such as `thread` or `bot`.
        entity: &'static str,
        /// Entity identifier.
        id: String,
    },
    /// Shared history graph is missing a segment, contains a cycle, or violates
    /// ownership invariants. Queries and recovery fail closed with this error.
    CorruptHistory {
        /// Thread under inspection, when known.
        thread_id: Option<String>,
        /// Segment under inspection, when known.
        segment_id: Option<String>,
        /// Concrete corruption reason.
        reason: String,
    },
    /// Storage writer queue is closed or shutdown completed.
    Closed,
    /// Background writer is paused, so a flush barrier would block indefinitely.
    WriterPaused,
    /// Internal connection mutex was poisoned.
    LockPoisoned,
    /// Injected deterministic fault (test support only).
    InjectedFault(String),
}

impl StorageError {
    /// Construct a [`StorageError::CorruptHistory`] with optional context.
    pub fn corrupt(
        thread_id: Option<&ThreadId>,
        segment_id: Option<&str>,
        reason: impl Into<String>,
    ) -> Self {
        Self::CorruptHistory {
            thread_id: thread_id.map(ToString::to_string),
            segment_id: segment_id.map(ToOwned::to_owned),
            reason: reason.into(),
        }
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(message) => write!(f, "sqlite error: {message}"),
            Self::Json(message) => write!(f, "storage json error: {message}"),
            Self::Batch(error) => write!(f, "invalid event batch: {error}"),
            Self::UnsupportedSchema { found, expected } => write!(
                f,
                "unsupported storage schema version {:?} (expected {expected}); refusing to open old development data; create a new data directory",
                found
            ),
            Self::VolatileBatchNotPersisted => {
                f.write_str("pure volatile batch must not be persisted to storage")
            }
            Self::InvalidEvent(message) => write!(f, "invalid event: {message}"),
            Self::ForkValidation(message) => write!(f, "fork validation failed: {message}"),
            Self::Conflict(message) => write!(f, "projection conflict: {message}"),
            Self::NotFound { entity, id } => write!(f, "{entity} {id} not found"),
            Self::CorruptHistory {
                thread_id,
                segment_id,
                reason,
            } => write!(
                f,
                "corrupt history graph (thread={}, segment={}): {reason}",
                thread_id.as_deref().unwrap_or("-"),
                segment_id.as_deref().unwrap_or("-")
            ),
            Self::Closed => f.write_str("storage writer is closed"),
            Self::WriterPaused => {
                f.write_str("storage writer is paused; flush barrier cannot complete")
            }
            Self::LockPoisoned => f.write_str("storage lock poisoned"),
            Self::InjectedFault(message) => write!(f, "injected storage fault: {message}"),
        }
    }
}

impl std::error::Error for StorageError {}

impl From<rusqlite::Error> for StorageError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error.to_string())
    }
}

impl From<BatchError> for StorageError {
    fn from(error: BatchError) -> Self {
        Self::Batch(error)
    }
}

/// Reason a diagnostic was recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticKind {
    /// Writer failed to persist a batch; the owning thread/bot degraded.
    WriteFailed,
    /// Bounded queue was full; the whole batch was dropped and owner degraded.
    QueueFull,
    /// A batch arrived for an already degraded thread/bot and was dropped.
    DegradedDrop,
}

/// One storage diagnostic record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    /// Monotonic in-process diagnostic sequence number.
    pub sequence: u64,
    /// Associated Thread, when the batch was a thread batch.
    pub thread_id: Option<ThreadId>,
    /// Associated Bot, when known.
    pub bot_id: Option<BotId>,
    /// Diagnostic category.
    pub kind: DiagnosticKind,
    /// Human-readable reason/error.
    pub message: String,
}

/// Snapshot of writer and fail-stop diagnostics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiagnosticsSnapshot {
    /// Threads whose persistence entered fail-stop degraded mode.
    pub degraded_threads: BTreeSet<ThreadId>,
    /// Bots whose bot-event stream entered fail-stop degraded mode.
    pub degraded_bots: BTreeSet<BotId>,
    /// Number of batches that failed validation or SQLite write.
    pub failed_batches: u64,
    /// Number of batches dropped because the queue was full or owner degraded.
    pub dropped_batches: u64,
    /// Batches currently waiting in the bounded FIFO queue.
    pub queued_batches: usize,
    /// Configured bounded queue capacity.
    pub queue_capacity: usize,
    /// Batches fully processed (persisted, failed, or dropped at writer).
    pub processed_batches: u64,
    /// Most recent failure diagnostic.
    pub last_error: Option<Diagnostic>,
    /// Recent diagnostics in chronological order (bounded).
    pub recent: Vec<Diagnostic>,
}
