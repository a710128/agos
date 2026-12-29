//! Storage error types.
//!
//! Spec: docs/architecture/persistence.md

use std::fmt;

/// Errors returned by the Agos storage layer.
#[derive(Debug)]
pub enum StorageError {
    /// An error from the embedded SQLite engine.
    Sqlite(rusqlite::Error),
    /// A JSON serialization or deserialization error.
    Json(serde_json::Error),
    /// An event payload, kind, or invariant validation failed.
    InvalidEvent(String),
    /// A referenced entity does not exist.
    NotFound {
        /// Entity kind such as `bot` or `thread`.
        entity: &'static str,
        /// Missing entity identifier.
        id: String,
    },
    /// A conflicting state change such as a duplicate identifier or dedup key.
    Conflict(String),
    /// An invalid query argument (for example a sequence number out of range).
    InvalidArgument(String),
    /// The database uses a schema version newer than this crate supports.
    UnsupportedSchemaVersion {
        /// Schema version found in the database.
        found: u32,
        /// Highest schema version supported by this build.
        supported: u32,
    },
    /// The database uses an incompatible old M1 schema and must be recreated.
    LegacySchema {
        /// Schema version found in the database.
        found: u32,
    },
    /// The database schema version is malformed.
    InvalidSchemaVersion(i64),
    /// The database schema version is inconsistent with its migration metadata.
    InconsistentSchema(String),
    /// Timestamp in milliseconds does not fit in a signed 64-bit SQLite integer.
    TimestampOutOfRange(u64),
    /// The connection mutex was poisoned by a previous panic.
    LockPoisoned,
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(error) => write!(f, "sqlite error: {error}"),
            Self::Json(error) => write!(f, "json error: {error}"),
            Self::InvalidEvent(detail) => write!(f, "invalid event: {detail}"),
            Self::NotFound { entity, id } => write!(f, "{entity} not found: {id}"),
            Self::Conflict(detail) => write!(f, "conflict: {detail}"),
            Self::InvalidArgument(detail) => write!(f, "invalid argument: {detail}"),
            Self::UnsupportedSchemaVersion { found, supported } => write!(
                f,
                "database schema version {found} is newer than supported version {supported}"
            ),
            Self::LegacySchema { found } => write!(
                f,
                "incompatible old-version database (schema version {found}); create a new data directory and restart"
            ),
            Self::InvalidSchemaVersion(found) => {
                write!(f, "database schema version {found} is invalid")
            }
            Self::InconsistentSchema(detail) => {
                write!(f, "inconsistent database schema: {detail}")
            }
            Self::TimestampOutOfRange(millis) => {
                write!(f, "timestamp {millis} does not fit in a SQLite integer")
            }
            Self::LockPoisoned => f.write_str("storage connection mutex was poisoned"),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlite(error) => Some(error),
            Self::Json(error) => Some(error),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for StorageError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

impl From<serde_json::Error> for StorageError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}
