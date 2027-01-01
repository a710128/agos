//! Error types for the `agos-bot::memory` file memory module.
//!
//! Spec: docs/architecture/memory-store.md
//!
//! Error messages are intentionally sanitized: they never include real disk
//! paths, only logical references, identifiers, and operation kinds.

use std::fmt;

/// Result alias for memory operations.
pub type MemoryResult<T> = Result<T, MemoryError>;

/// Error returned by the file memory module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemoryError {
    /// Cross-Bot access to a memory namespace was rejected (INV-MEM-1).
    CrossBotAccess,
    /// The Bot is not active; deleted Bots reject every memory entry point.
    BotInactive,
    /// Invalid `[memory]` configuration value.
    InvalidConfig(String),
    /// Logical path is outside the memory file whitelist or unsafe.
    InvalidPath(String),
    /// Entry schema or required field validation failed.
    InvalidEntry(String),
    /// Journal record schema or required field validation failed.
    InvalidJournal(String),
    /// Requested memory entry does not exist.
    EntryNotFound(String),
    /// An entry with this identifier already exists.
    EntryAlreadyExists(String),
    /// A protected (`origin=user`/`pinned`/`user`) entry cannot be changed or
    /// deleted by an automatic flow (INV-MEM-8).
    ProtectedEntry(String),
    /// An update attempted to drop existing provenance/confirmation evidence.
    ProvenanceLoss(String),
    /// Content or structure exceeds the configured or hard size limits.
    TooLarge(String),
    /// Content is not valid UTF-8 text.
    InvalidUtf8,
    /// Content contains binary/control bytes that are not allowed in memory
    /// text files (INV-MEM-4).
    BinaryContent,
    /// The logical file is append-only or read-only for this operation.
    ReadOnly(&'static str),
    /// A multi-file staged write failed validation.
    StagedWrite(String),
    /// Duplicate entry ID detected.
    DuplicateEntryId(String),
    /// A transient operation could not complete and may be retried.
    Unavailable(&'static str),
    /// Filesystem operation failed (sanitized, no real path).
    Io {
        /// Logical operation label such as `write`, `rename`, or `read`.
        operation: &'static str,
        /// Portable I/O error kind.
        kind: std::io::ErrorKind,
    },
}

impl MemoryError {
    /// Construct a sanitized I/O error.
    pub(crate) fn io(operation: &'static str, error: &std::io::Error) -> Self {
        Self::Io {
            operation,
            kind: error.kind(),
        }
    }

    /// Stable machine-readable error code for tool error results.
    pub fn code(&self) -> &'static str {
        match self {
            Self::CrossBotAccess => "memory_access_denied",
            Self::BotInactive => "memory_bot_inactive",
            Self::InvalidConfig(_) => "memory_invalid_config",
            Self::InvalidPath(_) => "memory_invalid_path",
            Self::InvalidEntry(_) => "memory_invalid_entry",
            Self::InvalidJournal(_) => "memory_invalid_journal",
            Self::EntryNotFound(_) => "memory_entry_not_found",
            Self::EntryAlreadyExists(_) => "memory_entry_exists",
            Self::ProtectedEntry(_) => "memory_protected_entry",
            Self::ProvenanceLoss(_) => "memory_provenance_loss",
            Self::TooLarge(_) => "memory_too_large",
            Self::InvalidUtf8 | Self::BinaryContent => "memory_invalid_text",
            Self::ReadOnly(_) => "memory_read_only",
            Self::StagedWrite(_) => "memory_staged_write_failed",
            Self::DuplicateEntryId(_) => "memory_duplicate_entry_id",
            Self::Unavailable(_) => "memory_unavailable",
            Self::Io { .. } => "memory_io_error",
        }
    }
}

impl fmt::Display for MemoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CrossBotAccess => f.write_str("memory namespace access denied for caller"),
            Self::BotInactive => f.write_str("memory namespace is unavailable for inactive bot"),
            Self::InvalidConfig(detail) => write!(f, "invalid memory config: {detail}"),
            Self::InvalidPath(detail) => write!(f, "invalid memory logical path: {detail}"),
            Self::InvalidEntry(detail) => write!(f, "invalid memory entry: {detail}"),
            Self::InvalidJournal(detail) => write!(f, "invalid journal record: {detail}"),
            Self::EntryNotFound(id) => write!(f, "memory entry not found: {id}"),
            Self::EntryAlreadyExists(id) => write!(f, "memory entry already exists: {id}"),
            Self::ProtectedEntry(detail) => {
                write!(
                    f,
                    "protected memory entry refuses automatic mutation: {detail}"
                )
            }
            Self::ProvenanceLoss(detail) => {
                write!(f, "memory update would drop provenance: {detail}")
            }
            Self::TooLarge(detail) => write!(f, "memory content too large: {detail}"),
            Self::InvalidUtf8 => f.write_str("memory files must be valid UTF-8 text"),
            Self::BinaryContent => f.write_str("binary content is not allowed in memory files"),
            Self::ReadOnly(detail) => {
                write!(f, "memory file is read-only for this operation: {detail}")
            }
            Self::StagedWrite(detail) => write!(f, "staged memory write rejected: {detail}"),
            Self::DuplicateEntryId(id) => write!(f, "duplicate memory entry id: {id}"),
            Self::Unavailable(detail) => write!(f, "memory temporarily unavailable: {detail}"),
            Self::Io { operation, kind } => write!(f, "memory {operation} failed: {kind:?}"),
        }
    }
}

impl std::error::Error for MemoryError {}
