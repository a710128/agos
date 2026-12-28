//! Kernel error types.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md

use agos_storage::StorageError;
use std::fmt;

/// Errors returned by kernel operations.
#[derive(Debug)]
pub enum KernelError {
    /// An error from the storage subsystem.
    Storage(StorageError),
    /// A referenced domain entity does not exist.
    NotFound {
        /// Entity kind such as `bot` or `thread`.
        entity: &'static str,
        /// Missing entity identifier.
        id: String,
    },
    /// A message or request violates M1 domain constraints.
    InvalidInput(String),
}

impl fmt::Display for KernelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(error) => write!(f, "storage error: {error}"),
            Self::NotFound { entity, id } => write!(f, "{entity} not found: {id}"),
            Self::InvalidInput(detail) => write!(f, "invalid kernel input: {detail}"),
        }
    }
}

impl std::error::Error for KernelError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
            _ => None,
        }
    }
}

impl From<StorageError> for KernelError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::NotFound { entity, id } => Self::NotFound { entity, id },
            other => Self::Storage(other),
        }
    }
}
