//! Kernel error type shared by two-phase construction, facade, and ports.
//!
//! Spec: docs/architecture/kernel.md

use agos_bot::DirectoryError;
use agos_plugin::PluginError;
use agos_storage::StorageError;
use agos_thread::{ExtError, ForkError, HostError as ThreadHostError, SpawnError, ThreadError};
use std::fmt;

/// Explicit error returned by kernel assembly, facade commands, and ports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KernelError {
    /// Storage open/query/write error.
    Storage(StorageError),
    /// History graph validation/conversion failure.
    History(String),
    /// Bot directory ownership validation failure.
    Directory(DirectoryError),
    /// Extension runtime or hook failure.
    Extension(ExtError),
    /// Plugin framework/lifecycle/validation error.
    Plugin(PluginError),
    /// Thread host error.
    Host(ThreadHostError),
    /// Thread restore/recover error.
    Thread(ThreadError),
    /// Fork creation/option error.
    Fork(ForkError),
    /// Try-spawn port error.
    Spawn(SpawnError),
    /// Invalid argument or state.
    Invalid(String),
    /// Requested entity was not found.
    NotFound,
    /// Request conflicts with current state.
    Conflict(String),
    /// Called reentrantly from the source thread lane.
    Reentrant,
    /// Kernel is shutting down and rejects new work.
    ShuttingDown,
    /// Kernel has not completed recovery assembly yet.
    NotRecovered,
    /// Scheduler host rejected a command.
    Scheduler(String),
    /// Scheduler admission quota for queued turns is exhausted.
    QuotaExceeded,
    /// Event batch construction failed.
    Batch(String),
}

impl fmt::Display for KernelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(error) => write!(f, "storage error: {error}"),
            Self::History(message) => write!(f, "history error: {message}"),
            Self::Directory(error) => write!(f, "directory error: {error}"),
            Self::Extension(error) => write!(f, "extension error: {error}"),
            Self::Plugin(error) => write!(f, "plugin error: {error}"),
            Self::Host(error) => write!(f, "host error: {error}"),
            Self::Thread(error) => write!(f, "thread error: {error}"),
            Self::Fork(error) => write!(f, "fork error: {error}"),
            Self::Spawn(error) => write!(f, "spawn error: {error}"),
            Self::Invalid(message) => write!(f, "invalid: {message}"),
            Self::NotFound => f.write_str("not found"),
            Self::Conflict(message) => write!(f, "conflict: {message}"),
            Self::Reentrant => f.write_str("reentrant call from source thread lane"),
            Self::ShuttingDown => f.write_str("kernel is shutting down"),
            Self::NotRecovered => f.write_str("kernel recovery assembly is not complete"),
            Self::Scheduler(message) => write!(f, "scheduler error: {message}"),
            Self::QuotaExceeded => f.write_str("scheduling queue quota exceeded"),
            Self::Batch(message) => write!(f, "batch error: {message}"),
        }
    }
}

impl std::error::Error for KernelError {}

impl From<StorageError> for KernelError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<DirectoryError> for KernelError {
    fn from(error: DirectoryError) -> Self {
        Self::Directory(error)
    }
}

impl From<ExtError> for KernelError {
    fn from(error: ExtError) -> Self {
        Self::Extension(error)
    }
}

impl From<ThreadHostError> for KernelError {
    fn from(error: ThreadHostError) -> Self {
        Self::Host(error)
    }
}

impl From<ThreadError> for KernelError {
    fn from(error: ThreadError) -> Self {
        Self::Thread(error)
    }
}

impl From<ForkError> for KernelError {
    fn from(error: ForkError) -> Self {
        Self::Fork(error)
    }
}

impl From<PluginError> for KernelError {
    fn from(error: PluginError) -> Self {
        Self::Plugin(error)
    }
}

impl From<SpawnError> for KernelError {
    fn from(error: SpawnError) -> Self {
        Self::Spawn(error)
    }
}
