//! Mapping of kernel and storage errors to JSON-RPC errors.
//!
//! Spec: docs/architecture/protocol.md

use agos_kernel::KernelError;
use agos_protocol::{
    APP_CONFLICT, APP_NOT_FOUND, APP_UNAVAILABLE, INTERNAL_ERROR, INVALID_PARAMS, RpcError,
};
use agos_storage::StorageError;

/// Build a standard invalid-params error.
pub fn invalid_params(message: impl Into<String>) -> RpcError {
    RpcError::new(INVALID_PARAMS, message)
}

/// Build a standard internal error.
pub fn internal_error(message: impl Into<String>) -> RpcError {
    RpcError::new(INTERNAL_ERROR, message)
}

/// Build an Agos not-found application error.
pub fn not_found(agos_code: &str, message: impl Into<String>) -> RpcError {
    RpcError::application(APP_NOT_FOUND, message, agos_code, false)
}

/// Build an Agos conflict application error.
pub fn conflict(message: impl Into<String>) -> RpcError {
    RpcError::application(APP_CONFLICT, message, "conflict", false)
}

/// Build an Agos unavailable application error.
pub fn unavailable(message: impl Into<String>) -> RpcError {
    RpcError::application(APP_UNAVAILABLE, message, "unavailable", true)
}

/// Map a [`KernelError`] to the protocol error contract.
pub fn map_kernel_error(error: KernelError) -> RpcError {
    match error {
        KernelError::NotFound { entity, id } => map_not_found(entity, &id),
        KernelError::InvalidInput(detail) => invalid_params(detail),
        KernelError::Storage(error) => map_storage_error(error),
    }
}

/// Map a [`StorageError`] to the protocol error contract.
pub fn map_storage_error(error: StorageError) -> RpcError {
    match error {
        StorageError::NotFound { entity, id } => map_not_found(entity, &id),
        StorageError::Conflict(detail) => conflict(detail),
        StorageError::LockPoisoned => unavailable("storage is unavailable"),
        other @ StorageError::Sqlite(_) => classify_sqlite_error(other),
        other => internal_error(format!("internal storage error: {other}")),
    }
}

// Keep rusqlite out of the server dependency graph; classification only needs
// the display text and falls back to an internal error.
fn classify_sqlite_error(error: StorageError) -> RpcError {
    let text = error.to_string().to_ascii_lowercase();
    if text.contains("database is locked") || text.contains("database is busy") {
        unavailable(format!("storage is unavailable: {error}"))
    } else {
        internal_error(format!("internal storage error: {error}"))
    }
}

fn map_not_found(entity: &'static str, id: &str) -> RpcError {
    match entity {
        "bot" => not_found("bot_not_found", format!("bot not found: {id}")),
        "thread" => not_found("thread_not_found", format!("thread not found: {id}")),
        other => internal_error(format!("unexpected missing entity {other}: {id}")),
    }
}
