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
        KernelError::Conflict(detail) => conflict(detail),
        KernelError::InboxConflict(detail) => {
            RpcError::application(APP_CONFLICT, detail, "inbox_conflict", false)
        }
        KernelError::QuotaExceeded { max_queued_turns } => RpcError::application(
            APP_UNAVAILABLE,
            format!("scheduling ready queue limit exceeded: {max_queued_turns}"),
            "quota_exceeded",
            true,
        ),
        KernelError::Unavailable(detail) => unavailable(detail),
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

#[cfg(test)]
mod tests {
    use super::*;
    use agos_protocol::{
        APP_CONFLICT, APP_NOT_FOUND, APP_UNAVAILABLE, INTERNAL_ERROR, INVALID_PARAMS,
    };

    fn assert_application(error: &RpcError, code: i32, agos_code: &str, retryable: bool) {
        assert_eq!(error.code, code);
        let data = error.application_data().expect("valid application data");
        assert_eq!(data.agos_code, agos_code);
        assert_eq!(data.retryable, retryable);
    }

    #[test]
    fn kernel_and_storage_errors_map_to_protocol_codes_and_application_data() {
        let invalid = map_kernel_error(KernelError::InvalidInput("bad".to_owned()));
        assert_eq!(invalid.code, INVALID_PARAMS);

        let bot = map_kernel_error(KernelError::NotFound {
            entity: "bot",
            id: "bot_x".to_owned(),
        });
        assert_application(&bot, APP_NOT_FOUND, "bot_not_found", false);

        let thread = map_kernel_error(KernelError::Storage(StorageError::NotFound {
            entity: "thread",
            id: "thr_x".to_owned(),
        }));
        assert_application(&thread, APP_NOT_FOUND, "thread_not_found", false);

        // Conflict and unavailable have no M1 trigger path through the public
        // RPC surface; verify their mapping functions directly.
        let conflict = map_kernel_error(KernelError::Storage(StorageError::Conflict(
            "duplicate".to_owned(),
        )));
        assert_application(&conflict, APP_CONFLICT, "conflict", false);

        let unavailable = map_kernel_error(KernelError::Storage(StorageError::LockPoisoned));
        assert_application(&unavailable, APP_UNAVAILABLE, "unavailable", true);

        let internal = map_kernel_error(KernelError::Storage(StorageError::InvalidEvent(
            "bad".to_owned(),
        )));
        assert_eq!(internal.code, INTERNAL_ERROR);
        assert!(internal.data.is_none());
    }
}
