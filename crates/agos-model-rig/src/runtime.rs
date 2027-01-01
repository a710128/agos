//! Process-wide shared Tokio multi-thread runtime for rig/reqwest I/O.
//!
//! Spec: docs/architecture/models.md

use agos_model::ModelError;
use std::sync::LazyLock;
use tokio::runtime::{Handle, Runtime};

/// Process-wide multi-thread runtime shared by every driver and stream.
///
/// rig's shared reqwest client keeps one connection pool (and connection tasks
/// spawned onto the current runtime) for the process lifetime, so the runtime
/// hosting those tasks must outlive every individual model call. Streaming
/// handles only clone a [`Handle`] to this runtime; finishing, cancelling, or
/// dropping one stream never shuts the runtime down.
static RUNTIME: LazyLock<Result<Runtime, String>> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("agos-model-rig")
        .enable_all()
        .build()
        .map_err(|error| error.to_string())
});

/// Return a handle to the shared driver runtime.
pub(crate) fn handle() -> Result<Handle, ModelError> {
    RUNTIME
        .as_ref()
        .map(|runtime| runtime.handle().clone())
        .map_err(|error| ModelError::driver(format!("failed to start rig runtime: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_runtime_is_a_single_process_wide_instance() {
        let first = handle().expect("shared runtime starts").id();
        let second = handle().expect("shared runtime handle clones").id();
        assert_eq!(first, second);
    }
}
