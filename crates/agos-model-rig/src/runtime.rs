//! Shared process-wide Tokio runtime for rig/reqwest I/O and connection tasks.
//!
//! Spec: docs/architecture/models.md (INV-MODEL-6)

use agos_model::ModelError;
use std::sync::LazyLock;
use tokio::runtime::{Handle, Runtime};

/// Process-wide multi-thread runtime shared by every rig driver and stream.
///
/// `rig_reqwest::shared()` keeps one reqwest connection pool (and HTTP/2
/// connection tasks spawned onto whichever runtime is current) for the whole
/// process, so the runtime hosting those tasks must outlive every individual
/// model call. A multi-thread runtime lets connection dispatcher tasks run on
/// worker threads independently of the caller threads blocked in
/// `Handle::block_on`.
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
