//! Deterministic deadline-based waiting helpers.
//!
//! Spec: docs/architecture/repository.md

use std::os::unix::fs::FileTypeExt;
use std::path::Path;
use std::time::{Duration, Instant};

const POLL_INTERVAL: Duration = Duration::from_millis(5);

/// Wait until `condition` returns true, polling until `timeout` elapses.
///
/// Checks the condition before sleeping and panics with a clear description on
/// timeout. This replaces fixed blind sleeps with a bounded deadline.
pub fn wait_until(timeout: Duration, description: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    loop {
        if condition() {
            return;
        }
        let now = Instant::now();
        if now >= deadline {
            panic!("timed out after {timeout:?} waiting for {description}");
        }
        let remaining = deadline.saturating_duration_since(now);
        std::thread::sleep(POLL_INTERVAL.min(remaining));
    }
}

/// Wait until `path` exists and is a Unix domain socket file.
///
/// Checks filesystem metadata only and never connects to the socket, so fake
/// servers with exact connection expectations are not disturbed.
pub fn wait_for_socket(path: &Path, timeout: Duration) {
    let description = format!("socket at {}", path.display());
    wait_until(timeout, &description, || {
        std::fs::symlink_metadata(path)
            .map(|metadata| metadata.file_type().is_socket())
            .unwrap_or(false)
    });
}
