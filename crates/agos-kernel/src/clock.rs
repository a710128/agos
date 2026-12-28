//! Injectable clock abstraction for deterministic kernel behavior.
//!
//! Spec: docs/architecture/kernel.md, docs/architecture/threads.md

use agos_domain::Timestamp;
use std::time::{SystemTime, UNIX_EPOCH};

/// Clock port used by the kernel to stamp messages, events, and turn steps.
///
/// Tests inject a deterministic clock; production composition may use
/// [`SystemClock`].
pub trait Clock: Send + Sync {
    /// Current time as Unix epoch milliseconds (UTC).
    fn now(&self) -> Timestamp;
}

/// Wall-clock implementation backed by [`SystemTime`].
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        Timestamp::from_unix_millis(millis)
    }
}
