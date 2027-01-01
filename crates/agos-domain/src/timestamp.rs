//! Pure timestamp representation.
//!
//! Spec: docs/architecture/persistence.md

use std::fmt;

/// Assignment timestamp in Unix milliseconds (UTC).
///
/// Domain code does not read the system clock; callers inject timestamps
/// produced by their own clock abstraction.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(transparent)]
pub struct Timestamp(u64);

impl Timestamp {
    /// Create a timestamp from Unix milliseconds.
    pub const fn from_unix_millis(unix_millis: u64) -> Self {
        Self(unix_millis)
    }

    /// Return the timestamp as Unix milliseconds.
    pub const fn as_unix_millis(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
