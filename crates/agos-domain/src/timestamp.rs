//! Pure timestamp representation.
//!
//! Spec: docs/architecture/threads.md

use std::fmt;

/// Unix epoch timestamp in milliseconds (UTC).
///
/// Agos domain code does not read the system clock; callers inject timestamps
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
    /// Create a timestamp from Unix epoch milliseconds.
    pub const fn from_unix_millis(unix_millis: u64) -> Self {
        Self(unix_millis)
    }

    /// Return the timestamp as Unix epoch milliseconds.
    pub const fn as_unix_millis(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::Timestamp;

    #[test]
    fn timestamp_preserves_unix_milliseconds() {
        let timestamp = Timestamp::from_unix_millis(1_700_000_000_123);
        assert_eq!(timestamp.as_unix_millis(), 1_700_000_000_123);
        assert_eq!(timestamp.to_string(), "1700000000123");
        assert!(Timestamp::from_unix_millis(1) < Timestamp::from_unix_millis(2));
    }
}
