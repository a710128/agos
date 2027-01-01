//! `[memory]` configuration structure, defaults, and validation.
//!
//! Spec: docs/architecture/memory-store.md
//!
//! This module only defines the typed configuration and validation rules; the
//! Server parses `config.toml` and forwards values to `agos-bot` in P2.

use std::fmt;

/// Timely per-turn summary/extraction configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelyMemoryConfig {
    /// Timeout for the per-turn summary/extraction background task in ms.
    pub timeout_ms: u64,
}

/// Daily tidy configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TidyMemoryConfig {
    /// Local-time window start (`HH:MM`).
    pub window_start: TimeOfDay,
    /// Local-time window end (`HH:MM`).
    pub window_end: TimeOfDay,
    /// Extra Bot idle requirement in seconds (`>= 0`).
    pub idle_seconds: u64,
    /// Maximum concurrent tidy tasks per Bot (`>= 1`).
    pub max_concurrent_per_bot: u32,
    /// Maximum concurrent tidy tasks globally (`>= 1`).
    pub max_concurrent_global: u32,
    /// Timeout for one tidy task in ms (`> 0`).
    pub timeout_ms: u64,
    /// Tidy failure backoff baseline in ms (`>= 0`).
    pub failure_backoff_ms: u64,
}

/// Local wall-clock time of day (`HH:MM`, 24-hour).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimeOfDay {
    /// Hour in `0..=23`.
    pub hour: u8,
    /// Minute in `0..=59`.
    pub minute: u8,
}

impl TimeOfDay {
    /// Parse an exact `HH:MM` string.
    pub fn parse(value: &str) -> Result<Self, MemoryConfigError> {
        let bytes = value.as_bytes();
        if bytes.len() != 5 || bytes[2] != b':' {
            return Err(MemoryConfigError::InvalidTime {
                value: value.to_owned(),
            });
        }
        if !bytes[..2].iter().all(u8::is_ascii_digit) || !bytes[3..].iter().all(u8::is_ascii_digit)
        {
            return Err(MemoryConfigError::InvalidTime {
                value: value.to_owned(),
            });
        }
        let hour = (bytes[0] - b'0') * 10 + (bytes[1] - b'0');
        let minute = (bytes[3] - b'0') * 10 + (bytes[4] - b'0');
        if hour > 23 || minute > 59 {
            return Err(MemoryConfigError::InvalidTime {
                value: value.to_owned(),
            });
        }
        Ok(Self { hour, minute })
    }
}

impl fmt::Display for TimeOfDay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:02}:{:02}", self.hour, self.minute)
    }
}

/// Typed `[memory]` configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryConfig {
    /// Whether the memory subsystem is enabled (`memory.enabled`).
    pub enabled: bool,
    /// Per-turn timely summary/extraction task configuration.
    pub timely: TimelyMemoryConfig,
    /// Daily tidy task configuration.
    pub tidy: TidyMemoryConfig,
    /// Wake `memory_context` line budget (`memory.wake_context_max_lines`).
    pub wake_context_max_lines: usize,
    /// Default background task priority (`memory.background_priority`).
    pub background_priority: u8,
    /// Soft line target for the rules entry (`memory.rules_entry_soft_lines`).
    pub rules_entry_soft_lines: usize,
    /// Soft line target for one shard (`memory.shard_soft_lines`).
    pub shard_soft_lines: usize,
    /// Structural sanity cap for one entry/digest in Unicode scalar values.
    pub max_entry_chars: usize,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            timely: TimelyMemoryConfig { timeout_ms: 60_000 },
            tidy: TidyMemoryConfig {
                window_start: TimeOfDay { hour: 3, minute: 0 },
                window_end: TimeOfDay { hour: 8, minute: 0 },
                idle_seconds: 0,
                max_concurrent_per_bot: 1,
                max_concurrent_global: 2,
                timeout_ms: 600_000,
                failure_backoff_ms: 60_000,
            },
            wake_context_max_lines: 200,
            background_priority: 200,
            rules_entry_soft_lines: 100,
            shard_soft_lines: 200,
            max_entry_chars: 2_000,
        }
    }
}

impl MemoryConfig {
    /// Construct the default configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Validate all config keys against their documented constraints.
    pub fn validate(&self) -> Result<(), MemoryConfigError> {
        if self.timely.timeout_ms == 0 {
            return Err(MemoryConfigError::OutOfRange {
                key: "memory.timely.timeout_ms",
                detail: "must be > 0",
            });
        }
        if self.tidy.window_start == self.tidy.window_end {
            return Err(MemoryConfigError::OutOfRange {
                key: "memory.tidy.window_start/window_end",
                detail: "window start and end must differ",
            });
        }
        if self.tidy.max_concurrent_per_bot == 0 {
            return Err(MemoryConfigError::OutOfRange {
                key: "memory.tidy.max_concurrent_per_bot",
                detail: "must be >= 1",
            });
        }
        if self.tidy.max_concurrent_global == 0 {
            return Err(MemoryConfigError::OutOfRange {
                key: "memory.tidy.max_concurrent_global",
                detail: "must be >= 1",
            });
        }
        if self.tidy.timeout_ms == 0 {
            return Err(MemoryConfigError::OutOfRange {
                key: "memory.tidy.timeout_ms",
                detail: "must be > 0",
            });
        }
        if self.wake_context_max_lines == 0 {
            return Err(MemoryConfigError::OutOfRange {
                key: "memory.wake_context_max_lines",
                detail: "must be > 0",
            });
        }
        if self.rules_entry_soft_lines == 0 {
            return Err(MemoryConfigError::OutOfRange {
                key: "memory.rules_entry_soft_lines",
                detail: "must be > 0",
            });
        }
        if self.shard_soft_lines == 0 {
            return Err(MemoryConfigError::OutOfRange {
                key: "memory.shard_soft_lines",
                detail: "must be > 0",
            });
        }
        if self.max_entry_chars == 0 {
            return Err(MemoryConfigError::OutOfRange {
                key: "memory.max_entry_chars",
                detail: "must be > 0",
            });
        }
        Ok(())
    }
}

/// Validation error for [`MemoryConfig`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemoryConfigError {
    /// A local time value is not a valid `HH:MM`.
    InvalidTime {
        /// The rejected value.
        value: String,
    },
    /// A configuration key is outside its allowed range.
    OutOfRange {
        /// Configuration key name.
        key: &'static str,
        /// Constraint description.
        detail: &'static str,
    },
}

impl fmt::Display for MemoryConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTime { value } => write!(f, "invalid HH:MM time value {value:?}"),
            Self::OutOfRange { key, detail } => write!(f, "{key} {detail}"),
        }
    }
}

impl std::error::Error for MemoryConfigError {}
