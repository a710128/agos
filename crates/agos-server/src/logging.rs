//! Minimal stderr logger honoring configured log levels.
//!
//! Spec: docs/architecture/kernel.md

use crate::config::LogLevel;

/// Simple stderr logger; stdout is never used for diagnostics.
#[derive(Debug, Clone, Copy)]
pub struct Logger {
    level: LogLevel,
}

impl Logger {
    /// Construct a logger at `level`.
    pub const fn new(level: LogLevel) -> Self {
        Self { level }
    }

    /// Current configured level.
    pub const fn level(self) -> LogLevel {
        self.level
    }

    /// Whether a message at `level` would be emitted.
    pub fn enabled(self, level: LogLevel) -> bool {
        level <= self.level
    }

    /// Emit an error log line to stderr.
    pub fn error(self, message: impl AsRef<str>) {
        self.emit(LogLevel::Error, message.as_ref());
    }

    /// Emit a warning log line to stderr.
    pub fn warn(self, message: impl AsRef<str>) {
        self.emit(LogLevel::Warn, message.as_ref());
    }

    /// Emit an informational log line to stderr.
    pub fn info(self, message: impl AsRef<str>) {
        self.emit(LogLevel::Info, message.as_ref());
    }

    /// Emit a debug log line to stderr.
    pub fn debug(self, message: impl AsRef<str>) {
        self.emit(LogLevel::Debug, message.as_ref());
    }

    fn emit(self, level: LogLevel, message: &str) {
        if self.enabled(level) {
            eprintln!("[{}] agos-server: {message}", level.as_str());
        }
    }
}
