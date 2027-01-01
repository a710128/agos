//! Shared closed finish-reason enumeration for model events and domain payloads.
//!
//! Spec: docs/architecture/models.md

use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Normalized reason a model response finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    /// The model reached a natural stop condition.
    Stop,
    /// The response hit a length or token limit.
    Length,
    /// The model emitted tool calls.
    ToolCalls,
    /// The response was stopped by a content filter.
    ContentFilter,
    /// The driver or model reported an error alongside a response.
    Error,
    /// The provider returned an unrecognized finish reason.
    Unknown,
}

impl FinishReason {
    /// Return the canonical snake_case wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stop => "stop",
            Self::Length => "length",
            Self::ToolCalls => "tool_calls",
            Self::ContentFilter => "content_filter",
            Self::Error => "error",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for FinishReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Error returned when parsing an unsupported finish-reason string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishReasonParseError {
    value: String,
}

impl fmt::Display for FinishReasonParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unsupported finish_reason value {:?}", self.value)
    }
}

impl std::error::Error for FinishReasonParseError {}

impl FromStr for FinishReason {
    type Err = FinishReasonParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "stop" => Ok(Self::Stop),
            "length" => Ok(Self::Length),
            "tool_calls" => Ok(Self::ToolCalls),
            "content_filter" => Ok(Self::ContentFilter),
            "error" => Ok(Self::Error),
            "unknown" => Ok(Self::Unknown),
            other => Err(FinishReasonParseError {
                value: other.to_owned(),
            }),
        }
    }
}
