//! Shared closed finish-reason enumeration for domain and protocol events.
//!
//! Spec: docs/architecture/models.md

use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Normalized reason a model response finished.
///
/// Wire values are snake_case and closed: any other string is rejected by
/// deserialization. ModelDriver implementations normalize provider-specific
/// values into these variants, mapping unrecognized values to [`Self::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    /// The model reached a natural stop condition.
    Stop,
    /// The response hit a length/token limit.
    Length,
    /// The model emitted tool calls.
    ToolCalls,
    /// The response was stopped by a content filter.
    ContentFilter,
    /// The driver/model reported an error while still producing a response.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finish_reason_round_trips_all_wire_values_and_rejects_unknown_strings() {
        // INV-PROTO-7: closed snake_case finish_reason wire enum.
        let variants = [
            (FinishReason::Stop, "stop"),
            (FinishReason::Length, "length"),
            (FinishReason::ToolCalls, "tool_calls"),
            (FinishReason::ContentFilter, "content_filter"),
            (FinishReason::Error, "error"),
            (FinishReason::Unknown, "unknown"),
        ];
        for (reason, wire) in variants {
            assert_eq!(reason.as_str(), wire);
            assert_eq!(reason.to_string(), wire);
            assert_eq!(wire.parse::<FinishReason>().expect("parse"), reason);
        }
        assert!("vendor_specific".parse::<FinishReason>().is_err());
    }
}
