//! Thread subscription events carried by `v0.thread.event` notifications.
//!
//! Spec: docs/architecture/protocol.md

use crate::envelope::JsonRpcNotification;
use crate::methods::{METHOD_THREAD_EVENT, METHOD_THREAD_REPLAY_COMPLETE};
use crate::wire::MessageDto;
use agos_domain::FinishReason;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::fmt;

/// Failure details for a `turn.failed` event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnFailedErrorDto {
    /// Machine-readable failure code.
    pub agos_code: String,
    /// Human-readable failure message.
    pub message: String,
    /// Whether retrying the turn may succeed.
    pub retryable: bool,
}

/// Content block type discriminator used by `turn.block.started`.
///
/// Values match ContentBlock JSON `type` values. M1 defines `text`; unknown
/// future values are preserved so clients can tolerate additive block types.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum BlockTypeDto {
    /// Text content block (`"text"`).
    Text,
    /// Unknown future content block type, preserved for additive compatibility.
    Other(String),
}

impl BlockTypeDto {
    /// Return the wire string value.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Text => "text",
            Self::Other(value) => value,
        }
    }

    /// Whether this is the M1 text block type.
    pub fn is_text(&self) -> bool {
        matches!(self, Self::Text)
    }
}

impl From<&str> for BlockTypeDto {
    fn from(value: &str) -> Self {
        match value {
            "text" => Self::Text,
            other => Self::Other(other.to_owned()),
        }
    }
}

impl From<String> for BlockTypeDto {
    fn from(value: String) -> Self {
        match value.as_str() {
            "text" => Self::Text,
            _ => Self::Other(value),
        }
    }
}

impl fmt::Display for BlockTypeDto {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for BlockTypeDto {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for BlockTypeDto {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer).map(Self::from)
    }
}

/// Error returned by [`TurnStreamValidator`] for illegal block streaming events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnStreamError {
    /// `turn.block.started` used a non-sequential/reused block index.
    UnexpectedBlockIndex {
        /// Next required 0-based index.
        expected: u64,
        /// Actual index supplied by the event.
        actual: u32,
    },
    /// A `turn.text.delta` referenced a block that has not been started.
    UnstartedBlock {
        /// Referenced block index.
        block_index: u32,
    },
    /// A `turn.text.delta` referenced a started block that is already closed.
    ClosedBlock {
        /// Referenced block index.
        block_index: u32,
    },
    /// A `turn.text.delta` referenced a non-text block.
    NotTextBlock {
        /// Referenced block index.
        block_index: u32,
    },
    /// An event arrived after the turn was completed or failed.
    TurnFinished,
}

impl fmt::Display for TurnStreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedBlockIndex { expected, actual } => {
                write!(f, "expected next block_index {expected}, got {actual}")
            }
            Self::UnstartedBlock { block_index } => {
                write!(f, "text delta references unstarted block {block_index}")
            }
            Self::ClosedBlock { block_index } => {
                write!(f, "text delta references closed block {block_index}")
            }
            Self::NotTextBlock { block_index } => {
                write!(f, "text delta references non-text block {block_index}")
            }
            Self::TurnFinished => f.write_str("turn stream event after terminal turn event"),
        }
    }
}

impl std::error::Error for TurnStreamError {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OpenBlock {
    index: u32,
    block_type: BlockTypeDto,
}

/// Stateful validator for per-turn streaming block events (INV-PROTO-6).
///
/// Tracks explicit `turn.block.started` declarations (0-based, strictly
/// increasing, no gaps/reuse) and ensures `turn.text.delta` references only the
/// currently open text block. Rejected events do not mutate state so clients can
/// ignore/mark illegal deltas and reconcile from `turn.completed`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TurnStreamValidator {
    next_block_index: u64,
    open_block: Option<OpenBlock>,
    finished: bool,
}

impl TurnStreamValidator {
    /// Create a fresh validator for one turn stream.
    pub fn new() -> Self {
        Self::default()
    }

    /// Next expected 0-based block index, or `None` once `u32` is exhausted.
    pub fn next_block_index(&self) -> Option<u32> {
        u32::try_from(self.next_block_index).ok()
    }

    /// Currently open block index, if any.
    pub fn open_block_index(&self) -> Option<u32> {
        self.open_block.as_ref().map(|block| block.index)
    }

    /// Whether a terminal `turn.completed`/`turn.failed` event was observed.
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Validate and apply a `turn.block.started` declaration.
    pub fn on_block_started(
        &mut self,
        block_index: u32,
        block_type: BlockTypeDto,
    ) -> Result<(), TurnStreamError> {
        if self.finished {
            return Err(TurnStreamError::TurnFinished);
        }
        if u64::from(block_index) != self.next_block_index {
            return Err(TurnStreamError::UnexpectedBlockIndex {
                expected: self.next_block_index,
                actual: block_index,
            });
        }
        self.next_block_index += 1;
        self.open_block = Some(OpenBlock {
            index: block_index,
            block_type,
        });
        Ok(())
    }

    /// Validate a `turn.text.delta` reference without mutating state.
    pub fn on_text_delta(&self, block_index: u32) -> Result<(), TurnStreamError> {
        if self.finished {
            return Err(TurnStreamError::TurnFinished);
        }
        let Some(open) = &self.open_block else {
            return Err(TurnStreamError::UnstartedBlock { block_index });
        };
        if open.index == block_index {
            if open.block_type.is_text() {
                Ok(())
            } else {
                Err(TurnStreamError::NotTextBlock { block_index })
            }
        } else if block_index < open.index {
            Err(TurnStreamError::ClosedBlock { block_index })
        } else {
            Err(TurnStreamError::UnstartedBlock { block_index })
        }
    }

    /// Validate and apply a Thread event to this turn stream.
    pub fn observe(&mut self, event: &ThreadEventDto) -> Result<(), TurnStreamError> {
        match event {
            ThreadEventDto::TurnBlockStarted {
                block_index,
                block_type,
                ..
            } => self.on_block_started(*block_index, block_type.clone()),
            ThreadEventDto::TurnTextDelta { block_index, .. } => self.on_text_delta(*block_index),
            ThreadEventDto::TurnCompleted { .. } | ThreadEventDto::TurnFailed { .. } => {
                if self.finished {
                    Err(TurnStreamError::TurnFinished)
                } else {
                    self.finished = true;
                    self.open_block = None;
                    Ok(())
                }
            }
            ThreadEventDto::TurnStarted { .. } => {
                if self.finished {
                    Err(TurnStreamError::TurnFinished)
                } else {
                    Ok(())
                }
            }
            ThreadEventDto::Unknown => Ok(()),
        }
    }
}

/// M1 Thread event payloads.
///
/// The enum is internally tagged by `type`. Unknown future event types decode
/// to [`ThreadEventDto::Unknown`] so clients can ignore them additively.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
#[non_exhaustive]
pub enum ThreadEventDto {
    /// A wake turn started.
    #[serde(rename = "turn.started")]
    TurnStarted {
        /// `turn_` identifier.
        turn_id: String,
        /// Message that triggered this wake turn.
        trigger_message_id: String,
        /// Message produced as the reply in this turn.
        reply_message_id: String,
    },
    /// Declaration that a reply Message content block is starting to stream.
    #[serde(rename = "turn.block.started")]
    TurnBlockStarted {
        /// `turn_` identifier.
        turn_id: String,
        /// Reply message this block belongs to.
        reply_message_id: String,
        /// Zero-based content block index within the reply message.
        block_index: u32,
        /// Content block type value.
        block_type: BlockTypeDto,
    },
    /// An ephemeral text delta; not a source of truth.
    #[serde(rename = "turn.text.delta")]
    TurnTextDelta {
        /// `turn_` identifier.
        turn_id: String,
        /// Reply message this delta contributes to.
        reply_message_id: String,
        /// Zero-based content block index within the reply message.
        block_index: u32,
        /// Incremental text fragment.
        delta: String,
    },
    /// A turn completed, carrying the authoritative persisted Message.
    #[serde(rename = "turn.completed")]
    TurnCompleted {
        /// `turn_` identifier.
        turn_id: String,
        /// Reply message persisted for this turn.
        reply_message_id: String,
        /// Persisted authoritative Message for the turn output.
        message: MessageDto,
        /// Normalized closed finish reason.
        finish_reason: FinishReason,
        /// Optional opaque usage data.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<Value>,
    },
    /// A turn failed asynchronously.
    #[serde(rename = "turn.failed")]
    TurnFailed {
        /// `turn_` identifier.
        turn_id: String,
        /// Failure details.
        error: TurnFailedErrorDto,
    },
    /// An unknown future event type, ignored for additive compatibility.
    #[serde(other)]
    Unknown,
}

/// Parameters of a `v0.thread.event` notification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadEventParams {
    /// Connection-level `subscription_` identifier that produced this event.
    pub subscription_id: String,
    /// Thread whose subscription produced this event.
    pub thread_id: String,
    /// Global monotonically increasing event sequence number.
    pub seq: u64,
    /// Event payload.
    pub event: ThreadEventDto,
}

impl ThreadEventParams {
    /// Build the JSON-RPC notification envelope carrying these params.
    pub fn into_notification(self) -> Result<JsonRpcNotification, serde_json::Error> {
        JsonRpcNotification::with_params(METHOD_THREAD_EVENT, &self)
    }
}

/// Parameters of a `v0.thread.replay_complete` control notification.
///
/// This notification marks the end of replay for a subscription. It is a
/// control marker with no `seq` field and must not be treated as a business
/// `v0.thread.event`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadReplayCompleteParams {
    /// Connection-level `subscription_` identifier whose replay completed.
    pub subscription_id: String,
    /// Thread whose subscription replay completed.
    pub thread_id: String,
    /// Global `seq` snapshot cursor captured when the subscription was registered.
    pub cursor: u64,
}

impl ThreadReplayCompleteParams {
    /// Build the JSON-RPC notification envelope carrying these params.
    pub fn into_notification(self) -> Result<JsonRpcNotification, serde_json::Error> {
        JsonRpcNotification::with_params(METHOD_THREAD_REPLAY_COMPLETE, &self)
    }
}
