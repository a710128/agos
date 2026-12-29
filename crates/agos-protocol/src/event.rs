//! Thread subscription events carried by `v0.thread.event` notifications.
//!
//! Spec: docs/architecture/protocol.md

use crate::envelope::JsonRpcNotification;
use crate::methods::METHOD_THREAD_EVENT;
use crate::wire::MessageDto;
use agos_domain::FinishReason;
use agos_domain::events::{EventKind, EventPayload};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};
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
            ThreadEventDto::Raw(_) => Ok(()),
        }
    }
}

/// Raw Thread stream event payload.
///
/// Known turn streaming events keep typed variants for streaming validation;
/// all other persistent/extension Thread events (inbox/tool/job/lifecycle and
/// future additive events) are preserved as raw JSON objects carrying their
/// domain `type` discriminator and fields.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ThreadEventDto {
    /// A wake turn started.
    TurnStarted {
        /// `turn_` identifier.
        turn_id: String,
        /// Message that triggered this wake turn.
        trigger_message_id: String,
        /// Message produced as the reply in this turn.
        reply_message_id: String,
    },
    /// Declaration that a reply Message content block is starting to stream.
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
        usage: Option<Value>,
    },
    /// A turn failed asynchronously.
    TurnFailed {
        /// `turn_` identifier.
        turn_id: String,
        /// Failure details.
        error: TurnFailedErrorDto,
    },
    /// Any raw Thread domain event preserved as JSON (including unknown future events).
    Raw(Value),
}

impl ThreadEventDto {
    /// Construct the wire event DTO from a raw domain event kind and payload.
    pub fn from_event(kind: EventKind, payload: &EventPayload) -> Result<Self, serde_json::Error> {
        match payload {
            EventPayload::TurnStarted(p) => Ok(Self::TurnStarted {
                turn_id: p.turn_id.clone(),
                trigger_message_id: p.trigger_message_id.clone(),
                reply_message_id: p.reply_message_id.clone(),
            }),
            EventPayload::TurnBlockStarted(p) => Ok(Self::TurnBlockStarted {
                turn_id: p.turn_id.clone(),
                reply_message_id: p.reply_message_id.clone(),
                block_index: p.block_index,
                block_type: BlockTypeDto::from(p.block_type.clone()),
            }),
            EventPayload::TurnTextDelta(p) => Ok(Self::TurnTextDelta {
                turn_id: p.turn_id.clone(),
                reply_message_id: p.reply_message_id.clone(),
                block_index: p.block_index,
                delta: p.delta.clone(),
            }),
            EventPayload::TurnCompleted(p) => {
                let message: MessageDto =
                    serde_json::from_value(serde_json::to_value(&p.message)?)?;
                let usage = p.usage.as_ref().map(serde_json::to_value).transpose()?;
                Ok(Self::TurnCompleted {
                    turn_id: p.turn_id.clone(),
                    reply_message_id: p.reply_message_id.clone(),
                    message,
                    finish_reason: p.finish_reason,
                    usage,
                })
            }
            EventPayload::TurnFailed(p) => Ok(Self::TurnFailed {
                turn_id: p.turn_id.clone(),
                error: TurnFailedErrorDto {
                    agos_code: p.error.agos_code.clone(),
                    message: p.error.message.clone(),
                    retryable: p.error.retryable,
                },
            }),
            other => {
                let mut value = serde_json::to_value(other)?;
                if let Some(object) = value.as_object_mut() {
                    object.insert("type".to_owned(), Value::String(kind.as_str().to_owned()));
                }
                Ok(Self::Raw(value))
            }
        }
    }

    /// Canonical event type string (the wire `type` discriminator).
    pub fn event_type(&self) -> &str {
        match self {
            Self::TurnStarted { .. } => "turn.started",
            Self::TurnBlockStarted { .. } => "turn.block.started",
            Self::TurnTextDelta { .. } => "turn.text.delta",
            Self::TurnCompleted { .. } => "turn.completed",
            Self::TurnFailed { .. } => "turn.failed",
            Self::Raw(value) => value
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("unknown"),
        }
    }

    fn to_json_value(&self) -> Result<Value, serde_json::Error> {
        let mut object = Map::new();
        match self {
            Self::TurnStarted {
                turn_id,
                trigger_message_id,
                reply_message_id,
            } => {
                object.insert("type".to_owned(), Value::String("turn.started".to_owned()));
                object.insert("turn_id".to_owned(), Value::String(turn_id.clone()));
                object.insert(
                    "trigger_message_id".to_owned(),
                    Value::String(trigger_message_id.clone()),
                );
                object.insert(
                    "reply_message_id".to_owned(),
                    Value::String(reply_message_id.clone()),
                );
            }
            Self::TurnBlockStarted {
                turn_id,
                reply_message_id,
                block_index,
                block_type,
            } => {
                object.insert(
                    "type".to_owned(),
                    Value::String("turn.block.started".to_owned()),
                );
                object.insert("turn_id".to_owned(), Value::String(turn_id.clone()));
                object.insert(
                    "reply_message_id".to_owned(),
                    Value::String(reply_message_id.clone()),
                );
                object.insert(
                    "block_index".to_owned(),
                    Value::Number((*block_index).into()),
                );
                object.insert(
                    "block_type".to_owned(),
                    Value::String(block_type.as_str().to_owned()),
                );
            }
            Self::TurnTextDelta {
                turn_id,
                reply_message_id,
                block_index,
                delta,
            } => {
                object.insert(
                    "type".to_owned(),
                    Value::String("turn.text.delta".to_owned()),
                );
                object.insert("turn_id".to_owned(), Value::String(turn_id.clone()));
                object.insert(
                    "reply_message_id".to_owned(),
                    Value::String(reply_message_id.clone()),
                );
                object.insert(
                    "block_index".to_owned(),
                    Value::Number((*block_index).into()),
                );
                object.insert("delta".to_owned(), Value::String(delta.clone()));
            }
            Self::TurnCompleted {
                turn_id,
                reply_message_id,
                message,
                finish_reason,
                usage,
            } => {
                object.insert(
                    "type".to_owned(),
                    Value::String("turn.completed".to_owned()),
                );
                object.insert("turn_id".to_owned(), Value::String(turn_id.clone()));
                object.insert(
                    "reply_message_id".to_owned(),
                    Value::String(reply_message_id.clone()),
                );
                object.insert("message".to_owned(), serde_json::to_value(message)?);
                object.insert(
                    "finish_reason".to_owned(),
                    serde_json::to_value(finish_reason)?,
                );
                if let Some(usage) = usage {
                    object.insert("usage".to_owned(), usage.clone());
                }
            }
            Self::TurnFailed { turn_id, error } => {
                object.insert("type".to_owned(), Value::String("turn.failed".to_owned()));
                object.insert("turn_id".to_owned(), Value::String(turn_id.clone()));
                object.insert("error".to_owned(), serde_json::to_value(error)?);
            }
            Self::Raw(value) => return Ok(value.clone()),
        }
        Ok(Value::Object(object))
    }
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum KnownThreadEvent {
    #[serde(rename = "turn.started")]
    TurnStarted {
        turn_id: String,
        trigger_message_id: String,
        reply_message_id: String,
    },
    #[serde(rename = "turn.block.started")]
    TurnBlockStarted {
        turn_id: String,
        reply_message_id: String,
        block_index: u32,
        block_type: BlockTypeDto,
    },
    #[serde(rename = "turn.text.delta")]
    TurnTextDelta {
        turn_id: String,
        reply_message_id: String,
        block_index: u32,
        delta: String,
    },
    #[serde(rename = "turn.completed")]
    TurnCompleted {
        turn_id: String,
        reply_message_id: String,
        message: MessageDto,
        finish_reason: FinishReason,
        #[serde(default)]
        usage: Option<Value>,
    },
    #[serde(rename = "turn.failed")]
    TurnFailed {
        turn_id: String,
        error: TurnFailedErrorDto,
    },
    #[serde(other)]
    Unknown,
}

impl Serialize for ThreadEventDto {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let value = self.to_json_value().map_err(serde::ser::Error::custom)?;
        value.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ThreadEventDto {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let Some(object) = value.as_object() else {
            return Err(serde::de::Error::custom(
                "Thread event must be a JSON object",
            ));
        };
        let Some(event_type) = object.get("type").and_then(Value::as_str) else {
            return Err(serde::de::Error::custom(
                "Thread event is missing string field type",
            ));
        };
        if !matches!(
            event_type,
            "turn.started"
                | "turn.block.started"
                | "turn.text.delta"
                | "turn.completed"
                | "turn.failed"
        ) {
            return Ok(Self::Raw(value));
        }
        let known: KnownThreadEvent =
            serde_json::from_value(value.clone()).map_err(serde::de::Error::custom)?;
        match known {
            KnownThreadEvent::TurnStarted {
                turn_id,
                trigger_message_id,
                reply_message_id,
            } => Ok(Self::TurnStarted {
                turn_id,
                trigger_message_id,
                reply_message_id,
            }),
            KnownThreadEvent::TurnBlockStarted {
                turn_id,
                reply_message_id,
                block_index,
                block_type,
            } => Ok(Self::TurnBlockStarted {
                turn_id,
                reply_message_id,
                block_index,
                block_type,
            }),
            KnownThreadEvent::TurnTextDelta {
                turn_id,
                reply_message_id,
                block_index,
                delta,
            } => Ok(Self::TurnTextDelta {
                turn_id,
                reply_message_id,
                block_index,
                delta,
            }),
            KnownThreadEvent::TurnCompleted {
                turn_id,
                reply_message_id,
                message,
                finish_reason,
                usage,
            } => Ok(Self::TurnCompleted {
                turn_id,
                reply_message_id,
                message,
                finish_reason,
                usage,
            }),
            KnownThreadEvent::TurnFailed { turn_id, error } => {
                Ok(Self::TurnFailed { turn_id, error })
            }
            KnownThreadEvent::Unknown => Ok(Self::Raw(value)),
        }
    }
}

/// Parameters of a `v0.thread.event` notification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadEventParams {
    /// Connection-level `subscription_` identifier that produced this event.
    pub subscription_id: String,
    /// Thread whose subscription produced this event.
    pub thread_id: String,
    /// Thread-local real-time event sequence (`thread_seq`).
    pub thread_seq: u64,
    /// Raw Thread event payload.
    pub event: ThreadEventDto,
}

impl ThreadEventParams {
    /// Build the JSON-RPC notification envelope carrying these params.
    pub fn into_notification(self) -> Result<JsonRpcNotification, serde_json::Error> {
        JsonRpcNotification::with_params(METHOD_THREAD_EVENT, &self)
    }
}
