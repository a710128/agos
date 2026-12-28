//! Kernel-side turn event stream and listener port.
//!
//! Spec: docs/architecture/protocol.md, docs/architecture/models.md

use agos_domain::{FinishReason, Message, MessageId, ThreadId, TurnId};
use agos_model::ModelError;
use serde_json::Value;

/// Failure details carried by a failed turn.
///
/// Mirrors the protocol `turn.failed` error payload while remaining independent
/// of the wire transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnFailure {
    /// Machine-readable failure code (explicit model error code or error kind).
    pub agos_code: String,
    /// Human-readable failure message.
    pub message: String,
    /// Whether retrying the failed turn may succeed.
    pub retryable: bool,
}

impl TurnFailure {
    /// Normalize an internal model error into kernel turn failure details.
    ///
    /// `agos_code` prefers the explicit [`ModelError::agos_code`] when present
    /// and otherwise falls back to the model error kind string (`cancelled`,
    /// `failed`, or `driver`). Unclassified retryability defaults to `false`.
    pub fn from_model_error(error: &ModelError) -> Self {
        Self {
            agos_code: error
                .agos_code()
                .map_or_else(|| error.kind().to_string(), str::to_owned),
            message: error.message().to_owned(),
            retryable: error.retryable().unwrap_or(false),
        }
    }
}

/// Content block type declared by `TurnEvent::BlockStarted`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TurnBlockType {
    /// Text content block (`text`).
    Text,
}

impl TurnBlockType {
    /// Wire-compatible block type string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
        }
    }
}

/// Kernel-side M1 turn event stream.
///
/// Events follow the M1 protocol event semantics: blocks are started
/// explicitly with strictly increasing, gapless 0-based indices; deltas refer
/// only to the open text block; completion is emitted only after the
/// authoritative reply Message has been committed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TurnEvent {
    /// A wake turn started.
    Started {
        /// Turn identifier.
        turn_id: TurnId,
        /// Message that triggered this wake turn.
        trigger_message_id: MessageId,
        /// Reply Message identifier allocated for this turn.
        reply_message_id: MessageId,
    },
    /// Declaration that a reply Message content block is starting.
    BlockStarted {
        /// Turn identifier.
        turn_id: TurnId,
        /// Reply Message this block belongs to.
        reply_message_id: MessageId,
        /// Zero-based content block index.
        block_index: u32,
        /// Content block type.
        block_type: TurnBlockType,
    },
    /// Ephemeral incremental text for an explicitly started open block.
    TextDelta {
        /// Turn identifier.
        turn_id: TurnId,
        /// Reply Message this delta contributes to.
        reply_message_id: MessageId,
        /// Zero-based content block index.
        block_index: u32,
        /// Incremental text fragment.
        delta: String,
    },
    /// Turn completed with an authoritative persisted reply Message.
    Completed {
        /// Turn identifier.
        turn_id: TurnId,
        /// Reply Message identifier.
        reply_message_id: MessageId,
        /// Persisted authoritative reply Message.
        message: Message,
        /// Normalized closed finish reason.
        finish_reason: FinishReason,
        /// Optional opaque usage data.
        usage: Option<Value>,
    },
    /// Turn failed without a valid completion response.
    Failed {
        /// Turn identifier.
        turn_id: TurnId,
        /// Normalized failure details.
        error: TurnFailure,
    },
}

/// Thread-scoped envelope delivered to kernel turn event listeners.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadTurnEvent {
    /// Thread the event belongs to.
    pub thread_id: ThreadId,
    /// Global event log sequence for replayable events, or the turn's
    /// `model.requested` high-water sequence for ephemeral events.
    ///
    /// `turn.started` carries the `model.requested` seq, `turn.completed` the
    /// `model.responded` seq, `turn.failed` the `model.failed` seq, and
    /// `turn.block.started`/`turn.text.delta` reuse the `model.requested` seq.
    pub event_seq: u64,
    /// Turn event payload.
    pub event: TurnEvent,
}

/// Callback port receiving kernel-side turn events in emission order.
///
/// Callbacks run synchronously while the wake turn holds the kernel
/// single-flight guard. Implementations MUST NOT synchronously re-enter
/// [`Kernel::run_wake_turn`](crate::Kernel::run_wake_turn) or
/// [`Kernel::rebuild_projections`](crate::Kernel::rebuild_projections) on the
/// same kernel; defer the call or run it on another thread.
pub trait TurnEventListener: Send + Sync {
    /// Handle one turn event for `event.thread_id`.
    fn on_turn_event(&self, event: &ThreadTurnEvent);
}
