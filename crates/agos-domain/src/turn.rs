//! Turn identity, task tags, settled events, and outcomes.
//!
//! Spec: docs/architecture/threads.md

use crate::id::{BotId, MessageId, ThreadId, ToolCallId, TurnId};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Opaque task tag used for visibility derivation, statistics filtering, and recursion suppression.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TaskTag(String);

impl TaskTag {
    /// Construct an opaque task tag.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Borrow the opaque tag string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TaskTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for TaskTag {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for TaskTag {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

/// Identity of one trigger cycle within a Thread.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RootTurnKey {
    /// Owning Thread identifier.
    pub thread_id: ThreadId,
    /// Triggering canonical message identifier.
    pub trigger_message_id: MessageId,
}

/// Terminal outcome of one settled root turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnOutcome {
    /// Finished with a final response.
    Completed,
    /// Ended with a terminal failure.
    Failed,
    /// Cancelled by interrupt, close, or recovery cleanup.
    Cancelled,
}

/// Rich reference-only event emitted exactly once per settled root turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnSettled {
    /// Owning Bot identifier.
    pub bot_id: BotId,
    /// Owning Thread identifier.
    pub thread_id: ThreadId,
    /// Root trigger-cycle key.
    pub root: RootTurnKey,
    /// All internal model turns belonging to this root turn.
    pub turn_ids: Vec<TurnId>,
    /// Triggering canonical message identifier.
    pub trigger_message_id: MessageId,
    /// Final reply message identifier, when one was produced.
    pub final_reply_message_id: Option<MessageId>,
    /// Canonical message identifiers scoped to this root turn.
    pub message_ids: Vec<MessageId>,
    /// Tool call identifiers scoped to this root turn.
    pub tool_call_ids: Vec<ToolCallId>,
    /// Terminal outcome.
    pub outcome: TurnOutcome,
    /// Optional opaque task tag.
    pub task_tag: Option<TaskTag>,
    /// Immutable thread origin of the settled thread.
    #[serde(default)]
    pub origin: crate::origin::ThreadOrigin,
}
