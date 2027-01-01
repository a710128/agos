//! Explicit thread origin distinguishing user chat threads from automated forks.
//!
//! Spec: docs/architecture/threads.md

use serde::{Deserialize, Serialize};
use std::fmt;

/// Origin of a Thread, immutable after creation.
///
/// `User` marks threads created through user-facing entry points (root
/// creation and user thread forks, including fork-of-fork); only these threads
/// participate in user-chat extensions. `Automated` marks code-spawned forks
/// and internal task threads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadOrigin {
    /// User-initiated chat thread.
    #[default]
    User,
    /// Code-created automatic fork or internal task thread.
    Automated,
}

impl ThreadOrigin {
    /// Stable lowercase wire token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Automated => "automated",
        }
    }

    /// Parse a wire token.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "user" => Some(Self::User),
            "automated" => Some(Self::Automated),
            _ => None,
        }
    }

    /// Whether this origin is a user chat thread.
    pub const fn is_user(self) -> bool {
        matches!(self, Self::User)
    }
}

impl fmt::Display for ThreadOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
