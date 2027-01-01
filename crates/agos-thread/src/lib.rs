//! Thread state machine, lane, history chain, lightweight fork, and ports.
//!
//! Spec: docs/architecture/threads.md

#![forbid(unsafe_code)]

mod json_parse;
mod projection;
mod thread;

pub mod history;
pub mod types;

pub use history::{HistoryChain, OwnHistory, SegmentDraft};
pub use projection::{TOOL_PERMISSION_MARKER, permission_denied_message, tool_permission_note};
pub use thread::{
    ExecutionPhase, LifecycleState, RestoredCheckpoint, RestoredJob, RestoredToolCall,
    RestoredTurn, Thread, ThreadConfig, ThreadEnv, ThreadError, ThreadHooks, ThreadRestoreData,
    current_lane_thread, in_lane_of,
};
pub use types::*;
