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
pub use projection::TASK_INSTRUCTION_MARKER;
pub use thread::{
    ExecutionPhase, LifecycleState, RestoredCheckpoint, RestoredJob, RestoredToolCall,
    RestoredTurn, Thread, ThreadConfig, ThreadEnv, ThreadError, ThreadHooks, ThreadRestoreData,
    current_lane_thread, in_lane_of,
};
pub use types::*;
