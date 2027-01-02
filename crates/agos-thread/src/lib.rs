//! Thread state machine, lane, history chain, lightweight fork, and ports.
//!
//! Spec: docs/architecture/threads.md

#![forbid(unsafe_code)]

mod json_parse;
mod projection;
mod thread;

pub mod history;
pub mod plugin_hooks;
pub mod types;

pub use history::{HistoryChain, OwnHistory, SegmentDraft};
pub use plugin_hooks::{
    BotPluginHealth, CoreBlockProposal, ForkInitResult, ForkPointView, HookOutcome,
    PluginBlockDraft, PluginError, PluginErrorKind, PluginGateDecision, PluginHookResult,
    ProposalSet, ThreadHookCall, ThreadHookMask, ThreadHookQuery, ThreadHookStage, ThreadInfoView,
    ThreadLifecycleEvent, ThreadPluginRuntime,
};
pub use projection::{TOOL_PERMISSION_MARKER, permission_denied_message, tool_permission_note};
pub use thread::{
    ExecutionPhase, LifecycleState, RestoredCheckpoint, RestoredJob, RestoredToolCall,
    RestoredTurn, Thread, ThreadConfig, ThreadEnv, ThreadError, ThreadHooks, ThreadRestoreData,
    current_lane_thread, in_lane_of,
};
pub use types::*;
