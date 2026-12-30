//! Thread state machine, per-thread serial lane, unified subscribe event
//! source, generic hooks, recovery, and lifecycle operations.
//!
//! Spec: docs/architecture/threads.md, docs/architecture/scheduler.md,
//! docs/architecture/persistence.md, docs/architecture/models.md
//!
//! `agos-thread` is pure in-memory logic: it performs no I/O, creates no OS
//! threads, sleeps nowhere, and reads no real time. It depends directly on
//! `agos-scheduler::SchedulerApi` and never on storage, kernel, protocol, or
//! concrete tool definitions.

#![forbid(unsafe_code)]

pub mod clock;
pub mod error;
pub mod executor;
pub mod hooks;
pub mod payload;
pub mod subscribe;
pub mod thread;

pub use clock::{Clock, IdSource};
pub use error::ThreadError;
pub use executor::TaskExecutor;
pub use hooks::{
    BackgroundPlanContext, BackgroundToolPlan, ChildTurnFinishedContext, ChildTurnOutcome,
    CloseRemainingContext, CloseToolContext, ContextContribution, ContextHook, ExtensionRuntime,
    ExtensionWorkCounts, ForkHookContext, HookHost, HookLedgerRow, HookLedgerSource, HookRegistry,
    InboxItemSpec, LifecycleEventContext, LifecycleHook, NoopExtensionRuntime,
    NoopHookLedgerSource, RecoverNotificationsContext, RecoverRemainingContext,
    RecoverStaleToolContext, ThreadTimerKey, ToolCallRecord, ToolHook, ToolSpec, ToolStartContext,
    ToolStartRequest, ToolWaitability, WakeContext,
};
pub use payload::message_from_payload as decode_message_payload;
pub use serde_json;
pub use subscribe::DEFAULT_SUBSCRIPTION_QUEUE_CAPACITY;
pub use thread::{
    BackgroundOutcome, CloseOperation, CloseOutcome, EnqueueOutcome, ForkOutcome, ForkSnapshot,
    RecoveryExhausted, RecoveryInput, RecoveryOutcome, RecoveryResume, RestoredCheckpoint,
    RestoredTerminalError, RestoredTurn, SendInput, SharedHookRegistry, Thread, ThreadDeps,
    ThreadRestoreInput, ThreadTxn, ThreadView, ToolOutcomeInput, TxInboxOutcome,
};
