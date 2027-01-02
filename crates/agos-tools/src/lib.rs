//! Tool runtime, Job/wait/subagent engine, idempotency, and test-support fakes.
//!
//! Spec: docs/architecture/tools.md

#![forbid(unsafe_code)]

pub mod engine;
pub mod error;
pub mod extension;
pub mod idempotency;
pub mod job_types;
pub mod plugin;
pub mod recovery;
pub mod runtime;
pub mod schema;
pub mod subagent;
pub mod unavailable;
pub mod wait;

#[cfg(any(feature = "test-support", test))]
pub mod fakes;

pub use engine::{
    BackgroundOutcome, ForegroundOutcome, JobCompletion, JobCreate, JobInfo, NotificationRecord,
    SubagentInfo, SubagentOutcome, SubagentStatus, ToolEmission, ToolEngine, ToolEngineSink,
    ToolNotificationState, WaitResult, WaitStatus, running_tool_execution,
};
pub use error as codes;
pub use extension::{ledger_row_to_restored_job, load_hook_ledger_rows};
pub use idempotency::{
    CachedToolOutcome, HookLedgerRow, HookLedgerSource, IdempotencyRecord, InMemoryHookLedger,
    InMemoryIdempotencyGuard, MemoryHookLedger, MemoryIdempotencyGuard, ToolIdempotencyGuard,
    canonical_arguments,
};
pub use job_types::{DEFAULT_RETENTION_LIMIT, RetentionPolicy, RetentionReport};
pub use plugin::ToolsPluginFactory;
pub use recovery::{RecoveryNotification, RecoveryReport, ToolRecoveryPlan, plan_tool_recovery};
pub use runtime::{
    DispatchEnv, DispatchOptions, ThreadExecutor, ToolCallContext, ToolExecutor, ToolHandler,
    ToolInvoker, ToolPreparation, ToolRuntime, ToolThreadService, ToolWaitability,
};
pub use schema::validate_arguments;
pub use subagent::{
    complete_subagent_for_kernel, register_subagent_tool, subagent_tool_invoker,
    subagent_tool_parameters, subagent_tool_spec,
};
pub use unavailable::{
    ToolReference, ToolReferenceKind, collect_tool_references, core_state_for_unavailable_block,
    missing_tool_names, restored_tool_references, tool_unavailable_content,
    tool_unavailable_proposal_for_history,
};
pub use wait::{register_wait_tool, wait_tool_invoker, wait_tool_parameters, wait_tool_spec};
