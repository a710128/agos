//! Thread tool extension package: tool registry/execution ports, waitable Job
//! runtime, computed `wait`, subagent contract, and test-only fake tools.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/repository.md
//!
//! L2 extension package: it only depends on L0 `agos-domain`, `agos-model`,
//! `agos-scheduler`, `agos-thread`, and `serde_json`. It never performs I/O,
//! creates OS threads, reads a real clock, touches storage, or depends on
//! kernel/bot/transport/provider crates. The L2 composition root constructs
//! `ToolRuntime`/hooks/idempotency adapter and injects them into the kernel;
//! asynchronous execution, timers, child Thread creation, and read-only ledger
//! queries flow through `agos_thread::HookHost` and its ports.

#![forbid(unsafe_code)]

#[cfg(feature = "test-support")]
pub mod fake;
pub mod jobs;
pub mod mcp;
pub mod subagent;
pub mod tools;
pub mod wait;

#[cfg(feature = "test-support")]
pub use fake::FakeToolController;
pub use jobs::{JOB_LEDGER_KIND, JobLedgerRecord};
pub use tools::{
    FreshIdempotencyGuard, IdempotencyCheck, PersistedToolCall, ToolIdempotencyGuard,
    ToolInvocation, ToolInvocationResult, ToolInvocationStatus, ToolInvoker, ToolRegistry,
    ToolRuntime, ToolsContextHook, ToolsLifecycleHook, ToolsToolHook, canonical_json,
    evaluate_idempotency, simple_tool_spec,
};
