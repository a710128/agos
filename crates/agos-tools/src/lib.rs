//! Thread tool extension package: tool registry/execution ports, waitable Job
//! runtime, computed `wait`, subagent contract, and test-only fake tools.
//!
//! Spec: docs/architecture/tools.md, docs/architecture/repository.md
//!
//! `agos-tools` only depends on `agos-domain`, `agos-model`, `agos-scheduler`,
//! `agos-thread`, and `serde_json`. It never performs I/O, creates OS threads,
//! reads a real clock, or depends on persistence/transport/provider crates.
//! Asynchronous execution, timers, child Thread creation, and read-only ledger
//! queries are injected through `agos_thread::HookHost` and its ports.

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
