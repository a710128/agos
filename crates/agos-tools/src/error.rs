//! Stable machine-readable tool error codes.
//!
//! Spec: docs/architecture/tools.md

/// Unknown tool name under an allowing policy.
pub const UNKNOWN_TOOL: &str = "unknown_tool";
/// Tool exists but the active [`agos_thread::ToolPolicy`] denies it.
pub const TOOL_NOT_ALLOWED: &str = "tool_not_allowed";
/// Arguments do not match the declared JSON schema.
pub const INVALID_ARGUMENTS: &str = "invalid_arguments";
/// A required argument is missing.
pub const MISSING_ARGUMENT: &str = "missing_argument";
/// An argument has the wrong JSON type.
pub const INVALID_ARGUMENT_TYPE: &str = "invalid_argument_type";
/// An argument is not declared by the schema.
pub const UNKNOWN_ARGUMENT: &str = "unknown_argument";
/// Same idempotency key was reused with different canonical parameters.
pub const IDEMPOTENCY_CONFLICT: &str = "idempotency_conflict";
/// A non-waitable tool was requested in background mode.
pub const NOT_BACKGROUNDABLE: &str = "not_backgroundable";
/// A waitable tool lacked an explicit Job type declaration.
pub const JOB_TYPE_MISSING: &str = "job_type_missing";
/// The referenced job does not exist or is not visible to the caller.
pub const JOB_NOT_FOUND: &str = "job_not_found";
/// A cross-thread or non-owner wait was rejected.
pub const WAIT_REJECTED: &str = "wait_rejected";
/// Cooperative cancellation completed the call or job.
pub const CANCELLED: &str = "cancelled";
/// A tool handler panicked and was isolated.
pub const TOOL_PANIC: &str = "tool_panic";
/// No executor accepted the background job.
pub const SPAWN_FAILED: &str = "spawn_failed";
/// A subagent tool was invoked without a usable host.
pub const SUBAGENT_UNAVAILABLE: &str = "subagent_unavailable";
/// The host refused to spawn a subagent child thread.
pub const SUBAGENT_SPAWN_FAILED: &str = "subagent_spawn_failed";
/// A subagent child ended with an error.
pub const SUBAGENT_FAILED: &str = "subagent_failed";
/// A fake shell script failed.
pub const FAKE_SHELL_FAILED: &str = "fake_shell_failed";
