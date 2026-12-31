//! Test-only black-box memory benchmark runner over the real Agos kernel.
//!
//! Spec: docs/architecture/repository.md, docs/architecture/memory-store.md,
//! docs/architecture/memory-retrieval.md
//!
//! The runner drives real `agos-kernel` Bots/Threads with scripted replay for
//! write traces and pre-eval read steps, calls the real OpenAI-compatible
//! model only for the read trace eval turn, executes deterministic fake world
//! tools, and grades only the final assistant output text. Memory baselines
//! (`no`/`naive`/`oracle`) stay on the public hook boundary configured through
//! `KernelConfig`; no product memory behavior is implemented here.

#![forbid(unsafe_code)]

pub mod case;
pub mod driver;
pub mod grade;
pub mod judge;
pub mod memory;
pub mod report;
pub mod retry;
pub mod runner;
pub mod tools;
pub mod world;

/// Default per-turn wait timeout in seconds.
///
/// Covers the default six-retry budget even when every retry waits on a 30s
/// `Retry-After` or the 1.2x jittered backoff ceiling (worst case 6 x 36s =
/// 216s, actual default worst sequence 186s), with headroom for request
/// latency. Overridable with `--timeout-secs`.
pub const DEFAULT_TIMEOUT_SECS: u64 = 240;

pub use case::{
    Case, DEFAULT_MAX_TOOL_STEPS, LoadError, load_case_file, load_cases_dir, select_cases,
};
pub use driver::{BenchDriver, ScriptedResponse, ScriptedToolCall};
pub use grade::{EmptyGradingPolicy, GradeOutcome, Status, grade_output};
pub use judge::{
    DriverJudgeClient, JUDGE_MAX_REASON_CHARS, JudgeClient, JudgePrompt, JudgeStatus, JudgeVerdict,
    LlmJudgeResult, build_judge_prompt, judge_model_input, parse_judge_response, run_llm_judge,
};
pub use memory::{
    MemoryBackend, MemoryContextHook, MemoryMode, NAIVE_MEMORY_HEADER, REAL_MEMORY_UNAVAILABLE,
    connect_real_memory,
};
pub use report::{CaseResult, LlmJudgeSummary, RunReport, Summary, render_markdown, write_reports};
pub use retry::{
    DEFAULT_MAX_RETRIES, DEFAULT_RETRY_BASE_MS, DEFAULT_RETRY_MAX_AFTER_MS,
    DEFAULT_RETRY_MAX_DELAY_MS, ModelErrorInfo, RetryAttemptRecord, RetryPolicy, RetrySleeper,
    ThreadSleeper, is_retryable_error,
};
pub use runner::{
    CaseConfig, DEFAULT_MAX_TOOL_CALLS_PER_STEP, EvalMode, JudgeMode, run_case, run_cases,
};
pub use tools::{ToolCallLog, ToolPhase, ToolState};
pub use world::World;
