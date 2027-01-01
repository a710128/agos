//! Test-only black-box memory benchmark runner over the real Agos kernel.
//!
//! Spec: docs/architecture/testing.md, docs/architecture/repository.md,
//! bench/memory/README.md
//!
//! The runner drives real `agos-kernel` Bots/Threads with scripted playback for
//! write traces and pre-eval read steps, calls the real OpenAI-compatible
//! model only for the read trace eval turn, executes deterministic world tools,
//! wires the real `MemorySubsystem` for the `real` baseline, and grades only
//! the final assistant output text.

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
pub use memory::{InternalDriver, InternalStats, MemoryMode, NAIVE_MEMORY_HEADER};
pub use report::{
    CaseResult, LlmJudgeSummary, MemoryContextStats, RunReport, Summary, TurnMemoryContextStats,
    redact, render_markdown, write_reports,
};
pub use retry::{
    DEFAULT_MAX_RETRIES, DEFAULT_RETRY_BASE_MS, DEFAULT_RETRY_JITTER_FRACTION,
    DEFAULT_RETRY_MAX_AFTER_MS, DEFAULT_RETRY_MAX_DELAY_MS, ModelErrorInfo, RetryAttemptRecord,
    RetryPolicy, RetrySleeper, ThreadSleeper, is_retryable_error,
};
pub use runner::{
    CaseConfig, DEFAULT_MAX_TOOL_CALLS_PER_STEP, EvalMode, JudgeMode, run_case, run_cases,
};
pub use tools::{ToolCallLog, ToolPhase, tool_definition};
pub use world::World;
