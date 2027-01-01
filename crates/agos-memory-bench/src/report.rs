//! JSON and Markdown report generation.
//!
//! Spec: docs/architecture/testing.md, bench/memory/README.md

use std::fs;
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::Value;

use crate::judge::LlmJudgeResult;
use crate::retry::{ModelErrorInfo, RetryAttemptRecord};
use crate::tools::ToolCallLog;

/// Non-scoring observation of injected `<agos_memory_context>` sizes.
///
/// `lines` is the line count, `chars` is the Unicode scalar count of the full
/// rendered block (including tags), and `tokens_est = ceil(chars / 4)`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct MemoryContextStats {
    /// Number of generated memory context blocks.
    pub calls: u64,
    /// Total lines across generated blocks.
    pub total_lines: u64,
    /// Average lines per generated block.
    pub avg_lines: f64,
    /// Maximum lines in one generated block.
    pub max_lines: u64,
    /// Total characters across generated blocks.
    pub total_chars: u64,
    /// Average characters per generated block.
    pub avg_chars: f64,
    /// Maximum characters in one generated block.
    pub max_chars: u64,
    /// Total estimated tokens across generated blocks.
    pub total_tokens_est: u64,
    /// Average estimated tokens per generated block.
    pub avg_tokens_est: f64,
    /// Maximum estimated tokens in one generated block.
    pub max_tokens_est: u64,
}

impl MemoryContextStats {
    /// Build one observation aggregate from totals and maxima.
    #[allow(clippy::too_many_arguments)]
    pub fn from_totals(
        calls: u64,
        total_lines: u64,
        max_lines: u64,
        total_chars: u64,
        max_chars: u64,
        total_tokens_est: u64,
        max_tokens_est: u64,
    ) -> Self {
        Self {
            calls,
            total_lines,
            avg_lines: average(total_lines, calls),
            max_lines,
            total_chars,
            avg_chars: average(total_chars, calls),
            max_chars,
            total_tokens_est,
            avg_tokens_est: average(total_tokens_est, calls),
            max_tokens_est,
        }
    }

    fn merge_totals(&mut self, other: &Self) {
        self.calls = self.calls.saturating_add(other.calls);
        self.total_lines = self.total_lines.saturating_add(other.total_lines);
        self.max_lines = self.max_lines.max(other.max_lines);
        self.total_chars = self.total_chars.saturating_add(other.total_chars);
        self.max_chars = self.max_chars.max(other.max_chars);
        self.total_tokens_est = self.total_tokens_est.saturating_add(other.total_tokens_est);
        self.max_tokens_est = self.max_tokens_est.max(other.max_tokens_est);
    }

    fn finalize(&mut self) {
        self.avg_lines = average(self.total_lines, self.calls);
        self.avg_chars = average(self.total_chars, self.calls);
        self.avg_tokens_est = average(self.total_tokens_est, self.calls);
    }
}

/// Non-scoring per-root-turn dynamic memory context materialization stats plus
/// per-request carried requests.
///
/// `turns` counts materialized root turns, `renders` counts non-empty dynamic
/// blocks rendered, and `sent_calls` counts model requests that actually
/// carried the dynamic block. All size averages/maxima are over `renders`.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct TurnMemoryContextStats {
    /// Materialized root turns (including empty snapshots).
    pub turns: u64,
    /// Non-empty dynamic memory context blocks rendered.
    pub renders: u64,
    /// Model requests that carried the dynamic memory context block.
    pub sent_calls: u64,
    /// Total lines across rendered blocks.
    pub total_lines: u64,
    /// Average lines per rendered block.
    pub avg_lines: f64,
    /// Maximum lines in one rendered block.
    pub max_lines: u64,
    /// Total characters across rendered blocks.
    pub total_chars: u64,
    /// Average characters per rendered block.
    pub avg_chars: f64,
    /// Maximum characters in one rendered block.
    pub max_chars: u64,
    /// Total estimated tokens across rendered blocks.
    pub total_tokens_est: u64,
    /// Average estimated tokens per rendered block.
    pub avg_tokens_est: f64,
    /// Maximum estimated tokens in one rendered block.
    pub max_tokens_est: u64,
}

impl TurnMemoryContextStats {
    /// Build one per-turn observation aggregate from totals and maxima.
    #[allow(clippy::too_many_arguments)]
    pub fn from_totals(
        turns: u64,
        renders: u64,
        sent_calls: u64,
        total_lines: u64,
        max_lines: u64,
        total_chars: u64,
        max_chars: u64,
        total_tokens_est: u64,
        max_tokens_est: u64,
    ) -> Self {
        Self {
            turns,
            renders,
            sent_calls,
            total_lines,
            avg_lines: average(total_lines, renders),
            max_lines,
            total_chars,
            avg_chars: average(total_chars, renders),
            max_chars,
            total_tokens_est,
            avg_tokens_est: average(total_tokens_est, renders),
            max_tokens_est,
        }
    }

    fn merge_totals(&mut self, other: &Self) {
        self.turns = self.turns.saturating_add(other.turns);
        self.renders = self.renders.saturating_add(other.renders);
        self.sent_calls = self.sent_calls.saturating_add(other.sent_calls);
        self.total_lines = self.total_lines.saturating_add(other.total_lines);
        self.max_lines = self.max_lines.max(other.max_lines);
        self.total_chars = self.total_chars.saturating_add(other.total_chars);
        self.max_chars = self.max_chars.max(other.max_chars);
        self.total_tokens_est = self.total_tokens_est.saturating_add(other.total_tokens_est);
        self.max_tokens_est = self.max_tokens_est.max(other.max_tokens_est);
    }

    fn finalize(&mut self) {
        self.avg_lines = average(self.total_lines, self.renders);
        self.avg_chars = average(self.total_chars, self.renders);
        self.avg_tokens_est = average(self.total_tokens_est, self.renders);
    }
}

fn average(total: u64, calls: u64) -> f64 {
    if calls == 0 {
        0.0
    } else {
        total as f64 / calls as f64
    }
}

/// One case x memory mode result.
#[derive(Debug, Clone, Serialize)]
pub struct CaseResult {
    /// Case identifier.
    pub case_id: String,
    /// Case memory type (grouping only).
    pub memory_type: String,
    /// Case quadrant (grouping only).
    pub quadrant: String,
    /// Selected memory baseline.
    pub mode: String,
    /// Model name used for the eval turn.
    pub model: String,
    /// PASS / FAIL / ERROR / MANUAL / SKIPPED / UNSUPPORTED.
    pub status: String,
    /// Missing must_include needles.
    pub missing_include: Vec<String>,
    /// Matched must_exclude needles.
    pub hit_exclude: Vec<String>,
    /// Manual review rubric.
    pub manual_rubric: String,
    /// Final assistant output text of the read eval turn.
    pub final_output: String,
    /// Tool call summaries.
    pub tool_calls: Vec<ToolCallLog>,
    /// Total recorded tool calls across all phases.
    pub tool_call_count: usize,
    /// Recorded tool calls during the eval phase.
    pub eval_tool_call_count: usize,
    /// Wall-clock duration in milliseconds.
    pub duration_ms: u64,
    /// Error text for ERROR runs (provider/runner errors, never grading FAIL).
    pub error: Option<String>,
    /// Skip/unsupported reason.
    pub reason: Option<String>,
    /// Runtime read thread identifier.
    pub read_thread_id: Option<String>,
    /// Runtime write thread identifiers.
    pub write_thread_ids: Vec<String>,
    /// Temporary home path when `--keep-tmp` is set.
    pub temp_home: Option<String>,
    /// Final deterministic world snapshot.
    pub final_world: Option<Value>,
    /// Total retry sleeps performed across live eval model calls in the case
    /// (cumulative case-level count, not a per-call attempt count).
    pub retry_attempts: u32,
    /// Failed live eval model attempts in chronological attempt order, kept
    /// even when a later attempt succeeds.
    pub retry_events: Vec<RetryAttemptRecord>,
    /// Maximum attempts made by any single logical live eval model call (`0`
    /// when no live eval model call ran).
    pub max_attempts_per_call: u32,
    /// Structured terminal live eval model error metadata, if any.
    pub model_error: Option<ModelErrorInfo>,
    /// Optional real-memory background driver label (`stub` / `live-rig`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_backend: Option<String>,
    /// Internal background model calls in real memory mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub internal_model_calls: Option<u32>,
    /// Internal background retry sleeps in real memory mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub internal_retries: Option<u32>,
    /// Internal background tool calls in real memory mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub internal_tool_calls: Option<u32>,
    /// Internal background tool steps in real memory mode.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub internal_tool_steps: Option<u32>,
    /// Non-scoring observation of per-request sent memory context sizes (real mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_context: Option<MemoryContextStats>,
    /// Non-scoring observation of per-root-turn rendered memory context stats.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_context_turns: Option<TurnMemoryContextStats>,
    /// Non-scoring observation of per-request sent static memory usage system prompt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<MemoryContextStats>,
    /// Optional LLM rubric judge verdict (present only with `--llm-judge`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub llm_judge: Option<LlmJudgeResult>,
}

impl CaseResult {
    /// Construct an early SKIPPED/UNSUPPORTED/ERROR result without running.
    pub fn early(
        case: &crate::case::Case,
        mode: &str,
        model: &str,
        status: crate::grade::Status,
        message: String,
        is_error: bool,
    ) -> Self {
        Self {
            case_id: case.id.clone(),
            memory_type: case.memory_type.clone(),
            quadrant: case.quadrant.clone(),
            mode: mode.to_owned(),
            model: model.to_owned(),
            status: status.as_str().to_owned(),
            missing_include: Vec::new(),
            hit_exclude: Vec::new(),
            manual_rubric: case.grading.manual_rubric.clone(),
            final_output: String::new(),
            tool_calls: Vec::new(),
            tool_call_count: 0,
            eval_tool_call_count: 0,
            duration_ms: 0,
            error: is_error.then_some(message.clone()),
            reason: (!is_error).then_some(message),
            read_thread_id: None,
            write_thread_ids: Vec::new(),
            temp_home: None,
            final_world: None,
            retry_attempts: 0,
            retry_events: Vec::new(),
            max_attempts_per_call: 0,
            model_error: None,
            memory_backend: None,
            internal_model_calls: None,
            internal_retries: None,
            internal_tool_calls: None,
            internal_tool_steps: None,
            memory_context: None,
            memory_context_turns: None,
            system_prompt: None,
            llm_judge: None,
        }
    }

    /// Attach an LLM judge result.
    pub fn with_llm_judge(mut self, llm_judge: Option<LlmJudgeResult>) -> Self {
        self.llm_judge = llm_judge;
        self
    }
}

/// Aggregate LLM judge counts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct LlmJudgeSummary {
    /// Judge PASS count.
    pub pass: usize,
    /// Judge FAIL count.
    pub fail: usize,
    /// Judge ERROR count.
    pub error: usize,
    /// Judge SKIPPED count.
    pub skipped: usize,
    /// Total judged case results.
    pub total: usize,
}

/// Aggregate count summary.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Summary {
    /// Total results.
    pub total: usize,
    /// PASS count.
    pub passed: usize,
    /// FAIL count.
    pub failed: usize,
    /// ERROR count.
    pub errors: usize,
    /// MANUAL count.
    pub manual: usize,
    /// SKIPPED count.
    pub skipped: usize,
    /// UNSUPPORTED count.
    pub unsupported: usize,
    /// Non-scoring aggregate memory context size observation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_context: Option<MemoryContextStats>,
    /// Non-scoring aggregate per-root-turn memory context observation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_context_turns: Option<TurnMemoryContextStats>,
    /// Non-scoring aggregate static memory usage system prompt observation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<MemoryContextStats>,
    /// LLM judge counts (present only when the judge was enabled).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub llm_judge: Option<LlmJudgeSummary>,
}

impl Summary {
    /// Compute summary counts from results.
    pub fn from_results(results: &[CaseResult]) -> Self {
        let mut summary = Self {
            total: results.len(),
            ..Self::default()
        };
        let mut judge = LlmJudgeSummary::default();
        let mut judge_enabled = false;
        let mut memory_context = MemoryContextStats::default();
        let mut memory_context_seen = false;
        let mut turn_context = TurnMemoryContextStats::default();
        let mut turn_context_seen = false;
        let mut system_prompt = MemoryContextStats::default();
        let mut system_prompt_seen = false;
        for result in results {
            match result.status.as_str() {
                "PASS" => summary.passed += 1,
                "FAIL" => summary.failed += 1,
                "ERROR" => summary.errors += 1,
                "MANUAL" => summary.manual += 1,
                "SKIPPED" => summary.skipped += 1,
                "UNSUPPORTED" => summary.unsupported += 1,
                _ => {}
            }
            if let Some(observed) = &result.memory_context {
                memory_context_seen = true;
                memory_context.merge_totals(observed);
            }
            if let Some(observed) = &result.memory_context_turns {
                turn_context_seen = true;
                turn_context.merge_totals(observed);
            }
            if let Some(observed) = &result.system_prompt {
                system_prompt_seen = true;
                system_prompt.merge_totals(observed);
            }
            if let Some(llm_judge) = &result.llm_judge {
                judge_enabled = true;
                judge.total += 1;
                match llm_judge.status.as_str() {
                    "PASS" => judge.pass += 1,
                    "FAIL" => judge.fail += 1,
                    "ERROR" => judge.error += 1,
                    "SKIPPED" => judge.skipped += 1,
                    _ => {}
                }
            }
        }
        if judge_enabled {
            summary.llm_judge = Some(judge);
        }
        if memory_context_seen {
            memory_context.finalize();
            summary.memory_context = Some(memory_context);
        }
        if turn_context_seen {
            turn_context.finalize();
            summary.memory_context_turns = Some(turn_context);
        }
        if system_prompt_seen {
            system_prompt.finalize();
            summary.system_prompt = Some(system_prompt);
        }
        summary
    }
}

/// Full run report.
#[derive(Debug, Clone, Serialize)]
pub struct RunReport {
    /// Selected memory baseline label.
    pub mode: String,
    /// Eval model name.
    pub model: String,
    /// OpenAI-compatible base URL.
    pub base_url: String,
    /// Whether the eval turn was skipped (`--no-live`).
    pub no_live: bool,
    /// Start time in Unix milliseconds.
    pub started_at_unix_ms: u64,
    /// Total duration in milliseconds.
    pub duration_ms: u64,
    /// Per-case results.
    pub results: Vec<CaseResult>,
    /// Aggregate summary.
    pub summary: Summary,
    /// Real memory background driver label when mode is real.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub real_memory_driver: Option<String>,
    /// Judge model identifier when `--llm-judge` was enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub judge_model: Option<String>,
    /// Judge base URL when `--llm-judge` was enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub judge_base_url: Option<String>,
}

impl RunReport {
    /// Construct a report with computed summary.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        mode: String,
        model: String,
        base_url: String,
        no_live: bool,
        started_at_unix_ms: u64,
        duration_ms: u64,
        results: Vec<CaseResult>,
    ) -> Self {
        let summary = Summary::from_results(&results);
        Self {
            mode,
            model,
            base_url,
            no_live,
            started_at_unix_ms,
            duration_ms,
            results,
            summary,
            real_memory_driver: None,
            judge_model: None,
            judge_base_url: None,
        }
    }

    /// Record real memory background driver label.
    pub fn with_real_memory_driver(mut self, label: String) -> Self {
        self.real_memory_driver = Some(label);
        self
    }

    /// Record judge model configuration and compute judge counts over every
    /// result; results without a `llm_judge` value count as SKIPPED so the
    /// judge total always matches the case total when the judge is enabled.
    pub fn with_judge_config(mut self, model: String, base_url: String) -> Self {
        self.judge_model = Some(model);
        self.judge_base_url = Some(base_url);
        let mut judge = LlmJudgeSummary {
            total: self.results.len(),
            ..LlmJudgeSummary::default()
        };
        for result in &self.results {
            match result
                .llm_judge
                .as_ref()
                .map(|result| result.status.as_str())
            {
                Some("PASS") => judge.pass += 1,
                Some("FAIL") => judge.fail += 1,
                Some("ERROR") => judge.error += 1,
                _ => judge.skipped += 1,
            }
        }
        self.summary.llm_judge = Some(judge);
        self
    }
}

/// Write `report.json` and `report.md` into `out_dir` and return both paths.
pub fn write_reports(
    out_dir: &Path,
    report: &RunReport,
    secret: Option<&str>,
) -> Result<(PathBuf, PathBuf), String> {
    fs::create_dir_all(out_dir).map_err(|error| {
        format!(
            "failed to create report directory {}: {error}",
            out_dir.display()
        )
    })?;
    let json_path = out_dir.join("report.json");
    let md_path = out_dir.join("report.md");

    let json = serde_json::to_string_pretty(report)
        .map_err(|error| format!("failed to serialize report: {error}"))?;
    let json = redact(&json, secret);
    fs::write(&json_path, json)
        .map_err(|error| format!("failed to write {}: {error}", json_path.display()))?;

    let markdown = redact(&render_markdown(report), secret);
    fs::write(&md_path, markdown)
        .map_err(|error| format!("failed to write {}: {error}", md_path.display()))?;
    Ok((json_path, md_path))
}

/// Replace an accidental secret occurrence in generated report text.
pub fn redact(text: &str, secret: Option<&str>) -> String {
    match secret {
        Some(secret) if !secret.is_empty() => text.replace(secret, "[REDACTED]"),
        _ => text.to_owned(),
    }
}

fn judge_summary(reason: &str, limit: usize) -> String {
    if reason.chars().count() <= limit {
        return reason.replace('\n', " ");
    }
    let mut out: String = reason.chars().take(limit).collect();
    out.push('…');
    out.replace('\n', " ")
}

fn md_cell(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

/// Render the Markdown report summary and per-case details.
pub fn render_markdown(report: &RunReport) -> String {
    let mut out = String::new();
    out.push_str("# Agos Memory Benchmark Report\n\n");
    out.push_str(&format!("- Mode: `{}`\n", report.mode));
    out.push_str(&format!("- Model: `{}`\n", report.model));
    out.push_str(&format!("- Base URL: `{}`\n", report.base_url));
    if let Some(driver) = &report.real_memory_driver {
        out.push_str(&format!("- Real memory background driver: `{driver}`\n"));
    }
    if let Some(judge_model) = &report.judge_model {
        out.push_str(&format!("- LLM judge model: `{judge_model}`\n"));
    }
    if let Some(judge_base_url) = &report.judge_base_url {
        out.push_str(&format!("- LLM judge base URL: `{judge_base_url}`\n"));
    }
    out.push_str(&format!("- No-live: `{}`\n", report.no_live));
    out.push_str(&format!(
        "- Started (unix ms): `{}`\n",
        report.started_at_unix_ms
    ));
    out.push_str(&format!("- Duration: `{}` ms\n\n", report.duration_ms));

    out.push_str("## Summary\n\n");
    out.push_str("| Status | Count |\n| --- | ---: |\n");
    out.push_str(&format!("| PASS | {} |\n", report.summary.passed));
    out.push_str(&format!("| FAIL | {} |\n", report.summary.failed));
    out.push_str(&format!("| ERROR | {} |\n", report.summary.errors));
    out.push_str(&format!("| MANUAL | {} |\n", report.summary.manual));
    out.push_str(&format!("| SKIPPED | {} |\n", report.summary.skipped));
    out.push_str(&format!(
        "| UNSUPPORTED | {} |\n",
        report.summary.unsupported
    ));
    out.push_str(&format!("| Total | {} |\n\n", report.summary.total));

    if let Some(observed) = &report.summary.memory_context {
        out.push_str("### Memory Context Observation (non-scoring)\n\n");
        out.push_str("Observed size of injected `<agos_memory_context>` blocks; not used for grading, status, or exit code. `lines` = line count, `chars` = Unicode scalar count (including tags), `tokens_est` = ceil(chars / 4).\n\n");
        out.push_str("| Metric | Value |\n| --- | ---: |\n");
        out.push_str(&format!("| Calls | {} |\n", observed.calls));
        out.push_str(&format!(
            "| Lines (avg / max) | {:.2} / {} |\n",
            observed.avg_lines, observed.max_lines
        ));
        out.push_str(&format!(
            "| Chars (avg / max) | {:.2} / {} |\n",
            observed.avg_chars, observed.max_chars
        ));
        out.push_str(&format!(
            "| Tokens est (avg / max) | {:.2} / {} |\n\n",
            observed.avg_tokens_est, observed.max_tokens_est
        ));
    }

    if let Some(observed) = &report.summary.memory_context_turns {
        out.push_str("### Memory Context Turn Observation (non-scoring)\n\n");
        out.push_str("Per-root-turn dynamic memory context materialization vs per-request carry; not used for grading, status, or exit code. Size metrics are over rendered non-empty blocks; `tokens_est` = ceil(chars / 4).\n\n");
        out.push_str("| Metric | Value |\n| --- | ---: |\n");
        out.push_str(&format!("| Turns | {} |\n", observed.turns));
        out.push_str(&format!("| Renders | {} |\n", observed.renders));
        out.push_str(&format!("| Sent requests | {} |\n", observed.sent_calls));
        out.push_str(&format!(
            "| Lines (avg / max) | {:.2} / {} |\n",
            observed.avg_lines, observed.max_lines
        ));
        out.push_str(&format!(
            "| Chars (avg / max) | {:.2} / {} |\n",
            observed.avg_chars, observed.max_chars
        ));
        out.push_str(&format!(
            "| Tokens est (avg / max) | {:.2} / {} |\n\n",
            observed.avg_tokens_est, observed.max_tokens_est
        ));
    }

    if let Some(observed) = &report.summary.system_prompt {
        out.push_str("### System Prompt Observation (non-scoring)\n\n");
        out.push_str("Observed size of the static `<agos_memory_usage>` system section sent per model request; not used for grading, status, or exit code. `lines` = line count, `chars` = Unicode scalar count (including tags), `tokens_est` = ceil(chars / 4).\n\n");
        out.push_str("| Metric | Value |\n| --- | ---: |\n");
        out.push_str(&format!("| Calls | {} |\n", observed.calls));
        out.push_str(&format!(
            "| Lines (avg / max) | {:.2} / {} |\n",
            observed.avg_lines, observed.max_lines
        ));
        out.push_str(&format!(
            "| Chars (avg / max) | {:.2} / {} |\n",
            observed.avg_chars, observed.max_chars
        ));
        out.push_str(&format!(
            "| Tokens est (avg / max) | {:.2} / {} |\n\n",
            observed.avg_tokens_est, observed.max_tokens_est
        ));
    }

    if let Some(judge) = &report.summary.llm_judge {
        out.push_str("### LLM Judge Summary\n\n");
        out.push_str("| Judge Status | Count |\n| --- | ---: |\n");
        out.push_str(&format!("| PASS | {} |\n", judge.pass));
        out.push_str(&format!("| FAIL | {} |\n", judge.fail));
        out.push_str(&format!("| ERROR | {} |\n", judge.error));
        out.push_str(&format!("| SKIPPED | {} |\n", judge.skipped));
        out.push_str(&format!("| Total | {} |\n\n", judge.total));
    }

    out.push_str("## Results\n\n");
    let judge_enabled = report.summary.llm_judge.is_some();
    if judge_enabled {
        out.push_str(
            "| Case | Type | Quadrant | Mode | Status | Missing include | Hit exclude | Judge | Judge reason | Duration (ms) |\n",
        );
        out.push_str("| --- | --- | --- | --- | --- | --- | --- | --- | --- | ---: |\n");
    } else {
        out.push_str(
            "| Case | Type | Quadrant | Mode | Status | Missing include | Hit exclude | Duration (ms) |\n",
        );
        out.push_str("| --- | --- | --- | --- | --- | --- | --- | ---: |\n");
    }
    for result in &report.results {
        if judge_enabled {
            let (judge_status, judge_reason) = match &result.llm_judge {
                Some(judge) => (judge.status.clone(), judge_summary(&judge.reason, 120)),
                None => (String::new(), String::new()),
            };
            out.push_str(&format!(
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |\n",
                md_cell(&result.case_id),
                md_cell(&result.memory_type),
                md_cell(&result.quadrant),
                md_cell(&result.mode),
                md_cell(&result.status),
                md_cell(&result.missing_include.join(", ")),
                md_cell(&result.hit_exclude.join(", ")),
                md_cell(&judge_status),
                md_cell(&judge_reason),
                result.duration_ms,
            ));
        } else {
            out.push_str(&format!(
                "| {} | {} | {} | {} | {} | {} | {} | {} |\n",
                md_cell(&result.case_id),
                md_cell(&result.memory_type),
                md_cell(&result.quadrant),
                md_cell(&result.mode),
                md_cell(&result.status),
                md_cell(&result.missing_include.join(", ")),
                md_cell(&result.hit_exclude.join(", ")),
                result.duration_ms,
            ));
        }
    }

    out.push_str("\n## Case details\n\n");
    for result in &report.results {
        out.push_str(&format!("### {} — {}\n\n", result.case_id, result.status));
        out.push_str(&format!(
            "- Type / Quadrant: {} / {}\n",
            result.memory_type, result.quadrant
        ));
        out.push_str(&format!(
            "- Mode / Model: {} / {}\n",
            result.mode, result.model
        ));
        if let Some(backend) = &result.memory_backend {
            out.push_str(&format!("- Memory backend: {backend}\n"));
        }
        if let (Some(calls), Some(retries), Some(tools), Some(steps)) = (
            result.internal_model_calls,
            result.internal_retries,
            result.internal_tool_calls,
            result.internal_tool_steps,
        ) {
            out.push_str(&format!(
                "- Internal background stats: model_calls={calls}, retries={retries}, tool_calls={tools}, tool_steps={steps}\n"
            ));
        }
        if let Some(observed) = &result.memory_context {
            out.push_str(&format!(
                "- Memory context observation (non-scoring): calls={}, avg_lines={:.2}, max_lines={}, avg_chars={:.2}, max_chars={}, avg_tokens_est={:.2}, max_tokens_est={}\n",
                observed.calls,
                observed.avg_lines,
                observed.max_lines,
                observed.avg_chars,
                observed.max_chars,
                observed.avg_tokens_est,
                observed.max_tokens_est,
            ));
        }
        if let Some(observed) = &result.memory_context_turns {
            out.push_str(&format!(
                "- Memory turn observation (non-scoring): turns={}, renders={}, sent_requests={}, avg_lines={:.2}, max_lines={}, avg_chars={:.2}, max_chars={}, avg_tokens_est={:.2}, max_tokens_est={}\n",
                observed.turns,
                observed.renders,
                observed.sent_calls,
                observed.avg_lines,
                observed.max_lines,
                observed.avg_chars,
                observed.max_chars,
                observed.avg_tokens_est,
                observed.max_tokens_est,
            ));
        }
        if let Some(observed) = &result.system_prompt {
            out.push_str(&format!(
                "- System prompt observation (non-scoring): calls={}, avg_lines={:.2}, max_lines={}, avg_chars={:.2}, max_chars={}, avg_tokens_est={:.2}, max_tokens_est={}\n",
                observed.calls,
                observed.avg_lines,
                observed.max_lines,
                observed.avg_chars,
                observed.max_chars,
                observed.avg_tokens_est,
                observed.max_tokens_est,
            ));
        }
        if let Some(error) = &result.error {
            out.push_str(&format!("- Error: {error}\n"));
        }
        if let Some(model_error) = &result.model_error {
            out.push_str(&format!(
                "- Model error: attempts={}, http_status={:?}, agos_code={:?}, provider_code={:?}, retryable={}, retry_after_ms={:?}, timeout={}, retry_exhausted={}, message={}\n",
                model_error.attempts,
                model_error.http_status,
                model_error.agos_code,
                model_error.provider_code,
                model_error.retryable,
                model_error.retry_after_ms,
                model_error.timeout,
                model_error.retry_exhausted,
                model_error.message,
            ));
        }
        if result.retry_attempts > 0 {
            out.push_str(&format!("- Retry attempts: {}\n", result.retry_attempts));
        }
        if result.max_attempts_per_call > 0 {
            out.push_str(&format!(
                "- Max attempts per call: {}\n",
                result.max_attempts_per_call
            ));
        }
        for event in &result.retry_events {
            out.push_str(&format!(
                "- Retry event: call={} attempt={} kind={} agos_code={:?} http_status={:?} provider_code={:?} retryable={} timeout={} rate_limited={} network_error={} retried={} retry_delay_ms={:?} retry_after_ms={:?} message={}\n",
                event.call_index,
                event.attempt,
                event.kind,
                event.agos_code,
                event.http_status,
                event.provider_code,
                event.retryable,
                event.timeout,
                event.rate_limited,
                event.network_error,
                event.retried,
                event.retry_delay_ms,
                event.retry_after_ms,
                event.message,
            ));
        }
        if let Some(reason) = &result.reason {
            out.push_str(&format!("- Reason: {reason}\n"));
        }
        if let Some(judge) = &result.llm_judge {
            out.push_str(&format!(
                "- LLM judge: {} (model={}, attempts={})",
                judge.status, judge.model, judge.attempts
            ));
            if !judge.reason.is_empty() {
                out.push_str(&format!(" — {}", judge_summary(&judge.reason, 300)));
            }
            if let Some(error) = &judge.error {
                out.push_str(&format!(" — error: {}", judge_summary(error, 300)));
            }
            out.push('\n');
        }
        if !result.missing_include.is_empty() {
            out.push_str(&format!(
                "- Missing must_include: {}\n",
                result.missing_include.join(", ")
            ));
        }
        if !result.hit_exclude.is_empty() {
            out.push_str(&format!(
                "- Hit must_exclude: {}\n",
                result.hit_exclude.join(", ")
            ));
        }
        if let Some(read_thread) = &result.read_thread_id {
            out.push_str(&format!("- Read thread: `{read_thread}`\n"));
        }
        if !result.write_thread_ids.is_empty() {
            out.push_str(&format!(
                "- Write threads: {}\n",
                result
                    .write_thread_ids
                    .iter()
                    .map(|id| format!("`{id}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        out.push_str(&format!("- Manual rubric: {}\n", result.manual_rubric));
        out.push_str(&format!(
            "- Tool calls: {} (eval: {})\n",
            result.tool_call_count, result.eval_tool_call_count
        ));
        for call in &result.tool_calls {
            out.push_str(&format!(
                "  - [{}] `{}` `{}` -> {}\n",
                call.phase,
                call.name,
                call.input,
                call.result.replace('\n', " ")
            ));
        }
        out.push_str("- Final assistant output:\n\n");
        out.push_str("~~~text\n");
        out.push_str(&result.final_output);
        if !result.final_output.ends_with('\n') {
            out.push('\n');
        }
        out.push_str("~~~\n\n");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::case::Case;
    use crate::grade::Status;

    fn sample_case() -> Case {
        serde_json::from_str(
            r#"{
              "schema_version": 2,
              "id": "RULES-W-SHOULD-99",
              "memory_type": "RULES",
              "quadrant": "W-SHOULD",
              "traces": [
                {"id":"W1","role":"write","bot":"bot_a","thread":"w","steps":[
                  {"role":"user","text":"u"},{"role":"assistant","text":"a"}
                ]},
                {"id":"R1","role":"read","bot":"bot_a","thread":"r","steps":[],
                 "eval_turn":{"user":"q"}}
              ],
              "grading": {"must_include":[],"must_exclude":[],"manual_rubric":"r"}
            }"#,
        )
        .expect("case")
    }

    #[test]
    fn report_redacts_secret_and_renders_summary() {
        let mut result = CaseResult::early(
            &sample_case(),
            "no",
            "model",
            Status::Error,
            "failed with sk-secret-123".to_owned(),
            true,
        );
        result.duration_ms = 5;
        let report = RunReport::new(
            "no".to_owned(),
            "model".to_owned(),
            "http://127.0.0.1".to_owned(),
            true,
            1,
            5,
            vec![result],
        );
        let json = serde_json::to_string(&report).expect("json");
        assert!(json.contains("sk-secret-123"));
        assert!(!redact(&json, Some("sk-secret-123")).contains("sk-secret-123"));
        assert!(redact(&json, Some("sk-secret-123")).contains("[REDACTED]"));
        let markdown = render_markdown(&report);
        assert!(markdown.contains("## Summary"));
        assert!(markdown.contains("| ERROR | 1 |"));
        assert!(markdown.contains("Manual rubric"));
        let temp =
            std::env::temp_dir().join(format!("agos-bench-report-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&temp);
        let (json_path, md_path) =
            write_reports(&temp, &report, Some("sk-secret-123")).expect("write");
        let written = fs::read_to_string(json_path).expect("json");
        assert!(!written.contains("sk-secret-123"));
        assert!(
            fs::read_to_string(md_path)
                .expect("md")
                .contains("## Results")
        );
        let _ = fs::remove_dir_all(&temp);
    }

    #[test]
    fn memory_context_observation_aggregates_without_changing_status() {
        let mut first = CaseResult::early(
            &sample_case(),
            "real",
            "model",
            Status::Fail,
            String::new(),
            false,
        );
        first.memory_context = Some(MemoryContextStats::from_totals(2, 20, 12, 200, 120, 50, 30));
        first.memory_context_turns = Some(TurnMemoryContextStats::from_totals(
            1, 1, 2, 10, 10, 100, 100, 25, 25,
        ));
        first.system_prompt = Some(MemoryContextStats::from_totals(
            2, 20, 10, 2400, 1200, 600, 300,
        ));
        let mut second = CaseResult::early(
            &sample_case(),
            "real",
            "model",
            Status::Error,
            "boom".to_owned(),
            true,
        );
        second.memory_context = Some(MemoryContextStats::from_totals(1, 4, 4, 40, 40, 10, 10));
        second.memory_context_turns = Some(TurnMemoryContextStats::from_totals(
            2, 1, 1, 4, 4, 40, 40, 10, 10,
        ));
        second.system_prompt = Some(MemoryContextStats::from_totals(
            1, 10, 10, 1200, 1200, 300, 300,
        ));
        let report = RunReport::new(
            "real".to_owned(),
            "model".to_owned(),
            "http://127.0.0.1".to_owned(),
            true,
            1,
            5,
            vec![first, second],
        );
        assert_eq!(report.summary.failed, 1);
        assert_eq!(report.summary.errors, 1);
        assert_eq!(report.summary.passed, 0);
        let observed = report.summary.memory_context.as_ref().expect("aggregate");
        assert_eq!(observed.calls, 3);
        assert_eq!(observed.total_lines, 24);
        assert_eq!(observed.max_lines, 12);
        assert_eq!(observed.total_chars, 240);
        assert_eq!(observed.max_chars, 120);
        assert_eq!(observed.total_tokens_est, 60);
        assert_eq!(observed.max_tokens_est, 30);
        assert_eq!(observed.avg_lines, 8.0);
        assert_eq!(observed.avg_chars, 80.0);
        assert_eq!(observed.avg_tokens_est, 20.0);
        let turns = report
            .summary
            .memory_context_turns
            .as_ref()
            .expect("turn aggregate");
        assert_eq!(turns.turns, 3);
        assert_eq!(turns.renders, 2);
        assert_eq!(turns.sent_calls, 3);
        assert_eq!(turns.total_chars, 140);
        assert_eq!(turns.max_chars, 100);
        assert_eq!(turns.avg_chars, 70.0);
        let system = report
            .summary
            .system_prompt
            .as_ref()
            .expect("system aggregate");
        assert_eq!(system.calls, 3);
        assert_eq!(system.total_chars, 3600);
        assert_eq!(system.max_chars, 1200);
        assert_eq!(system.avg_chars, 1200.0);
        assert_eq!(report.summary.failed, 1);
        assert_eq!(report.summary.errors, 1);
        assert_eq!(report.summary.passed, 0);
        let markdown = render_markdown(&report);
        assert!(markdown.contains("Memory Context Observation (non-scoring)"));
        assert!(markdown.contains("| Calls | 3 |"));
        assert!(markdown.contains("| Lines (avg / max) | 8.00 / 12 |"));
        assert!(markdown.contains("avg_lines=10.00, max_lines=12"));
        assert!(markdown.contains("Memory Context Turn Observation (non-scoring)"));
        assert!(markdown.contains("| Turns | 3 |"));
        assert!(markdown.contains("| Renders | 2 |"));
        assert!(markdown.contains("| Sent requests | 3 |"));
        assert!(markdown.contains("System Prompt Observation (non-scoring)"));
        assert!(markdown.contains("turns=1, renders=1, sent_requests=2"));
        let json = serde_json::to_string(&report).expect("json");
        assert!(json.contains("\"memory_context\""));
        assert!(json.contains("\"memory_context_turns\""));
        assert!(json.contains("\"system_prompt\""));
        assert!(json.contains("\"sent_calls\""));
        assert!(json.contains("\"avg_tokens_est\""));
        assert!(json.contains("\"max_tokens_est\""));
    }
}
