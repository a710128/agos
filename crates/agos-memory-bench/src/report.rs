//! JSON and Markdown report generation.
//!
//! Spec: docs/architecture/repository.md

use std::fs;
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::Value;

use crate::judge::LlmJudgeResult;
use crate::retry::{ModelErrorInfo, RetryAttemptRecord};
use crate::tools::ToolCallLog;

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
    /// FAIL count (grading failure on model output).
    pub failed: usize,
    /// ERROR count (provider/runner errors, retry exhausted or non-retryable).
    pub errors: usize,
    /// MANUAL count.
    pub manual: usize,
    /// SKIPPED count.
    pub skipped: usize,
    /// UNSUPPORTED count.
    pub unsupported: usize,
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
            judge_model: None,
            judge_base_url: None,
        }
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

/// Render the Markdown report summary and per-case details.
pub fn render_markdown(report: &RunReport) -> String {
    let mut out = String::new();
    out.push_str("# Agos Memory Benchmark Report\n\n");
    out.push_str(&format!("- Mode: `{}`\n", report.mode));
    out.push_str(&format!("- Model: `{}`\n", report.model));
    out.push_str(&format!("- Base URL: `{}`\n", report.base_url));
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

fn md_cell(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

fn judge_summary(text: &str, max_chars: usize) -> String {
    let normalized = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.chars().count() <= max_chars {
        normalized
    } else {
        let mut truncated: String = normalized.chars().take(max_chars).collect();
        truncated.push('…');
        truncated
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markdown_and_json_redact_secret() {
        let result = CaseResult {
            case_id: "X".to_owned(),
            memory_type: "RULES".to_owned(),
            quadrant: "W-SHOULD".to_owned(),
            mode: "no".to_owned(),
            model: "m".to_owned(),
            status: "FAIL".to_owned(),
            missing_include: vec!["a".to_owned()],
            hit_exclude: Vec::new(),
            manual_rubric: "rubric".to_owned(),
            final_output: "contains sk-secret-key".to_owned(),
            tool_calls: Vec::new(),
            tool_call_count: 0,
            eval_tool_call_count: 0,
            duration_ms: 5,
            error: None,
            reason: None,
            read_thread_id: None,
            write_thread_ids: Vec::new(),
            temp_home: None,
            final_world: None,
            retry_attempts: 0,
            retry_events: Vec::new(),
            max_attempts_per_call: 0,
            model_error: None,
            llm_judge: None,
        };
        let report = RunReport::new(
            "no".to_owned(),
            "m".to_owned(),
            "http://localhost".to_owned(),
            true,
            0,
            5,
            vec![result],
        );
        assert_eq!(report.summary.failed, 1);
        let rendered = render_markdown(&report);
        assert!(rendered.contains("### X — FAIL"));
        assert!(!redact(&rendered, Some("sk-secret-key")).contains("sk-secret-key"));
        let json = serde_json::to_string(&report).expect("json");
        assert!(!redact(&json, Some("sk-secret-key")).contains("sk-secret-key"));
        // Without --llm-judge the judge fields are omitted for compatibility.
        assert!(!json.contains("llm_judge"));
        assert!(!rendered.contains("LLM Judge"));
        assert!(!rendered.contains("Judge reason"));
    }

    fn judge_case_result(id: &str, judge: Option<LlmJudgeResult>) -> CaseResult {
        CaseResult {
            case_id: id.to_owned(),
            memory_type: "RULES".to_owned(),
            quadrant: "R-SHOULD".to_owned(),
            mode: "no".to_owned(),
            model: "m".to_owned(),
            status: "MANUAL".to_owned(),
            missing_include: Vec::new(),
            hit_exclude: Vec::new(),
            manual_rubric: "rubric".to_owned(),
            final_output: "answer".to_owned(),
            tool_calls: Vec::new(),
            tool_call_count: 0,
            eval_tool_call_count: 0,
            duration_ms: 5,
            error: None,
            reason: None,
            read_thread_id: None,
            write_thread_ids: Vec::new(),
            temp_home: None,
            final_world: None,
            retry_attempts: 0,
            retry_events: Vec::new(),
            max_attempts_per_call: 0,
            model_error: None,
            llm_judge: judge,
        }
    }

    #[test]
    fn judge_fields_render_in_json_and_markdown_summary() {
        let report = RunReport::new(
            "no".to_owned(),
            "m".to_owned(),
            "http://localhost".to_owned(),
            false,
            0,
            5,
            vec![
                judge_case_result(
                    "A",
                    Some(LlmJudgeResult::verdict(
                        crate::judge::JudgeStatus::Pass,
                        "先给结论".to_owned(),
                        "judge-m",
                        1,
                    )),
                ),
                judge_case_result(
                    "B",
                    Some(LlmJudgeResult::verdict(
                        crate::judge::JudgeStatus::Fail,
                        "未先给结论".to_owned(),
                        "judge-m",
                        2,
                    )),
                ),
                judge_case_result(
                    "C",
                    Some(LlmJudgeResult::error(
                        "judge-m",
                        3,
                        "parse failed".to_owned(),
                    )),
                ),
                judge_case_result("D", Some(LlmJudgeResult::skipped("judge-m", "no rubric"))),
            ],
        )
        .with_judge_config("judge-m".to_owned(), "http://judge".to_owned());
        let summary = report.summary.llm_judge.as_ref().expect("judge summary");
        assert_eq!(summary.pass, 1);
        assert_eq!(summary.fail, 1);
        assert_eq!(summary.error, 1);
        assert_eq!(summary.skipped, 1);
        assert_eq!(summary.total, 4);

        let rendered = render_markdown(&report);
        assert!(rendered.contains("- LLM judge model: `judge-m`"));
        assert!(rendered.contains("### LLM Judge Summary"));
        assert!(rendered.contains("| PASS | 1 |"));
        assert!(rendered.contains("| FAIL | 1 |"));
        assert!(rendered.contains("| ERROR | 1 |"));
        assert!(rendered.contains("| SKIPPED | 1 |"));
        assert!(rendered.contains("| Judge | Judge reason |"));
        assert!(rendered.contains("LLM judge: PASS (model=judge-m, attempts=1) — 先给结论"));
        assert!(
            rendered.contains("LLM judge: ERROR (model=judge-m, attempts=3) — error: parse failed")
        );

        let json: Value = serde_json::to_value(&report).expect("json");
        assert_eq!(json["summary"]["llm_judge"]["pass"], 1);
        assert_eq!(json["summary"]["llm_judge"]["fail"], 1);
        assert_eq!(json["summary"]["llm_judge"]["error"], 1);
        assert_eq!(json["summary"]["llm_judge"]["skipped"], 1);
        assert_eq!(json["judge_model"], "judge-m");
        assert_eq!(json["judge_base_url"], "http://judge");
        assert_eq!(json["results"][0]["llm_judge"]["status"], "PASS");
        assert_eq!(json["results"][0]["llm_judge"]["reason"], "先给结论");
        assert_eq!(json["results"][0]["llm_judge"]["model"], "judge-m");
        assert_eq!(json["results"][0]["llm_judge"]["attempts"], 1);
        assert!(json["results"][2]["llm_judge"]["error"].is_string());
    }

    #[test]
    fn with_judge_config_counts_missing_judge_result_as_skipped() {
        let report = RunReport::new(
            "no".to_owned(),
            "m".to_owned(),
            "http://localhost".to_owned(),
            false,
            0,
            5,
            vec![
                judge_case_result(
                    "A",
                    Some(LlmJudgeResult::verdict(
                        crate::judge::JudgeStatus::Pass,
                        "ok".to_owned(),
                        "judge-m",
                        1,
                    )),
                ),
                judge_case_result("B", None),
            ],
        )
        .with_judge_config("judge-m".to_owned(), "http://judge".to_owned());
        let summary = report.summary.llm_judge.as_ref().expect("judge summary");
        assert_eq!(summary.pass, 1);
        assert_eq!(summary.skipped, 1);
        assert_eq!(summary.total, 2);
    }
}
