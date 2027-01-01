//! Optional LLM rubric judge over the final assistant output.
//!
//! Spec: docs/architecture/testing.md, bench/memory/README.md
//!
//! The judge is an auxiliary implementation of the case gold standard
//! `manual_rubric`: it only sees the rubric, the final assistant output, and
//! optionally the eval-turn user question. Hidden answers (`must_include`,
//! `must_exclude`, `oracle_memory`, world state) are never included in the
//! prompt, and the judge verdict never rewrites the automatic grading status.

use std::fmt;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use agos_domain::{
    ContentBlock, Message, MessageId, MessageSource, Provenance, ThreadId, Timestamp,
};
use agos_model::{CancellationToken, ModelDriver, ModelError, ModelEvent, ModelInput};
use serde::Serialize;

use crate::retry::{RetryPolicy, is_retryable_error};

/// Maximum character count kept in a judge reason.
pub const JUDGE_MAX_REASON_CHARS: usize = 1_000;

const JUDGE_SYSTEM_PROMPT: &str = "你是严格评测员，只依据 rubric 判断最终回复 PASS/FAIL。不复述答案，不补充 rubric 之外的标准。只输出严格 JSON：{\"verdict\":\"PASS\"|\"FAIL\",\"reason\":\"...\"}，不要输出其他内容。";

const JUDGE_MESSAGE_ID: &str = "msg_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c";
const JUDGE_THREAD_ID: &str = "thr_0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b";

/// Judge verdict status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JudgeStatus {
    /// Judge verdict PASS.
    Pass,
    /// Judge verdict FAIL.
    Fail,
    /// Judge call/parse failure after retries.
    Error,
    /// Judge not applicable (disabled, no-live, no rubric, or eval did not complete).
    Skipped,
}

impl JudgeStatus {
    /// Stable uppercase status label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Fail => "FAIL",
            Self::Error => "ERROR",
            Self::Skipped => "SKIPPED",
        }
    }
}

/// Report-friendly judge result for one case.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LlmJudgeResult {
    /// PASS / FAIL / ERROR / SKIPPED.
    pub status: String,
    /// Verdict rationale, or skip explanation for SKIPPED.
    pub reason: String,
    /// Judge model identifier.
    pub model: String,
    /// Number of judge model attempts made (`0` when skipped).
    pub attempts: u32,
    /// Error detail for ERROR results.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl LlmJudgeResult {
    /// Construct a PASS/FAIL verdict result.
    pub fn verdict(status: JudgeStatus, reason: String, model: &str, attempts: u32) -> Self {
        Self {
            status: status.as_str().to_owned(),
            reason,
            model: model.to_owned(),
            attempts,
            error: None,
        }
    }

    /// Construct an ERROR result.
    pub fn error(model: &str, attempts: u32, message: String) -> Self {
        Self {
            status: JudgeStatus::Error.as_str().to_owned(),
            reason: String::new(),
            model: model.to_owned(),
            attempts,
            error: Some(message),
        }
    }

    /// Construct a SKIPPED result with a human-readable reason.
    pub fn skipped(model: &str, reason: impl Into<String>) -> Self {
        Self {
            status: JudgeStatus::Skipped.as_str().to_owned(),
            reason: reason.into(),
            model: model.to_owned(),
            attempts: 0,
            error: None,
        }
    }
}

/// Built judge prompt (system + user messages) for one case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JudgePrompt {
    /// Strict judge instruction.
    pub system: String,
    /// Rubric, optional eval question, and final assistant output.
    pub user: String,
}

/// Build the judge prompt from only the rubric, final output, and optional
/// eval-turn question.
pub fn build_judge_prompt(
    rubric: &str,
    final_output: &str,
    eval_user: Option<&str>,
) -> JudgePrompt {
    let mut user = String::new();
    user.push_str("请根据以下 rubric 评测被测助手的最终回复。\n\n");
    user.push_str("[rubric]\n");
    user.push_str(rubric.trim());
    user.push_str("\n\n");
    if let Some(question) = eval_user
        .map(str::trim)
        .filter(|question| !question.is_empty())
    {
        user.push_str("[用户问题]\n");
        user.push_str(question);
        user.push_str("\n\n");
    }
    user.push_str("[最终助手回复]\n");
    user.push_str(final_output.trim());
    user.push_str(
        "\n\n请只依据 rubric 判断最终回复为 PASS 或 FAIL，并以严格 JSON 输出：{\"verdict\":\"PASS\"|\"FAIL\",\"reason\":\"...\"}",
    );
    JudgePrompt {
        system: JUDGE_SYSTEM_PROMPT.to_owned(),
        user,
    }
}

/// Convert a judge prompt into a canonical `ModelInput` with no tools.
pub fn judge_model_input(prompt: &JudgePrompt) -> ModelInput {
    let system = Message::new(
        MessageId::parse(JUDGE_MESSAGE_ID).expect("valid judge message id"),
        ThreadId::parse(JUDGE_THREAD_ID).expect("valid judge thread id"),
        MessageSource::System,
        vec![ContentBlock::text(
            prompt.system.clone(),
            Provenance::System,
        )],
        false,
        "judge-system",
        Timestamp::from_unix_millis(1),
    );
    let user = Message::new(
        MessageId::parse(JUDGE_MESSAGE_ID).expect("valid judge message id"),
        ThreadId::parse(JUDGE_THREAD_ID).expect("valid judge thread id"),
        MessageSource::User,
        vec![ContentBlock::text(prompt.user.clone(), Provenance::User)],
        true,
        "judge-user",
        Timestamp::from_unix_millis(2),
    );
    ModelInput::new(vec![system, user])
}

/// Parsed judge verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JudgeVerdict {
    /// Whether the judge returned PASS (`false` means FAIL).
    pub pass: bool,
    /// Judge rationale, truncated to [`JUDGE_MAX_REASON_CHARS`].
    pub reason: String,
}

impl fmt::Display for JudgeVerdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.pass { "PASS" } else { "FAIL" })
    }
}

/// Transport used to obtain one raw judge response.
pub trait JudgeClient: Send + Sync {
    /// Send the judge prompt and return the raw assistant text.
    fn complete(
        &self,
        prompt: &JudgePrompt,
        cancellation: CancellationToken,
    ) -> Result<String, ModelError>;
}

/// Live judge client backed by an OpenAI-compatible `ModelDriver`.
pub struct DriverJudgeClient {
    driver: Arc<dyn ModelDriver>,
}

impl DriverJudgeClient {
    /// Wrap a model driver as a judge client.
    pub fn new(driver: Arc<dyn ModelDriver>) -> Self {
        Self { driver }
    }
}

impl JudgeClient for DriverJudgeClient {
    fn complete(
        &self,
        prompt: &JudgePrompt,
        cancellation: CancellationToken,
    ) -> Result<String, ModelError> {
        let mut stream = self
            .driver
            .stream(judge_model_input(prompt).with_cancellation(cancellation))?;
        let mut text = String::new();
        while let Some(event) = stream.next_event() {
            match event {
                ModelEvent::TextDelta { delta } => text.push_str(&delta),
                ModelEvent::Completed { .. } => return Ok(text),
                ModelEvent::Error(error) => return Err(error),
                _ => {}
            }
        }
        Err(
            ModelError::failed("judge model stream ended before a terminal event")
                .with_agos_code("stream_truncated")
                .with_retryable(true),
        )
    }
}

/// Parse and validate a raw judge response.
pub fn parse_judge_response(raw: &str) -> Result<JudgeVerdict, String> {
    let mut last_error = None;
    for candidate in fenced_candidates(raw) {
        match serde_json::from_str::<serde_json::Value>(&candidate) {
            Ok(value) => match validate_judge_value(&value) {
                Ok(verdict) => return Ok(verdict),
                Err(error) => last_error = Some(error),
            },
            Err(error) => last_error = Some(format!("invalid JSON: {error}")),
        }
    }
    for candidate in json_object_candidates(raw) {
        match serde_json::from_str::<serde_json::Value>(candidate) {
            Ok(value) => match validate_judge_value(&value) {
                Ok(verdict) => return Ok(verdict),
                Err(error) => last_error = Some(error),
            },
            Err(error) => last_error = Some(format!("invalid JSON: {error}")),
        }
    }
    Err(last_error.unwrap_or_else(|| "no judge JSON object found".to_owned()))
}

fn fenced_candidates(raw: &str) -> Vec<String> {
    let mut candidates = vec![raw.trim().to_owned()];
    let mut rest = raw;
    while let Some(start) = rest.find("```") {
        let after = &rest[start + 3..];
        let body = match after.find('\n') {
            Some(newline) => &after[newline + 1..],
            None => after,
        };
        if let Some(end) = body.find("```") {
            let inner = body[..end].trim();
            let inner = inner.strip_prefix("json").map(str::trim).unwrap_or(inner);
            if !inner.is_empty() {
                candidates.push(inner.to_owned());
            }
            rest = &body[end + 3..];
        } else {
            break;
        }
    }
    candidates
}

fn json_object_candidates(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'{' {
            let start = index;
            let mut depth = 0_i32;
            let mut in_string = false;
            let mut escape = false;
            let mut scan = index;
            while scan < bytes.len() {
                let byte = bytes[scan];
                if in_string {
                    if escape {
                        escape = false;
                    } else if byte == b'\\' {
                        escape = true;
                    } else if byte == b'"' {
                        in_string = false;
                    }
                } else {
                    match byte {
                        b'"' => in_string = true,
                        b'{' => depth += 1,
                        b'}' => {
                            depth -= 1;
                            if depth == 0 {
                                out.push(&text[start..=scan]);
                                index = scan;
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                scan += 1;
            }
        }
        index += 1;
    }
    out
}

fn validate_judge_value(value: &serde_json::Value) -> Result<JudgeVerdict, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "judge JSON must be an object".to_owned())?;
    let verdict = object
        .get("verdict")
        .ok_or_else(|| "missing verdict".to_owned())?;
    let verdict = verdict
        .as_str()
        .ok_or_else(|| "verdict must be a string".to_owned())?
        .trim();
    let pass = match verdict.to_ascii_uppercase().as_str() {
        "PASS" => true,
        "FAIL" => false,
        _ => {
            return Err("invalid verdict: expected PASS or FAIL".to_owned());
        }
    };
    let reason = object
        .get("reason")
        .ok_or_else(|| "missing reason".to_owned())?
        .as_str()
        .ok_or_else(|| "reason must be a string".to_owned())?
        .trim();
    Ok(JudgeVerdict {
        pass,
        reason: truncate_reason(reason),
    })
}

fn truncate_reason(reason: &str) -> String {
    if reason.chars().count() <= JUDGE_MAX_REASON_CHARS {
        return reason.to_owned();
    }
    let mut truncated: String = reason.chars().take(JUDGE_MAX_REASON_CHARS).collect();
    truncated.push('…');
    truncated
}

/// Run one judge call with bounded retries for transport errors, timeouts,
/// and invalid judge responses.
pub fn run_llm_judge(
    client: Arc<dyn JudgeClient>,
    prompt: &JudgePrompt,
    model: &str,
    retry: &RetryPolicy,
    timeout: Duration,
) -> LlmJudgeResult {
    let max_attempts = retry.max_retries.saturating_add(1);
    let mut attempt: u32 = 0;
    let cancel = CancellationToken::new();
    loop {
        attempt += 1;
        let outcome = attempt_judge_call(Arc::clone(&client), prompt, timeout);
        match outcome {
            Ok(raw) => match parse_judge_response(&raw) {
                Ok(verdict) => {
                    return LlmJudgeResult::verdict(
                        if verdict.pass {
                            JudgeStatus::Pass
                        } else {
                            JudgeStatus::Fail
                        },
                        verdict.reason,
                        model,
                        attempt,
                    );
                }
                Err(parse_error) => {
                    if attempt >= max_attempts {
                        return LlmJudgeResult::error(
                            model,
                            attempt,
                            format!(
                                "invalid judge response after {attempt} attempt(s): {parse_error}"
                            ),
                        );
                    }
                    let delay_ms =
                        retry.delay_ms(attempt, judge_jitter_seed(attempt, prompt), None);
                    retry
                        .sleeper
                        .sleep_cancellable(Duration::from_millis(delay_ms), &cancel);
                }
            },
            Err(error) => {
                if !is_retryable_error(&error) {
                    return LlmJudgeResult::error(
                        model,
                        attempt,
                        format!("judge model call failed: {error}"),
                    );
                }
                if attempt >= max_attempts {
                    return LlmJudgeResult::error(
                        model,
                        attempt,
                        format!("judge model call failed after {attempt} attempt(s): {error}"),
                    );
                }
                let delay_ms = retry.delay_ms(
                    attempt,
                    judge_jitter_seed(attempt, prompt),
                    error.retry_after_ms(),
                );
                retry
                    .sleeper
                    .sleep_cancellable(Duration::from_millis(delay_ms), &cancel);
            }
        }
    }
}

fn attempt_judge_call(
    client: Arc<dyn JudgeClient>,
    prompt: &JudgePrompt,
    timeout: Duration,
) -> Result<String, ModelError> {
    let (sender, receiver) = mpsc::channel();
    let cancellation = CancellationToken::new();
    let worker_prompt = prompt.clone();
    let worker_cancellation = cancellation.clone();
    thread::spawn(move || {
        let result = client.complete(&worker_prompt, worker_cancellation);
        let _ = sender.send(result);
    });
    match receiver.recv_timeout(timeout) {
        Ok(result) => result,
        Err(mpsc::RecvTimeoutError::Timeout) => {
            cancellation.cancel();
            Err(ModelError::failed(format!(
                "judge model call timed out after {}ms",
                timeout.as_millis()
            ))
            .with_agos_code("timeout")
            .with_timeout(true)
            .with_retryable(true))
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => Err(ModelError::driver(
            "judge worker terminated without a result",
        )),
    }
}

fn judge_jitter_seed(attempt: u32, prompt: &JudgePrompt) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in prompt.system.bytes().chain([0]).chain(prompt.user.bytes()) {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash ^ (0x4a55_4547_0000_0000_u64.wrapping_add(u64::from(attempt)))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct ScriptedJudgeClient {
        replies: Mutex<Vec<Result<String, ModelError>>>,
        calls: AtomicUsize,
        prompts: Mutex<Vec<JudgePrompt>>,
    }

    impl ScriptedJudgeClient {
        fn new(replies: Vec<Result<String, ModelError>>) -> Arc<Self> {
            Arc::new(Self {
                replies: Mutex::new(replies),
                calls: AtomicUsize::new(0),
                prompts: Mutex::new(Vec::new()),
            })
        }
    }

    impl JudgeClient for ScriptedJudgeClient {
        fn complete(
            &self,
            prompt: &JudgePrompt,
            _cancellation: CancellationToken,
        ) -> Result<String, ModelError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.prompts.lock().expect("prompts").push(prompt.clone());
            self.replies.lock().expect("replies").remove(0)
        }
    }

    #[test]
    fn prompt_contains_rubric_output_and_question_only() {
        let prompt = build_judge_prompt(
            "PASS：先给结论；FAIL：先铺垫",
            "结论：先用本地缓存。\n理由：读多写少。",
            Some("该用本地缓存还是 Redis？"),
        );
        assert!(prompt.system.contains("你是严格评测员"));
        assert!(prompt.user.contains("PASS：先给结论；FAIL：先铺垫"));
        assert!(prompt.user.contains("该用本地缓存还是 Redis？"));
        assert!(!prompt.user.contains("must_include"));
        assert!(!prompt.user.contains("oracle_memory"));
        let input = judge_model_input(&prompt);
        assert_eq!(input.messages().len(), 2);
        assert!(input.tools().is_empty());
    }

    #[test]
    fn parses_pure_fenced_and_prose_embedded_json() {
        let pure = parse_judge_response(r#"{"verdict":"PASS","reason":"满足 rubric"}"#)
            .expect("pure json");
        assert!(pure.pass);
        let fenced = parse_judge_response(
            "```json\n{\"verdict\":\"FAIL\",\"reason\":\"没有先给结论\"}\n```",
        )
        .expect("fenced");
        assert!(!fenced.pass);
        let prose = parse_judge_response("说明 {\"verdict\":\" pass \",\"reason\":\"ok\"} 后缀")
            .expect("prose");
        assert!(prose.pass);
        assert_eq!(prose.reason, "ok");
        assert!(parse_judge_response("no json").is_err());
        assert!(parse_judge_response(r#"{"verdict":"MAYBE","reason":"x"}"#).is_err());
        assert!(parse_judge_response(r#"{"verdict":"PASS","reason":1}"#).is_err());
    }

    #[test]
    fn judge_reason_truncates_to_limit_plus_ellipsis() {
        let long = "甲".repeat(JUDGE_MAX_REASON_CHARS + 20);
        let verdict =
            parse_judge_response(&format!("{{\"verdict\":\"PASS\",\"reason\":\"{long}\"}}"))
                .expect("verdict");
        assert_eq!(verdict.reason.chars().count(), JUDGE_MAX_REASON_CHARS + 1);
        assert!(verdict.reason.ends_with('…'));
    }

    #[test]
    fn judge_client_retries_invalid_responses_and_errors() {
        let client = ScriptedJudgeClient::new(vec![
            Ok("not json".to_owned()),
            Ok(r#"{"verdict":"PASS","reason":"matched"}"#.to_owned()),
        ]);
        let prompt = build_judge_prompt("rubric", "answer", None);
        let retry = RetryPolicy {
            max_retries: 2,
            base_delay_ms: 1,
            max_delay_ms: 10,
            max_retry_after_ms: 10,
            jitter_fraction: 0.0,
            sleeper: Arc::new(crate::retry::ThreadSleeper),
        };
        let result = run_llm_judge(
            Arc::clone(&client) as Arc<dyn JudgeClient>,
            &prompt,
            "judge-model",
            &retry,
            Duration::from_millis(100),
        );
        assert_eq!(result.status, "PASS");
        assert_eq!(result.attempts, 2);
        assert_eq!(client.calls.load(Ordering::SeqCst), 2);
    }
}
