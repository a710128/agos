//! Optional LLM rubric judge integration tests (offline, injected clients).
//!
//! Spec: docs/architecture/testing.md, bench/memory/README.md

mod common;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agos_memory_bench::{
    EvalMode, JudgeClient, JudgeMode, JudgePrompt, MemoryMode, ScriptedResponse, run_case,
    run_cases,
};
use agos_model::{CancellationToken, ModelError};
use common::*;

struct FakeJudgeClient {
    replies: Mutex<VecDeque<Result<String, ModelError>>>,
    prompts: Mutex<Vec<JudgePrompt>>,
    calls: AtomicUsize,
}

impl FakeJudgeClient {
    fn new(replies: Vec<Result<String, ModelError>>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into_iter().collect()),
            prompts: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn prompts(&self) -> Vec<JudgePrompt> {
        self.prompts.lock().expect("prompts").clone()
    }
}

impl JudgeClient for FakeJudgeClient {
    fn complete(
        &self,
        prompt: &JudgePrompt,
        _cancellation: CancellationToken,
    ) -> Result<String, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.prompts.lock().expect("prompts").push(prompt.clone());
        self.replies
            .lock()
            .expect("replies")
            .pop_front()
            .unwrap_or_else(|| Ok("{\"verdict\":\"PASS\",\"reason\":\"default\"}".to_owned()))
    }
}

fn scripted_answer(text: &str) -> EvalMode {
    EvalMode::Scripted(vec![ScriptedResponse {
        text: Some(text.to_owned()),
        tool_calls: Vec::new(),
    }])
}

fn live_judge(client: Arc<FakeJudgeClient>) -> JudgeMode {
    JudgeMode::Live {
        client,
        model: "judge-probe".to_owned(),
    }
}

#[test]
fn judge_verdict_is_recorded_for_auto_pass_without_changing_status() {
    let mut case = parse_case(&simple_case(
        "",
        r#"{"bot_a": ["oracle hidden oracle-xyz"]}"#,
    ));
    case.grading.must_exclude = vec!["hidden exclude-xyz".to_owned()];
    case.grading.must_include_any = vec![vec!["9911".to_owned(), "hidden-any-xyz".to_owned()]];
    case.world
        .notes
        .insert("hidden.md".to_owned(), "hidden world-xyz".to_owned());
    let client = FakeJudgeClient::new(vec![Ok(
        r#"{"verdict":"PASS","reason":"回答包含 9911，满足 rubric"}"#.to_owned(),
    )]);
    let mut cfg = config(MemoryMode::No, scripted_answer("code is 9911"));
    cfg.judge = live_judge(Arc::clone(&client));
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, "PASS");
    let judge = result.llm_judge.expect("judge result");
    assert_eq!(judge.status, "PASS");
    assert_eq!(judge.reason, "回答包含 9911，满足 rubric");
    assert_eq!(judge.model, "judge-probe");
    assert_eq!(judge.attempts, 1);
    assert!(judge.error.is_none());
    assert_eq!(client.calls(), 1);
    let prompt = &client.prompts()[0];
    assert!(prompt.system.contains("你是严格评测员"));
    assert!(prompt.user.contains("must answer 9911"));
    assert!(prompt.user.contains("code is 9911"));
    assert!(prompt.user.contains("what is the code?"));
    for hidden in [
        "must_include",
        "must_exclude",
        "must_include_any",
        "hidden-any-xyz",
        "oracle-xyz",
        "exclude-xyz",
        "world-xyz",
        "8822",
    ] {
        assert!(!prompt.user.contains(hidden), "leaked {hidden}");
    }
}

#[test]
fn judge_fail_keeps_auto_status_and_manual_case_is_still_judged() {
    let case = parse_case(&simple_case("", "null"));
    let client = FakeJudgeClient::new(vec![Ok(
        r#"{"verdict":"FAIL","reason":"缺少关键点"}"#.to_owned()
    )]);
    let mut cfg = config(MemoryMode::No, scripted_answer("9911"));
    cfg.judge = live_judge(Arc::clone(&client));
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, "PASS");
    let judge = result.llm_judge.expect("judge result");
    assert_eq!(judge.status, "FAIL");
    assert_eq!(judge.reason, "缺少关键点");

    let mut manual_case = parse_case(&simple_case("", "null"));
    manual_case.grading.must_include.clear();
    manual_case.grading.must_exclude.clear();
    let manual_client = FakeJudgeClient::new(vec![Ok(
        r#"{"verdict":"PASS","reason":"rubric 满足"}"#.to_owned(),
    )]);
    let mut manual_cfg = config(MemoryMode::No, scripted_answer("9911"));
    manual_cfg.judge = live_judge(Arc::clone(&manual_client));
    let manual_result = run_case(&manual_case, &manual_cfg);
    assert_eq!(manual_result.status, "MANUAL");
    assert_eq!(
        manual_result.llm_judge.as_ref().map(|j| j.status.as_str()),
        Some("PASS")
    );
    assert_eq!(manual_client.calls(), 1);
}

#[test]
fn judge_skips_no_live_empty_rubric_and_incomplete_eval() {
    let case = parse_case(&simple_case("", "null"));
    let mut no_live_cfg = config(MemoryMode::No, EvalMode::Skip);
    no_live_cfg.judge = JudgeMode::Skip {
        model: "judge-probe".to_owned(),
    };
    let no_live = run_case(&case, &no_live_cfg);
    assert_eq!(no_live.status, "SKIPPED");
    let judge = no_live.llm_judge.expect("judge skipped");
    assert_eq!(judge.status, "SKIPPED");
    assert_eq!(judge.attempts, 0);
    assert!(judge.reason.contains("no-live"));

    let mut empty_rubric = parse_case(&simple_case("", "null"));
    empty_rubric.grading.manual_rubric = "  ".to_owned();
    let client = FakeJudgeClient::new(vec![]);
    let mut cfg = config(MemoryMode::No, scripted_answer("9911"));
    cfg.judge = live_judge(Arc::clone(&client));
    let result = run_case(&empty_rubric, &cfg);
    assert_eq!(result.status, "PASS");
    let judge = result.llm_judge.expect("judge skipped");
    assert_eq!(judge.status, "SKIPPED");
    assert!(judge.reason.contains("manual_rubric is empty"));
    assert_eq!(client.calls(), 0);

    let error_driver = ReplyDriver::new(vec![ScriptedReply::Error(
        ModelError::failed("bad request")
            .with_agos_code("invalid_request")
            .with_http_status(Some(400))
            .with_retryable(false),
    )]);
    let mut error_cfg = config(
        MemoryMode::No,
        EvalMode::Live(Arc::clone(&error_driver) as _),
    );
    error_cfg.judge = live_judge(Arc::clone(&client));
    let error_result = run_case(&case, &error_cfg);
    assert_eq!(error_result.status, "ERROR");
    let judge = error_result.llm_judge.expect("judge skipped");
    assert_eq!(judge.status, "SKIPPED");
    assert_eq!(client.calls(), 0);
}

#[test]
fn judge_invalid_response_retries_then_reports_error_without_changing_status() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let client = FakeJudgeClient::new(vec![
        Ok("secret raw invalid 1".to_owned()),
        Ok(r#"{"verdict":"MAYBE","reason":"x"}"#.to_owned()),
    ]);
    let mut cfg = config(MemoryMode::No, scripted_answer("9911"));
    cfg.retry = retry_policy(1, 10, 100, 500, Arc::clone(&sleeper));
    cfg.judge = live_judge(Arc::clone(&client));
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, "PASS");
    let judge = result.llm_judge.expect("judge result");
    assert_eq!(judge.status, "ERROR");
    assert_eq!(judge.model, "judge-probe");
    assert_eq!(judge.attempts, 2);
    let error = judge.error.expect("judge error");
    assert!(error.contains("invalid judge response after 2 attempt(s)"));
    assert!(!error.contains("secret raw invalid"));
    assert_eq!(client.calls(), 2);
    assert_eq!(sleeper.sleeps().len(), 1);
    assert_eq!(result.retry_attempts, 0);
}

#[test]
fn judge_runs_per_case_under_parallel_jobs() {
    let cases = vec![
        parse_case(&simple_case_with_id("FACTS-W-SHOULD-71", "", "null")),
        parse_case(&simple_case_with_id("FACTS-W-SHOULD-72", "", "null")),
    ];
    let results = run_cases(
        &cases,
        2,
        |_| {
            let client =
                FakeJudgeClient::new(vec![Ok(r#"{"verdict":"PASS","reason":"ok"}"#.to_owned())]);
            let mut cfg = config(MemoryMode::No, scripted_answer("9911"));
            cfg.judge = live_judge(client);
            Ok(cfg)
        },
        |_| {},
    );
    assert_eq!(results.len(), 2);
    for result in results {
        assert_eq!(result.status, "PASS");
        let judge = result.llm_judge.expect("judge result");
        assert_eq!(judge.status, "PASS");
        assert_eq!(judge.attempts, 1);
    }
}

struct HangingJudgeClient;

impl JudgeClient for HangingJudgeClient {
    fn complete(
        &self,
        _prompt: &JudgePrompt,
        _cancellation: CancellationToken,
    ) -> Result<String, ModelError> {
        std::thread::sleep(Duration::from_millis(300));
        Ok("{\"verdict\":\"PASS\",\"reason\":\"late\"}".to_owned())
    }
}

#[test]
fn judge_timeout_reports_error_without_blocking_or_changing_status() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let mut cfg = config(MemoryMode::No, scripted_answer("9911"));
    cfg.timeout = Duration::from_millis(25);
    cfg.retry = retry_policy(0, 0, 0, 0, sleeper);
    cfg.judge = JudgeMode::Live {
        client: Arc::new(HangingJudgeClient),
        model: "judge-probe".to_owned(),
    };
    let started = std::time::Instant::now();
    let result = run_case(&case, &cfg);
    assert!(started.elapsed() < Duration::from_millis(250));
    assert_eq!(result.status, "PASS");
    let judge = result.llm_judge.expect("judge result");
    assert_eq!(judge.status, "ERROR");
    assert_eq!(judge.attempts, 1);
    let error = judge.error.expect("timeout error");
    assert!(error.contains("timed out after 25ms"), "error={error}");
}
