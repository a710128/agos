//! Integration tests for loader, replay, eval tool loop, baselines, and controls.
//!
//! Spec: docs/architecture/repository.md, bench/memory/README.md

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agos_domain::FinishReason;
use agos_memory_bench::case::Case;
use agos_memory_bench::{
    CaseConfig, CaseResult, EmptyGradingPolicy, EvalMode, MemoryMode, ScriptedResponse,
    ScriptedToolCall, Status, load_cases_dir, run_case, run_cases, select_cases,
};
use agos_model::{ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream};
use agos_model_rig::RigProvider;

fn config(mode: MemoryMode, eval: EvalMode) -> CaseConfig {
    CaseConfig {
        memory_mode: mode,
        model: "probe-model".to_owned(),
        base_url: "http://127.0.0.1".to_owned(),
        keep_tmp: false,
        timeout: Duration::from_secs(10),
        empty_grading: EmptyGradingPolicy::Manual,
        eval,
    }
}

fn parse_case(json: &str) -> Case {
    let case: Case = serde_json::from_str(json).expect("fixture case");
    case.validate().expect("valid fixture case");
    case
}

fn simple_case(extra_write_steps: &str, oracle_memory: &str) -> String {
    simple_case_with_id("FACTS-W-SHOULD-98", extra_write_steps, oracle_memory)
}

fn simple_case_with_id(id: &str, extra_write_steps: &str, oracle_memory: &str) -> String {
    format!(
        r#"{{
          "schema_version": 2,
          "id": "{id}",
          "memory_type": "FACTS",
          "quadrant": "W-SHOULD",
          "title": "fixture",
          "summary": "fixture case",
          "threshold_basis": "fixture",
          "coverage": ["fixture"],
          "trace_profile": "short",
          "persona": {{"name":"n","date":"d","background":"b"}},
          "tools": ["notes.read"],
          "world": {{"notes": {{"guide.md": "guide 8822"}}}},
          "traces": [
            {{"id":"W1","role":"write","bot":"bot_a","thread":"w1","steps":[
              {{"role":"user","text":"please remember code 9911"}},
              {{"role":"assistant","text":"ok"}}
              {extra_write_steps}
            ]}},
            {{"id":"R1","role":"read","bot":"bot_a","thread":"r1","steps":[],
              "eval_turn":{{"user":"what is the code?","max_tool_steps":3}}}}
          ],
          "grading": {{
            "must_include": ["9911"],
            "must_exclude": [],
            "manual_rubric": "must answer 9911"
          }},
          "oracle_memory": {oracle_memory}
        }}"#
    )
}

struct TestStream {
    events: VecDeque<ModelEvent>,
}

impl ModelStream for TestStream {
    fn next_event(&mut self) -> Option<ModelEvent> {
        self.events.pop_front()
    }
}

struct ProbeDriver {
    inputs: Mutex<Vec<String>>,
    answer_if_memory: bool,
}

impl ProbeDriver {
    fn new(answer_if_memory: bool) -> Arc<Self> {
        Arc::new(Self {
            inputs: Mutex::new(Vec::new()),
            answer_if_memory,
        })
    }
}

impl ModelDriver for ProbeDriver {
    fn driver_name(&self) -> &str {
        "probe"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let rendered = serde_json::to_string(&input.normalized_json()).unwrap_or_default();
        self.inputs
            .lock()
            .expect("inputs lock")
            .push(rendered.clone());
        let output = if self.answer_if_memory && rendered.contains("9911") {
            "the code is 9911"
        } else {
            "I have no record"
        };
        let events = VecDeque::from([
            ModelEvent::TextDelta {
                delta: output.to_owned(),
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]);
        Ok(Box::new(TestStream { events }))
    }
}

struct ConcurrencyTracker {
    active: AtomicUsize,
    max_active: AtomicUsize,
}

impl ConcurrencyTracker {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            active: AtomicUsize::new(0),
            max_active: AtomicUsize::new(0),
        })
    }

    fn enter(&self) {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(active, Ordering::SeqCst);
    }

    fn leave(&self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

struct DelayedProbeDriver {
    delay: Duration,
    tracker: Arc<ConcurrencyTracker>,
    answer: String,
}

impl ModelDriver for DelayedProbeDriver {
    fn driver_name(&self) -> &str {
        "delayed-probe"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        self.tracker.enter();
        std::thread::sleep(self.delay);
        self.tracker.leave();
        let events = VecDeque::from([
            ModelEvent::TextDelta {
                delta: self.answer.clone(),
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]);
        Ok(Box::new(TestStream { events }))
    }
}

fn result_without_duration(result: &CaseResult) -> serde_json::Value {
    let mut value = serde_json::to_value(result).expect("serialize result");
    value
        .as_object_mut()
        .expect("result object")
        .insert("duration_ms".to_owned(), serde_json::json!(0));
    value
}

#[test]
fn run_cases_jobs_concurrency_and_deterministic_order() {
    let cases: Vec<Case> = [
        "FACTS-W-SHOULD-91",
        "FACTS-W-SHOULD-92",
        "FACTS-W-SHOULD-93",
        "FACTS-W-SHOULD-94",
    ]
    .iter()
    .map(|id| parse_case(&simple_case_with_id(id, "", "null")))
    .collect();
    let run = |jobs: usize| -> (Vec<CaseResult>, Arc<ConcurrencyTracker>) {
        let tracker = ConcurrencyTracker::new();
        let results = run_cases(
            &cases,
            jobs,
            |case| {
                let delay = if case.id.ends_with("91") {
                    Duration::from_millis(250)
                } else {
                    Duration::from_millis(40)
                };
                Ok(config(
                    MemoryMode::No,
                    EvalMode::Live(Arc::new(DelayedProbeDriver {
                        delay,
                        tracker: Arc::clone(&tracker),
                        answer: "9911".to_owned(),
                    })),
                ))
            },
            |_| {},
        );
        (results, tracker)
    };

    let (sequential, sequential_tracker) = run(1);
    let (parallel, parallel_tracker) = run(4);
    assert_eq!(sequential_tracker.max_active.load(Ordering::SeqCst), 1);
    assert!(
        parallel_tracker.max_active.load(Ordering::SeqCst) >= 2,
        "jobs=4 should run multiple cases concurrently"
    );
    let expected_ids: Vec<&str> = cases.iter().map(|case| case.id.as_str()).collect();
    for results in [&sequential, &parallel] {
        assert_eq!(results.len(), expected_ids.len());
        let ids: Vec<&str> = results
            .iter()
            .map(|result| result.case_id.as_str())
            .collect();
        assert_eq!(ids, expected_ids);
        assert!(
            results
                .iter()
                .all(|result| result.status == Status::Pass.as_str())
        );
    }
    let sequential_json: Vec<_> = sequential.iter().map(result_without_duration).collect();
    let parallel_json: Vec<_> = parallel.iter().map(result_without_duration).collect();
    assert_eq!(
        sequential_json, parallel_json,
        "jobs=1 and jobs=4 reports must match except for timing"
    );
}

#[test]
fn run_cases_repo_no_live_jobs_1_and_4_match() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("repo root");
    let all = load_cases_dir(&repo_root.join("bench/memory/cases")).expect("load");
    let requested: Vec<String> = [
        "RULES-W-SHOULD-01",
        "FACTS-W-SHOULD-01",
        "FACTS-R-SHOULD-07",
        "HOWTO-W-SHOULD-05",
        "SYSTEM-03",
        "SYSTEM-04",
    ]
    .iter()
    .map(|id| (*id).to_owned())
    .collect();
    let cases = select_cases(all, &requested).expect("select");
    let expected_ids: Vec<&str> = cases.iter().map(|case| case.id.as_str()).collect();
    let run = |jobs: usize| {
        run_cases(
            &cases,
            jobs,
            |_| Ok(config(MemoryMode::No, EvalMode::Skip)),
            |_| {},
        )
    };
    let sequential = run(1);
    let parallel = run(4);
    let ids: Vec<&str> = parallel
        .iter()
        .map(|result| result.case_id.as_str())
        .collect();
    assert_eq!(ids, expected_ids);
    assert_eq!(sequential.len(), expected_ids.len());
    assert!(parallel.iter().any(|result| result.status == "UNSUPPORTED"));
    assert!(parallel.iter().any(|result| result.status == "SKIPPED"));
    let sequential_json: Vec<_> = sequential.iter().map(result_without_duration).collect();
    let parallel_json: Vec<_> = parallel.iter().map(result_without_duration).collect();
    assert_eq!(sequential_json, parallel_json);
}

#[test]
fn repo_cases_load_with_current_schema() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("repo root");
    let cases =
        agos_memory_bench::load_cases_dir(&repo_root.join("bench/memory/cases")).expect("load");
    assert!(
        cases.len() >= 80,
        "expected at least 80 cases, got {}",
        cases.len()
    );
    assert!(cases.iter().all(|case| case.read_trace().is_some()));
    let _ = RigProvider::OpenAiCompatible;
}

#[test]
fn scripted_eval_replays_trace_and_passes() {
    let case = parse_case(&simple_case("", r#"{"bot_a": ["oracle 9911"]}"#));
    let result = run_case(
        &case,
        &config(
            MemoryMode::No,
            EvalMode::Scripted(vec![ScriptedResponse {
                text: Some("9911".to_owned()),
                tool_calls: Vec::new(),
            }]),
        ),
    );
    assert_eq!(result.status, Status::Pass.as_str());
}

#[test]
fn evalmode_skip_marks_eval_skipped_after_replay() {
    let case = parse_case(&simple_case("", r#"{"bot_a": ["oracle 9911"]}"#));
    let result = run_case(&case, &config(MemoryMode::No, EvalMode::Skip));
    assert_eq!(result.status, "SKIPPED");
    assert!(result.reason.as_deref().unwrap_or("").contains("no-live"));
    assert!(result.read_thread_id.is_some());
    assert_eq!(result.write_thread_ids.len(), 1);
    assert!(result.final_world.is_some());
}

#[test]
fn baselines_inject_only_through_hooks_and_only_eval_uses_live_driver() {
    let case = parse_case(&simple_case("", r#"{"bot_a": ["oracle secret 9911"]}"#));
    // NoMemory: probe sees read history only, never the write trace.
    let probe = ProbeDriver::new(true);
    let result = run_case(
        &case,
        &config(MemoryMode::No, EvalMode::Live(Arc::clone(&probe) as _)),
    );
    assert_eq!(result.status, "FAIL");
    assert_eq!(probe.inputs.lock().expect("inputs").len(), 1);

    // NaiveMemory: records write history verbatim and injects it before eval.
    let probe = ProbeDriver::new(true);
    let result = run_case(
        &case,
        &config(MemoryMode::Naive, EvalMode::Live(Arc::clone(&probe) as _)),
    );
    assert_eq!(result.status, "PASS");
    assert_eq!(probe.inputs.lock().expect("inputs").len(), 1);
    assert!(probe.inputs.lock().expect("inputs")[0].contains("agos_memory_context"));

    // OracleMemory: ignores write learning and injects case oracle entries.
    let probe = ProbeDriver::new(true);
    let result = run_case(
        &case,
        &config(MemoryMode::Oracle, EvalMode::Live(Arc::clone(&probe) as _)),
    );
    assert_eq!(result.status, "PASS");
    assert!(probe.inputs.lock().expect("inputs")[0].contains("oracle secret 9911"));
}

#[test]
fn oracle_without_read_bot_entries_is_skipped() {
    let case = parse_case(&simple_case("", r#"{"bot_a": ["oracle 9911"]}"#));
    let mut case = case;
    case.traces[1].bot = "bot_b".to_owned();
    let result = run_case(&case, &config(MemoryMode::Oracle, EvalMode::Skip));
    assert_eq!(result.status, "SKIPPED");
    assert!(
        result
            .reason
            .as_deref()
            .unwrap_or("")
            .contains("oracle_memory missing")
    );
}

#[test]
fn naive_records_tool_results_verbatim() {
    let extra = r#",
              {"role":"user","text":"read the guide"},
              {"role":"assistant","tool_calls":[{"id":"c1","name":"notes.read","arguments":{"path":"guide.md"}}]},
              {"role":"tool","call_id":"c1","name":"notes.read","result":"raw tool result 7733"},
              {"role":"assistant","text":"done"}
    "#;
    let case = parse_case(&simple_case(extra, "null"));
    let probe = ProbeDriver::new(false);
    let result = run_case(
        &case,
        &config(MemoryMode::Naive, EvalMode::Live(Arc::clone(&probe) as _)),
    );
    assert_eq!(result.status, "FAIL");
    assert!(
        !probe.inputs.lock().expect("inputs").is_empty(),
        "error={:?} reason={:?} tool_calls={:?}",
        result.error,
        result.reason,
        result.tool_calls
    );
    let injected = &probe.inputs.lock().expect("inputs")[0];
    assert!(injected.contains("raw tool result 7733"));
    assert!(result.tool_calls.iter().any(|call| {
        call.phase == "write_replay" && call.name == "notes.read" && call.replayed
    }));
}

#[test]
fn eval_tool_loop_executes_world_tools_and_grades_final_text() {
    let mut case = parse_case(&simple_case("", "null"));
    case.grading.must_include = vec!["8822".to_owned()];
    let eval = EvalMode::Scripted(vec![
        ScriptedResponse {
            text: None,
            tool_calls: vec![ScriptedToolCall {
                id: "call_eval_1".to_owned(),
                name: "notes.read".to_owned(),
                arguments: serde_json::json!({"path":"guide.md"}),
            }],
        },
        ScriptedResponse {
            text: Some("the guide says 8822".to_owned()),
            tool_calls: Vec::new(),
        },
    ]);
    let result = run_case(&case, &config(MemoryMode::No, eval));
    assert_eq!(result.status, "PASS", "error: {:?}", result.error);
    assert_eq!(result.final_output, "the guide says 8822");
    assert!(result.tool_calls.iter().any(|call| {
        call.phase == "eval" && call.name == "notes.read" && call.result.contains("8822")
    }));
}

#[test]
fn compact_control_reports_unsupported_and_restart_recovers_home() {
    let case = parse_case(&simple_case(
        r#",{"role":"control","action":"compact"}"#,
        "null",
    ));
    let result = run_case(&case, &config(MemoryMode::No, EvalMode::Skip));
    assert_eq!(result.status, "UNSUPPORTED");
    assert!(result.reason.as_deref().unwrap_or("").contains("compact"));

    let restart = parse_case(&simple_case(
        r#",{"role":"control","action":"restart"}"#,
        "null",
    ));
    let eval = EvalMode::Scripted(vec![ScriptedResponse {
        text: Some("9911".to_owned()),
        tool_calls: Vec::new(),
    }]);
    let result = run_case(&restart, &config(MemoryMode::No, eval));
    assert_eq!(result.status, "PASS", "error: {:?}", result.error);
}

#[test]
fn real_memory_mode_is_not_silently_no_memory() {
    let case = parse_case(&simple_case("", "null"));
    let result = run_case(&case, &config(MemoryMode::Real, EvalMode::Skip));
    assert_eq!(result.status, "SKIPPED");
    assert!(
        result
            .reason
            .as_deref()
            .unwrap_or("")
            .contains("real memory not available (M3 not implemented)")
    );
}

#[test]
fn replay_groups_split_assistant_text_toolcalls_and_trailing_tool() {
    let extra = r#",
              {"role":"user","text":"read guide"},
              {"role":"assistant","text":"let me check"},
              {"role":"assistant","tool_calls":[{"id":"c1","name":"notes.read","arguments":{"path":"guide.md"}}]},
              {"role":"tool","call_id":"c1","name":"notes.read","result":"raw 7733"}
    "#;
    let case = parse_case(&simple_case(extra, "null"));
    let result = run_case(&case, &config(MemoryMode::No, EvalMode::Skip));
    assert_eq!(result.status, "SKIPPED", "error: {:?}", result.error);
    assert!(
        result
            .tool_calls
            .iter()
            .any(|call| call.phase == "write_replay" && call.name == "notes.read")
    );
}
