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
    CaseConfig, CaseResult, DEFAULT_MAX_RETRIES, DEFAULT_MAX_TOOL_STEPS, DEFAULT_RETRY_BASE_MS,
    DEFAULT_RETRY_MAX_AFTER_MS, DEFAULT_RETRY_MAX_DELAY_MS, EmptyGradingPolicy, EvalMode,
    JudgeClient, JudgeMode, JudgePrompt, MemoryMode, NAIVE_MEMORY_HEADER, RetryPolicy,
    RetrySleeper, ScriptedResponse, ScriptedToolCall, Status, load_cases_dir, run_case, run_cases,
    select_cases,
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
        retry: RetryPolicy::default(),
        max_tool_steps: DEFAULT_MAX_TOOL_STEPS,
        max_tool_calls: None,
        judge: JudgeMode::Disabled,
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

    // NaiveMemory (plan B): records write history and injects it as confirmed facts before eval.
    let probe = ProbeDriver::new(true);
    let result = run_case(
        &case,
        &config(MemoryMode::Naive, EvalMode::Live(Arc::clone(&probe) as _)),
    );
    assert_eq!(result.status, "PASS");
    assert_eq!(probe.inputs.lock().expect("inputs").len(), 1);
    let naive_input = &probe.inputs.lock().expect("inputs")[0];
    assert!(naive_input.contains("agos_memory_context"));
    assert!(naive_input.contains(NAIVE_MEMORY_HEADER));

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
    assert!(injected.contains(NAIVE_MEMORY_HEADER));
    assert!(injected.contains("raw tool result 7733"));
    assert!(!injected.contains("[tool_call]"));
    assert!(!injected.contains("[tool_result]"));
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
fn eval_notes_miss_returns_available_paths_without_contents() {
    let mut case = parse_case(&simple_case("", "null"));
    case.world
        .notes
        .insert("docs/secret.md".to_owned(), "secret body 7733".to_owned());
    case.grading.must_include = vec!["guide.md".to_owned()];
    let eval = EvalMode::Scripted(vec![
        ScriptedResponse {
            text: None,
            tool_calls: vec![ScriptedToolCall {
                id: "call_eval_miss".to_owned(),
                name: "notes.read".to_owned(),
                arguments: serde_json::json!({"path":"wrong.md"}),
            }],
        },
        ScriptedResponse {
            text: Some("available notes include guide.md".to_owned()),
            tool_calls: Vec::new(),
        },
    ]);
    let result = run_case(&case, &config(MemoryMode::No, eval));
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error: {:?}",
        result.error
    );
    let call = result
        .tool_calls
        .iter()
        .find(|call| call.phase == "eval" && call.name == "notes.read")
        .expect("eval notes.read call");
    assert!(!call.replayed);
    assert!(call.result.contains("未找到笔记：wrong.md"), "{call:?}");
    assert!(call.result.contains("可用笔记路径（不含内容"), "{call:?}");
    assert!(call.result.contains("guide.md"), "{call:?}");
    assert!(call.result.contains("docs/secret.md"), "{call:?}");
    for meta in ["请不要继续猜测路径", "基于已有信息", "询问用户", "记忆"] {
        assert!(
            !call.result.contains(meta),
            "note miss must stay factual without meta hint {meta:?}: {call:?}"
        );
    }
    assert!(!call.result.contains("secret body 7733"), "{call:?}");
    assert!(!call.result.contains("8822"), "{call:?}");
    assert_eq!(result.eval_tool_call_count, 1);
    assert_eq!(result.tool_call_count, 1);
}

#[test]
fn eval_notes_write_normalizes_prefix_and_preserves_world_snapshot() {
    let mut case = parse_case(&simple_case("", "null"));
    case.tools = vec!["notes.write".to_owned()];
    case.grading.must_include = vec!["notes/team.md".to_owned()];
    let eval = EvalMode::Scripted(vec![
        ScriptedResponse {
            text: None,
            tool_calls: vec![ScriptedToolCall {
                id: "call_eval_write".to_owned(),
                name: "notes.write".to_owned(),
                arguments: serde_json::json!({"path":"notes/team.md","content":"team 8844"}),
            }],
        },
        ScriptedResponse {
            text: Some("saved notes/team.md".to_owned()),
            tool_calls: Vec::new(),
        },
    ]);
    let result = run_case(&case, &config(MemoryMode::No, eval));
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error: {:?}",
        result.error
    );
    let call = result
        .tool_calls
        .iter()
        .find(|call| call.phase == "eval" && call.name == "notes.write")
        .expect("eval notes.write call");
    assert!(!call.replayed);
    assert!(call.result.contains("已写入 notes/team.md"), "{call:?}");
    assert!(call.result.contains("最终路径：notes/team.md"), "{call:?}");
    assert!(!call.result.contains("notes/notes"), "{call:?}");
    let final_world = result.final_world.expect("final world");
    assert_eq!(final_world["notes"]["team.md"], "team 8844");
    assert!(final_world["notes"].get("notes/team.md").is_none());
    assert_eq!(final_world["notes"]["guide.md"], "guide 8822");
}

#[test]
fn eval_notes_write_literal_notes_path_falls_back_without_duplicate_prefix() {
    let mut case = parse_case(&simple_case("", "null"));
    case.tools = vec!["notes.write".to_owned()];
    case.grading.must_include = vec!["notes/untitled.md".to_owned()];
    let eval = EvalMode::Scripted(vec![
        ScriptedResponse {
            text: None,
            tool_calls: vec![ScriptedToolCall {
                id: "call_write_notes".to_owned(),
                name: "notes.write".to_owned(),
                arguments: serde_json::json!({"path":"notes","content":"边界 8866"}),
            }],
        },
        ScriptedResponse {
            text: Some("saved notes/untitled.md".to_owned()),
            tool_calls: Vec::new(),
        },
    ]);
    let result = run_case(&case, &config(MemoryMode::No, eval));
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error: {:?}",
        result.error
    );
    let call = result
        .tool_calls
        .iter()
        .find(|call| call.phase == "eval" && call.name == "notes.write")
        .expect("eval notes.write call");
    assert!(!call.replayed);
    assert!(call.result.contains("已写入 notes/untitled.md"), "{call:?}");
    assert!(
        call.result.contains("最终路径：notes/untitled.md"),
        "{call:?}"
    );
    assert!(!call.result.contains("notes/notes"), "{call:?}");
    let final_world = result.final_world.expect("final world");
    assert_eq!(final_world["notes"]["untitled.md"], "边界 8866");
    assert!(final_world["notes"].get("notes").is_none());
    assert!(final_world["notes"].get("notes/notes").is_none());
    assert_eq!(final_world["notes"]["guide.md"], "guide 8822");
}

#[test]
fn eval_calendar_range_query_returns_events_in_one_call() {
    let mut case = parse_case(&simple_case("", "null"));
    case.tools = vec!["calendar.list_events".to_owned()];
    case.world.calendar = vec![serde_json::json!({
        "id": "e1",
        "title": "评审",
        "start": "2026-01-16T14:00:00",
        "end": "2026-01-16T15:00:00",
        "attendees": ["林晓"]
    })];
    case.grading.must_include = vec!["评审".to_owned()];
    let eval = EvalMode::Scripted(vec![
        ScriptedResponse {
            text: None,
            tool_calls: vec![ScriptedToolCall {
                id: "call_range".to_owned(),
                name: "calendar.list_events".to_owned(),
                arguments: serde_json::json!({
                    "start_date": "2026-01-01",
                    "end_date": "2026-01-31"
                }),
            }],
        },
        ScriptedResponse {
            text: Some("there is a 评审 event".to_owned()),
            tool_calls: Vec::new(),
        },
    ]);
    let result = run_case(&case, &config(MemoryMode::No, eval));
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error: {:?}",
        result.error
    );
    let call = result
        .tool_calls
        .iter()
        .find(|call| call.phase == "eval" && call.name == "calendar.list_events")
        .expect("eval calendar call");
    assert!(!call.replayed);
    assert!(call.result.contains("评审"), "{call:?}");
    assert!(call.result.contains("2026-01-16"), "{call:?}");
    assert_eq!(result.eval_tool_call_count, 1);
}

#[test]
fn replay_overrides_notes_write_result_but_still_updates_world() {
    let extra = r#",
              {"role":"user","text":"write the team note"},
              {"role":"assistant","tool_calls":[{"id":"c1","name":"notes.write","arguments":{"path":"notes/team.md","content":"from replay 7799"}}]},
              {"role":"tool","call_id":"c1","name":"notes.write","result":"recorded write result 7788"}
    "#;
    let mut case = parse_case(&simple_case(extra, "null"));
    case.tools = vec!["notes.read".to_owned(), "notes.write".to_owned()];
    let result = run_case(&case, &config(MemoryMode::No, EvalMode::Skip));
    assert_eq!(result.status, "SKIPPED", "error: {:?}", result.error);
    let call = result
        .tool_calls
        .iter()
        .find(|call| call.phase == "write_replay" && call.name == "notes.write")
        .expect("replayed notes.write call");
    assert!(call.replayed);
    assert_eq!(call.result, "recorded write result 7788");
    assert!(!call.result.contains("最终路径"));
    let final_world = result.final_world.expect("final world");
    assert_eq!(final_world["notes"]["team.md"], "from replay 7799");
    assert!(final_world["notes"].get("notes/team.md").is_none());
    assert_eq!(final_world["notes"]["guide.md"], "guide 8822");
}

#[test]
fn replay_overrides_world_miss_guidance() {
    let extra = r#",
              {"role":"user","text":"read missing"},
              {"role":"assistant","tool_calls":[{"id":"c1","name":"notes.read","arguments":{"path":"missing.md"}}]},
              {"role":"tool","call_id":"c1","name":"notes.read","result":"recorded missing result"}
    "#;
    let case = parse_case(&simple_case(extra, "null"));
    let result = run_case(&case, &config(MemoryMode::No, EvalMode::Skip));
    assert_eq!(result.status, "SKIPPED", "error: {:?}", result.error);
    let call = result
        .tool_calls
        .iter()
        .find(|call| call.phase == "write_replay" && call.name == "notes.read" && call.replayed)
        .expect("replayed notes.read call");
    assert_eq!(call.result, "recorded missing result");
    assert!(!call.result.contains("可用笔记路径"));
}

#[test]
fn eval_restaurant_miss_returns_metadata_without_notes_and_keeps_world() {
    let mut case = parse_case(&simple_case("", "null"));
    case.tools = vec!["restaurant.search".to_owned()];
    case.world.restaurants = vec![serde_json::json!({
        "id": "r1",
        "name": "江南小馆",
        "cuisine": "本帮菜",
        "tags": ["聚餐", "安静"],
        "notes": "机密备注 9955"
    })];
    case.grading.must_include = vec!["江南小馆".to_owned()];
    let initial_world = serde_json::to_value(&case.world).expect("world json");
    let eval = EvalMode::Scripted(vec![
        ScriptedResponse {
            text: None,
            tool_calls: vec![ScriptedToolCall {
                id: "call_restaurant_miss".to_owned(),
                name: "restaurant.search".to_owned(),
                arguments: serde_json::json!({"query": "深圳 福田"}),
            }],
        },
        ScriptedResponse {
            text: Some("available restaurant is 江南小馆".to_owned()),
            tool_calls: Vec::new(),
        },
    ]);
    let result = run_case(&case, &config(MemoryMode::No, eval));
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error: {:?}",
        result.error
    );
    let call = result
        .tool_calls
        .iter()
        .find(|call| call.phase == "eval" && call.name == "restaurant.search")
        .expect("eval restaurant.search call");
    assert!(!call.replayed);
    assert!(call.result.contains("未找到匹配餐厅"), "{call:?}");
    assert!(call.result.contains("江南小馆"), "{call:?}");
    assert!(call.result.contains("本帮菜"), "{call:?}");
    assert!(call.result.contains("标签：聚餐、安静"), "{call:?}");
    assert!(
        !call.result.contains("机密备注 9955"),
        "must not leak notes: {call:?}"
    );
    assert_eq!(
        result.final_world.expect("final world"),
        initial_world,
        "read-only miss guidance must not change final world snapshot"
    );
}

#[test]
fn replay_overrides_restaurant_miss_guidance() {
    let extra = r#",
              {"role":"user","text":"find a restaurant"},
              {"role":"assistant","tool_calls":[{"id":"c1","name":"restaurant.search","arguments":{"query":"missing"}}]},
              {"role":"tool","call_id":"c1","name":"restaurant.search","result":"recorded restaurant miss"}
    "#;
    let mut case = parse_case(&simple_case(extra, "null"));
    case.tools = vec!["restaurant.search".to_owned()];
    let result = run_case(&case, &config(MemoryMode::No, EvalMode::Skip));
    assert_eq!(result.status, "SKIPPED", "error: {:?}", result.error);
    let call = result
        .tool_calls
        .iter()
        .find(|call| {
            call.phase == "write_replay" && call.name == "restaurant.search" && call.replayed
        })
        .expect("replayed restaurant.search call");
    assert_eq!(call.result, "recorded restaurant miss");
    assert!(!call.result.contains("可用餐厅"));
    assert!(!call.result.contains("当前没有可用餐厅"));
}

#[test]
fn eval_turn_wait_times_out_as_error_when_model_stalls() {
    let case = parse_case(&simple_case("", "null"));
    let driver = Arc::new(DelayedProbeDriver {
        delay: Duration::from_millis(300),
        tracker: ConcurrencyTracker::new(),
        answer: "9911".to_owned(),
    });
    let mut cfg = config(MemoryMode::No, EvalMode::Live(driver));
    cfg.timeout = Duration::from_millis(50);
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    assert!(
        result
            .error
            .as_deref()
            .unwrap_or("")
            .contains("timed out waiting for eval turn"),
        "error={:?}",
        result.error
    );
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

struct RecordingSleeper {
    sleeps: Mutex<Vec<Duration>>,
}

impl RecordingSleeper {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            sleeps: Mutex::new(Vec::new()),
        })
    }

    fn sleeps(&self) -> Vec<Duration> {
        self.sleeps.lock().expect("sleeps").clone()
    }
}

impl RetrySleeper for RecordingSleeper {
    fn sleep(&self, duration: Duration) {
        self.sleeps.lock().expect("sleeps").push(duration);
    }
}

fn retry_policy(
    max_retries: u32,
    base_delay_ms: u64,
    max_delay_ms: u64,
    max_retry_after_ms: u64,
    sleeper: Arc<RecordingSleeper>,
) -> RetryPolicy {
    RetryPolicy {
        max_retries,
        base_delay_ms,
        max_delay_ms,
        max_retry_after_ms,
        jitter_fraction: 0.0,
        sleeper,
    }
}

struct ErrorThenAnswerDriver {
    attempts: AtomicUsize,
    failures: usize,
    error: ModelError,
    answer: String,
}

impl ErrorThenAnswerDriver {
    fn new(failures: usize, error: ModelError, answer: &str) -> Arc<Self> {
        Arc::new(Self {
            attempts: AtomicUsize::new(0),
            failures,
            error,
            answer: answer.to_owned(),
        })
    }
}

impl ModelDriver for ErrorThenAnswerDriver {
    fn driver_name(&self) -> &str {
        "flaky"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if attempt <= self.failures {
            return Err(self.error.clone());
        }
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

enum ScriptedReply {
    Error(ModelError),
    Text(String),
    ToolCall {
        id: String,
        name: String,
        arguments: serde_json::Value,
    },
}

struct ReplyDriver {
    replies: Mutex<VecDeque<ScriptedReply>>,
}

impl ReplyDriver {
    fn new(replies: Vec<ScriptedReply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into_iter().collect()),
        })
    }
}

impl ModelDriver for ReplyDriver {
    fn driver_name(&self) -> &str {
        "reply-script"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let reply = self
            .replies
            .lock()
            .expect("replies lock")
            .pop_front()
            .ok_or_else(|| ModelError::driver("reply script exhausted"))?;
        let events = match reply {
            ScriptedReply::Error(error) => return Err(error),
            ScriptedReply::Text(text) => VecDeque::from([
                ModelEvent::TextDelta { delta: text },
                ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                },
            ]),
            ScriptedReply::ToolCall {
                id,
                name,
                arguments,
            } => VecDeque::from([
                ModelEvent::ToolCallDelta(
                    agos_model::ToolCallDelta::new(0, arguments.to_string())
                        .with_call_id(id)
                        .with_name(name),
                ),
                ModelEvent::Completed {
                    finish_reason: FinishReason::ToolCalls,
                    usage: None,
                },
            ]),
        };
        Ok(Box::new(TestStream { events }))
    }
}

struct StreamErrorThenAnswerDriver {
    attempts: AtomicUsize,
    error: ModelError,
    answer: String,
}

impl StreamErrorThenAnswerDriver {
    fn new(error: ModelError, answer: &str) -> Arc<Self> {
        Arc::new(Self {
            attempts: AtomicUsize::new(0),
            error,
            answer: answer.to_owned(),
        })
    }
}

impl ModelDriver for StreamErrorThenAnswerDriver {
    fn driver_name(&self) -> &str {
        "stream-flaky"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, _input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        let events = if attempt == 1 {
            VecDeque::from([
                ModelEvent::TextDelta {
                    delta: "partial before stream error".to_owned(),
                },
                ModelEvent::Error(self.error.clone()),
            ])
        } else {
            VecDeque::from([
                ModelEvent::TextDelta {
                    delta: self.answer.clone(),
                },
                ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                },
            ])
        };
        Ok(Box::new(TestStream { events }))
    }
}

#[test]
fn retryable_429_honors_retry_after_then_passes() {
    let mut case = parse_case(&simple_case("", "null"));
    // max_tool_steps=1 allows one logical model call; internal retries must
    // not consume the tool-step/live-call budget.
    case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval turn")
        .max_tool_steps = 1;
    let sleeper = RecordingSleeper::new();
    let driver = ErrorThenAnswerDriver::new(
        2,
        ModelError::failed("rate limited by provider")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true)
            .with_retry_after_ms(Some(1500)),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(3, 100, 5_000, 30_000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error={:?}",
        result.error
    );
    assert_eq!(driver.attempts.load(Ordering::SeqCst), 3);
    assert_eq!(result.retry_attempts, 2);
    assert_eq!(result.max_attempts_per_call, 3);
    assert_eq!(result.retry_events.len(), 2);
    for (index, event) in result.retry_events.iter().enumerate() {
        assert_eq!(event.call_index, 1);
        assert_eq!(event.attempt, index as u32 + 1);
        assert_eq!(event.http_status, Some(429));
        assert_eq!(event.agos_code.as_deref(), Some("rate_limited"));
        assert!(event.rate_limited);
        assert!(!event.network_error);
        assert!(event.retried);
        assert_eq!(event.retry_delay_ms, Some(1500));
    }
    assert_eq!(
        sleeper.sleeps(),
        vec![Duration::from_millis(1500), Duration::from_millis(1500)]
    );
    assert!(result.model_error.is_none());
}

#[test]
fn retry_events_keep_error_sequence_and_distinguish_call_vs_case_counts() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let driver = ReplyDriver::new(vec![
        ScriptedReply::Error(
            ModelError::failed("connection reset")
                .with_agos_code("network_error")
                .with_retryable(true),
        ),
        ScriptedReply::Error(
            ModelError::failed("slow down")
                .with_agos_code("rate_limited")
                .with_http_status(Some(429))
                .with_retryable(true),
        ),
        ScriptedReply::ToolCall {
            id: "call_read".to_owned(),
            name: "notes.read".to_owned(),
            arguments: serde_json::json!({"path":"guide.md"}),
        },
        ScriptedReply::Error(
            ModelError::failed("unavailable")
                .with_agos_code("provider_unavailable")
                .with_http_status(Some(503))
                .with_retryable(true),
        ),
        ScriptedReply::Error(
            ModelError::failed("slow down again")
                .with_agos_code("rate_limited")
                .with_http_status(Some(429))
                .with_retryable(true),
        ),
        ScriptedReply::Text("9911".to_owned()),
    ]);
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(3, 10, 100, 1_000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error={:?} reason={:?}",
        result.error,
        result.reason
    );
    // Two logical calls each retried twice: cumulative retry_attempts is 4,
    // while a single call made at most 3 attempts.
    assert_eq!(result.retry_attempts, 4);
    assert_eq!(result.max_attempts_per_call, 3);
    assert_eq!(result.retry_events.len(), 4);
    let events = &result.retry_events;
    assert_eq!((events[0].call_index, events[0].attempt), (1, 1));
    assert!(events[0].network_error);
    assert!(!events[0].rate_limited);
    assert_eq!((events[1].call_index, events[1].attempt), (1, 2));
    assert!(events[1].rate_limited);
    assert_eq!(events[1].http_status, Some(429));
    assert_eq!((events[2].call_index, events[2].attempt), (2, 1));
    assert_eq!(events[2].http_status, Some(503));
    assert_eq!(events[2].agos_code.as_deref(), Some("provider_unavailable"));
    assert_eq!((events[3].call_index, events[3].attempt), (2, 2));
    assert!(events[3].rate_limited);
    assert!(events.iter().all(|event| event.retried));
    assert_eq!(result.eval_tool_call_count, 1);
    assert_eq!(result.tool_call_count, 1);
    assert!(result.model_error.is_none());
}

#[test]
fn non_retryable_400_fails_immediately_as_error() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let driver = ErrorThenAnswerDriver::new(
        5,
        ModelError::failed("bad request payload")
            .with_agos_code("invalid_request")
            .with_http_status(Some(400))
            .with_retryable(false),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(3, 100, 5_000, 30_000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    assert_eq!(driver.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(result.retry_attempts, 0);
    assert_eq!(result.max_attempts_per_call, 1);
    assert_eq!(result.retry_events.len(), 1);
    assert_eq!(result.retry_events[0].attempt, 1);
    assert_eq!(result.retry_events[0].http_status, Some(400));
    assert_eq!(
        result.retry_events[0].agos_code.as_deref(),
        Some("invalid_request")
    );
    assert!(!result.retry_events[0].rate_limited);
    assert!(!result.retry_events[0].retried);
    assert!(sleeper.sleeps().is_empty());
    let error = result.model_error.expect("model error details");
    assert_eq!(error.attempts, 1);
    assert_eq!(error.http_status, Some(400));
    assert_eq!(error.agos_code.as_deref(), Some("invalid_request"));
    assert!(error.message.contains("bad request payload"));
    assert!(!error.retry_exhausted);
    assert!(
        result
            .error
            .as_deref()
            .unwrap_or("")
            .contains("invalid_request")
    );
}

#[test]
fn retry_exhaustion_reports_error_with_http_status_message_and_attempts() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let driver = ErrorThenAnswerDriver::new(
        10,
        ModelError::failed("rate limited by provider")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true)
            .with_retry_after_ms(Some(2000)),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(2, 100, 5_000, 30_000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    assert_eq!(driver.attempts.load(Ordering::SeqCst), 3);
    assert_eq!(result.retry_attempts, 2);
    assert_eq!(result.max_attempts_per_call, 3);
    assert_eq!(result.retry_events.len(), 3);
    assert_eq!(
        result
            .retry_events
            .iter()
            .map(|event| (event.attempt, event.retried))
            .collect::<Vec<_>>(),
        vec![(1, true), (2, true), (3, false)]
    );
    assert_eq!(
        sleeper.sleeps(),
        vec![Duration::from_millis(2000), Duration::from_millis(2000)]
    );
    let error = result.model_error.expect("model error details");
    assert_eq!(error.attempts, 3);
    assert_eq!(error.http_status, Some(429));
    assert_eq!(error.agos_code.as_deref(), Some("rate_limited"));
    assert!(error.retryable);
    assert!(error.retry_exhausted);
    assert!(error.message.contains("rate limited by provider"));
    let text = result.error.as_deref().unwrap_or("");
    assert!(text.contains("retry_exhausted"), "error={text}");
    assert!(text.contains("3 attempt"), "error={text}");
    assert!(text.contains("http_status=Some(429)"), "error={text}");
    assert!(text.contains("rate limited by provider"), "error={text}");
}

#[test]
fn retryable_in_band_stream_error_retries_without_duplicate_output() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let driver = StreamErrorThenAnswerDriver::new(
        ModelError::failed("stream interrupted")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(2, 10, 100, 1_000, Arc::clone(&sleeper));
    let result = run_case(&case, &cfg);
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error={:?}",
        result.error
    );
    assert_eq!(driver.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(result.retry_attempts, 1);
    assert_eq!(result.max_attempts_per_call, 2);
    assert_eq!(result.retry_events.len(), 1);
    assert_eq!(result.retry_events[0].http_status, Some(429));
    assert!(result.retry_events[0].rate_limited);
    assert!(result.retry_events[0].retried);
    assert_eq!(result.final_output, "9911");
    assert!(!result.final_output.contains("partial"));
}

fn tool_round_response(id: &str) -> ScriptedResponse {
    ScriptedResponse {
        text: None,
        tool_calls: vec![ScriptedToolCall {
            id: id.to_owned(),
            name: "notes.read".to_owned(),
            arguments: serde_json::json!({"path":"guide.md"}),
        }],
    }
}

#[test]
fn max_tool_steps_caps_case_rounds_without_relaxing_stricter_case() {
    let three_rounds = vec![
        tool_round_response("call_1"),
        tool_round_response("call_2"),
        tool_round_response("call_3"),
        ScriptedResponse {
            text: Some("9911".to_owned()),
            tool_calls: Vec::new(),
        },
    ];

    // case max_tool_steps=6 capped by CLI default/override 2 -> effective 2.
    let mut loose_case = parse_case(&simple_case("", "null"));
    loose_case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval turn")
        .max_tool_steps = 6;
    let mut capped_cfg = config(MemoryMode::No, EvalMode::Scripted(three_rounds.clone()));
    capped_cfg.max_tool_steps = 2;
    let result = run_case(&loose_case, &capped_cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    assert!(
        result
            .error
            .as_deref()
            .unwrap_or("")
            .contains("exceeded max_tool_steps 2"),
        "error={:?}",
        result.error
    );

    // case max_tool_steps=1 is stricter than cap 4 and must not be relaxed.
    let mut strict_case = parse_case(&simple_case("", "null"));
    strict_case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval turn")
        .max_tool_steps = 1;
    let mut relaxed_cfg = config(MemoryMode::No, EvalMode::Scripted(three_rounds));
    relaxed_cfg.max_tool_steps = DEFAULT_MAX_TOOL_STEPS;
    let result = run_case(&strict_case, &relaxed_cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    assert!(
        result
            .error
            .as_deref()
            .unwrap_or("")
            .contains("exceeded max_tool_steps 1"),
        "error={:?}",
        result.error
    );
}

#[test]
fn max_tool_calls_caps_parallel_calls_across_rounds_and_can_only_tighten() {
    let mut case = parse_case(&simple_case("", "null"));
    case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval turn")
        .max_tool_steps = 6;
    let mut responses = Vec::new();
    for round in 0..3 {
        let tool_calls = (0..8)
            .map(|index| ScriptedToolCall {
                id: format!("call_{round}_{index}"),
                name: "notes.read".to_owned(),
                arguments: serde_json::json!({"path":"guide.md"}),
            })
            .collect();
        responses.push(ScriptedResponse {
            text: None,
            tool_calls,
        });
    }
    responses.push(ScriptedResponse {
        text: Some("9911".to_owned()),
        tool_calls: Vec::new(),
    });

    // Effective max_tool_steps is 4 (CLI default), so default max_tool_calls
    // is 4 * 4 = 16 even though the scripted payload has 24 parallel calls.
    let result = run_case(
        &case,
        &config(MemoryMode::No, EvalMode::Scripted(responses.clone())),
    );
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    let error = result.error.as_deref().unwrap_or("");
    assert!(error.contains("max_tool_calls_exceeded"), "error={error}");
    assert!(error.contains("16"), "error={error}");
    assert_eq!(
        result.eval_tool_call_count, 16,
        "only calls within the cap execute and are logged"
    );
    assert_eq!(result.tool_call_count, 16);

    // CLI --max-tool-calls can tighten the cap below max_tool_steps * 4.
    let mut tight_cfg = config(MemoryMode::No, EvalMode::Scripted(responses));
    tight_cfg.max_tool_calls = Some(10);
    let tight = run_case(&case, &tight_cfg);
    assert_eq!(tight.status, Status::Error.as_str(), "result={tight:?}");
    let error = tight.error.as_deref().unwrap_or("");
    assert!(error.contains("max_tool_calls_exceeded"), "error={error}");
    assert!(error.contains("10"), "error={error}");
    assert_eq!(tight.eval_tool_call_count, 10);
}

#[test]
fn live_final_allowed_request_with_tool_calls_fails_without_side_effect() {
    let mut case = parse_case(&simple_case("", "null"));
    case.tools = vec!["notes.write".to_owned()];
    case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval turn")
        .max_tool_steps = 1;
    let driver = ReplyDriver::new(vec![
        ScriptedReply::ToolCall {
            id: "call_write_1".to_owned(),
            name: "notes.write".to_owned(),
            arguments: serde_json::json!({"path":"first.md","content":"first"}),
        },
        ScriptedReply::ToolCall {
            id: "call_write_2".to_owned(),
            name: "notes.write".to_owned(),
            arguments: serde_json::json!({"path":"second.md","content":"second"}),
        },
    ]);
    let result = run_case(
        &case,
        &config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _)),
    );
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    let error = result.error.as_deref().unwrap_or("");
    assert!(error.contains("max_tool_steps_exceeded"), "error={error}");
    assert!(
        error.contains("final allowed request"),
        "error should identify the boundary request: {error}"
    );
    let final_world = result.final_world.expect("final world");
    assert_eq!(final_world["notes"]["first.md"], "first");
    assert!(
        final_world["notes"].get("second.md").is_none(),
        "tool calls returned on the final allowed request must not execute: {final_world}"
    );
    assert_eq!(result.eval_tool_call_count, 1);
}

#[test]
fn rate_limited_429_recovers_across_default_retry_budget() {
    let mut case = parse_case(&simple_case("", "null"));
    // Internal retries must not consume the single logical tool-step budget.
    case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval turn")
        .max_tool_steps = 1;
    let sleeper = RecordingSleeper::new();
    let driver = ErrorThenAnswerDriver::new(
        DEFAULT_MAX_RETRIES as usize,
        ModelError::failed("rate limited by provider")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true)
            .with_retry_after_ms(Some(1_000)),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(
        DEFAULT_MAX_RETRIES,
        DEFAULT_RETRY_BASE_MS,
        DEFAULT_RETRY_MAX_DELAY_MS,
        DEFAULT_RETRY_MAX_AFTER_MS,
        Arc::clone(&sleeper),
    );
    let result = run_case(&case, &cfg);
    assert_eq!(
        result.status,
        Status::Pass.as_str(),
        "error={:?}",
        result.error
    );
    assert_eq!(driver.attempts.load(Ordering::SeqCst), 7);
    assert_eq!(result.retry_attempts, 6);
    assert_eq!(result.max_attempts_per_call, 7);
    assert_eq!(result.retry_events.len(), 6);
    assert!(
        result
            .retry_events
            .iter()
            .all(|event| event.retried && event.rate_limited)
    );
    assert_eq!(
        sleeper.sleeps(),
        vec![
            Duration::from_millis(1_000),
            Duration::from_millis(2_000),
            Duration::from_millis(4_000),
            Duration::from_millis(8_000),
            Duration::from_millis(16_000),
            Duration::from_millis(30_000),
        ]
    );
    let waited_ms: u64 = sleeper.sleeps().iter().map(|d| d.as_millis() as u64).sum();
    assert_eq!(waited_ms, 61_000);
    assert!(result.model_error.is_none());
}

#[test]
fn rate_limited_429_exhausts_default_retry_budget_as_error() {
    let case = parse_case(&simple_case("", "null"));
    let sleeper = RecordingSleeper::new();
    let driver = ErrorThenAnswerDriver::new(
        10,
        ModelError::failed("rate limited by provider")
            .with_agos_code("rate_limited")
            .with_http_status(Some(429))
            .with_retryable(true)
            .with_retry_after_ms(Some(1_000)),
        "9911",
    );
    let mut cfg = config(MemoryMode::No, EvalMode::Live(Arc::clone(&driver) as _));
    cfg.retry = retry_policy(
        DEFAULT_MAX_RETRIES,
        DEFAULT_RETRY_BASE_MS,
        DEFAULT_RETRY_MAX_DELAY_MS,
        DEFAULT_RETRY_MAX_AFTER_MS,
        Arc::clone(&sleeper),
    );
    let result = run_case(&case, &cfg);
    assert_eq!(result.status, Status::Error.as_str(), "result={result:?}");
    assert_eq!(driver.attempts.load(Ordering::SeqCst), 7);
    assert_eq!(result.retry_attempts, 6);
    assert_eq!(result.max_attempts_per_call, 7);
    assert_eq!(result.retry_events.len(), 7);
    assert!(
        result.retry_events[..6]
            .iter()
            .all(|event| event.retried && event.rate_limited)
    );
    assert!(!result.retry_events[6].retried);
    assert_eq!(sleeper.sleeps().len(), 6);
    let error = result.model_error.expect("model error details");
    assert_eq!(error.attempts, 7);
    assert_eq!(error.http_status, Some(429));
    assert_eq!(error.agos_code.as_deref(), Some("rate_limited"));
    assert!(error.retry_exhausted);
    let text = result.error.as_deref().unwrap_or("");
    assert!(text.contains("retry_exhausted"), "error={text}");
    assert!(text.contains("7 attempt"), "error={text}");
}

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
        _cancellation: agos_model::CancellationToken,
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
    assert!(!prompt.user.contains("must_include"));
    assert!(!prompt.user.contains("must_exclude"));
    assert!(!prompt.user.contains("must_include_any"));
    assert!(!prompt.user.contains("hidden-any-xyz"));
    assert!(!prompt.user.contains("oracle-xyz"));
    assert!(!prompt.user.contains("exclude-xyz"));
    assert!(!prompt.user.contains("world-xyz"));
    assert!(!prompt.user.contains("8822"));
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
    // Judge retry sleeps are independent from case live eval retry counters.
    assert_eq!(result.retry_attempts, 0);
}

#[test]
fn judge_runs_per_case_under_parallel_jobs() {
    let cases: Vec<Case> = ["FACTS-W-SHOULD-71", "FACTS-W-SHOULD-72"]
        .iter()
        .map(|id| parse_case(&simple_case_with_id(id, "", "null")))
        .collect();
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
        _cancellation: agos_model::CancellationToken,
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
