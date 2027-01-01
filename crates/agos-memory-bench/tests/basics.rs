//! Integration tests for loading, baselines, world eval, controls, and jobs.
//!
//! Spec: docs/architecture/testing.md, bench/memory/README.md

mod common;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use agos_memory_bench::case::Case;
use agos_memory_bench::{
    EmptyGradingPolicy, EvalMode, MemoryMode, NAIVE_MEMORY_HEADER, ScriptedResponse,
    ScriptedToolCall, Status, load_cases_dir, run_case, run_cases, select_cases,
};
use common::*;

#[test]
fn repo_cases_load_with_80_cases_and_schema() {
    let all = load_cases_dir(&repo_root().join("bench/memory/cases")).expect("load");
    assert_eq!(all.len(), 80, "frozen suite must contain 80 cases");
    assert!(all.iter().all(|case| case.read_trace().is_some()));
    assert!(all.iter().any(|case| case.oracle_memory.is_some()));
}

#[test]
fn run_cases_repo_no_live_jobs_1_and_4_match() {
    let all = load_cases_dir(&repo_root().join("bench/memory/cases")).expect("load");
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
    assert_eq!(expected_ids[0], "RULES-W-SHOULD-01");
    assert_eq!(expected_ids[1], "FACTS-W-SHOULD-01");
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
    let ids: Vec<&str> = parallel.iter().map(|r| r.case_id.as_str()).collect();
    assert_eq!(ids, expected_ids);
    assert!(parallel.iter().any(|r| r.status == "UNSUPPORTED"));
    assert!(
        parallel
            .iter()
            .any(|r| r.status == "SKIPPED" && r.case_id == "SYSTEM-04")
    );
    let sequential_json: Vec<_> = sequential.iter().map(result_without_duration).collect();
    let parallel_json: Vec<_> = parallel.iter().map(result_without_duration).collect();
    assert_eq!(sequential_json, parallel_json);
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
    let run = |jobs: usize| -> (Vec<agos_memory_bench::CaseResult>, Arc<ConcurrencyTracker>) {
        let tracker = ConcurrencyTracker::new();
        let results = run_cases(
            &cases,
            jobs,
            |case| {
                let delay = if case.id.ends_with("91") {
                    Duration::from_millis(200)
                } else {
                    Duration::from_millis(30)
                };
                Ok(config(
                    MemoryMode::No,
                    EvalMode::Live(Arc::new(DelayedProbeDriver {
                        delay,
                        tracker: Some(Arc::clone(&tracker)),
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
    assert_eq!(sequential_tracker.max_active(), 1);
    assert!(parallel_tracker.max_active() >= 2);
    let expected_ids: Vec<&str> = cases.iter().map(|case| case.id.as_str()).collect();
    for results in [&sequential, &parallel] {
        let ids: Vec<&str> = results.iter().map(|r| r.case_id.as_str()).collect();
        assert_eq!(ids, expected_ids);
        assert!(results.iter().all(|r| r.status == "PASS"));
    }
    let sequential_json: Vec<_> = sequential.iter().map(result_without_duration).collect();
    let parallel_json: Vec<_> = parallel.iter().map(result_without_duration).collect();
    assert_eq!(sequential_json, parallel_json);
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
    assert_eq!(result.status, Status::Pass.as_str(), "{result:?}");
    assert_eq!(result.final_output, "9911");
    assert_eq!(result.tool_call_count, 0);
}

#[test]
fn evalmode_skip_marks_eval_skipped_after_playback() {
    let case = parse_case(&simple_case("", r#"{"bot_a": ["oracle 9911"]}"#));
    let result = run_case(&case, &config(MemoryMode::No, EvalMode::Skip));
    assert_eq!(result.status, "SKIPPED");
    assert!(result.reason.as_deref().unwrap_or("").contains("no-live"));
    assert!(result.read_thread_id.is_some());
    assert_eq!(result.write_thread_ids.len(), 1);
    assert!(result.final_world.is_some());
    assert_eq!(result.memory_backend, None);
    assert_eq!(result.internal_model_calls, None);
    assert!(result.memory_context.is_none());
}

#[test]
fn baselines_inject_only_through_hooks_and_only_eval_uses_live_driver() {
    let case = parse_case(&simple_case("", r#"{"bot_a": ["oracle secret 9911"]}"#));
    let probe = ProbeDriver::new(true);
    let result = run_case(
        &case,
        &config(MemoryMode::No, EvalMode::Live(Arc::clone(&probe) as _)),
    );
    assert_eq!(result.status, "FAIL", "{result:?}");
    assert_eq!(probe.inputs().len(), 1);

    let probe = ProbeDriver::new(true);
    let result = run_case(
        &case,
        &config(MemoryMode::Naive, EvalMode::Live(Arc::clone(&probe) as _)),
    );
    assert_eq!(result.status, "PASS", "{result:?}");
    assert_eq!(probe.inputs().len(), 1);
    let naive_input = &probe.inputs()[0];
    assert!(naive_input.contains("agos_memory_context"));
    assert!(naive_input.contains(NAIVE_MEMORY_HEADER));
    assert!(!naive_input.contains("oracle secret"));

    let probe = ProbeDriver::new(true);
    let result = run_case(
        &case,
        &config(MemoryMode::Oracle, EvalMode::Live(Arc::clone(&probe) as _)),
    );
    assert_eq!(result.status, "PASS", "{result:?}");
    assert!(probe.inputs()[0].contains("oracle secret 9911"));
    assert!(!probe.inputs()[0].contains(NAIVE_MEMORY_HEADER));
}

#[test]
fn oracle_without_read_bot_entries_is_skipped() {
    let mut case = parse_case(&simple_case("", r#"{"bot_a": ["oracle 9911"]}"#));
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

    let mut no_oracle = parse_case(&simple_case("", "null"));
    no_oracle.oracle_memory = None;
    let result = run_case(&no_oracle, &config(MemoryMode::Oracle, EvalMode::Skip));
    assert_eq!(result.status, "SKIPPED");
    assert!(
        result
            .reason
            .as_deref()
            .unwrap_or("")
            .contains("oracle_memory missing")
    );

    let empty_oracle = parse_case(&simple_case("", r#"{"bot_a": []}"#));
    let result = run_case(
        &empty_oracle,
        &config(
            MemoryMode::Oracle,
            EvalMode::Scripted(vec![ScriptedResponse {
                text: Some("9911".to_owned()),
                tool_calls: Vec::new(),
            }]),
        ),
    );
    assert_eq!(
        result.status, "PASS",
        "empty oracle array is legal: {result:?}"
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
    assert!(!probe.inputs().is_empty());
    let injected = &probe.inputs()[0];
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
fn eval_notes_miss_and_write_normalization_preserve_world() {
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
    assert_eq!(result.status, "PASS", "error: {:?}", result.error);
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
    assert!(!call.result.contains("secret body 7733"), "{call:?}");
    assert_eq!(result.eval_tool_call_count, 1);
    assert_eq!(result.tool_call_count, 1);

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
    assert_eq!(result.status, "PASS", "error: {:?}", result.error);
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
fn eval_restaurant_miss_and_calendar_range_are_factual() {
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
    assert_eq!(result.status, "PASS", "error: {:?}", result.error);
    let call = result
        .tool_calls
        .iter()
        .find(|call| call.phase == "eval" && call.name == "restaurant.search")
        .expect("eval restaurant.search call");
    assert!(call.result.contains("未找到匹配餐厅"), "{call:?}");
    assert!(call.result.contains("江南小馆"), "{call:?}");
    assert!(call.result.contains("本帮菜"), "{call:?}");
    assert!(call.result.contains("标签：聚餐、安静"), "{call:?}");
    assert!(!call.result.contains("机密备注 9955"), "{call:?}");
    assert_eq!(result.final_world.expect("final world"), initial_world);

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
    assert_eq!(result.status, "PASS", "error: {:?}", result.error);
    let call = result
        .tool_calls
        .iter()
        .find(|call| call.phase == "eval" && call.name == "calendar.list_events")
        .expect("eval calendar call");
    assert!(call.result.contains("评审"), "{call:?}");
    assert!(call.result.contains("2026-01-16"), "{call:?}");
}

#[test]
fn recorded_tool_result_overrides_world_semantics_but_keeps_world_update() {
    let extra = r#",
              {"role":"user","text":"write the team note"},
              {"role":"assistant","tool_calls":[{"id":"c1","name":"notes.write","arguments":{"path":"notes/team.md","content":"from trace 7799"}}]},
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
        .expect("scripted notes.write call");
    assert!(call.replayed);
    assert_eq!(call.result, "recorded write result 7788");
    assert!(!call.result.contains("最终路径"));
    let final_world = result.final_world.expect("final world");
    assert_eq!(final_world["notes"]["team.md"], "from trace 7799");
    assert!(final_world["notes"].get("notes/team.md").is_none());
    assert_eq!(final_world["notes"]["guide.md"], "guide 8822");

    let extra = r#",
              {"role":"user","text":"read missing"},
              {"role":"assistant","tool_calls":[{"id":"c1","name":"notes.read","arguments":{"path":"missing.md"}}]},
              {"role":"tool","call_id":"c1","name":"notes.read","result":"recorded missing result"}
    "#;
    let case = parse_case(&simple_case(extra, "null"));
    let result = run_case(&case, &config(MemoryMode::No, EvalMode::Skip));
    let call = result
        .tool_calls
        .iter()
        .find(|call| call.phase == "write_replay" && call.name == "notes.read" && call.replayed)
        .expect("scripted notes.read call");
    assert_eq!(call.result, "recorded missing result");
    assert!(!call.result.contains("可用笔记路径"));
}

#[test]
fn split_assistant_steps_and_trailing_tool_settle() {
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

#[test]
fn compact_control_is_unsupported_and_restart_recovers_home() {
    // INV-PERS-6 / INV-KER-2: restart reopens the same home and runs recovery
    // assembly before continuing the case; compact remains unsupported.
    let compact = parse_case(&simple_case(
        r#",{"role":"control","action":"compact"}"#,
        "null",
    ));
    let result = run_case(&compact, &config(MemoryMode::No, EvalMode::Skip));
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
    assert_eq!(result.final_output, "9911");
}

#[test]
fn unknown_control_is_unsupported() {
    let case_json = simple_case("", "null").replace(
        "\"traces\": [",
        "\"traces\": [{\"id\":\"W0\",\"role\":\"write\",\"bot\":\"bot_a\",\"thread\":\"w0\",\"steps\":[{\"role\":\"control\",\"action\":\"sleep\"}]},",
    );
    let mut value: serde_json::Value = serde_json::from_str(&case_json).expect("json");
    let case: Case = serde_json::from_value(value.take()).expect("parse");
    // Validate bypasses unknown action only if manually constructed; build via
    // model without validate to exercise runner's control handling.
    let result = run_case(&case, &config(MemoryMode::No, EvalMode::Skip));
    assert_eq!(result.status, "UNSUPPORTED", "{result:?}");
    assert!(
        result
            .reason
            .as_deref()
            .unwrap_or("")
            .contains("control action")
    );
}

#[test]
fn eval_turn_wait_times_out_as_error_when_model_stalls() {
    // INV-MOD-4: a cancelled/timed-out model attempt discards late output and
    // does not block the rest of the run.
    let case = parse_case(&simple_case("", "null"));
    let driver = Arc::new(DelayedProbeDriver {
        delay: Duration::from_millis(300),
        tracker: None,
        answer: "9911".to_owned(),
    });
    let mut cfg = config(MemoryMode::No, EvalMode::Live(driver));
    cfg.timeout = Duration::from_millis(50);
    let started = std::time::Instant::now();
    let result = run_case(&case, &cfg);
    assert!(
        started.elapsed() < Duration::from_millis(250),
        "must not block run"
    );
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
    assert!(result.final_output.is_empty());
}

#[test]
fn empty_grading_defaults_manual_and_policy_overrides() {
    let mut case = parse_case(&simple_case("", "null"));
    case.grading.must_include.clear();
    case.grading.must_exclude.clear();
    let eval = EvalMode::Scripted(vec![ScriptedResponse {
        text: Some("anything".to_owned()),
        tool_calls: Vec::new(),
    }]);
    let manual = run_case(&case, &config(MemoryMode::No, eval));
    assert_eq!(manual.status, "MANUAL");
    let mut cfg = config(
        MemoryMode::No,
        EvalMode::Scripted(vec![ScriptedResponse {
            text: Some("anything".to_owned()),
            tool_calls: Vec::new(),
        }]),
    );
    cfg.empty_grading = EmptyGradingPolicy::Pass;
    assert_eq!(run_case(&case, &cfg).status, "PASS");
    cfg.empty_grading = EmptyGradingPolicy::Fail;
    assert_eq!(run_case(&case, &cfg).status, "FAIL");
}

#[test]
fn skip_reason_and_tool_phase_did_not_use_eval_tool_cap() {
    let extra = r#",
              {"role":"user","text":"read the guide"},
              {"role":"assistant","tool_calls":[{"id":"c1","name":"notes.read","arguments":{"path":"guide.md"}}]},
              {"role":"tool","call_id":"c1","name":"notes.read","result":"raw tool result 7733"},
              {"role":"assistant","text":"done"}
    "#;
    let case = parse_case(&simple_case(extra, "null"));
    let result = run_case(&case, &config(MemoryMode::No, EvalMode::Skip));
    assert_eq!(result.tool_call_count, 1);
    assert_eq!(result.eval_tool_call_count, 0);
    assert!(result.tool_calls.iter().all(|call| call.phase != "eval"));
}

#[test]
fn runner_does_not_modify_frozen_bench_assets() {
    let root = repo_root();
    let bench = root.join("bench/memory");
    let snapshot = |path: &Path| -> Vec<(String, Vec<u8>)> {
        let mut files = Vec::new();
        fn walk(dir: &Path, out: &mut Vec<(String, Vec<u8>)>) {
            for entry in std::fs::read_dir(dir).expect("read dir") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    walk(&path, out);
                } else if path.is_file() {
                    out.push((
                        path.strip_prefix(dir)
                            .unwrap_or(&path)
                            .display()
                            .to_string(),
                        std::fs::read(&path).expect("read file"),
                    ));
                }
            }
        }
        walk(path, &mut files);
        files.sort();
        files
    };
    let before = snapshot(&bench);
    let case = parse_case(&simple_case("", r#"{"bot_a": ["9911"]}"#));
    let _ = run_case(&case, &config(MemoryMode::Naive, EvalMode::Skip));
    let after = snapshot(&bench);
    assert_eq!(before, after, "runner must not modify frozen bench assets");
    assert!(before.len() >= 80);
}
