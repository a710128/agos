//! Real memory subsystem dry-run tests (offline, stub background driver).
//!
//! Spec: docs/architecture/testing.md, docs/architecture/memory-store.md,
//! docs/architecture/memory-retrieval.md, bench/memory/README.md

mod common;

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};

use agos_domain::FinishReason;
use agos_memory_bench::{
    EvalMode, MemoryMode, NAIVE_MEMORY_HEADER, load_cases_dir, run_case, select_cases,
};
use agos_model::{ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream, ToolCallDelta};
use common::*;

const MEMORY_TOOLS: [&str; 5] = [
    "memory_list",
    "memory_read",
    "memory_read_history",
    "memory_search",
    "memory_search_journal",
];

struct MemoryToolLoopDriver {
    tool_names: Mutex<Vec<Vec<String>>>,
    calls: Mutex<usize>,
}

impl MemoryToolLoopDriver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            tool_names: Mutex::new(Vec::new()),
            calls: Mutex::new(0),
        })
    }

    fn tool_names(&self) -> Vec<Vec<String>> {
        self.tool_names.lock().expect("tool names lock").clone()
    }
}

impl ModelDriver for MemoryToolLoopDriver {
    fn driver_name(&self) -> &str {
        "memory-tool-loop-probe"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let names = input.tool_names();
        self.tool_names
            .lock()
            .expect("tool names lock")
            .push(names.clone());
        let call_index = {
            let mut calls = self.calls.lock().expect("calls lock");
            *calls += 1;
            *calls
        };
        let events = if call_index == 1 && names.iter().any(|name| name == "memory_search") {
            VecDeque::from([
                ModelEvent::ToolCallDelta(
                    ToolCallDelta::new(0, r#"{"query":"code"}"#.to_owned())
                        .with_call_id("call_memory_loop")
                        .with_name("memory_search"),
                ),
                ModelEvent::Completed {
                    finish_reason: FinishReason::ToolCalls,
                    usage: None,
                },
            ])
        } else {
            VecDeque::from([
                ModelEvent::TextDelta {
                    delta: "9911".to_owned(),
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

#[derive(Default)]
struct RecordingBackgroundDriver {
    tool_names: Mutex<Vec<Vec<String>>>,
    permission_notes: Mutex<Vec<Option<String>>>,
}

impl RecordingBackgroundDriver {
    fn tool_names(&self) -> Vec<Vec<String>> {
        self.tool_names.lock().expect("tool names lock").clone()
    }

    fn permission_notes(&self) -> Vec<Option<String>> {
        self.permission_notes
            .lock()
            .expect("permission notes lock")
            .clone()
    }
}

impl ModelDriver for RecordingBackgroundDriver {
    fn driver_name(&self) -> &str {
        "recording-background"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        self.tool_names
            .lock()
            .expect("tool names lock")
            .push(input.tool_names());
        self.permission_notes
            .lock()
            .expect("permission notes lock")
            .push(
                input
                    .tail_blocks()
                    .iter()
                    .find(|block| block.marker.as_str() == agos_thread::TOOL_PERMISSION_MARKER)
                    .map(|block| block.content.clone()),
            );
        let rendered = serde_json::to_string(&input.normalized_json()).unwrap_or_default();
        let reply = if rendered.contains("<agos_memory_recall>") {
            r#"{"relevant":[],"missing":null}"#
        } else if rendered.contains("<agos_memory_tidy>") {
            r#"{"writes":[],"layout":null}"#
        } else if rendered.contains("<agos_memory_collect>") {
            r#"{"summary":"test collector found nothing to store","writes":[],"layout":null}"#
        } else {
            r#"{"relevant":[],"missing":null}"#
        };
        let events = VecDeque::from([
            ModelEvent::TextDelta {
                delta: reply.to_owned(),
            },
            ModelEvent::Completed {
                finish_reason: FinishReason::Stop,
                usage: None,
            },
        ]);
        Ok(Box::new(TestStream { events }))
    }
}

#[test]
fn real_no_live_system_restart_runs_memory_and_recovers() {
    // INV-MEM-10 / INV-MEM-2 / INV-KER-6: real MemorySubsystem startup recovery,
    // atomic collector persistence and extension idle over the real kernel home.
    let all = load_cases_dir(&repo_root().join("bench/memory/cases")).expect("load");
    let cases = select_cases(all, &["SYSTEM-04".to_owned()]).expect("select");
    let case = &cases[0];
    let mut cfg = config(MemoryMode::Real, EvalMode::Skip);
    cfg.keep_tmp = true;
    let result = run_case(case, &cfg);
    assert_eq!(result.status, "SKIPPED", "result={result:?}");
    assert!(result.reason.as_deref().unwrap_or("").contains("no-live"));
    assert_eq!(result.memory_backend.as_deref(), Some("stub"));
    assert!(
        result.internal_model_calls.unwrap_or(0) > 0,
        "real memory background driver must run"
    );
    assert_eq!(result.internal_retries, Some(0));
    assert!(result.internal_tool_calls.is_some());
    let observed = result
        .memory_context
        .as_ref()
        .expect("real mode records memory context observation under --no-live");
    assert!(
        observed.calls > 0,
        "expected at least one real memory injection"
    );
    assert_eq!(
        observed.max_tokens_est,
        observed.max_chars.div_ceil(4),
        "max token estimate follows ceil(max_chars / 4)"
    );
    assert!(observed.avg_lines <= observed.max_lines as f64);
    assert!(observed.avg_chars <= observed.max_chars as f64);
    let turns = result
        .memory_context_turns
        .as_ref()
        .expect("per-turn materialization observation");
    assert!(turns.turns >= turns.renders);
    assert_eq!(turns.sent_calls, observed.calls);
    assert!(turns.sent_calls >= turns.renders);
    let system = result
        .system_prompt
        .as_ref()
        .expect("static system prompt observation");
    assert!(system.calls > 0);
    assert!(system.total_chars >= system.max_chars);
    assert!(system.avg_chars <= system.max_chars as f64);
    assert_eq!(
        system.avg_chars,
        system.total_chars as f64 / system.calls as f64
    );
    assert!(result.read_thread_id.is_some());
    assert_eq!(result.write_thread_ids.len(), 1);
    assert!(result.final_world.is_some());
    assert_eq!(result.tool_call_count, 1);
    assert!(
        result
            .tool_calls
            .iter()
            .all(|call| call.phase == "write_replay" && call.replayed)
    );

    let temp_home = result.temp_home.clone().expect("kept temp home");
    let root = Path::new(&temp_home);
    let bot_dirs: Vec<_> = std::fs::read_dir(root.join("bots"))
        .expect("bots dir")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .collect();
    assert_eq!(bot_dirs.len(), 1, "one runtime bot home");
    let memory = bot_dirs[0].join("memory");
    for name in ["rules.md", "facts.md", "knowledge.md", "state.json"] {
        assert!(memory.join(name).is_file(), "missing {name} in {memory:?}");
    }
    let facts = std::fs::read_to_string(memory.join("facts.md")).expect("facts page");
    assert!(
        facts.contains("Stub memory entry"),
        "stub collector should commit a real memory entry across restart: {facts}"
    );
    let journal_dir = memory.join("journal");
    assert!(journal_dir.is_dir());
    let journals: Vec<_> = std::fs::read_dir(&journal_dir)
        .expect("journal dir")
        .filter_map(Result::ok)
        .collect();
    assert!(!journals.is_empty(), "collector must write a journal line");
    let journal_text = std::fs::read_to_string(journals[0].path()).expect("journal file");
    assert!(journal_text.contains("stub collector"), "{journal_text}");
    assert!(result.tool_calls.iter().all(|call| call.phase != "eval"));
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn real_no_live_dry_run_rules_case_keeps_scripted_replay_and_memory() {
    let all = load_cases_dir(&repo_root().join("bench/memory/cases")).expect("load");
    let cases = select_cases(all, &["RULES-W-SHOULD-01".to_owned()]).expect("select");
    let case = &cases[0];
    let result = run_case(case, &config(MemoryMode::Real, EvalMode::Skip));
    assert_eq!(result.status, "SKIPPED", "result={result:?}");
    assert_eq!(result.memory_backend.as_deref(), Some("stub"));
    assert!(result.tool_call_count >= 1);
    assert!(result.tool_calls.iter().any(|call| call.replayed));
    assert!(result.internal_model_calls.unwrap_or(0) > 0);
    assert!(result.read_thread_id.is_some());
    assert!(result.final_world.is_some());
    assert!(result.model_error.is_none());
    assert!(result.error.is_none());
}

#[test]
fn real_memory_never_reads_oracle_memory() {
    // INV-MEM-18 / INV-KER-3: real memory injects a single memory context tail
    // block through the public hook chain and never reads oracle_memory.
    let case = parse_case(&simple_case("", r#"{"bot_a": ["oracle secret 9911"]}"#));
    let probe = ProbeDriver::new(true);
    let result = run_case(
        &case,
        &config(MemoryMode::Real, EvalMode::Live(Arc::clone(&probe) as _)),
    );
    assert_eq!(
        result.status, "FAIL",
        "oracle secret must not leak: {result:?}"
    );
    let input = &probe.inputs()[0];
    assert!(!input.contains("oracle secret 9911"), "{input}");
    assert!(!input.contains(NAIVE_MEMORY_HEADER), "{input}");
    assert!(input.contains("agos_memory_context"), "{input}");
    assert!(
        input.contains("Stub memory entry"),
        "real memory entries from the write trace must reach the eval wake: {input}"
    );
    assert_eq!(result.memory_backend.as_deref(), Some("stub"));
    assert!(result.internal_model_calls.unwrap_or(0) > 0);
    let observed = result.memory_context.as_ref().expect("real observation");
    assert!(observed.calls >= 1, "eval wake injects memory context");
    assert!(observed.total_lines > 0);
    assert!(observed.total_chars > 0);
    assert_eq!(
        observed.max_tokens_est,
        observed.max_chars.div_ceil(4),
        "max token estimate follows ceil(max_chars / 4)"
    );
    assert_eq!(
        observed.avg_chars,
        observed.total_chars as f64 / observed.calls as f64
    );
    let turns = result
        .memory_context_turns
        .as_ref()
        .expect("per-turn observation");
    assert_eq!(turns.sent_calls, observed.calls);
    assert!(turns.turns >= turns.renders);
    assert!(turns.renders <= turns.sent_calls);
    let system = result
        .system_prompt
        .as_ref()
        .expect("system prompt observation");
    assert!(system.calls >= 1);
    assert!(system.total_chars >= 1000);
    assert!(
        result.status == "FAIL",
        "observation must not change status: {result:?}"
    );
}

#[test]
fn real_memory_control_compact_stays_unsupported() {
    let all = load_cases_dir(&repo_root().join("bench/memory/cases")).expect("load");
    let cases = select_cases(all, &["SYSTEM-03".to_owned()]).expect("select");
    let result = run_case(&cases[0], &config(MemoryMode::Real, EvalMode::Skip));
    assert_eq!(result.status, "UNSUPPORTED");
    assert!(result.reason.as_deref().unwrap_or("").contains("compact"));
}

#[test]
fn real_eval_source_and_forks_share_case_and_memory_visible_tools() {
    // INV-KER-4 / INV-MOD-5: source Thread visible tools are the case world
    // tools plus the Bot's five memory tools; internal forks inherit the exact
    // same visible list.
    let mut case = parse_case(&simple_case("", "null"));
    case.tools = vec!["notes.read".to_owned()];
    let probe = ProbeDriver::new(false);
    let result = run_case(
        &case,
        &config(MemoryMode::Real, EvalMode::Live(Arc::clone(&probe) as _)),
    );
    assert!(result.model_error.is_none(), "{result:?}");
    let tool_names = probe.tool_names();
    assert_eq!(tool_names.len(), 1, "one eval input expected");
    let mut expected = MEMORY_TOOLS.to_vec();
    expected.push("notes_read");
    expected.sort_unstable();
    let mut actual = tool_names[0].clone();
    actual.sort_unstable();
    assert_eq!(
        actual, expected,
        "source eval Thread sees case tools plus the five memory tools"
    );
}

#[test]
fn real_eval_memory_tool_call_consumes_tool_step_and_completes() {
    // INV-KER-4: visible memory tools are real dispatchable tools on the
    // source Thread; a memory_search call consumes a tool step like any other
    // tool and the turn completes within the configured budget.
    let mut case = parse_case(&simple_case("", "null"));
    case.traces[1]
        .eval_turn
        .as_mut()
        .expect("eval turn")
        .max_tool_steps = 2;
    let driver = MemoryToolLoopDriver::new();
    let result = run_case(
        &case,
        &config(MemoryMode::Real, EvalMode::Live(Arc::clone(&driver) as _)),
    );
    assert_eq!(
        result.status, "PASS",
        "error={:?} reason={:?}",
        result.error, result.reason
    );
    assert_eq!(result.final_output, "9911");
    assert!(result.model_error.is_none());
    let tool_names = driver.tool_names();
    assert_eq!(tool_names.len(), 2, "tool call plus final answer");
    let mut expected = MEMORY_TOOLS.to_vec();
    expected.push("notes_read");
    expected.sort_unstable();
    let mut actual = tool_names[0].clone();
    actual.sort_unstable();
    assert_eq!(actual, expected);
}

#[test]
fn real_internal_memory_tasks_inherit_visible_tools_with_tail_permission_note() {
    // INV-KER-4 / INV-MEM-19 / INV-MOD-5: recall/collector forks inherit the
    // same visible tool list as the source Thread; dispatch restriction is
    // expressed only by a tail permission note listing allowed and forbidden
    // tool names.
    let case = parse_case(&simple_case("", "null"));
    let probe = ProbeDriver::new(false);
    let background = Arc::new(RecordingBackgroundDriver::default());
    let result = run_case(
        &case,
        &config(
            MemoryMode::Real,
            EvalMode::LiveWithBackground {
                main: Arc::clone(&probe) as _,
                background: Arc::clone(&background) as _,
            },
        ),
    );
    assert!(result.model_error.is_none(), "{result:?}");
    let inputs = background.tool_names();
    assert!(!inputs.is_empty(), "internal memory tasks must run");
    let mut expected = MEMORY_TOOLS.to_vec();
    expected.push("notes_read");
    expected.sort_unstable();
    for tools in &inputs {
        let mut sorted = tools.clone();
        sorted.sort();
        assert_eq!(
            sorted, expected,
            "internal memory tasks keep the source visible tool list"
        );
    }
    let notes = background.permission_notes();
    assert_eq!(notes.len(), inputs.len());
    for note in notes {
        let note = note.expect("internal task tail permission note");
        assert!(note.contains("allowed tools: memory_list, memory_read, memory_read_history, memory_search, memory_search_journal"));
        assert!(
            note.contains("forbidden tools: notes.read")
                || note.contains("forbidden tools: notes_read"),
            "{note}"
        );
    }
    let main_tools = probe.tool_names();
    assert_eq!(main_tools.len(), 1);
    let mut main_sorted = main_tools[0].clone();
    main_sorted.sort();
    assert_eq!(main_sorted, expected);
    // Main Thread policy All has no permission note.
    let rendered = &probe.inputs()[0];
    assert!(!rendered.contains("agos_tool_permissions"));
}
