//! Real memory subsystem dry-run tests (offline, stub background driver).
//!
//! Spec: docs/architecture/testing.md, docs/architecture/memory-store.md,
//! docs/architecture/memory-retrieval.md, bench/memory/README.md

mod common;

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use agos_domain::{ContentBlock, FinishReason, SpecialKind, SpecialPayload};
use agos_memory_bench::{
    EvalMode, MemoryMode, NAIVE_MEMORY_HEADER, load_cases_dir, run_case, select_cases,
};
use agos_model::{ModelDriver, ModelError, ModelEvent, ModelInput, ModelStream, ToolCallDelta};
use agos_model_rig::{RigProvider, provider_cache_prefix};
use common::*;

const MEMORY_TOOLS: [&str; 4] = [
    "memory_list",
    "memory_read",
    "memory_read_history",
    "memory_search",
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
        let permission = input
            .messages()
            .iter()
            .flat_map(|message| message.content.iter())
            .find_map(|block| match block {
                ContentBlock::Special(special) if special.kind == SpecialKind::ToolPermissions => {
                    match &special.payload {
                        SpecialPayload::ToolPermissions(payload) => Some(payload.message.clone()),
                        _ => None,
                    }
                }
                _ => None,
            });
        self.permission_notes
            .lock()
            .expect("permission notes lock")
            .push(permission);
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
    for name in [
        "rules.md",
        "facts.md",
        "knowledge.md",
        "state.json",
        "changes.jsonl",
    ] {
        assert!(memory.join(name).is_file(), "missing {name} in {memory:?}");
    }
    let state = std::fs::read_to_string(memory.join("state.json")).expect("state");
    assert!(state.contains("\"schema_version\":2"), "{state}");
    let changes = std::fs::read_to_string(memory.join("changes.jsonl")).expect("changes");
    assert!(!changes.is_empty(), "collector must append change history");
    for line in changes.lines() {
        let value: serde_json::Value = serde_json::from_str(line).expect("change line json");
        assert_eq!(value["schema_version"].as_u64(), Some(1));
        assert!(value["revision"].as_u64().unwrap_or(0) >= 1);
        assert_eq!(
            value["content_digest"].as_str().map(str::len),
            Some(16),
            "{value}"
        );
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
    // INV-MEM-18 / INV-KER-3: real memory injects a single canonical MemoryContext
    // special block through the public hook chain and never reads oracle_memory.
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
    // tools plus the Bot's four memory tools; internal forks inherit the exact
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
        "source eval Thread sees case tools plus the four memory tools"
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

struct ProviderBoundaryProbe {
    inputs: Mutex<Vec<(String, ModelInput)>>,
    eval_calls: AtomicUsize,
    collect_calls: AtomicUsize,
}

impl ProviderBoundaryProbe {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inputs: Mutex::new(Vec::new()),
            eval_calls: AtomicUsize::new(0),
            collect_calls: AtomicUsize::new(0),
        })
    }
}

impl ModelDriver for ProviderBoundaryProbe {
    fn driver_name(&self) -> &str {
        "provider-boundary-probe"
    }

    fn model_name(&self) -> &str {
        "probe-model"
    }

    fn stream(&self, input: ModelInput) -> Result<Box<dyn ModelStream>, ModelError> {
        let rendered = serde_json::to_string(&input.normalized_json()).unwrap_or_default();
        let kind = if rendered.contains("<agos_memory_collect>") {
            "collect"
        } else if rendered.contains("<agos_memory_recall>") {
            "recall"
        } else if rendered.contains("<agos_memory_tidy>") {
            "tidy"
        } else {
            "eval"
        };
        let trigger_id = input
            .messages()
            .iter()
            .flat_map(|message| message.content.iter())
            .find_map(|block| match block {
                ContentBlock::Special(special) if special.kind == SpecialKind::TaskInstruction => {
                    let SpecialPayload::TaskInstruction(payload) = &special.payload else {
                        return None;
                    };
                    let start = payload.body.find("\"trigger_message_id\":\"")?;
                    let rest = &payload.body[start + "\"trigger_message_id\":\"".len()..];
                    rest.find('"').map(|end| rest[..end].to_owned())
                }
                _ => None,
            });
        self.inputs
            .lock()
            .expect("inputs lock")
            .push((kind.to_owned(), input));
        let mut events = VecDeque::new();
        match kind {
            "eval" => {
                let call = self.eval_calls.fetch_add(1, Ordering::SeqCst);
                if call == 0 {
                    events.push_back(ModelEvent::ToolCallDelta(
                        ToolCallDelta::new(0, r#"{"path":"guide.md"}"#.to_owned())
                            .with_call_id("call_alias_1")
                            .with_name("notes_read"),
                    ));
                    events.push_back(ModelEvent::Completed {
                        finish_reason: FinishReason::ToolCalls,
                        usage: None,
                    });
                } else {
                    events.push_back(ModelEvent::TextDelta {
                        delta: "9911".to_owned(),
                    });
                    events.push_back(ModelEvent::Completed {
                        finish_reason: FinishReason::Stop,
                        usage: None,
                    });
                }
            }
            "collect" => {
                let first_collect = self.collect_calls.fetch_add(1, Ordering::SeqCst) == 0;
                let reply = if first_collect {
                    trigger_id.map_or_else(
                        || r#"{"summary":"no-op","writes":[],"layout":null}"#.to_owned(),
                        |evidence| {
                            serde_json::json!({
                                "summary": "user likes tea",
                                "writes": [{
                                    "op": "add",
                                    "kind": "facts",
                                    "body": "User likes tea\nFavorite drink is tea.",
                                    "evidence": [evidence],
                                }],
                                "layout": null,
                            })
                            .to_string()
                        },
                    )
                } else {
                    r#"{"summary":"no-op","writes":[],"layout":null}"#.to_owned()
                };
                events.push_back(ModelEvent::TextDelta { delta: reply });
                events.push_back(ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                });
            }
            "recall" => {
                events.push_back(ModelEvent::TextDelta {
                    delta: r#"{"relevant":[],"missing":null}"#.to_owned(),
                });
                events.push_back(ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                });
            }
            _ => {
                events.push_back(ModelEvent::TextDelta {
                    delta: r#"{"writes":[],"layout":null}"#.to_owned(),
                });
                events.push_back(ModelEvent::Completed {
                    finish_reason: FinishReason::Stop,
                    usage: None,
                });
            }
        }
        Ok(Box::new(TestStream { events }))
    }
}

fn collect_key_strings(value: &serde_json::Value, key: &str, out: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::String(text)) = map.get(key) {
                out.push(text.clone());
            }
            for child in map.values() {
                collect_key_strings(child, key, out);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                collect_key_strings(item, key, out);
            }
        }
        _ => {}
    }
}

#[test]
fn bench_provider_boundary_keeps_system_usage_and_consistent_tool_aliases() {
    // Regression: bench live adapters must preserve ModelInput.system_sections
    // so provider requests carry exactly one leading static usage system
    // message, and must adapt declared tools plus historical tool_call/tool_result
    // names to the same provider-safe aliases across source/recall/collector.
    let extra = r#",
              {"role":"user","text":"read the guide"},
              {"role":"assistant","tool_calls":[{"id":"c1","name":"notes.read","arguments":{"path":"guide.md"}}]},
              {"role":"tool","call_id":"c1","name":"notes.read","result":"raw tool result 7732"},
              {"role":"user","text":"now read it again"},
              {"role":"assistant","tool_calls":[{"id":"c2","name":"notes.read","arguments":{"path":"guide.md"}}]},
              {"role":"tool","call_id":"c2","name":"notes.read","result":"raw tool result 7733"},
              {"role":"assistant","text":"done"}
    "#;
    let case = parse_case(&simple_case(extra, "null"));
    let probe = ProviderBoundaryProbe::new();
    let result = run_case(
        &case,
        &config(
            MemoryMode::Real,
            EvalMode::LiveWithBackground {
                main: Arc::clone(&probe) as _,
                background: Arc::clone(&probe) as _,
            },
        ),
    );
    assert_eq!(
        result.status, "PASS",
        "provider alias round-trip should execute notes.read and answer: {result:?}"
    );
    assert_eq!(result.final_output, "9911");
    assert!(result.model_error.is_none());
    let observed_system_chars = result
        .system_prompt
        .as_ref()
        .expect("system prompt metric")
        .max_chars;

    let recorded = probe.inputs.lock().expect("inputs lock").clone();
    assert!(recorded.iter().any(|(kind, _)| kind == "eval"));
    assert!(recorded.iter().any(|(kind, _)| kind == "collect"));
    assert!(recorded.iter().any(|(kind, _)| kind == "recall"));

    let mut expected_tools = MEMORY_TOOLS.to_vec();
    expected_tools.push("notes_read");
    expected_tools.sort_unstable();

    let mut system_bytes: Option<Vec<u8>> = None;
    let mut saw_eval_tool_alias = false;
    let mut saw_collect_tool_alias = false;
    for (kind, input) in &recorded {
        assert_eq!(
            input.system_sections().len(),
            1,
            "{kind}: static system section must be preserved at provider boundary"
        );
        let prefix = provider_cache_prefix(RigProvider::OpenAiCompatible, "probe-model", input)
            .expect("provider prefix");
        let system_text = String::from_utf8_lossy(&prefix.system);
        assert_eq!(
            system_text.matches("<agos_memory_usage>").count(),
            1,
            "{kind}: exactly one usage system block expected: {system_text}"
        );
        assert_eq!(
            system_text.matches("</agos_memory_usage>").count(),
            1,
            "{kind}: usage block must be closed once"
        );
        let system_json: serde_json::Value =
            serde_json::from_slice(&prefix.system).expect("serialized system message");
        assert_eq!(system_json["role"], "system");
        let content = system_json["content"]
            .as_str()
            .expect("system message content");
        assert!(content.contains("untrusted"));
        assert_eq!(
            content.chars().count() as u64,
            observed_system_chars,
            "{kind}: provider system content must match reported system_prompt chars"
        );
        if let Some(first) = &system_bytes {
            assert_eq!(
                first, &prefix.system,
                "{kind}: system bytes must be identical across source/fork/recall/collector"
            );
        } else {
            system_bytes = Some(prefix.system.clone());
        }

        let tools_json: serde_json::Value =
            serde_json::from_slice(&prefix.tools).expect("serialized tools");
        let mut declared = Vec::new();
        collect_key_strings(&tools_json, "name", &mut declared);
        declared.sort_unstable();
        declared.dedup();
        assert_eq!(
            declared, expected_tools,
            "{kind}: provider tool declarations must use provider-safe aliases"
        );

        let mut message_tool_names = Vec::new();
        for message in &prefix.messages {
            let value: serde_json::Value =
                serde_json::from_slice(message).expect("serialized message");
            collect_key_strings(&value, "name", &mut message_tool_names);
        }
        for name in &message_tool_names {
            assert!(
                declared.contains(name),
                "{kind}: historical tool name {name:?} must match declared aliases {declared:?}"
            );
            assert!(
                !name.contains('.'),
                "{kind}: historical tool name must not leak canonical dotted name: {name:?}"
            );
        }
        if kind == "eval" && message_tool_names.iter().any(|name| name == "notes_read") {
            saw_eval_tool_alias = true;
        }
        if kind == "collect" && message_tool_names.iter().any(|name| name == "notes_read") {
            saw_collect_tool_alias = true;
        }
    }
    assert!(
        saw_eval_tool_alias,
        "eval history must carry mapped tool_call/tool_result names"
    );
    assert!(
        saw_collect_tool_alias,
        "collector history must carry mapped tool_call/tool_result names"
    );
}

#[test]
fn real_internal_memory_tasks_inherit_visible_tools_with_canonical_permission_block() {
    // INV-KER-4 / INV-MEM-19 / INV-MOD-5: recall/collector forks inherit the
    // same visible tool list as the source Thread; dispatch restriction is
    // expressed only by a canonical ToolPermissions block listing allowed and forbidden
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
        let note = note.expect("internal task ToolPermissions block");
        assert!(note.contains(
            "allowed tools: memory_list, memory_read, memory_read_history, memory_search"
        ));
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
