//! Real memory subsystem dry-run tests (offline, stub background driver).
//!
//! Spec: docs/architecture/testing.md, docs/architecture/memory-store.md,
//! docs/architecture/memory-retrieval.md, bench/memory/README.md

mod common;

use std::path::Path;
use std::sync::Arc;

use agos_memory_bench::{
    EvalMode, MemoryMode, NAIVE_MEMORY_HEADER, load_cases_dir, run_case, select_cases,
};
use common::*;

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
}

#[test]
fn real_memory_control_compact_stays_unsupported() {
    let all = load_cases_dir(&repo_root().join("bench/memory/cases")).expect("load");
    let cases = select_cases(all, &["SYSTEM-03".to_owned()]).expect("select");
    let result = run_case(&cases[0], &config(MemoryMode::Real, EvalMode::Skip));
    assert_eq!(result.status, "UNSUPPORTED");
    assert!(result.reason.as_deref().unwrap_or("").contains("compact"));
}
