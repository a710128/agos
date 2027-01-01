//! CLI contract tests (offline; no network or real keys).
//!
//! Spec: docs/architecture/testing.md, bench/memory/README.md

mod common;

use common::repo_root;
use std::process::Command;

fn bench_cmd() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_agos-memory-bench"));
    command.env_remove("LLM_CENTER_API_KEY");
    command
}

fn temp_out(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "agos-bench-cli-{}-{}-{}",
        std::process::id(),
        name,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let _ = std::fs::remove_dir_all(&path);
    path
}

#[test]
fn list_works_offline_without_key_and_lists_80_cases() {
    let output = bench_cmd().arg("--list").output().expect("run list");
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 80, "{stdout}");
    assert!(lines[0].starts_with("FACTS-R-SHOULD-01\tFACTS\tR-SHOULD"));
}

#[test]
fn version_and_help_succeed() {
    let version = bench_cmd().arg("--version").output().expect("version");
    assert!(version.status.success());
    assert!(String::from_utf8_lossy(&version.stdout).contains("agos-memory-bench"));
    let help = bench_cmd().arg("--help").output().expect("help");
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("--memory MODE"));
}

#[test]
fn bad_arguments_exit_nonzero() {
    let output = bench_cmd()
        .args(["--memory", "bogus"])
        .output()
        .expect("bad");
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid memory mode"));
    let unknown = bench_cmd()
        .args(["--case", "NOPE"])
        .output()
        .expect("unknown");
    assert!(!unknown.status.success());
    assert!(String::from_utf8_lossy(&unknown.stderr).contains("unknown case id"));
    let duplicate = bench_cmd()
        .args(["--case", "RULES-W-SHOULD-01,RULES-W-SHOULD-01"])
        .output()
        .expect("dup");
    assert!(!duplicate.status.success());
    assert!(String::from_utf8_lossy(&duplicate.stderr).contains("duplicate case id"));
}

#[test]
fn live_mode_without_key_fails_clearly() {
    let output = bench_cmd()
        .args(["--memory", "no", "--case", "RULES-W-SHOULD-01"])
        .output()
        .expect("live no key");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("missing API key"), "{stderr}");
    assert!(stderr.contains("LLM_CENTER_API_KEY"), "{stderr}");
}

#[test]
fn invalid_base_url_fails_without_leaking_key() {
    let secret = "sk-super-secret-value-9876";
    let output = bench_cmd()
        .env("LLM_CENTER_API_KEY", secret)
        .args([
            "--memory",
            "no",
            "--case",
            "RULES-W-SHOULD-01",
            "--base-url",
            "not-a-url",
            "--out",
            "/tmp/agos-unused-out",
        ])
        .output()
        .expect("bad url");
    assert!(!output.status.success());
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(combined.contains("base_url"), "{combined}");
    assert!(!combined.contains(secret), "key must not leak: {combined}");
}

#[test]
fn no_live_single_case_writes_reports_at_requested_out() {
    let out = temp_out("report");
    let output = bench_cmd()
        .args([
            "--memory",
            "no",
            "--no-live",
            "--case",
            "RULES-W-SHOULD-01",
            "--out",
            out.to_str().expect("out"),
        ])
        .output()
        .expect("no-live");
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("SKIPPED\tRULES-W-SHOULD-01\tno"));
    assert!(
        stdout.contains("summary: total=1 pass=0 fail=0 error=0 manual=0 skipped=1 unsupported=0")
    );
    let report = std::fs::read_to_string(out.join("report.json")).expect("report.json");
    assert!(report.contains("\"status\": \"SKIPPED\""));
    assert!(report.contains("\"final_world\""));
    assert!(out.join("report.md").is_file());
    let _ = std::fs::remove_dir_all(out);
}

#[test]
fn real_no_live_cli_dry_run_on_existing_case_succeeds() {
    let out = temp_out("real");
    let output = bench_cmd()
        .args([
            "--memory",
            "real",
            "--no-live",
            "--case",
            "SYSTEM-04",
            "--out",
            out.to_str().expect("out"),
        ])
        .output()
        .expect("real no-live");
    assert!(output.status.success(), "{output:?}");
    let report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("report.json")).expect("json"))
            .expect("parse");
    assert_eq!(report["mode"], "real");
    assert_eq!(report["real_memory_driver"], "stub");
    let result = &report["results"][0];
    assert_eq!(result["status"], "SKIPPED");
    assert_eq!(result["memory_backend"], "stub");
    assert_eq!(result["internal_retries"], 0);
    assert!(
        result["memory_context"]["calls"].as_u64().unwrap_or(0) > 0,
        "real no-live report must include memory_context observation: {result}"
    );
    assert_eq!(
        report["summary"]["memory_context"]["calls"],
        result["memory_context"]["calls"]
    );
    assert!(
        result["memory_context_turns"]["turns"]
            .as_u64()
            .unwrap_or(0)
            > 0,
        "real no-live report must include per-turn observation: {result}"
    );
    assert!(
        result["system_prompt"]["calls"].as_u64().unwrap_or(0) > 0,
        "real no-live report must include system prompt observation: {result}"
    );
    assert_eq!(
        report["summary"]["memory_context_turns"]["turns"],
        result["memory_context_turns"]["turns"]
    );
    assert_eq!(
        report["summary"]["system_prompt"]["calls"],
        result["system_prompt"]["calls"]
    );
    let markdown = std::fs::read_to_string(out.join("report.md")).expect("report.md");
    assert!(markdown.contains("Memory Context Observation (non-scoring)"));
    assert!(markdown.contains("Memory Context Turn Observation (non-scoring)"));
    assert!(markdown.contains("System Prompt Observation (non-scoring)"));
    let _ = std::fs::remove_dir_all(out);
}

#[test]
fn unsupported_case_exits_nonzero() {
    let out = temp_out("unsupported");
    let output = bench_cmd()
        .args([
            "--memory",
            "no",
            "--no-live",
            "--case",
            "SYSTEM-03",
            "--out",
            out.to_str().expect("out"),
        ])
        .output()
        .expect("unsupported");
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("UNSUPPORTED\tSYSTEM-03"));
    let _ = std::fs::remove_dir_all(out);
}

#[test]
fn default_cases_dir_is_repo_bench_cases() {
    let root = repo_root();
    assert!(root.join("bench/memory/cases").is_dir());
}
