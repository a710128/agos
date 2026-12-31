//! CLI for the test-only Agos memory benchmark runner.
//!
//! Spec: docs/architecture/repository.md, bench/memory/README.md

#![forbid(unsafe_code)]

use std::env;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agos_memory_bench::{
    CaseConfig, CaseResult, DEFAULT_MAX_RETRIES, DEFAULT_MAX_TOOL_STEPS, DEFAULT_RETRY_BASE_MS,
    DEFAULT_RETRY_MAX_AFTER_MS, DEFAULT_RETRY_MAX_DELAY_MS, DEFAULT_TIMEOUT_SECS,
    DriverJudgeClient, EmptyGradingPolicy, EvalMode, JudgeMode, MemoryMode, RetryPolicy, RunReport,
    Status, connect_real_memory, load_cases_dir, report::write_reports, run_cases, select_cases,
};
use agos_model::ModelDriver;
use agos_model_rig::{RigModelConfig, RigModelDriver, RigProvider};

const DEFAULT_MODEL: &str = "deepseek-v4.1-flash-mb";
const DEFAULT_BASE_URL: &str = "https://llm-center.modelbest.co/v1";
const DEFAULT_KEY_ENV: &str = "LLM_CENTER_API_KEY";
const DEFAULT_JOBS: usize = 4;

const USAGE: &str = "\
agos-memory-bench - test-only Agos memory evaluation runner

Usage:
  agos-memory-bench [OPTIONS]

Options:
  --cases-dir PATH          Case JSON directory (default: <repo>/bench/memory/cases)
  --case ID                 Run one case id; repeatable or comma-separated (default: all)
  --memory MODE             no | naive | oracle | real (default: no; real is unavailable until M3)
  --model MODEL             Eval model (default: deepseek-v4.1-flash-mb)
  --base-url URL            OpenAI-compatible base URL (default: https://llm-center.modelbest.co/v1)
  --llm-judge               Also grade final output against manual_rubric with an LLM judge
  --judge-model MODEL       Judge model (default: same as --model)
  --judge-base-url URL      Judge OpenAI-compatible base URL (default: same as --base-url)
  --key-env NAME            Environment variable holding the API key (default: LLM_CENTER_API_KEY)
  --key-file PATH           Read the API key from a file (never written to reports/logs)
  --out DIR                 Report output directory (default: crates/agos-memory-bench/runs)
  --no-live                 Do not call the real model; eval turns report SKIPPED
  --keep-tmp                Keep per-case temporary home directories
  --timeout-secs N          Per-turn wait and judge-call timeout in seconds (default: 240)
  --empty-grading POLICY    manual | pass | fail when both grading lists are empty (default: manual)
  --jobs N, -j N            Run up to N cases concurrently (default: 4; 1 is sequential)
  --max-tool-steps N        Cap eval tool-call rounds per case (default: 4; effective min(case, N))
  --max-tool-calls N        Cap total eval tool calls per case (default: effective max_tool_steps * 4; can only tighten)
  --max-retries N           Retries after a failed live eval model call (default: 6; 0 disables)
  --retry-base-ms MS        Base exponential backoff delay in ms (default: 1000)
  --retry-max-delay-ms MS   Backoff delay cap in ms (default: 30000)
  --retry-max-after-ms MS   Cap for provider Retry-After hints in ms (default: 30000)
  --list                    List selected cases and exit
  -h, --help                Show this help

Reports always keep the selected input case order regardless of --jobs; each
case runs with its own temporary home, kernel, storage, world, and model driver.

Tool steps:
  One tool step is one assistant/model round that requests tool calls; a round
  may contain several parallel calls, while reports count each call separately.
  The effective step limit is min(case eval_turn.max_tool_steps, --max-tool-steps).
  Total eval tool calls are also capped at min(--max-tool-calls if given,
  effective max_tool_steps * 4); exceeding it reports max_tool_calls_exceeded.
  Internal provider retries never consume tool steps or tool-call budget.

Memory modes:
  no      NoMemory baseline: no-op memory hooks, no injection.
  naive   NaiveMemory (plan B): record all write messages/tool results and inject
          them as bare, already-confirmed long-term facts/conclusions.
  oracle  OracleMemory baseline: inject case oracle_memory[read_bot] entries before read eval.
  real    Real memory hooks placeholders (M3 not implemented; reports an explicit error).

Live eval retries:
  Retryable failures (HTTP 429/5xx, timeouts, transient transport/network errors,
  driver retryable=true) are retried with exponential backoff and jitter, honoring
  Retry-After up to --retry-max-after-ms. Non-retryable errors (400/401/403,
  context overflow, cancellation) fail immediately as ERROR.

LLM rubric judge:
  With --llm-judge, each completed case with a non-empty manual_rubric gets a
  separate judge call (same API key; optional --judge-model/--judge-base-url)
  that sees only the rubric, final assistant output, and eval question. Judge
  results are recorded in llm_judge without changing the automatic status.
  Each judge call is bounded by --timeout-secs and retried as a timeout error.
  Under --no-live the judge reports SKIPPED without calling a model.
";

#[derive(Debug, Clone, PartialEq, Eq)]
struct CliOptions {
    cases_dir: PathBuf,
    case_ids: Vec<String>,
    memory: MemoryMode,
    model: String,
    base_url: String,
    llm_judge: bool,
    judge_model: Option<String>,
    judge_base_url: Option<String>,
    key_env: String,
    key_file: Option<PathBuf>,
    out: PathBuf,
    no_live: bool,
    keep_tmp: bool,
    timeout_secs: u64,
    empty_grading: EmptyGradingPolicy,
    jobs: usize,
    max_tool_steps: usize,
    max_tool_calls: Option<usize>,
    max_retries: u32,
    retry_base_ms: u64,
    retry_max_delay_ms: u64,
    retry_max_after_ms: u64,
    list: bool,
    help: bool,
}

impl Default for CliOptions {
    fn default() -> Self {
        let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let repo_root = crate_dir
            .parent()
            .and_then(Path::parent)
            .unwrap_or(crate_dir);
        Self {
            cases_dir: repo_root.join("bench").join("memory").join("cases"),
            case_ids: Vec::new(),
            memory: MemoryMode::No,
            model: DEFAULT_MODEL.to_owned(),
            base_url: DEFAULT_BASE_URL.to_owned(),
            llm_judge: false,
            judge_model: None,
            judge_base_url: None,
            key_env: DEFAULT_KEY_ENV.to_owned(),
            key_file: None,
            out: crate_dir.join("runs"),
            no_live: false,
            keep_tmp: false,
            timeout_secs: DEFAULT_TIMEOUT_SECS,
            empty_grading: EmptyGradingPolicy::Manual,
            jobs: DEFAULT_JOBS,
            max_tool_steps: DEFAULT_MAX_TOOL_STEPS,
            max_tool_calls: None,
            max_retries: DEFAULT_MAX_RETRIES,
            retry_base_ms: DEFAULT_RETRY_BASE_MS,
            retry_max_delay_ms: DEFAULT_RETRY_MAX_DELAY_MS,
            retry_max_after_ms: DEFAULT_RETRY_MAX_AFTER_MS,
            list: false,
            help: false,
        }
    }
}

fn parse_args(args: &[String]) -> Result<CliOptions, String> {
    let mut options = CliOptions::default();
    let mut index = 0;
    while index < args.len() {
        let raw = &args[index];
        let (flag, inline_value) = match raw.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value)),
            _ => (raw.as_str(), None),
        };
        let mut take_value = |name: &str| -> Result<String, String> {
            if let Some(value) = inline_value {
                return Ok(value.to_owned());
            }
            index += 1;
            args.get(index)
                .cloned()
                .ok_or_else(|| format!("missing value for {name}"))
        };
        match flag {
            "-h" | "--help" => {
                if inline_value.is_some() {
                    return Err("--help does not take a value".to_owned());
                }
                options.help = true;
            }
            "--list" => {
                if inline_value.is_some() {
                    return Err("--list does not take a value".to_owned());
                }
                options.list = true;
            }
            "--no-live" => {
                if inline_value.is_some() {
                    return Err("--no-live does not take a value".to_owned());
                }
                options.no_live = true;
            }
            "--keep-tmp" => {
                if inline_value.is_some() {
                    return Err("--keep-tmp does not take a value".to_owned());
                }
                options.keep_tmp = true;
            }
            "--llm-judge" => {
                if inline_value.is_some() {
                    return Err("--llm-judge does not take a value".to_owned());
                }
                options.llm_judge = true;
            }
            "--cases-dir" => {
                options.cases_dir = PathBuf::from(take_value("--cases-dir")?);
            }
            "--case" => {
                let value = take_value("--case")?;
                for id in value.split(',') {
                    let id = id.trim();
                    if !id.is_empty() {
                        options.case_ids.push(id.to_owned());
                    }
                }
            }
            "--memory" => {
                options.memory = MemoryMode::parse(&take_value("--memory")?)?;
            }
            "--model" => {
                options.model = take_value("--model")?;
            }
            "--base-url" => {
                options.base_url = take_value("--base-url")?;
            }
            "--judge-model" => {
                options.judge_model = Some(take_value("--judge-model")?);
            }
            "--judge-base-url" => {
                options.judge_base_url = Some(take_value("--judge-base-url")?);
            }
            "--key-env" => {
                options.key_env = take_value("--key-env")?;
            }
            "--key-file" => {
                options.key_file = Some(PathBuf::from(take_value("--key-file")?));
            }
            "--out" => {
                options.out = PathBuf::from(take_value("--out")?);
            }
            "--timeout-secs" => {
                let value = take_value("--timeout-secs")?;
                let seconds: u64 = value
                    .parse()
                    .map_err(|_| format!("invalid --timeout-secs value {value:?}"))?;
                if seconds == 0 {
                    return Err("--timeout-secs must be positive".to_owned());
                }
                options.timeout_secs = seconds;
            }
            "--empty-grading" => {
                options.empty_grading = EmptyGradingPolicy::parse(&take_value("--empty-grading")?)?;
            }
            "--jobs" | "-j" => {
                let name = if flag == "-j" { "-j" } else { "--jobs" };
                let value = take_value(name)?;
                let jobs: usize = value
                    .parse()
                    .map_err(|_| format!("invalid --jobs value {value:?}"))?;
                if jobs == 0 {
                    return Err("--jobs must be positive".to_owned());
                }
                options.jobs = jobs;
            }
            "--max-tool-steps" => {
                let value = take_value("--max-tool-steps")?;
                let steps: usize = value
                    .parse()
                    .map_err(|_| format!("invalid --max-tool-steps value {value:?}"))?;
                if steps == 0 {
                    return Err("--max-tool-steps must be positive".to_owned());
                }
                options.max_tool_steps = steps;
            }
            "--max-tool-calls" => {
                let value = take_value("--max-tool-calls")?;
                let calls: usize = value
                    .parse()
                    .map_err(|_| format!("invalid --max-tool-calls value {value:?}"))?;
                if calls == 0 {
                    return Err("--max-tool-calls must be positive".to_owned());
                }
                options.max_tool_calls = Some(calls);
            }
            "--max-retries" => {
                let value = take_value("--max-retries")?;
                options.max_retries = value
                    .parse()
                    .map_err(|_| format!("invalid --max-retries value {value:?}"))?;
            }
            "--retry-base-ms" => {
                let value = take_value("--retry-base-ms")?;
                options.retry_base_ms = value
                    .parse()
                    .map_err(|_| format!("invalid --retry-base-ms value {value:?}"))?;
            }
            "--retry-max-delay-ms" => {
                let value = take_value("--retry-max-delay-ms")?;
                options.retry_max_delay_ms = value
                    .parse()
                    .map_err(|_| format!("invalid --retry-max-delay-ms value {value:?}"))?;
            }
            "--retry-max-after-ms" => {
                let value = take_value("--retry-max-after-ms")?;
                options.retry_max_after_ms = value
                    .parse()
                    .map_err(|_| format!("invalid --retry-max-after-ms value {value:?}"))?;
            }
            other => return Err(format!("unknown argument {other:?}")),
        }
        index += 1;
    }
    Ok(options)
}

fn resolve_api_key(options: &CliOptions) -> Result<Option<String>, String> {
    if options.no_live {
        return Ok(None);
    }
    if let Some(path) = &options.key_file {
        let raw = std::fs::read_to_string(path)
            .map_err(|error| format!("failed to read key file {}: {error}", path.display()))?;
        let key = raw.trim().to_owned();
        if key.is_empty() {
            return Err(format!("key file {} is empty", path.display()));
        }
        return Ok(Some(key));
    }
    match env::var(&options.key_env) {
        Ok(value) if !value.trim().is_empty() => Ok(Some(value.trim().to_owned())),
        _ => Err(format!(
            "missing API key: set {} or pass --key-file (or use --no-live)",
            options.key_env
        )),
    }
}

fn build_live_driver(
    model: &str,
    base_url: &str,
    key: &str,
) -> Result<Arc<dyn ModelDriver>, String> {
    let config = RigModelConfig::new(
        RigProvider::OpenAiCompatible,
        model.to_owned(),
        key.to_owned(),
    )
    .with_base_url(base_url.to_owned());
    RigModelDriver::new(config)
        .map(|driver| Arc::new(driver) as Arc<dyn ModelDriver>)
        .map_err(|error| format!("failed to construct live model driver: {error}"))
}

impl CliOptions {
    fn effective_judge_model(&self) -> String {
        self.judge_model
            .clone()
            .unwrap_or_else(|| self.model.clone())
    }

    fn effective_judge_base_url(&self) -> String {
        self.judge_base_url
            .clone()
            .unwrap_or_else(|| self.base_url.clone())
    }
}

fn build_retry_policy(options: &CliOptions) -> RetryPolicy {
    RetryPolicy {
        max_retries: options.max_retries,
        base_delay_ms: options.retry_base_ms,
        max_delay_ms: options.retry_max_delay_ms,
        max_retry_after_ms: options.retry_max_after_ms,
        ..RetryPolicy::default()
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let options = match parse_args(&args) {
        Ok(options) => options,
        Err(error) => {
            eprintln!("agos-memory-bench: {error}");
            eprintln!("Try --help for usage.");
            return ExitCode::from(2);
        }
    };
    if options.help {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    let cases = match load_cases_dir(&options.cases_dir) {
        Ok(cases) => cases,
        Err(error) => {
            eprintln!("agos-memory-bench: {error}");
            return ExitCode::FAILURE;
        }
    };
    let cases = match select_cases(cases, &options.case_ids) {
        Ok(cases) => cases,
        Err(error) => {
            eprintln!("agos-memory-bench: {error}");
            return ExitCode::FAILURE;
        }
    };
    if options.list {
        for case in &cases {
            println!(
                "{}\t{}\t{}\ttraces={}\toracle_memory={}",
                case.id,
                case.memory_type,
                case.quadrant,
                case.traces.len(),
                case.oracle_memory.is_some()
            );
        }
        return ExitCode::SUCCESS;
    }
    if options.memory == MemoryMode::Real {
        if let Err(reason) = connect_real_memory() {
            eprintln!("agos-memory-bench: {reason}");
        }
        return ExitCode::FAILURE;
    }
    let key = match resolve_api_key(&options) {
        Ok(key) => key,
        Err(error) => {
            eprintln!("agos-memory-bench: {error}");
            return ExitCode::FAILURE;
        }
    };
    // Validate live driver configuration once up front; each case still
    // constructs its own driver instance below.
    if !options.no_live
        && let Some(key) = &key
    {
        if let Err(error) = build_live_driver(&options.model, &options.base_url, key) {
            eprintln!("agos-memory-bench: {error}");
            return ExitCode::FAILURE;
        }
        if options.llm_judge
            && let Err(error) = build_live_driver(
                &options.effective_judge_model(),
                &options.effective_judge_base_url(),
                key,
            )
        {
            eprintln!("agos-memory-bench: judge driver: {error}");
            return ExitCode::FAILURE;
        }
    }

    let started_at = now_unix_ms();
    let started = Instant::now();
    let timeout = Duration::from_secs(options.timeout_secs);
    let retry = build_retry_policy(&options);
    let progress_lock = Mutex::new(());
    let results = run_cases(
        &cases,
        options.jobs,
        |case| {
            let eval = if options.no_live {
                EvalMode::Skip
            } else {
                let key = key.as_deref().ok_or_else(|| {
                    Box::new(CaseResult::early(
                        case,
                        options.memory.as_str(),
                        &options.model,
                        Status::Error,
                        "missing API key for live mode".to_owned(),
                        true,
                    ))
                })?;
                let driver =
                    build_live_driver(&options.model, &options.base_url, key).map_err(|error| {
                        Box::new(CaseResult::early(
                            case,
                            options.memory.as_str(),
                            &options.model,
                            Status::Error,
                            error,
                            true,
                        ))
                    })?;
                EvalMode::Live(driver)
            };
            let judge = if !options.llm_judge {
                JudgeMode::Disabled
            } else if options.no_live {
                JudgeMode::Skip {
                    model: options.effective_judge_model(),
                }
            } else {
                let key = key.as_deref().ok_or_else(|| {
                    Box::new(CaseResult::early(
                        case,
                        options.memory.as_str(),
                        &options.model,
                        Status::Error,
                        "missing API key for live judge".to_owned(),
                        true,
                    ))
                })?;
                let driver = build_live_driver(
                    &options.effective_judge_model(),
                    &options.effective_judge_base_url(),
                    key,
                )
                .map_err(|error| {
                    Box::new(CaseResult::early(
                        case,
                        options.memory.as_str(),
                        &options.model,
                        Status::Error,
                        error,
                        true,
                    ))
                })?;
                JudgeMode::Live {
                    client: Arc::new(DriverJudgeClient::new(driver)),
                    model: options.effective_judge_model(),
                }
            };
            Ok(CaseConfig {
                memory_mode: options.memory,
                model: options.model.clone(),
                base_url: options.base_url.clone(),
                keep_tmp: options.keep_tmp,
                timeout,
                empty_grading: options.empty_grading,
                eval,
                retry: retry.clone(),
                max_tool_steps: options.max_tool_steps,
                max_tool_calls: options.max_tool_calls,
                judge,
            })
        },
        |result| {
            let _guard = progress_lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            println!(
                "{}\t{}\t{}\t{}ms",
                result.status, result.case_id, result.mode, result.duration_ms
            );
        },
    );
    let duration_ms = started.elapsed().as_millis() as u64;
    let mut report = RunReport::new(
        options.memory.as_str().to_owned(),
        options.model.clone(),
        options.base_url.clone(),
        options.no_live,
        started_at,
        duration_ms,
        results,
    );
    if options.llm_judge {
        report = report.with_judge_config(
            options.effective_judge_model(),
            options.effective_judge_base_url(),
        );
    }
    match write_reports(&options.out, &report, key.as_deref()) {
        Ok((json_path, md_path)) => {
            println!(
                "summary: total={} pass={} fail={} error={} manual={} skipped={} unsupported={}",
                report.summary.total,
                report.summary.passed,
                report.summary.failed,
                report.summary.errors,
                report.summary.manual,
                report.summary.skipped,
                report.summary.unsupported
            );
            if let Some(judge) = &report.summary.llm_judge {
                println!(
                    "judge: pass={} fail={} error={} skipped={}",
                    judge.pass, judge.fail, judge.error, judge.skipped
                );
            }
            println!("report-json: {}", json_path.display());
            println!("report-md: {}", md_path.display());
            if report.summary.failed > 0
                || report.summary.errors > 0
                || report.summary.unsupported > 0
            {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(error) => {
            eprintln!("agos-memory-bench: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn parses_defaults_and_flags() {
        let defaults = parse_args(&[]).expect("defaults");
        assert_eq!(defaults.memory, MemoryMode::No);
        assert_eq!(defaults.model, DEFAULT_MODEL);
        assert_eq!(defaults.base_url, DEFAULT_BASE_URL);
        assert_eq!(defaults.key_env, DEFAULT_KEY_ENV);
        assert!(!defaults.llm_judge);
        assert_eq!(defaults.judge_model, None);
        assert_eq!(defaults.judge_base_url, None);
        assert_eq!(defaults.effective_judge_model(), DEFAULT_MODEL);
        assert_eq!(defaults.effective_judge_base_url(), DEFAULT_BASE_URL);
        assert!(!defaults.no_live);
        assert_eq!(defaults.jobs, DEFAULT_JOBS);
        assert_eq!(defaults.max_tool_steps, DEFAULT_MAX_TOOL_STEPS);
        assert_eq!(defaults.max_tool_steps, 4);
        assert_eq!(defaults.max_tool_calls, None);
        assert_eq!(defaults.max_retries, DEFAULT_MAX_RETRIES);
        assert_eq!(defaults.max_retries, 6);
        assert_eq!(defaults.retry_base_ms, DEFAULT_RETRY_BASE_MS);
        assert_eq!(defaults.retry_max_delay_ms, DEFAULT_RETRY_MAX_DELAY_MS);
        assert_eq!(defaults.retry_max_after_ms, DEFAULT_RETRY_MAX_AFTER_MS);
        assert_eq!(defaults.timeout_secs, DEFAULT_TIMEOUT_SECS);
        assert_eq!(defaults.timeout_secs, 240);
        assert!(defaults.cases_dir.ends_with("bench/memory/cases"));
        assert!(defaults.out.ends_with("runs"));

        let parsed = parse_args(&args(&[
            "--memory=oracle",
            "--case",
            "A,B",
            "--case",
            "C",
            "--no-live",
            "--empty-grading",
            "fail",
            "--timeout-secs",
            "5",
            "--key-file",
            "/tmp/key",
            "--jobs",
            "8",
            "--max-tool-steps",
            "2",
            "--max-tool-calls",
            "10",
            "--max-retries",
            "5",
            "--retry-base-ms",
            "250",
            "--retry-max-delay-ms",
            "2000",
            "--retry-max-after-ms",
            "4000",
            "--llm-judge",
            "--judge-model",
            "judge-x",
            "--judge-base-url",
            "http://judge/v1",
        ]))
        .expect("parse");
        assert!(parsed.llm_judge);
        assert_eq!(parsed.effective_judge_model(), "judge-x");
        assert_eq!(parsed.effective_judge_base_url(), "http://judge/v1");
        assert_eq!(parsed.memory, MemoryMode::Oracle);
        assert_eq!(parsed.case_ids, vec!["A", "B", "C"]);
        assert!(parsed.no_live);
        assert_eq!(parsed.empty_grading, EmptyGradingPolicy::Fail);
        assert_eq!(parsed.timeout_secs, 5);
        assert_eq!(parsed.key_file, Some(PathBuf::from("/tmp/key")));
        assert_eq!(parsed.jobs, 8);
        assert_eq!(parsed.max_tool_steps, 2);
        assert_eq!(parsed.max_tool_calls, Some(10));
        assert_eq!(parsed.max_retries, 5);
        assert_eq!(parsed.retry_base_ms, 250);
        assert_eq!(parsed.retry_max_delay_ms, 2000);
        assert_eq!(parsed.retry_max_after_ms, 4000);

        let short = parse_args(&args(&["-j", "2", "--jobs=3"])).expect("parse jobs");
        assert_eq!(short.jobs, 3);
    }

    #[test]
    fn default_timeout_covers_worst_case_default_retry_wait() {
        let defaults = parse_args(&[]).expect("defaults");
        let policy = RetryPolicy::default();
        let max_single_delay_ms =
            (policy.max_delay_ms as f64 * (1.0 + policy.jitter_fraction)).ceil() as u64;
        let max_single_delay_ms = max_single_delay_ms
            .max(policy.max_delay_ms)
            .max(policy.max_retry_after_ms);
        let worst_total_ms = u64::from(policy.max_retries) * max_single_delay_ms;
        assert!(
            worst_total_ms < defaults.timeout_secs * 1000,
            "default timeout {}s must cover worst-case default retry waits {}ms",
            defaults.timeout_secs,
            worst_total_ms
        );
    }

    #[test]
    fn rejects_bad_arguments() {
        assert!(parse_args(&args(&["--memory", "bogus"])).is_err());
        assert!(parse_args(&args(&["--unknown"])).is_err());
        assert!(parse_args(&args(&["--timeout-secs", "0"])).is_err());
        assert!(parse_args(&args(&["--case"])).is_err());
        assert!(parse_args(&args(&["--jobs", "0"])).is_err());
        assert!(parse_args(&args(&["--jobs", "many"])).is_err());
        assert!(parse_args(&args(&["-j"])).is_err());
        assert!(parse_args(&args(&["--max-tool-steps", "0"])).is_err());
        assert!(parse_args(&args(&["--max-tool-steps", "many"])).is_err());
        assert!(parse_args(&args(&["--max-tool-calls", "0"])).is_err());
        assert!(parse_args(&args(&["--max-tool-calls", "many"])).is_err());
        assert!(parse_args(&args(&["--max-retries", "-1"])).is_err());
        assert!(parse_args(&args(&["--retry-base-ms", "fast"])).is_err());
        assert!(parse_args(&args(&["--retry-max-delay-ms", "x"])).is_err());
        assert!(parse_args(&args(&["--retry-max-after-ms", "x"])).is_err());
        assert!(parse_args(&args(&["--llm-judge=on"])).is_err());
        assert!(parse_args(&args(&["--judge-model"])).is_err());
        assert!(parse_args(&args(&["--judge-base-url"])).is_err());
    }

    #[test]
    fn judge_model_and_url_default_to_eval_model_and_url() {
        let parsed = parse_args(&args(&[
            "--llm-judge",
            "--model",
            "m1",
            "--base-url",
            "http://eval/v1",
        ]))
        .expect("parse");
        assert!(parsed.llm_judge);
        assert_eq!(parsed.effective_judge_model(), "m1");
        assert_eq!(parsed.effective_judge_base_url(), "http://eval/v1");
    }
}
