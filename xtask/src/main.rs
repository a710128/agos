//! Repository task runner for Agos.
//!
//! Spec: docs/architecture/repository.md

#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

const USAGE: &str = "\
xtask - Agos repository tasks

Usage:
  cargo xtask check-docs
  cargo xtask check-deps
  cargo xtask check
  cargo xtask --help

Commands:
  check-docs   Run python3 scripts/check_docs.py
  check-deps   Run python3 scripts/check_deps.py and --self-test
  check        Run docs, deps, fmt, clippy and tests
";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Task {
    CheckDocs,
    CheckDeps,
    Check,
}

fn parse_args<I>(args: I) -> Result<Option<Task>, String>
where
    I: IntoIterator<Item = String>,
{
    let mut args = args.into_iter();
    let Some(arg) = args.next() else {
        return Ok(None);
    };
    if args.next().is_some() {
        return Err(format!("unexpected extra argument after '{arg}'"));
    }
    match arg.as_str() {
        "-h" | "--help" | "help" => Ok(None),
        "check-docs" => Ok(Some(Task::CheckDocs)),
        "check-deps" => Ok(Some(Task::CheckDeps)),
        "check" => Ok(Some(Task::Check)),
        other => Err(format!("unknown task '{other}'")),
    }
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask lives directly under the repository root")
        .to_path_buf()
}

fn run(root: &Path, program: &str, args: &[&str]) -> Result<(), String> {
    let display = format!("{program} {}", args.join(" "));
    let status = Command::new(program)
        .args(args)
        .current_dir(root)
        .status()
        .map_err(|err| format!("failed to run '{display}': {err}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("command failed: {display}"))
    }
}

fn check_docs(root: &Path) -> Result<(), String> {
    run(root, "python3", &["scripts/check_docs.py"])
}

fn check_deps(root: &Path) -> Result<(), String> {
    run(root, "python3", &["scripts/check_deps.py"])?;
    run(root, "python3", &["scripts/check_deps.py", "--self-test"])
}

fn check(root: &Path) -> Result<(), String> {
    check_docs(root)?;
    check_deps(root)?;
    run(root, "cargo", &["fmt", "--check"])?;
    run(
        root,
        "cargo",
        &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    run(root, "cargo", &["test", "--workspace"])
}

fn run_task(task: Task, root: &Path) -> Result<(), String> {
    match task {
        Task::CheckDocs => check_docs(root),
        Task::CheckDeps => check_deps(root),
        Task::Check => check(root),
    }
}

fn main() -> ExitCode {
    let task = match parse_args(std::env::args().skip(1)) {
        Ok(Some(task)) => task,
        Ok(None) => {
            print!("{}", USAGE);
            return ExitCode::SUCCESS;
        }
        Err(message) => {
            eprintln!("error: {message}\n");
            eprint!("{}", USAGE);
            return ExitCode::from(2);
        }
    };
    match run_task(task, &repo_root()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("error: {message}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Task, USAGE, parse_args};

    fn parse(args: &[&str]) -> Result<Option<Task>, String> {
        parse_args(args.iter().map(|s| (*s).to_owned()))
    }

    #[test]
    fn help_and_task_parsing() {
        assert!(USAGE.contains("check-docs"));
        assert!(USAGE.contains("check-deps"));
        assert_eq!(parse(&[]), Ok(None));
        assert_eq!(parse(&["--help"]), Ok(None));
        assert_eq!(parse(&["check-docs"]), Ok(Some(Task::CheckDocs)));
        assert_eq!(parse(&["check-deps"]), Ok(Some(Task::CheckDeps)));
        assert_eq!(parse(&["check"]), Ok(Some(Task::Check)));
        assert!(parse(&["unknown"]).is_err());
        assert!(parse(&["check", "extra"]).is_err());
    }
}
