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
  cargo xtask check
  cargo xtask --help

Commands:
  check-docs   Run python3 scripts/check_docs.py (authoritative docs check)
  check        Run check-docs, cargo fmt --check, cargo clippy, cargo test
";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Task {
    CheckDocs,
    Check,
}

fn usage() -> &'static str {
    USAGE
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

fn check(root: &Path) -> Result<(), String> {
    check_docs(root)?;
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
        Task::Check => check(root),
    }
}

fn main() -> ExitCode {
    let task = match parse_args(std::env::args().skip(1)) {
        Ok(Some(task)) => task,
        Ok(None) => {
            print!("{}", usage());
            return ExitCode::SUCCESS;
        }
        Err(message) => {
            eprintln!("error: {message}\n");
            eprint!("{}", usage());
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
    use super::{Task, parse_args, repo_root, usage};
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::Path;

    fn parse(args: &[&str]) -> Result<Option<Task>, String> {
        parse_args(args.iter().map(|s| (*s).to_owned()))
    }

    fn manifest(root: &Path, crate_name: &str) -> String {
        let path = if crate_name == "xtask" {
            root.join("xtask/Cargo.toml")
        } else {
            root.join("crates").join(crate_name).join("Cargo.toml")
        };
        fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
    }

    fn table_parts(header: &str) -> Vec<String> {
        let mut parts = Vec::new();
        let mut current = String::new();
        let mut quote: Option<char> = None;
        for ch in header.chars() {
            if let Some(open) = quote {
                if ch == open {
                    quote = None;
                } else {
                    current.push(ch);
                }
            } else {
                match ch {
                    '\'' | '"' => quote = Some(ch),
                    '.' => {
                        parts.push(current.trim().to_owned());
                        current.clear();
                    }
                    _ => current.push(ch),
                }
            }
        }
        if !current.trim().is_empty() {
            parts.push(current.trim().to_owned());
        }
        parts
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum DependencyKind {
        Runtime,
        Dev,
        Build,
    }

    #[derive(Debug, Default)]
    struct DependencyTables {
        runtime: BTreeSet<String>,
        dev: BTreeSet<String>,
        build: BTreeSet<String>,
    }

    impl DependencyTables {
        fn insert(&mut self, kind: DependencyKind, name: String) {
            self.set_mut(kind).insert(name);
        }

        fn set_mut(&mut self, kind: DependencyKind) -> &mut BTreeSet<String> {
            match kind {
                DependencyKind::Runtime => &mut self.runtime,
                DependencyKind::Dev => &mut self.dev,
                DependencyKind::Build => &mut self.build,
            }
        }
    }

    fn dependency_kind(part: &str) -> Option<DependencyKind> {
        match part {
            "dependencies" => Some(DependencyKind::Runtime),
            "dev-dependencies" => Some(DependencyKind::Dev),
            "build-dependencies" => Some(DependencyKind::Build),
            _ => None,
        }
    }

    /// Parses dependency keys from inline tables (`[dependencies]`),
    /// table-style declarations (`[dependencies.foo]`), and target-specific
    /// tables, classified by dependency kind. Workspace-level dependency
    /// declarations are ignored because boundary checks apply to crate manifests.
    fn dependency_tables(manifest_text: &str) -> DependencyTables {
        let mut tables = DependencyTables::default();
        let mut current_kind: Option<DependencyKind> = None;
        for line in manifest_text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some(rest) = line.strip_prefix('[') {
                let header = rest.split(']').next().unwrap_or("").trim();
                let parts = table_parts(header);
                current_kind = None;
                if parts.first().map(String::as_str) == Some("workspace") {
                    continue;
                }
                let Some(pos) = parts
                    .iter()
                    .position(|part| dependency_kind(part).is_some())
                else {
                    continue;
                };
                let Some(kind) = dependency_kind(&parts[pos]) else {
                    continue;
                };
                if pos + 2 == parts.len() {
                    tables.insert(kind, parts[pos + 1].clone());
                } else if pos + 1 == parts.len() {
                    current_kind = Some(kind);
                }
                continue;
            }
            if let Some(kind) = current_kind
                && let Some((key, _)) = line.split_once('=')
            {
                tables.insert(kind, key.trim().to_owned());
            }
        }
        tables
    }

    /// Runtime `[dependencies]` keys only; `[dev-dependencies]` are test-only.
    fn runtime_dependencies(manifest_text: &str) -> BTreeSet<String> {
        dependency_tables(manifest_text).runtime
    }

    /// Test-only `[dev-dependencies]` keys; these may use `agos-testkit`.
    fn dev_dependencies(manifest_text: &str) -> BTreeSet<String> {
        dependency_tables(manifest_text).dev
    }

    #[test]
    fn dependency_tables_classify_inline_workspace_and_target_tables() {
        let manifest_text = r#"
[package]
name = "demo"

[dependencies]
serde = { workspace = true }

[dependencies.serde_json]
workspace = true

[dependencies.agos-storage]
workspace = true

[dev-dependencies.tokio]
version = "1"

[dev-dependencies]
agos-testkit = { path = "../agos-testkit" }

[build-dependencies.cc]
version = "1"

[target.'cfg(unix)'.dependencies.reqwest]
version = "1"

[target.'cfg(unix)'.dev-dependencies.libc]
version = "0.2"

[workspace.dependencies.tokio]
version = "1"
"#;
        let tables = dependency_tables(manifest_text);
        assert_eq!(
            tables.runtime,
            BTreeSet::from([
                "agos-storage".to_owned(),
                "reqwest".to_owned(),
                "serde".to_owned(),
                "serde_json".to_owned(),
            ])
        );
        assert_eq!(
            tables.dev,
            BTreeSet::from([
                "agos-testkit".to_owned(),
                "libc".to_owned(),
                "tokio".to_owned(),
            ])
        );
        assert_eq!(tables.build, BTreeSet::from(["cc".to_owned()]));
        assert!(!tables.runtime.contains("agos-testkit"));
    }

    fn has_section(manifest_text: &str, wanted: &str) -> bool {
        manifest_text
            .lines()
            .map(str::trim)
            .any(|line| line == format!("[{wanted}]"))
    }

    fn collect_lockfiles(root: &Path) -> Vec<String> {
        fn walk(root: &Path, dir: &Path, found: &mut Vec<String>) {
            let Ok(entries) = fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if path.is_dir() {
                    if name == "target" || name == ".git" {
                        continue;
                    }
                    walk(root, &path, found);
                } else if name == "Cargo.lock" {
                    found.push(
                        path.strip_prefix(root)
                            .unwrap_or(&path)
                            .display()
                            .to_string(),
                    );
                }
            }
        }
        let mut found = Vec::new();
        walk(root, root, &mut found);
        found.sort();
        found
    }

    #[test]
    fn help_and_task_parsing() {
        assert!(usage().contains("check-docs"));
        assert_eq!(parse(&[]), Ok(None));
        assert_eq!(parse(&["--help"]), Ok(None));
        assert_eq!(parse(&["check-docs"]), Ok(Some(Task::CheckDocs)));
        assert_eq!(parse(&["check"]), Ok(Some(Task::Check)));
        assert!(parse(&["unknown"]).is_err());
        assert!(parse(&["check", "extra"]).is_err());
    }

    #[test]
    fn inv_repo_1_single_virtual_workspace_layout() {
        // INV-REPO-1
        let root = repo_root();
        let manifest_text = fs::read_to_string(root.join("Cargo.toml")).unwrap();
        assert!(has_section(&manifest_text, "workspace"));
        assert!(!has_section(&manifest_text, "package"));
        assert!(manifest_text.contains(r#"members = ["crates/*", "xtask"]"#));
        assert_eq!(collect_lockfiles(&root), vec!["Cargo.lock".to_owned()]);
        for name in [
            "agos-domain",
            "agos-protocol",
            "agos-storage",
            "agos-model",
            "agos-kernel",
            "agos-server",
            "agos-client",
            "agos-cli",
            "agos-testkit",
        ] {
            assert!(
                !has_section(&manifest(&root, name), "workspace"),
                "{name} must not define a nested workspace"
            );
        }
    }

    #[test]
    fn inv_repo_2_domain_has_no_io_protocol_or_storage_dependencies() {
        // INV-REPO-2
        let root = repo_root();
        let deps = runtime_dependencies(&manifest(&root, "agos-domain"));
        let forbidden = [
            "tokio",
            "reqwest",
            "hyper",
            "ureq",
            "http",
            "agos-protocol",
            "agos-storage",
            "agos-server",
            "agos-kernel",
            "agos-model-openai",
            "openai",
            "rig",
            "rig-core",
            "genai",
        ];
        for dep in &deps {
            assert!(
                !forbidden.contains(&dep.as_str()),
                "agos-domain must not depend on {dep}"
            );
        }
    }

    #[test]
    fn inv_repo_3_cli_and_client_dependency_boundaries() {
        // INV-REPO-3
        let root = repo_root();
        let cli_deps = runtime_dependencies(&manifest(&root, "agos-cli"));
        assert_eq!(
            cli_deps,
            BTreeSet::from(["agos-client".to_owned()]),
            "agos-cli may only depend on agos-client"
        );
        let client_deps = runtime_dependencies(&manifest(&root, "agos-client"));
        assert_eq!(
            client_deps,
            BTreeSet::from(["agos-protocol".to_owned()]),
            "agos-client may only depend on agos-protocol"
        );
    }

    #[test]
    fn inv_repo_4_model_and_kernel_avoid_vendor_sdk_and_http() {
        // INV-REPO-4
        let root = repo_root();
        let forbidden = [
            "reqwest",
            "hyper",
            "ureq",
            "http",
            "openai",
            "anthropic",
            "google",
            "gemini",
            "rig",
            "rig-core",
            "genai",
        ];
        for name in ["agos-model", "agos-kernel", "agos-storage"] {
            for dep in runtime_dependencies(&manifest(&root, name)) {
                assert!(
                    !forbidden.contains(&dep.as_str()),
                    "{name} must not depend on {dep}"
                );
            }
        }
    }

    #[test]
    fn inv_repo_5_all_crates_are_unpublishable() {
        // INV-REPO-5
        let root = repo_root();
        let root_manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();
        assert!(root_manifest.contains("[workspace.package]"));
        assert!(root_manifest.contains("publish = false"));
        for name in [
            "agos-domain",
            "agos-protocol",
            "agos-storage",
            "agos-model",
            "agos-kernel",
            "agos-server",
            "agos-client",
            "agos-cli",
            "agos-testkit",
            "xtask",
        ] {
            let manifest_text = manifest(&root, name);
            assert!(
                manifest_text.contains("publish.workspace = true"),
                "{name} must inherit publish = false from the workspace"
            );
        }
    }

    #[test]
    fn inv_repo_6_protocol_dependencies_stay_pure() {
        // INV-REPO-6
        let root = repo_root();
        let allowed = BTreeSet::from([
            "serde".to_owned(),
            "serde_json".to_owned(),
            "agos-domain".to_owned(),
        ]);
        let deps = runtime_dependencies(&manifest(&root, "agos-protocol"));
        for dep in &deps {
            assert!(
                allowed.contains(dep),
                "agos-protocol must not depend on {dep}"
            );
        }
    }

    #[test]
    fn inv_repo_7_kernel_avoids_transport_and_cli_dependencies() {
        // INV-REPO-7
        let root = repo_root();
        let forbidden = [
            "agos-cli",
            "agos-server",
            "agos-client",
            "interprocess",
            "tokio-uds",
            "uds",
        ];
        for dep in runtime_dependencies(&manifest(&root, "agos-kernel")) {
            assert!(
                !forbidden.contains(&dep.as_str()),
                "agos-kernel must not depend on {dep}"
            );
        }
    }

    fn workspace_crate_names(root: &Path) -> Vec<String> {
        let mut names = Vec::new();
        let mut crates = fs::read_dir(root.join("crates"))
            .expect("read crates directory")
            .flatten()
            .filter(|entry| entry.path().is_dir())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        crates.sort();
        names.push("xtask".to_owned());
        names.extend(crates);
        names
    }

    #[test]
    fn inv_repo_8_testkit_is_test_only_and_minimal() {
        // INV-REPO-8: agos-testkit depends only on agos-protocol and serde_json;
        // it may be used only as a dev-dependency and never as a runtime dependency.
        let root = repo_root();
        let testkit_runtime = runtime_dependencies(&manifest(&root, "agos-testkit"));
        assert_eq!(
            testkit_runtime,
            BTreeSet::from(["agos-protocol".to_owned(), "serde_json".to_owned()]),
            "agos-testkit may only depend on agos-protocol and serde_json"
        );
        for name in workspace_crate_names(&root) {
            let text = manifest(&root, &name);
            assert!(
                !runtime_dependencies(&text).contains("agos-testkit"),
                "{name} must not depend on agos-testkit in [dependencies]"
            );
        }
        let sample = r#"
[dev-dependencies]
agos-testkit = { path = "../agos-testkit" }
"#;
        assert!(dev_dependencies(sample).contains("agos-testkit"));
        assert!(runtime_dependencies(sample).is_empty());
    }
}
