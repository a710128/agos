//! Workspace crate dependency-matrix manifest guards.
//!
//! Spec: docs/architecture/repository.md
//!
//! The guard validates all current workspace crates, including the split
//! whitelists (`agos-thread`, `agos-storage`, `agos-tools`, and `agos-bot` are
//! present; `agos-model-rig` is guarded by its target dependency boundary as
//! later split work lands).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn read_manifest(crate_name: &str) -> String {
    fs::read_to_string(
        workspace_root()
            .join("crates")
            .join(crate_name)
            .join("Cargo.toml"),
    )
    .unwrap_or_else(|error| panic!("failed to read {crate_name} manifest: {error}"))
}

fn strip_comment(line: &str) -> &str {
    let mut in_basic = false;
    let mut in_literal = false;
    let mut escape = false;
    for (index, ch) in line.char_indices() {
        if in_basic {
            if escape {
                escape = false;
            } else if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_basic = false;
            }
        } else if in_literal {
            if ch == '\'' {
                in_literal = false;
            }
        } else if ch == '"' {
            in_basic = true;
        } else if ch == '\'' {
            in_literal = true;
        } else if ch == '#' {
            return &line[..index];
        }
    }
    line
}

/// Parse dependency names by dependency table kind (`dependencies`,
/// `dev-dependencies`, `build-dependencies`, including `[dependencies.name]`).
fn parse_manifest_dependencies(manifest: &str) -> BTreeMap<String, BTreeSet<String>> {
    let mut entries: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut table = String::new();
    for raw_line in manifest.lines() {
        let line = strip_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix('[') {
            let inner = rest
                .strip_suffix("]] ")
                .or_else(|| rest.strip_suffix("]]"))
                .or_else(|| rest.strip_suffix(']'))
                .unwrap_or(rest);
            let inner = inner.trim_start_matches('[').trim();
            let segments: Vec<&str> = inner
                .split('.')
                .map(str::trim)
                .filter(|segment| !segment.is_empty())
                .collect();
            table = if let Some(kind) = segments
                .iter()
                .find(|segment| {
                    matches!(
                        **segment,
                        "dependencies" | "dev-dependencies" | "build-dependencies"
                    )
                })
                .copied()
            {
                if let Some(subtable) = segments
                    .last()
                    .filter(|name| **name != kind && !name.contains('['))
                {
                    entries
                        .entry(kind.to_owned())
                        .or_default()
                        .insert((*subtable).to_owned());
                    String::new()
                } else {
                    kind.to_owned()
                }
            } else {
                String::new()
            };
            continue;
        }
        if table.is_empty() {
            continue;
        }
        let Some((key, _value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim().trim_matches('"').trim_matches('\'');
        if !key.is_empty() {
            entries
                .entry(table.clone())
                .or_default()
                .insert(key.to_owned());
        }
    }
    entries
}

fn deps(manifest: &str, kind: &str) -> BTreeSet<String> {
    parse_manifest_dependencies(manifest)
        .remove(kind)
        .unwrap_or_default()
}

fn assert_subset(crate_name: &str, kind: &str, actual: &BTreeSet<String>, allowed: &[&str]) {
    let allowed: BTreeSet<String> = allowed.iter().map(|value| (*value).to_owned()).collect();
    let unexpected: Vec<&String> = actual.difference(&allowed).collect();
    assert!(
        unexpected.is_empty(),
        "{crate_name} [{kind}] has dependencies outside the repository whitelist: {unexpected:?}"
    );
}

fn assert_no_forbidden(
    crate_name: &str,
    kind: &str,
    actual: &BTreeSet<String>,
    forbidden: &[&str],
) {
    for name in forbidden {
        assert!(
            !actual.contains(*name),
            "{crate_name} [{kind}] must not depend on {name}"
        );
    }
}

#[test]
fn inv_repo_1_single_virtual_workspace_and_single_lockfile() {
    // INV-REPO-1: one virtual workspace with one Cargo.lock at the root.
    let root = workspace_root();
    let root_manifest = fs::read_to_string(root.join("Cargo.toml")).expect("root manifest");
    assert!(root_manifest.contains("members = [\"crates/*\", \"xtask\"]"));
    assert!(root.join("Cargo.lock").is_file());
    for entry in fs::read_dir(root.join("crates")).expect("crates directory") {
        let path = entry.expect("crate entry").path();
        assert!(
            !path.join("Cargo.lock").exists(),
            "unexpected nested lockfile in {}",
            path.display()
        );
        let manifest = fs::read_to_string(path.join("Cargo.toml")).expect("crate manifest");
        assert!(
            !manifest.contains("[workspace]"),
            "nested workspace in {}",
            path.display()
        );
    }
}

#[test]
fn inv_repo_2_domain_depends_only_on_serde_and_owns_shared_event_types() {
    // INV-REPO-2: agos-domain only depends on serde and owns all shared
    // subscribe event/kind/envelope/contract types without I/O or runtime deps.
    let manifest = read_manifest("agos-domain");
    assert_eq!(
        deps(&manifest, "dependencies"),
        BTreeSet::from(["serde".to_owned()])
    );
    assert!(deps(&manifest, "build-dependencies").is_empty());
    let all = parse_manifest_dependencies(&manifest);
    for (kind, names) in &all {
        assert_no_forbidden(
            "agos-domain",
            kind,
            names,
            &[
                "tokio",
                "agos-storage",
                "agos-protocol",
                "agos-model",
                "agos-kernel",
                "agos-server",
                "agos-thread",
                "agos-thread-api",
                "rusqlite",
                "rig-core",
                "reqwest",
                "hyper",
            ],
        );
        assert_subset("agos-domain", kind, names, &["serde"]);
    }
    assert!(include_str!("../src/events/mod.rs").contains("pub struct EventEnvelope"));
    assert!(include_str!("../src/events/mod.rs").contains("pub trait ThreadSubscriber"));
}

#[test]
fn inv_repo_9_storage_dependency_whitelist_is_domain_and_sqlite_only() {
    // INV-REPO-9: storage depends only on domain/serde/serde_json/rusqlite and
    // never on thread/thread-api/business crates.
    let manifest = read_manifest("agos-storage");
    let all = parse_manifest_dependencies(&manifest);
    assert_subset(
        "agos-storage",
        "dependencies",
        &deps(&manifest, "dependencies"),
        &["agos-domain", "serde", "serde_json", "rusqlite"],
    );
    assert!(deps(&manifest, "build-dependencies").is_empty());
    assert_no_forbidden(
        "agos-storage",
        "dependencies",
        &deps(&manifest, "dependencies"),
        &[
            "agos-thread",
            "agos-thread-api",
            "agos-bot",
            "agos-tools",
            "agos-kernel",
            "agos-model",
            "agos-scheduler",
            "rig-core",
            "tokio",
        ],
    );
    for (kind, names) in all {
        assert_no_forbidden(
            "agos-storage",
            &kind,
            &names,
            &["agos-testkit", "agos-thread", "agos-thread-api", "tokio"],
        );
    }
}

#[test]
fn inv_repo_9_scheduler_depends_only_on_domain_and_std_contract() {
    // INV-REPO-9: scheduler is a pure policy crate with only agos-domain
    // dependency and exposes the pure SchedulerApi port.
    let manifest = read_manifest("agos-scheduler");
    assert_eq!(
        deps(&manifest, "dependencies"),
        BTreeSet::from(["agos-domain".to_owned()])
    );
    assert!(deps(&manifest, "dev-dependencies").is_empty());
    assert!(deps(&manifest, "build-dependencies").is_empty());
    assert_no_forbidden(
        "agos-scheduler",
        "dependencies",
        &deps(&manifest, "dependencies"),
        &[
            "agos-thread",
            "agos-storage",
            "agos-model",
            "agos-protocol",
            "agos-kernel",
            "agos-server",
            "tokio",
            "serde",
            "serde_json",
        ],
    );
    let api = include_str!("../../agos-scheduler/src/api.rs");
    assert!(api.contains("pub trait SchedulerApi"));
    assert!(api.contains("Spec: docs/architecture/scheduler.md"));
}

#[test]
fn inv_repo_4_model_depends_only_on_domain_serde_and_serde_json() {
    // INV-REPO-4: agos-model stays provider-neutral without SDK/HTTP/tokio.
    let manifest = read_manifest("agos-model");
    let all = parse_manifest_dependencies(&manifest);
    for (kind, names) in all {
        assert_subset(
            "agos-model",
            &kind,
            &names,
            &["agos-domain", "serde", "serde_json"],
        );
        assert_no_forbidden(
            "agos-model",
            &kind,
            &names,
            &[
                "rig-core",
                "tokio",
                "reqwest",
                "hyper",
                "agos-storage",
                "agos-protocol",
                "agos-kernel",
                "agos-server",
            ],
        );
    }
}

#[test]
fn inv_repo_6_protocol_depends_only_on_domain_serde_and_serde_json() {
    // INV-REPO-6: protocol is pure wire DTOs with explicit domain conversion.
    let manifest = read_manifest("agos-protocol");
    let all = parse_manifest_dependencies(&manifest);
    for (kind, names) in all {
        assert_subset(
            "agos-protocol",
            &kind,
            &names,
            &["agos-domain", "serde", "serde_json"],
        );
        assert_no_forbidden(
            "agos-protocol",
            &kind,
            &names,
            &[
                "agos-kernel",
                "agos-server",
                "agos-client",
                "agos-storage",
                "agos-model",
                "tokio",
            ],
        );
    }
}

#[test]
fn inv_repo_7_kernel_and_server_avoid_provider_tokio_and_uds_dependencies() {
    // INV-REPO-7: kernel is thin composition glue and server is a thin
    // composition root; neither may pull provider SDKs or tokio directly.
    let kernel = read_manifest("agos-kernel");
    for (kind, names) in parse_manifest_dependencies(&kernel) {
        let mut allowed = vec![
            "agos-bot",
            "agos-domain",
            "agos-model",
            "agos-scheduler",
            "agos-storage",
            "agos-thread",
            "agos-tools",
            "serde_json",
        ];
        if kind == "dev-dependencies" {
            allowed.push("agos-kernel");
        }
        assert_subset("agos-kernel", &kind, &names, &allowed);
        assert_no_forbidden(
            "agos-kernel",
            &kind,
            &names,
            &[
                "agos-cli",
                "agos-client",
                "agos-protocol",
                "agos-server",
                "agos-model-rig",
                "rig-core",
                "tokio",
                "reqwest",
                "hyper",
                "interprocess",
                "openai",
                "anthropic",
                "google",
                "gemini",
                "genai",
            ],
        );
    }

    let server = read_manifest("agos-server");
    for (kind, names) in parse_manifest_dependencies(&server) {
        if kind == "dependencies" {
            assert_subset(
                "agos-server",
                &kind,
                &names,
                &[
                    "agos-domain",
                    "agos-kernel",
                    "agos-model",
                    "agos-model-rig",
                    "agos-protocol",
                    "agos-storage",
                    "serde",
                    "serde_json",
                    "toml",
                ],
            );
        }
        assert_no_forbidden(
            "agos-server",
            &kind,
            &names,
            &[
                "rig-core",
                "tokio",
                "reqwest",
                "hyper",
                "ureq",
                "interprocess",
                "openai",
                "anthropic",
                "google",
                "gemini",
                "genai",
            ],
        );
        if kind == "dependencies" {
            assert_no_forbidden("agos-server", &kind, &names, &["agos-cli", "agos-client"]);
        }
    }
}

#[test]
fn inv_repo_3_cli_client_dependency_direction_is_strict() {
    // INV-REPO-3: CLI depends only on client; client depends only on protocol
    // and never on kernel/internal crates.
    let cli = read_manifest("agos-cli");
    assert_eq!(
        deps(&cli, "dependencies"),
        BTreeSet::from(["agos-client".to_owned()])
    );
    let client = read_manifest("agos-client");
    assert_eq!(
        deps(&client, "dependencies"),
        BTreeSet::from(["agos-protocol".to_owned()])
    );
    for (kind, names) in parse_manifest_dependencies(&client) {
        assert_no_forbidden(
            "agos-client",
            &kind,
            &names,
            &[
                "agos-kernel",
                "agos-storage",
                "agos-thread",
                "agos-scheduler",
                "agos-domain",
                "tokio",
            ],
        );
    }
}

#[test]
fn inv_repo_8_testkit_is_test_only_and_protocol_serde_json_only() {
    // INV-REPO-8: testkit depends only on agos-protocol and serde_json and is
    // allowed only under [dev-dependencies] in other crates.
    let testkit = read_manifest("agos-testkit");
    assert_eq!(
        deps(&testkit, "dependencies"),
        BTreeSet::from(["agos-protocol".to_owned(), "serde_json".to_owned()])
    );
    for entry in fs::read_dir(workspace_root().join("crates")).expect("crates dir") {
        let path = entry.expect("entry").path();
        let name = path
            .file_name()
            .expect("crate dir name")
            .to_string_lossy()
            .into_owned();
        if name == "agos-testkit" || !path.join("Cargo.toml").is_file() {
            continue;
        }
        let manifest = fs::read_to_string(path.join("Cargo.toml")).expect("manifest");
        let parsed = parse_manifest_dependencies(&manifest);
        for kind in ["dependencies", "build-dependencies"] {
            if let Some(names) = parsed.get(kind) {
                assert!(
                    !names.contains("agos-testkit"),
                    "{name} [{kind}] must not depend on test-only agos-testkit"
                );
            }
        }
    }
}

#[test]
fn inv_repo_5_all_workspace_crates_are_unpublished() {
    // INV-REPO-5: all workspace crates are publish=false via workspace inherit.
    let root_manifest =
        fs::read_to_string(workspace_root().join("Cargo.toml")).expect("root manifest");
    assert!(root_manifest.contains("publish = false"));
    let mut seen = BTreeSet::new();
    for entry in fs::read_dir(workspace_root().join("crates")).expect("crates dir") {
        let path = entry.expect("entry").path();
        let name = path
            .file_name()
            .expect("crate dir name")
            .to_string_lossy()
            .into_owned();
        let manifest = fs::read_to_string(path.join("Cargo.toml")).expect("manifest");
        assert!(
            manifest.contains("publish.workspace = true"),
            "{name} must inherit workspace publish=false"
        );
        seen.insert(name);
    }
    for expected in [
        "agos-bot",
        "agos-client",
        "agos-cli",
        "agos-domain",
        "agos-kernel",
        "agos-model",
        "agos-protocol",
        "agos-scheduler",
        "agos-server",
        "agos-storage",
        "agos-testkit",
        "agos-thread",
        "agos-tools",
    ] {
        assert!(seen.contains(expected), "missing existing crate {expected}");
    }
}

#[test]
fn inv_repo_9_thread_dependency_whitelist_and_no_concrete_tools() {
    // INV-REPO-9: agos-thread depends only on domain/model/scheduler/serde/
    // serde_json, never storage/bot/tools/kernel/server/protocol/rusqlite/rig/tokio.
    let manifest = read_manifest("agos-thread");
    let all = parse_manifest_dependencies(&manifest);
    assert_subset(
        "agos-thread",
        "dependencies",
        &deps(&manifest, "dependencies"),
        &[
            "agos-domain",
            "agos-model",
            "agos-scheduler",
            "serde",
            "serde_json",
        ],
    );
    assert!(deps(&manifest, "build-dependencies").is_empty());
    for (kind, names) in &all {
        assert_no_forbidden(
            "agos-thread",
            kind,
            names,
            &[
                "agos-storage",
                "agos-bot",
                "agos-tools",
                "agos-kernel",
                "agos-server",
                "agos-protocol",
                "agos-thread-api",
                "rusqlite",
                "rig-core",
                "tokio",
                "agos-testkit",
            ],
        );
    }
    let storage = read_manifest("agos-storage");
    assert_no_forbidden(
        "agos-storage",
        "dependencies",
        &deps(&storage, "dependencies"),
        &["agos-thread", "agos-thread-api"],
    );
    let scheduler = read_manifest("agos-scheduler");
    assert_no_forbidden(
        "agos-scheduler",
        "dependencies",
        &deps(&scheduler, "dependencies"),
        &["agos-thread", "agos-thread-api"],
    );
    let kernel = read_manifest("agos-kernel");
    assert_no_forbidden(
        "agos-kernel",
        "dependencies",
        &deps(&kernel, "dependencies"),
        &["rig-core", "tokio", "agos-model-rig"],
    );
    let src_dir = workspace_root().join("crates/agos-thread/src");
    let mut scanned = 0_usize;
    for entry in fs::read_dir(&src_dir).expect("agos-thread src dir") {
        let path = entry.expect("src entry").path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("rs") {
            continue;
        }
        scanned += 1;
        let source = fs::read_to_string(&path).expect("thread source");
        for forbidden in [
            "fake_shell",
            "fake_subagent",
            "fake_echo",
            "fake_gate",
            "lookup",
            "memory_context",
            "MemoryChangeBlock",
        ] {
            assert!(
                !source.contains(forbidden),
                "agos-thread source {} must not contain concrete tool/memory logic: {forbidden}",
                path.display()
            );
        }
        for forbidden in [
            "std::thread",
            "thread::spawn",
            "std::fs",
            "std::net",
            "std::time",
            "SystemTime::now",
            "Instant::now",
            ".sleep(",
            "std::process",
            "TcpStream",
            "UdpSocket",
            "rusqlite",
            "rig_core",
            "rig_core::",
            "tokio::",
        ] {
            assert!(
                !source.contains(forbidden),
                "agos-thread source {} must stay pure in-memory logic without I/O/threads/real clock: {forbidden}",
                path.display()
            );
        }
    }
    assert!(
        scanned >= 7,
        "agos-thread manifest guard must scan all src files (scanned {scanned})"
    );
}

fn scan_rust_sources(dir: &Path, visit: &mut impl FnMut(&Path, &str)) -> usize {
    let mut scanned = 0_usize;
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("failed to read dir {}: {error}", dir.display()))
        .map(|entry| entry.expect("dir entry").path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            scanned += scan_rust_sources(&path, visit);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
            scanned += 1;
            let source = fs::read_to_string(&path).expect("read rust source");
            visit(&path, &source);
        }
    }
    scanned
}

#[test]
fn inv_repo_9_tools_dependency_whitelist_no_forbidden_types_or_production_fake() {
    // INV-REPO-9: agos-tools depends only on domain/thread/scheduler/model/
    // serde_json (+ optional serde), never storage/kernel/server/protocol/
    // rusqlite/rig/tokio; fake tools are only compiled under test-support.
    let manifest = read_manifest("agos-tools");
    let all = parse_manifest_dependencies(&manifest);
    assert_subset(
        "agos-tools",
        "dependencies",
        &deps(&manifest, "dependencies"),
        &[
            "agos-domain",
            "agos-thread",
            "agos-scheduler",
            "agos-model",
            "serde_json",
            "serde",
        ],
    );
    assert!(deps(&manifest, "build-dependencies").is_empty());
    for (kind, names) in &all {
        assert_no_forbidden(
            "agos-tools",
            kind,
            names,
            &[
                "agos-storage",
                "agos-kernel",
                "agos-server",
                "agos-protocol",
                "agos-bot",
                "agos-testkit",
                "rusqlite",
                "rig-core",
                "tokio",
            ],
        );
    }
    // Only a self dev-dependency may enable test-support for agos-tools tests;
    // production default features must remain empty.
    assert!(manifest.contains("[features]"));
    assert!(manifest.contains("default = []"));
    assert!(manifest.contains("test-support = []"));
    assert!(
        deps(&manifest, "dev-dependencies")
            .iter()
            .all(|name| name == "agos-tools"),
        "agos-tools dev-dependencies must only be the test-support self dev-dependency"
    );

    let lib = include_str!("../../agos-tools/src/lib.rs");
    assert!(lib.contains("#[cfg(feature = \"test-support\")]\npub mod fake;"));
    assert!(lib.contains("#[cfg(feature = \"test-support\")]\npub use fake::FakeToolController;"));
    assert_eq!(lib.matches("pub mod fake;").count(), 1);
    assert_eq!(lib.matches("pub use fake::FakeToolController;").count(), 1);
    assert!(!include_str!("../../agos-tools/src/tools/runtime.rs").contains("pub mod fake"));
    for rel in ["jobs/shell.rs", "subagent/mod.rs", "wait/mod.rs"] {
        let source = fs::read_to_string(workspace_root().join("crates/agos-tools/src").join(rel))
            .expect("runtime source");
        assert!(
            !source.contains("fake_shell"),
            "production runtime source {rel} must not hardcode fake_shell"
        );
        assert!(
            !source.contains("fake_subagent"),
            "production runtime source {rel} must not hardcode fake_subagent"
        );
    }
    let fake_contents =
        fs::read_to_string(workspace_root().join("crates/agos-tools/src/fake/mod.rs"))
            .expect("fake module is test-support gated");
    assert!(fake_contents.contains("pub struct FakeToolController"));

    // Production default builds must not pull test-support features into
    // agos-kernel dependencies; tests enable the feature via dev-dependencies.
    let kernel = read_manifest("agos-kernel");
    assert!(kernel.contains("[features]"));
    assert!(kernel.contains("default = []"));
    assert!(kernel.contains("test-support = [\"agos-tools/test-support\"]"));
    let kernel_dependencies = kernel
        .split("[dependencies]")
        .nth(1)
        .unwrap_or("")
        .split('[')
        .next()
        .unwrap_or("");
    let tools_line = kernel_dependencies
        .lines()
        .find(|line| line.trim_start().starts_with("agos-tools"))
        .expect("kernel depends on agos-tools");
    assert!(!tools_line.contains("test-support"));
    assert!(!tools_line.contains("features"));
    assert!(kernel.contains("[dev-dependencies]"));
    assert!(kernel.contains("agos-kernel = { path = \".\", features = [\"test-support\"] }"));

    let src_dir = workspace_root().join("crates/agos-tools/src");
    let mut scanned = 0_usize;
    scanned += scan_rust_sources(&src_dir, &mut |path, source| {
        for forbidden in [
            "agos_storage",
            "agos_kernel",
            "agos_server",
            "agos_protocol",
            "agos_testkit",
            "agos_bot",
            "rusqlite",
            "rig_core",
            "rig-core",
            "tokio::",
            "std::thread",
            "thread::spawn",
            "std::fs",
            "std::net",
            "std::process",
            ".sleep(",
            "SystemTime",
            "Instant::now",
        ] {
            assert!(
                !source.contains(forbidden),
                "agos-tools source {} must not contain forbidden dependency/I/O/thread token: {forbidden}",
                path.display()
            );
        }
    });
    assert!(
        scanned >= 8,
        "agos-tools manifest guard must recursively scan all src files (scanned {scanned})"
    );
    // Tests directory may use deterministic harness threads/Instant (like the
    // existing kernel/thread integration suites) but must not reference
    // forbidden business crates or concrete kernel/storage types.
    let tests_dir = workspace_root().join("crates/agos-tools/tests");
    let mut test_scanned = 0_usize;
    test_scanned += scan_rust_sources(&tests_dir, &mut |path, source| {
        for forbidden in [
            "agos_storage",
            "agos_kernel",
            "agos_server",
            "agos_protocol",
            "agos_testkit",
            "agos_bot",
            "rusqlite",
            "rig_core",
            "rig-core",
            "tokio::",
        ] {
            assert!(
                !source.contains(forbidden),
                "agos-tools test {} must not reference forbidden crate/type: {forbidden}",
                path.display()
            );
        }
    });
    assert!(
        test_scanned >= 4,
        "agos-tools manifest guard must scan all integration test sources (scanned {test_scanned})"
    );
}

#[test]
fn inv_repo_9_bot_dependency_whitelist_no_forbidden_types_or_memory_storage() {
    // INV-REPO-9: agos-bot depends only on domain/thread/model/serde/
    // serde_json, never storage/tools/scheduler/kernel/server/protocol/
    // rusqlite/rig/tokio; only agos-kernel may depend on agos-bot, thread never
    // depends on bot, and bot source stays pure in-memory with no SQL/file/
    // OS-thread/real-clock/sleep/memory-storage implementation in M2.
    let manifest = read_manifest("agos-bot");
    let all = parse_manifest_dependencies(&manifest);
    assert_subset(
        "agos-bot",
        "dependencies",
        &deps(&manifest, "dependencies"),
        &[
            "agos-domain",
            "agos-thread",
            "agos-model",
            "serde",
            "serde_json",
        ],
    );
    assert!(deps(&manifest, "build-dependencies").is_empty());
    for (kind, names) in &all {
        assert_no_forbidden(
            "agos-bot",
            kind,
            names,
            &[
                "agos-storage",
                "agos-tools",
                "agos-scheduler",
                "agos-kernel",
                "agos-server",
                "agos-protocol",
                "agos-memory",
                "agos-model-rig",
                "agos-testkit",
                "rusqlite",
                "rig-core",
                "tokio",
                "reqwest",
                "hyper",
            ],
        );
    }
    let mut dependents = BTreeSet::new();
    for entry in fs::read_dir(workspace_root().join("crates")).expect("crates dir") {
        let path = entry.expect("crate entry").path();
        let Some(name) = path
            .file_name()
            .map(|value| value.to_string_lossy().into_owned())
        else {
            continue;
        };
        if !path.join("Cargo.toml").is_file() {
            continue;
        }
        let parsed = parse_manifest_dependencies(
            &fs::read_to_string(path.join("Cargo.toml")).expect("manifest"),
        );
        for names in parsed.values() {
            if names.contains("agos-bot") {
                dependents.insert(name.clone());
            }
        }
    }
    assert_eq!(
        dependents,
        BTreeSet::from(["agos-kernel".to_owned()]),
        "only agos-kernel may depend on agos-bot"
    );
    let thread_manifest = read_manifest("agos-thread");
    for (kind, names) in parse_manifest_dependencies(&thread_manifest) {
        assert_no_forbidden("agos-thread", &kind, &names, &["agos-bot"]);
    }
    let kernel = read_manifest("agos-kernel");
    assert!(
        deps(&kernel, "dependencies").contains("agos-bot"),
        "kernel must wire agos-bot"
    );

    let src_dir = workspace_root().join("crates/agos-bot/src");
    let mut scanned = 0_usize;
    scanned += scan_rust_sources(&src_dir, &mut |path, source| {
        for forbidden in [
            "agos_storage",
            "agos_kernel",
            "agos_server",
            "agos_protocol",
            "agos_tools",
            "agos_scheduler",
            "agos_memory",
            "agos_testkit",
            "rusqlite",
            "rig_core",
            "rig-core",
            "tokio::",
            "std::thread",
            "thread::spawn",
            "std::fs",
            "std::net",
            "std::time",
            "std::process",
            "SystemTime",
            "Instant::now",
            ".sleep(",
            "SELECT ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
            "TcpStream",
            "UdpSocket",
            "fake_shell",
            "fake_subagent",
            "fake_echo",
            "fake_gate",
            "memory_store",
            "MemoryStore",
            "MemoryRevision",
            "MemoryChangeBlock",
            "MemoryNamespace",
            "File::",
            "PathBuf",
        ] {
            assert!(
                !source.contains(forbidden),
                "agos-bot source {} must stay pure in-memory without SQL/file/thread/clock/memory storage token: {forbidden}",
                path.display()
            );
        }
    });
    assert!(
        scanned >= 8,
        "agos-bot manifest guard must recursively scan all src files (scanned {scanned})"
    );
    let memory_mod = src_dir.join("memory/mod.rs");
    assert!(
        memory_mod.is_file(),
        "agos-bot must keep the M3 memory boundary module"
    );
    let memory_source = fs::read_to_string(&memory_mod).expect("memory module");
    assert!(
        memory_source.contains(concat!("TODO(M", "3)")),
        "memory placeholder must document the remaining M3 work"
    );
}

#[test]
fn inv_repo_9_kernel_has_no_concrete_tools_jobs_or_old_adapter_remnants() {
    // INV-REPO-7, INV-REPO-9, INV-TOOL-1: kernel carries no concrete tool/Job/
    // wait/subagent implementation, no old temporary tools.rs/fake.rs adapter,
    // and no S4/S5 transition marker remnants or duplicated Bot ownership/
    // cascade business; tools hooks live in agos-tools and Bot orchestration
    // lives in agos-bot.
    let kernel_src = workspace_root().join("crates/agos-kernel/src");
    assert!(!kernel_src.join("tools.rs").exists());
    assert!(!kernel_src.join("fake.rs").exists());
    let scanned = scan_rust_sources(&kernel_src, &mut |path, source| {
        for forbidden in [
            "fake_shell",
            "fake_subagent",
            "fake_echo",
            "fake_gate",
            "lookup",
            "JobStartedPayload",
            "JobCompletedPayload",
            "JobWaitConsumedPayload",
            "JobBackgroundedPayload",
            concat!("TODO(S", "4)"),
            concat!("TODO(S", "5)"),
            "BotCreatedPayload",
            "BotDeletedPayload",
            "TombstoneCausePayload",
            "TombstoneCauseKindPayload",
            "close_subtree",
            "bot_forest_preorder",
            "tombstone_convergence_plan",
            "tools.rs",
            "fake.rs",
        ] {
            assert!(
                !source.contains(forbidden),
                "agos-kernel source {} must not contain concrete tool/Job/old adapter/Bot ownership token: {forbidden}",
                path.display()
            );
        }
    });
    assert!(scanned >= 8);
    let kernel_manifest = read_manifest("agos-kernel");
    assert!(
        !kernel_manifest.contains("agos-tools/test-support")
            || kernel_manifest.contains("test-support = [\"agos-tools/test-support\"]"),
        "kernel test-support feature must be the only place enabling agos-tools fake"
    );
    let docs_dir = workspace_root().join("docs/architecture");
    for name in [
        "tools.md",
        "kernel.md",
        "repository.md",
        "threads.md",
        "persistence.md",
        "memory-store.md",
        "memory-retrieval.md",
        "glossary.md",
    ] {
        let path = docs_dir.join(name);
        if path.is_file() {
            let doc = fs::read_to_string(&path).expect("doc");
            assert!(
                !doc.contains(concat!("TODO(S", "4)")),
                "{} must not contain S4 transition notes",
                path.display()
            );
            assert!(
                !doc.contains(concat!("TODO(S", "5)")),
                "{} must not contain S5 transition notes",
                path.display()
            );
        }
    }
    for entry in fs::read_dir(&docs_dir).expect("architecture docs dir") {
        let path = entry.expect("doc entry").path();
        if path.extension().and_then(|ext| ext.to_str()) == Some("md") {
            let doc = fs::read_to_string(&path).expect("architecture doc");
            assert!(
                !doc.contains(concat!("TODO(S", "5)")),
                "{} must not contain S5 transition notes",
                path.display()
            );
        }
    }
    let roadmap = fs::read_to_string(workspace_root().join("docs/roadmap.md")).expect("roadmap");
    assert!(!roadmap.contains(concat!("TODO(S", "4)")));
    assert!(!roadmap.contains(concat!("TODO(S", "5)")));
    let glossary = fs::read_to_string(workspace_root().join("docs/glossary.md")).expect("glossary");
    assert!(!glossary.contains(concat!("TODO(S", "5)")));
    let tools_doc = fs::read_to_string(docs_dir.join("tools.md")).expect("tools doc");
    assert!(tools_doc.contains("agos-tools"));
    assert!(tools_doc.contains("agos-bot"));
}
