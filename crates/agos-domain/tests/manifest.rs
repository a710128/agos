//! Workspace crate dependency-matrix manifest guards.
//!
//! Spec: docs/architecture/repository.md
//!
//! The guard validates all current workspace crates, including the split
//! whitelists (`agos-thread`, `agos-storage`, `agos-tools`, `agos-bot`, and the
//! L2-only `agos-model-rig` adapter crate).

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
                "agos-client",
                "agos-cli",
                "agos-thread",
                "agos-thread-api",
                "agos-scheduler",
                "agos-bot",
                "agos-tools",
                "agos-model-rig",
                "agos-testkit",
                "rusqlite",
                "rig-core",
                "reqwest",
                "hyper",
                "http",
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
            &[
                "agos-testkit",
                "agos-thread",
                "agos-thread-api",
                "agos-bot",
                "agos-tools",
                "agos-kernel",
                "agos-model",
                "agos-scheduler",
                "agos-protocol",
                "agos-server",
                "agos-client",
                "agos-cli",
                "agos-model-rig",
                "rig-core",
                "tokio",
            ],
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
            "agos-client",
            "agos-cli",
            "agos-bot",
            "agos-tools",
            "agos-model-rig",
            "agos-testkit",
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
                "http",
                "agos-storage",
                "agos-protocol",
                "agos-kernel",
                "agos-server",
                "agos-client",
                "agos-cli",
                "agos-thread",
                "agos-scheduler",
                "agos-bot",
                "agos-tools",
                "agos-model-rig",
                "agos-testkit",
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
                "agos-cli",
                "agos-storage",
                "agos-model",
                "agos-thread",
                "agos-scheduler",
                "agos-bot",
                "agos-tools",
                "agos-model-rig",
                "agos-testkit",
                "tokio",
                "http",
            ],
        );
    }
}

#[test]
fn inv_repo_7_kernel_and_server_avoid_provider_tokio_and_uds_dependencies() {
    // INV-REPO-7: kernel is the L1 runtime shell with normal dependencies
    // limited to L0 + agos-bot; server is the L2 composition root. Neither may
    // pull provider SDKs, rig, tokio, or UDS crates directly.
    let kernel = read_manifest("agos-kernel");
    for (kind, names) in parse_manifest_dependencies(&kernel) {
        if kind == "dependencies" {
            assert_subset(
                "agos-kernel",
                &kind,
                &names,
                &[
                    "agos-bot",
                    "agos-domain",
                    "agos-model",
                    "agos-scheduler",
                    "agos-storage",
                    "agos-thread",
                ],
            );
            assert_no_forbidden(
                "agos-kernel",
                &kind,
                &names,
                &["agos-tools", "agos-model-rig", "serde_json"],
            );
        }
        if kind == "dev-dependencies" {
            assert_subset("agos-kernel", &kind, &names, &["agos-tools", "serde_json"]);
        }
        if kind == "build-dependencies" {
            assert!(
                names.is_empty(),
                "agos-kernel must not have build dependencies"
            );
        }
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
                "ureq",
                "http",
                "interprocess",
                "openai",
                "anthropic",
                "google",
                "gemini",
                "genai",
            ],
        );
        if kind != "dev-dependencies" {
            assert_no_forbidden("agos-kernel", &kind, &names, &["agos-tools"]);
        }
    }
    assert!(
        !kernel.contains("[features]"),
        "agos-kernel must not expose a fake/test-support feature"
    );
    let kernel_dev = deps(&kernel, "dev-dependencies");
    assert!(
        kernel_dev.contains("agos-tools"),
        "kernel dev-dependencies must inject agos-tools/test-support in test fixtures"
    );
    let kernel_tools_dev_line = kernel
        .lines()
        .find(|line| {
            line.trim_start().starts_with("agos-tools")
                && line.contains("agos-tools")
                && line.contains("../agos-tools")
        })
        .expect("kernel dev-dependency on agos-tools");
    assert!(
        kernel_tools_dev_line.contains("features = [\"test-support\"]"),
        "kernel dev-dependency on agos-tools must enable test-support"
    );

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
                    "agos-tools",
                    "serde",
                    "serde_json",
                    "toml",
                ],
            );
            assert_no_forbidden("agos-server", &kind, &names, &["agos-cli", "agos-client"]);
            assert_no_forbidden("agos-server", &kind, &names, &["agos-testkit"]);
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
                "http",
                "interprocess",
                "openai",
                "anthropic",
                "google",
                "gemini",
                "genai",
            ],
        );
    }
    let server_tools_normal_line = server
        .lines()
        .find(|line| line.trim_start().starts_with("agos-tools") && line.contains("../agos-tools"))
        .expect("server normal dependency on agos-tools");
    assert!(
        !server_tools_normal_line.contains("test-support")
            && !server_tools_normal_line.contains("features"),
        "server production dependency on agos-tools must not enable test-support/fake"
    );
    let server_parsed = parse_manifest_dependencies(&server);
    if let Some(server_dev) = server_parsed.get("dev-dependencies")
        && server_dev.contains("agos-tools")
    {
        let server_tools_dev_line = server
            .lines()
            .find(|line| {
                line.trim_start().starts_with("agos-tools")
                    && line.contains("../agos-tools")
                    && line.contains("features")
            })
            .expect("server dev agos-tools dependency must explicitly opt into test-support");
        assert!(
            server_tools_dev_line.contains("test-support"),
            "server dev agos-tools feature must be test-support"
        );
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
        "agos-memory-bench",
        "agos-model",
        "agos-model-rig",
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
                "agos-client",
                "agos-cli",
                "agos-protocol",
                "agos-model-rig",
                "agos-thread-api",
                "rusqlite",
                "rig-core",
                "tokio",
                "http",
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
    // INV-REPO-9/INV-REPO-10: agos-tools (L2) depends only on L0
    // domain/thread/scheduler/model/serde_json, never storage/kernel/bot/
    // server/protocol/rig/tokio; fake tools are only compiled under test-support.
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
                "agos-client",
                "agos-cli",
                "agos-protocol",
                "agos-bot",
                "agos-model-rig",
                "agos-testkit",
                "rusqlite",
                "rig-core",
                "tokio",
                "http",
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
    let tools_self_dev_line = manifest
        .lines()
        .find(|line| line.trim_start().starts_with("agos-tools") && line.contains("path = \".\""))
        .expect("agos-tools self dev-dependency");
    assert!(
        tools_self_dev_line.contains("features = [\"test-support\"]"),
        "agos-tools self dev-dependency must enable test-support"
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

    // Production default builds and kernel normal dependencies must not pull
    // agos-tools or test-support; kernel integration tests enable the fake
    // runtime via a dev-dependency and inject hooks in their fixtures.
    let kernel = read_manifest("agos-kernel");
    assert!(
        !kernel.contains("[features]"),
        "agos-kernel must not expose a test-support feature"
    );
    let kernel_parsed = parse_manifest_dependencies(&kernel);
    let kernel_normal = kernel_parsed
        .get("dependencies")
        .cloned()
        .unwrap_or_default();
    assert!(
        !kernel_normal.contains("agos-tools"),
        "agos-tools must not appear in kernel normal dependencies"
    );
    assert!(
        !kernel_normal.contains("serde_json"),
        "serde_json must stay a dev-dependency of agos-kernel"
    );
    let kernel_dev_line = kernel
        .lines()
        .find(|line| line.trim_start().starts_with("agos-tools") && line.contains("../agos-tools"))
        .expect("kernel dev-dependency on agos-tools");
    assert!(kernel_dev_line.contains("features = [\"test-support\"]"));
    assert!(
        kernel.contains("[dev-dependencies]"),
        "kernel integration tests must use dev-dependencies for fake tools"
    );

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
    // INV-REPO-9: agos-bot (L1) depends only on L0 domain/thread/model +
    // serde_json, never storage/tools/scheduler/kernel/server/protocol/
    // serde/rusqlite/rig/tokio; only agos-kernel may depend on agos-bot, thread
    // never depends on bot. Only the memory submodule may use restricted
    // ordinary-file IO (std::fs/File/PathBuf) and must still forbid
    // storage/SQL/threads/sleep/real-clock/third-party IO; all other agos-bot
    // sources stay pure in-memory. Old M3 placeholder/maintainer tokens and
    // TODO(M3) markers are forbidden (P1 replaced them with file memory).
    let manifest = read_manifest("agos-bot");
    let all = parse_manifest_dependencies(&manifest);
    assert_subset(
        "agos-bot",
        "dependencies",
        &deps(&manifest, "dependencies"),
        &["agos-domain", "agos-thread", "agos-model", "serde_json"],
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
                "agos-client",
                "agos-cli",
                "agos-protocol",
                "agos-memory",
                "agos-model-rig",
                "agos-testkit",
                "serde",
                "rusqlite",
                "rig-core",
                "tokio",
                "reqwest",
                "hyper",
                "http",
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
    let memory_dir = src_dir.join("memory");
    let mut scanned = 0_usize;
    scanned += scan_rust_sources(&src_dir, &mut |path, source| {
        let is_memory = path.starts_with(&memory_dir);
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
            "MemoryRevision",
            "MemoryChangeBlock",
            "MemoryNamespace",
            concat!("TODO(M", "3)"),
            concat!("MEMORY", ".md"),
            concat!("memory/", "archive"),
            concat!("memory/", "journal"),
            "maintainer",
        ] {
            assert!(
                !source.contains(forbidden),
                "agos-bot source {} must not contain forbidden memory/legacy/storage/thread/clock token: {forbidden}",
                path.display()
            );
        }
        if !is_memory {
            for forbidden in [
                "std::fs",
                "std::path",
                "std::io",
                "File::",
                "OpenOptions",
                "PathBuf",
                "MemoryStore",
                "MemoryEntry",
                "MemoryConfig",
                "MemoryPath",
                "JournalRecord",
                "MemoryState",
                "MemoryDiagnostic",
            ] {
                assert!(
                    !source.contains(forbidden),
                    "agos-bot non-memory source {} must stay pure in-memory without file/memory-storage token: {forbidden}",
                    path.display()
                );
            }
        }
    });
    assert!(
        scanned >= 18,
        "agos-bot manifest guard must recursively scan all src files (scanned {scanned})"
    );
    for required in [
        "mod.rs",
        "error.rs",
        "config.rs",
        "paths.rs",
        "entry.rs",
        "journal.rs",
        "state.rs",
        "index.rs",
        "atomic.rs",
        "store.rs",
        "tools.rs",
    ] {
        assert!(
            memory_dir.join(required).is_file(),
            "agos-bot memory module missing P1 file {required}"
        );
    }
    for removed in ["maintainer.rs", "files.rs", "hooks.rs"] {
        assert!(
            !memory_dir.join(removed).exists(),
            "old memory placeholder file must be removed: {removed}"
        );
    }
    let memory_mod = memory_dir.join("mod.rs");
    let memory_source = fs::read_to_string(&memory_mod).expect("memory module");
    assert!(
        memory_source.contains("Spec: docs/architecture/memory-store.md"),
        "memory module must identify its canonical spec"
    );
    assert!(
        !memory_source.contains(concat!("not implemented in M", "2")),
        "stale M2 placeholder text must be removed from memory module"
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
            concat!("TODO(S", "3)"),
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
            "tools_host",
            "agos_tools",
            "agos_model_rig",
            "agos_server",
            "agos_client",
            "agos_protocol",
            "ToolRuntime",
            "FakeToolController",
            "ToolsToolHook",
            "ToolsLifecycleHook",
            "ToolsContextHook",
            "ToolIdempotencyGuard",
            "JobLedgerRecord",
            "JOB_LEDGER_KIND",
            "StorageIdempotencyGuard",
            "extension_ledger_rows",
            "job_ledger_from_storage",
            "converge_cross_boundary_child_jobs",
            "restore_jobs",
            "cancel_all_tokens",
            "tools.job_counts",
            "tools.restore_jobs",
            "use serde_json",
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
        !kernel_manifest.contains("[features]"),
        "kernel must not expose a fake/test-support feature; tests inject dev-dependency hooks"
    );
    assert!(
        kernel_manifest
            .contains("agos-tools = { path = \"../agos-tools\", features = [\"test-support\"] }"),
        "kernel dev-dependency must enable agos-tools/test-support for integration fixtures"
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
            assert!(
                !doc.contains(concat!("TODO(S", "6)")),
                "{} must not contain S6 transition notes",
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
            assert!(
                !doc.contains(concat!("TODO(S", "6)")),
                "{} must not contain S6 transition notes",
                path.display()
            );
        }
    }
    let roadmap = fs::read_to_string(workspace_root().join("docs/roadmap.md")).expect("roadmap");
    assert!(!roadmap.contains(concat!("TODO(S", "4)")));
    assert!(!roadmap.contains(concat!("TODO(S", "5)")));
    assert!(!roadmap.contains(concat!("TODO(S", "6)")));
    let glossary = fs::read_to_string(workspace_root().join("docs/glossary.md")).expect("glossary");
    assert!(!glossary.contains(concat!("TODO(S", "5)")));
    assert!(!glossary.contains(concat!("TODO(S", "6)")));
    let tools_doc = fs::read_to_string(docs_dir.join("tools.md")).expect("tools doc");
    assert!(tools_doc.contains("agos-tools"));
    assert!(tools_doc.contains("agos-bot"));
}

#[test]
fn inv_repo_4_9_only_model_rig_may_use_rig_tokio_or_http_and_never_from_l0_l1() {
    // INV-REPO-4, INV-REPO-9, INV-REPO-10: agos-model-rig (L2) is the only
    // crate that may pull rig-core/tokio/HTTP; it may depend only on the L0
    // agos-model workspace crate (plus external rig/HTTP/tokio implementation
    // deps) and may be depended on only by the agos-server L2 composition root
    // and the test-only agos-memory-bench evaluation runner.
    let mut saw_model_rig = false;
    let mut model_rig_dependents = BTreeSet::new();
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
        let manifest = fs::read_to_string(path.join("Cargo.toml")).expect("manifest");
        if name == "agos-model-rig" {
            saw_model_rig = true;
            assert!(
                manifest.contains("version = \"=0.47.2\""),
                "agos-model-rig must pin rig-core 0.47.2"
            );
        }
        let parsed = parse_manifest_dependencies(&manifest);
        for (kind, names) in &parsed {
            if names.contains("agos-model-rig") && name != "agos-model-rig" {
                model_rig_dependents.insert(name.clone());
            }
            if name == "agos-model-rig" && kind == "dependencies" {
                let workspace_crates: Vec<String> = names
                    .iter()
                    .filter(|dep| dep.starts_with("agos-"))
                    .cloned()
                    .collect();
                assert_eq!(
                    workspace_crates,
                    vec!["agos-model".to_owned()],
                    "agos-model-rig may only depend on workspace crate agos-model"
                );
                assert_subset(
                    "agos-model-rig",
                    kind,
                    names,
                    &["agos-model", "futures", "http", "rig-core", "tokio"],
                );
                assert_no_forbidden(
                    "agos-model-rig",
                    kind,
                    names,
                    &[
                        "agos-domain",
                        "agos-kernel",
                        "agos-bot",
                        "agos-tools",
                        "agos-storage",
                        "agos-thread",
                        "agos-scheduler",
                        "agos-server",
                        "agos-protocol",
                        "agos-client",
                        "agos-cli",
                    ],
                );
                assert!(
                    names.contains("rig-core"),
                    "agos-model-rig must depend on rig-core"
                );
                continue;
            }
            if name == "agos-model-rig" {
                assert_no_forbidden(
                    "agos-model-rig",
                    kind,
                    names,
                    &[
                        "agos-domain",
                        "agos-kernel",
                        "agos-bot",
                        "agos-tools",
                        "agos-storage",
                        "agos-thread",
                        "agos-scheduler",
                        "agos-server",
                        "agos-protocol",
                        "agos-client",
                        "agos-cli",
                    ],
                );
                continue;
            }
            assert_no_forbidden(
                &name,
                kind,
                names,
                &[
                    "rig-core",
                    "tokio",
                    "reqwest",
                    "hyper",
                    "ureq",
                    "http",
                    "interprocess",
                ],
            );
        }
    }
    assert!(saw_model_rig, "agos-model-rig crate must exist");
    assert_eq!(
        model_rig_dependents,
        BTreeSet::from(["agos-memory-bench".to_owned(), "agos-server".to_owned()]),
        "only agos-server and the test-only agos-memory-bench runner may depend on agos-model-rig"
    );
    let model_rig_src = workspace_root().join("crates/agos-model-rig/src");
    let mut scanned = 0_usize;
    scanned += scan_rust_sources(&model_rig_src, &mut |path, source| {
        for forbidden in [
            "agos_thread",
            "agos_storage",
            "agos_kernel",
            "agos_bot",
            "agos_tools",
            "agos_server",
            "agos_protocol",
            "agos_client",
            "agos_cli",
            "rusqlite",
            "std::fs",
            "std::net",
            "std::process",
        ] {
            assert!(
                !source.contains(forbidden),
                "agos-model-rig source {} must not contain forbidden dependency token: {forbidden}",
                path.display()
            );
        }
    });
    assert!(
        scanned >= 4,
        "agos-model-rig guard must scan all source files (scanned {scanned})"
    );
    let src_dir = workspace_root().join("crates/agos-model/src");
    scan_rust_sources(&src_dir, &mut |path, source| {
        for forbidden in ["rig_core::", "tokio::", "reqwest::", "hyper::"] {
            assert!(
                !source.contains(forbidden),
                "agos-model source {} must stay provider-neutral: {forbidden}",
                path.display()
            );
        }
    });
}
#[test]
fn inv_repo_10_l0_l1_l2_layering_and_normal_dev_dependency_separation() {
    // INV-REPO-10 (and INV-REPO-7/9): L0 crates are pure capability libraries
    // with no L1/L2 dependencies and no OS thread spawn; L1 normal deps stay in
    // L0 (+bot for kernel); L2 extensions only depend on L0; the server L2
    // composition root constructs/injects tools hooks via the kernel builder.
    let l0 = [
        "agos-domain",
        "agos-model",
        "agos-scheduler",
        "agos-thread",
        "agos-storage",
    ];
    let l1 = ["agos-kernel", "agos-bot"];
    let l2 = [
        "agos-server",
        "agos-protocol",
        "agos-client",
        "agos-cli",
        "agos-tools",
        "agos-model-rig",
        "agos-testkit",
        "agos-memory-bench",
    ];
    let mut l12: Vec<&str> = l1.to_vec();
    l12.extend(l2.iter().copied());
    for crate_name in l0 {
        let manifest = read_manifest(crate_name);
        for (kind, names) in parse_manifest_dependencies(&manifest) {
            assert_no_forbidden(crate_name, &kind, &names, &l12);
        }
        let src_dir = workspace_root().join("crates").join(crate_name).join("src");
        scan_rust_sources(&src_dir, &mut |path, source| {
            for forbidden in ["std::thread", "thread::spawn"] {
                assert!(
                    !source.contains(forbidden),
                    "L0 crate source {} must not spawn process-level host threads: {forbidden}",
                    path.display()
                );
            }
        });
    }

    let kernel = read_manifest("agos-kernel");
    let kernel_deps = deps(&kernel, "dependencies");
    assert_subset(
        "agos-kernel",
        "dependencies",
        &kernel_deps,
        &[
            "agos-bot",
            "agos-domain",
            "agos-model",
            "agos-scheduler",
            "agos-storage",
            "agos-thread",
        ],
    );
    assert_eq!(
        deps(&kernel, "dev-dependencies"),
        BTreeSet::from(["agos-tools".to_owned(), "serde_json".to_owned()])
    );
    let bot = read_manifest("agos-bot");
    assert_subset(
        "agos-bot",
        "dependencies",
        &deps(&bot, "dependencies"),
        &["agos-domain", "agos-model", "agos-thread", "serde_json"],
    );
    for crate_name in l1 {
        let manifest = read_manifest(crate_name);
        for (kind, names) in parse_manifest_dependencies(&manifest) {
            let mut forbidden: Vec<&str> = l2.to_vec();
            if crate_name == "agos-kernel" && kind == "dev-dependencies" {
                forbidden.retain(|name| *name != "agos-tools");
            }
            assert_no_forbidden(crate_name, &kind, &names, &forbidden);
        }
    }

    let tools = read_manifest("agos-tools");
    for (kind, names) in parse_manifest_dependencies(&tools) {
        let mut forbidden = vec![
            "agos-kernel",
            "agos-bot",
            "agos-storage",
            "agos-server",
            "agos-protocol",
            "agos-client",
            "agos-cli",
            "agos-model-rig",
            "rig-core",
            "tokio",
        ];
        if kind != "dev-dependencies" {
            forbidden.push("agos-tools");
        }
        assert_no_forbidden("agos-tools", &kind, &names, &forbidden);
    }

    let server = read_manifest("agos-server");
    let server_deps = deps(&server, "dependencies");
    assert!(server_deps.contains("agos-kernel"));
    assert!(server_deps.contains("agos-tools"));
    assert!(server_deps.contains("agos-model-rig"));
    assert_no_forbidden(
        "agos-server",
        "dependencies",
        &server_deps,
        &["agos-client", "agos-cli"],
    );

    let kernel_src = fs::read_to_string(workspace_root().join("crates/agos-kernel/src/kernel.rs"))
        .expect("kernel source");
    for api in [
        "pub fn with_context_hook",
        "pub fn with_tool_hook",
        "pub fn with_lifecycle_hook",
        "pub fn with_extension_runtime",
        "pub fn with_ledger_source",
    ] {
        assert!(
            kernel_src.contains(api),
            "kernel public injection API missing: {api}"
        );
    }
    let server_src = fs::read_to_string(workspace_root().join("crates/agos-server/src/server.rs"))
        .expect("server source");
    for call in [
        "composition::tool_runtime",
        ".with_extension_runtime(",
        ".with_context_hook(",
        ".with_tool_hook(",
        ".with_lifecycle_hook(",
        ".with_ledger_source(",
    ] {
        assert!(
            server_src.contains(call),
            "server L2 composition root must inject tools hooks/runtime/ledger: {call}"
        );
    }
    let server_composition =
        fs::read_to_string(workspace_root().join("crates/agos-server/src/composition.rs"))
            .expect("server composition source");
    assert!(server_composition.contains("ToolRegistry::new()"));
    assert!(server_composition.contains("impl ToolIdempotencyGuard for StorageIdempotencyGuard"));
    assert!(server_composition.contains("impl HookLedgerSource for StorageHookLedgerSource"));
    assert!(server_composition.contains("RigModelDriver"));
    assert!(server_composition.contains("pub fn build_model_driver"));
    let server_source =
        fs::read_to_string(workspace_root().join("crates/agos-server/src/server.rs"))
            .expect("server source");
    assert!(server_source.contains("composition::mock_model_driver"));
    for forbidden in ["rig_core", "tokio::", "reqwest::"] {
        assert!(
            !server_source.contains(forbidden) && !server_composition.contains(forbidden),
            "server must only access rig via agos-model-rig, found {forbidden}"
        );
    }
}

#[test]
fn inv_repo_4_10_global_http_tokio_rig_guard_and_server_model_driver_injection() {
    // INV-REPO-4, INV-REPO-10: `http` is treated as a globally forbidden
    // dependency token like rig/tokio/reqwest; only L2 agos-model-rig may pull
    // them (external implementation deps only, workspace only agos-model), and
    // only agos-server composes/injects it into the kernel.
    let forbidden = [
        "rig-core",
        "tokio",
        "reqwest",
        "hyper",
        "ureq",
        "http",
        "interprocess",
    ];
    let mut model_rig_seen = false;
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
        let manifest = fs::read_to_string(path.join("Cargo.toml")).expect("manifest");
        if name == "agos-model-rig" {
            model_rig_seen = true;
            let parsed = parse_manifest_dependencies(&manifest);
            let normal = parsed.get("dependencies").cloned().unwrap_or_default();
            assert!(normal.contains("agos-model"));
            assert!(normal.contains("rig-core"));
            assert!(manifest.contains("=0.47.2"));
            let workspace_internal: Vec<String> = normal
                .iter()
                .filter(|dep| dep.starts_with("agos-"))
                .cloned()
                .collect();
            assert_eq!(workspace_internal, vec!["agos-model".to_owned()]);
            continue;
        }
        for (kind, names) in parse_manifest_dependencies(&manifest) {
            assert_no_forbidden(&name, &kind, &names, &forbidden);
        }
    }
    assert!(model_rig_seen, "agos-model-rig must exist");

    let xtask_manifest =
        fs::read_to_string(workspace_root().join("xtask/Cargo.toml")).expect("xtask manifest");
    for (kind, names) in parse_manifest_dependencies(&xtask_manifest) {
        assert_no_forbidden("xtask", &kind, &names, &forbidden);
    }

    let server = read_manifest("agos-server");
    let server_deps = deps(&server, "dependencies");
    assert!(server_deps.contains("agos-model-rig"));
    assert_no_forbidden("agos-server", "dependencies", &server_deps, &forbidden);
    let composition =
        fs::read_to_string(workspace_root().join("crates/agos-server/src/composition.rs"))
            .expect("composition source");
    assert!(composition.contains("ModelDriverConfig"));
    assert!(composition.contains("RigModelDriver::new"));
    assert!(composition.contains("MockDriver::new"));
    let server = fs::read_to_string(workspace_root().join("crates/agos-server/src/server.rs"))
        .expect("server source");
    assert!(server.contains("composition::mock_model_driver"));
    assert!(server.contains("with_model_driver"));
    let kernel = read_manifest("agos-kernel");
    let kernel_deps = deps(&kernel, "dependencies");
    assert!(!kernel_deps.contains("agos-model-rig"));
    assert_no_forbidden("agos-kernel", "dependencies", &kernel_deps, &forbidden);
}

#[test]
fn inv_repo_10_ci_toolchain_deny_and_m2_transition_residue_guards() {
    // INV-REPO-10, INV-MODEL-1: toolchain/CI/deny configuration stays
    // consistent with MSRV 1.97.1 and pinned 1.101.0 verification; M2
    // transition markers are gone; the production server source stays free of
    // test-support/fake tool runtime code.
    let root = workspace_root();
    let root_manifest = fs::read_to_string(root.join("Cargo.toml")).expect("root manifest");
    assert!(root_manifest.contains("rust-version = \"1.97.1\""));
    let toolchain =
        fs::read_to_string(root.join("rust-toolchain.toml")).expect("rust-toolchain.toml");
    assert!(toolchain.contains("channel = \"1.101.0\""));
    assert!(toolchain.contains("1.97.1"));
    let ci = fs::read_to_string(root.join(".github/workflows/ci.yml")).expect("CI workflow");
    assert!(ci.contains("dtolnay/rust-toolchain@1.101.0"));
    assert!(ci.contains("dtolnay/rust-toolchain@1.97.1"));
    assert!(ci.contains("cargo +1.97.1 check --workspace --locked"));
    assert!(ci.contains("cargo-deny"));
    let deny = fs::read_to_string(root.join("deny.toml")).expect("deny.toml");
    for license in [
        "Apache-2.0",
        "MIT",
        "Unicode-3.0",
        "BSD-2-Clause",
        "BSD-3-Clause",
        "ISC",
        "Zlib",
        "CDLA-Permissive-2.0",
    ] {
        assert!(deny.contains(license), "deny.toml missing {license}");
    }

    let transition_markers = [
        concat!("TODO(S", "3)"),
        concat!("TODO(S", "4)"),
        concat!("TODO(S", "5)"),
        concat!("TODO(S", "6)"),
        concat!("TODO(S", "7)"),
    ];
    for entry in fs::read_dir(root.join("crates")).expect("crates dir") {
        let crate_dir = entry.expect("crate entry").path();
        for sub in ["src", "tests"] {
            let dir = crate_dir.join(sub);
            if !dir.is_dir() {
                continue;
            }
            scan_rust_sources(&dir, &mut |path, source| {
                for marker in transition_markers {
                    assert!(
                        !source.contains(marker),
                        "{} still contains transition marker {marker}",
                        path.display()
                    );
                }
            });
        }
    }
    for rel in ["docs/README.md", "docs/glossary.md", "docs/roadmap.md"] {
        let text = fs::read_to_string(root.join(rel)).expect("doc");
        for marker in transition_markers {
            assert!(!text.contains(marker), "{rel} still contains {marker}");
        }
    }
    let docs_dir = root.join("docs/architecture");
    for entry in fs::read_dir(&docs_dir).expect("architecture docs") {
        let path = entry.expect("doc entry").path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("md") {
            continue;
        }
        let text = fs::read_to_string(&path).expect("architecture doc");
        for marker in transition_markers {
            assert!(
                !text.contains(marker),
                "{} still contains {marker}",
                path.display()
            );
        }
    }

    let server = read_manifest("agos-server");
    let server_dev_line = server
        .lines()
        .find(|line| {
            line.trim_start().starts_with("agos-tools")
                && line.contains("../agos-tools")
                && line.contains("features")
        })
        .expect("server dev-dependency on agos-tools/test-support for runtime injection");
    assert!(server_dev_line.contains("test-support"));
    let server_src = root.join("crates/agos-server/src");
    scan_rust_sources(&server_src, &mut |path, source| {
        for forbidden in [
            "agos_tools::fake",
            "test_runtime",
            "FakeToolController",
            "FAKE_SHELL",
            "FAKE_SUBAGENT",
        ] {
            assert!(
                !source.contains(forbidden),
                "server production source {} must not contain test-support/fake token: {forbidden}",
                path.display()
            );
        }
    });
}

#[test]
fn inv_repo_9_10_memory_bench_is_test_only_l2_runner() {
    // INV-REPO-5, INV-REPO-9, INV-REPO-10: agos-memory-bench is a
    // publish=false L2/test-only benchmark crate outside the product
    // build/run path. It is intentionally exempt from product-crate dependency
    // whitelists (repository.md / models.md), but no product crate may depend
    // on it and its agos-tools dependency stays on the normal non-fake runtime.
    let manifest = read_manifest("agos-memory-bench");
    assert!(manifest.contains("name = \"agos-memory-bench\""));
    assert!(
        manifest.contains("publish.workspace = true"),
        "agos-memory-bench must inherit publish=false from the workspace"
    );
    let normal_deps = deps(&manifest, "dependencies");
    assert!(normal_deps.contains("agos-kernel"));
    assert!(normal_deps.contains("agos-model-rig"));
    assert!(normal_deps.contains("agos-tools"));
    assert!(
        deps(&manifest, "dev-dependencies").is_empty(),
        "agos-memory-bench must not add dev dependencies"
    );
    assert!(
        deps(&manifest, "build-dependencies").is_empty(),
        "agos-memory-bench must not add build dependencies"
    );
    let tools_line = manifest
        .lines()
        .find(|line| line.trim_start().starts_with("agos-tools") && line.contains("../agos-tools"))
        .expect("agos-memory-bench normal dependency on agos-tools");
    assert!(
        !tools_line.contains("test-support") && !tools_line.contains("features"),
        "agos-memory-bench uses normal agos-tools runtime and must not enable test-support/fake"
    );
    assert!(
        !manifest.contains("[features]"),
        "agos-memory-bench must not expose features such as test-support"
    );
    for entry in fs::read_dir(workspace_root().join("crates")).expect("crates dir") {
        let path = entry.expect("crate entry").path();
        let Some(name) = path
            .file_name()
            .map(|value| value.to_string_lossy().into_owned())
        else {
            continue;
        };
        if name == "agos-memory-bench" || !path.join("Cargo.toml").is_file() {
            continue;
        }
        let other = fs::read_to_string(path.join("Cargo.toml")).expect("manifest");
        for (kind, names) in parse_manifest_dependencies(&other) {
            assert!(
                !names.contains("agos-memory-bench"),
                "{name} [{kind}] must not depend on test-only agos-memory-bench"
            );
        }
    }
    let lib = fs::read_to_string(workspace_root().join("crates/agos-memory-bench/src/lib.rs"))
        .expect("bench lib source");
    assert!(lib.contains("Spec: docs/architecture/repository.md"));
    assert!(lib.contains("#![forbid(unsafe_code)]"));
    let memory =
        fs::read_to_string(workspace_root().join("crates/agos-memory-bench/src/memory.rs"))
            .expect("bench memory source");
    assert!(memory.contains("real memory not available (M3 not implemented)"));
    assert!(memory.contains("KernelConfig::with_context_hook"));
}

#[test]
fn inv_repo_9_10_product_crates_do_not_reference_memory_bench_eval_data() {
    // INV-REPO-9, INV-REPO-10: product crates (everything except the test-only
    // agos-memory-bench runner) must not reference bench/memory evaluation
    // data, oracle/scoring fields, or case ID prefixes; agos-memory-bench stays
    // outside product dependencies and publish=false is guarded above.
    let root = workspace_root();
    let manifest_guard = root.join("crates/agos-domain/tests/manifest.rs");
    let forbidden = [
        "bench/memory",
        "oracle_memory",
        "OracleMemory",
        "NaiveMemory",
        "manual_rubric",
        "must_include",
        "must_exclude",
        "RULES-",
        "HOWTO-",
        "FACTS-",
        "SYSTEM-",
    ];
    let mut scanned = 0_usize;
    for entry in fs::read_dir(root.join("crates")).expect("crates dir") {
        let crate_dir = entry.expect("crate entry").path();
        let Some(name) = crate_dir
            .file_name()
            .map(|value| value.to_string_lossy().into_owned())
        else {
            continue;
        };
        if !crate_dir.join("Cargo.toml").is_file() || name == "agos-memory-bench" {
            continue;
        }
        let manifest = fs::read_to_string(crate_dir.join("Cargo.toml")).expect("manifest");
        for (kind, names) in parse_manifest_dependencies(&manifest) {
            assert!(
                !names.contains("agos-memory-bench"),
                "{name} [{kind}] must not depend on test-only agos-memory-bench"
            );
        }
        for sub in ["src", "tests"] {
            let dir = crate_dir.join(sub);
            if !dir.is_dir() {
                continue;
            }
            scanned += scan_rust_sources(&dir, &mut |path, source| {
                if path == manifest_guard {
                    return;
                }
                for token in forbidden {
                    assert!(
                        !source.contains(token),
                        "product source {} must not reference benchmark/eval data token: {token}",
                        path.display()
                    );
                }
            });
        }
    }
    assert!(
        scanned >= 15,
        "product source anti-cheat guard must scan product crates (scanned {scanned})"
    );
    let bench_manifest = read_manifest("agos-memory-bench");
    assert!(
        bench_manifest.contains("publish.workspace = true"),
        "agos-memory-bench must keep publish=false inheritance"
    );
}
