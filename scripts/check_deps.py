#!/usr/bin/env python3
"""Check Agos crate dependency boundaries and source hygiene.

Usage:
    python3 scripts/check_deps.py
    python3 scripts/check_deps.py --self-test

No third-party dependencies.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Declarative dependency matrix from docs/architecture/repository.md.
L0 = {"agos-domain", "agos-model", "agos-scheduler", "agos-thread", "agos-storage", "agos-runtime-host"}
L1 = {"agos-kernel", "agos-bot", "agos-plugin"}
L2 = {"agos-protocol", "agos-tools", "agos-model-rig", "agos-server", "agos-cli", "agos-testkit", "agos-memory-bench"}
LAYERS = {n: "L0" for n in L0} | {n: "L1" for n in L1} | {n: "L2" for n in L2}

NORMAL_ALLOWED = {
    "agos-domain": {"serde"},
    "agos-model": {"agos-domain", "serde", "serde_json"},
    "agos-scheduler": {"agos-domain"},
    "agos-thread": {"agos-domain", "agos-model"},
    "agos-storage": {"agos-domain", "rusqlite"},
    "agos-runtime-host": {"agos-domain", "agos-scheduler"},
    "agos-kernel": {"agos-domain", "agos-model", "agos-scheduler", "agos-thread", "agos-storage", "agos-runtime-host", "agos-bot", "agos-plugin"},
    "agos-plugin": {"agos-domain", "agos-thread", "agos-model"},
    "agos-bot": {"agos-domain", "agos-thread", "agos-model", "serde_json", "agos-plugin"},
    "agos-protocol": {"serde", "serde_json", "agos-domain"},
    "agos-tools": {"agos-domain", "agos-thread", "agos-model", "serde_json", "agos-plugin"},
    # agos-model-rig is the only crate allowed rig-core/tokio/reqwest/futures; normal deps only.
    "agos-model-rig": {"agos-model", "rig-core", "tokio", "reqwest", "futures", "serde_json"},
    "agos-server": {"agos-kernel", "agos-bot", "agos-plugin", "agos-protocol", "agos-tools", "agos-model-rig", "agos-storage", "agos-domain", "agos-model", "agos-thread", "agos-scheduler", "agos-runtime-host", "serde", "serde_json", "toml"},
    "agos-cli": {"agos-protocol", "agos-domain", "agos-server", "agos-kernel", "serde", "serde_json"},
    "agos-testkit": {"agos-protocol", "serde_json"},
    "agos-memory-bench": {"agos-kernel", "agos-model", "agos-model-rig", "agos-tools", "agos-storage", "agos-thread", "agos-domain", "agos-bot", "agos-plugin", "agos-runtime-host", "serde", "serde_json"},
    "xtask": set(),
}
ALLOWED_DEV = {name: {"agos-testkit"} for name in NORMAL_ALLOWED}
ALLOWED_DEV["agos-domain"].add("serde_json")  # wire-shape tests in crates/agos-domain/tests
ALLOWED_DEV["agos-kernel"].add("agos-tools")  # kernel integration tests inject L2 test-support tools via ports
ALLOWED_DEV["agos-server"].add("agos-tools")  # server e2e tests enable test-support fakes
ALLOWED_DEV["agos-server"].add("agos-cli")  # server e2e tests use the client library
ALLOWED_DEV["agos-memory-bench"].add("agos-tools")  # cache_prefix tests use ToolsPluginFactory via PluginRegistry
ALLOWED_BUILD = {name: set() for name in NORMAL_ALLOWED}

# Allowlist entries: path glob -> (terms, reason). "*" matches any term.
ALLOWLIST = {
    "scripts/check_deps.py": ({"*"}, "checker defines forbidden-term patterns itself"),
    "bench/**": (
        {r"\bcursor\b", r"\breplay\b"},
        "frozen benchmark case wording retains generic cursor/replay words; old mechanism terms remain forbidden",
    ),
    "crates/agos-kernel/tests/**": (
        {"agos-kernel", r"\bcursor\b"},
        "kernel integration tests inject L2 test-support tools via ports; tidy tests assert the current tidy run cursor field",
    ),
    "crates/agos-plugin/tests/**": (
        {"agos-plugin"},
        "plugin integration tests may name sample plugin ids with domain terms",
    ),
    "crates/agos-bot/src/memory/state.rs": (
        {r"\bcursor\b"},
        "current tidy run state schema names its last committed unit cursor",
    ),
    "crates/agos-bot/src/memory/tidy*.rs": (
        {r"\bcursor\b"},
        "tidy unit traversal and runtime implement the current tidy run cursor field",
    ),
    "crates/agos-bot/src/memory/tests/**": (
        {r"\bcursor\b"},
        "memory tests cover the current tidy run cursor field",
    ),
    "docs/architecture/memory-*.md": (
        {r"\bcursor\b"},
        "memory architecture docs specify the current tidy run cursor field",
    ),
    "docs/roadmap.md": (
        {
            r"\bTailBlock\b",
            r"\bTailBlockKind\b",
            r"\btail_blocks\b",
            r"\bContextBlock\b",
            "尾部 overlay",
            "thread.cursor_updated",
            "thread_cursors",
            "initial_cursors",
            "context_bound_to_root",
            "metadata.idempotency_key",
            "thread_hook_state",
            r"thread\.hook_state_updated",
            "HookStateEntry",
            "HookStateSnapshot",
            "HookStateScope",
            "state_updates",
            "hook_state",
            "drop_keys",
            "ForkStateMode",
            "initial_hook_state",
            "context_root",
            "publish_extension_event",
            r"memory\.context_state",
            r"memory\.last_context",
        },
        "S9 migration cleanup list names the explicit old concepts; no wildcard allowlist and no product source uses them",
    ),
}
MAX_FILE_LINES = 2000
# Path glob -> reason. Empty by default: no file may exceed the hard line limit.
LINE_LIMIT_ALLOWLIST: dict[str, str] = {}
SOURCE_RULES = {
    "agos-thread": (re.compile(r"(?i)(?:memory|remember|recall|tidy|fake_[a-z_]+)"), "agos-thread must not contain memory terms or concrete tool names"),
    "agos-scheduler": (re.compile(r"std::(?:fs|net|thread|process)\b|\bsleep\b|\bTcpStream\b|\bUdpSocket\b|\btokio\b|\brusqlite\b|Instant::now|SystemTime::now"), "agos-scheduler must stay pure (no IO/sleep/threads)"),
    "agos-kernel": (re.compile(r"\b(?:agos_tools|agos_model_rig|agos_protocol)\b|\bimport\s+protocol\b|\b(?:memory|remember|recall|tidy)\b", re.I), "agos-kernel must not import L2/protocol or use memory terms"),
    "agos-plugin": (re.compile(r"\b(?:memory|remember|recall|tidy|agos_tools|agos_bot|agos_kernel)\b", re.I), "agos-plugin must not contain memory/tool or upper-layer terms"),
}
ANTI_CHEAT = re.compile(
    r"bench/memory|oracle_memory|\b(?:RULES|HOWTO|FACTS|SYSTEM)-(?:(?:W|R)-(?:SHOULD|SHOULD-NOT)-)?\d+\b"
    r"|\b(?:manual_rubric|must_include|must_include_any|must_exclude|threshold_basis)\b"
)
OBSOLETE_TERMS = [
    "thread_seq", "after_seq", "replay_complete", "epoch", "promoted_seq", "copied_from", "copied.event_count",
    "ThreadForkedCopiedPayload", "ForkIdMap", "fork_state", "referenced_jobs_from_events", "pre_retrieval",
    "background_threads", "owned_threads",
    "prepare-commit", "failure_reload", "SchedulerApi", "with_memory_config", "maintainer Thread", r"\bcursor\b", r"\breplay\b",
    "memory_search_journal",
    r"\bTailBlock\b", r"\bTailBlockKind\b", r"\btail_blocks\b", r"\bcompose_tail_blocks\b",
    r"\brender_tail_block\b", r"\bappend_tail_blocks\b", r"\brender_memory_tail_block\b",
    r"\bContextBlock\b", "尾部 overlay",
    "thread.cursor_updated", "thread_cursors", "ThreadCursorUpdatedPayload",
    "ThreadCursorUpdated", "cursor_updates", "initial_cursors",
    "history_has_idempotency_key", "context_bound_to_root", "metadata.idempotency_key",
    "thread_hook_state", r"thread\.hook_state_updated", "HookStateEntry",
    "HookStateSnapshot", "HookStateScope", "state_updates", "hook_state",
    "drop_keys", "ForkStateMode", "initial_hook_state", "initial_cursors",
    "context_root", "publish_extension_event", r"memory\.context_state",
    r"memory\.last_context",
]

def _text_files(base: Path, suffixes: set[str] | None = None) -> list[Path]:
    if not base.exists():
        return []
    return [p for p in sorted(base.rglob("*")) if p.is_file() and "target" not in p.parts and (suffixes is None or p.suffix in suffixes)]

def _is_allowed(relpath: str, term: str, allowlist: dict) -> bool:
    return any(fnmatch.fnmatch(relpath, pat) and ("*" in terms or term in terms) for pat, (terms, _) in allowlist.items())

def check_source_text(crate: str, relpath: str, text: str, allowlist: dict = ALLOWLIST) -> list[str]:
    errors: list[str] = []
    if crate in SOURCE_RULES:
        pattern, message = SOURCE_RULES[crate]
        match = pattern.search(text)
        if match and not _is_allowed(relpath, crate, allowlist):
            errors.append(f"{relpath}: {message} (matched {match.group(0)!r})")
    if crate == "agos-bot" and re.search(r"\bstd::fs\b|\bfs::", text):
        if not relpath.endswith("src/memory/fs.rs") and not _is_allowed(relpath, "std::fs", allowlist):
            errors.append(f"{relpath}: only agos-bot memory/fs.rs may use std::fs")
    if crate == "agos-plugin" and re.search(r"\bstd::fs\b|\bfs::", text):
        if not relpath.endswith("src/atomic.rs") and not _is_allowed(relpath, "std::fs", allowlist):
            errors.append(f"{relpath}: only agos-plugin src/atomic.rs may use std::fs")
    if crate != "agos-memory-bench":
        match = ANTI_CHEAT.search(text)
        if match and not _is_allowed(relpath, "anti-cheat", allowlist):
            errors.append(f"{relpath}: anti-cheat pattern forbidden in product source/assets: {match.group(0)!r}")
    return errors

def check_obsolete_text(relpath: str, text: str, allowlist: dict = ALLOWLIST) -> list[str]:
    errors: list[str] = []
    for term in OBSOLETE_TERMS:
        match = re.search(term, text)
        if match and not _is_allowed(relpath, term, allowlist):
            errors.append(f"{relpath}: obsolete concept term {match.group(0)!r} must not remain")
    return errors

def check_file_line_limit(
    relpath: str,
    line_count: int,
    allowlist: dict[str, str] = LINE_LIMIT_ALLOWLIST,
) -> list[str]:
    if line_count <= MAX_FILE_LINES:
        return []
    if any(fnmatch.fnmatch(relpath, pattern) for pattern in allowlist):
        return []
    return [f"{relpath}: {line_count} lines exceeds hard limit {MAX_FILE_LINES}"]

def check_line_limits(base: Path, suffixes: set[str], rel_root: Path = ROOT) -> list[str]:
    errors: list[str] = []
    for path in _text_files(base, suffixes):
        rel = str(path.relative_to(rel_root))
        text = path.read_text(encoding="utf-8", errors="ignore")
        errors.extend(check_file_line_limit(rel, len(text.splitlines())))
    return errors

def check_dependency_graph(records: dict[str, dict]) -> list[str]:
    errors: list[str] = []
    if set(records) != set(NORMAL_ALLOWED):
        unknown, missing = sorted(set(records) - set(NORMAL_ALLOWED)), sorted(set(NORMAL_ALLOWED) - set(records))
        if unknown:
            errors.append(f"unknown workspace package(s): {', '.join(unknown)}")
        if missing:
            errors.append(f"missing workspace package(s): {', '.join(missing)}")
        return errors
    for name, record in sorted(records.items()):
        normal, dev, build = set(record["normal"]), set(record["dev"]), set(record["build"])
        for kind, deps, allowed in (("normal", normal, NORMAL_ALLOWED[name]), ("dev", dev, ALLOWED_DEV[name]), ("build", build, ALLOWED_BUILD[name])):
            extra = sorted(deps - allowed)
            if extra:
                errors.append(f"{name}: forbidden {kind} dependencies: {', '.join(extra)}")
        for dep in sorted(normal):
            if LAYERS[name] in {"L0", "L1"} and LAYERS.get(dep) == "L2":
                errors.append(f"{name}: {LAYERS[name]} crate must not depend on L2 crate {dep}")
            if name == "agos-thread" and dep in {"agos-scheduler", "agos-storage", "agos-bot"}:
                errors.append(f"{name}: forbidden edge to {dep}")
            if name == "agos-kernel" and dep in {"agos-tools", "agos-model-rig", "agos-protocol", "agos-cli", "agos-server"}:
                errors.append(f"{name}: forbidden edge to {dep}")
            if (name, dep) in {("agos-storage", "agos-thread"), ("agos-thread", "agos-storage")}:
                errors.append(f"{name}: storage and thread must have zero dependency either way")
            if dep == "agos-model-rig" and name not in {"agos-server", "agos-memory-bench"}:
                errors.append(f"{name}: only server (product) and memory-bench (test) may depend on agos-model-rig")
            if dep == "agos-memory-bench":
                errors.append(f"{name}: no crate may depend on test-only agos-memory-bench")
            if dep == "agos-testkit":
                errors.append(f"{name}: agos-testkit may only appear in dev-dependencies")
        for dep in sorted(dev | build):
            if dep == "agos-memory-bench":
                errors.append(f"{name}: no crate may depend on test-only agos-memory-bench")
            if dep == "agos-model-rig" and name not in {"agos-server", "agos-memory-bench"}:
                errors.append(f"{name}: only server (product) and memory-bench (test) may depend on agos-model-rig")
        if "agos-testkit" in build:
            errors.append(f"{name}: agos-testkit may only appear in dev-dependencies")
        if name == "agos-memory-bench" and record.get("publish", True):
            errors.append("agos-memory-bench: publish must be false")
    return errors

def load_metadata() -> dict[str, dict]:
    out = subprocess.run(["cargo", "metadata", "--no-deps", "--format-version", "1"], cwd=ROOT, check=True, capture_output=True, text=True).stdout
    records: dict[str, dict] = {}
    for pkg in json.loads(out)["packages"]:
        record = {"normal": set(), "dev": set(), "build": set(), "publish": True}
        for dep in pkg.get("dependencies", []):
            kind = dep.get("kind") or "normal"
            if kind in record:
                record[kind].add(dep["name"])
        publish = pkg.get("publish")
        record["publish"] = not (publish == [] or publish is False)
        records[pkg["name"]] = record
    return records

def check_crate_source_dirs(crate_dir: Path, rel_root: Path = ROOT) -> list[str]:
    """Scan a crate's src/ and tests/ with the same source and obsolete rules."""
    errors: list[str] = []
    for subdir in ("src", "tests"):
        for path in _text_files(crate_dir / subdir):
            rel = str(path.relative_to(rel_root))
            text = path.read_text(encoding="utf-8", errors="ignore")
            errors.extend(check_source_text(crate_dir.name, rel, text))
            errors.extend(check_obsolete_text(rel, text))
    return errors


def check_repo() -> list[str]:
    errors = check_dependency_graph(load_metadata())
    crates_dir = ROOT / "crates"
    for crate_dir in sorted(crates_dir.iterdir()) if crates_dir.exists() else []:
        if not crate_dir.is_dir():
            continue
        errors.extend(check_crate_source_dirs(crate_dir))
    errors.extend(check_line_limits(ROOT / "crates", {".rs"}))
    errors.extend(check_line_limits(ROOT / "xtask", {".rs"}))
    errors.extend(check_line_limits(ROOT / "scripts", {".py"}))
    scan_files: list[Path] = []
    for item in ("docs", "crates", "xtask", "examples", ".github", "bench"):
        scan_files.extend(_text_files(ROOT / item))
    for item in ("README.md", "AGENTS.md"):
        path = ROOT / item
        if path.exists():
            scan_files.append(path)
    for path in scan_files:
        rel = str(path.relative_to(ROOT))
        if rel.startswith("crates/") and ("/src/" in rel or "/tests/" in rel):
            continue  # already scanned with crate source rules above
        errors.extend(check_obsolete_text(rel, path.read_text(encoding="utf-8", errors="ignore")))
    return errors

def self_test() -> int:
    failures: list[str] = []

    def base_records() -> dict[str, dict]:
        return {name: {"normal": set(), "dev": set(), "build": set(), "publish": name != "agos-memory-bench"} for name in NORMAL_ALLOWED}

    def expect_error(label: str, errors: list[str]) -> None:
        if not errors:
            failures.append(f"self-test: expected error for {label}")

    if check_dependency_graph(base_records()):
        failures.append("self-test: baseline dependency graph must be valid")
    for label, name, kind, dep in [
        ("thread-scheduler", "agos-thread", "normal", "agos-scheduler"),
        ("kernel-tools", "agos-kernel", "normal", "agos-tools"),
        ("server-cli", "agos-server", "normal", "agos-cli"),
        ("domain-testkit-normal", "agos-domain", "normal", "agos-testkit"),
        ("protocol-model-rig", "agos-protocol", "normal", "agos-model-rig"),
        ("product-bench", "agos-tools", "normal", "agos-memory-bench"),
        ("domain-build-serde", "agos-domain", "build", "serde"),
        ("testkit-kernel-normal", "agos-testkit", "normal", "agos-kernel"),
        ("tools-model-rig-normal", "agos-tools", "normal", "agos-model-rig"),
        ("cli-model-rig-dev", "agos-cli", "dev", "agos-model-rig"),
        ("model-rig-dev-rig-core", "agos-model-rig", "dev", "rig-core"),
        ("model-rig-build-tokio", "agos-model-rig", "build", "tokio"),
        ("model-normal-tokio", "agos-model", "normal", "tokio"),
        ("model-normal-futures", "agos-model", "normal", "futures"),
        ("thread-normal-reqwest", "agos-thread", "normal", "reqwest"),
        ("plugin-kernel", "agos-plugin", "normal", "agos-kernel"),
        ("plugin-memory-term-dep", "agos-plugin", "normal", "agos-storage"),
    ]:
        records = base_records()
        records[name][kind].add(dep)
        expect_error(f"dependency {label}", check_dependency_graph(records))
    records = base_records()
    records["agos-memory-bench"]["publish"] = True
    expect_error("memory-bench publish", check_dependency_graph(records))
    records = base_records()
    records["agos-cli"]["dev"].add("agos-testkit")
    if check_dependency_graph(records):
        failures.append("self-test: dev-only agos-testkit must be allowed")
    records = base_records()
    records["agos-domain"]["dev"].add("serde_json")
    if check_dependency_graph(records):
        failures.append("self-test: agos-domain test-only serde_json dev-dependency must be allowed")
    records = base_records()
    records["agos-kernel"]["dev"].add("agos-tools")
    if check_dependency_graph(records):
        failures.append("self-test: agos-kernel test-only agos-tools dev-dependency must be allowed")
    records = base_records()
    records["agos-model-rig"]["normal"].update(
        {"agos-model", "rig-core", "tokio", "reqwest", "futures", "serde_json"}
    )
    if check_dependency_graph(records):
        failures.append(
            "self-test: agos-model-rig normal external dependency whitelist must be allowed"
        )
    records = base_records()
    records["agos-server"]["normal"].add("agos-model-rig")
    records["agos-memory-bench"]["normal"].add("agos-model-rig")
    if check_dependency_graph(records):
        failures.append(
            "self-test: server and memory-bench model-rig dependencies must be allowed"
        )
    for label, crate, rel, text in [
        ("thread-memory", "agos-thread", "crates/agos-thread/src/lib.rs", "fn f() { /* memory_read */ }"),
        ("thread-camel-memory", "agos-thread", "crates/agos-thread/src/lib.rs", "fn f() { let _ = MemoryContext; }"),
        ("thread-memory-ident", "agos-thread", "crates/agos-thread/src/lib.rs", "fn f() { let _ = latest_memory_body; }"),
        ("scheduler-sleep", "agos-scheduler", "crates/agos-scheduler/src/lib.rs", "fn f() { sleep(1); }"),
        ("kernel-tools-import", "agos-kernel", "crates/agos-kernel/src/lib.rs", "use agos_tools::Tool;"),
        ("kernel-memory-term", "agos-kernel", "crates/agos-kernel/src/lib.rs", "fn f() { let _ = memory; }"),
        ("plugin-memory-term", "agos-plugin", "crates/agos-plugin/src/lib.rs", "fn f() { let _ = memory; }"),
        ("plugin-std-fs", "agos-plugin", "crates/agos-plugin/src/lib.rs", "use std::fs::File;"),
        ("bot-std-fs", "agos-bot", "crates/agos-bot/src/store.rs", "use std::fs::File;"),
        ("anti-cheat", "agos-tools", "crates/agos-tools/src/lib.rs", "const P: &str = \"bench/memory\";"),
    ]:
        expect_error(f"source {label}", check_source_text(crate, rel, text))
    if check_source_text("agos-bot", "crates/agos-bot/src/memory/fs.rs", "use std::fs::File;"):
        failures.append("self-test: memory/fs.rs must be allowed to use std::fs")
    if check_source_text("agos-plugin", "crates/agos-plugin/src/atomic.rs", "use std::fs::File;"):
        failures.append("self-test: plugin atomic.rs must be allowed to use std::fs")
    if check_source_text("agos-thread", "crates/agos-thread/src/lib.rs", "pub fn schedule() {}"):
        failures.append("self-test: clean thread source must pass")
    expect_error("obsolete term", check_obsolete_text("docs/x.md", "contains thread_seq field", {}))
    expect_error("obsolete tail block", check_obsolete_text("docs/x.md", "uses TailBlock overlay", {}))
    expect_error(
        "bench obsolete tail block",
        check_obsolete_text("bench/memory/README.md", "uses TailBlock overlay", ALLOWLIST),
    )
    if check_obsolete_text(
        "bench/memory/README.md", "canonical special block stays positive", ALLOWLIST
    ):
        failures.append("self-test: bench positive special block wording must pass")
    if check_obsolete_text("bench/memory/cases/x.json", "cursor replay wording", ALLOWLIST):
        failures.append("self-test: frozen bench cursor/replay case wording must be allowed")
    expect_error(
        "obsolete hook state term",
        check_obsolete_text("crates/x/src/lib.rs", "HookStateSnapshot state_updates", {}),
    )
    expect_error(
        "obsolete hook state event",
        check_obsolete_text("docs/x.md", "thread.hook_state_updated", {}),
    )
    expect_error(
        "obsolete thread hook table",
        check_obsolete_text("crates/x/src/lib.rs", "thread_hook_state", {}),
    )
    expect_error(
        "obsolete thread cursor event",
        check_obsolete_text("docs/x.md", "uses thread.cursor_updated", {}),
    )
    expect_error(
        "obsolete thread cursor table",
        check_obsolete_text("crates/x/src/lib.rs", "thread_cursors", {}),
    )
    if check_file_line_limit("crates/x/src/ok.rs", MAX_FILE_LINES):
        failures.append("self-test: line limit boundary must pass")
    expect_error("line limit negative", check_file_line_limit("crates/x/src/bad.rs", MAX_FILE_LINES + 1))
    if check_file_line_limit("crates/x/src/ok.rs", MAX_FILE_LINES + 1, {"crates/x/src/ok.rs": "documented temporary exception"}):
        failures.append("self-test: allowlisted line-limit file must pass")
    if check_obsolete_text("docs/x.md", "uses epoch", {"docs/x.md": ({"epoch"}, "documented exception")}):
        failures.append("self-test: allowlisted term must pass")
    with tempfile.TemporaryDirectory() as tmp:
        rel_root = Path(tmp)
        crate_dir = rel_root / "crates" / "agos-thread"
        tests_dir = crate_dir / "tests"
        tests_dir.mkdir(parents=True)
        bad_test = tests_dir / "forbidden.rs"
        bad_test.write_text("fn f() { let _ = \"memory_read\"; }\n", encoding="utf-8")
        expect_error("tests source scan memory term", check_crate_source_dirs(crate_dir, rel_root))
        bad_test.write_text("fn f() { let _ = \"bench/memory\"; }\n", encoding="utf-8")
        expect_error("tests source scan anti-cheat", check_crate_source_dirs(crate_dir, rel_root))
        bad_test.write_text("fn f() {}\n", encoding="utf-8")
        if check_crate_source_dirs(crate_dir, rel_root):
            failures.append("self-test: clean tests source must pass")
        boundary_file = tests_dir / "boundary.rs"
        boundary_file.write_text("\n".join("// line" for _ in range(MAX_FILE_LINES)) + "\n", encoding="utf-8")
        if check_line_limits(rel_root / "crates", {".rs"}, rel_root):
            failures.append("self-test: file at line limit boundary must pass")
        over_file = tests_dir / "over.rs"
        over_file.write_text("\n".join("// line" for _ in range(MAX_FILE_LINES + 1)) + "\n", encoding="utf-8")
        expect_error("line limit over rs", check_line_limits(rel_root / "crates", {".rs"}, rel_root))
        scripts_dir = rel_root / "scripts"
        scripts_dir.mkdir(parents=True)
        over_py = scripts_dir / "over.py"
        over_py.write_text("\n".join("# line" for _ in range(MAX_FILE_LINES + 1)) + "\n", encoding="utf-8")
        expect_error("line limit over py", check_line_limits(scripts_dir, {".py"}, rel_root))
        over_py.unlink()
        if check_line_limits(scripts_dir, {".py"}, rel_root):
            failures.append("self-test: clean scripts line limit must pass")
    for failure in failures:
        print(f"FAIL {failure}")
    if failures:
        return 1
    print("check_deps self-test passed")
    return 0

def main() -> int:
    parser = argparse.ArgumentParser(description="Validate Agos dependency boundaries and source hygiene.")
    parser.add_argument("--self-test", action="store_true", help="run negative fixture self-tests")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    errors = check_repo()
    for error in errors:
        print(f"error: {error}")
    if errors:
        print(f"FAILED: {len(errors)} error(s)")
        return 1
    print("deps check passed")
    return 0

if __name__ == "__main__":
    sys.exit(main())
