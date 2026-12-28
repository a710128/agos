#!/usr/bin/env python3
"""Validate Agos design documentation consistency.

Checks:
- all relative Markdown links resolve
- docs/README.md architecture map matches docs/architecture/*.md
- architecture docs have status line and required sections
- INV-* and Q-* definitions are unique and references resolve
- ADR index matches ADR files and supersede links are consistent
- architecture docs stay within the length budget
- if Rust code exists, every cited INV exists; uncited INV definitions are warnings by
  default and errors with --strict

No third-party dependencies.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
ARCH = DOCS / "architecture"
DECISIONS = DOCS / "decisions"
TEMPLATES = DOCS / "templates"

errors: list[str] = []
warnings: list[str] = []


def add_error(msg: str) -> None:
    errors.append(msg)


def rel(path: Path) -> str:
    return str(path.relative_to(ROOT))


def markdown_files() -> list[Path]:
    files = list(DOCS.rglob("*.md"))
    agents = ROOT / "AGENTS.md"
    if agents.exists():
        files.append(agents)
    return files


def check_links() -> None:
    link_re = re.compile(r"\]\(([^)]+)\)")
    for path in markdown_files():
        text = path.read_text(encoding="utf-8")
        for match in link_re.finditer(text):
            target = match.group(1).strip().split("#", 1)[0].strip()
            if not target or re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*:", target):
                continue
            if target.startswith("/"):
                resolved = (ROOT / target.lstrip("/")).resolve()
            else:
                resolved = (path.parent / target).resolve()
            if not resolved.exists():
                add_error(f"{rel(path)}: broken link -> {match.group(1)}")


def check_map() -> None:
    readme = DOCS / "README.md"
    text = readme.read_text(encoding="utf-8")
    listed = {
        name for name in re.findall(r"`architecture/([^`]+\.md)`", text)
        if "*" not in name
    }
    actual = {p.name for p in ARCH.glob("*.md")}
    for missing in sorted(actual - listed):
        add_error(f"docs/README.md: architecture doc not in map: architecture/{missing}")
    for missing in sorted(listed - actual):
        add_error(f"docs/README.md: map lists missing file: architecture/{missing}")


def check_architecture_docs() -> None:
    for path in sorted(ARCH.glob("*.md")):
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()
        if not re.search(r"^状态：(accepted|draft)", text, re.MULTILINE):
            add_error(f"{rel(path)}: missing status line (状态：accepted/draft)")
        for heading in ("## 范围", "## 约束", "## 待定问题"):
            if heading not in text:
                add_error(f"{rel(path)}: missing required section '{heading}'")
        if len(lines) > 250:
            add_error(f"{rel(path)}: {len(lines)} lines exceeds hard limit 250; split the doc")
        elif len(lines) > 200:
            warnings.append(f"{rel(path)}: {len(lines)} lines exceeds target 200; consider splitting")


def check_ids(strict: bool = False) -> None:
    inv_def_re = re.compile(r"\*\*(INV-[A-Z]+-\d+)\*\*")
    q_def_re = re.compile(r"\*\*(Q-[A-Z]+-\d+)\*\*")
    id_re = re.compile(r"\b(?:INV|Q)-[A-Z]+-\d+\b")

    inv_defs: dict[str, str] = {}
    q_defs: dict[str, str] = {}
    files = [p for p in markdown_files() if TEMPLATES not in p.parents]
    texts: dict[Path, str] = {}
    for path in files:
        text = path.read_text(encoding="utf-8")
        texts[path] = text
        for inv in inv_def_re.findall(text):
            if inv in inv_defs:
                add_error(f"duplicate definition {inv}: {inv_defs[inv]} and {rel(path)}")
            inv_defs[inv] = rel(path)
        for q in q_def_re.findall(text):
            if q in q_defs:
                add_error(f"duplicate definition {q}: {q_defs[q]} and {rel(path)}")
            q_defs[q] = rel(path)
    for path, text in texts.items():
        for ref in id_re.findall(text):
            if ref.startswith("INV-") and ref not in inv_defs:
                add_error(f"{rel(path)}: reference to undefined {ref}")
            if ref.startswith("Q-") and ref not in q_defs:
                add_error(f"{rel(path)}: reference to undefined {ref}")

    # Code/test citation coverage (only once Rust code exists).
    rs_files = [p for p in ROOT.rglob("*.rs") if "target" not in p.parts]
    if rs_files:
        cited: set[str] = set()
        for path in rs_files:
            cited.update(id_re.findall(path.read_text(encoding="utf-8", errors="ignore")))
        code_invs = {i for i in cited if i.startswith("INV-")}
        for inv in sorted(set(inv_defs) - code_invs):
            msg = f"{inv}: defined in {inv_defs[inv]} but not cited by any Rust test/code"
            if strict:
                add_error(msg)
            else:
                warnings.append(msg)
        for inv in sorted(code_invs - set(inv_defs)):
            add_error(f"Rust code cites undefined invariant {inv}")


def check_adrs() -> None:
    readme = (DECISIONS / "README.md").read_text(encoding="utf-8")
    adr_files = sorted(DECISIONS.glob("ADR-*.md"))
    adr_names = {p.name for p in adr_files}
    adr_ids = {"-".join(name.split("-")[:2]) for name in adr_names}
    indexed = set(re.findall(r"\(ADR-\d{4}-[a-z0-9-]+\.md\)", readme))
    indexed = {m[1:-1] for m in indexed}
    for missing in sorted(adr_names - indexed):
        add_error(f"docs/decisions/README.md: ADR not indexed: {missing}")
    for missing in sorted(indexed - adr_names):
        add_error(f"docs/decisions/README.md: index lists missing ADR: {missing}")

    supersedes: dict[str, str] = {}
    superseded_by: dict[str, str] = {}
    for path in adr_files:
        text = path.read_text(encoding="utf-8")
        adr_id = path.name.split("-")[0] + "-" + path.name.split("-")[1]
        if not re.search(r"^# ADR-\d{4}: ", text, re.MULTILINE):
            add_error(f"{rel(path)}: missing '# ADR-NNNN: title' heading")
        if not re.search(r"^- 状态：(accepted|superseded)", text, re.MULTILINE):
            add_error(f"{rel(path)}: missing/invalid 状态 line")
        m = re.search(r"^- Supersedes：(ADR-\d{4})", text, re.MULTILINE)
        if m:
            supersedes[adr_id] = m.group(1)
        m = re.search(r"^- 状态：superseded by (ADR-\d{4})", text, re.MULTILINE)
        if m:
            superseded_by[adr_id] = m.group(1)
        m = re.search(r"^- Supersedes：.*?\n- 状态：superseded", text)
        if m:
            add_error(f"{rel(path)}: an ADR cannot supersede another and be superseded itself")

    for adr_id, target in supersedes.items():
        if target not in adr_ids:
            add_error(f"{adr_id}: Supersedes unknown ADR {target}")
        elif superseded_by.get(target) != adr_id:
            add_error(f"{adr_id}: Supersedes {target}, but {target} status is not 'superseded by {adr_id}'")
    for adr_id, target in superseded_by.items():
        if target not in adr_ids:
            add_error(f"{adr_id}: superseded by unknown ADR {target}")
        elif supersedes.get(target) != adr_id:
            add_error(f"{adr_id}: superseded by {target}, but {target} does not declare Supersedes {adr_id}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate Agos design documentation consistency.")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="promote uncited INV definitions to errors (require full test citation coverage)",
    )
    args = parser.parse_args()

    check_links()
    check_map()
    check_architecture_docs()
    check_ids(strict=args.strict)
    check_adrs()

    for w in warnings:
        print(f"warning: {w}")
    if errors:
        for e in errors:
            print(f"error: {e}")
        print(f"FAILED: {len(errors)} error(s)")
        return 1
    print("docs check passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
