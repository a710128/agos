#!/usr/bin/env python3
"""Require an explicit documentation-impact declaration for product-code changes.

Usage:
    python3 scripts/check_docs_impact.py --base <ref>

A change needs docs when files under crates/ or src/ with .rs extension change.
If docs/ changed in the same change, it passes. Otherwise at least one commit in
<base>..HEAD must contain a body line:
    Docs-Impact: none - <reason>

The check only enforces that docs impact was considered; reviewers and tests
judge semantic correctness.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys


def git(*args: str) -> str:
    result = subprocess.run(["git", *args], check=True, capture_output=True, text=True)
    return result.stdout


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="HEAD", help="comparison base ref (default: HEAD)")
    args = parser.parse_args()

    changed = set()
    for line in git("diff", "--name-only", args.base).splitlines():
        if line.strip():
            changed.add(line.strip())
    for line in git("ls-files", "--others", "--exclude-standard").splitlines():
        if line.strip():
            changed.add(line.strip())

    code_changed = [
        p for p in changed
        if p.endswith(".rs") and (p.startswith("crates/") or p.startswith("src/"))
    ]
    docs_changed = [p for p in changed if p.startswith("docs/")]

    if not code_changed:
        print("docs impact check passed (no product-code changes)")
        return 0
    if docs_changed:
        print("docs impact check passed (docs changed with code)")
        return 0

    messages = git("log", f"{args.base}..HEAD", "--format=%B")
    if re.search(r"^Docs-Impact:\s*none\s*-\s*\S+", messages, re.MULTILINE):
        print("docs impact check passed (explicit Docs-Impact: none reason)")
        return 0

    print("FAILED: product-code files changed without docs/ changes:")
    for p in code_changed:
        print(f"  {p}")
    print("Update the owning docs and/or add/ADRs, or add a commit body line:")
    print("  Docs-Impact: none - <specific reason>")
    return 1


if __name__ == "__main__":
    sys.exit(main())
