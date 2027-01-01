#!/usr/bin/env python3
"""Require an explicit documentation-impact declaration for product-code changes.

Usage:
    python3 scripts/check_docs_impact.py --base <ref>

Product code is Rust source under crates/. If product code changed in the working
tree or in <base>..HEAD and no docs/ file changed, at least one commit in
<base>..HEAD (or the working tree change) must declare:
    Docs-Impact: none - <reason>
or list docs in a Docs-Impact line. The check only enforces that docs impact was
considered; reviewers and tests judge semantic correctness.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys

ROOT_DOC_PREFIX = "docs/"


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
        p for p in sorted(changed)
        if p.endswith(".rs") and p.startswith("crates/")
    ]
    docs_changed = [p for p in sorted(changed) if p.startswith(ROOT_DOC_PREFIX)]

    if not code_changed:
        print("docs impact check passed (no product-code changes)")
        return 0
    if docs_changed:
        print("docs impact check passed (docs changed with code)")
        return 0

    messages = git("log", f"{args.base}..HEAD", "--format=%B")
    if re.search(r"^Docs-Impact:\s*(?:none\s*-\s*\S+|docs/\S+)", messages, re.MULTILINE):
        print("docs impact check passed (explicit Docs-Impact declaration)")
        return 0

    print("FAILED: product-code files changed without docs/ changes:")
    for p in code_changed:
        print(f"  {p}")
    print("Update the owning docs under docs/architecture/, or add a commit body line:")
    print("  Docs-Impact: none - <specific reason>")
    return 1


if __name__ == "__main__":
    sys.exit(main())
