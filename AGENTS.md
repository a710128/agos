# Agos

Agos is an Agent OS kernel written in safe Rust: a long-running client-server system that replaces traditional agent harnesses. Bots own isolated long-term memory, Threads run concurrently under a slot-based scheduler, and the kernel persists all state. The repository currently contains only design documentation; the Rust workspace has not been created yet.

- `docs/`: normative design documentation; start at `docs/README.md`
  - `docs/architecture/`: current accepted system design, one canonical home per topic
  - `docs/decisions/`: immutable ADR records explaining why decisions were made
  - `docs/templates/`: templates for new design documents
- `docs/product.md`: product assumptions, goals, and non-goals
- `docs/glossary.md`: canonical project terminology
- `docs/roadmap.md`: v0 scope and milestones
- `scripts/`: repository checks
- `.github/pull_request_template.md`: change checklist for humans and agents

**Start every task by reading `docs/README.md`, then the canonical docs for the subsystems you will touch.**

## MOST IMPORTANT RULES

- DO NOT modify AGENTS.md unless the user permits it by explicitly asking you to do so.
- When you adding new feature or fixing a bug, please consider about how to minimize the impact on the existing code, which means modify codes as less as possible.
- When you want to ask user for making decisions, if there is a `question` tool or `ask_user` tool, prefer to use it instead of asking the user directly. If there is no suitable tool, ask the user directly.
- Before making any changes, write a TODO list to remind yourself to implement the features later, if there is a `todo` tool, prefer to use it instead of writing the TODO list manually.
- Before you start writing code, you need to inform the user of the solution you intend to adopt. Only after discussing and confirming with the user should you begin the work. And also remember that DO NOT ASK ANY QUESTIONS IN SUBAGENTS.
- During design or development, if ANY design point is unclear or ambiguous, you MUST stop and ask the user before proceeding. You are FORBIDDEN from making design decisions on your own, whether the ambiguity is about product behavior/features or technical approach/architecture. Do not assume, guess, or pick a default; record unresolved points as Q-<AREA>-<N> in the owning doc and wait for the user's answer.

## Run / Build / Lint / Test

No Rust workspace exists yet. Do not invent or guess Rust commands in documentation or CI. Once the workspace is bootstrapped, replace this section with exact verified commands (build, lint, test, single-test invocation) and keep them current.

Documentation checks available now (run after any docs or AGENTS change):

- `python3 scripts/check_docs.py [--strict]` validates links, canonical-map coverage, required sections, ID uniqueness, ADR index consistency, and file length; with Rust code, undefined INV references are errors and uncited INV definitions are warnings unless `--strict` is used.
- `python3 scripts/check_docs_impact.py --base <ref>` checks that product-code changes declare their documentation impact.

Until the Rust workspace exists, changes are documentation-only: run both checks where applicable and verify that no fact is duplicated across documents.

## Code Style

### Mandatory design-doc workflow

1. **Classify the decision** using the decision routing table in `docs/README.md`: update the owning canonical doc, add/supersede an ADR, record an open question `Q-<AREA>-<N>`, or create a new doc from `docs/templates/architecture.md` and update the map. Conclusions that exist only in chat, commit messages, or code comments do not count.
2. **Write or update docs first.** Behaviour, interfaces, boundaries, state machines, and config semantics MUST match `docs/architecture/`. Update the owning doc in the same change as the code. If implementation reveals a design change, stop and update the docs before continuing.
3. **Respect single ownership.** One decision lives in exactly one canonical doc. Other docs reference it or its `INV-*` / `Q-*` ID; never copy rules, numbers, state lists, or flows.
4. **ADR discipline.** Accepted ADRs are immutable. Reversing a decision requires a new ADR with `Supersedes: ADR-NNNN`, changing only the old ADR status line, and updating the canonical spec. Do not rewrite history.
5. **Invariants are tested.** Every hard constraint has an `INV-<AREA>-<N>` ID in its canonical doc. Tests touching it MUST cite the ID in the test name or comment; once a behavior is implemented its `INV` MUST be cited by a test, and tests must not be weakened to pass checks. Always run the default `python3 scripts/check_docs.py`; at each phase completion review its warnings, require zero uncited INVs for behaviors implemented in that phase, and list those INVs in the worker report. Run `python3 scripts/check_docs.py --strict` when all doc invariants are expected to be covered; v0/full-release validation MUST run `--strict` (detailed rule in `docs/README.md`).
6. **Declare docs impact** in every commit/PR: `Docs-Impact: docs/...` or `Docs-Impact: none - <reason>`. A product-code change without a docs change must carry an explicit `none` reason. Use `.github/pull_request_template.md` as the checklist.
7. **Stop on conflict.** If code and docs, or two docs, contradict each other, do not silently choose a side. Report the conflict and ask the user. Fix docs or code only after confirmation.
8. **Run the checks.** Before finishing, run `python3 scripts/check_docs.py` and the relevant tests. Report which docs, ADRs, `INV` tests, and open questions changed.
9. **Scope discipline.** Do not add features outside `docs/roadmap.md` v0 scope or expand the kernel without user confirmation and an ADR. Follow `docs/architecture/kernel.md`: the kernel is minimal, memory is logically isolated per Bot, external interactions go through the client protocol.

### Rust rules (apply once code exists)

- Safe Rust only: do not use `unsafe` unless the user explicitly approves an ADR-backed exception. Prefer `#![forbid(unsafe_code)]` in kernel crates.
- Each kernel crate/module must identify its canonical spec in its top-level doc comment (`Spec: docs/architecture/xxx.md`).
- Kernel core must not depend on provider SDK types; use the ModelDriver boundary in `docs/architecture/models.md`. Keep provider SDK usage and protocol conversion inside ModelDriver implementation modules.
- Prefer deterministic tests with the Mock driver; scheduling, memory, recovery, and isolation logic MUST be testable without real model calls.
- Tests must cite the relevant `INV-*` ID and cover crash/recovery and isolation invariants where applicable.
- Do not weaken or delete an invariant test to make a change pass; either fix the implementation or update the canonical doc and add/supersede an ADR if the decision changed.

### Documentation style

- Normative docs use Chinese consistent with `docs/glossary.md`; use MUST/MUST NOT or 必须/禁止 for hard rules. Keep one topic per file and split before ~200 lines.
- Every architecture doc follows `docs/templates/architecture.md`: status, scope (owns / does not own), rules, invariants, open questions.

## Git Commit Message Style

The git commit message style should be composed of two parts: title and body. The title should be `<type>: <subject>` (such as `feat: add new feature` or `fix: fix bug`). The body should be the detailed description of the changes in list format.

It's important that DO NOT include any symbol like $ or ` in the title or body. This would cause the bash shell to interpret the title or body as a command or a code block.
