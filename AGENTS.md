# Agos

Agos is an Agent OS kernel written in safe Rust: a long-running client-server system that replaces traditional agent harnesses. Bots own isolated long-term memory, Threads run concurrently under a slot-based scheduler, and the kernel persists state through an event log and shared immutable history segments. The repository contains the Rust workspace described in `docs/roadmap.md`; the current P0 slice provides the normative docs, 15-crate skeleton and repository gates.

- `docs/`: normative design documentation; start at `docs/README.md`
  - `docs/architecture/`: current system design, one canonical home per topic
  - `docs/templates/`: template for new architecture documents
- `docs/product.md`: product assumptions, goals, and non-goals
- `docs/glossary.md`: canonical project terminology (including priority direction: 0 highest, 255 lowest)
- `docs/roadmap.md`: v0 scope and P0–S7 slices with acceptance criteria
- `scripts/`: repository checks (`check_deps.py`, `check_docs.py`, `check_docs_impact.py`)
- `.github/pull_request_template.md`: change checklist for humans and agents

**Start every task by reading `docs/README.md`, then the canonical docs for the subsystems you will touch.**

## MOST IMPORTANT RULES

- DO NOT modify AGENTS.md unless the user permits it by explicitly asking you to do so.
- When adding a feature or fixing a bug, minimize the impact on existing code and modify as little as possible.
- When you need a user decision, prefer a `question`/`ask_user` tool; otherwise ask the user directly.
- Before making any changes, write a TODO list to remind yourself of later work (use a `todo` tool when available).
- Before writing code, tell the user the solution you intend to adopt and wait for confirmation. Do not ask questions in subagents.
- If ANY design point is unclear or ambiguous, stop and ask the user. Do not assume, guess, or pick a default; record unresolved points as `Q-<AREA>-<N>` in the owning doc and wait for the answer.
- Engineering-lead/coordinator sessions follow `docs/ops/engineering-lead.md`: they do not read `crates/` source directly; they dispatch workers for implementation/analysis and review reports, tests and git summaries.
- 分阶段推进并执行测试门槛：按 `docs/roadmap.md` 的 P0–S7 切片推进；每片实现行为必须有测试引用对应 `INV-*`，通过 fmt/clippy/test/docs/deps 检查；不得削弱/删除不变量测试；v0 验收运行 `python3 scripts/check_docs.py --strict` 且未引用 INV 清零。
- v0 无向前兼容：schema/接口/协议一步到位，不写兼容层；旧开发数据目录拒绝启动并提示新建。
- 方案变更连带简化：推翻旧方案时必须同时删除被推翻的旧概念、旧字段、旧接口、旧代码与旧测试，不做增量堆叠，不保留只为旧方案服务的结构；提交/PR 附旧概念清单、全仓 grep 零命中证据与受影响 `INV`/测试清单。

## Run / Build / Lint / Test

Verified commands from repository root (do not invent unverified commands):

- Format check: `cargo fmt --check`
- Lint: `cargo clippy --workspace --all-targets -- -D warnings`
- Tests: `cargo test --workspace`
- Docs check: `python3 scripts/check_docs.py`
- Strict docs check: `python3 scripts/check_docs.py --strict` (reports uncited `INV` warnings; must be zero at v0 acceptance)
- Dependency/source gates: `python3 scripts/check_deps.py` and `python3 scripts/check_deps.py --self-test`
- Docs impact: `python3 scripts/check_docs_impact.py --base <ref>` (use `--base HEAD` for working-tree changes)
- Full check: `cargo xtask check` (runs docs → deps + self-test → fmt → clippy → test)
- Docs check only via xtask: `cargo xtask check-docs`

Documentation checks validate relative links, canonical map coverage, status lines, required sections, `INV`/`Q` definition uniqueness and references, and line budget (target 200, hard 240). There are no decision-record checks.

## Code Style

### Mandatory design-doc workflow

1. **Classify the decision** using the routing table in `docs/README.md`: update the owning canonical doc, record an open question `Q-<AREA>-<N>`, create a new doc from `docs/templates/architecture.md` and update the map, or update `architecture/repository.md` for crate/module reorganization. Conclusions in chat, commit messages, or code comments do not count as spec.
2. **Write or update docs first.** Behaviour, interfaces, boundaries, state machines, and config semantics MUST match `docs/architecture/`. Update the owning doc in the same change as the code. If implementation reveals a design change, stop and update the docs before continuing.
3. **Respect single ownership.** One decision lives in exactly one canonical doc. Other docs reference it or its `INV-*` / `Q-*` ID; never copy rules, numbers, state lists, or flows.
4. **No decision records or decision logs.** There is no decision-record directory and no substitute decision-log file. Specs record current facts only; write decision rationale, superseded concepts and cleanup evidence in commit messages and git history. When design changes, rewrite the owning doc's current facts and delete obsolete concepts/code/tests.
5. **Invariants are tested.** Every hard constraint has an `INV-<AREA>-<N>` ID in its canonical doc, using the §10 domain groups (`DOM/HIST/THR/PERS/MOD/KER/BOT/MEM/PROTO`). Tests touching it MUST cite the ID in the test name or comment; once behaviour is implemented its `INV` MUST be cited by a test, and tests must not be weakened to pass checks. Run `python3 scripts/check_docs.py`; at each slice completion require zero uncited `INV` for implemented behaviour and list them in the report. Run `--strict` at v0/S7 acceptance and require zero warnings.
6. **Declare docs impact** in every commit/PR: `Docs-Impact: docs/...` or `Docs-Impact: none - <reason>`. A product-code change without a docs change must carry an explicit `none` reason. Use `.github/pull_request_template.md` as the checklist.
7. **Stop on conflict.** If code and docs, or two docs, contradict each other, report the conflict and ask the user; fix only after confirmation.
8. **Run the checks.** Before finishing, run `python3 scripts/check_docs.py`, `python3 scripts/check_deps.py`, relevant tests, and report which docs, `INV` tests, and open questions changed.
9. **Scope discipline.** Do not add features outside `docs/roadmap.md` v0 scope or expand the kernel without user confirmation. Follow `docs/architecture/kernel.md`: the kernel is minimal, memory is logically isolated per Bot, external interactions go through the client protocol.

### Rust rules

- Safe Rust only: every crate keeps `#![forbid(unsafe_code)]`; no unsafe exceptions.
- Each crate/module identifies its canonical spec in the top-level doc comment (`//! Spec: docs/architecture/xxx.md`).
- Kernel core must not depend on provider SDK types; use the `ModelDriver` boundary in `docs/architecture/models.md`. Keep provider SDK usage and protocol conversion inside `agos-model-rig` implementation modules.
- Prefer deterministic tests with the Mock driver and injected clock/IDs; scheduling, memory, recovery, and isolation logic MUST be testable without real model calls. Real provider tests are explicitly gated.
- Tests must cite the relevant `INV-*` ID and cover crash/recovery and isolation invariants where applicable.
- Do not weaken or delete an invariant test to make a change pass; either fix the implementation or update the canonical doc and test together.

### Documentation style

- Normative docs use Chinese consistent with `docs/glossary.md`; use MUST/MUST NOT or 必须/禁止 for hard rules. Keep one topic per file; target ≤200 lines, hard limit 240.
- Every architecture doc follows `docs/templates/architecture.md`: status, scope (owns / does not own), rules, `INV-*`, implementation entry, open questions.

## Git Commit Message Style

The git commit message style should be composed of two parts: title and body. The title should be `<type>: <subject>` (such as `feat: add new feature` or `fix: fix bug`). The body should be the detailed description of the changes in list format.

It's important that DO NOT include any symbol like $ or ` in the title or body. This would cause the bash shell to interpret the title or body as a command or a code block.
