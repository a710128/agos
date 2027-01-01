# Agos

Agos is an Agent OS kernel written in safe Rust: a long-running client-server
system with Bot-scoped memory, persistent Threads, and a slot-based scheduler.

This repository contains the Rust workspace and the M2 implementation described
in [`docs/roadmap.md`](docs/roadmap.md). M2 (including the WP-S7 closure audit
and cleanup) is the current completed baseline: Thread-centric L0/L1/L2 crates,
scheduler/retry/recovery, inbox and lifecycle semantics, volatile protocol
stream + snapshot reconciliation, `agos-tools` fake/Job/wait runtime, and the
`agos-model-rig` adapter wired through the `agos-server` composition root. M3a
(prompt-driven dynamic file memory, journal, read-only retrieval/injection,
hooks, tidy) and M3b (compaction), plus M4 (real tools/MCP, real provider
configuration/network integration, recording/replay) remain future milestones.
The authoritative design lives in
[`docs/README.md`](docs/README.md); start with [`docs/product.md`](docs/product.md),
[`docs/architecture/kernel.md`](docs/architecture/kernel.md),
[`docs/architecture/repository.md`](docs/architecture/repository.md), and
[`docs/roadmap.md`](docs/roadmap.md).

## Toolchain

The workspace minimum supported Rust version is **1.97.1** (set by
`rust-version` in the root `Cargo.toml`); `rust-toolchain.toml` and the main CI
job pin Rust 1.101.0, and CI runs a separate MSRV job with
`cargo +1.97.1 check --workspace --locked`. The root `Cargo.lock` pins
`rig-core` 0.47.2 for the L2 `agos-model-rig` adapter. CI also contains a
non-blocking `cargo-deny` check; the current local environment has no
`cargo-deny`, so `deny.toml` licenses were cross-checked with `cargo metadata`
instead. Locally, 1.101.0 ran the full checks/tests and 1.97.1 passed
`cargo check --workspace --locked`; real provider configuration/network
integration is not enabled in M2.

## Repository checks

```sh
python3 scripts/check_docs.py
python3 scripts/check_docs_impact.py --base HEAD
cargo xtask check
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

`python3 scripts/check_docs.py` is the authoritative documentation check; the
`xtask` wrapper only orchestrates it together with Rust formatting, linting, and
tests. `python3 scripts/check_docs.py --strict` promotes uncited invariant
warnings to errors; the only remaining uncited invariants are deliberately
unimplemented M3a/M3b/M4 memory, retrieval, compaction, real-tool, MCP, and
protocol-adaptation constraints. See [`docs/README.md`](docs/README.md) for the documentation rules
and [`AGENTS.md`](AGENTS.md) for contribution workflow.
