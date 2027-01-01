# Agos

Agos is an Agent OS kernel written in safe Rust: a long-running client-server
system with Bot-scoped file-backed memory, persistent Threads, lightweight
O(1) fork over shared immutable history segments, and a slot-based scheduler.

This repository contains the Rust workspace for the v0 redesign. The current
P0 slice provides the rewritten normative docs, a 15-crate skeleton and the
repository gates; behaviour is implemented in slices S1–S7 described in
[`docs/roadmap.md`](docs/roadmap.md). The old M2 baseline is preserved as tag
`m2-final` at commit `17b863b`.

## Architecture at a glance

- **L0** pure capability crates: `agos-domain` (domain types, all events,
  shared history segments/views), `agos-model` (neutral model driver boundary
  and mock), `agos-scheduler` (pure policy scheduler with injected
  `DispatchSink`/`WakeSink`), `agos-thread` (Thread state machine, serial lane,
  shared history chain, lightweight fork, ports), `agos-storage` (SQLite
  `event_log`, projections, recovery graph, bounded FIFO writer),
  `agos-runtime-host` (shared pool, global timer thread, scheduler host).
- **L1** thin layers: `agos-kernel` (two-phase construction, registry, facade,
  port implementations, hook assembly) and `agos-bot` (Bot aggregate,
  ownership/cascade, file-backed memory subsystem).
- **L2**: `agos-tools`, `agos-model-rig` (only rig-core/tokio/HTTP adapter),
  `agos-protocol`, `agos-server` (product composition root), `agos-cli`, plus
  test-only `agos-testkit` and `agos-memory-bench`.

The authoritative design starts at [`docs/README.md`](docs/README.md); key
entry points are [`docs/product.md`](docs/product.md),
[`docs/architecture/kernel.md`](docs/architecture/kernel.md),
[`docs/architecture/repository.md`](docs/architecture/repository.md), and
[`docs/roadmap.md`](docs/roadmap.md). There are no decision-record files or decision logs;
specs describe current facts only and decision rationale lives in commit
messages.

## Toolchain

The workspace minimum supported Rust version is **1.97.1** (`rust-version` in
the root `Cargo.toml`); `rust-toolchain.toml` and the main CI job pin Rust
1.101.0, and CI runs a separate MSRV job with
`cargo +1.97.1 check --workspace --locked`. CI also contains a non-blocking
`cargo-deny` check. The P0 skeleton does not pull rig/tokio or other heavy
dependencies; slices add them within the crate dependency matrix enforced by
`scripts/check_deps.py`.

## Repository checks

```sh
python3 scripts/check_docs.py
python3 scripts/check_docs.py --strict
python3 scripts/check_deps.py
python3 scripts/check_deps.py --self-test
python3 scripts/check_docs_impact.py --base HEAD
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo xtask check
```

`cargo xtask check` runs docs, deps (including self-test), fmt, clippy and
tests in order. `python3 scripts/check_docs.py --strict` reports invariants not
yet cited by Rust tests as warnings; it must be zero at v0 acceptance. See
[`docs/README.md`](docs/README.md) for documentation rules and
[`AGENTS.md`](AGENTS.md) for contribution workflow.
