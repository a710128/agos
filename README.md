# Agos

Agos is an Agent OS kernel written in safe Rust: a long-running client-server
system with Bot-scoped memory, persistent Threads, and a slot-based scheduler.

This repository contains the Rust workspace and the M1 implementation
described in [`docs/roadmap.md`](docs/roadmap.md); M1 end-to-end tests and
documentation wrap-up are still in progress. The authoritative design lives in
[`docs/README.md`](docs/README.md); start with [`docs/product.md`](docs/product.md),
[`docs/architecture/kernel.md`](docs/architecture/kernel.md),
[`docs/architecture/repository.md`](docs/architecture/repository.md), and
[`docs/roadmap.md`](docs/roadmap.md).

## Toolchain

The workspace minimum supported Rust version is **1.97.1** (set by
`rust-version` in the root `Cargo.toml`); local and CI verification use Rust
1.101.0. The root `Cargo.lock` pins `rig-core` 0.47.2 for the L2
`agos-model-rig` adapter.

## Repository checks

```sh
python3 scripts/check_docs.py
python3 scripts/check_docs_impact.py --base HEAD
cargo xtask check
```

`python3 scripts/check_docs.py` is the authoritative documentation check; the
`xtask` wrapper only orchestrates it together with Rust formatting, linting, and
tests. See [`docs/README.md`](docs/README.md) for the documentation rules and
[`AGENTS.md`](AGENTS.md) for contribution workflow.
