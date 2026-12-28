# Security

Agos v0 is designed for single-machine, single-user operation. Memory isolation
between Bots is logical and enforced by the kernel; v0 does not provide
sandboxing, encryption, or protection against other local processes reading
on-disk state. See [`docs/architecture/memory-store.md`](docs/architecture/memory-store.md)
and [`docs/architecture/kernel.md`](docs/architecture/kernel.md) for the
normative boundaries.

To report a vulnerability, contact the repository maintainers privately rather
than opening a public issue. A dedicated security contact will be added before
any public release.
