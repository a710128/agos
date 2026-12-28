# ADR-0012: 测试专用 agos-testkit 的仅开发依赖边界

- 状态：accepted（2026-12-28）
- 规范位置：[`../architecture/repository.md`](../architecture/repository.md)（依赖边界、布局与测试约定）

## 背景

`agos-testkit` 为各 crate 测试与端到端测试提供共享夹具。若把它加入任何 crate 的 `[dependencies]`，测试辅助代码会进入产品运行依赖，破坏轻量内核与分层 crate 边界；若禁止测试代码使用它，各 crate 会继续复制临时目录、fake UDS server 与协议 DTO 夹具。需要明确依赖边界的适用表格，并保持 `agos-testkit` 自身轻量、只依赖协议层 wire 类型。

## 决策

`agos-testkit` 仅依赖 `agos-protocol` 与 `serde_json`，仅作为 test-only `dev-dependencies` 供 workspace crate 使用，禁止出现在任何 crate 的 `[dependencies]` 运行依赖中；依赖边界检查只约束 `[dependencies]` 运行依赖，细节见 [`../architecture/repository.md`](../architecture/repository.md) 的 `INV-REPO-8`。

## 考虑过的替代方案

- **允许 `agos-testkit` 作为普通运行时依赖**：测试夹具会被链入产品二进制，可能把 fake server、子进程与临时目录逻辑带入内核或 Server，违背最小内核与分层边界。
- **让各 crate 各自维护测试夹具**：无需新增依赖边，但会重复维护 UDS peer、等待辅助与协议 DTO 固定夹具，后续 E2E 测试难以统一演进。
- **让 `agos-testkit` 依赖 domain/kernel/storage/client/server**：会扩大测试辅助 crate 的编译面与耦合，并可能形成难以检查的依赖环；只依赖 `agos-protocol` 即可覆盖 wire DTO 与 NDJSON 夹具。

## 后果

- 所有 crate 的 `[dependencies]` 保持无测试辅助代码，测试通过 `[dev-dependencies]` 复用统一夹具。
- xtask 依赖边界测试需按表格区分运行依赖与开发依赖，并显式守卫任何运行依赖不得包含 `agos-testkit`。
- 若未来测试夹具需要访问领域或内核类型，应重新评估边界并新增 ADR，而不是默默扩大 `agos-testkit` 依赖。
