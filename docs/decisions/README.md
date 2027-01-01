# 决策记录（ADR）

ADR 记录关键架构决策的背景、理由与被考虑过的替代方案。它解释“为什么”，不是当前行为的规范来源；当前行为只看 `docs/architecture/`。遵循 [`../README.md`](../README.md) 的维护规则。

## 规则

- 文件名：`ADR-NNNN-kebab-case-title.md`，编号递增，不复用。
- 一旦接受，正文不可修改。决策被推翻时：新增 ADR 并写 `Supersedes: ADR-NNNN`，旧 ADR 的状态行改为 `Superseded by ADR-MMMM`，并更新架构规范。
- 只记录有替代方案、会被未来质疑或跨子系统的重要决策；小改动直接写规范。
- ADR 中的 Decision 只写一句结论，具体行为链接到架构规范，避免与规范重复。

## 模板

```markdown
# ADR-NNNN: 标题

- 状态：accepted（日期） | superseded by ADR-MMMM
- Supersedes：（若有）
- 规范位置：`../architecture/xxx.md`（相关小节）

## 背景

需要解决什么问题，有哪些约束。

## 决策

一句话结论；细节链接到规范文档，不在此复述。

## 考虑过的替代方案

- 方案：为什么没选。

## 后果

正面与负面后果、未来需要重新评估的条件。
```

## 索引

| ADR | 标题 | 状态 |
|---|---|---|
| [ADR-0001](ADR-0001-minimal-kernel-cs-architecture.md) | 最小内核与客户端-服务端架构 | accepted |
| [ADR-0002](ADR-0002-bot-scoped-memory-isolation.md) | Bot 级逻辑记忆隔离与单写者维护 | superseded by ADR-0009 |
| [ADR-0003](ADR-0003-unified-message-and-thread-store.md) | 统一消息模型与内部 thread 金标准格式 | accepted |
| [ADR-0004](ADR-0004-slot-based-concurrency-scheduling.md) | 以模型请求为单位的并发槽调度 | superseded by ADR-0013 |
| [ADR-0005](ADR-0005-model-driver-abstraction.md) | 独立 ModelDriver 抽象 | accepted |
| [ADR-0006](ADR-0006-workspace-layout-and-crate-boundaries.md) | 虚拟 Cargo Workspace 与分层 Crate 边界 | accepted |
| [ADR-0007](ADR-0007-sqlite-wal-single-writer-storage.md) | SQLite WAL 单写者事件日志与派生视图存储 | accepted |
| [ADR-0008](ADR-0008-protocol-v0-jsonrpc-ndjson.md) | v0 协议采用单连接多路复用的 JSON-RPC 2.0 over UDS NDJSON | accepted |
| [ADR-0009](ADR-0009-append-only-prefix-and-level-triggered-memory-sync.md) | Append-only 前缀稳定性与 level-triggered 记忆变更同步 | superseded by ADR-0020（部分取代：归属与持久化部分；其余语义继续有效） |
| [ADR-0010](ADR-0010-bot-thread-ownership-and-cascade-lifecycle.md) | Bot / Thread 所有权与级联生命周期 | superseded by ADR-0015 |
| [ADR-0011](ADR-0011-explicit-block-streaming-and-closed-finish-reason.md) | 显式块级流式事件与封闭 finish_reason 枚举 | accepted |
| [ADR-0012](ADR-0012-test-only-testkit-dependency-boundary.md) | 测试专用 agos-testkit 的仅开发依赖边界 | accepted |
| [ADR-0013](ADR-0013-m2-scheduler-priority-config-retry-and-termination.md) | M2 调度优先级、并发配置、重试与强制终止 | superseded by ADR-0017 |
| [ADR-0014](ADR-0014-m2-tool-invocation-persistence-and-idempotency-boundary.md) | M2 工具调用持久化、幂等边界与 at-most-once 恢复 | superseded by ADR-0018 |
| [ADR-0015](ADR-0015-thread-lifecycle-status-and-deleted-tombstone.md) | Thread 生命周期状态与 deleted tombstone 澄清 | superseded by ADR-0019 |
| [ADR-0016](ADR-0016-thread-centric-crate-boundaries.md) | Thread 中心 Crate 边界与依赖方向 | superseded by ADR-0026（部分取代：L0/L1/L2 分层、kernel 作为 L1 外壳与 L2 组合根注入部分） |
| [ADR-0017](ADR-0017-unified-subscribe-best-effort-persistence.md) | 统一 subscribe、最佳努力持久化与客户端原始 Thread 流 | superseded by ADR-0022（部分取代：仅客户端原始 Thread 订阅流的 cursor/after_seq/重放部分） |
| [ADR-0018](ADR-0018-tool-hooks-waitability-and-agos-tools.md) | Thread Hook、工具 waitability 与 agos-tools 扩展包 | superseded by ADR-0023（部分取代：仅关闭 Q-TOOL-5 并补充缺失/改名工具失效注记） |
| [ADR-0019](ADR-0019-infallible-idempotent-termination-and-convergence.md) | 终止/删除操作无错幂等与无事务级联收敛 | accepted |
| [ADR-0020](ADR-0020-bot-owned-file-memory-model.md) | Bot 内文件式记忆模型与取消 agos-memory | superseded by ADR-0027（部分取代） |
| [ADR-0021](ADR-0021-model-rig-adapter-and-msrv.md) | ModelDriver rig 适配器、中性错误/取消与 MSRV | accepted |
| [ADR-0022](ADR-0022-volatile-thread-subscription-stream-and-snapshot-reconciliation.md) | Thread 订阅采用 volatile 实时流与权威快照对账 | superseded by ADR-0024（部分取代：仅 `thread_seq` 重启续接与 storage 持久化/校验部分；其 `thread_seq` 条款进一步由 ADR-0025 取代） |
| [ADR-0023](ADR-0023-tool-unavailable-notice.md) | 缺失或改名工具的确定性失效注记 | accepted |
| [ADR-0024](ADR-0024-process-local-thread-seq-and-storage-global-seq.md) | Thread 事件序号进程内定序与 storage 内部全局序号隔离 | superseded by ADR-0025 |
| [ADR-0025](ADR-0025-remove-thread-seq-and-fork-source-seq.md) | 彻底删除 thread_seq 与 fork source_seq | accepted |
| [ADR-0026](ADR-0026-l0-l1-l2-layering-kernel-shell-and-composition-root.md) | L0/L1/L2 分层、kernel 作为 L1 运行时外壳与 L2 组合根注入 | accepted |
| [ADR-0027](ADR-0027-prompt-driven-dynamic-file-memory-and-tidy.md) | prompt 驱动的动态文件记忆、tidy 与取消长期唯一常驻维护者 | accepted |
