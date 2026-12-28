# ADR-0013: M2 调度优先级、并发配置、重试与强制终止

- 状态：accepted（2026-12-28）
- Supersedes：ADR-0004
- 规范位置：[`../architecture/scheduler.md`](../architecture/scheduler.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/models.md`](../architecture/models.md)、[`../architecture/kernel.md`](../architecture/kernel.md)

## 背景

ADR-0004 冻结了“以模型请求为单位的并发槽”与“工具/等待不占槽”的核心模型，但其余调度细节（Interactive/Critical-path/Background 三类优先级、防饿死、Bot 配额、取消策略、配置与观测）仍是待定问题。M2 需要可实现的确定性调度、无限重试与崩溃恢复边界、多 Bot 并行以及强制终止语义；同时 v0 明确不做向前兼容，配置与事件 schema 一次到位。此外用户补充要求等待关系双向维护、优先级递归重算与等待超时/强制终止行为明确。

## 决策

M2 采用 0–255 数字优先级（0 最高，默认 Bot 128，根 Thread 继承 Bot，子线程可指定更低优先级）、`waiting_on`/`waiters` 双向等待关系与递归有效优先级继承（数值取最小并在关系/优先级变化时重排，不抢占在途请求）、全局 + 有序首匹配模型池并发上限（`0` 为不限、无 Bot 配额、嵌套 TOML）、同级按 wake 序号 FIFO 且不做 aging/防饿死、每 Thread 至多一个调度 turn 且全局排队上限 `max_queued_turns` 默认 1024（超限 `thread.send` 返回 `-32004 quota_exceeded retryable=true`）、全局内存重试等待队列与可重试错误无限重试（opencode 退避 2s/2x/±25%/30s、确定性 jitter、可重试错误不持久化、重启从最后持久化检查点重置）、以及经生命周期操作触发的递归强制终止（立即提交 cancelled 终态与 tombstone、清理等待边、释放槽位、取消在途请求并忽略迟到结果）；细节以 `scheduler.md`、`persistence.md`、`models.md` 为准。`agos-scheduler` 作为纯策略库（仅依赖 `agos-domain` + `std`）承载内存队列/计数，可由 storage 重建；`SchedulerMetrics` 经 `v0.scheduler.metrics` 与 `agos scheduler metrics` 观测。等待超时只结束父等待并退出 `WaitingChild`，不取消子线程。

## 考虑过的替代方案

- **沿用三类优先级与防饿死/aging/最小份额**：需要额外参数与公平队列算法，且用户明确不担心饥饿；改为数字优先级 + 同级 wake 序号 FIFO 更简单确定。
- **保留 Bot 并发配额**：增加配置与配额变更 API 复杂度；用户明确不需要，v0 仅保留全局与模型池上限。
- **允许高优先级抢占在途模型请求**：会浪费已生成内容并引入结果回滚/重放复杂度；保留 Step 边界调度与生命周期/驱动取消作为唯一取消来源。
- **保留有界重试/持久化可重试失败**：有界重试会提前终止瞬态错误恢复，持久化每次可重试失败会膨胀 append-only 日志；采用无限重试 + 仅内存重试状态，接受重启后重置并从检查点重跑的取舍。
- **异步/后台删除或等待在途 Step 完成后 tombstone**：会留下可调度窗口或阻塞 RPC；采用单一事务提交全部 tombstone 并立即收敛调度器与在途请求。
- **超时同时取消子线程**：会把父等待超时升级为子树强制终止；用户明确超时只结束该次等待，子线程继续运行。

## 后果

- 取代 ADR-0004：保留“模型请求才是并发槽、工具/等待不占槽、Step 边界、固定取消来源”的槽位核心，但替换其优先级类别、防饿死与 Bot 配额决策。ADR-0004 正文不改，仅状态行标记被本 ADR 取代。
- 调度器需维护等待关系双向结构与递归优先级重算/重排，内核需在生命周期事务后清理等待边与取消在途请求；调度队列、等待边与重试状态均不持久化，重启从事件日志重建。
- 可重试错误不进入事件日志/投影，调试仅能看到内存最后错误；重启后模型可能重复计费重跑（既有可接受取舍）。
- 后续 WP 必须以真实测试覆盖 `INV-SCHED-1..5`、`INV-THREAD-5` 以及等待关系双向维护、多级继承、重排保留 wake 序号、超时恢复、递归强制终止清理等待边与释放槽位。
