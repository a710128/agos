# ADR-0013: M2 调度优先级、并发配置、重试与强制终止

- 状态：accepted（2026-12-28）
- Supersedes：ADR-0004
- 规范位置：[`../architecture/scheduler.md`](../architecture/scheduler.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、`../architecture/models.md`、[`../architecture/kernel.md`](../architecture/kernel.md)、[`../architecture/threads.md`](../architecture/threads.md)

## 背景

ADR-0004 保留了“模型请求占用并发槽、工具与等待不占槽、Step 边界”的核心，但旧的三类优先级、防饿死、Bot 配额与取消策略无法满足 M2 的确定性调度、可配置重试、用户中断/转后台、强制终止与崩溃恢复要求。v0 不做向前兼容，配置与事件 schema 一次到位；实现需按 opencode 最新实现对齐中断/后台/inbox/重试语义，并保留 Agos 的事件日志可重建、确定性与时序安全。

## 决策

M2 调度采用 0–255 数字优先级、双向等待关系与递归有效优先级继承、全局与模型池并发上限（无 Bot 配额；`max_queued_turns` 仅计调度就绪队列、重试等待队列无大小限制）、同级按唤醒序号先到先服务且不抢占、用户中断（立即返回异步结算）、前台可后台工具转后台、递归强制终止与可配置重试/恢复，并新增 Agos 扩展的 `wait` 模型工具，取代 ADR-0004 的调度细节；具体规则、重试/恢复边界、fork 前缀保持、后台任务归属与未来上下文压缩强制契约以 [`../architecture/scheduler.md`](../architecture/scheduler.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/models.md`](../architecture/models.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/tools.md`](../architecture/tools.md) 与 [`../architecture/kernel.md`](../architecture/kernel.md) 为准。

## 考虑过的替代方案

- **三类优先级 + 防饿死/aging + Bot 配额**：需要额外参数与公平算法，用户明确不担心饥饿且不需要 Bot 并发配额。
- **抢占在途模型请求**：损失已生成内容与引入回滚复杂度；改为不抢占，仅生命周期/用户中断/驱动自身超时取消。
- **固定有界重试（如 10 次/3 次）或持久化重试计划**：不符合“默认无限、全部可配”的要求，持久化重试会膨胀日志；接受重启重置并从检查点重跑。
- **中断等待结算完成后再返回 / 等待超时转为后台**：与用户确认的 opencode 最新实现默认语义不符（立即返回异步结算；前台工具调用无隐式等待超时（显式 `wait` 支持 `timeout_ms`），执行超时由工具工作自身终止）。
- **重启时恢复子线程（opencode 的子线程恢复逻辑）**：用户明确子线程不恢复；统一按过期未完成清理并保持可显式操作。

## 后果

- 取代 ADR-0004 的优先级/防饿死/Bot 配额/取消/重试/恢复部分；旧 ADR 正文不改，状态行标记为被本 ADR 取代。
- 调度队列、等待边与重试状态仅存内存、可从事件日志重建；可重试错误不进入事件日志，重启可能重复计费重跑（已接受取舍）。
- 用户中断为立即返回异步结算，返回时持久化取消事件尚未提交；客户端通过订阅/查询观察结算。后续 WP 必须覆盖调度、重试、中断/转后台、递归终止、恢复上限、fork 前缀保持与未来上下文压缩契约测试（见各规范测试计划与 Q-THREAD-1/roadmap）。
