# ADR-0013: M2 调度优先级、并发配置、重试与强制终止

- 状态：accepted（2026-12-28）
- Supersedes：ADR-0004
- 规范位置：[`../architecture/scheduler.md`](../architecture/scheduler.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/models.md`](../architecture/models.md)、[`../architecture/kernel.md`](../architecture/kernel.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/protocol.md`](../architecture/protocol.md)

## 背景

ADR-0004 冻结了“以模型请求为单位的并发槽”与“工具/等待不占槽”的槽位核心，但其余调度细节（旧的三类优先级、防饿死、Bot 配额、取消策略、配置与观测）仍是待定问题。M2 需要可实现的确定性调度、可配置重试/退避、崩溃与重启恢复边界、多 Bot 并行、用户中断/后台化与强制终止语义；同时 v0 不做向前兼容，配置与事件 schema 一次到位。用户补充要求等待关系双向维护、优先级递归重算与等待超时/强制终止行为明确；后续确认 P1-P3 按最新 opencode V2（origin/v2 46172108）对齐中断/后台/inbox/retry/recovery 语义，并保持 Agos 的确定性、事件日志可重建与违反项差异。

## 决策

M2 采用 0–255 数字优先级（0 最高，默认 Bot 128，根 Thread 继承 Bot，子线程可指定更低优先级）、`waiting_on`/`waiters` 双向等待关系与递归有效优先级继承（数值取最小并在关系/祖先优先级变化、后台化、中断/终止时重排，不抢占在途请求）、全局 + 有序首匹配模型池并发上限（`0` 为不限、无 Bot 配额、嵌套 TOML）、同级按 wake 序号 FIFO 且不做 aging/防饿死、每 Thread 至多一个调度 turn 且全局排队上限 `max_queued_turns` 默认 1024（超限 `thread.send` 返回 `-32004 quota_exceeded retryable=true`）、全局内存重试等待队列与 `[retry]` 可配置重试/退避（`max_retry_attempts`/`max_timeout_retries` 默认 `-1` 无限，`0`=不重试、`N`=首次后最多 N 次；`initial_delay_ms=2000`、`backoff_multiplier=2`、`max_delay_ms=10000`、`jitter_fraction=0.20`、`retry_after_max_ms=900000`；确定性 `hash(turn_id,r)` jitter；可重试错误与重试计划不持久化、重启从最后检查点重置，耗尽写 `retry_exhausted`）、`v0.thread.interrupt`（fire-and-forget 返回 `{interrupted}`、递归活跃后代、保留 inbox/历史、异步写 `cancelled` 终态与 `execution.interrupted`，`resume=true` 仅唤醒可 promote 的 steer，不自动续跑）、`v0.thread.background`（阻塞 foreground backgroundable 工具转后台、解除等待边/还原优先级、synthetic 通知）、以及经生命周期操作触发的递归强制终止（立即提交 cancelled 终态与 tombstone、清理等待边、释放槽位、取消在途请求/Job 并忽略迟到结果）；等待不再有“等待超时转后台”语义，foreground 等待无 wait timeout，只由完成/中断/终止/background 解除。重启恢复仅对 top-level 未终止且未被用户中断的 turn 注入 restart continuation synthetic 并自动续跑，最多 `[recovery].max_restart_resume_attempts`（默认 10）次，超限写 `resume_exhausted`；子线程不 resume。细节以 `scheduler.md`、`persistence.md`、`models.md`、`kernel.md`、`threads.md` 为准。`agos-scheduler` 作为纯策略库（仅依赖 `agos-domain` + `std`）承载内存队列/计数/等待关系/指标，可由 storage 重建；`SchedulerMetrics` 经 `v0.scheduler.metrics` 与 `agos scheduler metrics` 观测。Fork 设计必须以 KV/prefix cache 复用为一等目标（复制前缀模型投影与 source fork 时点一致、新增取消结果/fork 提示 tail-only、`thread.forked` 不渲染）；后台 Job 归属 source 不随 fork/compaction 复制或迁移，通知只回 source；M2 不实现 compaction，以 TODO(M-compaction) 强制契约约束未来压缩的 active-background snapshot 与测试。

## 考虑过的替代方案

- **沿用三类优先级与防饿死/aging/最小份额**：需要额外参数与公平队列算法，且用户明确不担心饥饿；改为数字优先级 + 同级 wake 序号 FIFO 更简单确定。
- **保留 Bot 并发配额**：增加配置与配额变更 API 复杂度；用户明确不需要，v0 仅保留全局与模型池上限。
- **允许高优先级抢占在途模型请求**：会浪费已生成内容并引入结果回滚/重放复杂度；保留 Step 边界调度、用户中断与生命周期/驱动取消。
- **保留有界固定重试（V2 10 次/3 次）或把重试计划持久化**：固定上限不符合用户“默认无限重试、全部可配”的要求；持久化每次可重试失败/重试计划会膨胀 append-only 日志，故 Agos 刻意不持久化（与 V2 `session.retry.scheduled` 不同），接受重启后重置并从检查点重跑。
- **中断等待完成后返回（await settlement）**：最新 V2 默认 fire-and-forget 以避免慢 finalizer 阻塞；Agos 采用立即返回 + 异步结算 `cancelled`/`execution.interrupted`，内部保留 awaitSettlement 能力。
- **等待超时后转为后台并返回工具结果**：最新 V2 无此模型工具语义（仅 shell 执行超时杀工作）；用户确认 P2 保持 V2，因此无 wait timeout，只有执行超时与用户显式 `thread.background`。
- **异步/后台删除或等待在途 Step 完成后 tombstone**：会留下可调度窗口或阻塞 RPC；采用单一事务提交全部 tombstone 并立即收敛调度器与在途请求。
- **重启时 resume 子线程（V2 subagent 10 次逻辑）**：用户明确子线程不 resume；子线程按普通 stale 清理关闭 cancelled、保持 active 供后续显式操作，避免崩溃循环与隐式续跑。

## 后果

- 取代 ADR-0004：保留“模型请求才是并发槽、工具/等待不占槽、Step 边界、固定取消来源”的槽位核心，但替换其优先级类别、防饿死、Bot 配额与取消/重试/中断/恢复语义。ADR-0004 正文不改，仅状态行标记被本 ADR 取代。
- 调度器需维护等待关系双向结构与递归优先级重算/重排；内核需在生命周期事务/中断结算后清理等待边、取消在途请求并异步写 `cancelled`/`execution.interrupted`；调度队列、等待边、内存重试状态均不持久化，重启从事件日志重建。
- 可重试错误不进入事件日志/投影，调试仅能看到内存最后错误；重启后模型可能重复计费重跑（既有可接受取舍）。
- 中断返回与持久化结算之间存在异步窗口：RPC 返回 `interrupted=true` 时 `cancelled` 事件尚未提交；客户端以订阅事件/`thread.get`/`thread.inbox` 观察最终结算。
- 后续 WP 必须以真实测试覆盖 `INV-SCHED-1..5`、`INV-THREAD-5` 以及等待关系双向维护、多级继承、重排保留 wake 序号、后台化/中断/递归强制终止清理等待边与释放槽位、中断 fire-and-forget 结算、重启 10 次恢复上限与 child 不 resume、重试配置/耗尽边界；fork/background 侧需覆盖完整历史拷贝、pending inbox 不复制、尾部 cancelled、fork 提示/active ledger 空/source 通知隔离、fork replay 幂等与 prefix-preserving 公共前缀测试，以及 Q-THREAD-1/roadmap 中 TODO(M-compaction) 完成条件。
