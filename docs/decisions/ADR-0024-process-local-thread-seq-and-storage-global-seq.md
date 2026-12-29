# ADR-0024: Thread 事件序号进程内定序与 storage 内部全局序号隔离

- 状态：superseded by ADR-0025
- Supersedes：ADR-0022（仅取代其 `thread_seq` 重启严格续接与 storage 持久化/校验部分；volatile 实时流、权威快照对账与无 cursor/after_seq/replay_complete 等其余决策继续有效）
- 规范位置：[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/protocol.md`](../architecture/protocol.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/kernel.md`](../architecture/kernel.md)
- 相关旧决策：ADR-0017、ADR-0022（正文保持不变）

## 背景

ADR-0017/0022 将 `thread_seq` 作为 Thread 本地实时定序号，但要求 Thread 重启后从已持久最大 `thread_seq` 严格 +1 续接，并让 storage 以 `(thread_id, thread_seq)` 作为唯一幂等键。既然客户端 volatile 流不提供跨重连/跨重启重放，storage 也不承担断线续传，这一续接/唯一键语义只会把 storage 与 Thread 的进程内定序耦合起来，制造两套序号冲突和恢复负担。用户最终决定简化：`thread_seq` 纯粹是进程/连接内实时定序号，重启可重置；storage 只使用自身内部全局 `seq`。

## 决策

`thread_seq` 仅用于进程/连接内实时事件排序、流式块排序与调试，Thread 重启可从起始序号重新计数；storage 不保存、不校验、不将其作为唯一键、幂等键或恢复续接依据；storage 只用内部全局 `seq` 做落库排序、查询和投影重建。`copied_from.source_seq` 记录源 Thread 的进程内 `thread_seq`（不是 storage 全局 `seq`），storage 只做 fork 结构/顺序/幂等校验，不按全局事件日志行号校验该值。细节见 [`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/protocol.md`](../architecture/protocol.md)、[`../architecture/threads.md`](../architecture/threads.md)。

## 考虑过的替代方案

- **保留重启从持久最大 `thread_seq` +1 续接与 `(thread_id, thread_seq)` 唯一键（ADR-0017/0022 原方案）**：需要 storage 保存/校验实时序号并在恢复时回填续接点；与 volatile 不重放、storage 不承担续传的定位冲突，增加两套序号与跨层耦合，不选。
- **引入 epoch/timeline 或全局持久序号**：客户端已采用权威快照对账，额外流身份/持久水位不带来可重放保证；增加协议表面，不选。
- **让 storage 继续用 `thread_seq` 作幂等键**：Thread 重启或恢复重排后可能与旧序号冲突，且重复投递不应由实时序号判定；改为 storage 单订阅者单飞有序投递 + 内部全局 `seq`，不选。
- **把 `copied_from.source_seq` 当作 storage 全局 `seq`**：Thread 无 storage 序号访问能力，且 fork 业务归 Thread；改为源 Thread 本地 `thread_seq`，storage 不跨层校验。

## 后果

- 架构规范删除 `thread_seq` 重启严格续接、storage 保存/校验 `thread_seq` 与 `(thread_id, thread_seq)` 幂等键规则；`thread_seq` 每事件分配（durable/ephemeral 同流占用）且仅进程内/连接内定序，重启可重置；恢复重建的历史事件在进程内重新获得本地定序。
- storage 只以内部全局 `seq` 排序/查询/重建；异步持久化单订阅者单飞有序投递、不重试/不重交付，不依赖 `thread_seq` 幂等。
- `copied_from.source_seq` 统一为源 Thread 本地 `thread_seq`；storage 校验 fork 结构与顺序，不把该值映射到全局 `event_log.seq`。
- ADR-0022 仅状态行标记为被本 ADR 部分取代、正文保持历史原文；旧 `thread_seq` 续接/幂等测试在 S2b/后续迁移中删除或改写。
