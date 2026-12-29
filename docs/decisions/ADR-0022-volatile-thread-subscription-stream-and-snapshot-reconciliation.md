# ADR-0022: Thread 订阅采用 volatile 实时流与权威快照对账

- 状态：superseded by ADR-0024（部分取代：仅 `thread_seq` 重启续接与 storage 持久化/校验部分；其 `thread_seq` 条款进一步由 ADR-0025 取代；volatile 实时流与权威快照对账继续有效；正文保持不变）
- Supersedes：ADR-0017
- 规范位置：[`../architecture/protocol.md`](../architecture/protocol.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/kernel.md`](../architecture/kernel.md)
- 相关旧决策：ADR-0017（本 ADR 部分取代/细化其客户端原始 Thread 订阅流的 cursor/after_seq/重放部分；统一 subscribe、最佳努力异步持久化与 `thread_seq` 每事件分配等其余语义继续有效；ADR-0017 仅更新状态行，正文保持不变）

## 背景

ADR-0017 将客户端订阅直接挂接 Thread 原始事件流并采用 `thread_seq` 排序与 storage 尽力重放，同时把跨重启流身份/游标语义留作 `Q-PROTO-6`。由于持久化是最佳努力异步的，已发布未落盘事件不保证可重放，重放与实时切换、缺口、跨重启游标/epoch 语义会带来持续复杂度却仍需权威查询兜底。用户最终决定参考 opencode V2 的 volatile 实时事件流 + 权威快照对账：订阅只负责连接期间的实时推送，断连/重启后由客户端重新拉取权威快照对账，不提供跨重连增量或游标。

## 决策

`v0.thread.subscribe` 只建立 Thread 原始 volatile 实时事件流（注册仅返回 `{subscription_id, thread_id}`，不返回 cursor、不接受 after_seq、不发送 replay_complete、不从 storage 重放历史、不引入 epoch/timeline）；`thread_seq` 仅作为连接内实时定序/流式块/调试序号而非跨重连/跨重启游标；断连/慢消费者/队列满断开该订阅/连接，客户端以 `thread.get`/历史/inbox 权威快照对账，关闭 `Q-PROTO-6`。具体契约与客户端流程见 [`../architecture/protocol.md`](../architecture/protocol.md) 与 `INV-PROTO-4`。

## 考虑过的替代方案

- **保留 cursor/after_seq + storage 尽力重放（ADR-0017 原方案）**：异步持久化允许未落盘缺口，重放与实时切换及跨重启游标仍需客户端权威对账，复杂且收益有限；改为 volatile 流 + 快照对账。
- **引入 epoch/timeline 显式失效边界（原 Q-PROTO-6 选项 A）**：可检测旧游标，但需维护流身份/持久水位与额外协议字段；用户选择更简单的 volatile 模型，不引入 epoch/timeline。
- **强制 `thread_seq` 跨重启全局不复用（原选项 B）**：需要持久水位/预留序列，且仍无法补齐断线丢失事件；不选。
- **客户端只消费已持久事件或等待 storage ack**：与最佳努力异步持久化、不等待 storage 决策冲突；不选。
- **仅删除 after_seq 但保留 replay_complete/epoch 占位**：残留无意义协议表面并误导客户端以为可续传；v0 不做历史兼容，直接移除。

## 后果

- 协议删除 cursor/after_seq/replay_complete/epoch/timeline 与 storage 历史重放接线；`v0.thread.subscribe` 只返回 `{subscription_id, thread_id}`；`thread_seq` 保留为实时定序号；Thread 重启恢复后从已持久最大 `thread_seq` 严格 +1 续接（仅可能复用未落盘尾部序号），客户端仍不得当跨重连/跨重启游标。
- 客户端必须按 subscribe 并缓冲实时事件→拉取权威快照（`thread.get`/历史/`inbox`）→快照基线对账并应用缓冲事件→后续增量的流程使用；断线/重启重新 subscribe + 重新拉快照（不携带旧 cursor/after_seq），断线期间事件可能丢失，不承诺增量补齐。
- storage 异步最佳努力持久化仅用于重启恢复/历史查询/审计，不承担客户端断线续传；慢/满订阅断开不阻塞 Thread 或其他订阅者。
- `Q-PROTO-6` 已关闭并保留已解决编号供历史引用；ADR-0017 状态行更新为部分被本 ADR 取代，正文保持历史记录；旧 after_seq/replay/跨重启游标测试在 S2/S7 迁移清单改写。
