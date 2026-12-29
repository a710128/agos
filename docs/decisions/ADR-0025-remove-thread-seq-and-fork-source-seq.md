# ADR-0025: 彻底删除 thread_seq 与 fork source_seq

- 状态：accepted（2026-12-30）
- Supersedes：ADR-0024
- 规范位置：[`../architecture/protocol.md`](../architecture/protocol.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/kernel.md`](../architecture/kernel.md)
- 相关旧决策：ADR-0017、ADR-0022、ADR-0024（正文保持不变；本 ADR 取代 ADR-0024，并承接 ADR-0017/ADR-0022 残留的 `thread_seq` 条款）

## 背景

ADR-0022/ADR-0024 保留 Thread 本地 `thread_seq` 作为进程/连接内实时事件顺序号，并让 `copied_from.source_seq` 记录源 Thread 的该序号。但客户端订阅已经是 volatile 实时流 + 权威快照对账，不提供跨重连/跨重启游标，`thread_seq` 没有带来额外保证；同时 Thread 在内存中用本地 `thread_seq` 记录中断/消息位置，恢复时又用 storage 全局 `seq` 填充同一批比较字段，形成两套序号混用的隐蔽耦合，并诱发恢复时重新合成 `thread_seq` 的负担。fork 的 `source_seq`/boundary 也只为已删除的序号服务。v0 不做历史兼容，用户决定彻底删除 `thread_seq` 及 fork 的 `source_seq`。

## 决策

事件信封、原始实时事件外层、fork 标记与 payload 不再携带任何事件级/线程级序号：volatile 实时顺序只由同一订阅/连接内推送顺序（FIFO 单飞投递 + NDJSON 保序）与事件自身语义（`turn_id`/`reply_message_id`/`block_index`、`message_id`、`call_id` 等）保证；`copied_from` 仅保留 `{source_thread_id}`，`thread.forked` 保留 `source_thread_id`、`referenced_background_jobs` 与 `copied.event_count`；fork 复制事件的唯一性/幂等/结构校验改用 `copied_from` 标记、事件顺序与既有业务 ID 约束。恢复/中断/续跑关系只依据有序持久事件与消息/ turn 身份判定，不再跨域比较序号。细节见 [`../architecture/protocol.md`](../architecture/protocol.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/threads.md`](../architecture/threads.md)。

## 考虑过的替代方案

- **保留进程内 `thread_seq` 并修复混用（ADR-0024 原方案）**：`thread_seq` 仍不提供跨重连/跨重启保证，却需要在协议、信封、fork、测试中处处携带并制造与 storage 全局 `seq` 的边界问题；用户选择彻底删除，不选。
- **让 Thread 使用 storage 全局 `seq` 做恢复/中断比较**：Thread 不访问 storage、不等待落盘，跨层暴露全局序号会破坏 crate 边界与异步持久化语义；改为从有序事件与业务身份推导关系，不选。
- **保留 `copied_from.source_seq`、`thread.forked.boundary` 或 `first/last_source_seq`**：这些字段只描述已删除的 `thread_seq`，保留即为无源数据；改为 `copied_from` 来源标记 + `copied.event_count` 摘要，不选。
- **为实时事件引入新的 epoch/事件序号/持久游标**：客户端已经采用 volatile 流 + 权威快照对账；新增序号/游标只会增加协议表面，不选。

## 后果

- domain 信封/原始信封/批次、`v0.thread.event` 外层、Thread 本地计数器、fork 复制标记与 payload 删除全部 `thread_seq`/`source_seq` 字段；storage 删除 `copied_from_source_seq` 列/唯一索引与 `fork_state`/`fork_records` 的 `source_seq`，恢复不再合成序号。
- fork 保留只读来源标记 `copied_from:{source_thread_id}` 与真实边界摘要 `copied.event_count`；`<agos_forked>` 文本与 metadata 删除 `source_seq`；复制去重依赖 copied 标记 + 顺序 + `(thread_id, message_id)`/dedup 等业务约束。
- Thread 恢复/中断/续跑判断改用有序持久历史事件与 `message_id`/`turn_id` 关系，删除 `message_first_seqs`/`resume_max_seqs`/`latest_interrupt_seq` 混合序号字段；storage 内部全局 `seq` 仅作为 storage 落库排序/查询/投影内部事实。
- ADR-0024 状态行改为 `superseded by ADR-0025`，ADR-0022 状态行补充其 `thread_seq` 条款由 ADR-0025 进一步取代；正文保持历史原文。
