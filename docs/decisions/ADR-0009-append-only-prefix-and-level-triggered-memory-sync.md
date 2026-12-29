# ADR-0009: Append-only 前缀稳定性与 level-triggered 记忆变更同步

- 状态：superseded by ADR-0020（部分取代：仅归属与持久化部分被细化/取代，隔离/单写者/append-only/level-triggered 同步语义继续有效）
- Supersedes：ADR-0002
- 规范位置：[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/memory-store.md`](../architecture/memory-store.md)、[`../architecture/memory-retrieval.md`](../architecture/memory-retrieval.md)、[`../architecture/models.md`](../architecture/models.md)、[`../architecture/persistence.md`](../architecture/persistence.md)

## 背景

模型调用需要利用 KV cache，但 Thread 长期运行、记忆持续变化，而每个空闲 Thread 又不应因每次记忆写入而不断累积 inbox 通知或触发唤醒。每个 Thread 在下次唤醒时又必须知道自身上次同步后记忆发生了什么变化，同时检索模型需要看到变更摘要以决定如何读取记忆。逐变更广播会在不活跃 Thread 上堆积状态，改写历史前缀则会破坏 cache 与审计一致性。

## 决策

记忆写入 commit 后仅推进 Bot 记忆修订号并保留可计算 diff 的变更历史；每个 Thread 只持久化 `last_memory_revision`，在下一次唤醒、事前检索 fork 之前按需追加恰好一个不可变的 `MemoryChangeBlock`，并按变更规模做三档降级。Canonical thread history 保持 append-only，已提交前缀的模型投影必须字节/token 稳定，只有显式压缩可以改变旧前缀。具体规则与约束见 `threads.md`、`memory-store.md`、`memory-retrieval.md`、`models.md` 与 `persistence.md`。

本 ADR 取代 ADR-0002 中“通过不唤醒的持久 inbox 广播记忆变更”的决策；Bot 级逻辑隔离、Markdown 文件与唯一 maintainer 单写者结论保持不变。

## 考虑过的替代方案

- **per-change inbox 广播**：每次变更给每个 Thread 入队通知，不活跃 Thread 会累积大量状态，且难以把多次变更合并成一次稳定 diff。
- **每次唤醒注入完整记忆正文**：上下文与注意力成本高，且使记忆块随内容大幅变化，不利于稳定前缀。
- **总是输出完整 diff**：大规模整理或重提取时 diff 可能巨大且无法安全计算，需要降级到文件列表或失效通知。
- **改写 Thread 历史或重排前缀以插入记忆块**：破坏 append-only 审计与 KV cache 前缀稳定性；ModelDriver 只能在当前请求中做显式、确定性的投影。
- **在 system prompt 顶部插入动态记忆**：每次记忆变化都会使整个缓存前缀失效，因此动态块固定在 Thread 尾部，稳定说明才放置于 system prompt。

## 后果

- 不活跃 Thread 不产生逐变更通知，只有下次唤醒时一次同步；`last_memory_revision` 成为可重放的派生状态。
- 记忆变更块与同步事件需要可重建的变更历史与三档降级阈值配置（阈值留待 Q-MEM-7）。
- 稳定前缀投影成为跨 ModelDriver 的硬约束（INV-THREAD-8、INV-MODEL-3），协议适配需要确定性渲染。
- 显式上下文压缩成为唯一允许改变旧前缀投影的操作。
