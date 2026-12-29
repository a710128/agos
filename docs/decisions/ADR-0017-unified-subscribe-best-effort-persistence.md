# ADR-0017: 统一 subscribe、最佳努力持久化与客户端原始 Thread 流

- 状态：superseded by ADR-0022（部分取代：仅客户端原始 Thread 订阅流的 cursor/after_seq/重放/replay_complete/epoch 部分被细化/取代；统一 subscribe、最佳努力异步持久化、Thread 每事件分配 thread_seq 与其余语义继续有效；正文保持不变）
- Supersedes：ADR-0013
- 规范位置：[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/protocol.md`](../architecture/protocol.md)、[`../architecture/scheduler.md`](../architecture/scheduler.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/kernel.md`](../architecture/kernel.md)

## 背景

为解决旧契约“所有改变持久状态的响应/工具结果必须在 SQLite 事务提交成功后才返回、失败回滚无部分事件、多 Thread 单事务级联、跨 Thread prepare/commit、storage ack 水位与失败重载”带来的复杂性与耦合，用户最终决策是**舍弃事务性、换取架构与设计简化**：storage 失败/确认不是核心问题；Thread 状态更新/事件发布后立即返回调用方，不等待 storage 确认；不做 ack 水位、不做跨 Thread 原子 prepare/commit、不做事务失败回滚/重载。同时需要统一订阅接口（storage/client/bot/指标同一套事件流）、Thread 间并行/Thread 内串行/Step 内工具并行，以及客户端直接接 Thread 原始事件流（按 Thread 本地 `thread_seq`，事件可能先于落盘）。ADR-0013 中关于响应前事务提交、中断同步事务持久化、跨 Thread 事务/旧调度宿主的表述与新决策冲突，因此整体取代并保留其中仍有效的调度策略决策（优先级、槽位、重试、等待边、不抢占、调度核心纯策略边界等，已在规范正文继续有效）。

## 决策

Thread 作为唯一事件源，所有订阅共享 `agos-domain` 定义的事件类型/信封/订阅契约；Thread 在 lane 内更新状态并发布有序事件批次后立即返回，不等待 storage；storage 是普通异步订阅者，尽力以单批 SQLite 事务持久化，接受意外重启丢失尚未落盘的尾部事件；不做响应前提交/失败回滚/无部分事件/跨 Thread 单事务/ack 水位/failure reload；client 订阅直接消费原始 Thread 流并用 `thread_seq` 排序与尽力重放（可能先于落盘、允许缺口）；Thread 采用 per-thread 串行 lane + Thread 间并行 + Step 内工具并行，scheduler 仍为纯策略并直接向 Thread 提供 `SchedulerApi`，宿主线程与全局定时线程留在 kernel。具体规则见 [`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/protocol.md`](../architecture/protocol.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/scheduler.md`](../architecture/scheduler.md) 与 [`../architecture/kernel.md`](../architecture/kernel.md)。

## 考虑过的替代方案

- **保留响应前等待 storage 订阅者确认 + 失败重载 Thread（原推荐 A）**：保留旧外部时序但引入 ack 水位、阻塞响应、failure reload 与复杂错误路径，违背用户“舍弃事务性换简化”的最终决策。
- **Thread 在 storage 确认前绝不更新内存（B）**：等价于把同步提交塞回 Thread 操作链，需要两阶段 apply/回滚与跨 lane 阻塞，复杂度最高。
- **跨 Thread 原子 prepare/commit + 单 SQLite 事务**：会要求 Thread 准备/提交接口与协调器锁协议，且与“不等待 storage/无事务性”目标冲突；改为各 Thread 独立有序批次 + kernel 确定性级联/重启收敛。
- **客户端只发送已提交事件（经 storage 确认或全局 seq 适配）**：需要 kernel 等待/映射与另一套序号；用户明确选择选项 B 原始 Thread 事件流（`thread_seq`、可能先于落盘），自由重设计协议且不考虑历史兼容。
- **每 Thread 常驻线程/全局大锁**：无法支撑多 Thread 并行扩展；改为共享线程池排空 per-thread 串行 lane。
- **继续使用旧 ADR-0013 的完整契约并打补丁**：旧文本包含多处冲突的提交/事务保证，会与规范矛盾；按 ADR 不可变规则新增本 ADR 并取代 ADR-0013（保留仍有效的调度策略细节于现行规范）。

## 后果

- **明确接受意外重启丢失最近尚未落盘的尾部消息/事件**：响应/客户端推送可能先于持久化被看到，崩溃重启后状态回到最后已持久批次；不承诺跨 Thread 事务一致性、不提供 storage ack/回滚/failure reload。
- 恢复仅基于 storage 实际已持久内容；已持久终态不重复执行副作用、恢复次数上限、恢复不重复交付/消费等已持久语义保留；旧测试中的“响应先提交后返回/失败回滚/返回后 SIGKILL 状态一致/多 Thread 单事务”断言退役并需在 S2/S3/S7 改写。
- 协议订阅改用 Thread 本地 `thread_seq`，不再暴露全局 seq；客户端必须容忍缺口与已见未落盘事件消失并通过权威查询对账。
- storage 仍是唯一 SQLite 写者与已持久状态重建来源，但写失败/滞后不阻塞 Thread；调度策略核心、等待边、优先级、重试与槽位语义保持。
- ADR-0013 状态行改为 `superseded by ADR-0017`，正文保持历史记录。
