# ADR-0010: Bot / Thread 所有权与级联生命周期

- 状态：superseded by ADR-0015
- 规范位置：[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/protocol.md`](../architecture/protocol.md)

## 背景

v0 需要清晰、可恢复的 Bot 与 Thread 生命周期，但暂停、归档与后台清理策略会引入额外状态机与恢复分支。子线程由父 Thread 创建后若无明确所有者，父级终止时容易残留无主执行者；若删除直接物理抹除，又会丢失审计与只读历史。Bot 创建时记忆维护线程的存在也需要与 Bot 生命周期绑定。

## 决策

Bot 生命周期由人类/客户端驱动，v0 只支持创建与删除；Thread 运行生命周期只保留 Active 与 Terminated（其余为调度器派生阶段），不提供 suspend/archive。用户/客户端从 Bot 创建的 Thread 归该 Bot 所有，从已有 Thread 创建的子线程归父 Thread 所有；拥有者终止/删除必须递归级联全部后代且不留孤儿。Bot 删除级联全部 Thread 并使记忆命名空间不可访问，事件日志保留 tombstone 与只读历史，物理清理推迟。维护线程由 Bot 拥有并随 Bot 生命周期创建/删除。具体对象语义见 `threads.md`，事件与持久化见 `persistence.md`。

## 考虑过的替代方案

- **v0 提供 suspend/resume/archive 状态**：需要额外状态转换、权限与恢复语义，产品价值尚未验证，推迟为后续问题。
- **所有 Thread 都由 Bot 直接拥有**：子线程级联需要跨父级关系追踪，难以保证父子层级终止语义与无孤儿；按创建者归属更直接。
- **手动清理或允许孤儿子线程**：会留下继续消耗槽位的执行者，破坏资源与审计边界。
- **删除时物理清除全部记录**：丢失审计与只读历史，且难以与追加写事件日志一致；采用 tombstone 加后续物理清理更安全。
- **维护线程可独立删除或按需延迟创建**：会破坏“每个 Bot 恰好一个 maintainer”的唯一写者不变量，因此随 Bot 原子创建并绑定生命周期。

## 后果

- 需要追加生命周期事件（tombstone）并支持原子级联，协议生命周期方法属于 M2+（方法命名留待 Q-PROTO-5）。
- 终止后的 Thread 发送必须返回不可重试 conflict；历史保持只读可查。
- 物理清理、归档与暂停/恢复若未来需要，必须新增 ADR 取代本决策。
