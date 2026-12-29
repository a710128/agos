# ADR-0014: M2 工具调用持久化、幂等边界与 at-most-once 恢复

- 状态：superseded by ADR-0018
- 规范位置：[`../architecture/tools.md`](../architecture/tools.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/protocol.md`](../architecture/protocol.md)

## 背景

M2 需要工具幂等底座与 fake 测试工具，但真实工具执行与 MCP 属 M4。opencode 最新实现显示：只有 shell/subagent 是可后台工具（使用 Job），其他工具在 Step 内并发执行普通工具；Job 持久状态使用独立持久化键值标记，后台反馈走持久合成 inbox；shell/subagent 后台崩溃不重跑并取消通知，但 subagent 会自动恢复子线程（Agos 按用户决定不采用）；无模型可调 wait/cancel/status 工具；执行超时终止工作而非等待超时转后台；无独立工具 ledger/幂等键。Agos 需在保留事件日志可重建（`INV-PERSIST-1/2`）与幂等 ledger 的前提下对齐工具/Job/inbox 语义；相关旧决策见 ADR-0003（内容块）、ADR-0007（存储）、ADR-0010/ADR-0015（生命周期）与 ADR-0013（调度/重试）。

## 决策

M2 的工具/Job/inbox/fork/上下文压缩契约以 [`../architecture/tools.md`](../architecture/tools.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/threads.md`](../architecture/threads.md) 与 [`../architecture/protocol.md`](../architecture/protocol.md) 为准：工具调用采用至多一次恢复与幂等 ledger，仅 `fake_shell`/`fake_subagent` 是可后台工具，提供 Agos 扩展的 `wait` 工具（仍不提供 cancel/status），Job/通知状态由事件日志与可重建 ledger 表达，所有改变持久状态的响应/RPC/工具结果先提交 SQLite 事务后返回/发送（失败回滚无部分事件，副作用前意图记录保持先写），用户中断在 RPC 返回前同一写事务同步关闭未终态工具/Job、写取消结果消息与开放 turn 终态/`execution.interrupted`（Job 取消不投递 synthetic 通知），`thread.background` 转换原子事务提交后返回；并发/同刻事件按单写者提交顺序确定、同刻 Job 终态与 wait 超时先查终态；ModelDriver 收到取消尽快返回、槽位在工作线程/驱动实际返回后幂等释放且迟到结果/事件丢弃不写库，fork 完整复制已确定历史并保持前缀且不复制源后台任务，Bot 记忆不受影响，M2 不实现上下文压缩；与 opencode 最新实现的差异（独立 ledger/幂等键、Job ledger 替代键值标记、子线程不恢复、统一 `cancelled`、递归中断与 `wait` 扩展）写入对应规范正文。

## 考虑过的替代方案

- **所有工具都包成后台任务 / 使用等待超时转后台**：与 opencode 最新实现不符，且用户确认保持前台阻塞（无隐式等待超时，显式 `wait` 支持 `timeout_ms`）与执行超时语义；`wait` 仅作为 Agos 扩展的显式模型工具提供，不把所有工具变成后台任务。
- **用不可重建的独立键值标记保存后台恢复状态**：违反 `INV-PERSIST-1/2`；改为事件日志 + 派生 ledger。
- **采用 opencode 的子线程自动恢复**：用户明确子线程不恢复，统一清理并保持可显式操作。
- **M2 直接实现真实工具循环与 MCP**：超出 M2 边界，真实工具/权限/输出限制仍属 M4。
- **至少一次 + 外部幂等键自动重试**：外部工具不保证幂等；M4 仅对显式声明幂等工具预留 `at_least_once`。

## 后果

- 与 ADR-0003/0007/0010/0015 互补而不取代；扩展内容块与 Message metadata，复用单写者事件日志，生命周期 tombstone 与工具/Job 取消共用事务/结算规则（用户中断同步事务关闭顺序与强制终止一致但不写 tombstone）；与 opencode 的差异（独立 ledger/幂等键、Job ledger 替代键值标记、子线程不恢复、统一 `cancelled`）写入规范。
- M2 不引入 `agos-tools`/`agos-mcp` 依赖，fake 工具仅测试支持；后处理崩溃/后台任务不自动重跑，牺牲可用性换取不重复副作用。
- 后续 WP 必须覆盖工具/Job fake 测试、异常重启矩阵、用户中断同步持久化/返回后崩溃不自动恢复/异步取消与槽位最终释放、所有持久状态响应先提交后返回+强杀一致、并发提交顺序与 thread.background 转换窗口、wait 结果/超时先提交且同刻先查终态、阻塞 fake ModelDriver 取消/返回/槽位不超卖/迟到结果丢弃、错误注入尾部稳定不改写旧前缀/fork 前缀缓存一致、fork 完整历史与前缀保持、待补上下文压缩契约测试（`INV-TOOL-1`、`INV-PERSIST-1/2/3/4`、`INV-THREAD-4/8`、`INV-SCHED-2`）。
