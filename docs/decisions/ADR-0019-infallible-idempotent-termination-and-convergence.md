# ADR-0019: 终止/删除操作无错幂等与无事务级联收敛

- 状态：accepted（2026-12-29）
- Supersedes：ADR-0015
- 规范位置：[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/protocol.md`](../architecture/protocol.md)、[`../architecture/scheduler.md`](../architecture/scheduler.md)

## 背景

ADR-0015 确立 `active`/`terminated`/`deleted` 单调生命周期与 deleted tombstone，但规定“级联在同一事务完成”，且协议/实现把终止/删除当作可能返回 not_found/conflict/内部事务错误并可能回滚的操作。用户最终决策要求：thread 删除由 kernel 调用；`terminate` 与 `delete` 这类终止操作要确保**不会报错、不会出错**——无错误返回、幂等、并发安全、总能收敛到终态；kernel 负责编排级联和注册表/资源清理；结合 ADR-0017 不需跨 Thread 单事务，但要定义确定性的级联顺序/最终一致与重启后仍存活的子线程处理。ADR-0015 中生命周期状态集合、单调性、幂等、只读历史与订阅最终事件等语义继续有效。

## 决策

`thread.terminate`、`thread.delete`、`bot.delete` 等终止/删除由 kernel 调用受影响 Thread 编排：合法参数下**无错误返回**（不返回 not_found/conflict/内部错误；目标不存在/已终态按幂等 no-op 返回空 `affected_thread_ids`）、幂等、并发安全（各受影响 Thread 的 per-thread lane 串行执行、kernel 按确定顺序逐个调用）、总能收敛到终态；级联按确定性顺序（`bot.delete` 先 `bot.deleted` 再森林前序；`thread.terminate/delete` 子树前序；同层 `thread_id` 升序）逐 Thread 在 lane 内发送关闭事件与 tombstone 批次，不要求跨 Thread 单 SQLite 事务、不等待 storage 确认、无失败回滚/重载；kernel 立即移除注册表、通知 scheduler 清理队列/等待边/发取消并尽力清理 hooks/资源；重启时按 storage 实际已持久内容收敛：拥有者已持久 tombstone 而后代仍 active/未达同级终态时，kernel 继续对其调用对应 terminate/delete 收敛，不留下可运行孤儿；若尾部事件全部丢失则接受回到操作前状态。状态单调性与 tombstone 可见性规则见 [`../architecture/threads.md`](../architecture/threads.md) 与 [`../architecture/protocol.md`](../architecture/protocol.md)。

## 考虑过的替代方案

- **保留单 SQLite 事务级联 + 失败回滚，并允许终止操作返回错误**：与 ADR-0017 最佳努力持久化及用户“终止操作不会报错、总能收敛”要求冲突；还要求跨 Thread 事务协调协议。
- **终止/删除不存在目标返回 not_found、tombstone 上控制返回 conflict**：把幂等操作变成调用方需处理的错误分支；改为空列表成功，发送/创建冲突错误保持不变。
- **仅做内存级联、不定义重启后子线程收敛**：若进程在级联中途崩溃且部分 tombstone 已持久，重启后可能留下拥有者已删但后代仍活跃的孤儿；改为恢复时按持久 tombstones 幂等收敛。
- **修改 ADR-0015 正文**：违反 ADR 不可变规则；新增本 ADR 并只更新其状态行。

## 后果

- 协议终止/删除方法无操作错误返回，结果仅表达本次内存中实际新转终态的 `affected_thread_ids`；调用方更简单，但不再通过错误区分目标不存在/已终态。
- 级联最终一致：进程内即时清理注册表/调度/等待边；持久层可能短暂落后或丢失尾部批次，重启以已持久状态为准并收敛拥有者终态下的存活后代；跨 Thread 不保证原子全成或全不成。
- 关闭事件与取消终态由各 Thread lane 发布后立即返回，不再有事务失败/回滚/失败重载路径；旧“同事务级联”“终止返回 not_found/conflict”“事务失败回滚”的测试在 S2/S3/S7 改写。
- ADR-0015 状态行改为 `superseded by ADR-0019`，正文保持历史记录；生命周期状态/单调性/只读历史/订阅最终事件语义保留。
