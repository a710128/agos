# ADR-0015: Thread 生命周期状态与 deleted tombstone 澄清

- 状态：superseded by ADR-0019
- Supersedes：ADR-0010
- 规范位置：[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/protocol.md`](../architecture/protocol.md)

## 背景

ADR-0010 写明 Thread 运行生命周期只保留 Active 与 Terminated，但 M2 已确认生命周期操作包含 `thread.terminate` 与 `thread.delete`，Thread 终态 status 为 `active` / `terminated` / `deleted`，并存在 `thread.deleted` tombstone；Bot 删除级联对旗下尚未删除的 Thread 写 `thread.deleted`。旧表述与现行规范及协议 DTO 必填 `status` 冲突，需要按 ADR 不可变规则澄清/取代相关部分，旧 ADR 正文不改。

## 决策

Thread 生命周期与可见状态为 `active`、`terminated`、`deleted`，单调转移为 `active → terminated → deleted` 或 `active → deleted`，禁止降级；`thread.terminate` 级联写 `thread.terminated`，`thread.delete` 与 `bot.delete` 级联写 `thread.deleted`（`terminated` 可升级为 `deleted`），重复操作幂等且不追加事件，级联在同一事务完成、历史只读保留；具体行为与事件以 [`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/persistence.md`](../architecture/persistence.md) 与 [`../architecture/protocol.md`](../architecture/protocol.md) 为准。ADR-0010 中关于所有权、级联、无 suspend/archive、维护线程随 Bot 生命周期、物理清理推迟的其余决策继续有效。

## 考虑过的替代方案

- **维持仅 Active/Terminated 两态**：无法表达 `thread.delete`/`bot.delete` 与 `thread.deleted` tombstone 及协议必填 `status=deleted`，与已确定生命周期操作冲突。
- **新增独立 deleted 状态但允许降级或重复 tombstone**：破坏状态单调性与幂等语义，可能导致订阅/历史重放歧义。
- **修改 ADR-0010 正文**：违反 ADR 不可变规则；采用新增 ADR 并只更新旧 ADR 状态行。

## 后果

- ADR-0010 状态行标记为被本 ADR 取代，正文保留历史记录；Thread/Bot 生命周期规范、协议 `status` 与事件均以 `active`/`terminated`/`deleted` 为准。
- 后续实现与测试需覆盖 terminate/delete 级联、幂等空列表、`terminated → deleted` 升级、`deleted` 不降级、只读历史与订阅最终事件（`INV-THREAD-6/9`、`INV-PERSIST-5`）。
