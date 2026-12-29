# ADR-0018: Thread Hook、工具 waitability 与 agos-tools 扩展包

- 状态：superseded by ADR-0023（部分取代：仅关闭 Q-TOOL-5 并补充缺失/改名工具失效注记；waitability 不持久化、工具 hooks 与其余语义继续有效；正文保持不变）
- Supersedes：ADR-0014
- 规范位置：[`../architecture/tools.md`](../architecture/tools.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/protocol.md`](../architecture/protocol.md)

## 背景

旧 M2 实现把具体工具（`fake_*`/`wait`/shell/subagent/Job 等）放在 kernel 测试支持中并计划 M4 才创建 `agos-tools`；Thread 若直接承载这些具体工具会随工具种类膨胀，kernel 也承担大量工具编排。用户最终决策要求：Thread 包只保留通用工具调用生命周期 + waitable/non-waitable 抽象 + hook 机制，不写任何具体工具名；具体工具/Job/wait/subagent/fake 运行时迁到独立 `agos-tools` 扩展包并通过 hook 注入；所有未来扩展（工具、memory 等）走 hook；工具 waitability 不持久化，能否等待只看当前注册的工具并按工具名匹配；同时继承 ADR-0017 的最佳努力持久化（移除 ADR-0014 中“响应/工具结果先提交 SQLite 事务后返回、失败回滚、等待结果先提交”等事务性契约）。ADR-0014 中工具至多一次恢复、幂等 ledger、fake 语义、Job/通知/等待规则等仍有效的细节由现行规范保留。

## 决策

`agos-thread` 仅定义 `ToolWaitability { Waitable, NonWaitable }`、`ToolSpec`、通用工具调用记录/生命周期与 hooks（`ContextHook`/`ToolHook`/`LifecycleHook` 等），不包含具体工具名/Job/wait/subagent/memory；`agos-tools` 扩展包承接工具运行时、Job/wait/subagent/fake（`test-support` feature）与工具执行端口，经 hooks 注入并只依赖 thread/scheduler/model/domain/serde_json；工具能否等待按当前注册表工具名匹配、**不持久化 waitability**（`tool.call.started`/`tool_calls` 无该字段），恢复/fork/compact 未终态工具一律取消不重跑、已终态历史不改写；缺失/改名或分类变化的处理尚未拍板，作为 `Q-TOOL-5` 待用户确认（S2/S4 不得预先硬编码）；工具结果/事件由 Thread lane 更新发布后立即返回模型，不等待 storage/无事务失败回滚。具体语义见 [`../architecture/tools.md`](../architecture/tools.md) 与 [`../architecture/threads.md`](../architecture/threads.md)。

## 考虑过的替代方案

- **让 Thread 直接内置工具/Job/wait/subagent 运行时**：Thread 随工具种类增长、无法隔离测试 fake 与真实执行器，违背单一职责。
- **在 `tool.call.started`/`tool_calls` 持久化 waitability 字段**：需要 schema/事件字段与版本迁移，并试图用持久分类覆盖“当前工具定义”；用户明确不持久化、按当前注册表名字匹配；缺失/改名/分类变化如何处理作为 Q-TOOL-5 待用户确认，不在此 ADR 中预设。
- **在 M4 才创建 `agos-tools`、M2 继续放 kernel 测试支持**：工具代码在 kernel/storage 迁移期继续膨胀，且无法在拆分阶段验证 hook 边界；改为 M2 WP-S4 创建 `agos-tools`。
- **拆成 `agos-tools` + `agos-jobs` 两个 crate**：初期增加包数与维护成本；采用单包多模块并预留后续按需拆分。
- **保留工具结果/等待结果先提交 SQLite 事务再返回/失败回滚**：与 ADR-0017 的最佳努力持久化冲突；改为 Thread lane 原子状态更新/事件发布后立即返回，尾部丢失接受，迟到/取消结果按终态丢弃。
- **继续基于 ADR-0014 打补丁**：其决策文本明确包含提交后返回/失败回滚契约；按 ADR 不可变规则新增本 ADR 并取代 ADR-0014，保留仍有效工具语义于规范正文。

## 后果

- Thread 不再包含具体工具代码；所有工具/Job/wait/subagent/fake 与未来扩展经 hooks/`agos-tools` 注入，测试用 fake 仅 `test-support` feature 编译。
- waitability 不持久化意味着重启/工具定义变化后的分类需按当前注册表匹配；已确认未终态工具一律取消不重跑、已终态历史不改写、历史记录与已持久终态副作用保持不变；缺失/改名或分类变化的具体处理留待用户回答 Q-TOOL-5，不得在 S2/S4 预先硬编码。
- 工具结果/等待结果响应不再保证先落盘；旧测试中工具/等待结果提交后返回、失败回滚等断言退役，新测试覆盖异步可见性、尾部丢失恢复、已持久终态不重跑与 waitability 注册表匹配。
- `agos-tools` 在 WP-S4 创建并替换旧 kernel 内工具/Job/wait/subagent/fake 实现；M4 真实执行器/MCP 复用同一端口；ADR-0014 状态行改为 `superseded by ADR-0018`，正文保持历史记录。
