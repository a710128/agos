# ADR-0014: M2 工具调用持久化、幂等边界与 at-most-once 恢复

- 状态：accepted（2026-12-28）
- 规范位置：[`../architecture/tools.md`](../architecture/tools.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/protocol.md`](../architecture/protocol.md)

## 背景

M2 范围包含工具幂等底座，但 `agos-tools`/`agos-mcp` 与真实工具执行按 [`../architecture/repository.md`](../architecture/repository.md) 属 M4；[`../architecture/persistence.md`](../architecture/persistence.md) 与 [`../architecture/tools.md`](../architecture/tools.md) 只规定工具调用/结果必须持久化、可重放、不占槽且恢复不重复副作用（`INV-TOOL-1`、`INV-PERSIST-4`），未冻结事件名、payload、领域 ID、幂等键语义与崩溃窗口策略。参考实现中 opencode V2 以“先持久记录工具调用再执行、重启把未 settle 调用标失败不重跑”最贴近 Agos 的崩溃安全目标。ADR-0003 冻结内部内容块格式但未包含工具块；ADR-0007 冻结 SQLite 单写者事件日志；ADR-0010 冻结生命周期 tombstone。还需要在不提前引入真实工具/MCP 的前提下为 M4 留出稳定契约。

## 决策

M2 冻结工具调用领域 ID `ToolCallId = call_<uuidv7>`（`provider_call_id` 仅作关联）、默认幂等键等于 `tool_call_id` 且按 `(bot_id, idempotency_key)` 唯一、规范参数冲突返回 `idempotency_conflict`；定义 `tool.call.started`/`tool.call.completed`/`tool.call.failed` 事件、派生 `tool_calls` ledger 与 storage 查询接口；恢复策略固定为 opencode v2 **at-most-once**（`started` 无终态在恢复时标 `interrupted` 且绝不自动重执行，终态复用不重复追加，模型响应与 `started` 同事务先于执行，强制终止在途工具尽力取消不回滚不重试）；冻结内部 `ContentBlock::ToolCall`/`ToolResult` 领域类型（携带 provenance，协议 client 输入仍只允许文本，协议工具事件按 M2 wire schema 推送）；内核提供 `ToolInvoker`/`ToolIdempotencyGuard` 端口与 fake/gate 测试路径，真实执行器、MCP 与完整模型工具循环留给 M4，并为 M4 声明幂等工具预留 `idempotency_mode`。细节以 `tools.md`、`persistence.md`、`threads.md` 与 `protocol.md` 为准。

## 考虑过的替代方案

- **M2 只做 storage 事件/ledger，不接端口与 fake 恢复**：范围最小但无法验证恢复不重复副作用（`INV-PERSIST-4`），也可能让 M4 重新设计事件边界。
- **M2 直接实现真实工具循环与 MCP**：需要提前解决工具 schema、并发、超时/取消（`Q-TOOL-1..4`）并创建 M4 crate，超出 M2 边界。
- **at-least-once + 外部幂等键自动重试**：要求工具/MCP 服务自身幂等，而 MCP/多数外部工具不保证；可能重复副作用。选择 at-most-once，M4 仅对显式声明幂等的工具扩展 `at_least_once`。
- **以模型/provider 的 call id 作为主键**：模型重跑或不同轮次不保证稳定唯一，无法安全去重；改用规范 `call_` ID + 可选 `provider_call_id`。
- **工具结果只写入事件、不写 canonical history**：模型后续无法从统一上下文看到工具结果；决定每个终态写独立 `tool` 来源 ToolResult 消息。

## 后果

- 与 ADR-0003/0007/0010 互补而不取代：扩展内容块类型、复用 SQLite 单写者事务与追加事件，生命周期 tombstone 与工具在途取消共用同一事务顺序规则。
- 事件与 ledger 成为 M2 协议工具事件和 M4 真实工具循环的稳定契约；M2 不引入 `agos-tools`/`agos-mcp` 依赖。
- 接受“执行中崩溃的未终态调用不自动重跑”的可用性损失，换取不重复副作用的崩溃安全；重启后模型收到 `interrupted` 工具错误结果继续。
- 后续 WP 必须以 fake/gate 工具测试覆盖 `INV-TOOL-1`、`INV-PERSIST-4`、`INV-SCHED-2` 与协议工具事件重放。
