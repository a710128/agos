# 工具与 MCP

状态：accepted（2026-12-28）

## 范围

负责：工具执行模型与 M2/M4 阶段边界、工具调用身份与幂等键、工具调用持久化事件与 ledger 语义、崩溃恢复策略（opencode v2 at-most-once）、工具调用端口与 fake 测试边界、工具来源与 MCP client、v0 工具权限边界。

不负责：事件 payload 与投影表完整 schema（见 [`persistence.md`](persistence.md)）、协议工具事件 wire DTO（见 [`protocol.md`](protocol.md)）、内部 `ContentBlock::ToolCall`/`ToolResult` 格式（见 [`threads.md`](threads.md)）、模型侧工具 schema 转换（见 [`models.md`](models.md)）、记忆隔离规则（见 [`memory-store.md`](memory-store.md)）。

## 工具执行模型与阶段边界

- 工具由内核工具子系统代理执行：Thread 的模型响应产生工具调用意图后，内核在执行副作用前持久化 `tool.call.started`，把结果与工具结果块写回 canonical thread history。
- 工具执行不持有模型并发槽（见 [`scheduler.md`](scheduler.md)）；工具执行属于 `RunningTools`，期间其他模型请求可以使用槽位（`INV-SCHED-2`）。
- 每次工具调用与结果必须写入事件日志，带唯一 `call_id` 与幂等键，用于崩溃恢复时避免重复副作用（`INV-TOOL-1`、`INV-PERSIST-4`）。
- 工具级失败（工具正常返回错误结果）必须作为 `is_error=true` 的工具结果返回给模型，而不是让 Thread 崩溃；工具执行异常/崩溃中断/取消记录为 `tool.call.failed`。
- 工具可并行执行（只读或互不依赖的调用），具体并行策略属待定问题 `Q-TOOL-2`（M2 fake 路径可串行）。
- **M2 边界**：M2 只做持久化事件 + 派生 `tool_calls` ledger + `ToolInvoker`/`ToolIdempotencyGuard` 端口 + fake/gate 工具测试 + 协议工具事件（见 [`protocol.md`](protocol.md)）；不创建 `agos-tools`/`agos-mcp`，不做真实工具、MCP 或完整模型工具循环。M4 实现真实工具执行器、MCP client 与完整循环，复用本节冻结的契约。

## 工具调用身份与幂等

- 领域 ID `ToolCallId` 格式为 `call_<uuidv7>`；`IdGenerator::next_tool_call_id()` 注入确定性生成。事件与记录另存可选 `provider_call_id`（模型/供应商给出的 call id，仅关联用途，不作主键，可为 `null`）。
- `idempotency_key` 默认等于 `tool_call_id`，允许调用方/工具显式覆盖；非空字符串。唯一约束为 `(bot_id, idempotency_key)`（按 Bot 隔离）。
- 幂等规范参数定义为 `(tool_name, canonical_json(input))`（`input` 采用确定性 JSON 序列化：对象键按字典序、无多余空白；`provider_call_id`、`thread_id`、`turn_id` 不参与比较）。
  - 同 `(bot_id, idempotency_key)` 且规范参数相同、已有终态记录：返回缓存结果/错误，不再执行 invoker，不追加新事件。
  - 同 key 但规范参数不同：返回不可重试冲突 `agos_code="idempotency_conflict"`、`retryable=false`，不得执行或覆盖。
  - 同 key 且记录仍为 `started`（尚未终态）：视为不可复用状态，返回 `idempotency_conflict`且不得再次执行；崩溃恢复按下方策略先把未终态调用关闭为 `interrupted`。
- `attempt` 字段在 `tool.call.started` 中为 u32，M2 恒为 `1`；M2/v0 幂等策略固定 `at_most_once`。M4 可对显式声明幂等的工具扩展 `idempotency_mode`（`at_most_once` 默认 / `at_least_once` 预留字段），在本契约上增量演进。

## 事件与 ledger

- 事件 `tool.call.started`、`tool.call.completed`、`tool.call.failed` 的 payload schema、字段约束、事务原子节点（模型响应 + `started` 同事务；结果返回 + 终态与工具结果消息同事务）见 [`persistence.md`](persistence.md)。每个 `call_id` 至多一个终态事件（`completed` 或 `failed`），重复终态必须拒绝，不得覆盖。
- 结果状态语义：`tool.call.completed` 的 `status="ok"` 为成功结果、`status="error"` 为工具返回的错误结果（模型可见）；`tool.call.failed` 表示执行异常、崩溃中断（`interrupted`）或取消（`cancelled`），区别于工具返回错误。两者都会在 canonical history 生成 `is_error` 对应的工具结果消息（见 [`threads.md`](threads.md)）。
- 派生投影 `tool_calls`（字段、唯一约束与 SQL 见 [`persistence.md`](persistence.md)）可从事件日志重建。`agos-storage` 查询/写入接口要求：按 `call_id` 查询、按 `(bot_id, idempotency_key)` 查询、按 `turn_id`/`thread_id` 查询、列出 `status="started"` 的未终态调用、插入 `started`、CAS 将 `started` 更新为 `completed`/`failed`（重复终态拒绝/不得静默覆盖）。

## 崩溃恢复与强制终止（opencode v2 at-most-once）

崩溃窗口策略固定为 **opencode v2 at-most-once**：

| 窗口 | 已持久状态 | 恢复行为 |
|---|---|---|
| 执行前/`started` 未提交 | 无工具记录 | 模型/Step 按 [`persistence.md`](persistence.md) 节点恢复重跑（无副作用） |
| `started` 已提交、无终态（执行前或执行中崩溃，内核无法区分） | `started` | 恢复时追加 `tool.call.failed`（`agos_code="interrupted"`, `retryable=false`）与 `is_error=true` 工具结果消息，**绝不自动重新执行**；该结果提供给模型继续下一次模型请求；M2 不自动重试未终态工具调用 |
| 终态 `completed`/`failed` 已提交 | 终态 | 恢复直接复用结果/错误，不重复执行、不重复追加终态（`INV-PERSIST-4`） |
| 模型响应已持久但意图未持久 | — | 通过“模型响应 + `tool.call.started` 同一事务先于执行”消除该窗口 |
| 强制终止/取消时工具在途 | `started` | 尽力取消、不等待、不回滚已发生副作用、不自动重试；`tool.call.failed`（`agos_code="cancelled"`）在同一 tombstone 事务中先于 tombstone 写入 |

- M2 的 fake/gate 工具测试必须覆盖：已持久化终态调用恢复不重复执行；`started` 无终态恢复标记 `interrupted` 且副作用计数不增加；同 key 同参数返回缓存、不同参数冲突；工具执行期间其他模型请求可获槽位（`INV-SCHED-2`）；结果事件/ledger 重放重建一致。

## 端口

- `ToolInvoker`：内核工具子系统执行端口，接收工具调用（`call_id`、`tool_name`、`input`、取消令牌等）并返回执行结果或执行异常；M2 只提供测试用 fake/gate 实现及可选测试注入点，真实执行器由 M4 `agos-tools`/MCP 实现。
- `ToolIdempotencyGuard`：内核与 storage 协作的幂等守卫端口。`prepare` 在事务内按 `(bot_id, idempotency_key)` 检查：已有终态且规范参数相同返回缓存结果不调用 invoker；参数不同或不可复用状态返回 `idempotency_conflict`；不存在则与模型响应同事务写入 `tool.call.started` 后再执行。`finish` 以 CAS 将 `started` 转为 `completed`/`failed` 并与工具结果消息同事务提交；执行 panic/异常不得写伪完成，由恢复策略按未终态处理。
- 内核编排负责 `RunningTools` 阶段与事件推送；`agos-tools` crate 与 MCP client 不在 M2 创建（见 [`repository.md`](repository.md)）。

## 工具来源

- **内核原生工具**：记忆读写/检索工具（受 Bot 身份约束，写权限仅 maintainer）、Thread/Subthread 管理工具等，见 [`threads.md`](threads.md)、[`memory-store.md`](memory-store.md)（M3/M4 实现）。
- **MCP 工具**：内核作为 MCP client 连接外部 MCP server，将其工具暴露给 Thread；MCP server 生命周期管理、传输方式（stdio/HTTP）属于实现细节（M4）。
- 其他外部工具的适配器（M4）。

## v0 权限边界

- v0 不限制 MCP 等工具权限，不提供沙箱；假设工具可信。
- 唯一硬隔离是记忆的 Bot 间逻辑隔离：内核提供的记忆工具始终按调用 Bot 身份校验，不能通过传入路径读取其他 Bot 的记忆，见 [`memory-store.md`](memory-store.md)。
- 未来引入不可信工具时再设计能力授权、沙箱与审计，不在 v0 范围。

## 约束

- **INV-TOOL-1**：工具调用与结果必须可持久化、可重放，且工具执行不占用模型并发槽；M2 覆盖事件/ledger/幂等守卫/协议事件与 fake 执行路径，真实工具执行与 MCP 覆盖由 M4 补齐。
- **INV-TOOL-2**：内核原生记忆工具必须按调用方 Bot 强制隔离，不能跨 Bot 访问。

## 待定问题

- **Q-TOOL-1**：工具 schema 如何在内部表达并转换为不同模型协议？
- **Q-TOOL-2**：并发工具调用的调度与最大并行度。
- **Q-TOOL-3**：工具超时与逐工具取消/超时后的语义（幂等键、`call_` ID、唯一约束、冲突语义与 at-most-once 恢复已在 M2 解决；逐工具超时配置与取消协议留 M4）。
- **Q-TOOL-4**：MCP server 配置、启动与重连策略；v0 是否支持 list_changed 等动态能力。
