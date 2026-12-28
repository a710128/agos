# ADR-0014: M2 工具调用持久化、幂等边界与 at-most-once 恢复

- 状态：accepted（2026-12-28）
- 规范位置：[`../architecture/tools.md`](../architecture/tools.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/protocol.md`](../architecture/protocol.md)

## 背景

M2 范围包含工具幂等底座与 fake 测试工具，但 `agos-tools`/`agos-mcp` 与真实工具执行按 [`../architecture/repository.md`](../architecture/repository.md) 属 M4；[`../architecture/persistence.md`](../architecture/persistence.md) 与 [`../architecture/tools.md`](../architecture/tools.md) 需冻结事件名、payload、领域 ID、幂等键与崩溃窗口策略。最新 opencode V2（origin/v2 46172108）显示：只有 `shell`/`subagent` 是 backgroundable Job，其他工具是 Step 内 eager tool fiber；Job 用独立持久 KV marker 驱动恢复，后台反馈走 durable synthetic inbox；shell 后台 running 重启转 cancelled 通知不重跑，subagent 会自动 resume child（Agos 按用户决定不采用）；V2 无模型可调 wait/cancel/status 工具，shell timeout 是执行超时杀工作而非等待超时转后台；V2 无独立工具 ledger/idempotency_key。M2 需对齐 V2 的工具/Job/inbox 字段与行为，同时保留 Agos 的事件日志可重建（`INV-PERSIST-1/2`）、ledger/幂等与递归中断扩展。ADR-0003 冻结内部内容块格式（扩展工具块），ADR-0007 冻结 SQLite 单写者事件日志，ADR-0010 冻结生命周期 tombstone，均不取代。

## 决策

M2 冻结工具调用领域 ID `ToolCallId = call_<uuidv7>`（`provider_call_id` 仅关联）、默认幂等键等于 `tool_call_id` 且按 `(bot_id, idempotency_key)` 唯一、规范参数冲突返回 `idempotency_conflict`；定义 `tool.call.started`/`tool.call.completed`/`tool.call.failed` 事件、派生 `tool_calls` ledger 与 storage 查询；**仅 `fake_shell`/`fake_subagent` 为 backgroundable Job**（默认 foreground 阻塞无 wait timeout、`background:true` 立即 running、`thread.background` 可转后台，Job 事件 `job.started`/`job.backgrounded`/`job.completed` 与可重建 `background_jobs` ledger，通知经 synthetic inbox item + `notification_id` 幂等，不依赖不可重建 KV marker）；普通工具（`fake_echo`/`lookup`、`fake_gate`）为 Step 内 eager tool fiber；不新增模型可调 wait/cancel/status 工具；`timeout` 是工具执行超时（到点取消/终止工作并返回成功结果带 `timeout:true` + 确定性文本），不是等待超时转后台；冻结内部 `ContentBlock::ToolCall`/`ToolResult` 类型（带 provenance，协议 client 输入只允许文本，协议工具事件/inbox.delivered 按 M2 wire schema 推送）；恢复策略固定为 opencode v2 **at-most-once**（stale/中断/终止/重启清理统一 `tool.call.failed(cancelled)` 且绝不自动重执行，终态复用不重复追加，模型响应与 `tool.call.started` 同事务先于执行，强制终止/中断在途工具尽力取消不回滚不重试；后台 Job 重启不重跑，shell/subagent 均 `job.completed(cancelled)` + `wake=false` synthetic 取消通知，**child thread 不 resume** 按普通失败清理）；内核提供 `ToolInvoker`/`ToolIdempotencyGuard` 端口与 fake 工具测试 harness，真实执行器、权限/workspace/输出限制、MCP 与完整模型工具循环留给 M4，并为 M4 声明幂等工具预留 `idempotency_mode`。**Fork/background/compaction 最终语义**：fork 完整拷贝 source 已确定历史 event log（含工具调用/结果/完成消息/completed compaction 摘要，排除 pending inbox/未交付通知），保留 prefix-preserving 契约（复制前缀模型投影与 source fork 时点一致，所有取消结果/提示只追加尾部），对复制未终态运行中工具在尾部补 `tool.call.failed(cancelled)`/错误结果、open turn/step 收尾且不重跑；`thread.forked` 事件记录 source/boundary 与复制历史引用的 source background 任务状态快照（不含 output），fork 提示为 `source=system`/`provenance=system`/`wake=false` 的 durable synthetic 消息并说明任务归 source/不复制/不通知 fork；fork active `background_jobs` ledger 从空开始，source Job 通知只回 source（Q7/Q8），fork 不复制 source children，source child 引用不可继续，Bot 记忆不受/不复制/不修改；`background_jobs` ledger 扩展来源 turn/reply/call/job_started_seq/notification_state 支持多轮历史查询，供 fork/未来 compaction snapshot 复用；M2 不实现 compaction，但以 TODO(M-compaction) 强制契约要求未来压缩不取消/复制/迁移 Job、由 ledger 确定性生成 `<agos_background_tasks>` 快照并补齐真实测试。细节以 `tools.md`、`persistence.md`、`threads.md` 与 `protocol.md` 为准。

## 考虑过的替代方案

- **像 V2 一样把所有工具包成后台 Job 或用 Job.wait timeout 控制**：与最新 V2 事实不符，且用户确认 P1 保持“仅显式 backgroundable 工具用 Job、默认 foreground block、无 wait 工具”。
- **用不可重建的独立 KV marker 持久后台恢复状态**：违反 `INV-PERSIST-1/2`；改为事件日志 + `background_jobs` 派生 ledger，恢复等价语义且可重建。
- **V2 subagent 自动 resume child（10 次）**：用户明确 child 不 resume；统一按 stale 清理关闭 cancelled、保持 active，避免崩溃循环与隐式续跑。
- **M2 只做 storage 事件/ledger，不接端口与 fake 恢复**：无法验证恢复不重复副作用（`INV-PERSIST-4`），也可能让 M4 重新设计事件边界。
- **M2 直接实现真实工具循环与 MCP**：需要提前解决真实工具 schema/权限/workspace/取消（`Q-TOOL-1..4`）并创建 M4 crate，超出 M2 边界；用户确认 R4 真实工具仍 M4。
- **at-least-once + 外部幂等键自动重试**：MCP/多数外部工具不保证幂等；选择 at-most-once，M4 仅对显式声明幂等工具扩展 `at_least_once`。
- **以模型/provider 的 call id 作为主键**：模型重跑或不同轮次不保证稳定唯一；改用规范 `call_` ID + 可选 `provider_call_id`。
- **工具结果只写入事件、不写 canonical history**：模型后续无法从统一上下文看到工具结果；决定每个终态写独立 `tool` 来源 ToolResult 消息，background 通知写 synthetic inbox/消息。

## 后果

- 与 ADR-0003/0007/0010 互补而不取代：扩展内容块与 Message metadata、复用 SQLite 单写者事务与追加事件，生命周期 tombstone/中断/Job 在途取消共用同一事务/结算规则；与 V2 的差异（独立 ledger/idempotency、Job ledger 替代 KV marker、child 不 resume、统一 cancelled、协议 inbox.delivered 事件）写入规范。
- 事件与 ledger 成为 M2 协议工具/inbox 事件和 M4 真实工具循环的稳定契约；M2 不引入 `agos-tools`/`agos-mcp` 依赖，fake 工具仅测试 harness。
- 接受“执行中/后台崩溃的未终态调用与后台 Job 不自动重跑”的可用性损失，换取不重复副作用的崩溃安全；重启后模型收到 `cancelled` 工具错误结果继续，后台 shell/subagent 以 `wake=false` synthetic 取消通知呈现。
- 后续 WP 必须以 fake/gate/shell/subagent 测试覆盖 `INV-TOOL-1`、`INV-PERSIST-1/2/3/4`、`INV-THREAD-4/8`、`INV-SCHED-2`、协议工具/inbox 事件重放、后台任务异常重启矩阵 a–i、fork 完整历史拷贝/pending inbox 排除/尾部取消/fork 提示快照/active ledger 为空/source 通知隔离/replay 幂等/prefix-preserving 公共前缀测试，以及 TODO(M-compaction) 契约检查。
