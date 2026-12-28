# 工具与 MCP

状态：accepted（2026-12-28）

## 范围

负责：工具执行模型与 M2/M4 阶段边界、backgroundable Job 与 eager tool fiber 语义、M2 测试用 fake 工具契约、工具调用身份与幂等键、工具/Job 持久化事件与 ledger 语义、崩溃/中断/重启恢复策略、工具调用端口与 fake 测试边界、工具来源与 MCP client、v0 工具权限边界、M4 真实工具参考事实。

不负责：事件 payload 与投影表完整 schema（见 [`persistence.md`](persistence.md)）、协议工具事件/inbox 交付 wire DTO（见 [`protocol.md`](protocol.md)）、内部 `ContentBlock::ToolCall`/`ToolResult` 与 synthetic 消息格式（见 [`threads.md`](threads.md)）、模型侧工具 schema 转换（见 [`models.md`](models.md)）、记忆隔离规则（见 [`memory-store.md`](memory-store.md)）。

## 工具执行模型与 V2 对齐

- **只有显式 backgroundable 的工具使用后台 Job 模型**（对齐最新 opencode V2）：M2 fake 工具中仅 `fake_shell`、`fake_subagent` 属于 backgroundable Job；`fake_echo`/`lookup`、`fake_gate` 等普通工具在 Step 内作为 **eager tool fiber** 执行，不经过 Job。不是所有 tool call 都是后台任务。
- 模型响应产生工具调用意图后，内核在执行副作用前持久化 `tool.call.started`；普通工具在当前 Step 内并行启动 eager fibers（可配置并发上限属 `Q-TOOL-2`，M2 fake 可并行/串行确定性）；Step 等待全部本地工具终态并分别持久化终态。
- backgroundable 工具（`fake_shell`/`fake_subagent`）：默认 **foreground 阻塞等待**（等价 V2 `jobs.block`，**无 wait timeout 参数**），阻塞期间父 Thread 处于 `WaitingChild`/`RunningTools` 不占模型槽；`background:true` 启动后立即返回 `status:"running"` 工具结果并注册完成通知；用户可通过 `v0.thread.background` 把正在阻塞的 foreground Job 转后台观察（工具调用以成功 running/backgrounded 结果完成，父等待边解除、子线程继续运行、优先级还原，注册通知）。M2 **不提供模型可调 wait/cancel/status 工具**（对齐最新 V2 无这些模型工具）；Job 内部 `wait({timeout})` 不取消 Job 的原语仅保留为内部观察能力，不暴露为模型工具、不用于工具结果语义。
- Job 完成/失败/取消反馈：durable **synthetic inbox item**（默认 `delivery="steer"`、`wake=true`；重启/挂起/用户中断取消通知使用 `wake=false`），经 inbox delivery 插入可见 canonical 消息并投影为模型 user role，保留非用户 `source`/`provenance` 与确定性 `<shell ...>`/`<subagent ...>` 标记（见 [`threads.md`](threads.md)）。**没有“等待超时转后台并返回 timeout 结果”的语义**；`timeout` 是**执行超时**（见下文 fake_shell）。
- 工具执行不持有模型并发槽（`INV-SCHED-2`）；`RunningTools`/WaitingChild/后台 Job 不占槽，期间其他模型请求可使用槽位。
- 工具失败语义对齐最新 V2：工具级失败（ToolFailure）、未知工具、参数/输入校验错误、执行异常/defect 都作为**模型可见的工具失败结果**给模型，模型继续、不杀 Thread（V2 的 permission decline 中断整个 Step/drain 属权限模型，M4 引入；M2 无权限拒绝）。每个 `call_id` 至多一个终态事件。
- **Agos 扩展（与 V2 差异）**：保留独立工具调用事件命名/wire 事件、`call_<uuidv7>` 规范 ID + 可选 `provider_call_id`、`idempotency_key` 与 `(bot_id, idempotency_key)` 唯一 ledger/结果缓存、`tool.call.completed(status="error")` 与 `tool.call.failed` 区分、独立 `tool` 来源工具结果 Message、Job 状态经事件日志/派生 ledger（V2 用独立持久 KV marker）以及递归 `thread.interrupt`。V2 的 Tool 结果内嵌 assistant content、Tool 事件身份为 `(assistantMessageID, id)`、无独立 ledger/idempotency_key。
- **M2 边界**：M2 只做持久化事件 + `tool_calls`/`background_jobs` ledger + `ToolInvoker`/`ToolIdempotencyGuard` 端口 + fake 工具测试 harness + 协议工具/inbox 事件；不创建真实 `agos-tools`/`agos-mcp`，不做真实编辑文件/shell/MCP/完整真实工具循环。M4 实现真实工具执行器、MCP client 与完整循环，复用本节冻结的契约与下文 V2 参考限制。

## M2 测试用 fake 工具契约

fake 工具是测试 harness（不进入生产内置工具集，不创建 `agos-tools`；位置见 [`repository.md`](repository.md)），供确定性测试覆盖工具/Job/中断/恢复；M4 真实工具在 `agos-tools` 替换。所有工具结果返回冻结字段契约（M2 fake 不必照搬 V2 数值限制，但冻结字段/截断/错误/timeout 形状）：

1. **`fake_echo` / `lookup`**：确定性普通 eager 工具，固定 input schema（如 `{text}` / `{key}`），确定性 `output`/`content`/`metadata`；覆盖成功、工具级错误结果（`ToolFailure`，`tool.call.completed(status="error")`，工具结果 `is_error=true`）、defect/执行异常（`tool.call.failed`，默认 `agos_code="tool_execution_failed"`）与输出截断（`metadata.truncated=true` + 确定性截断标记，字段契约参考 V2 `ToolOutput.truncate`：`truncated`/`outputPath?`，M2 fake 可配置小阈值）。
2. **`fake_gate`**：可控阻塞/完成/失败/取消的普通 eager 工具，用于验证 Step 内 eager fiber 并发、工具失败结果、`thread.interrupt` 取消（`tool.call.failed(cancelled)` + 错误工具结果）、重启 stale 清理（统一 `cancelled` 不重跑）。
3. **`fake_shell`**（backgroundable Job）：参考 V2 shell 契约：
   - 输入 `{command: string, workdir?: string, timeout?: integer, background?: boolean}`；`timeout` 毫秒，`0` 禁用；foreground 默认 timeout `120000`（2min），`background=true` 默认 timeout `0`（无超时），**显式 timeout 对两者均生效**。
   - 输出/结果字段冻结：`status?: "completed" | "running"`、`output: string`、`truncated: boolean`、`exit?: integer`、`signal?: string`、`timeout?: boolean`、`shellID/job_id?: string`、`metadata?: JSON`。
   - **执行超时**：到点取消/终止命令工作（M2 fake 用取消令牌终止可控工作；M4 shell 杀子进程），返回**成功工具结果**（`tool.call.completed(status="ok")`）带 `timeout: true` 与确定性提示文本（参考 V2：输出含 `Timed out before completion` 与 `Command exceeded timeout of <N> ms. Retry with a larger timeout...`）；后台 Job 显式 timeout 同样到点终止（`job.completed(status="completed", timeout=true)`，合成通知 state=completed 含 timeout 文本）；这不是“等待超时转后台”，任务不会继续。
   - `background=true` 立即返回 `{status:"running", ...}` 并输出后台提示文本（参考 V2 `Command moved to the background (shell ID: ...)`），注册 synthetic 完成通知；foreground 默认可被 `thread.background` 转后台，此后工具调用返回 running 结果、Job 继续、清除前台 timeout（参考 V2 `shell.timeout(info.id, 0)`）、注册通知。
4. **`fake_subagent`**（backgroundable Job，模型可见测试工具）：参考 V2 subagent 契约并简化：
   - 输入 `{agent?: string, description: string, prompt: string, thread_id?: string, background?: boolean, fork?: boolean}`；输出/结果字段冻结 `{thread_id: string, status: "completed" | "running", output: string}`；`thread_id` 用于继续已有 child（必须 `parent_thread_id == caller thread`，否则 ToolFailure；fork 历史中复制的 source child 引用不可继续，校验拒绝）；`fork=true` 为测试 harness 的新上下文模式，通过内核内部 fork 语义创建 fork 子线程（完整历史拷贝、prefix-preserving、tail-only 取消/fork 提示、不复制后台任务，见 [`threads.md`](threads.md)），非 fork 为全新上下文。
   - 通过内核内部 API 创建/复用子线程（`parent_thread_id` 指向父 Thread；同 Bot；可选更低优先级）；foreground 默认阻塞等待（**无 wait timeout**），父 Thread 进入 `WaitingChild`，父子双向等待边/优先级继承/调度生效；子线程 completion/failure/cancel 结果通过 synthetic 通知父线程（`<subagent threadID="..." state="..." description="...">...`，默认 steer/wake）。`background=true` 立即返回 running，子线程继续运行。
   - `thread.background` 把 foreground 等待转后台：解除等待边/还原子线程优先级，工具调用以 running 结果完成，注册通知；父强制终止/`interrupt` 递归取消子线程（Agos 扩展）；子线程正常完成/失败/取消结束等待。**重启不 resume 子线程/后台 subagent Job**：按普通 stale tool call 失败/取消通知处理（见下文）。
   - M2 不强制 V2 的 `subagent_depth`/权限/agent 解析；M4 真实 subagent 工具/权限/深度配置在 M4 定义。
5. **不新增模型可调 wait/cancel/status 工具**；控制由 `thread.interrupt`/`thread.background` RPC/CLI、生命周期操作与 inbox 控制完成。

## 工具调用身份与幂等

- 领域 ID `ToolCallId` 格式为 `call_<uuidv7>`；`IdGenerator::next_tool_call_id()` 注入确定性生成。事件与记录另存可选 `provider_call_id`（模型/供应商给出的 call id，仅关联，不作主键，可为 `null`）。
- `idempotency_key` 默认等于 `tool_call_id`，允许调用方/工具显式覆盖；非空字符串。唯一约束 `(bot_id, idempotency_key)`（按 Bot 隔离）。
- 幂等规范参数 `(tool_name, canonical_json(input))`（确定性 JSON：对象键字典序、无多余空白；`provider_call_id`/`thread_id`/`turn_id` 不参与比较）。
  - 同 `(bot_id, idempotency_key)` 且规范参数相同、已有终态记录：返回缓存结果/错误，不再执行 invoker，不追加新事件。
  - 同 key 但规范参数不同：返回不可重试冲突 `agos_code="idempotency_conflict"`、`retryable=false`，不得执行或覆盖。
  - 同 key 且记录仍为 `started`（尚未终态）：视为不可复用状态，返回 `idempotency_conflict` 且不得再次执行；恢复先按策略关闭未终态调用。
- `attempt` 在 `tool.call.started` 中为 u32，M2 恒为 `1`；M2/v0 幂等策略固定 `at_most_once`。M4 可对显式声明幂等的工具扩展 `idempotency_mode`（`at_most_once` 默认 / `at_least_once` 预留），在本契约上增量演进。

## 事件与 ledger

- 事件 `tool.call.started`、`tool.call.completed`、`tool.call.failed` 与 `job.started`、`job.backgrounded`、`job.completed` 的 payload schema、字段约束、事务节点见 [`persistence.md`](persistence.md)。每个 `call_id`/`job_id` 至多一个终态事件，重复终态拒绝，不得覆盖。
- 状态语义：`tool.call.completed(status="ok")` 成功结果、`status="error"` 为工具返回错误结果（模型可见 `is_error=true`）；`tool.call.failed` 表示执行异常、取消、中断或重启清理（重启/中断/强制终止统一 `agos_code="cancelled"`；执行异常默认 `tool_execution_failed`）。两者都生成对应 `is_error` 的工具结果消息给模型（见 [`threads.md`](threads.md)）。
- 派生投影 `tool_calls` 与 `background_jobs`（字段、约束与 SQL 见 [`persistence.md`](persistence.md)）可从事件日志重建；V2 仅用独立 KV marker 记录后台恢复，Agos 不以该 marker 作为唯一真相。`agos-storage` 查询/写入接口：工具按 `call_id`、`(bot_id,idempotency_key)`、`turn_id`/`thread_id`、未终态查询与 CAS；Job 按 `job_id`/`call_id`/`thread_id`（支持多轮历史，按来源 `turn_id`/`reply_message_id`/`job_started_seq` 与 `notification_state` 过滤）、running/background、`notification_id` 查询与 CAS；pending inbox 查询/取消/改 delivery 与交付 CAS。
- 后台 Job 通知幂等：`notification_id` 生成时作为 synthetic inbox item 的 `id`/`dedup_key`；`job.completed` 与 `inbox.enqueued` 同事务提交；重启恢复检查已有 `notification_id` 记录，按 admission reconcile 不重复入队/通知。通知只按 Job 的 owning `thread_id + notification_id` 投递；fork 线程不继承/接收 source 后台任务通知。fork 提示与未来 compaction snapshot 均复用按 thread 的多轮 `background_jobs` 查询（见 [`persistence.md`](persistence.md)）。

## 崩溃、中断与重启恢复（V2 对齐 + Agos at-most-once）

- **工具调用**：`tool.call.started` 已持久化但无终态（执行前/执行中崩溃、中断或强制终止）：重启/结算统一追加 `tool.call.failed`（`agos_code="cancelled"`、`retryable=false`）与 `is_error=true` 工具结果消息，**绝不自动重新执行**；错误结果提供给模型继续下一次模型请求；M2 不自动重试未终态工具调用。已持久化终态（`completed`/`failed`）恢复直接复用，不重复执行/不重复追加终态（`INV-PERSIST-4`）。
- 模型响应与 `tool.call.started` 意图同事务先于执行，消除模型重跑生成新 `call_id` 的窗口。
- **Job（仅 `fake_shell`/`fake_subagent`）**：不重跑后台工作。重启时未终态 running Job 追加 `job.completed(status="cancelled")` 并投递 `wake=false` 的 synthetic 取消通知（`job_id`/`notification_id` 幂等）：shell 类通知文本含 `Command cancelled because the server restarted`；subagent 类**不 resume 子线程**，通知 `<subagent ... state="cancelled">Subagent cancelled</subagent>`，子线程未完成 turn 关闭/标记 cancelled，父线程后续可显式 send/工具再操作该子线程；已完成/失败但通知未入队的 Job 按 `notification_id` 幂等补发一次。前台阻塞 Job 对应 stale tool 失败；用户 `thread.interrupt` 取消的在途 Job 发 `wake=false` 取消通知；生命周期强制终止的 Job 取消且不向 tombstone Thread 投递唤醒通知。
- **后台任务异常重启矩阵（与 [`persistence.md`](persistence.md) 的完整矩阵对应，M2 fake 测试必须覆盖）**：

| 场景 | 重启清理/恢复动作 | 重跑 / 通知 / 幂等 |
|---|---|---|
| a. 普通非 backgroundable 工具在途 | `tool.call.failed(cancelled)` + 错误工具结果消息，交 top-level 恢复 turn 下一次模型请求 | 不重跑；无 synthetic；终态唯一 |
| b. foreground `fake_shell`/`fake_subagent` 在途 | 同 a；foreground Job 标 `job.completed(cancelled)` 无后台通知；subagent 子线程不 resume，未完成 turn/工具清理为 `cancelled` | 工具/Job/子线程不重跑；无额外后台通知 |
| c. backgrounded `fake_shell` 运行中 | `job.completed(cancelled)` + 一次 `wake=false` synthetic 取消通知（`Command cancelled because the server restarted`） | 不重跑；通知按 `notification_id` 恰好一次 |
| d. backgrounded `fake_subagent` 运行中 | 同 c（父 Job 标 cancelled + 父一次 `wake=false` 取消通知）；**child 不 resume**，子线程未完成 turn 统一清理 cancelled、保持 active 可后续显式继续 | 均不重跑；子线程不自动恢复；父通知一次 |
| e. 工具/Job 终态已持久化 | 复用终态，不重复执行/不重复追加终态 | 不重跑；无重复终态 |
| f. Job 终态已持久化但通知未 admit | 由终态事件重建 ledger，按 `notification_id` 幂等补 admit synthetic 通知 | 不重跑；补发一次；重复同 ID 被 reconcile 忽略 |
| g. 通知已 admit 未 delivery | pending inbox 保留，按 steer/queue/wake=false 规则等待 promote | 不重复创建 |
| h. 通知已 delivered（清理前崩溃） | 按 `notification_id`/消息 ID 幂等检查已交付则跳过，清理可重入 | 不重复 synthetic 消息 |
| i. 后台复活 | 无任何后台状态复活执行；继续工作只能由新 tool call/send/resume 显式触发 | 不重跑；不承诺外部副作用 exactly-once |

- 强制终止/中断时工具或 Job 在途：尽力取消、不等待、不回滚已发生副作用、不自动重试（v0 无补偿/清理）。
- **Fork 与后台任务**：source background Job 不复制为 fork 的活跃任务，fork 的 active `background_jobs` ledger/列表从空开始；fork 提示列出复制历史中引用到的 source 后台任务在 fork 时的状态快照（`job_id`/`call_id`/`tool_name`/`job_type`/`status`/`child_thread_id?`/`description?`，不含 output），说明任务归 source、不随 fork 复制/运行、通知不进入 fork，需要结果去 source 查看或重新启动（见 [`threads.md`](threads.md) 与 [`persistence.md`](persistence.md)）。源 Job 继续归 source，通知只投 source；fork 之后新启动 Job 归 fork。
- **TODO(M-compaction) / 后台任务与压缩契约**：M2 不实现 compaction/context overflow/context switch；未来实现时必须 (a) 不取消、复制或迁移 background Job，通知仍按 owning thread + notification_id；(b) 从 `background_jobs` ledger 确定性生成 active-background snapshot（稳定标记 `<agos_background_tasks>`、`provenance=system`）固化到 compaction 事件/摘要或按契约注入，确保压缩后/任务终态通知/重启清理后状态正确、不引用已 `cancelled` 死任务；(c) 不把“Command moved to background”误当完成；(d) 补齐 `INV-PERSIST-*`/`INV-THREAD-4/8`/`INV-TOOL-1` 真实测试并在 Q-THREAD-1/roadmap 勾选。
- **测试覆盖清单**：普通 foreground crash 清理、fake_shell foreground/background crash、fake_subagent foreground/background crash 且 child 不 resume、终态复用、通知幂等/重复恢复、pending/delivered 通知恢复、top-level 10 次恢复上限；多轮历史 background jobs 查询（thread + turn/reply/call/job_started_seq/notification_state）、fork 完整历史拷贝（含 completed compaction 摘要/工具结果）、pending inbox 不复制、fork 尾部取消运行中工具、fork 提示快照无 output、fork active ledger 为空且 source 通知不投递 fork、fork 后新 Job 归 fork、fork 中 source child 引用不可继续、fork replay 幂等、prefix-preserving 公共前缀测试、TODO(compaction) 契约检查与现有 ledger 测试作为未来 snapshot 基础；测试引用 `INV-PERSIST-1/2/3/4`、`INV-THREAD-4/8`、`INV-TOOL-1`、`INV-SCHED-2`。

## 端口

- `ToolInvoker`：执行端口，接收工具调用（`call_id`、`tool_name`、`input`、取消令牌等）并返回执行结果或执行异常；M2 只提供 fake/gate 实现（测试 harness），真实执行器由 M4 `agos-tools`/MCP 实现。backgroundable 工具通过 Job 运行时执行，Job 状态经 `job.*` 事件持久化。
- `ToolIdempotencyGuard`：内核/storage 幂等守卫端口。`prepare` 在事务内按 `(bot_id,idempotency_key)` 检查：已有终态且规范参数相同返回缓存不调用 invoker；参数不同或不可复用状态返回 `idempotency_conflict`；不存在则与模型响应同事务写 `tool.call.started` 后再执行。`finish` 以 CAS 将 `started` 转为 `completed`/`failed` 并与工具结果消息同事务提交；panic/异常不得写伪完成，由恢复按未终态处理。
- 内核编排负责 `RunningTools`/`WaitingChild`、Job 事件/ledger 与 synthetic 通知、事件推送；`agos-tools`/`agos-mcp` 不在 M2 创建（见 [`repository.md`](repository.md)）。

## 工具来源与 v0 权限边界

- **内核原生工具**：记忆读写/检索工具（受 Bot 身份约束，写权限仅 maintainer）、Thread/Subthread 管理工具等，见 [`threads.md`](threads.md)、[`memory-store.md`](memory-store.md)（M3/M4 实现）。
- **MCP 工具**：内核作为 MCP client 连接外部 MCP server，将其工具暴露给 Thread；MCP server 生命周期管理、传输方式（stdio/HTTP）属实现细节（M4）。
- v0 不限制 MCP 等工具权限，不提供沙箱；假设工具可信。唯一硬隔离是记忆的 Bot 间逻辑隔离（`INV-TOOL-2`）。M2 fake 工具无 workspace/权限强制。

## M4 真实工具参考（非 M2 实现）

参考最新 V2 事实作为 M4 设计输入：权限规则 allow/deny/ask（last-match、默认 ask，agent+session+saved 规则、per-permission prompts，decline 中断 Step）；workspace/`FileAccess`（Location directory/project worktree 内部路径，external_directory 审批）；工具输出限制 `ToolOutput` 默认 2000 行/50KiB、超限落盘保留 7 天并返回 `truncated/outputPath`；`read` 2000 行/50KiB/行 2000/媒体 20MiB；`shell` 默认 foreground timeout 2min、background 0，输出捕获文件+7 天清理；`glob`/`grep` 默认 100 条/30s；`webfetch` 30s（可配至 120s）与响应字节上限；CodeMode/namespace 工具与 progress（`tool.progress` ephemeral）等。具体数值与配置项在 M4 冻结，M2 只冻结 fake 字段/截断/错误/timeout 契约。

## 约束

- **INV-TOOL-1**：工具调用与结果必须可持久化、可重放，且工具执行不占用模型并发槽；M2 覆盖事件/ledger/幂等守卫/协议事件/Job ledger 与 fake 工具路径，真实工具执行与 MCP 覆盖由 M4 补齐。
- **INV-TOOL-2**：内核原生记忆工具必须按调用方 Bot 强制隔离，不能跨 Bot 访问。

## 待定问题

- **Q-TOOL-1**：真实工具 schema 如何在内部表达并转换为不同模型协议（M2 fake schema 已冻结）。
- **Q-TOOL-2**：真实/M2 fake 并发工具调用的最大并行度与调度配置（M2 eager fiber 可确定性串行/并行）。
- **Q-TOOL-3**：M4 真实工具的逐工具超时配置、取消协议与 MCP 超时语义（幂等键、`call_` ID、唯一约束、冲突语义、at-most-once 恢复与 M2 execution timeout/fake 语义已解决）。
- **Q-TOOL-4**：MCP server 配置、启动与重连策略；v0 是否支持 list_changed 等动态能力。
