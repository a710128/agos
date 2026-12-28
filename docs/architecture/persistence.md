# 持久化与恢复

状态：accepted（2026-12-28）

## 范围
负责：存储引擎与事务边界、事件日志作为真相来源、M2 终态事件类型与 payload schema、派生视图与工具/Job ledger、持久化节点与崩溃恢复动作、错误/工具/Job/中断/生命周期的持久化规则、数据目录版本策略与恢复流程。

不负责：运行目录与文件路径（见 [`kernel.md`](kernel.md)）、Thread/inbox/错误注入投影格式（见 [`threads.md`](threads.md)）、调度策略（见 [`scheduler.md`](scheduler.md)）、模型错误分类/重试配置与退避（见 [`models.md`](models.md)）、工具语义（见 [`tools.md`](tools.md)）。

## 存储引擎、事务与数据目录版本
- 采用 **SQLite WAL**（`rusqlite` 的 `bundled` 特性内嵌），数据库位于运行目录 `data/agos.db`（含 WAL/SHM 伴随文件），路径与权限见 [`kernel.md`](kernel.md) 的「运行目录与配置」。
- 同一时刻只有一个串行写者，写事务串行提交；连接设置 `synchronous=FULL`，保证已提交事件不因进程或主机掉电丢失。事件追加与对应投影必须在同一事务原子提交。选型理由见 [ADR-0007](../decisions/ADR-0007-sqlite-wal-single-writer-storage.md)。
- `agos-storage` 负责存储引擎、事务、派生视图投影与迁移文件（只放在 `agos-storage/migrations/`）。
- **v0 不做向前兼容**：M2 schema 是终态设计，不提供兼容字段或从 M1 v3 数据目录的迁移路径。启动打开数据库时校验 schema 版本；检测到 M1 v3 或更早的旧 schema 必须拒绝启动并向 stderr 输出清晰错误，提示新建数据目录；既有 pre-P5 旧库拒绝检查与错误路径保留。迁移只从空库建立当前 schema。
## 事件日志为真相来源
- 内核维护追加写（append-only）的**事件日志**，记录所有影响持久状态的事件；事件一旦写入不可修改、不可删除，纠正通过追加新事件表达。
- 事件日志是**单一全局日志**，每条事件带全局 `seq`、`kind`、`bot_id`、`thread_id`（可为空）、`payload`、`created_at` 信封字段。`seq` 单调递增，供协议订阅排序与重放使用。
- 以下都是可重建的**派生视图**：canonical thread store 物化结果、Bot/Thread 状态与父线程/优先级投影、pending inbox 投影、`last_memory_revision`、记忆文件、检索索引、`tool_calls` 与 `background_jobs` ledger、turn 恢复尝试计数、调度队列与等待边。派生视图必须可以仅通过重放事件日志重建；M2 不以独立 KV marker 作为唯一持久边界。
- 记忆变更内容与同步块规则见 [`memory-store.md`](memory-store.md)；记忆相关事件仍遵循同一信封与加性演进规则。

### 事件类型（M2 终态）
| 事件 `kind` | 含义 |
|---|---|
| `bot.created` | Bot 创建 |
| `thread.created` | Thread 创建（含根、内部创建的子线程与 fork 子线程） |
| `thread.forked` | Thread fork 记录（source/boundary/引用到的 source background jobs 快照与审计，不渲染为模型消息） |
| `inbox.enqueued` | 一条 durable inbox item 入队（`user`/`synthetic`，含 `delivery`/`wake`） |
| `inbox.delivered` | 交付 pending inbox item：同事务删除 pending 行并插入可见 canonical Message |
| `inbox.cancelled` | 取消尚未交付的 pending inbox item（删除 pending 行） |
| `inbox.delivery.changed` | 修改尚未交付 inbox item 的 `delivery`（`steer`/`queue`） |
| `model.requested` | 持久化一次 turn 的模型请求意图（在发起调用前提交） |
| `model.responded` | 模型成功返回归一化响应（含文本和/或工具调用意图） |
| `model.failed` | **终态**不可重试模型失败（含 `cancelled`、`resume_exhausted`、`retry_exhausted`）；可重试失败不持久化 |
| `message.appended` | 消息追加到 Thread 权威历史（assistant 回复、工具结果消息等；inbox 交付消息经 `inbox.delivered` 插入） |
| `step.checkpointed` | 一个 Step 明确完成（含其工具阶段）的检查点提交 |
| `execution.interrupted` | 用户 `thread.interrupt` 结算标记（`reason="user"`），抑制重启自动续跑 |
| `turn.resumed` | 重启恢复对 top-level 未终止 turn 发起一次自动续跑尝试 |
| `tool.call.started` | 工具调用执行副作用前的持久意图 |
| `tool.call.completed` | 工具调用终态：工具返回结果（`ok`）或工具级错误结果（`error`） |
| `tool.call.failed` | 工具调用终态执行异常/取消/重启清理，区别于工具返回的错误结果 |
| `job.started` | backgroundable 工具的后台 Job 开始（在执行副作用前提交） |
| `job.backgrounded` | foreground 阻塞 Job 被转为后台观察（分配 `notification_id`） |
| `job.completed` | Job 终态（`completed`/`error`/`cancelled`，含超时标记） |
| `bot.deleted` | Bot 删除 tombstone |
| `thread.terminated` | Thread 终止 tombstone（含级联后代） |
| `thread.deleted` | Thread 删除 tombstone（含级联后代） |

M2 不保留 M1 的 `message.enqueued` / `inbox.consumed` 事件、旧 `model.failed` 失败语义或 `promoted_seq` 字段；后续里程碑事件（`memory.committed`、`memory_change_applied` 等）遵循同一信封与加性演进规则。

## 事件 payload schema（M2）
信封已含 `seq`、`kind`、`bot_id`、`thread_id`、`created_at`，payload 不重复这些字段；领域 ID、`source`、`provenance`、`ContentBlock` 与 Message 形状见 [`threads.md`](threads.md) 与 [`protocol.md`](protocol.md)。

| 事件 `kind` | payload schema |
|---|---|
| `bot.created` | `{"name": string \| null, "priority": integer}`；`priority` 为 0–255，默认 128 |
| `thread.created` | `{"title": string \| null, "parent_thread_id": string \| null, "priority": integer}` |
| `thread.forked` | `{"source_thread_id": string, "boundary": {"source_seq": u64}, "referenced_background_jobs": [{"job_id": string, "call_id": string, "tool_name": string, "job_type": "shell" \| "subagent", "status": "running" \| "completed" \| "error" \| "cancelled", "child_thread_id"?: string \| null, "description"?: string \| null}], "copied"?: {"event_count": u32, "first_source_seq": u64 \| null, "last_source_seq": u64 \| null}}`；快照不含 output/结果正文；fork 提示消息不在此 payload 内重复正文 |
| `inbox.enqueued` | `{"item": InboxItem}`；`InboxItem = {"id": string, "type": "user" \| "synthetic", "delivery": "steer" \| "queue", "wake": boolean, "source": Source, "content": [ContentBlock], "dedup_key": string, "metadata"?: JSON, "created_at": u64}` |
| `inbox.delivered` | `{"inbox_id": string}`；投影删除对应 pending inbox 行并插入一条可见 canonical Message（同 id/source/content/metadata/created_at，`type` 决定 user/synthetic 语义） |
| `inbox.cancelled` | `{"inbox_id": string}`；仅允许 pending 项，投影删除 pending 行，不写历史 |
| `inbox.delivery.changed` | `{"inbox_id": string, "delivery": "steer" \| "queue"}`；仅允许 pending 项，投影更新 pending 行 delivery |
| `model.requested` | `{"turn_id": string, "trigger_message_id": string, "reply_message_id": string, "message_ids": [string]}`；`message_ids` 可为空（工具/恢复续接 turn） |
| `model.responded` | `{"turn_id": string, "reply_message_id": string, "content": [ContentBlock], "finish_reason": string, "usage"?: JSON}` |
| `model.failed` | `{"turn_id": string, "trigger_message_id": string, "reply_message_id": string, "error": {"agos_code": string, "message": string, "retryable": false}}` |
| `message.appended` | 同一 Message 对象（`content` 可含 `text`、内部 `tool_call`、`tool_result` 块，可带 `metadata`） |
| `step.checkpointed` | `{"turn_id": string, "reply_message_id": string, "consumed_message_ids": [string]}`；无 inbox 消费的续接 turn 可为空 |
| `execution.interrupted` | `{"reason": "user"}`；`thread.interrupt` 异步结算标记 |
| `turn.resumed` | `{"trigger_message_id": string, "attempt": u32}`；重启恢复续跑尝试，`attempt` 从 1 递增，关联该触发周期 |
| `tool.call.started` | `{"call_id": string, "turn_id": string, "reply_message_id": string, "provider_call_id": string \| null, "tool_name": string, "input": JSON, "idempotency_key": string, "attempt": u32}`；M2 `attempt` 恒为 1 |
| `tool.call.completed` | `{"call_id": string, "status": "ok" \| "error", "result": JSON \| null, "error": {"agos_code": string, "message": string, "retryable": false} \| null, "duration_ms": u64}` |
| `tool.call.failed` | `{"call_id": string, "error": {"agos_code": string, "message": string, "retryable": false}}` |
| `job.started` | `{"job_id": string, "call_id": string, "turn_id": string, "reply_message_id": string, "tool_name": string, "job_type": "shell" \| "subagent", "description"?: string \| null, "input": JSON, "background": boolean, "notification_id": string \| null, "child_thread_id": string \| null}`；M2 `job_id = call_id` |
| `job.backgrounded` | `{"job_id": string, "notification_id": string}` |
| `job.completed` | `{"job_id": string, "status": "completed" \| "error" \| "cancelled", "output"?: string, "error"?: {"agos_code": string, "message": string, "retryable": false}, "timeout"?: boolean}` |
| `bot.deleted` | `{"reason": string \| null}` |
| `thread.terminated` / `thread.deleted` | 见下方「生命周期 tombstone payload」 |

- `inbox.enqueued`/`inbox.delivered`/`inbox.cancelled`/`inbox.delivery.changed` 完全对齐最新 opencode V2 `SessionInbox` 语义：pending inbox 行在 delivery 时删除，不保存 `promoted_seq`；`wake` 仅控制是否唤醒，不影响 durability；控制操作仅作用于 pending 项，已交付/不存在返回 conflict。`steer` promote 与 `queue` FIFO 语义见 [`threads.md`](threads.md)。
- `model.failed` 只表示**终态不可重试**（含 `cancelled`、`resume_exhausted`、`retry_exhausted`）；可重试失败只在调度器/内核内存记录，**不存在持久化的可重试失败/重试计划事件**（与 opencode V2 `session.retry.scheduled` 的差异是 Agos 刻意选择）。
- `tool.call.started` 必须先于执行副作用提交；每个 `call_id` 至多一个终态事件（`completed` 或 `failed`）。工具级失败走 `tool.call.completed(status="error")`，执行异常/中断/强制终止/重启清理走 `tool.call.failed`；重启/中断/强制终止清理统一使用 `agos_code="cancelled"`（可按工具/原因填写 message），执行异常使用对应非重试码（默认 `tool_execution_failed`）。
- Job 事件：backgroundable 工具在副作用前提交 `job.started`（`background=true` 时直接带 `notification_id`；foreground 为 `null`）；foreground 被 `thread.background` 转后台时提交 `job.backgrounded` 并分配 `notification_id`。Job 终态提交 `job.completed`；若有 `notification_id`，正常路径同一事务追加 synthetic 通知的 `inbox.enqueued`（id=`notification_id`，幂等），重启恢复另按下方矩阵做幂等 reconcile。每个 Job 至多一个终态。
- 生命周期 tombstone payload：`{"operation": "terminate" | "delete", "caused_by": {"kind": "thread_terminate" | "thread_delete" | "bot_delete", "root_thread_id": string | null, "bot_id": string | null}, "reason": string | null, "cancelled_open_turns": [string]}`。`operation` 与事件 kind 一致；`caused_by.kind` 为 `thread_terminate`/`thread_delete` 时 `root_thread_id` 为目标 Thread、`bot_id=null`；为 `bot_delete` 时 `bot_id` 为目标 Bot、`root_thread_id=null`。`reason` 在 M2 RPC 恒为 `null`；`cancelled_open_turns` 列出被该 tombstone 关闭的 open turn ID。
- 重放合成：
  - `turn.started` 由对应 `model.requested` 合成；`turn.failed` 只由持久态终态 `model.failed` 合成；`turn.completed` 将 `model.responded` 与同事务内 reply `message.appended` 按 `reply_message_id` 配对（配对缺失/不匹配/顺序错误视为日志损坏，重放拒绝）。
  - 协议 `inbox.delivered` 事件由持久事件 `inbox.delivered` 投影出的可见 Message 合成（`seq` 取该事件 seq）。
  - `turn.block.started` 与 `turn.text.delta` 为瞬时事件，不持久化、不参与重放。

## 持久化节点与重启恢复动作
以下五个持久化节点与恢复动作严格一一对应；每个节点的写入在同一 SQLite 写事务中原子提交（下列事件集合即事务边界）：

| 节点 | 持久化时机与同事务事件 | 崩溃后重启恢复动作 |
|---|---|---|
| 1. 输入入队与模型请求发出前 | `inbox.enqueued`（`thread.send`/synthetic 内部入队）；安全边界交付输入提交 `inbox.delivered`（删 pending 行 + 插入可见消息）；发起模型请求前提交 `model.requested` | 若已有 `inbox.delivered` 但无 `model.requested`/终态且属于未终止 work：不重复交付/不重复消费输入，按未终止 turn 恢复（受 recover 规则约束）；仅有 pending inbox 项时保持 pending，`wake=true` 的未消费项重新进入可运行工作集（`INV-PERSIST-3`） |
| 2. 模型成功返回时 | `model.responded` + assistant reply `message.appended` + 若含工具调用则同一事务写全部 `tool.call.started`（固定 `call_id`/`idempotency_key`）；若无工具调用则同事务写 `step.checkpointed` | 无工具调用：turn/step 已完成，不做任何事；有工具调用：按「工具与 Job 恢复」处理未终态调用，终态调用复用 |
| 3. 工具调用结果/Job 事件返回时 | `tool.call.completed`（`ok`/工具错误 `error`）或 `tool.call.failed` + 工具结果消息 `message.appended`；backgroundable 工具另有 `job.started`/`job.backgrounded`/`job.completed`（带通知时同事务 `inbox.enqueued` synthetic）；若为 Step 最后一个未终态工具则同事务 `step.checkpointed` | 复用已持久化结果/终态，不重复执行、不重复追加终态；后台 Job 不重跑，按 Job 恢复规则处理；Step 已 `step.checkpointed` 后继续下一次模型请求（新 turn，沿用触发消息，`message_ids=[]`） |
| 4. 不可重试失败（含 `cancelled`/`resume_exhausted`/`retry_exhausted`）时 | `model.failed`（终态，`retryable=false`）；强制终止时同一 tombstone 事务先写 `model.failed(cancelled)` 再写 tombstone；用户中断结算写 `model.failed(cancelled)` + `execution.interrupted(reason="user")`；重启清理截断模型尝试写 `model.failed(cancelled)`（随后按恢复规则决定续跑/耗尽） | turn 已终态，不重跑；错误保留供后续注入（见 [`threads.md`](threads.md) 的「错误上下文投影」）；中断标记阻止重启自动续跑 |
| 5. turn/step 明确完成或终止时 | 无工具响应的 `step.checkpointed`、工具阶段最后的 `step.checkpointed`、`model.failed`、`job.completed` 或 tombstone 已提交 | 终态已持久化，不做任何事 |

- 可重试模型失败**不写任何事件/不落库**；调度器/内核内存保存 `attempt_count`、`last_error`（仅最后一条）与 `next_attempt_at`，重启后丢失，从最后持久化节点重新发起模型请求（退避与计数重置）；达到配置的重试上限时由内核写终态 `model.failed`（`agos_code="retry_exhausted"`，见 [`models.md`](models.md)）。这是刻意取舍，避免 append-only 日志膨胀。
- 工具结果消息写入 canonical history 的格式见 [`threads.md`](threads.md) 的「内部 thread 金标准格式」：独立 Message，`source` 为 `tool`，内容为 `ContentBlock::ToolResult`；工具失败结果（含 `cancelled`）同样写入 `is_error=true` 工具结果消息，供下一次模型请求使用。

## 错误持久化与注入规则
- 所有模型错误必须归为可重试或不可重试（见 [`models.md`](models.md)）。可重试错误不持久化、不进入投影，也不产生 `turn.failed`；`turn.failed` 只由持久态 `model.failed` 合成，`error.retryable` 恒为 `false`。
- 不可重试错误、强制终止 `cancelled`、重试预算耗尽 `retry_exhausted`、重启恢复次数耗尽 `resume_exhausted` 持久化为 `model.failed`；`model.failed` 保留 `error.agos_code`、`message`、`retryable=false`。
- 投影到 ModelDriver 时，只注入**最近一条**已持久化终态错误到其之后交付的下一条 user 来源消息的投影中（不改写持久化原文，稳定 `<agos_error_context>` 标记与规则见 [`threads.md`](threads.md) 的「错误上下文投影」）；可重试错误忽略且不注入。终态失败后的新用户消息开启新 turn；中断/重启清理的 `cancelled` 也参与最近错误注入。

## 工具调用与 Job 持久化、ledger 与恢复
- 工具事件/幂等语义见 [`tools.md`](tools.md)：`tool.call.started` 必须与模型响应同一事务先于执行；每个 `call_id` 至多一个终态；`idempotency_key` 按 `(bot_id, idempotency_key)` 唯一。
- 派生投影 `tool_calls`（可由事件重建，`rebuild_projections` 清空重建）：
```sql
CREATE TABLE tool_calls (
  call_id TEXT PRIMARY KEY, bot_id TEXT NOT NULL, thread_id TEXT NOT NULL, turn_id TEXT NOT NULL,
  reply_message_id TEXT NOT NULL, provider_call_id TEXT, tool_name TEXT NOT NULL, input_json TEXT NOT NULL,
  idempotency_key TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('started','completed','failed')),
  result_json TEXT, error_json TEXT, started_at INTEGER NOT NULL, finished_at INTEGER,
  UNIQUE(bot_id, idempotency_key)
);
```
- 后台 Job 派生投影 `background_jobs`（由 `job.*` 事件重建；不以独立 KV marker 作为唯一真相）：
```sql
CREATE TABLE background_jobs (
  job_id TEXT PRIMARY KEY, bot_id TEXT NOT NULL, thread_id TEXT NOT NULL, call_id TEXT NOT NULL,
  turn_id TEXT NOT NULL, reply_message_id TEXT NOT NULL, job_started_seq INTEGER NOT NULL,
  tool_name TEXT NOT NULL, job_type TEXT NOT NULL CHECK(job_type IN ('shell','subagent')), description TEXT,
  input_json TEXT NOT NULL, child_thread_id TEXT,
  status TEXT NOT NULL CHECK(status IN ('running','completed','error','cancelled')),
  background INTEGER NOT NULL CHECK(background IN (0,1)),
  notification_id TEXT UNIQUE,
  notification_state TEXT NOT NULL CHECK(notification_state IN ('none','pending','admitted','delivered')),
  output_json TEXT, error_json TEXT, timeout INTEGER, started_at INTEGER NOT NULL, completed_at INTEGER
);
```
- Fork 日志与投影：fork 按 [`threads.md`](threads.md) 的确定顺序追加 `thread.created` → 复制 source 已确定历史事件（排除 pending inbox/未交付通知、source children 与 source 线程包装事件）→ tail-only 对复制未终态工具/open turn/step 的取消收尾事件 → `thread.forked` → fork 提示 synthetic 消息（同原子顺序 `inbox.enqueued` wake=false + `inbox.delivered` 直接交付、pending 为空）。复制事件带可选信封字段 `copied_from: {source_thread_id, source_seq}`，复制消息/领域 ID 由注入确定性映射派生；投影唯一约束 `(thread_id, source_thread_id, source_seq)` 与 `(thread_id, message_id)` 防重复，`thread.forked` 投影/replay 幂等。**prefix-preserving 契约**：复制历史的事件/消息内容、顺序、role、source/provenance 与 source 未改动一致，模型投影的已复制前缀与 source 在 fork 时点一致；取消结果/fork 提示只追加已复制前缀尾部，`thread.forked` 不渲染为模型消息；复制事件只作为只读 canonical history，不进入 fork 的活跃 `tool_calls`/`background_jobs`/幂等 ledger（无唯一键冲突，不归属可执行工具/后台 Job），fork 新产生的工具/Job 才进入 fork ledger。fork 提示由 `thread.forked`/fork 投影确定性生成（`source=system`/`provenance=system`/`wake=false`，稳定标记 `<agos_forked ...>` 与上述 `referenced_background_jobs` 快照，不含 output）。`background_jobs` 查询接口必须支持按 `thread_id` + `turn_id`/`reply_message_id`/`call_id`/`job_started_seq` + `notification_state` 查询（不依赖最后一轮），供 fork 提示与未来 compaction snapshot 复用；source Job 通知只按 source `thread_id + notification_id` 投递，不投递 fork（Q7/Q8）。
- `agos-storage` 查询/写入接口必须包含：工具按 `call_id`、`(bot_id, idempotency_key)`、`turn_id`/`thread_id`、未终态 `started` 查询与 CAS 更新；Job 按 `job_id`/`call_id`/`thread_id`（含多轮历史，按 `turn_id`/`reply_message_id`/`job_started_seq`/`notification_state` 过滤）、未终态与后台 Job、`notification_id` 查询与终态/通知状态 CAS 更新（`notification_state` 由 job 事件与 `inbox.enqueued`/`inbox.delivered` 投影：无 notification_id 为 `none`，已分配未 admitted 为 `pending`，已入队为 `admitted`，已交付为 `delivered`）；pending inbox 按 thread 入队序列查询、按 id 查询/取消/改 delivery；`inbox.delivery` CAS 删除并插入可见消息；fork 复制/`thread.forked` 写入需幂等且覆盖投影约束；投影重建覆盖全部新表。
- **TODO(M-compaction) 未来扩展点**：M2 不实现 compaction/context overflow/context switch；未来实现时必须按 [`threads.md`](threads.md) 的强制契约从 `background_jobs` ledger 确定性生成 active-background snapshot（`<agos_background_tasks>`，`provenance=system`）固化进 compaction 事件/摘要或按契约注入，不得取消/复制/迁移后台 Job，确保压缩后/终态通知/重启清理后不引用已取消死任务，并补齐 `INV-PERSIST-*`/`INV-THREAD-4/8`/`INV-TOOL-1` 真实测试；M2 现有 ledger/查询/测试是未来 snapshot 的基础。
- 崩溃窗口策略（opencode v2 at-most-once + Agos Job 扩展）：
  - `tool.call.started` 已持久化但无终态（无论执行前或执行中崩溃）：重启恢复统一追加 `tool.call.failed`（`agos_code="cancelled"`、`retryable=false`）与 `is_error=true` 工具结果消息，**绝不自动重新执行该工具**；错误结果提供给模型继续下一次模型请求；M2 不自动重试未终态工具调用。
  - 已持久化终态（`tool.call.completed` 或终态 `tool.call.failed`）：恢复直接复用，不重复执行、不重复追加终态（`INV-PERSIST-4`）。
  - 模型响应与 `tool.call.started` 意图同事务先于工具执行，消除模型重跑生成新 `call_id` 的窗口。
  - 强制终止/中断时工具或 Job 在途：尽力取消、不等待、不回滚已发生副作用、不自动重试；`tool.call.failed(cancelled)`/`job.completed(cancelled)` 与必要 synthetic 通知按中断/终止规则写入（tombstone Thread 不投递唤醒通知；中断取消通知 `wake=false`）。
- **后台任务异常重启矩阵**（每行：崩溃时已持久状态 → 重启清理/恢复动作 → 重跑/通知/幂等）：

| 场景 | 崩溃时已持久状态 | 重启清理/恢复动作 | 重跑 / 通知 / 幂等 |
|---|---|---|---|
| a. 普通非 backgroundable 工具（`fake_echo`/`fake_gate`）在途 | `tool.call.started` 无终态，无 Job | 追加 `tool.call.failed(cancelled)` + `is_error=true` 工具结果消息；若为 Step 最后一个工具则 `step.checkpointed`；由 top-level turn 自动恢复的下一次模型请求消费该错误结果 | 不重跑；不产生 synthetic 后台通知；终态唯一 |
| b. foreground backgroundable 工具（`fake_shell`/`fake_subagent` 默认 block）在途 | `tool.call.started` 无终态；`job.started`（foreground，`notification_id=null`）；`fake_subagent` 有子线程 | 同 a 清理 stale 工具（`cancelled`）并把错误结果交给 top-level 恢复 turn；对应 foreground Job 标 `job.completed(cancelled)` 且不产生后台通知；若为 `fake_subagent`，**子线程不 resume**，子线程未完成 turn/工具按统一异常清理关闭为 `cancelled`（保持 `active` 可后续显式操作） | 工具/Job/子线程均不重跑；无非用户要求的后台 synthetic 通知；消息/终态幂等 |
| c. backgrounded `fake_shell` Job（已返回 running 工具结果、后台运行中） | `tool.call.completed(status="ok", result.status="running")`；`job.started`/`job.backgrounded`/`job.started(background=true)` 与 `background_jobs.status="running"`；`notification_id` 已持久 | 进程已死无法重跑工作：追加 `job.completed(status="cancelled")`；向 owning Thread admit 一次 synthetic 取消通知（`notification_id` 幂等，文本含 `Command cancelled because the server restarted`，`delivery="steer"`、`wake=false`，不额外唤醒；若该 Thread 正在 top-level 恢复，则由恢复 turn 在下一安全边界收到）；若 Job 终态已完成则走完成通知/不重复投递 | 不重跑；恰好一次通知（按 `notification_id` reconcile）；先 `inbox.enqueued` 后 delivery 天然幂等 |
| d. backgrounded `fake_subagent` Job（已返回 running、子线程运行中） | 同 c 的 `fake_subagent` 变体；`child_thread_id` 与子线程未完成状态 | **用户决定：child thread 不自动 resume**，不实现 V2 `prepareResume`/child 10 次恢复逻辑；子线程未完成 turn/工具统一清理为 `cancelled`、不自动续跑，保持 `active` 可被后续显式 send/工具继续；父线程该后台 Job 标 `job.completed(status="cancelled")`，向父线程投递一次 durable synthetic 取消/失败通知（`wake=false`，`notification_id` 幂等，参考 `<subagent ... state="cancelled">Subagent cancelled</subagent>`）；若子线程已完成/结果已持久化则按已完成结果通知处理 | 父/子均不重跑；父恰好一次通知；子线程不自动恢复 |
| e. 已持久化工具/Job 终态后崩溃 | `tool.call.completed`/`tool.call.failed`（及必要时 `job.completed`）已提交 | 直接复用终态；不重复执行、不重复追加终态事件、不重复执行工具副作用（`INV-PERSIST-4`） | 不重跑；无新增终态；若带通知按 f/g/h 处理 |
| f. Job 终态已持久化但 synthetic 通知尚未 admit | `job.completed` 已提交且带 `notification_id`，但事件日志中无同 id 的 `inbox.enqueued`（正常路径同事务不会出现；覆盖拆分事务/恢复中断/未来实现） | 重启按终态事件重建 ledger 并判断对应 synthetic 通知缺失，则按 `notification_id` 幂等补 admit 对应 synthetic `inbox.enqueued`（`wake=false`/正常完成按原规则）；不重跑 Job | 不重跑；补发一次；重复补发同 ID 被 inbox reconcile 忽略 |
| g. synthetic 通知已 admit 但未 delivery（pending inbox） | `inbox.enqueued`（pending inbox 行）存在 | 保留 pending inbox 行，按 steer/queue、wake=false/中断保留规则等待下一次 promote/delivery；不重复创建同 id 项 | 不重跑；不重复入队；delivery 由正常规则触发 |
| h. 通知已 delivered/清理前崩溃 | `inbox.delivered` 已提交（pending 行删除、可见 synthetic 消息插入） | 幂等 reconcile：检查 `notification_id` 对应消息已交付/存在则视为完成，不重复投递；无独立清理 marker 窗口，清理可重入 | 不重复 synthetic 消息；无重复通知 |
| i. 复活执行 | 任意持久后台状态 | **无任何持久后台状态依赖“复活执行”**：所有后台 Job/后台任务重启后都不重新执行（at-most-once）；继续工作只能由用户/模型新操作显式触发（新 tool call/send/resume） | 不重跑；不承诺外部副作用 exactly-once |
- M4 可对声明幂等的工具扩展 `idempotency_mode`（`at_most_once` 默认 / `at_least_once` 预留）；v0/M2 固定 `at_most_once`。

## 生命周期 tombstone、中断结算与事务原子性
- `v0.bot.delete`、`v0.thread.terminate`、`v0.thread.delete` 每个操作在**一个 SQLite 写事务**内完成：校验存在/当前状态 → 按确定顺序关闭受影响 Thread 的未终态工作（含取消后台 Job）→ 追加全部 tombstone → 更新投影状态为 `deleted`/`terminated` → 提交。RPC 结果 `{affected_thread_ids}` 返回时 tombstone 已提交，不等待在途 Step。
- 级联语义与状态单调规则见 [`threads.md`](threads.md)；强制终止沿 `parent_thread_id` 递归全部 Subthread。事务内事件顺序固定：
  - `bot.delete`：先追加 `bot.deleted`，再按确定顺序处理该 Bot 全部 Thread（森林前序：根按 `thread_id` 升序，父先于子，同层按 `thread_id` 升序），每个 Thread 先写关闭事件再写 `thread.deleted`。
  - `thread.terminate`/`thread.delete`：按根先于后代前序（同层 `thread_id` 升序）遍历受影响 Thread；每个 Thread 先写关闭事件再写自身 tombstone，然后处理下一个 Thread。
  - 单 Thread 关闭事件顺序：先按 `tool.call.started` seq 升序为未终态工具追加 `tool.call.failed(cancelled)`（取消的 Job 追加 `job.completed(cancelled)`，不向 tombstone Thread 投递 synthetic 通知），再若存在未响应（无 `model.responded`/`model.failed`）的 `model.requested` 则追加终态 `model.failed(cancelled)`，最后追加 `thread.terminated`/`thread.deleted`。`cancelled_open_turns` 列出该 Thread 被关闭的 open turn ID（含工具阶段未完成 turn，按 `turn_id` 升序）。
- 事务提交后：调度器移除受影响 Thread 并释放槽位，清除子树内外等待边并递归重算外部等待者优先级；迟到模型/工具结果因 Thread 状态非 Active 在 storage 写入事务中被拒绝或丢弃；pending inbox 保留只读、不消费、不再调度；后台 Job 取消；历史保持只读可查。等待关系与调度队列不持久化。
- **用户中断结算**：`v0.thread.interrupt` 是 fire-and-forget，RPC 立即返回 `{interrupted}`；内核异步结算（同一或等价原子事务组）写 `tool.call.failed(cancelled)` + 工具错误结果消息、`model.failed(cancelled)`（若存在 open `model.requested`）、`job.completed(cancelled)` 与 `wake=false` 取消通知（若有后台 Job）、`execution.interrupted(reason="user")`；不改写已交付历史、不删除 pending inbox、不写 tombstone、Thread 保持 Active；迟到结果被忽略。`execution.interrupted` 是后续重启恢复不自动续跑该意图的持久标记；下一次新的 wake/send/resume 开启新执行意图。
- 事务提交/中断结算后重复生命周期操作幂等且不追加事件/不改变状态：已 `Deleted` 再 delete 或 terminate 返回空列表；已 `Terminated` 再 terminate 返回空列表；`Terminated` 上 delete 允许升级为 `Deleted`；`Deleted` 不得降级为 `Terminated`。同一事务内写入拒绝任何会产生无主活跃 Thread 的操作（`INV-PERSIST-5`）。

## 恢复流程（含 R2 X1 与子线程不 resume）
1. 启动校验 schema 版本；旧 schema（含 M1 v3、pre-P5）拒绝启动并提示新建数据目录。
2. 读取事件日志并校验完整性，重放重建/校验派生视图：Bot/Thread 状态、`parent_thread_id`、优先级、canonical thread store、pending inbox、`tool_calls`/`background_jobs` ledger、turn 恢复尝试计数；记忆文件/检索索引属 M3。
3. 清理异常尾部：对所有 `tool.call.started` 无终态者追加 `tool.call.failed`（统一 `agos_code="cancelled"`）与 `is_error=true` 工具结果消息，必要时随之提交 `step.checkpointed`；不自动重新执行。未终态 Job 按上述 Job 恢复规则处理（不重跑，shell/subagent 后台均 `cancelled` + `wake=false` synthetic 通知；subagent 不 resume 子线程）。
4. 子线程（`parent_thread_id != null`）：不自动 resume；其未完成 turn 按异常清理关闭（未响应模型尝试补 `model.failed(cancelled)`、未终态工具补 `tool.call.failed(cancelled)` + 错误结果、Job 取消），Thread 保持 `active`，等待父线程后续显式操作，不计数/不注入重启 continuation 自动续跑；后台 fake_subagent 子线程同样不 resume。
5. 对每个 top-level（`parent_thread_id == null`）Active Thread：
   - 若最近执行带有后续 `execution.interrupted(reason="user")` 标记且之后无新的 wake：视为用户中断已结束，不自动续跑（pending inbox 保留，等待下一次 send/steer/resume）。
   - 未终止 turn 的截断模型尝试（`model.requested` 无 `model.responded`/`model.failed`）：追加 `model.failed(cancelled)` 关闭该尝试。
   - 存在未完成的 top-level turn（截断模型尝试、已交付输入但无模型终态、工具阶段已结束/清理后待续接等）：检查该触发周期的恢复预算。每次自动恢复先计算 `attempt = 该触发周期已有 turn.resumed 次数 + 1`；`attempt > max_restart_resume_attempts`（默认 10，`[recovery]` 配置）时不续跑，写不可重试终态 `model.failed`（`agos_code="resume_exhausted"`、`message="Execution was interrupted repeatedly and will not be resumed automatically."`、`retryable=false`；若无可引用 open attempt 则分配新的 turn_id/reply_message_id 记录），该 turn 终止且不再自动续跑；否则追加 `turn.resumed`（attempt）、入队确定性 restart continuation synthetic inbox item（type synthetic、delivery steer、wake=true，文本见 [`threads.md`](threads.md)），并由调度器按正常 promote 后创建续接 turn（`message_ids=[]`，不重复交付/消费用户输入，沿用原触发消息）。每次恢复注入的 continuation 说明在事件与模型上下文可见。
   - 存在尚未交付的 `wake=true` pending inbox item（且未被 interrupt 意图挂起）作为普通新工作进入可运行集合；`wake=false` pending 保持等待下一次 wake。
   - 终态失败 turn 不再自动重跑；tombstone Thread 不进入可运行集。
6. 将可运行工作按持久事件序（确定性）喂给调度器重建内存队列并重新分配槽位；内存重试等待队列为空，等待边（`waiting_on`/`waiters`）不持久化、按重建后的父子关系与当前阻塞工作重新推导，不把内存等待状态当作持久真相。

## 测试计划（后续 WP 实现时引用）
- 持久化节点恢复测试（注入时钟/ID、Mock/fake driver 与测试进程重启或 SIGKILL）：节点 1 在 `inbox.enqueued`/`inbox.delivered`/`model.requested` 各窗口崩溃，重启不重复交付/消费、按规则续跑；节点 2 无工具响应提交后重启不重跑；含工具调用时模型响应与 `tool.call.started` 同事务、崩溃后工具 `cancelled` 不重跑；节点 3 工具结果提交后重启复用结果、不重复执行工具并继续下一次模型请求；节点 4 不可重试失败/中断/重启截断提交后 turn 终态规则与错误注入；节点 5 完成/tombstone 提交后重启无动作。每个节点断言事件集合在同一事务原子提交。
- 工具/Job 异常重启矩阵测试（必须引用 `INV-PERSIST-1/2/3/4`、`INV-TOOL-1`）：a 普通 foreground 工具 crash 清理不重跑且无 synthetic；b `fake_shell`/`fake_subagent` foreground crash 清理、`fake_subagent` 子线程不 resume 且未完成 turn 标 cancelled；c backgrounded `fake_shell` 重启标 cancelled（不重跑）+ `wake=false` synthetic 取消通知按 `notification_id` 恰好一次；d backgrounded `fake_subagent` 重启不 resume 子线程 + 父线程一次取消通知；e 终态复用不重复执行/不重复终态；f 构造终态已持久化但通知未 admit 时重启补 admit 且重复恢复幂等；g pending 通知保留不重复；h delivered 后重复恢复不重复 synthetic 消息；i 无后台复活执行；`background_jobs`/`tool_calls` 从事件重建；同 key 同规范参数返回缓存、不同参数 `idempotency_conflict`；top-level 恢复最多 10 次后 `resume_exhausted`、child 不 resume。
- Inbox 测试：`inbox.enqueued`/`delivered`/`cancelled`/`delivery.changed` 重放重建；同 id/thread/type admission 幂等不重复事件；steer 边界合并 promote、queue FIFO 逐条、promote 原子删除 pending 行并插入可见消息（无 `promoted_seq`）；中断保留 pending；工具失败不丢输入。
- 生命周期/中断测试：多级子树 terminate/delete/bot.delete 单事务全部 tombstone + `cancelled` 事件、顺序确定、`affected_thread_ids` 一致、重复调用空列表/不追加事件、terminated 升级 deleted、迟到写入拒绝；interrupt fire-and-forget 返回、异步结算 `model.failed/tool.call.failed(cancelled)` + `execution.interrupted`、保留 inbox、不自动续跑、`resume=true` 仅 steer；重启恢复最多 10 次后 `resume_exhausted`、child 不 resume。
- Fork / background ledger / prefix 测试（真实可测，引用 `INV-PERSIST-1/2/3/4`、`INV-THREAD-4/8`、`INV-TOOL-1`）：多轮历史 `background_jobs` 按 thread + turn/reply/call/started_seq/notification_state 查询；fork 完整历史拷贝（含 completed compaction 摘要、工具调用/结果、记忆注入消息）且 pending inbox 不复制（fork pending 为空）；复制历史中运行中工具在 fork 尾部补 `tool.call.failed(cancelled)`/错误工具结果，open turn/step 收尾不悬空且不重跑；fork 提示包含引用 source 后台任务状态快照且不含 output，未引用任务不列；fork active `background_jobs` ledger 为空且 source Job 后续完成/失败/取消通知只投递 source 不投递 fork；fork 之后新 Job 归 fork；Q7/Q8 生命周期；fork replay/重复恢复幂等（确定性 copied IDs、唯一约束、`thread.forked` 幂等）；prefix-preserving 测试：source（长历史、completed compaction 摘要、记忆注入、已完成后台工具调用、当前 running tool）与 fork 模型请求投影公共前缀消息序列/token 归一化表示完全一致，只有尾部取消结果/提示不同，source 后续新消息不影响已复制前缀，pending inbox 不影响 canonical 前缀，`thread.forked` 不渲染为模型消息，共享 prefix cache 范围到复制历史尾部；fork 中 source child 引用不可继续校验；TODO(M-compaction) 契约检查（现有 ledger/查询测试为未来 snapshot 提供基础）。
- 旧数据目录测试：M1 v3 与 pre-P5 旧 schema 启动均拒绝并给出新建数据目录提示；空库按 M2 终态 schema 初始化。`INV-PERSIST-1..5`（M2 范围）测试必须引用对应编号；`INV-PERSIST-6` 留待 M3。

## 阶段边界（M1 / M2）
M1 的 `commit_step`、`message.enqueued`/`inbox.consumed` 与部分失败语义已按上述 M2 终态节点/事件取代，不保留兼容层；M2 完整实现本节 inbox、恢复、重试边界、生命周期级联、工具/Job 幂等底座。M3 实现记忆同步相关事件与 `INV-PERSIST-6`，M4 接入真实工具/权限/workspace/完整工具循环复用本契约。

## 约束
- **INV-PERSIST-1**：任何持久状态的变更必须先追加事件并成功提交，才对其他组件可见。
- **INV-PERSIST-2**：所有派生视图（含 pending inbox、`tool_calls`、`background_jobs`、状态投影与调度队列）必须可以从事件日志重建；不得存在只存于内存或仅存于派生文件的关键状态。
- **INV-PERSIST-3**：未确认消费的消息在重启后必须重新进入可运行工作集，且不会因重启丢失。
- **INV-PERSIST-4**：已完成并持久化的工具调用在恢复时不得重复执行副作用。
- **INV-PERSIST-5**：Bot 删除与 Thread 终止/删除必须通过追加 tombstone 事件持久化；只要拥有者被删除/终止，其全部后代必须在同一事务记录级联 tombstone，历史只读保留，不得出现无主活跃 Thread。
- **INV-PERSIST-6**：`memory_change_applied`、`MemoryChangeBlock` 追加与 `thread.last_memory_revision` 推进必须原子提交，且恢复重放不得为同一唤醒重复追加块（属 M3）。

## 待定问题
- **Q-PERSIST-2**：事件日志的压缩/归档方式，以及 v0 之后事件 schema 演进的迁移策略细节。
- **Q-PERSIST-3**：记忆文件物化与事件日志的一致性恢复方式（例如物化落后时如何重建）。
