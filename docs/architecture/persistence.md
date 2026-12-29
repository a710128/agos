# 持久化与恢复
状态：accepted（2026-12-28）
## 范围
负责：存储引擎与事务边界、事件日志作为真相来源、M2 终态事件类型与 payload schema、派生视图与工具/Job ledger、持久化节点与崩溃恢复动作、错误/工具/Job/中断/生命周期的持久化规则、数据目录版本策略与恢复流程。

不负责：运行目录与文件路径（见 [`kernel.md`](kernel.md)）、Thread/inbox/错误注入投影格式（见 [`threads.md`](threads.md)）、调度策略（见 [`scheduler.md`](scheduler.md)）、模型错误分类/重试配置与退避（见 [`models.md`](models.md)）、工具语义（见 [`tools.md`](tools.md)）。
## 存储引擎、事务与数据目录版本
- 采用 **SQLite WAL**（`rusqlite` 的 `bundled` 特性内嵌），数据库位于运行目录 `data/agos.db`（含 WAL/SHM 伴随文件），路径与权限见 [`kernel.md`](kernel.md) 的「运行目录与配置」。
- 同一时刻只有一个串行写者，写事务串行提交；连接设置 `synchronous=FULL`，保证已提交事件不因进程或主机掉电丢失。事件追加与对应投影必须在同一事务原子提交。选型理由见 [ADR-0007](../decisions/ADR-0007-sqlite-wal-single-writer-storage.md)。**提交后响应与提交顺序规则**：任何会改变持久状态的 RPC/命令/工具结果成功响应，必须在对应 SQLite 写事务提交成功后才返回/发送给调用方；事务失败返回错误并回滚，不得产生部分事件/投影。该规则约束响应/结果通知时机，不禁止按既有设计在副作用前先持久化请求/意图记录（用户请求准入、`tool.call.started`、`job.started`、模型请求前检查点等保持先写）；异步部分仅做模型/工具取消、等待工作线程退出、模型槽位释放与丢弃迟到结果。并发/同刻事件（后台 Job 完成、`wait` 返回/超时、`thread.background`、`interrupt`、`terminate`/`delete`/tombstone 等）的最终状态由单写者事务提交顺序决定，后提交事务必须读取先提交状态/CAS 约束，不覆盖已终态/不重复消费；同刻 Job 终态与 `wait` 超时先在同一写事务检查 Job 终态，已终态则返回结果而不误报 `timeout`/不丢结果；被取消/终止/已结束 `wait` 后的迟到结果与完成通知不再写终态/不再投递。
- `agos-storage` 负责存储引擎、事务、派生视图投影与迁移文件（只放在 `agos-storage/migrations/`）。
- **v0 不做向前兼容**：M2 schema 是终态设计，不提供兼容字段或从 M1 v3 数据目录的迁移路径。启动打开数据库时校验 schema 版本；检测到 M1 v3 或更早的旧 schema 必须拒绝启动并向 stderr 输出清晰错误，提示新建数据目录；既有 pre-P5 旧库拒绝检查与错误路径保留。迁移只从空库建立当前 schema。
## 事件日志为真相来源
- 内核维护追加写（append-only）的**事件日志**，记录所有影响持久状态的事件；事件一旦写入不可修改、不可删除，纠正通过追加新事件表达。
- 事件日志是**单一全局日志**，每条事件带全局 `seq`、`kind`、`bot_id`、`thread_id`（可为空）、`payload`、`created_at` 信封字段。`seq` 单调递增，供协议订阅排序与重放使用。
- 以下都是可重建的**派生视图**：canonical thread store 物化结果、Bot/Thread 状态与父线程/优先级投影、待交付 inbox 投影、`last_memory_revision`、记忆文件、检索索引、`tool_calls` 与 `background_jobs` ledger、turn 恢复尝试计数、调度队列与等待边。派生视图必须可以仅通过重放事件日志重建；M2 不以独立键值（KV）标记作为唯一持久边界。
- 记忆变更内容与同步块规则见 [`memory-store.md`](memory-store.md)；记忆相关事件仍遵循同一信封与加性演进规则。

### 事件类型（M2 终态）
| 事件 `kind` | 含义 |
|---|---|
| `bot.created` | Bot 创建 |
| `thread.created` | Thread 创建（含根、内部创建的子线程与 fork 子线程） |
| `thread.forked` | Thread fork 记录（source/boundary/引用到的 source background jobs 快照与审计，不渲染为模型消息） |
| `inbox.enqueued` | 一条持久 inbox 项入队（`user`/`synthetic`，含 `delivery`/`wake`） |
| `inbox.delivered` | 交付待交付 inbox 项：同事务删除待交付行并插入可见 canonical Message |
| `inbox.cancelled` | 取消尚未交付的待交付 inbox 项（删除待交付行） |
| `inbox.delivery.changed` | 修改尚未交付 inbox item 的 `delivery`（`steer`/`queue`） |
| `model.requested` | 持久化一次 turn 的模型请求意图（在发起调用前提交） |
| `model.responded` | 模型成功返回归一化响应（含文本和/或工具调用意图） |
| `model.failed` | **终态**不可重试模型失败（含 `cancelled`、`resume_exhausted`、`retry_exhausted`）；可重试失败不持久化 |
| `message.appended` | 消息追加到 Thread 权威历史（assistant 回复、工具结果消息等；inbox 交付消息经 `inbox.delivered` 插入） |
| `step.checkpointed` | 一个 Step 明确完成（含其工具阶段）的检查点提交 |
| `execution.interrupted` | 用户 `thread.interrupt` 同步结算标记（`reason="user"`），在 RPC 返回前随取消终态同一事务提交，抑制重启自动续跑/挂起待激活 wake 意图 |
| `turn.resumed` | 重启恢复对顶层未终止 turn 发起一次自动续跑尝试 |
| `tool.call.started` | 工具调用执行副作用前的持久意图 |
| `tool.call.completed` | 工具调用终态：工具返回结果（`ok`）或工具级错误结果（`error`） |
| `tool.call.failed` | 工具调用终态执行异常/取消/重启清理，区别于工具返回的错误结果 |
| `job.started` | 可后台工具的后台 Job 开始（在执行副作用前提交） |
| `job.backgrounded` | 前台阻塞 Job 被转为后台观察（分配 `notification_id`） |
| `job.completed` | Job 终态（`completed`/`error`/`cancelled`，含超时标记与 `wait` 抑制通知标记） |
| `job.wait_consumed` | `wait` 对已终态任务取得结果并消费/抑制其未交付合成通知的记录 |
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
| `thread.forked` | `{"source_thread_id": string, "boundary": {"source_seq": u64}, "referenced_background_jobs": [{"job_id": string, "call_id": string, "tool_name": string, "job_type": "shell" \| "subagent", "status": "running" \| "completed" \| "error" \| "cancelled", "child_thread_id"?: string \| null, "description"?: string \| null}], "copied"?: {"event_count": u32, "first_source_seq": u64 \| null, "last_source_seq": u64 \| null}}`；快照不含 output/结果正文；fork 提示消息不在此 payload 内重复正文；空源无已确定复制事件时允许 fork，`boundary.source_seq=0` 作为哨兵值且 `copied` 审计为 `event_count=0`、`first_source_seq=null`、`last_source_seq=null` |
| `inbox.enqueued` | `{"item": InboxItem}`；`InboxItem = {"id": string, "type": "user" \| "synthetic", "delivery": "steer" \| "queue", "wake": boolean, "source": Source, "content": [ContentBlock], "dedup_key": string, "metadata"?: JSON, "created_at": u64}` |
| `inbox.delivered` | `{"inbox_id": string, "item_type": "user" \| "synthetic", "message": Message}`；`item_type` 是权威的 user/synthetic 判定字段（等于待交付 inbox 项的 `type`，且 `message.item_type == item_type`）；投影校验对应待交付 inbox 行存在且其 `type` 与 `item_type` 一致、删除待交付行并插入 `message` 作为可见 canonical Message（`message.id == inbox_id`，保留 `item_type`/source/content/metadata）。事件携带完整 `item_type` 与 `message`，因此重放、fork 复制与错误注入仅凭事件日志即可判定 user/synthetic，不依赖已删除的待交付行；行不存在、type 不匹配或 message.item_type 不一致均拒绝 |
| `inbox.cancelled` | `{"inbox_id": string, "reason": "user" \| "wait_consumed"}`；仅允许待交付项，投影删除待交付行、不写历史；`reason="wait_consumed"` 表示被 `wait` 工具取得结果而失效，`user` 表示用户取消 |
| `inbox.delivery.changed` | `{"inbox_id": string, "delivery": "steer" \| "queue"}`；仅允许待交付项，投影更新待交付行 delivery |
| `model.requested` | `{"turn_id": string, "trigger_message_id": string, "reply_message_id": string, "message_ids": [string]}`；`message_ids` 可为空（工具/恢复续接 turn） |
| `model.responded` | `{"turn_id": string, "reply_message_id": string, "content": [ContentBlock], "finish_reason": string, "usage"?: JSON}` |
| `model.failed` | `{"turn_id": string, "trigger_message_id": string, "reply_message_id": string, "error": {"agos_code": string, "message": string, "retryable": false}}` |
| `message.appended` | 同一 Message 对象（`content` 可含 `text`、内部 `tool_call`、`tool_result` 块，可带 `metadata`） |
| `step.checkpointed` | `{"turn_id": string, "reply_message_id": string, "consumed_message_ids": [string]}`；无 inbox 消费的续接 turn 可为空 |
| `execution.interrupted` | `{"reason": "user"}`；`thread.interrupt` 在同一 SQLite 写事务中同步提交的中断结算标记（每受影响 Thread 一条，位于该 Thread 关闭事件之后、RPC 返回之前） |
| `turn.resumed` | `{"trigger_message_id": string, "attempt": u32}`；重启恢复续跑尝试，`attempt` 从 1 递增，关联该触发周期 |
| `tool.call.started` | `{"call_id": string, "turn_id": string, "reply_message_id": string, "provider_call_id": string \| null, "tool_name": string, "input": JSON, "idempotency_key": string, "attempt": u32}`；M2 `attempt` 恒为 1 |
| `tool.call.completed` | `{"call_id": string, "status": "ok" \| "error", "result": JSON \| null, "error": {"agos_code": string, "message": string, "retryable": false} \| null, "duration_ms": u64}` |
| `tool.call.failed` | `{"call_id": string, "error": {"agos_code": string, "message": string, "retryable": false}}` |
| `job.started` | `{"job_id": string, "call_id": string, "turn_id": string, "reply_message_id": string, "tool_name": string, "job_type": "shell" \| "subagent", "description"?: string \| null, "input": JSON, "background": boolean, "notification_id": string \| null, "child_thread_id": string \| null}`；M2 `job_id = call_id` |
| `job.backgrounded` | `{"job_id": string, "notification_id": string}` |
| `job.completed` | `{"job_id": string, "status": "completed" \| "error" \| "cancelled", "result": JSON \| null, "output": string \| null, "error": {"agos_code": string, "message": string, "retryable": false} \| null, "timeout"?: boolean, "notification_suppressed_by_wait"?: boolean}`；`result` 为任务完整结构化结果（`status=completed` 时恒非空且与同名工具结果 `result` 同形，例如 `fake_shell` 含 output/truncated/exit/signal/timeout 等、`fake_subagent` 含 thread_id/status/output；供 `wait` 返回结构化结果与通知重建）；`output` 为提取的文本输出（可为空串，用于 synthetic 通知文本；非 completed 可为 null）；`error` 在 `status=error` 时非空、completed 时为 null（cancelled 可为 null 或带 `agos_code="cancelled"`）；`timeout=true` 表示执行超时终止工作。终态写入时投影 `background_jobs.result_json/output_json/error_json/timeout`；`notification_suppressed_by_wait=true` 表示终态时存在活跃 `wait` 已取得结果，不写 `inbox.enqueued`，投影 `notification_state=consumed_by_wait` |
| `job.wait_consumed` | `{"job_id": string, "wait_call_ids": [string], "notification_id": string \| null}`；仅用于 `wait` 发现任务已终态且其通知仍为 `pending`/`admitted` 的情形：每个 `job_id` 至多一个 `job.wait_consumed`（幂等/唯一键 `job_id`）；首个 CAS 成功的写事务按 `call_id` 升序在 `wait_call_ids` 记录本次同事务取得结果的全部活跃 wait 调用 ID（这些 wait 只能属于拥有该 Job 的同一 Thread；若 Job 关联子线程，该 Thread 即子线程的唯一创建者父线程，每个子线程最多被其唯一创建者父线程等待），将 `notification_state` CAS 为 `consumed_by_wait`（若通知已 `admitted`，同事务写 `inbox.cancelled(reason="wait_consumed")`）并写对应 wait 的 `tool.call.completed` 与结果消息。并发等待同一 job 时串行写者保证只有一个事务发出 `job.wait_consumed`；CAS 失败或后续到达的 wait 重读终态行及其 `result_json`/`error_json` 后直接返回已有结果并写自己的 `tool.call.completed`+结果消息，不再写 `job.wait_consumed`/取消通知，结果不丢失且通知不重复消费/取消；重放遇到重复 `job.wait_consumed` 按幂等去重处理（不重复转移通知状态、不重复取消通知） |
| `bot.deleted` | `{"reason": string \| null}` |
| `thread.terminated` / `thread.deleted` | 见下方「生命周期 tombstone payload」 |

- `inbox.enqueued`/`inbox.delivered`/`inbox.cancelled`/`inbox.delivery.changed` 对齐 opencode 最新 `SessionInbox` 语义：待交付 inbox 行在交付时删除，不保存 `promoted_seq`；`wake` 仅控制是否唤醒，不影响持久性；控制操作仅作用于待交付项，已交付/不存在返回 conflict。`steer`/`queue` 提升规则见 [`threads.md`](threads.md)。
- `model.failed` 只表示**终态不可重试**（含 `cancelled`、`resume_exhausted`、`retry_exhausted`）；可重试失败与重试等待只在调度器/内核内存记录，**不产生任何持久化事件或数据库行**：重试不写 `model.requested`、不写 `turn.started`，也不存在重试计划事件（与 opencode 最新 `session.retry.scheduled` 的差异是 Agos 刻意选择）。同一未终止 turn 只在节点 1（首次用户请求/输入与模型请求）、节点 2/3（成功/工具结果）或节点 4（终态失败）写事件；重试只是同一开放 turn 内再次发起模型请求；成功时以同一 `turn_id`/`reply_message_id` 写 `model.responded` 配对既有 `model.requested`，`retry_exhausted` 时以同一 `turn_id`/`reply_message_id` 写终态 `model.failed`，协议层 `turn.started`/`turn.completed`/`turn.failed` 各至多一次；重复提交失败/响应由存储层拒绝或幂等去重（同一 turn 至多一个终态响应/失败、每个 `model.requested` 至多一次终态配对）。
- `tool.call.started` 必须先于执行副作用提交；每个 `call_id` 至多一个终态事件（`completed` 或 `failed`）。工具级失败走 `tool.call.completed(status="error")`，执行异常/中断/强制终止/重启清理走 `tool.call.failed`；重启/中断/强制终止清理统一使用 `agos_code="cancelled"`（可按工具/原因填写 message），执行异常使用对应非重试码（默认 `tool_execution_failed`）。
- Job 事件：可后台工具在副作用前提交 `job.started`（`background=true` 时直接带 `notification_id`；前台为 `null`）；前台被 `thread.background` 转后台时在同一 SQLite 写事务原子提交 `job.backgrounded`（分配 `notification_id`）、原前台工具调用 `tool.call.completed(status="ok", result.status="running")` 与对应工具结果消息 `message.appended`、以及转后台系统提醒合成 `inbox.enqueued`；提交后才返回 `backgrounded_job_ids`，等待边移除/优先级还原由提交后调度命令处理，不出现半转换。Job 终态提交 `job.completed`；若有 `notification_id`，正常路径同一事务追加 synthetic 通知的 `inbox.enqueued`（id=`notification_id`，幂等），重启恢复另按下方矩阵做幂等核对。每个 Job 至多一个终态。
- 生命周期 tombstone payload：`{"operation": "terminate" | "delete", "caused_by": {"kind": "thread_terminate" | "thread_delete" | "bot_delete", "root_thread_id": string | null, "bot_id": string | null}, "reason": string | null, "cancelled_open_turns": [string]}`。`operation` 与事件 kind 一致；`caused_by.kind` 为 `thread_terminate`/`thread_delete` 时 `root_thread_id` 为目标 Thread、`bot_id=null`；为 `bot_delete` 时 `bot_id` 为目标 Bot、`root_thread_id=null`。`reason` 在 M2 RPC 恒为 `null`；`cancelled_open_turns` 列出被该 tombstone 关闭的未完成 turn ID。
- 重放合成：
  - `turn.started` 由对应 `model.requested` 合成；`turn.failed` 只由持久态终态 `model.failed` 合成；`turn.completed` 将 `model.responded` 与同事务内 reply `message.appended` 按 `reply_message_id` 配对（配对缺失/不匹配/顺序错误视为日志损坏，重放拒绝）。
  - 协议 `inbox.delivered` 事件由持久事件 `inbox.delivered` 投影出的可见 Message 合成（`seq` 取该事件 seq）。
  - `turn.block.started` 与 `turn.text.delta` 为瞬时事件，不持久化、不参与重放。

## 持久化节点与重启恢复动作
以下五个持久化节点与恢复动作严格一一对应；每个节点的写入在同一 SQLite 写事务中原子提交（下列事件集合即事务边界）：

| 节点 | 持久化时机与同事务事件 | 崩溃后重启恢复动作 |
|---|---|---|
| 1. 输入入队与模型请求发出前 | `inbox.enqueued`（`thread.send`/synthetic 内部入队）；安全边界交付输入提交 `inbox.delivered`（删待交付行 + 插入可见消息）；首次发起该 turn 的模型请求前提交一次 `model.requested`（重试不再写 `model.requested`） | 若已有 `inbox.delivered` 但无 `model.requested`/终态且属于未终止 work：不重复交付/不重复消费输入，按未终止 turn 恢复（受恢复规则约束）；仅有待交付 inbox 项时保持待交付，`wake=true` 的未消费项重新进入可运行工作集（`INV-PERSIST-3`） |
| 2. 模型成功返回时 | `model.responded` + assistant reply `message.appended` + 若含工具调用则同一事务写全部 `tool.call.started`（固定 `call_id`/`idempotency_key`）；若无工具调用则同事务写 `step.checkpointed` | 无工具调用：turn/step 已完成，不做任何事；有工具调用：按「工具与 Job 恢复」处理未终态调用，终态调用复用 |
| 3. 工具调用结果/Job 事件返回时 | `tool.call.completed`（`ok`/工具错误 `error`）或 `tool.call.failed` + 工具结果消息 `message.appended`；可后台工具另有 `job.started`/`job.backgrounded`/`job.completed`（无活跃 `wait` 时同事务 `inbox.enqueued` synthetic；有活跃 `wait` 时 `job.completed(notification_suppressed_by_wait=true)` 并与等待工具终态结果同事务提交、不写 `inbox.enqueued`；已终态任务被 `wait` 消费时写 `job.wait_consumed`/必要时 `inbox.cancelled(reason="wait_consumed")`）；`wait` 工具本身使用普通 `tool.call.*` 事件（目标任务 `error`/`cancelled` 写 `tool.call.completed(status="error")` + 工具错误结果消息；wait 调用自身被中断/强制终止/重启清理写 `tool.call.failed(cancelled)` + `is_error=true` 结果消息）；若为 Step 最后一个未终态工具则同事务 `step.checkpointed` | 复用已持久化结果/终态，不重复执行、不重复追加终态；后台 Job 不重跑，按 Job 恢复规则处理；Step 已 `step.checkpointed` 后继续下一次模型请求（新 turn，沿用触发消息，`message_ids=[]`） |
| 4. 不可重试失败（含 `cancelled`/`resume_exhausted`/`retry_exhausted`）时 | `model.failed`（终态，`retryable=false`）；强制终止时同一 tombstone 事务在工具/Job 关闭后写 `model.failed(cancelled)` 再写 tombstone；用户中断在 RPC 返回前同一写事务按单 Thread 关闭顺序写取消工具/Job 与结果消息、`model.failed(cancelled)`（若未响应 `model.requested`）及 `execution.interrupted(reason="user")`；重启清理截断模型尝试写 `model.failed(cancelled)`（随后按恢复规则决定续跑/耗尽） | turn 已终态，不重跑；错误保留供后续注入（见 [`threads.md`](threads.md) 的「错误上下文投影」）；中断取消终态与标记同事务落盘，返回后崩溃重启不自动恢复该 turn，标记继续抑制未激活待交付 wake 意图 |
| 5. turn/step 明确完成或终止时 | 无工具响应的 `step.checkpointed`、工具阶段最后的 `step.checkpointed`、`model.failed`、`job.completed` 或 tombstone 已提交 | 终态已持久化，不做任何事 |

- 可重试模型失败与重试等待**完全不持久化**：不写 `model.requested`、不写 `turn.started`、不写任何事件/数据库行；调度器/内核内存保存 `attempt_count`、`last_error`（仅最后一条）与 `next_attempt_at`，重启后丢失，从最后持久化节点重新发起模型请求（退避与计数重置）；成功时与既有 `model.requested` 配对生成 `model.responded`/`turn.completed`（`turn.started` 只来自首次 `model.requested`），达到配置上限时以同一 `turn_id`/`reply_message_id` 写终态 `model.failed`（`agos_code="retry_exhausted"`，见 [`models.md`](models.md)）生成唯一 `turn.failed`。这是刻意取舍，避免 append-only 日志膨胀。
- 工具结果消息写入 canonical history 的格式见 [`threads.md`](threads.md) 的「内部 thread 金标准格式」：独立 Message，`source` 为 `tool`，内容为 `ContentBlock::ToolResult`；工具失败结果（含 `cancelled`）同样写入 `is_error=true` 工具结果消息，供下一次模型请求使用。

## 错误持久化与注入规则
- 所有模型错误必须归为可重试或不可重试（见 [`models.md`](models.md)）。可重试错误不持久化、不进入投影，也不产生 `turn.failed`；`turn.failed` 只由持久态 `model.failed` 合成，`error.retryable` 恒为 `false`。
- 不可重试错误、强制终止 `cancelled`、重试预算耗尽 `retry_exhausted`、重启恢复次数耗尽 `resume_exhausted` 持久化为 `model.failed`；`model.failed` 保留 `error.agos_code`、`message`、`retryable=false`。
- 投影到 ModelDriver 时，只注入**最近一条**已持久化终态错误到其之后交付的下一条**由 `item_type="user"` 的 inbox 项交付产生的 canonical 消息**的投影中（判定依据为 `inbox.delivered` payload 的 `item_type` 字段或投影 Message 的 `item_type` 字段：`"user"` 才注入、`"synthetic"` 不注入；不依赖已删除的待交付 inbox 行，仅凭事件日志即可判定；不使用 `source.kind`，`source.kind` 可为 `user` 或 `client`；仅追加到该用户消息模型投影尾部，不改写持久化原文或更早历史，稳定 `<agos_error_context>` 标记与规则见 [`threads.md`](threads.md) 的「错误上下文投影」）；可重试错误忽略且不注入。终态失败后的新用户消息开启新 turn；中断/重启清理的 `cancelled` 也参与最近错误注入。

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
- 后台 Job 派生投影 `background_jobs`（由 `job.*` 事件重建；不以独立键值（KV）标记作为唯一真相）：
```sql
CREATE TABLE background_jobs (
  job_id TEXT PRIMARY KEY, bot_id TEXT NOT NULL, thread_id TEXT NOT NULL, call_id TEXT NOT NULL,
  turn_id TEXT NOT NULL, reply_message_id TEXT NOT NULL, job_started_seq INTEGER NOT NULL,
  tool_name TEXT NOT NULL, job_type TEXT NOT NULL CHECK(job_type IN ('shell','subagent')), description TEXT,
  input_json TEXT NOT NULL, child_thread_id TEXT,
  status TEXT NOT NULL CHECK(status IN ('running','completed','error','cancelled')),
  background INTEGER NOT NULL CHECK(background IN (0,1)),
  notification_id TEXT UNIQUE,
  notification_state TEXT NOT NULL CHECK(notification_state IN ('none','pending','admitted','delivered','cancelled','consumed_by_wait')),
  output_json TEXT, result_json TEXT, error_json TEXT, timeout INTEGER, started_at INTEGER NOT NULL, completed_at INTEGER
);
```
- Fork 日志与投影：fork 按 [`threads.md`](threads.md) 的确定顺序追加 `thread.created` → 复制源线程已确定历史事件（排除待交付 inbox/未交付通知、源线程子线程与源线程包装事件；已交付 inbox 复制 `inbox.enqueued`+`inbox.delivered` 对，两事件的 inbox/message ID 按同一确定性映射改写、`item_type` 原样保留，并可由 `inbox.delivered` 的 `item_type`+`message` 独立重建 user/synthetic）→ 仅在复制历史末尾追加对复制未终态工具/未完成 turn/step 的取消收尾事件 → `thread.forked` → fork 提示 synthetic 消息（同原子顺序 `inbox.enqueued` wake=false + `inbox.delivered` 携带 message 直接交付、待交付 inbox 为空）。复制事件带信封字段 `copied_from: {source_thread_id, source_seq}`，复制 Message/领域 ID 由注入确定性映射派生且对所有引用同一源 ID 的位置一致应用；模型可见内容/内容块（含工具 call_id/name/input/result、source/provenance、顺序）保持与 source 逐字节一致；唯一约束 `(thread_id, source_thread_id, source_seq)` 与 `(thread_id, message_id)` 防重复，`thread.forked` 投影/重放幂等。**前缀保持契约**：复制历史的事件/消息内容、顺序、role、source/provenance 与源线程未改动一致，模型投影已复制前缀与源线程在 fork 时点一致；取消结果/fork 提示只追加已复制前缀之后，`thread.forked` 不渲染为模型消息。**取消收尾事件归属**：写入 fork 线程事件日志（信封 `thread_id=fork_thread_id`、不是 `copied_from` 事件），引用复制的 `call_id`/`turn_id`/`reply_message_id`；源线程事件日志、等待关系、`tool_calls`/`background_jobs` ledger 完全不受影响；这些收尾事件与复制事件仅作为只读 canonical history，不进入 fork 或源线程的活跃 `tool_calls`/`background_jobs`/幂等键索引（避免 `(bot_id, idempotency_key)` 冲突）；fork 新产生的工具/Job 才进入 fork ledger。fork 提示由 `thread.forked`/fork 投影确定性生成（`source=system`/`provenance=system`/`wake=false`，稳定标记 `<agos_forked ...>` 与 `referenced_background_jobs` 快照，不含 output）。`background_jobs` 查询接口必须支持按 `thread_id` + `turn_id`/`reply_message_id`/`call_id`/`job_started_seq` + `notification_state` 多轮查询，供 fork 提示与未来上下文压缩快照复用；源线程 Job 通知只按源线程 `thread_id + notification_id` 投递，不投递 fork。
- `agos-storage` 查询/写入接口必须包含：工具按 `call_id`、`(bot_id, idempotency_key)`、`turn_id`/`thread_id`、未终态 `started` 查询与 CAS 更新；Job 按 `job_id`/`call_id`/`thread_id`（含多轮历史，按 `turn_id`/`reply_message_id`/`job_started_seq`/`notification_state` 过滤）、未终态与后台 Job、`notification_id` 查询并读取 `result_json`（结构化结果）/`output_json`/`error_json`/`timeout` 与终态/通知状态 CAS 更新；`notification_state` 由 job/inbox/wait 事件投影：无 `notification_id` 为 `none`，已分配未入队为 `pending`，`inbox.enqueued` 为 `admitted`，`inbox.delivered` 为 `delivered`，`inbox.cancelled(reason="user")` 对待交付通知为 `cancelled`，`inbox.cancelled(reason="wait_consumed")`、`job.completed(notification_suppressed_by_wait=true)` 与 `job.wait_consumed` 为 `consumed_by_wait`；`rebuild_projections` 重放 `job.*` 事件时：`job.started` 插入行且 `result_json`/`output_json`/`error_json`/`timeout` 为 NULL，`job.backgrounded` 更新 `notification_id`，`job.completed` 以 payload 更新 `status`/`result_json=json(result)`/`output_json=json(output)`/`error_json=json(error)`/`timeout`/`completed_at`（保留 JSON 或 NULL 且在终态 CAS 下唯一生效），`job.wait_consumed` 仅以 CAS 更新通知状态为 `consumed_by_wait` 且每 job 至多一个；重建按事件顺序重现全部转移，`cancelled`/`consumed_by_wait`/`delivered` 均为终态，恢复/重启不得把 `cancelled`/`consumed_by_wait` 重新补发为通知（矩阵 f/g/h 需检查）；待交付 inbox 按 thread 入队序列查询、按 id 查询/取消/改 delivery；`inbox.delivered` CAS 校验待交付行 `type == item_type`、删除并插入携带 `item_type` 的可见消息（`message.item_type` 与 payload 一致）；fork 复制/`thread.forked` 写入需幂等且覆盖投影约束；投影重建覆盖全部新表。
- **TODO(M-compaction) 未来扩展点**：M2 不实现上下文压缩/上下文溢出/上下文切换；未来实现必须遵守 [`threads.md`](threads.md) 的强制契约（不取消/复制/迁移后台 Job、由 `background_jobs` ledger 确定性生成 `<agos_background_tasks>` 快照、补齐 `INV-PERSIST-*`/`INV-THREAD-4/8`/`INV-TOOL-1` 测试）。M2 现有 ledger/查询/测试是未来快照的基础。
- 崩溃窗口策略（opencode 最新实现（V2）at-most-once + Agos Job 扩展）：
  - `tool.call.started` 已持久化但无终态（无论执行前或执行中崩溃）：重启恢复统一追加 `tool.call.failed`（`agos_code="cancelled"`、`retryable=false`）与 `is_error=true` 工具结果消息，**绝不自动重新执行该工具**；错误结果提供给模型继续下一次模型请求；M2 不自动重试未终态工具调用。
  - 已持久化终态（`tool.call.completed` 或终态 `tool.call.failed`）：恢复直接复用，不重复执行、不重复追加终态（`INV-PERSIST-4`）。
  - 模型响应与 `tool.call.started` 意图同事务先于工具执行，消除模型重跑生成新 `call_id` 的窗口。
  - 强制终止/中断时工具或 Job 在途：尽力取消、不等待、不回滚已发生副作用、不自动重试；`tool.call.failed(cancelled)`（含被中断/终止/重启清理的 `wait` 工具调用）与对应 `is_error=true` 工具结果消息 `message.appended`、`job.completed(cancelled)` 按中断/终止规则写入（强制终止单 Thread 关闭顺序见下文；用户中断与强制终止关闭的 Job 均不投递 synthetic 通知；重启恢复按矩阵写 `wake=false` 取消通知）；已结束的 wait 不再接收底层 Job 迟到结果/完成通知；被取消/终止/已结束 wait 后的迟到结果与完成通知不再写终态、不再投递（tombstone Thread 不投递唤醒通知）。
- **后台任务异常重启矩阵**（每行：崩溃时已持久状态 → 重启清理/恢复动作 → 重跑/通知/幂等）：

| 场景 | 崩溃时已持久状态 | 重启清理/恢复动作 | 重跑 / 通知 / 幂等 |
|---|---|---|---|
| a. 普通非可后台工具（`fake_echo`/`fake_gate`）在途 | `tool.call.started` 无终态，无 Job | 追加 `tool.call.failed(cancelled)` + `is_error=true` 工具结果消息；若为 Step 最后一个工具则 `step.checkpointed`；由顶层 turn 自动恢复的下一次模型请求消费该错误结果 | 不重跑；不产生 synthetic 后台通知；终态唯一 |
| b. 前台可后台工具（`fake_shell`/`fake_subagent` 默认前台阻塞等待）在途 | `tool.call.started` 无终态；`job.started`（前台，`notification_id=null`）；`fake_subagent` 有子线程 | 同 a 清理过期未完成工具（`cancelled`）并把错误结果交给顶层恢复 turn；对应前台 Job 标 `job.completed(cancelled)` 且不产生后台通知；若为 `fake_subagent`，**子线程不恢复执行**，子线程未完成 turn/工具按统一异常清理关闭为 `cancelled`（保持 `active` 可后续显式操作） | 工具/Job/子线程均不重跑；无非用户要求的后台 synthetic 通知；消息/终态幂等 |
| c. 已转后台的 `fake_shell` Job（已返回 `status="running"` 工具结果、后台运行中） | `tool.call.completed(status="ok", result.status="running")`；`job.started`/`job.backgrounded`（初始 `background=true` 在 `job.started` 带 `notification_id`） 与 `background_jobs.status="running"`；`notification_id` 已持久 | 进程已死无法重跑工作：追加 `job.completed(status="cancelled")`；向所属 Thread 入队一次 synthetic 取消通知（`notification_id` 幂等，文本含 `Command cancelled because the server restarted`，`delivery="steer"`、`wake=false`，不额外唤醒；若该 Thread 正在顶层恢复，则由恢复 turn 在下一安全边界收到）；若 Job 终态已完成则走完成通知/不重复投递 | 不重跑；恰好一次通知（按 `notification_id` 幂等核对）；先 `inbox.enqueued` 后 delivery 天然幂等 |
| d. 已转后台的 `fake_subagent` Job（已返回 running、子线程运行中） | 同 c 的 `fake_subagent` 变体；`child_thread_id` 与子线程未完成状态 | **用户决定：子线程不自动恢复执行**，不实现 opencode 最新实现中子线程的自动恢复逻辑；子线程未完成 turn/工具统一清理为 `cancelled`、不自动续跑，保持 `active` 可被后续显式 send/工具继续；父线程该后台 Job 标 `job.completed(status="cancelled")`，向父线程投递一次持久合成（synthetic）取消/失败通知（`wake=false`，`notification_id` 幂等，参考 `<subagent ... state="cancelled">Subagent cancelled</subagent>`）；若子线程已完成/结果已持久化则按已完成结果通知处理 | 父/子均不重跑；父恰好一次通知；子线程不自动恢复 |
| e. 已持久化工具/Job 终态后崩溃 | `tool.call.completed`/`tool.call.failed`（及必要时 `job.completed`）已提交 | 直接复用终态；不重复执行、不重复追加终态事件、不重复执行工具副作用（`INV-PERSIST-4`） | 不重跑；无新增终态；若带通知按 f/g/h 处理 |
| f. Job 终态已持久化但 synthetic 通知尚未入队 | `job.completed` 已提交且带 `notification_id`，但事件日志中无同 id 的 `inbox.enqueued` 且 `notification_state` 不是 `cancelled`/`consumed_by_wait`/`delivered`（正常路径同事务不会出现；覆盖拆分事务/恢复中断/未来实现） | 重启按终态事件重建 ledger 并核对 `notification_state`：缺失且非终态时按 `notification_id` 幂等补写 synthetic `inbox.enqueued`（`wake=false`/正常完成按原规则）；若为 `cancelled`/`consumed_by_wait`/`delivered` 不得重建/补发；不重跑 Job | 不重跑；非终态补发一次；重复补发同 ID 被 inbox 幂等核对忽略 |
| g. synthetic 通知已入队但未交付（待交付 inbox） | `inbox.enqueued`（待交付 inbox 行）存在且 `notification_state=admitted` | 保留待交付 inbox 行，按 `steer`/`queue`、`wake=false`/中断保留规则等待下一次提升/交付；不重复创建同 id 项；若用户 `inbox.cancelled(reason="user")` 取消则转 `cancelled` 且不写历史；若 `wait` 取得结果则同事务 `inbox.cancelled(reason="wait_consumed")` + `job.wait_consumed` 转 `consumed_by_wait`，不 delivery | 不重跑；不重复入队；交付由正常规则触发；`cancelled`/`consumed_by_wait` 重建一致 |
| h. 通知已交付/清理前崩溃 | `inbox.delivered` 已提交（待交付行删除、可见 synthetic 消息插入，`notification_state=delivered`） | 幂等核对：检查 `notification_id` 对应消息已交付/存在则视为完成，不重复投递；`wait` 仍可返回该任务已有结果但不追加第二次通知；无独立清理标记窗口，清理可重入 | 不重复 synthetic 消息；无重复通知 |
| i. 复活执行 | 任意持久后台状态 | **无任何持久后台状态依赖“复活执行”**：所有后台 Job/后台任务重启后都不重新执行（at-most-once）；继续工作只能由用户/模型新操作显式触发（新 tool call/send/resume） | 不重跑；不承诺外部副作用 exactly-once |
| j. `thread.background` 转换窗口/并发竞态 | 前台可后台工具转换尚未提交（仍为前台阻塞）；或同一写事务已提交 `job.backgrounded` + 原前台工具 `tool.call.completed(status="ok", result.status="running")` 与结果消息 `message.appended` + 转后台系统提醒 `inbox.enqueued`（等待边引用移除/优先级还原由提交后调度命令处理） | 转换事务提交前崩溃：回滚为前台 b 场景清理；提交后崩溃：按 c 后台 Job 处理（重启取消通知，不重跑），无半转换/重复转换/重复通知；并发 Job 终态、`wait` 结果/超时、`interrupt`、`terminate/delete` 按单写者提交顺序串行裁决，同刻 `wait` 超时先查 Job 终态，已取消/终止/已结束 wait 后的迟到结果/通知不再写/不再投递 | 不重跑；状态由提交点唯一决定；无半转换/重复通知/丢失结果 |
- M4 可对声明幂等的工具扩展 `idempotency_mode`（`at_most_once` 默认 / `at_least_once` 预留）；v0/M2 固定 `at_most_once`。
## 生命周期 tombstone、中断结算与事务原子性
- `v0.bot.delete`、`v0.thread.terminate`、`v0.thread.delete` 每个操作在**一个 SQLite 写事务**内完成：校验存在/当前状态 → 按确定顺序关闭受影响 Thread 的未终态工作（含取消后台 Job）→ 追加全部 tombstone → 更新投影状态为 `deleted`/`terminated` → 提交。RPC 结果 `{affected_thread_ids}` 返回时 tombstone 已提交，不等待在途 Step。
- 级联语义与状态单调规则见 [`threads.md`](threads.md)；强制终止沿 `parent_thread_id` 递归全部 Subthread。事务内事件顺序固定：
  - `bot.delete`：先追加 `bot.deleted`，再按确定顺序处理该 Bot 全部 Thread（森林前序：根按 `thread_id` 升序，父先于子，同层按 `thread_id` 升序），每个 Thread 先写关闭事件再写 `thread.deleted`。
  - `thread.terminate`/`thread.delete`：按根先于后代前序（同层 `thread_id` 升序）遍历受影响 Thread；每个 Thread 先写关闭事件再写自身 tombstone，然后处理下一个 Thread。
  - 单 Thread 关闭事件顺序（确定性）：按 `tool.call.started` seq 升序（同 seq 按 `call_id` 升序）逐个关闭该 Thread 的未终态工具调用：追加该调用的 `tool.call.failed(cancelled)`；若该调用关联尚未终态的后台 Job，同处追加 `job.completed(cancelled)`（不向 tombstone Thread 投递 synthetic 通知，待交付 inbox 保留只读）；随后追加该调用对应的 `message.appended` 取消工具结果消息（`is_error=true` 的 `ContentBlock::ToolResult`，`source`/`provenance` 为 `tool {name}`、`wake=false`、`dedup_key=call_id`，包含 `wait` 自身被终止及所有普通/前台可后台工具；每个未终态工具恰好一次；`wait` 目标任务自身 `error`/`cancelled` 是普通工具级错误结果 `tool.call.completed(status="error")`，不走本关闭路径）。随后按 `job.started` seq 升序（同 seq 按 `job_id` 升序）为仍未终态的已后台 Job（其工具调用已终态 running、无待关闭工具历史）追加 `job.completed(cancelled)`（同样不投递 synthetic 通知）。全部未终态工具与 Job 关闭后，若存在未响应（无 `model.responded`/`model.failed`）的 `model.requested` 则追加终态 `model.failed(cancelled)` 关闭开放 turn；最后按本 Thread 追加 `thread.terminated`/`thread.deleted`（`bot.delete` 先写 `bot.deleted`，再按确定顺序逐 Thread 关闭并写各自 tombstone）。`thread.terminated`/`thread.deleted` 为 Thread 最后一条事件，tombstone 之后不得再追加任何消息（含 `message.appended`）或 turn/tool/Job/inbox 事件；`cancelled_open_turns` 列出该 Thread 被关闭的未完成 turn ID（含工具阶段未完成 turn，按 `turn_id` 升序）。
- 事务提交后：调度器移除受影响 Thread 的队列/工作项并发出取消，模型槽位在工作线程/驱动实际返回后幂等释放；清除子树内外等待边并递归重算外部等待者优先级；迟到模型/工具结果因 Thread 状态非 Active 在 storage 写入事务中被拒绝或丢弃；待交付 inbox 保留只读、不消费、不再调度；后台 Job 取消；历史保持只读可查。等待关系与调度队列不持久化。
- **用户中断同步持久化与异步取消**：`v0.thread.interrupt` 在返回 `{interrupted: bool}` 之前必须由内核在**同一 SQLite 写事务**中同步提交取消终态与中断标记（提交成功后才返回 RPC 响应；事务失败返回内部错误且不得产生部分事件或返回 true）。受影响 Thread 为目标及活跃后代（Agos 扩展递归），按根先于后代前序（同层 `thread_id` 升序）遍历；每个受影响 Thread 沿用上文单 Thread 关闭事件顺序但不写 tombstone：按 `tool.call.started` seq 升序（同 seq 按 `call_id` 升序）逐未终态工具调用写 `tool.call.failed(cancelled)`、若关联尚未终态后台 Job 写 `job.completed(cancelled)`（不投递 synthetic 通知）、对应 `message.appended` `is_error=true` 取消工具结果消息（`source`/`provenance` 为 `tool {name}`、`wake=false`、`dedup_key=call_id`；包含 `wait` 自身被终止与所有普通/前台可后台工具；`wait` 目标任务自身 `error`/`cancelled` 是普通工具级错误结果 `tool.call.completed(status="error")`，不走本关闭路径），再按 `job.started` seq 升序（同 seq 按 `job_id` 升序）关闭剩余已后台未终态 Job 写 `job.completed(cancelled)`（不投递 synthetic 通知），随后若存在未响应（无 `model.responded`/`model.failed`）的 `model.requested` 写 `model.failed(cancelled)` 关闭该开放 turn，若存在未 `step.checkpointed` 的已响应工具阶段写 `step.checkpointed` 收尾（不重复写 `model.failed`，同一 turn 不与既有 `model.responded` 双终态；若仅存在待执行 wake 意图而无开放 turn/工具，则只写中断标记挂起、不写 `model.failed`），最后为该 Thread 追加 `execution.interrupted(reason="user")`。全部受影响 Thread 事件处理完后提交事务；提交后内核异步通知在途模型调用取消（取消令牌/驱动取消）与工具/Job 工作取消，并等待工作线程/驱动实际返回后幂等释放模型槽位（RPC 不等待模型/工具退出）；迟到模型/工具/Job 结果与完成通知因对应 turn/tool/Job 已终态被存储层拒绝并丢弃，不再写终态/不再投递已结束 wait/turn。不写 tombstone、Thread 保持 Active，保留已交付历史与全部待交付 inbox（不消费、不删除）；wait 边清理/优先级还原在提交后按调度语义处理。`execution.interrupted` 是同步落盘的中断标记：即使 interrupt 返回后立刻崩溃，已关闭 turn 已为终态 cancelled，重启不会将其当未完成工作自动恢复；未消费的待交付 `wake=true` inbox 项受该标记挂起，等待后续新 `send`/`steer`/`resume` 才继续。空闲/无活跃执行或待执行意图（已被中断标记挂起的待交付项不计入）、重复 interrupt（终态已落盘）或 tombstone Thread 返回 `{interrupted:false}` 且不追加任何事件（幂等 no-op）；`interrupt_count` 按接受并取消的 turn 计数。
- 事务提交/中断结算后重复生命周期操作幂等且不追加事件/不改变状态：已 `Deleted` 再 delete 或 terminate 返回空列表；已 `Terminated` 再 terminate 返回空列表；`Terminated` 上 delete 允许升级为 `Deleted`；`Deleted` 不得降级为 `Terminated`。同一事务内写入拒绝任何会产生无主活跃 Thread 的操作（`INV-PERSIST-5`）。

## 恢复流程（含重启清理、自动续跑与子线程不恢复）
1. 启动校验 schema 版本；旧 schema（含 M1 v3、早期旧格式 pre-P5）拒绝启动并提示新建数据目录。
2. 读取事件日志并校验完整性，重放重建/校验派生视图：Bot/Thread 状态、`parent_thread_id`、优先级、canonical thread store、待交付 inbox、`tool_calls`/`background_jobs` ledger、turn 恢复尝试计数；记忆文件/检索索引属 M3。
3. 清理异常尾部：对所有 `tool.call.started` 无终态者（含 `wait` 工具调用）追加 `tool.call.failed`（统一 `agos_code="cancelled"`）与 `is_error=true` 工具结果消息，必要时随之提交 `step.checkpointed`；不自动重新执行。未终态 Job 按上述 Job 恢复规则处理（不重跑，shell/subagent 后台均 `cancelled` + `wake=false` synthetic 通知；subagent 不恢复子线程）。
4. 子线程（`parent_thread_id != null`）：不自动恢复；其未完成 turn 按异常清理关闭（未响应模型尝试补 `model.failed(cancelled)`、未终态工具补 `tool.call.failed(cancelled)` + 错误结果、Job 取消），Thread 保持 `active`，等待父线程后续显式操作，不计数/不注入重启续接说明自动续跑；后台 fake_subagent 子线程同样不恢复。
5. 对每个顶层（`parent_thread_id == null`）Active Thread：
   - 若最近执行带有后续 `execution.interrupted(reason="user")` 标记且之后无新的 wake：视为用户中断已结束，不自动续跑（待交付 inbox 保留，等待下一次 send/steer/resume）；由于 interrupt 在返回前已同事务提交开放 turn 的 `model.failed(cancelled)`/工具与 Job 取消终态，返回后立即崩溃重启时该 turn 已终态，不会被自动恢复，标记同时挂起尚未被新 wake 激活的待交付 `wake=true` inbox 项。
   - 未终止 turn 的截断模型尝试（`model.requested` 无 `model.responded`/`model.failed`）：追加 `model.failed(cancelled)` 关闭该尝试。
   - 存在未完成的顶层 turn（截断模型尝试、已交付输入但无模型终态、工具阶段已结束/清理后待续接等）：检查该触发周期的恢复预算。每次自动恢复先计算 `attempt = 该触发周期已有 turn.resumed 次数 + 1`；`attempt > max_restart_resume_attempts`（默认 10，`[recovery]` 配置）时不续跑，写不可重试终态 `model.failed`（`agos_code="resume_exhausted"`、`message="Execution was interrupted repeatedly and will not be resumed automatically."`、`retryable=false`；若无可引用未完成尝试则分配新的 turn_id/reply_message_id 记录），该 turn 终止且不再自动续跑；否则追加 `turn.resumed`（attempt）、入队确定性重启续接说明合成 inbox 项（`type=synthetic`、`delivery=steer`、`wake=true`，文本见 [`threads.md`](threads.md)），并由调度器按正常提升交付后创建续接 turn（`message_ids=[]`，不重复交付/消费用户输入，沿用原触发消息）。每次恢复注入的续接说明在事件与模型上下文可见。
   - 存在尚未交付的 `wake=true` 待交付 inbox 项（且未被 interrupt 意图挂起）作为普通新工作进入可运行集合；`wake=false` 待交付保持等待下一次 wake。
   - 终态失败 turn 不再自动重跑；tombstone Thread 不进入可运行集。
6. 将可运行工作按持久事件序（确定性）喂给调度器重建内存队列并重新分配槽位；内存重试等待队列为空，等待边（`waiting_on`/`waiters`）不持久化、按重建后的父子关系与当前阻塞工作重新推导，不把内存等待状态当作持久真相；重启不携带任何内存等待边，不对无活跃等待引用的子线程自动提升优先级。

## 测试计划（后续 WP 实现时引用）
- 持久化节点恢复测试（注入时钟/ID、Mock/fake driver 与测试进程重启或 SIGKILL）：节点 1 在 `inbox.enqueued`/`inbox.delivered`/`model.requested` 各窗口崩溃，重启不重复交付/消费、按规则续跑；节点 2 无工具响应提交后重启不重跑；含工具调用时模型响应与 `tool.call.started` 同事务、崩溃后工具 `cancelled` 不重跑；节点 3 工具结果提交后重启复用结果、不重复执行工具并继续下一次模型请求；节点 4 不可重试失败/中断/重启截断提交后 turn 终态规则与错误注入（用户中断在返回前同事务落盘，返回后立即崩溃重启不自动恢复该 turn、Thread 保持 Active、pending inbox 保留并可被新 send/resume 重新触发）；节点 5 完成/tombstone 提交后重启无动作。每个节点断言事件集合在同一事务原子提交。重试测试：可重试失败/重试等待期间零事件日志/零数据库行（不产生 `model.requested`/`turn.started`/`model.attempt_failed`/重试计划事件），成功只产生一次配对 `model.responded`/`turn.completed`，`retry_exhausted` 以同一 `turn_id`/`reply_message_id` 产生唯一 `model.failed`/`turn.failed`；重试等待期间崩溃重启后复用既有 `model.requested` 重新发起且不重复 turn.started/终态，重复终态提交被拒绝或幂等去重。
- 工具/Job 异常重启矩阵测试（必须引用 `INV-PERSIST-1/2/3/4`、`INV-TOOL-1`）：a 普通前台工具 crash 清理不重跑且无 synthetic；b `fake_shell`/`fake_subagent` 前台 crash 清理、`fake_subagent` 子线程不恢复执行且未完成 turn 标 cancelled；c 已转后台 `fake_shell` 重启标 cancelled（不重跑）+ `wake=false` synthetic 取消通知按 `notification_id` 恰好一次；d 已转后台 `fake_subagent` 重启不恢复子线程 + 父线程一次取消通知；e 终态复用不重复执行/不重复终态；f 构造终态已持久化但通知未入队时重启补入队且重复恢复幂等；g 待交付通知保留不重复；h delivered 后重复恢复不重复 synthetic 消息；i 无后台复活执行；`background_jobs`/`tool_calls` 从事件重建（含 `job.completed.result/output/error` 原样投影到 `result_json`/`output_json`/`error_json`/`timeout`，重建与重启后 wait 返回结构化结果一致）；同 key 同规范参数返回缓存、不同参数 `idempotency_conflict`；顶层恢复最多 10 次后 `resume_exhausted`、子线程不恢复执行；j `thread.background` 转换事务提交前/后崩溃回滚或按后台 Job 恢复、无半转换/重复通知。
- Inbox 测试：`inbox.enqueued`/`delivered`/`cancelled`/`delivery.changed` 重放重建；`inbox.delivered` 携带 `item_type` 与完整 message 可独立重建，投影/重放/fork/错误注入仅凭事件日志即可判定 user 与 synthetic（不依赖已删除待交付行）；错误注入只对 `item_type="user"` 生效（`source.kind` 可 user/client），synthetic 不注入；`item_type` 与待交付行 type 或 `message.item_type` 不一致时拒绝；同 id/thread/type 入队幂等不重复事件；`steer` 边界合并提升、`queue` FIFO 逐条、提升原子删除待交付行并插入可见消息（无 `promoted_seq`）；中断保留待交付；工具失败不丢输入；用户 `inbox.cancelled(reason="user")` 使 `notification_state=cancelled`，`wait` 取消待交付通知使 `notification_state=consumed_by_wait`，重建一致且恢复不重发。
- Wait 工具测试（引用 `INV-SCHED-2/4`、`INV-THREAD-5`、`INV-TOOL-1`、`INV-PERSIST-1/2/3/4`）：`wait` 成功/目标 error 或 cancelled 工具错误结果/已终态立即返回/未知或非本线程或 fork 源线程任务/普通前台任务/`timeout_ms<=0` 非法参数均返回模型可见工具错误且不建立等待边、不泄露跨线程状态；`timeout_ms` 超时返回成功结果带 `timed_out:true` 与提示文本、不取消任务、移除等待边/还原优先级、之后无活跃 wait 时终态正常 `inbox.enqueued`；多个并发 `wait`（同子线程/不同任务混合）阶段 `WaitingChild` 优先；同一父 Thread 对同一子线程并发多个 `wait`（及与前台 `fake_subagent` 混合）共享按 `(parent_thread_id, child_thread_id)` 建的唯一等待边与 `wait_call_ids` 引用，任一调用完成/失败/取消/超时只移除自身引用且保留其他调用及优先级提升，只有最后一个引用结束才删边并还原优先级；父线程可同时等待多个不同子线程且每个子线程至多只有一个等待者（其唯一创建者父线程），兄弟/祖父/fork/其他线程尝试 wait 该子线程任务均返回通用工具错误、不建边、不泄露；`wait` 显式超时返回成功 `timed_out` 结果且不取消任务/不转后台；`wait` 等 `fake_shell` 不建立子线程等待边且不占模型槽；`wait` 取得结果时 `job.completed(notification_suppressed_by_wait=true)` 同事务写全部活跃 wait 的工具结果且不写 `inbox.enqueued`、`notification_state=consumed_by_wait`；`job.wait_consumed` 每 job 至多一次、`wait_call_ids` 记录同事务取得结果调用、并发 CAS 失败者重读结果不重复消费；wait 目标 `error`/`cancelled` 写 `tool.call.completed(status="error")` 而非 failed；wait 调用被中断/强制终止/重启清理写 `tool.call.failed(cancelled)` + `is_error=true` 工具结果且底层 Job 迟到结果/通知不再投递给已结束 wait；已终态任务待交付通知被 `inbox.cancelled(reason="wait_consumed")` 取消；已 `delivered` 后 `wait` 返回结果不重复通知；`timeout` 不消费结果；并发同 job 等待幂等；`wait` 工具事件重放/幂等终态；等待期间崩溃/重启清理 `wait` 工具为 `cancelled` 且通知状态重建一致；同刻 Job 终态与 `wait` 超时先在同一写事务检查终态，已终态返回结果不误报 `timeout`/不丢结果；子线程先完成→`wait` 直接返回结果不建边不提升优先级、注册后完成→结果+删边+还原优先级同调度命令原子处理、timeout/并发/background/interrupt/terminate 清理与优先级重算按调度核心串行命令原子处理；重启无内存等待边且无残留优先级提升/等待边悬空。
- 生命周期/中断测试（引用 `INV-PERSIST-1/2/3/4/5`）：多级子树 terminate/delete/bot.delete 单事务全部 tombstone + `cancelled` 事件、顺序确定（单 Thread 按 `tool.call.started` seq/`call_id` 升序逐未终态工具 `tool.call.failed(cancelled)` → 关联未终态 Job `job.completed(cancelled)`（不投递 synthetic 通知）→ `message.appended` `is_error=true` 取消工具结果消息（含 `wait` 自身与所有普通/前台可后台工具）→ 剩余已后台未终态 Job `job.completed(cancelled)` → 开放 turn `model.failed(cancelled)` → `thread.terminated`/`thread.deleted`；tombstone 后无任何消息/事件）、`affected_thread_ids` 一致、重复调用空列表/不追加事件、terminated 升级 deleted、迟到写入拒绝；interrupt 空闲/重复/tombstone 返回 `interrupted=false` 且无事件（幂等 no-op）；有活跃执行时在返回前同一 SQLite 事务按根先于后代前序逐受影响 Thread 写未终态工具 `tool.call.failed(cancelled)` → 关联未终态 Job `job.completed(cancelled)`（不投递 synthetic 通知）→ `message.appended` `is_error=true` 取消结果（含 `wait` 自身）、再剩余已后台未终态 Job `job.completed(cancelled)` → 开放 turn `model.failed(cancelled)`/必要 `step.checkpointed` → `execution.interrupted(reason="user")`；断言事务提交后才返回、返回后立即崩溃重启不自动恢复该 turn（未响应 model.requested 以 model.failed(cancelled) 关闭、已响应工具阶段以取消结果+step.checkpointed 关闭且不双终态，仅待执行 wake 意图只写 execution.interrupted 挂起）、Thread 保持 Active、pending inbox 保留不消费不删除、新 send/steer/resume 可重新触发；提交后异步取消在途模型/工具/Job、迟到结果与完成通知被丢弃（不再写终态/不再投递已结束 wait）、模型槽位仅在工作线程/驱动实际返回后幂等释放；递归活跃后代、wait 边清理与优先级还原、不写 tombstone；重启恢复最多 10 次后 `resume_exhausted`、子线程不恢复执行；所有改变持久状态操作（`thread.send`、`thread.background`、`wait` 成功/错误/超时结果、inbox cancel/steer/queue、`thread.interrupt`、生命周期 terminate/delete/bot.delete）断言 SQLite 事务提交成功后才返回/发送响应或结果，事务失败回滚无部分事件；返回后立即强杀（SIGKILL）重启事件日志/投影/状态与提交点一致，无丢失/半写入/重复；并发/同刻事件（Job 完成、wait 返回/超时、background、interrupt、terminate/delete/tombstone）按单写者提交顺序确定最终状态，序列化后执行顺序确定；已取消/终止/已结束 wait 后迟到结果/通知不投递。
- Fork / background ledger / 前缀缓存测试（真实可测，引用 `INV-PERSIST-1/2/3/4`、`INV-THREAD-4/8`、`INV-TOOL-1`）：多轮历史 `background_jobs` 按 thread + turn/reply/call/started_seq/notification_state 查询；fork 完整历史拷贝（含已完成的上下文压缩摘要、工具调用/结果、记忆注入消息）且待交付 inbox 不复制（fork 的待交付 inbox 为空）；已交付 inbox 的 `inbox.enqueued`+`inbox.delivered` 对按同一确定性 ID 映射复制、`item_type` 原样保留并可由 `inbox.delivered` 的 `item_type`+`message` 独立重建且仅凭事件日志判定 user/synthetic；复制历史中运行中工具在 fork 末尾补 `tool.call.failed(cancelled)`/错误工具结果，未完成 turn/step 收尾不悬空且不重跑；取消收尾事件写 fork 线程日志、不进入源线程或 fork 活跃 ledger/幂等索引；fork 提示包含引用源后台任务状态快照且不含 output，未引用任务不列；fork 活跃 `background_jobs` ledger 为空且源线程 Job 后续完成/失败/取消通知只投递源线程不投递 fork；fork 之后新 Job 归 fork；fork 重放/重复恢复幂等（确定性 copied IDs、唯一约束、`thread.forked` 幂等）；前缀保持测试：源线程（长历史、已完成的上下文压缩摘要、记忆注入、已完成后台工具调用、当前运行中工具）与 fork 模型请求投影公共前缀消息序列/token 归一化表示完全一致，只有尾部取消结果/提示不同，源线程后续新消息不影响已复制前缀，待交付 inbox 不影响 canonical 前缀，`thread.forked` 不渲染为模型消息，共享前缀缓存范围到复制历史尾部；fork 中源线程子线程引用不可继续校验；错误注入测试：不可重试错误仅追加到后续下一条 `item_type="user"` 消息模型投影尾部、不改写更早历史/持久化原文，注入前后旧前缀字节/token 不变，fork 复制前缀与共享前缀缓存范围（到复制历史尾部）与源线程一致且仅 fork 尾部用户消息投影可带尾注、重放确定性可复现；TODO(M-compaction) 契约检查（现有 ledger/查询测试为未来快照提供基础）。
- 旧数据目录测试：M1 v3 与 pre-P5 旧 schema 启动均拒绝并给出新建数据目录提示；空库按 M2 终态 schema 初始化。`INV-PERSIST-1..5`（M2 范围）测试必须引用对应编号；`INV-PERSIST-6` 留待 M3。

## 阶段边界（M1 / M2）
M1 的 `commit_step`、`message.enqueued`/`inbox.consumed` 与部分失败语义已按上述 M2 终态节点/事件取代，不保留兼容层；M2 完整实现本节 inbox、恢复、重试边界、生命周期级联、工具/Job 幂等底座。M3 实现记忆同步相关事件与 `INV-PERSIST-6`，M4 接入真实工具/权限/workspace/完整工具循环复用本契约。

## 约束
- **INV-PERSIST-1**：任何持久状态的变更必须先追加事件并成功提交，才对其他组件可见。
- **INV-PERSIST-2**：所有派生视图（含待交付 inbox、`tool_calls`、`background_jobs`、状态投影与调度队列）必须可以从事件日志重建；不得存在只存于内存或仅存于派生文件的关键状态。
- **INV-PERSIST-3**：未确认消费的消息在重启后必须重新进入可运行工作集，且不会因重启丢失。
- **INV-PERSIST-4**：已完成并持久化的工具调用在恢复时不得重复执行副作用。
- **INV-PERSIST-5**：Bot 删除与 Thread 终止/删除必须通过追加 tombstone 事件持久化；只要拥有者被删除/终止，其全部后代必须在同一事务记录级联 tombstone，历史只读保留，不得出现无主活跃 Thread。
- **INV-PERSIST-6**：`memory_change_applied`、`MemoryChangeBlock` 追加与 `thread.last_memory_revision` 推进必须原子提交，且恢复重放不得为同一唤醒重复追加块（属 M3）。

## 待定问题
- **Q-PERSIST-2**：事件日志的压缩/归档方式，以及 v0 之后事件 schema 演进的迁移策略细节。
- **Q-PERSIST-3**：记忆文件物化与事件日志的一致性恢复方式（例如物化落后时如何重建）。
