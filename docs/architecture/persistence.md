# 持久化与恢复

状态：accepted（2026-12-28）

## 范围

负责：存储引擎与事务边界、事件日志作为真相来源、M2 终态事件类型与 payload schema、派生视图与工具调用 ledger、持久化节点与崩溃恢复动作、错误/工具/生命周期的持久化规则、数据目录版本策略与恢复流程。

不负责：运行目录与文件路径（见 [`kernel.md`](kernel.md)）、Thread 语义与错误注入投影格式（见 [`threads.md`](threads.md)）、调度策略（见 [`scheduler.md`](scheduler.md)）、模型错误分类与退避（见 [`models.md`](models.md)）。

## 存储引擎、事务与数据目录版本

- 采用 **SQLite WAL**（`rusqlite` 的 `bundled` 特性内嵌），数据库位于运行目录 `data/agos.db`（含 WAL/SHM 伴随文件），路径与权限见 [`kernel.md`](kernel.md) 的「运行目录与配置」。
- 同一时刻只有一个串行写者，写事务串行提交；连接设置 `synchronous=FULL`，保证已提交事件不因进程或主机掉电丢失。事件追加与对应投影必须在同一事务原子提交。选型理由见 [ADR-0007](../decisions/ADR-0007-sqlite-wal-single-writer-storage.md)。
- `agos-storage` 负责存储引擎、事务、派生视图投影与迁移文件（只放在 `agos-storage/migrations/`）。
- **v0 不做向前兼容**：M2 schema 是终态设计，不提供兼容字段或从 M1 v3 数据目录的迁移路径。启动打开数据库时校验 schema 版本；检测到 M1 v3 或更早的旧 schema 必须拒绝启动并向 stderr 输出清晰错误，提示新建数据目录；既有 pre-P5 旧库拒绝检查与错误路径保留。迁移只从空库建立当前 schema。

## 事件日志为真相来源

- 内核维护追加写（append-only）的**事件日志**，记录所有影响持久状态的事件；事件一旦写入不可修改、不可删除，纠正通过追加新事件表达。
- 事件日志是**单一全局日志**，每条事件带全局 `seq`、`kind`、`bot_id`、`thread_id`（可为空）、`payload`、`created_at` 信封字段。`seq` 单调递增，供协议订阅排序与重放使用。
- 以下都是可重建的**派生视图**：canonical thread store 物化结果、Bot/Thread 状态与父线程/优先级投影、Thread inbox 待消费状态、`last_memory_revision`、记忆文件、检索索引、`tool_calls` ledger、调度队列。派生视图必须可以仅通过重放事件日志重建。
- 记忆变更内容与同步块规则见 [`memory-store.md`](memory-store.md)；记忆相关事件仍遵循同一信封与加性演进规则。

### 事件类型（M2 终态）

| 事件 `kind` | 含义 |
|---|---|
| `bot.created` | Bot 创建 |
| `thread.created` | Thread 创建（含根与内部创建的子线程） |
| `message.enqueued` | 消息进入 Thread 持久 inbox |
| `model.requested` | 持久化一次 turn 的模型请求意图（在发起调用前提交） |
| `model.responded` | 模型成功返回归一化响应（含文本和/或工具调用意图） |
| `model.failed` | **终态**不可重试模型失败（含强制终止 `cancelled`）；可重试失败不持久化 |
| `message.appended` | 消息追加到 Thread 权威历史（用户消费消息、assistant 回复、工具结果消息） |
| `inbox.consumed` | 消费确认一批 inbox 消息 |
| `step.checkpointed` | 一个 Step 明确完成（含其工具阶段）的检查点提交 |
| `bot.deleted` | Bot 删除 tombstone |
| `thread.terminated` | Thread 终止 tombstone（含级联后代） |
| `thread.deleted` | Thread 删除 tombstone（含级联后代） |
| `tool.call.started` | 工具调用执行副作用前的持久意图 |
| `tool.call.completed` | 工具调用终态：工具返回结果（`ok`）或工具级错误结果（`error`） |
| `tool.call.failed` | 工具调用终态执行异常/崩溃中断/取消，区别于工具返回的错误结果 |

后续里程碑事件（`memory.committed`、`memory_change_applied` 等）遵循同一信封与加性演进规则，定义见 [`memory-store.md`](memory-store.md)。

## 事件 payload schema（M2）

信封已含 `seq`、`kind`、`bot_id`、`thread_id`、`created_at`，payload 不重复这些字段；领域 ID、`source`、`provenance` 与 `ContentBlock` 形状见 [`threads.md`](threads.md) 与 [`protocol.md`](protocol.md)。M2 事件 payload 采用以下终态形状，不兼容 M1 旧形状：

| 事件 `kind` | payload schema |
|---|---|
| `bot.created` | `{"name": string \| null, "priority": integer}`；`priority` 为 0–255，默认 128 |
| `thread.created` | `{"title": string \| null, "parent_thread_id": string \| null, "priority": integer}`；根 Thread `parent_thread_id = null`，子线程指向父 Thread；`priority` 为该 Thread base priority |
| `message.enqueued` | Message 对象（字段见 [`protocol.md`](protocol.md)） |
| `model.requested` | `{"turn_id": string, "trigger_message_id": string, "reply_message_id": string, "message_ids": [string]}` |
| `model.responded` | `{"turn_id": string, "reply_message_id": string, "content": [ContentBlock], "finish_reason": string, "usage"?: JSON}` |
| `model.failed` | `{"turn_id": string, "trigger_message_id": string, "reply_message_id": string, "error": {"agos_code": string, "message": string, "retryable": false}}` |
| `message.appended` | 同一 Message 对象（`content` 可含 `text`、内部 `tool_call`、`tool_result` 块） |
| `inbox.consumed` | `{"message_ids": [string]}`；非空且无重复 |
| `step.checkpointed` | `{"turn_id": string, "reply_message_id": string, "consumed_message_ids": [string]}`；`consumed_message_ids` 可为空（工具续接 turn） |
| `bot.deleted` | `{"reason": string \| null}` |
| `thread.terminated` / `thread.deleted` | 见下方「生命周期 tombstone payload」 |
| `tool.call.started` | `{"call_id": string, "turn_id": string, "reply_message_id": string, "provider_call_id": string \| null, "tool_name": string, "input": JSON, "idempotency_key": string, "attempt": u32}`；M2 `attempt` 恒为 1 |
| `tool.call.completed` | `{"call_id": string, "status": "ok" \| "error", "result": JSON \| null, "error": {"agos_code": string, "message": string, "retryable": false} \| null, "duration_ms": u64}` |
| `tool.call.failed` | `{"call_id": string, "error": {"agos_code": string, "message": string, "retryable": false}}` |

- `model.requested` 的 `turn_id`/`reply_message_id` 唯一标识一个模型请求 turn；`trigger_message_id` 是启动本次唤醒周期的触发消息，工具结果后的续接 turn 沿用同一 `trigger_message_id`、`message_ids` 为空并生成新的 `turn_id`/`reply_message_id`（见 [`threads.md`](threads.md)）。
- `model.failed` 只表示**终态不可重试**失败（含 `cancelled`）；可重试失败只在调度器/内核内存状态记录，**不存在持久化的可重试失败事件**（`model.attempt_failed` 不是事件 kind）。
- `tool.call.completed` 必须满足：`status="ok"` 时 `result` 非空且 `error=null`；`status="error"` 时 `error` 非空且 `result=null`。`tool.call.failed` 用于执行异常、崩溃中断（`interrupted`）或取消（`cancelled`）；工具级错误结果走 `tool.call.completed(status="error")` 并作为 `is_error=true` 的工具结果给模型。每个 `call_id` 至多一个终态事件（`completed` 或 `failed`），重复终态必须拒绝，不得覆盖。
- 生命周期 tombstone payload：`{"operation": "terminate" | "delete", "caused_by": {"kind": "thread_terminate" | "thread_delete" | "bot_delete", "root_thread_id": string | null, "bot_id": string | null}, "reason": string | null, "cancelled_open_turns": [string]}`。`operation` 与事件 kind 一致；`caused_by.kind` 为 `thread_terminate`/`thread_delete` 时 `root_thread_id` 为目标 Thread、`bot_id=null`；为 `bot_delete` 时 `bot_id` 为目标 Bot、`root_thread_id=null`。`reason` 在 M2 RPC 恒为 `null`，字段保留供加性扩展；`cancelled_open_turns` 列出被该 tombstone 关闭的 open turn ID（无则空数组）。
- `model.requested` 的 `trigger_message_id` 是该次唤醒周期的触发消息 ID；`reply_message_id` 是该 turn 回复消息 ID。为保证重放：
  - `turn.started` 由对应 `model.requested` 的 `turn_id`、`trigger_message_id`、`reply_message_id` 合成。
  - `turn.failed` 只由持久态终态 `model.failed` 的 `turn_id`、`error` 合成。
  - `turn.completed` 将 `model.responded` 与同事务内 reply `message.appended` 按 `reply_message_id` 配对：该 `message.appended` 的 `id` 必须等于 `model.responded.reply_message_id`、属于同一 Thread，且全局 `seq` 在 `model.responded` 之后；配对缺失/不匹配/顺序错误视为日志损坏，重放拒绝。
  - `turn.block.started` 与 `turn.text.delta` 为瞬时事件，不持久化、不参与重放。

## 持久化节点与重启恢复动作

以下五个持久化节点与恢复动作严格一一对应；每个节点的写入都必须在同一 SQLite 写事务中原子提交（下列事件集合即事务边界）：

| 节点 | 持久化时机与同事务事件 | 崩溃后重启恢复动作 |
|---|---|---|
| 1. 用户请求/模型请求发出前 | `v0.thread.send` 提交 `message.enqueued`；发起模型请求前提交 `model.requested`（`turn_id`、`trigger_message_id`、`reply_message_id`、`message_ids`） | 对该未终态 turn **重新发起模型请求**，复用相同 `turn_id`/`trigger_message_id`/`reply_message_id` 与已持久化上下文；内存重试状态重置 |
| 2. 模型成功返回时 | `model.responded` + assistant reply `message.appended` +（首 turn：消费的用户消息 `message.appended` 与 `inbox.consumed`）+ 若含工具调用则同一事务写全部 `tool.call.started`（固定 `call_id`/`idempotency_key`）；若无工具调用则同事务写 `step.checkpointed` | 无工具调用：turn/step 已完成，不做任何事；有工具调用：按「工具调用与恢复」处理未终态调用，终态调用复用 |
| 3. 工具调用结果返回时 | `tool.call.completed`（`ok`/工具错误 `error`）或 `tool.call.failed`（异常）+ 工具结果消息 `message.appended`；若这是本 Step 最后一个未终态工具调用，同事务写 `step.checkpointed` | 复用已持久化结果/终态，不重复执行、不重复追加终态；Step 已 `step.checkpointed` 后继续下一次模型请求（新 turn，沿用触发消息，`message_ids=[]`），若尚缺下一次 `model.requested` 则重建续接 turn |
| 4. 不可重试失败（含强制终止 `cancelled`）时 | `model.failed`（终态，`retryable=false`）；若该 turn 尚未消费 inbox（首 turn 失败）同事务追补用户消息 `message.appended` 与 `inbox.consumed` 关闭该批（tombstone 强制取消例外：保留 pending inbox 只读，不消费）；强制终止时同一 tombstone 事务先写 `model.failed` 再写 tombstone | turn 已终态，不重跑；错误保留供后续模型投影注入（见 [`threads.md`](threads.md) 的「错误上下文投影」） |
| 5. turn/step 明确完成或终止时 | 无工具响应的 `step.checkpointed`、工具阶段最后的 `step.checkpointed`、`model.failed` 或 tombstone 已提交 | 终态已持久化，不做任何事 |

- 可重试模型失败**不写任何事件/不落库**；调度器/内核内存保存 `attempt_count` 与仅最后一条 `last_error`，重启后该状态丢失，从最后持久化节点（节点 1/3 等）重新发起模型请求（退避与计数重置）。这是刻意的 no-compat 取舍，避免 append-only 日志膨胀。
- 工具结果消息写入 Thread canonical history 的格式见 [`threads.md`](threads.md) 的「内部 thread 金标准格式」：独立 Message，`source` 为 `tool`，内容为 `ContentBlock::ToolResult`。

## 错误持久化与注入规则

- 所有模型错误必须归为可重试或不可重试（见 [`models.md`](models.md)）。可重试错误不持久化、不进入投影，也不产生 `turn.failed`；`turn.failed` 只由持久态 `model.failed` 合成，`error.retryable` 恒为 `false`。
- 不可重试错误（鉴权/参数/上下文溢出/未知错误等）与强制终止 `cancelled` 持久化为 `model.failed`；`model.failed` 保留 `error.agos_code`、`message`、`retryable=false`。强制终止的 `cancelled` 事件在 tombstone 事务中先于 `thread.terminated`/`thread.deleted` 提交，确保每个 `model.requested` 有 `model.responded` 或终态 `model.failed` 配对，无悬挂。
- 投影到 ModelDriver 时，内核通过确定性注记把已持久化的不可重试错误注入到 user message（不改写持久化原始消息，格式与稳定标记见 [`threads.md`](threads.md) 的「错误上下文投影」）；可重试错误忽略且不注入。终态失败后的新用户消息开启新 turn，模型中可见该持久错误注记。

## 工具调用持久化、ledger 与恢复（opencode v2 at-most-once）

- 工具调用事件为 `tool.call.started`、`tool.call.completed`、`tool.call.failed`；`tool.call.started` 必须在执行副作用前提交（与模型响应同一事务/检查点），固定 `call_id`、`provider_call_id`、`idempotency_key`。
- 派生投影 `tool_calls`（可由事件重建，`rebuild_projections` 清空重建）：

```sql
CREATE TABLE tool_calls (
  call_id TEXT PRIMARY KEY,
  bot_id TEXT NOT NULL,
  thread_id TEXT NOT NULL,
  turn_id TEXT NOT NULL,
  reply_message_id TEXT NOT NULL,
  provider_call_id TEXT,
  tool_name TEXT NOT NULL,
  input_json TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('started','completed','failed')),
  result_json TEXT,
  error_json TEXT,
  started_at INTEGER NOT NULL,
  finished_at INTEGER,
  UNIQUE(bot_id, idempotency_key)
);
```

- `agos-storage` 必须提供查询/写入接口：按 `call_id` 查询、按 `(bot_id, idempotency_key)` 查询、按 `turn_id`/`thread_id` 查询、列出未终态调用（`status='started'`）、插入 `started`、CAS 将 `started` 更新为 `completed`/`failed`（重复终态不得静默覆盖）。详细语义与幂等冲突见 [`tools.md`](tools.md)。
- 崩溃窗口策略固定为 **opencode v2 at-most-once**：
  - 已持久化 `tool.call.started` 但无终态（无论执行前或执行中崩溃）：重启恢复时追加 `tool.call.failed`（`agos_code="interrupted"`、`retryable=false`）与对应 `is_error=true` 工具结果消息，随后提供给模型作为工具失败结果继续该线程下一次模型请求；**绝不自动重新执行该工具**，M2 不自动重试未终态工具调用。
  - 已持久化终态（`tool.call.completed` 或终态 `tool.call.failed`）：恢复直接复用，不重复执行、不重复追加终态（`INV-PERSIST-4`）。
  - 模型响应与 `tool.call.started` 意图同事务先于工具执行，消除模型重跑生成新 `call_id` 的窗口。
  - 强制终止/取消时工具在途：尽力取消、不等待、不回滚已发生副作用、不自动重试，`tool.call.failed`（`cancelled`）在 tombstone 事务中先于 tombstone 写入。
- M4 可对声明幂等的工具扩展 `idempotency_mode`（`at_most_once` 默认 / `at_least_once` 预留）；v0/M2 固定 `at_most_once`。

## 生命周期 tombstone 与事务原子性

- `v0.bot.delete`、`v0.thread.terminate`、`v0.thread.delete` 每个操作在**一个 SQLite 写事务**内完成：校验存在/当前状态 → 按确定顺序关闭受影响 Thread 的未终态工作 → 追加全部 tombstone → 更新投影状态为 `deleted`/`terminated` → 提交。RPC 结果 `{affected_thread_ids}` 返回时 tombstone 已提交，不等待在途 Step。
- 级联语义与状态单调规则见 [`threads.md`](threads.md)；事务内事件顺序固定：
  - `bot.delete`：先追加 `bot.deleted`，再按确定顺序处理该 Bot 的全部 Thread（森林前序：根按 `thread_id` 升序，父先于子，同层按 `thread_id` 升序），每个 Thread 先写其关闭事件再写自己的 `thread.deleted`。
  - `thread.terminate`/`thread.delete`：按根先于后代的前序（同层按 `thread_id` 升序）遍历受影响 Thread；每个 Thread 先写其未终态工作的关闭事件，再写该 Thread 的 tombstone，然后处理下一个 Thread。
  - 单个 Thread 的关闭事件顺序：先按 `tool.call.started` 的 `seq` 升序为未终态工具调用追加 `tool.call.failed`（`cancelled`），再若存在未响应（无 `model.responded`/`model.failed`）的 `model.requested` 则追加终态 `model.failed`（`cancelled`），最后追加 `thread.terminated`/`thread.deleted`。`cancelled_open_turns` 列出该 Thread 被关闭的 open turn ID（含处于工具阶段的未完成 turn），去重并按 `turn_id` 升序或单元素即可（每 Thread 至多一个 open turn）。
- 事务提交后：调度器移除受影响 Thread（沿 `parent_thread_id` 子树递归覆盖全部 Subthread）并释放槽位，清除子树内外所有相关等待边（`waiting_on`/`waiters`）并递归重算外部等待者优先级；等待关系与调度队列均为运行时内存状态、不持久化。迟到模型/工具结果因 Thread 状态非 Active 在 storage 写入事务中被拒绝或丢弃；pending inbox 保留只读、不消费、不再调度；历史保持只读可查。
- 重复操作幂等且不追加事件/不改变状态：已 `Deleted` 再 delete 或 terminate 成功返回空受影响列表；已 `Terminated` 再 terminate 成功返回空列表；`Terminated` 上 delete 允许并升级为 `Deleted`，返回本次新增 tombstone 的受影响列表；`Deleted` 不得降级为 `Terminated`。相同事务内写入拒绝任何会产生无主活跃 Thread 的操作（`INV-PERSIST-5`）。

## 恢复流程

1. 启动校验 schema 版本；旧 schema（含 M1 v3、pre-P5）拒绝启动并提示新建数据目录。
2. 读取事件日志并校验完整性，重放重建/校验全部派生视图：Bot/Thread 状态、`parent_thread_id`、优先级、canonical thread store、inbox、`tool_calls` ledger；记忆文件/检索索引属 M3。
3. 处理未终态工具调用：按「工具调用与恢复」为每个 `tool.call.started` 无终态者追加 `tool.call.failed`（`interrupted`）与工具错误结果消息，必要时随之提交 `step.checkpointed`；不自动重新执行。
4. 对每个 Active Thread：
   - 存在未响应 `model.requested`（含崩溃前处于重试等待的 turn）：保留相同 `turn_id`/`reply_message_id`/触发消息，重新发起模型请求（重试计数/退避重置）。
   - Step 已 `step.checkpointed` 且存在工具续接未完成（上一回复含工具调用且该 Step 已 checkpoint，无后续 turn 或终态）：重建续接 turn（新 `turn_id`/`reply_message_id`，沿用 `trigger_message_id`、`message_ids=[]`）并持久化 `model.requested` 后发起请求。
   - 存在未消费 `wake=true` 的 inbox 消息且未被终态失败关闭、Thread 未 tombstone：作为新唤醒 turn 进入可运行集合。
   - 终态失败的 turn 不再自动重跑；已 tombstone 的 Thread 不进入可运行集。
5. 将可运行工作按持久事件序（确定性）喂给调度器重建内存队列并重新分配槽位；内存重试等待队列为空，等待边（`waiting_on`/`waiters`）不持久化、按重建后的父子关系与当前阻塞工作重新推导，不把内存等待状态当作持久真相。

## 测试计划（后续 WP 实现时引用）

- 持久化节点恢复测试（注入时钟/ID、Mock/fake driver 与测试进程重启或 SIGKILL）：节点 1 在 `model.requested` 提交后模型调用前崩溃，重启以相同 `turn_id`/`reply_message_id` 重新发起；节点 2 无工具响应提交后重启不重跑；含工具调用时模型响应与 `tool.call.started` 同事务、崩溃后按工具窗口恢复；节点 3 工具结果提交后重启复用结果、不重复执行工具并继续下一次模型请求；节点 4 不可重试失败提交后 turn 终态不重跑且错误保留供注入；节点 5 完成/tombstone 提交后重启无动作。每个节点断言事件集合在同一事务原子提交。
- 工具崩溃窗口测试：`started` 后执行前/执行中崩溃均被标记 `tool.call.failed(interrupted)` 且 fake 工具副作用计数不增加；终态提交后崩溃不重复执行/不重复终态；同 key 同规范参数返回缓存、不同参数 `idempotency_conflict`。
- 生命周期事务测试：多级子线程树 terminate/delete/bot.delete 在单事务写入全部 tombstone 与终态 `cancelled` 事件、顺序确定、`affected_thread_ids` 一致、重复调用空列表/不追加事件、terminated 升级 deleted、无主活跃 Thread 不存在、迟到写入被拒绝；等待边清理由调度器测试覆盖。
- 旧数据目录测试：M1 v3 与 pre-P5 旧 schema 启动均拒绝并给出新建数据目录提示；空库按 M2 终态 schema 初始化。`INV-PERSIST-1..5`（M2 范围）测试必须引用对应编号；`INV-PERSIST-6` 留待 M3。

## 阶段边界（M1 / M2）

M1 的单一 `commit_step` 原子边界与部分失败语义已按上述 M2 终态节点拆分取代，不保留兼容层；M2 完整实现本节恢复、重试、生命周期级联与工具幂等底座。M3 实现记忆同步相关事件与 `INV-PERSIST-6`，M4 接入真实工具执行复用本契约。

## 约束

- **INV-PERSIST-1**：任何持久状态的变更必须先追加事件并成功提交，才对其他组件可见。
- **INV-PERSIST-2**：所有派生视图（含 `tool_calls`、状态投影与调度队列）必须可以从事件日志重建；不得存在只存于内存或仅存于派生文件的关键状态。
- **INV-PERSIST-3**：未确认消费的消息在重启后必须重新进入可运行工作集，且不会因重启丢失。
- **INV-PERSIST-4**：已完成并持久化的工具调用在恢复时不得重复执行副作用。
- **INV-PERSIST-5**：Bot 删除与 Thread 终止/删除必须通过追加 tombstone 事件持久化；只要拥有者被删除/终止，其全部后代必须在同一事务记录级联 tombstone，历史只读保留，不得出现无主活跃 Thread。
- **INV-PERSIST-6**：`memory_change_applied`、`MemoryChangeBlock` 追加与 `thread.last_memory_revision` 推进必须原子提交，且恢复重放不得为同一唤醒重复追加块（属 M3）。

## 待定问题

- **Q-PERSIST-2**：事件日志的压缩/归档方式，以及 v0 之后事件 schema 演进的迁移策略细节。
- **Q-PERSIST-3**：记忆文件物化与事件日志的一致性恢复方式（例如物化落后时如何重建）。
