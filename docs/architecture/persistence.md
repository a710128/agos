# 持久化与恢复

状态：accepted（2026-12-29）

## 范围

负责：事件类型/信封/订阅契约的归属分层、存储引擎与异步持久化模型（最佳努力、无事务性响应契约）、事件 kind 与 payload schema、派生视图与工具/Job ledger、持久化节点与恢复动作、错误/工具/Job/中断/生命周期事件的持久化与重启收敛规则、数据目录版本策略、INV-PERSIST 与测试计划。

不负责：运行目录与文件路径（见 [`kernel.md`](kernel.md)）、Thread/inbox/错误注入投影格式与 waitability 语义（见 [`threads.md`](threads.md)）、调度策略（见 [`scheduler.md`](scheduler.md)）、模型错误分类/重试配置与退避（见 [`models.md`](models.md)）、工具语义与具体工具（见 [`tools.md`](tools.md)）、记忆文件模型（见 [`memory-store.md`](memory-store.md)）。

## 归属分层与存储引擎

- **事件类型归属**：所有 subscribe 共享类型（事件 payload、事件信封、事件 kind、批次/订阅契约）全部定义在 `agos-domain`，纯数据类型无 I/O、无校验、无 SQL；`agos-thread` 构造并发布 domain 事件，`agos-storage` 直接消费 domain 事件并实现 domain 订阅契约，`agos-bot` 生成 `bot.created`/`bot.deleted` domain 事件并经观察端口交给 kernel 做异步最佳努力持久化，`agos-tools` 的扩展事件也使用 domain 类型。kernel 只调用 `Thread::subscribe` 连接订阅者，**不做逐字段事件映射**。
- **storage 职责**：`agos-storage` 独占 SQLite WAL（`rusqlite` bundled，`synchronous=FULL`，`data/agos.db`）、迁移（`migrations/`）、事件落库 schema/列、kind 与 payload 严格校验、**落库自增/分配的 storage 内部全局 `seq`（列与索引，不属于 domain 信封字段）**、派生投影、只读查询与 `rebuild_projections`、按 Thread 的恢复数据读取（storage 自有只读 DTO，值使用 domain 类型）。storage 只使用内部全局 `seq` 做落库排序、查询与投影重建，不保存或分配协议/Thread 实时事件序号；单订阅者单飞有序投递且不重试/不重交付，写入每个持久批次时在单个 SQLite 事务内原子落库（批内全有或全无）。对外 API 仅分为：打开/迁移/校验（`open`/`open_in_memory`/`schema_version`/`pragmas`/`last_seq`）、事件写入（`append_domain_batch` 与 Bot 全局事件异步 best-effort 入口 `append_best_effort_event`）、只读查询（事件日志、Bot/Thread、待交付 inbox、历史消息/投影、model trace/checkpoint/resume 计数、tool call/background Job ledger 与幂等检查）、投影重建（`rebuild_projections`）和恢复快照读取（`thread_recovery_snapshot`）；不提供业务写方法、业务编排、同步事务 API 或回滚 API。storage **不依赖** `agos-thread`/`agos-bot`/`agos-tools`/`agos-kernel`/`agos-model`/`agos-scheduler`，也不存在 `agos-thread-api`；storage 不拥有业务决策/恢复编排/Thread 状态机。
- **Thread 职责**：Thread 拥有当时的内存状态、恢复决策与事件生成，不依赖 storage/SQL；启动时 kernel 从 storage 读取普通恢复记录并转为 `ThreadRestoreInput`，构造 `ThreadDeps` 后调用 `Thread::restore`，随后调用 `Thread::recover` 发布恢复事件批次。扩展状态恢复经 L2 组合根注入的通用 `ExtensionRuntime`/只读 `HookLedgerSource` 端口完成，storage 只通过 kernel 通用端口暴露只读查询，tools 不接触 storage。
- **统一 subscribe 异步持久化（最佳努力）**：Thread 是唯一事件源；每次状态转换在 lane 内生成一个有序事件批次并立即按发布顺序发布（不分配事件级/线程级序号），**不等待任何存储确认**，不提供 storage ack 水位、不等待 storage 提交后再返回响应/工具结果，不做跨 Thread 原子多事件持久化，不做事务失败回滚或 Thread 失败重载（failure reload）。storage 是普通订阅者之一（与 client/bot/指标/测试同一订阅接口），异步收到批次后过滤 ephemeral（`turn.block.started`/`turn.text.delta` 等不持久化、仅实时流），在单个 SQLite 事务内把该持久批次原子写入（批内全有或全无），为落库事件分配 storage 内部全局 `seq` 并更新投影；storage 作为单订阅者单飞有序投递、不重试/不重交付，无需事件级序号幂等键。批次写入失败只记录诊断并继续（可整批丢弃/跳过）；storage 落后不阻塞 Thread/其他订阅者；每订阅独立有界队列与单飞投递，慢/满的客户端订阅按协议断开该订阅/连接，均不影响 Thread 或其他订阅者。storage 异步最佳努力持久化仅用于重启恢复/历史查询/审计，不承担客户端断线续传。
- **Bot 全局事件与有序异步 storage 写入**：`bot.created`/`bot.deleted` 不属于 Thread 批次，但与各 Thread 的持久事件批次由 kernel 统一进入**同一个 FIFO 有序异步最佳努力 storage writer**（共享执行器单 drain task 按入队顺序串行提交；StorageSubscriber 调用仍可并发入队但提交串行；队列无界，storage 滞后或持续失败时允许在内存累积待写入任务而不向 Thread/RPC 施加背压，是接受的 best-effort 取舍）。由此 `bot.created` 的入队/落库先于后续 `thread.created`，`bot.deleted` 先于其级联关闭批次；仍不等待 storage 确认、不向调用方返回 storage 失败错误路径、不做跨 Thread 事务原子性/失败回滚、失败仅记录诊断，尾部未落盘丢失仍可接受，其投影/恢复以实际已持久事件为准。**并发发起方**之间的提交先后只按该 writer 的入队顺序而不保证业务全序；测试不得断言操作返回后瞬时落库全序，必须显式等待所需持久结果后再断言（例如等待 `bot.created`/`thread.created` 或 `bot.deleted`/`thread.deleted` 全部落盘后再检查相对顺序）。
- **接受的取舍**：storage 失败/确认不是核心问题；意外重启时丢失尚未落盘的尾部消息/事件是**可接受的**。响应/客户端推送可能先于落盘被看到；重启后恢复只基于 storage 实际已持久的内容（尾部丢失即回到最后一个已持久批次；跨 Thread 无全局事务一致性保证）。已提交的 SQLite 批次本身不因进程/掉电丢失（`synchronous=FULL`），但未送达 storage 的批次会丢失。
- **v0 无向前兼容**：M2 schema 是终态设计，不提供旧数据目录迁移；启动打开数据库校验 schema 版本，检测到 M1 v3 或更早/pre-P5 旧 schema 拒绝启动并提示新建数据目录。迁移只从空库建立当前 schema。
- **记忆文件例外**：记忆内容是 `agos-bot` 直接读写的普通文本文件（`rules`/`knowledge`/`facts` 与 `journal/*.jsonl`，另含内部 `state.json`），是记忆的事实来源，**不是**事件日志的派生视图，恢复时不从事件日志重建；Bot 删除后 memory 模块以 Bot 状态 gate 拒绝访问其命名空间（物理文件清理推迟，事件日志保留 tombstone）；见 [`memory-store.md`](memory-store.md) 与 `INV-PERSIST-6`。

## 事件日志、类型与 payload schema

- 事件日志是**单一全局追加写日志**，记录所有已持久化的影响状态的事件；事件一旦写入不可修改/删除，纠正通过追加新事件表达。**domain 事件信封字段**（在 `agos-domain` 定义）包含 `kind`、`bot_id`、`thread_id`（可为空）、`payload`、`created_at`、可选 `copied_from`；不存在事件级/线程级序号。**storage 落库额外增加内部全局 `seq` 列**（由 storage 自增/分配，用于落库排序、查询、重建与内部索引，不属于 domain 信封字段，也不暴露给协议）；storage 不把内部 `seq` 混入 Thread 实时/恢复语义。`copied_from` 只保留复制来源标记 `{source_thread_id}`（fork 复制历史事件用），不携带源事件序号；storage 校验 fork 结构与顺序，fork 去重依赖该标记、事件顺序与既有业务 ID 约束（见「工具调用、Job ledger 与恢复」）。实时顺序只由同一订阅/连接内推送顺序与事件自身语义决定，不是跨重连/跨重启游标；storage 异步最佳努力持久化仅用于重启恢复/历史查询/审计，不承担客户端断线续传；客户端断线续传以权威快照对账（见 [`protocol.md`](protocol.md) 的 volatile 订阅契约与快照对账流程）。
- **storage 持久化的派生视图**（必须可仅通过重放已持久事件重建）：canonical thread store 物化、Bot/Thread 状态与父子/优先级投影、待交付 inbox、`tool_calls` 与 `background_jobs` ledger、turn 恢复尝试计数。调度队列/等待边/重试状态不持久化；记忆文件、journal、memory 模块内部 `state.json` 不在派生视图中；不存在以独立 KV 标记作为唯一持久边界。

### 事件类型（M2 终态）

| 事件 `kind` | 含义 |
|---|---|
| `bot.created` | Bot 创建 |
| `thread.created` | Thread 创建（根、子线程、fork） |
| `thread.forked` | Thread fork 记录（source/复制边界摘要/引用源后台任务快照与审计，不渲染模型消息） |
| `inbox.enqueued` / `inbox.delivered` / `inbox.cancelled` / `inbox.delivery.changed` | 持久 inbox 入队 / 交付（删除待交付并插入可见 Message）/ 取消待交付 / 修改待交付 delivery |
| `model.requested` / `model.responded` / `model.failed` | 模型请求意图 / 成功归一化响应 / **终态**不可重试失败（含 `cancelled`/`resume_exhausted`/`retry_exhausted`；可重试失败不持久化） |
| `message.appended` | 消息追加到 Thread 权威历史（回复、工具结果等；inbox 交付经 `inbox.delivered`） |
| `step.checkpointed` | 一个 Step 明确完成（含工具阶段）的检查点 |
| `execution.interrupted` | 用户 `thread.interrupt` 的中断结算标记（`reason="user"`），抑制重启自动续跑/挂起待激活 wake 意图 |
| `turn.resumed` | 重启恢复对顶层未终止 turn 发起一次自动续跑尝试 |
| `tool.call.started` / `tool.call.completed` / `tool.call.failed` | 工具调用执行前意图（无 waitability 字段）/ 终态（`ok` 或工具级错误 `error`）/ 终态执行异常或取消清理 |
| `job.started` / `job.backgrounded` / `job.completed` / `job.wait_consumed` | 可后台工具 Job 开始 / 前台转后台（分配 `notification_id`）/ Job 终态 / `wait` 消费已终态通知记录 |
| `bot.deleted` / `thread.terminated` / `thread.deleted` | 生命周期 tombstone（含级联后代） |

M2 不保留 M1 `message.enqueued`/`inbox.consumed`/`promoted_seq`；后续事件（memory 扩展事件等）遵循同一 domain 信封与加性演进规则。扩展事件（Job 等）由扩展包生成 domain payload，不直接接触 storage。domain 事件类型同时覆盖协议流事件 `turn.started`/`turn.block.started`/`turn.text.delta`/`turn.completed`/`turn.failed`（均标为 ephemeral、不落库、仅实时流）；其中 `turn.started`/`turn.completed`/`turn.failed` 在历史/投影重建时按下方合成规则由持久 `model.*` 事件派生，`turn.block.started`/`turn.text.delta` 仅实时流不可重建。

### 事件 payload schema（要点）

domain 信封已含 `kind`/`bot_id`/`thread_id`/`created_at`/可选 `copied_from`，payload 不重复；storage 落库另有内部全局 `seq` 列（不属于 domain 信封字段）；完整领域 ID、`source`/`provenance`/`ContentBlock`/Message 形状见 [`threads.md`](threads.md) 与 [`protocol.md`](protocol.md)。

| 事件 `kind` | payload 字段与语义 |
|---|---|
| `bot.created` | `{name: string\|null, priority: 0..255（默认128）}` |
| `thread.created` | `{title: string\|null, parent_thread_id: string\|null, priority: integer}` |
| `thread.forked` | `{source_thread_id, referenced_background_jobs:[{job_id, call_id, tool_name, job_type, status, child_thread_id?, description?}]（不含 output）, copied?:{event_count}}`；`copied.event_count` 为真实复制事件数（空源为 `0`） |
| `inbox.enqueued` | `{item: InboxItem}`；`InboxItem={id,type:user\|synthetic,delivery:steer\|queue,wake:boolean,source,content,dedup_key,metadata?,created_at}` |
| `inbox.delivered` | `{inbox_id, item_type:user\|synthetic, message}`；`message.id==inbox_id`、`message.item_type==item_type`；投影校验待交付行存在且 type 一致后删除并插入 message |
| `inbox.cancelled` | `{inbox_id, reason:user\|wait_consumed}`；仅待交付项，删除待交付行不写历史 |
| `inbox.delivery.changed` | `{inbox_id, delivery:steer\|queue}`；仅待交付项 |
| `model.requested` | `{turn_id, trigger_message_id, reply_message_id, message_ids:[string]（续接可为空）}` |
| `model.responded` | `{turn_id, reply_message_id, content:[ContentBlock], finish_reason, usage?}` |
| `model.failed` | `{turn_id, trigger_message_id, reply_message_id, error:{agos_code, message, retryable:false}}` |
| `message.appended` | 同一 Message 对象（`content` 可含 text/tool_call/tool_result，可带 metadata） |
| `step.checkpointed` | `{turn_id, reply_message_id, consumed_message_ids:[string]}` |
| `execution.interrupted` | `{reason:"user"}`；Thread lane 发布的中断结算标记（位于该 Thread 关闭事件之后） |
| `turn.resumed` | `{trigger_message_id, attempt:u32}`；顶层恢复续跑尝试，attempt 从 1 递增 |
| `tool.call.started` | `{call_id, turn_id, reply_message_id, provider_call_id:string\|null, tool_name, input:JSON, idempotency_key, attempt:u32（M2 恒1）}`；**不含 waitability** |
| `tool.call.completed` / `tool.call.failed` | 分别 `{call_id, status:ok\|error, result:JSON\|null, error:{agos_code,message,retryable:false}\|null, duration_ms}` / `{call_id, error:{agos_code,message,retryable:false}}`；每 `call_id` 至多一个终态 |
| `job.started` | `{job_id（=call_id）, call_id, turn_id, reply_message_id, tool_name, job_type:shell\|subagent, description?, input, background:boolean, notification_id:string\|null, child_thread_id:string\|null}` |
| `job.backgrounded` | `{job_id, notification_id}` |
| `job.completed` | `{job_id, status:completed\|error\|cancelled, result:JSON\|null, output:string\|null, error:...\|null, timeout?:boolean, notification_suppressed_by_wait?:boolean}`；投影 `background_jobs.result_json/output_json/error_json/timeout`；`result` 为完整结构化结果（completed 恒非空，供 wait/通知重建） |
| `job.wait_consumed` | `{job_id, wait_call_ids:[string], notification_id:string\|null}`；业务侧每 job 至多发布一次；记录同批取得结果的活跃 wait 调用（按 call_id 升序），将 `notification_state` 置为 `consumed_by_wait` 并取消待交付通知（如有）；storage 事件校验/投影对重复 `job.wait_consumed` 事件幂等忽略（允许重复日志行但不改状态/不重复通知迁移） |
| `bot.deleted` | `{reason: string\|null}` |
| `thread.terminated` / `thread.deleted` | `{operation:terminate\|delete, caused_by:{kind:thread_terminate\|thread_delete\|bot_delete, root_thread_id:string\|null, bot_id:string\|null}, reason:string\|null, cancelled_open_turns:[string]}`；`operation` 与 kind 一致；`caused_by` 决定 root/bot 字段 |

- `model.failed` 只表示终态不可重试；可重试失败与重试等待只在内存记录，不写任何事件/数据库行（不写 `model.requested`/`turn.started`/重试计划）；成功/`retry_exhausted` 与既有 `model.requested` 按同一 `turn_id`/`reply_message_id` 配对，协议 `turn.started`/`turn.completed`/`turn.failed` 各至多一次；storage 对重复终态/非法配对拒绝或幂等去重。
- `tool.call.started` 发送先于工具执行副作用；工具级失败走 `tool.call.completed(status="error")`，执行异常/中断/强制终止/重启清理走 `tool.call.failed`（统一 `agos_code="cancelled"` 可带原因 message；异常默认 `tool_execution_failed`）。Job 事件语义见 [`tools.md`](tools.md)；`job.completed` 正常路径同批追加 synthetic 通知 `inbox.enqueued`（id=`notification_id`，幂等），活跃 wait 取得结果时 `notification_suppressed_by_wait=true` 不写通知；每个 Job 至多一个终态。
- 历史/投影合成（仅用于 storage 重建与历史查询/审计，不用于客户端断线续传）：`turn.started` 由 `model.requested` 合成；`turn.failed` 只由终态 `model.failed` 合成；`turn.completed` 将 `model.responded` 与同批 reply `message.appended` 配对（缺失/不匹配/顺序错误视为日志损坏，重建跳过/标记）；协议 `inbox.delivered` 由持久事件投影的可见 Message 合成；`turn.block.started`/`turn.text.delta` 为 ephemeral 不持久化不参与重建。

## 持久化节点与重启恢复

以下五个节点描述 Thread 状态转换与事件批次的对应关系；每个节点的事件集合在 Thread lane 内作为同一有序批次发布并一起进入订阅；storage 收到后以单个 SQLite 事务原子落库（批内全有或全无）。批次可能因意外重启未送达 storage（尾部丢失接受），此时恢复回到上一个已持久批次的视图。

| 节点 | 状态转换与事件批次 | 崩溃后基于已持久内容的恢复动作 |
|---|---|---|
| 1. 输入入队与模型请求发出前 | `inbox.enqueued`；安全边界交付 `inbox.delivered`（删除待交付并插入可见消息）；首次发起 turn 的模型请求前 `model.requested`（重试不重写） | 已有 `inbox.delivered` 但无 `model.requested`/终态且未终止：不重复交付/消费，按未终止 turn 恢复；仅有待交付 inbox 项保持待交付，`wake=true` 未消费项重新进入可运行集（`INV-PERSIST-3`） |
| 2. 模型成功返回时 | `model.responded` + assistant reply `message.appended` + 若含工具调用则同批全部 `tool.call.started`（固定 `call_id`/`idempotency_key`）；无工具调用则同批 `step.checkpointed` | 无工具调用：Step 完成无动作；有工具调用：按「工具与 Job 恢复」处理未终态调用，已持久终态复用 |
| 3. 工具结果/Job 事件返回时 | `tool.call.completed`（`ok`/工具错误 `error`）或 `tool.call.failed` + 工具结果消息 `message.appended`；可后台工具另有 `job.started`/`job.backgrounded`/`job.completed`（无活跃等待时同批 `inbox.enqueued` synthetic；有活跃等待时 `job.completed(notification_suppressed_by_wait=true)` 并与等待工具终态结果同批、不写通知；已终态任务被消费时 `job.wait_consumed`/必要时 `inbox.cancelled(reason="wait_consumed")`）；若为 Step 最后一个未终态工具则同批 `step.checkpointed` | 复用已持久结果/终态，不重复执行/追加终态；后台 Job 不重跑；Step 已 checkpoint 后继续下一次模型请求（新 turn，沿用触发消息，`message_ids=[]`） |
| 4. 不可重试失败时 | `model.failed`（终态，`retryable=false`）；终止/中断在工具/Job 关闭后写 `model.failed(cancelled)` 与 `thread.terminated`/`thread.deleted` 或 `execution.interrupted(reason="user")` 同批；重启恢复截断模型尝试写 `model.failed(cancelled)` | turn 已终态不重跑；错误保留供后续注入（见 [`threads.md`](threads.md)）；中断标记与取消终态同批，若已持久则重启不自动恢复该 turn，若未持久则尾部丢失按操作前状态恢复；标记抑制未激活待交付 wake 意图 |
| 5. turn/step 明确完成或终止时 | 无工具响应的 `step.checkpointed`、工具阶段最后 `step.checkpointed`、`model.failed`、`job.completed` 或 tombstone 已发送 | 终态已持久化不做任何事；若尾部批次未持久化，恢复按上一节点处理 |

- 可重试模型失败与重试等待完全不持久化：内存保存 `attempt_count`、仅最后一条 `last_error`、`next_attempt_at`；重启丢失并从最后已持久检查点恢复/重置退避计数；成功与既有 `model.requested` 配对写 `model.responded`，耗尽写 `model.failed(retry_exhausted)`。工具结果消息格式见 [`threads.md`](threads.md) 的「内部 thread 金标准格式」。
- 错误持久化：不可重试错误、`cancelled`、`retry_exhausted`、`resume_exhausted` 写 `model.failed`；`turn.failed` 只由持久态 `model.failed` 合成且 `retryable=false`；可重试错误不持久化不注入。错误注入规则（最近一条终态错误只追加到后续下一条 `item_type="user"` 消息投影尾部，不改写原文/旧前缀，`<agos_error_context>` 规则见 [`threads.md`](threads.md)）保持不变。

## 工具调用、Job ledger 与恢复

- 工具事件/幂等语义见 [`tools.md`](tools.md)：`tool.call.started` 先于执行副作用；每 `call_id` 至多一个终态；`idempotency_key` 按 `(bot_id, idempotency_key)` 唯一。工具调用记录/投影**不保存 waitability**；恢复/fork/compact 按当前工具注册表按名匹配（命中使用当前分类；未终态调用一律取消不重跑，已终态历史不改写）；已持久历史引用但当前注册表缺失/改名的工具按 [`tools.md`](tools.md) 生成确定性 `<agos_tool_unavailable>` 投影尾部系统注记（不改写历史/不追加事件/不重跑/不迁移或取消已有 Job），同名分类变化不触发注记且以当前分类用于后续快照/注入、已有 Job 保留事实，规则见 [`tools.md`](tools.md) 与 [`threads.md`](threads.md)。
- 派生投影 `tool_calls`（可由已持久事件重建，`rebuild_projections` 清空重建）：
```sql
CREATE TABLE tool_calls (
  call_id TEXT PRIMARY KEY, bot_id TEXT NOT NULL, thread_id TEXT NOT NULL, turn_id TEXT NOT NULL,
  reply_message_id TEXT NOT NULL, provider_call_id TEXT, tool_name TEXT NOT NULL, input_json TEXT NOT NULL,
  idempotency_key TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('started','completed','failed')),
  result_json TEXT, error_json TEXT, started_at INTEGER NOT NULL, finished_at INTEGER,
  UNIQUE(bot_id, idempotency_key)
);
```
- 派生投影 `background_jobs`：
```sql
CREATE TABLE background_jobs (
  job_id TEXT PRIMARY KEY, bot_id TEXT NOT NULL, thread_id TEXT NOT NULL, call_id TEXT NOT NULL,
  turn_id TEXT NOT NULL, reply_message_id TEXT NOT NULL, job_started_seq INTEGER NOT NULL,
  tool_name TEXT NOT NULL, job_type TEXT NOT NULL CHECK(job_type IN ('shell','subagent')), description TEXT,
  input_json TEXT NOT NULL, child_thread_id TEXT,
  status TEXT NOT NULL CHECK(status IN ('running','completed','error','cancelled')),
  background INTEGER NOT NULL CHECK(background IN (0,1)), notification_id TEXT UNIQUE,
  notification_state TEXT NOT NULL CHECK(notification_state IN ('none','pending','admitted','delivered','cancelled','consumed_by_wait')),
  output_json TEXT, result_json TEXT, error_json TEXT, timeout INTEGER, started_at INTEGER NOT NULL, completed_at INTEGER
);
```
- Fork 日志与投影：fork 按 [`threads.md`](threads.md) 的确定顺序在一个 Thread 事件序列内发送 `thread.created` → 复制源已确定历史事件（排除待交付 inbox/未交付通知/源子线程/包装事件；已交付 inbox 复制 `inbox.enqueued`+`inbox.delivered` 对，ID 按同一确定性映射改写、`item_type` 保留；复制信封只带 `copied_from:{source_thread_id}` 来源标记，不携带源事件序号；storage 校验复制标记只出现在 `thread.forked` 前、来源线程一致、不复制 lifecycle 包装事件，事件去重与幂等依赖复制标记、事件顺序与既有业务 ID/约束 `(thread_id, message_id)`/`(thread_id, dedup_key)` 等，不保留独立源序号唯一键；模型可见内容逐字节一致；→ 仅末尾追加复制未终态工具的取消收尾事件 → `thread.forked`（`source_thread_id`/`referenced_background_jobs`/`copied.event_count`）→ fork 提示 synthetic 消息（`inbox.enqueued` wake=false + `inbox.delivered`）。复制事件与取消收尾仅作只读 canonical history，不进入活跃 `tool_calls`/`background_jobs`/幂等索引；源线程不受影响。前缀保持契约见 [`threads.md`](threads.md) 的 `INV-THREAD-8`；`background_jobs` 查询必须支持按 `thread_id` + `turn_id`/`reply_message_id`/`call_id`/`job_started_seq`/`notification_state` 多轮查询，供 fork 提示与未来压缩快照复用。
- `agos-storage` 投影校验与只读查询要求：storage 只消费并校验已发布的 domain 事件，不提供业务写方法/状态迁移 CAS API。事件投影校验 `inbox.delivered` 匹配待交付项类型与全部字段后删除待交付行并插入保留 `item_type` 的 Message；`tool.call.started/completed/failed` 与 `job.*` 校验终态唯一、通知状态与 wait 消费幂等（重复 `job.wait_consumed` 作为 replay 幂等忽略，允许重复日志行但不改状态）并更新派生 ledger；只读查询支持工具按 `call_id`、`(bot_id, idempotency_key)`、`turn_id`/`thread_id`、未终态查询并读取结构化结果/错误，Job 按 `job_id`/`call_id`/`thread_id`（多轮历史、`turn_id`/`reply_message_id`/`job_started_seq`/`notification_state` 过滤）、未终态与后台 Job、`notification_id` 查询并读取结构化结果/输出/错误/超时与通知状态，待交付 inbox 按 thread 入队序与 id 查询。`notification_state` 投影规则：无 `notification_id`→`none`，已分配未入队→`pending`，`inbox.enqueued`→`admitted`，`inbox.delivered`→`delivered`，`inbox.cancelled(reason="user")` 对待交付通知→`cancelled`，`inbox.cancelled(reason="wait_consumed")`/`job.completed(notification_suppressed_by_wait=true)`/`job.wait_consumed`→`consumed_by_wait`；`rebuild_projections` 按事件顺序重放 `job.*`（`job.started` 插入行并清空结果列，`job.backgrounded` 更新通知 ID，`job.completed` 更新终态/结果/输出/错误/超时/完成时间且唯一生效，`job.wait_consumed` 更新通知状态且每 job 仅首次生效（重复 replay 幂等忽略）），`cancelled`/`consumed_by_wait`/`delivered` 为终态恢复不得重新补发通知；fork/`thread.forked` 投影写入幂等且覆盖约束校验。
- 崩溃窗口策略（at-most-once + Agos Job 扩展）：`tool.call.started` 已持久但无终态（执行前/执行中崩溃/中断/终止）：重启/关闭统一追加 `tool.call.failed(cancelled)` 与 `is_error=true` 工具结果消息，**绝不自动重新执行**；已持久终态直接复用、不重复执行/追加（`INV-PERSIST-4`）。终止/中断时在途工具/Job 尽力取消、不等待、不回滚副作用、不自动重试；`wait` 调用自身被终止/重启清理走 `tool.call.failed(cancelled)` + 错误结果；已结束等待不再接收迟到结果/通知；迟到结果/完成通知不再写终态/不再投递。
- **后台任务异常重启矩阵**（已持久状态 → 重启清理/恢复动作 → 幂等）：
  - a. 普通非可后台工具在途：`tool.call.started` 无终态 → 追加 `tool.call.failed(cancelled)` + 错误结果消息；Step 最后工具则 `step.checkpointed`；不重跑、无 synthetic 通知、终态唯一。
  - b. 前台可后台工具在途：`tool.call.started` 无终态、`job.started`（前台 `notification_id=null`）、可能子线程 → 同 a 清理工具；对应 Job 标 `job.completed(cancelled)` 不产生后台通知；若为子线程任务，**子线程不恢复执行**，其未完成 turn/工具清理为 `cancelled`、保持 `active` 可后续显式操作。
  - c. 已转后台 shell 类 Job 运行中：`tool.call.completed(status="ok", result.status="running")`、`job.started/backgrounded`、`background_jobs.status=running`、`notification_id` 已持久 → 追加 `job.completed(cancelled)`；向所属 Thread 入队一次 synthetic 取消通知（`notification_id` 幂等、`delivery=steer`、`wake=false`、文本含 `Command cancelled because the server restarted`）；不重跑；已终态走完成通知。
  - d. 已转后台 subagent 类 Job 运行中：同 c 变体，**子线程不自动恢复**，未完成 turn/工具清理为 `cancelled` 保持 `active`；父 Job 标 `cancelled` 并向父线程投递一次 `wake=false` synthetic 取消通知（`<subagent ... state="cancelled">Subagent cancelled</subagent>`）；子线程已完成则按完成结果通知。
  - e. 已持久化工具/Job 终态：直接复用，不重跑/不重复终态/不重复副作用（`INV-PERSIST-4`）。
  - f. Job 终态已持久化但 synthetic 通知未入队（正常同批不会出现；覆盖拆分批次/恢复中断）：重启按终态重建 ledger 并核对通知状态，缺失且非终态时按 `notification_id` 幂等补写 synthetic `inbox.enqueued`（`wake=false`/按原规则）；`cancelled`/`consumed_by_wait`/`delivered` 不补发。
  - g. 通知已入队未交付：保留待交付 inbox，按 `steer`/`queue` 与 `wake` 规则等待交付，不重复入队；用户取消转 `cancelled`；被等待取得结果转 `consumed_by_wait` 并取消通知，不 delivery。
  - h. 通知已交付后崩溃：按 `notification_id` 核对已交付消息存在即视为完成，不重复投递；等待仍可返回既有结果但不追加第二次通知。
  - i. 复活执行：无任何持久后台状态依赖复活执行；所有后台 Job/任务重启后不重新执行（at-most-once），继续工作只能由用户/模型新操作显式触发。
  - j. 转后台转换窗口/并发竞态：Thread lane 内原子更新状态并发布事件批次；批次未持久化即崩溃则恢复为前台 b 场景（无半转换）；已持久化则按 c 后台 Job 处理（取消通知、不重跑、无重复转换/通知）；等待引用移除/优先级还原由调度核心串行命令处理；同 Thread 的 Job 终态、等待结果/超时、后台转换、interrupt、terminate/delete 按 lane 串行顺序裁决（同刻 Job 终态与等待超时先查 Job 终态不误报/不丢结果）；已取消/终止/已结束等待后的迟到结果/通知不写/不投递。
- M4 可对显式声明幂等的工具扩展 `idempotency_mode`（`at_most_once` 默认 / `at_least_once` 预留）；v0/M2 固定 `at_most_once`。

## 生命周期 tombstone、级联收敛与重启

- 生命周期操作（`bot.delete`/`thread.terminate`/`thread.delete`）语义见 [`threads.md`](threads.md)：**无错误返回**、幂等、并发安全、总能收敛到终态；不要求跨 Thread 单 SQLite 事务，不等待 storage 确认，不做失败回滚/重载。`agos-bot` 经注入端口调用各受影响 Thread 按确定性顺序（`bot.delete`：先通过观察端口发布 `bot.deleted` 再森林前序；`thread.terminate/delete`：子树前序；同层 `thread_id` 升序）在各自 lane 内关闭未终态工作、写 `model.failed(cancelled)`（如有开放 turn）并发送 `thread.terminated`/`thread.deleted`，kernel 只做端口/订阅接线；每 Thread 关闭顺序见 [`threads.md`](threads.md) 与下方「关闭事件顺序」；tombstone 之后不得追加该 Thread 任何消息/事件。
- 关闭事件顺序（确定性）：按 `tool.call.started` 顺序（同 seq 按 `call_id` 升序）逐个未终态工具写 `tool.call.failed(cancelled)` → 若关联尚未终态 Job 同处写 `job.completed(cancelled)`（不向 tombstone Thread 投递 synthetic 通知）→ 追加该调用对应 `message.appended` 取消工具结果消息（`is_error=true`、`source=tool {name}`、`wake=false`、`dedup_key=call_id`；每个未终态工具恰好一次；`wait` 自身被终止走此路径，目标任务 error/cancelled 仍走 `tool.call.completed(status="error")`）→ 按 `job.started` 顺序（同 seq 按 `job_id` 升序）关闭剩余已后台未终态 Job `job.completed(cancelled)`（不投递通知）→ 未响应 `model.requested` 写 `model.failed(cancelled)` → 追加 `thread.terminated`/`thread.deleted`（`cancelled_open_turns` 列出被关闭未完成 turn，按 `turn_id` 升序）。用户中断沿用该顺序但不写 tombstone，已响应工具阶段必要时补 `step.checkpointed`，最后每受影响 Thread 写 `execution.interrupted(reason="user")`。
- 并发/事件顺序：同一 Thread 的关闭与其它事件由 lane 严格串行；不同 Thread 并行、各自事件批次进入同一 FIFO 有序异步最佳努力 storage writer 按入队顺序落库（不同 Thread 并发发起方之间只按 writer 入队顺序，不保证业务全序；订阅端按各 Thread 各自订阅的推送顺序 FIFO 单飞保序）；`bot.deleted` 等全局事件与其级联关闭的 Thread 批次同样经该 writer 按入队顺序串行落库（`bot.deleted` 先于其级联关闭批次；队列无界为接受的 best-effort 取舍；见「归属分层与存储引擎」Bot 全局事件）。终止操作执行后重复调用幂等且不追加事件/不改变状态：已 `Deleted` 再 delete/terminate 返回空列表；已 `Terminated` 再 terminate 返回空列表；`Terminated` 上 delete 允许升级 `Deleted`；`Deleted` 不降级。终止/删除不产生无主活跃 Thread（`agos-bot` 立即编排级联、kernel 端口回调清理注册表/调度/等待边；重启对持久 tombstone 拥有者下仍 active/未同终态的后代由 `agos-bot` 所有权计划经端口继续调用 terminate/delete 收敛，历史只读保留）。

## 恢复流程

1. 启动校验 schema 版本；旧 schema 拒绝启动并提示新建数据目录。
2. 打开 storage，校验已持久事件完整性并重建/校验派生投影：Bot/Thread 状态、`parent_thread_id`/优先级、canonical thread store、待交付 inbox、`tool_calls`/`background_jobs` ledger、turn 恢复计数；记忆文件与 `state.json` 由 M3a `agos-bot` memory 模块独立打开/校验（不从此日志重建，见 [`memory-store.md`](memory-store.md)）。
3. kernel 读 Bot/Thread 列表（父先子拓扑）与每 Thread 的 storage 恢复记录（读取错误上报，不静默跳过），转换为 `ThreadRestoreInput`（含按存储顺序的持久历史事件，不合成事件级序号）；用持久 Bot/Thread 记录在 `agos-bot` 重建 Bot 聚合/Thread 所有权关系；调用组合根注入的通用 `ExtensionRuntime::restore_thread` 恢复扩展状态；构造含共享 `SchedulerApi`、L2 组合根注入的中性 `ModelDriver`、共享执行器与 kernel 固定顺序注册的注入 hooks 的 `ThreadDeps`；调用 `Thread::restore` 创建内存状态（不启动模型/工具），先为每个 Thread 挂接 storage 等订阅者再注册到注册表与 `agos-bot` 所有权。恢复不比较 Thread 本地序号与 storage 全局序号：中断挂起、续跑上限与消息/turn 顺序关系只依据有序持久历史事件与 `message_id`/`turn_id`/`trigger_message_id` 等业务身份推导（`execution.interrupted` 是否位于消息交付/turn 活动之后、`turn.resumed` 是否已发生、消息按 canonical 顺序取新）；storage 只提供持久 `interrupted_suspended` 标记与续跑计数等非序号事实。
4. 启动恢复先由 `agos-bot` 按持久 tombstone/Bot 删除状态计算需收敛的活跃后代计划（按 thread_id/森林前序确定顺序），在调用 `Thread::recover` 之前经端口对它们调用 terminate/delete 收敛（幂等）；这些待收敛后代不进入 `Thread::recover`，避免先恢复/续跑再删除。对其余 Thread 调用 `Thread::recover`：生成恢复事件批次并走统一 subscribe 发布（storage 异步持久化，**不等待确认**）；清理过期未完成工具（含 `wait`）为 `tool.call.failed(cancelled)` + 错误结果、必要时 `step.checkpointed`；未终态 Job 按矩阵取消/补通知；子线程不自动恢复（未完成 turn 关闭 `cancelled`、保持 `active`）；顶层未终止且未被用户中断标记挂起的 turn：截断模型尝试写 `model.failed(cancelled)` 后按 `[recovery].max_restart_resume_attempts`（默认 10）判断：未超限追加 `turn.resumed(attempt)` 并入队确定性重启续接说明 synthetic inbox（`type=synthetic`、`delivery=steer`、`wake=true`，文本见 [`threads.md`](threads.md)），不重复交付/消费用户输入；超限写 `model.failed(resume_exhausted)` 停止自动续跑；待交付 `wake=true` 且未被中断意图挂起的 inbox 作为普通工作进入可运行集，`wake=false` 保持等待；终态失败不重跑、tombstone 不进入可运行集。已持久中断标记（`execution.interrupted` 后无新 wake）不自动续跑并挂起待交付 `wake=true` 项。
5. 恢复事件发布后，kernel 按持久事件顺序把可运行意图转为 `SchedulerApi` 命令（注册/入队/重建内存队列）；调度队列、重试队列、等待边为空，等待边按重建父子关系与当前阻塞工作重新推导；不把内存等待边当持久真相，不自动提升无活跃等待引用的子线程优先级；成功完成后才标记 recovery_done（失败可重试）。
6. 启动失败在解析配置/获取锁/打开或校验 schema、读取恢复记录等必要启动步骤报错退出（恢复快照读取错误向上报错且允许重试）；storage 异步持久化失败只记录诊断，不阻塞启动/不触发回滚。

## 测试计划

> 测试计划只验证当前最佳努力契约；不得以响应前 SQLite 提交/失败回滚/多 Thread 单事务/跨 Thread 原子多事件/返回后 SIGKILL 立即一致/storage ack 水位/failure reload 作为通过条件，也不得伪造新行为测试引用。

- **异步最佳努力持久化（引用 `INV-PERSIST-1/2/3`）**：Thread 发送/交付/工具结果/生命周期操作在事件发布后立即返回并可被订阅者观察到，即使 storage 被阻塞/并发滞后；storage 异步按批次单事务落库，单订阅者单飞有序投递、不重试/不重交付，不依赖事件级序号幂等键；storage 写入失败/丢弃只记录诊断、不回滚 Thread、不阻止后续事件；注入崩溃在事件发布后/落盘前可丢失尾部批次，重启恢复到最后已持久批次（接受状态回退）；已提交 SQLite 批次不丢失；客户端/其他订阅者可先于落盘看到事件；不同订阅者互不阻塞、慢/失败订阅者断开/隔离；重启恢复仅依据 storage 实际已持久事件/记录，不从内存重载；storage 持久化不承担客户端断线续传；volatile 实时流/断连丢事件/重连快照对账见 [`protocol.md`](protocol.md) 测试计划。
- **持久化节点与恢复（引用 `INV-PERSIST-1/2/3/4`）**：节点 1 在 `inbox.enqueued`/`inbox.delivered`/`model.requested` 各已持久窗口重启：不重复交付/消费、未终止 turn 按规则恢复、待交付 `wake=true` 重新可运行；节点 2 无工具响应重启不重跑；含工具调用时 `model.responded`+`message.appended`+`tool.call.started` 同批持久、重启后未终态工具统一关闭 `cancelled` 不重跑；节点 3 持久工具结果复用不重复执行并继续下一次模型请求；节点 4 终态失败/中断/重启截断的持久终态与错误注入（已持久中断标记重启不自动恢复该 turn、保持 Active、pending inbox 保留可被新 send/steer/resume 触发）；节点 5 完成/tombstone 持久后重启无动作；已完成/终态 continuation 重启不重复发 restart notice/事件（含 rebuild 后）。重启恢复重复运行确定/幂等（已持久终态不重复追加），恢复不依赖/不合成事件级序号（历史事件恢复后无事件级序号字段；中断挂起、续跑关系与消息顺序按有序持久事件与消息/turn 身份判定）。可重试失败/重试等待期间零事件/零数据库行；成功只产生一次配对 `model.responded`/`turn.completed`，`retry_exhausted` 同 turn 唯一终态；重试等待期间重启从既有已持久 `model.requested` 重新发起、不重复 `turn.started`/终态。
- **工具/Job 恢复矩阵与 waitability（引用 `INV-PERSIST-4`、`INV-TOOL-1`、`INV-TOOL-3`）**：矩阵 a–j 全部场景（普通/前台工具清理不重跑且无 synthetic；前台 shell/subagent 清理、子线程不恢复执行；已后台 shell/subagent 重启取消通知 `wake=false` 恰好一次；终态复用；终态已持久通知未入队补发幂等；待交付通知保留；已交付不重复；无复活执行；转后台批次已持久/未持久对应恢复、无半转换/重复通知）；`tool_calls`/`background_jobs` 从持久事件重建（含 `job.completed.result/output/error` 投影，重建后 wait 返回结构化结果一致）；同 key 同规范参数返回缓存、不同参数 `idempotency_conflict`；顶层恢复最多 10 次后 `resume_exhausted`、子线程不恢复；**waitability 不持久化**：`tool.call.started`/`tool_calls` 无 waitability 字段，当前注册工具按名匹配命中用当前分类、未终态一律 cancelled 不重跑、已终态历史不改写；已持久历史引用工具缺失/改名时按 [`tools.md`](tools.md) 注入确定性 `<agos_tool_unavailable>` 投影尾部系统注记（含历史扫描、fork 尾部、compact、重启、去重/幂等），同名分类变化不注入且不迁移/取消已有 Job；测试要求见 [`tools.md`](tools.md)，不得伪造成已实现测试引用。
- **Inbox/Wait/生命周期与收敛（引用 `INV-PERSIST-3/4/5`、`INV-SCHED-2/4`、`INV-THREAD-5/6/9`、`INV-TOOL-1`）**：`inbox.*` 重放重建、`item_type` 独立判定 user/synthetic、错误注入仅 user 且不改旧前缀；同 id 幂等、steer 合并/queue FIFO、无 `promoted_seq`、中断保留待交付、工具失败不丢输入；`wait` 成功/目标 error 或 cancelled/已终态/非法参数/越权等待均返回模型错误且不建边/不泄露，显式超时成功且不取消任务、等待边引用计数/优先级还原、子线程唯一等待者、非子线程等待不建边、通知抑制/`inbox.cancelled(wait_consumed)`/`job.wait_consumed` 幂等/并发 wait 各自返回结构化结果、wait 调用被中断/终止/重启清理取消且迟到结果不投递、同刻终态与超时串行检查先终态；生命周期 terminate/delete/bot.delete 无错误返回（不存在/已终态/重复空列表、不返回 not_found/conflict/内部错）、确定性级联顺序、升级/不降级、关闭事件顺序（逐工具 failed(cancelled) → 关联 Job cancelled → 取消结果消息 → 剩余后台 Job cancelled → 开放 turn failed(cancelled) → tombstone，tombstone 后无事件）、tombstone 后历史只读；中断空闲/重复/tombstone 返回 false 无事件、delivered-without-model-request 的 marker-only interrupt 幂等且恢复不续跑（保留 inbox、新 wake send 解除挂起）、活动执行按关闭顺序发布终态与 `execution.interrupted` 后立即返回不等 storage、提交后异步取消/迟到丢弃/槽位实际返回释放、保留 inbox 不消费、`resume=true` 仅可提升 steer 时唤醒；**崩溃/尾部丢失**：操作事件发布前/后崩溃，重启以已持久状态为准（全丢回滚到操作前、部分 Thread 已持久 tombstone 时对其仍存活后代继续收敛到终态、无孤儿活跃继续被调度）；并发同 Thread 事件按 lane 串行顺序确定、跨 Thread 无全序但各自有序；`thread.background` 同批转换、未持久化回退前台、已持久化按后台恢复；重启无内存等待边/优先级提升残留。
- **Fork 与前缀缓存（引用 `INV-PERSIST-1/2/4`、`INV-THREAD-4/8`、`INV-TOOL-1`）**：多轮 `background_jobs` 查询；fork 完整历史拷贝、待交付 inbox 不复制、已交付 inbox 确定性映射复制与 `item_type` 重建、运行中工具末尾取消不悬空不重跑、取消收尾写 fork 不写源/不进活跃 ledger、提示快照引用源任务无 output、未引用不列、fork 活跃 ledger 为空/源通知不投 fork/新 Job 归 fork、复制事件只带 `{source_thread_id}` 来源标记且 `copied.event_count` 与实际复制数一致、无 `boundary`/源序号字段、fork 投影重建幂等/确定性 ID/既有业务 ID 约束防重复、前缀保持（源与 fork 公共前缀投影一致、后续消息/待交付 inbox 不影响、`thread.forked` 不渲染）、错误注入仅尾部不改旧前缀、源子线程引用不可继续、记忆不受影响；TODO(M-compaction) 契约检查（未来 `<agos_background_tasks>` 前提供 ledger 基础）。
- **旧数据目录**：M1 v3/pre-P5 旧 schema 启动拒绝并提示新建数据目录；空库按 M2 终态 schema 初始化。`INV-PERSIST-1..5` 的 M2 范围由真实测试引用；`INV-PERSIST-6` 属 M3a 记忆文件模型（P1 已由记忆文件直接读写/重开不依赖 storage 或事件日志的真实测试覆盖；P2/P3 继续覆盖自动写入与补偿/原子规则）。
- **当前实现状态**：`agos-storage` 只做持久化，保留上述打开/迁移/校验、domain 批次与全局事件追加、投影校验/应用、只读查询/rebuild 与恢复快照，不提供业务写方法/同步事务或回滚 API；storage 集成测试直接构造并追加 domain 事件批次验证 append-only、payload/schema 校验、投影原子性/rebuild、恢复 DTO、fork 标记/只读与 Job/wait ledger 等持久化不变量。`agos-tools`（L2）承接工具/Job/wait/subagent/fake 运行时与事件生成，实现通用 `ExtensionRuntime` 并导出 ledger 行序列化；`agos-kernel`（L1）只做通用 `HookHost` 实现、只读 ledger 委托、固定顺序注入 hooks 注册与恢复装配，normal 依赖不含 `agos-tools`；`agos-server`（L2 组合根）构造工具 runtime/hooks、storage 只读幂等与 `HookLedgerSource` 适配器并注入 kernel；`agos-bot`（L1）承接 Bot 聚合/生命周期事件生成、Thread 所有权/确定性级联与重启收敛计划并仅经注入端口调用 Thread/kernel 回调，kernel 只做 Bot 端口/注册表/调度清理接线；M3a P1 已落地 `memory` 模块文件记忆存储/只读查询/可构造只读工具基础与 journal/state/派生索引损坏容忍（`INV-PERSIST-6` 已由真实测试引用；P2 及时写入/hooks/注入、P3 tidy 待实现）；协议/client/CLI 全部 M2 方法（含中断/后台/inbox/生命周期/调度指标路由）均经 kernel facade 与异步最佳努力持久化订阅者工作。fork 语义（`copied_from:{source_thread_id}`、`thread.forked` 无 boundary/无源序号、`copied.event_count`）与无事件级序号的 volatile 实时流、恢复关系已落地并有测试覆盖；WP-S7 已完成 M2 收口清理与回归验收。

## 约束

- **INV-PERSIST-1**：Thread 持久状态变更以有序事件批次发布并异步尽力持久化；事件发布/状态变更/响应不等待 storage 提交，storage 只做普通订阅者；storage 作为单订阅者单飞有序投递、不重试/不重交付，不使用事件级/线程级序号幂等键，对收到的每个批次在单个 SQLite 事务内原子落库（批内全有或全无）；无 storage ack 水位、不保证响应前提交、无事务失败回滚/Thread 失败重载、无跨 Thread 单事务；意外重启丢失尚未落盘的尾部消息/事件是可接受的，恢复仅基于 storage 实际已持久的内容。
- **INV-PERSIST-2**：storage 持久化的全部派生视图（待交付 inbox、`tool_calls`、`background_jobs`、Thread/Bot 状态投影、恢复计数等）必须可从已持久事件日志重建；不得以独立键值标记作为唯一持久真相。记忆文件不是事件日志派生视图（由 `agos-bot` 直接以普通文件管理，`INV-PERSIST-6`）。
- **INV-PERSIST-3**：已持久事件中未确认消费的消息在重启后必须重新进入可运行工作集且不会因重启丢失；恢复基于 storage 实际已持久内容，未落盘尾部事件的丢失属于已接受的持久化窗口。
- **INV-PERSIST-4**：已完成并持久化的工具调用在恢复时不得重复执行副作用；未终态持久调用统一清理为 `cancelled`，不自动重跑。
- **INV-PERSIST-5**：Bot 删除与 Thread 终止/删除必须发送并尽力持久化 tombstone 事件（尾部事件未落盘丢失属已接受窗口）；拥有者终态后不得留下可运行孤儿（`agos-bot` 立即编排级联并经 kernel 端口回调清理注册表/调度/等待边，重启对已持久 tombstone 拥有者下仍存活的后代由 `agos-bot` 所有权计划继续按 terminate/delete 收敛），历史只读保留；级联不要求跨 Thread 单事务，按确定性顺序异步持久化。
- **INV-PERSIST-6**：记忆内容与 journal 由 `agos-bot` memory 模块直接读写普通文本文件（`rules`/`knowledge`/`facts`/`journal/*.jsonl` + 内部 `state.json`），是记忆的事实来源；不得依赖 `agos-storage`/SQLite/事件日志或事务性持久化端口，恢复不重建记忆文件/journal/结论状态；memory 模块写入与持久化状态按 [`memory-store.md`](memory-store.md) 的原子替换/单写者/补偿规则执行（M3a；详见 [`memory-store.md`](memory-store.md)）。

## 待定问题

- **Q-PERSIST-2**：事件日志的压缩/归档方式，以及 v0 之后事件 schema 演进的迁移策略细节。
- **Q-PERSIST-3**：storage 订阅者写入失败/长期滞后的诊断、重试与丢弃策略参数（当前契约为最佳努力、不阻塞 Thread、接受尾部丢失；是否需要有限重试或运行时告警阈值待后续确认）。
