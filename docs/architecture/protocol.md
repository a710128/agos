# 客户端-服务端协议

状态：accepted（2026-12-28）

## 范围

负责：客户端-服务端传输、v0 协议 schema（方法、线格式、事件、错误、版本化）、生命周期/中断/后台/inbox 控制与调度指标的协议表面、对外 MCP 适配器的定位。

不负责：内核职责划分（见 `kernel.md`）、内部对象/inbox/synthetic 语义（见 `threads.md`）、调度指标字段与算法（见 `scheduler.md`）、存储与事件顺序（见 `persistence.md`）、工具语义（见 `tools.md`）、CLI 参数解析（见 `kernel.md`）。

## 角色与传输

- Server 是长期运行的内核进程，持有全部持久状态；Client 不直接访问内核存储。
- v0 传输采用 **JSON-RPC 2.0**，消息以换行分隔 JSON（NDJSON：UTF-8，单条消息以 LF 结尾，禁止 CR/CRLF）承载在 Unix domain socket 上；单连接复用请求、响应与 Server 推送通知。后续可增加其他传输，但语义保持同一套协议。
- 禁止 JSON-RPC batch 数组；单条 NDJSON 行（含换行符前内容）上限 **1 MiB**。
- 领域 ID 为不透明字符串，格式为带前缀的 UUIDv7：`bot_`、`thr_`、`msg_`、`turn_`、`sub_`、`call_`（ToolCallId）；Client 必须视为不透明值。Job 身份复用 `call_id`。订阅 ID 使用 `subscription_` 前缀，不得使用 `sub_`。
- JSON-RPC 请求 ID 由 Client 提供，可为任意 JSON 字符串、数字或 `null`，Server 必须原样回传；其他类型非法。Client 通知（无 `id`）被忽略且不回复；连接断开自动清理该连接全部订阅；同一连接允许多个 Thread 订阅并多路复用。
- v0 只提供 CLI 客户端，无 UI；后续语言绑定通过同一协议接入。

## 线格式

所有 wire 时间戳使用 `created_at`，类型为 **u64 Unix 毫秒（UTC）**。

- **Bot**：`{id, name?, status, created_at}`；`name` 可选字符串；**`status` 为必填**，值域 `active` / `deleted`。`priority` 为内部字段，M2 线格式不暴露。
- **Thread**：`{id, bot_id, title?, status, created_at}`；`title` 可选字符串；**`status` 为必填**，值域 `active` / `terminated` / `deleted`（生命周期状态与 tombstone 语义见 [ADR-0015](../decisions/ADR-0015-thread-lifecycle-status-and-deleted-tombstone.md) 与 [`threads.md`](threads.md)）。`parent_thread_id` 与 `base_priority` 为内部字段，M2 不通过公开 RPC 暴露。
- **Message**：`{id, thread_id, item_type, source, content, wake, dedup_key, created_at, metadata?}`；`item_type` 为由 inbox 交付产生时为 `user`/`synthetic`（与 `inbox.delivered` payload 的 `item_type` 及 inbox 项 `type` 一致），模型回复、工具结果等非 inbox 消息为 `null`；`metadata` 为可选任意 JSON（synthetic/tool 通知等使用）。
- **InboxItem**：`{id, thread_id, type, delivery, wake, source, content, dedup_key, created_at, metadata?}`；`type` 在本版为 `user` / `synthetic`（未来可加性扩展 `compaction`/`move`，客户端必须容忍未知项类型并按未知字段处理，不误当 user），`delivery` 为 `steer` / `queue`。
- **ContentBlock**：带类型标签的 JSON 对象。`type = "text"`：`{"type":"text","text":"...","provenance":{...}}`；服务端权威 Message 可按加性规则输出 `type = "tool_call"`（`{type, call_id, name, input, provenance}`）与 `type = "tool_result"`（`{type, call_id, content, is_error, provenance}`）；Client 通过 `v0.thread.send` 提交的 content 仅允许不带 `provenance` 的 `text` 块，禁止提交工具块或其他类型（`-32602`）。Client 必须容忍未知未来块类型并以权威 Message 对账。
- **`source` / `provenance`**：带 `kind` discriminator 的 tagged JSON 对象。`source` 的 `kind` 取值为 `user`、`client`（`client_id`）、`model`、`tool`（`name`）、`subthread`（`thread_id`）、`system`、`memory`、`timer`（`timer_id`）、`webhook`（`webhook_id`）；`provenance` 额外支持 `system`，`model` provenance 携带 `driver` 与 `model`。示例：`{"kind":"user"}`、`{"kind":"client","client_id":"cli"}`、`{"kind":"system"}`、`{"kind":"model","driver":"mock","model":"script-1"}`、`{"kind":"subthread","thread_id":"thr_..."}`。Client 提交的顶层 `source`/`provenance` 被忽略，Server 按调用身份盖章。

## 版本化

- 版本化采用**加性演进**：接收方必须忽略未知字段与未知事件；新增可选字段或事件不视为破坏性变更。这是向前可扩展，不是旧版兼容。
- 必填字段不做“可选兼容”：M2 起 Bot/Thread wire DTO 始终携带必填 `status`；服务端不接受缺少当前必填字段的旧格式请求，客户端也不得依赖服务端省略新必填字段。
- 破坏性变更必须引入新的方法或事件版本（例如 `v0.thread.send` 的替代版本），不得原地改变既有版本语义。下文未列出的可选方法可在 v0 内按同样规则补充。

## 方法

| 方法 | 参数 → 结果 |
|---|---|
| `v0.bot.create` | `{name?, priority?}` → `{bot}`；`priority` 为 0–255 整数、默认 128，越界返回 `-32602` |
| `v0.bot.get` | `{bot_id}` → `{bot}`；tombstone 仍返回实体与 `status` |
| `v0.bot.delete` | `{bot_id}` → `{affected_thread_ids: [string]}` |
| `v0.thread.create` | `{bot_id, title?}` → `{thread}`；已删除 Bot 返回 `-32002 conflict` |
| `v0.thread.get` | `{thread_id}` → `{thread, messages}`；`messages` 为已提交历史，tombstone Thread 不含待交付 inbox 消息，不因 tombstone 返回 not_found |
| `v0.thread.send` | `{thread_id, content, delivery?, wake?, dedup_key?}` → `{message, deduplicated}` |
| `v0.thread.terminate` | `{thread_id}` → `{affected_thread_ids: [string]}` |
| `v0.thread.delete` | `{thread_id}` → `{affected_thread_ids: [string]}` |
| `v0.thread.interrupt` | `{thread_id, resume?}` → `{interrupted: boolean}` |
| `v0.thread.background` | `{thread_id}` → `{backgrounded_job_ids: [string]}` |
| `v0.thread.inbox` | `{thread_id}` → `{items: [InboxItem]}`（按入队序的待交付项） |
| `v0.thread.inbox.cancel` | `{thread_id, inbox_id}` → `{}` |
| `v0.thread.inbox.steer` | `{thread_id, inbox_id}` → `{}` |
| `v0.thread.inbox.queue` | `{thread_id, inbox_id}` → `{}` |
| `v0.thread.subscribe` | `{thread_id, after_seq?}` → `{subscription_id, thread_id, cursor}` |
| `v0.thread.unsubscribe`（可选；Server 实现） | `{subscription_id}` → `{}` |
| `v0.scheduler.metrics` | `{}` → `SchedulerMetrics` 对象（字段见 [`scheduler.md`](scheduler.md) 的「可观测指标」） |
| 通知 `v0.thread.event`（Server→Client） | `{subscription_id, thread_id, seq, event}` |
| 通知 `v0.thread.replay_complete`（Server→Client，可加性） | `{subscription_id, thread_id, cursor}` |

- **响应提交时机**：所有会改变持久状态的 RPC 成功响应必须在对应 SQLite 写事务提交成功后才返回；事务失败返回错误并回滚且无部分事件。覆盖 `v0.thread.send`、`v0.thread.background`、`v0.thread.interrupt`、inbox 控制（cancel/steer/queue）、生命周期 terminate/delete/bot.delete 等；工具结果/通知（含 `wait` 成功/错误/超时与 Job 完成通知）同样先提交终态事件与结果消息再返回/投递。请求准入、`tool.call.started`、`job.started`、模型请求前检查点等先写意图记录保持；提交后的异步部分仅做模型/工具取消、等待退出、槽位释放与丢弃迟到结果。并发/同刻事件（Job 完成、wait 返回/超时、thread.background、interrupt、terminate/delete/tombstone）的最终状态由单写者事务提交顺序决定，后提交事务读取先提交状态/CAS 约束不覆盖终态/不重复消费；同刻 Job 终态与 wait 超时先查 Job 终态，已终态返回结果不误报 timeout/不丢结果；已取消/终止/已结束 wait 后的迟到结果/通知不再写/不再投递。
### 生命周期操作语义

- 三个生命周期方法参数只有目标 ID，结果统一为 `{affected_thread_ids}` 列表：包含根与全部本次被级联、且确实新写入 tombstone 的 Thread，顺序与 tombstone 事件顺序一致（确定顺序见 [`persistence.md`](persistence.md)）。RPC 返回表示级联 tombstone 已在单一 SQLite 事务提交，不等待在途 Step 完成。
- 幂等重复行为：重复调用返回成功与空列表且不追加事件（已 `terminated` 再 terminate、已 `deleted` 再 delete 或 terminate、已删除 Bot 再 delete）；已 `terminated` 的 Thread 再 delete 允许并升级为 `deleted`，返回根及本次升级的受影响列表；`deleted` 上 terminate 成功返回空列表且不降级。状态与级联规则见 [`threads.md`](threads.md)。
- 目标不存在返回 `-32001`（`bot_not_found`/`thread_not_found`, `retryable=false`）。`v0.bot.delete` 不向 thread 订阅推送 `bot.deleted`，客户端通过 `v0.bot.get` 的 `status="deleted"` 查询；`thread.delete` / `bot.delete` 级联时每个旗下 Thread 在自己的订阅流中收到 `thread.deleted`。
- tombstone payload 与事件顺序见 [`persistence.md`](persistence.md)；单 Thread 关闭按 `tool.call.started` seq/`call_id` 升序先写未终态工具 `tool.call.failed(cancelled)`、关联未终态 Job `job.completed(cancelled)`（不投递 synthetic 通知）及对应 `message.appended` `is_error=true` 取消工具结果消息（含 wait 与所有普通/前台可后台工具），再关闭剩余已后台未终态 Job，随后写开放 turn `model.failed(cancelled)`，最后写 `thread.terminated`/`thread.deleted`；tombstone 之后不得追加任何消息或事件（订阅重放以该 tombstone 为最后可重放事件）。M2 RPC 不提供 `reason` 参数（payload `reason` 为 `null`，字段保留加性扩展）。
- M2 **不新增 `wait` 相关 RPC/CLI**：`wait` 是模型可调用的内核/测试工具（Agos 扩展，见 [`tools.md`](tools.md)），通过 Mock/ModelDriver 工具定义暴露给模型；其工具调用走现有 `tool.call.started`/`tool.call.completed`/`tool.call.failed` 可重放事件（目标 `error`/`cancelled` 返回工具级错误结果 `tool.call.completed(status="error")`；wait 调用自身被中断/强制终止/重启清理写 `tool.call.failed(cancelled)` 并产生 `is_error=true` 工具结果消息（用户 interrupt 的此类取消终态在 RPC 返回前已同步落盘），底层 Job 迟到结果不再投递给已结束 wait），取得结果时抑制/取消合成完成通知（`inbox.cancelled(reason="wait_consumed")`、`job.wait_consumed`），不新增独立 wire 事件或 RPC。
- M2 **不提供公开 fork RPC/CLI**：Thread fork 仅内部/测试 API（`fake_subagent` 可选 fork/新上下文），`thread.forked` 为持久内部事件，不单独推送 wire 事件；fork 产生或提示的 synthetic 消息通过 `inbox.delivered` 可重放事件与 `thread.get` 历史/`thread.inbox` 可见（待交付 inbox 为空，提示 wake=false 已交付），源线程订阅不受 fork 影响。

### 中断、后台与 inbox 控制语义

- `v0.thread.interrupt`：默认 `resume=false`。**同步持久化，事务提交后返回**：Server 在返回 `{interrupted}` 前在同一 SQLite 写事务中按 [`persistence.md`](persistence.md) 的确定顺序关闭目标及活跃后代（Agos 扩展递归；按根先于后代前序、同层 `thread_id` 升序）的未终态工作，写入未终态工具 `tool.call.failed(cancelled)`、关联未终态 Job 与剩余已后台未终态 Job 的 `job.completed(cancelled)`（不投递 synthetic 通知）、对应 `is_error=true` 取消工具结果消息 `message.appended`（含 `wait` 自身；`wait` 目标任务 error/cancelled 仍是 `tool.call.completed(status="error")`）、开放 turn `model.failed(cancelled)`/必要 `step.checkpointed` 与每受影响 Thread 的 `execution.interrupted(reason="user")`；事务提交成功后才返回 `{interrupted:true}`，事务失败返回 `-32603` 且不得产生部分事件或返回 true。`interrupted=true` 表示目标或其后代存在活跃执行/待执行意图并已同步取消；空闲/无活跃执行或待执行意图（已被中断标记挂起的待交付输入不计入）、重复 interrupt（终态已落盘）或 tombstone Thread 返回 `{interrupted:false}` 且不写事件（幂等 no-op）。提交后内核异步通知在途模型调用取消（取消令牌/驱动取消）与工具/Job 工作取消，RPC 不等待模型/工具退出；模型槽位在工作线程/驱动实际返回后幂等释放，迟到结果/完成通知按终态检查丢弃且不再投递已结束 wait/turn；Thread 保持 `active`，不写 tombstone，保留全部待交付/已交付 inbox 与只读历史，不自动续跑；`resume=true` 仅在存在可提升交付的 `steer`/控制项时以新执行唤醒（`queue` 输入保持等待），否则等待后续 send/steer/resume 新触发。中断递归覆盖活跃后代（Agos 扩展，见 [`threads.md`](threads.md)）。
- `v0.thread.background`：把当前正阻塞该 Thread 的前台可后台工具（`fake_shell`/`fake_subagent`）转为后台观察，返回被转后台的 Job ID 列表（`job_id` 即起源 `call_id`，按 job 开始/阻塞顺序确定；无阻塞项返回空列表且无事件）。返回前必须在同一 SQLite 写事务原子提交 `job.backgrounded`、原工具调用成功 running 结果 `tool.call.completed(status="ok", result.status="running")` 与对应结果消息 `message.appended`、转后台系统 synthetic 提醒 `inbox.enqueued`（无部分状态）；事务提交成功后才返回 `backgrounded_job_ids`，失败返回错误且回滚。不取消工作、仅移除该前台调用的等待边引用（仅当该等待边无其他活跃等待引用时删除等待边、父线程退出 `WaitingChild` 并递归重算/还原子线程优先级，子线程继续运行；该内存清理在提交后由调度核心串行命令处理）、注册 synthetic 完成通知（`job.backgrounded.notification_id`，`notification_state=pending`）。阻塞中的前台工具调用以成功工具结果 `status="running"`（已转后台）完成。对 tombstone Thread 返回空列表；目标不存在返回 `-32001`。
- `v0.thread.inbox`：按 `(thread_id, enqueue seq)` 返回待交付 inbox 项（含 tombstone Thread 只读保留的待交付项）；待交付项顺序即入队顺序（`steer`/`queue` 的提升交付规则见 [`threads.md`](threads.md)）。不包含已交付历史消息。
- `v0.thread.inbox.cancel`：取消尚未交付的待交付项（删除待交付行、不写历史、不唤醒；不建立等待边）；重复/已交付/不存在项返回 `-32002`、`agos_code="inbox_conflict"`、`retryable=false`。tombstone Thread 返回 conflict。
- `v0.thread.inbox.steer`：把待交付项 `delivery` 从 `queue` 改为 `steer`（追加 `inbox.delivery.changed`）并触发 wake（等价输入到达安全边界可提升交付）；`v0.thread.inbox.queue` 把待交付项从 `steer` 改为 `queue`（追加 `inbox.delivery.changed`，不额外 wake）；对已交付/不存在/tombstone 项或目标 delivery 与当前相同的项返回 `inbox_conflict`（不做无事件假成功）。

### `v0.thread.send` 语义

- `content` 仅允许文本块数组，块不得携带 `provenance`；Server 分配 Message ID、时间戳、来源与 provenance。`delivery` 可选 `steer`（默认）/`queue`；`wake` 可选布尔默认 `true`，对应 opencode 最新实现 `resume` 语义—仅控制是否唤醒执行，不影响持久性（`wake=false` 只入队到持久 inbox 不唤醒）。`send` 只入队 `user` 类型项；synthetic 由内核内部/Job/恢复机制投递。
- 目标 Thread 为 `terminated`/`deleted`，或其 Bot 为 `deleted` 时，统一返回 `-32002`、`agos_code="conflict"`、`retryable=false`，不写消息/事件（先于去重与准入检查）。
- 调度准入：若本次发送会为当前没有调度 turn 的 Active Thread 新建排队条目，且全局排队 turn 数已达 `max_queued_turns`，返回 `-32004`、`agos_code="quota_exceeded"`、`retryable=true`，不写消息/事件（规则见 [`scheduler.md`](scheduler.md)）；`wake=false` 或只追加到已有 turn 的 inbox 消息不受该上限拒绝。
- 去重键按 `(thread_id, dedup_key)` 生效；未提供 `dedup_key` 时默认使用消息 ID。重复发送返回原始 Message，`deduplicated = true`，且不追加任何事件（`INV-PROTO-5`）。同 id/thread/type 但幂等字段冲突返回 conflict。

### `v0.thread.subscribe` 与 `v0.scheduler.metrics` 语义

- 订阅是每个 Thread 的输出/工具/生命周期/消息交付事件的过滤视图；通知按全局 `seq` 非递减，同一连接内推送顺序保证先后。成功结果返回 `subscription_id`、`thread_id` 与注册时全局 `seq` 快照 `cursor`。
- 原子切换：Server 必须在同一原子临界区（单一事件枢纽锁）捕获 `cursor = 当前全局 last_seq`、注册订阅，并选取该 Thread 中 `seq > after_seq` 且 `seq <= cursor` 的可重放历史事件；重放按全局 `seq` 升序推送。Server 先发送 subscribe 成功响应再推送通知；实时推送只发送 `seq > cursor`；重放与实时之间不得丢失或重复。未指定 `after_seq` 不重放历史。`after_seq` 重放包含所有可重放事件：`turn.started`、`turn.completed`、`turn.failed`、`tool.call.started`、`tool.call.completed`、`tool.call.failed`、`inbox.delivered`、`thread.terminated`、`thread.deleted`；瞬时块事件不参与历史重放。
- `thread.terminated`/`thread.deleted` 是该 Thread 的最后一条可重放事件，其后不得再有任何 turn/工具/inbox 交付事件；若 `terminated` 后升级 `deleted`，则以 `thread.deleted` 作为新的最后一条事件。tombstone Thread 允许只读订阅重放历史；`bot.deleted` 本身不推送到 thread 订阅。
- Server 通过 `v0.thread.replay_complete` 标记重放完成；每个成功订阅在完成重放（未指定 `after_seq` 时为空）后必须先发送该通知再推送实时事件，即使重放为空也必须发送；重放事件全部不晚于该通知。
- `v0.thread.unsubscribe` 以 `{subscription_id}` 取消当前连接订阅，成功结果 `{}`；未知 `subscription_id` 返回 `-32001`（`agos_code="subscription_not_found"`）。
- `v0.scheduler.metrics` 参数 `{}`，结果为调度核心内存计数的 `SchedulerMetrics` 快照对象（字段与语义见 [`scheduler.md`](scheduler.md)）；重启后计数清零，不持久化。

## 流式事件

`v0.thread.event` 通知的 `event` 对象以 `type` 区分事件类型。可重放事件携带真实全局 `seq`：

- `turn.started`：`seq` 取对应持久事件 `model.requested` 的全局 `seq`；内核必须先成功持久化 `model.requested` 再发出 `turn.started`。
- `turn.completed`：`seq` 取 `model.responded` 的全局 `seq`；配对规则见 [`persistence.md`](persistence.md)。
- `turn.failed`：`seq` 取持久态 `model.failed` 的全局 `seq`。
- `tool.call.started` / `tool.call.completed` / `tool.call.failed`：`seq` 分别取对应同名持久事件的全局 `seq`。
- `inbox.delivered`：`seq` 取持久事件 `inbox.delivered` 的全局 `seq`，携带 `item_type` 与交付后可见的 canonical Message（`message.item_type` 与 `item_type` 一致）。
- `thread.terminated` / `thread.deleted`：`seq` 取对应 tombstone 事件的全局 `seq`。
- 瞬时事件 `turn.block.started` 与 `turn.text.delta` 不持久化、不占新全局 `seq`，沿用本轮 `model.requested` 的高水位 `seq`（与本轮 `turn.started` 同 `seq`）；实时推送按全局 `seq` 非递减且同一连接推送顺序保证先后；不参与 `after_seq` 历史重放。

事件集合：

- `turn.started`：`{turn_id, trigger_message_id, reply_message_id}`，一次模型请求 turn 开始。
- `turn.block.started`：`{turn_id, reply_message_id, block_index, block_type}`，声明回复 Message 的某个内容块开始流式产出。`block_index` 是回复 Message `content` 数组的 0-based u32 下标（覆盖所有块类型），必须严格递增、不得跳号或复用；块必须先显式声明。`block_type` 取值与 ContentBlock JSON `type` 一致（当前 `text`，未来类型加性演进，Client 必须容忍未知类型并以 `turn.completed` 权威 Message 对账）。
- `turn.text.delta`：`{turn_id, reply_message_id, block_index, delta}`，文本增量瞬时事件；只可追加到已通过 `turn.block.started` 启动且尚未关闭的 `block_index`；Client 必须忽略/标记非法 delta 并以 `turn.completed` 权威 Message 对账；当前无 `turn.block.completed`，块关闭由下一个块开始、`turn.completed` 或 `turn.failed` 隐含。
- `turn.completed`：`{turn_id, reply_message_id, message, finish_reason, usage?}`；携带已持久化权威 Message，必须先提交再通知。`finish_reason` 是封闭 enum，wire snake_case 仅允许 `stop`、`length`、`tool_calls`、`content_filter`、`error`、`unknown`，其他字符串非法；`content_filter`/`error`/`unknown` 在模型仍返回有效响应时合法。`usage` 可选任意 JSON，内核与协议不解释。
- `turn.failed`：`{turn_id, error}`，仅用于终态不可重试失败（含强制终止/中断/重启清理 `cancelled`、恢复耗尽 `resume_exhausted`、重试耗尽 `retry_exhausted`）且没有有效完成响应的情况；`error` 为 `{agos_code, message, retryable}`，持久态终态错误 `retryable` 恒为 `false`；可重试模型失败不持久化、不产生 `turn.failed`。模型返回有效响应时即使 `finish_reason` 为 `content_filter`/`error`/`unknown` 也必须走 `turn.completed`。`turn.failed` 同时隐含关闭当前已打开块，此后不得再发 delta。模型调用等异步失败通过事件表达，不作为对应 RPC 请求同步错误返回。
- `tool.call.started`：`{type:"tool.call.started", call_id, turn_id, reply_message_id, provider_call_id, tool_name, input, idempotency_key, attempt}`，字段与持久 payload 一致（`provider_call_id` 可为 `null`；M2 `attempt` 恒为 1）。
- `tool.call.completed`：`{type:"tool.call.completed", call_id, status, result, error, duration_ms}`，`status` 为 `ok`/`error`，字段约束同 [`persistence.md`](persistence.md)；工具级失败是模型可见结果，不导致 Thread 崩溃；可后台前台阻塞调用在 `background=true` 或 `thread.background` 时以 `status="ok"` 返回 `status="running"`（已转后台）结果。`wait` 目标任务的 `error`/`cancelled` 即走此 `status="error"` 工具级错误结果（`is_error=true`），区别于 wait 调用自身中断/终止的 `tool.call.failed(cancelled)`。
- `tool.call.failed`：`{type:"tool.call.failed", call_id, error}`，执行异常/取消/重启清理（重启/中断/终止清理统一 `agos_code="cancelled"`，执行异常用对应非重试码，`retryable=false`），区别于工具返回错误结果；`wait` 工具调用被中断、强制终止或重启清理同样走此事件并生成 `is_error=true` 工具结果消息。
- `inbox.delivered`：`{type:"inbox.delivered", inbox_id, item_type, message}`，表示一条 user 或 synthetic inbox 项已交付为可见 canonical Message（包括后台 Job 完成/取消通知、子线程结果、重启续接与系统提醒）；`item_type` 为 `user`/`synthetic` 且与 `message.item_type` 一致，客户端可据此判定来源而不依赖 `source.kind`；`message.source`/`provenance`/`metadata` 保留非用户来源与确定性标记，客户端可按未知来源展示。后台通知不单独发明 Job 事件线类型，而是以该可重放消息形式呈现（Job 持久事件仅内部 ledger）。
- `thread.terminated`：`{type:"thread.terminated", operation:"terminate", caused_by, reason, cancelled_open_turns}`，字段同 [`persistence.md`](persistence.md) 的 tombstone payload。
- `thread.deleted`：`{type:"thread.deleted", operation:"delete", caused_by, reason, cancelled_open_turns}`。
- Client 必须容忍未知事件类型（加性演进），不得因未知事件断开或报错。

## 错误

### 帧错误与关闭策略

- 单行超过 1 MiB、包含 CR/CRLF、非法 UTF-8 属致命 framing 错误：Server 发送 JSON-RPC `-32700` Parse error（`id = null`）后关闭连接。
- 能按行读出但内容不是合法 JSON：返回 `-32700` Parse error，连接继续。
- 合法 JSON 但违反请求结构（batch 数组、缺 `jsonrpc`/`method`、`id` 类型非法）：返回 `-32600` Invalid Request，连接继续。

### 错误码

- 标准 JSON-RPC 2.0 错误码：`-32700` Parse error、`-32600` Invalid Request、`-32601` Method not found、`-32602` Invalid params（参数缺失/类型错误、非法 ID 格式、非法 priority、非法 delivery、client 块携带 provenance 或提交非文本/工具块等）、`-32603` Internal error（内部/IO 错误）。标准错误 `error.data` 可携带任意 JSON 或省略。
- 应用错误码：`-32001` not_found、`-32002` conflict、`-32003` forbidden、`-32004` unavailable/quota。应用错误的 `error.data` **必须**为包含 `agos_code`（机器可读字符串）与 `retryable`（布尔）的 JSON 对象；缺失或类型错误必须被拒绝，额外字段按加性规则忽略：
  - `-32001`：`agos_code` 取 `bot_not_found`、`thread_not_found` 或 `subscription_not_found`，`retryable=false`。
  - `-32002`：`agos_code="conflict"`（生命周期/状态冲突：向 terminated/deleted Thread 发送、在已删除 Bot 下创建/发送、tombstone 上 inbox 控制）、`agos_code="idempotency_conflict"`（工具幂等键冲突）、`agos_code="inbox_conflict"`（inbox 项已交付/不存在/类型冲突、tombstone 上 inbox 控制），`retryable=false`；冲突不得写消息或事件。
  - `-32003`：M2 暂无使用场景（权限模型在 M4 落地）。
  - `-32004`：`agos_code="quota_exceeded"`，`retryable=true`（`v0.thread.send` 排队 turn 准入拒绝）；后续里程碑可按加性规则引入其他 `-32004` 的 `agos_code`。
- `turn.failed` 事件内的 `error` 字段不属于 RPC 错误，其形状见「流式事件」；终态错误 `agos_code` 可为 `cancelled`/`resume_exhausted`/`retry_exhausted` 或 ModelError 分类码，`retryable` 恒为 `false`。

## MCP 适配

- 内核作为 MCP client 接入工具，见 [`tools.md`](tools.md)。
- 内核附带薄的 MCP server 适配器，将“向 Bot/Thread 发送消息”等能力暴露给 MCP 客户端；适配器是 Client 的一种，不是内核主协议。
- MCP 协议本身不进入内核核心对象模型。

## 约束

- **INV-PROTO-1**：所有外部交互必须通过该协议进入 Server；Client 不得直接读写内核存储或绕过调度/隔离。
- **INV-PROTO-2**：协议消息使用 Agos 内部语义（消息、内容块、来源），不得让供应商协议格式泄漏到协议层。
- **INV-PROTO-3**：v0 协议不提供绕过内核记忆隔离的接口（不暴露真实记忆路径、不暴露跨 Bot 读取）。
- **INV-PROTO-4**：每个 Thread 订阅的 `v0.thread.event` 事件通知必须按全局 `seq` 非递减且同一连接按推送顺序有序；`v0.thread.replay_complete` 是控制通知、不含 `seq`，不受该排序约束；可重放事件与瞬时事件的 `seq` 定义见「流式事件」正文；注册、`cursor` 快照与重放选取必须原子，subscribe 响应必须先于该订阅通知；`after_seq` 历史重放（仅可重放事件，按全局 `seq` 升序，且只重放 `seq > after_seq` 且 `seq <= cursor` 的事件）后必须先发送该订阅的 `v0.thread.replay_complete`（即使重放为空），之后才可推送实时事件（只推送 `seq > cursor`）；重放、重放完成通知与实时推送之间不得丢失或重复事件；瞬时块事件不参与历史重放；`thread.terminated`/`thread.deleted` 为该 Thread 最后一条可重放事件，其后不得再有 turn/工具/inbox 交付事件（`terminated` 升级 `deleted` 时以 `thread.deleted` 为最后）。
- **INV-PROTO-5**：同一 Thread 中重复 `(thread_id, dedup_key)` 的发送不得追加事件或产生新消息。
- **INV-PROTO-6**：M1 turn 流式块必须由 `turn.block.started` 显式声明；`block_index` 为 0-based u32 且严格递增、无跳号、无复用；块关闭由下一个块开始、`turn.completed` 或 `turn.failed` 隐含；`turn.text.delta` 只可引用已启动且未关闭的块，Server 不得发出非法 delta；`turn.completed` 或 `turn.failed` 之后不得再发出块或 delta 事件；Client 必须能忽略/标记非法 delta 并以 `turn.completed` 的 Message 对账。
- **INV-PROTO-7**：`turn.completed.finish_reason` 的 wire 值必须属于封闭枚举 `stop`/`length`/`tool_calls`/`content_filter`/`error`/`unknown`，其他字符串必须被反序列化拒绝；`usage` 为可选任意 JSON 值，内核与协议不解释。

## 待定问题

- **Q-PROTO-2**：鉴权、多用户与远程 TCP 传输何时引入。
- **Q-PROTO-3**：MCP 适配器暴露哪些 operation 与资源；是否需要资源订阅。
- **Q-PROTO-4**：M2 之外后续里程碑的事件名称与载荷（例如记忆检索/上下文注入提示、工具调用参数流式增量、Job 进度/状态事件等）；M2 工具、生命周期与 inbox.delivered 事件已在本规范冻结。
- **Q-PROTO-5**（已解决，保留编号供历史 ADR 引用）：生命周期方法名、参数/结果 schema 与落地里程碑已冻结为本文「方法」中的 `v0.bot.delete`、`v0.thread.terminate`、`v0.thread.delete`（M2 落地）。
