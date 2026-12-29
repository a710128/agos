# 客户端-服务端协议

状态：accepted（2026-12-29）

## 范围

负责：客户端-服务端传输、v0 协议 schema（方法、线格式、事件、错误、版本化）、Thread 原始订阅流（`thread_seq`、重放/订阅/序号契约）、生命周期/中断/后台/inbox 控制与调度指标的协议表面、对外 MCP 适配器的定位。

不负责：内核职责划分（见 `kernel.md`）、内部对象/inbox/synthetic 语义（见 `threads.md`）、调度指标字段与算法（见 `scheduler.md`）、事件类型/payload 归属与持久化模型（见 `persistence.md`）、工具语义（见 `tools.md`）、CLI 参数解析（见 `kernel.md`）。

## 角色与传输

- Server 是长期运行的内核进程；Client 不直接访问内核存储。
- v0 传输采用 **JSON-RPC 2.0**，消息以换行分隔 JSON（NDJSON：UTF-8，单条消息以 LF 结尾，禁止 CR/CRLF）承载在 Unix domain socket 上；单连接复用请求、响应与 Server 推送通知；后续可增加其他传输但语义同一套协议。
- 禁止 JSON-RPC batch 数组；单条 NDJSON 行（含换行符前内容）上限 **1 MiB**。
- 领域 ID 为不透明字符串，带前缀 UUIDv7：`bot_`、`thr_`、`msg_`、`turn_`、`sub_`、`call_`；Client 必须视为不透明。Job 身份复用 `call_id`；订阅 ID 使用 `subscription_` 前缀，不得使用 `sub_`。
- JSON-RPC 请求 ID 由 Client 提供（字符串/数字/`null`），Server 原样回传；其他类型非法。Client 通知（无 `id`）忽略不回复；连接断开自动清理该连接全部订阅；同一连接允许多个 Thread 订阅并多路复用。
- **状态变更响应时机**：协议不承诺响应在 SQLite 落盘后返回。Server 在 Thread lane 内完成状态转换并发布事件后立即返回成功/失败结果；事件可能先于落盘被订阅者看到，意外重启可能丢失尚未落盘的尾部状态/事件（接受取舍，见 [`persistence.md`](persistence.md)）。不存在因 storage 失败而回滚/重载或返回内部错误的事务失败路径。

## 线格式

所有 wire 时间戳使用 `created_at`，类型为 **u64 Unix 毫秒（UTC）**。

- **Bot**：`{id, name?, status, created_at}`；`name` 可选字符串；**`status` 必填**，`active`/`deleted`。`priority` 为内部字段，M2 线格式不暴露。
- **Thread**：`{id, bot_id, title?, status, created_at}`；`title` 可选；**`status` 必填**，`active`/`terminated`/`deleted`（见 [ADR-0019](../decisions/ADR-0019-infallible-idempotent-termination-and-convergence.md) 与 [`threads.md`](threads.md)）。`parent_thread_id` 与 `base_priority` 为内部字段，M2 不通过公开 RPC 暴露。
- **Message**：`{id, thread_id, item_type, source, content, wake, dedup_key, created_at, metadata?}`；`item_type` 为 inbox 交付产生时 `user`/`synthetic`（与 `inbox.delivered` 的 `item_type` 及 inbox 项 `type` 一致），模型回复/工具结果等非 inbox 消息为 `null`；`metadata` 可选任意 JSON。
- **InboxItem**：`{id, thread_id, type, delivery, wake, source, content, dedup_key, created_at, metadata?}`；`type` 本版 `user`/`synthetic`（未来控制项加性扩展，客户端容忍未知类型不误当 user），`delivery` 为 `steer`/`queue`。
- **ContentBlock**：带类型标签的 JSON 对象。`type="text"`：`{"type":"text","text":"...","provenance":{...}}`；服务端权威 Message 可按加性规则输出 `tool_call`（`{type, call_id, name, input, provenance}`）与 `tool_result`（`{type, call_id, content, is_error, provenance}`）；Client 通过 `v0.thread.send` 提交的 content 仅允许不带 `provenance` 的 `text` 块，禁止工具块或其他类型（`-32602`）；Client 必须容忍未知未来块类型并以权威 Message 对账。
- **`source` / `provenance`**：带 `kind` discriminator 的 tagged JSON。`source.kind` 取值 `user`、`client`（`client_id`）、`model`、`tool`（`name`）、`subthread`（`thread_id`）、`system`、`memory`、`timer`（`timer_id`）、`webhook`（`webhook_id`）；`provenance` 额外支持 `system`，`model` provenance 携带 `driver` 与 `model`。Client 提交的顶层 `source`/`provenance` 被忽略，Server 按调用身份盖章。

## 版本化

- 版本化采用**加性演进**：接收方忽略未知字段与未知事件；新增可选字段或事件非破坏性。这是向前可扩展，不是旧版兼容。
- 必填字段不做可选兼容：M2 起 Bot/Thread DTO 始终携带必填 `status`；服务端不接受缺少当前必填字段的旧请求，客户端不依赖服务端省略新必填字段。
- 破坏性变更必须引入新的方法或事件版本（例如替代版本方法），不得原地改变既有版本语义。下文未列出的可选方法可在 v0 内按同样规则补充。

## 方法

| 方法 | 参数 → 结果 |
|---|---|
| `v0.bot.create` | `{name?, priority?}` → `{bot}`；`priority` 为 0–255 整数、默认 128，越界 `-32602` |
| `v0.bot.get` | `{bot_id}` → `{bot}`；tombstone 仍返回实体与 `status` |
| `v0.bot.delete` | `{bot_id}` → `{affected_thread_ids: [string]}`；无错误返回、幂等、总能收敛（目标不存在/已删除返回空列表） |
| `v0.thread.create` | `{bot_id, title?}` → `{thread}`；已删除 Bot 返回 `-32002 conflict` |
| `v0.thread.get` | `{thread_id}` → `{thread, messages}`；`messages` 为 Thread 当前权威已提交历史（不含待交付 inbox），tombstone 仍返回实体与只读历史 |
| `v0.thread.send` | `{thread_id, content, delivery?, wake?, dedup_key?}` → `{message, deduplicated}` |
| `v0.thread.terminate` | `{thread_id}` → `{affected_thread_ids: [string]}`；无错误返回、幂等、总能收敛 |
| `v0.thread.delete` | `{thread_id}` → `{affected_thread_ids: [string]}`；无错误返回、幂等、总能收敛 |
| `v0.thread.interrupt` | `{thread_id, resume?}` → `{interrupted: boolean}`；幂等 no-op 返回 false、无操作错误 |
| `v0.thread.background` | `{thread_id}` → `{backgrounded_job_ids: [string]}` |
| `v0.thread.inbox` | `{thread_id}` → `{items: [InboxItem]}`（按入队序的待交付项，tombstone 只读保留） |
| `v0.thread.inbox.cancel` | `{thread_id, inbox_id}` → `{}` |
| `v0.thread.inbox.steer` | `{thread_id, inbox_id}` → `{}` |
| `v0.thread.inbox.queue` | `{thread_id, inbox_id}` → `{}` |
| `v0.thread.subscribe` | `{thread_id, after_seq?}` → `{subscription_id, thread_id, cursor}`；`after_seq`/`cursor` 为 Thread 本地 `thread_seq` |
| `v0.thread.unsubscribe`（可选；Server 实现） | `{subscription_id}` → `{}` |
| `v0.scheduler.metrics` | `{}` → `SchedulerMetrics` 对象（字段见 [`scheduler.md`](scheduler.md) 的「可观测指标」） |
| 通知 `v0.thread.event`（Server→Client） | `{subscription_id, thread_id, thread_seq, event}` |
| 通知 `v0.thread.replay_complete`（Server→Client，可加性） | `{subscription_id, thread_id, cursor}` |

- **生命周期操作语义**：三个生命周期方法参数只有目标 ID，结果统一 `{affected_thread_ids}` 列表（本次内存中实际新转为终态的根与级联 Thread，顺序与 tombstone 事件顺序一致）。合法参数下**不返回错误**：目标不存在/已终态/重复调用返回成功与空列表且不追加事件；已 `terminated` 再 delete 允许并升级为 `deleted`（返回根及本次升级列表）；`deleted` 上 terminate 成功返回空列表且不降级。级联规则/确定性顺序/重启收敛见 [`threads.md`](threads.md) 与 [`persistence.md`](persistence.md)；响应在 Thread 状态转换与事件发布后返回，不等待 storage 落盘，不等待在途 Step。
- `v0.bot.delete` 不向 thread 订阅推送 `bot.deleted`（客户端经 `v0.bot.get` 查询）；`thread.delete`/`bot.delete` 级联时每个旗下 Thread 在自己的订阅流中收到 `thread.deleted`。
- tombstone 后该 Thread 不再有新 turn/工具/inbox 事件；订阅重放以最终 `thread.terminated`/`thread.deleted` 为最后可重放事件（`terminated` 升级 `deleted` 时以 `thread.deleted` 为最后）。M2 RPC 不提供 `reason` 参数（payload `reason` 为 `null`）。
- M2 **不新增 `wait` 相关 RPC/CLI**：`wait` 是测试/模型工具（Agos 扩展，见 [`tools.md`](tools.md)），通过工具定义暴露给模型，走普通 `tool.call.*` 事件（seq 为对应事件 `thread_seq`），不新增独立 wire 事件/RPC。
- M2 **不提供公开 fork RPC/CLI**：fork 仅内部/测试 API 或工具 hook；`thread.forked` 为持久域事件，不单独推送 wire 事件；fork 产生的 synthetic 消息通过 `inbox.delivered` 与 `thread.get` 可见，源线程订阅不受影响。

### 中断、后台与 inbox 控制语义

- `v0.thread.interrupt`：默认 `resume=false`。Thread lane 按 [`threads.md`](threads.md) 的关闭事件顺序更新内存状态并发布取消终态（未终态工具 `tool.call.failed(cancelled)`、关联/剩余未终态 Job `job.completed(cancelled)`（不投递 synthetic 通知）、`is_error=true` 取消结果消息 `message.appended`、开放 turn `model.failed(cancelled)`/必要 `step.checkpointed`）与每受影响 Thread 的 `execution.interrupted(reason="user")`，随后立即返回 `{interrupted:true}`；**不等待 storage 确认、无事务失败错误路径**。`interrupted=true` 表示存在活跃执行/待执行意图并已取消；空闲/无活跃意图/重复/tombstone 返回 `{interrupted:false}` 且无事件（幂等 no-op）。随后异步通知在途模型/工具取消，RPC 不等待退出；槽位在工作线程/驱动实际返回后幂等释放，迟到结果/完成通知丢弃且不再投递已结束等待/turn；Thread 保持 `active`、不写 tombstone、保留全部待交付/已交付 inbox 与只读历史、不自动续跑；`resume=true` 仅在存在可提升 `steer`/控制输入时新唤醒（`queue` 保持等待）。递归活跃后代规则见 [`threads.md`](threads.md)。
- `v0.thread.background`：把当前阻塞该 Thread 的前台可后台工具转为后台观察，返回被转后台 Job ID 列表（`job_id` 即起源 `call_id`，按 Job 开始/阻塞顺序；无阻塞返回空列表且无事件，tombstone 返回空列表）。Thread lane 原子更新状态并发布 `job.backgrounded`、原工具 `tool.call.completed(status="ok", result.status="running")` 与结果消息、转后台系统 synthetic 提醒 `inbox.enqueued` 后立即返回 `backgrounded_job_ids`，不等待 storage、不回滚；等待边引用移除/优先级还原由调度核心串行命令处理（规则见 [`threads.md`](threads.md)）；不取消工作，注册 synthetic 完成通知（`notification_id`，`notification_state=pending`）。
- `v0.thread.inbox`：按 `(thread_id, enqueue seq)` 返回待交付 inbox 项（含 tombstone 只读保留项）；待交付项顺序即入队顺序；不包含已交付历史消息。
- `v0.thread.inbox.cancel`：取消尚未交付的待交付项（不写历史、不唤醒、不建等待边）；重复/已交付/不存在项返回 `-32002`、`agos_code="inbox_conflict"`、`retryable=false`；tombstone 返回 conflict。
- `v0.thread.inbox.steer`：把待交付项 `delivery` 从 `queue` 改为 `steer`（追加 `inbox.delivery.changed`）并触发 wake；`v0.thread.inbox.queue` 把待交付项 `steer` 改为 `queue`（追加 `inbox.delivery.changed`，不额外 wake）；对已交付/不存在/tombstone 项或目标 delivery 与当前相同的项返回 `inbox_conflict`（不做无事件假成功）。

### `v0.thread.send` 语义

- `content` 仅允许文本块数组且块不得携带 `provenance`；Server 分配 Message ID、时间戳、来源与 provenance。`delivery` 可选 `steer`（默认）/`queue`；`wake` 可选布尔默认 `true`（仅控制是否唤醒，不影响持久性；`wake=false` 只入队不唤醒）。`send` 只入队 `user` 类型项；synthetic 由内部/Job/恢复机制投递。
- 目标 Thread 为 `terminated`/`deleted` 或其 Bot 为 `deleted` 时统一返回 `-32002`、`agos_code="conflict"`、`retryable=false`，不写消息/事件（先于去重与准入检查）。
- 调度准入：若本次发送会为当前没有调度 turn 的 Active Thread 新建排队条目且全局排队 turn 数已达 `max_queued_turns`，返回 `-32004`、`agos_code="quota_exceeded"`、`retryable=true`，不写消息/事件（规则见 [`scheduler.md`](scheduler.md)）；`wake=false` 或只追加到已有 turn 的消息不受该上限拒绝。
- 去重键按 `(thread_id, dedup_key)` 生效；未提供时默认消息 ID。重复发送返回原始 Message，`deduplicated=true`，不追加事件（`INV-PROTO-5`）。同 id/thread/type 但幂等字段冲突返回 conflict。

### `v0.thread.subscribe` 与 `v0.scheduler.metrics` 语义

- **原始 Thread 事件流（选项 B）**：client 订阅直接挂接 Thread 的原始事件流（经 kernel/protocol 订阅适配器实现 domain 订阅契约，不做业务字段映射）；事件按 Thread 本地 `thread_seq`（每事件一个，Thread 内发布顺序连续分配）排序，**可能在持久化之前被看到**，不承诺“客户端只看到已落盘事件”，不等待 storage 确认/内部全局 seq。
- 注册返回 `{subscription_id, thread_id, cursor}`，`cursor` 为注册时捕获的 Thread 当前 `thread_seq` 高水位。Server 必须在同一原子临界区捕获 `cursor` 并挂接 Thread 实时订阅（实时事件在重放完成前先缓冲，不丢失、不先发），注册返回成功响应后才开始推送该订阅通知。
- **重放**：指定 `after_seq` 时，Server 从 storage 实际已持久的事件中读取该 Thread `thread_seq > after_seq` 的持久事件（按 `thread_seq` 升序）尽力重放至不晚于 `cursor`，随后发送该订阅的 `v0.thread.replay_complete`（即使重放为空也必须发送），之后才推送已挂接实时订阅中 `thread_seq > cursor` 的事件（含 buffer 与后续新事件，保持原始发布顺序）。未指定 `after_seq` 时重放为空但仍发送 `replay_complete`。重放只包含可持久事件，不包含 ephemeral（`turn.block.started`/`turn.text.delta`）；因采用异步最佳努力持久化，已发布但未落盘的事件可能在重放中缺失（形成 `thread_seq` 缺口），重放与实时切换不得重复或乱序；客户端必须容忍缺口并通过 `v0.thread.get`/`thread.inbox` 等权威查询对账。重放事件不晚于 `replay_complete`，实时事件严格晚于 `cursor`。
- **跨重启保守规则（`Q-PROTO-6`）**：`after_seq`/`cursor` 只在当前 Thread 事件流身份/进程时间线内保证有效；**跨重启不保证旧 `after_seq`/`cursor` 有效**（崩溃前已发布未落盘的高序号可能被重启后的新事件复用，旧游标可能跳过新事件或把同序号当不同事件），客户端不得依赖跨重启游标；重启/重连后必须以权威查询（`v0.thread.get`/`v0.thread.inbox` 等）对账并重新订阅（不得以旧 `after_seq` 假设无缺口）。最终流身份方案见待定问题 `Q-PROTO-6`。
- `v0.thread.unsubscribe` 以 `{subscription_id}` 取消当前连接订阅，成功 `{}`；未知 `subscription_id` 返回 `-32001`、`agos_code="subscription_not_found"`。
- 慢客户端/队列满时 Server 可断开该连接/订阅并记录诊断，不阻塞 Thread 或其他订阅者；客户端重连后在同一进程时间线内可以 `after_seq` 触发尽力重放（可能不完整）；跨重启重连按上方保守规则先权威查询对账再重新订阅。
- `v0.scheduler.metrics` 参数 `{}`，结果为调度核心内存计数的 `SchedulerMetrics` 快照对象（字段与语义见 [`scheduler.md`](scheduler.md)）；重启后计数清零，不持久化。

## 流式事件

`v0.thread.event` 通知外层带 `{subscription_id, thread_id, thread_seq, event}`；`thread_seq` 是 Thread 本地单调递增流序号（每个事件分配一个，Thread 在发布批次时按线程内发布顺序连续分配；durable 与 ephemeral 事件均占用；事件对象以 `type` 区分类型，不在事件内重复 `seq`）。`thread_seq` 是原始流的定序/重放游标，但**跨重启的流身份/游标有效性不作保证**（见上方保守规则与 `Q-PROTO-6`）；storage 内部全局 `seq` 不暴露给协议。

- `turn.started`：`{turn_id, trigger_message_id, reply_message_id}`，一次模型请求 turn 开始。
- `turn.block.started`：`{turn_id, reply_message_id, block_index, block_type}`，声明回复 Message 某内容块开始流式产出；`block_index` 为回复 Message `content` 的 0-based u32 下标（覆盖所有块类型），严格递增不跳号不复用；块先显式声明；`block_type` 与 ContentBlock JSON `type` 一致（当前 `text`，未来加性；Client 容忍未知类型并以 `turn.completed` 对账）。
- `turn.text.delta`：`{turn_id, reply_message_id, block_index, delta}`，文本增量；只可追加到已通过 `turn.block.started` 启动且未关闭的 `block_index`；Client 忽略/标记非法 delta 并以 `turn.completed` 权威 Message 对账；当前无 `turn.block.completed`，块关闭由下一个块开始、`turn.completed` 或 `turn.failed` 隐含。
- `turn.completed`：`{turn_id, reply_message_id, message, finish_reason, usage?}`；携带 Thread 权威 Message（来自 Thread 已确定状态，可能尚未落盘）；`finish_reason` 为封闭 enum，wire snake_case 仅允许 `stop`/`length`/`tool_calls`/`content_filter`/`error`/`unknown`，其他字符串非法；`content_filter`/`error`/`unknown` 在模型仍返回有效响应时合法；`usage` 可选任意 JSON，内核/协议不解释。
- `turn.failed`：`{turn_id, error}`，仅用于终态不可重试失败（含强制终止/中断/重启清理 `cancelled`、恢复耗尽 `resume_exhausted`、重试耗尽 `retry_exhausted`）且没有有效完成响应的情况；`error` 为 `{agos_code, message, retryable}`，持久态终态错误 `retryable` 恒为 `false`；可重试模型失败不持久化不产生 `turn.failed`。模型返回有效响应时即使 `finish_reason` 为 `content_filter`/`error`/`unknown` 也走 `turn.completed`。`turn.failed` 隐含关闭当前已打开块，此后不得再发 delta。模型调用等异步失败通过事件表达，不作为对应 RPC 请求同步错误返回。
- `tool.call.started`：`{type:"tool.call.started", call_id, turn_id, reply_message_id, provider_call_id, tool_name, input, idempotency_key, attempt}`，字段与持久 payload 一致（`provider_call_id` 可为 `null`；M2 `attempt` 恒为 1；不含 waitability）。
- `tool.call.completed`：`{type:"tool.call.completed", call_id, status, result, error, duration_ms}`，`status` 为 `ok`/`error`，字段约束同 [`persistence.md`](persistence.md)；工具级失败是模型可见结果，不导致 Thread 崩溃；可后台前台阻塞调用在 `background=true` 或 `thread.background` 时以 `status="ok"` 返回 `status="running"`（已转后台）结果。等待工具的 `error`/`cancelled` 走此 `status="error"` 工具级错误结果，区别于其自身中断/终止的 `tool.call.failed(cancelled)`。
- `tool.call.failed`：`{type:"tool.call.failed", call_id, error}`，执行异常/取消/重启清理（重启/中断/终止清理统一 `agos_code="cancelled"`，执行异常用对应非重试码，`retryable=false`），区别于工具返回错误结果；被中断/终止/重启清理的等待工具调用同样走此事件并生成 `is_error=true` 工具结果消息。
- `inbox.delivered`：`{type:"inbox.delivered", inbox_id, item_type, message}`，一条 user/synthetic inbox 项已交付为可见 canonical Message（含后台 Job 完成/取消通知、子线程结果、重启续接与系统提醒）；`item_type` 与 `message.item_type` 一致；消息保留非用户 `source`/`provenance`/`metadata` 与标记；后台通知不单独发明 Job 事件线类型（Job 持久事件仅内部 ledger）。
- `thread.terminated`：`{type:"thread.terminated", operation:"terminate", caused_by, reason, cancelled_open_turns}`，字段同 [`persistence.md`](persistence.md) tombstone payload。
- `thread.deleted`：`{type:"thread.deleted", operation:"delete", caused_by, reason, cancelled_open_turns}`。
- ephemeral 事件 `turn.block.started` / `turn.text.delta` 不持久化、不参与 `after_seq` 重放，但仍分配 `thread_seq` 并经原始流实时推送；因此重放/实时序列允许跳过 ephemeral 序号；Client 必须容忍 `thread_seq` 缺口（含未落盘持久事件）、重复/乱序以外的缺失，以及意外重启后已见但未落盘事件消失（接受取舍），并以 `thread.get`/`thread.inbox` 同步权威状态。Client 必须容忍未知事件类型（加性演进），不得因未知事件断开或报错。

## 错误

### 帧错误与关闭策略

- 单行超过 1 MiB、包含 CR/CRLF、非法 UTF-8 属致命 framing 错误：Server 发送 JSON-RPC `-32700` Parse error（`id=null`）后关闭连接。
- 能按行读出但内容不是合法 JSON：返回 `-32700` Parse error，连接继续。
- 合法 JSON 但违反请求结构（batch 数组、缺 `jsonrpc`/`method`、`id` 类型非法）：返回 `-32600` Invalid Request，连接继续。

### 错误码

- 标准 JSON-RPC 2.0：`-32700` Parse error、`-32600` Invalid Request、`-32601` Method not found、`-32602` Invalid params（参数缺失/类型错误、非法 ID 格式、非法 priority、非法 delivery、client 块携带 provenance 或提交非文本块等）、`-32603` Internal error（内部/IO 错误）。`error.data` 可携带任意 JSON 或省略。
- 应用错误码：`-32001` not_found、`-32002` conflict、`-32003` forbidden、`-32004` unavailable/quota。应用错误的 `error.data` **必须**为包含 `agos_code`（机器可读字符串）与 `retryable`（布尔）的 JSON 对象；缺失/类型错误必须被拒绝，额外字段按加性规则忽略：
  - `-32001`：`agos_code` 取 `bot_not_found`、`thread_not_found` 或 `subscription_not_found`，`retryable=false`。生命周期终止/删除操作不使用该错误（不存在按幂等空列表成功）。
  - `-32002`：`agos_code="conflict"`（生命周期/状态冲突：向 terminated/deleted Thread 发送、在已删除 Bot 下创建/发送、tombstone 上 inbox 控制）、`idempotency_conflict`（工具幂等键冲突）、`inbox_conflict`（inbox 已交付/不存在/类型冲突、tombstone 上 inbox 控制），`retryable=false`；冲突不得写消息或事件。
  - `-32003`：M2 暂无使用场景（权限模型 M4 落地）。
  - `-32004`：`agos_code="quota_exceeded"`，`retryable=true`（`v0.thread.send` 排队 turn 准入拒绝）；后续里程碑可按加性规则引入其他 `-32004` 的 `agos_code`。
- `turn.failed` 内 `error` 不属于 RPC 错误，其形状见「流式事件」；终态错误 `agos_code` 可为 `cancelled`/`resume_exhausted`/`retry_exhausted` 或 ModelError 分类码，`retryable` 恒为 `false`。

## MCP 适配

- 内核作为 MCP client 接入工具（见 [`tools.md`](tools.md)）。
- 内核附带薄的 MCP server 适配器，将“向 Bot/Thread 发送消息”等能力暴露给 MCP 客户端；适配器是 Client 的一种，不是内核主协议。
- MCP 协议本身不进入内核核心对象模型。

## 测试计划（后续 WP 实现时引用）

- **原始订阅契约（引用 `INV-PROTO-4`、`Q-PROTO-6`）**：subscribe 成功响应先于该订阅通知；`cursor` 与实时订阅挂接原子（注册窗口内发布的事件在重放完成后按序送达、不丢失）；`after_seq` 重放只含已持久事件且按 `thread_seq` 升序、`after_seq < thread_seq <= cursor`；未指定/空重放仍发送 `replay_complete`；`replay_complete` 后仅推送 `thread_seq > cursor` 的实时事件，重放与实时不重复/不乱序；ephemeral 不参与重放但占用 `thread_seq` 并实时推送；注入未落盘事件/尾部丢失后重放出现 `thread_seq` 缺口，客户端容忍缺口并通过 `thread.get`/`thread.inbox` 对账；意外重启后已见未落盘事件消失、旧 `after_seq`/cursor 不保证有效/可能复用序号对应不同事件（引用 `Q-PROTO-6`，不伪造实现），客户端以权威查询对账并重新订阅；tombstone 为最后可重放事件；未知事件类型容忍；慢客户端/队列满断开不阻塞 Thread/其他订阅者，同进程重连 `after_seq` 尽力重放；客户端保持推送顺序与 `thread_seq` 单调（允许缺口、不跨重启保证身份）。
- **方法与事件语义（引用 `INV-PROTO-5/6/7`、`INV-SCHED-*`、`INV-PERSIST-*`、`INV-THREAD-9`）**：`send` 去重/conflict/quota 准入不写事件；生命周期 terminate/delete/bot.delete 合法参数无错误返回（不存在/已终态/重复空列表，升级/不降级，确定性顺序）、响应不等 storage、订阅收到最终 tombstone；`background` 无阻塞空列表/转换事件/不写取消终态；`interrupt` 空闲/重复/tombstone 返回 false 无事件、活跃执行即时返回并后续收到取消终态与 `execution.interrupted`（响应/事件先于落盘可见可接受）；inbox 控制冲突不写事件；`turn.completed`/`turn.failed`/tool 事件字段与 domain 事件一致；订阅通知不携带 storage 内部全局 seq；`scheduler.metrics` 字段与内存快照一致且重启清零；Client 容忍未知事件/块类型并以权威 Message 对账。

## 约束

- **INV-PROTO-1**：所有外部交互必须通过该协议进入 Server；Client 不得直接读写内核存储或绕过调度/隔离。
- **INV-PROTO-2**：协议消息使用 Agos 内部语义（消息、内容块、来源），不得让供应商协议格式泄漏到协议层。
- **INV-PROTO-3**：v0 协议不提供绕过内核记忆隔离的接口（不暴露真实记忆路径、不暴露跨 Bot 读取）。
- **INV-PROTO-4**：每个 Thread 订阅的 `v0.thread.event` 按 Thread 本地 `thread_seq` 单调有序（同一订阅/连接内按推送顺序）；`v0.thread.replay_complete` 是控制通知不含 `seq`，不受排序约束。注册必须在同一原子临界区捕获 `cursor` 快照并挂接 Thread 实时订阅（重放完成前实时事件缓冲，不丢失不先发），subscribe 成功响应先于该订阅通知；`after_seq` 重放仅包含 storage 实际已持久、`thread_seq > after_seq` 且 `thread_seq <= cursor` 的持久事件（按 `thread_seq` 升序，尽力而为、允许因未落盘/ephemeral 形成缺口），其后必发 `replay_complete`（即使为空），之后才推送挂接的 `thread_seq > cursor` 的实时事件；重放与实时之间不得重复或乱序，不得丢失已经送达的实时顺序事件（尾部未持久化事件可因重启永久消失）；瞬时块事件不参与历史重放但占用 `thread_seq` 并实时推送；`thread.terminated`/`thread.deleted` 为该 Thread 最后一条可重放事件，其后不得再有 turn/工具/inbox 交付事件（`terminated` 升级 `deleted` 时以 `thread.deleted` 为最后）；客户端必须容忍 `thread_seq` 缺口与已见未落盘事件消失并对账，**协议不承诺客户端只看到已提交/已落盘事件**；**跨重启不保证旧 `after_seq`/`cursor` 有效，也不保证 `thread_seq` 跨重启不复用**：重启/重连后客户端不得依赖旧游标，必须以 `thread.get`/`thread.inbox` 等权威查询对账并重新订阅（最终流身份方案见 `Q-PROTO-6`，当前保守规则不得被实现假定为跨重启有效）。
- **INV-PROTO-5**：同一 Thread 中重复 `(thread_id, dedup_key)` 的发送不得追加事件或产生新消息。
- **INV-PROTO-6**：流式块必须由 `turn.block.started` 显式声明；`block_index` 为 0-based u32 且严格递增、无跳号、无复用；块关闭由下一个块开始、`turn.completed` 或 `turn.failed` 隐含；`turn.text.delta` 只可引用已启动且未关闭的块，Server 不得发出非法 delta；`turn.completed` 或 `turn.failed` 之后不得再发出块或 delta 事件；Client 必须能忽略/标记非法 delta 并以 `turn.completed` 的 Message 对账。
- **INV-PROTO-7**：`turn.completed.finish_reason` 的 wire 值必须属于封闭枚举 `stop`/`length`/`tool_calls`/`content_filter`/`error`/`unknown`，其他字符串必须被反序列化拒绝；`usage` 为可选任意 JSON 值，内核与协议不解释。

## 待定问题

- **Q-PROTO-2**：鉴权、多用户与远程 TCP 传输何时引入。
- **Q-PROTO-3**：MCP 适配器暴露哪些 operation 与资源；是否需要资源订阅。
- **Q-PROTO-4**：M2 之外后续里程碑的事件名称与载荷（例如记忆检索/上下文注入提示、工具调用参数流式增量、Job 进度/状态事件等）；M2 工具、生命周期与 inbox.delivered 事件已在本规范冻结。
- **Q-PROTO-5**（已解决，保留编号供历史 ADR 引用）：生命周期方法名、参数/结果 schema 与落地里程碑已冻结为本文「方法」中的 `v0.bot.delete`、`v0.thread.terminate`、`v0.thread.delete`（M2 落地）。
- **Q-PROTO-6**：跨重启 Thread 流身份与客户端 `cursor`/`after_seq` 语义。背景：`thread_seq` 按 Thread 本地分配；崩溃前已发布未落盘（客户端已见）的高序号可能在重启后被复用为新事件，旧 `after_seq` 重连可能跳过新事件或把同序号当不同事件。选项：(A) 引入 Thread 流 epoch/timeline 标识（`subscribe` 结果、事件与重放携带 epoch，跨 epoch 旧 cursor 明确无效并要求权威对账/重新订阅）；(B) 强制跨重启 `thread_seq` 全局不复用（持久化水位/预留序列，成本高且仍需处理尾部丢失语义）；(C) 仅声明跨重启旧 cursor 无效、客户端以权威查询重置（最小保守规则）。推荐 A 作为最终协议方案（显式失效边界、可检测旧游标）；在 A 落地前执行 C 的保守规则：跨重启不保证旧 `after_seq`/`cursor` 有效，客户端不得依赖，重连/重启后先以权威查询对账并重新订阅；本规范当前不声称已实现 epoch，S2/WP4 不得预先硬编码或伪造测试。
