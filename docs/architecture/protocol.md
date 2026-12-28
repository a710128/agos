# 客户端-服务端协议

状态：accepted（2026-12-28）

## 范围

负责：客户端-服务端传输、v0 协议 schema（方法、线格式、事件、错误、版本化）、生命周期操作的协议定位、对外 MCP 适配器的定位。

不负责：内核职责划分（见 `kernel.md`）、内部对象语义（见 `threads.md`）、MCP 工具接入细节（见 `tools.md`）、运行目录与 socket 路径（见 `kernel.md`）。

## 角色与传输

- Server 是长期运行的内核进程，持有全部持久状态；Client 不直接访问内核存储。
- v0 传输采用 **JSON-RPC 2.0**，消息以换行分隔 JSON（NDJSON：UTF-8，单条消息以 LF 结尾，禁止 CR/CRLF）承载在 Unix domain socket 上；**单连接复用**请求、响应与 Server 推送的通知。后续可以增加其他传输，但语义保持同一套协议。
- 禁止使用 JSON-RPC batch 数组；单条 NDJSON 行（含换行符前的内容）上限为 **1 MiB**。
- 协议中的领域 ID 为不透明字符串，格式为带前缀的 UUIDv7：`bot_`（BotId）、`thr_`（ThreadId）、`msg_`（MessageId）、`turn_`（TurnId）、`sub_`（SubthreadId）；Client 必须将其视为不透明值。
- 订阅 ID 是连接级标识，使用 `subscription_` 前缀，不是领域对象 ID；不得使用 `sub_` 前缀。
- JSON-RPC 请求 ID 由 Client 提供，可以是任意 JSON 字符串、数字或 `null`，Server 必须原样回传（包括数字/字符串原值与 `null`）；其他 JSON 类型非法。
- Client 发来的 JSON-RPC 通知（无 `id`）被忽略且不回复；连接断开时 Server 必须自动清理该连接上的全部订阅；同一连接允许多个 Thread 订阅并多路复用。
- v0 只提供 CLI 客户端，无 UI。后续 Python 等语言绑定通过同一协议接入，不专属依赖 Rust API。

## 线格式

所有 wire 时间戳使用 `created_at` 字段，类型为 **u64 Unix 毫秒（UTC）**。

- **Bot**：`{id, name?, created_at}`；`name` 为可选字符串。
- **Thread**：`{id, bot_id, title?, created_at}`；`title` 为可选字符串。
- **Message**：`{id, thread_id, source, content, wake, dedup_key, created_at}`。
- **ContentBlock**：带类型标签的 JSON 对象，M1 仅支持 `type = "text"`：`{"type":"text","text":"...","provenance":{...}}`。Server 输出的每个块必须携带 `provenance`；Client 通过 `v0.thread.send` 提交的文本块不得携带 `provenance`，由 Server 统一盖章。
- **`source` / `provenance`**：带 `kind`  discriminator 的 tagged JSON 对象。`source` 的 `kind` 取值为 `user`、`client`（`client_id`）、`model`、`tool`（`name`）、`memory`、`timer`（`timer_id`）、`webhook`（`webhook_id`）、`subthread`（`thread_id`）；`provenance` 额外支持 `system`，`model` provenance 携带 `driver` 与 `model` 标识。示例：`{"kind":"user"}`、`{"kind":"client","client_id":"cli"}`、`{"kind":"model","driver":"mock","model":"script-1"}`、`{"kind":"subthread","thread_id":"thr_..."}`。Client 提交的顶层 `source`/`provenance` 被忽略，Server 按调用身份盖章。

## 版本化

- 版本化采用**加性演进**：传输方必须忽略未知字段与未知事件；新增可选字段或事件不视为破坏性变更。
- 破坏性变更必须引入新的方法或事件版本（例如 `v0.thread.send` 的替代版本），不得原地改变既有版本语义。
- 下文未列出的可选方法可以在 v0 内以同样规则补充。

## 方法

| 方法 | 参数 → 结果 |
|---|---|
| `v0.bot.create` | `{name?}` → `{bot}` |
| `v0.bot.get` | `{bot_id}` → `{bot}` |
| `v0.thread.create` | `{bot_id, title?}` → `{thread}` |
| `v0.thread.get` | `{thread_id}` → `{thread, messages}`（`messages` 为已提交历史） |
| `v0.thread.send` | `{thread_id, content, wake?, dedup_key?}` → `{message, deduplicated}` |
| `v0.thread.subscribe` | `{thread_id, after_seq?}` → `{subscription_id, thread_id, cursor}` |
| `v0.thread.unsubscribe`（可选；M1 Server 实现） | `{subscription_id}` → `{}` |
| 可选调试 `v0.thread.inbox` | 查询 inbox；M1 Server 不实现，后续里程碑再定 |
| 通知 `v0.thread.event`（Server→Client） | `{subscription_id, thread_id, seq, event}` |
| 通知 `v0.thread.replay_complete`（Server→Client，可加性） | `{subscription_id, thread_id, cursor}` |

`v0.thread.send` 语义：

- `content` 为 M1 文本块数组，块不得携带 `provenance`；Server 分配 Message ID、时间戳、来源与 provenance。
- Client 可设置 `wake = false`，消息只入持久 inbox 不唤醒；缺省 `wake = true`。
- 去重键按 `(thread_id, dedup_key)` 生效；未提供 `dedup_key` 时默认使用消息 ID。重复发送返回原始 Message，响应中 `deduplicated = true`，且**不追加任何事件**。

`v0.thread.subscribe` 语义：

- 订阅是每个 Thread 的输出/turn 事件的过滤视图；每个订阅的通知按全局事件 `seq` 非递减，同一连接内的推送顺序保证先后（seq 关系见「流式事件」）。
- 成功结果返回 `subscription_id`（`subscription_` 前缀）、`thread_id` 与 `cursor`（注册时的全局 `seq` 快照游标）。
- 原子切换：Server 必须在同一原子临界区（单一事件枢纽锁）内捕获 `cursor = 当前全局 last_seq`、注册订阅，并选取该 Thread 中 `seq > after_seq` 且 `seq <= cursor` 的可重放历史事件；重放事件按全局 `seq` 升序推送。Server 必须先发送 subscribe 成功响应，再推送该订阅的通知。实时推送只发送 `seq > cursor` 的事件；重放与实时之间不得丢失或重复。未指定 `after_seq` 时不重放历史，实时推送从 `cursor` 之后开始。
- `after_seq` 历史重放只包含可重放事件（`turn.started` 与终止事件），其 `seq` 与 payload 合成见「流式事件」与 [`persistence.md`](persistence.md) 的「重放合成」；瞬时块事件不参与历史重放，Client 以 `turn.completed` 的权威 Message 对账。
- Server 通过通知方法 `v0.thread.event` 推送事件，通过可加性通知方法 `v0.thread.replay_complete` 标记重放完成（参数见「方法」）。对每个成功订阅，Server 在完成重放（`after_seq` 未指定时重放为空）后必须先发送该订阅的 `v0.thread.replay_complete`，再继续推送实时事件；即使重放为空也必须发送。所有重放事件按 `seq` 升序且全部不晚于该通知；`replay_complete` 的 `subscription_id` 与 `cursor` 指向对应订阅及注册快照。
- `v0.thread.unsubscribe` 以 `{subscription_id}` 取消当前连接上的订阅；成功结果为 `{}`；未知 `subscription_id` 返回 `-32001`（`agos_code = "subscription_not_found"`）。

## 生命周期操作与 M1 范围

协议语义上支持 Bot 的 create/get/delete 与 Thread 的 create/get/terminate/delete；对象行为与级联规则以 [`threads.md`](threads.md) 为准：Bot 删除级联其全部 Thread，Thread 终止级联其拥有的后代，向 `Terminated` Thread 发送消息返回不可重试 conflict。

- **M1 范围**：M1 保持当前已实现的 create/get 等最小闭环方法（`v0.bot.create/get`、`v0.thread.create/get` 及 send/subscribe），不实现生命周期删除/终止方法与级联。
- **M2+**：生命周期控制方法与级联属于 M2 或之后里程碑；其具体 RPC 方法名、参数/结果 schema 与落地时机尚未批准，见 `Q-PROTO-5`。

## 流式事件

`v0.thread.event` 通知的 `event` 对象以 `type` 区分事件类型。事件与全局 `seq` 的关系：

- 可重放事件携带真实全局 `seq`：`turn.started` 的 `seq` 取对应持久事件 `model.requested` 的全局 `seq`（内核必须先成功持久化 `model.requested` 再发出 `turn.started`），`turn.completed` 的 `seq` 取 `model.responded` 的全局 `seq`，`turn.failed` 的 `seq` 取 `model.failed` 的全局 `seq`；持久事件 schema 与重放配对规则见 [`persistence.md`](persistence.md)。
- 瞬时事件 `turn.block.started` 与 `turn.text.delta` 不持久化、不占新全局 `seq`，沿用本轮 `model.requested` 的高水位 `seq`（与本轮 `turn.started` 同 `seq`）；实时推送按全局 `seq` 非递减且同一连接推送顺序保证先后；不参与 `after_seq` 历史重放。

M1 事件集合：

- `turn.started`：`{turn_id, trigger_message_id, reply_message_id}`，一次唤醒轮次开始。
- `turn.block.started`：`{turn_id, reply_message_id, block_index, block_type}`，声明回复 Message 的某个内容块开始流式产出。
  - `block_index` 是该回复 Message `content` 数组的 **0-based** 下标（覆盖所有块类型），类型为 **u32**；块启动必须按 `block_index` 严格递增，不得跳号或复用。
  - 不存在隐式创建，也不存在“追加到最后一个文本块”的语义；块必须先由 `turn.block.started` 显式声明。
  - `block_type` 取值与 ContentBlock JSON 的 `type` 值一致：M1 为 `text`；未来块类型按加性演进，Client 必须容忍未知未来类型，并以 `turn.completed` 的权威 Message 为准。
- `turn.text.delta`：`{turn_id, reply_message_id, block_index, delta}`，文本增量，**瞬时**事件，不作为真相来源，也不保证被持久化。
  - 仅可追加到已通过 `turn.block.started` 启动且尚未关闭的 `block_index`；Server 不得对未启动、未知、已关闭或不存在的 index 发出 delta。
  - Client 必须忽略/标记非法 delta，并以 `turn.completed` 中持久化的权威 Message 对账。
  - 当前没有 `turn.block.completed` 事件；块关闭由下一个块开始、`turn.completed` 或 `turn.failed` 隐含。
- `turn.completed`：`{turn_id, reply_message_id, message, finish_reason, usage?}`，轮次完成；携带已持久化的权威 Message，该 Message 必须先提交再通知，内容以持久化 Message 为准而非增量拼接。
  - `finish_reason` 是封闭 enum，wire snake_case 值仅允许：`stop`、`length`、`tool_calls`、`content_filter`、`error`、`unknown`；wire 反序列化必须只接受这 6 个值，其他字符串非法。领域与协议共享同一强类型枚举语义，供应商特定结束原因的归一化见 [`models.md`](models.md)。
  - `content_filter`、`error`、`unknown` 在模型仍返回有效响应时是合法的完成原因。
  - `usage` 可选，类型为任意 JSON 值；M1 内核与协议不解释其内容。
- `turn.failed`：`{turn_id, error}`，仅用于调用失败、超时、取消或传输/协议错误且**没有有效完成响应**的情况；`error` 为 `{agos_code, message, retryable}`。模型返回了有效响应时即使 `finish_reason` 为 `content_filter`、`error` 或 `unknown` 也必须走 `turn.completed`，不得用 `turn.failed` 代替。错误归一化与 ModelDriver 错误到 `error` 的映射见 [`models.md`](models.md)。`turn.failed` 同时隐含关闭当前已打开的内容块；此后不得再对该块发出 `turn.text.delta`。

模型调用等异步失败通过 `turn.failed` 事件表达，不作为对应 RPC 请求的同步错误返回。

## 错误

### 帧错误与关闭策略

- 单行超过 1 MiB、包含 CR/CRLF、非法 UTF-8 属致命 framing 错误：Server 发送 JSON-RPC `-32700` Parse error（`id = null`）后关闭连接。
- 能按行读出但内容不是合法 JSON：返回 `-32700` Parse error，连接继续。
- 合法 JSON 但违反请求结构（batch 数组、缺 `jsonrpc`/`method`、`id` 类型非法）：返回 `-32600` Invalid Request，连接继续。

### 错误码

- 标准 JSON-RPC 2.0 错误码：`-32700` Parse error、`-32600` Invalid Request、`-32601` Method not found（未知方法）、`-32602` Invalid params（参数缺失/类型错误、非法 ID 格式、不允许字段如客户端 text 块携带 provenance）、`-32603` Internal error（内部/IO 错误）。标准错误的 `error.data` 可携带任意 JSON 或省略（`-32602` 不强制携带 `data`）。
- 应用错误码：`-32001` not_found、`-32002` conflict、`-32003` forbidden、`-32004` unavailable。应用错误的 `error.data` **必须**为包含 `agos_code`（机器可读字符串）与 `retryable`（布尔）的 JSON 对象；缺失或类型错误必须被拒绝，额外字段按加性规则忽略：
  - `-32001`：`agos_code` 取 `bot_not_found`、`thread_not_found` 或 `subscription_not_found`，`retryable = false`。
  - `-32002`：M1 语义为 `agos_code = "conflict"`，`retryable = false`。
  - `-32003`：M1 暂无使用场景。
  - `-32004`：M1 语义为 `agos_code = "unavailable"`，`retryable = true`。
- `turn.failed` 事件内的 `error` 字段不属于 RPC 错误，其形状见「流式事件」。

## MCP 适配

- 内核作为 MCP client 接入工具，见 [`tools.md`](tools.md)。
- 内核附带一个薄的 MCP server 适配器，将“向 Bot/Thread 发送消息”等能力暴露给 MCP 客户端；该适配器是 Client 的一种，不是内核主协议。
- MCP 协议本身不进入内核核心对象模型。

## 约束

- **INV-PROTO-1**：所有外部交互必须通过该协议进入 Server；Client 不得直接读写内核存储或绕过调度/隔离。
- **INV-PROTO-2**：协议消息使用 Agos 内部语义（消息、内容块、来源），不得让供应商协议格式泄漏到协议层。
- **INV-PROTO-3**：v0 协议不提供绕过内核记忆隔离的接口（不暴露真实记忆路径、不暴露跨 Bot 读取）。
- **INV-PROTO-4**：每个 Thread 订阅的 `v0.thread.event` 事件通知必须按全局 `seq` 非递减且同一连接按推送顺序有序；`v0.thread.replay_complete` 是控制通知、不含 `seq`，不受该排序约束；可重放事件与瞬时事件的 `seq` 定义见「流式事件」正文；注册、`cursor` 快照与重放选取必须原子，subscribe 响应必须先于该订阅通知；`after_seq` 历史重放（仅可重放事件，按全局 `seq` 升序，且只重放 `seq > after_seq` 且 `seq <= cursor` 的事件）后必须先发送该订阅的 `v0.thread.replay_complete`（即使重放为空），之后才可推送实时事件（只推送 `seq > cursor`）；重放、重放完成通知与实时推送之间不得丢失或重复事件；瞬时块事件不参与历史重放。
- **INV-PROTO-5**：同一 Thread 中重复 `(thread_id, dedup_key)` 的发送不得追加事件或产生新消息。
- **INV-PROTO-6**：M1 turn 流式块必须由 `turn.block.started` 显式声明；`block_index` 为 0-based u32 且严格递增、无跳号、无复用；块关闭由下一个块开始、`turn.completed` 或 `turn.failed` 隐含；`turn.text.delta` 只可引用已启动且未关闭的块，Server 不得发出非法 delta；`turn.completed` 或 `turn.failed` 之后不得再发出块或 delta 事件；Client 必须能忽略/标记非法 delta 并以 `turn.completed` 的 Message 对账。
- **INV-PROTO-7**：`turn.completed.finish_reason` 的 wire 值必须属于封闭枚举 `stop`/`length`/`tool_calls`/`content_filter`/`error`/`unknown`，其他字符串必须被反序列化拒绝；`usage` 为可选任意 JSON 值，M1 内核与协议不解释。

## 待定问题

- **Q-PROTO-2**：鉴权、多用户与远程 TCP 传输何时引入。
- **Q-PROTO-3**：MCP 适配器暴露哪些 operation 与资源；是否需要资源订阅。
- **Q-PROTO-4**：后续里程碑的工具调用状态、记忆注入提示等非 M1 事件的名称与载荷。
- **Q-PROTO-5**：生命周期 delete/terminate 的 RPC 方法名、参数/结果 schema 与具体落地里程碑（M2+）。
