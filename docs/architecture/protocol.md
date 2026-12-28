# 客户端-服务端协议

状态：accepted（2026-12-28）

## 范围

负责：客户端-服务端传输、v0 协议 schema（方法、线格式、事件、错误、版本化）、对外 MCP 适配器的定位。

不负责：内核职责划分（见 `kernel.md`）、内部对象语义（见 `threads.md`）、MCP 工具接入细节（见 `tools.md`）、运行目录与 socket 路径（见 `kernel.md`）。

## 角色与传输

- Server 是长期运行的内核进程，持有全部持久状态；Client 不直接访问内核存储。
- v0 传输采用 **JSON-RPC 2.0**，消息以换行分隔 JSON（NDJSON）承载在 Unix domain socket 上；**单连接复用**请求、响应与 Server 推送的通知。后续可以增加其他传输，但语义保持同一套协议。
- 禁止使用 JSON-RPC batch 数组；单条 NDJSON 行（含换行符前的内容）上限为 **1 MiB**。
- 协议中的领域 ID 为不透明字符串，格式为带前缀的 UUIDv7（`bot_`、`thr_`、`msg_`、`turn_`、`sub_`）；Client 必须将其视为不透明值。JSON-RPC 请求 ID 由 Client 提供，Server 原样回传。
- v0 只提供 CLI 客户端，无 UI。后续 Python 等语言绑定通过同一协议接入，不专属依赖 Rust API。

## 线格式

Message 的线上形状包含以下字段：

- `id`（`msg_` ID）、`thread_id`（目标 Thread `thr_` ID）、`source`（消息来源，见 `threads.md`）、`content`（ContentBlock 数组）；
- `provenance`：按内容块记录的来源元数据；每个内容块必须携带 `provenance`（见 `threads.md`）；
- `wake`（布尔）、`dedup_key`（字符串，可为空）、`created_at`。

M1 仅支持文本内容块。Client 通过 `v0.thread.send` 提交的文本内容块不得携带 `provenance`，由 Server 统一盖上来源；模型产出的消息 `source` 为 `model`，其 `provenance` 包含驱动类型与模型标识（M1 Mock 为 `mock` 及脚本标识）。

## 版本化

- 版本化采用**加性演进**：传输方必须忽略未知字段与未知事件；新增可选字段或事件不视为破坏性变更。
- 破坏性变更必须引入新的方法或事件版本（例如 `v0.thread.send` 的替代版本），不得原地改变既有版本语义。
- 下文未列出的可选方法（`v0.thread.unsubscribe`、调试用 inbox 查询等）可以在 v0 内以同样规则补充。

## 方法

| 方法 | 作用 |
|---|---|
| `v0.bot.create` / `v0.bot.get` | 创建 Bot / 查询 Bot |
| `v0.thread.create` / `v0.thread.get` | 创建 Thread / 查询 Thread |
| `v0.thread.send` | 向 Thread 投递消息（可带 `wake`、`dedup_key`），返回 Message 与 `deduplicated` 布尔值 |
| `v0.thread.subscribe` | 订阅一个 Thread 的输出事件，参数含 `thread_id` 与可选 `after_seq` |
| 可选：`v0.thread.unsubscribe`、调试用 inbox/状态查询 | 取消订阅与观测，不属于 M1 闭环必需 |

`v0.thread.send` 语义：

- Client 可设置 `wake = false`，消息只入持久 inbox 不唤醒；缺省 `wake = true`。
- 去重键按 `(thread_id, dedup_key)` 生效；未提供 `dedup_key` 时默认使用消息 ID。重复发送返回原始 Message，响应中 `deduplicated = true`，且**不追加任何事件**。

`v0.thread.subscribe` 语义：

- 每个 Thread 的订阅事件按全局事件 `seq` 严格有序。
- 指定 `after_seq` 时，Server 必须先原子地重放该 Thread 中 `seq > after_seq` 的历史事件，再无缝切换到实时推送；重放与实时之间不得丢失或重复。
- Server 通过通知方法 `v0.thread.event` 推送事件，通知包含 `thread_id`、全局 `seq` 与事件内容。

## 流式事件

M1 事件集合：

- `turn.started`：一次唤醒轮次开始；
- `turn.text.delta`：文本增量，**瞬时**事件，不作为真相来源，也不保证被持久化；
- `turn.completed`：轮次结束，携带已持久化的权威 Message（内容以该持久化 Message 为准，而非增量拼接）；
- `turn.failed`：轮次异步失败（模型失败等）。

模型调用等异步失败通过 `turn.failed` 事件表达，不作为对应 RPC 请求的同步错误返回。

## 错误

- 标准 JSON-RPC 2.0 错误码照常使用（解析错误、非法请求、方法不存在、参数非法、内部错误）。
- 应用错误码：`-32001` not_found、`-32002` conflict、`-32003` forbidden、`-32004` unavailable。
- 应用错误的 `error.data` 必须包含 `agos_code`（机器可读字符串）与 `retryable`（布尔）。

## MCP 适配

- 内核作为 MCP client 接入工具，见 [`tools.md`](tools.md)。
- 内核附带一个薄的 MCP server 适配器，将“向 Bot/Thread 发送消息”等能力暴露给 MCP 客户端；该适配器是 Client 的一种，不是内核主协议。
- MCP 协议本身不进入内核核心对象模型。

## 约束

- **INV-PROTO-1**：所有外部交互必须通过该协议进入 Server；Client 不得直接读写内核存储或绕过调度/隔离。
- **INV-PROTO-2**：协议消息使用 Agos 内部语义（消息、内容块、来源），不得让供应商协议格式泄漏到协议层。
- **INV-PROTO-3**：v0 协议不提供绕过内核记忆隔离的接口（不暴露真实记忆路径、不暴露跨 Bot 读取）。
- **INV-PROTO-4**：每个 Thread 订阅必须按全局 `seq` 严格有序，且 `after_seq` 重放到实时推送之间不得丢失或重复事件。
- **INV-PROTO-5**：同一 Thread 中重复 `(thread_id, dedup_key)` 的发送不得追加事件或产生新消息。

## 待定问题

- **Q-PROTO-2**：鉴权、多用户与远程 TCP 传输何时引入。
- **Q-PROTO-3**：MCP 适配器暴露哪些 operation 与资源；是否需要资源订阅。
- **Q-PROTO-4**：后续里程碑的工具调用状态、记忆注入提示等非 M1 事件的名称与载荷。
