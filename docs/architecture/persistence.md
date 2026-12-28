# 持久化与恢复

状态：accepted（2026-12-28）

## 范围

负责：存储引擎选型与事务边界、事件日志作为真相来源、事件信封与事件类型、派生视图、持久 inbox 与检查点、M1/M2 阶段边界、崩溃恢复与幂等规则。

不负责：运行目录与文件路径（见 `kernel.md`）、Thread 语义（见 `threads.md`）、记忆业务规则（见 `memory-store.md`）。

## 存储引擎与事务

- 采用 **SQLite WAL**（通过 `rusqlite` 的 `bundled` 特性内嵌），数据库位于运行目录 `data/agos.db`（含 WAL/SHM 伴随文件），路径与权限见 [`kernel.md`](kernel.md) 的「运行目录与配置」。
- 同一时刻只有**一个串行写者**，写事务串行提交；连接设置 `synchronous=FULL`，保证已提交事件不因进程或主机掉电丢失。
- `agos-storage` 负责存储引擎、事务与派生视图投影；数据库迁移文件只放在 `agos-storage/migrations/`。
- 事件日志与派生视图位于同一数据库，事件追加与对应投影在同一事务中原子提交。选型理由见 [ADR-0007](../decisions/ADR-0007-sqlite-wal-single-writer-storage.md)。

## 事件日志为真相来源

- 内核维护追加写（append-only）的**事件日志**，记录所有影响持久状态的事件：消息入队/消费、模型请求与响应、工具调用与结果、记忆写入与修订、记忆变更同步块、上下文压缩、线程与 Bot 生命周期等。
- 事件一旦写入不可修改、不可删除；纠正通过追加新事件表达。
- 事件日志是**单一全局日志**，每条事件带 `bot_id` 与 `thread_id` 列用于按 Bot/Thread 过滤与恢复；全局 `seq` 单调递增，供协议订阅排序使用。
- 事件信封至少包含：全局 `seq`、`kind`、`bot_id`、`thread_id`（可为空）、`payload`、`created_at`。
- 以下都是可重建的**派生视图**，不是唯一事实来源：canonical thread store 的物化结果、Thread inbox 待消费状态、每个 Thread 的 `last_memory_revision`、记忆文件、检索索引、调度队列。派生视图必须可以仅通过重放事件日志重建。
- 记忆文件的内容变更本身也先作为事件记录，再物化到记忆命名空间；见 [`memory-store.md`](memory-store.md)。
- 记忆变更历史必须随事件日志保留，足以计算任意两个 Bot 记忆修订号之间的 diff；不保存按 Thread 累积的逐变更通知消息。

### 最小事件类型

M1 定义以下事件类型：

| 事件 `kind` | 含义 |
|---|---|
| `bot.created` | Bot 创建 |
| `thread.created` | Thread 创建 |
| `message.enqueued` | 消息进入 Thread 持久 inbox |
| `model.requested` | 发起一次模型请求 |
| `model.responded` | 模型响应完成（含归一化输出） |
| `model.failed` | 模型调用失败（无有效完成响应） |
| `message.appended` | 消息追加到 Thread 权威历史 |
| `inbox.consumed` | 消费确认一批 inbox 消息 |
| `step.checkpointed` | 一个完成 Step 的检查点提交 |

后续里程碑已确定的事件类型（遵循同一信封与加性演进规则）：

| 事件 `kind` | 含义 |
|---|---|
| `memory.committed` | 记忆写入提交并原子推进 Bot 记忆修订号；payload 含足以计算 diff 的变更历史/逻辑引用与来源 |
| `memory_change_applied` | 唤醒时向 Thread 尾部追加恰好一个 `MemoryChangeBlock`，并在同一事务把 `thread.last_memory_revision` 推进到当前 Bot 记忆修订号 |
| `bot.deleted` | Bot 删除 tombstone；同一事务为级联的全部 Thread 记录终止/删除 tombstone |
| `thread.terminated` | Thread 终止 tombstone（含级联后代） |
| `thread.deleted` | Thread 删除 tombstone；历史仍保留在事件日志中只读可查 |

## 事件 payload schema（M1）

事件信封已含 `seq`、`kind`、`bot_id`、`thread_id`、`created_at`，payload 不重复这些字段；领域 ID、`source`、`provenance` 与 `ContentBlock` 形状见 [`protocol.md`](protocol.md)：

| 事件 `kind` | payload schema |
|---|---|
| `bot.created` | `{"name": string \| null}`；`name` 可选，缺省或 null 表示未命名 |
| `thread.created` | `{"title": string \| null}`；`title` 可选，缺省或 null 表示无标题 |
| `message.enqueued` | Message 对象（字段见 [`protocol.md`](protocol.md) 的「线格式」） |
| `model.requested` | `{"turn_id": string, "trigger_message_id": string, "reply_message_id": string, "message_ids": [string]}` |
| `model.responded` | `{"turn_id": string, "reply_message_id": string, "content": [ContentBlock], "finish_reason": string, "usage"?: JSON}` |
| `message.appended` | 同一 Message 对象（字段见 [`protocol.md`](protocol.md) 的「线格式」） |
| `inbox.consumed` | `{"message_ids": [string]}`；非空且无重复 |
| `step.checkpointed` | `{"turn_id": string, "reply_message_id": string, "consumed_message_ids": [string]}` |
| `model.failed` | 见「模型失败事件」 |

`model.requested` 的 `trigger_message_id` 是实际触发本次唤醒的消息 ID（多消息批次中为触发批次的那条消息，而非批次首条）；`reply_message_id` 是该轮对应回复消息 ID。两者与 `turn_id` 一起使 `turn.started` 能由 `model.requested` 完整重放合成。当前实现不要求兼容引入 `model.requested` 新字段之前的旧版本数据库：重放遇到缺少 `trigger_message_id` 或 `reply_message_id` 的旧 `model.requested` 事件必须返回清晰的不兼容错误并拒绝重建/启动，需新建数据目录。

### 重放合成

`after_seq` 重放（见 [`protocol.md`](protocol.md) 的「方法」与「流式事件」）由持久事件合成；各重放事件的 `seq` 取值由 [`protocol.md`](protocol.md) 的「流式事件」定义：

- `turn.started`：由 `model.requested` 的 `turn_id`、`trigger_message_id`、`reply_message_id` 合成。
- `turn.failed`：由 `model.failed` 的 `turn_id`、`error` 合成。
- `turn.completed`：将 `model.responded` 与同一事务内的 reply `message.appended` 按 `reply_message_id` 配对：该 `message.appended` payload 的 `id` 必须等于 `model.responded.reply_message_id`、属于同一 Thread，且其全局 `seq` 在 `model.responded` 的 `seq` 之后（不要求严格相邻）。配对得到权威 `message`，连同 `turn_id`、`reply_message_id`、`finish_reason`、`usage` 合成事件。配对缺失、不匹配或 `message.appended` 不在 `model.responded` 之后视为事件日志损坏，重放必须拒绝。

`turn.block.started` 与 `turn.text.delta` 为瞬时事件，不持久化，不参与重放（见 [`protocol.md`](protocol.md) 的「流式事件」）。

## 模型失败事件

模型调用失败（没有有效完成响应，判定见 [`protocol.md`](protocol.md) 的「流式事件」）时，内核必须先将 `model.failed` 成功提交到事件日志，再向订阅方发出 `turn.failed`。事件信封已含 `bot_id`、`thread_id`、`created_at` 与 `seq`，payload 不重复这些字段：

```json
{"turn_id":"turn_...","trigger_message_id":"msg_...","reply_message_id":"msg_...","error":{"agos_code":"...","message":"...","retryable":false}}
```

- `turn_id`、`trigger_message_id`、`reply_message_id` 为各自领域 ID 格式（见 [`threads.md`](threads.md) 的「对象模型与生命周期」）；`error` 形状与 `turn.failed` 一致（见 [`protocol.md`](protocol.md) 的「流式事件」）。
- 失败轮次不消费 inbox（相关消息保持 pending）、不提交 reply/Thread 权威历史、不生成 Step checkpoint。模型失败不新增投影表；`model.failed` 仅作为事件日志审计记录，并供后续 `after_seq` 重放。
- 重建/重放必须识别并校验 `model.failed`，但不改变任何现有投影视图。
- panic 不由 storage 处理，内核不写失败事件。

## 消息与检查点

- Inbox 持久化：消息在投递时写入日志；消费确认只在对应 Step 的产出提交后记录，保证至少一次投递。
- 每个 Step 结束时检查点：模型响应、工具调用/结果、上下文变更均落盘。崩溃后可从未完成的 Step 重新开始。
- 收件箱消费需要去重机制（消息 ID/去重键），避免恢复后重复处理同一消息产生重复回复。
- 崩溃可能使一次模型调用重跑（重复计费可接受）；但已记录完成且有副作用的工具调用不得被自动重复执行，工具调用需带幂等键或结果缓存。
- `thread.last_memory_revision` 作为 Thread 派生状态持久化，与 `memory_change_applied` 事件及 `MemoryChangeBlock` 追加在同一事务中原子提交；崩溃恢复后重放不得重复追加同一块的同步记录。

## 生命周期与级联持久化

- Bot 删除与 Thread 终止/删除以追加 tombstone 事件表达；级联到拥有后代时，必须为每个受影响 Thread 在同一事务记录 tombstone，避免出现无主活跃 Thread。
- Tombstone 提交后，相关 Bot/Thread 不再进入可运行集，后续发送按 `threads.md` 返回不可重试 conflict；历史仍从事件日志只读可查。物理清理不是 v0 行为，推迟到后续设计。

## 阶段边界（M1 / M2）

- **M1**：持久化 durable inbox、Thread 历史，以及单个已完成 Step 的检查点；事件与对应投影原子提交；支持干净重启后从事件日志重建/重放派生视图。
- **M2**：负责在途/未确认工作的恢复、重试、调度器重建、生命周期控制方法与级联，以及工具幂等性；完整恢复流程与对应约束在 M2 落地。M1 的阶段性行为不得替代 v0 完整要求。

## 恢复流程（逻辑）

1. 读取事件日志并校验完整性。
2. 重建/校验 thread store、inbox、`last_memory_revision`、记忆文件物化与检索索引。
3. 将存在未完成工作的 Thread 重新放入可运行集；根据调度规则重新分配槽位。
4. 需要重跑的 Step 从最后检查点继续；需要重试的工具遵循幂等规则。

## 约束

- **INV-PERSIST-1**：任何持久状态的变更必须先追加事件并成功提交，才对其他组件可见。
- **INV-PERSIST-2**：所有派生视图必须可以从事件日志重建；不得存在只存于内存或仅存于派生文件的关键状态。
- **INV-PERSIST-3**：未确认消费的消息在重启后必须重新进入可运行工作集，且不会因重启丢失。
- **INV-PERSIST-4**：已完成并持久化的工具调用在恢复时不得重复执行副作用。
- **INV-PERSIST-5**：Bot 删除与 Thread 终止/删除必须通过追加 tombstone 事件持久化；只要拥有者被删除/终止，其全部后代必须在同一事务记录级联 tombstone，历史只读保留，不得出现无主活跃 Thread。
- **INV-PERSIST-6**：`memory_change_applied`、`MemoryChangeBlock` 追加与 `thread.last_memory_revision` 推进必须原子提交，且恢复重放不得为同一唤醒重复追加块。

## 待定问题

- **Q-PERSIST-2**：事件日志的压缩/归档方式，以及后续事件 schema 演进的迁移策略细节。
- **Q-PERSIST-3**：记忆文件物化与事件日志的一致性恢复方式（例如物化落后时如何重建）。
