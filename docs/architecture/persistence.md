# 持久化、事件与恢复

状态：accepted（2027-01-01）

## 范围

负责：

- 领域事件模型：事件信封、`ThreadEventBatch`、`BotEventBatch`、`SegmentMeta`、全部 payload、durable/volatile 二分与订阅契约。
- `agos-domain::history` 的共享不可变段/链/逻辑视图数据结构（Thread 的可变 draft 属 [`threads.md`](threads.md)）。
- SQLite `event_log` 唯一真相、共享段表、fork 元数据、投影表、重建与恢复快照、段图校验。
- 写入语义：同步入队、有界 FIFO writer、fail-stop degraded、append parent 校验、优雅停机 drain。
- 启动恢复的 storage 侧与固定序列。

不负责：

- Thread 状态机、lane、inbox、轻量 fork 语义与初始化事件（见 [`threads.md`](threads.md)）。
- 调度策略与重试等待（见 [`scheduler.md`](scheduler.md)）。
- 记忆文件存储（见 [`memory-store.md`](memory-store.md)）与模型投影（见 [`models.md`](models.md)）。
- 协议 wire 与订阅对账算法（见 [`protocol.md`](protocol.md)）。

## 领域事件模型

- ID 都是带前缀 UUIDv7 不透明字符串：`bot_`、`thr_`、`msg_`、`turn_`、`sub_`、`call_`、`subscription_`、`seg_`、`gat_`；生成经注入的 `IdGenerator`。
- `Message{id, thread_id, source, item_type, content: Vec<ContentBlock>, wake, dedup_key, metadata, created_at}`；`ContentBlock` 为 Text/ToolCall/ToolResult；唯一新方法 `Message::with_thread_id(viewer)` 用于共享前缀读取视图（存储与共享段保留源值）。
- `EventEnvelope{kind, bot_id, thread_id: Option<ThreadId>, created_at, payload}`：无事件级/线程级序号，无复制来源字段。
- `ThreadEventBatch{thread_id, segment: Option<SegmentMeta>, events}`：仅含 durable 事件的批次携带 `SegmentMeta{segment_id, parent_segment_id}`；纯 volatile 批次 `segment=None`。
- `BotEventBatch{bot_id, events}`：bot 事件信封 `thread_id=None`；`bot.created`/`bot.deleted` 由 kernel 的 bot 事件观察者以 `BotEventBatch` 直写同一全局 FIFO writer，不经 Thread 订阅、不进 thread 订阅流。
- **durable**（可落库/恢复/重建）：`thread.created/forked/terminated/deleted`、`bot.created/deleted`、`inbox.enqueued/delivered/cancelled/delivery.changed`、`model.requested/responded/failed`、`message.appended`、`step.checkpointed`、`execution.interrupted`、`turn.resumed`、`tool.call.started/completed/failed`、`job.started/backgrounded/completed/wait_consumed`。
- **volatile**（仅实时流，永不落库）：`turn.started/block.started/text.delta/completed/failed`、`tool.progress` 等；历史查询只由 durable 事件派生。
- `tool.call.*` 无 waitability 字段；waitability 不持久化，按当前工具注册表分类（见 [`tools.md`](tools.md)）。
- `thread.forked{source_thread_id, prefix_head_segment_id: Option<SegmentId>, referenced_active_jobs: Vec<JobSnapshot>}`：只带活跃 Job 快照（无 output），不做全历史扫描。
- 共享段结构：`HistorySegment{id, owner_thread_id, parent: Option<Arc<HistorySegment>>, events: Arc<[EventEnvelope]>, messages: Arc<[Message]>}`，创建后不可变；`owner` 是产生该段的线程，也是前缀归属与 dedup 边界的真相。`LogicalHistory` 沿链老→新读取；`filter_history` 是唯一过滤纯函数。
- 订阅契约：`ThreadSubscriber{on_batch_published(&ThreadEventBatch)（同步 O(1) 入队，禁止 IO）; on_delivery(...)（异步单飞）}`。storage 的入队在 publish 同步点完成，写库仍异步。
- 领域类型定义在 `agos-domain`；storage 产出 DTO（`HistorySegmentDto`/`ThreadRestoreInput` 等），kernel 将 DTO 转为 `Arc` 段。

### 事件与共享类型 wire 形状

- ID 为带前缀小写 UUIDv7 字符串；`Timestamp` 为 Unix 毫秒整数；metadata/input/usage/result/data 等任意 JSON 值为普通 JSON。
- `EventEnvelope` JSON 为 `{kind, bot_id, thread_id, created_at, payload}`；`payload` 是具体事件 payload 对象且不重复 `kind`；bot 事件 `thread_id=null`。`EventPayload` 独立 serde 形状为 `{kind: "<事件名>", payload: {...}}`；`EventKind` 为封闭点分字符串集合；结构默认忽略未知字段（加性演进），Option 序列化为 null，缺失 Option/数组字段按 None/空数组容忍。
- `Message{id, thread_id, source, item_type, content, wake, dedup_key, metadata, created_at}`：`item_type` 为 `user|synthetic|null`；`MessageSource`/`Provenance` 为内部 tag `kind` 的 snake_case 枚举（provenance 的 `model` 携带 `driver`/`model`）；`ContentBlock` 为内部 tag `type` 的 `text`/`tool_call`/`tool_result`（tool call `input` 为 JSON）。`Message::with_thread_id(viewer)` 返回副本，原消息与共享段不变。
- `InboxItem{id, type: user|synthetic, delivery: steer|queue, wake, source, content, dedup_key, metadata, created_at}`；`metadata` 交付时带到 Message。
- 事件 payload 字段（结构体名 `<Event>Payload`；`message.appended` payload 直接为 Message）：
  - `bot.created{name?, priority}`、`bot.deleted{reason?}`；`thread.created{title?, parent_thread_id?, priority}`、`thread.forked{source_thread_id, prefix_head_segment_id?, referenced_active_jobs: [JobSnapshot]}`、`thread.terminated{reason?, cancelled_open_turns}`、`thread.deleted{reason?}`。
  - `inbox.enqueued{item}`、`inbox.delivered{inbox_id, item_type, message}`、`inbox.cancelled{inbox_id, reason: user|wait_consumed}`、`inbox.delivery.changed{inbox_id, delivery}`。
  - `model.requested{turn_id, trigger_message_id, reply_message_id, message_ids}`、`model.responded{turn_id, reply_message_id, content, finish_reason, usage?}`、`model.failed{turn_id, trigger_message_id, reply_message_id, error: TerminalErrorRef}`、`step.checkpointed{turn_id, reply_message_id, consumed_message_ids}`、`execution.interrupted{reason}`、`turn.resumed{trigger_message_id, attempt}`。
  - `tool.call.started{call_id, turn_id, reply_message_id, provider_call_id?, tool_name, input, idempotency_key, attempt}`、`tool.call.completed{call_id, status: ok|error, result?, error?, duration_ms}`、`tool.call.failed{call_id, error}`（均无 waitability）。
  - `job.started{job_id, call_id, turn_id, reply_message_id, tool_name, job_type, input, background, notification_id?, child_thread_id?}`、`job.backgrounded{job_id, notification_id}`、`job.completed{job_id, status, result?, output?, error?, timeout?, notification_suppressed_by_wait?}`、`job.wait_consumed{job_id, wait_call_ids, notification_id?}`。
  - volatile：`turn.started{turn_id, trigger_message_id, reply_message_id}`、`turn.block.started{turn_id, reply_message_id, block_index, block_type}`、`turn.text.delta{turn_id, reply_message_id, block_index, delta}`、`turn.completed{turn_id, reply_message_id, message, finish_reason, usage?}`、`turn.failed{turn_id, error}`、`tool.progress{call_id, message, data?}`。
- `TerminalErrorRef{agos_code?, message, retryable}`（持久化终态错误 `retryable=false`）；`JobSnapshot{job_id, call_id, tool_name, job_type, status, child_thread_id?}`（无 output）；`RootTurnKey{thread_id, trigger_message_id}`；`TaskTag` 为透明不透明字符串；`TurnOutcome = completed|failed|cancelled`；`TurnSettled` 为 `threads.md` 字段的引用型 JSON。
- 批次 helper：`ThreadEventBatch::new_durable(thread_id, SegmentMeta, events)` 要求至少一个 durable 事件且携带 `SegmentMeta`；`new_volatile` 要求纯 volatile 且 `segment=None`；`validate` 与反序列化执行同一校验（segment 与 durable/volatile 匹配、envelope kind 与 payload 一致、线程事件 thread_id 与批次一致、bot 事件不得进入线程批次）。`BotEventBatch::new/validate` 要求信封 `thread_id=None`、kind 为 `bot.created/deleted` 且 `bot_id` 与批次一致。订阅契约 `ThreadSubscriber{on_batch_published(&ThreadEventBatch), on_delivery(&ThreadEventDelivery)}`；`ThreadEventDelivery{subscription_id, batch}`。
- 共享历史与恢复 DTO：`HistorySegment::append_child(&parent, id, owner, events, messages)` 只分配新段并以 Arc 共享 parent/前缀；`LogicalHistory::from_head` 沿 parent 链收集段引用后老→新迭代，不复制前缀。`HistoryQuery{after_message_id?, message_id?, turn_id?, char_offset=0, max_chars?, limit?}`；`HistoryPage{messages, has_more, next_after_message_id?, char_offset, total_chars, next_char_offset?, text}`；`HistorySnapshot{thread_id, page}`；`HistorySegmentDto{segment_id, owner_thread_id, parent_segment_id?, events, messages}`；`ThreadRestoreInput{bot_id, thread_id, head_segment_id?, fork?: ForkRestore{source_thread_id, prefix_head_segment_id?, init_segment_id}}`。
- `filter_history(&LogicalHistory, &HistoryQuery)` 是唯一过滤纯函数：先按 `turn_id`（turn 作用域事件关联的消息：`model.requested/responded/failed`、`step.checkpointed`、`tool.call.started`、`job.started` 及对应 tool call 块）与 `message_id` 过滤，再按 `after_message_id` 跳过至该消息（含）之后，再按 `limit` 截页；`text` 为页内消息 Text 块按顺序以换行连接的字符窗口；不做 Bot/权限校验。

## 存储 schema（v0 一步到位）

```sql
event_log(seq PK, kind, bot_id, thread_id, payload, created_at, segment_id, segment_parent_id)
  INDEX (segment_id); INDEX (thread_id, seq); INDEX (bot_id, seq)
history_segments(segment_id PK, owner_thread_id, parent_segment_id NULL,
  first_seq, last_seq, created_seq, CHECK(last_seq >= first_seq))
forks(thread_id PK, source_thread_id, prefix_head_segment_id NULL, init_segment_id,
  payload_json, created_seq)
threads(head_segment_id, ...) / bots / messages / thread_history / inbox_items
turns(history_only 列) / tool_calls / background_jobs / job_wait_consumed
model_requests / model_responses / checkpoints / turn_resumes /
execution_interruptions / wake_signals
```

- `event_log` 是唯一真相（append-only）；`history_segments` 与全部投影都可由 `event_log` 重建。storage 内部全局 `seq` 只用于落库顺序/索引，不进入事件、协议或恢复语义。
- 旧版本数据目录拒绝启动并提示新建；不做 schema 迁移兼容。
- 投影允许孤儿 terminal 行：无对应 started 的 terminal 行保留为历史呈现行，不参与活跃恢复、不触发唯一性冲突。

## 写入语义

1. **同步 publish 入队**：Thread publish 时同步把批次 push 进 storage writer 内存队列（O(1)，无 SQLite IO、不等落盘，best-effort 契约）。同一 lane 内源前缀批次必先于其 fork init 批次进入**全局 FIFO writer**；bot 事件以 `BotEventBatch` 直写同一队列。
2. **有界队列**：writer 队列上限默认 4096 批；满时丢整批并记诊断计数，同时按第 3 条把该线程置 degraded。
3. **运行期写失败 = fail-stop degraded**：任一批次写 SQLite 失败（或被队列丢弃）后，该线程持久化进入 degraded：后续批次一律诊断后丢弃、停止持久化；进程继续以内存语义服务；重启后该线程回到最后成功持久化的批。禁止跳过失败批次继续写后续（否则段链断裂、恢复图校验整库拒启）。
4. **append 校验**：含 `thread.forked` 的批次要求 `segment.parent` 已存在、`owner == source_thread_id`、同 bot；普通批次 parent 必须是该线程当前 own head；不满足则整批拒绝并诊断，不悬挂 fork。
5. **优雅停机**：shutdown 先 drain writer（队列内批次全部落盘）再关线程/停宿主/join 执行池，正常停机不丢尾部。
6. **fork init 收尾事件**：不改变活跃 ledger；无 started 的 terminal 事件不产生活跃项，rebuild 按孤儿 terminal 规则保留历史呈现行。
7. **逻辑顺序一律按段链**：段内按落库 `seq`，跨段按 parent 链；error-context 定位、next-user 定位等一切顺序比较使用段链顺序，不使用全局 `seq`，不假设源前缀与 fork tail 的全局 `seq` 大小关系。

## 恢复与启动（固定序列）

1. 打开并校验 storage（新 schema；旧目录显式拒绝启动提示新建）；必要时 rebuild 投影。
2. `load_history_graph()` 一次加载共享段图（O(总唯一事件)，全量常驻内存是 v0 已知规模限制；后续方向为按 own head 懒解析 parent 链 + LRU）。段缺失/环/own 段不单线/owner 不符 → **fail-closed 显式报错拒绝启动**，不静默空、截断或错序。
3. 读 bots/threads 拓扑（父先子）→ `Thread::restore`（own 状态 + head 引用，不加载不复制前缀）→ 挂订阅/注册。
4. 扩展 `restore_thread`（顺序 tools → memory，经 `LedgerSource` opaque 行）。
5. bot 收敛计划：先对 tombstone 后代执行 terminate/delete（这些不进入 recover）。
6. 其余 `Thread::recover`（只扫 own 段）：过期未完成统一 cancelled（at-most-once）、未终态 Job 按通知矩阵取消/补 `wake=false`、顶层用户 Root Thread 未终止 turn 续跑 ≤10 次、超限 `resume_exhausted`；子线程/内部任务/detached 不自动恢复。
7. 扩展 `startup(active_bots)`：memory 打开 Bot Store 并执行其恢复与 journal 对账（见 [`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)）、载 pending 入队、重挂 tidy。
8. 重建可运行集 → `recovery_done` → 绑定 socket。

崩溃语义：未落盘尾部丢失可接受；fork 元数据与源前缀的落盘顺序由同步入队 + append parent 校验保证（无悬挂 fork；fork init 已落而源前缀永久缺失 = 数据损坏 fail-closed）；ephemeral 重启即消失、busy 归零；删除/终止在重启后按 tombstone 继续到终态。

## 约束

- **INV-DOM-1**：事件信封、批次与 payload 不含任何事件级或线程级序号字段；storage 内部 `seq` 不得进入事件、协议或恢复语义。
- **INV-DOM-2**：`SegmentMeta` 是唯一边界描述（不透明 `seg_` ID）；仅含 durable 事件的批次携带它，纯 volatile 批次为 None。
- **INV-DOM-3**：事件严格二分 durable/volatile；volatile 永不落库，历史查询只由 durable 事件派生。
- **INV-DOM-4**：`tool.call.*` 事件与 `tool_calls` 投影无 waitability 字段；waitability 只按当前注册表分类。
- **INV-DOM-5**：bot 事件仅经 `BotEventBatch`（信封 `thread_id=None`）写入同一全局 FIFO writer，不经 Thread 订阅、不进 thread 订阅流。
- **INV-PERS-1**：事件与其共享段同批原子落库：一个批次的 durable 事件与 `history_segments` 行在同一 SQLite 事务内全有或全无。
- **INV-PERS-2**：发布不等落盘：publish 同步入队 O(1)，写库异步；writer 为全局 FIFO 有界队列（默认 4096 批），满则丢整批并记诊断。
- **INV-PERS-3**：含 fork init 的批次若 `segment.parent` 不存在、`owner != source_thread_id` 或不同 bot，整批拒绝并诊断，绝不悬挂 fork；普通批次 parent 必须是该线程当前 own head。
- **INV-PERS-4**：全部投影与共享段图可由 `event_log` 重建；`event_log` 是唯一真相，不依赖旁路状态。
- **INV-PERS-5**：逻辑顺序等于段链顺序（段内落库 `seq`、跨段 parent 链）；任何顺序比较不得使用全局 `seq`。
- **INV-PERS-6**：恢复段图 fail-closed：段缺失、环、own 段不单线或 owner 不符时显式报错拒绝启动，不静默空/截断/错序。
- **INV-PERS-7**：任一批次写失败或队列满丢弃后，该线程持久化进入 degraded（fail-stop）：后续批次诊断丢弃，禁止跳过失败批次继续写；重启回到最后成功批次。
- **INV-PERS-8**：恢复至多一次：过期未完成工具/Job 统一 cancelled，不重跑；已持久终态直接复用，不重复追加终态。
- **INV-PERS-9**：ephemeral 线程零持久行、不挂 storage 订阅、不进恢复，重启即消失、busy 归零。
- **INV-PERS-10**：优雅停机先 drain writer 把队列内批次全部落盘，再关闭线程、停止宿主/定时器并 join 执行池。

## 实现入口

- `agos-domain`（`Spec: docs/architecture/persistence.md`）：事件/ID/消息/共享段/逻辑历史与过滤纯函数、订阅契约。
- `agos-storage`（`Spec: docs/architecture/persistence.md`）：schema、writer、投影与 rebuild、段图加载/校验、恢复 DTO。
- 骨架阶段仅为模块占位；实现按 roadmap S1/S2 落地。

## 待定问题

- **Q-PERSIST-1**：共享段与归档记忆的物理清理/GC：v0 明确不做（append-only + tombstone + 磁盘线性）；未来按引用计数保护另行决策。
