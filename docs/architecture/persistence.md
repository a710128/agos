# 持久化、事件与恢复

状态：accepted（2027-01-02）

## 范围

负责：

- 领域事件模型：事件信封、`ThreadEventBatch`、`BotEventBatch`、`SegmentMeta`、全部 payload（含 special block 消息、核心执行账本 `thread.hook_executed`、Bot 插件注册事件 `bot.plugin_registered`/`bot.plugin_unregistered`）、durable/volatile 二分与订阅契约。
- `agos-domain::history` 的共享不可变段/链/逻辑视图数据结构（Thread 的可变 draft 属 [`threads.md`](threads.md)）。
- SQLite `event_log` 唯一真相、共享段表、fork 元数据、投影表、核心执行账本 `thread_hook_ledger`、核心自有状态表/投影、Bot 插件注册投影 `bot_plugins`、重建与恢复快照、段图校验、特殊块严格 codec/schema。
- 写入语义：同步入队、有界 FIFO writer、fail-stop degraded、append parent 校验、优雅停机 drain。
- 启动恢复的 storage 侧与固定序列（含旧 schema 拒绝、核心账本/核心状态/块同批原子恢复、插件业务数据不入 DB、错误上下文单一真相）。

不负责：

- Thread 状态机、lane、inbox、轻量 fork 语义与初始化事件（见 [`threads.md`](threads.md)）。
- 调度策略与重试等待（见 [`scheduler.md`](scheduler.md)）。
- 记忆文件存储（见 [`memory-store.md`](memory-store.md)）与模型投影（见 [`models.md`](models.md)）。
- 协议 wire 与订阅对账算法（见 [`protocol.md`](protocol.md)）。

## 领域事件模型

- ID 都是带前缀 UUIDv7 不透明字符串：`bot_`、`thr_`、`msg_`、`turn_`、`sub_`、`call_`、`subscription_`、`seg_`、`gat_`；生成经注入的 `IdGenerator`。
- `Message{id, thread_id, source, item_type, content: Vec<ContentBlock>, wake, dedup_key, metadata, created_at}`；`ContentBlock` 为 Text/ToolCall/ToolResult/Special；`Message::with_thread_id(viewer)` 用于共享前缀读取视图（存储与共享段保留源值）。special block 消息约束：`content` 恰为单个 `ContentBlock::Special`，禁止与 Text/ToolCall/ToolResult 混合、禁止 assistant special、`item_type=Some(Synthetic)`、`provenance != User`、核心 10 类 marker 与 kind/`format_version`/强类型 payload 匹配且 payload 非空；通用 `Plugin` 信封 `PluginBlockPayload{plugin_id, plugin_kind, body, data?}` 校验 `plugin_id`/`plugin_kind` token、非空净化 `body`、可选 canonical `data`（无 null/float、有界）、确定性 `<agos_plugin_{plugin_id}.{plugin_kind}.v{format_version}>` marker（规则与 body ≤128 KiB/data ≤64 KiB 上限见 [`plugins.md`](plugins.md)）、envelope `format_version` v0 仅 1 且不依赖插件注册表；特殊块随 `message.appended`/inbox 交付复用既有 `HistorySegment`/投影/重建/fork O(1) 共享前缀。
- `EventEnvelope{kind, bot_id, thread_id: Option<ThreadId>, created_at, payload}`：无事件级/线程级序号，无复制来源字段。
- `ThreadEventBatch{thread_id, segment: Option<SegmentMeta>, events}`：仅含 durable 事件的批次携带 `SegmentMeta{segment_id, parent_segment_id}`；纯 volatile 批次 `segment=None`。
- `BotEventBatch{bot_id, events}`：bot 事件信封 `thread_id=None`；`bot.created`/`bot.deleted` 由 kernel 的 bot 事件观察者以 `BotEventBatch` 直写同一全局 FIFO writer，不经 Thread 订阅、不进 thread 订阅流。
- **durable**（可落库/恢复/重建）：`thread.created/forked/hook_executed/core_state_updated/terminated/deleted`、`bot.created/deleted/plugin_registered/plugin_unregistered`、`inbox.enqueued/delivered/cancelled/delivery.changed`、`model.requested/responded/failed`、`message.appended`、`step.checkpointed`、`execution.interrupted`、`turn.resumed`、`tool.call.started/completed/failed`、`job.started/backgrounded/completed/wait_consumed`。
- **volatile**（仅实时流，永不落库）：`turn.started/block.started/text.delta/completed/failed`、`tool.progress` 等；历史查询只由 durable 事件派生。
- `tool.call.*` 无 waitability 字段；waitability 不持久化，按当前工具注册表分类（见 [`tools.md`](tools.md)）。
- `thread.forked{source_thread_id, prefix_head_segment_id: Option<SegmentId>, referenced_active_jobs: Vec<JobSnapshot>}`：只带活跃 Job 快照（无 output），不做全历史扫描。
- 共享段结构：`HistorySegment{id, owner_thread_id, parent: Option<Arc<HistorySegment>>, events: Arc<[EventEnvelope]>, messages: Arc<[Message]>}`，创建后不可变；`owner` 是产生该段的线程，也是前缀归属与 dedup 边界的真相。`LogicalHistory` 沿链老→新读取；`filter_history` 是唯一过滤纯函数。
- 订阅契约：`ThreadSubscriber{on_batch_published(&ThreadEventBatch)（同步 O(1) 入队，禁止 IO）; on_delivery(...)（异步单飞）}`。storage 的入队在 publish 同步点完成，写库仍异步。
- 领域类型定义在 `agos-domain`；storage 产出 DTO（`HistorySegmentDto`/`ThreadRestoreInput` 等），kernel 将 DTO 转为 `Arc` 段。

### 事件与共享类型 wire 形状

- ID 为带前缀小写 UUIDv7 字符串；`Timestamp` 为 Unix 毫秒整数；metadata/input/usage/result/data 等任意 JSON 值为普通 JSON。
- `EventEnvelope` JSON 为 `{kind, bot_id, thread_id, created_at, payload}`；`payload` 是具体事件 payload 对象且不重复 `kind`；bot 事件 `thread_id=null`。`EventPayload` 独立 serde 形状为 `{kind: "<事件名>", payload: {...}}`；`EventKind` 为封闭点分字符串集合；结构默认忽略未知字段（加性演进），Option 序列化为 null，缺失 Option/数组字段按 None/空数组容忍。
- `Message{id, thread_id, source, item_type, content, wake, dedup_key, metadata, created_at}`：`item_type` 为 `user|synthetic|null`；`MessageSource`/`Provenance` 为内部 tag `kind` 的 snake_case 枚举（provenance `model` 携带 `driver`/`model`，另有 `plugin` 携带 `plugin_id`）；`ContentBlock` 为内部 tag `type` 的 `text`/`tool_call`/`tool_result`/`special`（tool call `input` 为 JSON；special 为 `{type:"special",kind,marker,provenance,format_version,payload}`，`kind` 为封闭枚举：核心 10 类 + `Plugin`；核心 kind 的 `payload` 为按 kind 强类型对象，`Plugin` 的 `payload` 为 `{plugin_id, plugin_kind, body, data?}`；核心未知 kind/version/marker 不匹配/缺字段/多余字段/空 payload/混块一律 codec 拒绝；`Plugin` 信封校验 token/非空 body/canonical data/确定性 marker，但按 plugin_id/plugin_kind 通用校验且只接受 envelope `format_version=1`（不支持的版本拒绝；不要求插件已注册）；wire 加性演进只允许已知 kind 的 payload 可选字段或显式新增 kind/字段，客户端容错忽略未知版本/字段及未知旧 Plugin 块，服务端落盘严格校验信封但不依赖插件注册表）。`Message::with_thread_id(viewer)` 返回副本，原消息与共享段不变。
- `InboxItem{id, type: user|synthetic, delivery: steer|queue, wake, source, content, dedup_key, metadata, created_at}`；`metadata` 交付时带到 Message，仅附加信息不参与系统控制/去重/状态/selector/特殊块判断。
- 事件 payload 字段（结构体名 `<Event>Payload`；`message.appended` payload 直接为 Message）：
  - `bot.created{name?, priority, plugins: [BotPluginRegistration]}`（`BotPluginRegistration{plugin_id, version, config}`；初始插件注册记录，config 无 secret）、`bot.plugin_registered{plugin_id, version, config}`、`bot.plugin_unregistered{plugin_id}`、`bot.deleted{reason?}`；`thread.created{title?, parent_thread_id?, priority, origin: user|automated, created_by_plugin?: PluginId}`（`origin` 为不可变 `ThreadOrigin`，缺失/非法拒绝；`created_by_plugin` 为插件 owned task 归属，仅服务端事件流剥离，持久化与恢复保留）、`thread.forked{source_thread_id, prefix_head_segment_id?, referenced_active_jobs: [JobSnapshot]}`、`thread.hook_executed{scope, owner, stage, occurrence, outcome, block_ids}`（核心执行账本：`scope={kind:"thread"}|{kind:"root_turn",trigger_message_id}|{kind:"message",message_id}`；`owner={kind:"core",stage}|{kind:"plugin",plugin_id}`；`stage=ThreadInit|ForkInit|FirstModelRequest|RestartRecovery|TurnSettled|ThreadClosed|InboxDelivered`；`occurrence: u32` 核心定义；`outcome=Empty|Appended|GateProceed|GatePending|Observed|Failed` 核心派生；`block_ids` 同线程/同批消息引用按产生顺序；字段核心定义/严格校验、无任意插件 payload/正文/业务字段；仅核心 lane/core 写入，模型不可见、不暴露客户端/协议事件流；scope/target 合法性同 ledger 校验规则；与同批 block/核心状态同事务落盘）、`thread.core_state_updated{state: CoreThreadState}`（核心状态完整快照；`CoreThreadState{permissions?, tool_unavailable?, error_context_attached, restart_recovery}` 字段核心定义严格校验；`error_context_attached` 目标与 `restart_recovery` trigger 必须属于线程逻辑历史；仅核心 lane 写入、不进入 RPC/快照/客户端事件流）、`thread.terminated{reason?, cancelled_open_turns}`、`thread.deleted{reason?}`。
  - `inbox.enqueued{item}`、`inbox.delivered{inbox_id, item_type, message}`、`inbox.cancelled{inbox_id, reason: user|wait_consumed}`、`inbox.delivery.changed{inbox_id, delivery}`。
  - `model.requested{turn_id, trigger_message_id, reply_message_id, message_ids}`、`model.responded{turn_id, reply_message_id, content, finish_reason, usage?}`、`model.failed{turn_id, trigger_message_id, reply_message_id, error: TerminalErrorRef}`、`step.checkpointed{turn_id, reply_message_id, consumed_message_ids}`、`execution.interrupted{reason}`、`turn.resumed{trigger_message_id, attempt}`。
  - `tool.call.started{call_id, turn_id, reply_message_id, provider_call_id?, tool_name, input, idempotency_key, attempt}`、`tool.call.completed{call_id, status: ok|error, result?, error?, duration_ms}`、`tool.call.failed{call_id, error}`（均无 waitability）。
  - `job.started{job_id, call_id, turn_id, reply_message_id, tool_name, job_type, input, background, notification_id?, child_thread_id?}`、`job.backgrounded{job_id, notification_id}`、`job.completed{job_id, status, result?, output?, error?, timeout?, notification_suppressed_by_wait?}`、`job.wait_consumed{job_id, wait_call_ids, notification_id?}`。
  - volatile：`turn.started{turn_id, trigger_message_id, reply_message_id}`、`turn.block.started{turn_id, reply_message_id, block_index, block_type}`、`turn.text.delta{turn_id, reply_message_id, block_index, delta}`、`turn.completed{turn_id, reply_message_id, message, finish_reason, usage?}`、`turn.failed{turn_id, error}`、`tool.progress{call_id, message, data?}`。
- `TerminalErrorRef{agos_code?, message, retryable}`（持久化终态错误 `retryable=false`）；`JobSnapshot{job_id, call_id, tool_name, job_type, status, child_thread_id?}`（无 output）；`RootTurnKey{thread_id, trigger_message_id}`；`TaskTag` 为透明不透明字符串；`TurnOutcome = completed|failed|cancelled`；`TurnSettled` 为 `threads.md` 字段的引用型 JSON（含 `origin: user|automated`）；`ThreadOrigin = user|automated`。
- 批次 helper：`ThreadEventBatch::new_durable(thread_id, SegmentMeta, events)` 要求至少一个 durable 事件且携带 `SegmentMeta`；`new_volatile` 要求纯 volatile 且 `segment=None`；`validate` 与反序列化执行同一校验（segment 与 durable/volatile 匹配、envelope kind 与 payload 一致、线程事件 thread_id 与批次一致、bot 事件不得进入线程批次）。`BotEventBatch::new/validate` 要求信封 `thread_id=None`、kind 为 `bot.created/deleted/plugin_registered/plugin_unregistered` 且 `bot_id` 与批次一致。订阅契约 `ThreadSubscriber{on_batch_published(&ThreadEventBatch), on_delivery(&ThreadEventDelivery)}`；`ThreadEventDelivery{subscription_id, batch}`。
- 共享历史与恢复 DTO：`HistorySegment::append_child(&parent, id, owner, events, messages)` 只分配新段并以 Arc 共享 parent/前缀；`LogicalHistory::from_head` 沿 parent 链收集段引用后老→新迭代，不复制前缀。`HistoryQuery{after_message_id?, message_id?, turn_id?, char_offset=0, max_chars?, limit?}`；`HistoryPage{messages, has_more, next_after_message_id?, char_offset, total_chars, next_char_offset?, text}`；`HistorySnapshot{thread_id, page}`；`HistorySegmentDto{segment_id, owner_thread_id, parent_segment_id?, events, messages}`；`ThreadRestoreInput{bot_id, thread_id, head_segment_id?, fork?: ForkRestore{source_thread_id, prefix_head_segment_id?, init_segment_id}, core_ledger: CoreHookLedgerSnapshot, core_state: CoreThreadStateSnapshot}`（无通用状态快照；插件业务数据不入恢复 DTO）。
- `filter_history(&LogicalHistory, &HistoryQuery)` 是唯一过滤纯函数：先按 `turn_id`（turn 作用域事件关联的消息：`model.requested/responded/failed`、`step.checkpointed`、`tool.call.started`、`job.started` 及对应 tool call 块）与 `message_id` 过滤，再按 `after_message_id` 跳过至该消息（含）之后，再按 `limit` 截页；`text` 为页内**普通 Text 块**按顺序以换行连接的字符窗口（special block 不以 user 正文进入 `text` 窗口，但在 `messages[].content` 中保留结构化 `type:"special"` 块）；不做 Bot/权限校验。

## 存储 schema（v0 一步到位）

```sql
schema_meta(key PK, value)                    -- schema_version = 5（P1b 核心账本/核心状态/插件注册投影 + Plugin 信封块；旧 schema 一律拒绝）
event_log(seq PK, kind, bot_id, thread_id NULL, payload TEXT, created_at,
  segment_id NULL, segment_parent_id NULL)
  INDEX (segment_id); INDEX (thread_id, seq); INDEX (bot_id, seq); append-only triggers
history_segments(segment_id PK, owner_thread_id, parent_segment_id NULL,
  first_seq, last_seq, created_seq, CHECK(last_seq >= first_seq))
forks(thread_id PK, source_thread_id, prefix_head_segment_id NULL, init_segment_id,
  payload_json, created_seq)
threads(id PK, bot_id, title NULL, parent_thread_id NULL, priority,
  origin CHECK(origin IN ('user','automated')), status, head_segment_id NULL,
  created_at, created_seq, tombstone_reason NULL)
thread_hook_ledger(thread_id, scope_kind, scope_id, owner_kind, owner_id, stage, occurrence, outcome, block_ids_json,
  PRIMARY KEY(thread_id, scope_kind, scope_id, owner_kind, owner_id, stage, occurrence),
  CHECK scope/owner/stage/outcome/block_ids 核心严格规则)  -- 核心执行账本，仅核心写入；与 block/核心状态同批原子
thread_core_state(thread_id PK, core_state_json, CHECK 核心自有 schema)  -- 核心自有结构化状态（权限/工具失效/错误上下文/重启计数等；非通用插件 KV）
bots(id PK, name NULL, priority, status, created_at, created_seq)
bot_plugins(bot_id, plugin_id, version_major, version_minor, version_patch, config_json, registered_seq,
  PRIMARY KEY(bot_id, plugin_id))  -- Bot 插件注册投影（来自 bot.created/plugin_registered/unregistered；配置无 secret）
messages(id PK, thread_id, message_json, item_type NULL, wake, dedup_key, created_at, first_seq,
  UNIQUE(thread_id, dedup_key)); thread_history(thread_id, seq, message_id, PK(thread_id,seq))
inbox_items(id PK, thread_id, item_type, delivery, wake, item_json, dedup_key, created_at,
  enqueue_seq, UNIQUE(thread_id, dedup_key))
model_requests/checkpoints/turn_resumes/execution_interruptions/wake_signals(seq PK, ...);
model_responses(seq PK, ...); turns(thread_id, turn_id, ..., history_only, PK(thread_id,turn_id))
tool_calls(thread_id, call_id, bot_id, ..., status, ..., history_only, PK(thread_id,call_id),
  partial UNIQUE(bot_id, idempotency_key) WHERE history_only=0)
background_jobs(job_id PK, ..., notification_id UNIQUE, notification_state, ...);
job_wait_consumed(job_id PK, seq, thread_id, wait_call_ids_json, notification_id NULL);
tool_idempotency(bot_id, idem_key, tool_name, canonical_arguments, outcome_json, PK(bot_id, idem_key))
```

- `event_log` 是唯一真相（append-only）；`history_segments` 与全部投影（`thread_hook_ledger`/`thread_core_state`/`bot_plugins`/special block 消息）都可由 `event_log` 重建。storage 内部全局 `seq` 只用于落库顺序/索引，不进入事件、协议或恢复语义；`messages.message_json` 与 `event_log.payload` 存稳定 JSON 文本。核心 DB 不含插件业务数据/通用插件表/任意插件 JSON 状态；插件数据只在 `(Bot,plugin)` 目录。
- 旧版本数据目录/未知或不可解析的 `schema_version` 以 `StorageError::UnsupportedSchema{found: Option<String>, expected}` 显式拒绝并提示新建数据目录（保留原始 found 文本）；不做 schema 迁移兼容。当前 v0 schema version 为 `5`（P1b）：在 P1a `thread_hook_ledger` + `thread_core_state` + `bot_plugins` 基础上加入通用 `Plugin` 信封块严格 codec/校验，旧 schema 4 及更早一律拒绝启动并提示新建；`thread.created.origin` 与 `created_by_plugin` 经投影写入 `threads`，rebuild 从 `event_log` 重放保留；`ThreadRecord`/`get_thread`/`list_threads` 暴露 `origin` 与核心状态/账本查询；memory 插件 `state.json` schema 由插件自管，旧 schema/损坏仅该插件 `Degraded`，见 [`memory-store.md`](memory-store.md)。
- 投影允许孤儿 terminal 行：仅 fork init 收尾的 `tool.call.failed`/`model.failed`/`step.checkpointed` 在 `tool_calls`/`turns`/`checkpoints` 中标 `history_only=1`（可无 started/requested），保留为历史呈现行、不参与活跃恢复、不触发唯一性冲突；非 fork init 流中无对应 requested/started 的 terminal（含 `model.failed`/`tool.call.failed`/`step.checkpointed`）整批拒绝且零行；普通终态重复追加仍冲突拒绝。

### 存储 API、错误与诊断

- `Storage::open(path)` / `open_with_options(path, StorageOptions{queue_capacity=4096, manual_writer=false})` / `open_in_memory*`；`schema_version()`、`counts()`、`list_bots/get_bot/list_threads/get_thread/list_forks`、`list_bot_plugins/get_bot_plugin`（插件注册投影只读）；`Storage::handle() -> StorageHandle`（Clone，供 server 适配器）提供 `idempotency_lookup`/`put_idempotency` 与 `tool_ledger_rows`（由 `background_jobs`/`tool_calls` 投影合成 tools 恢复 opaque 行与精确 `notification_state`，不新增事件真相）；核心账本/核心状态只经核心 lane 写入，插件无 storage/DB 句柄。
- 同步入队：`StorageEnqueueHandle`（`Storage::enqueue_handle()`，Clone）与 `Storage::enqueue_thread(ThreadEventBatch)` / `enqueue_bot(BotEventBatch)` 返回 `EnqueueOutcome{Accepted|DroppedDegraded|DroppedQueueFull}`；关闭后（含已 degraded 的线程/bot）一律先返回 `StorageError::Closed`；纯 volatile 批次以 `StorageError::VolatileBatchNotPersisted` 拒绝（混合批仅落 durable 事件）。
- writer 接口：`flush()` barrier（后台 writer 处于 paused 时立即返回 `StorageError::WriterPaused`，不永久阻塞；manual 模式由调用线程 step drain）；`shutdown()` drain 后停止并 join；`pause_writer()/resume_writer()`；`manual_writer=true` 时无后台线程，用 `writer_step()` 单步（返回 `StepOutcome{item_id,outcome}`，`WriteOutcome{Persisted|Failed(StorageError)|DroppedDegraded|Empty}`）与 `flush()` 同步 drain。`Drop` 安全不 panic：后台模式 best-effort drain 后 join；manual 模式丢弃未处理队列（测试崩溃模拟语义）。
- 故障注入（测试支持，稳定 API）：`inject_write_failure()` / `inject_write_failure_nth(n)` 使第 n 个到达 commit 的批次在提交前失败并整批回滚；`fault_pending()`。
- 诊断：`diagnostics() -> DiagnosticsSnapshot{degraded_threads, degraded_bots, failed_batches, dropped_batches, queued_batches, queue_capacity, processed_batches, last_error: Option<Diagnostic>, recent}`；`Diagnostic{sequence, thread_id?, bot_id?, kind: WriteFailed|QueueFull|DegradedDrop, message}`；`is_thread_degraded/is_bot_degraded`。诊断仅进程内状态，不持久化。
- `StorageError` 主要变体：`Sqlite/Json/Batch/InvalidEvent/Conflict/ForkValidation/NotFound{entity,id}/UnsupportedSchema{found,expected}/VolatileBatchNotPersisted/CorruptHistory{thread_id?,segment_id?,reason}/Closed/WriterPaused/LockPoisoned/InjectedFault`；写失败批次整批回滚并附诊断。

### 投影与恢复快照接口

- 读查询（`ThreadRecord` 含 `origin`/核心状态摘要/账本只读视图，不再有通用状态快照）：`thread_history(thread_id)`（段链顺序、共享前缀以 viewer `with_thread_id` 视图返回、special block（核心 10 类与 Plugin 信封）以结构化 `content` 返回、未知/旧 Plugin 块通用可读）、`thread_history_page(thread_id, &HistoryQuery)`（复用 domain `filter_history`，`text` 仅普通 Text）、`message_projections(thread_id)`/`thread_terminal_error`（仅返回持久消息与终态错误事件摘要；**不提供第二条平行错误上下文注记算法**；`ErrorContext` 以 canonical special block 与核心状态为唯一真相，旧的 `MessageProjection.error_context`/`error_context_for_message` 平行投影已删除且不重算）、`tool_calls_query(&ToolCallQuery)`、`background_jobs_query(&BackgroundJobQuery)`、`job_wait_consumed(thread_id)`、`thread_hook_ledger(thread_id)`/`hook_ledger_query`（只读核心账本，按 owner/stage/scope 过滤；插件只见自己记录）、`thread_history`/`thread_history_page` 结构化透传 Plugin 信封（未知 `plugin_id`/`plugin_kind` 旧块通用可读），kernel `PluginHost::own_blocks` 从只读历史解析本插件 Plugin 块视图。
- `load_history_graph() -> HistoryGraph{segments: Vec<HistorySegmentDto>}`：先验证段图再按 parent-first 拓扑顺序一次加载（O(唯一事件/消息)）；DTO 保留源 `Message.thread_id` 与源 payload，不复制前缀。校验项：所有 parent 存在、无环、每个 owner 的 own 段单线且 head 一致、fork init segment parent == `prefix_head_segment_id` 且归属/链正确、source 同 bot、每段事件行覆盖 `first_seq..last_seq` 且行数等于区间跨度（无中间缺行）、special block 消息边界约束（单块/不混合/非 assistant/synthetic/核心 kind-marker-version-payload 合法/Plugin 信封 `plugin_id`/`plugin_kind`/非空净化 body/canonical data/确定性 marker 合法/provenance 非 user/无空块）、核心账本 `thread_hook_ledger` 行严格校验（scope/owner/stage/outcome 枚举、occurrence、scope 目标属于该 Thread 逻辑历史 own 或共享前缀、悬挂/跨线程目标拒绝、`block_ids` 为同线程已存在或本次 fork init 同批消息引用按序、once key 不重复、无任意 plugin payload/正文/业务字段字段）、`bot_plugins` 投影与 `bot.created/plugin_registered/plugin_unregistered` 事件一致（plugin id 合法、version/config 可解析）；任何不符合返回 `CorruptHistory`（带 thread/segment 诊断），查询悬挂 parent/段缺失/范围不符同样 fail-closed。
- `rebuild_projections() -> RebuildReport{events_replayed, segments_rebuilt}`：仅凭 `event_log` 在单事务内重建 `history_segments` 与全部投影（含 `thread_hook_ledger`/`thread_core_state`/`bot_plugins`/special block 消息，含 `Plugin` 块）；按段 parent 拓扑顺序重放（不依赖全局 seq 大小），幂等；缺段/坏 payload/核心块/Plugin 块非法/账本或核心状态非法/范围不符 fail-closed 并回滚保持原投影。
- `thread_restore_input(thread_id) -> ThreadRestoreInput{bot_id, thread_id, head_segment_id?, fork?, core_ledger, core_state}`；`thread_recovery_snapshot(thread_id)` 只返回 own 状态行（`events`/`messages` 仅 own 段、不含/不复制共享前缀；`pending_inbox`、`tool_calls` 仅非 history-only、`jobs`、`job_wait_consumed`、`turns`/`checkpoints` 带 `history_only` 标记、`resume_counts`、`terminal_error` own 摘要、`logical_terminal_error` 仅摘要、`interrupted_suspended`、`steer_changed_inbox_ids`、`core_ledger`/`core_state`（核心自有结构）、`fork: Option<ForkRestore>`；无通用状态快照、无插件业务数据）。kernel 据此构造 `ThreadRestoreInput` 与恢复状态，`Thread::restore` 只消费 own 快照与共享图 head 引用；fork 继承核心规则允许的 Thread-scope 账本/核心状态（RootTurn/Message 不继承），fork init 批只写 Thread-scope 账本记录（核心继承项与 `ForkInit`，scope=Thread、`thread_id` 为 fork 线程本身、块引用指向共享前缀或同批 fork own 消息），不写 RootTurn/Message 账本、不复制插件目录；恢复从持久核心账本/核心状态/历史块重建，尾部丢失时旧账本保留并重算一次且不重复已持久块；恢复当前 root 使用 effective original trigger；`ErrorContext` 只从 canonical 块 + 核心状态读取，不再双算；插件数据损坏由插件 `open` 返回 `Degraded`，不进入核心恢复 DTO。

## 写入语义

1. **同步 publish 入队**：Thread publish 时同步把批次 push 进 storage writer 内存队列（O(1)，无 SQLite IO、不等落盘，best-effort 契约）。同一 lane 内源前缀批次必先于其 fork init 批次进入**全局 FIFO writer**；observation hook 运行、封存至同步 publish 入队完成前拒绝 capture/fork（含 `capture_fork_point`/`spawn_task_thread_at`/`create_fork_from_point`；`point.head` 须与已提交 head 一致且 ptr 命中已提交链），fork 只基于 publish 同步入队后的已发布 committed 段（durable/ephemeral 同样不得引用旧预览段；源无注册 observation hook 的 stage 不建预览/fence），从路径上消除 fork init 先于源前缀批或悬挂 parent 的窗口；bot 事件以 `BotEventBatch` 直写同一队列。
2. **有界队列**：writer 队列上限默认 4096 批；满时丢整批并记诊断计数，同时按第 3 条把该线程置 degraded。已在该线程缺口前入队的批次仍可落盘；缺口批次及之后批次不再持久化。
3. **运行期写失败 = fail-stop degraded**：任一批次写 SQLite 失败后该线程持久化进入 degraded：失败批次整批回滚，该线程后续（含已入队但序号在失败批次之后）批次一律诊断后丢弃、停止持久化；进程继续以内存语义服务；重启后该线程回到最后成功持久化的批。禁止跳过失败批次继续写后续（否则段链断裂、恢复图校验整库拒启）。bot 事件写失败按 bot 级 degraded（只阻止该 bot 后续 `BotEventBatch`，不影响其线程批次）；队列满丢弃的 bot 批同样按 bot 级处理。其他线程/其他 bot 不受影响。
4. **append 校验**：含 `thread.forked` 的 fork init 批次必须以 `thread.created` 开头且 `thread.forked` 必须位于第二事件（`index 1`）、`parent_thread_id == source_thread_id`、只有一个 `thread.forked`、`segment.parent == prefix_head_segment_id`，且除 `thread.created`/`thread.forked` 外所有 `thread.hook_executed` 逐条满足 Thread scope + ThreadInit/ForkInit（在 `thread.forked` 之前插入 ledger 也被拒绝）；若 `prefix_head` 为 `Some(parent)` 则该段必须已存在、`owner == source_thread_id`、同 bot、且源线程存在并位于源链；缺父/owner 不符/不同 bot/形状不符整批拒绝并诊断，绝不悬挂 fork（无 parent 的 fork init 在源已有 head 时拒绝）。普通批次：新线程首段 parent 必须为 `None` 且首事件为 `thread.created`；已有线程 parent 必须等于当前 `threads.head_segment_id`、不得重复 `thread.created`；不满足整批回滚。`TurnSettled`/`ThreadClosed`/`InboxDelivered` observation 账本不设独立批：storage 拒绝只含 observation 账本记录且没有任何非账本 durable 事件的批次（含活跃线程、terminated/deleted 线程与 deleted Bot；无独立 observation 批窗口），只接受与对应终态/关闭/交付事件合并的同一 durable 批（`thread.terminated`/`thread.deleted` 与 close-observation 合并批按终态事件 kind 校验并整批原子；turn settle/delivery 合并批按普通消息/事件批次校验）；terminated/deleted 线程或 deleted Bot 上其他 `thread.hook_executed`（如 FirstModelRequest/RestartRecovery/ForkInit）及普通消息事件一律拒绝并整批回滚。
5. **优雅停机**：`flush()` barrier 等待已入队批次处理完（后台 paused 时返回 `WriterPaused`）；`shutdown()` 先 drain writer（队列内批次全部落盘）再关 writer 线程（随后 kernel 关宿主/join 执行池），正常停机不丢批次；关闭后入队一律返回 `Closed`。
6. **fork init 收尾与核心账本继承**：不改变活跃 ledger；无 started/requested 的 terminal 事件只允许出现在 fork init 内并按 `history_only` 孤儿规则保留，rebuild 同样处理；非 fork init 流的孤儿 terminal 整批拒绝。fork init 的 `ForkHint`/`BackgroundTaskSnapshot`/`UnfinishedToolCalls`/`ToolPermissions`/`ToolUnavailable` 核心块各以单块 special block 消息经 `message.appended`/`inbox.delivered`（ForkHint synthetic/wake=false 直接插入消息行，不要求 pending inbox 行）写入 init 段；随后写入插件 `ForkInit` 提案的 Plugin 块/允许核心块（同批校验）；init 段同时按核心规则写入继承的 Thread-scope 核心账本记录（当前 `ThreadInit` 等继承项；`ForkInit`/`ThreadClosed` fork-local 不继承；RootTurn/Message 不继承）、核心自有状态继承与 `ForkInit` 的 Thread-scope `thread.hook_executed` 记录（每被调用插件一条，含 Empty/Failed），全部与 init 块同事务；fork init 批中只允许 Thread-scope 账本记录（`scope=Thread`、`thread_id`=fork 线程、块引用指向共享前缀已存在块或同批消息），不写 RootTurn/Message scope，不复制插件业务目录/插件 state 快照；`thread.forked` 事件不产生模型消息。普通新线程 init 由核心初始化核心自有状态（不写 `memory.last_memory_revision` 等插件键）；插件自定义基线/同步位置写在 `(Bot,plugin)` 目录并由历史推导。`job.started` 必须引用同线程活动 tool call 且 turn/reply/tool_name 一致。
- **special block 与核心账本/核心状态原子批**：lane 在边界接受的 core/Plugin block 消息（`message.appended`/inbox）、对应核心执行账本 `thread.hook_executed`（每个被调用插件一条，含 Empty/Failed；once stage 即使空结果也记录）与必要核心自有状态（权限/ToolUnavailable/ErrorContext/Restart 等结构化字段）必须在同一 durable `ThreadEventBatch`/同一段内提交/落盘/广播；存储事务全有或全无，rebuild 重放一致；末尾批次丢失（崩溃或 degraded）时恢复保留旧核心账本/核心状态，下一次边界按旧账本重算一次且不重复已持久块；失败批次整批回滚，禁止只落块、只落账本或只落核心状态。`thread.hook_executed` 只允许线程 own 批/init 批/恢复批，以及仅与终态/关闭/交付事件合并且拒收独立 observation 批的 `TurnSettled`/`ThreadClosed`/`InboxDelivered` observation 账本（活跃/terminated/deleted 线程或 deleted Bot 按上条校验）；observation hook/ledger 在封批前完成并与对应终态/关闭/交付事件同一 durable 批原子写入；shared 前缀不进入活跃账本（fork init 继承记录显式写入 fork init 批）；terminated/deleted 线程或 deleted Bot 拒绝其他任何账本 stage（非 close-observation 批次整批拒绝）；RootTurn/Message scope 目标在 append 投影时即校验属于该 Thread 逻辑历史（own 或共享前缀；`ThreadInit`/`ForkInit` 只允许 Thread scope），悬挂/不存在/跨线程目标整批拒绝并触发 graph/query/restore/rebuild fail-closed；once key 不重复写入；核心账本/核心状态字段严格校验、无任意插件 JSON；v0 无清理/压缩/GC，不静默删除；未来压缩/GC 必须与 canonical 历史/块统一处理并修订 [`plugins.md`](plugins.md)/本规范。插件可写业务数据只在 `(Bot,plugin)` 目录，不入核心事务。
7. **逻辑顺序一律按段链**：段内按落库 `seq`，跨段按 parent 链；error-context 定位、next-user 定位等一切顺序比较使用段链顺序，不使用全局 `seq`，不假设源前缀与 fork own 段的全局 `seq` 大小关系。

## 恢复与启动（固定序列）

1. 打开并校验 storage（新 schema；旧目录显式拒绝启动提示新建）；必要时 rebuild 投影。
2. `load_history_graph()` 先校验后一次加载共享段图（O(总唯一事件)，全量常驻内存是 v0 已知规模限制；后续方向为按 own head 懒解析 parent 链 + LRU）。段缺失/事件范围不符/环/own 段不单线/head 不符/fork 前缀不符/owner 不符/核心账本或核心状态或 Plugin 信封非法 → **fail-closed 显式 `CorruptHistory` 拒绝启动**，不静默空、截断或错序。
3. 读 bots/threads 拓扑（父先子）与 Bot 插件注册记录/投影 `bot_plugins`；校验注册记录（plugin id/version/config 格式）后建 `BotDirectory`。
4. 每 Active Bot 按工厂序 `PluginFactory::open(Create/Restore, PluginOpenCtx)`（注册/版本/config/核心契约/静态非法 fail-closed；插件业务数据损坏/旧 schema 返回 `Degraded` 仅该插件降级不阻断核心/其他插件/线程）；加载静态 `system_sections`/`tool_source`/manifest（同 Bot 同 generation 全线程同字节）。
5. durable Thread `Thread::restore`（own 状态 + head 引用 + 核心账本/核心状态；不加载不复制前缀）→ 挂订阅/注册 → 执行 `Restoring` lifecycle 重建各插件 hooks（失败 fail-closed）；共享段图含 canonical 核心 10 类/Plugin 块约束校验；错误上下文仅从 canonical `ErrorContext` 块与核心状态读取（无平行投影）。
6. bot 收敛计划：先对 tombstone 后代执行 terminate/delete（这些不进入 recover）。
7. 其余 `Thread::recover`（只扫 own 段）：过期未完成统一 cancelled（at-most-once）、未终态 Job 按通知矩阵取消/补 `wake=false`、顶层用户 Root Thread 未终止 turn 续跑 ≤10 次、超限 `resume_exhausted`；已注册插件 `RestartRecovery` 提案随清理批同事务写入并按核心 recovery occurrence once；子线程/内部任务/detached/history_only 不自动恢复。
8. flush 恢复/收敛写入后，插件 `startup()`（工厂序）对账自己目录/pending、重建 ephemeral owned tasks/timer、载 pending 入队、重挂 tidy（失败 fail-closed，插件内部降级只影响自己）；插件按只读历史/`own_blocks`/`hook_ledger`/自己目录幂等对账（块已持久目录旧→upsert；目录超前块未持久→按历史重算/补发不跳过）。
9. 重建可运行集 → flush 校验无 failed/dropped 批次 → 对 root 恢复 pending wake → `recovery_done` → 绑定 socket。

崩溃语义：未落盘批次丢失可接受；fork 元数据与源前缀的落盘顺序由同步入队 + append parent 校验保证（无悬挂 fork；fork init 已落而源前缀永久缺失 = 数据损坏 fail-closed）；ephemeral 重启即消失、busy 归零；删除/终止在重启后按 tombstone 继续到终态。S9 崩溃矩阵：special block+核心 `thread.hook_executed` 账本+核心状态同批原子（批前/后崩溃未落盘批次丢失不重复已持久块/账本；旧账本重算一次；只落块或只落账本/状态的撕裂被事务整批拒绝）、wake sync 后 gate pending 期间崩溃（已持久块保留、不靠状态不重复）、`FirstModelRequest`/`RestartRecovery` occurrence once 重启重入跳过、fork init 核心块/插件 ForkInit 块/继承 Thread-scope 账本/核心状态与共享前缀落盘顺序（RootTurn/Message 不继承）、重启恢复 `RestartNotice`/`ToolUnavailable` 去重、插件目录崩溃窗口（块持久目录旧、目录超前块未写、目录损坏 `Degraded`）、动态注册/注销/swap 崩溃无半注册、旧 schema 数据目录拒绝、storage degraded 丢未落盘批次后恢复回到最后成功批并按旧账本重算。

## 约束

- **INV-DOM-1**：事件信封、批次与 payload 不含任何事件级或线程级序号字段；storage 内部 `seq` 不得进入事件、协议或恢复语义。
- **INV-DOM-2**：`SegmentMeta` 是唯一边界描述（不透明 `seg_` ID）；仅含 durable 事件的批次携带它，纯 volatile 批次为 None。
- **INV-DOM-3**：事件严格二分 durable/volatile；volatile 永不落库，历史查询只由 durable 事件派生。
- **INV-DOM-4**：`tool.call.*` 事件与 `tool_calls` 投影无 waitability 字段；waitability 只按当前注册表分类。
- **INV-DOM-5**：bot 事件仅经 `BotEventBatch`（信封 `thread_id=None`）写入同一全局 FIFO writer，不经 Thread 订阅、不进 thread 订阅流；含 `bot.created/deleted/plugin_registered/plugin_unregistered`。
- **INV-PERS-1**：事件与其共享段同批原子落库：一个批次的 durable 事件与 `history_segments` 行在同一 SQLite 事务内全有或全无；special block 消息（`message.appended`/inbox）、核心 `thread.hook_executed` 账本/`thread_hook_ledger` 投影与必要核心状态同事务全有或全无，禁止只落其一；observation hook（TurnSettled/ThreadClosed/InboxDelivered）ledger 与对应终态/关闭/交付事件同批原子、不可拆分；只含 observation 账本且无任何非账本 durable 事件的批次整批拒绝。
- **INV-PERS-2**：发布不等落盘：publish 同步入队 O(1)，写库异步；writer 为全局 FIFO 有界队列（默认 4096 批），满则丢整批并记诊断。
- **INV-PERS-3**：含 fork init 的批次若 `segment.parent` 不存在、`owner != source_thread_id` 或不同 bot，整批拒绝并诊断，绝不悬挂 fork；普通批次 parent 必须是该线程当前 own head；fork init 批只允许 Thread-scope 核心账本记录（核心继承项与 `ForkInit`，fork-local 项不继承），RootTurn/Message 账本不继承/不写入，块引用必须位于共享前缀或同批 fork own 消息。
- **INV-PERS-4**：全部投影（含 `thread_hook_ledger`、`thread_core_state`、`bot_plugins`、核心 10 类与 Plugin 块消息）与共享段图可由 `event_log` 重建；`event_log` 是唯一真相，不依赖旁路状态或插件业务目录。
- **INV-PERS-5**：逻辑顺序等于段链顺序（段内落库 `seq`、跨段 parent 链）；任何顺序比较不得使用全局 `seq`。
- **INV-PERS-6**：恢复段图 fail-closed：段缺失、环、own 段不单线、owner 不符、special block/Plugin 信封非法、核心账本 scope/owner/stage/occurrence/outcome/block_ids 非法、once key 重复、scope 目标悬挂/跨线程/越权、`bot_plugins` 与事件不一致时显式报错拒绝启动，不静默空/截断/错序。
- **INV-PERS-7**：任一批次写失败或队列满丢弃后，该线程持久化进入 degraded（fail-stop）：后续批次诊断丢弃，禁止跳过失败批次继续写；重启回到最后成功批次。
- **INV-PERS-8**：恢复至多一次：过期未完成工具/Job 统一 cancelled，不重跑；已持久终态直接复用，不重复追加终态；恢复不重复追加已持久 special block/Plugin 块（重启/恢复通知、工具失效、错误上下文、memory 等）；`RestartRecovery` 按核心 recovery occurrence once、`FirstModelRequest` 每 RootTurn once；重启仅必要 `RestartNotice`/`ToolUnavailable` 与注册插件提案，不伪造额外快照；插件 owned tasks 由插件 `startup()` 从自己目录 pending 幂等重建，不依赖核心行。
- **INV-PERS-9**：ephemeral 线程零持久行、不挂 storage 订阅、不进恢复，重启即消失、busy 归零；owned task 同样不落核心行，插件目录自管 pending/重建。
- **INV-PERS-10**：优雅停机先 drain writer 把队列内批次全部落盘，再关闭线程、停止宿主/定时器并 join 执行池。
- **INV-PERS-11**：special block 存储与 schema：`ContentBlock::Special` 严格编解码（封闭核心 10 类 + 通用 `Plugin` 信封；核心 marker/kind 匹配/format_version/强类型 payload 必填非空/provenance 非 user；Plugin `plugin_id`/`plugin_kind` token、非空净化 body ≤128 KiB、canonical data ≤64 KiB、确定性 `<agos_plugin_{plugin_id}.{plugin_kind}.v{format_version}>` marker、envelope `format_version` v0 仅 1 且不依赖插件注册表；单消息恰一块不混合/非 assistant/synthetic）；storage schema 显式 bump（当前 schema 5；旧 schema 4 及更早一律拒绝启动并提示新建；memory 插件数据旧 schema 由插件 `Degraded`）；rebuild/load_history_graph 校验特殊块/Plugin 信封约束 fail-closed；恢复/重放不丢块、不重复块、不改旧块；未知/禁用/缺失插件的未知 plugin_id/plugin_kind 合法旧 Plugin 块仍通用可读；不支持的 envelope 版本服务端拒绝、客户端容错忽略；事件 payload/RPC/CLI 不泄漏内部字段（无磁盘路径/key/内部 seq/核心账本/核心状态/插件目录）。
- **INV-PERS-12**：核心执行账本/核心状态与错误上下文单一真相：仅核心自有结构入 DB；`thread.hook_executed`/`thread_hook_ledger` 字段核心定义严格校验（scope Thread/RootTurn{trigger}/Message{message_id}、owner Core/Plugin、stage/occurrence/outcome 枚举、block_ids 同线程已存在/同批引用、once key 唯一、无任意插件 payload/正文/业务字段），仅核心 lane/core 写入，插件只读自己记录；`thread_core_state`（`permissions`/`tool_unavailable`/`error_context_attached`/`restart_recovery` 字段）核心代码维护、严格 schema、非通用插件 KV；无通用插件状态表/事件或插件 key-value 存储（已删除，不保留双轨）；Thread scope 账本/核心状态 fork 继承（`ForkInit`/`ThreadClosed` fork-local，RootTurn/Message 不继承；`ThreadInit`/`ForkInit` 只允许 Thread scope），RootTurn/Message scope 目标属于该 Thread 逻辑历史（own 或共享前缀；悬挂/不存在/跨线程拒绝），lane 与 storage append/graph/query/restore/rebuild 校验一致；块/账本/核心状态同 durable 批原子、恢复/重建一致，尾部丢失按旧账本重算一次不重复；`ErrorContext` 以 canonical special block + 核心状态为唯一真相，旧 `MessageProjection.error_context` 平行计算已删除，不再第二条算法重算；插件业务数据不入 DB（只在 `(Bot,plugin)` 目录）。

## 实现入口

- `agos-domain`（`Spec: docs/architecture/persistence.md`）：事件/ID/消息/共享段/逻辑历史与过滤纯函数、订阅契约；核心账本类型/事件 payload、Bot 插件注册事件（P1a）与 `SpecialKind::Plugin`/`PluginBlockPayload` 严格信封（P1b）均已落地。
- `agos-storage`（`Spec: docs/architecture/persistence.md`）：schema/初始化、同步入队句柄与全局 FIFO writer、write-step/fault 注入、fail-stop 诊断、投影与 rebuild、段图加载/校验、恢复快照与只读查询；S2 已实现。
- `agos-domain` 事件/共享类型与 `agos-storage` 存储面已按 S1/S2 落地；S6b 增加 `tool_idempotency` 表、`StorageHandle` 只读/幂等适配接口与 fork init hint 直达消息行规则，恢复装配由 kernel/server 接线；S8 增加 `ContentBlock::Special` 严格 codec、special block 消息投影/filter_history 结构化返回、错误上下文单一真相收敛与崩溃矩阵用例；P1a 已按 [`plugins.md`](plugins.md)/[`../roadmap.md`](../roadmap.md) 落地 `thread_hook_ledger`/核心状态/`bot_plugins` 与 schema 4，删除旧通用状态表/事件并拒绝旧 schema；P1b 落地 Plugin 块严格 envelope（schema 5、旧 schema 4 及更早拒绝、未知插件旧块通用可读），P2/P3 完成插件迁移与验收。

## 待定问题

- **Q-PERSIST-1**：共享段与归档记忆的物理清理/GC：v0 明确不做（append-only + tombstone + 磁盘线性）；未来按引用计数保护另行决策。
