# 术语表

本表定义全项目统一术语与关键英文/缩写术语；标准技术名称（JSON、RPC、SQLite、UTF-8 等）按业界通用含义使用。机制细节见各术语指向的规范文档。当前阶段为 P0（文档、骨架与门禁），行为按 [`roadmap.md`](roadmap.md) 的 S1–S7 落地。

| 术语 | 定义 |
|---|---|
| Agos | 本项目的 Agent OS 内核及其服务端实现，替代传统 Agent 框架。 |
| Kernel（内核） | 必须由系统统一保证的最小能力集合；实现上 `agos-kernel` 是 L1 薄编排层，见 [`architecture/kernel.md`](architecture/kernel.md)。 |
| L0 / L1 / L2 分层 | L0 纯能力库（domain/model/scheduler/thread/storage/runtime-host）；L1 只有薄 kernel 与 bot；L2 是 tools/model-rig/protocol/server/cli 与测试 crate；依赖只向下，见 [`architecture/repository.md`](architecture/repository.md)。 |
| Composition root（组合根） | L2 的具体装配入口：`agos-server` 是产品组合根；`agos-memory-bench` 是测试第二组合根（仅替换 memory 与 eval driver）。 |
| Userland（用户态） | 内核之外的功能，以客户端或独立进程运行。 |
| Server（服务端） | 长期运行、持有全部持久状态的 Agos 内核进程。 |
| Client（客户端） | 连接 Server 的外部程序，例如 CLI、渠道适配器、MCP 适配器。 |
| Bot | Agent 身份与记忆边界：拥有独立身份、priority（0–255，默认 128）、记忆命名空间与 Thread 所有权树。 |
| Thread（线程） | Bot 内的长期并发执行单元，拥有私有工作上下文、持久 inbox 与 base priority；生命周期 `Active → Terminated → Deleted`（持久单调）。 |
| Subthread（子线程） | 由某个 Thread 通过 `parent_thread_id` 拥有并管理的 Thread。 |
| Fork（派生线程） | 从源 Thread 捕获点创建 Subthread：共享不可变历史段（零复制），新线程只有自己的 init 段与后续 own 段。 |
| 共享历史段（HistorySegment） | 创建后不可变的段，包含事件与消息的共享引用；`owner` 是产生该段的线程。 |
| 逻辑历史（LogicalHistory） | 沿段链老→新读出的视图；`filter_history` 是唯一过滤纯函数。 |
| HistoryChain | Thread 内 `head` 指向不可变段、`draft` 为 lane 独占未提交事件/消息的链结构。 |
| Prefix-preserving fork | fork 的共享前缀模型投影与源线程在 fork 时点逐字节一致；取消收尾/hint 只追加在前缀之后。 |
| Inbox（持久收件箱） | Thread 的持久待交付输入队列，保存未交付的 `user`/`synthetic` inbox item；`delivery=steer|queue`，`wake` 只控制是否唤醒。 |
| Steer / Queue | `steer` 在安全 Step 边界合并提升交付；`queue` 在内部续接结束后按 FIFO 逐条提升；默认 `steer`。 |
| Message（消息） | 统一消息信封：`id/thread_id/source/item_type/content/wake/dedup_key/metadata/created_at`；`ContentBlock` 为 Text/ToolCall/ToolResult。 |
| 共享前缀读取视图 | 共享段保留源 `thread_id`；读取方通过 `Message::with_thread_id(viewer)` 惰性改写逻辑归属，不改存储。 |
| Wake（唤醒） | 控制 inbox 输入是否触发执行；不改变持久性。 |
| Memory（记忆） | Bot 级长期共享的 Markdown 文件存储，由 `agos-bot` memory 模块管理；文件与 `state.json` 是唯一权威，不依赖 storage/SQLite。 |
| Memory namespace | 每个 Bot 独占的逻辑记忆命名空间；真实磁盘路径不是公开接口。 |
| 条目（Entry） | 记忆页中的一条 `## R-xxxx`/`## K-xxxx`/`## F-xxxx` 内容，带 status/date/origin/evidence/pinned；正文首行即索引摘要。 |
| 页（Page）/ 分片（Shard） | 根页 `rules.md`/`facts.md`/`knowledge.md` 或分片 `<kind>/<seg>[/<seg>].md`；归档在 `archive/<kind>/...`。 |
| Journal | 每 root turn 一行的 append-only JSONL（`journal/YYYY-MM-DD.jsonl`），身份 `(bot_id, root_turn_id)`，永不 tidy/改写。 |
| `state.json` | 记忆持久状态：`schema_version`、`next_ids`、`pending[]`、`tidy{watermark, run}`。 |
| Degraded 页 | 元数据非法/重复 ID/kind 不匹配的只读诊断页；新 add 重定向到健康溢出页，修改 op 跳过但 journal 照写。 |
| Recall（事前检索） | 每个 root turn 至多一次、首模型请求前经 gate 的只读 ephemeral 子线程，输出相关记忆 ref；默认 10s 硬超时，失败静态降级。 |
| Collector（收集） | turn-end 的 detached ephemeral 内部任务：读取 root turn 历史与 journal，输出严格 JSON writes，宿主校验后单批提交。 |
| Tidy（整理） | Bot 空闲时由 detached ephemeral 内部任务按 unit 整理记忆；水位与游标同批持久，机械分片不丢条目。 |
| `MemorySubsystem` | `agos-bot` 提供的记忆构造面与运行聚合；`MemoryConfig` 默认值与校验唯一定义在 `agos-bot`。 |
| RecallResult | 缓存于 root turn 的检索结果；同 root turn 续接/重试复用，并按最新快照过滤失效 ref。 |
| Memory context block | 尾部 `ContextBlock`，稳定标记 `<agos_memory_context>`，动态子段 `<agos_recalled_memories>` 空则省略；不写 canonical 历史。 |
| Error context（错误上下文注记） | 确定性 `Notice` 尾部注记，附着在终态错误后的下一条 `user` 消息投影尾部；不改写历史。 |
| Tool unavailable notice（工具失效注记） | 当前注册表匹配不到已持久历史引用工具时的确定性 `<agos_tool_unavailable>` 尾部 `Notice`；每请求重算不写历史。 |
| 事件信封（EventEnvelope） | `{kind, bot_id, thread_id: Option, created_at, payload}`；无事件序号、无复制来源字段。 |
| ThreadEventBatch | `{thread_id, segment: Option<SegmentMeta>, events}`；durable 批次带 `SegmentMeta`，纯 volatile 为 None。 |
| BotEventBatch | `{bot_id, events}`，信封 `thread_id=None`；`bot.created/deleted` 以此直写全局 FIFO writer。 |
| SegmentMeta | 唯一边界描述 `{segment_id, parent_segment_id}`，使用不透明 `seg_` 前缀 ID。 |
| Durable / Volatile | durable 事件可落库/恢复/重建；volatile 事件仅实时流、永不落库，历史由 durable 派生。 |
| Turn / RootTurnKey | 一次模型请求/响应及其工具阶段；触发周期身份为 `RootTurnKey{thread_id, trigger_message_id}`。 |
| TurnSettled | 每个 `RootTurnKey` 整组执行结束恰好一次的富引用事件（thread/turn/message/tool call IDs、outcome、task_tag），不携带正文。 |
| Step（步） | 一次模型调用及其后的工具阶段组成的检查点边界。 |
| Slot（并发槽） | 一次正在进行中模型请求的许可；全局 + 匹配模型池原子获得，`0` 表示不限。 |
| Priority | 0–255 整数优先级，**0 最高、255 最低**（数值越大优先级越低）；Bot 默认 128，根 Thread 继承 Bot。 |
| Effective priority（有效优先级） | 对等待链递归取最小值：等待子线程时子线程继承父线程有效优先级；不抢占在途模型请求。 |
| WaitingChild | 父 Thread 等待直接子线程的调度相位；建立 `(parent_thread_id, child_thread_id)` 唯一等待边并以 `wait_call_ids` 引用计数，不占槽。 |
| Retry wait（重试等待） | 可重试模型失败后的纯内存等待，不持久化、不写事件、不计入 `max_queued_turns`。 |
| DispatchSink / WakeSink | `agos-scheduler` 定义的调度决策出口 trait，参数只含 domain `ThreadId`；kernel 注入 lane 路由闭包。 |
| ModelDriver | 中性模型驱动边界；`agos-model` 定义类型与 Mock，`agos-model-rig` 是唯一真实适配（rig/tokio/HTTP）。 |
| TailBlock | 模型输入尾部块 `{kind: Context|Notice, provenance, marker: StableMarker, content}`；按请求重算，不改 canonical。 |
| TaskWindow / Anchor | TaskScoped 投影窗口 `{recent, anchor}`；anchor 为 `TriggerBatch`/`RootTurn`/`Fresh`，`recent` 相对 anchor 向前计算，默认 6 条，不含 anchor 之后消息。 |
| TaskSpec / ForkOptions | 内部任务线程唯一申请面：`TaskSpec{bot_id,title,origin,options}` 与 `ForkOptions{durability,ownership,priority,model_projection,driver,tool_policy,task_tag,budgets,hint}`。 |
| Internal / Public 线程 | visibility 由 durability/task_tag 派生；Internal 对协议一律 `not_found`，不挂 EventHub、不进协议流。 |
| Waitability | 工具 `Waitable`/`NonWaitable` 抽象；不持久化，按当前注册表分类。 |
| Job | 后台任务，身份复用起源 `call_id`；通知只归所属线程；wait 跨线程拒绝。 |
| 至多一次（at-most-once） | 工具/Job 执行在崩溃恢复时最多完成一次，不自动重跑；不承诺外部副作用 exactly-once。 |
| Tombstone（墓碑） | 事件日志中的 Bot/Thread 删除或终止记录；历史只读保留。 |
| Ephemeral | 非持久线程：不挂 storage 订阅、零持久行、不进恢复、重启即消失；retire O(1) 幂等。 |
| 快照对账（Snapshot reconciliation） | 客户端先 subscribe 并缓冲实时事件，再拉权威快照作为基线对账；共享前缀消息无对应订阅事件，不参与对账。 |
| Storage degraded | 线程任一批次写失败或队列满后持久化 fail-stop：后续批次诊断丢弃，重启回到最后成功批次。 |
| Invariant（约束） | 规范中的硬性可验证规则，编号 `INV-<领域>-<序号>`，仅在归属文档定义。 |
| Open Question | 归属某份规范文档的未决问题，编号 `Q-<领域>-<序号>`。 |
| Internal task | recall/collector/tidy 等真实 scheduler 线程，使用 `TaskSpec` 创建，无私有旁路。 |
