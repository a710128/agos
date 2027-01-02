# 术语表

本表定义全项目统一术语与关键英文/缩写术语；标准技术名称（JSON、RPC、SQLite、UTF-8 等）按业界通用含义使用。机制细节见各术语指向的规范文档。当前阶段为 P0（文档、骨架与门禁），行为按 [`roadmap.md`](roadmap.md) 的 S1–S8 落地。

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
| Prefix-preserving fork | fork 的共享前缀模型投影与源线程在 fork 时点逐字节一致；取消收尾与 fork own init 的 special block 只追加在共享前缀之后。 |
| Inbox（持久收件箱） | Thread 的持久待交付输入队列，保存未交付的 `user`/`synthetic` inbox item；`delivery=steer|queue`，`wake` 只控制是否唤醒。 |
| Steer / Queue | `steer` 在安全 Step 边界合并提升交付；`queue` 在内部续接结束后按 FIFO 逐条提升；默认 `steer`。 |
| Message（消息） | 统一消息信封：`id/thread_id/source/item_type/content/wake/dedup_key/metadata/created_at`；`ContentBlock` 为 Text/ToolCall/ToolResult/Special。 |
| 共享前缀读取视图 | 共享段保留源 `thread_id`；读取方通过 `Message::with_thread_id(viewer)` 惰性改写逻辑归属，不改存储。 |
| Wake（唤醒） | 控制 inbox 输入是否触发执行；不改变持久性。 |
| Memory（记忆） | Bot 级长期共享的 Markdown 文件存储，由 `agos-bot` memory 模块管理；文件与 `state.json` 是唯一权威，不依赖 storage/SQLite；写入推进单调 memory revision 并保留变更历史。 |
| Memory namespace | 每个 Bot 独占的逻辑记忆命名空间；真实磁盘路径不是公开接口。 |
| 条目（Entry） | 记忆页中的一条 `## R-xxxx`/`## K-xxxx`/`## F-xxxx` 内容，带 status/date/origin/evidence/pinned；正文首行即索引摘要。 |
| 页（Page）/ 分片（Shard） | 根页 `rules.md`/`facts.md`/`knowledge.md` 或分片 `<kind>/<seg>[/<seg>].md`；归档在 `archive/<kind>/...`。 |
| Journal | 每 root turn 一行的 append-only JSONL（`journal/YYYY-MM-DD.jsonl`），身份 `(bot_id, root_turn_id)`，永不 tidy/改写。 |
| `state.json` | 记忆持久状态：`schema_version`、`revision`、`next_ids`、`pending[]`、`tidy{watermark, run}`（schema 版本随 S8 显式 bump）。 |
| Bot memory revision | Bot 级单调整数修订号：每次改变记忆内容或布局（条目/页/header/归档/分片/外部手编对账）的提交递增 1；journal-only、pending-only、水位-only 提交不递增；与页面、`state.json`、变更历史同批原子提交。 |
| Bot memory change history | memory 目录内与 store 原子追加的变更历史（`changes.jsonl`），按 revision 记录逻辑变更摘要与逻辑引用，足以计算任意两 revision 间 diff 并生成三档 `MemoryChangeBlock`；不含完整正文或真实磁盘路径。 |
| Memory revision | 即 Bot memory revision（领域值类型/版本标识 `MemoryRevision`）；任意两个 revision 间可据变更历史计算逻辑 diff。 |
| `HookState` | 服务端拥有的有界状态记录，scope 为 Thread / RootTurn{trigger_message_id} / Message{message_id}；key 为扩展命名空间（如 `memory.*`/`tools.*`/`thread.*`），value 为无 null/float canonical JSON（≤4KiB）；经 `thread.hook_state_updated` durable 事件与 `thread_hook_state` 表持久化，与同批 special block 原子写入；客户端不可写、不进入模型投影；Thread scope fork 继承，RootTurn/Message 不继承。 |
| `memory.last_memory_revision` | Thread-scope HookState 键（整数）：每个 Thread 持久化的记忆同步位置；新线程初值=创建时 Bot 当前 revision；fork 继承源 Thread scope；仅 User-origin 主聊天线程在唤醒时比较与推进；恢复/重启从持久状态与块重建，末尾批次丢失按旧状态重算且不重复已持久块。 |
| Wake sync（唤醒记忆同步） | 唤醒触发时、pre-response gate/recall fork 之前的 lane 边界：比较 Thread-scope `memory.last_memory_revision` 与 Bot 当前 revision，落后则在 Thread own 段末尾追加恰好一个 `MemoryChangeBlock` 并在同一 durable 批推进 HookState；未落后不产生块；不按每次记忆写入广播或堆积 inbox。 |
| 三档降级（MemoryChange tiers） | `MemoryChangeBlock` 的确定性格式：① details 小规模详细 diff 条目（`added`/`updated`/`superseded`/`merged`/`removed` + 逻辑引用/逻辑页 + 摘要）；② files 较大规模变更逻辑页/文件列表 + 摘要；③ invalidated 过多或无法安全 diff/变更历史缺口时单条失效通知（提示重新读取记忆索引/检索）。无论哪档 HookState 都推进、旧块永久保留。 |
| Degraded 页 | 元数据非法/重复 ID/kind 不匹配的只读诊断页；新 add 重定向到健康溢出页，修改 op 跳过但 journal 照写。 |
| Recall（事前检索） | 每个 User-origin root turn 至多一次、首模型请求前经 gate 的只读 ephemeral 子线程，输出相关记忆 ref；指令为单块 `TaskInstruction` special block；默认 10s 硬超时，失败静态降级。 |
| Collector（收集） | turn-end 的 detached ephemeral 内部任务：读取 root turn 历史与 journal，输出严格 JSON writes，宿主校验后单批提交；指令/纠错为 `TaskInstruction`/`Correction` special block；special block 不作证据或写入输入。 |
| Tidy（整理） | Bot 空闲时由 detached ephemeral 内部任务按 unit 整理记忆；水位与游标同批持久，机械分片不丢条目；指令/纠错为 `TaskInstruction`/`Correction` special block。 |
| `MemorySubsystem` | `agos-bot` 提供的记忆构造面与运行聚合；`MemoryConfig` 默认值与校验唯一定义在 `agos-bot`。 |
| RecallResult | 缓存于 root turn 的检索结果；同 root turn 续接/重试复用，并按最新快照过滤失效 ref。 |
| Special block（专用内容块） | canonical 历史中的 append-only 不可变注入内容块：`ContentBlock::Special{kind, format_version, marker, payload, provenance}` 单一变体 + 按 kind 强类型 payload；每条 block 单独一条 canonical Message（`content` 仅该块，不与 Text/ToolCall/ToolResult 混合，不做 assistant special；`item_type=synthetic`，保留 source/provenance）；只由 Thread lane 在固定边界校验并追加，客户端不得发送；投影统一为 user 角色 content + 稳定 marker（canonical 存裸 payload，渲染时统一包裹且 marker 恰一次），不伪装用户原文；旧块永不改写/删除/隐藏/压缩；静态 `SystemSection` 是唯一前导 system。 |
| Memory context block | kind `MemoryContext`，稳定 marker `<agos_memory_context>`，provenance memory，payload 为当前 `render_context` 完整正文（`<memory_rules>`/`<agos_recalled_memories>`/`<memory_index>`）；仅 User-origin 主聊天 root turn 首请求前按 RootTurn/Thread-scope HookState 与清洗后 body hash 决定追加/复用/跳过，旧块保留继续发送；同 root 重入/重启不重复，下一 root 重新比较变化。 |
| Memory change block（`MemoryChangeBlock`） | kind `MemoryChange`，稳定 marker `<agos_memory_change>`，provenance memory，typed payload 记录 revision 区间、档位与逻辑引用变化摘要（三档降级），不含完整记忆正文或真实路径；wake sync 在 gate/recall fork 前追加恰好一个并同批推进 Thread-scope `memory.last_memory_revision` HookState；旧块永久保留。 |
| Tool permissions block | kind `ToolPermissions`，稳定 marker `<agos_tool_permissions>`，provenance system，payload 列出 allowed/forbidden 工具名与固定说明；受限线程开头一次注入（fork 在 own init 固定序，普通受限线程创建 init/首请求前一次），后续请求复用不重发；可见 tools 不裁剪、派发拒绝无副作用/Job/幂等 guard。 |
| Tool unavailable block | kind `ToolUnavailable`，稳定 marker `<agos_tool_unavailable>`，provenance system，payload 为确定性固定 JSON（固定 message、status、缺失去重排序 tools）；在 fork init、重启恢复、首请求前按当前注册表与持久历史检测，缺失签名变化才追加新块；工具恢复可用时追加新的“此前失效注记已过期/工具当前可用”块，旧块保留；不每请求重算、不扫描自身追加的取消收尾/special block。 |
| Background task snapshot | kind `BackgroundTaskSnapshot`，稳定 marker `<agos_background_tasks>`，provenance system，payload 为源活跃且被引用后台 Job 快照（job_id/call_id/tool_name/status/child_thread_id/description 等，无 output）；fork init 按当前注册表仅 Waitable/活跃/被引用过滤，NonWaitable/缺失工具不进；源 Job 不复制/不运行/不通知。 |
| Unfinished tool calls | kind `UnfinishedToolCalls`，稳定 marker `<agos_unfinished_tool_calls>`，provenance system，payload 为 fork 时尚未返回 tool call 摘要（call_id/tool_name/取消原因）；保留既有 canonical 取消 ToolResult 配对消息，不替换为 special block。 |
| Fork hint | kind `ForkHint`，稳定 marker `<agos_forked>`，provenance system；每次 fork 自动生成（源 thread id、任务归源、源后台任务不复制/不运行/不通知；有 protocol title 时并入 payload）；fork init 共享前缀后 own tail 的第一个 special block；`thread.forked` 事件不进模型消息前缀。 |
| Restart notice | kind `RestartNotice`，稳定 marker `<agos_restart>`，provenance system，自动续跑时以 wake=true synthetic inbox 交付（保留重启清理、attempt 上限与去重）；重启仅追加必要 `RestartNotice` + `ToolUnavailable`，不额外追加后台任务快照。 |
| Error context | kind `ErrorContext`，稳定 marker `<agos_error_context>`，provenance system；终态不可重试错误后的下一条 `item_type=user` 消息交付后追加一次（不改写 user 消息），固定紧凑确定性 JSON `{"agos_code","message","retryable":false}`；只取最近终态错误、可重试错误不注入、无后续 user 不追加；canonical 块是唯一真相。 |
| Correction | kind `Correction`，稳定 marker `<agos_collect_correction>`，provenance system；collector/tidy 校验/解析失败后作为 wake=true synthetic inbox 单块交付，只含 previous_error 与原任务/root/thread 引用，不重复完整指令/manifest/contract；≤2 次、每次新块、旧块保留。 |
| Task instruction | kind `TaskInstruction`，稳定 marker 按 task_kind 为 `<agos_memory_recall>`/`<agos_memory_collect>`/`<agos_memory_tidy>`，provenance system，payload 含 task_kind/task_version/body；recall/collector/tidy 的唯一完整指令单块 synthetic wake=true 交付，`hint=None` 不重复，marker 恰一次；主线程/用户 fork 恒 0 次。 |
| Subagent prompt | kind `SubagentPrompt`，稳定 marker `<agos_subagent_prompt>`，provenance system；subagent 子线程创建时单块 synthetic wake=true 交付，prompt 恰一次；Fresh 独立线程，若 fork 形态则在共享前缀后 own tail 追加。 |
| Job notification | kind `JobNotification`，稳定 marker `<agos_job_notification>`，provenance/source 按 Job 来源保留；payload 含 job_id/call_id/tool_name/status/notice/output/error/timeout/truncated/child_thread_id/description 等；通知交付时单块 synthetic 消息，只归所属线程，保留 wait 消费/dedup/wake=false 取消/重启语义；fork 不继承源通知。 |
| Subagent notification | kind `SubagentNotification`，稳定 marker `<agos_subagent_notification>`，provenance system，payload 含 child_thread_id/state/description/body；经父线程通知交付单块 synthetic 消息，仅父线程；fork 不继承源子线程/通知。 |
| Special block filtering | 抽取/证据/collector manifest/tidy/写输入与 `memory_read_history` 按 block kind/provenance/source 显式过滤或结构化展示：special block 永不当作 user 原话、证据、写入输入或隐藏答案；`thread.get`/`memory_read_history` 返回带 type/kind/marker/provenance 的结构化块，不并入用户正文。 |
| SystemSection（静态 system 段） | 请求级静态 system 前缀 `{provenance, marker, content}`，不写 canonical 历史；所有线程/ fork 同 Bot 同配置同字节；静态 usage `<agos_memory_usage>` 是唯一前导 system。 |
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
| Retry wait（重试等待） | 可重试模型失败后的纯内存等待，不持久化、不写模型响应/失败事件、不计入 `max_queued_turns`；请求边界已追加的 special block 保留且重试复用不重复。 |
| DispatchSink / WakeSink | `agos-scheduler` 定义的调度决策出口 trait，参数只含 domain `ThreadId`；kernel 注入 lane 路由闭包。 |
| ModelDriver | 中性模型驱动边界；`agos-model` 定义类型与 Mock，`agos-model-rig` 是唯一真实适配（rig/tokio/HTTP）。 |
| TaskSpec / ForkOptions | 内部任务线程唯一申请面：`TaskSpec{bot_id,title,origin,options}` 与 `ForkOptions{durability,ownership,priority,driver,tool_policy,task_tag,budgets,hint}`；`tool_policy` 仅派发授权，可见 tools 不裁剪；`hint` 仅作为 `ForkHint` payload 的 title 来源，不生成独立 synthetic 文本。 |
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
