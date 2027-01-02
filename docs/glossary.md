# 术语表

本表定义全项目统一术语与关键英文/缩写术语；标准技术名称（JSON、RPC、SQLite、UTF-8 等）按业界通用含义使用。机制细节见各术语指向的规范文档。当前 S1–S8 已合入 `main`（基线 `acd41e2`）；插件重构（S9/P0–P4）按 [`roadmap.md`](roadmap.md) 推进，插件框架与核心账本规范见 [`architecture/plugins.md`](architecture/plugins.md)。

| 术语 | 定义 |
|---|---|
| Agos | 本项目的 Agent OS 内核及其服务端实现，替代传统 Agent 框架。 |
| Kernel（内核） | 必须由系统统一保证的最小能力集合；实现上 `agos-kernel` 是 L1 薄编排层，见 [`architecture/kernel.md`](architecture/kernel.md)。 |
| L0 / L1 / L2 分层 | L0 纯能力库（domain/model/scheduler/thread/storage/runtime-host）；L1 为薄 kernel、bot 与插件框架/插件实现（`agos-plugin` P1a 已落地、`agos-plugin-memory` P2；当前 16-crate 基线为 kernel+bot+plugin）；L2 是 tools/model-rig/protocol/server/cli 与测试 crate；依赖只向下，见 [`architecture/repository.md`](architecture/repository.md)。 |
| Composition root（组合根） | L2 的具体装配入口：`agos-server` 是产品组合根；`agos-memory-bench` 是测试第二组合根（仅替换 memory 与 eval driver）；二者注入有序编译内置 `PluginFactory` 列表与插件默认配置。 |
| Userland（用户态） | 内核之外的功能，以客户端或独立进程运行。 |
| Server（服务端） | 长期运行、持有全部持久状态的 Agos 内核进程。 |
| Client（客户端） | 连接 Server 的外部程序，例如 CLI、渠道适配器、MCP 适配器。 |
| Bot | Agent 身份与记忆边界：拥有独立身份、priority（0–255，默认 128）、记忆命名空间、Thread 所有权树与 Bot 级插件实例集合（配置/数据目录/owned tasks/后台/timer 全归 Bot）。 |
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
| Memory（记忆） | Bot 级长期共享的 Markdown 文件存储；目标架构由 L1 `agos-plugin-memory` 作为普通插件管理（P2 起；S8 基线暂在 `agos-bot::memory`），数据位于 `(Bot, memory)` 专属目录（保留文件布局与逻辑命名空间）；文件与 `state.json` 是唯一权威，不依赖 storage/SQLite；写入推进单调 memory revision 并保留变更历史。 |
| Memory namespace | 每个 Bot 独占的逻辑记忆命名空间；真实磁盘路径不是公开接口。 |
| Plugin（插件） | Bot 级可组合能力单元：编译内置 `PluginFactory` 声明 manifest 并打开每 Bot 独立 `BotPlugin` 实例；通过静态 system/tools 贡献、线程 lifecycle 注册 hooks、Plugin/Core 块提案提供能力；不写核心 DB、不使用插件全局可变状态。 |
| `PluginId` / `PluginVersion` / `Capability` | 插件稳定标识（`[a-z][a-z0-9_-]{1,31}`，保留 `core`）、三段版本号与能力集合（`SystemPrompt`/`ToolProvider`/`SpecialBlocks`/`ThreadHooks`/`PreResponseGate`/`InternalTasks`/`BackgroundWork`/`BotData`/`Compaction` 占位）；见 [`architecture/plugins.md`](architecture/plugins.md)。 |
| `PluginFactory` / `BotPlugin` | 编译内置插件工厂（`manifest`/`validate_config`/`open`）与每 Bot 每插件独立实例（静态 `system_sections`/`tool_source`、lifecycle、`on_thread_hook`、`startup`、`on_bot_deleted`、`shutdown`、默认后台/idle 方法）。 |
| `PluginHost` | 注入插件的受控宿主接口：只读配置/线程/历史/`own_blocks`/`hook_ledger`/`settled_turns`/`ledger_rows` 与 `data_dir`，受控 `enqueue_plugin_block`/owned task 创建/唤醒/中断/retire/gate 完成/定时/阻塞池/诊断；无状态写、无 DB/SQL、无插件事件信封。 |
| Bot plugin registration record / Bot generation | Bot 插件注册记录是核心数据：`bot.created` 初始 plugins + 运行期 `bot.plugin_registered`/`bot.plugin_unregistered` Bot 事件/投影；配置只选已编译 factory id + 合法 config（无 secret）。Bot generation 是 Bot 级插件集合的安全切换版本：in-flight 用旧快照、下一请求/边界用新 static/tools/hooks、显式变更失效缓存前缀但不改旧历史。 |
| Thread lifecycle event / `ThreadInfoView` | 插件收到的 `Creating`/`Forking`/`Restoring`/`Attached` 事件与只读线程信息（origin/durability/ownership/parent/fork_source/fork_restore/created_by_plugin/task_tag/visibility/is_internal/is_user_thread 等），用于自主决定注册哪些线程 hooks。 |
| `ThreadHookRegistrar` / `ThreadHookStage` | 插件在 lifecycle 回调中为具体线程注册/注销 hook 的接口与阶段集合（`ThreadInit`/`WakeSync`/`PreResponseGate`/`ForkInit`/`RestartRecovery`/`FirstModelRequest`/`TurnSettled`/`ThreadClosed`/`InboxDelivered`）；无静态 selector，绑定不持久化，重启/fork/动态注册确定性重建，未注册不调用。 |
| Core execution ledger（核心执行账本） | 核心自有、仅核心 lane/core 可写的执行记录：`thread.hook_executed` durable 事件与 `thread_hook_ledger` 投影，字段 `scope`(Thread/RootTurn/Message)/`owner`(Core/Plugin)/`stage`/`occurrence`/`outcome`/`block_ids` 严格校验、非任意插件 JSON；与块/核心状态同 durable 批原子写入；按 stage once/继承规则自动跳过，插件只可只读查询自己的记录。 |
| Core state（核心状态） | 核心代码定义并严格校验的结构化线程状态（权限指纹、ToolUnavailable 签名/恢复过期、ErrorContext pending/已附加消息、Restart/Resume 计数、Job 等）；不是插件可读写状态记录，不提供通用 key-value API，对模型不可见。 |
| Plugin data directory / `atomic_write_file` | 每个 `(Bot, plugin)` 专属业务数据目录（0700、拒穿越、deleted Bot 拒访问），插件自管格式/事务/恢复；框架不做 KV/通用表/统一 schema/备份，仅默认保留。`atomic_write_file` 是可选原子写 helper（tmp+fsync+rename+父目录 fsync），非服务。 |
| Owned task（插件自有任务） | 插件经 `PluginHost::spawn_task_thread`/`spawn_task_thread_at` 创建的 Bot 强制 `Automated`、owned_by=插件自身的任务线程；生命周期与清理归插件/Bot；ephemeral 重启由插件 `startup()` 从自己目录 pending 幂等重建。 |
| PluginBlock 信封（`SpecialKind::Plugin` / `PluginBlockPayload`） | 通用自包含插件 special block 信封：`{plugin_id, plugin_kind, body, data?}`，确定性 `<agos_plugin_{plugin_id}.{plugin_kind}.v{format_version}>` marker（`plugin_id`/`plugin_kind`/`format_version` 唯一推导、≤128、不复用核心 marker；规则见 [`architecture/plugins.md`](architecture/plugins.md)）、通用净化/严格校验/统一 user content 投影、`Provenance::Plugin`/`MessageSource::Plugin`；L0/model/storage/protocol 不依赖插件注册表，未知/禁用/缺失插件旧块仍通用可读/投影/缓存。 |
| Plugin Degraded（插件降级） | `PluginOpenError::Degraded`：插件业务数据损坏/旧 schema/不可读时仅该插件功能降级，核心/其他插件/线程继续，旧 Plugin 块仍通用可读；注册/版本/config/核心契约错误仍 fail-closed。 |
| 条目（Entry） | 记忆页中的一条 `## R-xxxx`/`## K-xxxx`/`## F-xxxx` 内容，带 status/date/origin/evidence/pinned；正文首行即索引摘要。 |
| 页（Page）/ 分片（Shard） | 根页 `rules.md`/`facts.md`/`knowledge.md` 或分片 `<kind>/<seg>[/<seg>].md`；归档在 `archive/<kind>/...`。 |
| Journal | 每 root turn 一行的 append-only JSONL（`journal/YYYY-MM-DD.jsonl`），身份 `(bot_id, root_turn_id)`，永不 tidy/改写。 |
| `state.json` | 记忆持久状态（位于 `(Bot, memory)` 插件目录）：`schema_version`、`revision`、`next_ids`、`pending[]`、`tidy{watermark, run}`；schema 由 memory 插件自管，旧 schema/损坏按插件 `Degraded` 处理。 |
| Bot memory revision | Bot 级单调整数修订号：每次改变记忆内容或布局（条目/页/header/归档/分片/外部手编对账）的提交递增 1；journal-only、pending-only、水位-only 提交不递增；与页面、`state.json`、变更历史同批原子提交。 |
| Bot memory change history | memory 目录内与 store 原子追加的变更历史（`changes.jsonl`），按 revision 记录逻辑变更摘要与逻辑引用，足以计算任意两 revision 间 diff 并生成三档 `memory.change` Plugin 块；不含完整正文或真实磁盘路径。 |
| Memory revision | 即 Bot memory revision（领域值类型/版本标识 `MemoryRevision`）；任意两个 revision 间可据变更历史计算逻辑 diff。 |
| 核心执行账本与核心状态 | 核心自有持久结构：`thread.hook_executed` 事件/`thread_hook_ledger` 投影记录 scope/owner/stage/occurrence/outcome/block_ids，`thread_core_state` 保存核心定义的结构化状态（权限、ToolUnavailable、ErrorContext、Restart 计数等）；仅核心 lane/core 写入，插件只读自身账本记录，无任意 key-value 状态 API。 |
| `memory.last_memory_revision`（插件推导） | memory 插件对每个 Thread 的同步位置，不是核心 DB 键：由 `(Bot, memory)` 目录的线程创建基线（`threads/<thread_id>.json`）与只读历史（共享前缀+own tail）中最新 `memory.change` Plugin 块 `data.to_revision` 推导；无块用基线，无基线且无块时按最旧/失效同步不跳过；fork 共享前缀自然继承，不复制插件目录、不写核心状态。 |
| Wake sync（唤醒记忆同步） | 唤醒触发时、pre-response gate/recall fork 之前的 lane 边界，由 memory 插件为 User-origin 主聊天线程注册的 `WakeSync` hook 处理（不简单 once）：比较插件推导的 `last_memory_revision` 与 Bot 当前 revision，落后则在 Thread own 段末尾追加恰好一个 `memory.change` Plugin 块；未落后不产生块；不按每次记忆写入广播或堆积 inbox，gate declined 后再激活由最新块/目录重新判断。 |
| 三档降级（MemoryChange tiers） | `memory.change` Plugin 块 `data`/`body` 的确定性格式：① details 小规模详细 diff 条目（`added`/`updated`/`superseded`/`merged`/`removed` + 逻辑引用/逻辑页 + 摘要）；② files 较大规模变更逻辑页/文件列表 + 摘要；③ invalidated 过多或无法安全 diff/变更历史缺口时单条失效通知（提示重新读取记忆索引/检索）。无论哪档都以块 `data.to_revision` 成为后续同步依据、旧块永久保留；不写核心 DB 状态。 |
| Degraded 页 | 元数据非法/重复 ID/kind 不匹配的只读诊断页；新 add 重定向到健康溢出页，修改 op 跳过但 journal 照写。 |
| Recall（事前检索） | 每个 User-origin root turn 至多一次、首模型请求前经 gate 的只读 ephemeral owned 子线程（由 memory 插件在 lifecycle 注册的 `PreResponseGate`/`FirstModelRequest` 等 hooks 驱动），输出相关记忆 ref；指令为 `memory.task_instruction` Plugin 块（经 `enqueue_plugin_block`）；默认 10s 硬超时，失败静态降级。 |
| Collector（收集） | turn-end 的 detached ephemeral owned 任务（由 memory 插件在 User 源线程注册的 `TurnSettled` hook 触发）：读取 root turn 历史与 journal，输出严格 JSON writes，宿主校验后单批提交；指令/纠错为 `memory.task_instruction`/`memory.correction` Plugin 块；special block 不作证据或写入输入。 |
| Tidy（整理） | Bot 空闲时由 detached ephemeral owned 任务按 unit 整理记忆；水位与游标同批持久，机械分片不丢条目；指令/纠错为 `memory.task_instruction`/`memory.correction` Plugin 块；重启由 memory 插件 `startup()` 从自己目录重建。 |
| `MemorySubsystem` | memory 插件的构造面与运行聚合（P2 起 `agos-plugin-memory`；S8 基线在 `agos-bot`）；`MemoryConfig` 默认值与校验唯一定义在该插件 crate。 |
| RecallResult | memory 插件在进程内按 root turn 缓存的检索结果；同 root turn 续接/重试复用，并按最新快照过滤失效 ref；不写核心 DB，重启后开放 root turn 无缓存时静态降级。 |
| Special block（专用内容块） | canonical 历史中的 append-only 不可变注入内容块：`ContentBlock::Special{kind, format_version, marker, payload, provenance}` 单一变体；核心保留 10 类强类型 kind（`ForkHint`/`BackgroundTaskSnapshot`/`UnfinishedToolCalls`/`ToolPermissions`/`ToolUnavailable`/`RestartNotice`/`ErrorContext`/`JobNotification`/`SubagentPrompt`/`SubagentNotification`）+ 通用 `SpecialKind::Plugin` 信封（`PluginBlockPayload{plugin_id,plugin_kind,body,data?}`）；每条 block 单独一条 canonical Message（`content` 仅该块，不与 Text/ToolCall/ToolResult 混合，不做 assistant special；`item_type=synthetic`，保留 source/provenance）；只由 Thread lane 在固定边界校验并追加，客户端不得发送；投影统一为 user 角色 content + 稳定 marker（canonical 存裸 payload，渲染时统一包裹且 marker 恰一次），不伪装用户原文；旧块永不改写/删除/隐藏/压缩；静态 `SystemSection` 是唯一前导 system。 |
| Memory context block | P2 起为 `SpecialKind::Plugin` 信封：`plugin_id=memory`、`plugin_kind=memory.context`、marker 按通用规则推导为 `<agos_plugin_memory.memory.context.v1>`（精确规则见 [`architecture/plugins.md`](architecture/plugins.md)）、`body` 为 `render_context` 完整正文（`<memory_rules>`/`<agos_recalled_memories>`/`<memory_index>`）；仅 User-origin 主聊天线程在首模型请求前由 `FirstModelRequest` hook 处理，核心账本每 root 恰一次（空结果也记录），与只读历史最近 `memory.context` 块 body/hash 比较决定追加或复用，旧块保留；同 root 重入/重启不重复，下一 root 重新比较变化。S8 基线暂为核心 `MemoryContext` kind。 |
| Memory change block（`MemoryChangeBlock`） | P2 起为 `SpecialKind::Plugin` 信封：`plugin_id=memory`、`plugin_kind=memory.change`，通用 marker（`<agos_plugin_{plugin_id}.{plugin_kind}.v1>`，规则见 [`architecture/plugins.md`](architecture/plugins.md)），`body` 为净化渲染正文，`data` 记录 revision 区间、档位与逻辑引用变化摘要（三档降级），不含完整记忆正文或真实路径；由 `WakeSync` hook 在 gate/recall fork 前追加恰好一个；后续同步由最新块 `data.to_revision` 与目录创建基线推导，不写核心状态；旧块永久保留。P1a 薄适配器阶段暂保留核心 `MemoryChange` kind，无通用状态表/事件。 |
| Tool permissions block | kind `ToolPermissions`，稳定 marker `<agos_tool_permissions>`，provenance system，payload 列出 allowed/forbidden 工具名与固定说明；受限线程开头一次注入（fork 在 own init 固定序，普通受限线程创建 init/首请求前一次），后续请求复用不重发；可见 tools 不裁剪、派发拒绝无副作用/Job/幂等 guard。 |
| Tool unavailable block | kind `ToolUnavailable`，稳定 marker `<agos_tool_unavailable>`，provenance system，payload 为确定性固定 JSON（固定 message、status、缺失去重排序 tools）；在 fork init、重启恢复、首请求前按当前注册表与持久历史检测，缺失签名变化才追加新块；工具恢复可用时追加新的“此前失效注记已过期/工具当前可用”块，旧块保留；不每请求重算、不扫描自身追加的取消收尾/special block。 |
| Background task snapshot | kind `BackgroundTaskSnapshot`，稳定 marker `<agos_background_tasks>`，provenance system，payload 为源活跃且被引用后台 Job 快照（job_id/call_id/tool_name/status/child_thread_id/description 等，无 output）；fork init 按当前注册表仅 Waitable/活跃/被引用过滤，NonWaitable/缺失工具不进；源 Job 不复制/不运行/不通知。 |
| Unfinished tool calls | kind `UnfinishedToolCalls`，稳定 marker `<agos_unfinished_tool_calls>`，provenance system，payload 为 fork 时尚未返回 tool call 摘要（call_id/tool_name/取消原因）；保留既有 canonical 取消 ToolResult 配对消息，不替换为 special block。 |
| Fork hint | kind `ForkHint`，稳定 marker `<agos_forked>`，provenance system；每次 fork 自动生成（源 thread id、任务归源、源后台任务不复制/不运行/不通知；有 protocol title 时并入 payload）；fork init 共享前缀后 own tail 的第一个 special block；`thread.forked` 事件不进模型消息前缀。 |
| Restart notice | kind `RestartNotice`，稳定 marker `<agos_restart>`，provenance system，自动续跑时以 wake=true synthetic inbox 交付（保留重启清理、attempt 上限与去重）；重启仅追加必要 `RestartNotice` + `ToolUnavailable`，不额外追加后台任务快照。 |
| Error context | kind `ErrorContext`，稳定 marker `<agos_error_context>`，provenance system；终态不可重试错误后的下一条 `item_type=user` 消息交付后追加一次（不改写 user 消息），固定紧凑确定性 JSON `{"agos_code","message","retryable":false}`；只取最近终态错误、可重试错误不注入、无后续 user 不追加；canonical 块是唯一真相。 |
| Correction | P2 起为 memory 插件 `Plugin` 块：`plugin_id=memory`、`plugin_kind=memory.correction`，通用 marker（`<agos_plugin_{plugin_id}.{plugin_kind}.v1>`，规则见 [`architecture/plugins.md`](architecture/plugins.md)），`data` 含 previous_error 与原任务/root/thread 引用与 correction_attempt；collector/tidy 校验/解析失败后经 `enqueue_plugin_block` 作为 wake=true synthetic inbox 单块交付，不重复完整指令/manifest/contract；≤2 次由插件目录 pending/attempt + 只读 `own_blocks` 计数推导，每次新块、旧块保留。 |
| Task instruction | P2 起为 memory 插件 `Plugin` 块：`plugin_id=memory`、`plugin_kind=memory.task_instruction`，通用 marker（`<agos_plugin_{plugin_id}.{plugin_kind}.v1>`，规则见 [`architecture/plugins.md`](architecture/plugins.md)），`data` 含 task_kind/task_version，`body` 为完整指令；recall/collector/tidy 的唯一完整指令单块 synthetic wake=true 交付（经 `enqueue_plugin_block`），`hint=None` 不重复，marker 恰一次；主线程/用户 fork 恒 0 次。 |
| Subagent prompt | kind `SubagentPrompt`，稳定 marker `<agos_subagent_prompt>`，provenance system；subagent 子线程创建时单块 synthetic wake=true 交付，prompt 恰一次；Fresh 独立线程，若 fork 形态则在共享前缀后 own tail 追加。 |
| Job notification | kind `JobNotification`，稳定 marker `<agos_job_notification>`，provenance/source 按 Job 来源保留；payload 含 job_id/call_id/tool_name/status/notice/output/error/timeout/truncated/child_thread_id/description 等；通知交付时单块 synthetic 消息，只归所属线程，保留 wait 消费/dedup/wake=false 取消/重启语义；fork 不继承源通知。 |
| Subagent notification | kind `SubagentNotification`，稳定 marker `<agos_subagent_notification>`，provenance system，payload 含 child_thread_id/state/description/body；经父线程通知交付单块 synthetic 消息，仅父线程；fork 不继承源子线程/通知。 |
| Special block filtering | 抽取/证据/collector manifest/tidy/写输入与 `memory_read_history` 按 block kind/provenance/source 显式过滤或结构化展示：所有 special block（核心 10 类 + `Plugin` 信封）永不当作 user 原话、证据、写入输入或隐藏答案；`thread.get`/`memory_read_history` 返回带 type/kind/marker/provenance（Plugin 块含 plugin_id/plugin_kind/payload）的结构化块，不并入用户正文。 |
| SystemSection（静态 system 段） | 请求级静态 system 前缀 `{provenance, marker, content}`，不写 canonical 历史；由插件 `SystemPrompt` 能力 Bot 级贡献，同一 Bot 同一 generation 所有线程/fork/Fresh/owned task 同字节，禁止 per-thread 静态；静态 usage `<agos_memory_usage>` 是唯一前导 system。 |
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
