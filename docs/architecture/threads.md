# Thread、历史段链与轻量 fork

状态：accepted（2027-01-02）

## 范围

负责：

- Thread 生命周期、执行相位、lane 与锁纪律、inbox/消息/Turn/Step、恢复与终止语义。
- 共享不可变历史段上的 `HistoryChain`、逻辑历史、提交封段与轻量 fork（捕获、init、零复制、删除）。
- 预响应 gate、`TurnSettled` 富形状、`ForkOptions`/`TaskSpec` 统一任务表面、内部任务与 fork/非 fork 形态表。
- 线程生命周期事件与线程 hook 注册/执行点、锁外约定（宿主/契约与核心账本见 [`plugins.md`](plugins.md)，组合根拼接序归 [`kernel.md`](kernel.md)）。
- 核心执行账本 once/继承规则在线程恢复/fork 时序中的体现、核心自有状态与插件不写状态边界。

不负责：

- 插件契约、`PluginHost`、核心账本字段/投影/严格校验与插件数据目录（见 [`plugins.md`](plugins.md)）；事件信封/payload 与存储 schema、写入与恢复序列（见 [`persistence.md`](persistence.md)）。
- 调度策略、槽位、等待边与优先级继承（见 [`scheduler.md`](scheduler.md)）。
- 记忆业务逻辑（见 [`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)）。
- Bot 所有权树、级联与重启收敛计划（见 [`kernel.md`](kernel.md)）；模型投影（见 [`models.md`](models.md)）。

## 状态机、lane 与锁纪律

- 生命周期（持久单调）：`Active → Terminated → Deleted`。执行相位（内存）：`Idle | GatePending | Working`。调度相位由 scheduler 派生（见 [`scheduler.md`](scheduler.md)），Thread 经 `ThreadHost` 发意图。
- **ThreadOrigin（显式、创建后不可变）**：`User | Automated`（`agos_domain::ThreadOrigin`，`thread.created` payload 字段并持久化到 `threads.origin`）。用户入口创建默认 `User`：`Kernel::create_thread`/v0 `thread.create`、`Kernel::fork_thread`/v0 `thread.fork`（含 fork-of-fork，`ForkOptions.origin` 默认 `User`）；代码自动 fork/内部任务为 `Automated`：`HookHost::spawn_task_thread`/`TaskSpec`（ForkFrom/Fresh、recall/collector/tidy/subagent）与 `ForkFactory::fork_thread` 强制 `Automated`（`Kernel::fork_thread` 保留显式 `ForkOptions.origin`）。`ThreadConfig.origin`/`ThreadState.origin`/`TaskContext.origin`/`ThreadInfoView.origin`/`TurnSettled.origin` 携带同一值，恢复时由 `threads.origin` 还原，持久化 Automated 线程重启后仍为 Automated；插件 lifecycle 依 `ThreadInfoView.origin`/`is_user_thread`/`created_by_plugin` 自主注册动态 hooks。可见性单一规则：仅 `origin == User` 且 durable 且 `task_tag == None` 为 `Public`；Ephemeral、task_tag 或 `Automated`（含 durable 代码 fork）均为 `Internal`（协议 `not_found`）。
- **fork 缓存兼容契约（无例外类别）**：所有真正的 fork（普通 User fork/fork-of-fork、recall fork、collector fork）必须与源 Thread 共享相同 Bot 级静态 system（含静态 system sections 与 memory usage，按插件工厂/组合根序逐字节一致，不含 thread/root/时间/fork hint 内容）、相同 Bot 级可见 tools（名字/描述/schema/顺序/有效 ToolPolicy 继承源，`ToolSource::specs` 不因权限收窄）、相同完整共享 history 前缀（含 fork 时点前已追加的 canonical special block/Plugin 块；投影/序列化字节一致，无 ID/thread_id/时间戳）与同一 provider/model/options（`ForkOptions.driver=None` 默认继承源 driver/model；同模型独立 driver 实例也同前缀）；同一 Bot 同一插件 generation 的所有线程（含 Fresh/owned task）静态 system/tools 均逐字节一致。fork 自己的 init 核心 special blocks（ForkHint/BackgroundTaskSnapshot/UnfinishedToolCalls/ToolPermissions/ToolUnavailable）与插件 `ForkInit` 提案块（Plugin 块/允许的核心块，如 memory 任务指令/纠错）、返回/新消息只追加在共享前缀之后（canonical own 段）；插件业务目录不复制、无插件 state 快照；工具续接/模型重试/每 root turn 快照不改变共享前缀与已追加块。缓存命中固有前提是相同 provider/model/options（显式改模型即换模型）；动态插件 generation 变更显式同步影响所有线程、失效/重建缓存前缀但不改旧历史；计算口径见 [`models.md`](models.md) `ProviderCachePrefix`/`match_cache_prefix`（段级 LCP：system→tools→messages，消息段含 canonical special block 消息，无请求级覆盖）。
- **非 fork 形态**：tidy 是 `TaskOrigin::Fresh` 独立后台整理任务（非 ForkFrom，不共享/不要求源前缀）；subagent 是 `TaskOrigin::Fresh` 独立 Automated Thread（自有上下文/system/tools，不继承源前缀）；二者不归入 fork 契约。`ThreadOrigin::Automated` 不自动注册插件的动态 hooks（如 memory 的动态 `memory.change`/`memory.context`、recall gate/collector；由插件 lifecycle 依 `ThreadInfoView` 决定），不得改变 Bot 级静态 system prompt、完整 history 或可见 tools 前缀；owned tasks 由插件显式创建并经 lifecycle 注册任务 hooks（归属见 [`plugins.md`](plugins.md)）。
- 每个 Thread 有 `ThreadLane`：FIFO 命令信箱 + 单飞（由共享执行池排空，不每 Thread 常驻线程）。同 Thread 串行、跨 Thread 并行、Step 内工具并行；锁纪律：`Mutex<ThreadState>` 只在 lane 内短临界；持锁不做 I/O、不调外部 hook、不等另一 lane；活跃状态（`pending_inbox`/`tool_calls`/`turns`/`step`/`terminal_error`/`resume_counts`/`interrupted_suspended`/`job_facts` 与核心自有结构化状态）只从 own 段/own 事件/init 状态派生，共享前缀不进入活跃 ledger，核心 Thread-scope 账本/核心状态按核心规则 fork 继承（见 [`plugins.md`](plugins.md)），不存在插件可写的状态快照/任意 key-value 状态。
- 模型/工具阻塞工作不在 lane 上执行；lane 空闲可处理 interrupt/delete/inbox。中断/终止/删除在 lane 内即时发布终态事件批次并返回，不等待 storage；随后异步取消在途工作，迟到结果丢弃，槽位由驱动实际返回后释放（见 [`models.md`](models.md)、[`scheduler.md`](scheduler.md)）。

## Inbox、消息、Turn 与 Step

- 所有可工作输入统一为持久 `InboxItem{id, type, delivery, wake, source, content, dedup_key, metadata, created_at}`：`type` 为 `user | synthetic`，`delivery` 为 `steer | queue`（默认 `steer`），`wake` 只控制是否唤醒，`metadata` 交付时原样带到 Message，仅为客户端/附加信息，不参与系统控制、去重、状态/selector 或特殊块判断。
- 入队幂等：同 `id + thread_id + type` 已存在待交付或已交付消息返回既有项，不追加事件；同 id 字段不匹配返回 conflict。`v0.thread.send` 另以 `(thread_id, dedup_key)` 去重；Thread 侧 `own_dedup_exists` 只扫 own 段与 pending inbox，不扫共享前缀。`wake=false` 项不唤醒、不单独激活 root turn，只随下一次唤醒/边界交付。
- 交付：在安全 Step 边界把待交付项原子提升为 canonical Message（`inbox.delivered`），不合并多条用户消息正文。`steer` 在边界前已入队者按入队序合并一批交付；`queue` 在内部续接全部结束后按 FIFO 每次一条，每次先交付已到达的 steers。
- `inbox.cancelled` 只取消待交付项；`inbox.delivery.changed` 只改待交付项 delivery；对已交付/不存在项 conflict。
- 一次唤醒由一个或多个顺序 turn 组成；`turn_id` 唯一标识模型请求 turn，`trigger_message_id` 是触发消息，内部续接沿用同一触发周期且不重复交付 inbox。
- 工具结果写回 canonical history：每个工具调用终态写一条独立 Message（`source=tool {name}`、`ToolResult`、`wake=false`、`dedup_key=call_id`）。工具级失败不使 Thread 崩溃；工具结果、普通 user/assistant 消息与权限派发拒绝的 `is_error` ToolResult 保持普通 canonical 消息，不是 special block。
- **所有信息注入统一为 canonical special block**：每条注入信息定义一个 core kind（10 类，见 [`models.md`](models.md)）或通用 `SpecialKind::Plugin` 信封（`PluginBlockPayload{plugin_id,plugin_kind,body,data?}`，见 [`plugins.md`](plugins.md)），单独一条 canonical Message（`content` 仅一个 `ContentBlock::Special`、`item_type=synthetic`、保留 source/provenance/marker/format_version、禁止混合/assistant special）；旧块 append-only 不可变、永不改写/删除/隐藏/压缩。synthetic 输入（内部任务指令、subagent prompt、fork hint、重启续接、Job/Subagent 通知、纠错等）保留非用户 `source`/`provenance`、确定性 marker、inbox 投递/wake/delivery/dedup 语义，消息 content 为对应单个 special block；普通 user/assistant/tool 消息与 ToolResult 不改。模型投影统一呈现为 user 角色 content + 稳定 marker（不伪装用户原文，见 [`models.md`](models.md)）。重启续接 `RestartNotice` payload 文案固定为 `The server restarted while you were working. Continue from where you left off without repeating completed work.`。
- **错误上下文**：最近一条不可重试终态错误在**其后交付的下一条 `item_type="user"` 消息**之后追加一次 `ErrorContext` core special block（同 durable 批优先、紧随该 user 消息，不改写旧 user 消息；synthetic 输入不触发）；无后续 user 不追加；只取最近终态错误，可重试错误不注入；恢复/fork/重试不重复；固定紧凑确定性 JSON `{"agos_code","message","retryable":false}`（见 [`models.md`](models.md)）。`execution.interrupted` 与重启/取消同样参与；`handle_interrupt` 记录 `terminal_error`/`pending_error_for_user`（code `interrupted`），下一次 user 交付后追加该块。canonical `ErrorContext` 块与核心自有 ErrorContext 状态是唯一持久真相（状态由核心代码维护、字段核心定义严格校验，非插件可写状态），storage/Thread 不再平行计算第二套错误上下文（见 [`persistence.md`](persistence.md)）。

## 共享历史段与提交

- 内存表示为 `HistoryChain{head: Option<Arc<HistorySegment>>, draft: SegmentDraft{events, messages}}`；draft 仅 lane 内独占；提交：事务产生 durable 事件时分配 `seg_`，封存 draft 为不可变新段（parent=旧 head），批次携带 `SegmentMeta` 后广播；纯 volatile 批次不封段。
- 读取走 `LogicalHistory`（老→新）；`build_model_input` 按链迭代 + 每段缓存工具引用索引。共享段只增不删不改。
- 段由产生它的线程 `owner_thread_id` 拥有；`Messages` 的 `thread_id` 保留源值，查看者视图通过 `with_thread_id(viewer)` 惰性改写。投影只读链上消息/事件，不写回段；`Full` 投影为整条逻辑链（含 canonical special block 消息，按位置投影 user content；见 [`models.md`](models.md)）；不存在请求级临时注入或覆盖。

## 轻量 fork

- **捕获与重入**：fork 捕获在源 lane 内、调用任何插件/外部 hook 之前完成（`capture_fork_point()`，O(1) Arc clone + O(active) 活跃快照：`ForkPoint{source, bot, head, open_tools, open_turns, active_jobs, source_base_priority, bot_base_priority}`；不复制插件业务目录、无插件 state 快照，插件需要源信息时读取 `ThreadInfoView`/只读历史/`own_blocks`/`hook_ledger`/自己目录）。捕获后在 lane 外调 `fork_from_point`，绝不回调源 lane；fork 由核心规则继承源 Thread-scope 核心账本/核心状态（共享前缀已含源已同步的 Plugin 块，不重复追加；插件目录不复制）；RootTurn/Message 不继承。
- 外部发起 fork（`PluginHost::spawn_task_thread` 的 `ForkFrom`、`Kernel::fork_thread`）：kernel 经源 lane 往返（`submit_lane` 捕获命令并等待结果）取得 `ForkPoint` 后在 lane 外创建；从源 lane 内调用 `spawn_task_thread` 返回 `HostError::Reentrant`。
- **初始化（单个 init 段，parent=捕获 head）**：`thread.created{parent_thread_id(按 ownership), priority}` → `thread.forked{source_thread_id, prefix_head_segment_id, referenced_active_jobs}`（事件不进模型消息前缀）→ 核心按规则继承源 Thread-scope 账本中核心定义的继承项（`ThreadInit` 等，`ForkInit`/`ThreadClosed` fork-local 不继承；RootTurn/Message 不继承）与核心自有状态，与 fork init 批同事务写入 → O(active) 取消收尾（未终态工具 `tool.call.failed(cancelled)` + is_error 结果；未响应 `model.requested` 补 `model.failed(cancelled)`；responded 未 checkpoint 补 `step.checkpointed`；均标 `turns.history_only`，只进错误链/历史呈现、不进活跃恢复；取消 ToolResult 保留为普通 canonical 消息并紧随前缀，保证 provider tool_call/tool_result 配对）→ **fork own init special blocks 固定顺序**：核心固定块 `ForkHint`（每次 fork 自动生成，源 thread id/任务归源/源后台任务不复制不运行不通知，protocol `title` 并入 payload，`message` 固定为 `Work belongs to the source thread. Source background tasks are not copied, run, or notified in this thread.`）→ `BackgroundTaskSnapshot`（源活跃且被引用 Job 快照，无 output，按当前注册表仅 Waitable/活跃/被引用；NonWaitable/缺失工具不进）→ `UnfinishedToolCalls`（未返回 tool call 摘要 call_id/tool_name/取消原因；不替换取消 ToolResult）→ `ToolPermissions`（受限 `ToolPolicy` 时一次，由核心线程构造并写核心权限状态）→ `ToolUnavailable`（按当前注册表与核心 ToolUnavailable 状态/签名变化时一次，可由核心或 tools 插件经 `allowed_core_blocks` 提案）→ 插件 `Forking` lifecycle 注册的 `ForkInit` hook 返回的 `ForkInitResult{blocks, core_blocks}`（仅 Plugin 块/允许的核心块，无 state drop/replace/extra；由核心校验追加）。无内容可追加的块（如无 Job/无未完成调用/无缺失工具/非受限/插件无提案）省略；各块均为 canonical special block 消息（`item_type=synthetic`、`wake=false`），由 fork init 经 `message.appended`/inbox 直接交付写入 init 段 messages（ForkHint 以 `inbox.delivered` synthetic wake=false 直接交付），每类/每插件恰一次；核心同批写 `ForkInit` 账本 once 与继承账本事件。
- **零复制**：0 条前缀事件/消息/turn/tool/job/投影行；不重映射 ID；新 ID 只给 fork 自产内容；fork 活跃 inbox/tool_calls/jobs/turns 为空；源 Job 通知只归源；fork 新 Job 归 fork；fork dedup 只查 own tail；`wait` 拒绝跨线程；插件业务数据不复制（同 Bot 插件目录共享，按 thread/root 键隔离）。fork-of-fork 捕获 fork1 的 head（链不展开），仍 O(1)，并执行自己的 `ForkInit`；共享前缀已有的旧 `ForkHint`/Plugin 块保持只读，fork 只追加自己的新块。历史收尾 turn 记入内存 `history_only_turns`，不进入活跃 ledger。
- **删除**：durable fork 写 own tail tombstone O(1)；ephemeral `retire_thread` O(1) 幂等、零存储，从注册表/所有权/调度/订阅移除，busy 在清理完成后才清。
- **投影稳定**：共享前缀（含其历史 special block/Plugin 块）与源 fork 时点逐字节一致（归一化不含信封 ID/时间戳）；取消收尾、核心固定块与插件 `ForkInit` 块只追加在前缀之后；`thread.forked` 事件不进模型消息前缀。

## 统一任务表面

```rust
pub struct ForkOptions {
    pub durability: Durability,            // Durable | Ephemeral
    pub ownership: Ownership,              // SourceSubthread | BotRootDetached
    pub priority: PriorityPolicy,          // EqualSource | LowFloor(u8) | Fixed(u8)
    pub driver: Option<Arc<dyn ModelDriver>>, // None = ForkFrom 继承源 driver；Fresh 用后台 driver
    pub tool_policy: ToolPolicy,           // dispatch 授权；不裁剪可见 tools
    pub task_tag: Option<TaskTag>,         // opaque；visibility/递归抑制/统计过滤
    pub budgets: TaskBudgets,              // {max_tool_steps, max_model_calls, deadline_ms}
    pub hint: Option<HintSpec>,            // 仅 title 并入 fork 自动生成的 ForkHint payload，不生成独立文本消息
}
pub struct TaskSpec {                      // 内部任务线程的唯一申请面
    pub bot_id: BotId, pub title: String,
    pub origin: TaskOrigin,                // ForkFrom{source: ThreadId} | Fresh
    pub options: ForkOptions,
}
```

- 优先级数值方向见 [`glossary.md`](../glossary.md)（0 最高、255 最低，数值越大优先级越低）。解析：`EqualSource` = 源 base（subthread）或 bot base（detached/Fresh）；`LowFloor(f)` = `max(f, 源/bot base)`（detached 内部任务默认 `LowFloor(200)`）；`Fixed(v)` = 显式值（`u8` 范围内 clamp）。SourceSubthread 最终 base 一律 `max(source_base, 解析值)`，子线程不可高于源；detached 无源 base 下限（仅受 `LowFloor`/`Fixed`/Bot 缺省）。内部任务不建 WaitingChild 边（无优先级继承环）。
- **Durability/Ownership**：`Ephemeral` 零 storage 行、不挂 storage 订阅、不进恢复、重启消失、`retire_thread` O(1) 幂等移除 registry/所有权/scheduler/订阅，busy 在清理完成后才清；`Durable` 正常持久化/恢复。`SourceSubthread` 随源删/终止级联，`BotRootDetached` 源删存活、Bot 删取消；**durable `BotRootDetached`（ForkFrom 与 Fresh）显式拒绝**（`ForkError::InvalidOptions`/`HostError::Invalid`），因 Task 元数据（kind/tag/policy/budgets/hint/driver）未持久化，禁止恢复成 Root 自动续跑（见 `Q-KER-2`）；detached 内部任务用 Ephemeral，ephemeral detached ForkFrom 合法（源仍注册时即使已 Terminated/Deleted 也可捕获前缀，Bot 已删仍拒绝）。
- **Budgets**：`max_tool_steps`/`max_model_calls` 是 Thread 循环硬限，超限收敛为终态 `budget_exceeded` 失败并只 settle 一次；`deadline_ms` 在 root 激活时经 `HookHost::schedule_deadline`（token 为线程 id）安排，到点 `interrupt_thread` 协作取消，取消后迟到模型/工具结果丢弃，settle/close/interrupt 清理 deadline。
- **driver**：`driver: Option<Arc<dyn ModelDriver>>` 为 `Some` 时覆盖；`None` 时 ForkFrom（含 recall/collector）继承源 driver/model，Fresh 使用 `background_driver`；调度模型池按线程 driver 的 `(driver_name(), model_name())` 匹配。**可见 tools 与权限分离**：`ToolSource::specs`/`ModelInput` 工具列表/顺序/schema 是 Bot 级静态（同 Bot 同 generation 全线程一致），不因线程/任务权限或 `ToolPolicy` 过滤，源与所有 fork/Fresh/owned task 字节一致；`tool_policy` 只在派发层授权（`All|Allow|None`）。受限线程在**开头一次**追加核心 canonical `ToolPermissions` special block（fork 在 own init 固定序、普通受限线程在创建 init/首请求前一次、内部 recall/collector/tidy fork 在 init/首请求前一次；payload 列 allowed/forbidden 工具名与固定说明），后续请求复用历史中的该块、不每请求重发新块；可见 tools 仍不裁剪；核心代码维护权限核心状态（字段核心定义严格校验，非插件可写状态）。模型调用禁止工具时派发层在 owner 调用前直接返回 `is_error` canonical ToolResult（不执行工具、不产生副作用、不启 Job、不进幂等 guard），Thread 继续运行，允许工具正常执行；未知工具返回 `unknown_tool`，重名 owner 首者保留并记诊断。`ToolPermissions` 由核心线程构造读取 ToolPolicy 与稳定可见工具列表生成，由 lane 校验追加，不绕过 lane；插件只可经 `allowed_core_blocks` 提案允许的核心块（如 tools 的 `ToolUnavailable`），不能写核心状态。
- **task_tag/Internal**：`task_tag` 为 opaque；visibility `Public|Internal` 由 durability/task_tag 派生（`TaskContext::is_internal()` / `Thread::is_internal()`），供 S6 过滤与插件 lifecycle hooks 递归抑制/注册判断。
- **投影**：所有线程/任务统一 `Full` 投影（整条逻辑链，含 canonical special block 消息）；无窗口投影/锚点/投影 scope 概念。任务指令/纠错（memory 插件 Plugin 块）、权限/记忆/工具/通知（核心 10 类或插件 Plugin 块）全部是 canonical 消息，只追加在共享前缀之后（canonical own 段），不改 system/tools/shared history；不存在请求级临时注入。
- `ForkPoint` 无 `terminal_error`/pending error 字段、无插件 state 快照；源尚未追加的 `ErrorContext` 不继承，追加后的块随共享前缀只读继承；fork 自己的错误只追加在 fork own 段末尾。可重试模型失败不回滚请求边界已追加的 special block（不写模型响应/失败事件，重试复用同一块且不重复）。
- 内部任务与非 fork 形态表：

| 任务/形态 | 来源 | ownership | durability | priority | 说明 |
|---|---|---|---|---|---|
| recall | ForkFrom 源（首请求前捕获点；wake sync 追加的 `memory.change` Plugin 块已在共享前缀中） | SourceSubthread | Ephemeral | EqualSource | Full 缓存兼容 fork；继承源 Bot 级 system/tools/model/driver/options、核心 Thread-scope 账本/核心状态与共享前缀（不复制插件目录）；owned_by=memory 插件（经 lifecycle 注册任务 hooks）；own tail 固定 init 块含核心 `ToolPermissions` + `memory.task_instruction` Plugin 块（经 `enqueue_plugin_block`）单块；dispatch 只允许 4 个 memory 只读工具 |
| collector | ForkFrom 源（root-turn 结束点语义；live 经 lane ForkFrom 等待 observation 封存发布后捕获，可能晚于结束点，P2 提供精确封存后接口；恢复 pending 回退普通 ForkFrom） | BotRootDetached | Ephemeral | LowFloor(200) | Full 缓存兼容 fork；继承源 Bot 级 system/tools/model/driver/options、核心 Thread-scope 账本/核心状态与共享前缀；owned_by=memory 插件；own tail init 块 + `memory.task_instruction` Plugin 块单块 + `memory.correction`；dispatch 只允许 4 个 memory 只读工具 |
| tidy | Fresh（非 fork） | BotRootDetached | Ephemeral | LowFloor(200) | 独立后台整理任务；不共享/不要求源缓存前缀；owned_by=memory 插件；受限 `ToolPermissions` 一次 + `memory.task_instruction` Plugin 块单块 + `memory.correction`；dispatch 只允许 4 个 memory 只读工具 |
| subagent | Fresh（非 fork） | BotRootDetached | Ephemeral | EqualSource | 独立 Automated Thread，自有上下文/Bot 级 system/tools；`SubagentPrompt` 核心块单块；owned_by=tools 插件（P3）；非 ForkFrom |

- ephemeral 不挂 storage 订阅、零持久行、不进恢复、重启即消失；visibility `Public|Internal` 由 durability/task_tag 派生（Internal 协议一律 `not_found`，见 [`protocol.md`](protocol.md)）。
- `hint: Option<HintSpec>` 不再生成独立 synthetic 文本：fork 每次都自动生成 `ForkHint` core special block，`hint` 仅提供可选 title 并入其 payload；无 title 仍生成默认 `ForkHint`。记忆内部 owned tasks 用 `TaskSpec.hint=None` + 单条 `memory.task_instruction` Plugin 块经 `enqueue_plugin_block`/wake=true synthetic inbox 一次投递完整指令（无重复块/无其他渠道重复全文），`plugin_id=memory`、`plugin_kind=memory.task_instruction`，`data.task_kind=recall|collect|tidy`；主线程/用户 fork 该块恒 0 次。`memory.correction` 单块本身作为 wake=true synthetic 输入，不再另发短文本。权限 `ToolPermissions` 在受限线程开始时一次注入，后续复用（见上）。

## 特殊块追加边界与时序

- **只读 hook + lane 追加 + 核心账本**：Thread lane 只在固定边界调用**该线程已注册**的插件 hook（生命周期由 [`plugins.md`](plugins.md) 的 `ThreadHookRegistrar` 建立；未注册不调用）；hook 只读（拿到冻结只读快照，绝不直接写 Thread 状态/历史/消息/事件，INV-THR-2），返回 `Empty`/`ProposalSet{blocks, core_blocks}`/`Gate`/`ForkInitResult`/`Observed`，无 state 更新/任意 key-value/事件信封（INV-PLG-5）。lane 做通用校验（Plugin 块 owner/`plugin_kind`/非空净化 body/canonical data/大小、核心块 `allowed_core_blocks`、单块/marker/format_version/payload/provenance/结构/同批去重；语义去重由插件基于只读历史/`own_blocks`/自己目录负责），再以同一 durable 批（`message.appended`/inbox 交付 + 核心 `thread.hook_executed` 事件/`thread_hook_ledger` 投影（字段 `scope`/`owner`/`stage`/`occurrence`/`outcome`/`block_ids`，见 [`persistence.md`](persistence.md)）+ 必要核心状态）原子追加 canonical special block 消息；`outcome`/`block_ids` 由核心派生，插件不可写账本/核心状态。核心账本 stage/once/自动跳过与 fork 继承规则（`ThreadInit` 每线程一次、`ForkInit` 每 fork 一次 fork-local、`FirstModelRequest` 每 RootTurn 一次、`RestartRecovery` 按核心 recovery occurrence、`TurnSettled`/`ThreadClosed`/`InboxDelivered` 恰一次；`WakeSync`/`PreResponseGate` 不简单 once；Thread-scope 核心账本/核心状态按核心规则 fork 继承，RootTurn/Message 不继承）唯一定义见 [`plugins.md`](plugins.md)；不读写任何 metadata 控制键。旧块永不改写/删除/隐藏/压缩；终止/删除/墓碑后不再追加；ephemeral 仅内存 own 段、重启消失；`Thread::recover` 重建时按持久块与核心账本幂等不重复追加。
- **Wake sync（memory `memory.change` Plugin 块）**：每次唤醒触发时、pre-response gate 与 recall fork **之前**在 lane 内调用已注册的 `WakeSync` hook（仅 memory 插件为 User-origin 主聊天线程注册：`origin==User`、非 internal、无 task_tag；Automated 线程不注册；`WakeSync` 不简单 once，可多次/declined 后再激活）。memory 插件用只读历史/`own_blocks` 最新 `memory.change` 块的 `data.to_revision`（或自己目录创建基线；无基线与块时按最旧/失效同步不跳过）与 Bot 当前 memory revision 比较：落后则按 change history 计算区间 diff（三档降级见 [`memory-store.md`](memory-store.md)），在 Thread own 段末尾追加**恰好一个** `memory.change` Plugin 块（`plugin_id=memory`、`plugin_kind=memory.change`）；未落后不产生块；不写核心状态，不按每次记忆写入广播/inbox 堆积。gate `Declined`/`Cancelled` 不回滚已追加块（输入留 pending；后续激活由最新块/目录再判断，已同步则不重复）；Store 只读/不可用/损坏时跳过同步、不阻塞，下次唤醒重试；recall/collector fork 在 wake sync 之后捕获源 head，因此共享前缀包含该块（插件目录不复制）。
- **触发器交付与 `ErrorContext`**：gate Ready 后 `inbox.delivered` 将触发批次提升为 canonical 消息（synthetic 指令/通知按各 kind/Plugin 块单块交付）。若存在最近一条终态不可重试错误且本次交付包含 `item_type=user` 消息，在该 user 消息之后追加一次 `ErrorContext` 核心 special block（同 durable 批优先、不改写旧 user 消息；synthetic 不消耗该错误；无后续 user 不追加；可重试错误不注入；恢复/fork/重试不重复；只取最近一条终态错误；固定紧凑 JSON 键序 `agos_code`,`message`,`retryable`，`retryable` 恒 `false`，`agos_code` 缺失输出 `null`，标准转义无额外字段/空白）；核心代码维护 ErrorContext 核心状态（pending/已附加消息等），无插件可写状态。
- **首模型请求前（memory `memory.context` / 权限 / 工具失效）**：User-origin 主聊天线程在 gate/recall 完成、触发消息交付后、首个模型请求前，由已注册的 `FirstModelRequest` hook 处理（核心账本每 RootTurn 每插件恰一次：即使结果为 Empty 也记录，之后同 root 工具续接/模型重试/重启同 root 自动跳过）：memory 插件捕获最新 `MemoryView`+`RecallResult` 渲染 `render_context` 完整正文，若非空且渲染字节/清洗后 body hash 与只读历史/`own_blocks` 最近一个 `memory.context` Plugin 块的 body 不同，则提案一个新块；相同（或为空/None）不提案、直接复用最近块，旧块永久保留并随后续请求继续发送；同 root 内冻结快照、工具续接/模型重试/重新调度复用不重复，下一 root turn 新 trigger 才重新比较；不做隐藏/压缩/删除；无 RootTurn/Thread 状态，核心账本+历史决定。普通非 fork 受限线程在创建 init 或首请求前追加一次核心 `ToolPermissions`；非 fork 线程在首请求前按当前注册表与核心 ToolUnavailable 状态检测 `ToolUnavailable`（fork/重启恢复边界同样检测），仅在缺失签名变化时追加新块（可由核心或 tools 插件经 `allowed_core_blocks` 提案）；所有 `ToolUnavailable` 块追加都在 fork own 段/本线程 own 段，不写源。
- **Fork init**：见轻量 fork 节固定顺序（取消收尾保留 canonical ToolResult 后核心固定块 `ForkHint` → `BackgroundTaskSnapshot` → `UnfinishedToolCalls` → `ToolPermissions`（受限时）→ `ToolUnavailable`（缺失签名变化时）→ 插件 `ForkInit` 提案 Plugin/允许核心块）；每类/每插件 init 恰一次、无内容省略；核心同批写 `ForkInit` 账本与继承的核心 Thread-scope 账本/核心状态；源 Job/通知不投递/不继承 fork，fork 新 Job 归 fork；`thread.forked` 不进模型消息前缀，源历史逐字节不变。
- **重启恢复**：保留现有清理（过期未完成工具 `tool.call.failed(cancelled)` + is_error ToolResult、未响应 `model.failed(cancelled)`、step checkpoint、运行中 Job 取消与 `wake=false` 通知）；顶层 User Root 自动续跑写 `execution.interrupted(recovery)`/`turn.resumed{trigger,attempt}` 并以 `wake=true` synthetic inbox 交付**单块 `RestartNotice`**（固定文案；attempt 上限 10；按 RestartNotice kind 与 turn.resumed 事件识别触发；不重复投递）；`Restoring` lifecycle 重建 hook 后，`RestartRecovery` hook 的提案随核心清理批写入（核心账本按 recovery occurrence once：同 episode 重入跳过，新 restart 新 occurrence 可再调用，插件按只读历史/自己目录避免重复块）；重启恢复/fork/首请求前按当前注册表与核心状态检测并仅在签名变化时追加 `ToolUnavailable`（必要时含恢复可用后的过期/可用块）；**不**追加额外 `BackgroundTaskSnapshot`、不复制源 Job/子线程；子线程/detached/内部任务/history_only 不自动恢复。
- **纠错与 owned tasks**：memory 插件创建的 owned recall/collector/tidy 任务在校验/解析失败后，下一次唤醒输入是 `wake=true` synthetic inbox 的单块 `memory.correction` Plugin 块（经 `enqueue_plugin_block`；只含 previous_error 与原任务/root/thread 引用；≤2 次由插件目录 pending/attempt + 只读 `own_blocks` 计数推导，每次新块、旧块保留；不再另发短 synthetic 文本）；owned recall/collector/tidy 完整指令只以单块 `memory.task_instruction` Plugin 块一次交付（`hint=None`、marker 恰一次；工具续接/重试/纠错/重派复用同一条指令）；subagent prompt 只以单块核心 `SubagentPrompt` 交付一次（Fresh own 段；若 fork 则在共享前缀后）；Job/Subagent 完成/失败/取消/运行通知以单块核心 `JobNotification`/`SubagentNotification` 经既有 inbox 交付（保留 notification_id/dedup/wait 消费/wake=false 取消/重启语义，只归所属线程，fork 不继承源通知）；owned tasks 由插件经 `PluginHost` 创建并经 lifecycle 注册任务 hooks（`TurnSettled`/`ThreadClosed`/`InboxDelivered` 等），ephemeral 重启由插件 `startup()` 从自己目录 pending 幂等重建，不写核心状态；不触发源 collector/journal 递归。
- **不变量与无压缩**：所有 special block 追加是请求边界副作用：可重试模型失败不回滚已追加块/核心账本已记录 once，重试复用同字节且不重复；中断/终止/删除不回滚已持久块，Bot 删除/关闭后既有 durable 块只读保留不再追加；空闲整理/collector 仅在自身新任务 own 段追加其 `memory.task_instruction`/核心 `ToolPermissions`/`memory.correction`，不写源线程、不触发递归、ephemeral 块重启消失；v0 **不支持上下文压缩**（`Capability::Compaction` 仅占位、注册即 UnsupportedCapability、请求 UNSUPPORTED；未来需核心显式 compaction 事务/检查点/投影/缓存/INV 修订，普通 hook 不得改历史），不提供旧 special block 的隐藏/截断/删除/重写；旧块永久保留，新块只追加在 own 段末尾。

## Gate 与 TurnSettled

- gate：Blocked 且有新输入、首次激活 root turn 前调用注册该线程的 `PreResponseGate` hook（返回 `Gate(Proceed | Pending(GateId))`；不简单 once）；任一 `Pending{gat_..}` 则记 pending gate（核心内存态/核心 gate fence 状态），不入 scheduler、不占槽、不占 lane、无 turn 事件（lane 空闲可处理 interrupt/delete/background 返回 `conflict`）。**完整 fence**：请求时捕获 `gate_id` + `root`（线程/触发消息）+ 选中触发批次全部消息 id；`complete_turn_gate(gate_id, outcome)` 仅在 gate_id 匹配且当前选择批次与 captured 完全一致、生命周期仍 Active 时继续激活；重复完成、未知/旧 gate、trigger 取消/替换/删除、批次变化、terminate/interrupt/close/restart 后迟到的 Ready 一律忽略或清 gate，不激活未经审的新 root（输入留 pending inbox）。`Declined` 拒绝该 root 激活并留输入 pending（不自动重跑）；`Cancelled` 清 gate 留输入；interrupt 清 gate 并由 kernel 级联到 SourceSubthread 任务（detached 不随）；续接/重试不走 gate；默认无 gate 行为不变；插件失败/panic→`Proceed`+诊断，插件只返回决策，不写核心 gate 状态。
- `GateOutcome = Ready | Declined | Cancelled`：recall 的超时/失败/非法输出降级是 memory 插件 attempt 的内部状态（静态降级注入），gate 完成仍是 `Ready`；`Declined` 表示拒绝该 root turn 激活（输入留 pending inbox）；gate pending 期间 `thread.background` 返回 `conflict`（无 turn 存在）。
- settled：同 `RootTurnKey{thread_id, trigger_message_id}` 整组执行（最终无工具响应/终态失败/取消/关闭/恢复取消/预算超限）只触发一次已注册的 `TurnSettled` hook（含插件 owned task），核心在该生命周期写 `thread.hook_executed` 账本（`Observed`/`Empty`，恰一次、RootTurn 不继承）；`TurnSettled`/`ThreadClosed`/`InboxDelivered` 等 observation hook 在终态/关闭/交付批次封批前运行（hook 读取含待提交事件的内部预览历史，外部历史仍不可见），其 ledger 与终态/关闭/交付事件合并同一 durable 批并统一发布——终态可见即 hook 已完成且 ledger 同批，崩溃整批回滚；成功自动续跑的恢复保持 root 未结算直至续跑终态，不再结算旧的被取消片段。富形状只带引用、O(turn) 有界：

```rust
pub struct TurnSettled {
    pub bot_id: BotId, pub thread_id: ThreadId,
    pub root: RootTurnKey,
    pub turn_ids: Vec<TurnId>,                       // 本 root turn 全部内部 turn
    pub trigger_message_id: MessageId,
    pub final_reply_message_id: Option<MessageId>,  // collector 经 thread_history 回查最终回复
    pub message_ids: Vec<MessageId>,                // 本 root turn 范围消息
    pub tool_call_ids: Vec<ToolCallId>,
    pub outcome: TurnOutcome,                       // Completed | Failed | Cancelled
    pub task_tag: Option<TaskTag>,
}
```

- hook 执行点：插件 `BotPlugin::system_sections()` 贡献 Bot 级确定性静态 system 段，按组合根注入的 factory 顺序为所有线程（含 Automated fork、Fresh、owned task）收集（注册序即执行序，Thread/kernel 不重排；同一 Bot 同一 generation 逐字节相同，静态 usage 是唯一前导 system）；`tool_source()` 提供 Bot 级可见 tools；插件通过 `on_thread_lifecycle(Creating/Forking/Restoring/Attached)` 经 `ThreadHookRegistrar` 为具体线程注册 hooks（`ThreadInit`/`WakeSync`/`PreResponseGate`/`ForkInit`/`RestartRecovery`/`FirstModelRequest`/`TurnSettled`/`ThreadClosed`/`InboxDelivered`；无静态 selector，绑定不持久化、由 lifecycle 重建）；`on_thread_hook` 只在固定边界被调用，返回只读结果由 lane 通用校验/同批写块+核心账本+核心状态（插件不感知具体业务核心块语义、不直接写 Thread/DB）。动态记忆等 hooks、gate、collector 递归是否注册由插件依 `ThreadInfoView` 决定（memory 仅 User-origin 主聊天线程注册动态主记忆 hooks；owned tasks 另注册任务 hooks）。Thread 在模型 worker 中锁外只读收集 `system_sections` 并从已封存 canonical 历史组装 `ModelInput`；special block（核心 10 类/Plugin 块）已在历史中按位置投影，不存在请求级临时注入；受限 `ToolPolicy` 由 lane 开头一次的 canonical `ToolPermissions` 块承载。hook 不持状态锁、不做长 I/O、不在 lane 内写 Thread（dispatch 提交结构：封存→快照→解锁→hook→组输入→调 driver→回锁应用结果；special block 追加由 lane 在固定边界先收集只读结果再封段并同批写核心账本）。

## 端口（thread 定义；kernel 实现）

```rust
pub trait ThreadHost: Send + Sync {
    fn submit_lane(&self, thread: ThreadId, cmd: ThreadCommand);
    fn spawn_blocking(&self, job: Box<dyn FnOnce() + Send>);
    fn schedule_timer(&self, key: TimerKey, at: Instant) -> TimerGuard;
    fn request_wake(&self, thread: ThreadId); fn slot_released(&self, thread: ThreadId);
    fn begin_wait(&self, parent: ThreadId, child: ThreadId, call: ToolCallId) -> WaitOutcome;
    fn end_wait(&self, parent: ThreadId, child: ThreadId, call: ToolCallId);
    fn schedule_retry(&self, thread: ThreadId, at: Instant);
    fn begin_tools(&self, thread: ThreadId) {} fn end_tools(&self, thread: ThreadId) {} fn record_diagnostic(&self, message: String) {}
    fn fork_from_point(&self, point: ForkPoint, opts: ForkOptions) -> Result<ThreadId, ForkError>;
    fn history(&self, q: HistoryQuery) -> Result<HistoryPage, HistoryError>;
    fn ids(&self) -> &dyn IdGenerator; fn now(&self) -> Timestamp;
}
pub trait HookHost: Send + Sync {
    fn spawn_task_thread(&self, spec: TaskSpec) -> Result<ThreadId, HostError>;
    fn capture_fork_point(&self, id: &ThreadId) -> Result<ForkPoint, HostError>;
    fn spawn_task_thread_at(&self, point: ForkPoint, spec: TaskSpec) -> Result<ThreadId, HostError>;
    fn wake_thread(&self, id: &ThreadId, input: WakeInput) -> Result<(), HostError>;
    fn interrupt_thread(&self, id: &ThreadId) -> Result<bool, HostError>;
    fn retire_thread(&self, id: &ThreadId) -> Result<(), HostError>;
    fn complete_turn_gate(&self, id: &ThreadId, g: &GateId, o: GateOutcome) -> Result<(), HostError>;
    fn thread_history(&self, bot: &BotId, id: &ThreadId, q: HistoryQuery) -> Result<HistorySnapshot, HostError>;
    fn background_driver(&self) -> Arc<dyn ModelDriver>;
    fn schedule_deadline(&self, t: DeadlineToken, at: Timestamp) -> Result<(), HostError>;
    fn cancel_deadline(&self, t: &DeadlineToken) -> Result<(), HostError>;
    fn spawn_blocking(&self, f: BoxedTask) -> Result<(), SpawnError>;
    fn now(&self) -> Timestamp; fn ids(&self) -> &dyn IdGenerator;
}
```

- 其它核心端口与任务类型（`ThreadHost`、`HookHost`、`HistorySource`、`ToolSource`、`ToolSpec`、`ToolPolicy`、`TaskSpec`、`ForkOptions`、`ForkPoint`、`TaskContext`、`GateDecision`/`GateOutcome`、`IdleStatus`、`TimerKey`/`TimerGuard`、`DeadlineToken`、`TOOL_PERMISSION_MARKER`/`tool_permission_note`/`permission_denied_message`）在 `agos-thread` 定义；`GateId` 复用 domain。插件 L1 框架契约（`PluginFactory`/`BotPlugin`/`PluginHost`/`PluginManifest`）定义在 `agos-plugin`；Thread 侧契约类型（`ThreadLifecycleEvent`/`ThreadHookRegistrar`/`ThreadLifecycleCtx`/`ThreadHookCtx`/`ThreadHookStage`/`ThreadHookMask`/`ProposalSet`/`PluginBlockDraft`/`CoreBlockProposal`/`HookOutcome`/`PluginGateDecision`/`ForkInitResult`/`PluginError`/`PluginThreadRuntime` 等）实际定义在 `agos-thread::plugin_hooks`，由 `agos-plugin` re-export（类型归属见 [`repository.md`](repository.md)、语义见 [`plugins.md`](plugins.md)）；旧外部扩展 API `ContextHook`/`LifecycleObserver`/`PreResponseGate`/`ExtensionRuntime` 由插件框架适配替代，不保留双轨。
- 具体形状：`ToolSource{specs(&TaskContext)->Vec<ToolSpec>; start(ToolCallRequest,&TaskContext)->Result<ToolExecution,ToolError>}`（由插件 `tool_source()` 贡献，Bot 级稳定顺序），`ToolSpec{name: ToolName, description, parameters: JsonValue, waitability: Waitability}`，`ToolPolicy{All,Allow(BTreeSet<ToolName>),None}`；thread lane 在固定边界调用已注册插件 hook（`ThreadHookRegistrar` 绑定；`on_thread_hook` 返回 `HookOutcome`，只读），由 lane 校验并同批写入 canonical special block、核心 `thread.hook_executed` 账本与核心状态；核心 gate 维护 fence/pending，插件只返回 `Gate(Proceed|Pending(GateId))`；无旧状态初始化钩子/状态更新提案/请求级注入对象。`HookHost` 另含核心内部只读查询/受控动作/回调定时方法（`list_bot_threads/full_history/settled_turns/schedule_callback/cancel_callback` 等，插件不直接使用，插件只见 `PluginHost`）与独立 `HistorySource` 端口（`thread_history/bot_threads/settled_turns`），均不含业务术语；无任意事件发布接口。
- 插件生命周期与后台/idle 能力由 `BotPlugin`（[`plugins.md`](plugins.md)）提供：`startup`、`on_bot_deleted`、`shutdown`、`busy_snapshot`、`wait_idle`、`work_counts`、`background_thread`、`cancel_thread_work`、`converge_closed_threads` 默认 no-op；插件 owned tasks/后台/timer 归 Bot/插件，`PluginHost` 只暴露受控动作（见 [`plugins.md`](plugins.md)）。不提供任意插件事件信封或插件事件发布 API；核心 job/tool 事件仍为核心事件，经 kernel 内部接缝由核心校验写入。
- `ForkPoint{source,bot,head,open_tools:Vec<OpenToolSnapshot>,open_turns:Vec<OpenTurnSnapshot>,active_jobs,source_base_priority,bot_base_priority,core_ledger,core_state}`（`core_ledger` 仅为已缓存的 Thread-scope 可继承核心账本（仅 ThreadInit 等继承项，不含本 fork 的 ForkInit/ThreadClosed 等 fork-local 记录），捕获为 O(1)+O(active) 不随历史增长；observation hook 运行、封存至同步 publish 入队完成前拒绝直接 capture/fork（`capture_fork_point`/`spawn_task_thread_at`/`create_fork_from_point` 对预览或陈旧/缺 head 点返回 Conflict，不暴露 preview/未发布 head 段；lane 往返的 ForkFrom 等待封存发布后捕获）；`point.head` 必须与源 committed head 存在性一致且 ptr 命中已提交链（当前 head 为 O(1) 快路径，陈旧/历史点沿已提交父链校验）；durable 与 ephemeral 同样要求发布后的源前缀一致；fork 只基于已发布 committed 段；仅本 stage 存在实际注册的 observation hook 时才构建预览/未发布 fence（无注册 hook 不建预览、不阻塞 fork）；hook 内直接 capture 恒 Conflict，需要 fork 的 hook 须在源批发布后重试或走异步/lane ForkFrom（捕获点可能晚于触发边界；observation hook 职责见 [`plugins.md`](plugins.md)）；`core_state` 仅为权限/ToolUnavailable 等线程级可继承字段，RootTurn/Message 字段清空不继承；无插件 state 快照；插件业务目录不复制）；`OpenTurnState=Requested|RespondedUncheckpointed{consumed_message_ids}`；`ForkError` 区分 SourceUnavailable/InvalidOptions/Internal。`ThreadCommand` 含 EnqueueInbox/Wake/Interrupt/Terminate/Delete/GateComplete/InboxCancel/InboxSetDelivery/RetryDue/CaptureForkPoint/SlotGranted；`Thread::new` 空链/Active/Idle/空 inbox 并由核心初始化核心自有状态默认值（不写任何 `memory.last_memory_revision` 等插件键），`Thread::new_root` 封存 `thread.created` init 段，`Thread::from_fork(_titled)`/`init_from_fork` 纯内存构造（不落盘，init 段写入继承的核心 Thread-scope 账本/核心状态、核心固定块与插件 `ForkInit` 提案块；同批写 `ForkInit` 账本）。
- init 批次接入：`Thread::new_root` 与 `Thread::from_fork*` 将 init 段对应的 durable `ThreadEventBatch` 保存在线程内（`initial_batch()` 可查看），通过 `publish_initial_batch()` 向当前订阅者同步投递恰好一次（或 `take_initial_batch()` 取走自行入队，二选一一次性）；S3 接线顺序为创建线程 → 先 `subscribe` 挂 storage 订阅者 → 调用 `publish_initial_batch()`，保证 `thread.created`/`thread.forked` 等 init 事件不漏持久化、不重复发布；重复调用返回 `None`。
- 订阅：`Thread::subscribe/unsubscribe` 生成 `subscription_` id；publish 同步调每个 `on_batch_published`（入队），`on_delivery` 每订阅由宿主 `spawn_blocking` 异步单飞 FIFO；慢订阅不影响发布/lane。`HistoryChain{head: Option<Arc<HistorySegment>>, draft: SegmentDraft{events,messages}}`，每 durable 事务封一个新段（`seg_` 由 host ids 注入），纯 volatile 不封段；`OwnHistory`/`own_dedup_exists` 仅遍历 owner 为自身的 own 段。
- 定时器两套并存：`schedule_timer`（Thread 循环内部定时：重试等待、gate 超时等，到点投递 lane 命令，取消后不触发）与 `schedule_deadline`（扩展任务语义截止，到点 `interrupt_thread` 协作取消）。
- `spawn_blocking` 两态并存：`ThreadHost` 是 fire-and-forget（丢任务无所谓）；`HookHost` 是 try_spawn（shutdown 返回错误不静默丢）。
- `ThreadHost::schedule_retry` 只投递内存重试等待；`wait` 跨线程拒绝，`begin_wait` 仅创建者父线程可等待自己的子线程；`begin_tools`/`end_tools` 默认钩子通知调度阶段。**槽位许可**：模型请求置等待槽位态并 `request_wake`，kernel 收到 `StartModel` 后以当前请求 serial 投递 `ThreadCommand::SlotGranted`；serial 匹配且 Active 才启动 worker，迟到/重复/取消后的许可幂等 `slot_released` 释放分配；worker 在驱动返回或 panic 后先 Drop guard 幂等 `slot_released` 再投递终态信号，等待许可不占 lane/worker。
- 恢复接口：`Thread::restore(config, ThreadRestoreData)` 只消费 own 快照（`status` 必填，Active 需 `head`；`pending_inbox`、open tool calls、jobs、turns/checkpoints（含 `history_only`）、`resume_counts`、own terminal error 摘要、`interrupted_suspended`、`fork` 元数据、`auto_resume`、核心账本投影/核心自有状态）并引用共享图 `head` Arc，不加载/复制前缀，也不挂订阅/注册（由 kernel 负责）；`restore_fork()` 可查 fork 元数据；`Restoring` lifecycle 随后由插件重建 hook 注册与插件索引/目录对账。
- `Thread::recover()` 只扫 own 段并幂等发布 durable 批次：过期未完成 tool call 统一 `tool.call.failed(cancelled)` + is_error 工具结果消息，open model.requested 补 `model.failed(cancelled)`，responded 未 checkpoint 补 `step.checkpointed`（消费 id 取同 turn checkpoint 或空），running Job 补 `job.completed(cancelled)` 并按通知矩阵补 `wake=false` synthetic 通知（content 为对应单块 `JobNotification`/`SubagentNotification`）；已终态直接复用不重复追加。顶层用户 Root（`auto_resume` 且非 `interrupted_suspended`）对未终止 turn 续跑：写 `execution.interrupted(recovery)`、`turn.resumed{trigger, attempt}` 与 `wake=true` synthetic inbox（content 为单块 `RestartNotice` core special block，固定文案 `The server restarted while you were working. Continue from where you left off without repeating completed work.`；触发识别按 RestartNotice kind/TurnResumed，不依赖 metadata），attempt 基于原触发消息计数（restart synthetic 追溯到最近 `turn.resumed` 触发 id），超过 10 次写 `execution.interrupted(resume_exhausted)` 与 `resume_exhausted` 终止错误、不再入队；子线程/detached/owned task/history_only 不自动恢复。重启恢复保留既有清理，仅追加必要 `RestartNotice` 与 `ToolUnavailable`（签名变化时），不追加 `BackgroundTaskSnapshot`；已注册插件的 `RestartRecovery` 提案与核心清理同批写入并由核心账本按 recovery occurrence once 记录（同 episode 重入跳过、不重复注入）；恢复后从持久历史/核心账本/核心状态/插件目录重建（插件目录损坏只插件 `Degraded`；核心恢复不依赖插件目录），恢复当前 root 使用 effective original trigger；末尾批次丢失按旧核心账本重算一次且不重复已持久块；插件 owned tasks 由插件 `startup()` 从自己目录 pending 幂等重建。kernel 注册调度后调用 `resume_recovered_work()` 触发恢复后的 pending wake。
- 恢复/关闭接缝：`cancel_active_token()` 仅取消在途模型取消令牌不写事件；`delete_tombstone(_and_wait)` 在 Bot 已删时经 lane 只发布 `thread.deleted` 墓碑；`terminate_and_wait`/`delete_and_wait` 等待 lane 发布终态批次；`current_lane_thread()` 暴露当前 lane 线程供 host 定时/路由；`resume_recovered_work()` 在恢复启动期间线程已处于等待槽位时重新 `request_wake`，否则触发 pending inbox 激活。`ThreadConfig.max_model_retries` 与 `ThreadEnv.max_model_retries`（默认 3；kernel runtime 配置以同一值传入 root/restored/fork 线程，fork 通过 `ThreadEnv` 继承）限定每 turn 可重试模型错误次数；`ThreadState.active_jobs` 由核心 job 事件（`job.started/job.completed`）增量维护并在终态/关闭清理；中断/终止/删除清空工具阶段调度标志（`running_tools`）以便后续唤醒。

## 约束

- **INV-HIST-1**：`HistorySegment` 创建后不可变（Arc 共享，不修改既有段内容；canonical special block 消息同样不可变、只追加）。
- **INV-HIST-2**：每个线程的 own 段构成单线链；共享段 parent 链不得成环或分叉。
- **INV-HIST-3**：共享段只增不删不改；tombstone 后 durable fork 前缀仍可读（恢复只要求段存在且链合法）；旧 special block 永不改写/删除/隐藏/压缩。
- **INV-HIST-4**：fork 的共享前缀模型投影（含历史 special block 与 Plugin 块）与源线程在 fork 时点逐字节一致；取消收尾、核心固定 init special blocks 与插件 `ForkInit` 提案块只追加在前缀之后，插件目录不复制、无插件 state 快照。
- **INV-HIST-5**：fork 创建/删除为 O(1)+O(active)、零前缀事件/消息/投影行、零 ID 重映射；fork-of-fork 捕获 head 不展开链。
- **INV-HIST-6**：fork init 收尾事件不改变活跃 ledger；投影允许孤儿 terminal 行（无 started 的 terminal 保留为历史呈现行，不入活跃恢复）。
- **INV-THR-1**：同 Thread 串行、跨 Thread 并行；持锁不做 I/O、不调外部 hook、不等另一 lane。
- **INV-THR-2**：hook 只读：未注册 stage 不调用；在锁外拿只读快照、不持锁/不做长 I/O、不直接写 Thread 状态/历史/消息/事件/核心账本/核心 DB；插件只返回 `HookOutcome`（Plugin/Core block 提案、Gate 决策、ForkInit blocks），special block 只能由 Thread lane 在固定边界校验后以 durable 批（`message.appended`/inbox 交付 + 核心 `thread.hook_executed` 账本 + 核心状态）追加，禁止请求级临时注入/state 更新，proposal 不改写旧块。
- **INV-THR-3**：inbox 入队幂等（同 id+thread+type 返回既有项）；steer/queue 边界规则固定；fork dedup 只查 own tail，不查共享前缀。
- **INV-THR-4**：生命周期终止/删除幂等收敛；ephemeral `retire_thread` 为 O(1) 幂等、零存储，busy 在清理完成后才清。
- **INV-THR-5**：gate pending 不占槽、不占 lane、无 turn 事件；完成带 fence 校验；interrupt/删除清 gate；gate pending 时 `thread.background` 返回 `conflict`。
- **INV-THR-6**：每个 `RootTurnKey` 完整执行只触发恰好一次 `TurnSettled` hook（含插件 owned task），核心在 hook 完成后与终态事件同一 durable 批写入 `thread.hook_executed` 账本（`Observed`/`Empty`，RootTurn scope 不继承）；终态对外可见前 hook/ledger 已完成，崩溃整批回滚；重复/重入结算不重复调用。
- **INV-THR-8**：外部 fork 必须经源 lane 往返捕获 `ForkPoint`（O(1) head + O(active) 活跃快照，无插件 state 快照/不复制插件目录）后在 lane 外创建；observation hook 运行、封存至 publish 入队完成前拒绝直接 capture/fork（不得暴露未封存/未发布 head；创建校验 `point.head` 与源 committed head 存在性一致且 ptr 命中已提交链，durable/ephemeral 一致；无已注册 observation hook 的 stage 不建预览/fence）；lane 往返的 ForkFrom 等待封存发布后捕获；fork 只基于已发布 committed 段；在源 lane 内调用 `spawn_task_thread` 返回 `HostError::Reentrant`；fork init 仅能在共享前缀之后追加自身事件/取消收尾/核心固定 special blocks/插件 `ForkInit` blocks 与核心规则继承的 Thread-scope 账本/核心状态，不得改写源或复制插件业务数据。
- **INV-THR-9**：ThreadOrigin 创建后不可变并随 `thread.created`/`threads.origin` 持久化与恢复；用户入口（create_thread、用户 fork/fork-of-fork）默认 `User`，`spawn_task_thread`/`TaskSpec`、`ForkFactory` 及内部任务为 `Automated`；`SystemPrompt`/`ToolProvider` 静态贡献为 Bot 级同一 generation 所有线程（含 Automated fork/Fresh/owned task）逐字节一致，Automated 不改静态 system/tools/shared history 前缀；插件 lifecycle 依 `ThreadInfoView` 自主注册 hooks（Automated 不自动注册动态主记忆 hooks）；Automated 可见性恒为 `Internal`。
- **INV-THR-10**：special block 追加边界与幂等固定：每条 special block 单独一条 canonical Message（仅该块、非混合、非 assistant）且只由 lane 在固定边界追加/复用 inbox 交付，并与核心 `thread.hook_executed` 账本/必要核心状态同 durable 批原子；插件基于只读历史/`own_blocks`/自己目录做语义去重，lane 做通用结构/单块/Plugin 信封/核心块 `allowed_core_blocks` 校验，不依赖 metadata 控制键、无状态快照/状态更新；`WakeSync` 不简单 once，memory 在 gate/recall fork 前最多追加一个 `memory.change` Plugin 块（未落后不追加；gate 拒绝/取消不回滚，后续由最新块/目录判断）；`FirstModelRequest` 每 RootTurn 每插件由核心账本自动 once（空结果也记录、同 root 重试/续接/重启不重复），memory `memory.context` 按清洗后 body hash 与最近 Plugin 块比较决定追加/复用/跳过（同 root 冻结复用、旧块保留）；fork init 按核心 `ForkHint`→`BackgroundTaskSnapshot`→`UnfinishedToolCalls`→`ToolPermissions`→`ToolUnavailable` 固定序 + 插件 `ForkInit` 块，取消 ToolResult 保留、核心 `ForkInit` 账本 once 且 fork-local；重启仅 `RestartNotice`+必要 `ToolUnavailable`+注册的 `RestartRecovery` 提案（按 occurrence once）；`ErrorContext` 由核心状态判定的下一条 user 后追加一次；`memory.correction` 以自身为 wake=true synthetic 输入且 ≤2 次（插件目录+`own_blocks` 推导）；`memory.task_instruction`/`SubagentPrompt` 完整内容各恰一次；重试/工具续接/中断后恢复/重启/fork 均不重复追加、不回滚已追加块；v0 无压缩、旧块永久保留不隐藏/压缩/删除。

## 实现入口

- `agos-thread`（`Spec: docs/architecture/threads.md`）：状态机/lane/inbox/turn/step/线程生命周期与 hook 调用接缝（绑定由 `agos-plugin` 注册重建，见 [`plugins.md`](plugins.md)）/HistoryChain/轻量 fork 与 init 核心 special blocks/gate/settled/核心端口 trait 定义/核心账本同批写入入口与核心状态。
- S8 基线实现 14 类 special block；P1a 已落地核心执行账本/核心状态/插件状态隔离与 Thread 生命周期 hook 注册；P1b 已落地通用 `SpecialKind::Plugin` 信封全链路（plugin hook/owned task `enqueue_plugin_block`/`own_blocks`、用户/插件源与 provenance、同批块+账本+核心状态、fork/restore 共享前缀与未知旧块通用读取）；P2/P3 按 [`../roadmap.md`](../roadmap.md) 继续迁移 memory/tools，测试要点见 [`testing.md`](testing.md)。

## 待定问题

无。
