# Thread、历史段链与轻量 fork

状态：accepted（2027-01-01）

## 范围

负责：

- Thread 生命周期、执行相位、lane 与锁纪律、inbox/消息/Turn/Step、恢复与终止语义。
- 共享不可变历史段上的 `HistoryChain`、逻辑历史、提交封段与轻量 fork（捕获、init、零复制、删除）。
- 预响应 gate、`TurnSettled` 富形状、`ForkOptions`/`TaskSpec` 统一任务表面、内部任务与 fork/非 fork 形态表。
- hook 执行点与锁外约定（注册与组合根拼接序归 [`kernel.md`](kernel.md)）。

不负责：

- 事件信封/payload 与存储 schema、写入与恢复序列（见 [`persistence.md`](persistence.md)）。
- 调度策略、槽位、等待边与优先级继承（见 [`scheduler.md`](scheduler.md)）。
- 记忆业务逻辑（见 [`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)）。
- Bot 所有权树、级联与重启收敛计划（见 [`kernel.md`](kernel.md)）；模型投影（见 [`models.md`](models.md)）。

## 状态机、lane 与锁纪律

- 生命周期（持久单调）：`Active → Terminated → Deleted`。执行相位（内存）：`Idle | GatePending | Working`。调度相位由 scheduler 派生（见 [`scheduler.md`](scheduler.md)），Thread 经 `ThreadHost` 发意图。
- **ThreadOrigin（显式、创建后不可变）**：`User | Automated`（`agos_domain::ThreadOrigin`，`thread.created` payload 字段并持久化到 `threads.origin`）。用户入口创建默认 `User`：`Kernel::create_thread`/v0 `thread.create`、`Kernel::fork_thread`/v0 `thread.fork`（含 fork-of-fork，`ForkOptions.origin` 默认 `User`）；代码自动 fork/内部任务为 `Automated`：`HookHost::spawn_task_thread`/`TaskSpec`（ForkFrom/Fresh、recall/collector/tidy/subagent）与 `ForkFactory::fork_thread` 强制 `Automated`（`Kernel::fork_thread` 保留显式 `ForkOptions.origin`）。`ThreadConfig.origin`/`ThreadState.origin`/`TaskContext.origin`/`PreResponseCtx.origin`/`TurnSettled.origin` 携带同一值，恢复时由 `threads.origin` 还原，持久化 Automated 线程重启后仍为 Automated。可见性单一规则：仅 `origin == User` 且 durable 且 `task_tag == None` 为 `Public`；Ephemeral、task_tag 或 `Automated`（含 durable 代码 fork）均为 `Internal`（协议 `not_found`）。
- **fork 缓存兼容契约（无例外类别）**：所有真正的 fork（普通 User fork/fork-of-fork、recall fork、collector fork）必须与源 Thread 共享相同 system prompt（含静态 system sections 与 memory usage，按注册序逐字节一致，不含 thread/root/时间/fork hint 内容）、相同可见 tools（名字/描述/schema/顺序/有效 ToolPolicy 继承源，`ToolSource::specs` 不因权限收窄）、相同完整共享 history 前缀（投影/序列化字节一致，无 ID/thread_id/时间戳）与同一 provider/model/options（`ForkOptions.driver=None` 默认继承源 driver/model；同模型独立 driver 实例也同前缀）。fork 自己的任务指令/hint/返回/权限提示/记忆 `TailBlock` 只追加在共享前缀之后；工具续接/模型重试/每 root turn 冻结快照不改变共享前缀。缓存命中固有前提是相同 provider/model/options（显式改模型即换模型）；计算口径见 [`models.md`](models.md) `ProviderCachePrefix`/`match_cache_prefix`（段级 LCP：system→tools→messages，identity 为 provider/model/options 门禁，首个差异之后不计命中）。
- **非 fork 形态**：tidy 是 `TaskOrigin::Fresh` 独立后台整理任务（非 ForkFrom，不共享/不要求源前缀）；subagent 是 `TaskOrigin::Fresh` 独立 Automated Thread（自有上下文/system/tools，不继承源前缀）；二者不归入 fork 契约。`ThreadOrigin::Automated` 只抑制动态 memory hooks/gate/collector 递归，不得改变 fork 继承的静态 system prompt、完整 history 或可见 tools 前缀。
- 每个 Thread 有 `ThreadLane`：FIFO 命令信箱 + 单飞（由共享执行池排空，不每 Thread 常驻线程）。同 Thread 串行、跨 Thread 并行、Step 内工具并行。
- 锁纪律：`Mutex<ThreadState>` 只在 lane 内短临界；持锁不做 I/O、不调外部 hook、不等另一 lane。
- 活跃状态（`pending_inbox`/`tool_calls`/`turns`/`step`/`terminal_error`/`resume_counts`/`interrupted_suspended`/`job_facts`）只从 own 段/own 事件派生；共享前缀不进入活跃 ledger。
- 模型/工具阻塞工作不在 lane 上执行；lane 空闲可处理 interrupt/delete/inbox。
- 中断/终止/删除在 lane 内即时发布终态事件批次并返回，不等待 storage；随后异步取消在途工作，迟到结果丢弃，槽位由驱动实际返回后释放（见 [`models.md`](models.md)、[`scheduler.md`](scheduler.md)）。

## Inbox、消息、Turn 与 Step

- 所有可工作输入统一为持久 `InboxItem{id, type, delivery, wake, source, content, dedup_key, metadata, created_at}`：`type` 为 `user | synthetic`，`delivery` 为 `steer | queue`（默认 `steer`），`wake` 只控制是否唤醒，`metadata` 交付时原样带到 Message。
- 入队幂等：同 `id + thread_id + type` 已存在待交付或已交付消息返回既有项，不追加事件；同 id 字段不匹配返回 conflict。`v0.thread.send` 另以 `(thread_id, dedup_key)` 去重；Thread 侧 `own_dedup_exists` 只扫 own 段与 pending inbox，不扫共享前缀。`wake=false` 项不唤醒、不单独激活 root turn，只随下一次唤醒/边界交付。
- 交付：在安全 Step 边界把待交付项原子提升为 canonical Message（`inbox.delivered`），不合并多条用户消息正文。`steer` 在边界前已入队者按入队序合并一批交付；`queue` 在内部续接全部结束后按 FIFO 每次一条，每次先交付已到达的 steers。
- `inbox.cancelled` 只取消待交付项；`inbox.delivery.changed` 只改待交付项 delivery；对已交付/不存在项 conflict。
- 一次唤醒由一个或多个顺序 turn 组成；`turn_id` 唯一标识模型请求 turn，`trigger_message_id` 是触发消息，内部续接沿用同一触发周期且不重复交付 inbox。
- 工具结果写回 canonical history：每个工具调用终态写一条独立 Message（`source=tool {name}`、`ToolResult`、`wake=false`、`dedup_key=call_id`）。工具级失败不使 Thread 崩溃。
- synthetic 输入（子线程结果、Job 通知、重启续接、转后台提醒等）保留非用户 `source`/`provenance` 与确定性标记；模型投影可按用户角色呈现但不伪装用户原文。重启续接文本固定为 `The server restarted while you were working. Continue from where you left off without repeating completed work.`（metadata `{notice:"restart"}`）。
- 错误注记：最近一条不可重试终态错误附着到其后交付的下一条 `item_type="user"` 消息投影尾部（`<agos_error_context>`），不注入 synthetic、不改写历史（投影规则见 [`models.md`](models.md)）。`execution.interrupted` 与重启/取消同样参与；`handle_interrupt` 记录 `terminal_error`/`pending_error_for_user`（code `interrupted`），下一次 user 交付投影带该注记。

## 共享历史段与提交

- 内存表示为 `HistoryChain{head: Option<Arc<HistorySegment>>, draft: SegmentDraft{events, messages}}`；draft 仅 lane 内独占。
- 提交：事务产生 durable 事件时分配 `seg_`，封存 draft 为不可变新段（parent=旧 head），批次携带 `SegmentMeta` 后广播；纯 volatile 批次不封段。
- 读取走 `LogicalHistory`（老→新）；`build_model_input` 按链迭代 + 每段缓存工具引用索引。共享段只增不删不改。
- 段由产生它的线程 `owner_thread_id` 拥有；`Messages` 的 `thread_id` 保留源值，查看者视图通过 `with_thread_id(viewer)` 惰性改写。
- 投影只读链上消息/事件，不写回段；`Full` 投影为整条逻辑链（见 [`models.md`](models.md)）。

## 轻量 fork

- **捕获与重入**：fork 捕获在源 lane 内、调用任何外部 hook 之前完成（`capture_fork_point()`，O(1) Arc clone + O(active) 活跃快照：`ForkPoint{source, bot, head, open_tools, open_turns, active_jobs}`）。捕获后在 lane 外调 `fork_from_point`，绝不回调源 lane。
- 外部发起 fork（`HookHost::spawn_task_thread` 的 `ForkFrom`、`Kernel::fork_thread`）：kernel 经源 lane 往返（`submit_lane` 捕获命令并等待结果）取得 `ForkPoint` 后在 lane 外创建；从源 lane 内调用 `spawn_task_thread` 返回 `HostError::Reentrant`。
- **初始化（单个 init 段，parent=捕获 head）**：`thread.created{parent_thread_id(按 ownership), priority}` → `thread.forked{source_thread_id, prefix_head_segment_id, referenced_active_jobs}` → O(active) 取消收尾（未终态工具 `tool.call.failed(cancelled)` + is_error 结果；未响应 `model.requested` 补 `model.failed(cancelled)`；responded 未 checkpoint 补 `step.checkpointed`；均标 `turns.history_only`，只进错误链/历史呈现、不进活跃恢复）→ 可选 hint（synthetic、`wake=false`、直接交付）。
- **零复制**：0 条前缀事件/消息/turn/tool/job/投影行；不重映射 ID；新 ID 只给 fork 自产内容；fork 活跃 inbox/tool_calls/jobs/turns 为空；源 Job 通知只归源；fork dedup 只查 own tail；`wait` 拒绝跨线程。fork-of-fork 捕获 fork1 的 head（链不展开），仍 O(1)。init 的 hint 以 `inbox.delivered`（synthetic、wake=false）直接交付并写入 init 段 messages；历史收尾 turn 记入内存 `history_only_turns`，不进入活跃 ledger。
- **删除**：durable fork 写 own tail tombstone O(1)；ephemeral `retire_thread` O(1) 幂等、零存储，从注册表/所有权/调度/订阅移除，busy 在清理完成后才清。
- **投影稳定**：共享前缀与源 fork 时点逐字节一致（归一化不含 ID/时间戳）；收尾/hint 只追加在前缀之后。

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
    pub hint: Option<HintSpec>,            // 注入 init 段的合成任务指令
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
- **driver**：`driver: Option<Arc<dyn ModelDriver>>` 为 `Some` 时覆盖；`None` 时 ForkFrom（含 recall/collector）继承源 driver/model，Fresh 使用 `background_driver`；调度模型池按线程 driver 的 `(driver_name(), model_name())` 匹配。**可见 tools 与权限分离**：`ToolSource::specs`/`ModelInput` 工具列表/顺序/schema 是 Bot/组合根单一注册表，不因线程/任务权限或 `ToolPolicy` 过滤，源与所有 fork 字节一致；`tool_policy` 只在派发层授权（`All|Allow|None`），受限线程在共享前缀之后的尾部（普通线程 `TailBlock`/内部任务指令或尾部块）追加 `<agos_tool_permissions>` 提示明确列出允许/禁止工具名；模型调用禁止工具时派发层在 owner 调用前直接返回 `is_error` canonical ToolResult（不执行工具、不产生副作用、不启 Job、不进幂等 guard），Thread 继续运行，允许工具正常执行；未知工具返回 `unknown_tool`，重名 owner 首者保留并记诊断。
- **task_tag/Internal**：`task_tag` 为 opaque；visibility `Public|Internal` 由 durability/task_tag 派生（`TaskContext::is_internal()` / `Thread::is_internal()`），供 S6 过滤与 hooks 递归抑制判断（S4 提供通用标记，memory 具体递归抑制在 S5b）。
- **投影**：所有线程/任务统一 `Full` 投影（整条逻辑链 + 尾部 `TailBlock`）；无窗口投影/锚点/投影 scope 概念。任务指令/hint/纠错/权限提示/动态块只追加在共享前缀之后（canonical own tail 或 TailBlock），不改 system/tools/shared history。
- `ForkPoint` 无 `terminal_error` 字段；错误注记每请求按当前状态重算。
- 内部任务与非 fork 形态表：

| 任务/形态 | 来源 | ownership | durability | priority | 说明 |
|---|---|---|---|---|---|
| recall | ForkFrom 源（首请求前捕获点） | SourceSubthread | Ephemeral | EqualSource | Full 缓存兼容 fork；继承源 system/tools/model/driver/options；dispatch 只允许 5 个 memory 只读工具 + tail 提示 |
| collector | ForkFrom 源（root-turn 结束点捕获 `ForkPoint`，恢复 pending 回退普通 ForkFrom） | BotRootDetached | Ephemeral | LowFloor(200) | Full 缓存兼容 fork；继承源 system/tools/model/driver/options；dispatch 只允许 5 个 memory 只读工具 + tail 提示 |
| tidy | Fresh（非 fork） | BotRootDetached | Ephemeral | LowFloor(200) | 独立后台整理任务；不共享/不要求源缓存前缀；dispatch 只允许 5 个 memory 只读工具 + tail 提示 |
| subagent | Fresh（非 fork） | BotRootDetached | Ephemeral | EqualSource | 独立 Automated Thread，自有上下文/system/tools；非 ForkFrom |

- ephemeral 不挂 storage 订阅、零持久行、不进恢复、重启即消失；visibility `Public|Internal` 由 durability/task_tag 派生（Internal 协议一律 `not_found`，见 [`protocol.md`](protocol.md)）。
- `hint: Option<HintSpec>` 写入 init 段的 synthetic、`wake=false` 已交付消息（不复制源 inbox）；记忆内部任务用 `hint=None` + 单条 wake synthetic 指令一次投递完整任务指令（无 `<agos_task_instruction>` 重复尾块）；权限说明在受限线程尾部注入（内部任务尾部块/指令）。普通 fork 无 hint 时保持默认 `<agos_forked>` 语义（协议层映射，见 [`protocol.md`](protocol.md)）。

## Gate 与 TurnSettled

- gate：Blocked 且有新输入、首次激活 root turn 前按注册序调 `PreResponseGate`；任一 `Pending{gat_..}` 则记 pending gate（内存态），不入 scheduler、不占槽、不占 lane、无 turn 事件（lane 空闲可处理 interrupt/delete/background 返回 `conflict`）。**完整 fence**：请求时捕获 `gate_id` + `root`（线程/触发消息）+ 选中触发批次全部消息 id；`on_gate_complete(gate_id, outcome)` 仅在 gate_id 匹配且当前选择批次与 captured 完全一致、生命周期仍 Active 时继续激活；重复完成、未知/旧 gate、trigger 取消/替换/删除、批次变化、terminate/interrupt/close/restart 后迟到的 Ready 一律忽略或清 gate，不激活未经审的新 root（输入留 pending inbox）。`Declined` 拒绝该 root 激活并留输入 pending（不自动重跑）；`Cancelled` 清 gate 留输入；interrupt 清 gate 并由 kernel 级联到 SourceSubthread 任务（detached 不随）；续接/重试不走 gate；默认无 gate 行为不变。
- `GateOutcome = Ready | Declined | Cancelled`：recall 的超时/失败/非法输出降级是 memory attempt 的内部状态（静态降级注入），gate 完成仍是 `Ready`；`Declined` 表示拒绝该 root turn 激活（输入留 pending inbox）；gate pending 期间 `thread.background` 返回 `conflict`（无 turn 存在）。
- settled：同 `RootTurnKey{thread_id, trigger_message_id}` 整组执行（最终无工具响应/终态失败/取消/关闭/恢复取消/预算超限）只触发一次 `on_turn_settled`；成功自动续跑的恢复保持 root 未结算直至续跑终态，不再结算旧的被取消片段。富形状只带引用、O(turn) 有界：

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

- hook 执行点：context hooks 在 wake/投影前取只读快照产出 `TailBlock`；`ContextHook::system_sections(&WakeCtx) -> Vec<SystemSection>` 贡献 Bot/配置级确定性静态 system 段，Thread 按 hook 注册序为所有线程（含 Automated fork、tidy/subagent Fresh）收集（注册序即执行序，Thread/kernel 不重排；静态 usage 对所有线程字节相同），`on_wake` 的动态 memory 注入/gate/collector 递归仍仅 User 聊天线程生效。Thread 在模型 worker 中锁外依次调用每个 hook 的 `on_wake` 与 `system_sections`，再组装 `ModelInput`（system_sections 只影响模型输入，不进 canonical 历史）；受限 `ToolPolicy` 由投影在尾部追加 `<agos_tool_permissions>`。tool hooks 提供 specs 与派发；lifecycle hooks 接 `on_turn_settled`/`on_thread_closed`/`on_restore`；gate 在激活前调用；`ExtensionRuntime::restore_thread` 恢复扩展状态。hook 在 draft 封存后、锁外执行，拿只读快照（dispatch 提交结构：封存→快照→解锁→hook→组输入→调 driver→回锁应用结果）。

## 端口（thread 定义；kernel 实现）

```rust
pub trait ThreadHost: Send + Sync {
    fn submit_lane(&self, thread: ThreadId, cmd: ThreadCommand);
    fn spawn_blocking(&self, job: Box<dyn FnOnce() + Send>);
    fn schedule_timer(&self, key: TimerKey, at: Instant) -> TimerGuard;
    fn request_wake(&self, thread: ThreadId);
    fn slot_released(&self, thread: ThreadId);
    fn begin_wait(&self, parent: ThreadId, child: ThreadId, call: ToolCallId) -> WaitOutcome;
    fn end_wait(&self, parent: ThreadId, child: ThreadId, call: ToolCallId);
    fn schedule_retry(&self, thread: ThreadId, at: Instant);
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

- 其它端口 trait 与任务类型（`ContextHook`、`ToolSource`、`LifecycleObserver`、`PreResponseGate`、`ExtensionRuntime`、`ToolSpec`、`ToolPolicy`、`TaskSpec`、`ForkOptions`、`ForkPoint`、`TaskContext`、`PreResponseCtx`、`GateDecision`/`GateOutcome`、`IdleStatus`、`TimerKey`/`TimerGuard`、`DeadlineToken`、`TOOL_PERMISSION_MARKER`/`tool_permission_note`/`permission_denied_message`）都在 `agos-thread` 定义；`GateId` 复用 domain。
- 具体形状（S1 定稿）：`ToolSource{specs(&TaskContext)->Vec<ToolSpec>; start(ToolCallRequest,&TaskContext)->Result<ToolExecution,ToolError>}`，`ToolSpec{name: ToolName, description, parameters: JsonValue, waitability: Waitability}`，`ToolPolicy{All, Allow(BTreeSet<ToolName>), None}`；`ContextHook::on_wake(&WakeCtx)->Vec<TailBlock>`（只读快照含 `LogicalHistory` 与已交付 id）；`PreResponseGate::prepare_turn(&PreResponseCtx,&dyn ThreadHost)->GateDecision`（`PreResponseCtx` 含 `trigger_messages` 选中触发批次只读消息快照）；`LifecycleObserver::{on_turn_settled,&on_thread_closed,&on_restore}`。`HookHost` 另有通用只读查询与回调定时方法（`list_bot_threads/full_history/settled_turns/schedule_callback/cancel_callback`）与独立 `HistorySource` 端口（`thread_history/bot_threads/settled_turns`），均不含业务术语。
- `ExtensionRuntime` 全形：`startup(&[BotId])`、`restore_thread(&RestoreCtx)`（经 `LedgerSource::load_rows -> Vec<OpaqueRow>`）、`bot_created/deleted`、`busy_snapshot()->BusySnapshot`、`wait_idle(Duration)->IdleStatus`（`Idle|Busy(BusySnapshot)|ParkedRemain{count}|Timeout|ShuttingDown`）、`work_counts()->WorkCounts{running_jobs,backgrounded_jobs}`、`background_thread(&ThreadId)->Vec<ToolCallId>`、`cancel_thread_work(&ThreadId, reason, wake)->Vec<ToolCallId>`、`converge_closed_threads(&[ThreadId])`、`shutdown`；错误为 `ExtError`，未实现方法有默认 no-op。`HookHost` 另有通用 `publish_extension_event(ThreadId, EventPayload)`（目标活跃线程 lane 封 own 段并广播）；`LifecycleObserver` 增加 `on_inbox_delivered(bot, thread, inbox_id)`。`ThreadCommand` 增加 `ExtensionEvent{payload}`。
- `ForkPoint{source,bot,head,open_tools:Vec<OpenToolSnapshot>,open_turns:Vec<OpenTurnSnapshot>,active_jobs,source_base_priority,bot_base_priority}`；`OpenTurnState=Requested|RespondedUncheckpointed{consumed_message_ids}`；`ForkError` 区分 SourceUnavailable/InvalidOptions/Internal。`ThreadCommand` 含 EnqueueInbox/Wake/Interrupt/Terminate/Delete/GateComplete/InboxCancel/InboxSetDelivery/RetryDue/CaptureForkPoint/SlotGranted/ExtensionEvent；`Thread::new` 空链/Active/Idle/空 inbox，`Thread::new_root` 封存 `thread.created` init 段，`Thread::from_fork(_titled)`/`init_from_fork` 纯内存构造（不落盘）。
- init 批次接入：`Thread::new_root` 与 `Thread::from_fork*` 将 init 段对应的 durable `ThreadEventBatch` 保存在线程内（`initial_batch()` 可查看），通过 `publish_initial_batch()` 向当前订阅者同步投递恰好一次（或 `take_initial_batch()` 取走自行入队，二选一一次性）；S3 接线顺序为创建线程 → 先 `subscribe` 挂 storage 订阅者 → 调用 `publish_initial_batch()`，保证 `thread.created`/`thread.forked` 等 init 事件不漏持久化、不重复发布；重复调用返回 `None`。
- 订阅：`Thread::subscribe/unsubscribe` 生成 `subscription_` id；publish 同步调每个 `on_batch_published`（入队），`on_delivery` 每订阅由宿主 `spawn_blocking` 异步单飞 FIFO；慢订阅不影响发布/lane。`HistoryChain{head: Option<Arc<HistorySegment>>, draft: SegmentDraft{events,messages}}`，每 durable 事务封一个新段（`seg_` 由 host ids 注入），纯 volatile 不封段；`OwnHistory`/`own_dedup_exists` 仅遍历 owner 为自身的 own 段。
- 定时器两套并存：`schedule_timer`（Thread 循环内部定时：重试等待、gate 超时等，到点投递 lane 命令，取消后不触发）与 `schedule_deadline`（扩展任务语义截止，到点 `interrupt_thread` 协作取消）。
- `spawn_blocking` 两态并存：`ThreadHost` 是 fire-and-forget（丢任务无所谓）；`HookHost` 是 try_spawn（shutdown 返回错误不静默丢）。
- `ThreadHost::schedule_retry` 只投递内存重试等待；`wait` 跨线程拒绝，`begin_wait` 仅创建者父线程可等待自己的子线程；`begin_tools`/`end_tools` 默认钩子通知调度阶段。**槽位许可**：模型请求置等待槽位态并 `request_wake`，kernel 收到 `StartModel` 后以当前请求 serial 投递 `ThreadCommand::SlotGranted`；serial 匹配且 Active 才启动 worker，迟到/重复/取消后的许可幂等 `slot_released` 释放分配；worker 在驱动返回或 panic 后先 Drop guard 幂等 `slot_released` 再投递终态信号，等待许可不占 lane/worker。
- 恢复接口：`Thread::restore(config, ThreadRestoreData)` 只消费 own 快照（`status` 必填，Active 需 `head`；`pending_inbox`、open tool calls、jobs、turns/checkpoints（含 `history_only`）、`resume_counts`、own terminal error 摘要、`interrupted_suspended`、`fork` 元数据、`auto_resume`）并引用共享图 `head` Arc，不加载/复制前缀，也不挂订阅/注册（由 kernel 负责）；`restore_fork()` 可查 fork 元数据。
- `Thread::recover()` 只扫 own 段并幂等发布 durable 批次：过期未完成 tool call 统一 `tool.call.failed(cancelled)` + is_error 工具结果消息，open model.requested 补 `model.failed(cancelled)`，responded 未 checkpoint 补 `step.checkpointed`（消费 id 取同 turn checkpoint 或空），running Job 补 `job.completed(cancelled)` 并按通知矩阵补 `wake=false` synthetic 通知；已终态直接复用不重复追加。顶层用户 Root（`auto_resume` 且非 `interrupted_suspended`）对未终止 turn 续跑：写 `execution.interrupted(recovery)`、`turn.resumed{trigger, attempt}` 与 `wake=true` synthetic inbox `{notice:"restart"}`（正文固定为 `The server restarted while you were working. Continue from where you left off without repeating completed work.`），attempt 基于原触发消息计数（restart synthetic 追溯到最近 `turn.resumed` 触发 id），超过 10 次写 `execution.interrupted(resume_exhausted)` 与 `resume_exhausted` 终止错误、不再入队；子线程/detached/内部任务/history_only 不自动恢复。kernel 注册调度后调用 `resume_recovered_work()` 触发恢复后的 pending wake。
- 恢复/关闭接缝：`cancel_active_token()` 仅取消在途模型取消令牌不写事件；`delete_tombstone(_and_wait)` 在 Bot 已删时经 lane 只发布 `thread.deleted` 墓碑；`terminate_and_wait`/`delete_and_wait` 等待 lane 发布终态批次；`current_lane_thread()` 暴露当前 lane 线程供 host 定时/路由；`resume_recovered_work()` 在恢复启动期间线程已处于等待槽位时重新 `request_wake`，否则触发 pending inbox 激活。`ThreadConfig.max_model_retries` 与 `ThreadEnv.max_model_retries`（默认 3；kernel runtime 配置以同一值传入 root/restored/fork 线程，fork 通过 `ThreadEnv` 继承）限定每 turn 可重试模型错误次数；`ThreadState.active_jobs` 由 `ExtensionEvent` 的 `job.started/job.completed` 增量维护并在终态/关闭清理；中断/终止/删除清空工具阶段调度标志（`running_tools`）以便后续唤醒。

## 约束

- **INV-HIST-1**：`HistorySegment` 创建后不可变（Arc 共享，不修改既有段内容）。
- **INV-HIST-2**：每个线程的 own 段构成单线链；共享段 parent 链不得成环或分叉。
- **INV-HIST-3**：共享段只增不删不改；tombstone 后 durable fork 前缀仍可读（恢复只要求段存在且链合法）。
- **INV-HIST-4**：fork 的共享前缀模型投影与源线程在 fork 时点逐字节一致；收尾/hint 只追加在前缀之后。
- **INV-HIST-5**：fork 创建/删除为 O(1)+O(active)、零前缀事件/消息/投影行、零 ID 重映射；fork-of-fork 捕获 head 不展开链。
- **INV-HIST-6**：fork init 收尾事件不改变活跃 ledger；投影允许孤儿 terminal 行（无 started 的 terminal 保留为历史呈现行，不入活跃恢复）。
- **INV-THR-1**：同 Thread 串行、跨 Thread 并行；持锁不做 I/O、不调外部 hook、不等另一 lane。
- **INV-THR-2**：hook 在 draft 封存后、锁外执行，只读快照；hook 不得直接改 Thread 状态。
- **INV-THR-3**：inbox 入队幂等（同 id+thread+type 返回既有项）；steer/queue 边界规则固定；fork dedup 只查 own tail，不查共享前缀。
- **INV-THR-4**：生命周期终止/删除幂等收敛；ephemeral `retire_thread` 为 O(1) 幂等、零存储，busy 在清理完成后才清。
- **INV-THR-5**：gate pending 不占槽、不占 lane、无 turn 事件；完成带 fence 校验；interrupt/删除清 gate；gate pending 时 `thread.background` 返回 `conflict`。
- **INV-THR-6**：`on_turn_settled` 对每个 `RootTurnKey` 完整执行只触发恰好一次。
- **INV-THR-8**：外部 fork 必须经源 lane 往返捕获 `ForkPoint` 后在 lane 外创建；在源 lane 内调用 `spawn_task_thread` 返回 `HostError::Reentrant`。
- **INV-THR-9**：ThreadOrigin 创建后不可变并随 `thread.created`/`threads.origin` 持久化与恢复；用户入口（create_thread、用户 fork/fork-of-fork）默认 `User`，`spawn_task_thread`/`TaskSpec`、`ForkFactory` 及内部任务为 `Automated`；静态 system sections 按 Bot/配置为所有线程（含 Automated fork）收集且字节一致，Automated 只抑制动态 memory hooks/gate/collector 递归，不改变继承的静态 system/tools/shared history 前缀；Automated 可见性恒为 `Internal`。

## 实现入口

- `agos-thread`（`Spec: docs/architecture/threads.md`）：状态机/lane/inbox/turn/step/hooks 接缝/HistoryChain/轻量 fork/gate/settled/端口 trait 定义。
- 骨架阶段仅模块占位；实现按 roadmap S1/S3/S4 落地。

## 待定问题

无。
