# 内核、两阶段构造与 Bot 所有权

状态：accepted（2027-01-02）

## 范围

负责：

- L0/L1/L2 分层下最小内核与两块 L1（薄 `agos-kernel` 与 `agos-bot`）的职责边界。
- 两阶段构造、端口实现（`ThreadHost`/`HookHost`/`BotThreadHost`）、`ExtensionRuntime` 注册表、hook 注册与组合根规范拼接顺序。
- 统一 idle（`wait_for_extension_idle`）与 shutdown 顺序。
- Bot 聚合、生命周期事件、Thread 所有权树 `BotDirectory`、确定性级联与重启收敛计划。
- Server 是产品组合根、`agos-memory-bench` 是测试第二组合根的分工。

不负责：

- Thread 状态机、lane、inbox、历史段链/fork 语义与端口 trait 定义（见 [`threads.md`](threads.md)）。
- 调度策略、槽位、等待边与重试等待（见 [`scheduler.md`](scheduler.md)）。
- 事件 payload/存储 schema/恢复序列（见 [`persistence.md`](persistence.md)）、模型投影（见 [`models.md`](models.md)）。
- 协议方法表与 wire（见 [`protocol.md`](protocol.md)）、记忆语义（见 [`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)）、crate 依赖矩阵与类型归属表（见 [`repository.md`](repository.md)）。

## 分层与最小内核

- **L0** 纯能力库：`agos-domain`、`agos-model`、`agos-scheduler`、`agos-thread`、`agos-storage`、`agos-runtime-host`。不含注册表、进程级业务编排；依赖只向下。
- **L1** 只有两块：`agos-kernel`（薄编排/接线/端口实现）与 `agos-bot`（Bot 聚合/所有权级联 + memory 模块）。kernel normal 依赖仅 L0 + bot，零 memory 术语，不 import `agos_tools`/`agos_model_rig`/`protocol`。
- **L2**：`agos-tools`、`agos-model-rig`、`agos-protocol`、`agos-server`（产品组合根）、`agos-cli`，以及测试 crate `agos-testkit`、`agos-memory-bench`。扩展实现只经端口/组合根注入，L0/L1 不反向依赖 L2。
- kernel 不定义任何端口 trait：端口 trait 由 `agos-thread` 定义，kernel 实现；bot/tools 不依赖 kernel（依赖倒置经 trait 对象注入）。
- **server 是产品组合根**：构造 driver/tools/memory/storage 适配器并注入 kernel；**bench 是测试第二组合根**：复用同一 `MemorySubsystem::new` 构造面，仅替换 memory 与 eval driver，不经 UDS/config。

## 两阶段构造（消除构造环）

```rust
// 阶段一：端口先行（无任何扩展参与）
let ports = KernelPorts::new(storage, main_driver, clock, ids, RuntimeHostConfig::from(&cfg))
    .with_background_driver(background)?; // 产出 Arc<dyn HookHost>、history 端口、fork 工厂（含 lane 路由注入）
// 阶段二：组合根用 ports 构造扩展（不依赖 Kernel facade）
let tools = ToolRuntime::with_ports(guard, Some(ledger))
    .with_dispatch_env(DispatchEnv::new()
        .with_host(ports.thread_host())
        .with_hook_host(ports.hook_host())
        .with_thread_service(thread_service));
tools.set_sink(Arc::new(ToolKernelSink::new(ports.hook_host(), tools.engine())));
let history = Arc::new(ports.history_port());
let memory = cfg.memory.enabled.then(|| MemorySubsystem::new(cfg.memory, home, ports.hook_host(), history));
// 阶段三：装配（注册 + 恢复装配 + recovery_done）
let kernel = Kernel::assemble(ports, KernelHooks {
    context_hooks: [tools.context_hooks(), memory.context_hooks()].concat(),   // tools → memory
    tool_hooks:     [tools.tool_hooks(),      memory.tool_hooks()].concat(),
    lifecycle_hooks:[tools.lifecycle_hooks(), memory.lifecycle_hooks()].concat(),
    pre_response_gates: memory.pre_response_gate(),                            // memory 唯一（测试可追加排后）
    extension_runtimes: [tools.runtime(), memory.runtime()].concat(),
})?;
```

- **INV（构造）**：扩展构造只依赖 ports（`HookHost`/history 端口/fork 工厂/driver），不依赖 Kernel facade；`Kernel::assemble` 是唯一把扩展接入生命周期的地方；并有构造顺序回归测试。
- `MemoryConfig` 默认值与校验唯一定义在 `agos-bot`，server/bench 只传值；kernel 不认识任何 memory 类型。
- `HookHost` 另含通用扩展查询/定时与通用 effect 端口（无业务术语）：`list_bot_threads`、`full_history`、`settled_turns`、`schedule_callback/cancel_callback`、`publish_extension_event(thread_id, EventPayload)`（路由到目标线程 lane 的 `ThreadCommand::ExtensionEvent`，由 Thread 封 own 段并更新活跃 job/inbox 投影，不绕过 Thread 直写 storage）；`LifecycleObserver::on_inbox_delivered` 在 `inbox.delivered` 发布后通知扩展；`ExtensionRuntime` 增加 `background_thread`（`thread.background` 聚合调用并同步 job 计数）与 `cancel_thread_work`（interrupt/terminate/delete/retire 先协作取消扩展工作再关闭 lane，迟到结果丢弃）；kernel `HistoryPort` 实现 `agos-thread` 的 `HistorySource` 只读历史端口供扩展注入，`PreResponseCtx.trigger_messages` 提供门禁选中触发批次只读快照。`Thread::resume_recovered_work` 在恢复启动期间扩展已触发激活且线程处于等待槽位时重新申请调度 wake，避免调度注册前丢失唤醒。detached `Ephemeral` ForkFrom 允许从仍存在于注册表的 `Terminated`/`Deleted` 源捕获只读前缀（源删存活），`SourceSubthread` 与 durable detached 仍拒绝。
- 端口对象由 `KernelPorts::new(storage, main_driver, clock, ids, RuntimeHostConfig)` 先产出：`RuntimeHostConfig{scheduler, pool_workers, pool_queue_capacity}` 默认 `SchedulerConfig::default`/4 workers/无界队列；`with_background_driver(Option<Arc<dyn ModelDriver>>)` 替换后台/内部默认 driver（None 保留 main）。ports 暴露 `hook_host()`、`thread_host()`、`bot_thread_host()`、`history_port()`、`fork_factory()`、`background_driver()`、`ids()`、`now()`；kernel 构造时才启动 runtime-host/scheduler 并注入 `ThreadId → lane 命令信箱` 路由。
- `KernelHooks{context_hooks, tool_hooks, lifecycle_hooks, pre_response_gates, extension_runtimes}` 公开字段，`with_*` builder 追加保持调用序；`Kernel::assemble(ports, hooks)` 在失败时返回显式 `KernelError`（storage/history/directory/extension/thread/scheduler 等），关闭已启动 runtime host、已启动 extension 与 storage，绝不部分启动。
- `Kernel` facade 公开面与错误语义：`create_bot(name, priority) -> BotId`、`get_bot`/`list_bots`、`delete_bot(bot_id, reason)`（缺失/已删幂等 `Ok`；先 gate 拒新再发布 `bot.deleted` 再级联）；`create_thread(bot_id, title, priority) -> ThreadId`（用户入口默认 `ThreadOrigin::User`；bot 不存在 `NotFound`，已删 `Conflict`）、`get_thread -> ThreadInfo{lifecycle, durability, ownership, origin, visibility}`（仅 `origin == User` 且 durable 且无 task_tag 为 `Public`，Automated/Ephemeral/task_tag 为 `Internal`）、`thread_handle`；`fork_thread(source, ForkOptions)` 默认 `ForkOptions.origin = User`（v0 用户 fork/fork-of-fork 保持 User），所有 fork 默认继承源线程 driver（`driver=None` 用源 driver，源 override 随 fork-of-fork 继承）与源有效 ToolPolicy（默认 `All` 遇源收窄策略时继承，不重新放宽）；`ForkFactory::fork_thread` 强制 `Automated`；`HookHost::spawn_task_thread(TaskSpec)`（ForkFrom/Fresh）强制 `Automated`：ForkFrom（recall/collector）继承源 driver/ToolPolicy/system/tools/完整 history（缓存兼容），Fresh（tidy/subagent）使用后台 driver 独立创建；`send(thread_id, InboxItem) -> InboxItem`（缺失 `NotFound`、bot 已删/线程非 Active/inbox 冲突 `Conflict`）；`interrupt(thread_id, reason)`、`background(thread_id) -> Vec<ToolCallId>`（gate pending 返回 `Conflict`；调用各 `ExtensionRuntime::background_thread` 并返回转换的 call ids）；`inbox`/`cancel_inbox`/`set_inbox_delivery`/`steer_inbox`/`queue_inbox`；`terminate_thread`/`delete_thread(thread_id, reason)`（经 bot 计划、缺失/终态幂等 `Ok`）；`subscribe_thread`/`unsubscribe_thread`（订阅注册表；EventHub 由 server 挂接）；`fork_thread(source, ForkOptions) -> ThreadId`（源 lane 内调用 `Reentrant`；经源 lane 捕获后在 lane 外创建）；`scheduler_metrics`、`wait_for_extension_idle(timeout)`、`thread_history`/`history`、`flush_storage`/`storage_counts`、`notify_clock_changed`、`is_recovery_done`、`tool_diagnostics`、`thread_host`/`hook_host`/`bot_thread_host`/`history_port`/`fork_factory`、`shutdown`。shutdown/失败后新调用返回 `ShuttingDown`/`NotRecovered`。
- 扩展 `ExtensionRuntime` 提供 `startup`、`restore_thread`、`bot_created`、`bot_deleted`（先 gate 拒新再级联）、`busy_snapshot`、`wait_idle`、`work_counts`、`converge_closed_threads`、`shutdown`；kernel 按注册序逐个调用。错误/回滚：`startup` 失败 fail-closed 并按逆序 `shutdown` 已启动 runtime；`restore_thread` 失败使装配失败并关闭已触碰 runtime；`bot_created` 失败使创建失败并对已通知 runtime 逆序 `bot_deleted` 补偿；`bot_deleted` 错误在继续完成所有 runtime 与级联后返回首个错误；`converge_closed_threads` 错误不阻断收敛；`shutdown` 按序全部调用后返回首个错误。`wait_for_extension_idle` 聚合全部 runtime（无第二份 tracking），`scheduler_metrics` 汇总 `work_counts` 经 `UpdateJobCounts` 回报调度器，close/retire 后在清理完成后调用 `converge_closed_threads`。

## Kernel 职责与端口实现（thin）

- 注册表：`BTreeMap<ThreadId, Arc<Thread>>` 短临界锁；facade 命令路由（send/interrupt/background/inbox/lifecycle → Thread lane；bot op → `agos-bot`）；持锁不 IO、不等待 lane。
- 实现 `ThreadHost`/`HookHost`/`BotThreadHost`：调度接线映射 `RegisterThread`/`RequestWake`/`RequestSlot`/`SlotReleased`/`BeginTools`/`EndTools`/`BeginWait`/`EndWait`/`ScheduleRetry`/`Interrupt`/`Cancel`；`DispatchSink`/`WakeSink` 由 kernel 注入并路由 lane。**槽位门禁**：`Thread` 激活与每步/重试重入时先置等待槽位态 `request_wake`；kernel 把 `DispatchDecision::StartModel{thread_id}` 路由为携带当前请求 serial 的 lane 命令 `SlotGranted`，仅 serial 匹配且线程仍 Active 时 `Thread` 才派发模型 worker；不匹配/取消/中断/删除后的迟到许可幂等 `slot_released` 释放调度分配，等待许可的线程不占 lane/执行 worker。模型 worker 先 Drop guard 幂等 `slot_released` 再投递终态信号，正常返回或 panic 后槽位才释放；工具阶段经 `ThreadHost::begin_tools/end_tools` 默认钩子通知。`begin_wait` 仅父线程可等待直接子线程，调度拒绝即返回 `Rejected`；`end_wait` 释放等待边。
- 定时：`schedule_timer` 经 TimerService，取消 guard 取消后不触发，到点投递 lane `RetryDue`；`schedule_retry` 交 `ScheduleRetry`（SchedulerHost 用 TimerService 驱动，到期 `WakeSink` 投递 `RetryDue`）；`schedule_deadline` 到点 `interrupt_thread`，`DeadlineToken` 以线程 id 字符串标识目标（或从目标 lane 内调度），取消后不触发。`spawn_blocking`：ThreadHost fire-and-forget、HookHost try_spawn（shutdown/拒绝返回 `SpawnError`）；异常由执行池隔离。
- `HookHost::spawn_task_thread(TaskSpec)`：ForkFrom 经源 lane 往返捕获（源 lane 内返回 `HostError::Reentrant`），校验同 bot；Fresh 新建；priority 按 `EqualSource/LowFloor/Fixed` 解析且 SourceSubthread 不高于源（数值 clamp）；保存 `tool_policy`（仅派发授权，可见 tools 不裁剪）；`ThreadOrigin::Automated` 只抑制动态 memory hooks/gate/collector 递归，静态 system prompt 与可见 tools 继承同 Bot 配置。`HookHost::capture_fork_point(ThreadId)` / `HookHost::spawn_task_thread_at(ForkPoint, TaskSpec)` 为通用捕获/按点创建端口：collector 在源 root-turn 结束点捕获 head 并据此 fork（恢复 pending 回退普通 ForkFrom）；`durability=Ephemeral` 不挂 storage 订阅、不写 storage 行、不进恢复；创建后注册 registry/所有权/scheduler，init 批次 exactly-once 发布。durable `BotRootDetached` 任务（ForkFrom 与 Fresh）因 Task 元数据（kind/tag/policy/budgets/hint）未持久化而显式拒绝（`ForkError::InvalidOptions` / `HostError::Invalid`）；detached 内部任务使用 `Ephemeral`；ephemeral `BotRootDetached` ForkFrom 合法，源删存活、Bot 删取消。`retire_thread` 对 leaf ephemeral O(1) 幂等移除 registry/所有权/scheduler/订阅，不存在/重复 `Ok`。`thread_history(bot, id, q)` 校验 Bot，live 线程用逻辑链（共享前缀按 viewer 改写），否则回落 storage 分页；两者都走唯一 `filter_history`。
- 订阅与 storage 接线：durable Thread 创建/恢复时先 `Thread::subscribe` 挂 storage 订阅者再 `publish_initial_batch()`（exactly-once）；`on_batch_published` 跳过纯 volatile 批次并同步 O(1) 调用 `StorageEnqueueHandle::enqueue_thread`（不等待 SQLite）。bot 事件以 `BotEventBatch` 直写同一队列。ephemeral 零订阅/零行。`subscribe_thread/unsubscribe` 维护 kernel 订阅注册表；Internal 可见性元数据 `ThreadVisibility{Public,Internal}` 由 durability/task_tag 派生并随 `ThreadInfo` 暴露（过滤归 S6 server）。
- `BotThreadHost::close_thread`：lane 内即时发布终态批次并返回、不等 storage；异步取消在途 token（`cancel_active_token`/lane Interrupt），迟到结果丢弃。无错、幂等、总能收敛：不存在/终态无操作；正常 Terminate/Delete 经 `Thread` lane 同步等待发布；bot 已删时 Delete 走 `delete_tombstone` 只写 own tail `thread.deleted`；目录状态单调同步、调度 `Cancel`、不降级；ephemeral 子树逆序 retire 零存储。Bot 删除按 `plan_delete_bot` 顺序：mark bot deleted 拒新（create/fork/send 均拒绝）→ `BotEventBatch(bot.deleted)` 入同一 FIFO → 运行扩展 `bot_deleted` → 森林前序 close。Bot 创建发 `bot.created` 并通知 `bot_created`。
- 启动/恢复装配固定序列：①`load_history_graph()` 一次校验并加载 parent-first 共享图，转 `Arc<HistorySegment>` 共享；缺段/环/owner/坏库显式失败拒绝启动；②读 bots/threads（父先子）建 `BotDirectory`，并从 `threads.origin` 恢复每个 Thread 的不可变 origin（Automated 重启后仍 Automated）；③启动 runtime host/scheduler/pool/timer；④每个 durable Thread 用 S2 `thread_restore_input`/`thread_recovery_snapshot` 映射 own 状态 + head Arc + `ThreadRecord.origin` 调 `Thread::restore`（不复制前缀），挂 storage 订阅/registry，按注册序调用 lifecycle `on_restore` 与 extension `restore_thread`（kernel opaque ledger 仍空行；tools 经注入的 storage `HookLedgerSource` 读取 job/tool 行与精确通知状态）；⑤执行 `plan_restart_convergence` close（tombstone/Bot 删除后代先收敛，不进入 recover）；⑥其余活跃 Thread `Thread::recover`（只扫 own 段：过期未完成工具/模型/Job 统一 cancelled at-most-once、不重跑；未终态 Job 通知按 `wake=false` 补入；顶层用户 Root Thread 未终止 turn 续跑 ≤10 次，超限写 `resume_exhausted` 事件/终止错误；子线程/detached/history_only 不自动恢复；不续跑的恢复取消/耗尽按 `threads.md` 触发 `on_turn_settled`），随后 flush 恢复/收敛写入（失败以 `Result` 传播）使扩展对账读到完备 durable 事件；⑦扩展 `startup(active_bots)`（注册序）；⑧重建可运行集：活跃线程父先子注册 scheduler → flush storage 并校验恢复写入无 failed/dropped 批次与入队错误（持久化错误以 `Result` 传播）→ 对 root 恢复 pending wake；⑨置 `recovery_done` 后才可外部调用。
- 统一 idle：`wait_for_extension_idle(timeout)` 聚合全部 `ExtensionRuntime`；每 runtime 一把锁 + 条件变量，busy 在异步派发前计入并覆盖 ingress → pending → active → retire，清理完成后才清；返回 `Idle`、`ParkedRemain`（仅剩 parked，不把 parked 当活）、`Timeout`、`ShuttingDown`；**无第二份线程 tracking 集合**。
- shutdown 顺序：置 gate 拒新（新调用 `ShuttingDown`）→ 取消在途 token/截止定时/重试与队列项 → `extensions.shutdown`（注册序）→ 线程关闭（lane interrupt、取消调度/订阅）→ **drain writer**（`Storage::shutdown`）→ 停 scheduler host/定时 → join 执行池；幂等（重复调用 `Ok`），Drop 安全，shutdown 后 facade 新调用返回 `ShuttingDown`。
- kernel 不包含：调度策略、SQLite、工具/记忆语义、Thread 状态机、事件字段映射。
- hook 注册语义：公字段/`with_context_hooks`/`with_tool_hooks`/`with_lifecycle_hooks`/`with_pre_response_gates`/`with_extension_runtimes` 均为 **调用序即注册序即执行序**；kernel 不插入自己的 hook（gate 调用点在 Thread 内部固定）。context hook 的顺序同时决定静态 `system_sections` 的收集顺序（按注册序透传，不重排、不合并相邻 hook）；kernel 源码不出现任何业务/记忆术语。
- 组合根规范拼接序：**tools bundle 先注册、memory bundle 后注册**（四类 hook 一致）。context = tools → memory（静态 `system_sections` 按注册序透传收集，memory 贡献唯一静态 usage；无动态注入位置约定）；tool = tools → memory 只读工具（owner 唯一映射，重名首者 + 诊断；kernel 用 composite `ToolSource` 同源生成 specs 与 dispatch）；lifecycle = tools → memory；pre-response = memory（L2 可注入测试用 gate，排后）。memory 的 `on_turn_settled` 在锁内 O(1) busy ingress 先于异步派发，不受 hook 排位影响。
- **special block 提案与 lane 追加**：context hook 只读（`system_sections` 与只读 special block proposal 端口）；所有 special block 追加由 Thread lane 在固定边界（wake sync / fork init / restart recovery / trigger delivery / first model request / inbox delivery / correction）收集注册序提案，扩展 hook 负责 kind/boundary 资格与基于自身 HookState/只读历史的语义去重，lane 只做通用结构校验（单块/marker/format_version/payload/provenance/同批结构去重）与 HookState scope/key/value 校验后，以同一 durable 批追加 canonical 消息并写入 `thread.hook_state_updated`（纯状态更新不写块；复用 `message.appended`/inbox 交付）并广播；hook/kernel 不直接写 Thread 历史；组合根不定义业务 kind 顺序（固定边界/kind 顺序由扩展 hook 与 [`threads.md`](threads.md)/[`models.md`](models.md) 约定，lane 不感知具体业务 kind 语义）。组合测试需断言：server 与 bench 拼接序一致；静态 system sections 按注册序且 tools→memory 同字节；proposal 在注册序下确定性收集、lane 拒绝非法/重复 proposal、合法 proposal 只在固定边界按固定序追加一次；`thread.get`/协议订阅收到状态化 `message.appended`/`inbox.delivered`。
- **特殊 block 观测指标口径**：`MemorySubsystem::context_metrics()` 与 bench 报告按 kind 区分“新追加块次数/字节”（本 root turn/生命周期新增）与“每请求携带块数/字节”（无状态 API 每请求发送历史全部旧块+新块），并保留 `memory_context`/`memory_context_turns`/`system_prompt` 非评分字段名（语义见 [`memory-retrieval.md`](memory-retrieval.md)）；观测指标不改变 scheduler 队列/槽位/重试等待计数，不作为评分/判定/退出码，不泄漏记忆正文/路径/key。server 与 bench 按同一序拼接，组合测试断言静态 system 顺序、proposal 顺序/拒绝/追加、settled ingress、owner 映射与观测口径。

## Bot 聚合、所有权与级联

- Bot：身份、priority（0–255，默认 128）、状态 `active/deleted`（单调）；生命周期 create/delete。`bot.created`/`bot.deleted` 由 kernel 的 bot 事件观察者以 `BotEventBatch` 写同一 writer；`bot.deleted` 先于其级联关闭批次入队。
- delete 先 gate 拒新再级联；`BotThreadHost::close_thread` 由 kernel 实现，无错、幂等、总能收敛。
- 纯数据记录（不依赖 storage/serde 类型，由 kernel/storage 适配）：`BotRecord{bot_id, name: Option<String>, priority: u8, status: BotStatus}`，`BotStatus = Active | Deleted`，`DEFAULT_BOT_PRIORITY = 128`；`PersistedThreadState{bot_id, thread_id, parent, priority, kind, status}`；`PersistedState{bots: Vec<BotRecord>, threads: Vec<PersistedThreadState>}`。
- `Bot` 聚合：`new(bot_id)`/`with_profile`/`from_record`/`record()`；`delete() -> bool` 仅 `Active → Deleted` 返回 true，重复 delete 为幂等 no-op，已删不可复活。`register_bot` 对完全相同记录返回 `Ok(false)`（重复 create 幂等），冲突返回 `DuplicateBot`，已删 Bot 以活跃记录重建返回 `BotDeleted`。
- 事件 helper：`BotRecord`/`Bot` 的 `created_event/deleted_event/created_batch/deleted_batch` 与 `bot_created_batch/bot_deleted_batch` 仅构造 domain `bot.created`/`bot.deleted` 信封（`thread_id=None`）及单事件 `BotEventBatch`，不写 IO。
- `BotDirectory`：节点 `ThreadMeta{bot_id, thread_id, parent: Option<ThreadId>, priority: u8, kind: ThreadKind, status: LifecycleState}`；`ThreadKind = Root | Subthread | Task{tag: Option<TaskTag>, durability: Durability}`（`Root`/`Subthread` 恒 durable）；`parent=None` 的 `Root`/`Task` 为 `BotRootDetached`，`parent=Some` 为 `SourceSubthread`。它是所有权树唯一权威，禁止跨 Bot 父链/孤儿。
- 注册/恢复：`register_thread(ThreadMeta) -> Result<bool, DirectoryError>` 要求父先子、父同 Bot、`Root` 无 parent、`Subthread` 有 parent、子 priority 数值 ≥ 源 priority（不得高于源）；完全相同重复注册返回 `Ok(false)`，冲突报错。`from_records(&PersistedState)`/`restore_from_records` 接受任意顺序持久记录并校验缺父/环/跨 Bot。
- 状态与移除：`set_thread_status`/`mark_bot_deleted` 仅单调升级（`Active → Terminated → Deleted`，可 `Active → Deleted`），重复/降级/未知返回 false。`remove_thread(&ThreadId) -> bool` 仅用于无子 ephemeral `Task`：HashMap + 邻接 HashSet 只改直接项，O(1)、无 tombstone、零持久行、幂等；durable 或有子 ephemeral 节点拒绝且不变更。
- 查询：`thread`/`contains_thread`/`bot`/`children`/`roots`/`bot_threads`/`ancestors`（近→远）/`subtree`（迭代前序）/`is_ancestor`/`ownership`/`is_ephemeral`；列表均按 `thread_id.as_str()` 升序（`cmp_thread_id`）。
- 计划形状（纯逻辑、无 IO、不 panic、幂等）：`CascadeAction = Terminate | Delete`；`CascadeEntry{thread_id, action}`；`CascadePlan{entries}`；`BotCascadeStep = PublishBotDeleted{bot_id} | Thread(CascadeEntry)`；`BotCascadePlan{bot_id, steps}`。顺序统一为子树/森林前序、同层 `thread_id.as_str()` 升序。
  - `plan_terminate(id)`：不存在或已终态（`Terminated`/`Deleted`）返回空；仅 `Active` 节点得 `Terminate`，SourceSubthread 随源，detached 不在树内。
  - `plan_delete(id)`：不存在或已 `Deleted` 返回空；`Active`/`Terminated` 得 `Delete`（`Terminated → Deleted` 升级），已 `Deleted` 节点跳过但仍遍历其子；不降级。
  - `plan_delete_bot(bot_id)`：未知或已删 Bot 返回空；Active Bot 首步恒为 `PublishBotDeleted`（即使无线程），随后全部 roots（含 detached）森林前序，`Active`/`Terminated` 得 `Delete`，`Deleted` 跳过。
  - 重启收敛 `plan_restart_convergence(&PersistedState) -> Vec<CascadePlan>`（`PersistedState::restart_convergence` 同义）：已删 Bot 整棵树（含 detached）收敛到 `Deleted`；tombstone 源（`Terminated`/`Deleted`）的 SourceSubthread 后代按源状态收敛（`Deleted` 源 → `Delete`；`Terminated` 源 → `Terminate`；后代自身 `Deleted` 将其子树升级为 `Delete`），detached 不随源。仅包含需要升级的节点（Delete 计划不含 `Deleted`，Terminate 计划不含 `Terminated`/`Deleted`，tombstone 源自身不列入）；计划顺序为已删 Bot（按 id）→ 最高 tombstone 线程（按 id）→ 畸形环/孤儿兜底，容忍任意输入。
- `BotThreadHost` 端口：`CloseOp = Terminate | Delete`；`CloseRequest{thread_id, op, reason: Option<String>}`（`new`/`with_reason`/`from_entry`；`CascadeAction::close_op` 映射）；`trait BotThreadHost: Send + Sync { fn close_thread(&self, request: CloseRequest); }` 无错误返回，按计划 entries/steps 顺序执行，幂等且总能收敛。
- `SourceSubthread` 随源级联；`BotRootDetached`（collector/tidy）源删存活、Bot 删取消。tombstone 后 durable fork 前缀仍可读（恢复只要求段存在且链合法）。
- 重启收敛：持久 tombstone/Bot 删除状态的后代在 `Thread::recover` 之前执行 terminate/delete（不进入 recover），随后按所有权重建可运行集。

## 约束

- **INV-KER-1**：kernel 只做接线/装配/端口实现；normal 依赖仅 L0 + bot，源码零 memory 术语、不 import `agos_tools`/`agos_model_rig`/protocol。
- **INV-KER-2**：两阶段构造：扩展构造只依赖 ports（`HookHost`/history/fork 工厂/driver），不依赖 Kernel facade；`Kernel::assemble` 是唯一把扩展接入生命周期的入口，并有构造顺序回归测试。
- **INV-KER-3**：hook 执行序 = 注册序 = 组合根规范序（tools → memory）；四类 hook 一致；静态 system sections 按 context hook 注册序透传收集（唯一前导 system，所有线程/fork 同字节）；special block 只读提案按注册序确定性收集，扩展 hook 负责 kind/boundary 资格与基于自身 HookState/只读历史的语义去重，Thread lane 在固定边界做通用结构/同批去重/HookState 校验后同批追加 canonical 消息与状态更新（或仅状态更新）（不得由 hook/kernel 直写，不得请求级重算），组合测试覆盖 server/bench 同序、提案拒绝与追加顺序。
- **INV-KER-4**：工具单一 owner 映射（tool_name → hook，重名首者 + 诊断）；可见 tools 不因线程/任务权限或 `ToolPolicy` 过滤（源与所有 fork 场景列表/顺序/schema 一致）；`ToolPolicy` 只在派发层授权并驱动受限线程开头一次的 canonical `ToolPermissions` special block（fork own init 固定序/普通受限线程创建 init 或首请求前一次，后续复用不重发、不写共享前缀），禁止调用在 owner 执行前返回 `is_error` canonical ToolResult（无执行/副作用/Job/幂等 guard）。
- **INV-KER-5**：内部任务（recall/collector/tidy）是真实 scheduler 线程，经 `TaskSpec` 申请，无私有旁路。
- **INV-KER-6**：idle 覆盖 ingress → pending → active → retire 全阶段，无第二份线程 tracking 集合；`wait_for_extension_idle` 聚合全部 `ExtensionRuntime`。
- **INV-BOT-1**：终止、Thread 删除与 Bot 删除无错误返回、幂等、总能收敛（不存在/已终态返回空列表、并发安全）。
- **INV-BOT-2**：`BotDirectory` 是 Thread 所有权唯一权威；底层所有权关系与确定性级联/收敛计划都从它派生。
- **INV-BOT-3**：ephemeral 线程移除为 O(1)、无 tombstone、零持久行；busy 在清理完成后才清。
- **INV-BOT-4**：SourceSubthread 随源级联；BotRootDetached 源删存活、Bot 删取消；重启按已持久 tombstone 继续收敛到终态。

## 实现入口

- `agos-kernel`（`Spec: docs/architecture/kernel.md`）：两阶段构造、注册表、facade、端口实现、hook 装配、idle/shutdown、恢复装配；S6b 增加通用扩展 effect/取消/后台转换/投递通知端口，server 组合根按 tools → memory 注入。
- `agos-bot`（`Spec: docs/architecture/kernel.md`）：Bot 聚合/生命周期事件、所有权树、级联与收敛计划、`BotThreadHost`；memory 模块见 [`memory-store.md`](memory-store.md)。
- S3/S4 已落地两阶段构造、端口实现、hook 装配与恢复；S5b1 在 `agos-bot` 接入 `MemorySubsystem` 并新增通用 `HistorySource` 查询与扩展回调定时端口（kernel 源码无 memory 术语）；S5b2a tidy 复用既有 `schedule_callback/cancel_callback` 定时与 `spawn_task_thread(Fresh, Ephemeral)` 内部任务，无需 kernel/thread 语义改动；memory 语义见 [`memory-retrieval.md`](memory-retrieval.md)；S6b 在 `agos-server` 落实两阶段组合根、storage 适配器与 tools/memory hooks 装配（kernel 源码无 memory/tools 导入）；S8 增加只读 special block 提案/lane 追加的组合测试、静态 system 同字节断言与 special block 新追加/携带观测口径（kernel 源码仍零 memory/tools 术语）。

## 待定问题

- **Q-KER-1**：durable `BotRootDetached` ForkFrom 的持久表示：当前 storage fork init 校验要求 `thread.created.parent_thread_id == source_thread_id`，与 detached fork 的 `parent=None` 冲突；S4 显式拒绝所有 durable detached 任务，detached 内部任务使用 Ephemeral。
- **Q-KER-2**：持久 Task 元数据缺口：`thread.created` 与 storage schema 未持久化 `ThreadKind::Task` 的 tag/policy/budgets/hint/driver 等字段；恢复只能把 `parent=None` 视为 Root 并自动续跑。S4 选择显式禁止 durable `BotRootDetached`（避免恢复成 Root）；是否扩展 schema 持久化完整 Task 元数据以支持 durable detached/内部任务待定。
- **Q-KER-3**：`ExtensionRuntime::restore_thread` 的 kernel `KernelLedgerSource` 仍返回空行（memory 状态在文件，内部任务 ephemeral 零持久行）；tools 不走 kernel ledger，而是由组合根注入的 storage `HookLedgerSource` 合成 job/tool opaque 行。后续需要 kernel opaque ledger 行的扩展必须补 storage adapter，不伪造已实现。
