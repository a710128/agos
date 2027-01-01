# 内核、两阶段构造与 Bot 所有权

状态：accepted（2027-01-01）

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
let tools  = ToolRuntime::new(cfg.tools, guard, ledger);
let memory = cfg.memory.enabled.then(|| MemorySubsystem::new(cfg.memory, ports.history_port(), background));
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
- 端口对象由 `KernelPorts` 先产出：`Arc<dyn HookHost>`、history 端口、fork 工厂、`background_driver`、lane 路由闭包；kernel 构造时把 `ThreadId → lane 命令信箱` 路由注入 runtime-host/scheduler。
- 扩展 `ExtensionRuntime` 提供 `startup`、`restore_thread`、`bot_created`、`bot_deleted`（先 gate 拒新再级联）、`busy_snapshot`、`wait_idle`、`work_counts`、`converge_closed_threads`、`shutdown`。

## Kernel 职责（thin）

- 注册表：`BTreeMap<ThreadId, Arc<Thread>>` 短临界锁；facade 命令路由（send/interrupt/background/inbox/lifecycle → Thread lane；bot op → `agos-bot`）。
- subscribe 接线只调 `Thread::subscribe`（零字段映射）；实现 `ThreadHost`、`HookHost`、`BotThreadHost`（组合 runtime-host/scheduler/storage/fork 工厂）。
- 启动/恢复装配与 tombstone 收敛执行；retire/ephemeral plumbing；写 bot 事件 `BotEventBatch` 直写同一全局 FIFO writer。
- 统一 idle：`wait_for_extension_idle(timeout)` 聚合全部 `ExtensionRuntime`；每 runtime 一把锁 + 条件变量，busy 覆盖 ingress → pending → active → retire；**无第二份线程 tracking 集合**。
- shutdown 顺序：gate 拒新 → 取消在途 token → `extensions.shutdown` → 线程关闭 → **drain writer** → 停宿主/定时 → join 执行池。
- kernel 不包含：调度策略、SQLite、工具/记忆语义、Thread 状态机、事件字段映射。
- hook 注册语义：builder 复数方法（`with_context_hooks`/`with_tool_hooks`/`with_lifecycle_hooks`/`with_pre_response_gates`/`with_extension_runtimes`），**调用序即注册序即执行序**；kernel 不插入自己的 hook（gate 调用点在 Thread 内部固定）。
- 组合根规范拼接序：**tools bundle 先注册、memory bundle 后注册**（四类 hook 一致）。context = tools → memory（`<agos_memory_context>` 恒在 TailBlock 末尾、紧邻最新输入）；tool = tools → memory 只读工具（owner 唯一映射，重名首者 + 诊断）；lifecycle = tools → memory；pre-response = memory（L2 可注入测试用 gate，排后）。memory 的 `on_turn_settled` 在锁内 O(1) busy ingress 先于异步派发，不受 hook 排位影响。server 与 bench 按同一序拼接，组合测试断言 TailBlock 顺序、settled ingress、owner 映射。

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
- **INV-KER-3**：hook 执行序 = 注册序 = 组合根规范序（tools → memory）；四类 hook 一致，`<agos_memory_context>` 恒在 TailBlock 末尾。
- **INV-KER-4**：工具单一 owner 映射（tool_name → hook，重名首者 + 诊断）；specs 与 dispatch 同源过滤。
- **INV-KER-5**：内部任务（recall/collector/tidy）是真实 scheduler 线程，经 `TaskSpec` 申请，无私有旁路。
- **INV-KER-6**：idle 覆盖 ingress → pending → active → retire 全阶段，无第二份线程 tracking 集合；`wait_for_extension_idle` 聚合全部 `ExtensionRuntime`。
- **INV-BOT-1**：终止、Thread 删除与 Bot 删除无错误返回、幂等、总能收敛（不存在/已终态返回空列表、并发安全）。
- **INV-BOT-2**：`BotDirectory` 是 Thread 所有权唯一权威；底层所有权关系与确定性级联/收敛计划都从它派生。
- **INV-BOT-3**：ephemeral 线程移除为 O(1)、无 tombstone、零持久行；busy 在清理完成后才清。
- **INV-BOT-4**：SourceSubthread 随源级联；BotRootDetached 源删存活、Bot 删取消；重启按已持久 tombstone 继续收敛到终态。

## 实现入口

- `agos-kernel`（`Spec: docs/architecture/kernel.md`）：两阶段构造、注册表、facade、端口实现、hook 装配、idle/shutdown、恢复装配。
- `agos-bot`（`Spec: docs/architecture/kernel.md`）：Bot 聚合/生命周期事件、所有权树、级联与收敛计划、`BotThreadHost`；memory 模块见 [`memory-store.md`](memory-store.md)。
- 骨架阶段仅模块占位；实现按 roadmap S3/S4 落地。

## 待定问题

无。
