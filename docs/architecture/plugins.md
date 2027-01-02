# L1 插件框架、核心执行账本与插件块

状态：accepted（2027-01-02）

## 范围

负责：

- L1 插件框架契约与归属：`PluginId`/`PluginVersion`/`Capability`/`PluginManifest`、`PluginFactory`、`BotPlugin`、`PluginHost`、`PluginOpenError`；`agos-plugin` 只依赖 L0（domain/thread/model），L1 不依赖 L2。
- 插件注册与配置（编译内置工厂 id + 合法 config，无 secret）、Bot 插件注册记录（Bot 事件/投影，数据非代码入口）、运行期动态注册/注销与 Bot 级 generation 安全切换。
- 插件生命周期归 Bot：每 Bot 每已注册插件一个独立实例、`(Bot, plugin)` 专属数据目录、owned tasks/后台/timer、Bot 创建/恢复/删除与服务 shutdown 生命周期、默认数据保留。
- Thread 生命周期事件（`Creating`/`Forking`/`Restoring`/`Attached`）与 `ThreadInfoView`；`ThreadHookRegistrar` 与 `ThreadHookStage`；hook 绑定不持久化、由 lifecycle 确定性重建，无静态 selector。
- 核心执行账本（`thread.hook_executed` 事件 / `thread_hook_ledger` 投影）与核心自有状态边界；插件不写核心 DB；插件业务数据只放插件目录。
- 通用 `SpecialKind::Plugin` 信封（`PluginBlockPayload`）与核心 10 类 special block 的分工；模型可见注入唯一通道。
- 恢复、fork、动态注册、compact 占位、客户端防伪造、缓存前缀与性能约束。

不负责：

- Thread 状态机、lane、历史段链、fork 捕获与 init 时序细节（见 [`threads.md`](threads.md)）；事件 schema/投影/恢复（见 [`persistence.md`](persistence.md)）。
- 模型投影、归一化、marker 渲染与缓存前缀计算（见 [`models.md`](models.md)）；协议 wire/CLI（见 [`protocol.md`](protocol.md)）。
- memory 插件的存储与检索语义（见 [`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)），tools 插件的工具/Job/wait/subagent 语义（见 [`tools.md`](tools.md)）。
- 组合根装配与 kernel 接线（见 [`kernel.md`](kernel.md)）、crate 依赖矩阵与门禁（见 [`repository.md`](repository.md)）。

## 插件归属与兼容边界

- 插件实现 v0 仅编译内置 Rust `PluginFactory`；配置与动态注册只能选择已编译 factory id，禁止动态代码加载、进程外插件或任何进程全局可变插件状态。
- 每 Bot 每已注册插件有且仅有一个独立 `BotPlugin` 实例；实例、配置、数据目录、状态、owned tasks、worker 与 timer 全归该 Bot。`Bot` 聚合与插件注册记录/实例管理归 [`kernel.md`](kernel.md) 的 Bot 生命周期，memory 代码迁 `agos-plugin-memory`（P2），tools 实现 `PluginFactory` id=`tools`（P3）。
- 插件注册记录是核心数据：`bot.created` 带初始 plugins + 运行期 `bot.plugin_registered`/`bot.plugin_unregistered` Bot 事件/投影，由核心校验/重建；插件不读不写。配置入口为 server `config.toml` 默认模板/默认配置、Bot 创建配置（CLI `--plugin`/`--config`/内部 `create_bot` spec）及管理 CLI `agos bot plugin register/unregister/list`；v0 管理入口只走本地 CLI/kernel API，不新增普通客户端协议方法、不向普通客户端暴露插件配置。
- config 只含已编译 factory id + 合法配置（校验由 `PluginFactory::validate_config`；禁止 secret），缺省值/模板来自组合根注入。无版本升级迁移：Active Bot 的注册缺失 factory、版本不符、config 非法、核心契约/静态非法一律 fail-closed 拒绝启动/回滚；已注销插件的旧块仍通用可读。
- 动态注册/注销在 Bot 生命周期内进行，按 Bot 生命周期互斥串行化：Bot 生命周期锁分两层——`bot_admin_lock` 串行化 create/register/unregister/delete（可跨预提交/启动/清理回调，不参与热路径），`bot_lifecycle_lock` 仅做短 admission/gate/generation 校验与最终注册提交，绝不在等待 lane 或调用 lane 可重入回调期间持有；锁序始终 admin → gate（lane 路径只取 gate）。候选先校验/`factory.open(RegisterExisting)`（pre-commit 阶段 `PluginHost` phase=`Open` 只允许只读与数据目录准备；`data_dir()` 可创建 0700 目录，open 失败回滚不强制删除该空目录，拒绝直接改 mask/enqueue/wake/owned task/timer 等副作用）、对已有线程按 `thread_id` 顺序执行 `Attached` 生命周期注册 hooks/静态校验（lifecycle scoped host phase=`Lifecycle`，拒绝全部 mutating host 动作），全部成功后以 Bot 级 generation 安全边界原子切换（`plugin_registered`/`plugin_unregistered` 事件与投影同批；持久事件入队失败回滚内存状态与插件实例）；pre-commit 任一步失败回滚且无状态变化/无事件，回滚/注销/删除前统一先失效 host phase（`Closing`）再取消 resources。切换前 in-flight 请求持有旧 generation 快照（缓存的静态 `SystemSection`/tool specs/dispatch source）完成，下一请求/安全边界使用新 static/tools/hooks；显式变更同步失效/重建缓存前缀但不改旧历史。注销取消插件 owned tasks/后台/timer 并执行 `shutdown(PluginUnregistered)`；旧块、核心状态、核心账本与插件目录默认保留（deleted Bot 拒绝访问），同版本重注册可继续且由历史/账本/目录幂等重建。
- Bot 删除：先拒新（gate）→ 取消插件 owned tasks/后台/timer 并 flush → 级联关闭线程 → 插件 `on_bot_deleted`/`shutdown` 并移除实例；插件数据不物理删除。admin 锁覆盖级联与 shutdown 完成，仅早段释放短 gate；并发第二个 delete 等待第一个完成后返回（已收敛幂等），lane hook 不获取 admin 因此无 ABBA。服务 shutdown 顺序见 [`kernel.md`](kernel.md)。

## Thread 生命周期与 hook 注册

- Bot 插件在 `on_thread_lifecycle(ctx, reg)` 收到线程生命周期事件 `Creating | Forking | Restoring | Attached` 与只读 `ThreadInfoView`（`origin: User|Automated`、`durability`、`ownership`、`parent`、`fork_source`/`fork_restore`、`created_by_plugin`、`task_tag`、`is_internal`/`is_user_thread`、`visibility`、活跃/当前 root trigger 等）及 `ForkPointView`；插件用只读 `ThreadInfoView`/历史/`own_blocks`/`hook_ledger`/自己目录决定行为，再经 `ThreadHookRegistrar::register/unregister(ThreadHookMask)` 为该线程注册或注销具体 hook 阶段。
- `ThreadHookStage`：`ThreadInit`、`WakeSync`、`PreResponseGate`、`ForkInit`、`RestartRecovery`、`FirstModelRequest`、`TurnSettled`、`ThreadClosed`、`InboxDelivered`；`InboxDelivery`/`ToolRegistryChanged` 当前不需要，未来可加。没有静态 selector、没有按线程静态裁剪；**未注册的阶段不调用**。
- hook 绑定不持久化：重启/恢复、fork/fork-of-fork、动态注册的 `Attached` 都由 lifecycle 事件 + 持久线程信息 + 插件目录确定性重建；重建失败/注册失败 fail-closed（动态注册回滚），运行期 hook 失败/panic 按阶段隔离并诊断（`Propose`/观察类跳过，`PreResponseGate` 失败或 panic → `Proceed`，once 阶段记录 `Failed`/`Empty` 防重）。hook 回调绑定当前线程，经 `PluginHost` 提供受控操作入口（只读历史/`own_blocks`/`hook_ledger`、`enqueue_plugin_block`、owned task 创建、定时/唤醒/gate 完成等）；hook 不持锁、不做长 I/O、不写历史/核心 DB；重活经 `PluginHost::spawn_blocking`/后台 worker + `schedule_callback` 回线程。
- `SystemPrompt` 与 `ToolProvider` 是 Bot 级静态贡献：Bot generation 提交时物化并缓存静态 `SystemSection`、tool source 与可见 tools specs/dispatch 表；同一 Bot 同一 generation 的所有线程（User、Automated fork、Fresh、owned task）的静态 `SystemSection` 与可见 tools 定义/顺序/schema 逐字节一致，同一请求边界持有一份 generation 快照；禁止 per-thread 静态说明/可见工具裁剪。动态注入只能在固定边界以 canonical special block 追加到线程 own tail，共享前缀逐字节一致并保持 fork 缓存 LCP。

> 类型归属：Thread 侧 hook 契约类型（`ThreadLifecycleEvent`/`ThreadInfoView`/`ThreadLifecycleCtx`/`ThreadHookStage`/`ThreadHookMask`/`ThreadHookCtx`/`ProposalSet`/`PluginBlockDraft`/`CoreBlockProposal`/`HookOutcome`/`PluginGateDecision`/`ForkInitResult`/`PluginError`/`PluginThreadRuntime` 等）实际定义在 `agos-thread::plugin_hooks`，`agos-plugin` 仅 re-export；本文描述其插件语义，类型定义点见 [`repository.md`](repository.md)。

## 最小契约与 PluginHost

```rust
pub struct PluginManifest { pub id: PluginId, pub version: PluginVersion,
    pub capabilities: BTreeSet<Capability>, pub allowed_core_blocks: BTreeSet<SpecialKind> }
pub enum Capability { SystemPrompt, ToolProvider, SpecialBlocks, ThreadHooks,
    PreResponseGate, InternalTasks, BackgroundWork, BotData, Compaction /* v0 占位禁止 */ }
pub enum PluginOpenError { Fatal(PluginError), Degraded(PluginError) }
pub trait PluginFactory: Send + Sync {
    fn manifest(&self) -> PluginManifest;
    fn validate_config(&self, config: &JsonValue) -> Result<(), PluginError>;
    fn open(&self, ctx: PluginOpenCtx) -> Result<Arc<dyn BotPlugin>, PluginOpenError>;
}
pub struct PluginOpenCtx { pub bot_id: BotId, pub config: JsonValue,
    pub host: Arc<dyn PluginHost>, pub mode: PluginOpenMode, pub had_prior_registration: bool }
pub enum PluginOpenMode { Create, Restore, RegisterExisting }
pub trait BotPlugin: Send + Sync {
    fn manifest(&self) -> &PluginManifest;
    fn system_sections(&self) -> Vec<SystemSection>;       // Bot 级全线程一致
    fn tool_source(&self) -> Option<Arc<dyn ToolSource>>;  // Bot 级全线程一致
    fn on_thread_lifecycle(&self, ctx: &ThreadLifecycleCtx, reg: &mut dyn ThreadHookRegistrar) -> Result<(), PluginError>;
    fn on_thread_hook(&self, ctx: &ThreadHookCtx) -> HookOutcome;
    fn startup(&self, ctx: &BotStartupCtx) -> Result<(), PluginError>;
    fn on_bot_deleted(&self, ctx: &BotDeleteCtx);
    fn shutdown(&self, ctx: &ShutdownCtx) -> Result<(), PluginError>;
    // 默认 no-op：busy_snapshot/wait_idle/work_counts/background_thread/cancel_thread_work/converge_closed_threads
}
```

- `PluginManifest` 无插件状态/selector/data_schema_version/type_declarations；`PluginId` 为 `[a-z][a-z0-9_-]{1,31}` 且保留 `core`；`Capability::Compaction` 仅占位，v0 注册含它即 `UnsupportedCapability`，请求返回 `UNSUPPORTED`。
- hook 输入/输出：`ThreadHookCtx` 只读含 `stage`/`thread: &ThreadInfoView`/`root: Option<&RootTurnKey>`/`trigger_message_id`/`history: &LogicalHistory`/`delivered_message_ids`/`task_context`/`host: &dyn PluginHost`/`now`；无状态快照字段。`ProposalSet{blocks: Vec<PluginBlockDraft>, core_blocks: Vec<CoreBlockProposal>}`；`HookOutcome` 为 `Empty | Propose(ProposalSet) | Gate(Proceed|Pending(GateId)) | Fork(ForkInitResult) | Observed`；`ForkInitResult{blocks, core_blocks}` 无 state drop/replace/extra。返回类型必须与 stage 匹配（ThreadInit/WakeSync/RestartRecovery/FirstModelRequest→Empty/Propose；PreResponseGate→Gate；ForkInit→Fork；观察类→Observed），不匹配丢弃+诊断。
- lane 通用校验：仅接受 `PluginBlockDraft`（owner=插件自身 `plugin_id`、`plugin_kind` token、非空净化 `body`、可选 canonical `data` 无 null/float 且有界，marker 按信封确定性推导）与 `allowed_core_blocks` 内的核心块提案；lane 构造 canonical 消息（一消息一块、synthetic、非 assistant、provenance≠user）并在同一 durable 批内写块消息、核心账本与所需核心状态；无 state-only proposal、无任意插件 JSON 状态。
- `PluginHost` 只读查询：`bot_id`/`config`/`now`/`ids`/`thread_info`/`list_threads`/`history`/`full_history`/`own_blocks`/`hook_ledger`（仅本插件记录）/`settled_turns`/`ledger_rows`（只读核心 job/tool ledger 适配，供 tools 恢复，无 SQL）；`data_dir()` 指向 `(Bot, plugin)` 专属目录（0700、拒穿越、deleted Bot/closing 拒绝）。受控动作：`register_thread_hooks`/`unregister_thread_hooks`（下一安全边界生效）、`enqueue_plugin_block`（仅 caller 拥有的 owned task 线程或已注册本插件 hook 的线程，`SpecialBlocks`/`ThreadHooks` capability；核心校验 owner/kind/marker/body/data/净化/大小后作为 canonical Plugin block synthetic inbox 交付，lane 交付时再校验并追加 own 段）、`spawn_task_thread`/`spawn_task_thread_at`/`capture_fork_point`（创建 Bot 强制 Automated、owned_by=插件自身的 owned task；`capture_fork_point` 归类为任务控制动作，需 Committed 实例）、`wake_thread`（不允许任意 special 内容）/`interrupt_thread`/`retire_thread`/`complete_turn_gate`/`schedule_callback`/`cancel_callback`/`spawn_blocking`/`background_driver`/`diagnostics`。**无**状态读写 API、无任意 key-value 状态、无插件事件信封、无 DB/SQL 句柄、无通用插件表。
- 实例显式 phase：`Open`（open 校验前）/`Lifecycle`（`on_thread_lifecycle` 的 Creating/Forking/Restoring/Attached scoped host）/`Committed`（正常 hook/startup 运行）/`Closing`（deactivate/rollback/unregister/delete 后）；仅 `Committed` 允许 mutating host 动作，其他 phase 返回 `Conflict`（`spawn_blocking` 为 rejected、`cancel_callback` 返回 false）；`schedule_callback`/`spawn_blocking` 同时校验 Bot 未删除；`data_dir()` 在 Open/Lifecycle/Committed 且 Bot 存活时可用。一次触发后的 `owned_timers` 从映射移除避免陈旧 key 积累。
- 线程创建/注册失败回滚：root/fork/spawn 构造（已执行 Creating/Forking lifecycle 并可能写入 staged masks）后若最终准入（generation 变化/Bot 删除）或注册（directory/scheduler/subscription）失败，统一清除该线程 masks、回滚 directory/registry/subscription 并调用当前已注册插件的 `converge_closed_threads`；`on_thread_lifecycle` 写 staged masks 前复核 generation/current 实例成员/phase，unregister/delete 使在途 lifecycle scoped host 共享 phase 进入 Closing 并拒绝 `data_dir`/副作用（不写回旧 masks）。若插件在构造窗口内已 unregister（不在当前 set），其 `Creating`/`Forking` 生命周期副作用由插件自身幂等/自清理责任承担：仅经 `data_dir()` 写基线文件等副作用，并在 shutdown/重注册 startup/下一次 lifecycle/`Attached` 对账清理不存在的线程（P2 memory 基线文件用）；`cleanup_failed_thread_creation` 负责仍注册插件的 converge 与核心 masks/directory/registry/subscription 回滚。

## 核心执行账本与核心状态

- 核心 DB/事件日志只存核心自有结构：线程历史/段与 canonical special block 消息（核心 10 类 + 通用 Plugin 信封）、既有核心事件、**核心执行账本**、少量核心自有状态、Bot 插件注册记录。插件不能写核心 DB/历史/账本；`PluginHost` 不暴露任何写入入口。
- 账本类型（domain/core-owned，不是插件输入类型）：`CoreHookScope = Thread | RootTurn{trigger_message_id} | Message{message_id}`；`CoreHookStage = ThreadInit | ForkInit | FirstModelRequest | RestartRecovery | TurnSettled | ThreadClosed | InboxDelivered`（`WakeSync`/`PreResponseGate` 不进 once 账本）；`CoreHookOwner = Core{stage} | Plugin{plugin_id}`；`CoreHookOutcome = Empty | Appended | GateProceed | GatePending | Observed | Failed`；`CoreHookExecution{scope, owner, stage, occurrence: u32, outcome, block_ids: Vec<MessageId>}`（无任意 plugin payload/正文/业务字段）。事件 `thread.hook_executed{...}`；投影表 `thread_hook_ledger(thread_id, scope_kind, scope_id, owner_kind, owner_id, stage, occurrence, outcome, block_ids_json, PRIMARY KEY(...))`，schema 见 [`persistence.md`](persistence.md)。
- 字段严格性：lane/core 从实际执行与已接受块派生 `outcome`/`block_ids`；不接受插件传入任意 JSON/摘要/状态；插件只可只读查询自己 owner 的记录，不可改删。
- **同批原子**：所有会产出块或 once 标记的边界，lane 在校验后将接受的 core/Plugin block 消息、对应 `thread.hook_executed`（每个被调用插件一条，含 Empty/Failed）与必要核心状态写入同一 durable `ThreadEventBatch`/段/事务，全有或全无；空/失败 once 也写 ledger（可只有 ledger 的 own 段批）；崩溃尾部丢失按旧 ledger 重算一次且不重复；末尾只落块不落 ledger 或反向均整批回滚。
- **observation 同批与可见时序**：`TurnSettled`/`ThreadClosed`/`InboxDelivered` 等 observation hook 在对应终态（turn settle/terminate/delete/interrupt/recovery cancel）或交付事件封批前调用：hook 读取包含待提交终态/交付事件的内部预览历史（外部 `thread.get`/发布订阅仍看不到终态；插件 `PluginHost::history/full_history/own_blocks` 与 `ctx.history` 一致走预览，`hook_ledger` 可见同批前序 observation 记录）；预览、封存至 publish 同步入队完成前 `capture_fork_point`/`spawn_task_thread_at`/`create_fork_from_point` 对预览或陈旧/缺 head 点返回 Conflict（不暴露未封存/未发布段，ephemeral/durable 一致，hook 可在源批发布后重试或走异步 routine）；`hook_ledger` 读取 `state.core_ledger` 与批内 pending 记录的原子无重复快照；仅当本 stage 存在实际注册的 observation hook 时才构建预览/未发布 fence（无注册 hook 不建预览、不阻塞 fork）；observation hook 只允许只读观察、写自身插件目录、轻量进程内记账与异步调度（`spawn_blocking`/`schedule_callback`/异步 worker），不得同步依赖或捕获未发布批作为 fork 前缀（fork 只基于 publish 同步入队后的已发布 committed 段；精确 root-turn 结束点由核心在批发布后提供（P2 落地）或由异步 worker 在发布后重试捕获，捕获点可能晚于触发边界），插件 observation hook（含插件适配器内部 legacy observer 桥）完成后，observation 的 `thread.hook_executed` 账本与终态/线程关闭/交付事件合并进同一 durable `ThreadEventBatch`/段/事务并一起发布；线程级过渡 `ThreadHooks.lifecycle_observers` 桥（非插件 API，P3 删除）在批次发布后收到通知，不产生账本。终态消息/事件对外可见时 observation hook 必已完成且 ledger 已在同批；崩溃或写失败整批回滚（不出现只落终态或只落 observation ledger），不留独立 observation 批窗口；ephemeral 退出同样按序执行 observation hooks（无持久化）。
- **once/自动跳过与 fork 继承（核心规则）**：

| stage | ledger scope | once / 跳过 | fork 继承 | 说明 |
|---|---|---|---|---|
| `ThreadInit` | `Thread` | 每线程一次，已记录跳过 | **继承** Thread scope 账本（只读历史；fork 不调用 ThreadInit） | 新 root init 批与核心块同批；空/失败也记录 |
| `ForkInit` | `Thread` | 每 fork 一次 | **不继承（fork-local）** | fork-of-fork 仍执行；失败/panic 仍记录 once + 无插件块 |
| `FirstModelRequest` | `RootTurn{trigger}` | 每 root 每插件一次，重试/续接/重启同 root 跳过 | 不继承 | 即使空结果也记录；与块同批 |
| `RestartRecovery` | `RootTurn{trigger}` + `occurrence` | 按核心 recovery occurrence 一次，同 episode 重入跳过 | 不继承 | 新 restart 新 occurrence 可再调用；插件读历史/自己目录避免重复块 |
| `TurnSettled` | `RootTurn{trigger}` | 每 `RootTurnKey` 恰一次 | 不继承 | 观察类无块，核心写 ledger（含 owned task）；与终态事件同 durable 批 |
| `ThreadClosed` | `Thread` | 每线程一次 | **不继承（fork-local）** | 无块；清理插件内存/工作；与线程关闭事件同 durable 批 |
| `InboxDelivered` | `Message{message_id}` | 每交付消息一次 | 不继承 | 观察 ack，无块；与 inbox 交付事件同 durable 批 |

- `WakeSync`/`PreResponseGate` 不简单 once：`WakeSync` 可每次有效唤醒（含 gate declined/cancelled 后再次激活）调用，插件用只读历史/`own_blocks`/自己目录决定是否发块；`PreResponseGate` 按输入激活 attempt 运行，`Pending` 由核心 gate fence 状态维护，插件只返回 `Proceed`/`Pending(GateId)`，失败/panic→`Proceed`+诊断。
- fork 继承核心定义的 Thread-scope 账本项（`ThreadInit` 等；`ForkInit`/`ThreadClosed` fork-local 不继承），与 fork init 批原子写入；RootTurn/Message 不继承；插件不能以 state 影响继承。核心自有状态（`CoreThreadState{permissions, tool_unavailable, error_context_attached, restart_recovery}`）由核心代码维护为结构化状态/核心投影或从历史+ledger 推导；Job 等运行态由核心事件/投影维护，字段核心定义严格校验，不提供通用插件 key-value API；`ForkInit` 只返回 blocks/core_blocks，无 state 更新。

## 插件数据目录与 Plugin 块

- 插件业务数据只在 `(Bot, plugin)` 专属目录（如 `<home>/bots/<bot_id>/plugins/<plugin_id>/`；memory 保留 `<home>/bots/<bot_id>/memory/` 映射/既有布局），框架只管理路径/创建/默认保留/删除 Bot 后拒访问，不做 KV、通用表、统一 schema、备份或 GC；插件自管 Markdown/JSON/自有 SQLite、事务与恢复。可选 helper `atomic_write_file(path, bytes)`（tmp+fsync+rename+父目录 fsync，0600/0700，拒 symlink/穿越）仅工具函数，不是服务。
- 核心正确性不依赖插件业务数据；无跨存储事务。插件必须从只读历史/`own_blocks`/`hook_ledger` + 自己目录幂等对账：块/账本已持久而目录旧 → 读历史 upsert；目录超前而块未持久 → 以历史重算/补发，不凭目录 skip；目录损坏/旧 schema/不可读 → 插件可返回 `PluginOpenError::Degraded`（仅该插件功能降级，核心/其他插件/线程继续，旧 Plugin 块仍通用可读）；仅注册/版本/config/核心契约/静态非法才 fail-closed。注销/Bot 删除默认保留目录，同版本重注册继续。
- **通用插件块信封**：模型可见注入只能通过 canonical special block。核心保留 10 类：`ForkHint`、`BackgroundTaskSnapshot`、`UnfinishedToolCalls`、`ToolPermissions`、`ToolUnavailable`、`RestartNotice`、`ErrorContext`、`JobNotification`、`SubagentPrompt`、`SubagentNotification`；`SpecialKind::Plugin` 自包含信封 `PluginBlockPayload{plugin_id, plugin_kind, body, data?}`（`plugin_id` 按 `PluginId` 规则且非 `core`；`plugin_kind` 为 token `[a-z][a-z0-9_.-]{0,63}` 如 `memory.context`/`memory.change`；`body` 必填非空、trim 后非空、净化渲染正文且 ≤128 KiB（不截断内容，超限拒绝并明确报错；上限为最坏 JSON 转义 + 最大 data + 响应/事件 wrapper 留足 1 MiB 协议行 headroom）；`data` 可选 canonical JSON 无 null/float、嵌套 ≤64 层且 canonical 序列化后 ≤64 KiB，插件/工具本地 decode）。marker 确定性推导且无碰撞：`<agos_plugin_{plugin_id}.{plugin_kind}.v{format_version}>`（`plugin_id` 不含 `.`，`plugin_kind` 不含 `@`/空白，版本为最右十进制后缀，长度有界 ≤128；恰好由 `(plugin_id, plugin_kind, format_version)` 决定，v0 `format_version=1`，不复用任何核心 marker）；`plugin_kind` token 不含 `/`、`@` 或空白，`sanitize_special_text`/Plugin helper 中和全部核心与 `<agos_plugin_...>`/`</agos_plugin_...>` 标签，`render_plugin_block` 只渲染净化 `body`（`data` 不进模型正文）且外层 marker 恰一次，校验拒绝未净化的外层/插件 marker 注入。通用严格校验/统一 user content 投影；`Provenance::Plugin{plugin_id}`/`MessageSource::Plugin{plugin_id}` 且与 payload `plugin_id` 一致；L0/model/storage/protocol 不依赖插件注册表；未知/禁用/缺失插件的旧 Plugin 块仍按信封通用校验/投影/翻页/缓存，未知 `plugin_id`/`plugin_kind`（结构合法的通用信封）仍可投影 body；服务端严格校验拒绝不支持的 envelope `format_version`（v0 仅 1），客户端容错解码忽略未知版本/字段。无插件事件信封、无派生类型注册表、无 `PluginEventPayload`。当前 core 14 类（含 memory 4 类）仍为核心到 P2；memory 4 类块（`MemoryContext`/`MemoryChange`/`TaskInstruction`/`Correction`）在 P2 迁为 memory 插件的 Plugin 块（`plugin_id=memory`；`plugin_kind` 为 `memory.context`/`memory.change`/`memory.task_instruction`/`memory.correction`），静态 usage 仍为 Bot 级 `SystemSection`。

## 恢复、fork、动态、compact 与安全

- 固定启动顺序：storage/schema（旧 schema 拒绝）→ graph validate（含账本/插件注册投影）→ bots/plugin 注册记录校验 → 启动 runtime → 插件 `open/init`（每 Active Bot；`open` 只打开/校验业务数据不调度后台，数据损坏可 `Degraded`，注册/版本/config/核心契约/静态非法 fail-closed）→ 线程 restore（历史/核心账本/核心状态）→ `Restoring` lifecycle 重建 hook 注册（`ctx.source` 由 fork 元数据解析）→ 核心清理 `recover` + 插件恢复提案（`RestartRecovery` 按 occurrence once）→ flush → 插件 `startup()` 对账自己目录/pending、重建 owned tasks/timer（失败 fail-closed，已创建的 owned tasks/timer 回滚清理，插件内部降级只影响自己；正常 service shutdown 不调用 `on_bot_deleted`）→ 注册 scheduler → resume roots → `recovery_done`；不半启动、恢复不重复注入。
- fork：源 lane `capture_fork_point` 为 O(1) head + O(active) 活跃快照（继承核心账本仅取缓存的 Thread-scope 可继承项，核心状态仅取线程级可继承字段；不复制插件目录、无插件 state 快照）→ `Forking` lifecycle 注册 hooks → `ForkInit` 只返回 blocks/core_blocks → 核心 init 批同事务组合 `thread.created`→`thread.forked`→取消收尾→核心 Thread-scope 账本/核心状态继承→核心固定块→插件 ForkInit 块→核心写 `ForkInit` ledger；共享前缀与源逐字节一致（LCP），旧块只读继承，fork-of-fork 正常执行自己的 `ForkInit`。
- owned tasks：由插件经 `PluginHost::spawn_task_thread`/`spawn_task_thread_at` 创建（Bot 强制 Automated、owned_by=插件自身），经 `Attached`/`Restoring`/`Creating` lifecycle 注册任务 hooks；ephemeral owned tasks 重启由插件 `startup()` 从自己目录 pending 幂等重建（不写核心 DB），核心账本按规则记录其 ThreadInit/FirstModelRequest 等。
- compact：v0 仅 `Capability::Compaction` 占位；注册即 `UnsupportedCapability`，请求返回 `UNSUPPORTED`。预留接口契约：未来实现必须核心显式 compaction 事务/检查点/投影/缓存/INV 变更并修订本规范，普通 hook 不得偷改历史；v0 无 compact 类型/实现。
- 安全/性能：客户端 `thread.send` 拒绝任何 special；`metadata` 不参与控制/状态/selector；跨 Bot、未注册、终态/删除 Bot 操作拒绝；无 DB 句柄/动态代码加载；插件块/核心块 owner、capability、`allowed_core_blocks`、marker、body/data 净化与大小严格校验；hook 隔离不阻塞/serial lane；账本查询只返回本插件记录；核心账本查询/块追加有界；单文件 ≤2000 行；静态前缀同 Bot generation 全线程一致，动态块只追加 own tail 保持缓存 LCP。

## 阶段与清理边界

- P0 已完成文档/INV；P1a 已落地 `agos-plugin` 最小框架（无状态 API）+ Bot 注册配置/事件/投影/schema 4 + 动态注册/generation（Bot 生命周期锁/原子失败补偿/快照缓存）+ thread lifecycle/hook 注册 + 核心 `thread.hook_executed`/`thread_hook_ledger` + 核心状态结构化 + 薄适配器包装现有 memory/tools（适配器 owned recall/collector/tidy/subagent 仍经内部 `HookHost` 过渡，P2/P3 收回为插件 owned tasks）；P1b 已落地 `SpecialKind::Plugin` 通用信封全链路（domain 严格校验/marker/净化、model 渲染/归一化/未知容忍、model-rig user content/cache LCP、storage 严格 codec/schema 5/rebuild/graph、protocol/CLI 结构化透传与未知字段容忍、thread lane/hook plan/owned task `enqueue_plugin_block`/`own_blocks`、fork/restore 共享前缀与未知旧块通用读取）；P2：`agos-plugin-memory` 迁出 memory，删除 memory 专属 legacy 适配器（`agos-bot/src/plugin.rs` 等）并迁移其 legacy memory 测试，删除核心 memory 4 kind/类型/常量/渲染/工具/指标/核心状态键；通用旧工具接口保留到 P3；P3：`agos-tools` 实现 id=`tools` 并清理旧散装接口；P4：恢复/fork/动态/抓包/live 验收。旧机制/旧概念删除清单与 grep 验收见 [`../roadmap.md`](../roadmap.md) 的 S9 节，不保留双轨。

## 约束

- **INV-PLG-1**：v0 插件仅编译内置 `PluginFactory`；配置只选已编译 id + 合法无 secret config；Bot 插件注册记录仅由核心 `bot.created`/`bot.plugin_registered`/`bot.plugin_unregistered` 事件/投影维护；每 Bot 每插件独立实例、配置、数据目录、owned tasks/后台/timer 全归 Bot；Bot 删除按拒新→取消/flush→级联关线程→插件 shutdown，插件数据默认保留且 deleted Bot 拒绝访问；无进程全局可变插件状态、无动态代码加载。
- **INV-PLG-2**：动态注册/注销为 Bot 级 generation 安全边界原子切换；候选校验/`Attached` 失败无状态变化无事件（回滚），切换后 in-flight 用旧快照、下一请求/边界用新 static/tools/hooks；显式变更同步失效缓存前缀但不改旧历史；注销取消插件 owned tasks/后台/timer，旧块/核心配置/核心账本/插件目录保留，同版本重注册继续；注册/版本/config/核心契约/静态非法 fail-closed，禁止版本迁移。
- **INV-PLG-3**：Thread 生命周期事件（Creating/Forking/Restoring/Attached）+ 只读 `ThreadInfoView` 驱动 `ThreadHookRegistrar` 注册/注销 hook，无静态 selector；未注册阶段不调用；绑定不持久化，由 lifecycle + 持久线程信息/插件数据确定性重建；lifecycle 注册失败 fail-closed/动态注册回滚；运行期 hook 只读不直接写、失败/panic 隔离（Propose/Observe 跳过、Gate→Proceed）并记录 once Failed/Empty 防重。
- **INV-PLG-4**：`SystemPrompt`/`ToolProvider` 为 Bot 级静态贡献；同一 Bot 同一 generation 的静态 `SystemSection` 与可见 tools 定义/顺序/schema 对所有线程（User/Automated fork/Fresh/owned task）逐字节一致，禁止 per-thread 静态；动态注入只以 canonical special block 追加 own tail，共享前缀逐字节一致并保持 LCP；动态 generation 显式同步影响所有线程。
- **INV-PLG-5**：插件 API 无状态快照/状态更新提案/任意 key-value 状态提交/插件事件信封/派生类型注册表/DB 句柄/通用插件表；插件只返回 Plugin/Core block 提案、Gate 决策与 ForkInit blocks；核心 DB 仅核心自有结构；核心账本及核心状态字段核心定义、严格校验、非任意插件 JSON，插件只读自己记录不可改；插件块 owner/capability/`allowed_core_blocks`/marker/body/data/净化/大小严格校验。
- **INV-PLG-6**：核心执行账本 `thread.hook_executed`/`thread_hook_ledger` 仅核心 lane/core 写入；`ThreadInit` 每线程一次、`ForkInit` 每 fork 一次且 fork-local、`FirstModelRequest` 每 RootTurn 一次、`RestartRecovery` 按核心 recovery occurrence 一次、`TurnSettled`/`ThreadClosed`/`InboxDelivered` 恰一次，`WakeSync`/`PreResponseGate` 不简单 once；fork 继承核心定义的 Thread-scope 账本/核心状态（`ForkInit`/`ThreadClosed` fork-local，RootTurn/Message 不继承）；块/账本/核心状态同 durable 批原子、空/失败 once 也记录、尾丢失按旧 ledger 重算一次不重复；observation hook（TurnSettled/ThreadClosed/InboxDelivered）先完成且其 ledger 与终态/关闭/交付事件同一 durable 批，hook 完成先于终态对外可见、崩溃整批回滚；observation hook 仅观察/自身目录/轻量记账/异步调度，不得依赖未发布批作 fork 前缀，fork 只基于已发布 committed 段；仅实际注册 observation hook 的 stage 构建预览/未发布 fence（无 hook 不阻塞 fork）；账本 scope/owner/stage/occurrence/outcome/block_ids 严格校验且 rebuild/graph/restore fail-closed。
- **INV-PLG-7**：插件业务数据仅在 `(Bot,plugin)` 专属目录由插件自管（无框架 KV/通用插件表/schema 检查/统一备份）；核心正确性不依赖插件业务数据、无跨存储事务；插件按只读历史/`own_blocks`/`hook_ledger` + 自己目录幂等对账（块已持久目录旧→upsert；目录超前块未持久→重算补发不跳过）；损坏/旧 schema 仅该插件 `Degraded`，核心/其他插件/线程继续，仅注册/版本/config/核心契约错误 fail-closed；注销/Bot 删除默认保留目录且 deleted Bot 拒绝访问；可选 `atomic_write_file` 仅 helper。
- **INV-PLG-8**：模型可见注入唯一为 canonical special block；核心保留 10 类 + 通用 `SpecialKind::Plugin` 自包含信封（`PluginBlockPayload{plugin_id,plugin_kind,body,data?}`、确定性 `<agos_plugin_{plugin_id}.{plugin_kind}.v{format_version}>` marker、通用净化/严格校验/统一 user content 投影、`Provenance::Plugin`/`MessageSource::Plugin`）；L0/model/storage/protocol 不依赖插件注册表；未知/禁用/缺失插件的旧 Plugin 块仍通用可读/投影/翻页/缓存；无 PluginEvent/派生类型注册表；静态 usage/4 只读工具等 Bot 级静态全线程同字节；memory 4 类块 P2 迁 Plugin 信封、静态 usage 不变。
- **INV-PLG-9**：启动/恢复/动态/fork/compact 边界：启动按固定顺序 fail-closed（仅注册/版本/config/核心契约/静态非法；插件数据损坏仅插件 Degraded），恢复不重复注入，owned tasks 由插件 `startup()` 幂等重建；fork 捕获 O(1) head + O(active) 且不复制插件目录/无 state 快照，核心账本/核心状态自动继承，`ForkInit` 只提 blocks/core_blocks，共享前缀逐字节一致；compact v0 仅 `Capability::Compaction` 占位（注册即 UnsupportedCapability/请求 UNSUPPORTED），普通 hook 不得改历史。

## 实现入口

- 目标 L1 crate：`agos-plugin`（`Spec: docs/architecture/plugins.md`，P1a）；`agos-plugin-memory`（L1 插件实现，P2）；组合根 `agos-server`/`agos-memory-bench` 注入有序编译内置 `PluginFactory` 列表。
- P1a 已提供 `agos-plugin`、kernel/domain/storage/thread 接线与薄 tools/memory 适配器（`agos-server`/`agos-memory-bench` 通过 `PluginRegistry` 注入）；P1b 已落地 `SpecialKind::Plugin` 通用信封全链路并由 domain/model/model-rig/storage/protocol/cli/kernel 测试引用 `INV-PLG-8` 及关联 `INV`；P2–P4 按 [`../roadmap.md`](../roadmap.md) 继续落地并以测试引用已实现行为的 `INV`，不得伪造引用。

## 待定问题

无。
