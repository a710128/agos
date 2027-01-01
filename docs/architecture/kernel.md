# 内核边界与系统结构

状态：accepted（2027-01-01）

## 范围

负责：内核与用户态边界、L1 运行时外壳职责清单与公开注入 API、客户端-服务端总体结构、Server 运行模型与启动生命周期、M2 运行时架构（Thread/lane/scheduler 宿主/定时器/执行池/subscribe 接线）、通用扩展后台任务接缝（turn-finished 转发、只读 Thread 历史查询、定时/低优先级线程、后台任务静默等待、可注入 driver）、运行目录与配置（scheduler/retry/recovery；`[memory]` 键/默认由 [`memory-store.md`](memory-store.md) 定义）、CLI 表面、M2/M3a/M3b/M4 阶段边界、MCP 在内核中的位置。

不负责：协议编码细节（见 `protocol.md`）、调度算法与指标字段（见 `scheduler.md`）、记忆机制与文件模型（见 `memory-store.md` / `memory-retrieval.md`）、存储引擎与事件 schema（见 `persistence.md`）、生命周期/inbox/中断/Thread 状态机（见 `threads.md`）、工具实现与 fake 契约（见 `tools.md`）、模型驱动/投影/重试公式（见 `models.md`）、crate 依赖矩阵（见 `repository.md`）。

## 内核职责（L1 运行时外壳与系统边界）

内核只包含必须由系统统一保证的能力；实现上 `agos-kernel` 是 **L1 运行时外壳**（ADR-0026），不承载 Thread 状态机、工具/Job 语义、记忆逻辑或调度策略。kernel normal 依赖仅 L0（domain/model/scheduler/thread/storage）+ `agos-bot`，不直接依赖 `agos-tools`/`agos-model-rig`/server/client/cli/protocol/rig/tokio/UDS/供应商 SDK：

1. **Thin facade 与注册表**：`Kernel` facade/config、Thread 内存注册表与端口接线、Bot/所有权查询路由；把协议请求路由到对应 Thread lane 或 `agos-bot` 操作；维护短临界锁，不持有全局状态大锁跨 I/O。Thread 状态机由 `agos-thread`（L0）拥有，调度策略由 `agos-scheduler`（L0）拥有，工具/Job/wait/subagent 运行时由 `agos-tools`（L2）hooks 拥有、由 L2 组合根构造并经公开 API 注入，kernel 不含具体工具实现也不依赖 `agos-tools`，Bot 聚合/生命周期/Thread 所有权与级联排序由 `agos-bot`（L1）拥有，kernel 只做端口/注册表接线；记忆业务由 `agos-bot` memory 模块归属（M3a P1 已落地文件存储/只读基础；P2–P4 落地及时写入/hooks/注入/tidy 并经 kernel 固定顺序注入其 hooks，Thread 不认识 memory 术语）；Bot 创建不创建任何常驻后台 Thread；记忆总结/tidy 等后台任务经由通用扩展后台接缝创建普通低优先级短生命周期 Thread、走调度器/模型槽位。
2. **宿主线程与资源宿主**：进程级唯一的 `SchedulerHost` 宿主线程（持有唯一 `Scheduler` 实例并实现 `SchedulerApi`，仅做纯内存命令并转发派发/定时结果，不回调 Thread）、全局唯一的**基于时间的事件触发线程（time-based event trigger thread）**（统一处理等待超时/重试到期与扩展定时任务唤醒，按真实时钟或测试注入时钟把事件投递到 kernel 调度事件队列/目标 Thread 命令通道，取消/清理后不再触发；到点 timer token 在目标 Thread lane/hook 完成后按 token 匹配清理，避免 token 表无限增长且不破坏取消校验）、共享执行线程池（承载 Thread lane 排空、模型/工具阻塞工作与扩展后台任务；不每 Thread 创建常驻 OS 线程）。这些进程级宿主/定时/线程池属于 kernel（L1），不进入 L0 纯策略 scheduler/thread，也不塞进 Thread；扩展后台任务的定时/低优先级线程/静默等待是通用接缝，不包含 memory 业务语义。
3. **subscribe 接线与协议适配**：kernel 只调用 `Thread::subscribe` 把 Thread 与 storage 订阅者（实现 `agos-domain` 订阅契约）及客户端/指标等订阅者连接起来，**不做逐字段事件映射**；事件类型/信封/订阅契约全部在 `agos-domain`。协议适配把原始 Thread 流编码为 `v0.thread.event`（外层仅 `{subscription_id, thread_id, event}`，无事件级序号；可能先于落盘）并按同一订阅/连接推送顺序做 volatile 实时推送/断开慢订阅，不提供 cursor/after_seq/replay_complete/历史重放。
4. **启动恢复装配**：打开/校验 storage 并重建投影 → 从 storage 读取普通恢复记录（Bot/Thread 元数据、按存储顺序的持久历史事件（不合成事件级序号）、消息、待交付 inbox、开放 turn/step、工具/Job ledger、续跑计数与中断挂起标记等；读取错误上报不静默跳过）转为 `ThreadRestoreInput`（恢复/中断/续跑关系由有序持久事件与消息/turn 身份推导，不混用本地与 storage 序号）→ 用持久 Bot/Thread 记录重建 `agos-bot` 聚合与所有权关系并构造 `ThreadDeps`（共享 `SchedulerApi`、中性 `ModelDriver`、共享执行池、由 L2 组合根注入且按固定顺序注册的 hooks/extension runtime；Bot 层经 `agos-bot` 端口接线）→ 对每个 Thread 调用注入 `ExtensionRuntime::restore_thread`（从其只读 ledger 恢复扩展状态，不接触 storage 类型）→ 初始化 `agos-bot` memory 模块（P1 已落地打开/校验记忆文件、`state.json` schema/损坏隔离重建基础；kernel 启动装配、记忆内容不从事件日志重建与按 `state.json` 补偿待处理 turn/tidy 任务在 P2 接线）→ 调用 `Thread::restore` 创建内存状态（不启动模型/工具）并挂接 subscribe → 先由 `agos-bot` 按持久 tombstone/Bot 删除状态生成并执行确定顺序的收敛计划关闭仍存活后代（这些后代不进入 recover）→ 对其余 Thread 调用 `Thread::recover` 发布恢复事件批次（不等待 storage 确认）→ 按持久事件序把可运行意图转为 `SchedulerApi` 命令重建内存队列 → 成功完成后标记 recovery_done（失败可重试：重试复用已恢复的注册表 Thread/现有订阅并幂等补齐 Bot/Thread 调度注册，不重复挂接订阅或漏注册后代）→ 绑定 socket。启动不依赖 storage ack；记忆文件不在 storage 派生视图中。
5. **终止/删除与级联端口接线**：`v0.thread.terminate`/`v0.thread.delete`/`v0.bot.delete` 经 kernel facade 调用 `agos-bot`，由 `agos-bot` 通过 `BotThreadHost` 端口逐 Thread 调用 `Thread` 的 `terminate`/`delete` 并按 [`threads.md`](threads.md) 的确定性顺序（`bot.delete` 先 `bot.deleted` 再森林前序；子树前序；同层 `thread_id` 升序）编排级联；kernel 只承接端口回调/注册表接线、调度清理（移队列/等待边/发取消）、hook 清理与经注入 `ExtensionRuntime::converge_closed_threads` 通知扩展收敛跨边界任务；**无错误返回、幂等、并发安全、总能收敛到终态**，不要求跨 Thread 单事务、不做失败回滚/重载；重启时由 `agos-bot` 所有权计划对已持久 tombstone 拥有者下仍存活后代继续收敛，kernel 只装配执行。
6. **HookHost 与通用端口适配**：实现 `agos-thread` 定义的 `HookHost`（线程命令路由、执行池、定时器、子线程工厂、只读扩展 ledger 端口 `extension_ledger`、**通用只读 Thread 历史查询端口**（按 `thread_id`/`turn_id`/`message_id` 读取调用方 Bot 内 canonical 历史只读快照，供扩展后台任务按 journal 引用回查原 Thread；不修改 Thread、不跨 Bot、不暴露 storage/SQL/真实路径）、clock/ids）；`extension_ledger` 仅委托 L2 组合根注入的通用只读 `HookLedgerSource` 返回 opaque `HookLedgerRow { kind, payload }`，kernel 不解析 Job/工具 ledger 字段，也不向扩展暴露 storage 连接/SQL/协议 wire/SDK 类型；扩展只读幂等查询与 ledger 行序列化由 L2 存储适配器持有，`agos-tools` 不接触 storage。kernel 通过注入的通用 `ExtensionRuntime` 端口完成恢复前扩展状态加载、扩展工作计数回报、关闭线程后的跨边界收敛、关闭时取消在途扩展工作与通用后台任务静默等待查询（`wait_for_extension_idle`/工作计数；不包含具体扩展语义）；`agos-tools` 的 `ToolRuntime`（L2）实现该端口与 hooks，生产默认 registry 为空；`agos-bot` 聚合/生命周期/所有权级联在 L1，memory 扩展 hooks 与后台任务在 `agos-bot` 内落地、由 kernel 固定顺序注入，不在 kernel 出现 memory 术语。不把 storage 连接/SQL/协议 wire/SDK 类型暴露给扩展。
7. **配置与运行目录**：解析并校验 `config.toml`/env/CLI 配置，管理单实例锁、socket 与目录权限、日志；只有 Server 读取 `config.toml`。`[memory]` 配置键/类型/默认值由 [`memory-store.md`](memory-store.md) 的「配置与默认」定义（P1 已落地 `MemoryConfig` 结构与校验；Server 解析转发 P2 接入），Server/kernel 只解析并转发给 `agos-bot` memory 模块，不重复定义默认值。
8. **定时器与通用扩展后台任务**：在指定时间或空闲条件满足时向 Thread 投递消息/扩展定时事件；扩展后台任务（如总结/tidy）通过通用低优先级短生命周期 Thread 接缝走调度器/模型槽位，可查询/等待其静默；定时策略本身可由用户态配置（后续里程碑）。

## 公开注入 API（L2 组合根 → L1）

- `KernelConfig` 提供 builder：`new(storage, Arc<dyn ModelDriver>, clock, id_generator)` 注入 L0 中性内核统一模型驱动（具体 Mock 或 `agos-model-rig` 驱动由 L2 组合根构造，kernel 不构造具体驱动）；`with_context_hook`/`with_tool_hook`/`with_lifecycle_hook` 注入扩展 hooks；`with_extension_runtime` 注入通用 `ExtensionRuntime`；`with_ledger_source` 注入通用只读 `HookLedgerSource`；线程创建/组装可注入 driver（默认内核统一 driver）且扩展后台任务可注入独立 driver（默认复用内核 driver，生产只有内核统一 `ModelDriver` 语义，测试/bench 组装层可覆盖用于隔离后台模型调用；接口不出现 memory 术语）。旧 M2 预检索占位端口在 P1/P2 清理，不再属于接受设计。
- **固定注册顺序**：context hooks 先为 kernel 内部 context hook（通用，不含检索子线程），再按注入顺序追加组合根提供的 context hooks 与 `agos-bot` memory 注入的 context hooks（M3a 实现 `inject_context`）；tool hooks 按注入顺序（含 memory 只读工具 hooks）；lifecycle hooks 按注入顺序（含通用 `on_turn_finished` 转发）；server 注入 tools hooks 时保持 context → tool → lifecycle 语义与既有行为一致。L2 外部 hooks 不得依赖未定义的相对顺序；同阶段按注册顺序执行，固定顺序由 kernel 保证并测试。Thread 与 hook 端口不出现 memory 术语/类型。
- **组合根职责**：`agos-server`（L2）构造 `agos-tools::ToolRuntime`（生产空 registry；fake 仅 `test-support` 且生产不编译；`ServerPorts::with_tool_runtime` 允许测试通过组合根接缝注入 test-support runtime，不向生产默认 registry 添加测试工具）、实现 storage 只读 `ToolIdempotencyGuard`/`HookLedgerSource` 适配器、经 `ModelDriverConfig`/`build_model_driver` 构造 Mock 或 `agos-model-rig` 驱动并调用上述 builder（M2 默认 Mock 脚本；真实 provider 配置与联调属 M4，不新增未定义配置键）；kernel 只依赖 L0 trait 与 `agos-bot`，不 import/use `agos_tools`/`agos_model_rig`/server/client/protocol。

## 内核之外

以下功能属于用户态，必须基于内核接口构建，不得进入内核：

- UI、聊天渠道、webhook 接收器等客户端。
- 具体 MCP server 的实现与部署。
- 业务 Agent、提示词策略、工作流编排。
- 面向用户的接入层与外部协议适配（除非是内核必须掌握的模型/工具协议边界）。

**边界判定**：需要内核状态、跨 Bot 隔离、持久恢复或并发调度的能力才考虑进内核；否则优先做成用户态程序。新增内核职责必须有 ADR。

## 客户端-服务端结构

- 内核是一个长期运行的 **Server** 进程，持有全部持久状态并执行调度。
- 所有外部交互通过 **Client** 连接 Server 完成，包括发送/控制 inbox、订阅流式事件、生命周期/中断/后台操作、查询调度指标、注入定时器/webhook 消息。
- v0 只提供 CLI client，用于验证完整闭环；协议细节见 [`protocol.md`](protocol.md)。
- Server 采用纯 `std` 线程模型（不引入 tokio）：每连接一个读线程与一个写线程/通道，同一连接上的请求按接收顺序处理，多连接可并发；日志写 stderr，Server 前台运行不 daemonize。`agos-model-rig` 是唯一可接触 tokio 的驱动 crate（由 server 组合根构造注入），不进入 kernel/thread/storage/scheduler/bot/tools。

### M2 运行时架构

- **Thread 中心模型**：Thread 是执行与事件中心，拥有状态机、canonical inbox/消息、恢复决策与统一 subscribe 事件源（见 [`threads.md`](threads.md)）。每个 Thread 有独立串行 lane（FIFO 信箱 + 单飞处理，由 kernel 共享线程池排空，不每 Thread 常驻线程）；同一 Thread 同一时刻只跑一个 turn/命令，Thread 之间并行；同一 turn/Step 内多个工具调用在共享工作池并行执行；模型/工具阻塞工作不在 lane 线程上执行；不存在全局 `Mutex<RuntimeState>` 大锁。Thread 直接持有 `Arc<dyn SchedulerApi>` 调用调度，不经 kernel 翻译层。
- **调度宿主与纯策略**：`agos-scheduler` 单线程确定性状态机只做纯内存决策（规则见 [`scheduler.md`](scheduler.md)）；kernel 的 `SchedulerHost` 宿主线程串行提交命令并返回派发/结果，**绝不直接回调 Thread**，派发/完成/定时事件通过非阻塞命令投递到目标 Thread lane；全局唯一时间事件触发线程位于 scheduler 线程外；共享执行池执行已获槽模型调用与工具工作，槽位在工作线程/驱动实际返回后幂等释放。ModelDriver 取消只发取消请求，不提前释放槽位；迟到结果丢弃。
- **事件流与持久化**：Thread 状态转换生成有序事件批次（domain 类型）并立即发布给全部订阅者，**不等待 storage 确认**；storage 是普通异步订阅者，自行以 SQLite 单写者事务尽力持久化，失败/尾部未落盘可丢失（接受，见 [`persistence.md`](persistence.md)）。协议客户端订阅原始 Thread volatile 实时流（无事件级/线程级序号，可能先于落盘，仅同一订阅/连接推送顺序定序，非跨重连/跨重启游标）；不提供 cursor/after_seq/replay_complete/历史重放；断连/慢消费者/队列满断开订阅；客户端按 subscribe 并缓冲实时事件→拉取权威快照→快照基线对账应用缓冲事件→后续增量的流程使用（见 [`protocol.md`](protocol.md)）；不承诺客户端只看到已提交事件。kernel 不做事件逐字段映射。
- **Inbox 与 Step**：输入经 Thread 持久 inbox 入队（`user`/`synthetic`、`delivery=steer|queue`、`wake`），在安全 Step 边界提升交付为可见 canonical 消息；模型响应后按需释放槽位；等待子线程阶段 `WaitingChild`（等待边/优先级继承、不占槽），其余工具阶段 `RunningTools`（不占槽）；同一 Step 同时存在前台子线程等待与其他工具时按 [`scheduler.md`](scheduler.md) 规则 `WaitingChild` 优先；工具结果写回后回到 `Ready` 续接模型请求；后台 Job 独立运行并以 synthetic inbox 通知或活跃等待工具结果反馈。
- **中断/转后台/生命周期**：`v0.thread.interrupt` 与生命周期关闭由 Thread lane 按 [`threads.md`](threads.md) 的关闭事件顺序即时更新状态并发布取消终态（`tool.call.failed(cancelled)`、`job.completed(cancelled)`、`message.appended` 取消结果、`model.failed(cancelled)`/必要 `step.checkpointed`、`execution.interrupted` 或 tombstone），**不等待 storage、无事务失败错误路径**；随后 kernel 通知取消在途模型/工具/Job，槽位在实际返回后幂等释放，迟到结果丢弃。`v0.thread.background` 在 lane 内原子更新状态并发布转换批次后立即返回。生命周期终止/删除无错误返回、幂等、确定性级联并最终收敛（含重启收敛）；工具/Job 尽力取消、不回滚副作用。
- **重试与恢复**：可重试模型失败只在内存记录 `attempt_count`/`last_error`/`next_attempt_at`，按 `[retry]` 配置（默认无限重试，退避 2s/2x/10s 上限/±20% 确定性抖动/Retry-After 15min 上限）进入全局重试等待队列（无大小限制、不计入 `max_queued_turns`），不写事件/不写 `model.requested`/不落库；重启后从最后已持久检查点重置重试状态。启动恢复按 [`persistence.md`](persistence.md)：清理过期未完成工具（统一 `cancelled`）、取消/通知未终态后台 Job（不重跑、子线程不自动恢复）、关闭子线程未完成工作、对顶层未终止且未被用户中断标记挂起的 turn 注入重启续接说明并按 `[recovery].max_restart_resume_attempts`（默认 10）自动续跑，超限写 `resume_exhausted`；恢复事件经订阅异步尽力落盘、不等待 storage ack；等待边/重试队列为空，从已持久可运行集重建。
- **事件枢纽**：server `EventHub` 直接实现 domain `ThreadSubscriber` 并挂接 Thread 原始流（kernel 不做 TurnEventBridge/逐字段映射），订阅者断开回调异步隔离；每 Thread 订阅的 `v0.thread.event` 按原始终端订阅/连接的推送顺序（FIFO 单飞 + NDJSON 保序，不传导为 storage 全局 seq、不携带事件级序号）推送并携带原始 domain 事件，只做 volatile 实时流推送（无 cursor/after_seq/replay_complete/历史重放）；断连/慢消费者/队列满断开该订阅/连接且不阻塞 Thread/其他订阅者，断线事件可能丢失，客户端以权威快照对账，规则见 [`protocol.md`](protocol.md)。清理连接或编码/发送失败关闭连接时，hub 移除该连接全部订阅并逐条调用 `kernel.unsubscribe_thread` 从 Thread SubscriberRegistry 退订，不残留失效订阅；hub state 锁不跨事件编码/发送持有（仅 subscribe 保留单条响应入队的有界临界区以保证响应先于通知）。
- **测试用 fake 工具与 `wait`**：M2 fake 工具/Job/wait/subagent 归属 `agos-tools`（L2 扩展包：`fake_echo`/`lookup`、`fake_gate`、`fake_shell`、`fake_subagent` 与 `wait`，`test-support` feature；不进入 Thread 本体与生产内置工具集，见 [`tools.md`](tools.md) 与 [`repository.md`](repository.md)）。`agos-kernel` 没有 fake feature、normal 依赖不含 `agos-tools`；kernel 集成测试在 `[dev-dependencies]` 启用 `agos-tools/test-support`，在夹具中构造 `ToolRuntime`/`FakeToolController` 并通过公开注入 API 传入；`agos-server` 组合根生产默认空 registry、不编译 fake；真实工具/权限/workspace/MCP/完整模型工具循环在 M4。
- **阶段边界**：M2（含 WP-S7 收口清理/回归验收）已完成并冻结：`agos-kernel` 是 L1 运行时外壳（normal 依赖仅 L0+`agos-bot`），`agos-tools`（L2）经 `agos-server` L2 组合根注入 hooks/runtime/只读适配器，`agos-bot` 承接 Bot 生命周期/所有权/级联排序（kernel 仅端口/注册表接线），`agos-model-rig`（L2 适配器仅依赖 `agos-model`）由 `agos-server` 组合根注入，协议/client/CLI 完整 M2 路由均已接入；storage 只做校验、事件落盘、投影与只读查询/恢复快照。M2 不实现 M3a 记忆闭环；M3a P1 已在 `agos-bot::memory` 落地文件记忆存储/只读查询/可构造只读工具基础（未接 kernel 注入；无长期常驻线程/旧同步），唤醒顺序中上下文注入仍为 hook 占位与关键路径无检索子线程；M3a P2 接入及时写入/hooks/`memory_context` 注入/后台任务/bench real，P3 接入 tidy，P4 prompt 迭代；M2 不实现 M3b 上下文压缩（TODO(M-compaction) 契约见 [`threads.md`](threads.md)、[`persistence.md`](persistence.md)、[`tools.md`](tools.md)）、不实现真实工具执行/MCP（M4 落地）、不提供公开 fork RPC/CLI（仅内部/测试 API 与工具 hook fork 模式）。M1 单飞守卫与单唤醒工作线程串行执行已被上述架构取代。后续工作为 M3a 记忆闭环 P2–P4（含通用后台接缝与 bench real）、M3b 上下文压缩（P5）与 M4 真实工具/MCP/真实 provider 配置联调/录制回放。

## 运行目录与配置

- 数据主目录按优先级选择：`--home` 参数 > `AGOS_HOME` 环境变量 > 平台默认目录（macOS 为 `~/Library/Application Support/agos`；Linux 为 `${XDG_STATE_HOME:-~/.local/state}/agos`）。
- 主目录内容：
  - `config.toml`：仅 Server 读取的配置文件，默认路径 `<home>/config.toml`，`--config` 可覆盖；默认路径不存在时使用默认值继续，显式 `--config` 指定的文件不存在或不可读时 Server 启动失败（非零退出并向 stderr 输出清晰错误）；
  - `data/agos.db`（以及 WAL/SHM 伴随文件）：SQLite 数据库，见 [`persistence.md`](persistence.md)；
  - 记忆文件位于 Bot 专属目录（由 `agos-bot` memory 模块管理，不对协议暴露真实路径；布局见 [`memory-store.md`](memory-store.md)）；
  - `run/agos.sock`：Unix domain socket；
  - `run/server.lock`：Server 单实例锁。
- 目录权限为 `0700`；socket 与数据库文件权限为 `0600`。
- Server 配置为 TOML；顶层配置键与默认值：

| 配置键 | 类型/校验 | 默认值 | 环境变量 | 说明 |
|---|---|---|---|---|
| `socket` | 路径字符串 | `<home>/run/agos.sock` | `AGOS_SOCKET` | socket 路径 |
| `mock_script` | 路径字符串 | 无 | `AGOS_MOCK_SCRIPT` | M2 Mock 脚本路径 |
| `log_level` | `error`/`warn`/`info`/`debug` | `info` | `AGOS_LOG_LEVEL` | 日志级别 |
| `scheduler.max_concurrent_requests` | 整数 `>= 0` | `0` | `AGOS_SCHEDULER_MAX_CONCURRENT_REQUESTS` | 全局模型请求并发上限；`0` = 不限制 |
| `scheduler.max_queued_turns` | 整数 `>= 0` | `1024` | `AGOS_SCHEDULER_MAX_QUEUED_TURNS` | 全局调度就绪排队 turn 上限（仅计 `Ready`/`QueuedForSlot`，不含重试等待队列） |
| `retry.max_retry_attempts` | 整数；`<0` 不限 | `-1` | `AGOS_RETRY_MAX_RETRY_ATTEMPTS` | 首次之后最大重试次数；`0` = 不重试，`N` = 最多 N 次重试，负数无限制 |
| `retry.max_timeout_retries` | 整数；`<0` 不限 | `-1` | `AGOS_RETRY_MAX_TIMEOUT_RETRIES` | 仅超时类错误的重试上限（可配置且默认不限） |
| `retry.initial_delay_ms` | 整数 `>= 0` | `2000` | `AGOS_RETRY_INITIAL_DELAY_MS` | 首次重试基础延迟（毫秒） |
| `retry.backoff_multiplier` | 整数 `>= 1` | `2` | `AGOS_RETRY_BACKOFF_MULTIPLIER` | 指数退避倍率 |
| `retry.max_delay_ms` | 整数 `>= 1` | `10000` | `AGOS_RETRY_MAX_DELAY_MS` | 基础退避上限（毫秒） |
| `retry.jitter_fraction` | 浮点 `0.0..=1.0` | `0.20` | `AGOS_RETRY_JITTER_FRACTION` | 确定性抖动比例（±） |
| `retry.retry_after_max_ms` | 整数 `>= 0` | `900000` | `AGOS_RETRY_RETRY_AFTER_MAX_MS` | `Retry-After` 钳制上限（15min） |
| `recovery.max_restart_resume_attempts` | 整数 `>= 0` | `10` | `AGOS_RECOVERY_MAX_RESTART_RESUME_ATTEMPTS` | 每次重启/每个触发周期内顶层未终止 turn 的自动恢复尝试次数上限（`turn.resumed` 次数）；超限写 `resume_exhausted` |

- `[[scheduler.model_pools]]` 为可选配置数组，每项字段 `name`、`driver`、`model`、`max_concurrent_requests`（必填，`>= 0`，`0` = 不限制）；`name` 唯一非空，`driver`/`model` 为非空字面量或含 `*` 简单通配模式；模型池仅允许通过 `config.toml` 配置，M2 不提供环境变量或 CLI 覆盖。`[scheduler]`/`[retry]`/`[recovery]` 与池项的未知键、越界值、重复名称、非法模式均为启动配置错误。`[memory]` 及子表的配置键、类型/校验与默认值由 [`memory-store.md`](memory-store.md) 的「配置与默认」定义（P1 已落地 `MemoryConfig` 结构与校验；Server 解析成功后转发给 `agos-bot` memory 模块在 P2 接入，未接入前 `[memory]` 未知键行为按未实现处理）。
- 配置优先级：命令行参数 > 环境变量 > `config.toml` > 默认值。M2 Server 支持 `--home`、`--socket`、`--config`、`--mock-script`；调度/重试/恢复配置无专用 CLI 参数，仅通过环境变量与 `config.toml` 覆盖。
- 路径解析：`config.toml` 中相对 `socket` 路径相对 home 目录解析；命令行 `--socket` 与环境变量 `AGOS_SOCKET` 中的相对路径按进程当前工作目录解析。`mock_script` 为相对路径时：来自 `config.toml` 的相对 config 文件所在目录解析，来自 `--mock-script` 或 `AGOS_MOCK_SCRIPT` 的相对进程当前工作目录解析；绝对路径直接使用。
- `mock_script` 指向的脚本缺失/不可读，或文件存在但 JSON 非法、不符合 [`models.md`](models.md) Mock 契约时，Server 启动失败（非零退出并向 stderr 输出清晰错误）。仓库根 `examples/` 提供示例脚本，例如 `examples/mock-echo.json`。M2 不新增 provider/base_url/api_key 等模型配置键；真实驱动通过 L2 组合根程序化 API（`RigModelConfig`/`ModelDriverConfig::Rig`）构造并注入，配置化启用与网络联调属 M4。
- `log_level` 取值限定 `error`/`warn`/`info`/`debug`；日志写 stderr，stdout 保留给 CLI JSON 输出。
- 依赖边界：只有 Server 读取 `config.toml`，Server 可为解析 `config.toml` 引入 `toml` 依赖；CLI 不读 `config.toml`，使用纯 `std` 参数解析，不新增外部 CLI 解析库。
- 测试必须使用临时 home 目录并注入时钟/ID，不得读写仓库目录或用户真实 profile 目录。
- 调度核心无 I/O 阻塞架构守卫与测试（实现硬约束）：`agos-scheduler` manifest 依赖检查只允许 `agos-domain` 与 `std`（禁止 storage/IO/协议/模型/Server/`tokio`/第三方 crate 且不得依赖 `agos-thread`）；纯策略单测无真实 I/O/睡眠/线程、注入时钟/手动 tick；code review checklist 禁止命令处理内任何阻塞调用/锁/通道等待；kernel 集成测试覆盖托管线程串行调度 while 模型工作线程阻塞（不阻塞其他命令/Thread 槽位/取消/定时/中断清理）、全局唯一时间事件触发线程到点投递/取消不触发、scheduler 线程只等待事件队列；Thread 串行 lane（同 Thread 无并发 turn、不同 Thread 并行、Step 内工具并行、不每 Thread 常驻线程）；模型槽位只在驱动实际返回后幂等释放；**旧“所有持久状态响应先提交事务再返回/失败回滚/返回后立即 SIGKILL 状态一致”断言已退役**，改为异步最佳努力持久化可见性/尾部丢失/已持久恢复不重复终态副作用/终止无错幂等与重启收敛测试（见 [`persistence.md`](persistence.md)、[`scheduler.md`](scheduler.md) 测试计划）。

## CLI 表面

- 二进制 `agos` 只做 Client，只依赖 `agos-client`，且 `agos-client` 只依赖 `agos-protocol`（见 [`repository.md`](repository.md) 的 `INV-REPO-3`）；全局选项 `--socket` 或 `--home` 选择连接目标。
- CLI 不读取 `config.toml`；连接 socket 按 `--socket` > `AGOS_SOCKET` > 由 home 推导的 `<home>/run/agos.sock` 解析，home 按 `--home` > `AGOS_HOME` > 平台默认目录；同时给出 `--home` 与 `AGOS_SOCKET` 时仍按该优先级使用 `AGOS_SOCKET`。
- 子命令：
  - `bot create [--name N] [--priority P]`（`P` 为 0–255 整数，默认 128）；`bot get BOT_ID`；`bot delete BOT_ID`；
  - `thread create BOT_ID [--title T]`；`thread get THREAD_ID`；
  - `thread send THREAD_ID --text TEXT [--text TEXT ...] [--delivery steer|queue] [--no-wake] [--dedup-key K]`：默认 `delivery=steer`、`wake=true`，`--no-wake` 置 `wake=false`；
  - `thread terminate THREAD_ID`；`thread delete THREAD_ID`；`thread interrupt THREAD_ID [--resume]`；`thread background THREAD_ID`；
  - `thread inbox THREAD_ID`；`thread inbox cancel THREAD_ID MESSAGE_ID`；`thread inbox steer THREAD_ID MESSAGE_ID`；`thread inbox queue THREAD_ID MESSAGE_ID`；
  - `thread subscribe THREAD_ID [--follow]`：先输出 subscribe 结果 JSON 行（仅 `subscription_id`/`thread_id`，无 cursor/after_seq）；不提供 `--after-seq`、不发送/打印 `replay_complete`、无历史重放；不带 `--follow` 时输出结果后退出并关闭连接；带 `--follow` 逐行输出实时 `v0.thread.event` 通知 JSON（不含事件级/线程级序号，含 turn、tool.call.*、inbox.delivered、thread.terminated/thread.deleted 事件；可能先于落盘并容忍事件缺失；顺序仅由同一订阅/连接推送顺序与事件语义保证、非跨重启游标）直到连接关闭/中断；需要权威快照时使用 `thread get`/`thread inbox`；
  - `scheduler metrics`：支持全局 `--socket`/`--home`，调用 `v0.scheduler.metrics` 并在 stdout 输出纯结果 JSON（`SchedulerMetrics` 对象，字段见 [`scheduler.md`](scheduler.md)）；
- 生命周期子命令 `bot delete`、`thread terminate`、`thread delete` 合法参数下无错误返回，成功时 stdout 输出结果 JSON（含 `affected_thread_ids`）；不存在/重复调用的幂等结果同样输出空列表 JSON。`thread interrupt` 输出 `{interrupted}`；`thread background` 输出 `{backgrounded_job_ids}`；inbox 子命令输出 `{items}` 或 `{}`。
- CLI 不单独暴露 `thread unsubscribe`（订阅为连接级，进程退出即清理）；Server 实现可选 `v0.thread.unsubscribe` RPC 供长连接客户端使用。
- 输出约定：成功时 stdout 每行一个确定性 JSON；诊断/错误写 stderr；退出码 `0` 成功、`1` RPC/应用/传输错误、`2` 用法/参数错误。

## Server 启动与生命周期

- 单实例锁：`run/server.lock` 权限 `0600`，使用标准库排他文件锁（`File::try_lock`）；拿不到锁则启动失败。进程崩溃时锁由 OS 释放，不做 PID 猜测。
- 旧 socket 处理：仅当目标确为 socket 文件时才 unlink 后 bind，拒绝删除普通文件；bind 后立即将 socket 权限设为 `0600`。
- 启动顺序：解析配置 → 创建目录并设置权限（目录 `0700`、数据库与 socket `0600`）→ 获取单实例锁 → 打开/校验存储（旧 schema 如 M1 v3/pre-P5 拒绝启动并提示新建数据目录）→ 重建/校验投影 → 从 storage 读恢复记录并构造 Thread（`Thread::restore`）与 hooks/执行池/调度宿主 → 初始化 `agos-bot` memory 模块（P1 打开/校验记忆文件与 `state.json`、损坏隔离重建基础已落地；kernel 启动装配与不从事件日志重建记忆/补偿待处理后台任务在 P2 接线）→ 挂接 subscribe 与协议适配 → `Thread::recover` 发布恢复事件（不等待 storage 确认）→ 重建可运行工作集/收敛 tombstone 后代 → 绑定 socket → 接受连接。任一步必要启动步骤失败：向 stderr 报错、清理已创建 socket、非零退出；storage 异步持久化失败仅记录诊断不阻止启动；记忆文件损坏按 memory 模块损坏容忍/降级策略处理，不阻止整个 Server 启动。
- 不引入信号处理依赖：进程终止采用默认行为，下次启动按上述规则清理旧 socket；正常退出与测试 drop 时 unlink socket。

## MCP 的位置

- 内核作为 **MCP client**：管理外部 MCP server，向 Thread 暴露工具（M4 实现，见 [`tools.md`](tools.md)）。
- 内核附带薄的 **MCP server 适配器**，让 MCP 客户端可以向 Bot 投递消息；MCP 不是内核主控制协议。
- v0 不限制 MCP 工具权限、不做沙箱；唯一例外是记忆必须在 Bot 间逻辑隔离，见 [`memory-store.md`](memory-store.md)。

## 约束

- **INV-KERNEL-1**：内核不得包含 UI、渠道接入或具体业务逻辑；`agos-kernel` 是 L1 运行时外壳（facade/注册表/宿主/定时器/执行池/subscribe 接线/恢复装配/通用 HookHost/只读 ledger 与 extension runtime 端口/Bot 端口调用与注册表/调度清理接线），不承载 Thread 状态机、工具/Job/记忆语义或调度策略；normal 依赖仅 L0+`agos-bot`，不直接依赖 `agos-tools`/`agos-model-rig`/server/client/cli/protocol；Bot 所有权/级联计划与顺序归 `agos-bot`；具体扩展 hooks/驱动/存储适配器由 L2 组合根通过公开注入 API 提供。
- **INV-KERNEL-2**：所有外部状态变更与事件订阅必须经 client 协议进入 Server，不存在绕过内核直接操作内核状态的合规路径。
- **INV-KERNEL-3**：Bot 间记忆隔离由内核（`agos-bot` memory 模块与内核身份校验）强制实施，任何 Bot 不得通过内核提供的接口（记忆工具、注入、检索、journal、回查历史等）读取或修改另一个 Bot 的记忆/日志。
- **INV-KERNEL-4**：内核通过中性 `ModelDriver` 接口调用模型，不直接依赖任何模型供应商 SDK 类型，见 [`models.md`](models.md)；`agos-model-rig` 由 Server 组合根注入。
- **INV-KERNEL-5**：M1 阶段约束（仅保留作 M1 阶段说明与既有 M1 测试引用，不再约束 M2 及之后运行时）：M1 运行时对模型请求执行单飞守卫，同一时刻至多一个模型请求处于进行中；该守卫是 `scheduler.md` 槽位模型在 M1 的保守子集，M2 起由 `INV-SCHED-1` 的完整全局+模型池槽位模型统一约束。
- **INV-KERNEL-6**：内核必须提供通用扩展后台接缝——turn-finished 转发、只读 Thread 历史查询端口、扩展后台任务定时/低优先级短生命周期 Thread 调度/静默等待查询、线程创建/组装可注入 `ModelDriver`（默认内核统一 driver）——且公开接缝/Thread 类型不得出现 memory 术语/类型/路径；扩展后台任务走调度器/模型槽位，不绕过统一 `ModelDriver` 语义、不创建进程外特殊写者/常驻后台 Thread。

## 待定问题

暂无。
