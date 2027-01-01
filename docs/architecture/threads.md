# Thread、消息与上下文

状态：accepted（2026-12-29）

## 范围

负责：Bot / Thread / Subthread 对象模型、所有权与级联、Thread 类职责与执行模型（per-thread 串行 lane、Thread 间并行、Step 内工具并行、统一 subscribe、hook 机制、waitable 抽象与当前注册表匹配、Thread 类方法语义）、生命周期/中断/后台操作语义、inbox 与 synthetic 输入、唤醒顺序、内部 thread 金标准格式与内容块、错误上下文投影、上下文装配与压缩、fork 前缀语义。

不负责：扩展上下文/记忆后台任务的具体业务语义（见 [`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)）、调度算法与有效优先级计算（见 [`scheduler.md`](scheduler.md)）、模型协议转换（见 [`models.md`](models.md)）、事件 payload/信封 schema 与存储投影（见 [`persistence.md`](persistence.md)）、协议 wire schema（见 [`protocol.md`](protocol.md)）、具体工具/Job/等待/子线程运行时实现（见 [`tools.md`](tools.md)）。Thread 与 hook 端口从不包含 memory 术语/类型/存储路径。

本文术语定义见 [`glossary.md`](../glossary.md)。

## Thread 类职责与执行模型

- **Thread 拥有**：身份/父子关系/`base_priority` 元数据、生命周期状态、canonical inbox/消息/内容块、turn/step 检查点、通用工具调用状态（`call_id`/`tool_name`/输入/幂等键/通用终态，不持久化 waitability）、模型请求生命周期与流事件/响应/失败收敛、取消令牌/租约、per-thread 串行 lane、统一 subscribe 事件源、恢复/重启决策、hook 调用点与扩展事件携带。
- **Thread 不拥有**：SQL/SQLite/事务/投影/持久化确认、provider 协议/投影/rig、具体工具定义/实现/Job/等待/子线程运行时/MCP、Bot 级扩展状态/对象与业务逻辑、调度策略/队列/槽位/等待边、线程池/定时器宿主、协议 wire DTO。
- **依赖**：`agos-thread` 属 L0 纯能力库，`agos-thread -> agos-scheduler` 单向直接依赖，Thread 持有 `Arc<dyn SchedulerApi>` 调用调度命令/查询；不依赖 `agos-storage`/`agos-bot`/`agos-tools`/`agos-kernel`/`agos-server`/`agos-protocol`/`agos-model-rig`/`rig-core`/`tokio` 或任何 L1/L2 crate（边界见 [`repository.md`](repository.md) 与 ADR-0026）。模型只经 L0 `agos-model` 中性 `ModelDriver`。
- **并发模型**：同一 Thread 同一时刻只运行一个 turn/命令，内部严格串行（`ThreadLane`：FIFO 命令信箱 + 单飞处理，由 kernel 注入的共享线程池排空，**不每 Thread 常驻 OS 线程**）；不同 Thread 的 lane 在共享池中并行执行；同一 turn/Step 内多个工具调用在共享工作池并行执行（并发量由 scheduler 模型槽位/工具执行器配置控制）；不存在全局 `Mutex<RuntimeState>` 大锁。模型/工具阻塞工作不在 lane 线程执行，worker 通过线程命令回到 lane 提交结果；迟到的租约/已取消结果按当前状态丢弃（`INV-THREAD-10`）；涉及多个 Thread 的操作由 `agos-bot` 按确定顺序经注入端口逐个调用各 Thread lane 执行（kernel 只做 facade/端口接线与清理），不引入跨 Thread 原子多事件窗口。
- **主要方法与语义**（实现命名可调整，语义以本节为准）：
  - 构造/恢复：`Thread::restore(ThreadRestoreInput, ThreadDeps)` 从 kernel 注入的普通记录重建内存状态（不启动模型/工具；恢复的持久历史事件非空时视为 `thread.created` 已发布，重建后不重复发布 `thread.created`；恢复不合成事件级序号，不支持恢复时续接本地序号）；`Thread::recover(RecoveryInput)` 计算并发布恢复事件批次，返回可运行工作意图。`ThreadDeps` 含注入 `Clock`、`IdGenerator`、`Arc<dyn SchedulerApi>`、`Arc<dyn ModelDriver>`（默认内核统一 driver）、共享执行器与固定顺序 hook 注册表；线程创建/组装允许注入 driver（默认内核 driver），供扩展后台短生命周期 Thread 在生产复用统一 driver 或在测试/bench 组装层注入独立 driver（见 [`kernel.md`](kernel.md)）。
  - 查询/输入/控制：`id`/`snapshot`/`history`/`inbox`；`send`/`enqueue_synthetic`/`inbox` 控制；`interrupt(resume)`/`background`；`fork`/`spawn_child` 经 `HookHost`/Bot 工厂创建并注册子线程；`terminate`/`delete` **由 `agos-bot` 经注入端口调用**（kernel 薄接线，见下文无错语义）。
  - 执行事件：`on_wake`、`on_model_dispatched`/`on_model_stream`/`on_model_response`/`on_model_failure`/`on_model_worker_exit`、`on_retry_due`、`on_tool_result`/`on_tool_extension_event`、`on_extension_timer`（携带通用 `ThreadTimerKey` 路由到扩展 hook，不包含具体 wait/Job 语义）、`on_extension_event`、`on_child_turn_finished`、`add_dependency_wait`/`remove_dependency_wait`。所有方法在 lane 中串行执行；对外操作返回内存状态结果，**不等待 storage 确认**。
  - 订阅/关闭：`subscribe(options, Arc<dyn ThreadSubscriber>) -> SubscriptionHandle`（handle 仅携带 `subscription_id`，不携带 cursor/高水位快照；连接 volatile 实时流，契约见 [`protocol.md`](protocol.md) 的 `INV-PROTO-4`）、`shutdown()`。
- **统一 subscribe 与事件归属**：Thread 是唯一事件源；所有线程与 storage/client/bot/指标/测试共享的事件 payload、信封、事件 kind 与订阅契约类型全部定义在 `agos-domain`；storage 落库时仅额外分配内部全局 `seq` 列/索引，不属于 domain 信封字段。kernel 只调用 `subscribe` 把 Thread 与 storage 及其他订阅者连接起来，**不做逐字段映射**。每次 Thread 状态转换在 lane 内生成有序 `ThreadEventBatch`（按发布顺序排列，不分配事件级/线程级序号；持久事件与 ephemeral 事件同一订阅流，以 durability 区分；storage 过滤 ephemeral）。每个订阅有独立有界队列与单飞投递，慢/失败/满/panic 订阅者只影响自己（隔离/断开该订阅或连接），不回滚 Thread 状态、不阻塞 Thread 或其他订阅者。实时顺序只由同一订阅/连接内推送顺序（FIFO 单飞 + NDJSON 保序）与事件自身语义（`turn_id`/`reply_message_id`/`block_index`、`message_id`、`call_id` 等）保证，不是跨重连/跨重启游标；不参与 storage 持久化、幂等键或恢复续接；持久事件发布后立即继续，storage 异步持久化；意外重启丢失尚未落盘的尾部事件/消息是可接受的（见 [`persistence.md`](persistence.md)）；volatile 断连丢事件与权威快照对账见 [`protocol.md`](protocol.md) 的 `INV-PROTO-4`。
- **hook 机制**：Thread 只提供固定、通用的 hook 注册表与调用点，不写具体工具或扩展业务实现；所有未来扩展（工具/Job、上下文/状态扩展、记忆后台任务、权限、压缩、通知等）必须通过 hook 注入：L2 组合根（`agos-server`）构造 `agos-tools` 等具体 hooks，经 kernel 公开 builder 注入并按固定注册顺序注册（kernel 内部 context hook 先，再注入 context hooks，随后 tool hooks、lifecycle hooks）；`agos-bot`（L1）memory 后台逻辑的 hooks 由 kernel 注入并处于确定位置，不进入 Thread 本体，Thread 不认识 memory 术语。
  - `ContextHook`：上下文注入（`inject_context`，在唤醒主模型调用前返回尾部上下文贡献，例如 memory 的 `memory_context`）、fork/compact 尾部注入（`on_fork`/`on_compact`）。
  - `ToolHook`：提供工具定义（含 waitability）、模型响应后启动工具调用、`plan_background` 转换计划；执行结果经 `HookHost` 命令回到 lane。
  - `LifecycleHook`：通用 `on_turn_finished` 回调（在 turn 终态边界——成功响应/终态失败/工具续接 turn 结束——以只读上下文通知扩展，不含 memory 术语、不阻塞 lane、不修改 Thread 状态/历史、失败隔离；扩展可经 `HookHost::spawn_blocking` 或创建低优先级短生命周期子线程异步处理）、interrupt/terminate/delete/重启清理计划与清理（幂等、尽力，不阻塞/不回滚持久化）。
  - `HookHost` 能力端口由 kernel（L1）实现：`spawn_blocking`、提交目标 Thread 命令、创建/fork 子线程（经 Bot 校验所有权；可指定低优先级，普通后台任务可创建低优先级短生命周期 Thread）、通用 `ThreadTimerKey` 定时器（Tool/Custom key 携带目标 Thread 路由与取消 token，取消后不再触发；到点 token 在 lane/hook 执行完成后按 token 匹配释放，重新调度同 key 或已取消的 token 不受影响）、只读扩展 ledger 查询端口（`HookHost::extension_ledger` 返回 opaque `HookLedgerRow { kind, payload }`，由 kernel 委托 L2 组合根注入的通用 `HookLedgerSource` 只读适配器，tools 不接触 storage）、只读 Thread 历史查询端口（按 `thread_id`/`turn_id`/`message_id` 读取调用方 Bot 内 canonical 历史只读快照，供扩展后台任务按引用回查原 Thread；不修改 Thread、不跨 Bot、不暴露 storage/SQL/路径）、clock/ids；不暴露 storage 连接/SQL/协议/provider SDK。扩展运行时端口 `ExtensionRuntime`（也由 kernel 注入）用于恢复前扩展状态加载/工作计数/关闭线程后跨边界收敛/shutdown，以及通用“等待扩展后台任务静默”查询/等待接缝（供测试/bench runner 在 turn/restart/compact/eval 前等待，不暴露具体扩展语义），不包含具体工具/Job/memory 语义。hook 不得直接改 Thread 状态、不得阻塞 lane 做长 I/O、不得直接调用其他 Thread 状态；同阶段按固定注册顺序执行，hook panic/失败被隔离并记录诊断（context hook 失败降级，工具失败作为模型可见工具错误，turn-finished/lifecycle 失败隔离，lifecycle 清理幂等）；fork/compact hook 对给定快照必须确定性。
- **waitability 抽象（不持久化）**：`agos-thread` 只定义 `ToolWaitability { Waitable, NonWaitable }`、`ToolSpec`（name/description/parameters/waitability）与通用 `ToolCallRecord`/`tool.call.*` 生命周期，不解释具体工具名或 Job 语义。工具能否等待只看**当前注册了哪些工具并按工具名匹配**；`tool.call.started` 与 `tool_calls` 投影**不保存 waitability 字段**。恢复/fork/compact 时保留已确认规则：
  - 未终态工具调用一律按过期清理为 `tool.call.failed(cancelled)` + 错误工具结果消息，不重新执行，与当前注册表无关；
  - 已终态历史原样保留、不改写；匹配到当前注册工具时使用当前 `waitability`；按名匹配不到（缺失/改名）时按 [`tools.md`](tools.md) 的「工具失效注记」在模型投影尾部注入确定性 `<agos_tool_unavailable>` 系统注记，不改写历史/不补事件或终态/不重跑/不迁移或取消 Job，缺失工具不进入后续活跃任务快照但历史与 Job 事实保留；同名分类变化（Waitable↔NonWaitable）不触发注记，后续快照/注入使用当前分类且不迁移/取消已有 Job。新模型请求只暴露当前注册表的工具定义。

## 对象模型与生命周期

- **Bot**：身份、扩展状态边界与 Thread 树拥有者，拥有 `priority`（0–255，0 最高，默认 128）与状态 `active`/`deleted`；生命周期只有创建与删除，无 suspend/archive。Bot 创建根 Thread 时继承 Bot 优先级；M2 不提供修改 Bot 优先级 API。Bot 创建只产成 Bot 本身，不创建任何特殊 Thread。Bot 聚合、生命周期（`bot.created`/`bot.deleted` 事件生成与观察端口）、Thread 所有权树/父子查询及级联/恢复收敛编排归 L1 `agos-bot`（M2 最小包已落地）；`agos-bot` 只经注入的线程操作/注册端口调用 Thread 方法，不复制 Thread 状态机，也不直接接触 kernel 注册表/storage/scheduler；仅 `agos-kernel` 依赖 `agos-bot`。记忆后台任务为 M3a 在 `agos-bot` memory 模块内通过通用接缝按需创建的普通低优先级短生命周期 Thread，不是 Bot 常驻线程（见 [`memory-store.md`](memory-store.md)）。
- **Thread**：Bot 内长期存在的执行单元，拥有私有工作上下文、持久 inbox 与 `base_priority`。生命周期状态 **`active`/`terminated`/`deleted`** 单调（`active → terminated → deleted` 或 `active → deleted`），禁止降级/从 deleted 恢复（见 [ADR-0019](../decisions/ADR-0019-infallible-idempotent-termination-and-convergence.md)）。等待/可运行/运行模型/运行工具/等待子线程/重试等待是调度派生阶段（见 [`scheduler.md`](scheduler.md)），不是生命周期状态；`interrupt` 不改变状态。v0 无 suspend/archive。
- **Thread 创建与优先级**：根 Thread 继承 Bot 优先级；内部创建 Subthread 可指定不超过父 base 的优先级（数值 >= 父 base，越小越高，范围 0–255），不传继承父 `base_priority`，非法值返回 invalid input。根 Thread `parent_thread_id=null` 归 Bot 所有；Subthread 指向父 Thread 并归父所有（同 Bot）。`thread.created` payload 含 `parent_thread_id` 与 `priority`；M2 不公开子线程创建 RPC/CLI，内部/测试 API 或 `agos-tools` 的工具 hook 使用。
- **Thread 角色与后台短生命周期 Thread**：没有特殊的长期常驻线程角色；Bot 创建时不原子创建任何常驻 Thread。记忆 summary/tidy 等扩展后台任务由对应扩展按需创建普通低优先级短生命周期 Thread（可作为根/子线程，走调度器/模型槽位，结果/失败/超时后由模块清理或按普通生命周期终止），其业务语义见 [`memory-store.md`](memory-store.md) 与 [`kernel.md`](kernel.md)。
- **所有权与级联**：根 Thread 归 Bot 所有；子线程归父 Thread 所有；扩展后台任务创建的 Thread 遵守同一所有权规则。拥有者终止/删除必须递归处理全部后代（根、任何 Bot/Thread 拥有的后台 Thread、子线程），不得留孤儿。
- **生命周期操作（无错误、幂等、总能收敛）**：`thread.terminate`、`thread.delete`、`bot.delete` 的终止/删除语义由 `agos-bot` 经注入端口调用各 Thread 的方法编排（kernel 只做薄 facade/注册表/调度清理/订阅接线）；操作**无错误返回**（合法参数下不返回 not_found/conflict/内部错误；目标不存在或已终态按幂等 no-op 返回空受影响列表），幂等（重复调用不追加事件）、并发安全（受影响 Thread 各自 lane 串行执行、`agos-bot` 按确定顺序编排）、总能收敛到终态：
  - `thread.terminate`：目标及所有仍 `active` 后代转 `terminated`，已 `terminated`/`deleted` 跳过；`thread.delete`：目标及所有未 `deleted` 后代（含 `terminated`）转 `deleted`（允许升级）；`bot.delete`：Bot 转 `deleted` 并对该 Bot 全部未 `deleted` Thread 执行 delete。
  - 每个 Thread 关闭事件按确定性顺序发送：先按 `tool.call.started` 顺序关闭未终态工具调用（`tool.call.failed(cancelled)`、关联未终态 Job `job.completed(cancelled)`、对应 `is_error=true` 取消工具结果消息 `message.appended`），再关闭剩余已后台未终态 Job（`job.completed(cancelled)`，不投递 synthetic 通知），若存在未响应 `model.requested` 写 `model.failed(cancelled)`，最后 `thread.terminated`/`thread.deleted`；tombstone 之后不得追加该 Thread 的任何消息/事件；待交付 inbox 保留只读、不消费、不再调度。
  - **级联与持久化**：不要求跨 Thread 单 SQLite 事务；每个 Thread 在自己的 lane 内原子更新内存状态并发布关闭事件批次，storage 异步持久化（尾部丢失可接受）。`agos-bot` 经端口编排关闭顺序并由 kernel 端口回调负责注册表接线、scheduler 清理（移除 ready/retry/running、清理等待边并递归重算外部优先级、发取消）、hook 尽力清理与资源回收；不等待在途 Step/工具退出，模型槽位在工作线程/驱动实际返回后幂等释放，迟到结果丢弃（v0 无副作用补偿）。
  - **确定性顺序与重启收敛**：`bot.delete` 先 `bot.deleted`，再按森林前序（根按 `thread_id` 升序，父先于子，同层 `thread_id` 升序）逐 Thread 关闭；`thread.terminate/delete` 按子树前序（同层 `thread_id` 升序）逐 Thread 关闭；`affected_thread_ids` 为本次内存中实际转为新终态的 Thread 列表，顺序与 tombstone 顺序一致。重启恢复以 storage 实际已持久内容为准：若持久记录显示拥有者已 tombstone 而后代仍为 active/未达同级终态，`agos-bot` 从持久 Bot/Thread 记录重建所有权后生成并按确定顺序执行收敛计划，经端口对后代调用对应 terminate/delete（幂等；kernel 仅装配执行）；若本次操作的尾部事件全部丢失，则接受状态回到操作前。
  - tombstone 可见性：tombstone 实体仍可 get 并返回实体与 `status` 及只读已提交历史；仅不存在时 not_found；向 tombstone Thread 发送或在已删除 Bot 下创建/发送返回 `-32002 conflict`（不写事件）；Thread 实时订阅流可收到最终 tombstone 事件（历史只读经 `thread.get` 查询）。
- **中断（interrupt）**：`v0.thread.interrupt {thread_id, resume?: bool}` 停止目标及活跃后代（递归）当前执行意图，取消在途模型/工具/Job，保留全部待交付/已交付 inbox 与历史，保持 `active`，不写 tombstone、不删输入、不自动续跑（`resume=true` 仅在存在可提升 `steer`/控制输入时新唤醒，`queue` 保持等待）。在受影响 Thread 的 lane 内按与终止相同的单 Thread 关闭事件顺序发送取消终态与 `execution.interrupted(reason="user")`（不写 tombstone）；**状态转换与事件发布后立即返回**，不等待 storage 确认；随后异步通知模型/工具取消，槽位在实际返回后释放，迟到结果丢弃。空闲/无活跃意图/重复中断/tombstone 返回 `{interrupted:false}` 且无事件。
- **转后台（background）**：`v0.thread.background {thread_id}` 把当前阻塞该 Thread 的前台可后台工具转为后台 Job，不取消工作：在 lane 内原子更新状态并发布 `job.backgrounded`（分配通知 ID）、原工具 `tool.call.completed(status="ok", result.status="running")` 与结果消息、系统 synthetic 提醒 `inbox.enqueued` 批次后立即返回 `backgrounded_job_ids`，不等待 storage；无阻塞前台 Job 返回空列表且无事件。等待边引用移除/优先级还原由 scheduler 串行命令处理（仅移除该调用引用，最后引用结束才删边/还原），注册合成完成通知；不写 interrupt/取消终态事件。
- **Subthread 生命周期**：Thread 可创建 Subthread（fork 继承上下文快照或全新上下文）；父可发送、等待、终止子线程。子线程结果作为合成 inbox 通知父（若对应等待调用已取得结果，通知的抑制/取消由扩展按自身契约处理，见 [`tools.md`](tools.md)）。子线程归父所有，父终止/删除递归覆盖（`INV-THREAD-6`）；interrupt 递归活跃后代。父处于 `WaitingChild` 时调度器维护直接父子等待边（规则见 [`scheduler.md`](scheduler.md)）。子线程重启**不恢复执行**，未完成工作统一清理为 `cancelled`，保持 `active` 等待显式操作。v0 无独立活跃子线程配额。
- 领域 ID 为带前缀 UUIDv7 不透明字符串：`bot_`、`thr_`、`msg_`、`turn_`、`sub_`、`call_`；订阅标识 `subscription_`。ID 生成与时间获取可注入；Job 身份复用起源 `call_id`；notification ID/合成消息 ID 由注入生成器生成并作为去重键。

## Inbox、消息与 delivery

所有能让 Thread 工作的事情统一为 **InboxItem** 投递到持久 inbox：`type` 为 `user | synthetic`（M2 支持集合；未来控制项加性扩展，未知类型报非法输入）；`delivery` 为 `steer | queue`（默认 `steer`）；`wake` 仅控制是否唤醒执行，不影响持久性。定时器、webhook、子线程结果、后台 Job 完成/取消通知等转为 synthetic 或相应 inbox item。

InboxItem 含：唯一 ID（`msg_...`）、目标 Thread、`type`、`delivery`、`wake`、来源 `source`、`content` 内容块、去重键、创建时间。进入 canonical history 的 Message 保留 `item_type`（由 `inbox.delivered` 的 `item_type` 派生，非 inbox 消息为 `null`）、`source`、`content`、`metadata?`。

- **入队与幂等**：同 `id + thread_id + type` 已存在待交付或已交付消息则返回既有项、不追加事件；同 id 但 thread/type/必需字段不匹配返回 conflict。`v0.thread.send` 保留 `(thread_id, dedup_key)` 去重（默认消息 ID）：重复返回原 Message 且 `deduplicated=true`、不追加事件（`INV-PROTO-5`）；synthetic 通知使用 `notification_id` 保证重放不重复。
- **持久性与 wake**：`send` 默认 `delivery=steer`、`wake=true`；`wake=false` 只入队不唤醒；事件 `inbox.enqueued`/`inbox.delivered`/`inbox.cancelled`/`inbox.delivery.changed`；**无 `promoted_seq`**：交付时在 Thread 状态中原子删除待交付项并插入可见 canonical Message，发出 `inbox.delivered`；storage 投影按事件异步重建。
- **Steer/queue 提升**：安全 Step 边界（模型 Step 前后、工具阶段结束等）提升交付。`steer` 项在边界前已入队者按入队序合并一批交付；`queue` 在内部续接全部结束后按 FIFO 每次只提升一条，且每次先交付到达的 steers。提升不改变同一 Thread 一次一个调度 turn 的约束。
- **中断/工具失败与输入**：interrupt 保留全部输入；工具失败只作为工具结果反馈，不丢输入、不杀 Thread；M4 权限模型再定拒绝路径。
- `inbox.cancelled` 只取消待交付项（不写历史）；`inbox.delivery.changed` 只改待交付项 delivery（`steer` 变更触发 wake）；对已交付/不存在项返回 conflict（`inbox_conflict`）。
- **Synthetic 输入**：后台 Job 完成/失败/取消、子线程后台结果、重启续接与转后台提醒均为持久 synthetic inbox 项（默认 steer/wake=true；重启取消通知 `wake=false`；用户 interrupt 与生命周期强制终止关闭的 Job 不投递 synthetic 通知）；`item_type` 恒为 `synthetic`，用户输入为 `user`。具体扩展通知的确定性标记与 metadata 由产生该输入的扩展归属文档定义（如 [`tools.md`](tools.md)）；重启续接说明文本为 `The server restarted while you were working. Continue from where you left off without repeating completed work.`（metadata `{notice:"restart"}`）；转后台提醒为确定性系统文本。synthetic 的 `source` 取 `tool {name}`、`subthread {thread_id}` 或 `system`，`provenance` 对应/system，保留确定性标记与 metadata；模型投影按用户角色呈现但不得伪装用户原文（`INV-THREAD-2`、`INV-THREAD-7`、`INV-THREAD-8`）。

## 唤醒顺序

每次唤醒在主模型调用前按以下顺序执行（通过固定顺序 hooks 实现；M2 扩展上下文相关步骤为无操作占位，M3a memory 在 `inject_context` 实现）：

1. **交付输入**：按 `delivery`/安全边界规则提升待交付 inbox 项为可见 canonical 消息（多条用户消息保持独立有序，禁止合并正文）。
2. **注入扩展上下文**（`ContextHook::inject_context`）：在触发消息批次之后、模型投影尾部追加 hook 返回的整合上下文块（不写入 canonical 历史前缀；memory 的 `memory_context` 语义见 [`memory-retrieval.md`](memory-retrieval.md)）。贡献作为尾部内容进入本轮模型投影，不写入 canonical 历史前缀，重试沿用同一贡献，保证前缀稳定。
3. **主模型调用**：Thread 装配 canonical `ModelInput` 后调用 `ModelDriver`；模型返回工具调用时更新 Thread 状态并发布工具阶段事件批次（进入工具阶段），按 Step 语义执行，结果写回 canonical history 后以同一触发消息开启续接 turn（事件节点见 [`persistence.md`](persistence.md)）。

顺序约束：扩展上下文块必须在交付输入之后、主模型调用之前追加在请求尾部，不注入系统提示词顶部；具体块格式/预算/业务规则由对应归属文档定义。没有关键路径检索子线程/子模型步骤（v1 仅注入规则入口 + 索引 + 使用说明并由主 Thread 按需调用只读工具）。

## M2 领域与上下文基线

- 最小领域对象：Bot、Thread、Message、InboxItem、ContentBlock、ToolCall 记录、后台 Job。M2 `ContentBlock` 冻结：
  - `Text { text, provenance }`；`ToolCall { call_id, name, input, provenance }`；`ToolResult { call_id, content, is_error, provenance }`；扩展上下文块/错误注记/系统注记按各自归属文档扩展。
  - 每个内容块必须携带 `provenance`，每条 Message 必须携带 `source`（`INV-THREAD-7`）。
- 协议边界：`v0.thread.send` client `content` 只允许不带 `provenance` 的文本块；M2 不开放 client 发送工具块或 synthetic 输入；服务端权威 Message 可按加性规则包含工具块，客户端必须容忍未知块类型；消息可带可选 `metadata`。
- 工具结果写回 canonical history：每个工具调用终态写一条独立 canonical Message，`source=tool {name}`，内容为一个 `ContentBlock::ToolResult { call_id, content, is_error }`（`provenance=tool {name}`），`wake=false`、`dedup_key=call_id`，经 `message.appended` 追加；`tool.call.completed(status="error")` 与 `tool.call.failed` 均投影为 `is_error=true` 工具结果；工具级失败不导致 Thread 崩溃。
- M2 一次唤醒周期由一个或多个顺序 turn 组成（每个 turn 一次模型请求/响应，可有工具阶段）；`turn_id` 唯一标识模型请求 turn，`trigger_message_id` 为触发消息（工具续接沿用且不重复交付 inbox）。
- M2 支持 Bot/Thread create/get/send/subscribe、生命周期 terminate/delete/bot.delete 级联、interrupt/background、inbox 查询控制、调度指标查询与测试用工具（具体工具见 [`tools.md`](tools.md)）；不实现 M3a 记忆闭环（见 [`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)）、M3b 上下文压缩与真实工具/权限/workspace/完整真实工具循环（M4）。M3a P1 已在 `agos-bot::memory` 落地文件记忆存储/只读工具基础（未接入 Thread hooks/注入/kernel）；P2 才接入通用 turn-finished/注入 hooks。M2 Bot 创建不创建任何 Thread；M3a 记忆后台短生命周期 Thread 由 memory 模块按需创建（不在 Bot 创建时创建，P2 落地）。

## Fork 语义（M2 内部能力）

- **完整历史拷贝**：fork 完整拷贝源 Thread 已确定历史事件（含工具调用/结果、完成消息、已交付输入、扩展上下文注入消息、已完成压缩摘要）；**不拷贝未消费待交付 inbox/未交付通知**，fork 待交付 inbox 为空。源线程执行不受影响。fork 是源线程的 Subthread（同 Bot，优先级继承或可选不超过 source base），创建后 `active` 但无默认活跃执行、不自动运行；不复制源线程子线程，历史引用仅为记录不可继续操作（工具按 parent 校验拒绝）。
- **前缀保持**：复制历史顺序/内容/role/`source`/`provenance` 与源线程一致；同 Bot/模型/工具定义/系统提示/扩展上下文渲染规则下，fork 模型投影的已复制前缀 token 序列与源线程 fork 时点一致；禁止重写/折叠/重排/改写历史或在已复制前缀插入元数据/提示/取消标记/ID；复制 ID 可确定性派生但不得影响模型渲染前缀（`ModelInput` 归一化/缓存键不含 ID）；**fork 新增内容只允许追加在复制前缀之后**（取消结果、fork 提示）；`thread.forked` 不渲染为模型消息；共享前缀缓存范围到复制历史尾部。
- **确定顺序**：fork 在创建 Thread 时生成一个有序事件序列：`thread.created`（`parent_thread_id=source_thread_id`）→ 复制源线程截至 fork 边界的已确定历史事件（排除待交付 inbox/未交付通知、源线程子线程事件与包装事件；已交付 inbox 复制 `inbox.enqueued`+`inbox.delivered` 对，inbox/message ID 按同一确定性映射改写，`item_type` 原样保留；复制事件只带 `copied_from: {source_thread_id}` 只读来源标记（不携带源事件序号；storage 只做 fork 结构/顺序与既有业务 ID 约束校验）；模型可见内容逐字节一致；复制事件只读，不进入 fork 活跃 ledger/幂等索引）→ 对复制历史中未终态工具仅在复制前缀尾部追加 `tool.call.failed(cancelled)` 及 `is_error=true` 取消结果消息（按来源 `tool.call.started` 顺序/`call_id` 升序），未响应 `model.requested` 追加 `model.failed(cancelled)`，未 `step.checkpointed` 的已响应工具阶段写 `step.checkpointed`；这些收尾事件属于 fork 线程、不写源线程、不进入活跃 ledger → `thread.forked`（`source_thread_id`/`referenced_background_jobs` 状态快照，**不含 output**/`copied.event_count` 真实复制边界摘要；无 boundary/源序号字段，空源 `copied.event_count=0`）→ fork 提示合成消息（`source=system`/`provenance=system`/`wake=false`/`delivery=steer`，在 `thread.forked` 后同一事件序列内以 `inbox.enqueued`+`inbox.delivered` 直接交付，稳定标记 `<agos_forked source_thread_id="...">` 与确定性 JSON 快照，说明任务归源线程、不复制/不运行/不通知；提示文本与 metadata 不含源序号字段；快照截至 fork 时点）。
- **后台任务与 Bot 级扩展状态**：源 Job 不复制为 fork 活跃任务（fork 活跃 `background_jobs` ledger 从空开始，之后新 Job 归 fork）；源 Job 完成/失败/取消通知只按 `source_thread_id + notification_id` 投递源线程，不投递 fork。Bot 级扩展状态（如有，见对应归属文档）不受/不复制/不修改。
- **fork 注入规则（按当前注册表 waitability）**：fork 时按当前工具注册表按名匹配处理复制历史中引用的后台任务与工具（见「waitability 抽象」）：`Waitable` 且仍活跃/被引用的源任务以状态快照（无 output）进入 `<agos_forked>` 提示；`NonWaitable` 源任务不进入活跃任务快照（仅作为普通历史保留；`referenced_background_jobs` 记录的是实际引用任务事实，不由 waitability 推断）；当前注册表匹配不到（缺失/改名）的已持久工具引用触发 [`tools.md`](tools.md) 的确定性 `<agos_tool_unavailable>` 投影尾部注记（仅出现在 fork 模型投影复制前缀之后，不写源 Thread，不新增持久事件/消息），缺失工具不进入 `<agos_forked>` 活跃任务快照但其历史与 Job 事实保留；同名分类变化不触发注记，按当前注册表分类决定活跃任务快照且不迁移/取消已有 Job；未终态工具的取消结果仍在尾部追加。`thread.forked` 与提示不进入模型消息前缀。
- **测试计划**：完整拷贝与待交付 inbox 不复制；`inbox.delivered` `item_type` 独立重建；运行中工具尾补取消结果、未完成 turn/step 收尾不悬空不重跑且收尾写 fork 不写源；fork 活跃 ledger 为空、源通知不投 fork、fork 新 Job 归 fork；fork 提示快照列出引用源任务且无 output、未引用不列；复制 ID 确定性/投影重建幂等/前缀保持（源与 fork 模型投影公共前缀一致、后续新消息与待交付 inbox 不影响已复制前缀、`ModelInput` 归一化不因 ID 变化）；fork 中源子线程引用不可继续；fork 复制事件只带 `copied_from.source_thread_id` 且 `thread.forked` 无 boundary/源序号、`copied.event_count` 与实际复制数一致；fork 提示文本/metadata 无源序号字段；Bot 级扩展状态不受影响；waitability 按当前注册表匹配命中规则与未终态取消/历史不改写；缺失/改名工具失效注记（扫描复制历史、仅追加复制前缀之后、不写源 Thread）、同名分类变化不注记/不迁移 Job、历史与 Job 事实保留按 [`tools.md`](tools.md) 测试要求补测；TODO(M-compaction) 契约检查。

## 上下文装配、压缩与错误投影

- 一次模型请求的上下文由 Thread 从 canonical thread store 装配：常驻系统说明与约束、当前目标、滚动摘要、最近消息、已交付 inbox 消息、按需扩展上下文块（M2 仅基线子集）。Thread 长期存在；上下文超过配置阈值时必须压缩。
- **压缩是有损视图操作，不是删除**：原始记录完整保留在 thread store/事件日志中；压缩结果（摘要及版本信息）作为新记录保存，可重建/重压缩。显式压缩是唯一允许改变旧前缀投影的操作；压缩前须通过通用 hook 完成扩展要求的边界（M3a memory：确保该 turn 的总结/提取/journal 任务已记录或待处理状态持久化，见 [`memory-store.md`](memory-store.md)；M3b/P5 实现压缩）；恢复时必须使用持久化压缩结果，不重复触发压缩。具体保留结构/摘要策略/阈值见 Q-THREAD-1。
- **TODO(M-compaction) 强制契约**：M2 不实现上下文压缩，M3b/P5 实现；未来实现必须：(a) 不取消/复制/迁移后台 Job，通知仍按所属 `thread_id`+`notification_id` 投递；(b) 由已注册扩展 hook 依据 `background_jobs` ledger 与**当前注册表 waitability** 确定性生成扩展定义的活跃任务快照（快照标记/注入格式见 [`tools.md`](tools.md)，不引用已 cancelled/死任务，不包含非 waitable/缺失工具任务；分类变化按当前注册表分类判断且不迁移已有 Job），固化到压缩事件/摘要或按契约注入；缺失/改名工具引用按 [`tools.md`](tools.md) 在压缩视图尾部保留确定性 `<agos_tool_unavailable>` 注记；(c) 遵循 [`tools.md`](tools.md) 的后台任务语义（不把转后台提示误当完成）；(d) 未来压缩完成必须补真实测试（`INV-PERSIST-*`、`INV-THREAD-4/8`、`INV-TOOL-1`、`INV-TOOL-3`）并在 Q-THREAD-1/roadmap 勾选；快照只追加尾部/压缩视图边界，不破坏前缀缓存契约。
- **错误上下文投影**：已持久化的不可重试终态错误（`model.failed`，含 `cancelled`/`resume_exhausted`/`retry_exhausted`）保留用于模型投影；可重试错误不持久化、不注入。只注入最近一条终态错误到其后交付的下一条 `item_type="user"` 的 inbox 项所产生 canonical 消息的模型投影尾部（判定依据 `inbox.delivered`/Message 的 `item_type`，`synthetic` 不注入，不使用 `source.kind`），渲染为确定性 `<agos_error_context>{"agos_code":"...","message":"...","retryable":false}</agos_error_context>`（固定键顺序、紧凑 JSON、确定转义），provenance `system`，不改写持久化原文/更早历史/旧前缀，不伪装用户原文、不注入系统提示顶部（`INV-THREAD-2`、`INV-MODEL-3`）。终态失败后的下一条 user 输入开启新 turn 并携带此前用户消息及最近前置错误注记；中断/重启恢复的 cancelled 同样参与。
- **错误注入测试计划**：不可重试错误只追加到后续下一条 user 消息投影尾部；不注入 synthetic、不改写旧前缀/原文；fork 已复制前缀与共享前缀缓存范围与源一致、错误尾注只影响 fork 后续用户消息；重建/投影确定；无后续 user 输入不注入。
- **工具失效注记投影**：模型上下文装配可在投影尾部（所有 canonical 消息投影之后）输出由当前注册表与已持久历史派生的确定性 `<agos_tool_unavailable>` 系统注记；字段/排序/去重/幂等与 restart/fork/compact 语义归 [`tools.md`](tools.md)，本文件只要求其只存在于投影尾部、不写入 canonical history/事件日志/已提交前缀、不伪装用户原文、与 `<agos_error_context>` 独立并存；每请求按当前注册表重算，可在尾部移动/消失但不改写 canonical 历史前缀（`INV-THREAD-2`、`INV-THREAD-8`、`INV-MODEL-3`）；测试要求见 [`tools.md`](tools.md) 测试计划。

## 约束

- **INV-THREAD-1**：任何模型协议格式只出现在 ModelDriver 边界内，内核其他部分只读写内部 canonical thread 格式。
- **INV-THREAD-2**：系统注入内容（扩展注入的上下文块、错误上下文注记、synthetic 输入、定时器、子线程结果、系统注记）在内部格式中保留明确 `source`/`provenance`；ModelDriver 可按目标协议要求投影到用户角色消息/请求，但必须使用归属文档定义的显式稳定标记（错误上下文标记见本文件；其他扩展标记见 [`memory-retrieval.md`](memory-retrieval.md) 与 [`tools.md`](tools.md)）并保留 provenance，不得修改持久化用户原文或更早轮次，渲染确定。
- **INV-THREAD-3**：不唤醒的消息不得仅因入队而触发模型调用。
- **INV-THREAD-4**：上下文压缩不得丢失原始记录；原始事件日志是恢复依据。
- **INV-THREAD-5**：父 Thread 等待子线程结果时（含前台阻塞 waitable 工具与显式等待工具调用等待子线程后台任务），等待边按 `(parent_thread_id, child_thread_id)` 唯一且只能由创建者父线程建立（每个子线程至多一个等待者），同一父线程多个并发等待共享边并以 `wait_call_ids` 引用计数；子线程有效优先级按 [`scheduler.md`](scheduler.md) 提升，只有该边最后一个等待引用结束（完成/失败/超时/中断/终止/转后台）才移除边并恢复重排；等待关系双向维护且无环。
- **INV-THREAD-6**：拥有者终止或删除时必须递归终止/删除其拥有的全部 Thread（根、任何 Bot/Thread 拥有的后台 Thread、子线程），不得留下孤儿；`agos-bot` 经注入端口按确定性级联顺序调用各 Thread 发送 tombstone 事件并经订阅异步持久化（不要求跨 Thread 单事务），重启时从持久 Bot/Thread 记录重建所有权并对已持久 tombstone 拥有者下仍存活的子线程继续收敛到终态。
- **INV-THREAD-7**：每个内容块必须携带 `provenance`，每条 Message 必须携带 `source`；M2 协议 client 通过 `v0.thread.send` 提交的 `content` 仅允许文本块且不得携带 provenance；内部领域 `ContentBlock` 冻结 `ToolCall`/`ToolResult`，协议工具事件独立，服务端权威 Message 可按加性规则包含工具块。
- **INV-THREAD-8**：canonical thread history 必须 append-only；先前已提交 canonical 历史前缀的模型投影必须字节/token 稳定，只有显式上下文压缩可以改变 canonical 旧前缀；fork 必须保持前缀：已复制历史前缀与源线程 fork 时点一致，fork 新增内容（取消结果、fork 提示）只允许追加在复制前缀之后，复制 ID 不得影响模型渲染前缀。该前缀稳定性约束针对 canonical 历史/已提交历史前缀；模型投影尾部系统注记（如 `<agos_error_context>` 附着于下一用户消息投影尾部、`<agos_tool_unavailable>` 位于所有 canonical 消息投影之后）由当前请求确定性重算、不写入 canonical history/事件，可随新消息或当前注册表变化在尾部出现、移动或消失，不属于已提交历史前缀。
- **INV-THREAD-9**：Thread 终止或删除必须发送并尽力持久化 tombstone 并级联拥有的后代（尾部事件未落盘丢失属已接受窗口，已持久 tombstone 下存活后代在重启时继续收敛）；终止/删除操作无错误返回、幂等且总能收敛到终态；向 `terminated`/`deleted` Thread 发送或在已删除 Bot 下创建/发送返回不可重试 conflict；历史只读可读，`thread.get` 返回实体、`status` 与已提交历史（不含待交付 inbox）。
- **INV-THREAD-10**：同一 Thread 同一时刻只能执行一个 turn/命令（per-thread 串行 lane，共享线程池排空，不每 Thread 常驻线程）；不同 Thread 并行；同一 turn/Step 内多个工具调用并行执行；不存在全局状态大锁或跨 Thread 阻塞串行。
- **INV-THREAD-11**：通用 turn-finished 回调必须覆盖每个 turn 的成功/失败/工具续接终态边界且每边界至多触发一次、只读、失败隔离、不阻塞主 turn；hook 端口与 Thread 代码不得出现 memory 术语/类型/存储依赖；通用只读 Thread 历史查询端口必须只读、按 Bot 隔离且不暴露 storage/SQL；线程创建/组装必须支持注入 `ModelDriver`（默认内核 driver）。

## 测试计划

- **并发/lane（引用 `INV-THREAD-10`）**：同一 Thread 并发多个 `send`/命令按 lane FIFO 串行、无并发 turn/双 turn；不同 Thread 各自阻塞 fake ModelDriver（槽位足够）可并行推进；一个 Thread 的模型/工具阻塞不阻塞另一 Thread 的命令/调度/中断；Step 内多个工具调用在共享工作池并行执行；模型/工具阻塞不占 lane worker（不每 Thread 常驻 OS 线程）；无全局状态大锁（并发 Thread 查询/控制不互相串行阻塞）；取消/迟到租约结果按当前状态丢弃。
- **统一 subscribe/hooks（引用 `INV-THREAD-10`、`INV-PERSIST-1`、`INV-TOOL-3`、`INV-PROTO-4`）**：Thread 发布有序事件批次（durable/ephemeral 同流标记；顺序由同一订阅/连接内推送顺序与事件语义保证，无事件级序号、非跨重连/跨重启游标）；多订阅者独立队列/单飞、慢/失败/满/panic 订阅者隔离/断开不阻塞/不回滚 Thread（`on_disconnected` 异步隔离，不持锁且可安全重入 Thread API）；storage 与 client 订阅通过 domain 契约挂接、kernel 不逐字段映射、subscribe handle 不带 cursor/重放快照；hooks 按固定注册顺序执行、context hook 失败降级、tool 失败作为模型错误、lifecycle 清理幂等、hook 不得直接改 Thread 状态/跨 Thread 调用、fork/compact hook 确定性；hook 注入工具/上下文扩展不进入 Thread 本体；waitability 抽象不持久化、当前注册表匹配命中、未终态取消与历史不改写；缺失/改名触发 `<agos_tool_unavailable>` 投影尾部注记、同名分类变化不注记且不迁移 Job 等见 [`tools.md`](tools.md) 测试要求与 [`persistence.md`](persistence.md) 测试计划（不伪造已实现测试引用）。
- **通用 turn-finished/后台接缝（引用 `INV-THREAD-11`，M3a P1/P2 实现）**：成功/失败/工具续接每种 turn 终态边界恰好一次触发 turn-finished、只读、失败隔离、不阻塞主 turn；注入 driver 默认内核 driver 且可被测试/bench 覆盖；只读 Thread 历史查询按 Bot 隔离、不暴露 storage；hook/线程源码无 memory 术语（manifest/source 守卫）；低优先级后台短生命周期 Thread 经调度器/模型槽位运行并可被静默等待接缝跟踪。
- **生命周期/中断/后台（引用 `INV-THREAD-6/9`、`INV-SCHED-4`）**：kernel facade 经 `agos-bot` 调用 terminate/delete/bot.delete，合法参数无错误返回（不存在/已终态/重复空列表）、幂等、并发调用安全、确定性级联顺序、总能收敛；单 Thread 关闭事件顺序及 tombstone 后无事件；中断即时发布终态与 `execution.interrupted` 后返回不等 storage、保留 inbox、不自动续跑、异步取消/迟到丢弃/槽位实际返回释放；后台转换 lane 原子批次、无阻塞空操作、等待引用/优先级规则；崩溃/尾部丢失重启以已持久状态恢复并对已持久 tombstone 下存活后代收敛；子线程不恢复执行；无错误/幂等/收敛与恢复细节见 [`persistence.md`](persistence.md) 测试计划。

## 待定问题

- **Q-THREAD-1**：默认压缩结构与触发阈值如何确定？是否需要固定保留最近 N 轮与置顶块？（M3b/P5 实现；完成条件必须包含上文 TODO(M-compaction) 强制契约的真实测试并在 roadmap 勾选。）
- **Q-THREAD-2**：除客户端 `wake=false`、定时器、webhook、子线程结果外，内核还有哪些内置非唤醒 inbox 消息来源？
- **Q-THREAD-3**：M2 前台工具调用无隐式等待超时（显式等待工具支持可选超时，具体工具契约见 [`tools.md`](tools.md)）、支持转后台；M4 真实子线程/等待工具的默认/超时/嵌套深度配置留 M4 定义（fork 上下文按完整已确定历史复制，包含已完成的上下文压缩摘要；M2 无压缩实现）。
- **Q-THREAD-4**：v0 之后是否需要 Thread pause/resume/archive 状态、物理清理与空闲判定条件是什么？
