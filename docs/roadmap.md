# 路线图

状态：draft（2026-12-29）

本文只负责版本范围、里程碑与拆分顺序；具体行为以各架构规范为准，crate 布局与依赖矩阵以 [`architecture/repository.md`](architecture/repository.md) 为准，本文不复述。

## v0 目标

在单机上交付一个可运行的 Agos 内核 Server 与 CLI Client，证明完整闭环：

客户端给 Bot 的 Thread 发消息 → 唤醒前按修订号同步记忆变更块 → 事前检索注入记忆索引上下文 → 主 Thread 调用模型（真实 + Mock）→ 工具调用 → 保存与压缩上下文 → 逐轮提取由唯一 maintainer 写入文件式记忆并推进修订号 → 其他 Thread 在下次唤醒时同步差异 → 调度受并发槽限制 → 异常后可恢复已持久状态。

v0 包含：

- 内核边界与 CS 架构、JSON-RPC over UDS、CLI client，见 [`architecture/kernel.md`](architecture/kernel.md)、[`architecture/protocol.md`](architecture/protocol.md)。
- Bot / Thread / Subthread 生命周期与所有权级联、数字优先级与父线程关系、Thread 中心执行模型、统一消息与唤醒顺序、内部 thread 金标准格式、上下文压缩，见 [`architecture/threads.md`](architecture/threads.md)。
- 记忆逻辑隔离、文件式 Markdown 记忆直接读写、记忆工具、唯一 maintainer（逐轮提取、定期重提取、空闲整理）、记忆修订号与 level-triggered 变更同步（三档 `MemoryChangeBlock`），实现在 `agos-bot` memory 模块，见 [`architecture/memory-store.md`](architecture/memory-store.md)。
- 事前检索、只读记忆工具、全文索引与索引式 `memory_context` 注入，见 [`architecture/memory-retrieval.md`](architecture/memory-retrieval.md)。
- 模型请求并发槽（全局 + 模型池）、数字优先级与等待关系继承、排队准入、全局重试等待与可配置退避、中断/转后台与强制终止，见 [`architecture/scheduler.md`](architecture/scheduler.md)。
- 事件类型/信封/订阅契约归属 domain、统一 subscribe 异步最佳努力持久化、事件日志、持久 inbox、检查点、工具调用 ledger 与恢复，见 [`architecture/persistence.md`](architecture/persistence.md)。
- 中性模型驱动接口、`agos-model-rig` 适配器（rig-core）、Mock/回放、错误分类与可配置重试退避、MSRV 1.97.1，见 [`architecture/models.md`](architecture/models.md)。
- Thread 通用工具抽象与 hooks、`agos-tools` 扩展（工具/Job/wait/subagent/fake）与 MCP client，见 [`architecture/tools.md`](architecture/tools.md)。

## 明确推迟

- UI 与图形界面。
- 物理隔离、沙箱、工具权限控制与加密记忆存储。
- 事后记忆校验/修正。
- embedding 向量检索。
- 多机分布式与横向扩展。
- Python 等语言绑定、对外稳定 API 版本化。
- 计费与用量结算系统（v0 只做槽位限制语义）。

## 建议里程碑

- **M0 文档与规则**：完成 `docs/` 与 `AGENTS.md`，建立文档维护规则。
- **M1 骨架与 Mock 闭环**：按 [`architecture/repository.md`](architecture/repository.md) 创建 M1 阶段 crate，完成 Rust workspace、运行目录与配置、协议/CLI、最小 Thread 与消息、Mock 严格脚本回放、SQLite 事件日志与派生视图重建，能完成一轮对话回放；M1 的 Bot 创建只追加 `bot.created`，不创建 maintainer Thread。
- **M2 Thread 中心架构与恢复**：在已合并的 WP3 行为基线上，按 WP-S1..S7（见 [`architecture/repository.md`](architecture/repository.md) 的「拆分阶段」）拆分 crate 并落地新契约：`agos-domain` 承载全部事件/订阅类型，`agos-thread` 抽为 Thread 中心包（per-thread 串行 lane、Thread 间并行、Step 内工具并行、统一 subscribe、hooks、waitability 抽象、kernel 调用无错幂等终止/级联），`agos-storage` 纯化为异步最佳努力持久化订阅者（无响应前提交/无回滚/无跨 Thread 单事务/无 ack/failure reload），`agos-tools` 承接工具/Job/wait/subagent/fake，`agos-bot` 最小包与所有权级联，`agos-model-rig` + 中性模型扩展与投影；完成调度/重试/恢复、opencode 对齐 inbox、生命周期/中断/后台、协议原始 Thread 订阅流与调度指标、`wait` 工具、fork 前缀语义与恢复收敛（见下方「M2 范围与验收」）。WP4 协议/client/CLI 完整 M2 方法接线在拆分 facade 稳定后最后接入。
- **M3 记忆闭环**：在 `agos-bot` 内实现 `memory` 模块（不创建 `agos-memory` crate），完成普通 Markdown 文件直接读写、记忆命名空间、Bot 创建时原子创建唯一 maintainer Thread（与记忆子系统一起实现，满足 `INV-MEM-3` 最终不变量）、提取、修订号与 level-triggered 变更同步（含三档降级 `MemoryChangeBlock`）、事前检索（索引式 `memory_context` 与行预算）、上下文压缩。**TODO(M-compaction) 完成条件（M2 不实现压缩/上下文溢出）**：未来压缩/上下文切换实现必须保证不取消/复制/迁移后台 Job（通知仍按 owning thread+notification_id）；由 `agos-tools` hook 按**当前注册表 waitability** 从 `background_jobs` ledger 确定性生成活跃任务快照（稳定标记 `<agos_background_tasks>`、`provenance=system`）固化到上下文压缩事件/摘要或按契约注入，不引用已 `cancelled`/死任务、不包含非 waitable/缺失工具任务；不把“Command moved to background”误当完成；补齐 `INV-PERSIST-*`/`INV-THREAD-4/8`/`INV-TOOL-1/3` 真实测试并在 Q-THREAD-1/本节勾选后方可宣告压缩功能完成。
- **M4 真实模型与 MCP**：在已有 `agos-model-rig` 适配器与 `agos-tools` 扩展上接入真实模型驱动（rig-core provider、录制/回放）、真实工具执行与 `agos-mcp`、权限/workspace/输出限制与完整模型工具循环，端到端跑通 v0 目标。

## M1 范围与验收

- **运行时边界**：M1 仅提供模型请求单飞守卫与无操作事前检索扩展点，见 [`architecture/kernel.md`](architecture/kernel.md) 的「约束」；完整调度器是 M2，完整记忆与检索是 M3。M1 消息与上下文基线由 M2 领域与上下文基线取代，见 [`architecture/threads.md`](architecture/threads.md)。
- **协议与生命周期边界**：M1 只实现 Bot/Thread create/get 及最小 send/subscribe 闭环，不实现生命周期控制方法与级联；M2 按 [`architecture/protocol.md`](architecture/protocol.md) 落地 `v0.bot.delete`、`v0.thread.terminate`、`v0.thread.delete` 与无错幂等级联语义。M1 的 Bot 创建只追加 `bot.created`，不创建 maintainer Thread；每个 Bot 恰好一个 maintainer 且随 Bot 原子创建的最终设计不变，在 M3 与记忆子系统一起实现。
- **持久化范围**：M1 持久化持久 inbox、Thread 历史与单个已完成 Step 检查点；M2 改为统一 subscribe 异步最佳努力持久化（无响应前提交/回滚/跨 Thread 单事务），已完成并持久化的状态可恢复；在途/未确认恢复、重试、调度重建、生命周期级联与工具幂等属于 M2，见 [`architecture/persistence.md`](architecture/persistence.md)。
- **验收**：经 UDS/CLI 向 Thread 发送消息并用 Mock 脚本完成一轮对话回放；重启后可从事件日志重建派生投影，已持久 inbox、历史与检查点不丢失（未落盘尾部事件丢失属已接受取舍）。
- **阶段性约束**：M1 单飞守卫只保守覆盖 `INV-SCHED-1` 一部分，`INV-SCHED-2` 至 `INV-SCHED-5` 未在 M1 强制；`INV-KERNEL-5` 是 M1 阶段约束，M2 起由 `INV-SCHED-1` 的完整槽位模型取代（保留编号作 M1 阶段说明与既有测试引用，不再约束 M2 及之后运行时）。无操作事前检索扩展点不满足 `INV-RET-1` 至 `INV-RET-6`；`INV-MEM-3`（maintainer 随 Bot 原子创建）与 `INV-MEM-5`、`INV-MEM-6`、`INV-MEM-9` 及 `INV-THREAD-8` 记忆同步/投影行为随 M3/M4 落地；`INV-THREAD-6/9` 与 `INV-PERSIST-5` 随 M2 生命周期级联落地，`INV-PERSIST-6`（记忆文件模型）随 M3 落地；`INV-PERSIST-3` 在 M1 仅覆盖消息不丢失，可运行工作集重建在 M2 完成；`INV-PERSIST-4` 与 `INV-TOOL-1/3` 在 M2 覆盖工具事件/ledger/幂等守卫/fake 恢复/不占槽/waitability 不持久化与注册表匹配基础，真实工具执行与 MCP 完整覆盖由 M4 补齐。v0 完成必须实现各归属文档的完整约束，不得以 M1 阶段性行为代替。

## M2 范围与验收

- **契约与数据目录**：按 WP0/WP-S1 冻结的规范实现 M2 终态 schema 与 domain 事件类型/payload/信封/订阅契约；v0 不做向前兼容（不兼容 M1 v3 数据目录，检测到旧 schema 拒绝启动并提示新建数据目录，保留 pre-P5 旧库拒绝路径；协议 DTO 必填字段不做可选兼容，未知字段/事件按加性规则容忍）。当前基线为已合并的 WP3 运行时实现；WP-S1 只更新文档/ADR，S2..S7 重构代码与测试，WP4 最后接线。
- **Thread 中心与统一 subscribe**：`agos-thread` 拥有 Thread 状态机、canonical inbox/消息、turn/step、恢复、per-thread 串行 lane（共享执行池排空、不每 Thread 常驻线程）、Thread 间并行、Step 内工具并行、统一 `ThreadSubscriber` 订阅源与 hooks（`ContextHook`/`ToolHook`/`LifecycleHook`，具体工具/Job/memory 经 hooks 注入）；Thread 直接依赖 `agos-scheduler` 的 `SchedulerApi`，kernel 只做 facade/注册表/host/timer/executor/subscribe 接线/恢复装配/级联编排，不做字段映射；storage↔thread 双向零依赖，无 `agos-thread-api`/`agos-memory`。事件类型/信封/订阅契约全部在 `agos-domain`。
- **调度器**：`agos-scheduler` 仍为纯策略库（只依赖 `agos-domain` + `std`，不依赖 thread/不碰 storage/IO/协议/供应商 SDK；纯内存单线程串行命令循环，命令处理无 I/O 阻塞/无 sleep/无阻塞锁/阻塞通道等待，空闲只等待 kernel 事件队列；`SchedulerHost` 宿主线程与全局唯一时间事件触发线程在 kernel，到点投递等待超时/重试到期）；支持多 Bot 并行、无 Bot 并发配额、只有全局+模型池上限（`0` 不限）；数字优先级 0–255（0 最高，默认 Bot 128）、父子等待双向关系与递归优先级继承、同级按唤醒顺序 FIFO、不做 aging/跨优先级防饿死、不抢占在途请求；全局调度就绪排队上限 `max_queued_turns` 默认 1024（仅计 `Ready`/`QueuedForSlot`，不含重试等待；重试队列无大小限制），超限 `thread.send` 返回 `-32004 quota_exceeded retryable=true`；全局重试等待队列与可配置重试次数/退避（`[retry]`：默认无限重试、2s/2x/10s 上限/±20% 确定性抖动/Retry-After 15min 上限；可重试错误与重试计划不持久化，不写 `model.requested`/事件/数据库行，重启从最后已持久检查点重置）；强制终止递归子树、清理等待边、取消在途 token 并忽略迟到结果（槽位在驱动实际返回后幂等释放）；`v0.thread.interrupt` 在 Thread lane 即时发布取消终态与 `execution.interrupted` 后返回（不等待 storage、无事务失败错误路径；提交后仅异步通知在途取消，保留 inbox、不自动续跑）与 `v0.thread.background`（前台可后台工具转后台，仅移除该调用等待引用、无其他活跃引用才移边还原优先级，合成通知；lane 原子批次发布不等待落盘）；`wait` 模型工具等待当前线程自己的后台任务，只有创建者父线程能等待自己的子线程（兄弟/祖父/fork/其他线程拒绝且不建边），等待边按 `(parent_thread_id, child_thread_id)` 唯一并以 `wait_call_ids` 引用计数（并发 wait 共享边/最后结束才还原优先级；开始/结束/超时、子线程完成/失败、background/interrupt/terminate 清理与优先级重算在调度核心串行命令循环原子处理，子线程先完成直接返回不建边，重启不携带内存边/不自动提升优先级），超时只结束本次等待不取消任务并抑制重复合成通知，同刻任务终态与超时先检查终态不误报/不丢结果；`v0.scheduler.metrics` 与 `agos scheduler metrics`。
- **Inbox、生命周期、恢复与持久化**：inbox 对齐 opencode 最新实现：item 类型 `user|synthetic`（预留扩展）、`delivery=steer|queue`、`wake` 仅控制唤醒、无 `promoted_seq`、事件 `inbox.enqueued/delivered/cancelled/delivery.changed`，`inbox.delivered` 携带 `item_type` 与完整 Message（重放/fork/错误注入仅凭事件日志判定 user/synthetic）；synthetic 保留非用户来源/provenance、确定性 `<shell>`/`<subagent>` 标记、模型投影用户角色；`thread.send` 支持 `delivery`/`wake`；`thread.inbox` 查询与 cancel/steer/queue 控制；生命周期 `v0.bot.delete`/`v0.thread.terminate`/`v0.thread.delete` 无错误返回、幂等、并发安全、确定性级联并总能收敛到终态（不存在/已终态返回空列表；terminated 升级 deleted；deleted 不降级；tombstone 实体只读可查；向 tombstone 发送/已删除 Bot 创建返回 conflict），重启对已持久 tombstone 拥有者下仍存活后代继续收敛；事件发布后立即返回、storage 作为普通订阅者异步最佳努力持久化（无响应前提交/无回滚/无失败重载/无跨 Thread 单事务/无 storage ack 水位；意外重启丢失未落盘尾部事件/消息可接受，恢复仅基于已持久内容）；恢复清理过期未完成工具（统一 `cancelled`、不重跑）、未终态后台 Job 取消通知 `wake=false` 且子线程不恢复执行、顶层未终止 turn 注入重启续接说明并最多自动恢复 `max_restart_resume_attempts` 默认 10 次，超限写 `resume_exhausted` 终态错误；中断/重启 `cancelled` 与不可重试错误注入最近一条到其后的下一条 `item_type="user"` 消息（仅 user 注入，确定性 `<agos_error_context>`）；`wait` 结果消费抑制/取消重复合成通知（`notification_state=consumed_by_wait`）。旧契约“响应/工具结果先提交事务后返回、失败回滚无部分事件、返回后立即强杀状态一致、多 Thread 单事务/prepare-commit”已退役，现有 WP3 测试在 S2/S3/S7 改写，新测试覆盖异步可见性、尾部丢失恢复、已持久终态不重复副作用、级联重启收敛。
- **工具与 waitability（`agos-tools`）**：Thread 只留通用工具调用生命周期 + waitability 抽象 + hooks；`agos-tools` 承接工具运行时/Job/background/wait/subagent/fake（`test-support` feature）；冻结 `call_<uuidv7>` 与内部 `ContentBlock::ToolCall`/`ToolResult`；`tool.call.started/completed/failed`、`job.started/job.backgrounded/job.completed/job.wait_consumed` 事件与 `tool_calls`/`background_jobs` 可重建 ledger（含 `background_jobs.result_json` 与 `job.completed.result/output/error` 投影、多轮历史按 thread+turn/reply/call/job_started_seq/notification_state 查询、wait 返回结构化结果）、幂等键 `(bot_id,idempotency_key)` 与 `idempotency_conflict`；**waitability 不持久化**（`tool.call.started`/`tool_calls` 无 waitability 字段），工具能否等待只看当前注册工具按名匹配，恢复/fork/compact 未终态一律取消不重跑、已终态历史不改写、缺失/改名兜底 `NonWaitable`、分类变化当前注册表为准且不迁移/取消已有 Job；对齐 opencode 最新实现模型——仅 `fake_shell`/`fake_subagent` 为可后台工具（前台阻塞无隐式等待超时、显式 wait 可设 timeout_ms、`background:true` 立即 running、`thread.background` 转后台），普通工具（`fake_echo`/`lookup`、`fake_gate`）为 Step 内并发工具执行；**提供模型可调用 `wait` 工具（Agos 扩展，等待当前线程后台任务、仅创建者父线程可等待自己的子线程、共享父子等待边与引用计数、超时只结束本次等待不取消任务/不转后台、结果消费抑制重复合成通知，错误/中断事件语义见 tools.md），仍不提供 cancel/status 工具**；M2 至多一次恢复（过期未完成/中断/终止统一 `cancelled` 不重执行，终态复用，Job 不重跑、重启取消通知 `wake=false` 且 notification ID 幂等；用户 interrupt 同步关闭的 Job 不投递 synthetic 通知）；`wait`/工具结果由 lane 更新发布后立即返回模型（不等待落盘、同刻终态先于超时检查）；ModelDriver 收到取消尽快返回，槽位只在驱动/工作线程实际返回后幂等释放，迟到结果/事件丢弃不写状态，驱动无持久化；`ToolInvoker`/`ToolIdempotencyGuard` 在 `agos-tools`；`fake_subagent` 可选 fork 模式，M2 不提供公开 fork RPC；不创建 `agos-mcp`、不做真实编辑/shell/MCP/权限/workspace/完整工具循环（M4）；`agos-model-rig` 仅适配器/骨架，真实驱动启用 M4。
- **协议原始订阅流（WP4 最后接线）**：`v0.thread.subscribe` 返回 `{subscription_id, thread_id, cursor}`，`v0.thread.event` 携带 Thread 本地 `thread_seq`（可能先于落盘）；`after_seq` 从 storage 已持久事件尽力重放（允许缺口，不保证客户端只看到已提交事件），`replay_complete` 后实时推送 `thread_seq > cursor`；协议不暴露全局 seq；Client 容忍缺口/重启后未落盘事件消失并对账；方法/事件/错误码与 [`architecture/protocol.md`](architecture/protocol.md) 一致。
- **Fork 语义与前缀缓存**：fork 完整拷贝源线程已确定历史（含工具调用/结果、完成消息、已完成的上下文压缩摘要；待交付 inbox 不复制、fork 待交付 inbox 为空；已交付 inbox 复制保留 `item_type` 且可仅凭事件日志判定 user/synthetic），前缀保持契约（复制前缀模型投影与源 fork 时点一致、新增取消结果/fork 提示仅末尾追加、`thread.forked` 不渲染模型消息），运行中工具尾部补 `tool.call.failed(cancelled)`/错误结果、未完成 turn/step 收尾不重跑，`thread.forked` 记录 source/边界与复制历史引用源后台任务状态快照（无 output），复制事件带 `copied_from` 来源标记且不进活跃 ledger/幂等索引、可重建；fork 提示为合成消息（source=system/provenance=system/wake=false）说明任务归源线程/不复制/不通知 fork，fork 活跃后台 ledger 为空，源线程通知只回源线程，不复制源线程子线程且历史子线程引用不可继续，Bot 记忆不受/不复制/不修改；fork 出来的 Thread 是完整普通 Thread（可再被 fork/作为普通线程使用，无 fork-of-fork 专门规则/测试）；当前完整复制历史较重，后续迭代再优化为更轻量的 fork，不是 M2 当前实现要求。
- **验收**：M2 相关 `INV-SCHED-1..5`、`INV-THREAD-5/6/9/10`、`INV-PERSIST-3/4/5`、`INV-TOOL-1/3`、`INV-REPO-9` 的 M2 范围有真实测试引用；`python3 scripts/check_docs.py` 无新增 error 且 M2 范围 warning 清零（新定义 INV 在实现阶段补齐测试引用，阶段完成报告列出）；多 Thread 并行/单 Thread 串行 lane/Step 内工具并行、统一 subscribe 多消费者/慢订阅隔离/异步最佳努力持久化（事件先于落盘可见、尾部丢失恢复）、重启/SIGKILL 恢复（含后台 Job 异常重启矩阵、子线程不恢复执行、10 次恢复上限、已持久中断标记/终态不自动恢复）、已持久终态不重复副作用、waitability 不持久化与当前注册表匹配、生命周期无错幂等/确定性级联/重启收敛、inbox steer/queue/控制、send conflict、fake 工具/Job 幂等、`wait` 工具（成功/错误/已终态/所有权与父线程限制/非法 timeout/等待超时/共享等待边引用计数与优先级提升还原/通知防重复/中断与终止事件语义/`result_json` 重建）、ModelDriver 取消/阻塞 fake 驱动槽位不超卖/迟到结果不写状态、错误注入仅尾部不改写旧前缀/fork 前缀缓存与重放一致、客户端原始订阅 `thread_seq`/重放缺口容忍与对账测试通过；调度核心无 I/O 阻塞守卫（manifest 依赖边界、纯策略单测无真实 I/O/睡眠/线程且不带真实定时线程、命令处理无阻塞调用 code review、全局唯一时间事件触发线程可控时钟/真实线程到点投递与取消不触发、内核集成测试模型工作线程阻塞下调度命令/槽位分配/取消事件不阻塞）与 manifest 依赖矩阵守卫通过；mock 与注入时钟/ID 保证确定性；真实工具/权限/workspace/MCP 明确仍属 M4。
