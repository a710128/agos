# 路线图

状态：draft（2026-12-28）

本文只负责版本范围与里程碑；具体行为以各架构规范为准，不再复述。

## v0 目标

在单机上交付一个可运行的 Agos 内核 Server 与 CLI Client，证明完整闭环：

客户端给 Bot 的 Thread 发消息 → 唤醒前按修订号同步记忆变更块 → 事前检索注入记忆索引上下文 → 主 Thread 调用模型（真实 + Mock）→ 工具调用 → 保存与压缩上下文 → 逐轮提取由唯一 maintainer 写入记忆并推进修订号 → 其他 Thread 在下次唤醒时同步差异 → 调度受并发槽限制 → 崩溃后可恢复。

v0 包含：

- 内核边界与 CS 架构、JSON-RPC over UDS、CLI client，见 [`architecture/kernel.md`](architecture/kernel.md)、[`architecture/protocol.md`](architecture/protocol.md)。
- Bot / Thread / Subthread 生命周期与所有权级联、数字优先级与父线程关系、统一消息与唤醒顺序、内部 thread 金标准格式、上下文压缩，见 [`architecture/threads.md`](architecture/threads.md)。
- 记忆逻辑隔离、Markdown 文件夹、记忆工具、唯一 maintainer（逐轮提取、定期重提取、空闲整理）、记忆修订号与 level-triggered 变更同步（三档 `MemoryChangeBlock`），见 [`architecture/memory-store.md`](architecture/memory-store.md)。
- 事前检索、只读记忆工具、全文索引与索引式 `memory_context` 注入，见 [`architecture/memory-retrieval.md`](architecture/memory-retrieval.md)。
- 模型请求并发槽（全局 + 模型池）、数字优先级与等待关系继承、排队准入、全局重试等待与可配置退避、中断/转后台与强制终止，见 [`architecture/scheduler.md`](architecture/scheduler.md)。
- 事件日志、持久 inbox、检查点、工具调用 ledger 与恢复，见 [`architecture/persistence.md`](architecture/persistence.md)。
- 模型驱动接口、OpenAI 兼容驱动、多协议驱动（技术选型验证后定）、Mock/回放、错误分类与可配置重试退避，见 [`architecture/models.md`](architecture/models.md)。
- 内核工具代理、工具幂等底座与 MCP client，见 [`architecture/tools.md`](architecture/tools.md)。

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
- **M2 调度与恢复**：按 [`architecture/repository.md`](architecture/repository.md) 创建 `agos-scheduler` 纯策略 crate，完成槽位与模型池、数字优先级与等待关系继承、排队准入与可配置重试/恢复、强制终止/中断/转后台、调度器重建与启动恢复、opencode 最新实现对齐 inbox（user/synthetic、steer/queue、wake）、生命周期控制方法与级联（`v0.bot.delete`、`v0.thread.terminate`、`v0.thread.delete`）、中断/后台/inbox 控制、调度指标 RPC/CLI 与工具/Job 幂等底座及 fake 测试工具（见下方「M2 范围与验收」）。
- **M3 记忆闭环**：按 [`architecture/repository.md`](architecture/repository.md) 创建记忆 crate，完成记忆命名空间、Bot 创建时原子创建唯一 maintainer Thread（与记忆子系统一起实现，满足 `INV-MEM-3` 的最终不变量）、提取、修订号与 level-triggered 变更同步（含三档降级 `MemoryChangeBlock`）、事前检索（索引式 `memory_context` 与行预算）、上下文压缩。**TODO(M-compaction) 完成条件（M2 不实现压缩/上下文溢出）**：未来压缩/上下文切换实现必须保证不取消/复制/迁移后台 Job（通知仍按 owning thread+notification_id）；从 `background_jobs` ledger 确定性生成活跃后台任务快照（稳定标记 `<agos_background_tasks>`、`provenance=system`）固化到上下文压缩事件/摘要或按契约注入，压缩后/任务终态通知/重启清理后状态正确且不引用已 `cancelled` 死任务；不把“Command moved to background”误当完成；补齐 `INV-PERSIST-*`/`INV-THREAD-4/8`/`INV-TOOL-1` 真实测试并在 Q-THREAD-1/本节勾选后方可宣告压缩功能完成。
- **M4 真实模型与 MCP**：按 [`architecture/repository.md`](architecture/repository.md) 创建模型驱动/MCP/工具 crate，接入真实模型驱动、录制/回放、真实工具执行与 MCP、完整模型工具循环，端到端跑通 v0 目标。

## M1 范围与验收

- **运行时边界**：M1 仅提供模型请求单飞守卫与无操作事前检索扩展点，见 [`architecture/kernel.md`](architecture/kernel.md) 的「M2 运行时架构」与「约束」；完整调度器是 M2，完整记忆与检索是 M3。M1 消息与上下文基线由 M2 的领域与上下文基线取代，见 [`architecture/threads.md`](architecture/threads.md)。
- **协议与生命周期边界**：M1 只实现 Bot/Thread 的 create/get 及最小 send/subscribe 闭环，不实现 Bot/Thread delete/terminate 生命周期控制方法与级联；M2 按 [`architecture/protocol.md`](architecture/protocol.md) 落地 `v0.bot.delete`、`v0.thread.terminate`、`v0.thread.delete` 与级联语义。M1 的 Bot 创建（`create_bot`）只追加 `bot.created` 事件，不创建 maintainer Thread；每个 Bot 恰好一个 maintainer 且随 Bot 原子创建的最终设计不变，在 M3 与记忆子系统一起实现。
- **持久化范围**：M1 持久化持久 inbox、Thread 历史与单个已完成 Step 的检查点，事件与投影原子提交，并支持干净重启后由事件日志重建/重放派生视图；在途/未确认恢复、重试、调度重建、生命周期级联与工具幂等属于 M2，见 [`architecture/persistence.md`](architecture/persistence.md)。
- **验收**：经 UDS/CLI 向 Thread 发送消息并用 Mock 脚本完成一轮对话回放；重启后可从事件日志重建投影，且 inbox、历史与检查点不丢失。
- **阶段性约束**：M1 单飞守卫只保守覆盖 `INV-SCHED-1` 的一部分，`INV-SCHED-2` 至 `INV-SCHED-5` 未在 M1 强制；`INV-KERNEL-5` 是 M1 阶段约束，M2 起由 `INV-SCHED-1` 的完整槽位模型取代（该编号保留作 M1 阶段说明与既有 M1 测试引用，不再约束 M2 及之后运行时）。无操作事前检索扩展点不满足 `INV-RET-1` 至 `INV-RET-6`；`INV-MEM-3`（maintainer 随 Bot 原子创建）与 `INV-MEM-5` 至 `INV-MEM-6`、`INV-MEM-9` 及 `INV-THREAD-8` 的记忆同步/投影行为随 M3/M4 落地；`INV-THREAD-6`、`INV-THREAD-9` 与 `INV-PERSIST-5/6`：其中 `INV-THREAD-6`、`INV-THREAD-9`、`INV-PERSIST-5` 随 M2 生命周期级联落地，`INV-PERSIST-6` 属记忆同步随 M3 落地；`INV-PERSIST-3` 在 M1 仅覆盖消息不丢失，可运行工作集重建在 M2 完成；`INV-PERSIST-4` 与 `INV-TOOL-1` 在 M2 覆盖工具事件/ledger/幂等守卫/fake 恢复与不占槽基础，真实工具执行与 MCP 的完整覆盖由 M4 补齐。v0 完成必须实现各归属文档的完整约束，不得以 M1 阶段性行为代替。

## M2 范围与验收

- **契约与数据目录**：按 WP0 冻结的规范实现 M2 终态 schema 与事件 payload；v0 不做向前兼容，M2 schema 不兼容 M1 v3 数据目录，检测到旧 schema 拒绝启动并提示新建数据目录（保留 pre-P5 旧库拒绝路径）；协议/DTO 必填字段不做可选兼容，未知字段/事件按加性规则容忍。
- **调度器**：`agos-scheduler` 为纯策略库（只依赖 `agos-domain` + `std`，不碰 storage/IO/协议/供应商 SDK；纯内存单线程串行命令循环，命令处理无 I/O 阻塞/无 sleep/无阻塞锁/阻塞通道等待，调度线程空闲只等待内核事件队列（不轮询/不创建定时线程）；位于 scheduler 线程外的全局唯一基于时间的事件触发线程统一处理等待超时/重试到期并到点投递事件，存储/模型/工具/真实时钟 I/O 由内核协调层、工作线程与时间事件触发线程执行）；支持多 Bot 并行，无 Bot 并发配额，只有全局 + 模型池上限（`0` 不限）；数字优先级 0–255（0 最高，默认 Bot 128）、父子等待双向关系与递归优先级继承、同级按唤醒顺序 FIFO、不做 aging/跨优先级防饿死、不抢占在途请求；全局调度就绪排队上限 `max_queued_turns` 默认 1024（仅计 `Ready`/`QueuedForSlot`，不含重试等待队列；重试等待队列无大小限制），超限 `thread.send` 返回 `-32004 quota_exceeded retryable=true`；全局重试等待队列、可配置重试次数与退避（`[retry]`：默认无限重试、2s/2x/10s 上限/±20% 确定性抖动/Retry-After 15min 上限；可重试错误与重试计划不持久化，不写 `model.requested`/事件/数据库行，重启从最后持久化检查点重置）；强制终止递归子树、清理等待边、取消在途 token 并忽略迟到结果（模型槽位在工作线程/驱动实际返回后幂等释放）；`v0.thread.interrupt`（RPC 返回前同一 SQLite 事务同步提交取消终态与 `execution.interrupted`，提交后才返回；提交后仅异步通知在途模型/工具取消并等待实际返回后幂等释放槽位，保留 inbox、不自动续跑）与 `v0.thread.background`（前台可后台工具转后台，仅移除该前台调用的等待引用、无其他活跃引用时才移除等待边并还原优先级，合成通知）；`wait` 模型工具等待当前线程自己的后台任务，只有创建者父线程能等待自己的子线程（兄弟/祖父/fork/其他线程拒绝且不建边），等待边按 `(parent_thread_id, child_thread_id)` 唯一并以 `wait_call_ids` 引用计数（并发 wait 共享边/最后结束才还原优先级；wait 开始/结束/超时、子线程完成/失败、background/interrupt/terminate 清理与优先级重算在调度核心串行命令循环原子处理，子线程先完成直接返回不建边，重启不携带内存边/不自动提升优先级），超时只结束本次等待不取消任务并抑制重复合成通知，同刻任务终态与超时先检查终态不误报/不丢结果；`v0.scheduler.metrics` 与 `agos scheduler metrics`。
- **Inbox 与生命周期/恢复**：inbox 对齐 opencode 最新实现：item 类型 `user|synthetic`（M2 支持集合，预留扩展）、`delivery=steer|queue`、`wake` 仅控制唤醒、无 `promoted_seq`、事件 `inbox.enqueued/delivered/cancelled/delivery.changed`，`inbox.delivered` 携带 `item_type`（user/synthetic）与完整 Message，delivery 同事务校验并删除待交付行、插入保留 `item_type` 的可见消息（重放/fork/错误注入仅凭事件日志可判定 user/synthetic）；synthetic 通知保留非用户来源/provenance、确定性 `<shell>`/`<subagent>` 标记、模型投影用户角色（user role）；`thread.send` 支持 `delivery`/`wake`；提供 `thread.inbox` 查询与 cancel/steer/queue 控制（RPC+CLI）；`thread.interrupt` 在返回前同一写事务同步关闭未终态工具/Job/开放 turn、写取消结果消息与 `execution.interrupted`，事务提交后才返回（仅异步通知取消并等待工作线程/驱动实际返回后释放槽位），递归活跃后代并与生命周期 terminate/delete tombstone 并存，返回后立即崩溃重启不自动恢复且 pending inbox 保留不消费；所有改变持久状态操作（thread.send/background/wait 结果与超时/inbox 控制/生命周期/interrupt）均在 SQLite 事务提交成功后才返回/发送结果，失败回滚无部分事件；并发/同刻事件按单写者提交顺序确定最终状态，thread.background 转换窗口同事务提交且崩溃无半转换；重启恢复清理过期未完成工具（统一 `cancelled`）、未终态后台 Job 取消通知不重跑且**子线程不恢复执行**、顶层未终止 turn 注入重启续接说明并最多自动恢复 `max_restart_resume_attempts` 默认 10 次，超限写 `resume_exhausted` 终态错误；中断/重启 `cancelled` 与不可重试错误持久化并注入最近一条到其后的下一条由 `item_type="user"` 的 inbox 项交付产生的消息（`source.kind` 可为 user/client，仅 `item_type="user"` 注入，确定性 `<agos_error_context>`）；`wait` 结果消费时抑制/取消重复合成通知（`notification_state=consumed_by_wait`）。
- **生命周期与级联**：`v0.bot.delete`、`v0.thread.terminate`、`v0.thread.delete` 与 CLI `bot delete`、`thread terminate`、`thread delete`；同一 SQLite 事务写全部受影响 Thread tombstone 并更新投影，返回确定性 `affected_thread_ids`；重复调用幂等空列表；Bot/Thread DTO 必填 `status`；tombstone 实体读接口返回实体+状态+只读已提交历史（不含待交付 inbox）；向 terminated/deleted Thread 发送或在已删除 Bot 下创建/发送返回 `-32002 conflict`；`thread.terminated`/`thread.deleted` 与工具事件可重放推送且 tombstone 为该 Thread 最后可重放事件；`v0.thread.subscribe` 支持只读重放 tombstone 历史。
- **工具幂等与 fake 工具底座（真实工具仍 M4）**：冻结 `call_<uuidv7>` 与内部 `ContentBlock::ToolCall`/`ToolResult`；`tool.call.started/completed/failed`、`job.started/job.backgrounded/job.completed/job.wait_consumed` 事件与 `tool_calls`/`background_jobs` 可重建 ledger（含 `background_jobs.result_json` 结构化结果与 `job.completed.result/output/error` 投影，支持多轮历史按 thread+turn/reply/call/job_started_seq/notification_state 查询与 wait 返回结构化结果）、幂等键 `(bot_id, idempotency_key)` 与 `idempotency_conflict`；对齐 opencode 最新实现模型——仅 `fake_shell`/`fake_subagent` 为可后台工具（前台阻塞无隐式等待超时、显式 wait 可设 timeout_ms、`background:true` 立即 running、`thread.background` 可转后台），普通工具（`fake_echo`/`lookup`、`fake_gate`）为 Step 内并发工具执行；**提供模型可调用 `wait` 工具（Agos 扩展，等待当前线程后台任务、仅创建者父线程可等待自己的子线程、共享父子等待边与引用计数、超时只结束本次等待不取消任务/不转后台、结果消费抑制重复合成通知，错误/中断事件语义见 tools.md），仍不提供 cancel/status 工具**；M2 至多一次恢复（过期未完成/中断/终止统一 `cancelled` 不重执行，终态复用，Job 不重跑、重启恢复 synthetic 取消通知 `wake=false` 且 notification ID 幂等；用户 interrupt 同步关闭的 Job 不投递 synthetic 通知）；`wait`/工具结果先提交事务再返回、同刻终态与超时先查终态；ModelDriver 收到取消尽快返回，槽位只在驱动/工作线程实际返回后幂等释放，迟到结果/事件丢弃不写库，驱动无持久化；`ToolInvoker`/`ToolIdempotencyGuard` 端口与 fake 工具测试支持；`fake_subagent` 可选 fork 模式，M2 不提供公开 fork RPC；不创建 `agos-tools`/`agos-mcp`、不做真实编辑/shell/MCP/权限/workspace/完整工具循环（M4）。
- **Fork 语义与前缀缓存**：fork 完整拷贝源线程已确定历史（含工具调用/结果、完成消息、已完成的上下文压缩摘要；待交付 inbox 不复制、fork 的待交付 inbox 为空；已交付 inbox 复制保留 `item_type` 且可仅凭事件日志判定 user/synthetic），前缀保持契约（复制前缀模型投影与 source fork 时点一致、新增取消结果/fork 提示仅末尾追加、`thread.forked` 不渲染模型消息），运行中工具尾部补 `tool.call.failed(cancelled)`/错误结果、未完成 turn/step 收尾不重跑，`thread.forked` 记录 source/边界与复制历史引用源后台任务状态快照（无 output），fork 在事务内读取源线程同一提交点历史快照（并发写不混入），复制事件带 `copied_from` 来源标记且不进活跃 ledger/幂等索引、可重建；fork 提示为合成消息（source=system/provenance=system/wake=false）说明任务归源线程/不复制/不通知 fork，fork 活跃后台 ledger 为空，源线程通知只回源线程，不复制源线程子线程且历史子线程引用不可继续，Bot 记忆不受/不复制/不修改；fork 出来的 Thread 是完整普通 Thread（可再被 fork/作为普通线程使用，无 fork-of-fork 专门规则/测试）；当前完整复制历史较重，后续迭代再优化为更轻量的 fork（类似 OS fork），不是 M2 当前实现要求。
- **验收**：M2 相关 `INV-SCHED-1..5`、`INV-THREAD-5/6/9`、`INV-PERSIST-3/4/5`、`INV-TOOL-1` 的 M2 范围有真实测试引用；`python3 scripts/check_docs.py` 无新增 error 且 M2 范围 warning 清零；重启/SIGKILL 恢复（含后台 Job 异常重启矩阵、子线程不恢复执行、10 次恢复上限、interrupt 返回后立即崩溃重启不自动恢复且 pending inbox 保留/新 send 可重启）、多 Thread 并发槽位、优先级与继承、生命周期级联/中断同步持久化与异步取消/转后台、inbox steer/queue 与控制、send conflict、fake 工具/Job 幂等、`wait` 工具（成功/错误/已终态/所有权与父线程限制/非法 timeout/等待超时/共享等待边引用计数与优先级提升还原/通知防重复/中断与终止事件语义/`result_json` 重建）测试通过；所有改变持久状态响应先提交事务后返回、返回后立即强杀重启状态一致、并发/同刻事件按提交顺序确定、thread.background 转换窗口无半转换、wait 等待边/完成/优先级原子处理无残留/泄漏、ModelDriver 取消/阻塞 fake 驱动实际返回后槽位不超卖/迟到结果不写库、错误注入仅尾部不改写旧前缀/fork 前缀缓存与重放一致测试通过；调度核心无 I/O 阻塞守卫（manifest 依赖边界、纯策略单测无真实 I/O/睡眠/线程且不带真实定时线程、命令处理无阻塞调用 code review、全局唯一时间事件触发线程可控时钟/真实线程到点投递与取消不触发、内核集成测试模型工作线程阻塞下调度命令/槽位分配/取消事件不阻塞）通过；mock 与注入时钟/ID 保证确定性；真实工具/权限/workspace/MCP 明确仍属 M4。

crate 划分、依赖边界、分阶段创建计划与测试布局统一见 [`architecture/repository.md`](architecture/repository.md)，本文不复述。
