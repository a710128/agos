# 工具、Job 与等待

状态：accepted（2027-01-01）

## 范围

负责：

- 工具表面 `ToolSpec`/`ToolPolicy`、注册/派发、单一 owner 映射、`ToolIdempotencyGuard`/只读 ledger 适配器边界。
- Job（后台任务）、`wait`、subagent、`thread.background` 的工具侧语义、通知归属与幂等守卫。
- Waitability 抽象（不持久化、当前注册表分类）、工具失效注记 `<agos_tool_unavailable>`。
- fake 工具边界（仅 `test-support` feature）与 memory 只读工具接入方式。

不负责：

- 工具调用事件/payload 与 `tool_calls`/`background_jobs` 投影重建（见 [`persistence.md`](persistence.md)）。
- wait 的等待边/优先级/取消调度效果（见 [`scheduler.md`](scheduler.md)）。
- 记忆只读工具的具体参数/结果（见 [`memory-retrieval.md`](memory-retrieval.md)）、Thread hook 执行点（见 [`threads.md`](threads.md)）。
- 模型投影整体规则（见 [`models.md`](models.md)）、协议方法（见 [`protocol.md`](protocol.md)）。

## 工具表面与派发

- `ToolSpec{name, description, parameters, waitability}`；`waitability` 为 `Waitable | NonWaitable`，**不持久化**，每次按当前注册表分类（`ToolRuntime::waitability`/`update_waitability`）；同名分类变化只影响后续请求，不迁移/取消已有 Job。
- `ToolPolicy{All, Allow(BTreeSet<ToolName>), None}` 是派发授权策略，不裁剪模型可见工具：`ToolSource::specs` 按 Bot/组合根单一注册表返回全部工具（名字/描述/schema/顺序），源 Thread 与各 fork（含 recall/collector）可见 tools 字节一致；受限线程只在共享前缀之后的尾部注入 `<agos_tool_permissions>` 提示列出允许/禁止工具名。派发层在 owner 调用前拦截禁止调用：不执行工具/不产生副作用/不启 Job/不进入幂等 guard，直接返回 `is_error=true` canonical ToolResult（明确当前允许/禁止清单，Thread 继续运行）；允许工具正常执行；允许但未注册返回 `unknown_tool`。`ToolRuntime::dispatch` 对直接调用方同样先做策略检查（返回 `tool_not_allowed`），Thread 路径由 Thread 拦截。
- **单一 owner 映射**：`tool_name → entry`；重名首者生效并记录诊断。`ToolRuntime` 是 tools bundle 内唯一真相，`ToolSource::specs`/`start`/`dispatch`/失效注记扫描使用同一映射；kernel 的 composite `ToolSource` 只按 bundle 注册序做跨 source 首者合并并记录同一规则诊断，不维护第二份 tools 内名字表。
- 派发：`ToolRuntime::dispatch(call, task, env, options)` 接受注入的 `DispatchEnv{host?, hook_host?, executor?, thread_service?}`；同一 Step 内多个工具调用由 Thread 在共享执行池并行调用，工具阶段不占模型槽。`ToolSource::start` 等价于无线程 host 的默认 dispatch（兼容旧调用）。
- 参数校验：`ToolSpec.parameters` 支持 JSON schema 子集 `type`（字符串或数组）、`required`、`properties`、`additionalProperties`（存在对象关键字时默认 `false`，未知参数拒绝）、`items`、`enum`、`minimum`、`maximum`；`Null` schema 不约束（兼容旧工具）。模型投影经 `agos-model::tool_schema_from_domain` 把 domain `JsonValue` 转成真实 JSON schema（`Null` 归一为 `{"type":"object","properties":{}}`），`ToolDefinition.parameters` 不再为 `null`；按 Bot 单一注册表（不受 `ToolPolicy` 过滤）构建。校验失败作为模型可见工具错误返回，不使 Thread 崩溃。
- 稳定错误码（`agos_tools::codes`）：`unknown_tool`、`tool_not_allowed`、`invalid_arguments`、`missing_argument`、`invalid_argument_type`、`unknown_argument`、`idempotency_conflict`、`not_backgroundable`、`job_type_missing`、`job_not_found`、`wait_rejected`、`cancelled`、`tool_panic`、`spawn_failed`、`subagent_unavailable`、`subagent_spawn_failed`、`subagent_failed`、`fake_shell_failed`。工具失败返回错误结果/错误，`ToolExecution.is_error` 仍表示模型可见错误结果。
- 工具实现：兼容 `ToolHandler` 闭包；新实现实现 `ToolInvoker`（`prepare` 可在 `job.started` 前创建 subagent 子线程；`invoke` 接收 `ToolCallContext`）。上下文含 `bot_id`/`thread_id`/`task_tag`/`tool_policy`/`request`（调用 id、attempt）/`waitability`/`job_type`/`background`/`job_id`/`cancellation`/`host`/`hook_host`/只读 `ToolThreadService`/`ids`；`bind_child_thread` 可回填子线程。派发与 `prepare`/`invoke` 均用 panic 隔离，panic 返回 `tool_panic` 或使 Job 以错误结束，不崩 Thread。
- 幂等：键 `(bot_id, idempotency_key)`；`ToolIdempotencyGuard::{lookup, record}` 与只读 `HookLedgerSource::load_rows(bot, thread, extension)`（opaque `HookLedgerRow{extension, key, payload}`）由组合根用 storage 适配后注入，`agos-tools` 不接触 storage 类型/SQL。同键同工具同规范参数（JSON 规范文本）返回缓存结果（含缓存错误），不同工具/参数返回 `idempotency_conflict`。默认 `ToolRuntime::new()` 使用内存 guard，组合根用 `with_ports`/`with_guard` 注入持久适配器；`MemoryIdempotencyGuard`/`MemoryHookLedger` 供测试。工具只读服务经组合根注入适配器；memory 的只读工具是 `agos-bot` 自己的 `ToolSource`，闭包捕获 Store 快照（见 [`memory-retrieval.md`](memory-retrieval.md)）。主模型与内部任务都没有任何记忆写工具。

## Job、wait 与 subagent

- **显式 Job 类型声明**：`Waitable` 工具必须在注册时显式声明 `JobType`：`register_waitable(spec, invoker, job_type)` 或 `ToolInvoker::job_type()` 能力返回 `Some(job_type)`；`ToolPreparation.job_type` 可按调用覆盖。禁止按工具名子串猜测类型；缺少声明的 `Waitable` 注册被拒绝并记诊断（运行期缺失返回 `job_type_missing`），非 `Waitable` 不能声明 Job 类型。
- **Job 身份与事件**：Job id 复用起源 `call_id`（`call_<uuidv7>`）。`ToolEngine` 产生有序 `ToolEmission`（`Event{bot_id, thread_id, payload}` 或 `Notification{bot_id, thread_id, item}`），由组合根注入 `ToolEngineSink` 同步 O(1) 入队，或从 `take_emissions()` 取出；Thread/kernel 负责发布持久事件/入队 inbox。引擎产生 `job.started`、`job.backgrounded`、`job.completed`、`job.wait_consumed`、wait 消费时的 `inbox.cancelled(wait_consumed)` 与合成通知。
- 只有 `Waitable` 工具可后台：`DispatchOptions.background` 或输入对象 `background:true`（schema 需允许）使调用立即以成功结果 `status="running"`（`result` JSON 同形）返回；`NonWaitable` 请求后台返回 `not_backgroundable`。普通工具在 Step 内完成；前台 `Waitable` 调用同样走 Job 记录（无通知），完成后返回结果。
- 后台执行在注入的 `ToolExecutor`（`HookHost::spawn_blocking`、`ThreadHost::spawn_blocking` 或默认 `ThreadExecutor`）上运行，不占模型槽；`job.started{background:true}` 必须带 `notification_id`。取消/中断/终止通过协作取消令牌收敛，终态 Job 忽略迟到/重复完成（不重跑、不重复追加事件/通知）。
- 通知只归所属线程：Job 完成/失败/取消经合成 inbox 通知 `thread_id`（`ItemType::Synthetic`、默认 `Delivery::Steer`、`wake=true`、`metadata{notice,job_id,status}`）；恢复/关闭取消通知 `wake=false`；fork 不继承源 Job 通知。`ToolEngine::mark_notification_delivered` 记录已投递。
- `thread.background`：`ToolRuntime::background_thread(thread_id)`/`ToolEngine::background_thread` 把该线程当前阻塞的前台 Job 转后台观察（不取消工作），分配 `notification_id`、发 `job.backgrounded`，原前台调用返回 `status="running"`；无匹配返回空列表且无事件；已转后台/终态 Job 不再转换。
- `wait` 工具（`register_wait_tool` 注册，name=`wait`，`NonWaitable`；schema `{job_id?|child_thread_id?, timeout_ms?}` 恰一目标）：只等待当前 Thread 自己的 Job 或创建者父线程等待自己的 subagent 子线程；跨线程/兄弟/祖父/fork/非创建者返回 `wait_rejected`，不建等待边、不泄露状态、不改通知。Job 等待状态 `ok|error|running|timeout`；子线程等待通过 `ThreadHost::begin_wait/end_wait` 建/释放等待边（`begin_wait` 拒绝时无等待边/无 `end_wait`）。`timeout_ms` 到期只结束本次等待，不取消任务、不转后台、不消费结果；同刻终态与超时先检查终态。等待成功消费结果时仅对 `pending`/`admitted` 通知置 `notification_state=consumed_by_wait`，抑制/取消重复合成通知（已 admitted 的通知发 `inbox.cancelled(wait_consumed)` 且在 `job.wait_consumed` 之后），并发等待共享结果且 `job.wait_consumed`/通知只处理一次（`wait_call_ids` 排序去重）；已 `delivered` 通知不再被 wait 消费或取消，wait 仅返回共享结果且不产生 `job.wait_consumed`。
- subagent：`register_subagent_tool` 通过 `HookHost::spawn_task_thread(TaskSpec{Fresh, Ephemeral, BotRootDetached, tool_policy 继承源})` 创建独立 Fresh 子线程（非 ForkFrom、不继承源前缀），登记 `SubagentInfo{child_thread_id,parent_thread_id,bot_id,job_id,status,...}`；kernel 在子线程结算时调用 `complete_subagent_for_kernel`/`ToolEngine::complete_subagent_child` 交付 `Completed|Failed|Cancelled`，等待工具侧 handler 返回并完成 Job。子线程重启不自动恢复，未完成工作统一 cancelled；权属与级联见 [`kernel.md`](kernel.md)、[`threads.md`](threads.md)。`fake_subagent` 提供脚本化完成/失败/阻塞/取消控制器并走同一引擎/通知/等待边。
- 恢复 at-most-once：`plan_tool_recovery(open_tools, jobs)` 计算未终态工具/Job 取消（通知 `wake=false`）与终态复用清单；`ToolEngine::apply_recovery(bot, thread, jobs, open_tools)` 将恢复事实同步为内存状态（运行中 → cancelled、已终态复用，不重跑、不追加事件）；`apply_recovery_with_notification_states` 可传入精确通知状态重建 `Delivered`/`ConsumedByWait` 等，未提供时 `notification_active=true` 重建为 `Pending` 并保留 wake=false 可重入队 item（`notification(id).item`），`notification_active=false` 的终态重建为 `Delivered`、运行中取消重建为 `Cancelled`。恢复后的 `Pending` 通知经 kernel 重新入队/投递后可调用 `mark_notification_admitted`（`Pending → Admitted`）或 `mark_notification_delivered`（`Pending|Admitted → Delivered`）确认，确认后按 retention 可回收，避免永久 Pending 泄漏；实时取消用 `cancel_thread_jobs(..., wake=false)`（幂等、迟到结果丢弃）。`ExtensionRuntime::restore_thread` 读取组合根注入的 storage `HookLedgerSource` 合成的 `kind=job`/`kind=tool` 行（含持久 `notification_state`、`output` 与 open tools）调用 `apply_recovery_with_notification_states`：已终态但通知 `pending` 的重建 item 保留 persisted output 文本并经 `HookHost::wake_thread` 入队并 `mark_notification_admitted`；运行中 Job 由 Thread 恢复补 `wake=false` 取消通知并确认准入；`LifecycleObserver::on_inbox_delivered` 将投递的 synthetic 通知标 `delivered`。过期未完成 Job 的持久取消/补通知由 Thread 恢复负责（见 [`persistence.md`](persistence.md)）。
- 组合根接线（`agos-server`）：`ToolRuntime::with_ports(storage Guard/Ledger, ...)` + `DispatchEnv{host, hook_host, thread_service}`；`ToolRuntime` 自行实现 `ContextHook`/`LifecycleObserver`/`ExtensionRuntime`/`ToolSource`，按 tools → memory 注册进 `KernelHooks`。`ToolKernelSink`（server）将 `ToolEmission::Event` 经 `HookHost::publish_extension_event` 提交目标线程 lane 封 own 段（FIFO 与工具步骤一致），`Notification` 经 `HookHost::wake_thread` 入 synthetic inbox 并 `mark_notification_admitted`；`on_inbox_delivered` 确认 `delivered`；`on_turn_settled`/`on_thread_closed` 对运行中的 subagent child 调用 `complete_subagent_child` 交付完成/失败/取消结果；`interrupt`/`terminate`/`delete`/`retire` 调 `cancel_thread_work` 协作取消；`thread.background` 调 `background_thread`。真实 `subagent` 工具 `prepare` 以 Fresh Ephemeral BotRootDetached（非 fork）创建 child（`hint=None`，无 init hint 重复）后以单条 prompt synthetic inbox 消息唤醒子线程（prompt 在子线程模型输入中只出现一次）；生产组合根注册 `wait`/`subagent` 内置工具，测试经 builder 在默认工具前注入 fake/world 工具。

## 有界保留（Retention）

- `RetentionPolicy{max_terminal_jobs, max_notifications, max_terminal_subagents}`（默认每类 1024）限制终态记录保留量；`ToolEngine::with_retention`/`set_retention` 配置，`prune_retention` 可显式执行并返回 `RetentionReport`。每次终态转移、通知确认及 wait 退出时自动 prune：超过上限时按创建/id 顺序回收最老可回收记录。
- 必须保留（不可回收）直到条件满足：运行中 Job/子 agent；任何仍有活动 waiter（`waiters` 或进行中 wait 调用）的记录；通知状态为 `pending`/`admitted` 的记录；关联子 agent 尚未终态或仍有 waiter 的 Job；关联 Job 仍运行或通知未解决的子 agent。已终态且无 waiter、通知为 `none`/`delivered`/`cancelled`/`consumed_by_wait` 的记录才可回收；回收后旧 `job`/`subagent`/`notification` 查询返回 `None`，对应 wait 返回 `job_not_found`/`wait_rejected`，幂等结果由 guard 缓存保留，恢复不依赖已回收记录。测试用较小的上限证明长期大量 Job 后 Job/通知/subagent 计数有界且 wait 结果、通知确认与恢复语义不丢失。

## Waitability 与工具失效注记

- Waitability 不持久化：`tool.call.started`/`tool_calls`/Job 事件无 waitability 字段；恢复/fork 未终态一律取消不重跑，已终态历史不改写；同名分类变化不迁移/取消已有 Job。
- 工具失效注记：`collect_tool_references(history)` 扫描逻辑历史（含共享 fork 前缀）中的 `tool_call` 消息块、工具结果消息/provenance、`tool.call.started`、`job.started` 引用；入口 `tool_unavailable_notice(references_or_history, is_available)`、`tool_unavailable_notice_for_history`、`tool_unavailable_notice_with_extra(history, snapshot/fork-prefix refs)`、`restored_tool_references(open_tools, jobs)` 与 `ToolRuntime` 的 `ContextHook::on_wake` 返回确定性 `Notice`（marker `<agos_tool_unavailable>`、provenance `system`），按缺失工具名排序去重并列出稳定来源引用。每请求按当前注册表重算，不写 canonical/事件、不改旧前缀，fork 只追加不写源；无缺失返回 `None`；同名分类变化不触发；与 `<agos_error_context>` 独立并存。组合根顺序 tools context hook 先于 memory context hook，notice 位于 canonical 之后且 `<agos_memory_context>` 恒为最后 TailBlock；server e2e 验证重启/恢复/fork 后旧工具缺失仍正确计算注记且历史逐字节不变。

## Fake 工具与 feature 边界

- fake 工具只在 `test-support` feature 或 crate 测试构建编译（`src/fakes.rs` 及子模块），生产默认注册表为空、不含 fake。`fake_echo`（schema 校验 `text` 必填）、`FakeGate`（`wait_entered`/`release_one`/`release_all`/`close`，统计 `max_concurrent`）、`FakeShell`（`Waitable`/`JobType::Shell`；`schedule_complete/fail/block/cancel` 与 `release_next/fail_next/cancel_next/release_all/cancel_all`，条件变量/协作取消控制，无 sleep；`wait_entered/wait_cancelled/wait_idle` 与计数）、`FakeSubagent`（`Waitable`/`JobType::Subagent`；`schedule_complete/fail/block/cancel`、`complete/fail/cancel(child)`、`wait_children`/`child_ids`）与 `FakeHost`（记录等待边/通知/子线程创建，可拒绝 wait 或关闭 spawn）、`CollectingSink`。注册 helper `register_fake_echo`/`register_fake_shell`/`register_fake_subagent`/`register_wait_tool`/`register_subagent_tool` 供测试与 kernel 集成测试使用；fake 不执行真实 shell/网络/文件系统操作。

## 约束

本文件不定义新的 `INV-*` 前缀（领域归类见 [`repository.md`](repository.md)）。硬约束由以下编号覆盖：

- 单一 owner 映射、可见 tools 不受策略过滤与派发授权/尾部权限提示：`INV-KER-4`（[`kernel.md`](kernel.md)）。
- hook 执行与组合根顺序（tools → memory）：`INV-KER-3`、`INV-KER-2`。
- 工具调用事件无 waitability 字段：`INV-DOM-4`（[`persistence.md`](persistence.md)）。
- 工具/Job 恢复 at-most-once 与未终态清理：`INV-PERS-8`（[`persistence.md`](persistence.md)）。
- 跨线程 wait 拒绝与通知只归所属线程属于本节冻结行为，由测试直接覆盖。
- 取消后迟到结果丢弃：`INV-MOD-4`（[`models.md`](models.md)）。

## 实现入口

- `agos-tools`（`Spec: docs/architecture/tools.md`）：`runtime`（注册/上下文/策略/校验/派发/幂等/panic 隔离）、`engine`/`job_types`（Job/通知/wait/subagent 状态与排放）、`wait`/`subagent`（内置工具）、`schema`、`idempotency`（guard/只读 ledger 端口与内存实现）、`recovery`、`unavailable`、`extension`（`ContextHook`/`LifecycleObserver`/`ExtensionRuntime` 适配）、`fakes`（`test-support`）。生产默认注册表为空；S6b 由 server 组合根注入 storage 适配器、`DispatchEnv`、`ToolKernelSink` 并注册内置 wait/subagent。

## 待定问题

无。
