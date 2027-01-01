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

- `ToolSpec{name, description, parameters, waitability}`；`waitability` 为 `Waitable | NonWaitable`，**不持久化**，每次按当前注册表分类。
- `ToolPolicy{All, Allow(BTreeSet<ToolName>), None}` 在 specs 与 dispatch 同源过滤：允许列表决定模型可见工具与实际可派发工具，二者不可能漂移。
- **单一 owner 映射**：`tool_name → hook`；重名首者生效并记录诊断。specs、dispatch、未知工具错误与工具失效注记扫描使用同一映射；同名分类变化只影响后续请求，不迁移/取消已有 Job。
- 派发：同一 Step 内多个工具调用在共享执行池并行执行（不占模型槽）；工具结果写回为独立 canonical Message（见 [`threads.md`](threads.md)）。工具失败只作为工具结果/错误反馈，不使 Thread 崩溃、不丢输入。
- 幂等：工具调用键 `(bot_id, idempotency_key)`，同键同规范参数返回缓存结果，不同参数报 `idempotency_conflict`；`ToolIdempotencyGuard` 与只读 `HookLedgerSource` 由 server 组合根用 storage 实现适配后注入，`agos-tools` 不接触 storage 类型/SQL。
- 工具只读服务经组合根注入适配器；memory 的只读工具是 `agos-bot` 自己的 `ToolSource`，闭包捕获 Store 快照（见 [`memory-retrieval.md`](memory-retrieval.md)）。主模型与内部任务都没有任何记忆写工具。
- fake 工具（`fake_echo`、`fake_gate`、`fake_shell`、`fake_subagent` 等）只在 `test-support` feature 编译；生产默认工具注册表为空、不编译 fake。
- S1 最小壳：`ToolRuntime` 是唯一 owner 映射（`BTreeMap<ToolName, entry>` + 注册序 + 重名首者诊断 `diagnostics`），`ToolSource::specs` 与 `start` 对同一映射应用 `TaskPolicy` 过滤并返回同一错误码（`tool_not_allowed`/`unknown_tool`）；`test-support`（或 crate 测试构建）提供 `fake_echo`（回显输入文本）与 `FakeGate`（`wait_entered`/`release_one`/`release_all`/`close`，统计 `max_concurrent` 供并发/取消测试）。Job/wait/subagent 语义留 S6。`ToolRuntime`/Thread 目前把 `ToolSpec.parameters: JsonValue` 以 null schema 传给 `ToolDefinition`（thread 不依赖 serde_json）；由 S6 负责在模型层做 JsonValue→模型参数 schema 转换，S6 前不得接真实驱动并宣称完整工具 schema 支持（见 `models.md`）。

## Job、wait 与 subagent

- 后台任务 Job 身份复用起源 `call_id`（`call_<uuidv7>`）；只有显式可后台工具（如 fake shell/subagent）可 `background:true` 后台运行或被 `thread.background` 转为后台观察；普通工具在 Step 内完成。
- 通知只归所属线程：Job 完成/失败/取消经 synthetic inbox 通知所属线程（默认 steer/wake；重启取消通知 `wake=false`）；fork 不继承源 Job 通知；`thread.background` 转后台后子线程/Job 继续运行，原前台调用以成功结果 `status="running"` 返回并注册合成通知。
- `wait` 工具只等待当前 Thread 自己的后台任务；只有创建者父线程可等待自己的子线程（兄弟/祖父/fork/其他线程拒绝且不建等待边、不泄露状态）。等待成功取得结果时抑制/取消重复合成通知（`notification_state=consumed_by_wait`），并发等待共享结果且通知只处理一次。`timeout_ms` 到期只结束本次等待、不取消任务、不转后台、不消费结果；同刻任务终态与超时先检查终态不误报/不丢结果。
- `thread.background`（协议方法）把当前阻塞该 Thread 的前台可后台工具转后台观察：无阻塞前台 Job 返回空列表且无事件；已转后台调用不占模型槽；等待引用移除/优先级还原由调度核心串行处理（见 [`scheduler.md`](scheduler.md)）。
- subagent：运行在子线程上的代理执行单元（fake 提供测试版本）；子线程重启不自动恢复，未完成工作统一清理为 cancelled；权属与级联见 [`kernel.md`](kernel.md)、[`threads.md`](threads.md)。
- 恢复 at-most-once：未终态工具/Job 统一清理为 cancelled，不重跑；终态复用，不重复追加事件；过期未完成 Job 取消并按通知矩阵补/不补通知（见 [`persistence.md`](persistence.md)）。

## Waitability 与工具失效注记

- Waitability 不持久化：`tool.call.started`/`tool_calls` 无 waitability 字段；恢复/fork 未终态一律取消不重跑，已终态历史不改写。
- 工具失效注记：当已持久历史（含 fork 前缀/Job 事实）引用的工具名在当前注册表中缺失/改名时，模型投影在全部 canonical 消息投影之后输出确定性 `Notice`（稳定标记 `<agos_tool_unavailable>`，provenance `system`），列出缺失工具名与来源引用；排序去重、幂等、每请求按当前注册表重算。
- 注记只存在于模型投影尾部：不写 canonical history、不写事件、不改旧前缀；fork 的注记只追加在共享前缀之后且不写源 Thread；重启/压缩后按已持久记录重新检测。同名分类变化不触发注记，已有 Job 不迁移/取消。
- 注记与错误上下文注记（`<agos_error_context>`）独立并存；无缺失工具时不输出。

## 约束

本文件不定义新的 `INV-*` 前缀（领域归类见 [`repository.md`](repository.md)）。硬约束由以下编号覆盖：

- 单一 owner 映射与 specs/dispatch 同源过滤：`INV-KER-4`（[`kernel.md`](kernel.md)）。
- hook 执行与组合根顺序（tools → memory）：`INV-KER-3`、`INV-KER-2`。
- 工具调用事件无 waitability 字段：`INV-DOM-4`（[`persistence.md`](persistence.md)）。
- 工具/Job 恢复 at-most-once 与未终态清理：`INV-PERS-8`（[`persistence.md`](persistence.md)）。
- 跨线程 wait 拒绝与通知只归所属线程属于本节冻结行为，由测试直接覆盖。
- 取消后迟到结果丢弃：`INV-MOD-4`（[`models.md`](models.md)）。

## 实现入口

- `agos-tools`（`Spec: docs/architecture/tools.md`）：工具注册/派发/幂等守卫/Job/wait/subagent/policy 过滤/fake（`test-support`）。
- 骨架阶段仅模块占位；实现按 roadmap S1/S3/S6 落地。

## 待定问题

无。
