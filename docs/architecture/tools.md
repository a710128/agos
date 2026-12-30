# 工具与 MCP

状态：accepted（2026-12-29）

## 范围

负责：Thread 通用工具调用抽象（`ToolWaitability`/`ToolSpec`/通用生命周期/hook）、`agos-tools` 扩展包边界与实现归属、工具执行模型与 Step 内并发、可后台工具与 Job 运行时、`wait`/subagent 工具契约、M2 fake 工具契约、waitability 按当前注册表名字匹配（不持久化）与重启/工具变化处理、工具调用身份与幂等键、工具/Job 事件与恢复策略、工具来源与 MCP client、v0 权限边界、M4 真实工具参考事实。

不负责：事件 payload/信封 schema 与存储投影（见 [`persistence.md`](persistence.md)）、协议工具事件/inbox 交付 wire DTO（见 [`protocol.md`](protocol.md)）、内部 `ContentBlock::ToolCall`/`ToolResult` 与 synthetic 消息格式（见 [`threads.md`](threads.md)）、模型侧工具 schema 转换（见 [`models.md`](models.md)）、记忆隔离规则（见 [`memory-store.md`](memory-store.md)）、Thread 状态机与 hook 注册机制本体（见 [`threads.md`](threads.md)）。

## Thread 抽象与 `agos-tools` 归属

- **`agos-thread` 只保留抽象**：`ToolWaitability { Waitable, NonWaitable }`、`ToolSpec { name, description?, parameters, waitability }`、通用 `ToolCallRecord`（`call_id`/turn/`reply_message_id`/`tool_name`/input/`idempotency_key`/通用状态 `Started|Completed|Failed`；**不含 waitability 字段**）、通用 `tool.call.*` 生命周期与消息/事件管理、通用依赖等待接口（hook 请求时转调 `SchedulerApi` 的等待命令）、hook 调用点。`agos-thread` 不认识 memory 术语或具体工具名（`fake_*`/`wait`/`shell`/`subagent`/MCP/记忆工具等均由扩展包与归属文档定义），不解释 Job/后台/子线程业务语义。
- **`agos-tools` 是 Thread 的扩展包（WP-S4 已落地）**（依赖方向见 [`repository.md`](repository.md)）：实现 `ToolHook`/`LifecycleHook` 及 fork/compact 相关 `ContextHook` 扩展端口，由 kernel 按固定顺序注入；模块划分：
  - `tools/`：工具注册表、`ToolSpec`/waitability 声明、模型工具定义的中性 JSON schema、执行端口（`ToolInvoker` 等）、执行结果归类、幂等守卫与通用 `tool.call.*` 事件生成、非 waitable 工具 Step 内并发执行；
  - `jobs/`：waitable 工具 Job 运行时（`job_id=call_id`）、`job.started/backgrounded/completed/wait_consumed` 语义、后台转换、超时、通知 ID/抑制、活跃 Job 查询（经注入只读 ledger 端口）；
  - `wait/`：计算型 `wait` 工具（非 waitable 但属工具扩展）的校验/所有权/结果/超时语义；`subagent/`：subagent 工具契约（经 `HookHost::create_child_thread/fork_thread` 创建/继续/fork 子线程；父子等待引用；结果通知；重启不恢复）；`fake/`：`fake_echo`/`lookup`/`gate`/`shell`/`subagent`、可控 gate/Job、`FakeToolController`（`test-support` feature 或 dev-only，生产默认不编译/不暴露）；`mcp/`：M4 通过 `agos-mcp` 实现工具来源/执行器（wire 类型只在 `agos-mcp`）。
  - 依赖只允许 `agos-domain`/`agos-thread`/`agos-scheduler`/`agos-model`/`serde_json`（可选 `serde`）；不依赖 storage/kernel/server/protocol/rig/tokio；异步执行经 `TaskExecutor`/`HookHost` 端口，不创建 OS 线程/真实时钟/sleep。
- **kernel 不承载工具逻辑**：只装配 `agos-tools` hooks（固定顺序：context → tool → lifecycle）、实现 `HookHost`（线程路由/命令目标、共享执行池、定时器、子线程工厂、只读 ledger 查询端口→storage 查询、clock/ids），并在 `tools_host` 提供只读 storage 幂等/ledger 适配给 `agos-tools` 端口；`agos-kernel` 的 `test-support` feature 仅在测试构建启用 `agos-tools/test-support`，生产默认构建不编译/不暴露 fake 工具与 fake controller；storage 只做事件校验/投影与只读查询（见 [`persistence.md`](persistence.md)）。
- **记忆工具归属**：记忆读写/检索工具归 `agos-bot` memory 模块（M3）作为 `ToolHook`/工具定义注入，按 Bot 身份强制隔离（`INV-TOOL-2`）；Thread 只按通用工具调用处理。

## 工具执行模型与 opencode 最新实现对齐

- **只有显式标记为可后台（waitable）的工具使用后台 Job 模型**（对齐 opencode 最新实现）：M2 fake 工具中仅 `fake_shell`、`fake_subagent` 是可后台工具；`fake_echo`/`lookup`、`fake_gate`、`wait` 等普通工具作为 **Step 内并发工具执行**，不经过 Job。不是所有 tool call 都是后台任务。
- 模型响应产生工具调用意图后，Thread 在同一状态转换中发布 `model.responded`+assistant reply `message.appended`+全部 `tool.call.started`（固定 `call_id`/`idempotency_key`，同批），随后由 `ToolHook::start_tool_calls` 触发执行；普通工具在当前 Step 内并行启动执行（并发上限配置属 `Q-TOOL-2`，M2 fake 可确定性并行或串行）；Step 等待全部本地工具终态并分别发布终态。**事件发布后立即继续，不等待 storage 落盘**；storage 异步尽力持久化（尾部丢失可接受）。
- 可后台工具（`fake_shell`/`fake_subagent`）：默认**前台阻塞等待**（等价 opencode 最新实现 `jobs.block`，**没有隐式等待超时**；只有显式 `wait` 支持可选 `timeout_ms`）：前台 `fake_subagent` 阻塞等待子线程时父 Thread 阶段为 `WaitingChild`（建立/加入按 `(parent_thread_id, child_thread_id)` 唯一的等待边与 `wait_call_ids` 引用、子线程继承优先级、不占模型槽；只有该边最后一个等待引用结束才移除边并还原优先级）；前台 `fake_shell` 阻塞等待 Job 属于 `RunningTools`（不占模型槽）；同一 Step 同时存在前台子线程等待与其他工具时按 [`scheduler.md`](scheduler.md) 的阶段优先级规则为 `WaitingChild`。`background:true` 启动后立即返回 `status:"running"` 工具结果并注册完成通知；用户可通过 `v0.thread.background` 把正在阻塞的前台 Job 转后台观察（工具调用以成功工具结果 `status:"running"`（已转后台）完成；解除该前台调用的等待边引用，无其他引用时移除等待边/退出 `WaitingChild` 并还原子线程优先级，注册通知）。M2 提供模型可调用的 `wait` 工具（Agos 在 opencode 最新实现之上的明确扩展；opencode 最新实现没有模型 wait 工具），仍不提供 cancel/status 工具；`wait` 是普通非可后台工具，只等待当前 Thread 自己拥有的后台任务、只有创建者父线程能等待自己的子线程，不取消任务，不能对 `wait` 自身调用 wait（见下文）。
- Job 完成/失败/取消反馈：Thread 发布持久**合成 inbox 项**（默认 `delivery="steer"`、`wake=true`；重启恢复相关取消通知使用 `wake=false`；用户 interrupt 与生命周期强制终止同步关闭的 Job 不投递 synthetic 通知），经 inbox 交付插入可见 canonical 消息并投影为模型用户角色，保留非用户 `source`/`provenance` 与确定性 `<shell ...>`/`<subagent ...>` 标记（见 [`threads.md`](threads.md)）。**没有“等待超时转后台并返回 timeout 结果”的语义**；`timeout` 是**执行超时**（见下文 fake_shell）；显式 `wait` 的 `timeout_ms` 到期只结束该次等待并返回成功工具结果，不取消任务也不转后台。
- 工具执行不持有模型并发槽（`INV-SCHED-2`）；`RunningTools`/WaitingChild/后台 Job 不占槽，期间其他模型请求可使用槽位；同一 Thread 同一时刻只跑一个 turn/命令，不同 Thread 并行，Step 内工具调用并行（见 [`threads.md`](threads.md) 的并发模型）。
- 工具失败语义对齐 opencode 最新实现：工具级失败（ToolFailure）、未知工具、参数/输入校验错误、执行异常/执行缺陷都作为**模型可见的工具失败结果**给模型，模型继续、不杀 Thread（opencode 最新实现的 permission decline 中断整个 Step/drain 属权限模型，M4 引入；M2 无权限拒绝）。每个 `call_id` 至多一个终态事件；迟到的取消/租约结果丢弃。
- **Agos 扩展（与 opencode 最新实现差异）**：保留独立工具调用事件命名/wire 事件、`call_<uuidv7>` 规范 ID + 可选 `provider_call_id`、`idempotency_key` 与 `(bot_id, idempotency_key)` 唯一 ledger/结果缓存、`tool.call.completed(status="error")` 与 `tool.call.failed` 区分、独立 `tool` 来源工具结果 Message、Job 状态经事件日志/派生 ledger（opencode 最新实现使用独立持久键值标记）以及递归 `thread.interrupt`。opencode 最新实现的 Tool 结果内嵌 assistant content、Tool 事件身份为 `(assistantMessageID, id)`、无独立 ledger/idempotency_key。
- **阶段边界**：M2 已在 `agos-tools`（WP-S4）提供 fake 工具、Job/wait/subagent 运行时、通用工具事件/ledger/幂等守卫/协议事件（配合 `agos-thread` 通用抽象与 `agos-storage` 纯持久化），不创建真实工具执行/MCP；M4 实现真实执行器、MCP client（`agos-mcp` 接入 `tools::ToolInvoker` 端口）与完整工具循环，复用本节冻结的契约与 opencode 最新实现参考限制。剩余 `TODO(S5)` 为 `agos-bot` 最小包与所有权级联、WP4 为协议路由接线、M4 为真实工具/MCP。

## Waitability 不持久化与当前注册表匹配

- **不持久化**：工具能否等待只看**当前注册了哪些工具，按工具名匹配**；`tool.call.started` payload、`tool_calls` 投影与 Job ledger **不保存 waitability 字段**，也不要求工具定义版本化重建。Thread 通用 `ToolCallRecord` 无 waitability；waitability 只来自当前 `ToolHook::tool_specs()` 注册表。
- **已确认匹配规则（恢复/fork/compact 统一）**：
  1. 未终态工具调用（`tool_calls.status=started`）一律按过期未完成清理为 `tool.call.failed(cancelled)` + `is_error=true` 工具结果消息，**不重新执行**，不依赖 waitability；
  2. 已终态历史与已产生消息逐字节保留，不改写/重分类/回填、不补事件/终态；
  3. 需要判断活跃任务/快照/注入分类时按 `tool_name` 在当前注册表查找：命中使用当前注册表提供的 `waitability`；**匹配不到当前注册表（工具缺失/已改名）触发下方「工具失效注记」**；**同名但分类变化（Waitable↔NonWaitable）不触发失效注记**，后续快照/注入分类使用当前注册表分类，已有 Job 不迁移/不取消；
  4. 恢复后新的模型请求只暴露当前注册表的工具定义；旧工具调用对应的消息仍作为普通历史投影给模型；缺失/改名工具不进入后续活跃任务快照（`<agos_forked>`/`<agos_background_tasks>` 等），但历史与 Job ledger 事实保留、不迁移/不取消已有 Job；同名分类变化按当前分类决定后续快照/注入；不重跑、不改写旧历史、不给已终态调用补事件/终态。
- **工具失效注记（已确认规则）**：
  - **触发与扫描**：重启恢复、fork（含 fork-of-fork）、compact 及每次模型上下文装配时，按当前 `ToolHook::tool_specs()` 注册表确定性扫描该 Thread 自己的 canonical 已持久历史：包括全部 `tool.call.started`/`tool_calls`（活跃与已终态均扫描，不仅活跃调用）、`ContentBlock::ToolCall`/`ContentBlock::ToolResult` 等持久工具引用、`background_jobs.tool_name` Job 事实；fork 只扫描其复制历史；仅当前注册表按工具名不存在（缺失/改名）触发。同名工具的分类变化（Waitable↔NonWaitable）绝不触发。
  - **只读语义**：不改写 canonical history/旧前缀、不追加或修改事件/消息、不给已终态调用补事件/终态、不重跑、不迁移/取消已有 Job；历史与 Job 事实原样保留。未终态工具恢复仍按上一节一律取消不重跑。
  - **投影形态**：只在模型投影尾部输出一次确定性系统注记（位于所有 canonical 消息投影之后），不写入 canonical history/事件/已提交前缀（不新增持久化事件/字段），不是 synthetic inbox 输入、不伪装用户原文、不改写任何用户消息。`INV-THREAD-8` 的前缀稳定性约束针对 canonical 历史/已提交历史前缀；投影尾部注记每请求按当前注册表与已持久历史重新计算，可随新消息/工具注册表变化在尾部出现、移动或消失，但绝不改写 canonical 历史前缀。稳定标记与确定性紧凑 JSON（固定键顺序、确定转义，同 `<agos_error_context>` 规则）：`<agos_tool_unavailable>{"message":"Some tools referenced in conversation history are unavailable in the current tool registry and cannot be called.","tools":["old_a","old_b"]}</agos_tool_unavailable>`。`tools` 为当前注册表缺失工具名去重后按 UTF-8 字典序升序数组；`message` 为上述固定文本；无缺失工具时不输出。注记 `source/provenance=system`，置于 ModelInput 尾部系统说明（所有 canonical 消息投影之后，不注入系统提示顶部、不附着或改写用户消息原文）；`<agos_error_context>` 仍按 [`threads.md`](threads.md) 规则仅附着于对应下一条 user 消息投影尾部，两者独立、可同时存在；与错误上下文区别：失效注记由已持久工具引用 + 当前注册表派生、每次模型请求重算、不依赖终态错误或新用户输入。
  - **排序/去重/幂等**：从完整已持久历史重算，不依赖上次投影或内存遗留；同一（历史, 注册表）结果逐字节确定；每个缺失工具名只列一次、每次模型请求至多一个注记；重复 restart/fork/compact/检测不追加历史或事件、不累积/重复注记；工具后来重新注册后后续请求不再输出该注记（尾部注记在投影中移动/消失），但不追溯改写 canonical 历史或已提交前缀；已持久历史扫描幂等，重启恢复不依赖崩溃前内存。
  - **fork 与 compact**：fork 只扫描自己的复制历史（含 fork-of-fork 复制历史），不把自身追加的取消收尾/fork 提示当作扫描来源；注记仅追加在已复制历史前缀之后的模型投影尾部，不写源 Thread、不破坏源与 fork 公共前缀投影一致；缺失/改名工具不进 `<agos_forked>` 活跃任务快照但 Job 事实保留，同名分类变化按当前注册表决定快照分类且不迁移 Job。compact（M3 实现）是视图操作、不删除原始记录，压缩/视图边界必须保留确定性扫描所需已持久工具引用事实或固化缺失工具名集合，并在压缩视图尾部按同一规则输出注记，不把缺失工具混入活跃任务快照、不破坏前缀保持；未实现前不伪造测试。
- **测试要求（由 `agos-tools` 集成测试与 `agos-thread`/`agos-kernel` 测试共同覆盖；新增行为必须引用 `INV-TOOL-1/3`）**：断言无 waitability 字段持久化、未终态工具恢复一律 `cancelled` 不重跑、已终态历史不改写、当前注册表按名匹配命中使用当前 `waitability`；缺失/改名触发扫描（覆盖已终态历史与活跃调用、fork/fork-of-fork 复制历史、compact 视图边界、重启持久记录）并注入确定性 `<agos_tool_unavailable>` 尾部注记；同名分类变化不注入且后续快照/注入按当前分类；canonical 历史/已提交前缀稳定（尾部注记可随历史/注册表变化移动/消失但不改历史前缀）/不改 canonical 历史/不追加事件/不重跑/不迁移或取消 Job/重复检测幂等/注记排序去重与多次恢复不重复（`INV-TOOL-3`）。

## M2 测试用 fake 工具契约（`agos-tools` test-support）

fake 工具是测试支持（`test-support` feature，仅 `agos-tools`/`agos-kernel` 的 dev-dependency 与测试 feature 启用；生产默认构建不编译/不暴露 `fake/` 与 `FakeToolController`），供确定性测试覆盖工具/Job/中断/恢复；M4 真实工具在 `agos-tools` 替换执行器。所有工具结果返回冻结字段契约：`{"text"}`/`{"key"}` 等 schema 与 opencode 最新实现参考一致；M2 fake 不必照搬数值限制，但冻结字段/截断/错误/timeout 形状：

1. **`fake_echo` / `lookup`**：确定性普通并发工具，固定 input schema（如 `{text}` / `{key}`），确定性 `output`/`content`/`metadata`；覆盖成功、工具级错误结果（`ToolFailure`，`tool.call.completed(status="error")`，工具结果 `is_error=true`）、执行缺陷/异常（`tool.call.failed`，默认 `agos_code="tool_execution_failed"`）与输出截断（`metadata.truncated=true` + 确定性截断标记，`truncated`/`outputPath?`，M2 fake 可配小阈值）。
2. **`fake_gate`**：可控阻塞/完成/失败/取消的普通并发工具，用于验证 Step 内并发工具执行的并发、工具失败结果、`thread.interrupt` 取消（`tool.call.failed(cancelled)` + `is_error=true` 工具结果）、重启过期未完成清理（统一 `cancelled` 不重跑）。
3. **`fake_shell`**（可后台工具）：参考 opencode 最新实现 shell 契约：
   - 输入 `{command: string, workdir?: string, timeout?: integer, background?: boolean}`；`timeout` 毫秒，`0` 禁用；前台默认 timeout `120000`（2min），`background=true` 默认 timeout `0`（无超时），**显式 timeout 对两者均生效**。
   - 输出/结果字段冻结：`status?: "completed" | "running"`、`output: string`、`truncated: boolean`、`exit?: integer`、`signal?: string`、`timeout?: boolean`、`shellID/job_id?: string`、`metadata?: JSON`。
   - **执行超时**：到点取消/终止命令工作（M2 fake 用取消令牌终止可控工作；M4 shell 杀子进程），返回**成功工具结果**（`tool.call.completed(status="ok")`）带 `timeout: true` 与确定性提示文本（输出含 `Timed out before completion` 与 `Command exceeded timeout of <N> ms. Retry with a larger timeout...`）；后台 Job 显式 timeout 同样到点终止（`job.completed(status="completed", timeout=true)`，合成通知 state=completed 含 timeout 文本）；这不是“等待超时转后台”，任务不会继续。
   - `background=true` 立即返回 `{status:"running", ...}` 并输出后台提示文本（`Command moved to the background (shell ID: ...)`），注册 synthetic 完成通知；前台默认可被 `thread.background` 转后台，此后工具调用返回 running 结果并解除该调用的等待边引用（无其他引用时移除等待边/退出 `WaitingChild`/还原子线程优先级）、Job 继续、清除前台 timeout、注册通知。
4. **`fake_subagent`**（可后台工具，模型可见测试工具）：参考 opencode 最新实现 subagent 契约并简化：
   - 输入 `{agent?, description: string, prompt: string, thread_id?, background?: boolean, fork?: boolean}`；输出/结果字段冻结 `{thread_id: string, status: "completed" | "running", output: string}`；`thread_id` 用于继续已有子线程（必须 `parent_thread_id == caller thread`，否则 ToolFailure；fork 历史中复制的源线程子线程引用不可继续，校验拒绝）；**`fork=true` 为继承父上下文快照的 fork 模式**（通过内部 fork 语义创建 fork 子线程：完整历史拷贝、前缀保持、仅末尾追加取消结果/fork 提示、不复制后台任务，见 [`threads.md`](threads.md)），**`fork=false` 或省略则为全新上下文**。
   - 通过 Thread/Bot 工厂创建/复用子线程（`parent_thread_id` 指向父 Thread；同 Bot；可选更低优先级）；前台默认阻塞等待（**无隐式等待超时**；显式 `wait` 支持 `timeout_ms`），父 Thread 进入 `WaitingChild`，按唯一共享等待边/引用计数与优先级继承规则生效；只有创建者父线程可以 wait 该子线程任务，兄弟/祖父/fork/其他线程尝试 wait 返回通用工具错误且不建边/不泄露。子线程完成/失败/取消结果通过合成通知父线程（`<subagent threadID="..." state="..." description="...">...`，默认 `steer`/`wake`；若该后台子线程任务正被活跃 `wait` 等待并取得结果，则按 Wait 规则抑制/取消合成通知）。`background=true` 立即返回 `running`，子线程继续运行。
   - `thread.background` 把前台等待转后台：Thread lane 原子更新状态并发布 `job.backgrounded`（分配通知 ID）、原工具 running 结果与结果消息、转后台系统提醒 `inbox.enqueued` 后立即返回（不等待 storage、无失败回滚）；等待边引用移除/优先级还原由调度核心串行命令处理；工具调用以 running 结果完成，注册通知；父强制终止/`interrupt` 递归取消子线程（Agos 扩展）；子线程正常完成/失败/取消结束等待。**重启不恢复子线程/后台 subagent Job**：按普通过期未完成工具调用失败/取消通知处理（见 [`persistence.md`](persistence.md)）。
   - M2 不强制 opencode 最新实现的 `subagent_depth`/权限/agent 解析；M4 真实 subagent 工具/权限/深度配置在 M4 定义。
5. **`wait`（`agos-tools` 测试/模型工具，非可后台工具）**：Agos 扩展（opencode 最新实现没有模型 wait 工具）；M2 fake/测试工具集包含 `wait`，不可 `background:true`、不能等待 `wait` 自身，不新增 RPC/CLI。
   - **输入与所有权**：`{job_id: string, timeout_ms?: positive integer}`；`timeout_ms` 省略表示等到任务终态/被取消/被强制终止，提供时必须为正整数（`0`/负数/非整数返回模型可见工具错误结果且不等待/不建边）。只能等待 `background_jobs` 中 `thread_id == 当前 Thread` 且 `background=1` 的后台 Job（`fake_shell`/`fake_subagent` 或经 `thread.background` 转后台的任务）；只有创建者父线程可以等待自己创建的子线程，当目标 `fake_subagent` 关联 `child_thread_id` 时必须满足 `child.parent_thread_id == 当前 thread_id`（每个子线程至多一个等待者即其父线程；子线程也可等待自己创建的子线程）；未知 `job_id`、非后台/前台阻塞任务、其他 Thread/fork 源线程任务、兄弟/祖父/fork 派生/其他线程等待该子线程任务、源线程子线程的 Job 等一律返回同一通用模型可见工具错误结果（`tool.call.completed(status="error")`、不泄露跨线程状态、不等待、不建立等待边）。
   - **结果与超时**：任务 `completed` → `tool.call.completed(status="ok")`，结果 `result` 取自 `background_jobs.result_json`（完整结构化结果，与 `fake_shell`/`fake_subagent` 同名工具结果一致），`output`/`error` 按 `job.completed` 语义投影；任务 `error` 或 `cancelled` → 工具级错误结果 `tool.call.completed(status="error")`（`is_error=true`，error 来自 `error_json` 或 `agos_code="cancelled"`，不使 Thread 崩溃，模型可继续）；任务此前已终态 → 立即返回既有结果（幂等、不重复执行、不追加通知）。`timeout_ms` 到期只结束本次等待：返回**成功工具结果**（`tool.call.completed(status="ok")`），带 `timed_out: true`、`metadata.job_id/status="running"` 与确定性超时提示文本（说明任务仍在后台继续运行，模型可再次 `wait` 或做其他事）；不取消任务、不把任务转后台、不消费结果/不改变通知状态。前台工具调用没有隐式等待超时；`thread.background` 仍可把前台可后台工具转后台。`wait` 成功/错误/超时结果由 Thread lane 更新状态并发布 `tool.call.completed` 与 `message.appended`（以及必要的 `job.completed`/`job.wait_consumed`/通知状态事件）后立即返回模型，**不等待 SQLite 提交、无失败回滚**；同刻 Job 终态与 `wait` 超时由同 Thread lane/调度命令串行检查先看 Job 终态，已终态返回任务结果而不误报 `timed_out`/不丢结果。
   - **等待边与优先级**：等待子线程任务（`fake_subagent` 关联 `child_thread_id`）时父 Thread 进入 `WaitingChild`，等待边按 `(parent_thread_id, child_thread_id)` 唯一建键并维护 `wait_call_ids` 引用集合（与前台 `fake_subagent` 阻塞共享）；同一父线程并发多个 `wait` 同一子线程共享同一条边并各自加入 call ID，子线程按有效优先级继承并递归重算/重排，不占模型槽；每个 wait 结束（完成/失败/取消/超时/中断/终止）只移除自身引用，只有该边最后一个等待引用结束才删除等待边并还原优先级，仍有未结束等待时保持 `WaitingChild`/优先级提升；父线程可同时等待多个不同子线程且每条边独立维护；每个子线程至多只有一个等待它的 Thread（其创建者父线程）。等待非子线程后台任务（`fake_shell`）不建立子线程等待边、不改变任何子线程优先级，父 Thread 处于 `RunningTools` 工具等待阶段（不占模型槽）。同一 Step 多个并发 `wait`/普通工具混合时阶段按 `WaitingChild` 优先且不占模型槽。所有 `wait` 开始/结束/超时、子线程完成/失败、引用计数增减、`thread.background`/`interrupt`/`terminate` 清理与优先级重算均由调度核心单线程串行命令循环原子处理（子线程先完成→直接返回结果不建边；注册后完成→结果+删边+还原优先级同命令处理；同刻 timeout 与完成先检查 Job 终态）；重启不携带内存等待边，不自动提升无活跃等待引用的子线程优先级。
   - **中断/终止/失败归属**：`thread.interrupt`、强制终止/父 terminate/delete、重启清理结束 wait 调用时，wait 工具调用自身按普通工具终态发布 `tool.call.failed(cancelled)`（`agos_code="cancelled"`）与 `is_error=true` 工具结果消息；底层后台 Job 的迟到结果/完成通知不再投递给已结束的 wait（不因该 wait 抑制或作为其工具结果；Job 本身按既有中断/生命周期语义取消并发布 `job.completed(cancelled)`（用户 interrupt/强制终止不投递 synthetic 通知；重启清理按矩阵使用 `wake=false` 取消通知；tombstone Thread 不投递唤醒通知））。wait 目标任务自身 `error`/`cancelled` 是工具级错误结果，走 `tool.call.completed(status="error")`，不与 `tool.call.failed` 混用；未知工具/参数/所有权错误同样走工具级错误结果。
   - **结果与合成通知防重复**：Job 终态时存在活跃 `wait` 并取得结果 → 同批发布 `job.completed(notification_suppressed_by_wait=true)`（`result_json`/`output_json`/`error_json` 投影更新）与全部活跃 wait 的终态工具结果，不写 `inbox.enqueued`、`notification_state=consumed_by_wait`；Job 已终态且 synthetic 通知仍为待交付 inbox → `wait` 立即返回结构化结果并发布 `job.wait_consumed` + `inbox.cancelled(reason="wait_consumed")` 使通知失效、不交付；`job.wait_consumed` 由业务侧每 job 至多发布一次（storage 对重复事件按 [`persistence.md`](persistence.md) 幂等投影），`wait_call_ids` 按 `call_id` 升序记录同批取得结果的全部活跃 wait 调用，由 Thread lane 串行裁决首个完成态批次；并发 wait 各自返回结构化结果且不重复消费/取消；通知已 `delivered` 过 → `wait` 仍返回已有结果但不追加第二次通知；`wait` 超时不消费结果，任务继续运行，之后无活跃 wait 时终态正常投递 synthetic 通知；多个并发 `wait` 同 job 每个活跃 wait 均取得结果、通知一次性抑制/不重复投递。`wait` 工具调用本身使用普通 `tool.call.started`/`tool.call.completed`/`tool.call.failed` 事件持久化/可重放（`tool.call.completed` 的 `result` 符合模型工具结果契约），不产生 `job.started`。

## 工具调用身份与幂等

- 领域 ID `ToolCallId` 格式为 `call_<uuidv7>`；`IdGenerator::next_tool_call_id()` 注入确定性生成。事件与记录另存可选 `provider_call_id`（模型/供应商 call id，仅关联，不作主键，可为 `null`）。
- `idempotency_key` 默认等于 `tool_call_id`，允许调用方/工具显式覆盖；非空字符串。唯一约束 `(bot_id, idempotency_key)`（按 Bot 隔离）。
- 幂等规范参数 `(tool_name, canonical_json(input))`（确定性 JSON：对象键字典序、无多余空白；`provider_call_id`/`thread_id`/`turn_id` 不参与比较）：
  - 同 `(bot_id, idempotency_key)` 且规范参数相同、已有终态记录：返回缓存结果/错误，不再执行 invoker，不追加新事件。
  - 同 key 但规范参数不同：返回不可重试冲突 `agos_code="idempotency_conflict"`、`retryable=false`，不得执行或覆盖。
  - 同 key 且记录仍为 `started`（尚未终态）：视为不可复用状态，返回 `idempotency_conflict` 且不得再次执行；恢复先按策略关闭未终态调用。
- `attempt` 在 `tool.call.started` 中为 u32，M2 恒为 `1`；M2/v0 幂等策略固定 `at_most_once`。M4 可对显式声明幂等的工具扩展 `idempotency_mode`（`at_most_once` 默认 / `at_least_once` 预留），在本契约上增量演进。
- 幂等检查/结果缓存由 `agos-tools` 的幂等守卫经 kernel 注入的只读 storage 查询端口读取事件投影 ledger 完成；Thread 只处理通用调用生命周期与事件，不依赖 storage。

## 事件、ledger 与恢复

- 事件 `tool.call.started`、`tool.call.completed`、`tool.call.failed` 与 `job.started`、`job.backgrounded`、`job.completed`、`job.wait_consumed` 的 payload/schema/通知状态（含 `consumed_by_wait`）与持久化语义见 [`persistence.md`](persistence.md)；`job.completed` 的 `result`/`output`/`error` 投影到 `background_jobs.result_json`/`output_json`/`error_json`，`job.wait_consumed` 业务侧每 job 至多发布一次（storage 对重复事件幂等忽略）并在 `wait_call_ids` 按 `call_id` 升序记录同批取得结果的活跃 wait 调用；`wait` 工具本身使用普通 `tool.call.*` 事件；`thread.background` 的 `job.backgrounded`、原工具 running 结果与结果消息、转后台系统提醒作为同一 Thread 事件批次发布后立即返回（见 [`persistence.md`](persistence.md)）。每个 `call_id`/`job_id` 至多一个终态事件，重复终态拒绝，不得覆盖。
- 状态语义：`tool.call.completed(status="ok")` 成功结果、`status="error"` 为工具返回错误结果（模型可见 `is_error=true`）；`tool.call.failed` 表示执行异常、取消、中断或重启清理（重启/中断/强制终止统一 `agos_code="cancelled"`；执行异常默认 `tool_execution_failed`）。两者都生成对应 `is_error` 的工具结果消息给模型（见 [`threads.md`](threads.md)）。`wait` 目标任务的 `error`/`cancelled` 属工具级错误结果走 `tool.call.completed(status="error")`；`wait` 调用自身被中断/强制终止/重启清理走 `tool.call.failed(cancelled)`。
- 派生投影 `tool_calls` 与 `background_jobs`（字段、约束与 SQL 见 [`persistence.md`](persistence.md)）可从已持久事件日志重建；opencode 最新实现仅用独立键值标记记录后台恢复，Agos 不以该标记作为唯一真相。`agos-storage` 只对已发布 domain 事件做严格校验/投影并提供只读 ledger 查询：工具按 `call_id`、`(bot_id, idempotency_key)`、`turn_id`/`thread_id`、未终态查询；Job 按 `job_id`/`call_id`/`thread_id`（支持多轮历史，按来源 `turn_id`/`reply_message_id`/`job_started_seq` 与 `notification_state` 过滤）、running/background、`notification_id` 查询并读取 `result_json` 结构化结果等；待交付 inbox 查询（字段与投影规则见 [`persistence.md`](persistence.md)）。业务变更/取消/改 delivery 由 Thread 发布对应事件，storage 不提供业务写 API。
- 后台 Job 通知幂等：`notification_id` 生成时作为 synthetic inbox item 的 `id`/`dedup_key`；`job.completed` 与 `inbox.enqueued` 同批发送（storage 异步落盘）；重启恢复检查已有 `notification_id` 记录，按入队幂等核对不重复入队/通知。通知只按 Job 的 owning `thread_id + notification_id` 投递；fork 线程不继承/接收源后台任务通知。fork 提示与未来上下文压缩快照均复用按 thread 的多轮 `background_jobs` 查询（见 [`persistence.md`](persistence.md)）。
- **崩溃、中断与重启恢复**：工具调用 `tool.call.started` 已持久但无终态（执行前/执行中崩溃、中断或强制终止）重启/结算统一追加 `tool.call.failed`（`agos_code="cancelled"`、`retryable=false`）与 `is_error=true` 工具结果消息，**绝不自动重新执行**；已持久终态恢复直接复用，不重复执行/追加终态（`INV-PERSIST-4`）。模型响应与 `tool.call.started` 同批发布消除模型重跑生成新 `call_id` 窗口（持久化可能整批尾部丢失，按接受取舍逐步恢复）。Job 重启与恢复权威规则、异常重启矩阵 a–j、`notification_state` 与错误码见 [`persistence.md`](persistence.md) 的「工具调用、Job ledger 与恢复」；本文件只列 fake 测试重点：后台 Job 不重跑，未终态 running 转 `job.completed(cancelled)` 并投递一次 `wake=false` 合成取消通知（`job_id`/`notification_id` 幂等）；`fake_subagent` 子线程不恢复，通知 `<subagent ... state="cancelled">Subagent cancelled</subagent>`；已完成/失败但通知未入队的 Job 按 `notification_id` 幂等补发一次；前台阻塞 Job 对应过期未完成工具清理；用户 `thread.interrupt` 与生命周期强制终止同步关闭的在途 Job 写 `job.completed(cancelled)` 且不投递 synthetic 通知；重启恢复取消的 Job 按矩阵发 `wake=false` 取消通知且不向 tombstone Thread 投递唤醒通知；`thread.background` 转换窗口按矩阵 j 处理（未持久化回退前台，已持久化按后台 Job 恢复，无半转换/重复通知）；已取消/终止/已结束 wait 后的迟到结果与通知不投递。强制终止/中断时工具或 Job 在途：尽力取消、不等待、不回滚已发生副作用、不自动重试（v0 无补偿）；单 Thread 关闭顺序见 [`persistence.md`](persistence.md) 与 [`threads.md`](threads.md)。
- **测试覆盖清单（fake 工具侧，其余见 [`persistence.md`](persistence.md) 测试计划）**：普通前台工具清理、`fake_shell`/`fake_subagent` 前台/后台崩溃恢复且子线程不恢复、终态复用、通知幂等/重复恢复、`pending`/`delivered`/`cancelled`/`consumed_by_wait` 通知恢复、顶层 10 次恢复上限；多轮历史 `background_jobs` 查询；fork 完整历史拷贝、末尾取消、提示快照无 output、fork 活跃 ledger 为空且源线程通知不投递 fork、fork 新 Job 归 fork ledger、复制错误上下文仅注入 fork 下一条 user 消息、dedup_key 确定性映射与 delivered inbox 对映射、空源 fork/fork-of-fork、源开放 turn fork 只关闭 fork 侧且源可恢复、未复制源子线程历史、源线程子线程引用不可继续、fork 投影重建幂等、前缀保持公共前缀测试；`wait` 成功/目标 error 或 cancelled 走 `tool.call.completed(status="error")`/已终态/未知或跨线程或前台任务或非法 timeout 错误、超时成功+任务继续+优先级还原、子线程等待 `WaitingChild` 与优先级继承、只有创建者父线程可 wait 自己的子线程（兄弟/祖父/fork/其他线程/已终止或非 Active 子线程 wait 返回通用错误且不建边/不泄露）、同一父线程并发多个 wait 同一子线程共享 `(parent_thread_id, child_thread_id)` 边与 `wait_call_ids` 引用（只移除自身引用/最后结束才删边还原、父线程可同时等待多个不同子线程）、shell 等待 `RunningTools` 不建边、wait 调用被中断/终止/重启清理写 `tool.call.failed(cancelled)` + `is_error` 工具结果且底层 Job 迟到结果/通知不投递给已结束 wait、结果抑制通知/`inbox.cancelled(wait_consumed)`/已交付不重复/业务侧 `job.wait_consumed` 每 job 至多发布一次、同批并发 wait 按 `call_id` 升序记录、storage 重复 `job.wait_consumed` replay 幂等、并发 wait 各自结果、`background_jobs.result_json` 重建与重启后结构化结果一致、不占模型槽；强制终止关闭事件顺序与中断即时发布取消终态/`execution.interrupted`（不等待 storage、无事务失败路径、返回后未落盘尾部丢失按持久状态恢复、迟到结果丢弃、槽位实际返回释放、不投递 synthetic Job 通知、空闲/重复/tombstone no-op）、`wait`/工具结果由 lane 更新并发布后立即返回模型（不等待落盘、无失败回滚，同刻 Job 终态先于 timeout 检查不误报/不丢结果）、`thread.background` 批次转换/崩溃前后的恢复与并发顺序、`tool.call.started`/`tool_calls` 无 waitability 字段与当前注册表匹配命中/未终态取消/历史不改写测试、缺失/改名扫描与 `<agos_tool_unavailable>` 尾部注记/同名分类变化不注入/历史与 Job 事实保留测试（按上节测试要求，不伪造实现引用）；TODO(M-compaction) 契约检查与 ledger 测试基础；引用 `INV-PERSIST-1/2/3/4`、`INV-THREAD-4/8`、`INV-TOOL-1/3`、`INV-SCHED-2/4`、`INV-THREAD-5`。

## 端口

- `ToolInvoker`：`agos-tools` 执行端口（`tools/`），接收工具调用（`call_id`、`tool_name`、`input`、取消令牌等）并返回执行结果或执行异常；`ToolRegistry` 默认生产为空，M2 只提供 `fake/` 实现（`test-support`），真实执行器由 M4 `agos-tools`/MCP 实现。可后台工具通过 Job 运行时（`jobs/`）执行，Job 状态经 `job.*` 事件发布/持久化。
- `ToolIdempotencyGuard`：`agos-tools` 幂等守卫端口（`tools/`），经 kernel 注入的只读 storage 幂等检查适配器（`agos-kernel` 的 `tools_host`）工作：按 `(bot_id, idempotency_key)` 与规范 JSON 参数检查已有终态同参数返回缓存、参数不同/不可重试用 `idempotency_conflict`、仍 `started` 不可复用；当前调用的自身 started 记录被忽略，不存在则由 Thread 同批发布 `tool.call.started` 后再执行；`finish` 由 Thread 在 lane 内同批发布 `tool.call.completed`/`tool.call.failed` 与工具结果消息，storage 只校验并投影终态；panic/异常不得写伪完成，由恢复按未终态处理。
- `HookHost::extension_ledger`：`agos-thread` 的通用只读扩展 ledger 端口，由 kernel 实现 `HookHost` 时经 storage 只读查询填充（返回 opaque `HookLedgerRow { kind, payload }`，不含 storage 类型/SQL）；`agos-tools` 的 `jobs/`/`wait/` 通过它查询活跃/终态 Job 事实。
- `agos-tools` 编排负责 `RunningTools`/`WaitingChild`、Job 事件/ledger 与 synthetic 通知、事件推送；HookHost 提供线程路由/执行池/定时器/只读 ledger/子线程工厂；`agos-mcp` 仅 M4 创建（见 [`repository.md`](repository.md)）。

## 工具来源与 v0 权限边界

- **内核原生工具**：记忆读写/检索工具归 `agos-bot` memory 模块（受 Bot 身份约束，写权限仅 maintainer）、Thread/Subthread 管理工具等，见 [`threads.md`](threads.md)、[`memory-store.md`](memory-store.md)（M3/M4 实现）。
- **MCP 工具**：内核作为 MCP client 连接外部 MCP server，将其工具暴露给 Thread；MCP server 生命周期管理、传输方式（stdio/HTTP）属实现细节（M4）。
- v0 不限制 MCP 等工具权限，不提供沙箱；假设工具可信。唯一硬隔离是记忆的 Bot 间逻辑隔离（`INV-TOOL-2`）。M2 fake 工具无 workspace/权限强制。

## M4 真实工具参考（非 M2 实现）

参考 opencode 最新实现事实作为 M4 设计输入：权限规则 allow/deny/ask（last-match、默认 ask，agent+session+saved 规则、per-permission prompts，decline 中断 Step）；workspace/`FileAccess`（Location directory/project worktree 内部路径，external_directory 审批）；工具输出限制 `ToolOutput` 默认 2000 行/50KiB、超限落盘保留 7 天并返回 `truncated/outputPath`；`read` 2000 行/50KiB/行 2000/媒体 20MiB；`shell` 默认前台 timeout 2min、background 0，输出捕获文件+7 天清理；`glob`/`grep` 默认 100 条/30s；`webfetch` 30s（可配至 120s）与响应字节上限；CodeMode/namespace 工具与 progress（`tool.progress` ephemeral）等。具体数值与配置项在 M4 冻结，M2 只冻结 fake 字段/截断/错误/timeout 契约。

## 约束

- **INV-TOOL-1**：工具调用与结果必须可持久化、可重放，且工具执行不占用模型并发槽；M2 覆盖事件/ledger/幂等守卫/协议事件/Job ledger 与 fake 工具路径（在 `agos-tools` 扩展包），真实工具执行与 MCP 覆盖由 M4 补齐；Thread 只保留通用工具调用/等待抽象与 hooks，具体工具/Job/wait/subagent/fake 不进入 `agos-thread`。
- **INV-TOOL-2**：内核原生记忆工具必须按调用方 Bot 强制隔离，不能跨 Bot 访问。
- **INV-TOOL-3**：工具 waitability 不持久化（`tool.call.started`/`tool_calls` 无 waitability 字段）；工具能否等待只看当前注册的工具并按工具名匹配；恢复/fork/compact 时未终态工具一律取消不重跑，已终态历史不改写、不补事件/终态；已持久历史（含 fork-of-fork 复制历史与 Job 事实）引用但当前注册表缺失/改名的工具必须在模型投影尾部注入确定性 `<agos_tool_unavailable>` 系统注记（`source/provenance=system`，固定标记+确定性 JSON，仅投影不写历史/事件，排序去重幂等，fork 仅追加复制前缀之后、不写源 Thread，compact 视图边界保留，重启按已持久记录检测）；同名分类变化（Waitable↔NonWaitable）不触发注记，后续快照/注入使用当前注册表分类，已有 Job 不迁移/不取消，历史与 Job 事实保留；仅缺失/改名触发失效注记，不重跑、不改写旧历史/旧前缀、不迁移/取消已有 Job。

## 实现入口

- `crates/agos-tools/src/`（`Spec: docs/architecture/tools.md`）：`tools/`（`ToolRegistry`/`ToolSpec`/`ToolInvoker`/`ToolIdempotencyGuard`/`ToolRuntime`/`ToolsToolHook`/`ToolsLifecycleHook`/通用事件与结果归类）、`jobs/`（Job ledger/通知/超时/`shell` 运行时）、`wait/`（计算型 `wait`）、`subagent/`（子代理契约）、`fake/`（`test-support` only：fake 工具与 `FakeToolController`）、`mcp/`（M4 预留端口）。
- 测试：`crates/agos-tools/tests/`（`contracts`/`jobs_wait`/`subagent`/`hooks`）覆盖 fake 契约、gate/shell/timeout/background、wait 所有权/超时/共享边/wait_call_ids/ledger、subagent 创建/继续/fork/后台/终止/重启不恢复、幂等守卫、hook 事件顺序与 `<agos_tool_unavailable>`；`crates/agos-kernel/tests/runtime_m2.rs` 通过 `agos-tools/test-support` 运行完整 kernel 集成行为，`crates/agos-thread/tests/thread_core.rs` 保留通用 Thread/投影测试。

## 已解决历史问题

- **Q-TOOL-5**（已解决，不计入待定问题，保留编号供历史 ADR/正文引用）：已关闭；缺失/改名触发确定性 `<agos_tool_unavailable>` 投影尾部系统注记、同名分类变化不触发且按当前分类用于后续快照/注入、已有 Job 不迁移不取消，规则见本文「Waitability 不持久化与当前注册表匹配」与 [ADR-0023](../decisions/ADR-0023-tool-unavailable-notice.md)。

## 待定问题

- **Q-TOOL-1**：真实工具 schema 如何在内部表达并转换为不同模型协议（M2 fake schema 已冻结）。
- **Q-TOOL-2**：真实/M2 fake 并发工具调用的最大并行度与调度配置（M2 并发工具执行可确定性串行或并行）。
- **Q-TOOL-3**：M4 真实工具的逐工具超时配置、取消协议与 MCP 超时语义（幂等键、`call_` ID、唯一约束、冲突语义、at-most-once 恢复与 M2 execution timeout/fake 语义已解决）。
- **Q-TOOL-4**：MCP server 配置、启动与重连策略；v0 是否支持 list_changed 等动态能力。
