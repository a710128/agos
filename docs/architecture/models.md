# 模型接入

状态：accepted（2026-12-28）

## 范围

负责：ModelDriver 接口边界、模型错误分类、可配置重试与退避策略、重启恢复次数与续接语义、可重试/不可重试错误的持久化边界、内部格式到模型协议的转换、需要支持的驱动类型、Mock/回放要求。

不负责：内部 thread 格式与错误上下文注记格式（见 [`threads.md`](threads.md)）、并发槽与重试等待队列（见 [`scheduler.md`](scheduler.md)）、持久事件 payload 与恢复流程（见 [`persistence.md`](persistence.md)）、工具实现（见 [`tools.md`](tools.md)）、配置解析细节（见 [`kernel.md`](kernel.md)）。

## ModelDriver 边界

内核通过统一的 `ModelDriver` 接口调用模型：

- 输入：Agos 内部格式装配出的模型请求，包括内容块序列、工具定义、模型参数与取消令牌。
- 输出：归一化的流式事件——文本增量、推理/思考内容（如有）、工具调用参数增量、用量统计（可选任意 JSON，内核 M2 不解释其字段）、共享强类型枚举的结束原因、错误。
- 错误：`ModelError` 携带粗分类 `kind`（`cancelled`/`failed`/`driver`）、`message`、**最终分类** `retryable: bool`（所有错误必须明确归为可重试或不可重试两类）与机器可读失败码 `agos_code`（驱动可提供时填写，例如 Mock 脚本 `error.agos_code`，未提供为 `None`）。内核把终态模型错误映射为 `turn.failed` 的 `error` 时，`agos_code` 优先使用 `ModelError.agos_code`，为 `None` 时回退 `kind` 字符串；持久化终态错误 `retryable` 恒为 `false`。`turn.failed` 线格式见 [`protocol.md`](protocol.md)。
- **取消契约与槽位释放**：支持通过取消令牌/取消请求取消正在进行的请求；ModelDriver 收到取消请求后应尽快停止当前请求并返回取消结果或 `ModelError{kind:"cancelled"}`，不得继续产出有效响应；取消请求本身非阻塞。驱动不做任何持久化（不写数据库/事件日志/投影）。模型槽位只在对应模型工作线程/驱动实际返回后由内核回报调度核心幂等释放，不因取消请求或 `thread.interrupt` RPC 返回而提前释放/复用（避免旧请求未停止导致并发超限）；取消后迟到的流事件/文本增量/工具调用/最终结果/错误一律丢弃，不写库、不追加消息/事件。`thread.interrupt`/生命周期强制终止产生的 `cancelled` 为不可重试终态错误；`thread.interrupt` 在 RPC 返回前已同步持久化取消终态。
- 供应商 SDK 类型、HTTP 形状、鉴权细节只能存在于 ModelDriver 实现内部。
- 接口暴露 `driver_name()` 与 `model_name()`；`model_name()` 默认返回 `driver_name()`，具体驱动可覆盖（Mock 返回脚本可选 `name`，缺失返回驱动名）。内核用这两个标识为模型产出块写入 `Provenance::Model{driver, model}`，并按 `(driver, model)` 匹配调度模型池（见 [`scheduler.md`](scheduler.md)）。

## 错误分类

所有模型错误最终必须二分为**可重试**与**不可重试**；未知/未分类错误默认**不可重试**。已知分类样例：

| 类别 | 可重试 | 样例 |
|---|---|---|
| 网络/传输临时失败 | 是 | 连接重置、DNS/连接超时、可重试传输中断 |
| 限流/服务端临时错误 | 是 | HTTP 429、HTTP 5xx |
| 请求超时 | 是（受 `max_timeout_retries` 约束） | 驱动自身超时且未获得有效响应 |
| 鉴权/权限 | 否 | HTTP 401/403、凭据缺失 |
| 参数/请求非法 | 否 | HTTP 400/422、模型或参数不支持 |
| 上下文溢出 | 否 | context length/overflow 类错误 |
| 取消/强制终止/中断/重启清理 | 否 | `kind=cancelled`、生命周期/中断/恢复 `cancelled` |
| 重试/恢复预算耗尽 | 否 | `retry_exhausted`、`resume_exhausted`（内核生成终态） |
| 未知/其他 | 否 | 无法分类或驱动未标记错误（默认不可重试） |

- 具体驱动负责在返回 `ModelError` 前完成分类；无法识别时不得猜测为可重试，必须落为不可重试。M2 Mock 脚本 `error.retryable` 直接给出最终分类。opencode 最新实现的超时类型单独次数上限（固定 3）在 Agos 中配置化为 `[retry].max_timeout_retries`，默认按用户“无限重试”原则为 `-1`。

## 重试与退避策略（可配置）

- **可重试错误重试次数可配置**（按 opencode 最新实现的退避参数对齐并全部配置化；不写死 opencode 最新实现的固定 10 次/3 次）。`[retry]` TOML 配置键、类型、默认值与校验（配置解析与覆盖见 [`kernel.md`](kernel.md)）：

| 配置键 | 类型与校验 | 默认值 | 语义 |
|---|---|---|---|
| `max_retry_attempts` | 整数；`<0` 表示无限制；`>=0` 为最大重试次数 | `-1`（无限制） | 不含首次请求：`0` = 不重试、`N` = 首次之后最多重试 `N` 次（总尝试 `N+1`） |
| `max_timeout_retries` | 整数；`<0` 无限制；`>=0` 仅超时类错误最大重试次数 | `-1`（无限制） | `0` = 超时错误不重试、`N` = 首次后最多重试 `N` 次；与 `max_retry_attempts` 同时生效，先到者限制超时类错误；耗尽后转终态 `retry_exhausted` |
| `initial_delay_ms` | 非负整数（建议 `>0`） | `2000` | 首次重试基础延迟（参考 opencode 最新实现 2 秒） |
| `backoff_multiplier` | 整数 `>= 1` | `2` | 指数退避倍率（参考 opencode 最新实现指数退避 2 倍） |
| `max_delay_ms` | 正整数 `>= 1` | `10000` | 基础退避上限（参考 opencode 最新实现 10 秒上限，按每段间隔封顶） |
| `jitter_fraction` | 浮点，`0.0..=1.0` | `0.20` | 抖动比例（参考 opencode 最新实现调度抖动（Schedule.jittered）约 ±20%，总延迟区间 67–101s 对 84s 基准） |
| `retry_after_max_ms` | 非负整数 | `900000` | `Retry-After`/`retry-after-ms` 钳制上限（15min，对齐 opencode 最新实现 `RETRY_AFTER_MAX`） |

- 退避公式（注入时钟计算，不睡眠；当前失败请求的从 1 开始的尝试号为 `attempt`，首次请求 `attempt=1`，以下以 `r = attempt` 作为本次重试的序号基准）：
  - `base_ms = min(initial_delay_ms * backoff_multiplier^(r - 1), max_delay_ms)`；
  - 抖动因子 `factor = (1 - jitter_fraction) + 2 * jitter_fraction * u`，其中 `u in [0, 1)` 由 `hash(turn_id, r)` 确定性派生（**不使用随机数**，保证测试/重放确定）；`base_jittered_ms = ceil(base_ms * factor)`（抖动在封顶后应用，对齐 opencode 最新实现）；
  - 若驱动提供 `Retry-After`（毫秒，M4 真实驱动可提供；M2 Mock 不依赖），`retry_after_floor_ms = clamp(retry_after_ms, 0, retry_after_max_ms)`，否则 `0`；
  - `delay_ms = max(base_jittered_ms, retry_after_floor_ms)`；`next_attempt_at = now + delay_ms`（对齐 opencode 最新实现 `max(delay, retryAfter)` 与 15min 钳制）。
- 重试由内核/调度器以**内存状态**驱动：记录 `attempt_count`、仅最后一条 `last_error`、`next_attempt_at`（供指标/调试日志，不进入持久投影，投影到 ModelDriver 时忽略），把该 turn 放入全局重试等待队列 `RetryWait`（不占槽、无大小限制、不计入 `max_queued_turns`，按 `next_attempt_at` 到期提升回 `Ready`，保留原 wake 序号与优先级），规则见 [`scheduler.md`](scheduler.md)。不做 Kubernetes 退避。
- 达到 `max_retry_attempts` 或 `max_timeout_retries` 时，内核停止重试并持久化终态 `model.failed`：`agos_code="retry_exhausted"`、`retryable=false`，`message` 为固定前缀加最后一次错误摘要（不无限增长）；该终态错误按下文规则参与错误注入。
- 重启（含进程崩溃）后内存重试状态丢失，内核从最后持久化检查点重新发起模型请求（退避与计数重置）；**与 opencode 最新实现的差异**：opencode 最新实现持久 `session.retry.scheduled` 事件，而 Agos 按用户决定**可重试错误与重试计划不持久化**（不写事件日志/数据库），避免追加写（append-only）日志膨胀。

## 错误持久化与上下文注入

- **可重试错误与重试等待完全不持久化**：不写事件日志、不落库、不追加投影、不产生 `turn.failed`；**不写 `model.requested`、不写 `turn.started`、不写 `model.attempt_failed`/重试计划或任何数据库行**。同一未终止 turn 只在首次用户请求/模型请求节点写一次 `model.requested`，重试只是同一开放 turn 内重新尝试模型请求；成功时与既有 `model.requested` 按同一 `turn_id`/`reply_message_id` 配对写 `model.responded`（`turn.started` 与 `turn.completed` 各至多一次），耗尽时以同一 `turn_id`/`reply_message_id` 写终态 `model.failed`（`agos_code="retry_exhausted"`、`turn.failed` 至多一次）；同一 turn 至多一个终态响应/失败，重复提交被拒绝或幂等去重。内存重试状态崩溃/重启后丢失，恢复时从既有开放 `model.requested` 重新发起请求且不新增 `model.requested`，退避/计数重置。
- **不可重试错误持久化**：写入终态 `model.failed`（error 含 `agos_code`/`message`/`retryable=false`）。投影到 ModelDriver 时只注入**最近一条**已持久化终态错误到其之后交付的下一条**由 `item_type="user"` 的 inbox 项交付产生的 canonical 消息**投影中（判定依据为 `inbox.delivered` payload 或投影 Message 的 `item_type` 字段：`"user"` 才注入、`"synthetic"` 不注入，不依赖已删除的待交付 inbox 行；`source.kind` 可为 `user` 或 `client`；确定性 `<agos_error_context>...</agos_error_context>` 格式、provenance 与稳定性规则见 [`threads.md`](threads.md) 的「错误上下文投影」）；仅追加到该用户消息模型投影尾部，不改写持久化原文或更早轮次。可重试错误忽略且不注入。
- **强制终止/中断/重启清理**：生命周期操作与 `thread.interrupt` 对在途模型请求产生不可重试终态 `agos_code="cancelled"`、`retryable=false`，并在同步/恢复关闭流程中写 `model.failed`；RPC 不等待在途请求退出，提交后通知取消（无有效响应时该终态即其取消结果）。生命周期强制终止时按 [`persistence.md`](persistence.md) 的确定顺序先关闭未终态工具（`tool.call.failed(cancelled)`、关联未终态 Job `job.completed(cancelled)` 及对应 `message.appended` `is_error=true` 取消工具结果，含 `wait` 与所有普通/前台可后台工具；`wait` 目标 error/cancelled 仍走正常 `tool.call.completed(status="error")`），再关闭剩余后台 Job、写开放 turn `model.failed(cancelled)`，最后写 tombstone 且此后不再追加消息/事件；用户中断在同一 SQLite 写事务中按相同工具/Job 关闭顺序写取消工具与 Job 事件（不投递 synthetic 通知）、`message.appended` 取消结果、开放 turn `model.failed(cancelled)`/必要 `step.checkpointed` 与 `execution.interrupted`，事务提交成功后才返回 RPC，提交后仅异步通知在途模型/工具取消并等待实际返回后幂等释放槽位（迟到结果丢弃）；不重试。重启恢复清理被截断的模型尝试也写 `model.failed(cancelled)`，随后按恢复规则（顶层自动续跑、子线程不续跑、上限耗尽）处理。终态失败后的下一条由 `item_type="user"` 的 inbox 项交付的新消息开启新 turn，上下文包含旧用户消息（按 `inbox.delivered`/Message 的 `item_type="user"` 判定）及其最近前置错误注记与新消息。

## 重启恢复与自动续跑

- 只有顶层（`parent_thread_id == null`）且未被用户中断意图标记的未终止 turn 会自动恢复；**子线程（`parent_thread_id != null`）重启不自动恢复**（不采用 opencode 最新实现中的子线程自动恢复逻辑，也不设置子线程 10 次自动恢复），其未完成工作统一关闭为 `cancelled`，等待父线程后续显式操作（见 [`persistence.md`](persistence.md)）。
- 未终止顶层 turn 的截断模型尝试（`model.requested` 无终态响应）先追加 `model.failed(cancelled)` 关闭被截断尝试；随后若触发周期自动恢复次数未超过 `[recovery].max_restart_resume_attempts`（默认 `10`，整数 `>=0`；允许最多 N 次自动恢复），追加 `turn.resumed` 并投递确定性重启续接说明合成 inbox 项（文本 `The server restarted while you were working. Continue from where you left off without repeating completed work.`，metadata `{notice:"restart"}`，默认 `delivery="steer"`、`wake=true`）后重新发起模型请求；不重复交付/消费用户输入。每次恢复注入的续接说明在事件/模型上下文可见。
- 超过上限时写不可重试终态 `model.failed`：`agos_code="resume_exhausted"`、`retryable=false`、`message="Execution was interrupted repeatedly and will not be resumed automatically."`；该触发周期不再自动续跑，错误保留供后续最近错误注入。用户中断标记（`execution.interrupted(reason="user")`）与同步关闭的 `model.failed(cancelled)` 同事务落盘，阻止重启自动恢复/续跑，需下一次 send/steer/resume 才继续。

## 需要支持的驱动

v0 至少实现三种驱动，共用同一接口：

1. **OpenAI 兼容驱动**：配置 `base_url` + `api_key` + model，可直接对接测试环境中可用的模型服务或外部网关。
2. **多协议驱动**：接入多家原生协议模型，具体基于成熟 Rust SDK 还是自研薄适配由技术选型验证决定（见 `Q-MODEL-1`）。
3. **Mock 驱动**：确定性脚本化响应与录制回放，用于调度、记忆、压缩、崩溃恢复的自动化测试；不依赖真实模型即可回放完整闭环。M2 Mock 保持严格脚本回放，不依赖 Retry-After 或真实网络。

## Mock 驱动脚本回放契约

脚本是 JSON 对象，顶层只允许可选 `name` 字符串与必填的严格有序 `steps` 数组：

```json
{
  "name": "example-script",
  "steps": [
    {
      "expect": {"subset": {"messages": [{"content": [{"text": "hello"}]}]}},
      "text_chunks": ["hello", " world"],
      "finish_reason": "stop",
      "usage": {"input_tokens": 3, "output_tokens": 2}
    },
    {
      "error": {"agos_code": "model_unavailable", "message": "boom", "retryable": true}
    }
  ]
}
```

每个步骤对象可省略 `expect`，并在以下两种结果中二选一（成功字段与 `error` 不得混用）：

- **成功响应**：必填 `text_chunks`（`string[]`，按数组顺序确定性产出文本增量）与 `finish_reason`（共享封闭枚举 `FinishReason` 的 6 个 wire 值之一，见 [`protocol.md`](protocol.md)）；可选 `usage`（任意 JSON，M1/M2 内核不解释字段）；可选 `reasoning_deltas`（`string[]`，在文本前产出推理增量）；可选 `tool_call_deltas`（`{index: u32, call_id?: string, name?: string, arguments_delta?: string}` 数组，在文本后产出工具调用增量；`arguments_delta` 省略时默认为空字符串）。事件顺序固定为推理增量、文本增量、工具调用增量、终止 `Completed`；M1 内核忽略 `reasoning_deltas` 与 `tool_call_deltas`，M2 fake 工具测试路径可将其归一化为内部 ToolCall 内容块（真实工具循环 M4）。
- **失败响应**：必填 `error` 对象 `{agos_code: string, message: string, retryable: bool}`，三个字段均不可省略，不得包含其他字段；产出终止错误事件，`ModelError.kind` 为 `failed`、`message` 为脚本 `message`、`agos_code` 为脚本 `agos_code`、`retryable` 为脚本 `retryable`（最终分类）。

`expect` 只允许以下两种形状之一：`{"fingerprint": string}` 或 `{"subset": <JSON>}`；同时出现、两者皆缺或其他字段均被拒绝。`fingerprint` 精确比较 `ModelRequest::fingerprint()`；`subset` 对归一化请求 JSON 递归匹配：对象只匹配脚本中出现的键（请求可含多余键），数组必须等长并逐项递归匹配，标量必须相等。

归一化请求 JSON 是 `ModelRequest::normalized_json()` 的确定性投影，只包含模型相关字段：

```json
{
  "messages": [
    {
      "source": {"kind": "client", "client_id": "cli"},
      "content": [
        {"type": "text", "text": "hello", "provenance": {"kind": "client", "client_id": "cli"}}
      ]
    }
  ],
  "tools": [
    {"name": "lookup", "description": "Look up a value", "parameters": {"type": "object"}}
  ],
  "options": {"temperature": 0}
}
```

其中 `source` 与 `provenance` 复用 [`protocol.md`](protocol.md) 的 `kind` tagged 形状（`provenance` 另含 `system`，`model` provenance 携带 `driver` 与 `model`）；`description` 缺失时省略，`parameters` 与 `options` 为原样 JSON；消息 ID、Thread ID、时间戳、`wake`、`dedup_key` 与取消状态均不进入该投影。内存中的 `attempt_count`/`last_error`/`next_attempt_at` 也不得进入该投影。
- **前缀保持 fork 投影契约**（`INV-THREAD-8` / `INV-MODEL-3`）：在同一 Bot、模型、工具定义、系统提示词（system prompt）与记忆块渲染规则下，fork Thread 模型请求投影中已复制历史前缀的消息序列/token 归一化表示必须与源线程在 fork 时点完全一致；复制消息 ID/thread ID 不得改变前缀渲染（`normalized_json()`/`fingerprint()` 不包含消息/线程 ID；若未来缓存键或归一化包含 ID，必须以保证共享内容前缀缓存键为约束并增加测试）。fork 的运行中工具取消结果与 `<agos_forked>` 提示 synthetic 消息只追加在复制前缀之后，`thread.forked` 不渲染为模型消息；源线程后续新消息或待交付 inbox 不影响已复制前缀。M4 真实驱动如支持供应商前缀缓存必须允许复用共享到复制历史尾部的前缀缓存。

规则：

- 可选 `name` 字段标识脚本；Mock 的 `model_name()` 优先返回它，缺失返回驱动名 `mock`。该标识与 `driver_name()` 一起由内核写入回复块的 `Provenance::Model{driver, model}`。
- 步骤按顺序消费；未知字段、缺失必填字段、成功/失败字段混用、`expect` 双选/空对象或其他形状均作为脚本解析错误拒绝。
- 请求与当前步骤断言不匹配，或脚本步骤耗尽时，Mock 驱动必须返回硬错误（不可重试），不得静默降级或自动补全。
- 请求开始前若已取消，Mock 驱动必须返回取消结果且不消费当前步骤。
- Mock 驱动必须完全确定性：不睡眠、不使用随机数、不读取真实墙钟；时间与 ID 由内核注入（见 [`threads.md`](threads.md)）。
- 脚本路径通过内核配置指定（见 [`kernel.md`](kernel.md) 的「运行目录与配置」）；仓库内提供示例脚本；测试夹具可放在 `crates/agos-model/tests/fixtures/`。
- 真实驱动的录制/回放（cassette）属于 M4，不纳入 M2 Mock 契约。
- **取消与槽位测试计划（后续 WP 实现引用）**：使用测试用可控阻塞 fake ModelDriver（通过测试同步原语/通道阻塞在途请求并响应取消令牌，不使用真实 sleep，不属于产品驱动）：验证取消请求后驱动尽快停止并返回、取消请求/`thread.interrupt` 返回时不提前释放模型槽位、驱动实际返回后槽位幂等释放且并发不超卖；验证取消或返回后迟到的流事件、文本增量、工具调用、最终结果/错误全部丢弃，不写事件日志/不进入投影；验证 interrupt 同步事务返回后立即崩溃重启不自动恢复且迟到结果不覆盖终态；驱动不执行任何持久化写入。

## 调研记录（2026-12，非规范性）

- **Rig**（`rig` / `rig-core`，v0.47.2）：统一 20+ 模型供应商，带 agent loop、typed tools、MCP 集成；功能全但编排抽象较重。可考虑只使用其模型供应商层。
- **genai**（v0.7.7）：以多协议多模型供应商接入为定位，支持原生协议与自定义 OpenAI 兼容端点，更贴近“只做模型接入”的需求。
- **外部 LLM 网关**（LiteLLM、Bifrost 等）：通过 OpenAI 兼容协议汇聚多供应商；可作为运维层选项，但不应成为内核硬依赖。

任何第三方库都只能存在于 ModelDriver 实现内部，且选型必须用技术选型验证工具调用、流式、取消与用量字段。

## 转换语义

- 内部自定义内容块（`memory_context`、`MemoryChangeBlock`、错误上下文注记、synthetic 输入、系统注记等）由转换层按供应商能力投影；不得为了适配丢失来源标识或篡改角色语义，规则见 [`threads.md`](threads.md)。
- 动态记忆块由内核追加在 Thread 尾部，转换层不得搬到系统提示词（system prompt）顶部。目标协议要求上下文位于当前用户角色消息或请求中（OpenCode 风格）时，ModelDriver **可以**把 `memory_context` 与 `MemoryChangeBlock` 投影到当前用户角色消息或出站请求中，但必须：使用显式稳定标记 `<agos_memory_context>` 风格并保留 provenance；不修改持久化用户原文或更早轮次；使用确定性稳定渲染；保证已提交前缀投影字节/token 稳定，只有显式上下文压缩可改变旧前缀（`INV-THREAD-8`）。
- 错误上下文注记按 [`threads.md`](threads.md) 的 `<agos_error_context>` 规则确定性投影到对应用户消息，保留 `system` provenance，不修改持久化原文。synthetic 输入参考 opencode 最新实现投影为用户角色（user role）消息，但保留内部非用户 `source`/`provenance` 与确定性 `<shell>`/`<subagent>`/重启续接说明标记，不伪装用户原文。
- 稳定的记忆索引/系统说明可放在系统提示词（system prompt）；内容改变时接受模型前缀缓存失效。
- 模型返回的工具调用以内部 ToolCall 内容块追加到 thread store，再由工具子系统执行（见 [`tools.md`](tools.md)）；M2 冻结 `ContentBlock::ToolCall`/`ToolResult` 领域类型，协议转换层的工具块/工具调用增量映射在 M4 完善。`wait` 工具（`{job_id, timeout_ms?}`）作为普通模型工具定义进入 `ModelRequest.tools`（Agos 扩展，opencode 最新实现没有模型 wait 工具），其结果/错误按普通工具结果块处理（目标 error/cancelled 为 `is_error=true` 工具错误结果；wait 调用自身中断/终止为工具调用失败），不新增模型协议特殊格式。
- ModelDriver 必须把供应商特定结束原因归一化为共享强类型封闭枚举 `FinishReason`（wire snake_case 值 `stop`、`length`、`tool_calls`、`content_filter`、`error`、`unknown`）；未识别值映射为 `unknown`，原始值只可保留在内部 provenance/诊断，不得作为任意 wire 字符串输出。
- 模型返回有效响应时（即使归一化 `finish_reason` 为 `content_filter`/`error`/`unknown`）产生完成结果并携带归一化结束原因；仅当调用失败、超时、取消或传输/协议错误且没有有效完成响应时产生错误结果。重试与错误分类按本节与 [`persistence.md`](persistence.md) 处理。

## 约束

- **INV-MODEL-1**：内核其他模块不得依赖具体供应商协议或 SDK 类型；只通过内部请求/事件类型交互。
- **INV-MODEL-2**：内部 thread 内容块到模型协议的转换只发生在 ModelDriver 层，见 [`threads.md`](threads.md)。
- **INV-MODEL-3**：ModelDriver 对记忆块、错误上下文注记与 synthetic 输入的投影必须保留 provenance、使用显式稳定标记，且不得修改持久化原文或更早轮次；已提交前缀的投影必须字节/token 稳定，渲染确定；fork 已复制前缀的模型投影必须与源线程在 fork 时点一致（前缀保持），fork 新增内容只允许追加尾部。
- **INV-MODEL-4**：ModelDriver 必须把供应商结束原因归一化为共享封闭枚举 `FinishReason` 的 6 个 wire 值之一；未识别值映射为 `unknown`，原始值仅可保留在内部诊断/provenance，不得作为任意 wire 字符串泄漏。

## 待定问题

- **Q-MODEL-1**：多协议驱动选择 genai、Rig 供应商层还是其他 SDK；需技术选型验证后补 ADR。
- **Q-MODEL-2**：模型选择粒度：Bot 级默认模型还是 Thread 级可覆盖？是否按任务（提取/检索/回复）使用不同模型？
- **Q-MODEL-3**：M2 已决议错误二分分类、可配置重试/退避参数、可重试错误与重试计划不持久化、重启恢复续接/上限与错误注入；剩余真实驱动的具体超时值、供应商错误到分类的详细映射与 Retry-After 解析随 M4 驱动实现确定。
- **Q-MODEL-4**：推理内容/思考块的保留与投影策略。
