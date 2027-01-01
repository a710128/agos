# 模型接入

状态：accepted（2026-12-29）

## 范围

负责：ModelDriver 适配器边界与内部/外部类型转换归属、中性 `ModelInput`/`ModelError`/取消契约、`agos-model` 与 `agos-model-rig` 划分与依赖、模型错误分类、可配置重试与退避、重启恢复次数与续接语义、可重试/不可重试错误持久化边界、内部格式到模型协议的投影、驱动类型与 Mock/回放要求、rig 选型与 MSRV。

不负责：内部 thread 格式与错误上下文注记格式（见 [`threads.md`](threads.md)）、并发槽与重试等待队列（见 [`scheduler.md`](scheduler.md)）、事件 payload 与恢复流程（见 [`persistence.md`](persistence.md)）、工具实现与工具定义来源（见 [`tools.md`](tools.md)）、配置解析细节（见 [`kernel.md`](kernel.md)）、crate 依赖全表（见 [`repository.md`](repository.md)）。

## 分层与适配器边界

- **`agos-model`（L0 中性层）**：定义中性 `ModelInput`（canonical `messages`、中性 `ToolDefinition`、`annotations`（错误/记忆/系统注记关联）、`ModelOptions`、`CancellationToken`）、`ModelEvent`/`ModelStream`、`ModelDriver` trait、中性 `ModelError`、共享强类型封闭 `FinishReason`、确定性 Mock 驱动与**纯投影 helper**（不依赖 SDK/HTTP/tokio/存储/协议/Server）。模型选择/调度与工具定义来源由 Thread/hooks 注入，不进入 provider 类型。
- **`agos-model-rig`（L2 适配器层，唯一接触 `rig-core`/HTTP/`tokio` 的 crate）**：实现 `ModelDriver`，负责**内部类型 ↔ `rig-core` 外部类型的转换与投影**：把 `ModelInput` 投影/转换为 rig 消息与工具 schema、把 rig stream 归一化为 `ModelEvent`（文本/推理/工具调用增量/Completed/Error）、把 rig/SDK 错误映射为中性 `ModelError`、通过 drop/CancellationToken 取消；不做自动重试、不持久化、不写 Thread 状态、只依赖 `agos-model`（L0），不依赖 `agos-thread`/`agos-storage`/`agos-kernel`/`agos-bot`/`agos-tools` 或任何 L1/其他 L2 具体 crate。选定 `rig-core` v0.47.2（要求 MSRV 1.97.1）作为唯一真实驱动基础库。
- **注入路径（L2 组合根 → L1）**：`agos-server`（L2 组合根）按配置构造具体 `Arc<dyn ModelDriver>`（真实驱动由 L2 `agos-model-rig` 构造，Mock 由 L0 `agos-model` 构造；kernel 不构造具体驱动）并经 kernel 公开 `KernelConfig`/builder 注入，再由 kernel 写入各 Thread `ThreadDeps`；kernel 只依赖 `agos-model` 中性 trait，不依赖 `agos-model-rig`。产品 crate 中仅 `agos-server` 组合根依赖/注入 `agos-model-rig`；test-only benchmark crate `agos-memory-bench` 作为测试工具例外可直接依赖 `agos-model-rig`，不进入产品运行依赖。`agos-thread`/`agos-storage`/`agos-scheduler`/`agos-bot`/`agos-tools`/`agos-kernel` 均不得依赖 `rig-core`/`tokio`/`agos-model-rig`（`INV-REPO-4`、`INV-REPO-10`）。
- **接口要点**：`ModelDriver` 暴露 `driver_name()` 与 `model_name()`（`model_name()` 默认返回 `driver_name()`，具体驱动可覆盖；Mock 返回脚本可选 `name`，缺失返回 `mock`）；内核用两者为模型产出块写入 `Provenance::Model{driver, model}`，并按 `(driver, model)` 匹配调度模型池（见 [`scheduler.md`](scheduler.md)）。
- **驱动运行时生命周期与并发共享（`INV-MODEL-6`）**：`agos-model-rig` 必须使用进程级、生命周期覆盖全部在途调用的共享 Tokio multi-thread runtime 承载 rig/reqwest I/O 与共享连接任务；禁止为单次模型调用创建并销毁承载共享 HTTP/2 连接任务的 runtime。每个 `RigModelStream` 只持有共享 runtime 的 `Handle` 克隆并驱动自身流来源；单个流的完成、失败、取消或 drop 只释放自身流/来源，不得 shutdown 共享 runtime 或中断其他并发调用复用同一 reqwest 连接池/HTTP2 连接的在途请求。选用 multi-thread runtime 是让 `tokio::spawn` 的连接/IO 任务由后台 worker 驱动，调用线程在 `Handle::block_on` 中只驱动自己的流，避免 current-thread runtime 与并发阻塞拉取互相阻塞或死锁。
- **输入/输出/错误**：输入为 Thread 装配的 canonical `ModelInput`；输出归一化流式事件——文本增量、推理/思考内容（如有）、工具调用参数增量、用量统计（可选任意 JSON，内核不解释）、共享封闭 `FinishReason`、错误。`ModelError` 中性字段：`kind`（`cancelled`/`failed`/`driver`）、`message`、**最终分类** `retryable: bool`、机器可读 `agos_code`（驱动提供时填写，例如 Mock 脚本 `error.agos_code`，未提供 `None`）、可选 `retry_after_ms`、`http_status`、`provider_code`、`timeout`/`is_timeout` 等；不泄漏 SDK 类型。内核把终态模型错误映射为 `turn.failed` 的 `error` 时，`agos_code` 优先用 `ModelError.agos_code`，为 `None` 回退 `kind` 字符串；持久化终态错误 `retryable` 恒为 `false`。`turn.failed` 线格式见 [`protocol.md`](protocol.md)。
- **取消契约与槽位释放**（`INV-MODEL-5`）：`CancellationToken` 为纯 `std` 可通知取消令牌（原子标志 + 通知/回调，不引入 tokio/线程/sleep，取消请求非阻塞）；支持取消正在进行的请求，驱动收到取消后应尽快停止并返回取消结果或 `ModelError{kind:"cancelled"}`，不得继续产出有效响应。驱动不做任何持久化（不写数据库/事件日志/投影）。模型槽位只在对应模型工作线程/驱动实际返回后由内核回报调度核心幂等释放，不因取消请求或 `thread.interrupt` RPC 返回而提前释放/复用；取消后迟到的流事件/文本增量/工具调用/结果/错误一律丢弃，不写状态/消息/事件。`thread.interrupt`/生命周期强制终止产生的 `cancelled` 为不可重试终态错误；中断在 Thread lane 内即时发布取消终态（不等待 storage 确认）。
- **投影归属**：内部自定义内容块到 provider 形状的转换只发生在 ModelDriver 层（真实驱动用 `agos-model-rig` + `agos-model` 纯投影 helper）；Thread 只装配 canonical 输入，不调用渲染/投影（错误上下文/记忆块渲染 helper 由 driver 调用）。供应商 SDK 类型、HTTP 形状与鉴权细节只能存在于 `agos-model-rig` 内部。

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

- 具体驱动负责在返回 `ModelError` 前完成分类并把 HTTP/供应商错误映射为中性字段；无法识别时不得猜测为可重试，必须落为不可重试。M2 Mock 脚本 `error.retryable` 直接给出最终分类。opencode 最新实现的超时类型单独次数上限（固定 3）在 Agos 中配置化为 `[retry].max_timeout_retries`，默认按用户“无限重试”原则为 `-1`。

## 重试与退避策略（可配置）

- **可重试错误重试次数可配置**（全部配置化，不写死固定次数）。`[retry]` TOML 配置键、类型、默认值与校验（配置解析与覆盖见 [`kernel.md`](kernel.md)）：

| 配置键 | 类型与校验 | 默认值 | 语义 |
|---|---|---|---|
| `max_retry_attempts` | 整数；`<0` 无限制；`>=0` 最大重试次数 | `-1` | 不含首次请求：`0` = 不重试、`N` = 首次后最多重试 `N` 次（总尝试 `N+1`） |
| `max_timeout_retries` | 整数；`<0` 无限制；`>=0` 仅超时类错误最大重试次数 | `-1` | `0` = 超时错误不重试、`N` = 首次后最多重试 `N` 次；与 `max_retry_attempts` 同时生效，先到者限制超时类错误；耗尽转终态 `retry_exhausted` |
| `initial_delay_ms` | 非负整数（建议 `>0`） | `2000` | 首次重试基础延迟（参考 opencode 最新实现 2 秒） |
| `backoff_multiplier` | 整数 `>= 1` | `2` | 指数退避倍率（参考 opencode 最新实现 2 倍） |
| `max_delay_ms` | 正整数 `>= 1` | `10000` | 基础退避上限（参考 opencode 最新实现 10 秒上限，按每段间隔封顶） |
| `jitter_fraction` | 浮点 `0.0..=1.0` | `0.20` | 抖动比例（参考 opencode 最新实现调度抖动约 ±20%） |
| `retry_after_max_ms` | 非负整数 | `900000` | `Retry-After`/`retry-after-ms` 钳制上限（15min） |

- 退避公式（注入时钟计算，不睡眠；当前失败请求从 1 开始的尝试号 `attempt`，`r = attempt`）：
  - `base_ms = min(initial_delay_ms * backoff_multiplier^(r - 1), max_delay_ms)`；
  - 抖动因子 `factor = (1 - jitter_fraction) + 2 * jitter_fraction * u`，`u in [0,1)` 由 `hash(turn_id, r)` 确定性派生（**不使用随机数**，保证测试/重放确定）；`base_jittered_ms = ceil(base_ms * factor)`（抖动在封顶后应用）；
  - 若驱动提供 `Retry-After`（毫秒，`retry_after_ms`，M4 真实驱动可提供；M2 Mock 不依赖），`retry_after_floor_ms = clamp(retry_after_ms, 0, retry_after_max_ms)`，否则 `0`；
  - `delay_ms = max(base_jittered_ms, retry_after_floor_ms)`；`next_attempt_at = now + delay_ms`。
- 重试由内核/调度器以**内存状态**驱动：记录 `attempt_count`、仅最后一条 `last_error`、`next_attempt_at`（供指标/调试日志，不进入持久投影/模型投影），把该 turn 放入全局重试等待队列 `RetryWait`（不占槽、无大小限制、不计入 `max_queued_turns`，按 `next_attempt_at` 到期提升回 `Ready`，保留原 wake 序号与优先级），规则见 [`scheduler.md`](scheduler.md)。不做 Kubernetes 退避。
- 达到 `max_retry_attempts` 或 `max_timeout_retries` 时停止重试并写终态 `model.failed`：`agos_code="retry_exhausted"`、`retryable=false`，`message` 为固定前缀加最后一次错误摘要（不无限增长），该终态错误参与错误注入。
- 重启（含进程崩溃）后内存重试状态丢失，从最后已持久检查点重新发起模型请求（退避与计数重置）；**与 opencode 最新实现的差异**：opencode 最新实现持久 `session.retry.scheduled` 事件，Agos 按用户决定**可重试错误与重试计划不持久化**（不写事件日志/数据库），避免 append-only 日志膨胀。

## 错误持久化、上下文注入与恢复

- **可重试错误与重试等待完全不持久化**：不写事件日志、不落库、不追加投影、不产生 `turn.failed`；**不写 `model.requested`、不写 `turn.started`、不写 `model.attempt_failed`/重试计划或任何数据库行**。同一未终止 turn 只在首次用户请求/模型请求节点写一次 `model.requested`，重试只是同一开放 turn 内重新尝试模型请求；成功时与既有 `model.requested` 按同一 `turn_id`/`reply_message_id` 配对写 `model.responded`（`turn.started`/`turn.completed` 各至多一次），耗尽时以同一 `turn_id`/`reply_message_id` 写终态 `model.failed`（`agos_code="retry_exhausted"`，`turn.failed` 至多一次）；同一 turn 至多一个终态响应/失败，重复提交被拒绝或幂等去重。内存重试状态崩溃/重启后丢失，恢复时从既有已持久开放 `model.requested` 重新发起请求且不新增 `model.requested`，退避/计数重置。
- **不可重试错误持久化**：写终态 `model.failed`（error 含 `agos_code`/`message`/`retryable=false`），持久化为 Thread 事件批次异步尽力落盘（见 [`persistence.md`](persistence.md)）。投影到 ModelDriver 时只注入**最近一条**已持久终态错误到其之后交付的下一条**由 `item_type="user"` 的 inbox 项交付产生的 canonical 消息**投影中（判定依据 `inbox.delivered` payload 或投影 Message 的 `item_type`：`user` 才注入、`synthetic` 不注入；`source.kind` 可为 `user` 或 `client`；确定性 `<agos_error_context>...</agos_error_context>` 格式、provenance 与稳定性规则见 [`threads.md`](threads.md) 的「错误上下文投影」）；仅追加到该用户消息模型投影尾部，不改写持久化原文或更早轮次。可重试错误忽略且不注入。
- **强制终止/中断/重启清理**：生命周期操作与 `thread.interrupt` 对在途模型请求产生不可重试终态 `agos_code="cancelled"`、`retryable=false`，由 Thread lane 按 [`persistence.md`](persistence.md) 的关闭顺序发布 `model.failed`（生命周期强制终止先关闭工具/Job、再写 `model.failed(cancelled)`、最后 tombstone，tombstone 后不再追加消息/事件；用户中断按同样工具/Job 关闭顺序写取消终态与 `model.failed(cancelled)`/必要 `step.checkpointed`、`execution.interrupted`）；操作立即返回不等待 storage 落盘、不等待在途请求退出，随后异步通知取消；槽位在实际返回后幂等释放、迟到结果丢弃；不重试。重启恢复清理被截断的模型尝试也写 `model.failed(cancelled)`，随后按恢复规则（顶层自动续跑、子线程不续跑、上限耗尽）处理。终态失败后的下一条 user 输入开启新 turn，上下文含旧用户消息及最近前置错误注记与新消息。
- **重启恢复与自动续跑**：只有顶层（`parent_thread_id == null`）且未被用户中断意图标记的未终止 turn 会自动恢复；**子线程（`parent_thread_id != null`）重启不自动恢复**（不采用 opencode 最新实现子线程自动恢复逻辑，也不设子线程 10 次上限），其未完成工作统一关闭为 `cancelled`，等待父线程后续显式操作（见 [`persistence.md`](persistence.md)）。未终止顶层 turn 的截断模型尝试（`model.requested` 无终态响应）先写 `model.failed(cancelled)` 关闭被截断尝试；随后若触发周期自动恢复次数未超过 `[recovery].max_restart_resume_attempts`（默认 `10`，整数 `>=0`；允许最多 N 次自动恢复），写 `turn.resumed` 并投递确定性重启续接说明 synthetic inbox 项（文本 `The server restarted while you were working. Continue from where you left off without repeating completed work.`，metadata `{notice:"restart"}`，默认 `delivery="steer"`、`wake=true`）后重新发起模型请求；不重复交付/消费用户输入。每次恢复注入的续接说明在事件/模型上下文可见。超过上限写不可重试终态 `model.failed`：`agos_code="resume_exhausted"`、`retryable=false`、`message="Execution was interrupted repeatedly and will not be resumed automatically."`；该触发周期不再自动续跑，错误保留供后续最近错误注入。用户中断标记（`execution.interrupted(reason="user")`）与取消终态同批发布，已持久时阻止重启自动恢复/续跑，需下一次 send/steer/resume 才继续；若该批尾部未持久化则按恢复回到操作前状态（接受取舍）。

## 需要支持的驱动与 Mock 契约

v0 至少支持三类驱动，共用同一 `ModelDriver` 接口：

1. **OpenAI 兼容驱动**：配置 `base_url` + `api_key` + model，可直接对接测试环境可用模型服务或外部网关（由 `agos-model-rig` 通过 rig-core provider 适配实现）。
2. **多协议驱动**：接入多家原生协议模型，由 `agos-model-rig` 通过 rig-core 单一依赖实现（技术选型结论见 ADR-0021）。
3. **Mock 驱动**：位于 `agos-model`，确定性脚本化响应与录制回放，用于调度、记忆、压缩、崩溃恢复的自动化测试；不依赖真实模型即可回放完整闭环。M2 Mock 保持严格脚本回放，不依赖 Retry-After 或真实网络。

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
    {"error": {"agos_code": "model_unavailable", "message": "boom", "retryable": true}}
  ]
}
```

每个步骤对象可省略 `expect`，并在以下两种结果中二选一（成功字段与 `error` 不得混用）：

- **成功响应**：必填 `text_chunks`（`string[]`）与 `finish_reason`（共享封闭枚举 `FinishReason` 的 6 个 wire 值之一，见 [`protocol.md`](protocol.md)）；可选 `usage`（任意 JSON，内核不解释）；可选 `reasoning_deltas`（`string[]`，在文本前产出推理增量）；可选 `tool_call_deltas`（`{index: u32, call_id?: string, name?: string, arguments_delta?: string}` 数组，在文本后产出工具调用增量；`arguments_delta` 省略默认空串）。事件顺序固定为推理增量、文本增量、工具调用增量、终止 `Completed`；M1 内核忽略 `reasoning_deltas`/`tool_call_deltas`，M2 fake 工具测试路径可归一化为内部 ToolCall 内容块（真实工具循环 M4）。
- **失败响应**：必填 `error` 对象 `{agos_code: string, message: string, retryable: bool}`（三字段不可省略，不得其他字段）；产出终止错误事件，`ModelError.kind="failed"`、`message`/`agos_code`/`retryable` 取脚本值（最终分类）。
- `expect` 只允许 `{"fingerprint": string}` 或 `{"subset": <JSON>}` 之一；同时出现/皆缺/其他字段拒绝。`fingerprint` 精确比较 `ModelInput` 的 fingerprint；`subset` 对归一化请求 JSON 递归匹配（对象只匹配脚本键、请求可含多余键；数组等长逐项递归；标量相等）。
- 归一化请求 JSON 是纯投影（由 `agos-model` helper 生成），只包含模型相关字段：`messages`（`source`、`item_type`（`user`/`synthetic` 或 `null`）、投影 `role`（`system`/`user`/`assistant`，由 `source`+`item_type` 确定，与真实驱动同一 helper）、`content` 含 `type`/`text`/`provenance`）、`tools`（`name`/`description?`/`parameters`）、`options`；`source`/`provenance` 复用 [`protocol.md`](protocol.md) 的 tagged 形状（`provenance` 另含 `system`，`model` provenance 携带 `driver`/`model`）；`description` 缺失省略，`parameters`/`options` 原样 JSON；`fingerprint` 同步覆盖 `source`/`item_type`/`role`/内容/tools/options，使同内容不同 `item_type`（synthetic user-role 与 system 注记）在归一化与指纹中可区分；消息 ID、Thread ID、时间戳、`wake`、`dedup_key`、取消状态、`attempt_count`/`last_error`/`next_attempt_at` 均不进入投影。
- **前缀保持 fork 投影契约**（`INV-THREAD-8` / `INV-MODEL-3`）：同一 Bot/模型/工具定义/系统提示/记忆块渲染规则下，fork 已复制历史前缀的消息序列/token 归一化表示必须与源线程 fork 时点一致；复制消息 ID/thread ID 不得改变前缀渲染（`normalized_json()`/`fingerprint()` 不含 ID；若未来缓存键/归一化含 ID 必须保证共享内容前缀缓存键并增加测试）；fork 运行中工具取消结果与 `<agos_forked>` 提示只追加复制前缀之后，`thread.forked` 不渲染模型消息；源线程后续新消息/待交付 inbox 不影响已复制前缀；M4 真实驱动如支持供应商前缀缓存必须允许复用共享到复制历史尾部的前缀缓存。
- 规则：`name` 标识脚本，Mock `model_name()` 优先返回它、缺失返回 `mock`；步骤按顺序消费，未知字段/缺失必填/成功失败混用/`expect` 非法均拒绝；请求与当前步骤断言不匹配或步骤耗尽，Mock 返回硬错误（不可重试），不得静默降级/补全；请求开始前已取消，Mock 返回取消结果且不消费当前步骤；完全确定性（不睡眠、不使用随机数、不读取真实墙钟，时间/ID 由内核注入）；脚本路径通过内核配置指定（见 [`kernel.md`](kernel.md)）；仓库提供示例脚本，测试夹具可放 `crates/agos-model/tests/fixtures/`；真实驱动录制/回放 cassette 属 M4。
- **取消与槽位测试计划**：测试用可控阻塞 fake ModelDriver（测试同步原语/通道阻塞并响应取消令牌，不使用真实 sleep，不属于产品驱动）验证取消后驱动尽快停止返回、取消请求/`thread.interrupt` 返回不提前释放模型槽位、驱动实际返回后槽位幂等释放且并发不超卖；取消/返回后的迟到流事件/增量/工具调用/结果/错误全部丢弃不写状态/事件/投影；中断发布后未落盘尾部丢失按持久状态恢复且迟到结果不覆盖终态；驱动不执行任何持久化写入。

## 转换与投影语义

- 内部自定义内容块（`memory_context`、错误上下文注记、工具失效注记、synthetic 输入、系统注记等）由 ModelDriver 投影层按供应商能力投影；不得丢失来源标识或篡改角色语义，规则见 [`threads.md`](threads.md)、[`memory-retrieval.md`](memory-retrieval.md) 与 [`tools.md`](tools.md)。
- 动态记忆块（`memory_context`：唤醒注入的 rules 入口/检查说明 + facts/knowledge 索引/摘要 + 记忆使用说明 + 省略提示，不含完整正文/真实路径）由 Thread 作为尾部 hook 贡献追加，转换层不得搬到系统提示词顶部。目标协议要求上下文位于当前用户角色消息或请求中（OpenCode 风格）时，ModelDriver **可以**把 `memory_context` 投影到当前用户角色消息或出站请求中，但必须：使用显式稳定标记 `<agos_memory_context>` 风格并保留 provenance；不修改持久化用户原文或更早轮次；确定性稳定渲染；保证已提交前缀投影字节/token 稳定，只有显式上下文压缩可改变旧前缀（`INV-THREAD-8`）。`MemoryContext` annotation/投影 helper 保留用于该注入；旧变更块投影概念与 `ModelAnnotation::MemoryChange`/`render_memory_change` 已不再属于接受设计，作为清理计划由后续 P2 代码包删除（当前代码残留不用于新规范）。
- 错误上下文注记按 [`threads.md`](threads.md) 的 `<agos_error_context>` 规则确定性投影到对应用户消息，保留 `system` provenance，不修改持久化原文；工具失效注记按 [`tools.md`](tools.md) 的 `<agos_tool_unavailable>` 规则作为模型投影尾部系统说明输出（`system` 来源/provenance、固定标记+确定性 JSON），与错误上下文独立并存，不修改持久化原文/旧前缀。synthetic 输入参考 opencode 最新实现投影为用户角色消息，但保留内部非用户 `source`/`provenance` 与确定性 `<shell>`/`<subagent>`/重启续接说明标记，不伪装用户原文；`ModelAnnotation::Synthetic` helper 显式携带原始 `source`/`provenance` 并原样用于投影消息，投影结果固定 `item_type=synthetic`（因此 `projected_role` 始终为 user 角色，即使原始 source 为 `System`/重启续接说明）且保留稳定标记；M2 Thread 不调用该 annotation（synthetic 走 canonical `Message` 路径保留来源与标记），M3/M4 扩展接入时复用。
- 稳定的记忆索引/系统说明可放系统提示词；内容改变时接受模型前缀缓存失效。
- 模型返回工具调用以内部 ToolCall 内容块追加到 thread store，再由工具子系统执行（见 [`tools.md`](tools.md)）；M2 冻结 `ContentBlock::ToolCall`/`ToolResult` 领域类型，协议转换层工具块/工具调用增量映射在 M4 完善（`agos-model-rig`）。`wait` 工具作为普通模型工具定义进入工具列表（Agos 扩展），其结果/错误按普通工具结果块处理，不新增模型协议特殊格式。
- ModelDriver 必须把供应商结束原因归一化为共享强类型封闭 `FinishReason`（wire snake_case `stop`/`length`/`tool_calls`/`content_filter`/`error`/`unknown`）；未识别值映射 `unknown`，原始值只可保留内部 provenance/诊断，不得作为任意 wire 字符串输出。
- 模型返回有效响应时（即使归一化 `finish_reason` 为 `content_filter`/`error`/`unknown`）产生完成结果并携带归一化结束原因；仅当调用失败、超时、取消或传输/协议错误且没有有效完成响应时产生错误结果。重试与错误分类按本节与 [`persistence.md`](persistence.md) 处理。

## 调研记录与工具链（非规范性）

- **Rig**（`rig-core` v0.47.2，已选定）：统一 20+ 模型供应商，带流式、typed tools 等能力；Agos 只使用其模型供应商/流式层，`agos-model-rig` 做内部类型 ↔ rig 类型转换/投影与错误归一化，不采用其 agent loop/记忆编排。其 MSRV 要求 Rust **1.97.1**；本地/主 CI 使用 1.101.0 验证，CI 另有 1.97.1 MSRV check job。
- **genai**（v0.7.7，曾对比未选）：多协议接入贴近“只做模型接入”，但不作为本决策依赖。
- **外部 LLM 网关**（LiteLLM、Bifrost 等）：可作运维层选项，不作为内核硬依赖。
- **MSRV/工具链**：根 `Cargo.toml` `rust-version = "1.97.1"`（最低支持）；`rust-toolchain.toml` 与主 CI job pin Rust 1.101.0，CI 另有 MSRV job 运行 `cargo +1.97.1 check --workspace --locked`；`deny.toml` 核对 rig/tokio/reqwest 传递依赖许可（CI 含非阻塞 cargo-deny job）。manifest 守卫断言 L2 `agos-model-rig` 是唯一依赖 rig-core/HTTP/tokio 的 crate、只依赖 workspace `agos-model`、产品 crate 中仅 `agos-server` 组合根可依赖它；test-only benchmark crate `agos-memory-bench` 作为测试工具例外可直接依赖 `agos-model-rig`，不进入产品运行依赖，且不被 L0/L1 或其他产品扩展 crate 依赖；`agos-model` 保持仅 domain/serde/serde_json 与禁 SDK/tokio/HTTP 守卫。
- **验证风险与 M4 边界**：本机已验证 Rust 1.101.0 的全量检查/测试与 Rust 1.97.1 的 `cargo check --workspace --locked`；1.97.1 由根 `rust-version`、rig-core 0.47.2 元数据与 CI MSRV job 固定；本机无 `cargo-deny`，已用 `cargo metadata` 核对 271 个包的许可表达式均被 `deny.toml` 覆盖或含允许 OR 分支，CI 的 cargo-deny job 为 `continue-on-error` 非阻塞检查（结果以 CI 运行环境为准）。M4 启用真实 provider 前仍需覆盖真实 reqwest 连接复用、超时与 `Retry-After` 解析、录制/回放；真实 provider 配置键与网络联调仍属 M4。

## 实现状态

- **`agos-model`（L0）**：已实现 `ModelInput`（canonical `messages`、`ToolDefinition`、`annotations`（错误上下文/记忆上下文/synthetic/系统注记关联）、`ModelOptions`、`CancellationToken`）、`ModelDriver` trait（`driver_name`/`model_name`/`stream`）、`ModelEvent`/`ModelStream`、中性 `ModelError`（最终 `retryable: bool`、可选 `agos_code`/`retry_after_ms`/`http_status`/`provider_code`、`timeout`/`is_timeout`）、纯 std `CancellationToken`（AtomicBool + 一次性回调通知，无线程/tokio/sleep，取消非阻塞）、纯投影 helper（错误上下文/记忆上下文/synthetic 标记/工具失效注记渲染、`projected_role` 角色投影与消息投影规则）及确定性 Mock 驱动（严格脚本回放、错误分类、取消不消费步骤）；旧请求类型已删除，不保留兼容别名。Thread 在 M2 实际装配的 annotations 仅 `ErrorContext`（下一用户消息尾部）与 `ToolUnavailable`（全部 canonical 消息后的尾部 system 注记）；`MemoryContext` 与 `Synthetic` annotation helper 已实现并测试，分别等待 M3a 记忆注入接入与 M3/M4 synthetic 投影路径；旧 `ModelAnnotation::MemoryChange`/`render_memory_change` 保留为当前代码残留，按清理计划在后续 P2 代码包删除（不得被新记忆方案使用），M2 的 synthetic 输入仍作为带非用户 source/provenance 与稳定标记的 canonical `Message` 装配。
- **`agos-model-rig`（L2）**：已实现 `RigModelDriver`、`RigModelConfig`/`RigProvider`（OpenAI、OpenAI-compatible、Anthropic、Gemini，支持 provider/model/base_url/api_key）与 `ModelDriver`：`ModelInput` 经纯投影 helper 转换为 rig 请求（消息/工具 schema/选项/系统与注记），rig stream 归一化为中性 `ModelEvent`（文本/推理/工具调用增量、Completed/usage、封闭 `FinishReason`），rig/SDK/HTTP 错误映射为中性 `ModelError`（最终可重试分类、agos_code、retry_after_ms、http_status、provider_code、timeout/cancelled 等；未知默认不可重试），支持 `CancellationToken`/drop 取消并丢弃迟到事件；使用进程级共享 multi-thread Tokio runtime（各流只持有 `Handle` 克隆，单流 drop 不销毁 runtime）；不做自动重试、不持久化、不写 Thread 状态/存储/kernel。默认测试离线、不访问真实网络，含本地 TLS+HTTP/2 mock 并发流回归测试。
- **组合根与真实驱动边界**：`agos-server`（L2）通过 `ModelDriverConfig`/`build_model_driver` 唯一构造 Mock 或 Rig 驱动并经 kernel 公开 builder/`ServerPorts` 注入；M2 默认由 `mock_script` 选择 Mock，真实 provider 配置键、provider 网络联调与录制回放属 M4，不新增未确认的 `config.toml` 配置键。`rig-core` 锁定 v0.47.2；`agos-model-rig` 仅依赖 workspace `agos-model`，外部依赖限于 rig/HTTP/tokio 实现所需 crate，由 manifest 守卫与 `cargo tree` 验证。test-only benchmark crate `agos-memory-bench` 作为测试工具例外可直接构造 `RigModelDriver`，仅用于评测 runner 的 read eval 轮，不进入产品运行依赖。

## 约束

- **INV-MODEL-1**：内核其他模块不得依赖具体供应商协议或 SDK 类型；只通过中性请求/事件类型交互；L2 `agos-model-rig` 是唯一接触 `rig-core`/HTTP/`tokio` 的适配器 crate，只依赖 L0 `agos-model`，且不被 thread/storage/scheduler/bot/tools/kernel 依赖；具体驱动（含 Mock）由 L2 组合根构造并经 kernel 公开注入 API 传入；产品 crate 中仅 `agos-server` 组合根依赖 `agos-model-rig`，test-only benchmark crate `agos-memory-bench` 作为测试工具例外可直接依赖，不进入产品运行依赖。
- **INV-MODEL-2**：内部 thread 内容块到模型协议的转换只发生在 ModelDriver 层（真实驱动经 `agos-model-rig` 与 `agos-model` 纯投影 helper），见 [`threads.md`](threads.md)。
- **INV-MODEL-3**：ModelDriver 对记忆注入块（`memory_context`）、错误上下文注记、工具失效注记与 synthetic 输入的投影必须保留 provenance、使用显式稳定标记，且不得修改持久化原文或更早轮次；已提交前缀的投影必须字节/token 稳定，渲染确定；fork 已复制前缀的模型投影必须与源线程在 fork 时点一致（前缀保持），fork 新增内容只允许追加尾部。
- **INV-MODEL-4**：ModelDriver 必须把供应商结束原因归一化为共享封闭枚举 `FinishReason` 的 6 个 wire 值之一；未识别值映射为 `unknown`，原始值仅可保留在内部诊断/provenance，不得作为任意 wire 字符串泄漏。
- **INV-MODEL-5**：`CancellationToken` 必须为纯 `std` 非阻塞可通知取消令牌（原子标志 + 回调/通知，不引入 tokio/线程/sleep）；驱动必须响应 `CancellationToken` 与 drop 尽快停止在途请求并返回取消结果或不可重试 `ModelError{kind:"cancelled"}`，不得继续产出有效响应；取消后迟到的文本/推理/工具调用增量/结果/错误必须丢弃，不写状态/消息/事件，已完成流不得被后续取消改写。
- **INV-MODEL-6**：`agos-model-rig` 必须使用进程级共享、生命周期覆盖全部在途调用的 Tokio multi-thread runtime 承载 rig/reqwest I/O 与共享连接任务，不得为单次模型调用创建并在流结束时销毁承载这些任务的 runtime；单个流的完成、失败、取消或 drop 只能释放自身流/来源，不得关闭共享 runtime 或中断同一共享 reqwest 连接池上其他并发在途流。

## 已解决历史问题

- **Q-MODEL-1**（已解决，不计入待定问题，保留编号供历史 ADR/规范引用）：多协议驱动选择 `rig-core` v0.47.2 的供应商/流式层，由唯一适配器 crate `agos-model-rig` 做类型转换/投影与错误归一化（见 [ADR-0021](../decisions/ADR-0021-model-rig-adapter-and-msrv.md)）。

## 待定问题

- **Q-MODEL-2**：模型选择粒度：Bot 级默认模型还是 Thread 级可覆盖？是否按任务（提取/检索/回复）使用不同模型？
- **Q-MODEL-3**：M2 已决议错误二分分类、可配置重试/退避参数、可重试错误与重试计划不持久化、重启恢复续接/上限与错误注入；剩余真实驱动的具体超时值、供应商错误到分类的详细映射与 Retry-After 解析随 M4 驱动实现确定。
- **Q-MODEL-4**：推理内容/思考块的保留与投影策略。
