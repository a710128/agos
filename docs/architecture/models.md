# 模型接入

状态：accepted（2026-12-28）

## 范围

负责：ModelDriver 接口边界、模型错误分类、重试与退避策略、可重试/不可重试错误的持久化边界、内部格式到模型协议的转换、需要支持的驱动类型、Mock/回放要求。

不负责：内部 thread 格式与错误上下文注记格式（见 [`threads.md`](threads.md)）、并发槽与重试等待队列（见 [`scheduler.md`](scheduler.md)）、持久事件 payload（见 [`persistence.md`](persistence.md)）、工具实现（见 [`tools.md`](tools.md)）。

## ModelDriver 边界

内核通过统一的 `ModelDriver` 接口调用模型：

- 输入：Agos 内部格式装配出的模型请求，包括内容块序列、工具定义、模型参数与取消令牌。
- 输出：归一化的流式事件——文本增量、推理/思考内容（如有）、工具调用参数增量、用量统计（可选任意 JSON，内核 M2 不解释其字段）、共享强类型枚举的结束原因、错误。
- 错误：`ModelError` 携带粗分类 `kind`（`cancelled`/`failed`/`driver`）、`message`、**最终分类** `retryable: bool`（所有错误必须明确归为可重试或不可重试两类，不再有未分类歧义）与机器可读失败码 `agos_code`（驱动可提供时填写，例如 Mock 脚本的 `error.agos_code`，未提供为 `None`）。内核把终态模型错误映射为 `turn.failed` 的 `error` 时，`agos_code` 优先使用 `ModelError.agos_code`，为 `None` 时回退 `kind` 字符串；持久化终态错误 `retryable` 恒为 `false`。`turn.failed` 线格式见 [`protocol.md`](protocol.md)。
- 支持取消正在进行的请求（取消令牌）；取消后立即释放并发槽。强制终止产生的 `cancelled` 为不可重试终态错误。
- 供应商 SDK 类型、HTTP 形状、鉴权细节只能存在于 ModelDriver 实现内部。
- 接口暴露 `driver_name()` 与 `model_name()`；`model_name()` 默认返回 `driver_name()`，具体驱动可覆盖（Mock 返回脚本可选 `name`，缺失返回驱动名）。内核用这两个标识为模型产出块写入 `Provenance::Model{driver, model}`，并按 `(driver, model)` 匹配调度模型池（见 [`scheduler.md`](scheduler.md)）。

## 错误分类

所有模型错误最终必须二分为**可重试**与**不可重试**；未知/未分类错误默认**不可重试**。已知分类样例：

| 类别 | 可重试 | 样例 |
|---|---|---|
| 网络/传输临时失败 | 是 | 连接重置、DNS/连接超时、可重试的传输中断 |
| 限流/服务端临时错误 | 是 | HTTP 429、HTTP 5xx |
| 请求超时 | 是 | 驱动自身超时且未获得有效响应 |
| 鉴权/权限 | 否 | HTTP 401/403、凭据缺失 |
| 参数/请求非法 | 否 | HTTP 400/422、模型或参数不被支持 |
| 上下文溢出 | 否 | context length/overflow 类错误 |
| 取消/强制终止 | 否 | `kind=cancelled`、生命周期强制终止（`agos_code="cancelled"`） |
| 未知/其他 | 否 | 无法分类或驱动未标记的错误（默认不可重试） |

- 具体驱动负责在返回 `ModelError` 前完成分类；驱动无法识别时不得猜测为可重试，必须落为不可重试。M2 Mock 脚本的 `error.retryable` 直接给出最终分类。

## 重试与退避策略

- **可重试错误无限重试，不设最大次数**（用户明确不担心饥饿/无限重试；v0 不做 K8s 退避）。不可重试错误立即进入终态失败，不重试。
- 退避参数参考 opencode V1 `session/retry.ts`：初始延迟 `2000ms`、倍率 `2`、抖动 ±25%、无 header 上限 `30000ms`（`RETRY_MAX_DELAY_NO_HEADERS=30000ms`）。`attempt` 从 1 计（首次请求 attempt=1），延迟公式（注入时钟计算，不 sleep）：
  - 基础值 `base_ms = min(2000 * 2^(attempt - 1), 30000)`；
  - 抖动因子 `j in [-0.25, +0.25]` 由 `hash(turn_id, attempt)` 确定性派生（不使用随机数），使测试与重放完全确定；
  - `delay_ms = min(base_ms * (1 + j), 30000)`，结果非负整数毫秒；`next_attempt_at = now + delay_ms`。
  - 若 M4 真实驱动提供 `Retry-After`（毫秒），则优先于上述公式，并钳制到 `[0, 30000]` 毫秒；M2 Mock 不依赖 Retry-After，解析细节随 M4 驱动（见 `Q-MODEL-3`）。
- 重试由内核/调度器以内存状态驱动：调度核心记录 `attempt_count` 与仅最后一条 `last_error`（供指标/调试日志，不进入任何持久投影，投影到 ModelDriver 时直接忽略），把该 turn 放入全局重试等待队列 `RetryWait`（不占槽，按 `next_attempt_at` 到期提升回 `Ready`，保留原 wake 序号与优先级），规则见 [`scheduler.md`](scheduler.md)。

## 错误持久化与上下文注入

- **可重试错误不持久化**：不写事件日志、不落库、不追加投影、不产生 `turn.failed`；`model.attempt_failed` 不作为持久事件存在。内核/调度器内存重试状态在进程崩溃或重启后丢失，恢复时从最后持久化检查点重新发起模型请求，退避与计数重置（刻意取舍，避免 append-only 日志膨胀）。
- **不可重试错误持久化**：由内核写入终态 `model.failed` 事件（error 含 `agos_code`/`message`/`retryable=false`），并在后续投影到 ModelDriver 时通过确定性注记注入到对应用户消息的投影中（`<agos_error_context>...</agos_error_context>` 格式、provenance 与稳定性规则见 [`threads.md`](threads.md) 的「错误上下文投影」）；不改写持久化原始用户消息，不修改更早轮次。可重试错误忽略且不注入。
- **强制终止**：生命周期操作（`thread.terminate`/`thread.delete`/`bot.delete`）对在途模型请求立即触发不可重试终态错误 `agos_code="cancelled"`、`retryable=false`，取消在途请求并持久化 `model.failed` 后写 tombstone（顺序见 [`persistence.md`](persistence.md)）；不重试。终态失败后新用户消息开启新 turn，并把已持久化的不可重试错误注入模型上下文。

## 需要支持的驱动

v0 至少实现三种驱动，共用同一接口：

1. **OpenAI 兼容驱动**：配置 `base_url` + `api_key` + model，可直接对接测试环境中可用的模型服务或外部网关。
2. **多协议驱动**：接入多家原生协议模型，具体基于成熟 Rust SDK 还是自研薄适配由 spike 决定（见 `Q-MODEL-1`）。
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

- **成功响应**：必填 `text_chunks`（`string[]`，按数组顺序确定性产出文本增量）与 `finish_reason`（共享封闭枚举 `FinishReason` 的 6 个 wire 值之一，见 [`protocol.md`](protocol.md)）；可选 `usage`（任意 JSON，M1/M2 内核不解释字段）；可选 `reasoning_deltas`（`string[]`，在文本前产出推理增量）；可选 `tool_call_deltas`（`{index: u32, call_id?: string, name?: string, arguments_delta?: string}` 数组，在文本后产出工具调用增量；`arguments_delta` 省略时默认为空字符串）。事件顺序固定为推理增量、文本增量、工具调用增量、终止 `Completed`；M1 内核忽略 `reasoning_deltas` 与 `tool_call_deltas`，M2 工具 fake 测试路径可将其归一化为内部 ToolCall 内容块（真实工具循环 M4）。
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

其中 `source` 与 `provenance` 复用 [`protocol.md`](protocol.md) 的 `kind` tagged 形状（`provenance` 另含 `system`，`model` provenance 携带 `driver` 与 `model`）；`description` 缺失时省略，`parameters` 与 `options` 为原样 JSON；消息 ID、Thread ID、时间戳、`wake`、`dedup_key` 与取消状态均不进入该投影。内存中的 `attempt_count`/`last_error` 也不得进入该投影。

规则：

- 可选 `name` 字段标识脚本；Mock 的 `model_name()` 优先返回它，缺失时返回驱动名 `mock`。该标识与 `driver_name()` 一起由内核写入回复块的 `Provenance::Model{driver, model}`。
- 步骤按顺序消费；未知字段、缺失必填字段、成功/失败字段混用、`expect` 双选/空对象或其他形状均作为脚本解析错误拒绝。
- 请求与当前步骤断言不匹配，或脚本步骤耗尽时，Mock 驱动必须返回硬错误（不可重试），不得静默降级或自动补全。
- 请求开始前若已取消，Mock 驱动必须返回取消结果且不消费当前步骤。
- Mock 驱动必须完全确定性：不睡眠、不使用随机数、不读取真实墙钟；时间与 ID 由内核注入（见 [`threads.md`](threads.md)）。
- 脚本路径通过内核配置指定（见 [`kernel.md`](kernel.md) 的「运行目录与配置」）；仓库内提供示例脚本；测试夹具可放在 `crates/agos-model/tests/fixtures/`。
- 真实驱动的录制/回放（cassette）属于 M4，不纳入 M2 Mock 契约。

## 调研记录（2026-12，非规范性）

- **Rig**（`rig` / `rig-core`，v0.47.2）：统一 20+ 模型供应商，带 agent loop、typed tools、MCP 集成；功能全但编排抽象较重。可考虑只使用其 provider 层。
- **genai**（v0.7.7）：以多协议多模型 provider 接入为定位，支持原生协议与自定义 OpenAI 兼容端点，更贴近“只做模型接入”的需求。
- **外部 LLM 网关**（LiteLLM、Bifrost 等）：通过 OpenAI 兼容协议汇聚多供应商；可作为运维层选项，但不应成为内核硬依赖。

任何第三方库都只能存在于 ModelDriver 实现内部，且选型必须用 spike 验证工具调用、流式、取消与用量字段。

## 转换语义

- 内部自定义内容块（`memory_context`、`MemoryChangeBlock`、错误上下文注记、系统注记等）由转换层按供应商能力投影；不得为了适配丢失来源标识或篡改角色语义，规则见 [`threads.md`](threads.md)。
- 动态记忆块由内核追加在 Thread 尾部，转换层不得搬到 system prompt 顶部。目标协议要求上下文位于当前用户角色消息或请求中（OpenCode 风格）时，ModelDriver **可以**把 `memory_context` 与 `MemoryChangeBlock` 投影到当前用户角色消息或出站请求中，但必须：使用显式稳定标记 `<agos_memory_context>` 风格并保留 provenance；不修改持久化用户原文或更早轮次；使用确定性稳定渲染；保证已提交前缀投影字节/token 稳定，只有显式上下文压缩可改变旧前缀（`INV-THREAD-8`）。
- 错误上下文注记按 [`threads.md`](threads.md) 的 `<agos_error_context>` 规则确定性投影到对应用户消息，保留 `system` provenance，不修改持久化原文。
- 稳定的记忆索引/系统说明可放在 system prompt；内容改变时接受 KV cache 前缀失效。
- 模型返回的工具调用以内部 ToolCall 内容块追加到 thread store，再由工具子系统执行（见 [`tools.md`](tools.md)）；M2 冻结 `ContentBlock::ToolCall`/`ToolResult` 领域类型，协议转换层的工具块/工具调用增量映射在 M4 完善。
- ModelDriver 必须把供应商特定结束原因归一化为共享强类型封闭枚举 `FinishReason`（wire snake_case 值 `stop`、`length`、`tool_calls`、`content_filter`、`error`、`unknown`）；未识别值映射为 `unknown`，原始值只可保留在内部 provenance/诊断，不得作为任意 wire 字符串输出。
- 模型返回有效响应时（即使归一化 `finish_reason` 为 `content_filter`/`error`/`unknown`）产生完成结果并携带归一化结束原因；仅当调用失败、超时、取消或传输/协议错误且没有有效完成响应时产生错误结果。重试与错误分类按本节与 [`persistence.md`](persistence.md) 处理。

## 约束

- **INV-MODEL-1**：内核其他模块不得依赖具体供应商协议或 SDK 类型；只通过内部请求/事件类型交互。
- **INV-MODEL-2**：内部 thread 内容块到模型协议的转换只发生在 ModelDriver 层，见 [`threads.md`](threads.md)。
- **INV-MODEL-3**：ModelDriver 对记忆块与错误上下文注记的投影必须保留 provenance、使用显式稳定标记，且不得修改持久化原文或更早轮次；已提交前缀的投影必须字节/token 稳定，渲染确定。
- **INV-MODEL-4**：ModelDriver 必须把供应商结束原因归一化为共享封闭枚举 `FinishReason` 的 6 个 wire 值之一；未识别值映射为 `unknown`，原始值仅可保留在内部诊断/provenance，不得作为任意 wire 字符串泄漏。

## 待定问题

- **Q-MODEL-1**：多协议驱动选择 genai、Rig provider 层还是其他 SDK；需 spike 验证后补 ADR。
- **Q-MODEL-2**：模型选择粒度：Bot 级默认模型还是 Thread 级可覆盖？是否按任务（提取/检索/回复）使用不同模型？
- **Q-MODEL-3**：M2 已决议错误二分分类、无限重试、opencode 退避参数、可重试错误不持久化与不可重试错误注入；剩余真实驱动的具体超时值、供应商错误到分类的映射细节与 Retry-After 解析随 M4 驱动实现确定。
- **Q-MODEL-4**：推理内容/思考块的保留与投影策略。
