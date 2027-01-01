# 模型接入与投影

状态：accepted（2027-01-01）

## 范围

负责：

- `agos-model` 的中性 `ModelDriver`/`ModelInput`/`ModelEvent`/`ModelError`/取消/确定性 Mock、投影 helper、`normalized_json` 与 `fingerprint`。
- `agos-model-rig` 真实驱动适配：唯一接触 rig-core/tokio/HTTP 的 crate，共享 runtime、错误映射、推理内容渲染、取消。
- `Full`/`TaskScoped` 模型投影规则、`TailBlock`（Context/Notice）、错误上下文与工具失效注记的投影位置约定。
- 模型错误分类与重试边界（重试策略执行属线程/调度）；MSRV 约束。

不负责：

- Thread 历史段链、task window 定义与 gate/settled（见 [`threads.md`](threads.md)）。
- 槽位、重试等待队列与退避公式执行（见 [`scheduler.md`](scheduler.md)）。
- 工具定义/派发/waitability 与工具失效注记的来源扫描（见 [`tools.md`](tools.md)）。
- 事件/存储/恢复（见 [`persistence.md`](persistence.md)）、协议 wire（见 [`protocol.md`](protocol.md)）。

## 分层与边界

- **`agos-model`（L0）**：只依赖 `agos-domain`、`serde`、`serde_json`；定义中性 `ModelInput`、`ModelEvent`、`ModelError`、`CancellationToken`、`ModelDriver` trait、确定性 Mock 与纯投影 helper；不含 HTTP/SDK/tokio/存储/协议。
- **`agos-model-rig`（L2）**：workspace 内只依赖 `agos-model`；实现 `ModelDriver`，负责内部类型 ↔ rig 类型转换、流归一化、错误映射与协作取消。产品 crate 中只有 `agos-server` 组合根可依赖它；测试 crate `agos-memory-bench` 作为例外可直接依赖。
- kernel/thread/storage/scheduler/bot/tools 均不依赖 `agos-model-rig`、`rig-core`、`tokio` 或 HTTP crate。
- 注入路径：`agos-server` 构造 `Arc<dyn ModelDriver>`（Mock 由 `agos-model` 构造，真实驱动由 `agos-model-rig` 构造）经 `KernelPorts`/`Kernel::assemble` 注入；kernel 只认识中性 trait。内部任务默认使用 `HookHost::background_driver()`（后台 driver）；`ForkOptions.driver` 可覆盖。
- 唯一真实适配必须使用进程级、生命周期覆盖全部在途调用的共享 multi-thread tokio runtime 承载 rig/reqwest I/O 与连接任务；禁止为单次调用创建并销毁承载共享连接任务的 runtime。单个流的完成/失败/取消/drop 只释放自身流，不 shutdown 共享 runtime。

## 输入、输出与错误

- `ModelDriver` 暴露 `driver_name()` 与 `model_name()`（默认同 `driver_name`，Mock 可覆盖）；内核用两者写模型产出块 provenance 并按 `(driver, model)` 匹配调度模型池。
- `ModelInput` 含 canonical 消息投影、中性 `ToolDefinition`、选项与取消令牌；`ModelEvent` 归一化流式事件：文本增量、推理内容（如有）、工具调用参数增量、用量统计（可选 JSON，内核不解释）、封闭 `FinishReason`、错误。
- `ModelError` 中性字段：`kind`（`cancelled`/`failed`/`driver`）、`message`、最终分类 `retryable: bool`、机器可读 `agos_code`（可选）、`retry_after_ms`、`http_status`、`provider_code`、`timeout` 等；不泄漏 SDK 类型。持久化终态错误的 `retryable` 恒为 `false`。
- `agos-model-rig` 错误映射：未知错误默认不可重试；HTTP 可重试分类按驱动实现；取消为协作式，取消后驱动尽快返回取消结果或 `ModelError{kind:"cancelled"}`，不得继续产出有效响应。
- **驱动不做重试、不持久化、不写 Thread**；重试是线程/调度内存态（见 [`scheduler.md`](scheduler.md)），可重试失败零事件；取消后迟到的流事件/文本增量/工具调用/结果/错误一律丢弃，不写状态/消息/事件。槽位只在驱动/工作线程实际返回后幂等释放。
- Mock：确定性脚本驱动，按脚本回放固定事件/工具调用/错误；脚本可含可选 `name`，缺失 `model_name` 返回 `mock`。真实模型调用只在显式配置/测试门控下发生，默认测试用 Mock。
- 兼容基线：MSRV 1.97.1（根 `rust-version`）；真实驱动依赖 rig-core 等重依赖在后续切片按需加入，骨架阶段 `agos-model-rig` 仅依赖 `agos-model`。

## 投影与归一化

- `Full`：整条逻辑链消息（段链顺序老→新）+ `projected_role(source, item_type)` + 尾部 `TailBlock`；共享前缀与源 fork 时点 fingerprint 逐字节一致。
- `TaskScoped(TaskWindow{recent, anchor})`：按 [`threads.md`](threads.md) 的 anchor/own-tail 语义先由 Thread 层合成消息序列（anchor 前 `recent` 窗口 + 本任务 own tail，按链序去重；源线程 anchor 之后消息绝不进入），模型层组装并追加任务指令 TailBlock；有界 O(window + own tail)，更早信息经只读工具按 ref 回查；不改 canonical。
- `projected_role(source, item_type)` 把 synthetic/系统注记按显式规则投影到模型角色，但保留 provenance，不修改持久化用户原文或更早轮次。
- 归一化与指纹只含 `source`/`item_type`/`role`/`content`/`tools`/`options`，不含任何 ID、`thread_id` 或时间戳；`normalized_json` 为确定性规范化 JSON，`fingerprint` 基于它计算。
- `TailBlock{kind: Context|Notice, provenance, marker: StableMarker, content}`：
  - `Context` 给扩展使用（例如记忆上下文块 `<agos_memory_context>` 恒在 TailBlock 末尾、紧邻最新输入；见 [`memory-retrieval.md`](memory-retrieval.md)）。
  - `Notice` 给确定性系统注记：错误上下文附着于终态错误后的下一条 `user` 消息投影尾部；工具失效注记位于全部 canonical 之后，按当前注册表每请求重算（见 [`tools.md`](tools.md)）。
- 每个请求确定性重算 `TailBlock`；不写历史、不改旧前缀、不伪装用户原文。`Full` 下 canonical 前缀保持稳定，注记只影响尾部。

### 投影 helper、Mock 与指纹形状

- `projected_role(source, item_type)`：`Model → assistant`；`System` 且 `item_type=None → system`；其余（含 synthetic 与工具结果）→ `user`；不修改 provenance 或 canonical Message。
- `TailBlock{kind: context|notice, provenance, marker: StableMarker, content}`：`StableMarker` 为透明字符串 newtype（`<agos_memory_context>`/`<agos_error_context>`/`<agos_tool_unavailable>` 等常量）；JSON 字段同名且 kind 为 snake_case；组装顺序为 canonical 消息后按组合方给定序追加 TailBlock，Context 末尾约定由组合方负责。
- `assemble_full_input(messages, tools, options, tail_blocks)` 直接生成 Full `ModelInput`；`assemble_task_scoped_input(window, recent, task_blocks, tools, options)` 只取调用方已按 anchor 裁剪窗口的最后 `recent` 条（默认 `DEFAULT_TASK_RECENT=6`），不访问全链；`bounded_recent(window, recent)` 返回末尾切片；模型层不认识 TaskWindow/anchor。
- ToolDefinition schema 转换归属：`agos-thread` 只依赖 domain/model，`ToolSpec.parameters`（domain `JsonValue`）在 S1 投影中以 null schema 传给 `ToolDefinition`；JsonValue→模型 JSON schema 的转换由 S6 在模型层/组合根补齐，S6 前不得用真实驱动宣称完整工具参数 schema 支持。
- `normalized_json` 形状 `{messages:[{source, item_type, role, content}], tail_blocks:[{kind, provenance, marker, content}], tools:[{name, description?, parameters}], options:{...}}`；content block 保留 type/text/name/input/content/is_error/provenance 并去掉 `call_id`，source/provenance 去掉 Subthread 的 `thread_id`；不含 Message/Thread ID、时间戳、wake、dedup_key、metadata；对象键按字典序稳定输出。`fingerprint` 对固定前缀 `agos-model-input-v1\0` 加 `serde_json::to_string(normalized_json)` 计算 64 位 FNV-1a，输出 16 位小写十六进制。
- Mock 脚本 JSON：`{name?, steps:[{expect?:{fingerprint}|{subset}, delay_ms?, text_chunks?, reasoning_deltas?, tool_call_deltas?, finish_reason?, usage?, error?:{message, retryable?, kind?, agos_code?, retry_after_ms?, http_status?, provider_code?, timeout?}}]}`；`expect.subset` 递归匹配 `normalized_json`；响应步骤要求 `text_chunks` 与 `finish_reason`，错误步骤不得与响应字段并存；`delay_ms` 在每个事件前等待并按小块检查取消令牌，取消后立刻产出 `ModelError{kind: cancelled}` 并清除剩余事件（迟到事件不再产出）。Mock `driver_name` 恒为 `mock`，`model_name` 为脚本 `name` 或缺省 `mock`。

## 约束

- **INV-MOD-1**：模型投影确定性：相同 canonical 历史 + 当前注册表 + 选项产生逐字节一致的 `ModelInput` 投影与指纹。
- **INV-MOD-2**：TaskScoped 投影有界 O(window + own tail)：只组装 Thread 层提供的 anchor 前 `recent` 窗口与任务 own tail，不随源全链长度线性增长；不包含源线程 anchor 之后消息。
- **INV-MOD-3**：归一化与指纹与 ID/thread_id/时间戳无关；共享前缀投影不因 fork 生成新 ID 或时间变化而改变。
- **INV-MOD-4**：取消后迟到的模型结果/事件必须丢弃，不写 Thread 状态、消息或事件；槽位在驱动实际返回后幂等释放。

## 实现入口

- `agos-model`（`Spec: docs/architecture/models.md`）：中性类型/trait/取消/Mock/投影 helper/归一化与指纹。
- `agos-model-rig`（`Spec: docs/architecture/models.md`）：真实驱动适配（后续切片加入 rig/tokio/HTTP 依赖）。
- 骨架阶段仅模块占位；实现按 roadmap S1/S5 落地。

## 待定问题

无。
