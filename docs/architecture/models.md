# 模型接入与投影

状态：accepted（2027-01-02）

## 范围

负责：

- `agos-model` 的中性 `ModelDriver`/`ModelInput`/`ModelEvent`/`ModelError`/取消/确定性 Mock、投影 helper、`normalized_json` 与 `fingerprint`。
- `agos-model-rig` 真实驱动适配：唯一接触 rig-core/tokio/HTTP 的 crate，共享 runtime、错误映射、推理内容渲染、取消。
- `Full` 模型投影规则、canonical `ContentBlock::Special`（kind/typed payload/marker/provenance/format_version）的归一化、投影与确定性渲染、静态 `SystemSection` 唯一前导 system、缓存前缀计算。
- 模型错误分类与重试边界（重试策略执行属线程/调度）；MSRV 约束。

不负责：

- Thread 历史段链、special block 追加边界/幂等/恢复时序与 task window 定义（见 [`threads.md`](threads.md)、[`tools.md`](tools.md)、[`memory-retrieval.md`](memory-retrieval.md)、[`memory-store.md`](memory-store.md)）。
- 槽位、重试等待队列与退避公式执行（见 [`scheduler.md`](scheduler.md)）。
- 工具定义/派发/waitability 与 `ToolUnavailable` 的来源扫描（见 [`tools.md`](tools.md)）。
- 事件/存储/恢复与 schema（见 [`persistence.md`](persistence.md)）、协议 wire（见 [`protocol.md`](protocol.md)）。

## 分层与边界

- **`agos-model`（L0）**：只依赖 `agos-domain`、`serde`、`serde_json`；定义中性 `ModelInput`、`ModelEvent`、`ModelError`、`CancellationToken`、`ModelDriver` trait、确定性 Mock 与纯投影 helper；不含 HTTP/SDK/tokio/存储/协议。
- **`agos-model-rig`（L2）**：workspace 内只依赖 `agos-model`，外部依赖限于白名单 `rig-core`/`tokio`/`reqwest`（由 rig-core `reqwest` feature 启用共享客户端）/`futures`/`serde_json`；实现 `ModelDriver`，负责内部类型 ↔ rig 类型转换、流归一化、错误映射与协作取消。产品 crate 中只有 `agos-server` 组合根可依赖它；测试 crate `agos-memory-bench` 作为例外可直接依赖。
- kernel/thread/storage/scheduler/bot/tools 均不依赖 `agos-model-rig`、`rig-core`、`tokio` 或 HTTP crate。
- 注入路径：`agos-server` 构造 `Arc<dyn ModelDriver>`（Mock 由 `agos-model` 构造，真实驱动由 `agos-model-rig` 构造）经 `KernelPorts`/`Kernel::assemble` 注入；kernel 只认识中性 trait。内部任务默认使用 `HookHost::background_driver()`（后台 driver）；`ForkOptions.driver` 可覆盖。
- 唯一真实适配必须使用进程级、生命周期覆盖全部在途调用的共享 multi-thread tokio runtime 承载 rig/reqwest I/O 与连接任务；禁止为单次调用创建并销毁承载共享连接任务的 runtime。单个流的完成/失败/取消/drop 只释放自身流，不 shutdown 共享 runtime。

## 输入、输出与错误

- `ModelDriver` 暴露 `driver_name()` 与 `model_name()`（默认同 `driver_name`，Mock 可覆盖）；内核用两者写模型产出块 provenance 并按 `(driver, model)` 匹配调度模型池。
- `ModelInput` 含 canonical 消息投影（整条逻辑链，含历史 special block 消息）、有序静态 `SystemSection{provenance, marker: StableMarker, content}` 列表、中性 `ToolDefinition`、选项与取消令牌；`SystemSection` 是请求级静态 system 前缀（不是 canonical 消息、不写 Thread 历史、不参与 special block 机制），序号即顺序、`marker` 为稳定身份、`provenance` 记录来源；它是**唯一**前导 system 来源。`ModelEvent` 归一化流式事件：文本增量、推理内容（如有）、工具调用参数增量、用量统计（可选 JSON，内核不解释）、封闭 `FinishReason`、错误。
- `ModelError` 中性字段：`kind`（`cancelled`/`failed`/`driver`）、`message`、最终分类 `retryable: bool`、机器可读 `agos_code`（可选）、`retry_after_ms`、`http_status`、`provider_code`、`timeout` 等；不泄漏 SDK 类型。持久化终态错误的 `retryable` 恒为 `false`。
- `agos-model-rig` 错误映射：未知错误默认不可重试；HTTP 408/429/5xx、超时与临时网络错误可重试，其它 4xx 与未知类别不可重试；取消为协作式，取消后驱动尽快返回不可重试 `ModelError{kind:"cancelled"}`，不得继续产出有效响应。
- **驱动不做重试、不持久化、不写 Thread**；重试是线程/调度内存态（见 [`scheduler.md`](scheduler.md)）。可重试失败不写模型响应/失败事件，但请求边界已追加的 special block（canonical `message.appended`）保留不回滚；重试复用同一前缀/同一块字节且不重复追加。取消后迟到的流事件/文本增量/工具调用/结果/错误一律丢弃，不写状态/消息/事件。槽位只在驱动/工作线程实际返回后幂等释放。
- Mock：确定性脚本驱动，按脚本回放固定事件/工具调用/错误；脚本可含可选 `name`，缺失 `model_name` 返回 `mock`。真实模型调用只在显式配置/测试门控下发生，默认测试用 Mock。
- 兼容基线：MSRV 1.97.1（根 `rust-version`）；`agos-model-rig` 使用 `rig-core = 0.47.2`（`reqwest` feature）、`tokio`、`futures`、`serde_json` 与 `agos-model`，不引入其他重依赖；其它 crate 禁止依赖 rig-core/tokio/HTTP/futures。

## 投影与归一化

- `Full`：整条逻辑链消息（段链顺序老→新）按 `projected_role(source, item_type)` 一对一映射；所有线程/任务统一 Full，共享前缀与源 fork 时点 fingerprint 逐字节一致；special block 是 canonical 历史消息的一部分，随历史位置投影，不存在请求级临时注入或覆盖层。
- **canonical special block 表示（唯一变体）**：`ContentBlock::Special(SpecialBlock)`；`SpecialBlock{kind: SpecialKind, format_version: u16, marker: StableMarker, payload: SpecialPayload, provenance: Provenance}`。`SpecialKind` 为封闭枚举，只包含下表 14 类；不设通用 `SystemNote` 或任意自由文本入口，新增 kind 必须同时更新 docs/storage/protocol 与 `format_version`。每种 kind 有强类型 payload（编译期结构体/封闭枚举），`format_version` 从 1 起，每 kind 各自演进；`marker` 按 kind 固定（`TaskInstruction` 按 `task_kind` 三选一），存储/校验拒绝 kind-marker 不匹配或未知 kind/version/字段；不持久化任何 free-form 外层 marker 包装。`provenance` 为该块稳定来源（`memory`/`system`/`tool{name}`/`subthread`），禁止 `user`。
- **一消息一块**：每条 special block 单独一条 canonical `Message`：`content` 恰为 1 个 `ContentBlock::Special`，禁止与 Text/ToolCall/ToolResult 混合，禁止 assistant special，禁止一条消息多 special；`item_type=Some(Synthetic)`，`source` 按 kind 保留原有来源（MemoryContext/MemoryChange=`Memory`；工具/权限/fork/restart/error/correction/instruction/subagent prompt/subagent 通知=`System` 或 `Subthread{child}`；JobNotification 按 Job 起源 `Tool{name}`/`System`）；`wake`/`dedup_key`/`metadata` 仅服务 inbox/wake 语义，不进入模型输入（内部通用幂等元数据 `metadata.idempotency_key` 仅用于 lane 去重且只信任 lane 追加的 canonical special block 消息，不进入投影/指纹；客户端 `thread.send` 不得设置保留内部键 `idempotency_key`/`context_root`）。复用 `message.appended`/inbox 交付/HistorySegment/storage/恢复/fork O(1) 共享前缀；只由 Thread lane 在固定边界校验并追加，客户端禁止伪造。
- **统一投影**：所有历史 special block 一律投影为 **user 角色 content + 稳定 marker**（保留 canonical source/provenance/kind；不伪装用户原文、不写进 system 层、不在历史中间插入 system 消息）；静态 `SystemSection` 是唯一前导 system prompt（所有线程/fork 同字节，见 [`memory-retrieval.md`](memory-retrieval.md)）。canonical 存裸 payload/正文（不含外层 marker 包装），投影时用确定性 `render_special_block(kind, payload) -> String` 统一包裹 marker 恰一次；空 payload/空渲染不追加块（存储/append 校验拒绝空块）；block 自由文本 payload 在构建时确定性转义/中和所有 canonical outer marker 标签（`sanitize_special_text`/`SpecialPayload::sanitize_markers`），渲染后外层 marker 恰一次，校验仍拒绝未净化的外层 marker 注入；投影确定性、不修改 canonical 源、不做请求级重算。
- `projected_role(source, item_type)`：`Model → assistant`；`System` 且 `item_type=None → system`（仅兼容孤立首条普通 System canonical 消息；产品不生成该类消息）；其余（含 `item_type=synthetic` 的 special block 消息、synthetic 普通消息与工具结果）→ `user`；不修改 provenance 或 canonical Message。special block 消息恒为 synthetic，故恒投影 user。`input_to_rig_request` 额外拒绝静态度 SystemSection 并存/非首条/中途出现的普通 System canonical 消息（`invalid_input`）；产品唯一前导 system 来源始终是静态 `SystemSection`。
- **归一化与指纹**只含 `source`/`item_type`/`role`/`content`/`system_sections`/`tools`/`options`，不含任何信封 ID（Message/Thread/Turn/Attempt ID）、`thread_id`、时间戳、`wake`、`dedup_key`、`metadata`；`normalized_json` 为确定性规范化 JSON（对象键按字典序稳定输出），`system_sections` 按列表序输出 `{provenance, marker, content}`，`fingerprint` 基于它计算（顺序或内容变化必改变指纹，同内容同顺序与信封 ID/时间无关）。content block 保留 type/text/name/input/content/is_error/provenance 并去掉 `call_id`；special 块在 `content` 中输出 `{type:"special", kind, format_version, marker, provenance, payload}`（payload 为按 kind 的稳定语义字段；`source_thread_id`/`job_id`/`call_id`/`child_thread_id` 等引用 ID 由源事实确定并作为模型可见内容进入规范化字节，不允许 attempt/随机/时间戳/信封 ID；special 随 canonical messages 进入，**无旧请求级临时块字段**）。
- **14 类 special block 契约（表示与投影；追加边界/幂等/恢复见归属文档）**：

| kind | marker | provenance / source | typed payload（canonical 裸内容） |
|---|---|---|---|
| `MemoryContext` | `<agos_memory_context>` | memory / memory | `{body}`：当前 `render_context` 完整正文（`<memory_rules>`/`<agos_recalled_memories>`/`<memory_index>`，不含外层 marker） |
| `MemoryChange`（payload `MemoryChangeBlock`） | `<agos_memory_change>` | memory / memory | `{from_revision,to_revision,tier:details|files|invalidated,changes[],pages[],summary?}`：仅逻辑引用/逻辑页/摘要 |
| `ToolPermissions` | `<agos_tool_permissions>` | system / system | `{allowed[],forbidden[],message}` |
| `ToolUnavailable` | `<agos_tool_unavailable>` | system / system | `{status:unavailable|available,message,tools[]}`：确定性固定 JSON，tools 去重字典序 |
| `BackgroundTaskSnapshot` | `<agos_background_tasks>` | system / system | `{source_thread_id,jobs[{job_id,call_id,tool_name,job_type?,status,child_thread_id?,description?}]}`：无 output |
| `UnfinishedToolCalls` | `<agos_unfinished_tool_calls>` | system / system | `{calls[{call_id,tool_name,reason:"cancelled_by_fork"}]}` |
| `ForkHint` | `<agos_forked>` | system / system | `{source_thread_id,title?,message}` |
| `RestartNotice` | `<agos_restart>` | system / system | `{attempt,message}`：固定续接文案 |
| `ErrorContext` | `<agos_error_context>` | system / system | `{agos_code?,message,retryable:false}`：固定紧凑 JSON 键序 `agos_code`,`message`,`retryable`、标准 JSON 字符串转义、无额外字段/空白 |
| `Correction` | `<agos_collect_correction>` | system / system | `{previous_error,task_ref:{root_turn_id,thread_id,task_tag?},correction_attempt}` |
| `TaskInstruction` | `<agos_memory_recall>`/`<agos_memory_collect>`/`<agos_memory_tidy>`（按 task_kind） | system / system | `{task_kind:recall|collect|tidy,task_version,body}`：完整指令一次 |
| `SubagentPrompt` | `<agos_subagent_prompt>` | system / system | `{prompt,parent_thread_id,description?}` |
| `JobNotification` | `<agos_job_notification>` | tool{name}/system 按来源 / Tool{name} 或 System | `{job_id,call_id,tool_name,status,notice,output?,error?,timeout?,truncated?,child_thread_id?,description?,restart_cancel?}` |
| `SubagentNotification` | `<agos_subagent_notification>` | system / Subthread{child} 或 System | `{child_thread_id,parent_thread_id?,state,description?,body}` |

- **渲染 helper**：`render_marked_block(marker, content)` 继续用于静态 `SystemSection`（空 content 跳过；`<name>` 包成 `marker\ncontent\n</name>`）。`render_special_block(kind, payload)` 只用于 special block：按 kind 确定性序列化 payload 为裸正文（固定字段顺序/转义，MemoryChange/ErrorContext/ToolUnavailable 等 JSON 形状确定），`<name>` marker 恒定包裹为 `marker\nbody\n</name>`，确保 marker 恰一次；canonical 不存外层包装，禁止空 body；若 body 含外层 marker 标签按 kind 转义/拒绝，防重复 marker 注入。SystemSection 与 special block 共用同一 marker 语法但渲染入口分离。
- ToolDefinition schema 转换归属：`agos-thread` 只依赖 domain/model，经 `agos-model::tool_schema_from_domain(&ToolSpec.parameters)` 把 domain `JsonValue` 转为真实 JSON schema（`Null` 归一为空 object schema），所有已注册工具（`ToolPolicy` 不过滤可见 tools）的 `ToolDefinition` 携带参数 schema 进入模型输入，顺序由单一 owner 映射确定。
- `normalized_json` 形状 `{messages:[{source, item_type, role, content}], system_sections:[{provenance, marker, content}], tools:[{name, description?, parameters}], options:{...}}`（无旧请求级临时块字段）；`fingerprint` 对固定前缀 `agos-model-input-v1\0` 加 `serde_json::to_string(normalized_json)` 计算 64 位 FNV-1a，输出 16 位小写十六进制。
- Mock 脚本 JSON：`{name?, steps:[{expect?:{fingerprint}|{subset}, delay_ms?, text_chunks?, reasoning_deltas?, tool_call_deltas?, finish_reason?, usage?, error?:{message, retryable?, kind?, agos_code?, retry_after_ms?, http_status?, provider_code?, timeout?}}]}`；`expect.subset` 递归匹配 `normalized_json`（含 `system_sections` 与 special block content）；响应步骤要求 `text_chunks` 与 `finish_reason`，错误步骤不得与响应字段并存；`delay_ms` 在每个事件前等待并按小块检查取消令牌，取消后立刻产出 `ModelError{kind: cancelled}` 并清除剩余事件（迟到事件不再产出）。Mock `driver_name` 恒为 `mock`，`model_name` 为脚本 `name` 或缺省 `mock`。

### `agos-model-rig` 真实驱动

- **API 与配置**：公开 `RigProvider{OpenAi, OpenAiCompatible, Anthropic, Gemini}`（`as_str`/`parse`/`Display` 稳定小写名）、`ModelRigConfig{provider, model, api_key, base_url, timeout, stream}` 及其 builder（`with_base_url`/`with_timeout`/`with_stream` 默认 `stream=true`）、`RigModelDriver::new(config) -> Result<Self, RigBuildError>`、`build_rig_driver(config) -> Result<Arc<dyn ModelDriver>, RigBuildError>`。`driver_name()` 恒为 `"rig"`，`model_name()` 为配置 model；driver 可 `Clone + Send + Sync`；配置与 driver 的 `Debug` 将 `api_key` 显示为 `[redacted]`，构造/校验错误与中性错误均不包含 key。校验：model/api_key 去空白后非空；`OpenAiCompatible` 必须有 `base_url`，显式 `base_url` 必须是非空 `http(s)` URL；`timeout` 若存在必须大于 0；构造不发起网络请求。
- **共享 runtime 与模式**：进程级唯一 multi-thread tokio runtime（`LazyLock`）承载全部在途 rig/reqwest I/O 与共享连接任务；driver 构造与每次调用均在该 runtime 上下文内建连接/启动流，每个流只持 `Handle` 克隆并在 `Handle::block_on` 中驱动自身流；完成/失败/取消/drop 只释放自身流与来源，绝不 shutdown runtime。`stream=true` 走 rig 流式模式；`stream=false` 走 unary 调用并按内容顺序归一为增量事件再产 `Completed`。
- **输入转换**：静态 `system_sections` 按列表序以 `render_marked_block` 渲染（空 content 跳过），非空段以单个空行连接合并为**一条前置 system 消息**放在全部 canonical 消息之前；special block 不进入 system 层，因此 system 恒只有这一条且跨线程/fork 同字节。随后按 `projected_role(source, item_type)` 将 canonical 消息按逻辑顺序一对一映射为 rig System/User/Assistant；不修改 canonical、不追加请求级覆盖消息。System 仅允许文本块并按块序拼接；Assistant 映射文本与 `ToolCall`（canonical `call_id`→rig `CallId`、name 非空、`JsonValue`→JSON arguments，支持并行多调用），禁止 `ToolResult` 与 `Special`；User 映射文本、`ToolResult`（工具名取 `MessageSource::Tool` 或 `Provenance::Tool`，均缺失报错）、`Special`（单块消息渲染为 `render_special_block(kind,payload)` 文本，保持历史位置）与其余投影内容，User 角色中的 `ToolCall` 稳定渲染为 `<agos_tool_call call_id="..." name="...">arguments-json</agos_tool_call>` 文本。canonical 不含推理内容块，推理内容只在输出流归一化。空消息列表、空内容、空工具名、非法块组合（special 混入其他块/多 special/assistant special/marker-kind 不符/空 payload/缺 marker/provenance=user）返回 `kind=driver`、`agos_code="invalid_input"`、不可重试错误。
- **缓存提示**：存在非空静态 system 前缀时设置 provider 中立 `CompletionRequest.cache_points=[CachePoint::System]`（稳定前缀结束于 system prompt；支持 marker 的 provider 可据此缓存 tools+system 前缀，无 marker 前缀缓存的 provider 忽略之；前导 system prompt 字节在同 root turn 内稳定，见 [`memory-retrieval.md`](memory-retrieval.md)）。不引入额外依赖、不修改其他 provider 参数。
- **缓存前缀形状与命中计算（测试辅助，离线）**：`agos-model-rig` 暴露 `ProviderCachePrefix`/`provider_cache_prefix(provider, model, input)`/`provider_cache_prefix_from_request`/`match_cache_prefix`/`CacheDiffLayer`。真实 rig 请求按 provider 可见顺序拆为稳定前缀层 `system → tools → messages`：`system` 为前导 System 消息序列化字节，`tools` 为工具定义序列化字节（顺序/名字/描述/参数 schema 全保留），`messages` 为逐条 canonical 消息投影后的序列化字节（每段对应一条 canonical 消息，含 special block 消息；无请求级覆盖段）；另含 `identity`（provider/model/options 序列化，缓存门禁，不计 prompt 字节；不包含 driver 实例身份）。`match_cache_prefix(cached, incoming)` 段级 LCP：`matched_prefix_bytes`/`matched_prefix_segments`（完全匹配段数）、`total_prefix_bytes`（incoming 全部前缀字节）、`cache_hit_ratio = matched / total`、`first_diff_layer = model_options|system|tools|messages|none` 与层内 `first_diff_segment`、`matched_prefix_chars`、`matched_prefix_tokens_est = ceil(chars/4)`；首个差异段之后的 token 不计命中。同 `(provider, model, options)` 且前缀分段完全相同的请求命中率 1.0；任一 system 字符、tools 顺序/schema、共享历史消息（含历史 special block）、options 或 model 变化都在对应层停止。所有真正的 fork（普通 User fork/fork-of-fork、recall/collector fork）与源共享完整 system+tools+共享历史前缀（含 fork 时点前已追加的 special block；fork 自身 init 的 `ForkHint`/`BackgroundTaskSnapshot`/`UnfinishedToolCalls`/`ToolPermissions`/`ToolUnavailable`、任务指令/纠错/新消息只追加在共享历史之后）；tidy/subagent 是非 fork Fresh 任务，不适用 fork 前缀契约；provider/model/options 相同是命中固有前提（换模型即换模型，不是 fork 例外）。追加新 special block 后，旧请求的完整投影前缀（含旧末尾 special block）是新请求前缀的真前缀，LCP 覆盖到旧请求末尾、首个差异只在新增消息之后；同 root 工具续接/重试/模型重试不改变旧 special block 字节。
- **工具与选项**：工具名（含 provider 安全别名）由调用方/评测 runner 负责，driver 只校验非空并按原名传递；description 缺失用空串；parameters 为 `null` 时归一为 `{"type":"object","properties":{}}`，JSON 对象原样传递，其它类型报 `invalid_input`。`temperature`（JSON number）与 `max_tokens`（非负整数）映射为 rig typed 字段；其余选项键原样放入 `additional_params` 透传 provider（不静默丢弃）；类型不合法报 `invalid_input`。
- **流归一化**：rig `StreamEvent` 归一为 `TextDelta`/`ReasoningDelta`/`ToolCallDelta`/`Completed`/`Error`；tool ordinal 按 `PartKind::ToolCall` 首次出现零基分配；name 首次一次、arguments 按增量输出、End 补全缺失的 name、完整 arguments 与 provider `call_id`（rig 本地生成 id 不输出），无新增信息时不产空事件；空文本/推理增量、未知 payload 及不支持的 Image/Opaque part 丢弃。流结束以 rig finish 的 `CompletionResponse` 元数据产 `Completed{finish_reason, usage}`；`FinishReason` 映射为封闭 Agos 枚举：Stop/Length/ToolCalls/ContentFilter 同名，rig `Other("error")`（忽略大小写）→Error，其余 `Other`/缺失→Unknown（缺失时按 tool calls→ToolCalls、response error→Error、否则 Unknown）；usage 输出已报告的 `input_tokens`/`output_tokens`/`total_tokens`/`cached_input_tokens`/`cache_creation_input_tokens`/`tool_use_prompt_tokens`/`reasoning_tokens` JSON，均缺失为 `None`。
- **错误映射**：未知/未分类错误默认不可重试；消息为固定中性英文文案，不包含原始响应体或 key，`provider_code` 对 key 脱敏并截断，不填原始诊断。映射：取消→`kind=cancelled`、`agos_code=cancelled`、不可重试；HTTP 408/超时→`failed/timeout`、可重试、`timeout=true`；HTTP 429→`failed/rate_limited`、可重试、解析 `Retry-After`/`retry-after-ms`/响应体提示为 `retry_after_ms`（不钳制，由调用方/runner 处理）；HTTP 401/403→`auth_failed` 不可重试；HTTP 400/422/其它 4xx→`invalid_request` 不可重试；HTTP 413 或 context overflow→`context_overflow` 不可重试；HTTP 5xx→`provider_unavailable` 可重试（响应体含超时提示时 `timeout=true`）；2xx 错误信封→`provider_error` 不可重试；无状态临时网络错误→`network_error` 可重试（rig transient 判定），其它网络/响应/JSON/URL/request 错误不可重试或按 `stream_truncated`/`response_error` 分类；流内错误与 finish 错误走同一映射。配置 `timeout` 到期映射 `failed/timeout` 可重试且 `timeout=true`。
- **取消与边界**：输入已取消时直接返回只产一个取消错误的流且不触达网络；在途流通过 `CancellationToken` 一次性回调唤醒 `tokio::select!`（取消优先），取消或 drop 立即丢弃底层请求/流，丢弃缓冲与迟到事件，只产一次不可重试取消错误；已产出 terminal `Completed` 的流不被后续取消改写。driver 不做重试、不持久化、不写 Thread/存储/协议状态；重试、退避与 `retry_after_ms` 钳制由线程/调度/runner 负责。

## 约束

- **INV-MOD-1**：模型投影确定性：相同 canonical 历史（含 special block 消息及其 payload/顺序）+ 当前注册表 + 静态 `system_sections`（同顺序同内容/provenance/marker）+ 选项产生逐字节一致的 `ModelInput` 投影与指纹；system 段顺序或内容变化必改变指纹；驱动渲染顺序稳定且多段合并规则固定；special block 按 kind 的确定性渲染（marker 恰一次、无随机/时间/attempt）对同一 payload 恒等。
- **INV-MOD-3**：归一化与指纹与信封 ID/thread_id/时间戳无关（`system_sections` 同样不含 ID/路径/时间）；special payload 只含稳定语义字段（模型可见的 `source_thread_id`/`job_id`/`call_id` 等引用 ID 由源事实确定，不含 Message/Thread/Turn/Attempt ID、时间戳、随机值）；共享前缀投影不因 fork 生成新 ID 或时间变化而改变。
- **INV-MOD-4**：取消后迟到的模型结果/事件必须丢弃，不写 Thread 状态、消息或事件；槽位在驱动实际返回后幂等释放。
- **INV-MOD-5**：fork 缓存兼容前缀与命中计算（无例外）：所有真正的 fork（User fork/fork-of-fork、recall/collector fork）继承源稳定前缀配置（静态 system 贡献与顺序含 memory usage、可见工具定义/顺序/schema 与有效 ToolPolicy 继承、完整共享历史前缀（含历史 special block）、同一 provider/model/options/driver；同模型独立 driver 实例同前缀），同 `(provider, model, options)` 下 provider 稳定前缀按 `system → tools → messages` 逐字节一致；system 静态段同 Bot/同配置所有线程相同且不含 thread/root/时间/fork hint 内容；special block 全部作为 canonical 消息投影，位于 fork 时点之后的新块（ForkHint/BackgroundTaskSnapshot/UnfinishedToolCalls/ToolPermissions/ToolUnavailable/任务指令/纠错/通知/新消息）只在共享历史之后，不存在请求级覆盖或每请求重算；工具续接/模型重试/每 turn 快照不改变共享前缀与已追加块字节；追加新 special block 后旧请求完整前缀（含旧块）仍是新请求前缀且 LCP 命中覆盖旧末尾、首个差异只在新增消息之后；`match_cache_prefix` 按段 LCP 计算 bytes/segments/ratio/first_diff_layer/tokens_est，identity 不匹配或首个差异之后不计命中；`ToolPolicy` 不裁剪可见 tools，只通过 canonical `ToolPermissions` special block（受限线程开头一次）与派发授权生效；tidy/subagent 为非 fork Fresh 不适用；provider/model/options 相同是命中固有前提。
- **INV-MOD-6**：special block 领域表示与统一投影：`ContentBlock::Special` 为单变体，带封闭 `SpecialKind`、强类型 payload、稳定 marker、provenance 与 `format_version`；每条 special block 单独一条 canonical Message 且 `content` 仅该块（禁止与 Text/ToolCall/ToolResult 混合、禁止多块、禁止 assistant special、禁止 provenance=user）；所有历史 special block 统一投影为 user 角色 content+稳定 marker，canonical 存裸 payload、渲染时 marker 恰一次、不伪装用户原文、空块禁止追加；静态 `SystemSection` 是唯一前导 system、special block 不投影 system 或中途 system；规范投影/指纹随 canonical messages 进入且无旧请求级临时块字段；旧块只追加不可改写/删除/隐藏/压缩。

## 实现入口

- `agos-model`（`Spec: docs/architecture/models.md`）：中性类型/trait/取消/Mock/投影 helper/special block 归一化与渲染/归一化与指纹。
- `agos-model-rig`（`Spec: docs/architecture/models.md`）：真实驱动适配已实现离线的转换/流归一化/错误映射/取消/共享 runtime 与 provider 缓存前缀分析（`src/{config,error,mapping,cache,runtime,stream}.rs`）；S6b 已在 `agos-server` 组合根按 config 构造并注入（构造失败显式报错，key 经 env/key_file 解析不落日志/Debug）；S7 live 验证留后续切片。

## 待定问题

无。
