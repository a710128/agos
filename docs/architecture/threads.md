# Thread、消息与上下文

状态：accepted（2026-12-28）

## 范围

负责：Bot / Thread / Subthread 对象模型、优先级与所有权、生命周期与级联语义、生命周期操作语义、消息与唤醒顺序、持久 inbox 规则、内部 thread 金标准格式与内容块、错误上下文投影、上下文装配与压缩。

不负责：记忆内容、修订号与写入（见 [`memory-store.md`](memory-store.md)）、检索注入流程（见 [`memory-retrieval.md`](memory-retrieval.md)）、调度算法与有效优先级计算（见 [`scheduler.md`](scheduler.md)）、模型协议转换（见 [`models.md`](models.md)）、事件 schema 与事务顺序（见 [`persistence.md`](persistence.md)）、协议 wire schema（见 [`protocol.md`](protocol.md)）。

## 对象模型与生命周期

- **Bot**：身份、记忆边界与 Thread 树拥有者，拥有 `priority`（0–255，0 最高，默认 128）与状态 `active` / `deleted`。生命周期只包含创建与删除，无 suspend/archive。Bot 创建根 Thread 时根继承 Bot 优先级；M2 不提供修改 Bot 优先级 API。
- **Thread**：Bot 内长期存在的执行单元，拥有私有工作上下文、持久 inbox 与自己的 `base_priority`（0–255，0 最高）。生命周期状态为 **`active`、`terminated`、`deleted`**，转移单调：`active → terminated → deleted` 或 `active → deleted`，禁止降级或从 `deleted` 回到其他状态。等待、可运行、运行模型、运行工具、等待子线程、重试等待是调度器派生运行阶段（见 [`scheduler.md`](scheduler.md)），不是 Thread 生命周期状态。v0 无 Thread suspend/archive。
- **Thread 创建与优先级**：Bot 创建的根 Thread 继承 Bot 优先级；内部创建 Subthread 时可指定比父/更低的优先级（数值更大，范围 `0–255`），不传则继承父 Thread 的 `base_priority`，非法值返回 invalid input。Thread 的 `parent_thread_id` 为可选字段：根 Thread 为 `null` 并归 Bot 所有，Subthread 指向其父 Thread 并归父 Thread 所有（同一 Bot）。M2 在 domain/storage 建立该关系，`thread.created` payload 携带 `parent_thread_id` 与 `priority`；内核提供内部/测试用子线程创建 API，不公开 RPC/CLI。M4 把该内核 API 包装为 AI 原生工具（例如 `create_subthread`）由模型调用，M3 临时检索线程复用同一机制。
- **Memory maintainer**：每个 Bot 有且只有一个 role 为 Maintainer 的 Thread，由 Bot 拥有，不能独立删除，随 Bot 生命周期创建/删除；Bot 创建时原子创建该 Thread。M1/M2 的 Bot 创建只追加 `bot.created`、不创建 maintainer Thread，原子创建在 M3 与记忆子系统一起实现；最终不变量不变。维护线程写权限见 [`memory-store.md`](memory-store.md)。
- **所有权与级联**：用户/客户端从 Bot 创建的根 Thread 与 maintainer 归 Bot 所有；由父 Thread 创建的子线程归父 Thread 所有。拥有者终止/删除时必须递归处理其全部后代（含根、maintainer、子线程与临时检索/提取线程），不得留下孤儿。
- **生命周期操作**：协议提供三个操作（方法与结果见 [`protocol.md`](protocol.md)，事件 payload/顺序见 [`persistence.md`](persistence.md)）：
  - `thread.terminate`：根及所有仍为 `active` 的后代写 `thread.terminated`；已 `terminated` 或 `deleted` 的后代跳过。
  - `thread.delete`：根及所有尚未 `deleted` 的后代（含 `terminated` 后代）写 `thread.deleted`，即将 `terminated` 升级为 `deleted`。
  - `bot.delete`：写 `bot.deleted`（payload `{reason}`），并对该 Bot 全部尚未 `deleted` 的 Thread 写 `thread.deleted`。
  - Thread tombstone 共享 payload：`{operation, caused_by: {kind, root_thread_id, bot_id}, reason, cancelled_open_turns}`，字段取值与事件顺序见 [`persistence.md`](persistence.md)。同一事务写全部受影响 Thread 的 tombstone 并更新投影状态。
  - 每个操作结果返回 `{affected_thread_ids}`：本次调用实际新增 tombstone 的根与全部被级联 Thread，顺序与 tombstone 事件顺序一致。重复调用幂等成功且不追加事件，返回空列表：已 `terminated` 再 terminate、已 `deleted` 再 delete 或 terminate、已删除 Bot 再 delete 均为空列表；在 `terminated` 上 delete 允许升级并返回新增的受影响列表；`deleted` 上 terminate 不降级并返回空列表。
- **强制终止**：生命周期操作沿 `parent_thread_id` 子树递归覆盖目标及其全部 Subthread，在一个 SQLite 写事务内校验存在/状态、关闭受影响 Thread 的未终态工作（未终态工具调用与 open turn 产生不可重试终态错误 `cancelled`）、写全部 tombstone、更新投影状态后提交；RPC 返回即表示 tombstone 已提交，不等待在途 Step。调度器立即移除受影响 Thread 的 ready/retry-wait/running 项、清除子树内外所有相关等待边并递归重算外部等待者优先级、释放槽位；在途模型请求通过取消令牌尽快停止，迟到结果被 storage 拒绝、不重试；工具尽力取消、不等待、已发生副作用不回滚（v0 无补偿）；pending inbox 保留只读、不消费、不再调度。等待关系/队列不持久化，恢复按 [`persistence.md`](persistence.md) 处理。事件名与顺序见 [`persistence.md`](persistence.md)。
- **Tombstone 可见性**：`v0.bot.get`/`v0.thread.get` 对 tombstone 实体仍返回实体与必填 `status` 及只读历史（`thread.get` 不包含 pending inbox 消息，只返回已提交历史）；仅实体不存在时返回 not_found。向 `terminated`/`deleted` Thread 发送，或在已删除 Bot 下创建/发送统一返回 `-32002 conflict`（`agos_code="conflict"`, `retryable=false`），不写消息/事件。`v0.thread.subscribe` 对 tombstone Thread 允许只读重放历史并包含最终 `thread.terminated`/`thread.deleted` 事件（其后无新 turn 事件）。物理清理不是 v0 行为。
- 临时检索/提取 Subthread 归父 Thread 所有且短生命周期：结果返回、失败或超时后自动终止，trace 单独保存而不进入主 Thread 上下文，见 [`memory-retrieval.md`](memory-retrieval.md)。
- Bot 内所有 Thread 共享该 Bot 长期记忆；Thread 之间工作上下文互不共享。
- 领域 ID 为不透明字符串，格式为带前缀的 UUIDv7：`bot_`（BotId）、`thr_`（ThreadId）、`msg_`（MessageId）、`turn_`（TurnId）、`sub_`（SubthreadId）、`call_`（ToolCallId）。连接级订阅标识使用 `subscription_` 前缀，不是领域对象 ID。ID 生成与时间获取必须可注入以保证测试确定性；`IdGenerator::next_tool_call_id()` 生成 `call_<uuidv7>`。

## 消息与触发

所有能让 Thread 工作的事情统一为 **Message** 投递到 inbox，包括：客户端用户消息（可带 `wake = false`）、定时器、webhook、子线程结果以及其他内核内置非唤醒消息。记忆变更不通过 inbox 广播，按修订号在唤醒时 level-triggered 同步，见 [`memory-store.md`](memory-store.md)。

每条 Message 至少包含：唯一 ID、目标 Thread、来源类型与来源标识、内容载荷（内部内容块）、`wake` 标志、去重键与创建时间。

- 用户消息、定时器、webhook、子线程结果默认 `wake = true`；客户端可显式发送 `wake = false` 只入持久 inbox 不唤醒。
- 一个 Thread 同时最多有一个待调度、等待重试或正在执行的 turn；后续消息留在 durable inbox，不新增调度排队条目；多消息按唤醒顺序消费到触发消息为止。
- inbox 必须持久化；未消费消息在崩溃恢复后按 [`persistence.md`](persistence.md) 恢复，终态失败关闭的批次不再自动重跑。

## 唤醒顺序

每次唤醒在主模型调用前按以下顺序执行；M2 中依赖记忆的步骤为 no-op（M3 实现）：

1. **记忆变更同步**：比较 `thread.last_memory_revision` 与 Bot 当前记忆修订号，落后时在 Thread 尾部追加恰好一个 `MemoryChangeBlock` 并原子推进，见 [`memory-store.md`](memory-store.md)（M3）。
2. **追加/消费触发消息**：按序追加本轮消费的 inbox 消息批次；多条用户消息保持独立、有序的 canonical 消息，禁止合并正文。
3. **事前检索 fork**：对当前上下文做只读快照并启动临时检索 Subthread，见 [`memory-retrieval.md`](memory-retrieval.md)（M3）。
4. **注入记忆上下文**：在触发消息批次之后追加整合后的 `memory_context` 块（M3）。
5. **主模型调用**：以上步骤完成后才进行主 Thread 模型推理。模型返回工具调用时，按 Step 语义持久化并执行工具阶段，结果写回 canonical history 后以同一触发消息开启续接 turn（见 [`persistence.md`](persistence.md)）。

顺序约束：记忆同步必须发生在事前检索 fork 之前；动态记忆块追加在 Thread 尾部，不注入 system prompt 顶部。

## M2 领域与上下文基线

- 最小领域对象为 Bot、Thread、Message、ContentBlock、ToolCall 记录。M2 的 `ContentBlock` 领域类型冻结为：
  - `Text { text, provenance }`；
  - `ToolCall { call_id, name, input, provenance }`；
  - `ToolResult { call_id, content, is_error, provenance }`；
  - 记忆中出现的 `memory_context`、`MemoryChangeBlock` 与系统注记块按各自文档扩展。
  - 每个内容块必须携带 `provenance`，每条 Message 必须携带 `source`（`INV-THREAD-7`）。
- 协议边界：`v0.thread.send` 的 client `content` 仍只允许 `text` 块且不得携带 `provenance`；M2 不开放 client 发送工具块。协议工具事件走 [`protocol.md`](protocol.md) 的工具事件线格式；服务端权威 Message 可按加性规则包含 `tool_call`/`tool_result` 线格式块，客户端必须容忍未知块类型。
- 工具结果写回 canonical history 的格式（M2 fake 测试路径，M4 真实工具循环复用）：每个工具调用终态写一条独立 canonical Message，`source` 为 `tool {name}`，内容含一个 `ContentBlock::ToolResult { call_id, content, is_error }`（provenance 为 `tool {name}`），`wake=false`、`dedup_key=call_id`，经 `message.appended` 追加。`tool.call.completed(status="error")` 与 `tool.call.failed` 均投影为 `is_error=true` 的工具结果给模型；工具级失败不导致 Thread 崩溃。
- M2 一次唤醒周期由一个或多个顺序 turn 组成（每个 turn 一次模型请求/响应，可有工具阶段）；`turn_id` 唯一标识一个模型请求 turn，`trigger_message_id` 为唤醒周期触发消息，工具续接 turn 沿用该触发消息且不重复消费 inbox。M1 的“一次模型请求单步完成”语义被上述节点取代（no-compat）。
- M2 支持 Bot/Thread 的 create/get/send/subscribe 与生命周期 delete/terminate/delete 及级联、调度指标查询；不实现记忆系统与真实工具循环。M2 的 Bot 创建仍不创建 maintainer Thread（M3）。

## Subthread 生命周期

- Thread 可以创建 Subthread，并选择让其继承父上下文快照（fork）或以全新上下文启动；M2 提供内部/测试用创建 API（不公开 RPC/CLI），M4 包装为模型工具，M3 临时检索线程复用。
- 父 Thread 可以向子线程发送消息、等待结果、终止子线程；子线程结果作为 Message 投递回父 Thread。
- 子线程归父 Thread 所有；父 Thread 终止/删除时递归终止/删除全部后代（`INV-THREAD-6`）。
- 父 Thread 处于 `WaitingChild` 等待直接或间接子线程结果时，调度器维护该 Thread 的 `waiting_on`（等待的子线程集合）与被等待线程的 `waiters`（等待者集合）双向关系；边只与 `parent_thread_id` 层级一致且无环，属于运行时状态不持久化。后代有效优先级按 [`scheduler.md`](scheduler.md) 的递归继承规则提升并在等待关系变化/超时/强制终止/祖先优先级变化时递归重算，祖先离开等待或无其他等待者时恢复原有效优先级并重排（`INV-THREAD-5`、`INV-SCHED-4`）。
- 等待超时只结束父 Thread 本次等待/退出 `WaitingChild` 并按超时结果继续，**不会取消子线程**（子线程继续运行，除非另有强制终止）；子线程正常完成、终止或父/祖先被强制终止时结束等待并清理相关等待边。强制终止沿 `parent_thread_id` 递归终止整个子树，并清理子树内外所有等待边（`INV-THREAD-6`）。
- v0 不设置独立活跃子线程配额；递归创建风险的调度准入仅按 [`scheduler.md`](scheduler.md) 的全局排队上限管理。
- 临时检索/提取 Subthread 的权限、trace 隔离与自动终止规则见 [`memory-retrieval.md`](memory-retrieval.md)。

## 内部 thread 金标准格式

Agos 在内部维护 **canonical thread store** 作为消息与上下文的唯一存储格式：

- 与任何模型供应商协议无关；调用模型时由 ModelDriver 转换，见 [`models.md`](models.md)。
- 内容块支持显式类型：文本、工具调用、工具结果、`memory_context`、`MemoryChangeBlock`、错误上下文注记与系统注记；新增类型由转换层决定投影，M2 协议 client 输入仍限文本。
- 每个内容块保留 `provenance` 与写入者，每条 Message 保留 `source`；系统注入块不得伪装成用户消息。
- `MemoryChangeBlock` 与 `memory_context` 是追加到 Thread 尾部的持久不可变内容块，不得包含完整记忆正文或物理磁盘路径；动态记忆块禁止注入 system prompt 顶部。
- 模型调用、工具调用/结果、压缩摘要、检索 trace 都以事件/记录形式追加，不修改已有历史记录；工具调用结果以独立 `tool` 来源 Message 追加（见上文基线）。
- Canonical thread history 是 append-only；先前已提交前缀的投影必须保持字节/token 稳定，只有显式上下文压缩可改变旧前缀（`INV-THREAD-8`）。

### 错误上下文投影

- 已持久化的不可重试终态错误（`model.failed`，含 `cancelled`）保留用于模型投影；可重试错误不持久化、不注入。强制终止使线程进入 tombstone，不再有后续模型请求，因此无需注入。
- 投影规则：把 `model.failed` 的错误确定性渲染为稳定标记 `<agos_error_context>{"agos_code":"...","message":"...","retryable":false}</agos_error_context>`（固定键顺序、紧凑 JSON、确定性字符串转义），以 provenance `system` 追加到与该错误 `trigger_message_id` 对应的 user message 的投影中（该消息的原文持久化内容不改写、不插入新的持久化记录）。同一 `trigger_message_id` 至多对应一个终态失败；注记内容完全由持久事件决定，已提交前缀的投影保持字节/token 稳定。不得把注记伪装成用户原文或注入 system prompt 顶部（`INV-THREAD-2`、`INV-MODEL-3`）。
- 终态失败后的下一条新用户消息开启新 turn；模型请求上下文包含此前已持久化并带错误注记的 user message 与新消息。

## 上下文装配与压缩

- 一次模型请求的上下文由内核从 canonical thread store 装配：常驻系统说明与约束、当前目标、滚动摘要、最近消息、待消费 inbox 消息、按需插入记忆块等（M2 仅使用上述基线子集）。
- Thread 长期存在；装配上下文超过配置阈值时必须压缩。
- **压缩是有损视图操作，不是删除**：被压缩掉的原始记录仍完整保留在 thread store/事件日志中；压缩结果（摘要及版本信息）作为新记录保存，可据此重建或重新压缩。显式压缩是唯一允许改变旧前缀投影的操作。
- 压缩前必须确保即将移出上下文的片段已完成记忆提取提交（见 [`memory-store.md`](memory-store.md)）。
- 恢复 Thread 时必须使用持久化压缩结果，不得重复触发压缩。具体保留结构、摘要策略与阈值属于待定问题。

## 约束

- **INV-THREAD-1**：任何模型协议格式只出现在 ModelDriver 边界内，内核其他部分只读写内部 thread 格式。
- **INV-THREAD-2**：系统注入内容（`memory_context`、`MemoryChangeBlock`、错误上下文注记、定时器、子线程结果、系统注记）在内部格式中保留明确 `source`/`provenance`。ModelDriver 在目标协议要求时可以把记忆块或错误注记投影到当前用户角色消息或请求中（例如 OpenCode 风格），但必须使用显式且稳定的 `<agos_memory_context>` / `<agos_error_context>` 风格标记并保留 provenance，不得修改持久化用户原始文本或更早轮次，渲染必须确定。
- **INV-THREAD-3**：不唤醒的消息不得仅因入队而触发模型调用。
- **INV-THREAD-4**：上下文压缩不得丢失原始记录；原始事件日志是恢复依据。
- **INV-THREAD-5**：父 Thread 等待子线程结果时，子线程有效优先级必须按 [`scheduler.md`](scheduler.md) 的优先级继承规则提升并在祖先不再等待时恢复重排。
- **INV-THREAD-6**：拥有者终止或删除时必须递归终止/删除其拥有的全部 Thread（含根、maintainer、子线程与临时检索/提取线程），不得留下孤儿；级联持久记录于事件日志并在同一事务提交。
- **INV-THREAD-7**：每个内容块必须携带 `provenance`，每条 Message 必须携带 `source`；M2 协议 client 通过 `v0.thread.send` 提交的 `content` 仅允许文本块且不得携带 provenance；内部领域 `ContentBlock` 冻结 `ToolCall`/`ToolResult` 类型，协议工具事件独立，服务端权威 Message 可按加性规则包含工具块。
- **INV-THREAD-8**：canonical thread history 必须 append-only；先前已提交前缀的模型投影必须保持字节/token 稳定，只有显式上下文压缩可以改变旧前缀。
- **INV-THREAD-9**：Thread 终止或删除必须持久化 tombstone 并级联拥有的后代；向 `terminated`/`deleted` Thread 发送或在已删除 Bot 下创建/发送必须返回不可重试的 conflict；历史保持只读可读，`thread.get` 返回实体、`status` 与已提交历史（不含 pending inbox）。

## 待定问题

- **Q-THREAD-1**：默认压缩结构与触发阈值如何确定？是否需要固定保留最近 N 轮与置顶块？
- **Q-THREAD-2**：除客户端 `wake = false`、定时器、webhook、子线程结果外，内核还有哪些内置非唤醒 inbox 消息来源？
- **Q-THREAD-3**：Subthread 的 fork 上下文是否包含父线程的压缩摘要？等待超时语义已冻结（超时只结束父等待、不取消子线程）；具体超时触发方式与默认时长留待 M4 工具/等待 API 定义。
- **Q-THREAD-4**：v0 之后是否需要 Thread pause/resume/archive 状态、物理清理与空闲判定条件是什么？
