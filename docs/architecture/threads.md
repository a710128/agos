# Thread、消息与上下文

状态：accepted（2026-12-28）

## 范围

负责：Bot / Thread / Subthread 对象模型、优先级与所有权、生命周期与级联语义、生命周期/中断/后台操作语义、inbox 项与 synthetic 输入、消息与唤醒顺序、内部 thread 金标准格式与内容块、错误上下文投影、上下文装配与压缩。

不负责：记忆内容、修订号与写入（见 [`memory-store.md`](memory-store.md)）、检索注入流程（见 [`memory-retrieval.md`](memory-retrieval.md)）、调度算法与有效优先级计算（见 [`scheduler.md`](scheduler.md)）、模型协议转换（见 [`models.md`](models.md)）、事件 schema 与事务顺序（见 [`persistence.md`](persistence.md)）、协议 wire schema（见 [`protocol.md`](protocol.md)）、工具/Job 实现（见 [`tools.md`](tools.md)）。

本文术语（inbox/持久收件箱、synthetic/合成输入、steer/queue/投递模式、wake/唤醒、Job/后台任务、tombstone/墓碑记录、fork/派生线程、前缀缓存、ledger/派生账本、source/provenance/来源与来源标记）定义见 [`glossary.md`](../glossary.md)。

## 对象模型与生命周期

- **Bot**：身份、记忆边界与 Thread 树拥有者，拥有 `priority`（0–255，0 最高，默认 128）与状态 `active` / `deleted`。生命周期只包含创建与删除，无 suspend/archive。Bot 创建根 Thread 时根继承 Bot 优先级；M2 不提供修改 Bot 优先级 API。
- **Thread**：Bot 内长期存在的执行单元，拥有私有工作上下文、持久 inbox 与自己的 `base_priority`（0–255，0 最高）。生命周期状态为 **`active`、`terminated`、`deleted`**，转移单调：`active → terminated → deleted` 或 `active → deleted`，禁止降级或从 `deleted` 回到其他状态（澄清并取代 ADR-0010 中仅 Active/Terminated 的表述，见 [ADR-0015](../decisions/ADR-0015-thread-lifecycle-status-and-deleted-tombstone.md)）。等待、可运行、运行模型、运行工具、等待子线程、重试等待是调度器派生运行阶段（见 [`scheduler.md`](scheduler.md)），不是 Thread 生命周期状态；`interrupt` 不改变 Thread 状态（仍 `active`），只停止当前执行。v0 无 Thread suspend/archive。
- **Thread 创建与优先级**：Bot 创建的根 Thread 继承 Bot 优先级；内部创建 Subthread 时可指定不超过父 base 的优先级（数值 >= 父 base，允许相等；数值越小优先级越高，比父更高优先级/数值更小非法，范围 0–255），不传则继承父 Thread 的 `base_priority`，非法值返回 invalid input。Thread 的 `parent_thread_id` 为可选字段：根 Thread 为 `null` 并归 Bot 所有，Subthread 指向其父 Thread 并归父 Thread 所有（同一 Bot）。M2 在 domain/storage 建立该关系，`thread.created` payload 携带 `parent_thread_id` 与 `priority`；内核提供内部/测试用子线程创建 API，不公开子线程创建 RPC/CLI。M2 测试模型可经 fake 工具 `fake_subagent` 调用（测试支持，见 [`tools.md`](tools.md)），真实子线程工具/权限在 M4 定义，M3 临时检索线程复用同一机制。
- **Memory maintainer**：每个 Bot 有且只有一个 role 为 Maintainer 的 Thread，由 Bot 拥有，不能独立删除，随 Bot 生命周期创建/删除；Bot 创建时原子创建该 Thread。M1/M2 的 Bot 创建只追加 `bot.created`、不创建 maintainer Thread，原子创建在 M3 与记忆子系统一起实现；最终不变量不变。维护线程写权限见 [`memory-store.md`](memory-store.md)。
- **所有权与级联**：用户/客户端从 Bot 创建的根 Thread 与 maintainer 归 Bot 所有；由父 Thread 创建的子线程归父 Thread 所有。拥有者终止/删除时必须递归处理其全部后代（含根、maintainer、子线程与临时检索/提取线程），不得留下孤儿。强制终止沿 `parent_thread_id` 子树递归。
- **生命周期操作**：协议提供三个操作（方法与结果见 [`protocol.md`](protocol.md)，事件 payload/顺序见 [`persistence.md`](persistence.md)）：
  - `thread.terminate`：根及所有仍为 `active` 的后代写 `thread.terminated`；已 `terminated` 或 `deleted` 的后代跳过。
  - `thread.delete`：根及所有尚未 `deleted` 的后代（含 `terminated` 后代）写 `thread.deleted`，即将 `terminated` 升级为 `deleted`。
  - `bot.delete`：写 `bot.deleted`（payload `{reason}`），并对该 Bot 全部尚未 `deleted` 的 Thread 写 `thread.deleted`。
  - Thread tombstone 共享 payload：`{operation, caused_by: {kind, root_thread_id, bot_id}, reason, cancelled_open_turns}`，字段取值与事件顺序见 [`persistence.md`](persistence.md)。同一事务写全部受影响 Thread 的 tombstone 并更新投影状态。
- 每个操作结果返回 `{affected_thread_ids}`：本次调用实际新增 tombstone 的根 Thread 与全部被级联 Thread，顺序与 tombstone 事件顺序一致。重复调用幂等成功且不追加事件，返回空列表（已 `terminated` 再 terminate、已 `deleted` 再 delete 或 terminate、已删除 Bot 再 delete）；在 `terminated` 上 delete 允许升级并返回新增的受影响列表；`deleted` 上 terminate 不降级并返回空列表。
- **强制终止**：生命周期操作沿 `parent_thread_id` 子树递归覆盖目标及其全部 Subthread，在一个 SQLite 写事务内校验存在/状态、关闭受影响 Thread 的未终态工作（未终态工具调用/Job 与未完成 turn 产生不可重试终态错误 `cancelled`）、清除相关等待边引用（必要时删边）、写全部 tombstone、更新投影状态后提交；RPC 返回即表示 tombstone 已提交，不等待在途 Step。调度器立即移除受影响 Thread 的 ready/retry-wait/running 项、清理子树内外等待边并递归重算外部等待者优先级；在途模型/工具/Job 通过取消令牌或取消信号尽快停止，模型槽位在工作线程/驱动实际返回后幂等释放，迟到结果被存储层拒绝、不重试；工具/后台 Job 尽力取消、不等待、已发生副作用不回滚（v0 无补偿）；tombstone Thread 上取消的后台 Job 不再向该 Thread 投递唤醒型合成通知；待交付 inbox 保留只读、不消费、不再调度。单 Thread 关闭事件顺序见 [`persistence.md`](persistence.md)：按 `tool.call.started` seq 升序逐未终态工具写 `tool.call.failed(cancelled)`、关联未终态 Job `job.completed(cancelled)`（不投递合成通知）及对应 `is_error=true` 取消工具结果消息 `message.appended`（含 `wait` 自身被终止与其他工具；`wait` 目标任务 error/cancelled 属 `tool.call.completed(status="error")` 正常结果，不走此失败路径）；全部工具关闭后再关闭剩余已后台未终态 Job，随后为未响应 `model.requested` 写 `model.failed(cancelled)`，最后写 `thread.terminated`/`thread.deleted`；tombstone 之后不得追加任何消息或事件。
- **中断（interrupt）**：`v0.thread.interrupt {thread_id, resume?: bool}` 与生命周期终止不同：停止目标及活跃后代（Agos 扩展，递归活跃子线程）当前执行意图，取消在途模型/工具/Job，保留全部待交付/delivered inbox 与历史，Thread 保持 `active`，**不写 tombstone**、不删输入。**同步持久化 + 异步取消**：RPC 返回前，内核必须在同一 SQLite 写事务中按 [`persistence.md`](persistence.md) 的单 Thread 关闭顺序（目标及活跃后代按根先于后代前序、同层 `thread_id` 升序）同步关闭未终态工具/Job 与开放 turn：逐未终态工具写 `tool.call.failed(cancelled)`（含 `wait` 自身）、关联未终态 Job `job.completed(cancelled)`（不投递 synthetic 通知）、对应 `is_error=true` 取消工具结果消息 `message.appended`，关闭剩余已后台未终态 Job（`job.completed(cancelled)`，不投递 synthetic 通知），若存在未响应 `model.requested` 写 `model.failed(cancelled)` 关闭开放 turn、若存在未 `step.checkpointed` 的已响应工具阶段写 `step.checkpointed` 收尾，最后为每个受影响 Thread 写 `execution.interrupted(reason="user")`；事务提交成功后才返回 `{interrupted: bool}`（事务失败返回内部错误且不产生部分事件/不返回 true）。事务提交后内核异步通知在途模型调用取消（取消令牌/驱动取消）与工具/Job 工作取消，并等待工作线程/驱动实际返回后幂等释放模型槽位；RPC 不等待模型/工具退出，迟到模型/工具/Job 结果与完成通知丢弃（不再写终态/不再投递已结束 wait/turn），被中断的 `wait` 工具调用不再接收底层 Job 迟到结果/完成通知。wait 边清理/外部等待者优先级还原由提交后的调度清理按 [`scheduler.md`](scheduler.md) 执行。`resume` 默认 `false`（不自动续跑）；`resume=true` 仅在存在可提升交付的 `steer`/控制输入时以新执行唤醒（`queue` 输入保持等待）；否则等待下一次 `send`/inbox `steer` 或显式 resume 新触发（已落盘中断标记挂起未激活待交付输入）。空闲/无活跃执行或待执行意图（已被中断标记挂起的待交付项不计入）、重复 interrupt（终态已落盘）或 tombstone Thread 返回 `interrupted=false` 且无事件（幂等 no-op）。
- **转后台（background）**：`v0.thread.background {thread_id}` 参考 opencode 最新实现 `Session.background`：只把当前正阻塞该 Thread 的前台可后台工具（M2 为 `fake_shell`/`fake_subagent`）转为后台 Job，不取消其工作；返回前在同一 SQLite 写事务原子提交 `job.backgrounded`（分配完成通知 ID）、原前台工具调用 running 结果与工具结果消息、转后台系统合成提醒 `inbox.enqueued`；事务提交成功后才返回 `backgrounded_job_ids`，失败返回错误且回滚无部分事件；无阻塞前台 Job 时为空操作返回空列表且无事件。阻塞中的工具调用以成功工具结果 `status="running"`（已转后台）完成；解除该前台调用在等待边中的引用（无其他并发等待引用时移除等待边、退出 `WaitingChild` 并还原子线程优先级）在提交后由调度核心串行命令处理，子线程继续运行，注册完成通知（synthetic inbox，默认 steer/wake），并向该 Thread 入队一条系统 synthetic 提醒说明转后台。
- **Tombstone 可见性**：`v0.bot.get`/`v0.thread.get` 对 tombstone 实体仍返回实体与必填 `status` 及只读历史（`thread.get` 不包含待交付 inbox 消息，只返回已提交历史）；仅实体不存在时返回 not_found。向 `terminated`/`deleted` Thread 发送，或在已删除 Bot 下创建/发送统一返回 `-32002 conflict`（`agos_code="conflict"`, `retryable=false`），不写消息/事件。`v0.thread.subscribe` 对 tombstone Thread 允许只读重放历史并包含最终 `thread.terminated`/`thread.deleted` 事件（其后无新 turn 事件）。`v0.thread.inbox` 可只读查询 tombstone 保留的待交付项；inbox 控制操作在 tombstone 上返回 conflict。物理清理不是 v0 行为。
- 临时检索/提取 Subthread 归父 Thread 所有且短生命周期：结果返回、失败或自动终止后清理，trace 单独保存而不进入主 Thread 上下文，见 [`memory-retrieval.md`](memory-retrieval.md)。
- Bot 内所有 Thread 共享该 Bot 长期记忆；Thread 之间工作上下文互不共享。
- 领域 ID 为不透明字符串，格式为带前缀的 UUIDv7：`bot_`（BotId）、`thr_`（ThreadId）、`msg_`（MessageId）、`turn_`（TurnId）、`sub_`（SubthreadId）、`call_`（ToolCallId）。连接级订阅标识使用 `subscription_` 前缀，不是领域对象 ID。ID 生成与时间获取必须可注入以保证测试确定性；`IdGenerator::next_tool_call_id()` 生成 `call_<uuidv7>`。Job 身份在 M2 复用起源工具调用的 `call_id`；notification ID/合成通知消息 ID 由注入 ID 生成器生成并作为去重键。

## Inbox、消息与 delivery

所有能让 Thread 工作的事情都统一为 **InboxItem** 投递到持久 inbox。参考 opencode 最新实现 `SessionInbox`：item 类型 `type` 为 `user | synthetic`（M2 支持集合；`compaction | move` 等控制项为未来加性扩展，M2 解析未支持类型必须报不兼容/非法输入，不实现其语义）；`delivery` 为 `steer | queue`（默认 `steer`）；`wake`（协议对应 opencode 最新实现 `resume` 语义）只控制是否唤醒执行，不影响持久性。定时器、webhook、子线程结果、后台 Job 完成/取消通知等均转为 synthetic 或相应 inbox item。

InboxItem 至少包含：唯一 ID（`msg_...`）、目标 Thread、`type`、`delivery`、`wake`、来源 `source` 与 `content` 内容块（synthetic 用确定性标记文本 + 可选 `metadata`）、去重键、创建时间。进入 canonical history 后的 Message 保留 `item_type`（由 `inbox.delivered` 的 `item_type` 派生：`user`/`synthetic`；模型回复、工具结果等非 inbox 消息为 `null`）、`source`、`content`、`metadata?` 等字段（见 [`protocol.md`](protocol.md)）。

语义规则：

- **入队与幂等**：inbox 入队以 `id` + `thread_id` + `type` 做幂等核对（同 id/thread/type 已存在待交付或已交付消息则返回既有项，不追加事件）；同 id 但 thread/type/必需幂等字段不匹配返回 conflict（不覆盖首个入队）。`v0.thread.send` 继续保留 `(thread_id, dedup_key)` 去重语义（未提供 dedup_key 默认消息 ID）：重复返回原 Message 且 `deduplicated=true`、不追加事件（`INV-PROTO-5`）。内部 synthetic 通知使用 `notification_id`（消息 ID/去重键）保证重启/恢复重放不重复通知。
- **持久性与 wake**：`v0.thread.send` 默认 `delivery="steer"`、`wake=true`；`wake=false` 仅入队到持久 inbox 不唤醒；`delivery="queue"` 排队。持久事件为 `inbox.enqueued` / `inbox.delivered` / `inbox.cancelled` / `inbox.delivery.changed`（见 [`persistence.md`](persistence.md)）。**没有 `promoted_seq` 字段**：待交付 inbox 是只保存未交付项的投影表，交付（delivery）时同一事务删除待交付行并插入可见 canonical Message，事件为 `inbox.delivered`。
- **Steer / queue 提升交付规则**：在安全 Step 边界（模型 Step 前后、工具阶段结束等）提升交付。`steer` 项在安全边界前已入队的按入队顺序**合并成一批**交付（一次续接中全部可见）；`queue` 项在内部续接执行（含工具续接与 steer 合并的继续执行）全部结束后按 FIFO 每次只提升交付一条，且每次提升交付时先交付到达的 steers（不存在可跨过控制项的 steer）。一批 steer 或新提升交付输入不改变同一 Thread 一次仅有一个调度 turn 的约束。
- **中断/工具失败与输入**：`interrupt` 保留所有待交付/已交付输入，不删除不消费；下一次 prompt/`send`/`resume`/`interrupt resume` 才继续。工具失败（工具级错误/执行异常/未知工具/参数错误）只作为工具结果反馈，不丢输入、不杀 Thread；M2 无权限拒绝路径（M4 权限模型再定）。
- `inbox.cancelled` 只允许取消尚未交付的待交付项（删除待交付行，不写历史）；`inbox.delivery.changed` 只允许修改待交付项的 `delivery`（`steer` 变更会触发 wake，`queue` 不额外 wake）；对已交付/不存在项的控制操作返回 conflict（`agos_code="inbox_conflict"`）。
- `v0.thread.inbox` 按入队序列返回待交付项（含 tombstone Thread 的只读保留项）；交付后待交付行删除，历史消息留在 canonical store。
- **Synthetic 输入**：后台 Job 完成/失败/取消、子线程后台结果、重启续接与转后台提醒均为持久合成（synthetic）inbox 项（默认 `delivery="steer"`、`wake=true`；重启恢复相关取消通知使用 `wake=false`；用户 interrupt 与生命周期强制终止同步关闭的 Job 不投递 synthetic 通知；其 `inbox.delivered` 的 `item_type` 恒为 `"synthetic"`，用户输入为 `"user"`）。确定性文本标记参考 opencode 最新实现：
  - shell 通知：`<shell id="..." state="completed|cancelled|error" command="...">\n<text>\n</shell>`，metadata 含 `source:"shell"`、`shellID`/`jobID`、`state`、`truncated`/`exit`/`signal`/`timeout` 等；
  - subagent 通知：`<subagent threadID="..." state="completed|error|cancelled" description="...">\n<text>\n</subagent>`，metadata 含 `source:"subagent"`、`childThreadID`、`agent`、`state`；
  - 重启续接：`The server restarted while you were working. Continue from where you left off without repeating completed work.`，metadata `{notice:"restart"}`；
  - 转后台提醒：说明用户要求把阻塞工作转后台的确定性系统文本（参考 opencode 最新实现 `Session.background` 提醒）。
  - **来源与投影**：synthetic canonical Message 不得伪装成用户原文；`source` 取 `tool {name}`（shell 类 Job 完成）、`subthread {thread_id}`（subagent 结果）或新增 `system`（重启续接、转后台提醒、其他内核系统通知），`provenance` 使用 `system`（或对应 tool/subthread provenance）并保留确定性标记与 metadata。ModelDriver 投影到模型协议时参考 opencode 最新实现将 synthetic 呈现为 **用户角色（user role）** 消息，但必须保留内部 `source`/`provenance` 与确定性标记，不改写持久化文本，遵守 `INV-THREAD-2` 与 `INV-THREAD-8`。

## 唤醒顺序

每次唤醒在主模型调用前按以下顺序执行；M2 中依赖记忆的步骤为无操作（M3 实现）：

1. **记忆变更同步**：比较 `thread.last_memory_revision` 与 Bot 当前记忆修订号，落后时在 Thread 尾部追加恰好一个 `MemoryChangeBlock` 并原子推进，见 [`memory-store.md`](memory-store.md)（M3）。
2. **交付输入（delivery/提升交付）**：按 `delivery`/安全 Step 边界规则将待交付 inbox 项交付为可见 canonical 消息（`inbox.delivered` 原子删除待交付行并插入 user 或 synthetic 消息）；多条用户消息保持独立、有序的 canonical 消息，禁止合并正文。
3. **事前检索 fork**：对当前上下文做只读快照并启动临时检索 Subthread，见 [`memory-retrieval.md`](memory-retrieval.md)（M3）。
4. **注入记忆上下文**：在触发消息批次之后追加整合后的 `memory_context` 块（M3）。
5. **主模型调用**：以上步骤完成后才进行主 Thread 模型推理。模型返回工具调用时，按 Step 语义持久化并执行工具阶段，结果写回 canonical history 后以同一触发消息开启续接 turn（见 [`persistence.md`](persistence.md)）。

顺序约束：记忆同步必须发生在事前检索 fork 之前；动态记忆块追加在 Thread 尾部，不注入系统提示词（system prompt）顶部。

## M2 领域与上下文基线

- 最小领域对象为 Bot、Thread、Message、InboxItem、ContentBlock、ToolCall 记录与后台 Job。M2 的 `ContentBlock` 领域类型冻结为：
  - `Text { text, provenance }`；
  - `ToolCall { call_id, name, input, provenance }`；
  - `ToolResult { call_id, content, is_error, provenance }`；
  - 记忆中出现的 `memory_context`、`MemoryChangeBlock`、错误上下文注记与系统注记按各自文档扩展。
  - 每个内容块必须携带 `provenance`，每条 Message 必须携带 `source`（`INV-THREAD-7`）。
- 协议边界：`v0.thread.send` 的 client `content` 仍只允许 `text` 块且不得携带 `provenance`；M2 不开放 client 发送工具块或 synthetic 输入。协议工具事件走 [`protocol.md`](protocol.md) 的工具事件线格式；服务端权威 Message 可按加性规则包含 `tool_call`/`tool_result` 线格式块，客户端必须容忍未知块类型；消息可带可选 `metadata`（synthetic/tool 结果等）。
- 工具结果写回 canonical history 的格式（M2 fake 测试路径，M4 真实工具循环复用）：每个工具调用终态写一条独立 canonical Message，`source` 为 `tool {name}`，内容含一个 `ContentBlock::ToolResult { call_id, content, is_error }`（provenance 为 `tool {name}`），`wake=false`、`dedup_key=call_id`，经 `message.appended` 追加。`tool.call.completed(status="error")` 与 `tool.call.failed` 均投影为 `is_error=true` 的工具结果给模型；工具级失败不导致 Thread 崩溃。
- M2 一次唤醒周期由一个或多个顺序 turn 组成（每个 turn 一次模型请求/响应，可有工具阶段）；`turn_id` 唯一标识一个模型请求 turn，`trigger_message_id` 为唤醒周期触发消息（或恢复续接的原触发/合成消息，按 [`persistence.md`](persistence.md) 恢复规则），工具续接 turn 沿用该触发消息且不重复交付 inbox。M1 的“一次模型请求单步完成”语义被上述节点取代（no-compat）。
- M2 支持 Bot/Thread 的 create/get/send/subscribe、生命周期 delete/terminate/delete 与级联、interrupt/background、inbox 查询与控制、调度指标查询，以及测试用 fake 工具（`fake_echo`/`lookup`/`fake_gate`/`fake_shell`/`fake_subagent`）与内核/测试工具 `wait`（见 [`tools.md`](tools.md)）；不实现记忆系统、真实工具/权限/workspace 与完整真实工具循环（M4）。M2 的 Bot 创建仍不创建 maintainer Thread（M3）。

## Subthread 生命周期

- Thread 可以创建 Subthread，并选择让其继承父上下文快照（fork）或以全新上下文启动；M2 提供内部/测试用创建 API（不公开创建 RPC/CLI），测试模型可经 `fake_subagent` 工具调用，真实子线程工具/权限在 M4 定义，M3 临时检索线程复用。
- 父 Thread 可以向子线程发送消息、等待结果、终止子线程；子线程结果作为 Message 投递回父 Thread（后台 Job 完成时通过 synthetic inbox 通知；若该后台子线程任务正被创建者父线程的活跃 `wait` 等待并取得结果，则按 Wait 规则抑制/取消该合成通知，结果只经 `wait` 工具结果返回而不重复投递通知；无活跃 wait、wait 已超时或未取得结果时按既有 synthetic 通知规则投递）。
- 子线程归父 Thread 所有；父 Thread 终止/删除时递归终止/删除全部后代（`INV-THREAD-6`）；`thread.interrupt` 递归到活跃后代（Agos 扩展）。
- 父 Thread 处于 `WaitingChild` 等待直接或间接子线程结果时，调度器维护父子等待边：只有创建者父线程可以等待自己创建的子线程，等待边按 `(parent_thread_id, child_thread_id)` 唯一并带 `wait_call_ids` 活跃引用集合（同一父线程多个并发 `wait` 或前台阻塞共享同一条边）；任一等待结束只移除自身引用，只有该边最后一个引用结束才移除等待边并递归重算/恢复优先级（`INV-THREAD-5`、`INV-SCHED-4`）。兄弟、祖父、fork 派生线程或其他线程不能等待该子线程任务，尝试时返回通用工具错误、不建边、不泄露状态。
- 前台工具调用（含前台可后台工具阻塞）**没有隐式等待超时**：只能等完成、被中断/强制终止，或被用户 `thread.background` 转后台；转后台仅解除该前台调用的等待引用（无其他引用时移除等待边、退出 `WaitingChild` 并还原优先级），子线程继续运行，完成/失败/取消走合成 inbox 反馈。M2 提供模型可调用的 `wait` 工具（Agos 扩展，见下节）但不提供 cancel/status 工具；`wait` 支持可选 `timeout_ms`，超时只结束该次等待、不取消后台任务、不转后台。
- 子线程（`parent_thread_id != null`）重启**不恢复执行**：重启时挂起工具/子线程调用按过期未完成工具调用失败处理（`tool.call.failed(cancelled)`），子线程自身未完成 turn 关闭/标记 `cancelled`，不自动续跑；父线程后续可显式 send 或再次工具调用操作该子线程。
- v0 不设置独立活跃子线程配额；递归创建风险的调度准入仅按 [`scheduler.md`](scheduler.md) 的全局排队上限管理。
- 临时检索/提取 Subthread 的权限、trace 隔离与自动终止规则见 [`memory-retrieval.md`](memory-retrieval.md)。

## Thread Fork 语义（M2 内部能力）

- **完整历史拷贝**：fork 是**完整拷贝源 Thread 的已确定历史事件日志**：复制所有已经发生、确定的对话历史事件，包括历史中的工具调用/结果、完成消息、已交付输入、记忆注入消息与已完成的上下文压缩摘要等。**未消费的待交付 inbox 项 / 未交付通知不拷贝**，待交付 inbox 事件不计入复制范围；fork 的待交付 inbox 为空。源线程正在运行的执行不受 fork 影响，继续在原线程运行。
- **线程关系与入口**：新 fork Thread 仍是源线程的 Subthread，保留 `thread.created(parent_thread_id=source_thread_id, title?, priority, ...)`（同 Bot，优先级继承 source 或可选不超过 source base 的优先级（数值 >= source base，允许相等））。M2 仅内部/测试 API（`fake_subagent` 可选 fork/新上下文模式，见 [`tools.md`](tools.md)），不新增公开 fork RPC/CLI。fork 线程创建后为 `active` 但**无默认活跃执行、不自动运行**；fork 仅复制本 Thread 历史，**不复制源线程子线程**；复制历史中对源线程子线程的引用（如 `fake_subagent` 的 `child_thread_id`/metadata）仅为历史记录，不可在 fork 中继续操作（`fake_subagent` 继续会话时按 `parent_thread_id == caller` 校验拒绝，权限模型 M4 再定），fork 提示中说明该限制。
- **前缀保持 fork（复用前缀缓存为一等目标）**：复制历史的顺序、内容、role、`source`/`provenance` 必须与源线程未改动一致；在同一 Bot、模型、工具定义、系统提示与记忆块渲染规则下，fork 在 fork 时点的模型请求投影中**已复制前缀的 token 序列必须与源线程一致**。禁止重写、折叠、重排、删改历史消息，也禁止在历史前缀中插入 fork 元数据、提示、取消标记、消息 ID/thread ID 等会改变 token 序列的内容。复制消息 ID 可在事件/存储层确定性派生，但不得影响模型请求渲染前缀（`ModelRequest::normalized_json()`/`fingerprint()` 不包含消息 ID/thread ID；若未来归一化/缓存键含 ID，必须以内容前缀而非新 ID 为键，见 [`models.md`](models.md) 与 `INV-THREAD-8`）。**所有 fork 新增内容只允许追加在已复制前缀之后**：运行中工具取消结果、fork 提示合成消息均追加尾部；`thread.forked` 事件本身不渲染为模型消息；多个并行未终态工具按确定顺序在尾部追加取消结果，不改变之前前缀；不得为 fork 改写早期历史（例如把运行中的 assistant 消息改成 failed）。可共享的前缀缓存范围为复制历史尾部；M4 真实驱动如支持供应商前缀缓存必须允许复用该共享前缀。
- **确定日志顺序**：fork 操作在同一原子顺序/事务中为 fork Thread 写入：
  1. `thread.created`（fork 线程，`parent_thread_id = source_thread_id`）；
  2. 在 fork 同一事务内从同一提交点读取并复制源线程已确定的完整历史事件快照（截至 fork 边界，源线程并发写入不混入已复制前缀，包括已交付输入/记忆注入消息、模型请求/响应/turn、工具调用/结果、`job.*` 历史引用与已完成的上下文压缩摘要等；排除待交付 inbox/未交付通知、源线程子线程事件与源线程的线程包装事件；已交付 inbox 复制 `inbox.enqueued` 与 `inbox.delivered` 对，两事件的 inbox/message ID 按同一确定性映射改写并由 `inbox.delivered.message` 独立重建；复制事件带 `copied_from: {source_thread_id, source_seq}`，复制 Message/领域 ID 由注入的确定性 ID 映射派生且对所有引用同一源 ID 的位置一致应用，模型可见内容/内容块（含工具 `call_id`/名字/输入/结果、`source`/`provenance`、顺序）与 source 逐字节一致；投影唯一约束 `(thread_id, source_thread_id, source_seq)` 与 `(thread_id, message_id)` 防重复；复制事件只作为只读 canonical history，不进入 fork 的活跃 `tool_calls`/`background_jobs`/幂等 ledger，也不归属 fork 的可执行调用或后台 Job，见 [`persistence.md`](persistence.md)）；
  3. 对复制历史中仍未终态工作仅在已复制前缀尾部追加取消/收尾事件（不重跑、不执行工具，源线程不受影响）：先按复制来源的 `tool.call.started` 顺序/`call_id` 升序，为每个无终态工具调用追加 `tool.call.failed(cancelled)` 及对应 `is_error=true` 工具结果消息（`source=tool`、确定性 `cancelled` 文本）；再若存在未响应 `model.requested` 的未完成 turn，追加终态 `model.failed(cancelled)`；若存在未 `step.checkpointed` 的已响应工具阶段，追加 `step.checkpointed` 收尾；确保 fork 无悬挂运行中的工具/模型/step/turn，也不可续跑。**事件归属**：这些收尾事件写入 fork 线程日志（`thread_id=fork_thread_id`），不写入源线程日志；源线程事件、等待关系与 `tool_calls`/`background_jobs`/幂等 ledger 完全不受影响；收尾事件只进入 fork 只读历史，不进入 fork 活跃 `tool_calls`/`background_jobs`/幂等键索引（避免 `(bot_id, idempotency_key)` 冲突）；fork 自身新发起的工具/Job 才进入 fork ledger；
  4. `thread.forked` 事件（payload 见 [`persistence.md`](persistence.md)）：含 `source_thread_id`、`boundary/source_seq`（最后复制的 source seq；空源且无已确定历史可复制时 fork 仍允许，`boundary.source_seq=0` 作为没有复制事件的哨兵值，`copied.event_count=0` 且 `first_source_seq`/`last_source_seq` 为 `null`）、复制历史中引用到的源后台任务在 fork 时的状态快照（`job_id`/`call_id`/`tool_name`/`job_type`/`status`/`child_thread_id?`/`description?`，**不含 output/结果正文**；状态可为 `running`/`completed`/`error`/`cancelled`，只列复制历史中引用到的任务，未在复制历史中出现的源任务不列，已完成且通知已在复制历史中的任务仍可列状态但不复制 output），可选复制审计信息；`thread.forked` 不渲染为模型消息；投影与重放幂等；
  5. fork 提示合成消息：持久合成消息，`source=system`/`provenance=system`、`wake=false`、`delivery=steer`，由 `thread.forked`/fork 投影确定性生成；在 `thread.forked` 后同一原子顺序内以 `inbox.enqueued`（合成, wake=false）+ `inbox.delivered`（携带完整 message）直接交付到 canonical history 尾部（待交付 inbox 保持为空），带稳定标记 `<agos_forked source_thread_id="..." source_seq="...">` 与确定性 JSON 快照列表及说明：这些任务属于源线程、不随 fork 复制/不在 fork 运行、完成通知不会进入本线程、需要结果去 source 查看或重新启动；快照截至 fork 时，源线程后续状态变化/完成/失败/取消不通知 fork。
- **后台任务归属**：源线程正在运行/历史引用的后台 Job 不复制为 fork 的活跃任务，fork 的 `background_jobs` 活跃 ledger/列表从空开始，只有 fork 之后新启动的 Job 归 fork。源 Job 继续归源线程，完成/失败/取消通知只按 `source_thread_id + notification_id` 投递源线程，不投递 fork；源线程后续状态变化不通知 fork。fork 提示/后续上下文压缩快照复用 `background_jobs` 按 thread 的查询（见 [`persistence.md`](persistence.md)）。
- **记忆**：Bot 是隔离与记忆边界；Thread 级 fork 是线程操作，**不影响、不复制、不修改 Bot 的任何记忆**。同一 Bot 下所有 Thread 共享 Bot 记忆，fork 不产生独立记忆命名空间或记忆快照；历史中已有的记忆注入消息作为普通已确定历史随 fork 复制；Thread 级 `last_memory_revision` 等同步游标规则仍由 M3/[`memory-store.md`](memory-store.md) 定义，M2 不定义。
- **普通 Thread 与后续优化**：fork 出来的 Thread 就是一个完整的普通 Thread，后续按普通 Thread 使用（可再次被 fork 或作为普通线程被 send/等待/interrupt/终止，不定义 fork-of-fork 专门规则或专门测试）。当前 fork 采用完整复制历史，较重；后续迭代再优化为更轻量的 fork（类似 OS fork），该优化不是 M2 当前实现要求。
- **Fork 测试计划（后续 WP 真实测试引用）**：完整历史拷贝（含已完成的上下文压缩摘要、工具调用/结果、记忆注入消息）；待交付 inbox 不复制且 fork 的待交付 inbox 为空；已交付 inbox 的 `inbox.enqueued`+`inbox.delivered` 确定性 ID 映射复制、`item_type` 原样保留且仅凭事件日志可由 `inbox.delivered` 的 `item_type`+`message` 独立重建并判定 user/synthetic；fork 线程不能等待源线程子线程/后台任务；复制历史中运行中工具在末尾补 `tool.call.failed(cancelled)`/错误结果、未完成 turn/step 收尾不悬空不重跑、收尾事件写 fork 线程且不进入源线程或活跃 ledger；fork 提示快照列出引用源后台任务状态且不含 output、未引用任务不列；fork 活跃后台 ledger 为空、源线程后续通知不投递 fork、状态变化不通知 fork；fork 后新 Job 归 fork；源线程子线程历史引用不可继续校验；fork 重放幂等与确定性复制 ID/唯一约束；`thread.forked` 不渲染为模型消息；前缀保持测试：源线程（长历史、已完成的上下文压缩摘要、记忆注入、已完成后台工具调用、当前运行中工具）与 fork 模型请求投影公共前缀消息序列/token 归一化表示完全一致，只有尾部取消结果/提示不同，源线程后续新消息与待交付 inbox 不影响已复制前缀，共享前缀缓存范围到复制历史尾部，`ModelRequest` 归一化/缓存键不因新 ID 改变；TODO(M-compaction) 契约检查。

## Wait 工具与合成通知

- **`wait` 工具**（模型可调用的内核/测试工具，非可后台工具；Agos 在 opencode 最新实现之上的扩展，opencode 最新实现没有模型 wait 工具）：输入 `{job_id: string, timeout_ms?: positive integer}`；`job_id` 为当前 Thread 自己拥有的后台任务（`background_jobs.thread_id == 当前 thread_id` 且 `background=1`，包括 `fake_shell`、`fake_subagent` 以及经 `thread.background` 从前台转后台的任务）。只有创建者父线程可以等待自己创建的子线程：当目标 `fake_subagent` 任务关联 `child_thread_id` 时，该子线程必须满足 `parent_thread_id == 当前 thread_id`（一个子线程最多只有一个等待它的 Thread 即其父线程；子线程自己也可等待它创建的子线程，树逐级继承）；兄弟、祖父、fork 派生线程或其他线程尝试等待该子线程任务一律拒绝。未知 `job_id`、非后台/前台阻塞任务、其他 Thread/fork 源线程任务、源线程子线程的 Job、对 `wait` 自身调用 wait 一律返回同一通用模型可见工具错误结果（`tool.call.completed(status="error")`，不泄露跨线程状态、不等待、不建立等待边）。`timeout_ms` 省略表示一直等到任务终态/被取消/被强制终止；提供时必须为正整数，`0`/负数/非整数返回模型可见工具错误结果且不建立等待边。
- **结果、超时与工具事件语义**：任务 `completed` → 成功工具结果 `tool.call.completed(status="ok")`，内容为该任务结构化结果/输出（取自 `background_jobs.result_json` 与 `job.completed.result`，与 `fake_shell`/`fake_subagent` 既有结果一致）；任务 `error` 或 `cancelled` → 工具级错误结果 `tool.call.completed(status="error")`（`is_error=true`，error 来自 `error_json` 或 `agos_code="cancelled"`，不使 Thread 崩溃，模型可继续；不走 `tool.call.failed`）；任务此前已处于终态 → 立即返回既有结果（幂等、不重复执行任务）；等待超时 → 返回**成功工具结果** `tool.call.completed(status="ok")`，带 `timed_out: true`、`metadata.job_id/status:"running"` 与确定性提示文本说明等待超时、任务仍在后台继续运行（模型可再次 wait 或做其他事）；**超时只结束该次等待、不取消任务、不转后台、不消费结果/不改变通知状态**。`wait` 本身不可 `background:true`、不能等待 `wait` 工具（其无 `job_id`）。wait 成功/错误/超时结果先在同一 SQLite 写事务提交对应 `tool.call.completed` 与 `message.appended`（及必要 `job.completed`/`job.wait_consumed`/通知状态更新），提交成功后才返回给模型（失败回滚无部分事件）；同刻任务终态与 timeout 到期先在同一写事务检查任务终态，已终态返回任务结果而不误报 `timed_out`/不丢结果。未知 job/所有权/参数错误均为模型可见工具级错误结果 `tool.call.completed(status="error")`；wait 调用自身被中断/强制终止/重启清理或执行异常走 `tool.call.failed`（`agos_code="cancelled"` 或 `tool_execution_failed`）并写 `is_error=true` 工具结果消息。
- **等待子线程、共享等待边与优先级**：当 `wait` 目标后台任务关联子线程（`fake_subagent` 的 `child_thread_id`）且该子线程是当前 Thread 创建的直接子线程（`child.parent_thread_id == 当前 thread_id`）时，父 Thread 进入 `WaitingChild` 阶段；等待边按 `(parent_thread_id, child_thread_id)` 唯一建立并维护活跃 `wait_call_ids` 引用集合（与前台 `fake_subagent` 阻塞调用共享），子线程按 [`scheduler.md`](scheduler.md) 的递归有效优先级公式继承父线程有效优先级并重排。同一父线程可从多个并发 `wait` 调用等待同一子线程任务：它们共享同一条等待边并各自加入 call ID，任一 wait 结束（完成/失败/取消/超时/中断/终止）只移除自己的引用，保留其他 wait 的边与优先级提升；只有该边最后一个等待引用结束时才移除等待边、递归重算并还原该子线程优先级。父线程可同时等待多个不同子线程；每个子线程至多只有一个等待它的 Thread（其创建者父线程），兄弟、祖父、fork 派生或其他线程尝试 wait 该子线程任务返回通用工具错误且不建边、不泄露状态。等待非子线程后台任务（如 `fake_shell`）不建立子线程等待边、不改变任何子线程优先级，父 Thread 处于 `RunningTools` 工具等待阶段（不占模型槽）。同一 Step 内只要存在活跃等待子线程的 `wait` 或前台 `fake_subagent` 阻塞引用，父 Thread 阶段按 `WaitingChild` 优先。**中断/终止事件语义**：`thread.interrupt`、强制终止/父 terminate/delete、重启清理结束 wait 调用时，wait 工具调用自身按普通工具终态写 `tool.call.failed(cancelled)`（`agos_code="cancelled"`）与 `is_error=true` 工具结果消息；底层后台 Job 的迟到结果/完成通知不再投递给已结束的 wait（不因该 wait 抑制或以该 wait 结果返回；Job 本身按既有中断/生命周期语义处理：写 `job.completed(cancelled)`（用户 interrupt/强制终止不投递 synthetic 通知，重启清理按矩阵使用 `wake=false` 取消通知；tombstone Thread 不投递唤醒通知））。wait 开始/结束/超时、子线程完成/失败、并发引用计数、background/interrupt/terminate 清理与优先级重算全部由调度核心单线程串行命令循环原子处理：子线程先完成→wait 直接返回结果不建边；wait 注册后子线程完成→结果、删边（最后引用）与还原优先级在同一命令处理中完成；同刻 timeout 与完成按持久层提交顺序且先检查任务终态；重启不携带内存等待边、不自动提升无活跃等待引用的子线程优先级。wait 目标任务的 error/cancelled 是工具级错误结果，走 `tool.call.completed(status="error")`，不与 `tool.call.failed` 混用。
- **结果与合成完成通知防重复**：任务到达终态时存在活跃 `wait` 并取得结果 → 同事务写 `job.completed(notification_suppressed_by_wait=true)`（`result_json`/`output_json`/`error_json` 同事务投影）与全部活跃 wait 的工具终态结果（多个并发 wait 各自得到结果），**不写 `inbox.enqueued`**、`notification_state=consumed_by_wait`；结果已作为工具结果给模型。任务已在 `wait` 开始前终态且 synthetic 完成通知仍在待交付 inbox → `wait` 立即返回结构化结果，并同事务 `job.wait_consumed` + `inbox.cancelled(reason="wait_consumed")` 使通知失效、不再交付：每个 job 至多一个 `job.wait_consumed`，首个 CAS 成功的事务在 `wait_call_ids` 按 `call_id` 升序记录同事务取得结果的全部活跃 wait 调用并写取消通知；并发后续/CAS 失败的 wait 重读终态行 `result_json`/`error_json` 后各自返回已有结果并只写自己的工具结果，不重复消费/取消通知。完成通知已 `delivered` 过 → `wait` 仍返回已有结果但不追加第二次通知/消息。单个 `wait` 超时 → 不消费结果、不改变通知状态；之后任务终态若无活跃 wait 按正常 synthetic 通知投递。多个并发 `wait` 对同一 job：每个活跃 wait 均可取得结果，synthetic 通知在任一等结果返回时一次性抑制/不重复投递（终态与多个等待工具终态结果同事务提交；已终态待交付通知取消/已交付幂等）。`wait` 工具调用本身使用普通 `tool.call.started`/`tool.call.completed`/`tool.call.failed` 事件持久化/可重放，不产生 `job.started`；事件/ledger 字段见 [`persistence.md`](persistence.md)，fake 契约见 [`tools.md`](tools.md)。

## 内部 thread 金标准格式

Agos 在内部维护 **canonical thread store** 作为消息与上下文的唯一存储格式：

- 与任何模型供应商协议无关；调用模型时由 ModelDriver 转换，见 [`models.md`](models.md)。
- 内容块支持显式类型：文本、工具调用、工具结果、`memory_context`、`MemoryChangeBlock`、错误上下文注记与系统注记；新增类型由转换层决定投影，M2 协议 client 输入仍限文本。
- 每个内容块保留 `provenance` 与写入者，每条 Message 保留 `source`；系统注入块与 synthetic 消息不得伪装成用户原文。
- `MemoryChangeBlock` 与 `memory_context` 是追加到 Thread 尾部的持久不可变内容块，不得包含完整记忆正文或物理磁盘路径；动态记忆块禁止注入系统提示词（system prompt）顶部。
- 模型调用、工具调用/结果、Job 通知、压缩摘要、检索 trace 都以事件/记录形式追加，不修改已有历史记录；工具调用结果以独立 `tool` 来源 Message 追加（见上文基线）；synthetic inbox 交付后以用户角色（user role）投影给模型但在 canonical store 保留非用户 `source`/`provenance` 与确定性标记。
- Canonical thread history 是 append-only；先前已提交前缀的投影必须保持字节/token 稳定，只有显式上下文压缩可改变旧前缀（`INV-THREAD-8`）。

### 错误上下文投影

- 已持久化的不可重试终态错误（`model.failed`，含 `cancelled`、`resume_exhausted`、`retry_exhausted`）保留用于模型投影；可重试错误不持久化、不注入。强制终止使线程进入 tombstone，不再有后续模型请求，因此无需注入。
- 投影规则：只注入**最近一条**已持久化终态错误（按全局 `seq` 最大者；若多条错误位于两条用户消息之间，仅取最新一条），且注入到该错误之后交付的**下一条由 `item_type="user"` 的 inbox 项交付产生的 canonical 消息**的投影中（判定依据为 `inbox.delivered` payload 的 `item_type` 字段或投影 Message 的 `item_type` 字段：`"user"` 才注入、`"synthetic"` 不注入，不依赖已删除的待交付 inbox 行；不使用 `source.kind`，`source.kind` 可为 `user` 或 `client`；若其后没有新的 `item_type="user"` 输入则不注入；同一用户消息只关联最近一条前置错误）。确定性渲染为稳定标记 `<agos_error_context>{"agos_code":"...","message":"...","retryable":false}</agos_error_context>`（固定键顺序、紧凑 JSON、确定性字符串转义），以 provenance `system` 仅追加到该用户消息模型投影的尾部（不改写更早消息/旧前缀）；持久化原文不改写，不插入新的持久化记录。注记内容完全由该消息交付前的持久事件决定，已提交前缀保持字节/token 稳定。不得伪装成用户原文或注入系统提示词（system prompt）顶部（`INV-THREAD-2`、`INV-MODEL-3`）。
- 终态失败后的下一条由 `item_type="user"` 的 inbox 项交付的新消息开启新 turn；模型请求上下文包含此前用户消息（带其最近前置错误注记）与新消息。中断/重启恢复的 cancelled 终态错误同样按上述规则参与后续最近错误注入，同时重启续接说明以独立合成消息呈现。
- **错误注入测试计划**：不可重试错误只追加到后续下一条 `item_type="user"` 消息模型投影尾部，不注入 synthetic、不改写更早历史或持久化原文；注入前后旧前缀模型投影字节/token 不变；fork 复制的已复制前缀与共享前缀缓存范围（到复制历史尾部）与源线程一致，错误注入只影响后续用户消息投影尾部且重放确定性可复现；无后续 user 输入不注入。

## 上下文装配与压缩

- 一次模型请求的上下文由内核从 canonical thread store 装配：常驻系统说明与约束、当前目标、滚动摘要、最近消息、已交付 inbox 消息、按需插入记忆块等（M2 仅使用上述基线子集）。
- Thread 长期存在；装配上下文超过配置阈值时必须压缩。
- **压缩是有损视图操作，不是删除**：被压缩掉的原始记录仍完整保留在 thread store/事件日志中；压缩结果（摘要及版本信息）作为新记录保存，可据此重建或重新压缩。显式压缩是唯一允许改变旧前缀投影的操作。
- 压缩前必须确保即将移出上下文的片段已完成记忆提取提交（见 [`memory-store.md`](memory-store.md)）。
- 恢复 Thread 时必须使用持久化压缩结果，不得重复触发压缩。具体保留结构、摘要策略与阈值属于待定问题。
- **TODO(M-compaction) / 未来上下文压缩强制契约**：M2 不实现上下文压缩/上下文溢出或上下文切换；未来实现时必须遵守：(a) 压缩/上下文切换不得取消、复制或迁移后台 Job，通知仍按所属 `thread_id` + `notification_id` 投递；(b) 从 `background_jobs` ledger 确定性生成活跃后台任务快照，固化到上下文压缩事件/摘要（稳定标记 `<agos_background_tasks>`、`provenance=system`）或按契约注入，并保证压缩后/任务终态通知/重启清理后状态正确（不引用已 `cancelled` 死任务）；(c) 不得把“Command moved to background”误当完成；(d) 未来压缩功能完成必须补真实测试（`INV-PERSIST-*`、`INV-THREAD-4/8`、`INV-TOOL-1`）并在 Q-THREAD-1/roadmap 完成条件中勾选，确保不遗漏。压缩后的模型上下文快照应只追加在尾部/压缩视图边界，不破坏已复制前缀与前缀缓存契约。

## 约束

- **INV-THREAD-1**：任何模型协议格式只出现在 ModelDriver 边界内，内核其他部分只读写内部 thread 格式。
- **INV-THREAD-2**：系统注入内容（`memory_context`、`MemoryChangeBlock`、错误上下文注记、synthetic 输入、定时器、子线程结果、系统注记）在内部格式中保留明确 `source`/`provenance`。ModelDriver 在目标协议要求时可以把记忆块、错误注记或 synthetic 消息投影到当前用户角色消息或请求中（例如 OpenCode 风格），但必须使用显式且稳定的 `<agos_memory_context>` / `<agos_error_context>` / `<shell>` / `<subagent>` 风格标记并保留 provenance，不得修改持久化用户原始文本或更早轮次，渲染必须确定。
- **INV-THREAD-3**：不唤醒的消息不得仅因入队而触发模型调用。
- **INV-THREAD-4**：上下文压缩不得丢失原始记录；原始事件日志是恢复依据。
- **INV-THREAD-5**：父 Thread 等待子线程结果时（含前台 `fake_subagent` 阻塞与 `wait` 工具等待子线程后台任务），等待边按 `(parent_thread_id, child_thread_id)` 唯一且只能由创建者父线程建立（每个子线程至多一个等待者），同一父线程多个并发等待共享边并以 `wait_call_ids` 引用计数；子线程有效优先级必须按 [`scheduler.md`](scheduler.md) 的优先级继承规则提升，只有该边最后一个等待引用结束（完成/失败/超时/中断/终止/转后台）才移除边并恢复重排；等待关系双向维护且无环。
- **INV-THREAD-6**：拥有者终止或删除时必须递归终止/删除其拥有的全部 Thread（含根、maintainer、子线程与临时检索/提取线程），不得留下孤儿；级联持久记录于事件日志并在同一事务提交。
- **INV-THREAD-7**：每个内容块必须携带 `provenance`，每条 Message 必须携带 `source`；M2 协议 client 通过 `v0.thread.send` 提交的 `content` 仅允许文本块且不得携带 provenance；内部领域 `ContentBlock` 冻结 `ToolCall`/`ToolResult` 类型，协议工具事件独立，服务端权威 Message 可按加性规则包含工具块。
- **INV-THREAD-8**：canonical thread history 必须 append-only；先前已提交前缀的模型投影必须保持字节/token 稳定，只有显式上下文压缩可以改变旧前缀；fork 必须保持前缀：已复制历史前缀的模型投影与源线程在 fork 时点一致，fork 新增内容（取消结果、fork 提示）只允许追加在复制前缀之后，复制消息 ID 等存储 ID 不得影响模型渲染前缀。
- **INV-THREAD-9**：Thread 终止或删除必须持久化 tombstone 并级联拥有的后代；向 `terminated`/`deleted` Thread 发送或在已删除 Bot 下创建/发送必须返回不可重试的 conflict；历史保持只读可读，`thread.get` 返回实体、`status` 与已提交历史（不含待交付 inbox）。

## 待定问题

- **Q-THREAD-1**：默认压缩结构与触发阈值如何确定？是否需要固定保留最近 N 轮与置顶块？（完成条件必须包含上文 TODO(M-compaction) 强制契约的真实测试：后台 Job 不取消/不复制/不迁移、`<agos_background_tasks>` 快照由 ledger 确定性生成并覆盖终态/重启清理、不把 moved-to-background 当完成、`INV-PERSIST-*`/`INV-THREAD-4/8`/`INV-TOOL-1` 覆盖并在 roadmap 勾选。）
- **Q-THREAD-2**：除客户端 `wake=false`、定时器、webhook、子线程结果外，内核还有哪些内置非唤醒 inbox 消息来源？
- **Q-THREAD-3**：M2 前台工具调用无隐式等待超时（显式 `wait` 支持 `timeout_ms`）、支持转后台；M4 真实 subagent 工具的默认/超时/嵌套深度配置留 M4 定义（fork 上下文按完整已确定历史复制，包含已完成的上下文压缩摘要；M2 无压缩实现）。
- **Q-THREAD-4**：v0 之后是否需要 Thread pause/resume/archive 状态、物理清理与空闲判定条件是什么？
