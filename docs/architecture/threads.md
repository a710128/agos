# Thread、消息与上下文

状态：accepted（2026-12-28）

## 范围

负责：Bot / Thread / Subthread 对象模型、生命周期与所有权级联、M1 领域与上下文基线、统一消息与唤醒顺序、持久 inbox 规则、内部 thread 金标准格式与内容块、上下文装配与压缩。

不负责：记忆内容、修订号与写入（见 `memory-store.md`）、检索注入流程（见 `memory-retrieval.md`）、调度算法（见 `scheduler.md`）、模型协议转换（见 `models.md`）、协议传输与 wire schema（见 `protocol.md`）。

## 对象模型与生命周期

- **Bot**：身份、记忆边界、并发配额与 Thread 树的拥有者。生命周期由人类/客户端驱动，v0 只包含创建与删除，没有 suspend/archive 状态。
- **Thread**：Bot 内长期存在的执行单元，拥有私有工作上下文和一个持久 inbox。运行生命周期只包含 **Active** 与 **Terminated**；等待、可运行、运行模型、运行工具、等待子线程等是调度器派生的运行阶段（见 [`scheduler.md`](scheduler.md)），不是独立的 Thread 生命周期状态。v0 没有 Thread suspend/archive。
- **Subthread**：由某个 Thread 创建并归其管理的 Thread。任何 Thread 都可以创建、管理自己的 Subthread。
- **Memory maintainer**：每个 Bot 有且只有一个 role 为 Maintainer 的 Thread，由 Bot 拥有，不能独立删除，随 Bot 生命周期创建与删除；Bot 创建时原子创建该 Thread。维护线程的写权限见 [`memory-store.md`](memory-store.md)。分阶段实现见 [`roadmap.md`](../roadmap.md)：M1 的 Bot 创建只追加 `bot.created`、不创建 maintainer Thread，原子创建在 M3 与记忆子系统一起实现；最终不变量不变。
- **所有权**：用户/客户端从 Bot 创建的 Thread（含根 Thread 与 maintainer）归该 Bot 所有；由 AI/系统从已有 Thread 创建的子线程（Subthread）归其父 Thread 所有。拥有者被删除或终止时，必须递归终止/删除其拥有的全部 Thread，不得留下孤儿。
- **终止与删除**：Thread 终止是持久操作，级联到其拥有的后代，并在事件日志中留下 tombstone；历史只读保留在事件日志中。向 `Terminated` Thread 发送消息必须返回不可重试的 conflict 错误。Bot 删除级联其全部 Thread（含 maintainer、根 Thread、子线程与临时检索线程）；记忆命名空间随后不可访问，事件日志保留 tombstone/审计记录，物理清理推迟。详见 [`persistence.md`](persistence.md) 的事件类型。
- 临时检索/提取 Subthread 归父 Thread 所有且是短生命周期的：在结果返回、失败或超时后自动终止，其 trace 单独保存而不进入主 Thread 上下文。
- Bot 内的所有 Thread 共享该 Bot 的长期记忆；Thread 之间的工作上下文互不共享，见 [`memory-store.md`](memory-store.md)。
- 领域 ID 为不透明字符串，格式为带前缀的 UUIDv7：`bot_`（BotId）、`thr_`（ThreadId）、`msg_`（MessageId）、`turn_`（TurnId）、`sub_`（SubthreadId）。连接级订阅标识使用 `subscription_` 前缀，不是领域对象 ID，见 [`protocol.md`](protocol.md)。ID 生成与时间获取必须可注入，以保证测试确定性。

## 消息与触发

所有能让 Thread 工作的事情都统一为 **Message** 投递到 inbox，包括：客户端用户消息（可带 `wake = false`）、定时器、webhook、子线程结果以及其他内核内置非唤醒消息。记忆变更不通过 inbox 广播，而是按修订号在 Thread 唤醒时 level-triggered 同步，见 [`memory-store.md`](memory-store.md)。

每条 Message 至少包含：

- 唯一 ID、目标 Thread、来源类型与来源标识；
- 内容载荷，使用内部消息内容块表示；
- `wake` 标志：为 true 时，投递后使目标 Thread 进入可运行状态；为 false 时只入持久 inbox，不唤醒，等该 Thread 下次被唤醒时按序消费；
- 去重键与创建时间。

语义规则：

- 用户消息、定时器、webhook、子线程结果默认 `wake = true`。
- 客户端可以显式发送 `wake = false` 的消息，只入持久 inbox 不唤醒（协议参数见 [`protocol.md`](protocol.md) 的「方法」）。
- inbox 必须持久化；未消费消息在崩溃恢复后仍可重放，见 [`persistence.md`](persistence.md)。

## 唤醒顺序

每次唤醒在主模型调用前按以下顺序执行；M1 只包含其中已有能力的子集，见「M1 领域与上下文基线」：

1. **记忆变更同步**：内核比较 `thread.last_memory_revision` 与当前 Bot 记忆修订号；落后时计算差异并在 Thread 尾部追加恰好一个 `MemoryChangeBlock`，原子推进 `last_memory_revision`；无落后时不产生块。规则与三档降级见 [`memory-store.md`](memory-store.md)。
2. **追加/消费触发消息**：按序追加本轮消费的 inbox 消息批次。多条用户消息必须保持为独立、有序的 canonical 消息，禁止合并正文。
3. **事前检索 fork**：对该 Thread 当前上下文做只读快照并启动临时检索 Subthread；快照必须包含本轮的 `MemoryChangeBlock` 与触发消息，见 [`memory-retrieval.md`](memory-retrieval.md)。
4. **注入记忆上下文**：在触发消息批次之后追加整合后的 `memory_context` 块；批次内各项按消息/块顺序合并，无相关内容时不追加。
5. **主模型调用**：以上步骤完成后才进行主 Thread 模型推理。

顺序约束的目的：记忆同步必须发生在事前检索 fork 之前，使检索模型知道记忆文件已变化；动态记忆块追加在 Thread 尾部，不注入 system prompt 顶部。

## M1 领域与上下文基线

- 最小领域对象为 Bot、Thread、Message、ContentBlock。M1 仅支持 **Text** 内容块；后续内容块类型以加性方式扩展。
- 每个内容块必须携带 `provenance`，每条 Message 必须携带 `source`（见下方「内部 thread 金标准格式」）。
- M1 一次模型请求的上下文只包含：已提交的 Thread 历史消息，加上本次唤醒轮次消费的 inbox 消息批次。
- M1 不注入隐藏的系统提示词、滚动摘要、记忆变更块、记忆上下文块或工具定义，也不存在工具调用循环；唤醒顺序中依赖记忆的步骤在 M1 为 no-op。
- 一次唤醒轮次按序消费 inbox 中所有待消费消息，直到并包含触发本次唤醒的那条消息；多条用户消息保持独立有序。
- M1 允许对同一 Thread 顺序发送消息，但不允许同一 Thread 并发轮次。
- M1 仅实现 Bot/Thread 的创建与查询，生命周期控制方法与级联不属于 M1，见 [`protocol.md`](protocol.md) 与 [`roadmap.md`](../roadmap.md)。

## Subthread 生命周期

- Thread 可以创建 Subthread，并选择让其继承父上下文快照（fork）或以全新上下文启动。
- 父 Thread 可以向子线程发送消息、等待结果、终止子线程。
- Subthread 的结果作为一条 Message 投递回父 Thread。
- 子线程归创建它的父 Thread 所有；父 Thread 终止/删除时递归终止/删除其全部后代，见约束 `INV-THREAD-6`。
- 每个 Bot 可同时活跃的 Subthread 数量受配额与准入控制限制，防止递归创建失控，见 [`scheduler.md`](scheduler.md)。
- 父 Thread 等待某子线程结果时，该子线程继承父 Thread 的调度优先级。
- 临时检索/提取 Subthread 的具体权限、trace 隔离与自动终止规则见 [`memory-retrieval.md`](memory-retrieval.md)。

## 内部 thread 金标准格式

Agos 必须在内部维护自己的 **canonical thread store**，作为消息与上下文的唯一存储格式：

- 与任何模型供应商的请求/响应协议无关；调用模型时由 ModelDriver 负责转换，见 [`models.md`](models.md)。
- 支持显式的内容块类型，至少包括：文本、模型工具调用、工具结果、**`memory_context` 记忆上下文块**、**`MemoryChangeBlock` 记忆变更块**、系统注记。类型可扩展，新增类型不要求所有模型协议原生支持，由转换层决定如何投影；M1 只使用文本块。
- 每个内容块必须保留 `provenance` 与写入者（用户、客户端、模型、工具、记忆子系统、定时器等），每条 Message 必须保留 `source`；系统注入的块不得伪装成用户消息。
- `MemoryChangeBlock` 与 `memory_context` 是追加到 Thread 尾部的持久、不可变内容块；不得包含完整记忆正文或物理磁盘路径。`MemoryChangeBlock` 的降级规则见 [`memory-store.md`](memory-store.md)，`memory_context` 的内容与预算见 [`memory-retrieval.md`](memory-retrieval.md)。
- 稳定的记忆索引/系统说明可以像 `AGENTS.md` 一样放在 system prompt；其内容变化时接受 KV cache 前缀失效。动态 `MemoryChangeBlock` 与 `memory_context` 始终追加在 Thread 尾部，禁止注入 system prompt 顶部。
- 模型调用、工具结果、压缩摘要、检索 trace 等都以事件/记录形式追加，不修改已有历史记录。
- Canonical thread history 是 append-only 的；先前已提交前缀的投影必须保持字节/token 稳定，只有显式上下文压缩才允许改变旧前缀，见 `INV-THREAD-8`。

## 上下文装配与压缩

- 一次模型请求的上下文由内核从 canonical thread store 装配：常驻系统说明与约束、当前目标、滚动摘要、最近消息、待消费的 inbox 消息、按需插入的记忆块等（M1 仅使用「M1 领域与上下文基线」所述子集）。动态记忆块始终在 Thread 尾部。
- Thread 是长期存在的；当装配后的上下文超过配置阈值时必须压缩。
- **压缩是有损视图操作，不是删除**：被压缩掉的原始记录仍完整保留在 thread store / 事件日志中；压缩结果（摘要及版本信息）作为新记录保存，可据此重建或重新压缩。显式压缩是唯一允许改变旧前缀投影的操作。
- 压缩前必须确保即将移出上下文的片段已完成记忆提取提交（见 [`memory-store.md`](memory-store.md)），避免压缩变成不可恢复的遗忘。
- 恢复 Thread 时必须使用持久化的压缩结果，不得因重新装配而重复触发压缩。
- 具体保留结构、摘要策略与阈值由实现配置决定，属于待定问题。

## 约束

- **INV-THREAD-1**：任何模型协议格式只出现在 ModelDriver 边界内，内核其他部分只读写内部 thread 格式。
- **INV-THREAD-2**：系统注入内容（`memory_context`、`MemoryChangeBlock`、定时器、子线程结果、系统注记）在内部格式中保留明确 `source`/`provenance`。ModelDriver 在目标协议要求时可以把记忆块投影到当前用户角色消息或请求中（例如 OpenCode 风格），但必须使用显式且稳定的 `<agos_memory_context>` 风格标记并保留 provenance，不得修改持久化的用户原始文本或更早轮次，渲染必须确定。
- **INV-THREAD-3**：不唤醒的消息不得仅因入队而触发模型调用。
- **INV-THREAD-4**：上下文压缩不得丢失原始记录；原始事件日志是恢复依据。
- **INV-THREAD-5**：等待子线程结果时，子线程必须继承父 Thread 的调度优先级。
- **INV-THREAD-6**：拥有者终止或删除时必须递归终止/删除其拥有的全部 Thread（含根、maintainer、子线程与临时检索/提取线程），不得留下孤儿；级联持久记录于事件日志。
- **INV-THREAD-7**：每个内容块必须携带 `provenance`，每条 Message 必须携带 `source`；M1 仅允许文本内容块。
- **INV-THREAD-8**：canonical thread history 必须 append-only；先前已提交前缀的模型投影必须保持字节/token 稳定，只有显式上下文压缩可以改变旧前缀。
- **INV-THREAD-9**：Thread 终止必须持久化 tombstone 并级联拥有的后代；向 `Terminated` Thread 发送消息必须返回不可重试的 conflict，历史保持只读可读。

## 待定问题

- **Q-THREAD-1**：默认压缩结构与触发阈值如何确定？是否需要固定保留最近 N 轮与置顶块？
- **Q-THREAD-2**：除客户端 `wake = false`、定时器、webhook、子线程结果外，内核还有哪些内置非唤醒 inbox 消息来源？
- **Q-THREAD-3**：Subthread 的 fork 上下文是否包含父线程的压缩摘要？非检索类子线程等待超时后如何处理？
- **Q-THREAD-4**：v0 之后是否需要 Thread pause/resume/archive 状态，以及空闲判定条件是什么？
