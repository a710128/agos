# Thread、消息与上下文

状态：accepted（2026-12-28）

## 范围

负责：Bot / Thread / Subthread 对象模型、M1 领域与上下文基线、统一消息与唤醒语义、持久 inbox 规则、内部 thread 金标准格式、上下文装配与压缩。

不负责：记忆内容与写入（见 `memory-store.md`）、检索注入流程（见 `memory-retrieval.md`）、调度算法（见 `scheduler.md`）、模型协议转换（见 `models.md`）、协议传输与 wire schema（见 `protocol.md`）。

## 对象模型

- **Bot**：身份、记忆边界、并发配额与 Thread 树的拥有者。
- **Thread**：Bot 内长期存在的执行单元，拥有私有工作上下文和一个持久 inbox。Thread 可以被挂起、等待、恢复和终止。
- **Subthread**：由某个 Thread 创建并归其管理的 Thread。任何 Thread 都可以创建、管理自己的 Subthread。
- Bot 内的所有 Thread 共享该 Bot 的长期记忆；Thread 之间的工作上下文互不共享，见 [`memory-store.md`](memory-store.md)。
- 领域 ID 为不透明字符串，格式为带前缀的 UUIDv7（`bot_`、`thr_`、`msg_`、`turn_`、`sub_`）。ID 生成与时间获取必须可注入，以保证测试确定性。

## 消息与触发

所有能让 Thread 工作的事情都统一为 **Message** 投递到 inbox，包括：客户端用户消息、inbox 变更通知、定时器、webhook、子线程结果、记忆变更广播。

每条 Message 至少包含：

- 唯一 ID、目标 Thread、来源类型与来源标识；
- 内容载荷，使用内部消息内容块表示；
- `wake` 标志：为 true 时，投递后使目标 Thread 进入可运行状态；为 false 时只入持久 inbox，不唤醒，等该 Thread 下次被唤醒时按序消费；
- 去重键与创建时间。

语义规则：

- 用户消息、定时器、webhook、子线程结果默认 `wake = true`。
- 客户端可以显式发送 `wake = false` 的消息，只入持久 inbox 不唤醒（协议参数见 [`protocol.md`](protocol.md) 的「方法」）。
- **记忆变更广播默认 `wake = false`**，避免记忆更新唤醒所有空闲 Thread、耗尽并发槽。
- inbox 必须持久化；未消费消息在崩溃恢复后仍可重放，见 [`persistence.md`](persistence.md)。

## M1 领域与上下文基线

- 最小领域对象为 Bot、Thread、Message、ContentBlock。M1 仅支持 **Text** 内容块；后续内容块类型以加性方式扩展。
- 每个内容块必须携带 `provenance`，每条 Message 必须携带 `source`（见下方「内部 thread 金标准格式」）。
- M1 一次模型请求的上下文只包含：已提交的 Thread 历史消息，加上本次唤醒轮次消费的 inbox 消息批次。
- M1 不注入隐藏的系统提示词、滚动摘要、记忆上下文块或工具定义，也不存在工具调用循环。
- 一次唤醒轮次按序消费 inbox 中所有待消费消息，直到并包含触发本次唤醒的那条消息。
- M1 允许对同一 Thread 顺序发送消息，但不允许同一 Thread 并发轮次。
- 完整的上下文装配、压缩、记忆上下文块与工具循环在后续里程碑实现；v0 完成要求见 [`roadmap.md`](../roadmap.md) 的「M1 范围与验收」。

## Subthread 生命周期

- Thread 可以创建 Subthread，并选择让其继承父上下文快照（fork）或以全新上下文启动。
- 父 Thread 可以向子线程发送消息、等待结果、终止子线程。
- Subthread 的结果作为一条 Message 投递回父 Thread。
- Subthread 从属于创建它的 Thread；v0 中父 Thread 终止时级联终止其 Subthread。
- 每个 Bot 可同时活跃的 Subthread 数量受配额与准入控制限制，防止递归创建失控，见 [`scheduler.md`](scheduler.md)。
- 父 Thread 等待某子线程结果时，该子线程继承父 Thread 的调度优先级。

## 内部 thread 金标准格式

Agos 必须在内部维护自己的 **canonical thread store**，作为消息与上下文的唯一存储格式：

- 与任何模型供应商的请求/响应协议无关；调用模型时由 ModelDriver 负责转换，见 [`models.md`](models.md)。
- 支持显式的内容块类型，至少包括：文本、模型工具调用、工具结果、**记忆上下文块**、系统注记。类型可扩展，新增类型不要求所有模型协议原生支持，由转换层决定如何投影；M1 只使用文本块。
- 每个内容块必须保留 `provenance` 与写入者（用户、客户端、模型、工具、记忆子系统、定时器等），每条 Message 必须保留 `source`；系统注入的块不得伪装成用户消息。
- 模型调用、工具结果、压缩摘要、检索 trace 等都以事件/记录形式追加，不修改已有历史记录。

**INV-THREAD-1**：任何模型协议格式只出现在 ModelDriver 边界内，内核其他部分只读写内部 thread 格式。

**INV-THREAD-2**：系统注入内容（记忆上下文、广播、定时器、子线程结果）在内部格式中保留明确来源，转换到模型协议时不能变成用户角色发言。

**INV-THREAD-7**：每个内容块必须携带 `provenance`，每条 Message 必须携带 `source`；M1 仅允许文本内容块。

## 上下文装配与压缩

- 一次模型请求的上下文由内核从 canonical thread store 装配：常驻系统说明与约束、当前目标、滚动摘要、最近消息、待消费的 inbox 消息、按需插入的记忆上下文块等（M1 仅使用「M1 领域与上下文基线」所述子集）。
- Thread 是长期存在的；当装配后的上下文超过配置阈值时必须压缩。
- **压缩是有损视图操作，不是删除**：被压缩掉的原始记录仍完整保留在 thread store / 事件日志中；压缩结果（摘要及版本信息）作为新记录保存，可据此重建或重新压缩。
- 压缩前必须确保即将移出上下文的片段已完成记忆提取提交（见 [`memory-store.md`](memory-store.md)），避免压缩变成不可恢复的遗忘。
- 恢复 Thread 时必须使用持久化的压缩结果，不得因重新装配而重复触发压缩。
- 具体保留结构、摘要策略与阈值由实现配置决定，属于待定问题。

## 约束

- **INV-THREAD-3**：不唤醒的消息不得仅因入队而触发模型调用。
- **INV-THREAD-4**：上下文压缩不得丢失原始记录；原始事件日志是恢复依据。
- **INV-THREAD-5**：等待子线程结果时，子线程必须继承父 Thread 的调度优先级。
- **INV-THREAD-6**：父 Thread 终止时，其子线程必须被终止，不留下无主执行者。

## 待定问题

- **Q-THREAD-1**：默认压缩结构与触发阈值如何确定？是否需要固定保留最近 N 轮与置顶块？
- **Q-THREAD-2**：inbox 变更通知除记忆广播外，还有哪些内置来源？
- **Q-THREAD-3**：Subthread 的 fork 上下文是否包含父线程的压缩摘要？等待子线程结果超时后如何处理？
- **Q-THREAD-4**：Thread 挂起/恢复与空闲的判定条件。
