# 记忆存储与维护

状态：accepted（2026-12-29）

## 范围

负责：记忆子系统在 `agos-bot` 中的归属与依赖边界、记忆命名空间与 Bot 间隔离、文件式 Markdown 记忆存储与直接读写模型、记忆工具权限、唯一 maintainer 与写入路径、记忆修订号与变更同步（`MemoryChangeBlock`）、memory 与 Thread 的 hook 边界。

不负责：索引与检索流程（见 `memory-retrieval.md`）、事件日志/存储引擎与恢复（见 [`persistence.md`](persistence.md)、[`kernel.md`](kernel.md)）、Thread 生命周期/唤醒顺序/hook 机制本体（见 [`threads.md`](threads.md)）、模型协议投影（见 [`models.md`](models.md)）、具体文件格式与整理策略（待定问题）。

## 归属与持久化模型

- 记忆子系统位于 **`agos-bot` 包内的 `memory` 模块**（`store`/`retrieval`/`maintainer`/`hooks` 等子模块）；`agos-bot` 与 `agos-thread` 平级并单向依赖 `agos-thread`，`agos-thread` 不依赖 `agos-bot`、不认识 memory 术语或存储。不存在独立 `agos-memory` crate。**M2 状态**：WP-S5 只落地最小 `agos-bot` 包与 `crates/agos-bot/src/memory/` 边界占位（`files`/`paths`/`hooks`/`maintainer` 文档与 `TODO(M3)` 标记、Bot 删除后命名空间不可访问的状态 gate），不提供记忆工具、文件读写、hooks、唯一 maintainer、修订号或命名空间访问；以上实际行为全部留待 M3 在此包内实现。
- 记忆由 L1 `agos-bot` 构造 `ContextHook`/`ToolHook`/`LifecycleHook`（记忆变更同步、事前检索注入、记忆读写/检索工具定义）并经 kernel 公开注入 API 按固定顺序注册到 Thread，Thread 只把它们当通用 hook/工具使用；kernel 实现通用 `HookHost` 并注入 hooks，不依赖具体 memory 实现。
- **持久化直接使用普通文件**：每个 Bot 拥有一个专属记忆目录（真实路径不是公开接口），记忆是若干普通 Markdown 文本文件；`agos-bot` 的 memory 模块**直接以文件系统 API 读取/写入这些文件**，不依赖 `agos-storage`、事件日志或事务性持久化端口。记忆文件本身是记忆内容的事实来源；存储/事件日志只可能保留 best-effort 审计扩展事件（如 `memory.*` domain 事件），恢复不从事件日志重建记忆文件。
- **参考实现事实（Orca，2026-12-29 本机只读调研）**：Orca 的 Bot home 为 `~/.orca/bots/<bot>/`，创建时以独占方式写入 `SOUL.md`/`MEMORY.md` 并创建 `memory/` 目录；`MEMORY.md` 是普通 Markdown 事实索引（一行一条、新事实在前、建议约 60 行，读取时约 200 行上限），细节放 `memory/<topic>.md`，移除/过期事实归档到 `memory/archive.md`，状态/进度类内容放 `memory/journal/`；`orca bot memory forget --fact` 直接改 `MEMORY.md` 并移除对应行；Orca 读取文件内容与外部变更提示注入对话上下文（检测到聊天外修改时注入当前文件文本/变更提示）；定时 tidy-up 由模型回复结构化变更，Orca 解析并校验后**由 Orca 自己写入文件**（模型不允许直接编辑文件；限制行数/变更比例/主题名，保留日期与来源标记，归档替换行）。全程由普通文件承载记忆读写。Agos M3 可借鉴此文件式、直接读写、变更检测与受控整理模式，并保留 Agos 的 Bot 隔离、唯一 maintainer、修订号/变更块语义；具体目录/schema 见 Q-MEM-1。
- 文件写入的并发与崩溃一致性由 `agos-bot` memory 模块负责（单 maintainer 串行写，其他 Thread 只读）；具体原子写/重命名/元数据格式见 Q-MEM-8 与 Q-MEM-1。

## 定位与隔离

- 每个 Bot 拥有一个独享的**逻辑记忆命名空间**（memory namespace）：
  - Bot 只能通过内核/`agos-bot` 提供的记忆工具或系统调用访问自己的记忆；按调用者 Bot 身份强制校验，路径永远不暴露真实磁盘位置。
  - 一个 Bot 的记忆不得通过内核接口被另一个 Bot 读取或修改；隔离是**逻辑隔离**，不依赖调用方自觉。
  - v0 不限制 MCP 等工具权限，不提供沙箱、加密或防本机其他进程读盘的物理隔离。磁盘目录布局只是实现细节。
  - 记忆与 Bot 普通工作区是两套存储；工作区可交给工具使用，记忆目录不可直接交给普通工具使用。
  - Bot 删除后其记忆命名空间不可再访问（`agos-bot` 拒绝访问；物理文件清理推迟），事件日志/审计保留 tombstone。
- **INV-MEM-1**：内核记忆接口必须以调用方 Bot 身份确定命名空间，跨 Bot 访问必须被拒绝。
- **INV-MEM-2**：记忆磁盘路径不得作为公开 API 暴露给调用方。

## 记忆格式

- Memory namespace 是一个**文件夹**，由若干 Markdown **文本文件**组成；只允许文本文件，写入时校验。
- 起始约定参考 Orca：Bot 记忆目录包含 `MEMORY.md` 索引与 `memory/` 主题目录（`memory/<topic>.md`）；具体文件元数据、命名约定、归档/日志子目录与索引页属于 Q-MEM-1。
- Bot 在后台整理自己的 memory 文件夹，使其长期保持可维护、可检索；整理只通过受控文件操作/维护流程，不绕过 `agos-bot`。
- 检索索引从记忆文件派生，索引不是事实来源；详见 [`memory-retrieval.md`](memory-retrieval.md)。

## 记忆工具与写权限

- `agos-bot` 向 Thread 暴露受 Bot 身份约束的记忆工具（作为 `ToolHook` 定义注入），至少支持：读取、列出、检索、编辑/写入；工具实现直接操作记忆文件。
- 每个 Bot 有且只有一个 **memory maintainer thread**。它是记忆中唯一的写者，拥有写权限；该 Bot 的其他 Thread 对记忆只有只读权限。Maintainer 由 Bot 拥有、随 Bot 生命周期存在且不可独立删除，见 [`threads.md`](threads.md)。
- Maintainer 本身也是长期运行的 Thread，拥有自己的工作上下文、会被压缩；它能看到并检索记忆。它不能依赖自己的上下文记住“已经处理过什么”，处理状态必须以持久任务与记忆文件为准。
- 其他 Thread 可在推理中主动调用只读记忆工具检索；事前检索流程另见 [`memory-retrieval.md`](memory-retrieval.md)。
- **INV-MEM-3**：每个 Bot 必须恰好有一个 memory maintainer，并且只有它能修改该 Bot 的记忆。
- **INV-MEM-4**：记忆文件仅允许文本格式；二进制或非文本内容不得写入记忆命名空间。

## 写入路径与修订号

记忆内容的事实来源是 Bot 的记忆文件；Thread 原始事件/transcript 是提取与审计的输入，不是记忆文件的存储后端。写入记忆有三类任务，统一进入该 Bot 的 maintainer 持久任务队列并由唯一 maintainer 串行执行：

1. **逐轮增量提取**：每轮对话结束后 fork 当前 trace，提取值得长期保留的内容，产出对记忆文件的 edit。Trace 是输入，不修改主 Thread 历史。
2. **定期重提取**：定期从原始 transcript 重新提取，修正漏提取与错误，产出对现有条目的 edit/merge/supersede 而非只追加；记录每段原始事件的提取水位与策略版本，避免重复扫描；相同输入重复处理幂等。
3. **空闲整理**：Bot 空闲时（v0 由定时/空闲消息触发）由 maintainer 在后台整理 memory 文件夹，合并、去重、修正结构，保证长期可维护（可参考 Orca tidy-up：模型产出变更意图、由 `agos-bot` 校验并写文件）。

规则：

- 记忆编辑必须使用 edit 类工具/结构化操作，由 `agos-bot` memory 模块校验后直接写文件；不得绕过模块/维护者规则直接写磁盘。
- 每次写入在 `agos-bot` memory 模块内完成并原子推进该 Bot 的**记忆修订号**（memory revision），同时保留足以计算任意两个修订号间差异的变更历史；修订号、变更历史与内容均由普通文件/元数据维护（不依赖 storage 或事件日志）；写入失败不得使修订号/差异历史与文件内容不一致（文件级一致性由 memory 模块负责，具体策略见 Q-MEM-8）。
- 每次写入记录来源（哪个 Thread、哪个事件区间、哪次提取）到记忆模块的文件/变更历史（或 best-effort 领域审计事件），供审计与重提取。
- 派生记忆与用户手工写入/置顶条目必须可区分；重提取不得覆盖或删除用户侧条目。
- 并发写冲突由唯一 maintainer 单写者串行队列消除，不引入多写者锁协议。

## 变更同步（Memory change sync）

记忆变更采用 **level-triggered** 同步，不做 per-change 广播：

- 取消“每次记忆变更向该 Bot 内每个 Thread 的 inbox 投递通知”的设计；不得按变更次数向 Thread 堆积通知消息或块。
- 每个 Thread 只持久化一个游标字段 **`last_memory_revision`**（名称固定；由 Thread 状态/事件异步尽力持久化，见 [`persistence.md`](persistence.md)）。记忆写入推进 Bot 记忆修订号并保留足以计算 diff 的变更历史；不维护每 Thread 的待消费变更消息队列。
- 每次唤醒时，在内核执行事前检索 fork 与主模型工作**之前**（完整唤醒顺序见 [`threads.md`](threads.md)）：`ContextHook::on_wake_sync` 比较 `thread.last_memory_revision` 与当前 Bot 记忆修订号。若落后，就在当下计算两者之间的 diff，在 Thread 尾部追加**恰好一个** `MemoryChangeBlock`，并在同一 Thread 事件批次/状态转换中把 `thread.last_memory_revision` 推进到当前修订号。若没有落后，则不产生块。该检查发生在触发消息与事前检索之前，因此 fork 出的检索快照包含这个 `MemoryChangeBlock`，检索模型可知道记忆文件已变化。
- `MemoryChangeBlock` 是持久且不可变的（保证前缀缓存前缀稳定）；不得包含完整记忆正文或物理磁盘路径，只使用逻辑引用（logical refs）。
- 块内容按变更规模做三档降级，阈值可配置：
  1. **小规模**：详细 diff 条目（`added`/`updated`/`superseded`/`merged`/`removed` + 逻辑引用 + 摘要）；
  2. **较大规模**：变更文件列表（逻辑路径 + 摘要）；
  3. **过多或无法安全 diff**：单条失效通知，说明此前同步的记忆可能已过期，应重新读取当前记忆索引/检索。
- 无论采用哪一档（包括失效通知），`last_memory_revision` 必须推进到当前修订号；块一旦追加即不可变。变更块与游标推进随 Thread 事件批次发布给 storage 异步尽力持久化；若该批尾部丢失，重启按旧游标重新计算并在下次唤醒追加（不重复追加已持久块）。
- 不活跃的 Thread 不产生、也不累积逐变更通知；它只在下次被唤醒时按当前修订号做一次同步。

**INV-MEM-5**：记忆写入由 `agos-bot` memory 模块完成并推进 Bot 记忆修订号、保留足以计算任意两个修订号间 diff 的变更历史；修订号与变更历史由普通文件/元数据维护，不依赖 storage 或事件日志；记忆变更同步不得为每个 Thread 逐变更入队 inbox 消息或块。

**INV-MEM-6**：每个 Thread 只持久化 `last_memory_revision`；每次唤醒在事前检索 fork 前若落后，必须在该 Thread 事件批次内原子追加恰好一个 `MemoryChangeBlock` 并把游标推进到当前修订号；未落后时不产生块，不活跃 Thread 不得累积逐变更通知。

## 约束

- **INV-MEM-7**：重提取或整理产生的写入必须保留 provenance，并支持对现有条目的更新、合并与标记失效，禁止仅追加导致重复膨胀。
- **INV-MEM-8**：用户手工写入/置顶的记忆条目不得被自动提取或重提取覆盖、删除。
- **INV-MEM-9**：`MemoryChangeBlock` 必须携带来源与修订区间，不得包含完整记忆正文或物理磁盘路径；三档降级后游标仍必须推进。

## 待定问题

- **Q-MEM-1**：记忆文件的具体元数据 schema（ID、来源、时间、状态、标签）、目录组织（`MEMORY.md`/`memory/<topic>.md`/`memory/archive.md`/`memory/journal/` 等）与索引页格式。
- **Q-MEM-2**：提取/重提取的水位与策略版本如何存储、由谁更新（文件元数据/变更历史文件/维护任务记录）。
- **Q-MEM-3**：edit 的幂等与语义等价判定放在 `agos-bot` memory 模块还是 maintainer 提示词层？如何避免等价改写产生无意义同步块？
- **Q-MEM-4**：记忆条目的显式删除/撤回（错误记忆、用户要求删除）需要什么机制，是否做 tombstone/归档。
- **Q-MEM-5**：空闲整理的触发策略与频率；“空闲”的具体判定。
- **Q-MEM-6**：逐轮提取、每日整理、定期重提取的任务优先级与抢占规则（与 scheduler 协同）。
- **Q-MEM-7**：`MemoryChangeBlock` 三档降级的阈值与配置默认值。
- **Q-MEM-8**：记忆文件写入的并发与崩溃一致性策略（临时文件+重命名、fsync、目录锁、修订号元数据落盘顺序）以及是否/如何保留审计扩展事件。
