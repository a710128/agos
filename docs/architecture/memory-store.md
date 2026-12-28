# 记忆存储与维护

状态：accepted（2026-12-28）

## 范围

负责：记忆命名空间与 Bot 间隔离、Markdown 记忆文件、记忆工具权限、唯一 maintainer 与写入路径、记忆修订号与变更同步（`MemoryChangeBlock`）。

不负责：索引与检索流程（见 `memory-retrieval.md`）、持久化底层与事件信封（见 `persistence.md`）、Thread 生命周期与唤醒顺序（见 `threads.md`）、事后校验（暂无）。

## 定位与隔离

记忆是内核中的一个独立子系统。每个 Bot 拥有一个独享的**逻辑记忆命名空间**（memory namespace）：

- Bot 只能通过内核提供的记忆工具/系统调用访问自己的记忆；内核按调用者 Bot 身份强制校验，路径永远不暴露真实磁盘位置。
- 一个 Bot 的记忆不得通过内核接口被另一个 Bot 读取或修改；这里的隔离是**逻辑隔离**，不依赖调用方自觉。
- v0 不限制 MCP 等工具的权限，不提供沙箱、加密或防本机其他进程读盘的物理隔离。磁盘上的目录布局只是实现细节，不属于对外接口。
- 记忆与 Bot 的普通工作区是两套存储；工作区可以交给工具使用，记忆目录不可以直接交给普通工具使用。
- Bot 删除后其记忆命名空间不可再访问；事件日志保留 tombstone/审计记录，物理清理推迟。

**INV-MEM-1**：内核记忆接口必须以调用方 Bot 身份确定命名空间，跨 Bot 访问必须被拒绝。

**INV-MEM-2**：记忆磁盘路径不得作为公开 API 暴露给调用方。

## 记忆格式

- Memory namespace 是一个**文件夹**，由若干 Markdown **文本文件**组成；只允许文本文件，内核在写入时校验。
- Bot 在后台整理自己的 memory 文件夹，使其长期保持可维护、可检索。
- 内核从记忆文件夹派生检索索引，索引不是事实来源；详见 [`memory-retrieval.md`](memory-retrieval.md)。
- 记忆文件元数据格式、命名约定与索引文件（如人工维护的目录页）属于待定问题。

## 记忆工具与写权限

- 内核向 Thread 暴露受 Bot 身份约束的记忆工具，至少支持：读取、列出、检索、编辑/写入。
- 每个 Bot 有且只有一个 **memory maintainer thread**。它是记忆中唯一的写者，拥有写权限；该 Bot 的其他 Thread 对记忆只有只读权限。Maintainer 由 Bot 拥有、随 Bot 生命周期存在且不可独立删除，见 [`threads.md`](threads.md)。
- Maintainer 本身也是长期运行的 Thread，拥有自己的工作上下文、会被压缩；它能看到并检索记忆。它不能依赖自己的上下文记住“已经处理过什么”，处理状态必须以持久任务与记忆文件为准。
- 其他 Thread 可以在推理中主动调用只读记忆工具检索；事前检索流程另见 [`memory-retrieval.md`](memory-retrieval.md)。

**INV-MEM-3**：每个 Bot 必须恰好有一个 memory maintainer，并且只有它能修改该 Bot 的记忆。

**INV-MEM-4**：记忆文件仅允许文本格式；二进制或非文本内容不得写入记忆命名空间。

## 写入路径与修订号

记忆的唯一事实来源是 Bot 的原始事件/transcript；记忆文件是从中派生的可整理视图。写入记忆有三类任务，统一进入该 Bot 的 maintainer 持久任务队列并由唯一 maintainer 串行执行：

1. **逐轮增量提取**：每轮对话结束后 fork 当前 trace，提取值得长期保留的内容，产出对记忆文件的 edit。Trace 是输入，不应修改主 Thread 的历史。
2. **定期重提取**：定期从原始 transcript 重新提取，修正漏提取与错误，产出针对现有条目的 edit / merge / supersede，而不是只追加。必须记录每段原始事件的提取水位与策略版本，避免重复扫描；相同输入重复处理必须幂等。
3. **空闲整理**：Bot 空闲时（v0 由定时/空闲消息触发）由 maintainer 在后台线程整理 memory 文件夹，合并、去重、修正结构，保证长期可维护。

规则：

- 记忆编辑必须使用 edit 类工具/结构化操作，不得绕过内核直接写磁盘。
- 每次写入在 commit 成功时原子推进该 Bot 的**记忆修订号**（memory revision），并保留足以计算任意两个修订号之间差异的变更历史；禁止在 commit 前对外可见。
- 每次写入记录来源（哪个 Thread、哪个事件区间、哪次提取）到事件日志，见 [`persistence.md`](persistence.md)。
- 派生记忆与用户手工写入/置顶的条目必须可区分；重提取不得覆盖或删除用户侧条目。
- 并发写冲突由单写者串行队列消除，不引入多写者锁协议。

## 变更同步（Memory change sync）

记忆变更采用 **level-triggered** 同步，不做 per-change 广播：

- 取消“每次记忆变更向该 Bot 内每个 Thread 的 inbox 投递一条通知”的设计；不得按变更次数向 Thread 堆积通知消息或块。
- 每个 Thread 只持久化一个游标字段 **`last_memory_revision`**（名称固定）。记忆 commit 推进 Bot 记忆修订号并保留足以计算 diff 的变更历史；不维护每 Thread 的待消费变更消息队列。
- 每次唤醒时，在内核执行事前检索 fork 与主模型工作**之前**（完整唤醒顺序见 [`threads.md`](threads.md)）：内核比较 `thread.last_memory_revision` 与当前 Bot 记忆修订号。若落后，就在当下计算两者之间的 diff，在 Thread 尾部追加**恰好一个** `MemoryChangeBlock`，并原子地把 `thread.last_memory_revision` 推进到当前修订号。若没有落后，则不产生块。该检查发生在触发消息与事前检索之前，因此 fork 出的检索快照包含这个 `MemoryChangeBlock`，检索模型可以知道记忆文件已变化。
- `MemoryChangeBlock` 是持久且不可变的（保证 KV cache 前缀稳定）；不得包含完整记忆正文或物理磁盘路径，只使用逻辑引用（logical refs）。
- 块内容按变更规模做三档降级，阈值可配置：
  1. **小规模**：详细 diff 条目（`added` / `updated` / `superseded` / `merged` / `removed` + 逻辑引用 + 摘要）；
  2. **较大规模**：变更文件列表（逻辑路径 + 摘要）；
  3. **过多或无法安全 diff**：单条失效通知，说明此前同步的记忆可能已过期，应重新读取当前记忆索引/检索。
- 无论采用哪一档（包括失效通知），`last_memory_revision` 必须推进到当前修订号；块一旦追加即不可变。事件日志记录 `memory_change_applied`，见 [`persistence.md`](persistence.md)。
- 不活跃的 Thread 不产生、也不累积逐变更通知；它只在下次被唤醒时按当前修订号做一次同步。

**INV-MEM-5**：记忆写入 commit 必须原子推进 Bot 记忆修订号并保留足以计算任意两个修订号间 diff 的变更历史；记忆变更同步不得为每个 Thread 逐变更入队 inbox 消息或块。

**INV-MEM-6**：每个 Thread 只持久化 `last_memory_revision`；每次唤醒在事前检索 fork 前若落后，必须原子追加恰好一个 `MemoryChangeBlock` 并把游标推进到当前修订号；未落后时不产生块，不活跃 Thread 不得累积逐变更通知。

## 约束

- **INV-MEM-7**：重提取或整理产生的写入必须保留 provenance，并支持对现有条目的更新、合并与标记失效，禁止仅追加导致重复膨胀。
- **INV-MEM-8**：用户手工写入/置顶的记忆条目不得被自动提取或重提取覆盖、删除。
- **INV-MEM-9**：`MemoryChangeBlock` 必须携带来源与修订区间，不得包含完整记忆正文或物理磁盘路径；三档降级后游标仍必须推进。

## 待定问题

- **Q-MEM-1**：记忆文件的具体元数据 schema（ID、来源、时间、状态、标签）与目录组织方式。
- **Q-MEM-2**：提取/重提取的水位与策略版本如何存储、由谁更新。
- **Q-MEM-3**：edit 的幂等与语义等价判定放在内核还是 maintainer 提示词层？如何避免等价改写产生无意义同步块？
- **Q-MEM-4**：记忆条目的显式删除/撤回（错误记忆、用户要求删除）需要什么机制，是否做 tombstone。
- **Q-MEM-5**：空闲整理的触发策略与频率；“空闲”的具体判定。
- **Q-MEM-6**：逐轮提取、每日整理、定期重提取的任务优先级与抢占规则（与 scheduler 协同）。
- **Q-MEM-7**：`MemoryChangeBlock` 三档降级的阈值与配置默认值。
