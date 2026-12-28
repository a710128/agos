# 术语表

本表只定义术语。机制细节见各术语指向的规范文档。

| 术语 | 定义 |
|---|---|
| Agos | 本项目的 Agent OS 内核及其服务端实现，替代传统 Agent harness。 |
| Kernel（内核） | 必须在内核中实现的最小系统能力集合，见 [`architecture/kernel.md`](architecture/kernel.md)。 |
| Userland（用户态） | 内核之外的功能，以客户端或独立进程形式运行。 |
| Server（服务端） | 长期运行、持有全部持久状态的 Agos 内核进程；所有外部交互经客户端连接它完成。 |
| Client（客户端） | 连接 Server 的外部程序，例如 CLI、渠道适配器、MCP 适配器。 |
| Bot | Agent 进程：拥有独立身份、Bot 级记忆边界、Thread 树与数字优先级的执行主体；v0 无 Bot 并发配额。 |
| Thread（线程） | Bot 内的长期并发执行单元，拥有私有工作上下文、持久 inbox 与 base priority；生命周期状态为 active/terminated/deleted。 |
| Subthread（子线程） | 由某个 Thread 通过 `parent_thread_id` 创建并归其管理的 Thread。 |
| Inbox | Thread 的持久 pending 输入队列，保存尚未交付的 `user`/`synthetic` inbox item。 |
| Inbox item | durable inbox 输入项：`type`（M2 支持 `user`/`synthetic`，预留控制项扩展）、`delivery`（`steer`/`queue`）、`wake`（仅控制是否唤醒）与消息内容。 |
| Synthetic input（合成输入） | 由内核/后台 Job/子线程/恢复机制生成的 durable inbox item；保留非用户 source/provenance 与确定性标记，模型投影为 user role 但不伪装用户原文。 |
| Steer / Queue | Inbox delivery 模式：`steer` 在安全 Step 边界合并 promote；`queue` 在内部 continuation 结束后 FIFO 逐条 promote。默认 `steer`。 |
| Message（消息） | 内核统一投递给 Thread 的内容信封；交付后的 canonical 消息保留 source、provenance、可选 metadata。 |
| Wake（唤醒） | 控制 inbox 输入是否立即唤醒执行的标志（对应 V2 `resume` 语义），不影响 durability；唤醒序号是调度器确定性分配的先到先服务序号。 |
| Memory（记忆） | Bot 级长期共享的文本存储，由内核记忆子系统管理与隔离。 |
| Memory namespace | 每个 Bot 独占的逻辑记忆命名空间；真实磁盘位置不是公开接口。 |
| Memory maintainer | 每个 Bot 有且只有一个的记忆维护线程，是记忆的唯一写者。 |
| Memory revision | Bot 级单调递增的记忆修订号；每次记忆写入 commit 原子推进。 |
| `last_memory_revision` | 每个 Thread 持久化的唯一记忆同步游标，唤醒时据此判断是否需要追加变更块。 |
| MemoryChangeBlock（记忆变更块） | Thread 唤醒时因记忆修订号落后而追加到 Thread 尾部的不可变内容块，按变更规模三档降级，见 [`architecture/memory-store.md`](architecture/memory-store.md)。 |
| Pre-retrieval（事前检索） | 用户消息批次唤醒后、主 Thread 推理前，由 fork 出的临时检索子线程以只读方式查找并注入相关记忆索引的流程。 |
| Memory context block（`memory_context`） | 注入到 Thread 尾部、标明来源为记忆子系统的记忆空间索引内容块，不是用户消息。 |
| Error context（错误上下文注记） | 投影到 ModelDriver 时以确定性 `<agos_error_context>` 标记附加到对应用户消息的系统注记；只取最近一条持久终态错误、持久化原文不改写，见 [`architecture/threads.md`](architecture/threads.md)。 |
| Canonical thread store（内部 thread 金标准格式） | Agos 自己定义的消息与内容块存储格式，与任何模型供应商协议无关。 |
| Trace | 一次执行过程中产生的原始记录集合，是事件日志的一部分。 |
| Model driver | 把内部请求转为具体模型协议、并把响应归一化的适配层。 |
| Step（步） | 一次模型调用及其后的工具调用阶段组成的可检查点执行单元。 |
| Turn | 一次模型请求/响应周期及其工具阶段的标识单元（`turn_id`）；工具/恢复续接以新的 turn 沿用触发周期且不重复消费输入。 |
| Slot（并发槽） | 一次正在进行中的模型请求的许可；所有模型请求必须原子获得全局与匹配模型池许可，见 [`architecture/scheduler.md`](architecture/scheduler.md)。 |
| Priority | 0–255 整数优先级，0 最高、255 最低；Bot 默认 128，根 Thread 继承 Bot 优先级。 |
| Effective priority（有效优先级） | 自身 base priority 与处于 WaitingChild 的等待者祖先有效优先级递归取最小值后的调度优先级。 |
| WaitingChild | Thread 阻塞等待前台子线程结果的派生运行阶段；维护 `waiting_on`/`waiters` 等待关系，无 wait timeout。 |
| Retry wait queue（重试等待队列） | 调度器内存中的全局队列，按 `next_attempt_at` 排序保存可重试模型失败后的等待项，不持久化。 |
| Retry policy | `[retry]` 可配置的重试次数与退避参数（默认无限重试，2s 初始、2x、10s 上限、±20% 确定性 jitter、Retry-After 15min 上限）。 |
| Interrupt | `v0.thread.interrupt` 停止当前执行意图（递归活跃后代）、保留 inbox/历史、不写 tombstone；fire-and-forget 返回，不自动续跑除非 resume 且存在 steer 输入。 |
| Background / Job | 只有显式 backgroundable 工具（M2 fake 为 `fake_shell`/`fake_subagent`）创建的后台任务；foreground 默认阻塞无 wait timeout，`background:true` 或 `thread.background` 转后台，完成后经 synthetic inbox 通知。 |
| Job ledger | 由 `job.*` 事件重建的 `background_jobs` 派生投影，记录 Job 状态、notification ID 与子线程，见 [`architecture/persistence.md`](architecture/persistence.md)。 |
| Fork | 以 source Thread 已确定的完整历史创建 Subthread（不含 pending inbox/未交付通知）；running 工具尾部补 cancelled，不复制 source 后台 Job/children，Bot 记忆不受影响。 |
| Prefix-preserving fork | fork 已复制历史前缀的模型投影必须与 source 在 fork 时点一致，所有取消结果/提示仅追加尾部，以复用 KV/prefix cache；见 `INV-THREAD-8`。 |
| TODO(M-compaction) | M2 不实现压缩/上下文溢出；未来压缩的强制契约（不取消/迁移后台 Job、由 `background_jobs` ledger 生成 `<agos_background_tasks>` 快照、补齐真实测试）。 |
| Tombstone | 追加写事件日志中表达 Bot/Thread 删除或终止的持久记录；历史只读保留。 |
| Tool call idempotency key | 工具调用幂等键，默认等于 `call_<uuidv7>`，按 `(bot_id, idempotency_key)` 唯一并用于缓存复用与冲突检测。 |
| Tool call ledger | 由工具调用事件重建的 `tool_calls` 派生投影，记录调用状态、输入、结果与时间，见 [`architecture/persistence.md`](architecture/persistence.md)。 |
| Event log（事件日志） | 追加写的持久事件序列，是全部持久状态的真相来源。 |
| Memory file | Memory namespace 中的 Markdown 文本文件，只允许文本内容。 |
| MCP | Model Context Protocol；Agos 作为 client 调用外部工具，另提供薄适配器供 MCP 客户端接入。 |
| ADR | Architecture Decision Record，记录关键决策及理由，位于 `docs/decisions/`。 |
| Invariant（约束） | 规范中的硬性可验证规则，编号 `INV-<领域>-<序号>`。 |
| Open Question | 归属某份规范文档的未决问题，编号 `Q-<领域>-<序号>`。 |
