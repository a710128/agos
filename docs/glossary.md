# 术语表

本表定义正文中保留的领域术语与关键英文/缩写术语；标准技术名称（如 JSON、RPC、SQLite、UTF-8 等）按业界通用含义使用。机制细节见各术语指向的规范文档；首次出现处以中文说明为准。当前实现基线为 M2（含 WP-S7 收口完成）与 M3a P1（文件记忆存储/只读基础）；M3a 记忆闭环其余部分（P2–P4）、M3b 上下文压缩（P5）与 M4 真实工具/MCP/真实 provider 配置联调/录制回放为后续里程碑（见 [`roadmap.md`](roadmap.md)）。

| 术语 | 定义 |
|---|---|
| Agos | 本项目的 Agent OS 内核及其服务端实现，替代传统 Agent 框架。 |
| Kernel（内核） | 必须在内核中实现的最小系统能力集合；实现上 `agos-kernel` 是 L1 运行时外壳（facade/注册表/宿主线程/定时线程/执行池/subscribe 接线/恢复装配/通用 HookHost 端口/Bot 编排接线），见 [`architecture/kernel.md`](architecture/kernel.md)。 |
| L0 / L1 / L2 分层 | L0 纯能力库（`agos-domain`/`agos-model`/`agos-scheduler`/`agos-thread`/`agos-storage`，无进程级宿主线程/全局时间线程/执行池/注册表，不依赖 L1/L2）；L1 运行时外壳（`agos-kernel` + `agos-bot`，kernel normal 依赖仅 L0+`agos-bot`）；L2 应用/扩展与组合根（`agos-server`/`agos-protocol`/`agos-client`/`agos-cli`/`agos-tools`/`agos-model-rig`/plugins/`agos-testkit` 仅测试），见 [`architecture/repository.md`](architecture/repository.md) 与 ADR-0026。 |
| Composition root（组合根） | L2 的具体装配入口：`agos-server` 通过 `ModelDriverConfig`/`build_model_driver` 构造 Mock 或 `agos-model-rig` `ModelDriver`，并构造 `agos-tools` runtime/hooks 与 storage 只读适配器，经 kernel 公开 builder/注册 API 注入；L0/L1 不反向依赖具体 L2 crate。 |
| Userland（用户态） | 内核之外的功能，以客户端或独立进程形式运行。 |
| Server（服务端） | 长期运行、持有全部持久状态的 Agos 内核进程；所有外部交互经客户端连接它完成。 |
| Client（客户端） | 连接 Server 的外部程序，例如 CLI、渠道适配器、MCP 适配器。 |
| Bot | Agent 进程：拥有独立身份、Bot 级记忆边界、Thread 树与数字优先级的执行主体；v0 无 Bot 并发配额。Bot 聚合/生命周期与 Thread 所有权/级联编排归 L1 `agos-bot`（仅 kernel 依赖；M3a memory 模块/hooks 同包）。 |
| Thread（线程） | Bot 内的长期并发执行单元，拥有私有工作上下文、持久 inbox 与 base priority；生命周期状态为 active/terminated/deleted（见 ADR-0019）。 |
| Subthread（子线程） | 由某个 Thread 通过 `parent_thread_id` 创建并归其管理的 Thread。 |
| Fork（派生线程） | 以源 Thread 在同一提交点的完整已确定历史快照创建 Subthread（不含待交付 inbox/未交付通知）；运行中工具在末尾补取消结果，不复制源后台 Job 与子线程，Bot 记忆不受影响。fork 出的 Thread 是完整普通 Thread（无专门 fork-of-fork 规则）；当前完整复制较重，后续迭代可优化为更轻量 fork。 |
| 前缀保持 fork（Prefix-preserving fork） | fork 已复制历史前缀的模型投影必须与源线程在 fork 时点一致，所有取消结果/提示仅追加末尾，以复用前缀缓存（KV/prefix cache）；见 `INV-THREAD-8`。 |
| Inbox（持久收件箱） | Thread 的持久待交付输入队列，保存尚未交付的 `user`/`synthetic` inbox item。 |
| Inbox item（收件箱项） | 持久 inbox 输入项：`type`（M2 支持 `user`/`synthetic`，预留控制项扩展）、`delivery`（`steer`/`queue`）、`wake`（仅控制是否唤醒）与消息内容；交付事件 `inbox.delivered` 以 `item_type` 显式携带该类型，投影 Message 的 `item_type` 保留同一值（非 inbox 消息为 `null`）。 |
| Synthetic input（合成输入） | 由内核/后台 Job/子线程/恢复机制生成的持久 inbox 项；保留非用户 source/provenance 与确定性标记，模型投影为用户角色（user role）但不伪装用户原文。 |
| 投递模式 Steer / Queue（delivery） | `steer`（转向）在安全 Step 边界将已入队输入合并提升交付；`queue`（排队）在内部续接执行结束后按 FIFO 逐条提升交付。默认 `steer`。 |
| 提升交付（promote） | 将待交付 inbox 项从待交付 inbox 表删除并插入可见 canonical 消息（`inbox.delivered`）的动作；`cutoff`（边界）指一次安全 Step 边界前已入队的输入集合。 |
| 入队 / 准入（admit / admission） | 将输入写入持久 inbox 并执行幂等核对/容量准入控制；同 id/thread/type 重复入队返回既有项；`max_queued_turns` 仅限制调度就绪队列，不计重试等待。 |
| Message（消息） | 内核统一投递给 Thread 的内容信封；交付后的 canonical 消息保留 `item_type`、`source`、`provenance`、可选 `metadata`。 |
| Wake（唤醒） | 控制 inbox 输入是否立即唤醒执行的标志（对应 opencode `resume` 语义），不影响持久性；唤醒序号是调度器确定性分配的先到先服务序号。 |
| Memory（记忆） | Bot 级长期共享的文本存储，由 `agos-bot` 包内 memory 模块以普通文本文件直接读写管理（prompt 驱动），按 Bot 逻辑隔离；四类存储 `rules`/`knowledge`/`facts`/`journal` 的文件本身是事实来源（不是事件日志派生视图），不依赖 storage/SQLite。P1 已落地文件存储/只读基础；prompt 驱动写入/hooks/注入/tidy 等 P2–P4 待实现。 |
| Memory namespace（记忆命名空间） | 每个 Bot 独占的逻辑记忆命名空间；真实磁盘位置不是公开接口。 |
| Memory entry（记忆条目） | active 记忆中的可寻址条目（稳定 ID 如 `R-0001`/`K-0001`/`F-0001`），含类型、日期、状态、scope、来源 thread/turn、确认依据、provenance、更新/取代关系；见 [`architecture/memory-store.md`](architecture/memory-store.md)。 |
| RULES / HOWTO / FACTS | 三类 active 记忆：RULES 为必须遵守的规则/偏好/流程/边界；HOWTO（`knowledge` 存储）为经高投入探索/失败弯路且最终获用户确认的可复用经验；FACTS 为用户直接告知或确认的长期事实/偏好/最新值。记忆必须来自用户或用户确认的信息，确认由 prompt 让模型结合上下文判断并带可审计证据引用。 |
| Journal（记忆流水） | `journal/YYYY-MM-DD.jsonl`：每天一个 append-only JSONL 文件，记录每 turn 摘要与原始 `thread_id`/`turn_id`/消息/事件引用；长期保存不清理、不进入 tidy 整理范围；AI 可只读检索并按引用回查原 Thread。 |
| Tidy（每日整理） | Bot 空闲窗口运行的低优先级短生命周期 tidy Thread/任务：读取前一天 journal 与新增/当前记忆做重整优化（合并去重、纠正组织、更新/取代过时、动态拆分/合并/索引/分层、改进可读与检索），保留/归档旧内容与 provenance，不丢追溯；不是主要写入路径；见 [`architecture/memory-store.md`](architecture/memory-store.md)。 |
| Memory writer（记忆单写者） | 每 Bot 只有 `agos-bot::memory` 模块一个串行写入口（模块锁/队列）；普通 Thread 只读，写入只由 memory 模块后台任务（每 turn 摘要/提取与每日 tidy 短生命周期 Thread）完成；没有长期常驻 Thread。 |
| Memory state（`state.json`） | memory 目录内部文本状态文件：保存 schema 版本、tidy 水位、待处理 turn/任务、prompt/tidy 版本、幂等键等，用于重启补偿；不是记忆内容事实来源，也不在 storage 派生视图中。P1 定义 schema 基础结构、ID 计数器与读写/损坏隔离重建，补偿执行在 P2/P3。 |
| Prompt asset（prompt 资产） | memory 模块版本化文本资产（turn 总结/提取 prompt、tidy prompt、使用说明等），版本记录进 journal/`state.json` 与评测报告可审计；P4 专项迭代，见 [`architecture/memory-store.md`](architecture/memory-store.md)。 |
| Index / shard（索引 / 分片） | 记忆组织形态：初始为平文件 `rules.md`/`facts.md`/`knowledge.md`；变大或组织变差时由 tidy 依据 prompt 启发式 + 模型判断动态拆为 `rules/<topic>.md`、`facts/<topic>.md`、`knowledge/<topic>.md` 及索引/摘要，可继续分层；无固定单文件硬上限，不硬截断/丢弃。 |
| Derived index（派生索引） | 从记忆文件（rules/knowledge/facts/journal）派生的全文/日期/thread 检索索引，可删除重建，不是事实来源；v0 全文检索为主，不依赖 embedding。P1 已落地源码派生/损坏重建的文本索引基础（`index/`），注入/检索接线 P2、容量治理 P3。 |
| Memory context block（`memory_context`） | 注入到 Thread 尾部、标明来源为记忆子系统的唤醒记忆块：rules 入口/检查说明 + facts/knowledge 索引/摘要 + 记忆使用说明 + 省略提示，不含完整正文/真实磁盘路径，不是用户消息；见 [`architecture/memory-retrieval.md`](architecture/memory-retrieval.md)。 |
| Error context（错误上下文注记） | 投影到 ModelDriver 时以确定性 `<agos_error_context>` 标记仅追加到对应用户消息模型投影尾部的系统注记；只取最近一条持久终态错误、不改写更早历史或持久化原文，与工具失效注记独立并存，见 [`architecture/threads.md`](architecture/threads.md)。 |
| Tool unavailable notice（工具失效注记） | 模型投影尾部确定性系统注记：当前注册表按名匹配不到已持久历史引用的工具（缺失/改名）时输出稳定标记 `<agos_tool_unavailable>` 与确定性 JSON（`source/provenance=system`），仅投影不写历史/事件；同名分类变化不触发、已有 Job 不迁移/取消、不重跑/不改旧历史/不补终态；fork 仅追加复制前缀之后，见 [`architecture/tools.md`](architecture/tools.md) 与 `INV-TOOL-3`。 |
| Volatile 订阅流 / 权威快照对账 | Thread 原始实时事件流只保证同一订阅/连接内按推送顺序（FIFO 单飞 + NDJSON 保序）与事件语义推送，无事件级/线程级序号；断连/慢消费者/队列满断开订阅/连接、断线期间事件可能丢失，不提供 cursor/after_seq/replay_complete/epoch/历史重放。客户端先 subscribe 并缓冲实时事件，再拉权威快照（`thread.get`/历史/`inbox`）作为基线对账并应用缓冲事件，之后应用实时增量；断线/重启重新 subscribe+重新拉快照（不携带旧 cursor/after_seq），见 [`architecture/protocol.md`](architecture/protocol.md) 与 `INV-PROTO-4`。 |
| Canonical thread store（内部 thread 金标准格式） | Agos 自己定义的消息与内容块存储格式，与任何模型供应商协议无关；`canonical` 指该金标准格式。 |
| Source / Provenance（来源 / 来源标记） | Message 的 `source` 与内容块的 `provenance` 字段，标明写入者与来源类型（user/client/model/tool/subthread/system 等）。 |
| Payload（载荷） | 事件 `payload` 字段内的结构化数据；不重复信封字段。 |
| Trace | 一次执行过程中产生的原始记录集合，是事件日志的一部分。 |
| Model driver | 把内部请求转为具体模型协议、并把响应归一化的适配器层；L0 `agos-model` 保持中性类型/trait/纯投影 helper 与 Mock，L2 `agos-model-rig`（唯一接触 rig-core/HTTP/tokio 的 crate，只依赖 `agos-model`）实现真实驱动，由 L2 `agos-server` 组合根构造并经 kernel 公开 API 注入。 |
| Step（步） | 一次模型调用及其后的工具调用阶段组成的可检查点执行单元。 |
| Turn | 一次模型请求/响应周期及其工具阶段的标识单元（`turn_id`）；工具/恢复续接以新的 turn 沿用触发周期且不重复消费输入。 |
| 顶层（top-level） | `parent_thread_id == null` 的根 Thread（与子线程相对）；重启自动恢复只针对顶层未终止 turn。 |
| Slot（并发槽） | 一次正在进行中的模型请求的许可；所有模型请求必须原子获得全局与匹配模型池许可，见 [`architecture/scheduler.md`](architecture/scheduler.md)。 |
| Priority | 0–255 整数优先级，0 最高、255 最低；Bot 默认 128，根 Thread 继承 Bot 优先级。 |
| 调度核心（Scheduler core） | L0 `agos-scheduler` 的纯内存、单线程串行命令循环状态机；只依赖 `agos-domain` 与 `std`，命令处理内禁止任何 I/O/阻塞调用，不启动线程、不 sleep、不轮询、不创建定时线程；空闲时仅阻塞等待内核提供的事件队列，只接收内存事件/命令并返回确定性派发指令；存储、模型、工具、真实时钟与工作线程由 L1 kernel 宿主/工作线程及全局时间事件触发线程负责。 |
| 时间事件触发线程（Time-based event trigger thread） | 位于 scheduler 线程之外、由 kernel 宿主运行的全局唯一基于时间的定时事件线程；按真实时钟（测试可注入/可控时钟）统一处理等待超时、重试等待到期等所有定时事件，并在对应时间将事件/命令投递到 kernel 调度事件队列/目标 Thread 命令通道；取消/清理后的定时项不再触发。scheduler 线程不自行 sleep、不轮询、不创建定时线程。 |
| Effective priority（有效优先级） | 自身 base priority 与处于 WaitingChild 的等待者祖先有效优先级递归取最小值后的调度优先级。 |
| WaitingChild | Thread 阻塞等待前台子线程或 waitable/等待工具等待子线程后台任务的派生运行阶段；等待边只能由创建者父线程建立并按 `(parent_thread_id, child_thread_id)` 唯一，每个子线程至多一个等待者（其父线程），边内以 `wait_call_ids` 引用计数，只有最后一个等待引用结束才移除边并还原优先级；显式等待工具有 `timeout_ms`，前台工具调用无隐式等待超时。 |
| Retry wait queue（重试等待队列） | 调度器内存中的全局队列，无大小限制且不计入 `max_queued_turns`，按 `next_attempt_at` 排序保存可重试模型失败后的等待项，不持久化。 |
| Retry policy | `[retry]` 可配置的重试次数与退避参数（默认无限重试，2s 初始、2x、10s 上限、±20% 确定性抖动、Retry-After 15min 上限）。 |
| Interrupt（中断） | `v0.thread.interrupt` 在 Thread lane 内即时关闭未终态工具/Job/开放 turn 并发布 `execution.interrupted(reason="user")` 后立即返回（不等待 storage、无事务失败路径；递归活跃后代）、保留 inbox/历史、不写 tombstone；随后仅异步通知在途工作取消并等待实际返回后释放槽位，迟到结果丢弃；空闲/重复/tombstone 返回 false 且无事件；不自动续跑除非新 send/steer/resume 或 `resume` 且存在 `steer` 输入。 |
| 后台任务 / Job（Background / Job） | 只有显式可后台工具（M2 fake 为 `fake_shell`/`fake_subagent`）创建的后台任务；前台默认阻塞且无隐式等待超时，`background:true` 或 `thread.background` 转后台，完成后经合成 inbox 通知（被活跃 `wait` 取得结果时抑制/取消）。 |
| 可后台工具（backgroundable tool） | 允许以 `background:true` 运行或通过 `thread.background` 转为后台 Job 的工具；其他工具在 Step 内并发启动执行，不经过 Job。 |
| Wait 工具（`wait`） | Agos 扩展的模型可调用内核/测试工具（opencode 最新实现没有模型 wait 工具）：输入 `{job_id, timeout_ms?}`，只等待当前 Thread 自己的后台任务，且只有创建者父线程能等待自己的子线程（兄弟/祖父/fork/其他线程拒绝且不建边）；超时只结束本次等待、不取消任务也不转后台；等待子线程任务时父 Thread 进入 WaitingChild，按 `(parent_thread_id, child_thread_id)` 共享等待边并以 `wait_call_ids` 引用计数，只有最后一个等待结束才移除边并还原子线程优先级；取得结果时抑制/取消重复合成通知（并发等待同一 job 结果不丢失、通知只处理一次）；目标 error/cancelled 返回工具错误结果而非执行失败事件；仍不提供 cancel/status 工具。 |
| 续接执行（continuation） | 当前执行结束后继续下一段模型请求/turn 的过程（工具续接、`steer` 合并续接、重启续接说明均属此类）；`parked` 指输入保持等待、不唤醒。 |
| 过期未完成（stale） | 崩溃（含事件尚未落盘/尾部丢失）后仍留存在已持久记录中、处于无终态状态的工具调用/Job/step；重启时统一清理为 `cancelled`，不重跑。 |
| 幂等核对 / 去重对账（reconcile） | inbox/通知恢复时按 id + thread/type 查找既有待交付项或已交付消息并返回既有记录，避免重复事件/消息。 |
| 中断即时结算与异步取消 | 中断在 Thread lane 内即时更新状态并发布取消终态与 `execution.interrupted` 事件批次后返回，不等待 storage 落盘、无事务失败/回滚路径；之后仅异步通知在途模型/工具/Job 取消并等待工作线程/驱动实际返回后幂等释放槽位，不阻塞 RPC；迟到结果/通知丢弃；未落盘尾部事件可按最佳努力持久化语义丢失。 |
| 仅末尾追加 | fork 新增的取消结果/提示只能追加在已复制历史前缀之后，不得插回历史中间或改写早期历史。 |
| Job ledger | 由 `job.*` 事件重建的 `background_jobs` 派生账本（ledger），记录 Job 状态、结构化结果（`result_json`/`output_json`/`error_json`）、来源 turn/reply/call、notification ID 与状态、子线程，见 [`architecture/persistence.md`](architecture/persistence.md)。 |
| Ledger（派生账本） | 由事件日志重放重建的查询投影表（如 `tool_calls`、`background_jobs`）；不是独立真相来源。 |
| 上下文压缩（compaction） | 将旧上下文折叠为摘要的视图操作；M2 不实现，未来实现须遵守 TODO(M-compaction) 强制契约。TODO(M-compaction) 是“待补上下文压缩契约”的待办标签。 |
| 前缀缓存（KV cache / prefix cache） | 模型供应商对不同请求共享的相同内容前缀复用机制；fork 前缀保持与已提交前缀稳定用于复用它。 |
| 至多一次（at-most-once） | 工具/Job 执行在崩溃恢复时最多完成一次，不自动重跑；不承诺外部副作用恰好一次（exactly-once）。 |
| Tombstone（墓碑记录） | 追加写事件日志中表达 Bot/Thread 删除或终止的持久记录；历史只读保留。 |
| Tool call idempotency key | 工具调用幂等键，默认等于 `call_<uuidv7>`，按 `(bot_id, idempotency_key)` 唯一并用于缓存复用与冲突检测。 |
| Tool call ledger | 由工具调用事件重建的 `tool_calls` 派生账本，记录调用状态、输入、结果与时间，见 [`architecture/persistence.md`](architecture/persistence.md)。 |
| Event log（事件日志） | 追加写的持久事件序列，是全部持久状态的真相来源；append-only 即仅追加。 |
| Memory file | Memory namespace 中的 UTF-8 文本文件（四类记忆、`journal/*.jsonl`、`state.json` 与派生索引文本/元数据），只允许文本内容。 |
| MCP | Model Context Protocol；Agos 作为 client 调用外部工具，另提供薄适配器供 MCP 客户端接入。 |
| 子代理（subagent） | 运行在子线程上的代理执行单元；M2 的 `fake_subagent` 为测试用可后台工具，真实子代理工具/权限在 M4 定义。 |
| opencode 最新实现 | 作为 Agos 设计参考的 opencode 仓库 `origin/v2` 分支实现（旧 dev 分支仅作旧版对照，不作为规范依据）。 |
| 待交付（pending） | 尚未交付的 inbox 项/通知状态；交付后从待交付 inbox 表删除并插入可见消息。 |
| 通知状态（notification_state） | `background_jobs` 上由事件重建的状态：`none`/`pending`/`admitted`/`delivered`/`cancelled`/`consumed_by_wait`。 |
| 超时（timeout） | `wait` 的 `timeout_ms` 到期只结束本次等待、不取消后台任务也不转后台；前台工具调用没有隐式等待超时；工具执行超时则由工具工作自身终止并返回成功结果带 `timeout:true`。 |
| 词元（token） | 模型上下文/前缀缓存计量的词元序列；前缀保持 fork 要求已复制前缀的词元序列与源线程一致。 |
| CAS（比较并交换） | 条件更新语义，用于事件校验/投影与状态机状态迁移的幂等与并发保护；storage 不暴露业务写 CAS API。 |
| Schema（结构） | 事件/数据库/线格式字段结构。 |
| Wire（线格式） | 客户端-服务端协议 JSON 形状。 |
| 工作线程（worker） | 内核/Server 中执行已获槽模型调用或后台处理的操作系统线程。 |
| ADR | Architecture Decision Record（架构决策记录），记录关键决策及理由，位于 `docs/decisions/`。 |
| Invariant（约束） | 规范中的硬性可验证规则，编号 `INV-<领域>-<序号>`。 |
| Open Question | 归属某份规范文档的未决问题，编号 `Q-<领域>-<序号>`。 |
| Thread lane（per-thread 串行 lane） | 每个 Thread 独立的有界命令信箱 + 单飞处理上下文，由 kernel 注入的共享线程池排空（不每 Thread 常驻 OS 线程）；同一 Thread 同一时刻只执行一个 turn/命令，Thread 之间并行，Step 内工具并行。 |
| 统一 subscribe（Thread 订阅流） | Thread 是唯一事件源；事件 payload/信封/事件 kind/订阅契约类型全部定义在 `agos-domain`；storage/client/bot/指标/测试实现同一订阅接口；kernel 只调用 `Thread::subscribe` 连接，不做逐字段映射。 |
| Thread hook / HookHost | Thread 的通用扩展点（`ContextHook::inject_context`/`on_fork`/`on_compact`、`ToolHook`、`LifecycleHook` 含通用 `on_turn_finished` 等）、L0 通用 `ExtensionRuntime`/`HookLedgerSource` 端口与 L1 kernel 提供的能力端口（命令路由/执行池/定时器/子线程工厂/只读扩展 ledger `extension_ledger`/只读 Thread 历史查询/扩展后台任务静默等待）；L2 `agos-tools` 扩展由 `agos-server` 组合根构造并经 kernel 公开注入 API 按固定顺序注册（`ExtensionRuntime` 亦注入，tools 不接触 storage；fake 仅 `test-support`），M3a memory 扩展与后台任务归 `agos-bot`（L1）并经 kernel 固定顺序注入，不写进 Thread 本体；Thread/hook 端口不出现 memory 术语/类型/路径。 |
| Waitability | 工具分为 `Waitable`（可后台/可等待/跨 Step 存活）与 `NonWaitable`（Step 内完成）的抽象；**不持久化**，工具能否等待只看当前注册的工具并按工具名匹配；已持久历史引用工具缺失/改名时按 [`architecture/tools.md`](architecture/tools.md) 在模型投影尾部输出 `<agos_tool_unavailable>` 注记；同名分类变化不触发注记且按当前分类用于后续快照/注入、已有 Job 不迁移/取消；恢复/fork/compact 未终态一律取消不重跑、已终态历史不改写（见 `INV-TOOL-3`）。 |
| 最佳努力持久化（Best-effort persistence） | Thread 状态更新/事件发布后立即返回，不等待 storage 确认；storage 作为单订阅者单飞有序的普通订阅者异步按批次尽力落盘、不重试/不重交付、不依赖事件级/线程级序号幂等键；不做 storage ack 水位、不等待提交响应、不做事务失败回滚/失败重载/跨 Thread 单事务；意外重启丢失未落盘尾部事件可接受，恢复仅基于已持久内容。 |
| 无错终止收敛 | `terminate`/`delete`/`bot.delete` 由 `agos-bot` 经注入端口调用受影响 Thread（kernel 只做薄接线/清理），合法参数下无错误返回（不存在/已终态幂等空列表）、并发安全、总能收敛到终态；确定性级联顺序、异步持久化、重启从持久记录重建所有权并对已持久 tombstone 拥有者下存活后代继续收敛。 |
