# 记忆检索、收集与整理

状态：accepted（2027-01-01）

## 范围

负责：

- memory 启动序列（与存储侧共同完成）、journal 对账、recall（turn-start）、collector（turn-end）、tidy。
- 上下文注入 `render_context`（完整正文）、5 个只读记忆工具、数据-指令围栏与注入长度观测指标。
- prompt 资产位置、版本常量、内置方式与防作弊约束。
- recall/collector/tidy 的模型与工具边界、失败/超时/降级/重试/park 策略。

不负责：

- 文件布局/格式、单写者原子提交、保护/版本、degraded 页（见 [`memory-store.md`](memory-store.md)）。
- Thread/lane/gate/settled/任务表（见 [`threads.md`](threads.md)）、调度与优先级（见 [`scheduler.md`](scheduler.md)）。
- 模型驱动/投影（见 [`models.md`](models.md)）、hook 注册序（见 [`kernel.md`](kernel.md)）、事件持久化（见 [`persistence.md`](persistence.md)）。

## 启动与 journal 对账

- memory startup 在 storage 打开、段图加载、线程 restore/recover 之后执行（顺序见 [`persistence.md`](persistence.md)）：打开合法 Bot Store（redo-tx roll-forward、撕裂行截断、state 恢复/保守重置与 pending 载入）、journal 对账、载 pending 入队、重挂 tidy。
- **主记忆机制仅对 `ThreadOrigin::User` 生效**：PreResponseGate recall、ContextHook 动态 `memory_context`、静态 usage system section、LifecycleObserver collector/journal、journal 对账与主记忆工具全部按 `TaskContext::is_user_thread()`（origin=User、非 internal、无 task_tag）门控；`Automated` 线程（代码 fork/subagent/内部任务）一律跳过、不创建 TurnMemorySnapshot、不注入、不触发 collector/journal/递归。内部 recall/collector/tidy 任务虽是 Automated，仍按显式 TaskSpec 携带自身指令（ContextHook 仅返回其 task-local 纠错尾块，工具策略 Allow 5 个只读记忆工具），不计入主记忆触发/指标。
- **journal 对账**：经通用 `HistorySource::settled_turns(bot)`（kernel 从 durable turns/历史投影派生已终态 root turn，跳过已被 `turn.resumed` 保持开放的 root，并携带 `origin`）找“User-origin 且 task_tag 为空、已终态 root turn 但无 journal 行”（按 `(bot_id, root_turn_id)`）的项，补派 collector（限一次、权限内、已存在 journal 或 pending 时跳过），量小成本可控；跨重启由 pending 落盘 + journal 身份兜底恰一次；Automated 线程不参与对账。
- 重启后开放 root turn 无 RecallResult 缓存 → 静态降级（auto-resume 的 restart synthetic 触发批次直接 `Proceed`，不建 recall 线程）；新 User root turn 正常走 gate。
- 缺段/Store 结构损坏/tx 损坏仍 fail-closed（不静默空/截断）；空/损坏/Store 不可用时注入跳过不阻塞。

## Recall（turn-start）

- 每 User-origin root turn ≤1 次、在首模型请求前、经 pre-response gate；Automated 线程、task_tag 内部任务、空记忆/关闭短路直接 `Proceed`（不建线程、不调模型、不占 `recall_seen`/缓存）。
- 配置：ephemeral `SourceSubthread` + `EqualSource` + `TaskScoped`（anchor=触发批次原文 + 配置的最近条数/字符窗口，默认见 `MemoryConfig`）+ 只读工具 + 独立后台 driver。
- 输入含 `current_date`、静态索引（与 `render_context` 同源但已剥离静态 `usage`，见下）、输出契约与数据-指令围栏。完整任务指令只通过一次 synthetic wake message 投递（`TaskSpec.hint=None`，不产生 init hint 消息或 `<agos_task_instruction>` 重复 TailBlock）；工具续接/模型重试复用同一线程与同一指令，不重复插入。输出严格 JSON：`{"relevant":[{"ref","why"}],"missing"?}`。
- 模块按权威快照校验 ref/active/数量（≤配置上限、`why` 清洗限长、无路径）；摘要由模块从权威快照渲染，不信任模型引文。
- 默认 **10s 硬超时**（可配置；配置文档突出 5s 档建议）/失败/非法输出 → 静态降级、不重试（attempt 内部状态 Degraded，gate 完成仍 `Ready`）；超时/失败/非法输出都调 `complete_turn_gate(gat_, Ready)` 继续激活。超时同时经任务 `budgets.deadline_ms` 与 `HookHost::schedule_callback` 注入时钟定时器（`ManualClock` 可测）；任何已取消/已超时/已被替换 attempt 的迟到结果一律丢弃。
- 缓存 `RecallResult(root_key)`：同 root turn 续接/重试复用，按最新快照过滤失效 ref；每 root turn 至多建一次 recall attempt（`recall_seen`）；gate pending 期间后到 steer 不重开 recall；interrupt 清 gate 并级联取消（SourceSubthread），同时清理 recall attempt 与缓存；`GateOutcome::Declined` 拒绝该 root turn 激活（输入留 pending inbox）。
- 校验细节：strict JSON 拒绝未知字段；ref 必须为当前 active 条目逻辑 ID 或 `journal:YYYY-MM-DD:turn_id`（日期文件存在且该行 `root_turn_id`/`turn_ids` 命中）；数量 ≤ `recall_max_items`；`why` 去控制字符/换行限 160 字符且不含路径；重复 ref 去重；空 `relevant` 合法。

## Collector（turn-end）

- 触发：仅 `origin == User` 且 `task_tag == None` 的 `on_turn_settled`（每 `RootTurnKey` 恰一次，见 `INV-THR-6`）→ 锁内 O(1) busy ingress（同一 `RootTurnKey` 已有 queued/active/parked job 时幂等忽略，不重复建 job；busy++，先于异步派发）→ **pending 先落 `state.json` 再调模型** → 每 Bot 串行队列取出（每 Bot 并发 1）→ retire 前保持 busy。Automated 线程不产生 collector job/journal；内部 recall/collector/tidy 的 settled 仅推进各自任务状态机，不触发源 collector/journal 递归。
- 执行：`BotRootDetached` + `Ephemeral` + `LowFloor(200)` + `TaskScoped`（anchor=目标 root turn）+ 只读工具（核实/去重）+ 独立后台 driver；任务 tag `internal/collect`、稳定标记 `<agos_memory_collect>`；严格 JSON `{summary, writes[], layout?}` → 宿主校验 → 单批提交（journal 行 + 条目 ops + 清 pending）→ retire（幂等、ephemeral 零持久行、busy 在 retire 后清理）。`writes` 操作 schema 与 `layout`（仅列变更页 header 的逻辑页列表）由 strict 解析器与 `plan_batch` 双重校验；evidence 必须解析到源 user/client 消息或既有证据链，模型引用/路径一律不信任。
- 内部任务（recall/collector）经 TaskScoped own tail 看到自身 init hint、助手输出与工具结果，支持真实多步只读工具循环；源线程 anchor 之后消息不泄漏（见 [`threads.md`](threads.md) `INV-THR-7`）。
- pending manifest 在每次 dispatch 前先以 pending-only 批更新 `state.json`（`attempts` = 已用派发次数），再 spawn 模型任务；`next_retry_at`/纠错计数/定时器为进程内状态，不新增持久字段（崩溃后按 pending `attempts` + 历史重派生 outcome 继续或 park）。pending 落盘前崩溃窗口由启动 journal 对账兜底。
- 指令唯一性：collector 线程的完整 `<agos_memory_collect>` 指令只通过一条 synthetic wake message 投递（`TaskSpec.hint=None`，无 init hint 消息、无 `<agos_task_instruction>` 重复块），首次请求/工具续接/模型重试/任务失败重派后的新输入中该 marker 恰出现 1 次；主 Thread/用户 fork 中该 marker 恒出现 0 次；内部任务历史中指令只写入本线程 own tail 一次。
- 无操作（`writes: []`）是成功（journal 行照写）；校验/解析失败同线程发纠错并注入 `<agos_collect_correction>` 尾部 ContextBlock：纠错只含一条短的 `previous_error` 说明（引用原任务 root/thread，要求复用已有指令与 manifest），不重复 `<agos_memory_collect>` 指令、collect prompt、manifest 或 output contract；唤醒消息仅为不含 marker 的短触发文本。≤ `collector_max_corrections`（默认 2）后 park 并诊断；任务失败/提交失败按注入时钟退避 `collector_backoff_base_ms × 2^(failures-1)` 封顶 `collector_backoff_max_ms`（默认 1s→60s）重派 ≤ `collector_max_dispatch`（默认 3），不阻塞后续；park 计入 `ParkedRemain` 不阻塞 Idle；同 Thread 严格按 root turn 顺序，每 Bot 并发 1。
- 源已删/历史尾部未持久：detached ephemeral ForkFrom 允许从仍注册的 Terminated/Deleted 源捕获前缀；只读历史端口（tombstone 可读）仍可完成；历史不可读 → park + 诊断，不伪造。最终回复经 `HistorySource::thread_history` 按 `final_reply_message_id` 回查；内部任务不注入主 `memory_context`/不接收主记忆 system usage（仅 task-local 纠错块），工具策略只允许 5 个只读记忆工具。
- 每 root turn 恰一行 journal；崩溃窗口（终态 root turn 未落 journal）由启动对账补派兜底。

## Tidy

- **触发与时序（无 sleep/轮询）**：本地时间来自注入时钟加 `MemoryConfig.tidy_timezone_offset_minutes`（默认 UTC），窗口 `tidy_window_start_hour..end_hour`（默认 03:00–08:00）。Bot 空闲指无 collector 排队/活跃任务、无 recall 在途且 `state.pending` 为空；当 `watermark < yesterday`（或存在未完成 run 且 `run.target_date < today`）时启动。首次整理（`watermark=null`）在窗口外等待窗口；已有水位时窗口外空闲追赶不限窗口（窗口已过当天 `end_hour`，或水位早于前天，防 24/7 忙永不整理）；持久 run 恢复不受窗口限制。通过 `HookHost::schedule_callback/cancel_callback` 安排下一次检查/退避/过期，完成、取消或 park 后重挂；Bot 空闲事件（collector/recall 清理）补触发，无 lost wake。时刻由 `ManualClock` 驱动；多 Bot 独立 timer/水位/任务队列，不跨 Bot 写。仅整理完整本地日 `target_date < today`（新建 run 取 `yesterday`）。
- **取消与忙计数**：新 pending 到达或新 collector 排队即取消在途 tidy（interrupt/retire 任务线程、清 timer、释放 busy；未提交游标/页面不变；提交前再次检查取消与 pending，迟到结果丢弃）；取消/完成/失败/park 后清理 busy；park 计入 `ParkedRemain`（同 target 当日不再自动重试，次日或新 run 解除）。Bot 删除/关闭/shutdown 取消任务、timer 与 parked；`ExtensionRuntime` busy/idle 直接使用同一计数（无第二份 tracking）。
- **执行身份**：每 unit 申请一个真实 scheduler 内部任务，`TaskOrigin::Fresh`、`Durability::Ephemeral`、`Ownership::BotRootDetached`、`PriorityPolicy::LowFloor(200)`、`ProjectionScope::TaskScoped(TaskWindow{recent:0, anchor:Fresh})`、`driver: None`（后台 driver）、`ToolPolicy::Allow(5 个只读记忆工具)`、`task_tag=internal/tidy`、`budgets`（`TIDY_MAX_TOOL_STEPS=8`、`TIDY_MAX_MODEL_CALLS=16`）、`hint=None`（完整 `<agos_memory_tidy>` 指令只经一条 synthetic wake message 投递一次，无 task_instruction 重复块；纠错仅短 `<agos_collect_correction>` 尾块，不重复 tidy prompt/unit 内容/contract）；模型输入=该 Fresh 指令 + 本任务 own tail（含只读工具结果）。`task_tag`/Internal 抑制 memory 上下文与递归 hooks；只读工具可查条目/页/journal/历史。retire 幂等零持久行；源删除/Bot 删除按 ownership。
- **unit 划分与遍历**：按 `kind`（rules→facts→knowledge）→ 活动页 → journal 日期窗口顺序；页遍历按路径升序并在 job 启动/恢复时快照可见活动页集合（当前 unit 产生的新子页不会在同一 run 额外成为 unit），只含快照内条目（`id.number <= snapshot_max_id`）或有 degraded 诊断的页；journal 窗口从 `watermark` 之后到 `target_date` 的现存日期按最多 7 天分组。每 unit 只给当前页/日期窗口的条目、journal 行与活动页目录，不一次给全量。输出严格 JSON `{"writes":[...],"layout":null|[...]}`（两字段必填；无操作 `writes:[]` 成功；未列条目原地保留）：op 仅 `update/replace/merge/archive/move`（tidy 禁止 add/物理删除/journal 写入），新版本 `origin=tidy`；layout 仅列变更页 header。校验：仅当前 unit 范围且不超快照的 ID、保护条目仅允许原样 `move`（不可增改合并归档）、evidence 只增不丢、只读/健康页约束、layout 页属于本 unit 页/移动目标/范围条目所在页且合法路径、`plan_batch` 的条目守恒/ID 单调/保护/路径/degraded 规则。校验失败同线程发纠错（复用内部任务 correction 尾块，`<= collector_max_corrections` 默认 2）后 park 诊断；任务失败/提交失败按注入时钟退避 `collector_backoff_base_ms × 2^(failures-1)` 封顶 `collector_backoff_max_ms` 重试 `<= collector_max_dispatch` 后 park；不推进游标、不半写、不阻塞 collector/主线程。
- **状态、提交与水位**：`state.tidy.run` 为 `{target_date, phase, cursor, snapshot_max_id, unit_seq}`；`phase` 为 `pages|journal|finalize`，`cursor` 为最后已提交的 `TidyUnit{kind,page,date_from,date_to}`（null 表示当前阶段起点），`unit_seq` 为已提交 unit 数；每个 unit 的页面/条目变更与更新后的 `cursor/phase/unit_seq` 在同一个 `Batch{actor:Tidy}` 原子提交（redo-tx），不含 journal。全部 unit 完成后用单独原子 state-only 批推进 `watermark = max(old, target_date)` 并清 `run`（空 tidy 同路径成功，不调用模型）；`watermark` 只前进不倒退，只推进到 `< today` 的完整日。崩溃/重启从持久 `cursor` 续跑（不重复已完成 unit/页半批）；`state.json` 损坏按保守水位规则（`INV-MEM-9`）。journal 只追加不改写。
- **无限累积治理**：软目标（页 `tidy_page_soft_lines=120`、shard `tidy_shard_soft_lines=200`）只是 prompt 启发；**机械分片安全阀**由模块独立于模型执行：任一页超硬阈值（默认 `shard_hard_bytes=256KiB` 或 `shard_hard_lines=2000`，见 `MemoryConfig`）即按完整条目搬入 `<page-stem>/part-NN.md` 并原子提交，单条超大条目完整保留不拆。每个成功 tidy unit 提交前把当前页安全阀 ops 并入同一批（模型 no-op 也执行）；每次 store 提交前（所有 actor）也对本次触及的健康页执行同一安全阀；模型校验失败/任务失败在 park 前由模块对所有健康非 degraded/frozen 活动页单独执行安全阀原子提交（不推进游标/水位），因此即使模型无效单页仍有界。安全阀按完整条目 `MoveEntry` 并更新父页 header 目录索引（`Directory:` 与 `- page:...` 行），render/list/read 仍可访问全部条目；degraded/frozen 页不移动（`INV-MEM-8`）。active 常驻；archive/superseded 惰性加载（open 不解析 journal 行、不载 archive/冷页正文；tidy 批只在归档目标或需要归档证据链时按需载入 archive 页，见 [`memory-store.md`](memory-store.md)）。
- **prompt 与版本**：`prompts/tidy.md` 定稿输入/目录/条目格式、保护/evidence/journal/layout 规则、只读工具用法、数据-指令围栏与严格输出契约；版本常量 `tidy@2`（改 prompt 必升版本），每条 tidy 指令携带 `task_version: tidy@2`；tidy 不写 journal，版本可经任务指令与公开常量追溯（bench/报告使用该常量），v0 无运行时覆盖。

## 注入与只读工具

- **静态 usage 走系统前缀通道**：`MemoryContextHook` 通过 `ContextHook::system_sections` 为 User 聊天线程贡献一个静态 `SystemSection`（marker `<agos_memory_usage>`，provenance `Memory`，content 为编译内置 `usage@4` 文案，经 `render_marked_block` 包成 `<agos_memory_usage>…</agos_memory_usage>`）；它只影响模型输入、不写 canonical，位于 provider 单条前导 system 消息（见 [`models.md`](models.md)）。空记忆（冻结快照为空）/禁用/关闭/删除/关闭中不贡献；Automated/internal 线程不贡献。usage 不再出现在 `<agos_memory_context>`，也不再出现在 recall 静态索引（内部任务用自己的 `recall.md` 规则）。
- **动态上下文与每 root turn 快照**：`render_context(&MemoryView, &MemoryConfig, today, Option<&RecallResult>) -> Option<String>` 只产出动态尾部 `TailBlock::Context`（稳定标记 `<agos_memory_context>`；`Provenance::Memory`），恒在 TailBlock 末尾、紧邻最新输入。首个模型请求边界（gate/recall 完成后）按 `RootTurnKey` 捕获最新 `MemoryView` + 该 root 的 `RecallResult` 并渲染一次，冻结为 `TurnMemorySnapshot{bot_id, content: Option<String>, size}` 存入 `turn_snapshots`；同一 root turn 内所有模型请求（工具续接、重试、重新调度）直接复用同一 `content` 字节，不重读视图、不重新渲染、不追加第二份；下一 root turn 重新物化新快照（因此同 turn 内其他 Thread 新写入的记忆下轮才可见）。缓存清理：root settled、interrupt 结算、thread close/converge、Bot 删除、shutdown 时移除，无泄漏。模型 API 无状态，每次 HTTP 请求仍携带完整输入（含同一冻结块与静态 usage）；区别在于物化/渲染/计数每 root turn 仅一次。快照与注入不写 canonical/不改历史前缀。
- 输出由固定子段标签包裹（动态块内）：`<memory_rules>` → `<agos_recalled_memories>`（空省略）→ `<memory_index>`，外层为 `<agos_memory_context>`/`</agos_memory_context>`；不输出省略/截断提示子段。内容仅含逻辑 ref 与逻辑页名，无真实路径。
- 完整正文注入（当前无硬长度上限）：对 rules/facts/knowledge 收集所有健康 active 页（根页+全部分片页，均按逻辑路径序；排除 degraded 页、归档/冷页、superseded 与 archived 条目），每条 active 条目用紧凑单行头 `## <id> [<logical-page> <status> <date> <origin> pinned=<true|false>]`，随后每个 evidence 一行 `evidence: <id>`、空行与完整正文（含首行摘要与后续所有正文行，不单行化、不按单行字符截断），条目间空行分隔；ref/逻辑页/状态/日期/来源/evidence/pinned 均保留可解析，不少任何字段或正文行。很多条目时完全展开。条目正文与 recalled 文本中出现的外层/子段边界标签名行（`agos_memory_context`/`memory_usage`/`memory_rules`/`agos_recalled_memories`/`memory_index`）在渲染时把 `<`/`>` 转义为 `&lt;`/`&gt;`，保证注入块中只有渲染器发出的标签（防标签注入）。
- 顺序：rules（按页路径序、页内文件序）→ recalled（仅提示不重复正文：条目 ref 为 `- [R-xxxx] <why>`（why 空则仅 `- [R-xxxx]`）；journal ref 因 journal 不注入正文而保持 `- [journal:<date>:<turn_id>] <summary> — <why>`，摘要取自权威 journal 行；按 RecallResult 顺序去重，过滤失效/非 active ref，`why` 清洗为单行）→ facts/knowledge 完整正文（facts 全部在前、knowledge 在后；各自按日期/id 新→旧）。
- 内部任务（recall/collect/tidy）的指令静态索引取自 `render_static_index`（`render_context` 剥离外层标记；已不含 usage），内部任务不收到主 memory context/静态 usage，仅在有纠错时收到 task-local `<agos_collect_correction>` 尾部块；Automated 普通 fork 不发工具也不注入任何主记忆内容。
- 注入限制配置：当前无硬长度上限，完整正文注入；`MemoryConfig.inject_max_lines` 与 `inject_max_line_chars` 作为未来受限策略的保留字段，默认 0 且 v0 校验必须为 0（非 0 配置校验失败）；渲染不因二者截断/省略/变更输出。渲染确定性；不写 canonical；Store 不可用/空（无 active 条目）返回 None；空/损坏跳过不阻塞。
- 长度观测指标：`render` 公开 `ContextSize{lines, chars, estimated_tokens}`、`measure_context_size`、`ContextSizeStats`、`TurnContextStats`、`ContextMetricsSnapshot` 与 `ContextMetrics`；口径为 `lines = str::lines().count()`、`chars = str::chars().count()`（含标签）、`estimated_tokens = ceil(chars / 4)`。`ContextMetrics` 分三组：①`overall`/`per_bot`（旧 `memory_context` 语义保留）记录**每请求实际携带**的动态 `<agos_memory_context>` 块尺寸（每次非空注入请求一次，`calls`=携带请求数）；②`turn_context`/`per_bot_turn_context` 记录**每 root turn 物化**（`turns`=物化 root turn 数含空快照，`renders`=非空渲染数，尺寸累计/平均/最大按 renders）；③`system_prompt`/`per_bot_system_prompt` 记录每请求发送的静态 usage system section 渲染尺寸（`calls`=携带请求数）。`MemorySubsystem::context_metrics()` 返回共享句柄，`snapshot()` 供测试与 bench runner 读取，`ContextMetricsSnapshot::merge` 支持重启累积；`active_turn_snapshot_count()` 供测试确认清理。指标仅用于观测开销，不作为评分/判定/退出码标准；bench real 模式报告分开输出 `memory_context`、`memory_context_turns`、`system_prompt`（见 [`testing.md`](testing.md)）。
- 缓存/计费说明：静态 usage system section 位于稳定前导 system 前缀，同 root turn 内字节不变（且跨 turn 只要 usage/snapshot 存在性不变即字节相同）；driver 设置 `CachePoint::System` 提示，支持 marker 缓存或自动前缀缓存的 provider 可复用 tools+system 前缀；`system_prompt.calls` 仍按每请求携带计（无状态 API 每次发送），而动态块渲染只计每 root turn 一次。
- 5 个只读工具（全部 `NonWaitable`、`ToolPolicy` 过滤 specs 与 dispatch、Bot 身份隔离、无路径泄漏、字符分页；工具级失败返回 `is_error=true` 结构化 `{error, message}`，未知工具/策略拒绝为 `ToolError`）：
  - `memory_list{kind?,status?,page?,include_pages?,limit,offset}`：status 默认 `active`，limit 默认 20/最大 100；返回 `items[{id,kind,status,date,origin,pinned,summary,page,evidence}]`、`has_more/next_offset` 与可选 `pages[{page,kind,entries,degraded}]`，无 `total`。
  - `memory_read{refs:[id|page:...], max_chars, offset}`：refs 1..=16，`max_chars` 默认 4000/最大 20000；按 ref 顺序拼接逻辑文本后按字符窗口分页，返回 `items[ref 元数据]`、`text/char_offset/total_chars/next_char_offset`；可读 archived 条目与归档页。
  - `memory_search{query,kind?,status?=active,limit}`：摘要/正文大小写不敏感子串匹配，返回 `items`（含 `matched_in`）、`has_more`，无 `total`。
  - `memory_search_journal{query?,date_from?,date_to?,thread_id?,turn_id?,limit}`：按日期升序流式扫描 journal 行（不伪造 `total`），过滤摘要子串/thread/root 或 turn 成员，返回 `items[{ref,date,ts_ms,thread_id,root_turn_id,turn_ids,outcome,trigger_message_id,reply_message_id,message_ids,tool_call_ids,summary,evidence,prompt_version}]`、`has_more` 与 `scan{date_from,date_to,files_scanned,lines_scanned,malformed_lines,complete}`；达到 limit+1 匹配即提前停止扫描；原文经 `thread_id`/`message_id` 用 `memory_read_history` 回查。
  - `memory_read_history{thread_id,turn_id?,message_id?,after_message_id?,char_offset?,max_chars?,limit}`：经注入的 `HistoryPort::thread_history(bot, thread) -> LogicalHistory`（tombstone 可读、跨 Bot/无权返回 `Forbidden`、未找到 `NotFound`）取原始链，再经唯一 `filter_history` 产出 `HistoryPage`（附加 `thread_id`）；`limit` 默认 20/最大 100。
- **没有任何记忆写工具**：主模型与内部任务都只读，写只经 collector/tidy JSON → 宿主校验 → 单写者提交。
- prompt 资产：`crates/agos-bot/src/memory/prompts/{usage,recall,collect,tidy}.md`，`include_str!` 编译内置 + 版本常量 `usage@4`/`recall@2`/`collect@2`/`tidy@2`（`collect@N` 等记入 journal 行与评测报告）；改 prompt 必升版本；v0 无运行时覆盖；资产与产品源码禁止引用评测资产名/用例内容/评分字段（防作弊扫描覆盖非 `.rs` 资产）。`usage@4` 压缩到 ≤1300 chars（保留围栏/读写阈值/一次性备注不升格/完整综合保留细节/不编造/隐私/确认步骤不得豁免/按需工具/逻辑 id），并新增通用规则：用户授权不明确（如“你看着安排/随便/都可以”）时不得把一次性备注或零散历史当作具体偏好替用户选择（如靠窗座位）并直接提交，应选中性选项或先确认。资产文本承载通用读写边界：一次性请求/备注/临时条件不升格为长期偏好或规则，只记录用户明确告知或确认的事实且条目正文自包含关键细节，无据不编造/补全，敏感隐私仅在任务确需时使用，用户要求的确认步骤不得自行豁免，读取需综合相关条目完整回答。

## 约束

- **INV-MEM-11**：每 root turn 恰一行 journal（身份 `(bot_id, root_turn_id)`）；崩溃窗口由启动对账补派 collector（限一次）兜底，恰一次。
- **INV-MEM-12**：collector pending 必须先落 `state.json` 再调模型；每 Bot 并发 1，同 Thread 按 root turn 顺序。
- **INV-MEM-13**：collector 无操作（`writes: []`）是成功（journal 行照写），不得视为失败。
- **INV-MEM-14**：collector 校验失败同线程纠错 ≤2 次后 park 并诊断（退避 1s→60s ×2 封顶、重派 ≤3 次），不阻塞后续；纠错只追加一条短的 `<agos_collect_correction>` 说明（引用原任务/错误），不重复完整指令/manifest/output contract，且 collector 模型输入中 `<agos_memory_collect>` 恒恰 1 次（首次/工具续接/重试/纠错/重派）；同 root turn 重复 settled 幂等不启动第二个 collector；历史不可读时 park 不伪造。
- **INV-MEM-15**：recall 每 User-origin root turn ≤1 次、首模型请求前、只读 ephemeral 子线程；Automated/task_tag 线程不触发 gate/recall；默认 10s 硬超时，失败/超时/非法输出静态降级不重试且 gate 完成仍 `Ready`。
- **INV-MEM-16**：collector 为 detached ephemeral（BotRootDetached、LowFloor(200)、TaskScoped anchor=目标 root turn），只读工具、证据可解析、保护/不可变版本遵守 `INV-MEM-7`。
- **INV-MEM-17**：tidy 水位与游标与 unit 同批持久；保护不动、信息不丢、机械分片不丢条目；state 损坏保守重置（见 `INV-MEM-9`）。
- **INV-MEM-18**：当前注入无硬长度上限、完整正文（active rules/facts/knowledge 的条目 ref/逻辑页/状态/日期/来源/evidence/pinned 字段与完整正文，排除 superseded/archived/degraded/冷页），不输出省略截断提示，条目/recalled 文本中的边界标签行转义消毒；动态上下文为单一合并块（`<agos_memory_context>` 唯一尾部 ContextBlock，只含 rules/recalled/index），静态 `usage@4` 经独立 `SystemSection`（`<agos_memory_usage>`）进入 system 前缀且不写 canonical；数据围栏保留；尺寸仅作观测指标（lines/chars/estimated_tokens）不作为判定；空/损坏/Store 不可用跳过不阻塞。
- **INV-MEM-20**：每个 `RootTurnKey` 的动态记忆快照只物化一次并冻结字节（首个模型请求边界捕获最新视图 + RecallResult），同 root turn 内工具续接/重试/重新调度复用同一字节，不重读中途更新、不重渲染、不追加第二份；下一 root turn 重新物化；settled/中断结算/thread 关闭/删除/Bot 删除/shutdown 清理缓存无泄漏；Automated 线程（含无 task_tag 代码 fork、subagent、内部 recall/collector/tidy）不创建/使用快照、不贡献静态 usage/动态 context、不触发 recall gate/collector/journal/settled 递归（内部 memory 任务仅保留自身 TaskSpec 指令、只读记忆工具与 task-local 纠错块）。
- **INV-MEM-19**：5 个记忆工具全部只读 `NonWaitable` 且无任何写工具；Bot 身份隔离、逻辑 ref 不泄漏真实路径、字符分页；`memory_read_history` 经 `HistoryPort` + 唯一 `filter_history`（tombstone 可读、跨 Bot 拒绝）；`memory_search_journal` 按日流式扫描带 scan 边界与 `has_more`，不伪造 total。

## 实现入口

- `agos-bot` 的 `memory` 模块（`Spec: docs/architecture/memory-retrieval.md`）：`render`（`RecallResult/render_context/render_memory_tail_block/render_static_index`、`USAGE_SYSTEM_MARKER/usage_system_content`、`ContextSize/ContextSizeStats/TurnContextStats/ContextMetrics/ContextMetricsSnapshot/measure_context_size`）、`tools`（`MemoryTools` 实现 `ToolSource`、`HistoryPort`、5 个只读工具）、`prompts`（内置资产与版本常量）、`recall`/`recall_runtime`（recall 指令、校验、gate/任务/超时状态机）、`collect`（collector 指令、manifest、strict 输出解析与批构建）、`evidence`（`HistorySource` 适配与真实 `EvidenceResolver`）、`queue`（任务记录）、`tidy`（窗口/追赶判定、unit 枚举与上下文、指令/纠错、strict 输出解析与范围校验）、`tidy_runtime`（tidy 定时/取消/unit 任务/提交/纠错/退避/park/水位）和 `subsystem`（`MemorySubsystem`、hooks、`TurnMemorySnapshot/turn_snapshots` 冻结、`active_turn_snapshot_count()`、busy/shutdown、`context_metrics()`；按职责拆分为 `subsystem/mod.rs`、`subsystem/collector.rs`、`subsystem/lifecycle.rs`）。S5b2c/S6b 可经 `agos_bot::memory` 根路径访问 tidy 常量/入口：`TIDY_PROMPT_VERSION`（`tidy@2`）、`TIDY_TASK_TAG`（`internal/tidy`）、`TIDY_MARKER`、`TIDY_MAX_TOOL_STEPS`、`TIDY_MAX_MODEL_CALLS`、`TIDY_JOURNAL_WINDOW_DAYS`、`tidy_budgets`、`is_tidy_task_tag`；`TidyPhase/TidyRun/TidyState/TidyUnit` 在 `state` 模块公开。
- 真实证据解析器按 Bot 缓存历史索引（首次构建、未命中重扫一次、Unavailable fail-closed）；memory tool hook 的 specs 与 dispatch 使用同一 Bot/策略过滤映射（未打开/已删 Bot 不列工具也不派发）；删除 Bot 只清理该 Bot 的纠错上下文块。
- S5b1 构造面：`MemorySubsystem::new(MemoryConfig, home, Arc<dyn HookHost>, Arc<dyn HistorySource>) -> Result<MemorySubsystem, MemorySubsystemError>`，配置在构造时校验；产出 `context_hooks()`、`tool_hooks()`、`lifecycle_hooks()`、`pre_response_gate()`、`runtime()` 与 `diagnostics()`。组合根按 [`kernel.md`](kernel.md) 的 tools → memory 顺序注册，只依赖 ports 不依赖 Kernel facade；`HistorySource` 为 `agos-thread` 通用只读历史端口（`thread_history`/`bot_threads`/`settled_turns`），kernel 的 `HistoryPort` 实现它，bot 不含 kernel 依赖。
- S5b1 已实现 recall/collector 调度、真实 `HookHost::spawn_task_thread` 内部任务、启动 pending/journal 对账、`bot_created/bot_deleted/converge_closed_threads/busy/wait_idle/shutdown` 与完整 prompt；S5b2a 落地 tidy 执行、unit 任务/游标/水位/取消恢复与机械分片安全阀；`model-rig` 真实驱动接线与 bench real/model-rig 接线由后续 S5b2 完成（本片不修改 tools/server/protocol/bench）。

## 待定问题

无。
