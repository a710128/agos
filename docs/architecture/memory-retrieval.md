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
- **journal 对账**：经通用 `HistorySource::settled_turns(bot)`（kernel 从 durable turns/历史投影派生已终态 root turn，跳过已被 `turn.resumed` 保持开放的 root）找出“已终态 root turn 但无 journal 行”（按 `(bot_id, root_turn_id)`）的项，补派 collector（限一次、权限内、已存在 journal 或 pending 时跳过），量小成本可控；跨重启由 pending 落盘 + journal 身份兜底恰一次。
- 重启后开放 root turn 无 RecallResult 缓存 → 静态降级（auto-resume 的 restart synthetic 触发批次直接 `Proceed`，不建 recall 线程）；新 root turn 正常走 gate。
- 缺段/Store 结构损坏/tx 损坏仍 fail-closed（不静默空/截断）；空/损坏/Store 不可用时注入跳过不阻塞。

## Recall（turn-start）

- 每 root turn ≤1 次、在首模型请求前、经 pre-response gate。空记忆/关闭短路（不建线程、不调模型、直接 `Ready`）。
- 配置：ephemeral `SourceSubthread` + `EqualSource` + `TaskScoped`（anchor=触发批次原文 + 配置的最近条数/字符窗口，默认见 `MemoryConfig`）+ 只读工具 + 独立后台 driver。
- 输入含 `current_date`、静态索引摘要（与 `render_context` 同源）、输出契约与数据-指令围栏。输出严格 JSON：`{"relevant":[{"ref","why"}],"missing"?}`。
- 模块按权威快照校验 ref/active/数量（≤配置上限、`why` 清洗限长、无路径）；摘要由模块从权威快照渲染，不信任模型引文。
- 默认 **10s 硬超时**（可配置；配置文档突出 5s 档建议）/失败/非法输出 → 静态降级、不重试（attempt 内部状态 Degraded，gate 完成仍 `Ready`）；超时/失败/非法输出都调 `complete_turn_gate(gat_, Ready)` 继续激活。超时同时经任务 `budgets.deadline_ms` 与 `HookHost::schedule_callback` 注入时钟定时器（`ManualClock` 可测）；任何已取消/已超时/已被替换 attempt 的迟到结果一律丢弃。
- 缓存 `RecallResult(root_key)`：同 root turn 续接/重试复用，按最新快照过滤失效 ref；每 root turn 至多建一次 recall attempt（`recall_seen`）；gate pending 期间后到 steer 不重开 recall；interrupt 清 gate 并级联取消（SourceSubthread），同时清理 recall attempt 与缓存；`GateOutcome::Declined` 拒绝该 root turn 激活（输入留 pending inbox）。
- 校验细节：strict JSON 拒绝未知字段；ref 必须为当前 active 条目逻辑 ID 或 `journal:YYYY-MM-DD:turn_id`（日期文件存在且该行 `root_turn_id`/`turn_ids` 命中）；数量 ≤ `recall_max_items`；`why` 去控制字符/换行限 160 字符且不含路径；重复 ref 去重；空 `relevant` 合法。

## Collector（turn-end）

- 触发：`on_turn_settled`（每 `RootTurnKey` 恰一次，见 `INV-THR-6`）→ 锁内 O(1) busy ingress（busy++，先于异步派发）→ **pending 先落 `state.json` 再调模型** → 每 Bot 串行队列取出（每 Bot 并发 1）→ retire 前保持 busy。
- 执行：`BotRootDetached` + `Ephemeral` + `LowFloor(200)` + `TaskScoped`（anchor=目标 root turn）+ 只读工具（核实/去重）+ 独立后台 driver；任务 tag `internal/collect`、稳定标记 `<agos_memory_collect>`；严格 JSON `{summary, writes[], layout?}` → 宿主校验 → 单批提交（journal 行 + 条目 ops + 清 pending）→ retire（幂等、ephemeral 零持久行、busy 在 retire 后清理）。`writes` 操作 schema 与 `layout`（仅列变更页 header 的逻辑页列表）由 strict 解析器与 `plan_batch` 双重校验；evidence 必须解析到源 user/client 消息或既有证据链，模型引用/路径一律不信任。
- 内部任务（recall/collector）经 TaskScoped own tail 看到自身 init hint、助手输出与工具结果，支持真实多步只读工具循环；源线程 anchor 之后消息不泄漏（见 [`threads.md`](threads.md) `INV-THR-7`）。
- pending manifest 在每次 dispatch 前先以 pending-only 批更新 `state.json`（`attempts` = 已用派发次数），再 spawn 模型任务；`next_retry_at`/纠错计数/定时器为进程内状态，不新增持久字段（崩溃后按 pending `attempts` + 历史重派生 outcome 继续或 park）。pending 落盘前崩溃窗口由启动 journal 对账兜底。
- 无操作（`writes: []`）是成功（journal 行照写）；校验/解析失败同线程发纠错并注入 `<agos_collect_correction>` 尾部 ContextBlock（含 `previous_error` 摘要），≤ `collector_max_corrections`（默认 2）后 park 并诊断；任务失败/提交失败按注入时钟退避 `collector_backoff_base_ms × 2^(failures-1)` 封顶 `collector_backoff_max_ms`（默认 1s→60s）重派 ≤ `collector_max_dispatch`（默认 3），不阻塞后续；park 计入 `ParkedRemain` 不阻塞 Idle；同 Thread 严格按 root turn 顺序，每 Bot 并发 1。
- 源已删/历史尾部未持久：detached ephemeral ForkFrom 允许从仍注册的 Terminated/Deleted 源捕获前缀；只读历史端口（tombstone 可读）仍可完成；历史不可读 → park + 诊断，不伪造。最终回复经 `HistorySource::thread_history` 按 `final_reply_message_id` 回查；内部任务不注入主 `memory_context`，工具策略只允许 5 个只读记忆工具。
- 每 root turn 恰一行 journal；崩溃窗口（终态 root turn 未落 journal）由启动对账补派兜底。

## Tidy

- **触发与时序（无 sleep/轮询）**：本地时间来自注入时钟加 `MemoryConfig.tidy_timezone_offset_minutes`（默认 UTC），窗口 `tidy_window_start_hour..end_hour`（默认 03:00–08:00）。Bot 空闲指无 collector 排队/活跃任务、无 recall 在途且 `state.pending` 为空；当 `watermark < yesterday`（或存在未完成 run 且 `run.target_date < today`）时启动。首次整理（`watermark=null`）在窗口外等待窗口；已有水位时窗口外空闲追赶不限窗口（窗口已过当天 `end_hour`，或水位早于前天，防 24/7 忙永不整理）；持久 run 恢复不受窗口限制。通过 `HookHost::schedule_callback/cancel_callback` 安排下一次检查/退避/过期，完成、取消或 park 后重挂；Bot 空闲事件（collector/recall 清理）补触发，无 lost wake。时刻由 `ManualClock` 驱动；多 Bot 独立 timer/水位/任务队列，不跨 Bot 写。仅整理完整本地日 `target_date < today`（新建 run 取 `yesterday`）。
- **取消与忙计数**：新 pending 到达或新 collector 排队即取消在途 tidy（interrupt/retire 任务线程、清 timer、释放 busy；未提交游标/页面不变；提交前再次检查取消与 pending，迟到结果丢弃）；取消/完成/失败/park 后清理 busy；park 计入 `ParkedRemain`（同 target 当日不再自动重试，次日或新 run 解除）。Bot 删除/关闭/shutdown 取消任务、timer 与 parked；`ExtensionRuntime` busy/idle 直接使用同一计数（无第二份 tracking）。
- **执行身份**：每 unit 申请一个真实 scheduler 内部任务，`TaskOrigin::Fresh`、`Durability::Ephemeral`、`Ownership::BotRootDetached`、`PriorityPolicy::LowFloor(200)`、`ProjectionScope::TaskScoped(TaskWindow{recent:0, anchor:Fresh})`、`driver: None`（后台 driver）、`ToolPolicy::Allow(5 个只读记忆工具)`、`task_tag=internal/tidy`、`budgets`（`TIDY_MAX_TOOL_STEPS=8`、`TIDY_MAX_MODEL_CALLS=16`）、`hint=tidy 指令`；模型输入=该 Fresh 指令 + 本任务 own tail（含只读工具结果）。`task_tag`/Internal 抑制 memory 上下文与递归 hooks；只读工具可查条目/页/journal/历史。retire 幂等零持久行；源删除/Bot 删除按 ownership。
- **unit 划分与遍历**：按 `kind`（rules→facts→knowledge）→ 活动页 → journal 日期窗口顺序；页遍历按路径升序并在 job 启动/恢复时快照可见活动页集合（当前 unit 产生的新子页不会在同一 run 额外成为 unit），只含快照内条目（`id.number <= snapshot_max_id`）或有 degraded 诊断的页；journal 窗口从 `watermark` 之后到 `target_date` 的现存日期按最多 7 天分组。每 unit 只给当前页/日期窗口的条目、journal 行与活动页目录，不一次给全量。输出严格 JSON `{"writes":[...],"layout":null|[...]}`（两字段必填；无操作 `writes:[]` 成功；未列条目原地保留）：op 仅 `update/replace/merge/archive/move`（tidy 禁止 add/物理删除/journal 写入），新版本 `origin=tidy`；layout 仅列变更页 header。校验：仅当前 unit 范围且不超快照的 ID、保护条目仅允许原样 `move`（不可增改合并归档）、evidence 只增不丢、只读/健康页约束、layout 页属于本 unit 页/移动目标/范围条目所在页且合法路径、`plan_batch` 的条目守恒/ID 单调/保护/路径/degraded 规则。校验失败同线程发纠错（复用内部任务 correction 尾块，`<= collector_max_corrections` 默认 2）后 park 诊断；任务失败/提交失败按注入时钟退避 `collector_backoff_base_ms × 2^(failures-1)` 封顶 `collector_backoff_max_ms` 重试 `<= collector_max_dispatch` 后 park；不推进游标、不半写、不阻塞 collector/主线程。
- **状态、提交与水位**：`state.tidy.run` 为 `{target_date, phase, cursor, snapshot_max_id, unit_seq}`；`phase` 为 `pages|journal|finalize`，`cursor` 为最后已提交的 `TidyUnit{kind,page,date_from,date_to}`（null 表示当前阶段起点），`unit_seq` 为已提交 unit 数；每个 unit 的页面/条目变更与更新后的 `cursor/phase/unit_seq` 在同一个 `Batch{actor:Tidy}` 原子提交（redo-tx），不含 journal。全部 unit 完成后用单独原子 state-only 批推进 `watermark = max(old, target_date)` 并清 `run`（空 tidy 同路径成功，不调用模型）；`watermark` 只前进不倒退，只推进到 `< today` 的完整日。崩溃/重启从持久 `cursor` 续跑（不重复已完成 unit/页半批）；`state.json` 损坏按保守水位规则（`INV-MEM-9`）。journal 只追加不改写。
- **无限累积治理**：软目标（页 `tidy_page_soft_lines=120`、shard `tidy_shard_soft_lines=200`）只是 prompt 启发；**机械分片安全阀**由模块独立于模型执行：任一页超硬阈值（默认 `shard_hard_bytes=256KiB` 或 `shard_hard_lines=2000`，见 `MemoryConfig`）即按完整条目搬入 `<page-stem>/part-NN.md` 并原子提交，单条超大条目完整保留不拆。每个成功 tidy unit 提交前把当前页安全阀 ops 并入同一批（模型 no-op 也执行）；每次 store 提交前（所有 actor）也对本次触及的健康页执行同一安全阀；模型校验失败/任务失败在 park 前由模块对所有健康非 degraded/frozen 活动页单独执行安全阀原子提交（不推进游标/水位），因此即使模型无效单页仍有界。安全阀按完整条目 `MoveEntry` 并更新父页 header 目录索引（`Directory:` 与 `- page:...` 行），render/list/read 仍可访问全部条目；degraded/frozen 页不移动（`INV-MEM-8`）。active 常驻；archive/superseded 惰性加载（open 不解析 journal 行、不载 archive/冷页正文；tidy 批只在归档目标或需要归档证据链时按需载入 archive 页，见 [`memory-store.md`](memory-store.md)）。
- **prompt 与版本**：`prompts/tidy.md` 定稿输入/目录/条目格式、保护/evidence/journal/layout 规则、只读工具用法、数据-指令围栏与严格输出契约；版本常量 `tidy@2`（改 prompt 必升版本），每条 tidy 指令携带 `task_version: tidy@2`；tidy 不写 journal，版本可经任务指令与公开常量追溯（bench/报告使用该常量），v0 无运行时覆盖。

## 注入与只读工具

- 单一 `render_context(&MemoryView, &MemoryConfig, today, Option<&RecallResult>) -> Option<String>` 产出尾部 `ContextBlock` 内容（稳定标记 `<agos_memory_context>`；`render_memory_tail_block` 用 `Provenance::Memory` 与 `StableMarker` 组装 `TailBlock::context`），动态子段 `<agos_recalled_memories>` 空则省略，恒在 TailBlock 末尾、紧邻最新输入（组合根序见 [`kernel.md`](kernel.md)）。
- 输出由固定子段标签包裹：`<memory_usage>`（编译内置 usage 文案，含数据-指令围栏）→ `<memory_rules>` → `<agos_recalled_memories>`（空省略）→ `<memory_index>`，外层为 `<agos_memory_context>`/`</agos_memory_context>`；不输出省略/截断提示子段。内容仅含逻辑 ref 与逻辑页名，无真实路径。
- 完整正文注入（当前无硬长度上限）：对 rules/facts/knowledge 收集所有健康 active 页（根页+全部分片页，均按逻辑路径序；排除 degraded 页、归档/冷页、superseded 与 archived 条目），每条 active 条目注入完整块：条目头 `## <id>`、`page: <logical-page>`、`status/date/origin/evidence/pinned` 字段与完整正文（含首行摘要与后续所有正文行，不单行化、不按单行字符截断），条目间空行分隔。很多条目时完全展开。条目正文与 recalled 文本中出现的外层/子段边界标签名行（`agos_memory_context`/`memory_usage`/`memory_rules`/`agos_recalled_memories`/`memory_index`）在渲染时把 `<`/`>` 转义为 `&lt;`/`&gt;`，保证注入块中只有渲染器发出的标签（防标签注入）。
- 顺序：usage → rules（按页路径序、页内文件序）→ recalled（仅提示不重复正文：条目 ref 为 `- [R-xxxx] <why>`（why 空则仅 `- [R-xxxx]`）；journal ref 因 journal 不注入正文而保持 `- [journal:<date>:<turn_id>] <summary> — <why>`，摘要取自权威 journal 行；按 RecallResult 顺序去重，过滤失效/非 active ref，`why` 清洗为单行）→ facts/knowledge 完整正文（facts 全部在前、knowledge 在后；各自按日期/id 新→旧）。
- 内部任务（recall/collect）的指令静态索引取自 `render_static_index`（与 `render_context` 同源但剥离外层 `<agos_memory_context>` 标记），确保内部任务不收到主 memory context 块；内部任务仅在有纠错时收到 `<agos_collect_correction>` 尾部块。
- 注入限制配置：当前无硬长度上限，完整正文注入；`MemoryConfig.inject_max_lines` 与 `inject_max_line_chars` 作为未来受限策略的保留字段，默认 0 且 v0 校验必须为 0（非 0 配置校验失败）；渲染不因二者截断/省略/变更输出。每请求确定性；不写 canonical；Store 不可用/空（无 active 条目）返回 None；空/损坏跳过不阻塞。
- 长度观测指标：`render` 公开 `ContextSize{lines, chars, estimated_tokens}` 与 `measure_context_size`，口径为 `lines = str::lines().count()`（换行终止行数）、`chars = str::chars().count()`（完整渲染块含标签/usage 的 Unicode scalar 数）、`estimated_tokens = ceil(chars / 4)`（`ESTIMATED_TOKENS_CHARS_PER_TOKEN=4`，无 tokenizer 依赖）。`MemorySubsystem` 每次实际生成并注入 `<agos_memory_context>` 时把尺寸记录到共享 `ContextMetrics`（`calls`、累计与 `max`，平均由累计/calls 计算；空/跳过不计数），按 Bot 与 overall 聚合；`MemorySubsystem::context_metrics()` 返回共享句柄，`snapshot()` 供测试与 bench runner 读取，`ContextMetricsSnapshot::merge` 支持重启累积。指标仅用于观测开销，不作为评分/判定/退出码标准；后续降开销优化（prompt/recall/topic 分片）再据此调整。
- 5 个只读工具（全部 `NonWaitable`、`ToolPolicy` 过滤 specs 与 dispatch、Bot 身份隔离、无路径泄漏、字符分页；工具级失败返回 `is_error=true` 结构化 `{error, message}`，未知工具/策略拒绝为 `ToolError`）：
  - `memory_list{kind?,status?,page?,include_pages?,limit,offset}`：status 默认 `active`，limit 默认 20/最大 100；返回 `items[{id,kind,status,date,origin,pinned,summary,page,evidence}]`、`has_more/next_offset` 与可选 `pages[{page,kind,entries,degraded}]`，无 `total`。
  - `memory_read{refs:[id|page:...], max_chars, offset}`：refs 1..=16，`max_chars` 默认 4000/最大 20000；按 ref 顺序拼接逻辑文本后按字符窗口分页，返回 `items[ref 元数据]`、`text/char_offset/total_chars/next_char_offset`；可读 archived 条目与归档页。
  - `memory_search{query,kind?,status?=active,limit}`：摘要/正文大小写不敏感子串匹配，返回 `items`（含 `matched_in`）、`has_more`，无 `total`。
  - `memory_search_journal{query?,date_from?,date_to?,thread_id?,turn_id?,limit}`：按日期升序流式扫描 journal 行（不伪造 `total`），过滤摘要子串/thread/root 或 turn 成员，返回 `items[{ref,date,ts_ms,thread_id,root_turn_id,turn_ids,outcome,trigger_message_id,reply_message_id,message_ids,tool_call_ids,summary,evidence,prompt_version}]`、`has_more` 与 `scan{date_from,date_to,files_scanned,lines_scanned,malformed_lines,complete}`；达到 limit+1 匹配即提前停止扫描；原文经 `thread_id`/`message_id` 用 `memory_read_history` 回查。
  - `memory_read_history{thread_id,turn_id?,message_id?,after_message_id?,char_offset?,max_chars?,limit}`：经注入的 `HistoryPort::thread_history(bot, thread) -> LogicalHistory`（tombstone 可读、跨 Bot/无权返回 `Forbidden`、未找到 `NotFound`）取原始链，再经唯一 `filter_history` 产出 `HistoryPage`（附加 `thread_id`）；`limit` 默认 20/最大 100。
- **没有任何记忆写工具**：主模型与内部任务都只读，写只经 collector/tidy JSON → 宿主校验 → 单写者提交。
- prompt 资产：`crates/agos-bot/src/memory/prompts/{usage,recall,collect,tidy}.md`，`include_str!` 编译内置 + 版本常量 `usage@3`/`recall@2`/`collect@2`/`tidy@2`（`collect@N` 等记入 journal 行与评测报告）；改 prompt 必升版本；v0 无运行时覆盖；资产与产品源码禁止引用评测资产名/用例内容/评分字段（防作弊扫描覆盖非 `.rs` 资产）。资产文本承载通用读写边界：一次性请求/备注/临时条件不升格为长期偏好或规则，只记录用户明确告知或确认的事实且条目正文自包含关键细节，无据不编造/补全，敏感隐私仅在任务确需时使用，用户要求的确认步骤不得自行豁免，读取需综合相关条目完整回答。

## 约束

- **INV-MEM-11**：每 root turn 恰一行 journal（身份 `(bot_id, root_turn_id)`）；崩溃窗口由启动对账补派 collector（限一次）兜底，恰一次。
- **INV-MEM-12**：collector pending 必须先落 `state.json` 再调模型；每 Bot 并发 1，同 Thread 按 root turn 顺序。
- **INV-MEM-13**：collector 无操作（`writes: []`）是成功（journal 行照写），不得视为失败。
- **INV-MEM-14**：collector 校验失败同线程纠错 ≤2 次后 park 并诊断（退避 1s→60s ×2 封顶、重派 ≤3 次），不阻塞后续；历史不可读时 park 不伪造。
- **INV-MEM-15**：recall 每 root turn ≤1 次、首模型请求前、只读 ephemeral 子线程；默认 10s 硬超时，失败/超时/非法输出静态降级不重试且 gate 完成仍 `Ready`。
- **INV-MEM-16**：collector 为 detached ephemeral（BotRootDetached、LowFloor(200)、TaskScoped anchor=目标 root turn），只读工具、证据可解析、保护/不可变版本遵守 `INV-MEM-7`。
- **INV-MEM-17**：tidy 水位与游标与 unit 同批持久；保护不动、信息不丢、机械分片不丢条目；state 损坏保守重置（见 `INV-MEM-9`）。
- **INV-MEM-18**：当前注入无硬长度上限、完整正文（active rules/facts/knowledge 的条目头/字段/正文，排除 superseded/archived/degraded/冷页），不输出省略截断提示，条目/recalled 文本中的边界标签行转义消毒；单一合并块（`<agos_memory_context>` 唯一尾部 ContextBlock）+ 数据围栏，不写 canonical；尺寸仅作观测指标（lines/chars/estimated_tokens）不作为判定；空/损坏/Store 不可用跳过不阻塞。
- **INV-MEM-19**：5 个记忆工具全部只读 `NonWaitable` 且无任何写工具；Bot 身份隔离、逻辑 ref 不泄漏真实路径、字符分页；`memory_read_history` 经 `HistoryPort` + 唯一 `filter_history`（tombstone 可读、跨 Bot 拒绝）；`memory_search_journal` 按日流式扫描带 scan 边界与 `has_more`，不伪造 total。

## 实现入口

- `agos-bot` 的 `memory` 模块（`Spec: docs/architecture/memory-retrieval.md`）：`render`（`RecallResult/render_context/render_memory_tail_block/render_static_index`、`ContextSize/ContextSizeStats/ContextMetrics/ContextMetricsSnapshot/measure_context_size`）、`tools`（`MemoryTools` 实现 `ToolSource`、`HistoryPort`、5 个只读工具）、`prompts`（内置资产与版本常量）、`recall`/`recall_runtime`（recall 指令、校验、gate/任务/超时状态机）、`collect`（collector 指令、manifest、strict 输出解析与批构建）、`evidence`（`HistorySource` 适配与真实 `EvidenceResolver`）、`queue`（任务记录）、`tidy`（窗口/追赶判定、unit 枚举与上下文、指令/纠错、strict 输出解析与范围校验）、`tidy_runtime`（tidy 定时/取消/unit 任务/提交/纠错/退避/park/水位）和 `subsystem`（`MemorySubsystem`、hooks、busy/shutdown、`context_metrics()`；按职责拆分为 `subsystem/mod.rs`、`subsystem/collector.rs`、`subsystem/lifecycle.rs`）。S5b2c/S6b 可经 `agos_bot::memory` 根路径访问 tidy 常量/入口：`TIDY_PROMPT_VERSION`（`tidy@2`）、`TIDY_TASK_TAG`（`internal/tidy`）、`TIDY_MARKER`、`TIDY_MAX_TOOL_STEPS`、`TIDY_MAX_MODEL_CALLS`、`TIDY_JOURNAL_WINDOW_DAYS`、`tidy_budgets`、`is_tidy_task_tag`；`TidyPhase/TidyRun/TidyState/TidyUnit` 在 `state` 模块公开。
- 真实证据解析器按 Bot 缓存历史索引（首次构建、未命中重扫一次、Unavailable fail-closed）；memory tool hook 的 specs 与 dispatch 使用同一 Bot/策略过滤映射（未打开/已删 Bot 不列工具也不派发）；删除 Bot 只清理该 Bot 的纠错上下文块。
- S5b1 构造面：`MemorySubsystem::new(MemoryConfig, home, Arc<dyn HookHost>, Arc<dyn HistorySource>) -> Result<MemorySubsystem, MemorySubsystemError>`，配置在构造时校验；产出 `context_hooks()`、`tool_hooks()`、`lifecycle_hooks()`、`pre_response_gate()`、`runtime()` 与 `diagnostics()`。组合根按 [`kernel.md`](kernel.md) 的 tools → memory 顺序注册，只依赖 ports 不依赖 Kernel facade；`HistorySource` 为 `agos-thread` 通用只读历史端口（`thread_history`/`bot_threads`/`settled_turns`），kernel 的 `HistoryPort` 实现它，bot 不含 kernel 依赖。
- S5b1 已实现 recall/collector 调度、真实 `HookHost::spawn_task_thread` 内部任务、启动 pending/journal 对账、`bot_created/bot_deleted/converge_closed_threads/busy/wait_idle/shutdown` 与完整 prompt；S5b2a 落地 tidy 执行、unit 任务/游标/水位/取消恢复与机械分片安全阀；`model-rig` 真实驱动接线与 bench real/model-rig 接线由后续 S5b2 完成（本片不修改 tools/server/protocol/bench）。

## 待定问题

无。
