# 记忆检索、收集与整理

状态：accepted（2027-01-01）

## 范围

负责：

- memory 启动序列（与存储侧共同完成）、journal 对账、recall（turn-start）、collector（turn-end）、tidy。
- 上下文注入 `render_context`、5 个只读记忆工具、数据-指令围栏与预算/省略提示。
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

- 触发条件：时间窗口（默认 03:00–08:00 本地）+ Bot 空闲 + `watermark < yesterday`；空闲追赶不限窗口（防 24/7 忙永不整理）。
- 新 pending 取消在途 tidy（未提交游标不变）；执行身份 `BotRootDetached` + `Ephemeral` + `LowFloor(200)` + `TaskScoped(Fresh)`。
- 按 unit（kind → 页 → journal 日期窗口，单 unit 有界）输出增量 `writes + layout`（未列条目原地保留）；校验：仅当前 unit 范围 ID、保护条目仅原样移动、evidence 只增不丢、journal 硬拒、不删条目。
- 游标与 unit 同批持久；全部 unit 完成才推进 watermark；崩溃从游标续跑。
- 软目标（页 120 行、shard 200 行）只是 prompt 启发；**机械分片安全阀**：页超硬阈值（默认 256KiB 或 2000 行，见 `MemoryConfig`）时按完整条目搬入自动子页并更新索引，不丢条目；helper 语义见 [`memory-store.md`](memory-store.md)。
- active 常驻；archive/superseded 惰性加载（open 不解析 journal 行、不载 archive/冷页）；degraded/frozen 页不移动（见 `INV-MEM-8`）。S5b1 已提供 tidy 窗口/追赶判定、`TidyRun/TidyUnit` 状态与 `tidy` prompt/版本；真实 tidy 任务执行、提交校验与水位推进在 S5b2 落地。

## 注入与只读工具

- 单一 `render_context(&MemoryView, &MemoryConfig, today, Option<&RecallResult>) -> Option<String>` 产出尾部 `ContextBlock` 内容（稳定标记 `<agos_memory_context>`；`render_memory_tail_block` 用 `Provenance::Memory` 与 `StableMarker` 组装 `TailBlock::context`），动态子段 `<agos_recalled_memories>` 空则省略，恒在 TailBlock 末尾、紧邻最新输入（组合根序见 [`kernel.md`](kernel.md)）。
- 输出由固定子段标签包裹：`<memory_usage>`（编译内置 usage 文案）→ `<memory_rules>` → `<agos_recalled_memories>`（空省略）→ `<memory_index>` → `<memory_omission>`（无省略时省略），外层为 `<agos_memory_context>`/`</agos_memory_context>`；内容仅含逻辑 ref 与逻辑页名，无真实路径。
- 顺序：usage → rules（未分片 = 每条 active 规则完整单行 `- [R-xxxx] <summary>`，文件序；分片 = root header 行 + 模块生成页目录 `- page:<path> (<n> entries)` + read 指引）→ recalled（`- [R-xxxx] <summary> — <why>` 或 journal ref `- [journal:<date>:<turn_id>] <summary> — <why>`，按 RecallResult 顺序去重，过滤失效/非 active ref，摘要取自权威条目/journal 行，`why` 清洗为单行）→ facts/knowledge 索引（未分片 = 每条 active 条目 `- [F-xxxx] <YYYY-MM-DD> <summary>`，按日期/id 新→旧；分片同规则目录形式）→ 省略提示（分项精确计数 `rules/recalled/index: N omitted` + read 指引）。
- 内部任务（recall/collect）的指令静态索引取自 `render_static_index`（与 `render_context` 同源但剥离外层 `<agos_memory_context>` 标记），确保内部任务不收到主 memory context 块；内部任务仅在有纠错时收到 `<agos_collect_correction>` 尾部块。
- 预算：`inject_max_lines`（默认见 `MemoryConfig`）限制内容行数（usage/固定标签/read 指引/省略提示不计），`inject_max_line_chars` 限制单行显示字符数；超单行上限或行预算时**整条省略**并计入该分项精确计数，不截断存储；每请求确定性；不写 canonical；Store 不可用/空（无 active 条目且无分片）返回 None。
- 5 个只读工具（全部 `NonWaitable`、`ToolPolicy` 过滤 specs 与 dispatch、Bot 身份隔离、无路径泄漏、字符分页；工具级失败返回 `is_error=true` 结构化 `{error, message}`，未知工具/策略拒绝为 `ToolError`）：
  - `memory_list{kind?,status?,page?,include_pages?,limit,offset}`：status 默认 `active`，limit 默认 20/最大 100；返回 `items[{id,kind,status,date,origin,pinned,summary,page,evidence}]`、`has_more/next_offset` 与可选 `pages[{page,kind,entries,degraded}]`，无 `total`。
  - `memory_read{refs:[id|page:...], max_chars, offset}`：refs 1..=16，`max_chars` 默认 4000/最大 20000；按 ref 顺序拼接逻辑文本后按字符窗口分页，返回 `items[ref 元数据]`、`text/char_offset/total_chars/next_char_offset`；可读 archived 条目与归档页。
  - `memory_search{query,kind?,status?=active,limit}`：摘要/正文大小写不敏感子串匹配，返回 `items`（含 `matched_in`）、`has_more`，无 `total`。
  - `memory_search_journal{query?,date_from?,date_to?,thread_id?,turn_id?,limit}`：按日期升序流式扫描 journal 行（不伪造 `total`），过滤摘要子串/thread/root 或 turn 成员，返回 `items[{ref,date,ts_ms,thread_id,root_turn_id,turn_ids,outcome,trigger_message_id,reply_message_id,message_ids,tool_call_ids,summary,evidence,prompt_version}]`、`has_more` 与 `scan{date_from,date_to,files_scanned,lines_scanned,malformed_lines,complete}`；达到 limit+1 匹配即提前停止扫描；原文经 `thread_id`/`message_id` 用 `memory_read_history` 回查。
  - `memory_read_history{thread_id,turn_id?,message_id?,after_message_id?,char_offset?,max_chars?,limit}`：经注入的 `HistoryPort::thread_history(bot, thread) -> LogicalHistory`（tombstone 可读、跨 Bot/无权返回 `Forbidden`、未找到 `NotFound`）取原始链，再经唯一 `filter_history` 产出 `HistoryPage`（附加 `thread_id`）；`limit` 默认 20/最大 100。
- **没有任何记忆写工具**：主模型与内部任务都只读，写只经 collector/tidy JSON → 宿主校验 → 单写者提交。
- prompt 资产：`crates/agos-bot/src/memory/prompts/{usage,recall,collect,tidy}.md`，`include_str!` 编译内置 + 版本常量 `usage@1`/`recall@1`/`collect@1`/`tidy@1`（`collect@N` 等记入 journal 行与评测报告）；改 prompt 必升版本；v0 无运行时覆盖；资产与产品源码禁止引用评测资产名/用例内容/评分字段（防作弊扫描覆盖非 `.rs` 资产）。

## 约束

- **INV-MEM-11**：每 root turn 恰一行 journal（身份 `(bot_id, root_turn_id)`）；崩溃窗口由启动对账补派 collector（限一次）兜底，恰一次。
- **INV-MEM-12**：collector pending 必须先落 `state.json` 再调模型；每 Bot 并发 1，同 Thread 按 root turn 顺序。
- **INV-MEM-13**：collector 无操作（`writes: []`）是成功（journal 行照写），不得视为失败。
- **INV-MEM-14**：collector 校验失败同线程纠错 ≤2 次后 park 并诊断（退避 1s→60s ×2 封顶、重派 ≤3 次），不阻塞后续；历史不可读时 park 不伪造。
- **INV-MEM-15**：recall 每 root turn ≤1 次、首模型请求前、只读 ephemeral 子线程；默认 10s 硬超时，失败/超时/非法输出静态降级不重试且 gate 完成仍 `Ready`。
- **INV-MEM-16**：collector 为 detached ephemeral（BotRootDetached、LowFloor(200)、TaskScoped anchor=目标 root turn），只读工具、证据可解析、保护/不可变版本遵守 `INV-MEM-7`。
- **INV-MEM-17**：tidy 水位与游标与 unit 同批持久；保护不动、信息不丢、机械分片不丢条目；state 损坏保守重置（见 `INV-MEM-9`）。
- **INV-MEM-18**：注入有界（总行预算 200 + 精确省略计数）、单一合并块（`<agos_memory_context>` 唯一尾部 ContextBlock）+ 数据围栏，不写 canonical；空/损坏/Store 不可用跳过不阻塞。
- **INV-MEM-19**：5 个记忆工具全部只读 `NonWaitable` 且无任何写工具；Bot 身份隔离、逻辑 ref 不泄漏真实路径、字符分页；`memory_read_history` 经 `HistoryPort` + 唯一 `filter_history`（tombstone 可读、跨 Bot 拒绝）；`memory_search_journal` 按日流式扫描带 scan 边界与 `has_more`，不伪造 total。

## 实现入口

- `agos-bot` 的 `memory` 模块（`Spec: docs/architecture/memory-retrieval.md`）：`render`（`RecallResult/render_context/render_memory_tail_block/render_static_index`）、`tools`（`MemoryTools` 实现 `ToolSource`、`HistoryPort`、5 个只读工具）、`prompts`（内置资产与版本常量）、`recall`/`recall_runtime`（recall 指令、校验、gate/任务/超时状态机）、`collect`（collector 指令、manifest、strict 输出解析与批构建）、`evidence`（`HistorySource` 适配与真实 `EvidenceResolver`）、`queue`/`tidy`（任务记录、时间与 tidy 资格接口）和 `subsystem`（`MemorySubsystem`、hooks、collector 串行队列、启动对账、busy/shutdown）。
- 真实证据解析器按 Bot 缓存历史索引（首次构建、未命中重扫一次、Unavailable fail-closed）；memory tool hook 的 specs 与 dispatch 使用同一 Bot/策略过滤映射（未打开/已删 Bot 不列工具也不派发）；删除 Bot 只清理该 Bot 的纠错上下文块。
- S5b1 构造面：`MemorySubsystem::new(MemoryConfig, home, Arc<dyn HookHost>, Arc<dyn HistorySource>) -> Result<MemorySubsystem, MemorySubsystemError>`，配置在构造时校验；产出 `context_hooks()`、`tool_hooks()`、`lifecycle_hooks()`、`pre_response_gate()`、`runtime()` 与 `diagnostics()`。组合根按 [`kernel.md`](kernel.md) 的 tools → memory 顺序注册，只依赖 ports 不依赖 Kernel facade；`HistorySource` 为 `agos-thread` 通用只读历史端口（`thread_history`/`bot_threads`/`settled_turns`），kernel 的 `HistoryPort` 实现它，bot 不含 kernel 依赖。
- S5b1 已实现 recall/collector 调度、真实 `HookHost::spawn_task_thread` 内部任务、启动 pending/journal 对账、`bot_created/bot_deleted/converge_closed_threads/busy/wait_idle/shutdown` 与完整 prompt；S5b2 继续 tidy 执行、`model-rig` 真实驱动接线与 bench real/model-rig 接线（本片不修改 tools/server/protocol/bench）。

## 待定问题

无。
