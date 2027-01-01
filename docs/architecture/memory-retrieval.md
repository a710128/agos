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

- memory startup 在 storage 打开、段图加载、线程 restore/recover 之后执行（顺序见 [`persistence.md`](persistence.md)）：打开合法 Bot Store（redo-tx roll-forward、撕裂行截断）、journal 对账、载 pending 入队、重挂 tidy。
- **journal 对账**：用 durable turns 投影找出“已终态 root turn 但无 journal 行”（按 `(bot_id, root_turn_id)`）的项，补派 collector（限一次、权限内），量小成本可控；跨重启由 pending 落盘 + journal 身份兜底恰一次。
- 重启后开放 root turn 无 RecallResult 缓存 → 静态降级；新 root turn 正常走 gate。
- 缺段/Store 结构损坏/tx 损坏仍 fail-closed（不静默空/截断）；空/损坏/Store 不可用时注入跳过不阻塞。

## Recall（turn-start）

- 每 root turn ≤1 次、在首模型请求前、经 pre-response gate。空记忆/关闭短路（不建线程、不调模型、直接 `Ready`）。
- 配置：ephemeral `SourceSubthread` + `EqualSource` + `TaskScoped`（anchor=触发批次原文 + ≤6 条/4000 字符窗口）+ 只读工具 + 独立后台 driver。
- 输入含 `current_date`、静态索引摘要（与 `render_context` 同源）、输出契约与数据-指令围栏。输出严格 JSON：`{"relevant":[{"ref","why"}],"missing"?}`。
- 模块按权威快照校验 ref/active/数量（≤8 项、`why` 清洗限长、无路径）；摘要由模块从权威快照渲染，不信任模型引文。
- 默认 **10s 硬超时**（可配置；配置文档突出 5s 档建议）/失败/非法输出 → 静态降级、不重试（attempt 内部状态 Degraded，gate 完成仍 `Ready`）；超时/失败/非法输出都调 `complete_turn_gate(gat_, Ready)` 继续激活。
- 缓存 `RecallResult(root_key)`：同 root turn 续接/重试复用，按最新快照过滤失效 ref；gate pending 期间后到 steer 不重开 recall；interrupt 清 gate 并级联取消（SourceSubthread）；`GateOutcome::Declined` 拒绝该 root turn 激活（输入留 pending inbox）。

## Collector（turn-end）

- 触发：`on_turn_settled`（每 `RootTurnKey` 恰一次，见 `INV-THR-6`）→ 锁内 O(1) busy ingress（busy++，先于异步派发）→ **pending 先落 `state.json` 再调模型** → 每 Bot 串行队列取出（每 Bot 并发 1）→ retire 前保持 busy。
- 执行：`BotRootDetached` + `Ephemeral` + `LowFloor(200)` + `TaskScoped`（anchor=目标 root turn）+ 只读工具（核实/去重）+ 独立后台 driver；严格 JSON `{summary, writes[], layout?}` → 宿主校验 → 单批提交（journal 行 + 条目 ops + 清 pending）→ retire。
- 无操作（`writes: []`）是成功（journal 行照写）；校验失败同线程纠错 ≤2 次后 park 并诊断（退避 1s→60s ×2 封顶，重派 ≤3 次），不阻塞后续；同 Thread 严格按 root turn 顺序。
- 源已删/历史尾部未持久：detached + 只读历史端口（tombstone 可读）仍可完成；历史不可读 → park + 诊断，不伪造。最终回复经 `HookHost::thread_history` 按 `final_reply_message_id` 回查。
- 每 root turn 恰一行 journal；崩溃窗口（终态 root turn 未落 journal）由启动对账补派兜底。

## Tidy

- 触发条件：时间窗口（默认 03:00–08:00 本地）+ Bot 空闲 + `watermark < yesterday`；空闲追赶不限窗口（防 24/7 忙永不整理）。
- 新 pending 取消在途 tidy（未提交游标不变）；执行身份 `BotRootDetached` + `Ephemeral` + `LowFloor(200)` + `TaskScoped(Fresh)`。
- 按 unit（kind → 页 → journal 日期窗口，单 unit 有界）输出增量 `writes + layout`（未列条目原地保留）；校验：仅当前 unit 范围 ID、保护条目仅原样移动、evidence 只增不丢、journal 硬拒、不删条目。
- 游标与 unit 同批持久；全部 unit 完成才推进 watermark；崩溃从游标续跑。
- 软目标（页 120 行、shard 200 行）只是 prompt 启发；**机械分片安全阀**：页超 256KiB 或 2000 行时按完整条目搬入自动子页并更新索引，不丢条目。
- active 常驻；archive/superseded 惰性加载（open 不读 journal、不载冷页）；degraded/frozen 页不移动（见 `INV-MEM-8`）。

## 注入与只读工具

- 单一 `render_context(&MemoryView, &Config, today, Option<&RecallResult>) -> Option<String>` 产出尾部 `ContextBlock`（稳定标记 `<agos_memory_context>`；动态子段 `<agos_recalled_memories>` 空则省略），恒在 TailBlock 末尾、紧邻最新输入（组合根序见 [`kernel.md`](kernel.md)）。
- 顺序：usage → rules（未分片 = 每条完整单行；分片 = root header + 模块生成页目录 + read 指引）→ recalled → facts/knowledge 索引（新→旧）→ 省略提示（分项精确计数）。
- 预算：总行预算 200 + 单行显示上限；超限整条省略 + 精确计数 + read 指引，**不截断存储**；每模型请求取最新快照、重试复用、不写 canonical；数据-指令围栏；空/损坏/Store 不可用跳过不阻塞。
- 5 个只读工具（全部 `NonWaitable`、Bot 身份隔离、无路径泄漏、字符分页）：
  - `memory_list{kind?,status?,page?,include_pages?,limit,offset}`
  - `memory_read{refs:[id|page:...], max_chars, offset}`
  - `memory_search{query,kind?,status?=active,limit}`（active 全文子串）
  - `memory_search_journal{query?,date_from?,date_to?,thread_id?,turn_id?,limit}`（按日流式摘要检索 + scan 边界/has_more，不伪造全量 total；原文经 ref 回查）
  - `memory_read_history{thread_id,turn_id?,message_id?,after_message_id?,char_offset?,max_chars,limit}`（经 `thread_history` + 唯一 `filter_history`，tombstone 可读）
- **没有任何记忆写工具**：主模型与内部任务都只读，写只经 collector/tidy JSON → 宿主校验 → 单写者提交。
- prompt 资产：`crates/agos-bot/src/memory/prompts/{usage,recall,collect,tidy}.md`，`include_str!` 编译内置 + 版本常量（`collect@N` 等）记入 journal 行与 bench 报告；改 prompt 必升版本；v0 无运行时覆盖；资产与产品源码禁止引用 bench/case/oracle/评分字段（防作弊扫描覆盖非 `.rs` 资产）。

## 约束

- **INV-MEM-11**：每 root turn 恰一行 journal（身份 `(bot_id, root_turn_id)`）；崩溃窗口由启动对账补派 collector（限一次）兜底，恰一次。
- **INV-MEM-12**：collector pending 必须先落 `state.json` 再调模型；每 Bot 并发 1，同 Thread 按 root turn 顺序。
- **INV-MEM-13**：collector 无操作（`writes: []`）是成功（journal 行照写），不得视为失败。
- **INV-MEM-14**：collector 校验失败同线程纠错 ≤2 次后 park 并诊断（退避 1s→60s ×2 封顶、重派 ≤3 次），不阻塞后续；历史不可读时 park 不伪造。
- **INV-MEM-15**：recall 每 root turn ≤1 次、首模型请求前、只读 ephemeral 子线程；默认 10s 硬超时，失败/超时/非法输出静态降级不重试且 gate 完成仍 `Ready`。
- **INV-MEM-16**：collector 为 detached ephemeral（BotRootDetached、LowFloor(200)、TaskScoped anchor=目标 root turn），只读工具、证据可解析、保护/不可变版本遵守 `INV-MEM-7`。
- **INV-MEM-17**：tidy 水位与游标与 unit 同批持久；保护不动、信息不丢、机械分片不丢条目；state 损坏保守重置（见 `INV-MEM-9`）。
- **INV-MEM-18**：注入有界（总行预算 200 + 精确省略计数）、单一合并块（`<agos_memory_context>` 唯一尾部 ContextBlock）+ 数据围栏，不写 canonical；空/损坏/Store 不可用跳过不阻塞。

## 实现入口

- `agos-bot` 的 `memory` 模块（`Spec: docs/architecture/memory-retrieval.md`）：`recall`/`collect`/`tidy`/`render`/`queue`/`tools`/`prompts`。
- 骨架阶段仅模块占位与 prompt 目录预留；实现按 roadmap S5 落地。

## 待定问题

无。
