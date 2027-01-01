# 记忆存储与提交

状态：accepted（2027-01-01）

## 范围

负责：

- `agos-bot::memory` 的文件布局与格式、Bot 命名空间隔离、journal 行与 `state.json`。
- 单写者串行队列、`BotStore::commit` 原子提交协议、redo-tx 恢复、外部修改检测与文件锁。
- 保护/版本/evidence 规则、不可变版本、degraded 页、`next_ids` 与 `state.corrupt` 保守恢复。
- `MemoryConfig`/`MemorySubsystem` 的定义归属（默认值与校验唯一定义在 `agos-bot`）。

不负责：

- recall/collector/tidy 的触发、调度、校验与提示词（见 [`memory-retrieval.md`](memory-retrieval.md)）。
- 注入渲染、只读工具、journal 对账（见 [`memory-retrieval.md`](memory-retrieval.md)）。
- Thread/事件/调度/模型投影（见 [`threads.md`](threads.md)、[`persistence.md`](persistence.md)、[`models.md`](models.md)）。

## 布局与格式

- 根目录 `<home>/bots/<bot_id>/memory/`（目录 0700、文件 0600）；逻辑命名空间，真实路径永不外泄。
- 根页：`rules.md`、`facts.md`、`knowledge.md`（初始化头部分别为 `# Rules`/`# Facts`/`# Knowledge`）；分片 `<kind>/<seg>[/<seg>].md`（kind 为 `rules`/`facts`/`knowledge`，seg 匹配 `[a-z0-9][a-z0-9_-]{0,31}`，允许任意深度）；归档 `archive/<kind>/<YYYY-MM-DD>.md`；`journal/YYYY-MM-DD.jsonl`；`state.json`；`state.corrupt`；`.lock`；`.tx/`。
- 逻辑页 ref 只允许上述根页/分片/归档形态；journal、state、`.tx` 与 `..`/绝对路径在 `PagePath` 构造层硬拒绝。
- 页格式：首条条目前的自由文本为 header（原样保留）；条目头正则 `^## ([RKF])-\d{4,}$`（数字 ≥1，最小四位，超四位自然扩展）；正文出现同型行写入校验拒绝；字段行固定为 `status`、`date`、`origin`、`evidence`（一或多行）、`pinned`、可选 `superseded_by`，随后空行与正文；正文首行即索引摘要。仅允许 UTF-8 文本（禁止 NUL/控制字节）。
- `status` 取值 `active|superseded|archived`；`superseded` 必须带 `superseded_by` 且同 kind；`origin` 取值 `collect|tidy|user`；`evidence` 每项为 `msg_` 或 `turn_` 前缀领域 ID（保持源 ID 前缀，无映射表）；`date` 为合法公历 `YYYY-MM-DD`。
- journal 每 root turn 一行：`{schema_version, date, ts_ms, thread_id, root_turn_id, turn_ids[], outcome, trigger_message_id, reply_message_id, message_ids[], tool_call_ids[], summary, evidence[], prompt_version}`；`outcome` 为 `completed|failed|cancelled`，`summary` 单行，`prompt_version` 非空 token；身份 `(bot_id, root_turn_id)` 全命名空间唯一；append-only，永不 tidy/改写。
- `state.json`：`{schema_version, next_ids:{R,F,K}, pending[], tidy:{watermark, run}}`。`pending` 项即完整 collector manifest：`{thread_id, root_turn_id, turn_ids[], trigger_message_id, reply_message_id, message_ids:[{id,role}], tool_call_ids[], date, attempts}`，`role` 为 `user|client|assistant|tool`。`tidy`：`watermark` 为 null 或日期；`run` 为 null 或 `{target_date, phase, cursor, snapshot_max_id, unit_seq}`，`phase` 为 `pages|journal|finalize`，`cursor` 为 null 或 `TidyUnit{kind, page, date_from, date_to}`（page 与日期窗口互斥；page 不得是 archive；日期窗口需成对且起点不晚于终点），`snapshot_max_id`/`unit_seq` 为非负整数。未知字段/类型错误视为损坏。
- 文件与 `state.json` 是唯一权威；不维护派生索引，不依赖 storage/SQLite/事件日志同事务。重启不重建记忆文件。

## 单写者与原子提交

- 每 Bot 一条串行任务队列（collector/tidy/pending 持久化共用）→ 唯一 `BotStore::commit(Batch)`；每 Bot 一把 `.lock` 文件锁（`File::try_lock`，第二实例返回 `Locked`）；`.tx` 仅由持锁单写者使用；`agos-bot` 不依赖 storage。
- `MemoryView` 为 `Arc` 不可变读快照：open 载入全部 active 页（根页+分片，含 degraded 诊断），只记录 archive 逻辑路径清单而不解析其内容；`MemoryViewHandle` 在每次 commit/恢复后原子换快照并保温 archive 页按需读取；open 不解析 journal 行（只列日期名、检查尾部换行并为已存在日文件建立原始字节 hash 基线）。tidy 枚举/上下文只读 active 视图与 journal，不载入冷 archive 页正文。
- 一次提交恰属一个语义操作：turn 提交 = 当日 journal 一行 + 受影响页面 + state；tidy unit = 页面 + state；pending-only = 仅 state。`Batch{actor, journal?, ops[], state:{pending?, tidy?}}`；`actor` 为 `Collector|Tidy|User`；`ops` 为 `AddEntry/UpdateEntry/ReplaceEntry/MergeEntries/ArchiveEntry/MoveEntry/SetPageHeader`。
- `plan_batch(&MemoryModel, &Batch)` 是纯函数并先行全量校验（schema/evidence/保护/路径/ID/布局守恒/ID 单调唯一/不改 journal/不物理删除）；校验失败零写盘。`MemoryModel` 提供 bot、当前页面（含 commit 规划时按需 baseline 校验载入的 archive 页）、state 与 `EvidenceResolver`。
- `EvidenceResolver::resolve(bot, evidence) -> UserOrClient|AssistantOnly|Missing|Unavailable`；新条目 evidence 必须解析为源 root turn 的 user/client 消息，或等于任一既有条目的 evidence（既有证据链，含 superseded/archived/degraded 既有条目）；update/replace/merge 的新证据必须包含全部旧证据。非 tidy 批（含 collector）在含 ops 时载入并校验全部 archive 页，归档页外部修改 fail-closed；`actor=Tidy` 的批按需惰性载入 archive 页（仅归档目标页，或证据不在 active 证据集且解析器不能直接确认时回退载入全部 archive 页并同样 fail-closed）。真实解析器在 S5b1 经 `HistorySource` 只读历史端口与注入的 `agos-bot` 适配器实现（`msg_` 查消息来源，`turn_` 查 turn 的 trigger 消息来源），测试注入 fake。
- 提交协议（redo-tx + 真 append）：
  1. 受影响文件（变更页 + `state.json`）与 journal 行分别写同目录 `.new`（0600、拒 symlink、拒二进制）+ 文件 fsync + 父目录 fsync。
  2. 原子写 `.tx/tx.json`：`{schema_version, files:{path:{old_hash,new_hash}}, journal:{path,base_len,base_hash,line_bytes}|null}`；hash 为内容 64 位 FNV-1a 小写十六进制；journal 的 `.new` 只含待追加行字节。
  3. 逐文件 rename 替换目标（按 path 字典序）。
  4. journal 按 base 前缀校验后 append 行字节并 fsync。
  5. 删除 journal `.new`、删除 `.tx/tx.json`、fsync `.tx`。
- 恢复只 roll-forward，无回滚：tx 存在时对每文件按 old/new hash 判定已 rename/待 rename（校验 `.new` hash）并续做；journal 校验 base_len/base_hash 前缀与 line_bytes，按 `.new` 字节前缀补齐半行或接受完整行；全部完成后删除 tx，重复打开幂等且不重复 journal 行。
- `.new` 丢失、目标被外部修改（当前 hash 既非 old 也非 new）或 tx 损坏/结构非法 → fail-closed 打开为只读诊断（`is_read_only()`、`diagnostics()` 记录原因），不覆盖外部内容、不删除 tx、`commit` 返回 `ReadOnly`；无 tx 的孤儿 `.new` 在 open 清理并诊断。
- journal 尾部撕裂行：tx 佐证时按 tx 补齐；无 tx 时 open 截到最后一个完整行并诊断（`journal_torn_truncated`），只读模式不做任何修复。
- 提交前重读写集合与 journal 文件 hash 与缓存基线比对：基线覆盖 open 时已存在的日 journal 文件与运行中新建日文件（运行中外部修改已有/当日文件或外部出现新日文件返回 `ExternalModification` 零写盘）；支持停机离线手编（重开读取外部修改后的页面与新增 ID，`origin=user`/`pinned` 保护生效）；无 tx 运行时外部修改 journal 或尾部不完整返回错误。
- 外部可见性措辞：**无半写**限定为“进程内快照与重启恢复后无半批”；rename 序列进行中磁盘外部读者可能看到混合态。
- `next_ids` 在每次 open 扫描全部页面（含 archive/degraded）原始字节取 max+1（也覆盖离线手编新增 ID），绝不复用；`state.json` 缺失或损坏 → 一次性隔离为 `state.corrupt`（重命名单文件），pending 清空（丢失窗口），tidy 水位保守置最新 journal 日（无 journal 为 null）、run 清空，next_ids 由扫描恢复；`schema_version` 不符返回明确错误不隔离。
- 测试用确定性故障注入：`arm_fault(FaultPoint::{AfterNewFiles, AfterTxWritten, AfterRename(n), DuringJournalHalfLine, BeforeDeleteTx, AfterDeleteTx})` 一次消费后 poison 当前实例，重开同目录走真实恢复。

## 保护、版本与 degraded 页

- `origin=user` 或 `pinned` 条目：自动操作（collect/tidy）不可增、改、合并、归档，仅允许原样布局移动。`frozen` 页定义为含任一保护条目的页；tidy 不移动 degraded/frozen 页。
- `update/replace/merge` 一律新建 ID，旧条目标 `superseded_by` 且正文/证据原样保留（不可变版本）；不物理删除；忘掉 = archive（默认不注入不检索，显式 status 可查），归档条目移入 `archive/<kind>/<entry.date>.md` 且 ID 不变。
- evidence 必须可解析到源 root turn 的 user/client 消息或既有证据链；禁止编造 ID 与仅助手来源；前缀保留源 ID，无映射表。
- journal 永不在写集合：`PagePath` 拒绝 journal 路径且 `ops` 仅接受 `PagePath`。
- **degraded 页**：非法元数据/未知字段/缺失字段/重复 ID（页内或跨 healthy active 页）/kind 不匹配/正文或字段校验失败 → 该页标 degraded（只读诊断 `diagnostics`，不注入不检索，保留原始字节）。新 add 目标为 degraded 页时重定向到同 kind 健康溢出页（`<kind>/overflow.md`，被占/降级时递增 `overflow-2.md`…）并记 warning；对 degraded 页内条目的修改/归档/移动 op 跳过（该 op 不应用）但同批 journal 照写并记 warnings，不阻塞队列。
- 机械分片安全阀：页内容超过硬阈值（默认 256KiB 或 2000 行）且页非 degraded/frozen 时，helper 生成把全部完整条目按阈值打包 `MoveEntry` 到子页 `<page-stem>/part-NN.md` 的 ops，并以 `SetPageHeader` 在父页 header 追加 `Directory:\n- page:...` 索引（单条超大条目保留完整不拆），不丢条目；degraded/frozen 页返回 None。`BotStore::commit` 在最终 plan 前对本次触及的健康非 archive 页自动应用该安全阀（可迭代至有界）；tidy 成功 unit 的 no-op 也由运行时显式附加当前页安全阀 ops，park 前对全部健康 active 页执行同安全阀原子提交（独立于模型、不推进游标/水位，模型失败也已分片）。
- `MemoryConfig` 默认值与校验（唯一实现 `agos-bot::memory::config`）：`recall_timeout_ms=10000`（>0，建议档 5000）、`recall_recent=6`、`recall_window_chars=4000`、`recall_max_items=8`、`inject_max_lines=0`、`inject_max_line_chars=0`（保留字段；v0 必须为 0，当前注入无硬长度上限，完整正文与尺寸观测见 [`memory-retrieval.md`](memory-retrieval.md)）、`collector_concurrency=1`（v0 必须 1）、`collector_max_corrections=2`、`collector_max_dispatch=3`（1..=3）、`collector_backoff_base_ms=1000`、`collector_backoff_max_ms=60000`、`tidy_window_start_hour=3`、`tidy_window_end_hour=8`、`tidy_timezone_offset_minutes=0`（范围 -720..=840，加到 UTC 得到 tidy 本地时间）、`tidy_page_soft_lines=120`、`tidy_shard_soft_lines=200`、`shard_hard_bytes=262144`、`shard_hard_lines=2000`。

## 约束

- **INV-MEM-1**：每 Bot 单写者：collector/tidy/pending 持久化共用一条串行任务队列，唯一写入口 `BotStore::commit`。
- **INV-MEM-2**：一次提交恰属一个语义操作并作为单一原子批落盘（journal 行 + 页面 + state 同批）；进程内快照与重启恢复后无半批。
- **INV-MEM-3**：`plan_batch` 先全量校验，解析/校验失败零写盘；不产生部分文件。
- **INV-MEM-4**：恢复只 roll-forward 无回滚；journal 尾部撕裂行按 tx 佐证补齐/验证，无 tx 时截到最后一个完整行并诊断；`.new` 丢失/目标被外部修改/tx 损坏 fail-closed 只读诊断。
- **INV-MEM-5**：Bot 隔离与访问校验：按调用方 Bot 身份确定命名空间，拒绝跨 Bot 访问、拒绝路径泄漏、拒绝非 UTF-8/二进制写入；已删除 Bot 的记忆访问被拒绝。
- **INV-MEM-6**：文件与 `state.json` 是唯一权威：无派生索引、不依赖 storage；ID 单调递增且绝不复用；不物理删除条目；journal 永不改写且硬拒绝进入 tidy 写集合。
- **INV-MEM-7**：保护与不可变版本：`origin=user`/`pinned` 自动操作不可增改合并归档（仅原样移动）；update/replace/merge 新建 ID 且旧条目 superseded_by 保留原正文/证据；evidence 必须可解析到源 root turn 或既有证据链；忘掉即 archive。
- **INV-MEM-8**：degraded 页规则：非法元数据/重复 ID/kind 不匹配页只读诊断；新 add 重定向到健康溢出页；修改 op 跳过但同批 journal 照写并记 warnings；tidy 不移动 degraded/frozen 页。
- **INV-MEM-9**：`next_ids` 丢失时扫描全部页面原始字节取 max+1 绝不复用；`state.json` 损坏隔离为一次性 `state.corrupt`，tidy 水位保守置最新 journal 日。
- **INV-MEM-10**：启动恢复序列固定（打开合法 Bot Store、redo roll-forward、撕裂行处理、载 pending、对账/journal 见 [`memory-retrieval.md`](memory-retrieval.md)），缺页/Store 结构损坏/tx 损坏 fail-closed。

## 实现入口

- `agos-bot` 的 `memory` 模块（`Spec: docs/architecture/memory-store.md`）：`fs`（唯一受限 IO/路径/锁/权限）、`config`、`model`、`state`、`journal`、`batch`（`Batch`/`MemoryModel`/`plan_batch`/`mechanical_shard_ops`）、`store`（`BotStore`/`MemoryView`/`MemoryViewHandle`/tx 恢复/提交前安全阀与 tidy 按需 archive 载入）、`render`/`tools`/`prompts`/`tidy`/`tidy_runtime`/`subsystem` 见 [`memory-retrieval.md`](memory-retrieval.md)。
- 外部依赖只允许 `agos-domain`、`agos-thread`、`agos-model`、`serde_json`；仅 `memory/fs.rs` 允许使用 `std::fs`（其余模块经 `fs` 封装）。
- S5a 提供完整存储/恢复/读侧基础；S5b1 已接真实历史证据解析、启动 pending/journal 对账与 collector 单写者调用；S5b2a 补齐 tidy 状态 schema、提交前机械分片安全阀与 tidy 按需 archive 载入；真实评测接线与模型驱动接线由后续 S5b2 完成；Bot 删除拒绝由 kernel/gateway 注入。

## 待定问题

无。
