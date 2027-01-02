# 记忆存储与提交

状态：accepted（2027-01-02）

## 范围

负责：

- `agos-bot::memory` 的文件布局与格式、Bot 命名空间隔离、journal 行、`state.json`、Bot memory revision 与变更历史。
- 单写者串行队列、`BotStore::commit` 原子提交协议、redo-tx 恢复、外部修改检测与文件锁。
- 保护/版本/evidence 规则、不可变版本、degraded 页、`next_ids` 与 `state.corrupt` 保守恢复。
- `MemoryChangeBlock` 变更块语义/三档降级、per-thread `memory.last_memory_revision` HookState 语义（懒注入、wake sync、fork/恢复/新线程初值、仅 User-origin 主聊天同步）。
- `MemoryConfig`/`MemorySubsystem` 的定义归属（默认值与校验唯一定义在 `agos-bot`）。

不负责：

- recall/collector/tidy 的触发、调度、校验与提示词（见 [`memory-retrieval.md`](memory-retrieval.md)）。
- 注入渲染、只读工具、journal 对账（见 [`memory-retrieval.md`](memory-retrieval.md)）。
- Thread/事件/调度/模型投影与 special block 边界时序（见 [`threads.md`](threads.md)、[`persistence.md`](persistence.md)、[`models.md`](models.md)）。

## 布局与格式

- 根目录 `<home>/bots/<bot_id>/memory/`（目录 0700、文件 0600）；逻辑命名空间，真实路径永不外泄。
- 根页：`rules.md`、`facts.md`、`knowledge.md`（初始化头部分别为 `# Rules`/`# Facts`/`# Knowledge`）；分片 `<kind>/<seg>[/<seg>].md`（kind 为 `rules`/`facts`/`knowledge`，seg 匹配 `[a-z0-9][a-z0-9_-]{0,31}`，允许任意深度）；归档 `archive/<kind>/<YYYY-MM-DD>.md`；`journal/YYYY-MM-DD.jsonl`；`changes.jsonl`；`state.json`；`state.corrupt`；`.lock`；`.tx/`。
- 逻辑页 ref 只允许上述根页/分片/归档形态；`changes.jsonl`、journal、state、`.tx` 与 `..`/绝对路径在 `PagePath` 构造层硬拒绝。
- 页格式：首条条目前的自由文本为 header（原样保留）；条目头正则 `^## ([RKF])-\d{4,}$`（数字 ≥1，最小四位，超四位自然扩展）；正文出现同型行写入校验拒绝；字段行固定为 `status`、`date`、`origin`、`evidence`（一或多行）、`pinned`、可选 `superseded_by`，随后空行与正文；正文首行即索引摘要。仅允许 UTF-8 文本（禁止 NUL/控制字节）。
- `status` 取值 `active|superseded|archived`；`superseded` 必须带 `superseded_by` 且同 kind；`origin` 取值 `collect|tidy|user`；`evidence` 每项为 `msg_` 或 `turn_` 前缀领域 ID（保持源 ID 前缀，无映射表）；`date` 为合法公历 `YYYY-MM-DD`。
- journal 每 root turn 一行：`{schema_version, date, ts_ms, thread_id, root_turn_id, turn_ids[], outcome, trigger_message_id, reply_message_id, message_ids[], tool_call_ids[], summary, evidence[], prompt_version}`；`outcome` 为 `completed|failed|cancelled`，`summary` 单行，`prompt_version` 非空 token；身份 `(bot_id, root_turn_id)` 全命名空间唯一；append-only，永不 tidy/改写。journal 是 turn 摘要流水，不是 revision 变更历史。
- **`state.json`（v0 S8 schema version = 2，拒绝旧版本）**：`{schema_version, revision, next_ids:{R,F,K}, pending[], tidy:{watermark, run}}`；`revision` 为 Bot memory revision 非负整数（空/新 store 为 0）。`pending` 项即完整 collector manifest：`{thread_id, root_turn_id, turn_ids[], trigger_message_id, reply_message_id, message_ids:[{id,role}], tool_call_ids[], date, attempts}`，`role` 为 `user|client|assistant|tool`；special block 消息不得进入 `message_ids`/`role` 证据输入（见 [`memory-retrieval.md`](memory-retrieval.md)）。`tidy`：`watermark` 为 null 或日期；`run` 为 null 或 `{target_date, phase, cursor, snapshot_max_id, unit_seq}`，`phase` 为 `pages|journal|finalize`，`cursor` 为 null 或 `TidyUnit{kind, page, date_from, date_to}`（page 与日期窗口互斥；page 不得是 archive；日期窗口需成对且起点不晚于终点），`snapshot_max_id`/`unit_seq` 为非负整数。未知字段/类型错误视为损坏。
- **Bot memory change history（`changes.jsonl`）**：append-only JSONL，每行对应一个 revision（`schema_version=1`）：`{schema_version, revision, from_revision, actor:"collector"|"tidy"|"user", date, changes:[{op:"added"|"updated"|"superseded"|"merged"|"removed", ref, kind, page, summary, related?[]}], layout:[{op:"move"|"header"|"archive"|"shard", page, ...}], content_digest}`。`ref` 为条目逻辑 ID（`R/K/F-xxxx`）或逻辑页标记；`page` 为逻辑页名（根页/分片/归档形态）；`summary` 为单行有界摘要；`content_digest` 为全部记忆逻辑内容 hash（64 位 FNV-1a 小写十六进制）。记录只含逻辑引用/逻辑页/摘要，**禁止包含完整记忆正文或真实磁盘路径**；`revision` 从 1 连续递增，`from_revision = revision - 1`。按 `changes` 逐项归并足以计算任意两个 revision（a<b）间的 logical diff（含 layout 变更）；若区间内记录缺失/不连续/损坏/被截断、存在 semantic gap（历史中任意 gap 记录或区间经过/位于 gap 之后）或 `content_digest` 不匹配/链路不可验证，视为无法安全 diff，只能走第三档失效通知。
- 文件与 `state.json`（含 `revision`）及 `changes.jsonl` 是唯一权威；不维护派生索引，不依赖 storage/SQLite/事件日志同事务。重启不重建记忆文件。

## 单写者与原子提交

- 每 Bot 一条串行任务队列（collector/tidy/pending 持久化共用）→ 唯一 `BotStore::commit(Batch)`；每 Bot 一把 `.lock` 文件锁（`File::try_lock`，第二实例返回 `Locked`）；`.tx` 仅由持锁单写者使用；`agos-bot` 不依赖 storage。
- `MemoryView` 为 `Arc` 不可变读快照：open 载入全部 active 页（根页+分片，含 degraded 诊断）并读取 `revision`/校验 `changes.jsonl` 与 `state.json` 一致性，只记录 archive 逻辑路径清单而不解析其内容；`MemoryViewHandle` 在每次 commit/恢复后原子换快照并保温 archive 页按需读取；open 不解析 journal 行（只列日期名、检查尾部换行并为已存在日文件建立原始字节 hash 基线）。tidy 枚举/上下文只读 active 视图与 journal，不载入冷 archive 页正文。
- 一次提交恰属一个语义操作：turn 提交 = 当日 journal 一行 + 受影响页面 + `state.json`（含新 `revision`）+ `changes.jsonl` 追加一行（若改变记忆内容/布局）；tidy unit = 页面 + `state.json`（含 `revision`）+ `changes.jsonl` 追加（若有 ops/布局变更）；pending-only/水位-only = 仅 `state.json` 且不推进 revision。`Batch{actor, journal?, ops[], state:{pending?, tidy?}}`；`actor` 为 `Collector|Tidy|User`；`ops` 为 `AddEntry/UpdateEntry/ReplaceEntry/MergeEntries/ArchiveEntry/MoveEntry/SetPageHeader`。
- **revision 推进规则**：凡实际应用至少一个记忆内容/布局变更（条目 ops、header/归档/移动、机械分片安全阀、离线手编对账）提交，`revision += 1`（`MemoryRevision` 单调递增）并追加恰一条 change 记录；collector `writes:[]` 的 journal-only、pending-only、tidy 水位-only 不推进 revision；同批多个 ops/安全阀只推进一次；collector/tidy/机械分片全部经 `BotStore::commit`，无旁路。revision 单调不回退，不因启动重建/恢复回滚（只 roll-forward）。
- **离线手编与修复策略**：允许停机离线手编页面文件（`origin=user`/`pinned` 保护、新 ID 经扫描恢复、`revision` 仍为旧值）；下次 open 校验页面/state/change history：若 `changes.jsonl` 连续且可据其重建上一 revision 逻辑索引，则对比当前页面索引生成一条 `actor=user` 的 reconciliation 提交（`revision+1`，changes/layout 只列逻辑引用与摘要，不含正文/路径）；若 `state.json` 损坏/被隔离、change history 缺失/不连续/损坏或无法安全对账，则保守推进到新 revision 并写一条“不可 diff/gap”语义的 change 记录（可在 `layout` 带 `op:"gap"`；不伪造条目级 diff），使下次唤醒使用第三档失效通知；不得改写已有 change 历史或页面旧内容。`state.json` 损坏仍按 `state.corrupt` 隔离恢复 pending/tidy/next_ids。
- `plan_batch(&MemoryModel, &Batch)` 是纯函数并先行全量校验（schema/evidence/保护/路径/ID/布局守恒/ID 单调唯一/不改 journal/不物理删除）；校验失败零写盘。`MemoryModel` 提供 bot、当前页面（含 commit 规划时按需 baseline 校验载入的 archive 页）、state、revision、`EvidenceResolver` 与 `MemoryConfig`。
- `EvidenceResolver::resolve(bot, evidence) -> UserOrClient|AssistantOnly|Missing|Unavailable`；新条目 evidence 必须解析为源 root turn 的 user/client 消息，或等于任一既有条目的 evidence（既有证据链，含 superseded/archived/degraded 既有条目）；update/replace/merge 的新证据必须包含全部旧证据；special block/System synthetic 消息永不算 user/client evidence。非 tidy 批（含 collector）在含 ops 时载入并校验全部 archive 页，归档页外部修改 fail-closed；`actor=Tidy` 的批按需惰性载入 archive 页（仅归档目标页，或证据不在 active 证据集且解析器不能直接确认时回退载入全部 archive 页并同样 fail-closed）。真实解析器在 S5b1 经 `HistorySource` 只读历史端口与注入的 `agos-bot` 适配器实现（`msg_` 查消息来源，`turn_` 查 turn 的 trigger 消息来源），测试注入 fake。
- 提交协议（redo-tx + 真 append，扩展到变更日志）：
  1. 受影响文件（变更页 + `state.json`）与 journal 行、`changes.jsonl` 新行分别写同目录 `.new`（0600、拒 symlink、拒二进制）+ 文件 fsync + 父目录 fsync。
  2. 原子写 `.tx/tx.json`：`{schema_version, files:{path:{old_hash,new_hash}}, journal:{path,base_len,base_hash,line_bytes}|null, changes:{path,base_len,base_hash,line_bytes}|null}`；hash 为内容 64 位 FNV-1a 小写十六进制；append-only 文件 `.new` 只含待追加行字节。
  3. 逐文件 rename 替换目标（按 path 字典序）。
  4. journal 与 `changes.jsonl` 分别按 base 前缀校验后 append 行字节并 fsync。
  5. 删除 journal/`changes.jsonl` 的 `.new`、删除 `.tx/tx.json`、fsync `.tx`。
- 恢复只 roll-forward，无回滚：tx 存在时对每文件按 old/new hash 判定已 rename/待 rename（校验 `.new` hash）并续做；journal 与 `changes.jsonl` 分别校验 base_len/base_hash 前缀与 line_bytes，按 `.new` 字节前缀补齐半行或接受完整行；全部完成后删除 tx，重复打开幂等且不重复 journal/change 行。
- `.new` 丢失、目标被外部修改（当前 hash 既非 old 也非 new）或 tx 损坏/结构非法 → fail-closed 打开为只读诊断（`is_read_only()`、`diagnostics()` 记录原因），不覆盖外部内容、不删除 tx、`commit` 返回 `ReadOnly`；无 tx 的孤儿 `.new` 在 open 清理并诊断。
- journal/`changes.jsonl` 尾部撕裂行：tx 佐证时按 tx 补齐；无 tx 时 open 截到最后一个完整行并诊断（`journal_torn_truncated`/`changes_torn_truncated`），只读模式不做任何修复；`changes.jsonl` 校验失败/缺行/gap 在可写恢复时写 gap revision，否则只读诊断并让下次 diff 走第三档。
- 提交前重读写集合与 journal 文件 hash 与缓存基线比对：基线覆盖 open 时已存在的日 journal 文件与运行中新建日文件（运行中外部修改已有/当日文件或外部出现新日文件返回 `ExternalModification` 零写盘）；支持停机离线手编（重开读取外部修改后的页面与新增 ID，`origin=user`/`pinned` 保护生效）；无 tx 运行时外部修改 journal 或尾部不完整返回错误。
- 外部可见性措辞：**无半写**限定为“进程内快照与重启恢复后无半批”；rename 序列进行中磁盘外部读者可能看到混合态。
- `next_ids` 在每次 open 扫描全部页面（含 archive/degraded）原始字节取 max+1（也覆盖离线手编新增 ID），绝不复用；`state.json` 缺失或损坏 → 一次性隔离为 `state.corrupt`（重命名单文件），pending 清空（丢失窗口），tidy 水位保守置最新 journal 日（无 journal 为 null）、run 清空，next_ids 由扫描恢复，revision 取有效 change history 最大 revision+1 并写 gap 语义记录（无有效历史时置 1 且标记不可 diff）；`schema_version` 不符或旧数据目录返回明确错误不隔离（拒绝启动提示新建）。
- 测试用确定性故障注入：`arm_fault(FaultPoint::{AfterNewFiles, AfterTxWritten, AfterRename(n), DuringJournalHalfLine, DuringChangeHalfLine, BeforeDeleteTx, AfterDeleteTx})` 一次消费后 poison 当前实例，重开同目录走真实恢复。

## 保护、版本与 degraded 页

- `origin=user` 或 `pinned` 条目：自动操作（collect/tidy）不可增、改、合并、归档，仅允许原样布局移动。`frozen` 页定义为含任一保护条目的页；tidy 不移动 degraded/frozen 页。
- `update/replace/merge` 一律新建 ID，旧条目标 `superseded_by` 且正文/证据原样保留（不可变版本）；不物理删除；忘掉 = archive（默认不注入不检索，显式 status 可查），归档条目移入 `archive/<kind>/<entry.date>.md` 且 ID 不变。
- evidence 必须可解析到源 root turn 的 user/client 消息或既有证据链；禁止编造 ID 与仅助手来源；special block 消息/System synthetic 不算用户原话或证据；前缀保留源 ID，无映射表。
- journal 永不在写集合：`PagePath` 拒绝 journal 路径且 `ops` 仅接受 `PagePath`；`changes.jsonl` 只能经受控 append 写入，不在页面写集合。
- **degraded 页**：非法元数据/未知字段/缺失字段/重复 ID（页内或跨 healthy active 页）/kind 不匹配/正文或字段校验失败 → 该页标 degraded（只读诊断 `diagnostics`，不注入不检索，保留原始字节）。新 add 目标为 degraded 页时重定向到同 kind 健康溢出页（`<kind>/overflow.md`，被占/降级时递增 `overflow-2.md`…）并记 warning；对 degraded 页内条目的修改/归档/移动 op 跳过（该 op 不应用）但同批 journal 照写并记 warnings，不阻塞队列。
- 机械分片安全阀：页内容超过硬阈值（默认 256KiB 或 2000 行）且页非 degraded/frozen 时，helper 生成把全部完整条目按阈值打包 `MoveEntry` 到子页 `<page-stem>/part-NN.md` 的 ops，并以 `SetPageHeader` 在父页 header 追加 `Directory:\n- page:...` 索引（单条超大条目保留完整不拆），不丢条目；degraded/frozen 页返回 None。`BotStore::commit` 在最终 plan 前对本次触及的健康非 archive 页自动应用该安全阀（可迭代至有界）；tidy 成功 unit 的 no-op 也由运行时显式附加当前页安全阀 ops，park 前对全部健康 active 页执行同安全阀原子提交（独立于模型、不推进 tidy 游标/水位，若产生实际布局变更则按规则推进 revision 并写 change 记录）；模型失败也已分片。

## MemoryChangeBlock、HookState 与 wake sync

- **MemoryChangeBlock（canonical `MemoryChange` special block 的 payload/块）**：包含 `from_revision`、`to_revision`、`tier`（`details|files|invalidated`）、`changes[]`/`pages[]`/`summary` 等逻辑引用与摘要；不含完整记忆正文、不含真实磁盘路径；按逻辑页/ref 确定性排序；不可变、追加后永不改写/删除。同一 `(from_revision,to_revision)` 不重复追加：正常路径以 Thread-scope HookState `memory.last_memory_revision` 为准，落后时写一个块并同批推进状态；异常恢复若状态落后但只读历史已有同区间 canonical `MemoryChange` 块，则仅提议把状态推进到该块 `to_revision`，不写块；不依赖 `metadata`。
- **三档降级**：① `details`（小规模）：详细 diff 条目 `{op:"added"|"updated"|"superseded"|"merged"|"removed", ref, kind, page, summary}`（逻辑引用/逻辑页 + 摘要）；② `files`（较大规模）：变更逻辑页/文件列表 `{pages:[{page, kind, summary}]}`；③ `invalidated`（条目/页过多、超过字节上限、或无法安全 diff/`changes.jsonl` 缺口/损坏）：单条失效通知，提示此前同步的记忆可能已过期，应重新读取记忆索引/检索。档位判定确定：计算 details 候选条目数/清洗转义后渲染字节；具备安全 diff 且条目数与字节不超阈值用 details，否则计算变更逻辑页列表/清洗后字节，不超阈值用 files，否则 invalidated；无法安全 diff 直接 invalidated。**无论哪档 HookState 都推进**，旧块永久保留；不按每次写入广播或堆积 inbox。
- **阈值配置（`MemoryConfig` 新增，默认值与校验唯一定义在 `agos-bot`）**：`change_block_detail_max_entries=32`（>0）、`change_block_file_list_max_pages=32`（>0）、`change_block_max_bytes=8192`（>0）、`change_block_summary_max_chars=160`（>0）；非 0/非法配置校验失败。阈值只影响档位选择，不改变 revision/HookState 语义。
- **per-thread memory HookState 与懒注入**：每个 Thread 在 Thread-scope HookState 保存 `memory.last_memory_revision`（非负整数）；**新线程初值 = 创建时 Bot 当前 revision**（首次唤醒不回补 0..当前）；**fork 继承源线程 Thread-scope 状态**（共享前缀已含源已同步块，不重复追加）；恢复/重启从持久 HookState 与已持久块重建，末尾批次丢失时按旧状态用 change history 重算并在下次唤醒追加（不重复已持久块）。
- **wake sync 边界与原子性**：仅 **User-origin 主聊天线程**（`origin==User`、非 internal、无 task_tag）在唤醒触发时、pre-response gate/recall fork 之前由 Thread lane 读取 Thread-scope `memory.last_memory_revision` 与 Bot 当前 revision；落后则计算区间 diff、在 Thread own 段末尾追加**恰好一个** `MemoryChange` special block，并在**同一 durable 批**推进 HookState 到当前 revision（复用 `message.appended` + `thread.hook_state_updated` 事件/投影，同一 `ThreadEventBatch`/段）；未落后不产生块。Automated recall/collector/tidy/subagent 不做动态 `MemoryChange`/`MemoryContext` 同步（仍共享静态 usage 并按任务指令/静态索引获取信息）；新线程/空记忆/Store 不可用/只读不阻塞（Store 不可用跳过且不推进状态，下次唤醒重试）。
- **恢复/崩溃窗口**：块追加与 HookState 更新同批原子落盘；若该批末尾丢失，重启后按持久旧 HookState 重算并追加一次；已持久块/状态不重复追加；storage rebuild 从 event_log 重放同批事件恢复；fork 继承捕获时点源 Thread-scope HookState；`status terminated/deleted/tombstone` 后不再追加（已追加块/状态不回滚）。MemoryChange 与 MemoryContext 并存分工：Change 只给自上次同步后的懒增量逻辑引用/摘要，Context 给本轮完整相关记忆正文；顺序为 wake sync 追加 Change → gate/recall → 触发消息交付 → 首请求前追加 MemoryContext（变化时）。

## 约束

- **INV-MEM-1**：每 Bot 单写者：collector/tidy/pending 持久化共用一条串行任务队列，唯一写入口 `BotStore::commit`。
- **INV-MEM-2**：一次提交恰属一个语义操作并作为单一原子批落盘（journal 行 + 页面 + `state.json`（含 revision）+ `changes.jsonl` 变更记录同批；仅 state 的 pending/水位批不写页面/变更日志）；进程内快照与重启恢复后无半批。
- **INV-MEM-3**：`plan_batch` 先全量校验，解析/校验失败零写盘；不产生部分文件。
- **INV-MEM-4**：恢复只 roll-forward 无回滚；journal/`changes.jsonl` 尾部撕裂行按 tx 佐证补齐/验证，无 tx 时截到最后一个完整行并诊断；`.new` 丢失/目标被外部修改/tx 损坏 fail-closed 只读诊断。
- **INV-MEM-5**：Bot 隔离与访问校验：按调用方 Bot 身份确定命名空间，拒绝跨 Bot 访问、拒绝路径泄漏、拒绝非 UTF-8/二进制写入；已删除 Bot 的记忆访问被拒绝。
- **INV-MEM-6**：文件与 `state.json`/`changes.jsonl` 是唯一权威：无派生索引、不依赖 storage；ID 单调递增且绝不复用；不物理删除条目；journal 永不改写且硬拒绝进入 tidy 写集合；revision 单调不回退，变更历史只追加。
- **INV-MEM-7**：保护与不可变版本：`origin=user`/`pinned` 自动操作不可增改合并归档（仅原样移动）；update/replace/merge 新建 ID 且旧条目 superseded_by 保留原正文/证据；evidence 必须可解析到源 root turn 或既有证据链；special block/System synthetic 永不算 evidence；忘掉即 archive。
- **INV-MEM-8**：degraded 页规则：非法元数据/重复 ID/kind 不匹配页只读诊断；新 add 重定向到健康溢出页；修改 op 跳过但同批 journal 照写并记 warnings；tidy 不移动 degraded/frozen 页。
- **INV-MEM-9**：`next_ids` 丢失时扫描全部页面原始字节取 max+1 绝不复用；`state.json` 损坏隔离为一次性 `state.corrupt`，tidy 水位保守置最新 journal 日，revision 保守推进并标记不可 diff（下次第三档），不伪造条目 diff。
- **INV-MEM-10**：启动恢复序列固定（打开合法 Bot Store、redo roll-forward、撕裂行处理、载 revision/校验 change history、pending 载入、journal 对账见 [`memory-retrieval.md`](memory-retrieval.md)），缺页/Store 结构损坏/tx 损坏/旧 schema fail-closed 或拒绝启动。
- **INV-MEM-21**：Bot memory revision 与变更历史：每次实际改变记忆内容/布局的提交（collector/tidy/机械分片/离线对账）使 `revision` 恰递增 1 并在同一原子批追加一条 `changes.jsonl` 逻辑变更记录（其余 state-only/journal-only 不递增）；记录仅含逻辑引用/逻辑页/摘要与 digest，不含完整记忆正文或真实磁盘路径，足以计算任意两 revision 间 diff；历史缺口/损坏/无法安全 diff 时不得伪造 diff，只能第三档失效通知；旧记录不可改写。
- **INV-MEM-22**：MemoryChangeBlock 懒同步与三档降级：仅 User-origin 主聊天线程在唤醒触发时、gate/recall fork 前比较 Thread-scope HookState `memory.last_memory_revision` 与 Bot 当前 revision；落后时在 Thread own 段末尾追加恰好一个不可变 `MemoryChange` special block 并在同一 durable 批推进 HookState 到当前 revision，未落后不追加；不按每次记忆写入广播/堆积；三档降级按配置阈值确定性选择（details/files/invalidated），任何档位都推进状态；块只含 revision 区间、档位、逻辑引用/逻辑页/摘要（自由文本摘要确定性中和外 marker），不含完整正文或真实路径；旧块永久保留；`Automated` 线程不执行该同步。
- **INV-MEM-23**：`memory.last_memory_revision` 生命周期：每 Thread Thread-scope HookState 持久化，新线程初值=创建时 Bot 当前 revision（首次唤醒不回补历史），fork 继承源捕获的 Thread scope（不重复已随共享前缀继承的块），恢复/重启从持久状态与块重建，末尾批次丢失按旧状态重算且不重复已持久块；块与状态同批原子；Store 不可用跳过且不推进状态/不阻塞；已终止/墓碑后不再追加且不回滚既有块/状态；静态 usage 与可见 tools 不被同步行为改变。

## 实现入口

- `agos-bot` 的 `memory` 模块（`Spec: docs/architecture/memory-store.md`）：`fs`（唯一受限 IO/路径/锁/权限）、`config`、`model`、`state`、`journal`、`changes`/revision 变更历史、`batch`（`Batch`/`MemoryModel`/`plan_batch`/`mechanical_shard_ops`）、`store`（`BotStore`/`MemoryView`/`MemoryViewHandle`/tx 恢复/提交前安全阀与 tidy 按需 archive 载入）、`render`/`tools`/`prompts`/`tidy`/`tidy_runtime`/`subsystem` 见 [`memory-retrieval.md`](memory-retrieval.md)。
- 外部依赖只允许 `agos-domain`、`agos-thread`、`agos-model`、`serde_json`；仅 `memory/fs.rs` 允许使用 `std::fs`（其余模块经 `fs` 封装）。
- S5a 提供完整存储/恢复/读侧基础；S5b1 已接真实历史证据解析、启动 pending/journal 对账与 collector 单写者调用；S5b2a 补齐 tidy 状态 schema、提交前机械分片安全阀与 tidy 按需 archive 载入；真实评测接线与模型驱动接线由后续 S5b2 完成；Bot 删除拒绝由 kernel/gateway 注入；S8 落地 revision/change history/`MemoryChangeBlock`/Thread-scope HookState `memory.last_memory_revision` 与 schema bump（旧数据目录拒绝）。

## 待定问题

无。
