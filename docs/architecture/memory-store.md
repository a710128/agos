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
- 根页：`rules.md`、`facts.md`、`knowledge.md`；分片 `<kind>/<seg>[/<seg>].md`（seg 匹配 `[a-z0-9][a-z0-9_-]{0,31}`，允许任意深度）；归档 `archive/<kind>/...`；`journal/YYYY-MM-DD.jsonl`；`state.json`；`.tx/`。
- 条目头正则 `^## ([RKF])-\d{4,}$`；正文出现同型行校验拒绝。字段 `status(active|superseded|archived)`、`date`、`origin(collect|tidy|user)`、`evidence`（可多条）、`pinned`；正文首行即索引摘要。仅允许 UTF-8 文本，写入拒绝二进制/非法编码。
- journal 每 root turn 一行：`{schema_version, date, ts_ms, thread_id, root_turn_id, turn_ids[], outcome, trigger_message_id, reply_message_id, message_ids[], tool_call_ids[], summary, evidence[], prompt_version}`；身份 `(bot_id, root_turn_id)`；append-only，永不 tidy/改写。
- `state.json`：`{schema_version, next_ids{R,F,K}, pending[], tidy{watermark, run{...}}}`；`pending` 含完整 collector manifest（源 thread/root turn/turn_ids/trigger/reply/message_ids+角色/tool_call_ids/date/attempts）。初始化/恢复固定序列见 [`memory-retrieval.md`](memory-retrieval.md)。
- 文件与 `state.json` 是唯一权威；不维护派生索引，不依赖 storage/SQLite/事件日志同事务。重启不重建记忆文件。

## 单写者与原子提交

- 每 Bot 一条串行任务队列（collector/tidy/pending 持久化共用）→ 唯一 `BotStore::commit(Batch)`；每 Bot 一把文件锁；`agos-bot` 不依赖 storage。
- 一次提交恰属一个语义操作：turn 提交 = 当日 journal 一行 + 受影响页面 + state；tidy unit = 页面 + state；pending-only = 仅 state。
- `plan_batch` 是纯函数并先行全量校验（schema/evidence/保护/路径/ID/布局）；校验失败零写盘。
- 提交协议（redo-tx + 真 append）：
  1. 受影响文件写同目录 `.new`（0600，拒绝 symlink）+ 文件 fsync + **父目录 fsync**。
  2. 原子写 `.tx/tx.json`（每文件 old/new hash；journal 记 base_len/base_hash/line_bytes）。
  3. 逐文件 rename 替换目标。
  4. journal 按前缀补齐 append。
  5. fsync 并删除 tx。
- 恢复只 roll-forward，无回滚：`.new` 丢失、目标被外部修改或 tx 损坏 → fail-closed 只读诊断。
- journal 尾部撕裂行：允许按 tx 佐证截断；无 tx 且行不完整时截到最后完整行并诊断。
- 提交前重读文件 hash 与缓存基线比对（运行中外部修改拒绝）；支持停机离线手编（`origin=user`/`pinned` 保护生效）。
- 外部可见性措辞：**无半写**限定为“进程内快照与重启恢复后无半批”；rename 序列进行中磁盘外部读者可能看到混合态。
- `next_ids` 丢失时对全部页面（含 archive/degraded）原始字节扫描 max+1，绝不复用。`state.json` 损坏 → 一次性 `state.corrupt` 隔离，pending 丢失窗口文档化，tidy 水位保守置最新 journal 日。

## 保护、版本与 degraded 页

- `origin=user` 或 `pinned` 条目：自动操作（collect/tidy）不可增、改、合并、归档，仅允许原样布局移动。
- `update/replace/merge` 一律新建 ID，旧条目标 `superseded_by` 且正文/证据原样保留（不可变版本）；不物理删除；忘掉 = archive（默认不注入不检索，显式 status 可查）。
- evidence 必须可解析到源 root turn 的 user/client 消息或既有证据链；前缀保留源 ID，无映射表。
- journal 永不在写集合：路径构造层也硬拒。
- **degraded 页**：非法元数据、重复 ID 或 kind 不匹配 → 该页标 degraded（只读诊断）。新 add 目标为 degraded 页时重定向到健康溢出页；对 degraded 页内条目的修改 op 跳过（该 op 不应用），但同批 journal 照写并记 warnings，不阻塞队列；tidy 不移动 degraded/frozen 页。

## 约束

- **INV-MEM-1**：每 Bot 单写者：collector/tidy/pending 持久化共用一条串行任务队列，唯一写入口 `BotStore::commit`。
- **INV-MEM-2**：一次提交恰属一个语义操作并作为单一原子批落盘（journal 行 + 页面 + state 同批）；进程内快照与重启恢复后无半批。
- **INV-MEM-3**：`plan_batch` 先全量校验，解析/校验失败零写盘；不产生部分文件。
- **INV-MEM-4**：恢复只 roll-forward 无回滚；journal 尾部撕裂行按 tx 佐证截断，无 tx 时截到最后一个完整行并诊断；`.new` 丢失/目标被外部修改/tx 损坏 fail-closed 只读诊断。
- **INV-MEM-5**：Bot 隔离与访问校验：按调用方 Bot 身份确定命名空间，拒绝跨 Bot 访问、拒绝路径泄漏、拒绝非 UTF-8/二进制写入；已删除 Bot 的记忆访问被拒绝。
- **INV-MEM-6**：文件与 `state.json` 是唯一权威：无派生索引、不依赖 storage；ID 单调递增且绝不复用；不物理删除条目；journal 永不改写且硬拒绝进入 tidy 写集合。
- **INV-MEM-7**：保护与不可变版本：`origin=user`/`pinned` 自动操作不可增改合并归档（仅原样移动）；update/replace/merge 新建 ID 且旧条目 superseded_by 保留原正文/证据；evidence 必须可解析到源 root turn 或既有证据链；忘掉即 archive。
- **INV-MEM-8**：degraded 页规则：非法元数据/重复 ID/kind 不匹配页只读诊断；新 add 重定向到健康溢出页；修改 op 跳过但同批 journal 照写并记 warnings；tidy 不移动 degraded/frozen 页。
- **INV-MEM-9**：`next_ids` 丢失时扫描全部页面原始字节取 max+1 绝不复用；`state.json` 损坏隔离为一次性 `state.corrupt`，tidy 水位保守置最新 journal 日。
- **INV-MEM-10**：启动恢复序列固定（打开合法 Bot Store、redo roll-forward、撕裂行处理、载 pending、对账/journal 见 [`memory-retrieval.md`](memory-retrieval.md)），缺页/Store 结构损坏/tx 损坏 fail-closed。

## 实现入口

- `agos-bot` 的 `memory` 模块（`Spec: docs/architecture/memory-store.md`）：`store`/`journal`/`render`/`queue`/`fs` 等由本文件约束；骨架保留 `memory/` 目录与子模块占位。
- 外部依赖只允许 `agos-domain`、`agos-thread`、`agos-model`、`serde_json`；仅 `memory/fs.rs` 允许使用 `std::fs`。
- 骨架阶段仅模块占位；实现按 roadmap S5 落地。

## 待定问题

无。
