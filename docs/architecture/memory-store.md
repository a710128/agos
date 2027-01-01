# 记忆存储与维护

状态：accepted（2027-01-01）

## 范围

负责：记忆在 L1 `agos-bot` 的归属与依赖/IO 边界、记忆命名空间与 Bot 间隔离、三类记忆（RULES/HOWTO/FACTS）与读写阈值、四类存储（`rules`/`knowledge`/`facts`/`journal`）及条目 schema/ID/provenance/确认/状态、初始平文件与 tidy 动态索引/分片演进、prompt 驱动的每 turn 及时写入与每日 tidy 职责、journal schema/长期保存/不在 tidy 范围、prompt 资产/版本/迭代契约、无限累积策略、记忆配置与默认、`[memory]` 配置键与默认值。

不负责：唤醒注入内容与预算、只读检索工具与派生索引、跨 Thread 可见语义（见 [`memory-retrieval.md`](memory-retrieval.md)）、Thread 通用 hook/turn 边界/唤醒顺序（见 [`threads.md`](threads.md)）、内核注入/配置解析/恢复装配（见 [`kernel.md`](kernel.md)）、模型协议投影（见 [`models.md`](models.md)）、事件日志/storage 与恢复（见 [`persistence.md`](persistence.md)）、上下文压缩（见 [`threads.md`](threads.md) 与 [`../roadmap.md`](../roadmap.md) 的 M3b）。

## 归属、隔离与文件写入模型

- 记忆逻辑位于 **`agos-bot` 包内 `memory` 模块**（文件存储/检索/tidy/journal/hooks/prompt 等子模块），通过 Thread 提供的通用 hooks/公开方法操作 Thread；`agos-thread` 不依赖 `agos-bot`，不认识 memory 术语、类型或存储。`agos-bot` 允许依赖 `agos-model`（用于投影 helper/后台模型请求），仅 `memory` 子模块允许受限普通文件 IO（`std::fs`、原子替换；manifest 守卫已更新为仅放行 memory 子模块的受限文件 IO，仍禁止 storage/SQL/线程/sleep/真实时钟/第三方 IO 依赖；时间通过注入时钟/`HookHost`）。不存在独立 `agos-memory` crate。**M3 状态**：设计已接受（ADR-0027）；M3a P1 已落地文件存储基础（条目 schema/四类存储/journal/state/派生索引/单写者原子写/损坏容忍/Bot 身份与删除 gate/`MemoryConfig` 结构与校验/只读查询与可构造只读工具）；P2 及时写入与 hooks/注入/回查、P3 tidy 与动态分片、P4 prompt 迭代仍待按 roadmap 落地。
- **持久化直接使用普通文件**：每个 Bot 拥有独享逻辑记忆命名空间（消息/工具/模块协议永不暴露真实磁盘路径），文件本身是记忆内容的事实来源；`memory` 模块直接用 `std::fs` 读写文本文件，不依赖 `agos-storage`/SQLite/事务性端口或事件日志，恢复也不从事件日志重建记忆文件。
- **单写者与原子写**：每 Bot 的记忆写操作由 memory 模块内互斥锁/串行队列串行执行（单写者）；普通文件写入一律“写临时文件 → fsync → rename 原子替换”（目录/单文件按需要 fsync），多文件整理先在内存/staging 完成全部校验再逐文件替换，失败保留旧文件并清理临时文件；写入损坏容忍/恢复（坏行/坏文件诊断、备份/隔离、从 archive/journal 重建可重建状态，绝不静默覆盖旧内容）；只允许 UTF-8 文本文件，拒绝二进制/非法路径/超限结构。Bot 删除后所有入口（工具、hook、后台任务、tidy、检索）以 Bot 状态 gate 拒绝访问（物理清理推迟，事件日志保留 tombstone）。普通 Thread 只读，写入只由 memory 模块后台任务完成（见「及时写入」与「每日 tidy」）。
- **INV-MEM-1**：内核记忆接口/工具必须以调用方 Bot 身份确定命名空间，跨 Bot 读取、检索或写入必须被拒绝。
- **INV-MEM-2**：真实记忆磁盘路径不得作为公开 API/工具结果/注入内容暴露给调用方。
- **INV-MEM-3**：每个 Bot 的记忆只由 `agos-bot::memory` 模块写入，模块内按 Bot 单写者串行；普通 Thread 只暴露只读记忆工具，不存在具有写权限的长期常驻 Thread。
- **INV-MEM-4**：记忆命名空间只允许 UTF-8 文本文件（含 `journal/*.jsonl` 与内部 `state.json`）；二进制或非文本内容不得写入。
- **INV-MEM-5**：记忆文件写入必须经 memory 模块单写者串行、临时文件 + fsync + rename 原子替换且失败不破坏旧文件；记忆读写不依赖 `agos-storage`/SQLite/事件日志事务，恢复不重建记忆文件。

## 三类记忆与读写阈值

- **RULES**（`rules` 存储）：必须遵守的规则、偏好、流程、边界与作用域限定；`HOWTO`（`knowledge` 存储）：经高投入探索/失败弯路且最终获用户确认的可复用经验（场景/步骤/避坑/验证）；`FACTS`（`facts` 存储）：用户直接告知或确认的长期事实、偏好、纠正后的最新值、带来源的确认结论。此三类是 active 记忆；`journal` 是独立长期事件流水（不属于三类 active 记忆）。
- **来源与确认**：记忆必须来自用户或用户确认的信息。**“用户确认”由 prompt 让模型结合上下文判断**：prompt 内置正反例与边界（明确用户陈述/确认 vs 助手自提未确认、一次临时指令、临时验证码/一次性信息、未确认工具结果/猜测、重复行为推断偏好、泛泛否定等），模型产出必须带可审计的证据引用（`thread_id`/`turn_id`/`message_id` 或原文引用）；证据引用随条目/journal 记录。**模块只做结构/文件安全/引用格式校验，不替模型做语义判断**，也不通过反复让人类确认来规避模型确认判断；允许模型/整理（tidy）新增、改写、合并、重组 active 记忆，前提是 prompt 规则要求其遵守“来自用户或用户确认”并保留/更新证据引用。隐私/敏感内容的最终判定规则见 Q-MEM-9（P4 prompt 迭代与 reviewer 明确，不阻塞 P1–P3 结构实现）。
- **写侧阈值**：信息连同必要上下文脱离当前 Thread 后仍有价值才写入长期 active 记忆；脱离当前 Thread 即失去意义/误导则不写（临时但跨 Thread 有用的信息按此阈值可写）。RULES 不写一次性临时指令/助手自提未确认规则/跨项目套用/仅重复行为推断/泛泛否定；FACTS 不写一次性验证码/一次性地址/当前线程临时口径/未确认工具结果/猜测/一次选择当长期偏好；HOWTO 不写一次成功无弯路/未确认成果/被否定的错误中间方案/普通文档可查内容。
- **读侧阈值**（由 [`memory-retrieval.md`](memory-retrieval.md) 的注入/检索实现）：同时满足跨 Thread 价值、与当前任务相关、有效且最新、当前有权限才读；过期/被取代/已撤销/越权不读。

## 存储格式、条目 schema 与动态演进

四类存储：`rules`（RULES）、`knowledge`（HOWTO）、`facts`（FACTS）、`journal`（turn 流水）。**初始/记忆量小时直接写平文件** `rules.md`、`facts.md`、`knowledge.md`，不强制一开始就有索引；条目保持人可读 + 简洁可解析元数据。每条条目至少包含：稳定 ID（`R-0001`/`K-0001`/`F-0001`，单调分配、不复用）、日期（`YYYY-MM-DD`）、类型与 `status`（`active`/`superseded`/`archived`/`retired`）、`scope`（`global`/`project:<id>`/`topic:<name>` 等）、`origin`（`user`/`extract`/`tidy`）、来源引用 `src`（`thread:<id>/turn:<id>` 等）、确认依据 `confirmed`（用户消息/确认引用）、`replaces`/`supersedes`/`by` 关系、可选 tags/expires、用户手工/置顶标记（`pinned`/`user`）。`facts`/`rules` 采用行式 Markdown 加行内可解析元数据；`knowledge` 采用块式条目（块头含 ID/元数据，块体含 summary/场景/步骤/避坑/验证/确认依据）。用户要求“忘掉”/撤销的条目默认标 `archived`/`retired`（保留可追溯原文但排除在默认注入与检索结果外）；仅用户明确要求彻底删除时提供显式物理移除路径。

**由每日 tidy 动态整理（不固定单文件硬上限）**：

- 当文件变大/组织变差时，tidy 把具体条目按主题/项目/作用域拆到 `rules/`、`facts/`、`knowledge/` 目录下多个分片文件；例如 `rules.md` 变为索引 + 给模型看的检查顺序与使用说明（如“每次回答前先按顺序读取 `rules/global.md`，再按任务读取对应项目/主题规则分片，不确定时使用记忆搜索；索引列出每个分片的作用域/何时读/摘要”）。索引本身过大时继续分组/分层；小记忆可继续直接写在 `rules.md`。
- `facts.md`/`knowledge.md` 同样可拆为 `facts/<topic>.md`、`knowledge/<topic>.md` 及对应索引/摘要，或合并小分片、拆分大分片、重排、重写以便阅读和检索。
- 是否做 index/分片拆分由 prompt 中的**固定参考规则（行数/字节/主题数量等启发式，可配置）+ 模型判断**决定；不同整理策略可写不同 prompt；**无硬性“超限就截断/丢弃”**，超过软目标只提示 tidy 整理/索引化，不以丢失用户信息换取容量。

## prompt 驱动的及时写入与 journal

- 每轮结束（turn finished，含成功/失败/工具续接 turn 边界）由 memory hooks 触发**低优先级短生命周期总结 Thread**（普通 Thread，生产复用内核统一 `ModelDriver`，bench 测试组装层可注入独立 driver；走调度器/模型槽位，结果/失败/超时后终止）：读取该 turn 的只读快照/引用，由 prompt 生成该 turn 摘要 + 提取/更新类记忆。主 Thread 不阻塞等待该任务；失败/超时记录待处理状态（`state.json`）并在后续唤醒/tidy/重启时补偿重试；重试幂等（按 `thread_id`/`turn_id` 去重）。
- **及时写入是一级写入路径**：满足阈值的新增 active 条目在总结任务中由 prompt 判定并产出结构化写入意图，memory 模块做结构/文件安全/证据引用格式校验后串行原子写入 `rules.md`/`facts.md`/`knowledge.md`（或当前分片）；不做大范围合并/归档（那是每日 tidy 的职责），但可把被更新/撤销的旧条目标 `superseded`/`retired`。
- **Journal 必须存在、长期保存、不清理**：`journal/YYYY-MM-DD.jsonl`，每天一个文件、每行一条 JSON、append-only（崩溃容忍末尾残缺行，读取跳过并诊断）；每 turn 记录摘要与原始引用：至少 `schema_version`、`id`、`date`、`ts`、`kind`（turn summary）、`bot_id`（目录确定时可省略）、`thread_id`、`turn_id`、`trigger_message_id`、`message_ids`/`source_refs`（消息/事件引用）、`summary`、`outcome`（成功/失败/工具续接/中断等）、`confirmation`（确认证据）、`candidate_types`、`prompt_version`/`extractor_version`；不把整篇原文复制进 journal，只保留摘要与引用。`thread_id`/`turn_id` 作为幂等键，同 turn 重试不重复追加。
- **Journal 不在 tidy 整理范围内**：tidy 绝不改写/重组/清理/删除 journal，只把它当原始聊天素材来源读取用于整理优化记忆；AI 通过只读工具检索/回阅历史 journal，并按其中的引用回查原 Thread（见 [`memory-retrieval.md`](memory-retrieval.md)）。journal 不做整体加载，只按日期分片检索。
- **INV-MEM-6**：每个 turn 结束边界必须触发 prompt 驱动的总结/提取后台任务（失败/超时不阻塞主 turn 且待处理状态持久化可补偿），成功任务必须为该 turn 追加幂等 journal 记录并在满足阈值与确认规则时更新三类记忆。
- **INV-MEM-9**：journal 必须是按日 `journal/YYYY-MM-DD.jsonl` append-only 文本 JSONL，记录摘要与原始 `thread_id`/`turn_id`/消息/事件引用；journal 长期保留且不得被 tidy 改写/重组/清理，重复写入按 `(thread_id, turn_id)` 幂等。

## 每日 tidy（重整优化）

- **触发与运行形态**：每日由低优先级短生命周期 **tidy Thread**（普通 Thread，走调度器/模型槽位）执行；在 Bot 空闲窗口触发，可配置（默认本地 `03:00–08:00` 窗口 + 空闲检查 + 少量并发：每 Bot 至多 1 个 tidy、全局默认 2 个；Bot 空闲默认指该 Bot 无运行中 turn/工具/Job，“窗口内到点且 Bot 空闲”触发）。状态/水位/待处理 turn 用 memory 目录内部文本文件 `state.json` 持久化（`schema_version`、tidy 水位/最近成功时间、待处理 turn/任务、prompt/tidy 版本、幂等键等）；重启后从 `state.json` 与文件补偿。失败有退避/重试上限，不阻塞主对话。
- **核心职责是重整优化**：理论上记忆都应及时写入，tidy **不是主要写入路径**；它读取前一天（或水位后）journal 与新增/当前记忆，合并去重、纠正组织、更新/取代过时内容、拆分/合并/索引化、改进清晰度与可检索性；可保留/归档旧内容与来源（archive 保留原 ID/provenance/原因），不丢追溯；允许在 prompt 规则（来自用户或用户确认、保留证据）下新增/改写/合并/重组 active 记忆。
- **输入/输出**：输入为水位后的 journal 分片、当前 active 记忆/索引/archive 摘要、`state.json` 与 prompt 版本；输出为模型产出的结构化变更意图/ops（如 merge/supersede/rewrite/archive/split/index/新增，具体 schema 由 P3 实现定义），由 memory 模块按 prompt 约束与结构/文件安全校验后串行应用；应用前把多文件新内容在 staging 完成全部校验，再逐文件原子替换并最后更新 `state.json`，失败保留旧文件且不推进水位；同一输入重复执行幂等无操作。
- **限制与保护**：固定启发式（行数/字节/主题数量等，默认软目标：rules 入口约 ≤100 行/8KB、单分片约 ≤200 行/16KB，可配置）+ prompt 模型判断决定是否拆分/合并/索引化；不同整理策略可写不同 prompt；无硬性超限截断/丢弃。默认保留用户手工/置顶条目（`origin=user`/`pinned`）不被自动改写/删除；模块强制校验路径/文件白名单、文本格式、schema、ID 唯一、受保护条目不删改、变更不丢 provenance、journal 不在写集合内；tidy 失败/中断不影响旧文件与主对话，退避后重试。
- **INV-MEM-7**：tidy/提取产生的写入必须保留 provenance 与确认证据，支持对现有条目的更新、合并、supersede、归档与重组，禁止只追加导致重复膨胀。
- **INV-MEM-8**：用户手工写入/置顶（`origin=user`/`pinned`）的记忆条目不得被自动提取或 tidy 覆盖、删除。
- **INV-MEM-10**：tidy 不得修改或清理 journal；不得硬截断/丢弃用户信息；受保护条目保护、失败不破坏旧文件、journal 不在写集合内必须由模块校验强制。
- **INV-MEM-11**：记忆组织必须支持由 tidy 依据 prompt 启发式 + 模型判断在平文件、索引 + 分片、分层索引之间动态演进；任何拆分/合并/重写不得丢失条目 provenance/确认引用或原始可追溯内容。

## Prompt 资产与迭代契约

- Prompt 资产归属 `agos-bot::memory`（版本化文本资产，如 turn 总结/提取 prompt、tidy prompt、记忆使用/读取说明 prompt），版本号记录进 journal 记录的 `prompt_version`/`extractor_version` 与 `state.json`，可审计；prompt 文本/版本对评测报告可追溯。
- 角色/职责/约束：总结/提取 prompt 定义摘要结构、三类记忆阈值、用户确认判定正反例/边界与必须输出证据引用；tidy prompt 定义重整优化职责、启发式拆分/索引策略、保护规则与不丢追溯；使用说明 prompt 指导主 Thread 按顺序读取 rules 入口/分片并使用只读记忆工具（内容与预算归属 [`memory-retrieval.md`](memory-retrieval.md)）。prompt 资产不替代模块结构/文件安全校验。
- 迭代契约（P4 专项，P0 只定契约不写最终产品 prompt 代码）：prompt 调优是核心工作，像给子 agent 写清晰要求一样迭代；评估以 `bench/memory` 的 `manual_rubric` 为金标准，自动字段与 LLM judge 仅辅助；禁止修改 80 条用例/评分/rubric/world，禁止按用例硬编码/读取 oracle 或评测文件/答案泄漏；按通用能力归类改动并保留变体/压力用例检查泛化；每次改动记录 prompt 版本并接受独立评测 reviewer 监督；不得把 `compact` 未实现的用例伪装通过（`compact` 在 M3b 前保持 `UNSUPPORTED`）。

## 无限累积策略

- 不靠删除用户信息或硬截断实现容量控制；靠“平文件 → 索引 + 分片 → 分层索引”的 tidy 演进 + 常驻只注入 rules 入口/索引 + facts/knowledge 索引 + 按需只读工具读取 + 派生全文/日期/thread 索引；journal 长期按日分片只检索不整篇加载。
- 派生索引不是事实来源，可随时从规则/知识/事实/日志文件重建；v0 以全文检索为主，不引入 embedding。
- 长期运行用合成累积测试验证（P3：模拟多天/多 turn 数据，断言注入大小有界、tidy 耗时/幂等、检索命中、崩溃恢复、journal 可检索）；具体软阈值与配置默认可调，写入规范但不伪造“已实现”。

## 配置与默认

`[memory]` 及子表的键、默认值与校验归属本文（Server 解析见 [`kernel.md`](kernel.md)）；P1 已落地 `MemoryConfig` 结构/默认值与校验（Server 解析转发在 P2 接入），尚未接入的运行时行为仍归属 P2–P3：

| 配置键 | 类型/校验 | 默认值 | 说明 |
|---|---|---|---|
| `memory.enabled` | bool | `true` | 生产启用记忆子系统（测试/bench 可关闭；未实现前功能为无操作占位） |
| `memory.timely.timeout_ms` | 整数 `>0` | `60000` | 每 turn 总结/提取后台任务超时；超时不阻塞主 turn，写待处理状态 |
| `memory.tidy.window_start` / `window_end` | 本地时间 `HH:MM` | `03:00` / `08:00` | 每日 tidy 可运行窗口（窗口有效且 `start != end`） |
| `memory.tidy.idle_seconds` | 整数 `>=0` | `0` | Bot 空闲检查额外要求（默认仅要求无运行中 turn/工具/Job） |
| `memory.tidy.max_concurrent_per_bot` | 整数 `>=1` | `1` | 每 Bot 并发 tidy 上限 |
| `memory.tidy.max_concurrent_global` | 整数 `>=1` | `2` | 全局并发 tidy 上限 |
| `memory.tidy.timeout_ms` | 整数 `>0` | `600000` | 单次 tidy 任务超时 |
| `memory.tidy.failure_backoff_ms` | 整数 `>=0` | `60000` | tidy 失败退避基线（指数退避、可重试上限） |
| `memory.wake_context_max_lines` | 整数 `>0` | `200` | 唤醒 `memory_context` 行预算（语义见 [`memory-retrieval.md`](memory-retrieval.md)） |
| `memory.background_priority` | 整数 `0..=255` | `200` | 总结/tidy 短生命周期 Thread 默认低优先级（受子线程不得高于父 base 约束，取不低于父 base；走调度器/模型槽位） |
| `memory.rules_entry_soft_lines` | 整数 `>0` | `100` | prompt 中 rules 入口软目标（提示 tidy 拆分/索引化，非硬截断） |
| `memory.shard_soft_lines` | 整数 `>0` | `200` | 单分片软目标（提示 tidy 拆分/索引化，非硬截断） |
| `memory.max_entry_chars` | 整数 `>0` | `2000` | 单条目/digest 结构 sanity 上限（超出拒绝/要求缩短，不截断用户原文） |

## 实现入口与阶段状态（M3a P1）

- P1 实现位于 `crates/agos-bot/src/memory/`：`config.rs`（`MemoryConfig` 默认值/类型/校验）；`paths.rs`（逻辑路径白名单、日期/分片名校验、逻辑引用解析）；`entry.rs`（`R-`/`K-`/`F-` 条目 schema、元数据解析/序列化、稳定 ID 与关系/确认/protection 字段）；`journal.rs`（`journal/YYYY-MM-DD.jsonl` 记录 schema/校验与查询类型）；`state.rs`（`state.json` schema_version/ID 计数器/水位/待处理基础结构）；`index.rs`（可重建派生文本索引）；`atomic.rs`（受限 UTF-8 文本校验、临时文件+fsync+rename+目录 fsync、多文件 staging 校验应用、损坏隔离备份、符号链接拒绝与受限权限）；`store.rs`（每 Bot 单写者锁、Bot 身份/状态 gate、受保护条目强制校验、只读快照查询/文本搜索/journal 检索）；`tools.rs`（可构造只读工具定义、handler 与 `ToolHook` 适配器，不接线 kernel）。
- 物理布局仅为 memory 模块内部实现细节：`<home>/bots/<bot_id>/memory/` 下包含平文件 `rules.md`/`facts.md`/`knowledge.md`（及未来 tidy 分片 `rules/<name>.md` 等）、`journal/YYYY-MM-DD.jsonl`、`state.json`、派生 `index/` 与损坏文件旁置备份 `*.corrupt*`；真实路径不通过公开 API/工具结果/注入内容暴露，对外仅使用 `rules.md`、`rules/<topic>.md`、`journal/YYYY-MM-DD.jsonl` 等逻辑路径与条目 ID。
- P1 只读工具/查询覆盖条目列出、按 ID/逻辑引用/逻辑文件读取、active 记忆文本搜索、基础 journal 按日期/thread/turn/关键词检索与读取；不实现写入/编辑/删除工具。journal append-only 追加按 `(thread_id, turn_id)` **全局跨日期幂等**、同一记录 `id` 全局唯一；通过按日轻量派生键索引 `index/journal-keys/<YYYY-MM-DD>.jsonl`（首行 `journal_index_meta` 记 `source_bytes`/`source_lines`/`record_count`/`last_record_id`，后续行仅 `id`/`thread_id`/`turn_id`/`date`/`line`；day 索引同样带该 meta 头）流式查找并随 append/日加载/隔离增量维护；读取前核对源 journal 文件当前字节长度、索引记录数/末记录 ID、每条 key 的 `date` 与文件名一致，空/截断/陈旧/损坏索引判为不可信并从未加限的 journal 日文件流式重建回写，不把全部记录加载入内存；append 跨日检查前对相关日期逐日校验/重建，任何其他日期无法读取或校验时记录诊断并保守拒绝 append（不静默漏检）；append 命中已有幂等键返回 `Existing` 且不写文件，跨日重复记录 id 拒绝（错误信息不带未校验字段），既有跨日重复文件在按需加载时产生 `journal_cross_date_duplicate` 诊断并按较早日期/行优先去重。journal 容忍/诊断坏行或末尾半行（截断尾行诊断去重）；单记忆文本源文件有 8 MiB 结构上限：journal append 前检查现有大小+本次字节，超限直接 `TooLarge` 不写入；已存在的超限 journal 在按需懒加载时只记诊断并按行 best-effort 读取，绝不当作损坏隔离成 `.corrupt`；append 成功后直接把新行解析进内存并增量更新该日索引，不整文件回读。打开 store 只列出 `journal/` 日期文件，不一次性读取解析全部历史 journal；search/read 按查询日期/范围懒读取单个日文件（有界 LRU 缓存最多 4 天）；派生索引为 `index/entries.jsonl` + `manifest.json`、按日 `index/journal/<YYYY-MM-DD>.jsonl` 与 `index/journal-keys/<YYYY-MM-DD>.jsonl`，缺失/损坏按需重建并可降级；派生索引文件不套用源文件 8 MiB 上限；`rebuild_index`/显式 `index_snapshot` 才遍历全部日期。懒加载隔离/移除日期时 best-effort 清理该日派生 day/key 索引并更新 `manifest.json` 的 `journal_dates`；open/`rebuild_index` 清理不属于当前日期集合的孤立日索引文件；transient I/O 错误只记 `journal_file_io_error` 诊断且不缓存空结果，允许后续查询重试。
- P1 写入一致性：append/update/delete/staged 将条目文件与（内容确实变化的）`state.json` 作为同一批 staging 原子替换（全部校验/fsync 后逐文件 rename，失败整体回滚并清理临时文件），state 写失败不会返回成功、不会留下部分条目或造成 ID 复用；delete/update 若 state 内容未变化则不重写 state 文件，变化时与条目同批原子写入。自动流程（`actor != User`）staged 写入不能新增 `origin=user`/`pinned`/`user` 条目，也不能给已有非受保护条目添加这些标记；受保护条目只允许原样跨文件迁移（ID/内容/provenance/确认/状态均不变，支持 P3 拆分），任何修改/删除拒绝；非受保护条目跨文件移动也强制保留 `src`/`confirmed`，否则拒绝 `ProvenanceLoss`。自动流程删除旧非受保护 ID 并新增不同新 ID 的替代/provenance 规则留 P3 按 `INV-MEM-7` 与 `replaces`/`supersedes`/合并语义约束（P1 不实现 tidy 语义替换规则）。
- P1 诊断/带外文本与备份：条目文件中意外非空行、损坏成非前缀形式的条目行与 knowledge 块外 prose/标题产生解析诊断（`entry_parse` 或 `entry_unexpected_line`）；不会当作整个文件损坏隔离。重写条目文件时仅在旧诊断/非条目文本**确实会被新内容丢失**时才复制备份为同目录 `.bak[.N]`（不静默丢弃旧内容）；已有相同内容的 `.bak*` 复用而不新增副本（staged 原样保留 prose 的重复重写不产生备份）；重写成功后清除该逻辑路径的旧 `entry_parse`/`entry_unexpected_line` 诊断并保留备份诊断；staged 写入允许非条目 prose/索引用说明原样落盘（P3 兼容），但仍拒绝 malformed 条目行。损坏/非 UTF-8/二进制源文件隔离为 `.corrupt[.N]`（不静默覆盖）；journal 非 UTF-8 文件在懒加载时诊断并隔离，超限 journal 不隔离。
- P1 权限与打开成本：新建及已存在的每 Bot 记忆目录收紧为 `0700`、文件 `0600`（打开时递归收紧已有目录/文件）；打开时若 `state.json`/条目索引内容未变化则不重写（按序列化内容比较），不触发额外写入/fsync。安全边界（N1/TOCTOU）：路径白名单、符号链接拒绝与 `0700`/`0600` 单用户本地目录权限用于 v0 隔离；路径检查与后续 open/rename 不是 dirfd/openat 级原子操作，同用户并发外部进程在检查后替换路径的 TOCTOU 不在 v0 保证内。
- 尚未实现（P2/P3/P4）：每 turn prompt 驱动的总结/提取即时写入与 hooks/后台任务、`memory_context` 注入、kernel/server `[memory]` 配置解析转发与 hooks 注入、按 journal 引用回查原 Thread 历史的工具接线、每日 tidy（合并/拆分/分片/归档/水位补偿）、prompt 资产与 bench `real`；P1 不伪造这些行为。

## 约束

- 上述 `INV-MEM-1` 至 `INV-MEM-11` 为本文硬约束（定义分布在上文对应小节）；其中 prompt 驱动确认的结构校验不得伪造语义判断，引用格式/必填字段缺失的写入必须拒绝（由 P1/P2 测试引用；P1 已由条目/journal schema 校验测试覆盖结构字段与引用格式，语义确认判断待 P2 prompt 与测试）。

## 已解决历史问题

- **Q-MEM-1**（已解决，保留编号供历史 ADR/正文引用）：条目 schema、四类存储布局、索引与分片格式按 ADR-0027 与本文「存储格式、条目 schema 与动态演进」定稿。
- **Q-MEM-2**（已解决）：水位/待处理/版本由 `state.json` 与 journal 幂等键维护。
- **Q-MEM-3**（已解决）：幂等由 `(thread_id, turn_id)` 与条目 ID/规范化操作校验保证；语义判断在 prompt 资产，模块只做结构与文件安全校验。
- **Q-MEM-4**（已解决）：用户要求忘掉/撤销默认归档/标记并从默认注入与检索排除，明确要求时提供显式物理移除路径。
- **Q-MEM-5**（已解决）：每日空闲窗口 + 空闲检查触发，默认见「配置与默认」。
- **Q-MEM-6**（已解决）：总结/tidy 使用普通低优先级短生命周期 Thread、走调度器/模型槽位，默认优先级与并发见「配置与默认」。
- **Q-MEM-7**（已解决，保留编号供历史 ADR 引用）：随 ADR-0027 取消旧同步设计而关闭，不再适用。
- **Q-MEM-8**（已解决）：单写者 + 临时文件 + fsync + rename 原子替换 + staging/损坏恢复，见「归属、隔离与文件写入模型」与「每日 tidy」。

## 待定问题

- **Q-MEM-9**：隐私/敏感内容（验证码、密钥、一次性凭证、敏感私人信息等）的自动写入边界与最终 prompt 规则待 P4 与独立 reviewer 明确；当前不影响 P1–P3 的存储/结构实现，bench `manual_rubric` 仍为判定金标准。
