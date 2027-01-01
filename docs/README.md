# Agos 设计文档

本目录是 Agos 设计的唯一规范来源。代码、测试、提交说明与后续文档都必须与本目录一致。
本文档是写给未来维护者（包括 AI Agent）的操作手册，不只是目录索引。

当前实现基线：**M2（含 WP-S7 收口清理、回归补齐与验收）已完成并冻结**；M3a P0 文档/ADR 与 **P1 文件记忆存储基础**（条目 schema/四类存储/journal/state/派生索引/单写者原子写/隔离与删除 gate/`MemoryConfig` 结构/只读查询与可构造只读工具基础）已落地，尚未接入 kernel/thread/server/tools 产品代码；M3a 记忆闭环其余部分（P2 及时写入/只读检索注入/hooks/回查/bench real、P3 tidy、P4 prompt 迭代）、M3b 上下文压缩（P5）与 M4（真实工具、MCP、真实 provider 配置联调、录制回放）为后续里程碑，范围与边界见 [`roadmap.md`](roadmap.md)。

## 文档模型与权威顺序

| 类型 | 位置 | 作用 | 是否规范 |
|---|---|---|---|
| 产品说明 | `product.md` | 产品假设、目标、非目标、设计原则 | 是 |
| 术语表 | `glossary.md` | 全项目统一术语 | 是 |
| 架构规范 | `architecture/*.md` | 当前已接受的行为与系统边界 | 是 |
| 决策记录（ADR） | `decisions/ADR-*.md` | 为什么做出某个关键决策、考虑过哪些替代方案 | 历史记录，解释性 |
| 路线图 | `roadmap.md` | 版本范围与里程碑，可调整 | 计划 |

- 当前行为以 `architecture/` 为准；ADR 只解释历史原因，不定义当前行为。若 ADR 与架构规范冲突，说明 ADR 需要被取代，必须修正，不能忽略。
- 规范文档中的关键词：**MUST / MUST NOT** 是硬约束，**SHOULD** 是默认做法，偏离需要说明理由。
- 产品级取舍看 `product.md`；实现与接口看对应的架构文档；术语含义只看 `glossary.md`。

## 文档地图（每个主题只有一个家）

| 文档 | 唯一负责（canonical for） |
|---|---|
| `architecture/kernel.md` | 内核与用户态边界、L1 运行时外壳职责与公开注入 API、CS 架构、Server 运行模型与启动生命周期、通用扩展后台任务接缝（turn-finished 转发/只读 Thread 历史/定时/低优先级线程/静默等待/可注入 driver）、运行目录与配置、CLI 表面、MCP 在内核中的位置 |
| `architecture/threads.md` | Bot / Thread / Subthread 生命周期与所有权级联、Thread 类职责与执行模型（per-thread 串行 lane、Thread 间并行、Step 内工具并行、统一 subscribe、hooks、通用 turn-finished 边界、waitability 抽象、无错幂等终止/由 agos-bot 经 kernel 端口编排）、中断/后台与 inbox 语义、消息与唤醒顺序、内部 thread 金标准格式与内容块、fork 前缀语义、上下文装配与压缩 |
| `architecture/memory-store.md` | 记忆在 agos-bot 的归属与单写者文件直接读写模型、命名空间与隔离、三类记忆（RULES/HOWTO/FACTS）与读写阈值、四类存储（rules/knowledge/facts/journal）与条目 schema、初始平文件与 tidy 动态索引/分片/分层演进、prompt 驱动的每 turn 及时写入与每日 tidy、journal schema 与长期保存、prompt 资产/迭代契约、无限累积、记忆配置与默认 |
| `architecture/memory-retrieval.md` | 唤醒注入 `memory_context`（rules 入口/检查说明 + facts/knowledge 索引/摘要 + 使用说明 + 省略提示）、主 Thread 按顺序读取与只读记忆工具（条目/索引/搜索、journal 检索、按引用回查原 Thread 历史）、预算/省略/降级、派生全文/日期/thread 索引、跨 Thread 共享语义、agos-bot hook 接入 |
| `architecture/scheduler.md` | 全局与模型池并发槽、线程派生运行状态、数字优先级与等待关系继承、排队顺序与准入、全局重试等待队列、SchedulerApi 与纯策略边界、宿主/定时器位置、终止/取消与调度指标 |
| `architecture/persistence.md` | 事件类型/信封/订阅契约归属分层、最佳努力异步持久化（统一 subscribe）、事件 payload schema、inbox/工具/Job 派生 ledger、持久化节点与恢复收敛、幂等性与后台任务重启矩阵、无事务 tombstone 级联收敛 |
| `architecture/models.md` | ModelDriver 适配器边界与投影、L0 agos-model/L2 agos-model-rig 划分与组合根注入、中性错误/取消、真实驱动与 Mock 驱动、MSRV |
| `architecture/tools.md` | Thread 通用工具抽象与 hooks、L2 agos-tools 扩展（工具/Job/wait/subagent/fake）与组合根注入、waitability 不持久化与当前注册表匹配、工具失效注记（`<agos_tool_unavailable>` 投影尾部系统注记）、工具执行模型、MCP client、v0 权限边界 |
| `architecture/protocol.md` | 客户端-服务端传输、RPC 表面、原始 volatile Thread 实时订阅流（推送顺序/事件语义、注册、权威快照对账）、流式事件、对外 MCP 适配器 |
| `architecture/repository.md` | 仓库目录与 Cargo workspace 结构、L0/L1/L2 分层、crate 划分与依赖方向（含 manifest 守卫要求）、WP-S1..S7 拆分阶段、M3a/M3b 子包与清理入口、测试与源码布局约定 |
| `roadmap.md` | v0 范围、里程碑、明确推迟的内容 |

## 维护规则

1. **单一归属**：一个关键决策只在一个规范文档中定义。其他文档只能链接到它，不得复述规则、数字、状态列表或流程。需要引用时写“见 `memory-store.md` 的「隔离」”。发现重复立即删掉其中一处并改成链接。
2. **文档大小**：每份文档只负责一个领域，目标不超过约 200 行。超过时按子问题拆分，并更新上面的地图。不要把所有内容塞进一个文件。
3. **只写当前事实**：架构规范使用现在时描述当前已接受设计，不写变更历史、不写“以前是……”。历史与理由放 ADR。规范里不要保留已废弃的方案，除非明确标为 Open Question。
4. **ADR 不可变**：已接受的 ADR 不改正文。决策被推翻时新增一条 ADR，写明 `Supersedes: ADR-xxxx`，只改动旧 ADR 的状态行为 `Superseded by ADR-xxxx`，同时更新对应架构规范。小修订直接改规范，不需要 ADR。
5. **待定问题就地维护**：未决问题写在其归属文档末尾，编号 `Q-<领域>-<序号>`。问题解决后，把结论写进规范正文并从「待定问题」移除；确需保留已解决编号供历史 ADR/正文引用时，仅可放入该文档的「已解决历史问题」小节（不计入待定问题）；重要取舍同时补 ADR。不要建立集中的 FAQ/待定列表，避免多处过时。
6. **可测试的约束带编号**：架构文档中的硬约束编号为 `INV-<领域>-<序号>`。测试名称或注释必须引用对应编号，例如 `INV-SCHED-2`。修改约束时同步修改编号定义与测试。每个 `INV` 最终必须至少被一处测试引用；对应行为实现后测试必须立即引用其 `INV`，不得削弱或删除已有约束测试来让检查通过。分阶段开发期间，已定义但尚未被代码/测试引用的 `INV` 默认只产生 warning，引用未定义的 `INV` 始终是 error。默认检查始终运行；每个阶段完成时必须审阅默认检查的 warning，确保本阶段已实现行为对应的 `INV` 全部被测试引用（零未引用），worker 报告必须列出这些 `INV` 及对应测试。`scripts/check_docs.py --strict` 将所有未引用 `INV` 提升为 error，只有当全部文档约束预期均已覆盖时才运行；v0/完整发布验收必须运行 `--strict`。
7. **文档与代码同一变更**：改变行为、接口、边界、状态机或配置语义时，必须在同一个变更中更新归属文档。只改代码不改规范视为未完成。
8. **冲突时停止**：若代码与规范不一致，或两份文档矛盾，不要自行选择一边。先指出冲突并请求确认，再把规范改对或把代码改对。
9. **文档先于实现**：新子系统或跨子系统改动先更新规范与必要的 ADR，再写代码。实现中的新发现如果改变设计，先改文档。
9.1 **不清楚必须问用户，禁止自行决策**：开发过程中遇到任何设计上不清楚或有歧义的地方——无论产品功能/行为还是技术方案/架构——必须停下来询问用户，不得假设、猜测或自行选定默认方案。未确认前只能作为归属文档中的 `Q-<领域>-<编号>` 记录并等待用户决定。
10. **链接可用**：跨文档引用使用相对 Markdown 链接，尽量带小节名。不要复制粘贴整段内容。

## 决策如何进入文档

新结论出现时按下表分流，不允许只停留在聊天、提交说明或代码注释里：

| 情况 | 必须做什么 |
|---|---|
| 结论属于已有主题 | 直接修改对应 `architecture/*.md` 的规范正文；同步更新或新增 `INV`，解决并删除对应 `Q` |
| 推翻一条已接受的关键决策 | 新增 ADR 写 `Supersedes`，旧 ADR 只改状态行，并修改规范正文 |
| 跨子系统、有替代方案、未来可能被质疑的选择 | 新增 ADR 记录理由，同时把当前行为写进规范正文 |
| 尚无结论 | 在归属文档末尾新增 `Q-<领域>-<编号>` |
| 新主题/新子系统 | 按 `docs/templates/architecture.md` 新建文档，更新上面的地图，必要时补 ADR |
| 普通目录/crate 增删、重命名、文件移动或模块重组 | 只更新 `architecture/repository.md`，不新建 ADR |
| 改变 workspace 模型、依赖方向或公共/系统边界 | 新建或取代 ADR，并同步更新 `architecture/repository.md` |

变更流程：先判断归属并更新规范 → 确认设计 → 实现 → 测试引用 `INV` → 运行校验。

每次提交/PR 必须声明文档影响（提交信息正文或 PR 描述中的一行）：

- 有文档变更：`Docs-Impact: docs/architecture/xxx.md, docs/decisions/ADR-xxxx-xxx.md`
- 确实无需文档：`Docs-Impact: none - <具体理由>`

产品代码（未来 `crates/`、`src/` 下的 Rust 文件）发生变更却没有 `docs/` 变更时，必须显式写 `Docs-Impact: none - <理由>`，否则检查失败。该声明强制每次改动显式回答“文档是否变”，语义正确性仍由评审与测试保证。

## 模板与校验

- 架构文档统一使用 [`templates/architecture.md`](templates/architecture.md)：状态行、范围（负责/不负责）、模型与规则、约束 `INV-*`、待定问题 `Q-*`；有代码后补充实现入口。
- 本地/CI 校验命令：`python3 scripts/check_docs.py`（默认检查，始终运行）。检查相对链接、地图与文件对应、必填章节、ID 唯一性、ADR 索引一致性、文件长度；当仓库出现 Rust 文件后，引用未定义 `INV` 为 error，已定义但未被代码/测试引用的 `INV` 默认产生 warning。`python3 scripts/check_docs.py --strict` 将全部未引用 `INV` 提升为 error，仅当全部文档约束预期均已覆盖时运行，v0/完整发布验收必须运行（阶段完成要求见维护规则 6）。
- 文档影响检查：`python3 scripts/check_docs_impact.py --base <ref>`（CI/提交前使用；`<ref>` 为比较基线）。

## 推荐阅读顺序

- 第一次接触项目：`product.md` → `glossary.md` → `architecture/kernel.md` → `architecture/repository.md` → `roadmap.md`
- 改调度：`architecture/scheduler.md` + `architecture/persistence.md` + `architecture/threads.md`
- 改记忆：`architecture/memory-store.md` + `architecture/memory-retrieval.md` + `architecture/kernel.md` + `architecture/threads.md` + `architecture/scheduler.md`
- 接模型或工具：`architecture/models.md` + `architecture/tools.md` + `architecture/threads.md`
- 改对外接口：`architecture/protocol.md` + `architecture/kernel.md`；改持久化/恢复：`architecture/persistence.md` + `architecture/threads.md`
- 改仓库结构、crate 划分或新增 crate：`architecture/repository.md` + `AGENTS.md`
