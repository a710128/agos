# Agos 设计文档

本目录是 Agos 当前设计的唯一规范来源。代码、测试与提交说明必须与本目录一致。
本文件是维护者的操作手册：文档地图、维护规则与校验方式。

当前状态：**P0 文档与门禁完成；S1–S8 已合入 `main`（基线 `acd41e2`）；P1a（`agos-plugin` 最小框架/核心账本/核心状态/动态 generation/线程 lifecycle hooks/薄 tools+memory 适配器）、P1b（通用 `SpecialKind::Plugin` 块信封全链路，schema 5）与 P1c（清晰度/可重构清理：显式 PluginPhase/回滚、observation 同批与时序、storage 账本 helper、PluginRegistry 组合迁移）已落地**；P2–P4 按 [`roadmap.md`](roadmap.md) 推进，架构规范以 `plugins.md` 及各归属文档的 v4 目标为准。旧基线 `main` 的 `17b863b` 已打 tag `m2-final`。

## 文档模型与权威顺序

| 类型 | 位置 | 作用 | 是否规范 |
|---|---|---|---|
| 产品说明 | [`product.md`](product.md) | 产品假设、目标、非目标、设计原则 | 是 |
| 术语表 | [`glossary.md`](glossary.md) | 全项目统一术语 | 是 |
| 架构规范 | `architecture/*.md` | 当前系统行为、接口与边界 | 是 |
| 路线图 | [`roadmap.md`](roadmap.md) | v0 范围、P0–S8 切片与验收 | 计划 |
| 模板 | [`templates/architecture.md`](templates/architecture.md) | 新增架构文档模板 | 否 |
| 工程负责人指南 | [`ops/engineering-lead.md`](ops/engineering-lead.md) | 工程协作方式 | 否 |

- 规范正文只写当前设计事实；不写修订史，不设决策记录或任何变相决策日志。决策理由写在提交说明与 git 历史里。
- 关键词：**MUST / MUST NOT** 或 **必须 / 禁止** 是硬约束，**SHOULD** 是默认做法。
- 产品取舍看 [`product.md`](product.md)；实现与接口看归属架构文档；术语只看 [`glossary.md`](glossary.md)。

## 文档地图（每个主题只有一个家）

| 文档 | 唯一负责（canonical for） |
|---|---|
| [`architecture/kernel.md`](architecture/kernel.md) | L0/L1/L2 分层与最小内核、L1 薄 kernel/bot/plugin 职责边界、两阶段构造与组合根注入编译内置 `PluginFactory`、每 Bot 插件集/generation、端口与插件框架适配、hook 注册与组合根顺序、统一 idle 与停机顺序、Bot 聚合与 Thread 所有权树/级联/重启收敛、启动恢复顺序与失败策略 |
| [`architecture/plugins.md`](architecture/plugins.md) | L1 插件框架与契约（`PluginId`/`PluginManifest`/`PluginFactory`/`BotPlugin`/`PluginHost`）、Bot 插件注册记录与配置/管理入口、动态注册/注销与 Bot generation、Thread 生命周期事件与 `ThreadHookRegistrar`/hook 阶段、核心执行账本 `thread.hook_executed`/`thread_hook_ledger` 与核心状态边界、插件数据目录 vs 核心 DB、通用 `SpecialKind::Plugin` 块信封、恢复/fork/owned task/compact/安全/缓存/性能、`INV-PLG-*` |
| [`architecture/threads.md`](architecture/threads.md) | Thread 状态机与生命周期、串行 lane、inbox 与 delivery、turn/step、共享不可变历史段与逻辑视图、轻量 fork 与初始化、线程生命周期事件与 hook 注册重建、核心执行账本 once/继承在 fork/恢复中的体现、预响应 gate、富 `TurnSettled`、`ForkOptions`/`TaskSpec` 与内部任务/非 fork 形态表面、只读 hook 与 lane special block 追加边界与时序 |
| [`architecture/scheduler.md`](architecture/scheduler.md) | 纯策略调度核心、并发槽与模型池、优先级与有效优先级继承、等待边、队列与准入、重试等待、`DispatchSink`/`WakeSink`、runtime-host 驱动与全局定时线程、指标 |
| [`architecture/persistence.md`](architecture/persistence.md) | 领域事件模型（信封/批次/payload/durable 与 volatile，含核心账本/Bot 插件注册事件）、订阅契约、`event_log` 与共享段链存储 schema、核心账本投影与核心状态表、Bot 插件注册投影、同步入队与有界 FIFO writer、fail-stop degraded、投影重建、启动恢复、fork 存储、Plugin 块严格 codec |
| [`architecture/models.md`](architecture/models.md) | `ModelDriver` 边界、`agos-model`/`agos-model-rig` 划分、`ModelInput`/`ModelEvent`/`ModelError`/取消、Mock、canonical special block（核心 10 类 + `Plugin` 信封）表示/投影/净化/marker/未知容忍、静态 `SystemSection`、归一化与指纹、缓存前缀、真实驱动 |
| [`architecture/tools.md`](architecture/tools.md) | `ToolSpec`/`ToolPolicy`、工具注册与单一 owner、派发与幂等、Job/wait/subagent、waitability、工具权限/失效/后台快照/未完成调用核心 special block、通知、fake 边界、只读服务适配器、tools 插件化后的职责与只读 ledger 恢复 |
| [`architecture/memory-store.md`](architecture/memory-store.md) | memory 插件（`agos-plugin-memory`，P2 起）的存储面：`(Bot,memory)` 目录/保留文件布局与格式、journal/state、单写者与原子提交、保护/版本/evidence、degraded 页、Bot memory revision 与变更历史、同步位置由最新块/目录基线/共享前缀推导、插件生命周期/恢复/降级、`MemoryConfig`/`MemorySubsystem` |
| [`architecture/memory-retrieval.md`](architecture/memory-retrieval.md) | memory 插件启动对账与 owned tasks、recall、collector、tidy、memory 4 类 `PluginBlock` 契约（context/change/task_instruction/correction）、静态 usage/4 只读工具 Bot 级全局、仅 User 源线程 lifecycle 注册动态 hooks、special block 过滤、prompt 资产与版本、指标/bench 适配 |
| [`architecture/protocol.md`](architecture/protocol.md) | JSON-RPC 2.0 + NDJSON 线格式、v0 方法表与错误码、UDS 与 EventHub、volatile 订阅与快照对账、Internal 过滤、组合历史、client/CLI 表面 |
| [`architecture/repository.md`](architecture/repository.md) | workspace 与 16-crate 当前地图（含 `agos-plugin`）、planned `agos-plugin-memory` 与 `agos-bot`/`agos-tools` 归属、L0/L1/L2 依赖矩阵与禁止边、类型/trait 唯一定义点、`std::fs` 归属/禁词范围、工具链与 MSRV、门禁脚本/xtask/CI |
| [`architecture/testing.md`](architecture/testing.md) | 测试布局、确定性 Mock 与夹具、INV 引用规则、崩溃/恢复/性能/防作弊验证、S9/P0–P4 插件重构测试矩阵、检查命令与验收门槛 |
| [`roadmap.md`](roadmap.md) | v0 范围、非目标、P0–S8 切片内容与验收（S8 已合）、S9/P0–P4 插件重构范围/验收与旧概念清理清单 |

## 维护规则

1. **单一归属**：一个规则只在一份规范里定义。其他文档链接它或引用其 `INV-*`/`Q-*`，不得复述规则、数字、状态列表或流程。
2. **篇幅**：每份文档目标 ≤200 行，硬上限 240 行；超过按子问题拆分并更新地图。
3. **只写当前事实**：使用现在时描述当前设计；不写变更历史，不保留已废弃方案，不引用旧决策记录或临时报告。决策理由写提交说明与 git 历史。
4. **无决策记录**：本仓库没有决策记录目录或决策日志。需要改变设计时直接重写归属文档的当前事实，并在提交说明中说明理由与被删除的旧概念。
5. **待定问题就地维护**：未决问题写在其归属文档末尾，编号 `Q-<领域>-<序号>`。解决后把结论写进规范正文并删除该 `Q`；不要建集中列表。
6. **不变量带编号**：硬约束编号 `INV-<领域>-<序号>`，按领域归类（`DOM`/`HIST`/`THR`/`PERS`/`MOD`/`KER`/`BOT`/`MEM`/`PROTO`/`PLG`），每个编号只在一份文档定义。测试名称或注释必须引用对应 `INV`；引用未定义 `INV` 是 error。已实现行为的 `INV` 必须有测试引用；`check_docs.py --strict` 报告未引用 `INV`，v0 验收必须清零。
7. **文档与代码同一变更**：改变行为、接口、边界、状态机或配置语义时，必须在同一变更中更新归属文档。未实现的行为不得伪造 `INV` 测试引用。
8. **冲突时停止**：代码与规范矛盾，或两份规范矛盾时，不自行选择一边；先报告并等待确认。
9. **不清楚必须问**：开发中遇到设计歧义必须停下询问用户，不得自行假设默认值；未决前只能记录为归属文档的 `Q-*`。
10. **方案变更连带清理**：推翻旧方案时必须删除旧概念、旧字段、旧接口、旧测试与旧文档，不保留兼容层；提交/PR 附被推翻概念清单、全仓 grep 零命中证据、受影响 `INV`/测试清单。
11. **文档影响声明**：每次提交/PR 必须包含 `Docs-Impact:`：
    - 有文档变更：`Docs-Impact: docs/architecture/xxx.md, ...`
    - 确实无需文档：`Docs-Impact: none - <具体理由>`
12. **链接可用**：跨文档引用使用相对 Markdown 链接，尽量带小节名，不复制整段内容。

## 结论如何进入文档

| 情况 | 必须做什么 |
|---|---|
| 结论属于已有主题 | 修改归属 `architecture/*.md` 正文；同步更新/新增/删除 `INV` 与 `Q` |
| 跨子系统或改变边界的设计 | 修改所有受影响归属文档；把理由与旧概念删除清单写入提交说明 |
| 尚无结论 | 在归属文档末尾新增 `Q-<领域>-<序号>`，等待用户决定 |
| 新主题/新子系统 | 按 [`templates/architecture.md`](templates/architecture.md) 新建文档并更新本文件地图 |
| 普通目录/crate/模块重组 | 只更新 `architecture/repository.md` |
| 改变 workspace/依赖方向/公共边界 | 更新 `architecture/repository.md` 与 `scripts/check_deps.py` 矩阵并跑门禁 |

## 校验与模板

- 本地/CI 校验：
  - `python3 scripts/check_docs.py`：检查相对链接、地图与文件对应、状态行、必填章节、`INV`/`Q` 定义唯一与引用存在、行数上限；默认模式不要求未引用 `INV` 清零。
  - `python3 scripts/check_docs.py --strict`：额外报告未被任何 Rust 测试/代码引用的 `INV`（warning；v0 验收必须为零）。
  - `python3 scripts/check_deps.py` 与 `--self-test`：按 [`architecture/repository.md`](architecture/repository.md) 检查真实 manifest 依赖矩阵、分 crate 源码禁词、防作弊与常驻旧概念禁词，并运行负例自测。
  - `cargo xtask check`：串联 docs → deps（含 self-test）→ `cargo fmt --check` → clippy → test。
  - `python3 scripts/check_docs_impact.py --base <ref>`：检查产品代码变更是否声明了文档影响。
- 架构文档统一使用 [`templates/architecture.md`](templates/architecture.md)：状态行、负责/不负责、规则、`INV-*`、实现入口、待定问题。

## 推荐阅读顺序

- 第一次接触：`product.md` → `glossary.md` → `architecture/kernel.md` → `architecture/repository.md` → `roadmap.md`
- 改 Thread/fork：`architecture/threads.md` + `architecture/persistence.md` + `architecture/plugins.md`
- 改调度：`architecture/scheduler.md` + `architecture/threads.md`
- 改插件/生命周期/动态注册/核心执行账本：`architecture/plugins.md` + `architecture/kernel.md` + `architecture/persistence.md`
- 改记忆：`architecture/memory-store.md` + `architecture/memory-retrieval.md` + `architecture/plugins.md` + `architecture/threads.md`
- 接模型/工具：`architecture/models.md` + `architecture/tools.md` + `architecture/threads.md`
- 改协议/CLI：`architecture/protocol.md` + `architecture/kernel.md`
- 改持久化/恢复：`architecture/persistence.md` + `architecture/threads.md` + `architecture/models.md`
- 改仓库/门禁：`architecture/repository.md` + `architecture/testing.md` + `AGENTS.md`
