# 路线图

状态：draft（2027-01-01）

本文只负责 v0 范围、非目标与 P0–S9 切片的内容/验收；具体行为以各架构规范为准（插件框架/核心账本见 [`architecture/plugins.md`](architecture/plugins.md)），crate 布局与依赖矩阵见 [`architecture/repository.md`](architecture/repository.md)。

## 基线与工作方式

- 旧 M2 基线为 `main` 的 `17b863b`，已打 tag **`m2-final`** 并推送；旧实现只作行为参考与测试场景底稿。
- v0 采用**全删重写（方案 A）**：不复制改造旧 crate 代码与测试；按新语义重写实现与断言。
- 不设长期集成分支或等 S7 才合入：每个切片使用独立 worktree/分支完成，经检查后合入 `main` 并推送；`main` 始终保持可查、可构建。
- v0 不做向前兼容：schema/接口/协议一步到位，不写兼容层；旧开发数据目录拒绝启动并提示新建。
- 无决策记录/决策日志；规范正文只写当前事实，决策理由与旧概念删除清单写提交说明。

## v0 目标

在单机上交付可运行的 Agos 内核 Server 与 CLI Client，完成闭环：

客户端给 Bot 的 Thread 发消息 → recall 事前检索与上下文注入 → 主 Thread 调用模型（真实 + Mock）→ 工具调用/Job/wait → 共享段链历史与轻量 fork → 持久化/重建/重启恢复 → turn-end collector 单写者提交文件记忆 → tidy 整理 → 其他 Thread/重启后通过 recall 读回记忆 → 并发槽调度 → 80 例评测验收。

v0 包含：

- 三层 crate（当前 15 crate；S9 新增 L1 `agos-plugin`/`agos-plugin-memory`）、纯策略调度、串行 lane 与轻量 fork，见 [`architecture/kernel.md`](architecture/kernel.md)、[`architecture/threads.md`](architecture/threads.md)、[`architecture/scheduler.md`](architecture/scheduler.md)、[`architecture/repository.md`](architecture/repository.md)。
- L1 插件框架与核心执行账本：编译内置插件工厂、Bot 级插件注册/动态 generation、Thread 生命周期 hook 注册、核心账本/核心状态、插件目录与通用 `PluginBlock` 信封，见 [`architecture/plugins.md`](architecture/plugins.md)。
- SQLite `event_log` 唯一真相、共享段存储、同步入队/有界 FIFO writer、fail-stop degraded、启动恢复与段图校验，见 [`architecture/persistence.md`](architecture/persistence.md)。
- 文件式 Bot 记忆作为普通插件（P2 起 `agos-plugin-memory`；单写者、原子批、保护/版本、degraded 页、recall/collector/tidy、只读工具），见 [`architecture/memory-store.md`](architecture/memory-store.md)、[`architecture/memory-retrieval.md`](architecture/memory-retrieval.md)。
- 工具/Job/wait/subagent、真实 rig 驱动、JSON-RPC over UDS/NDJSON、v0 方法表与 CLI，见 [`architecture/tools.md`](architecture/tools.md)、[`architecture/models.md`](architecture/models.md)、[`architecture/protocol.md`](architecture/protocol.md)。

## 明确推迟

- UI 与图形界面。
- 物理隔离、沙箱、工具权限控制与加密记忆存储。
- 事后记忆校验/修正。
- embedding 向量检索。
- 多机分布式、多租户计费、Python 等语言绑定、对外稳定 API 版本化。
- 共享历史段与归档记忆的物理清理/GC（见 `Q-PERSIST-1`）。
- `--llm-judge` 可选能力可后置到 S7 之后。

## 迁移切片（P0–S9）

| 片 | 内容 | 验收 |
|---|---|---|
| **P0** | tag `m2-final`；删决策记录（26 个）与旧 crates/旧实现/旧测试、旧 xtask/Cargo.lock 并重建新 lock；按定稿重写全套 docs；15 crate 骨架 + xtask + `check_deps.py` v2 / `check_docs.py` / `check_docs_impact.py` + CI | `cargo xtask check` 全绿；门禁负例自测过；docs 地图/INV 唯一性过；协议面/依赖矩阵/段链 fork 语义在 docs 冻结；`bench/memory` 逐字节未改 |
| **S1** | domain（含 history 模块：段链/事件/ID）+ model（Mock）+ scheduler + thread（状态机/lane/inbox/subscribe/hooks/HistoryChain/ForkPoint/init/gate/settled）+ runtime-host + protocol wire 冻结与 codec 单测 + tools 壳与最小 fake | **先普通线程（无 fork）mock 一轮对话全回归，再做 fork 垂直切片**：零复制断言（Arc 共享/零克隆计数）、前缀 fingerprint 逐字节一致、源追加隔离、fork-of-fork、O(active) 收尾；lane 串行/Thread 并行/step 工具并行；调度纯策略注入时钟单测；锁外 hook 回归 |
| **S2** | storage schema/投影/rebuild/恢复快照/同步 publish 入队/parent 校验/图校验 fail-closed/有界 writer | **14 场景崩溃矩阵**（源前缀未落盘/fork init 先入队/存储故障/乱序落库/段损坏/fork-of-fork 依赖/tombstone 前后/ephemeral 崩溃等）；error-context 不依赖全局 seq 专项（构造反序库断言链序）；**运行中写失败 → degraded 后续批次全拒 + 重启丢未落盘批次** 用例；T=100/500/1000 行数成本；fork-of-fork 段链查询基准；旧目录拒绝 |
| **S3** | kernel facade/注册表/两阶段构造/恢复装配/hook 注册序；bot 所有权/级联/无错终止/收敛（memory 占位） | 构造顺序回归；M2 生命周期场景底稿（tombstone 收敛/级联序/wait 拒绝跨线程/Job 通知矩阵）按新语义重写全过 |
| **S4** | `ForkOptions` 全量语义/retire/gate/fence/`on_turn_settled`/多 `ExtensionRuntime`/`wait_idle`/background driver 默认 | ephemeral 0 持久行；retire 幂等/无第二 tracking；死锁回归（max_concurrent=1+池=1：gate pending 断言槽=0/队列空；lane 内经 ForkPoint 不自锁；迟到 gate 完成被 fence 丢弃）；idle 无 lost-wake；默认关闭时 S3 全绿 |
| **S5** | memory 全量 + prompt 资产 + model-rig 离线 + bench real 接线 | **先 store 崩溃注入（tx 前后/逐 rename 间/journal 半行/state 损坏/外部修改哈希冲突）+ `--no-live` 结构干跑，live 后置**；365 天合成累积（open 不读 journal/memory_context 完整正文注入无截断/大量条目全展开/大小作为观测指标且统计准确/内存峰值不随天数线性）；tidy 水位幂等；journal 启动对账；防作弊 grep 零命中 |
| **S6** | tools jobs/wait/subagent 完整 + server/CLI 全 v0 RPC（含 `thread.fork` 参数映射/组合视图/对账规则/Internal 过滤） | e2e CLI：发送/订阅/快照对账（含前缀消息不参与对账）/中断/后台/inbox/fork/生命周期/重启恢复；慢订阅断开隔离；Internal `not_found`；`<agos_tool_unavailable>` 注记；错误码全表 |
| **S7** | 80 例真实模型 `--jobs 4`（no/naive/oracle/real） | 分模式分批（先 no/real 定功能，再补 naive/oracle）；`manual_rubric` 人工抽检（金标准）；`--llm-judge` 可后置；独立 reviewer 防作弊清单；`check_docs.py --strict` 未引用 INV 清零；性能报告（fork O(1)/恢复线性/memory_context 完整正文注入与大小观测指标 lines/chars/tokens_est/后台 driver 每例调用与费用增量/collector 积压深度/`load_history_graph` 启动税）；验收后 `main` 保持可发布 |
| **S8**（已合 main，`acd41e2`，2027-01-02） | 移除全部请求级临时注入机制；所有信息注入统一为 canonical special block（14 类 kind、typed payload、稳定 marker、`ContentBlock::Special` 单变体、一消息一块、统一 user content 投影且 marker 恰一次；只保留静态 `SystemSection` 唯一前导 system）；恢复 Bot memory revision/变更历史与 `MemoryChangeBlock` + 统一 HookState（Thread/RootTurn/Message scope，事件/表/恢复/fork 继承）承载 per-thread `memory.last_memory_revision`（wake sync、三档降级、User-origin 主线程、fork/恢复/新线程状态）；`MemoryContext` 迁移为变化才追加且旧块保留；权限/工具失效及恢复过期/后台任务快照/未完成调用/fork hint/重启提示/错误上下文/纠错/任务指令/subagent prompt/Job/Subagent 通知 special block；抽取/证据/清单/`memory_read_history` 结构化过滤；storage/memory schema 显式 bump 并拒绝旧目录；协议拒绝伪造 special block；bench baseline/内部任务路由/非评分观测适配（`bench/memory/**` 80 例/README/SUMMARY/schema/coverage 冻结）；实现收尾把已删除旧机制加入 `check_deps.py` 禁词与 bench 扫描 | 全仓 grep 已删除旧机制（请求级临时注入/旧覆盖机制及相关 helper 词）零残留；`check_docs.py --strict` 未引用 INV 清零；docs/deps/self-test/fmt/clippy/test 全绿；真实 provider 抓包核对（system 恰一条且仅静态 usage；special block 作为 canonical 历史消息按位置投影 user content；每个 marker 恰一次；无请求级重算/无旧前缀改写；追加新块后旧请求前缀 LCP 完整命中；源/fork 共享前缀逐字节一致；无隐藏提示/资产/key 泄漏）；bench `--no-live` 结构与真实 live 重跑（按批准预算，不改评分/退出码）；旧 schema 数据目录显式拒绝并提示新建 |
| **S9** | 插件重构（P0–P4，见下节）：L1 `agos-plugin` 框架与动态注册/generation/线程 lifecycle hook 注册/核心执行账本（替代 S8 通用 HookState，核心状态核心自有）、通用 `SpecialKind::Plugin` 块信封、`agos-plugin-memory`（P2）、`agos-tools` 插件（P3）、恢复/fork/动态/抓包/live 验收（P4）；`agos-bot` 收缩为 Bot 聚合/所有权/插件注册记录与实例管理；不保留双轨 | P0：docs strict（除新 INV-PLG-* 外 0 warning）、无 ADR、单文件 ≤2000/优先 ≤200、`check_deps.py` 与 self-test 通过、docs-only 影响声明；P1a/P1b/P2/P3：`cargo xtask check`、分阶段全量测试迁移、旧概念 grep 零残留、无插件写核心 DB API、无 memory/tools 术语越界；P4：崩溃矩阵/恢复/fork/动态/性能/真实 provider 抓包/live（预算见 `Q-ROADMAP-1`）/独立复核/`check_docs.py --strict` 清零 |

## S9 插件重构（P0–P4）

目标架构与规则以 [`architecture/plugins.md`](architecture/plugins.md) 为唯一归属；S8 已合 main（`acd41e2`）作为核心内部状态/账本基线，P1/P2/P3 必须完成旧概念转换删除，不保留双机制/插件写核心 DB 能力。

| 阶段 | 内容 | 验收/测试 |
|---|---|---|
| **P0（本次）** | 文档/INV：新增 `plugins.md`，更新 README/glossary/roadmap/models/threads/kernel/persistence/protocol/repository/tools/memory-store/memory-retrieval/testing；仅 docs 与必要门禁 allowlist/planned 配置，不改 crates/bench | `check_docs.py --strict`（除未实现 `INV-PLG-*` 外 0 warning）、`check_deps.py` 与 `--self-test`、`check_docs_impact.py --base acd41e2`、无 ADR、单文件 ≤2000、`git diff -- bench` 空 |
| **P1a 最小 L1 框架 + 核心账本** | `agos-plugin` 最小契约（无 state API）；Bot 插件注册配置/事件/投影/schema；配置模板/CLI/kernel 管理 API + 动态 register/unregister/generation；Thread 生命周期事件 + `ThreadHookRegistrar` + hook 绑定不持久化重建；核心 `thread.hook_executed`/`thread_hook_ledger` schema/事件/投影/rebuild/graph/restore/fork（once/inherit、同批原子）；核心自有结构化状态替代 S8 通用 HookState；插件数据目录 + 可选 `atomic_write_file`；`PluginOpenError::Degraded`；薄适配器包装现有 memory/tools 保持回归 | 通用测试插件（无 state API）：账本同批原子/回滚/尾丢失/once 自动跳过/继承规则/WakeSync 可多次/gate 后重激活/动态注册注销/已有线程 Attached/注册失败回滚/目录崩溃对账/Degraded 仅插件受影响/静态同 generation 同字节/未知旧块/客户端伪造拒绝/旧 schema 拒绝；server/bench 不回归；`cargo xtask check` |
| **P1b 通用 Plugin 块信封（已完成，2027-01-02）** | 域/模型/存储/协议 `SpecialKind::Plugin` + `PluginBlockPayload`、确定性 marker、通用净化/严格校验/统一 user content 投影/未知容忍；核心 10 类（含 memory 4 类到 P2）保留；L0/model/storage/protocol 不依赖插件注册表；schema 5、thread/kernel/plugin enqueue/own_blocks、fork/restore 前缀与未知旧块通用读取；测试矩阵见 [`architecture/testing.md`](architecture/testing.md) | codec/投影/净化/未知 plugin_id/kind 旧块可读/缓存 LCP/协议透传/客户端伪造拒绝/未知历史恢复/同批原子与 ledger block_ids；`cargo xtask check`、docs strict 0 warning |
| **P2 memory 插件化** | 新建 L1 `agos-plugin-memory` 迁出 memory 代码/文件 store/布局/redo-tx/pending/prompts；4 类块迁 Plugin 信封（`plugin_id=memory`：`memory.context`/`memory.change`/`memory.task_instruction`/`memory.correction`），删除核心 memory 4 kind/类型/常量/渲染/工具/指标/核心状态键；同步位置由最新 `memory.change` 块/目录创建基线/共享前缀推导；`MemoryContext` 由核心 `FirstModelRequest` 账本 once + 最近块比较复用；静态 usage/4 工具 Bot 级全线程一致；动态 hooks 仅 User 源线程 lifecycle 注册；owned recall/collector/tidy 由插件创建并经 lifecycle 注册/`enqueue_plugin_block`；过滤/证据/manifest/read_history/工具/指标/bench 适配；`agos-bot` 无 memory/`std::fs` | memory 全量测试迁移（新线程基线/fork/gate declined 再激活/崩溃窗口/目录损坏 Degraded/同 root 重启不重注/内容未变复用/核心账本无 memory 键）；动态注册注销/多 Bot 隔离；kernel/thread/plugin/domain/model 核心无 memory 术语 grep；`agos-bot` 无 memory/`std::fs`；`cargo xtask check` |
| **P3 tools 插件 + 清理** | `agos-tools` 实现 `PluginFactory` id=`tools`/Bot 生命周期/自注册 hooks/owned subagent tasks/通知/只读 `ledger_rows` 恢复；权限/后台快照/未完成调用/ToolUnavailable/ErrorContext 核心块由核心线程构造，tools 仅提交 `allowed_core_blocks`/Plugin 块提案不写核心 state；删除 `KernelHooks` 散装外部接口/旧 `ExtensionRuntime` 多入口为插件框架适配；旧词/禁词/allowlist/check_deps 清理；docs 更新 | tools 全量测试（jobs/wait/subagent/unavailable/permissions/fork snapshot/recovery）；动态注册注销重注册/Bot 删除/隔离；核心 state/ledger 无插件任意 JSON；server e2e/bench no-live；旧概念 grep 零残留；单文件 ≤2000；docs strict；独立 review |
| **P4 恢复/fork/动态/抓包/live 验收** | 全崩溃矩阵（块+核心账本+核心状态同批/半批/尾丢失/degraded/插件目录与核心不同步/自有 tx/fork init 继承/删除/缺失/版本/旧 schema/动态注册注销/swap 崩溃）；restart recovery occurrence/once skip/插件目录对账；fork 默认核心账本继承/ForkInit blocks/fork-of-fork/共享前缀 LCP/静态 generation；memory/tools/未来插件示例；compact capability 拒绝；真实 provider 抓包（system 恰一条静态、Plugin block 投影、marker 恰一次、无隐藏提示/key/路径）；bench no-live+批准 live；性能（hook 注册/调用/核心账本查询/fork O(1)+O(active)+bounded 核心账本/恢复）；独立复核；docs/INV strict 清零 | 全部门禁（fmt/clippy/test/docs strict/check_deps self-test+check_deps/check_docs_impact/validate_cases --strict/bench 冻结资产 diff 空）；抓包/live/性能/验收报告；最终提交/合并 main |

**S9 旧机制/旧概念清理清单（P1–P3 完成时删除；不保留双轨/兼容层；P0 仅在文档登记，当前 S8 代码基线尚未删除）**：

- P1a 删除 plugin-facing `HookState` API/类型与提案字段：`HookStateEntry`/`HookStateScope`/`HookStateSnapshot` 插件契约、`ProposalSet.state_updates`、`SpecialBlockProposal.state_updates`/state-only proposal、`ThreadHookCtx.hook_state`/`PluginHookStateView`、`PluginHost::hook_state`、`ForkInitResult.drop_keys`/`state_updates`、`ForkStateMode`、`ContextHook::initial_hook_state`/`initial_cursors`、`metadata` 幂等键/`metadata.idempotency_key`、`context_root`/`context_bound_to_root`、`thread.cursor_updated`/`thread_cursors`、旧 `turn_snapshots` 持久状态语义、旧 `KernelHooks` 散装外部接口/旧 `ExtensionRuntime` 多入口/`publish_extension_event`；S8 基线的 `thread.hook_state_updated`/`thread_hook_state` 通用表/事件由核心 `thread.hook_executed`/`thread_hook_ledger` 与核心自有状态替代并删除（schema bump、旧目录拒绝）。
- P2 删除核心 memory 状态/类型/入口：核心 DB/事件/接口中的 `memory.last_memory_revision`/`memory.context_state`/`memory.last_context` 与 context 绑定 metadata、核心 4 kind（`MemoryContext`/`MemoryChange`/`TaskInstruction`/`Correction`）类型/常量/render helper/工具/指标、`agos-bot` memory 模块/prompts/`std::fs`；不保留旧 HookState memory 键与新插件目录/历史推导双轨。
- P3 删除 tools 旧多入口适配（`ContextHook`/`LifecycleObserver`/`ExtensionRuntime` 作为外部扩展 API、`KernelHooks` 散装装配）与旧词；既有 S8 禁词（如 `TailBlock`/`TailBlockKind`/`tail_blocks`、`ContextBlock`/尾部 overlay、旧游标/重放机制）保持全仓零残留；允许清单只保留 checker 自身、冻结 bench 合法词与当前 tidy 游标。
- grep 验收（P1/P2/P3 每阶段完成时在仓库根执行，排除 `target/`，`scripts/check_deps.py` 允许清单外零命中；报告附原始输出）：`grep -RInE 'thread_hook_state|thread\.hook_state_updated|HookStateEntry|HookStateSnapshot|state_updates|hook_state|drop_keys|ForkStateMode|initial_hook_state|initial_cursors|context_root|thread_cursors|thread\.cursor_updated|publish_extension_event|KernelHooks|TailBlock|ContextBlock|memory\.context_state|memory\.last_context' crates xtask scripts docs examples .github bench README.md AGENTS.md`（另按文件类型分别核对 `memory\.last_memory_revision` 仅作为 memory 插件推导术语存在、核心 DB/事件/域类型零命中；`agos-bot`/`agos-plugin`/`agos-thread`/`agos-kernel`/核心 domain/model 无 memory 术语与 `std::fs`）。

## 编排方向

- S1 可拆三线并行：A domain+thread 核心；B scheduler+runtime-host；C protocol codec+tools 壳。
- S6 只依赖 S3 的 kernel facade，可与 S4/S5 后半并行；S7 分模式分批。
- 每片附 spec、M2 测试场景底稿清单、新增断言与检查输出；工程负责人核对证据后合入并清理 worktree。
- 收益与代价：fork 存储/恢复/内部任务 token 三处数量级改善（O(T²)→O(T)、恢复 O(唯一事件)、collector token 15–72×）；代价为 recall 前置延迟 0–10s 与每 root turn 额外 2–4 次内部模型调用，S7 报告量化。

## 待定问题

- **Q-ROADMAP-1**：S7 真实模型复测预算与时长（80 例 × 4 模式全量一轮约 11–27 小时，`--jobs 4`）需用户批准；建议先 no/real 定功能、再补 naive/oracle。
