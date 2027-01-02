# 路线图

状态：draft（2027-01-01）

本文只负责 v0 范围、非目标与 P0–S8 切片的内容/验收；具体行为以各架构规范为准，crate 布局与依赖矩阵见 [`architecture/repository.md`](architecture/repository.md)。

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

- 三层 15 crate、纯策略调度、串行 lane 与轻量 fork，见 [`architecture/kernel.md`](architecture/kernel.md)、[`architecture/threads.md`](architecture/threads.md)、[`architecture/scheduler.md`](architecture/scheduler.md)、[`architecture/repository.md`](architecture/repository.md)。
- SQLite `event_log` 唯一真相、共享段存储、同步入队/有界 FIFO writer、fail-stop degraded、启动恢复与段图校验，见 [`architecture/persistence.md`](architecture/persistence.md)。
- 文件式 Bot 记忆（单写者、原子批、保护/版本、degraded 页、recall/collector/tidy、只读工具），见 [`architecture/memory-store.md`](architecture/memory-store.md)、[`architecture/memory-retrieval.md`](architecture/memory-retrieval.md)。
- 工具/Job/wait/subagent、真实 rig 驱动、JSON-RPC over UDS/NDJSON、v0 方法表与 CLI，见 [`architecture/tools.md`](architecture/tools.md)、[`architecture/models.md`](architecture/models.md)、[`architecture/protocol.md`](architecture/protocol.md)。

## 明确推迟

- UI 与图形界面。
- 物理隔离、沙箱、工具权限控制与加密记忆存储。
- 事后记忆校验/修正。
- embedding 向量检索。
- 多机分布式、多租户计费、Python 等语言绑定、对外稳定 API 版本化。
- 共享历史段与归档记忆的物理清理/GC（见 `Q-PERSIST-1`）。
- `--llm-judge` 可选能力可后置到 S7 之后。

## 迁移切片（P0–S8）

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
| **S8** | 移除全部请求级临时注入机制；所有信息注入统一为 canonical special block（14 类 kind、typed payload、稳定 marker、`ContentBlock::Special` 单变体、一消息一块、统一 user content 投影且 marker 恰一次；只保留静态 `SystemSection` 唯一前导 system）；恢复 Bot memory revision/变更历史与 `MemoryChangeBlock` + 统一 HookState（Thread/RootTurn/Message scope，事件/表/恢复/fork 继承）承载 per-thread `memory.last_memory_revision`（wake sync、三档降级、User-origin 主线程、fork/恢复/新线程状态）；`MemoryContext` 迁移为变化才追加且旧块保留；权限/工具失效及恢复过期/后台任务快照/未完成调用/fork hint/重启提示/错误上下文/纠错/任务指令/subagent prompt/Job/Subagent 通知 special block；抽取/证据/清单/`memory_read_history` 结构化过滤；storage/memory schema 显式 bump 并拒绝旧目录；协议拒绝伪造 special block；bench baseline/内部任务路由/非评分观测适配（`bench/memory/**` 80 例/README/SUMMARY/schema/coverage 冻结）；实现收尾把已删除旧机制加入 `check_deps.py` 禁词与 bench 扫描 | 全仓 grep 已删除旧机制（请求级临时注入/旧覆盖机制及相关 helper 词）零残留；`check_docs.py --strict` 未引用 INV 清零；docs/deps/self-test/fmt/clippy/test 全绿；真实 provider 抓包核对（system 恰一条且仅静态 usage；special block 作为 canonical 历史消息按位置投影 user content；每个 marker 恰一次；无请求级重算/无旧前缀改写；追加新块后旧请求前缀 LCP 完整命中；源/fork 共享前缀逐字节一致；无隐藏提示/资产/key 泄漏）；bench `--no-live` 结构与真实 live 重跑（按批准预算，不改评分/退出码）；旧 schema 数据目录显式拒绝并提示新建 |

## 编排方向

- S1 可拆三线并行：A domain+thread 核心；B scheduler+runtime-host；C protocol codec+tools 壳。
- S6 只依赖 S3 的 kernel facade，可与 S4/S5 后半并行；S7 分模式分批。
- 每片附 spec、M2 测试场景底稿清单、新增断言与检查输出；工程负责人核对证据后合入并清理 worktree。
- 收益与代价：fork 存储/恢复/内部任务 token 三处数量级改善（O(T²)→O(T)、恢复 O(唯一事件)、collector token 15–72×）；代价为 recall 前置延迟 0–10s 与每 root turn 额外 2–4 次内部模型调用，S7 报告量化。

## 待定问题

- **Q-ROADMAP-1**：S7 真实模型复测预算与时长（80 例 × 4 模式全量一轮约 11–27 小时，`--jobs 4`）需用户批准；建议先 no/real 定功能、再补 naive/oracle。
