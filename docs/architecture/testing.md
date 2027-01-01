# 测试、验证与门禁运行

状态：accepted（2027-01-01）

## 范围

负责：

- 测试布局与夹具、确定性 Mock/注入时钟/注入 ID、`agos-testkit` 使用边界。
- `INV-*` 与测试引用规则、测试不得弱化、阶段性验收与 `--strict` 清零。
- 崩溃/恢复、fork 零复制、性能、真实模型评测（`bench/memory`）、防作弊检查的验证方式。
- 检查/CI 命令清单与提交前清理清单。

不负责：

- 各子系统行为规则（见各归属架构文档）；切片范围与验收表见 [`roadmap.md`](../roadmap.md)；依赖矩阵与门禁脚本实现见 [`repository.md`](repository.md)。

## 测试布局与夹具

- 单元测试内联在源文件 `#[cfg(test)]` 模块；crate 级集成测试在各 crate `tests/`；端到端测试在 server/cli 测试中。
- `agos-testkit` 是 dev-only 夹具 crate（临时 home/config/socket 路径、mock 脚本 JSON、raw NDJSON client、`ChildServer` 子进程夹具、有限轮询 wait helper），只可出现在 `[dev-dependencies]`；测试不依赖仓库外或本机可变文件。`agos-kernel` 集成测试可在 `[dev-dependencies]` 使用 `agos-tools` 的 `test-support` fake（经 `KernelHooks` ports 注入，不进入 normal 依赖）。
- 默认测试必须确定性运行并用 `agos-model` Mock 驱动；真实模型/真实网络测试必须显式门控，默认不执行。`agos-model-rig` 默认测试全部离线（纯请求转换、错误分类、流归一化、取消/drop、共享 runtime 与 key 脱敏，无网络无 key）；真实调用 smoke 仅 `AGOS_RIG_LIVE_TEST=1` 且提供对应 live 环境变量时运行，默认跳过。调度测试用可控时钟/手动 tick，不真实 sleep；memory 测试使用临时 home，不读写用户真实 profile。
- 数据库迁移文件只放 `agos-storage/migrations/`；记忆文件只由 `agos-bot::memory` 管理；prompt 资产只放 `crates/agos-bot/src/memory/prompts/` 并经 `include_str!` 内置。
- `bench/memory/**` 是冻结用户资产：80 例 JSON、schema、coverage、`validate_cases.py`、README 不随产品实现改动；仅当测例或 runner 输出字段变化时同步更新 `SUMMARY.md`，保持摘要/quadrant/trace_profile 等列与 JSON 一致。`--memory real` 经组合根构造真实 memory（server 同一 `MemorySubsystem::new` 构造面）；主 scripted driver 不看输入；recall/collector/tidy 用独立后台 driver（live=独立 rig 实例；`--no-live`=确定性合法 JSON stub 并在报告标注）；内部任务工具策略隔离 world/fake 工具；bench 主/评测 Thread 仅暴露 `case.tools` 声明的 world 工具（real memory 的 5 个只读 memory 工具只对内部 recall/collector/tidy 任务可见，主 Thread 不暴露额外工具，不占用 eval `max_tool_steps`）；内部调用/工具/步数独立统计；runner 每 trace 步/写段结束/restart 前/eval 前/cleanup 前调用 `wait_for_extension_idle`；`restart` 走真实恢复装配 + memory pending 恢复；`compact` 保持 UNSUPPORTED。
- `crates/agos-memory-bench` 仅测试用（`publish = false`，产品 crate 禁止依赖它），模块为 `case`（加载/校验/按输入顺序选择）、`world`/`tools`（确定性 world 工具、录制结果优先、eval 工具上限与 `ToolPolicy` 隔离）、`driver`（scripted/live 切换、流缓冲、取消令牌+硬 worker 超时、runner 侧重试与工具名别名映射）、`memory`（no/naive/oracle 基线与 real 后台 driver）、`retry`、`grade`、`judge`、`report`、`runner`/CLI。默认 `cargo test -p agos-memory-bench` 全离线（注入 driver/stub，无网络无 key、无长 sleep）：覆盖 80 例加载与选择、world 工具语义与空结果、判分归一化矩阵、脚本/超时/重试状态机、`max_tool_steps`/`max_tool_calls` 边界与副作用阻断、并发隔离/顺序/报告字段、key 脱敏、no/naive/oracle/real 基线、real `--no-live` 结构干跑（真实文件/storage/kernel + stub 后台 driver + restart 恢复）、LLM judge 注入客户端与防作弊断言。报告写 `--out` 的 `report.json`/`report.md`（默认 `crates/agos-memory-bench/runs/` 已 gitignore），real 模式（live 与 `--no-live` 均）在每 case 与 summary 增加非评分观测字段：`memory_context`（旧语义保留=每请求实际携带动态 `<agos_memory_context>` 块的 `calls`/`avg_*`/`max_*`/`total_*` lines/chars/tokens_est）、`memory_context_turns`（每 root turn 物化：`turns`/`renders`/`sent_calls` 与按 renders 的尺寸统计）、`system_prompt`（每请求发送的静态 `<agos_memory_usage>` system section 尺寸）；口径见 [`memory-retrieval.md`](memory-retrieval.md)，取自 `MemorySubsystem::context_metrics()` 公开快照并跨 restart 合并；Markdown 增加对应非评分节与 case 详情，不改变 grading/status/既有 summary 字段/退出码，也不作为当前判定阈值；不记录 key/Authorization；`--no-live` 不要求 key，live 缺 key/URL 错显式失败。真实模型 live 全量 80 例、`manual_rubric` 人工抽检与防作弊 reviewer 留 S7；`--llm-judge` 只喂 rubric + 最终输出且不改变自动 status。
- 评测判定：`manual_rubric` 是金标准，机器判分（`must_include` 等）仅初筛；真实模型复测只跑 `--jobs 4`；`--llm-judge` 黑盒（只喂 rubric + 最终输出）可选、可后置 S7 之后；prompt 迭代流程：升版本 → no/naive/oracle/real 基线 → `--no-live` 结构干跑 → live 小批量分层 → 全量复测；独立 reviewer 按防作弊清单核对（无 bench 旁路/内存替身、统计不污染、80 例未改、prompt 版本可追溯）。

## INV 引用与测试门禁

- 每个硬约束的 `INV-<领域>-<序号>` 只在其归属文档定义；测试名称或注释必须引用对应 `INV`。
- 引用未定义 `INV` 是 error；已实现行为的 `INV` 必须有测试引用；未实现行为不得伪造测试引用。阶段完成时报告本阶段已实现 `INV` 及对应测试；未实现 `INV` 在 `--strict` 中列为 warning，v0/S7 验收必须清零。
- 不得削弱或删除已有不变量测试来让检查通过；设计变更时同步修改规范、测试与编号。
- 测试必须覆盖崩溃/恢复、隔离与并发不变量：storage 段链/投影重建、内存 fail-stop degraded、memory 原子批/redo/撕裂行/外部修改哈希冲突、scheduler 纯策略与等待边、Thread lane 串行/跨 Thread 并行/Step 工具并行、fork 零复制/前缀 fingerprint/源追加隔离/fork-of-fork/O(active) 收尾。
- 骨架阶段（P0）无行为实现，测试不伪造 `INV` 引用。

## 关键验证矩阵

- **S1**：普通线程（无 fork）mock 一轮对话全回归；fork 垂直切片零复制（Arc 共享/零克隆计数）、前缀 fingerprint 逐字节一致、源追加隔离、fork-of-fork、O(active) 收尾；lane 串行/Thread 并行/Step 工具并行；调度纯策略注入时钟单测；锁外 hook 回归。
- **S2**：14 场景崩溃矩阵（源前缀未落盘/fork init 先入队/存储故障/乱序落库/段损坏/fork-of-fork 依赖/tombstone 前后/ephemeral 崩溃等）；error-context 不依赖全局 seq 专项（构造反序库断言链序）；运行中写失败 → degraded 后续批次全拒 + 重启丢 tail；T=100/500/1000 行数成本；fork-of-fork 段链查询基准；旧目录拒绝。
- **S3**：构造顺序回归；M2 生命周期场景底稿（tombstone 收敛/级联序/wait 拒绝跨线程/Job 通知矩阵）按新语义重写全过；ephemeral 0 持久行；retire 幂等/无第二 tracking。
- **S4**：槽位门禁确定性并发（`max_concurrent=1` 与模型池上限下仅 1 个驱动调用并发、等待方释放后唤醒、取消等待不泄漏槽、驱动 panic 幂等释放、指标不超卖）；gate full fence（迟到/重复/批次变化/interrupt/terminate 丢弃，gate pending 槽=0/队列空/lane 空闲且内部 ForkFrom 可先取槽，interrupt 级联 SourceSubthread 且 detached 存活）；ForkOptions 全量（ephemeral/detached/durable detached 拒绝、优先级 clamp、TaskScoped 长链有界、driver override/background、ToolPolicy Allow/None、task_tag/Internal、hint、步数/调用/ManualClock deadline 预算与迟到结果丢弃）；多 ExtensionRuntime 注册序/错误回滚/shutdown 序；honest busy 单锁+条件变量 idle 无 lost-wake、Timeout/ParkedRemain/ShuttingDown；recovery/续接/重试/预算各路径 `on_turn_settled` 恰一次；默认关闭时 S3 全绿。测试确定性用 `ManualClock`、通道/Barrier、条件变量，无长 sleep、无真实网络/模型。
- **S5**：store 崩溃注入（tx 前后/逐 rename 间/journal 半行/state 损坏/外部修改哈希冲突）；`--no-live` 结构干跑；365 天合成累积（open 不读 journal/完整正文注入无截断/大量条目全展开/尺寸观测准确/内存峰值不随天数线性）；tidy 水位幂等；journal 启动对账；防作弊 grep 零命中；live 模型后置。S5b1（memory 编排）测试位于 `agos-kernel/tests/s5b1_*.rs`：真实 kernel + 真实 `MemorySubsystem` + 脚本 driver + `ManualClock`，覆盖 recall gate/超时/降级/steer/interrupt/恢复、collector pending 先落盘/纠错/park/历史不可读/源删除/多步只读工具循环/并发顺序/原子提交、启动 pending 与 journal 对账、TaskScoped own tail 防泄漏与有界回归、工具 specs/dispatch 同源过滤、证据索引缓存、bot 级纠错清理、busy/idle/bot_deleted/shutdown 与 prompt 版本；S5b2a tidy 测试位于 `agos-kernel/tests/s5b2a_tidy.rs`（窗口内外/空闲追赶/多 Bot 独立、真实 ephemeral 只读 unit 任务与增量提交、保护/evidence/journal 拒绝与同线程纠错/park、新 pending 取消不推进游标并空闲重启、崩溃恢复从持久游标续跑、机械分片在模型无效时仍有界且不丢条目、水位只推进一次）；S5b2b（`agos-model-rig` 离线适配）测试位于该 crate 单元测试与 `tests/adapter.rs`，覆盖转换/错误表/流归一化/取消/共享 runtime/配置脱敏并引用 `INV-MOD-1/3/4`；live smoke 仅 env 门控；S5b2c bench runner 测试位于 `crates/agos-memory-bench` 单元/集成测试（离线注入 driver，覆盖 no/naive/oracle/real 干跑、fake world、重试/超时/上限、并发/报告与防作弊）。
- **S6**：e2e CLI 发送/订阅/快照对账（含前缀消息不参与对账）/中断/后台/inbox/fork/生命周期/重启恢复；慢订阅断开隔离；Internal `not_found`；`<agos_tool_unavailable>` 注记；错误码全表；`thread.fork` 参数映射与组合视图。S6a tools 库单测用 `cargo test -p agos-tools --features test-support` 覆盖注册/策略/校验/panic、幂等同键/冲突/ledger、Job 后台/转后台/通知归属/wait 消费/并发等待/超时与终态同刻/跨线程拒绝、fake_subagent 完成/失败/取消/等待/级联、恢复 at-most-once、waitability 动态分类与失效注记排序/去重/无缺失/不写历史；默认构建只运行生产面测试，fake 仅在 `test-support` 编译；测试使用可控 fake/条件变量/通道，无真实 shell/网络/sleep 长等待；并覆盖有界 retention（长期大量 Job/通知/subagent 计数有界且 wait/通知语义保持）与恢复通知的准入/投递/清理路径（INV-PERS-8）。
- **S6b**：`agos-server/tests/` 真实 UDS server + `agos-cli` client 的 e2e 覆盖配置严格校验/rig key 脱敏、生命周期/send/订阅事件/快照对账与跨前缀分页/fork 映射与零前缀行/fork-of-fork/inbox 控制/错误码与超 1MiB 行/Internal `not_found` 与 metrics/slow subscriber 断开隔离/多连接多 Bot 隔离/重启恢复/socket 权限与 lock/shutdown 幂等；`e2e_tools.rs`/`e2e_subagent.rs` 覆盖真实 tool schema、fake_echo/gate/shell/subagent 工具循环与并行/失败、background 通知与 wait 消费、interrupt 协作取消、真实 subagent 完成/失败/后台通知与 child 工具策略、`<agos_tool_unavailable>` 重启/fork 注记不改历史；`e2e_memory.rs` 覆盖真实 memory recall gate→context 注入→collector journal/条目→重启 recall 闭环、内部任务仅见只读 memory 工具、主线程工具与 memory 工具共存；`e2e_recovery.rs` 用真实 storage 行恢复 pending notification（apply_recovery_with_notification_states/入队确认/投递 delivered）；`e2e_cli.rs` 与 `agos-cli` binary 测试覆盖全 CLI 子命令、JSON 输出、subscribe NDJSON 与退出码；`e2e_quota.rs`/`agos-kernel/tests/quota.rs` 覆盖 `max_queued_turns` 超限拒绝（错误码/不写消息事件）、释放后可接收、`wake=false` 与追加已有 turn 不拒；`retry_config.rs` 覆盖 root/restored/fork 重试上限一致。全部测试用 Mock/脚本 driver、临时 home 与受控通道，无真实网络/真实模型；live rig 仍仅 env 门控跳过。
- **S7**：80 例真实模型 `--jobs 4` 分模式分批（先 no/real 定功能，再补 naive/oracle）；`manual_rubric` 人工抽检；`--llm-judge` 可后置；独立 reviewer 防作弊清单；`check_docs.py --strict` 未引用 INV 清零；性能报告（fork O(1)/恢复线性/注入尺寸观测 lines/chars/tokens_est/后台 driver 每例调用与费用增量/collector 积压深度/`load_history_graph` 启动税）。S7d 覆盖：`SystemSection`/归一化与指纹确定性、驱动 system 前缀合并与缓存标记、thread/kernel hook 注册序静态段、memory 静态 usage 仅 User 线程且空/禁用不贡献、动态快照每 root turn 渲染一次且同 root 工具续接/重试字节一致（中途写入不重读、下轮刷新）、gate/interrupt/关闭/删除缓存清理、Automated/内部 fork 与 subagent 不触发任何主记忆机制且用户 fork/fork-of-fork 正常、Automated 持久化/恢复保持、内部 memory 任务仍可用只读工具、指标 split/计数与 bench 报告字段不影响评分/退出码、usage 长度 1000–1300 与紧凑条目头保留全字段/正文/围栏/稳定标记；内部任务指令单通道唯一性（首次/工具续接/纠错/重试/重派后 `<agos_memory_collect>`/`<agos_memory_recall>`/`<agos_memory_tidy>` marker 计数恰 1、subagent prompt 恰 1、主 Thread/用户 fork 0 次、纠错短增量不重复 prompt/manifest/contract、同 root 重复 settled 不重复 spawn collector）。

## 检查命令与提交清单

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
python3 scripts/check_docs.py
python3 scripts/check_docs.py --strict
python3 scripts/check_deps.py
python3 scripts/check_deps.py --self-test
python3 scripts/check_docs_impact.py --base 175f14f
cargo xtask check
```

- CI：主 job 跑 docs/deps（含 self-test）/fmt/clippy/test 并检查每个 crate 保留 `#![forbid(unsafe_code)]`；MSRV job 跑 `cargo +1.97.1 check --workspace --locked`；`cargo-deny` 非阻塞。
- 提交/PR 清理清单：方案变更必须附 (a) 被推翻旧概念清单、(b) 全仓 grep 输出（工作树 0 命中）、(c) 受影响 `INV`/测试清单、(d) `Docs-Impact:`。
- 工作树保持干净，不提交生成物/临时文件；测试不得写入仓库目录或真实用户目录；`bench/**` 改动必须逐字节可解释（P0 禁止改动）。

## 约束

本文件不定义新的 `INV-*` 前缀；测试规则由上述门禁与以下引用约束：

- thread 并发/lane 与 hook 顺序：`INV-THR-1`、`INV-THR-2`；生命周期/retire：`INV-THR-4`、`INV-BOT-1/3`；ThreadOrigin：`INV-THR-9`。
- 共享段/前缀/fork：`INV-HIST-1..6`；持久化/恢复：`INV-PERS-1..10`。
- 模型投影/取消：`INV-MOD-1..4`；kernel 构造/顺序/idle：`INV-KER-1..6`。
- memory 单写者/原子批/保护/degraded/recall/collector/tidy/注入/快照：`INV-MEM-1..20`；协议对账/Internal/透传：`INV-PROTO-1..4`。

## 实现入口

- 各 crate `tests/` 与源码 `#[cfg(test)]`；`agos-testkit`；`scripts/` 与 `xtask`（`Spec: docs/architecture/repository.md`）。
- S6b 起 `agos-server/tests/` 与 `agos-cli/tests/` 承载产品 e2e；`agos-testkit` 仅 dev 依赖。

## 待定问题

无。
