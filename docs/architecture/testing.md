# 测试、验证与门禁运行

状态：accepted（2027-01-02）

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
- `bench/memory/**` 是冻结用户资产：80 例 JSON、schema、coverage、`validate_cases.py`、README 不随产品实现改动；仅当测例或 runner 输出字段变化时同步更新 `SUMMARY.md`，保持摘要/quadrant/trace_profile 等列与 JSON 一致。`--memory real` 经组合根构造真实 memory（server 同一 `MemorySubsystem::new` 构造面）；主 scripted driver 不看输入；recall/collector 为继承源 Thread driver/model/options 的 Full 缓存兼容 fork（bench driver 按内部 memory 标记路由到内部 driver：live=独立 rig 实例；`--no-live`=确定性合法 JSON stub 并在报告标注，内部调用/工具/步数独立统计），tidy/subagent 为 Fresh 后台任务；bench 主/评测 Thread 可见 `case.tools` 声明的 world 工具 **以及产品 4 个 memory 只读工具**（case.tools 仍管 world 工具/回放契约与校验，不因 real memory 隐藏产品 memory 工具）；recall/collector fork 继承与源完全相同的可见 tools/顺序/schema 与 system/history 前缀（含共享前缀中的 canonical special blocks），仅通过 fork own init 固定序的 canonical `ToolPermissions` special block（开头一次，允许 4 个 memory 只读工具、禁止 world 等其余工具）与派发层拦截限制实际使用，禁止调用返回 `is_error` 无副作用/Job/幂等 guard；eval 若调用 memory 工具会按真实工具消耗 `max_tool_steps`（不隐藏工具规避），依赖 usage@8 提示自动注入已含完整记忆、仅上下文缺失按需使用工具；bench live provider 边界适配保留 `ModelInput` 全部字段（含静态 system sections 与 canonical special block 消息，真实序列化请求恰一条前导 system usage 且与 `system_prompt` 指标一致；special block 以 user 角色 content+marker 按历史位置投影、无请求级覆盖），内部任务按 special kind/provenance 识别（不按文本 marker 子串），baseline naive/oracle 使用同一 special block 追加边界，并在 tools 声明、历史 tool_call/tool_result 名与模型返回事件之间统一 provider-safe 别名（内部执行映射回 canonical，source/fork/recall/collector/Fresh 后台一致）；内部调用/工具/步数独立统计；runner 每 trace 步/写段结束/restart 前/eval 前/cleanup 前调用 `wait_for_extension_idle`；`restart` 走真实恢复装配 + memory pending 恢复；`compact` 保持 UNSUPPORTED。
- `crates/agos-memory-bench` 仅测试用（`publish = false`，产品 crate 禁止依赖它），模块为 `case`（加载/校验/按输入顺序选择）、`world`/`tools`（确定性 world 工具、录制结果优先、eval 工具上限、统一可见 tools 与派发权限拦截）、`driver`（scripted/live 切换、流缓冲、取消令牌+硬 worker 超时、runner 侧重试与工具名别名映射）、`memory`（no/naive/oracle 基线与 real 后台 driver）、`retry`、`grade`、`judge`、`report`、`runner`/CLI。默认 `cargo test -p agos-memory-bench` 全离线（注入 driver/stub，无网络无 key、无长 sleep）：覆盖 80 例加载与选择、world 工具语义与空结果、判分归一化矩阵、脚本/超时/重试状态机、`max_tool_steps`/`max_tool_calls` 边界与副作用阻断、并发隔离/顺序/报告字段、key 脱敏、no/naive/oracle/real 基线、real `--no-live` 结构干跑（真实文件/storage/kernel + stub 后台 driver + restart 恢复）、LLM judge 注入客户端与防作弊断言。报告写 `--out` 的 `report.json`/`report.md`（默认 `crates/agos-memory-bench/runs/` 已 gitignore），real 模式（live 与 `--no-live` 均）在每 case 与 summary 增加非评分观测字段：`memory_context`（字段名保留，按实际请求重定义=每请求携带的历史+新增 `MemoryContext` special blocks 总 `calls`/`avg_*`/`max_*`/`total_*` lines/chars/tokens_est，含旧块累积）、`memory_context_turns`（每 root turn 物化与追加：`turns`/`renders`/`appends`/`reused`/`sent_calls` 与新增块/携带块尺寸统计）、`system_prompt`（每请求发送的静态 `<agos_memory_usage>` system section 尺寸），可加非评分 `special_blocks`（按 kind 新追加/每请求携带计数与字节）；口径见 [`memory-retrieval.md`](memory-retrieval.md)，取自 `MemorySubsystem::context_metrics()` 公开快照并跨 restart 合并；Markdown 增加对应非评分节与 case 详情，不改变 grading/status/既有 summary 字段/退出码，也不作为当前判定阈值；不记录 key/Authorization；`--no-live` 不要求 key，live 缺 key/URL 错显式失败。真实模型 live 全量 80 例、`manual_rubric` 人工抽检与防作弊 reviewer 留 S7；`--llm-judge` 只喂 rubric + 最终输出且不改变自动 status。
- 评测判定：`manual_rubric` 是金标准，机器判分（`must_include` 等）仅初筛；真实模型复测只跑 `--jobs 4`；`--llm-judge` 黑盒（只喂 rubric + 最终输出）可选、可后置 S7 之后；prompt 迭代流程：升版本 → no/naive/oracle/real 基线 → `--no-live` 结构干跑 → live 小批量分层 → 全量复测；独立 reviewer 按防作弊清单核对（无 bench 旁路/内存替身、统计不污染、80 例未改、prompt 版本可追溯）。

## INV 引用与测试门禁

- 每个硬约束的 `INV-<领域>-<序号>` 只在其归属文档定义；测试名称或注释必须引用对应 `INV`。
- 引用未定义 `INV` 是 error；已实现行为的 `INV` 必须有测试引用；未实现行为不得伪造测试引用。阶段完成时报告本阶段已实现 `INV` 及对应测试；未实现 `INV` 在 `--strict` 中列为 warning，v0/S7 验收必须清零。
- 不得削弱或删除已有不变量测试来让检查通过；设计变更时同步修改规范、测试与编号。
- 测试必须覆盖崩溃/恢复、隔离与并发不变量：storage 段链/投影重建、内存 fail-stop degraded、memory 原子批/redo/撕裂行/外部修改哈希冲突、scheduler 纯策略与等待边、Thread lane 串行/跨 Thread 并行/Step 工具并行、fork 零复制/前缀 fingerprint/源追加隔离/fork-of-fork/O(active) 收尾。
- 骨架阶段（P0）无行为实现，测试不伪造 `INV` 引用。

## 关键验证矩阵

- **S1**：普通线程（无 fork）mock 一轮对话全回归；fork 垂直切片零复制（Arc 共享/零克隆计数）、前缀 fingerprint 逐字节一致、源追加隔离、fork-of-fork、O(active) 收尾；lane 串行/Thread 并行/Step 工具并行；调度纯策略注入时钟单测；锁外 hook 回归。
- **S2**：14 场景崩溃矩阵（源前缀未落盘/fork init 先入队/存储故障/乱序落库/段损坏/fork-of-fork 依赖/tombstone 前后/ephemeral 崩溃等）；error-context 不依赖全局 seq 专项（构造反序库断言链序）；运行中写失败 → degraded 后续批次全拒 + 重启丢未落盘批次；T=100/500/1000 行数成本；fork-of-fork 段链查询基准；旧目录拒绝。
- **S3**：构造顺序回归；M2 生命周期场景底稿（tombstone 收敛/级联序/wait 拒绝跨线程/Job 通知矩阵）按新语义重写全过；ephemeral 0 持久行；retire 幂等/无第二 tracking。
- **S4**：槽位门禁确定性并发（`max_concurrent=1` 与模型池上限下仅 1 个驱动调用并发、等待方释放后唤醒、取消等待不泄漏槽、驱动 panic 幂等释放、指标不超卖）；gate full fence（迟到/重复/批次变化/interrupt/terminate 丢弃，gate pending 槽=0/队列空/lane 空闲且内部 ForkFrom 可先取槽，interrupt 级联 SourceSubthread 且 detached 存活）；ForkOptions 全量（ephemeral/detached/durable detached 拒绝、优先级 clamp、driver override/background、ToolPolicy Allow/None 仅派发授权+受限线程开头一次 canonical `ToolPermissions` special block、task_tag/Internal、hint title 并入自动 `ForkHint`、步数/调用/ManualClock deadline 预算与迟到结果丢弃）；多 ExtensionRuntime 注册序/错误回滚/shutdown 序；honest busy 单锁+条件变量 idle 无 lost-wake、Timeout/ParkedRemain/ShuttingDown；recovery/续接/重试/预算各路径 `on_turn_settled` 恰一次；默认关闭时 S3 全绿。测试确定性用 `ManualClock`、通道/Barrier、条件变量，无长 sleep、无真实网络/模型。
- **S5**：store 崩溃注入（tx 前后/逐 rename 间/journal 半行/state 损坏/外部修改哈希冲突）；`--no-live` 结构干跑；365 天合成累积（open 不读 journal/完整正文注入无截断/大量条目全展开/尺寸观测准确/内存峰值不随天数线性）；tidy 水位幂等；journal 启动对账；防作弊 grep 零命中；live 模型后置。S5b1（memory 编排）测试位于 `agos-kernel/tests/s5b1_*.rs`：真实 kernel + 真实 `MemorySubsystem` + 脚本 driver + `ManualClock`，覆盖 recall gate/超时/降级/steer/interrupt/恢复、collector pending 先落盘/纠错/park/历史不可读/源删除/多步只读工具循环/并发顺序/原子提交、启动 pending 与 journal 对账、Full fork 共享前缀与 own 段 `ToolPermissions`/`TaskInstruction`/`Correction` special block、可见 tools 不受策略过滤与派发拦截、证据索引缓存、special block 不作证据、bot 级纠错清理、busy/idle/bot_deleted/shutdown 与 prompt 版本；S5b2a tidy 测试位于 `agos-kernel/tests/s5b2a_tidy.rs`（窗口内外/空闲追赶/多 Bot 独立、真实 ephemeral 只读 unit 任务与增量提交、保护/evidence/journal 拒绝与同线程纠错/park、新 pending 取消不推进游标并空闲重启、崩溃恢复从持久游标续跑、机械分片在模型无效时仍有界且不丢条目、水位只推进一次）；S5b2b（`agos-model-rig` 离线适配）测试位于该 crate 单元测试与 `tests/adapter.rs`，覆盖转换/错误表/流归一化/取消/共享 runtime/配置脱敏并引用 `INV-MOD-1/3/4`；live smoke 仅 env 门控；S5b2c bench runner 测试位于 `crates/agos-memory-bench` 单元/集成测试（离线注入 driver，覆盖 no/naive/oracle/real 干跑、fake world、重试/超时/上限、并发/报告与防作弊）。
- **S6**：e2e CLI 发送/订阅/快照对账（含前缀消息不参与对账）/中断/后台/inbox/fork/生命周期/重启恢复；慢订阅断开隔离；Internal `not_found`；`ToolUnavailable` 持久 special block 首检/签名去重/恢复过期块；错误码全表；`thread.fork` 参数映射（title 并入自动 `ForkHint`）与组合视图。S6a tools 库单测用 `cargo test -p agos-tools --features test-support` 覆盖注册/策略/校验/panic、幂等同键/冲突/ledger、Job 后台/转后台/通知归属/wait 消费/并发等待/超时与终态同刻/跨线程拒绝、fake_subagent 完成/失败/取消/等待/级联、恢复 at-most-once、waitability 动态分类与失效注记排序/去重/无缺失/不写历史；默认构建只运行生产面测试，fake 仅在 `test-support` 编译；测试使用可控 fake/条件变量/通道，无真实 shell/网络/sleep 长等待；并覆盖有界 retention（长期大量 Job/通知/subagent 计数有界且 wait/通知语义保持）与恢复通知的准入/投递/清理路径（INV-PERS-8）。
- **S6b**：`agos-server/tests/` 真实 UDS server + `agos-cli` client 的 e2e 覆盖配置严格校验/rig key 脱敏、生命周期/send/订阅事件/快照对账与跨前缀分页/fork 映射与零前缀行/fork-of-fork/inbox 控制/错误码与超 1MiB 行/Internal `not_found` 与 metrics/slow subscriber 断开隔离/多连接多 Bot 隔离/重启恢复/socket 权限与 lock/shutdown 幂等；`e2e_tools.rs`/`e2e_subagent.rs` 覆盖真实 tool schema、fake_echo/gate/shell/subagent 工具循环与并行/失败、background 通知与 wait 消费、interrupt 协作取消、真实 subagent 完成/失败/后台通知与 child 工具策略、重启/fork 后 `ToolUnavailable` canonical special block 追加与旧前缀不变（不写源、不重复）；`e2e_memory.rs` 覆盖真实 memory recall gate→`MemoryContext` special block 注入→collector journal/条目→重启 recall 闭环、主/评测线程与内部 fork 共享相同可见 tools/静态 usage、内部 fork 经 own init `ToolPermissions` special block+派发授权使用 memory 只读工具、subagent 为 Fresh 独立线程；`e2e_recovery.rs` 用真实 storage 行恢复 pending notification（apply_recovery_with_notification_states/入队确认/投递 delivered）；`e2e_cli.rs` 与 `agos-cli` binary 测试覆盖全 CLI 子命令、JSON 输出、subscribe NDJSON 与退出码；`e2e_quota.rs`/`agos-kernel/tests/quota.rs` 覆盖 `max_queued_turns` 超限拒绝（错误码/不写消息事件）、释放后可接收、`wake=false` 与追加已有 turn 不拒；`retry_config.rs` 覆盖 root/restored/fork 重试上限一致。全部测试用 Mock/脚本 driver、临时 home 与受控通道，无真实网络/真实模型；live rig 仍仅 env 门控跳过。
- **S7**：80 例真实模型 `--jobs 4` 分模式分批（先 no/real 定功能，再补 naive/oracle）；`manual_rubric` 人工抽检；`--llm-judge` 可后置；独立 reviewer 防作弊清单；`check_docs.py --strict` 未引用 INV 清零；性能报告（fork O(1)/恢复线性/注入尺寸观测 lines/chars/tokens_est/后台 driver 每例调用与费用增量/collector 积压深度/`load_history_graph` 启动税）。S7d 覆盖：`SystemSection`/归一化与指纹确定性、驱动 system 前缀合并与缓存标记、thread/kernel hook 注册序静态段、memory 静态 usage Bot/配置级所有线程（含空记忆、User source/fork、recall/collector fork、tidy/subagent Fresh）字节一致且禁用不贡献、动态快照每 root turn 渲染一次且同 root 工具续接/重试字节一致（中途写入不重读、下轮刷新）、gate/interrupt/关闭/删除缓存清理、Automated 只抑制动态 memory hooks/gate/collector 递归且继承静态 system/tools/history、tidy 为 Fresh 非 fork、subagent 为 Fresh 独立线程、recall/collector 为 Full 缓存兼容 ForkFrom、ThreadOrigin 持久化/恢复保持、可见 tools 不受 ToolPolicy 过滤且受限线程开头一次 canonical `ToolPermissions` special block/派发拦截无副作用/Job/幂等 guard、指标 split/计数与 bench 报告字段不影响评分/退出码、usage@8 长度 1000–1300 与紧凑条目头保留全字段/正文/围栏/稳定标记；内部任务指令单通道唯一性（首次/工具续接/纠错/重试/重派后 `<agos_memory_collect>`/`<agos_memory_recall>`/`<agos_memory_tidy>` marker 计数恰 1、subagent prompt 恰 1、主 Thread/用户 fork 0 次、纠错短增量不重复 prompt/manifest/contract、同 root 重复 settled 不重复 spawn collector）；缓存前缀不变量正反测试（model-rig 段级 LCP 计算：system 一字符、tools 顺序/schema、共享历史消息、options/model 变化在对应层停止；真实 kernel 通用无 memory 与启用 memory 场景，User source/默认 fork/fork-of-fork、recall fork、collector fork 通过实际 rig 请求序列化逐字节断言 system/tools/完整共享历史相等、共享前缀 view ratio=1.0、full LCP first_diff 只在共享历史之后、task 指令/hint/权限/记忆/工具 special block 仅作为 canonical 消息追加在共享前缀之后 own 段、重试/工具续接/快照变化不改变共享前缀与已追加块、同模型独立 driver 实例与受限 ToolPolicy 继承默认 fork 仍 ratio=1.0、tidy/subagent 非 fork Fresh 不在 fork 契约）。S7e 覆盖：可见/允许/派发集合收窄为 4 个只读记忆工具（memory_list/memory_read/memory_search/memory_read_history，journal 搜索不暴露）；`memory_read_history` around-anchor 前后上下文窗口、turn/消息锚点、跨 turn/共享段链逻辑顺序、双向 message-id 翻页与 `has_more_before`/`has_more_after`、字符窗口不截断条目、tombstone 可读，以及来源约束（当前 Thread 或含 active 条目 evidence ref 的 Thread；显式锚点须为 evidence ref；无授权/缺失/跨 Bot 统一 `forbidden` 不泄露存在性）；权限提示与内部 dispatch 仅允许 4 工具、LCP 前缀 tools 为 4 项一致、usage@8/tidy@3 版本与长度；RULES-W-SHOULD-NOT-05 诱饵改为包间且 80 例数量/ID/type/quadrant/coverage 不变。S7f 覆盖：写侧阈值 prompt 硬化（通用任务内方案/选择/阶段结论/临时约定不写入长期记忆规则与读取侧不作既定约定规则存在性、usage 1000–1300 与 collect 有界长度、版本常量/journal 记录同步；无评测资产/用例引用）。S7g 覆盖：通用规则细化（usage@8/collect@4：一次性请求中的稳定用户事实不漏写、相对日期换算具体日期、精确标识符/header 名/数值/步骤原样保留、已确认可复用经验含具体步骤/选项/坑点、读取仅直接相关且不展开无关旧事件、注入条目足够时直接作答不无谓调用记忆工具；规则存在性与长度断言、版本常量/journal 同步）；bench live provider 边界回归（ModelInput 全字段含 system_sections 与 special block 消息保留到序列化请求、恰一条前导 usage 且与 system_prompt 指标一致、tools/历史 tool_call/tool_result 统一 provider-safe 别名并映射回 canonical、脚本回放空 assistant 消息在 provider 边界过滤）。
- **S8**：special block 表示/投影/边界/存储/协议/过滤/bench 全矩阵：① 14 类 kind 契约与强类型 payload/稳定 marker/provenance/format_version、单消息一块/不混合/非 assistant/禁止空块/旧块不可改写；统一 user content 投影、marker 恰一次、静态 `SystemSection` 唯一前导 system、无请求级临时注入/旧临时块字段；归一化/指纹覆盖 special block 且与信封 ID/时间戳无关；② 追加边界与幂等：wake sync `MemoryChange` 在 gate/recall fork 前恰好一块并同批推进 Thread-scope `memory.last_memory_revision` HookState（未落后不追加、gate 拒绝/取消不回滚、Store 不可用不推进、Automated 跳过）、首请求前 `MemoryContext` 仅内容变化追加（同 root 重试/工具续接/重调度复用不重复、旧块保留继续发送、空不追加、重启同 root 不重复）、fork init 固定序 `ForkHint`→`BackgroundTaskSnapshot`→`UnfinishedToolCalls`（保留取消 ToolResult）→`ToolPermissions`→`ToolUnavailable`、重启仅 `RestartNotice`+必要 `ToolUnavailable`、`ErrorContext` 仅下一条 user 后追加一次（无后续 user/可重试不注入）、`Correction` 自身为 wake=true synthetic 输入≤2 次、`TaskInstruction`/`SubagentPrompt`/通知单块与 dedup/wake=false 保留、可重试模型失败不回滚已追加块、终止/删除/中断不回滚、旧块永久保留且无压缩；③ 权限：受限线程开头一次块、普通/fork/internal 放置、可见 tools 不裁剪、派发拒绝无副作用/Job/幂等 guard、后续请求不重发新块；工具失效：fork/restart/首请求前按当前注册表+持久历史（含共享前缀、排除自身追加取消收尾/special block）检测、签名变化才追加、同签名不重复、工具恢复追加 available 过期块旧块保留、同名 waitability 变化不触发、fork 不写源；④ `BackgroundTaskSnapshot` 仅 Waitable/活跃/被引用、无 output、NonWaitable/缺失工具不进；`UnfinishedToolCalls` 与取消 ToolResult 配对；⑤ 记忆：revision 每次内容/布局 commit 递增、journal/pending/watermark-only 不递增、change history 与页面/state/tx 原子/离线手编对账/历史缺口走 tier3、三档阈值确定性选择（details/files/invalidated）且每档推进状态、块无完整正文/真实路径、块与 HookState 同 durable 批、崩溃/末尾批次丢失按旧状态重算不重复、新线程初值=创建 revision、fork 继承 Thread-scope 状态、恢复/rebuild 一致；⑥ 抽取/过滤：collector/journal/evidence/manifest/`pending.message_ids`/tidy 写输入/记忆工具按 kind/provenance 排除 special block（不当 user 原话/证据/写入输入/隐藏答案）、`memory_read_history`/`thread.get` 结构化返回且 `text` 不并入、Automated 抑制且所有线程共享静态 usage/可见 tools、内部任务路由按 kind 而非文本 marker；⑦ 存储：special codec 严格 fail-closed、storage schema 3 / memory state schema 2 bump 且旧目录拒绝并提示新建、event/rebuild/恢复/崩溃矩阵、错误上下文单一真相无平行重算、`thread_hook_state` 投影/恢复/fork 与 Thread/RootTurn/Message scope 继承规则、RootTurn 仅当前/effective trigger 与 Message 历史/已交付目标校验、嵌套 scope 未知字段拒绝、storage/restore 悬挂/跨线程 scope 目标 fail-closed；⑧ 协议/CLI：`thread.send` 拒绝任意 special（invalid_params）、`thread.get`/`thread.event` 结构化透传、CLI 确定性 JSON、客户端未知特殊块容忍；⑨ bench：`bench/memory/**` 80 例/README/SUMMARY/schema/coverage 冻结，naive/oracle 同一 special block 边界、内部任务按 kind/provenance、非评分字段 `memory_context`/`memory_context_turns`/`system_prompt` 按实际请求重定义（新追加/携带旧块）不影响评分/退出码；⑩ special block 自由文本含 outer marker 构建时确定性转义/中和且不 panic/不永久卡住（fork title、任务指令用户原文、工具/subagent 输出、ErrorContext、MemoryChange 摘要、Correction）、gap 后篡改一律 invalidated、thread 层通用 proposal 状态更新、HookState 事件/存储/失败回滚与通用扩展 hook、metadata 不参与控制与零 memory 术语、server config change_block_* 字段、thread.inbox 等 DTO 未知 special 容错、RestartNotice/ErrorContext 负例；⑪ live 前真实抓包核对：system 恰一条且仅静态 usage、无请求级覆盖/额外消息、special block 在 canonical 位置投影 user+marker 恰一次、无重复/泄漏/伪造、追加新块后旧请求前缀 LCP 完整命中、源/fork 共享前缀逐字节一致、抓包脱敏无 key/Authorization；S8 新增 INV（MOD-6、THR-10、MEM-21..24、PERS-11/12、PROTO-5）在实现落地后由测试引用，不得伪造引用。

## 检查命令与提交清单

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
python3 scripts/check_docs.py
python3 scripts/check_docs.py --strict
python3 scripts/check_deps.py
python3 scripts/check_deps.py --self-test
python3 scripts/check_docs_impact.py --base ee4e2db
cargo xtask check
```

- CI：主 job 跑 docs/deps（含 self-test）/fmt/clippy/test 并检查每个 crate 保留 `#![forbid(unsafe_code)]`；MSRV job 跑 `cargo +1.97.1 check --workspace --locked`；`cargo-deny` 非阻塞。
- 提交/PR 清理清单：方案变更必须附 (a) 被推翻旧概念清单、(b) 全仓 grep 输出（工作树 0 命中）、(c) 受影响 `INV`/测试清单、(d) `Docs-Impact:`。
- 工作树保持干净，不提交生成物/临时文件；测试不得写入仓库目录或真实用户目录；`bench/**` 改动必须逐字节可解释（P0 禁止改动）。

## 约束

本文件不定义新的 `INV-*` 前缀；测试规则由上述门禁与以下引用约束：

- thread 并发/lane/hook 只读与 special block 边界：`INV-THR-1`、`INV-THR-2`、`INV-THR-10`；生命周期/retire：`INV-THR-4`、`INV-BOT-1/3`；ThreadOrigin：`INV-THR-9`。
- 共享段/前缀/fork：`INV-HIST-1..6`；持久化/恢复/特殊块与 HookState 存储：`INV-PERS-1..12`；领域事件：`INV-DOM-1..5`。
- 模型投影/取消/缓存前缀/special block 表示投影：`INV-MOD-1..6`；kernel 构造/顺序/idle/权限：`INV-KER-1..6`。
- memory 单写者/原子批/保护/degraded/recall/collector/tidy/注入/快照/revision/变更历史/HookState/过滤：`INV-MEM-1..24`；协议对账/Internal/透传/特殊块伪造拒绝：`INV-PROTO-1..5`。
- S8 文档阶段新增的未实现 INV 在 `--strict` 中会列为未引用 warning；实现落地后必须由测试引用并清零，不得通过削弱/删除旧测试或伪造引用通过门禁。

## 实现入口

- 各 crate `tests/` 与源码 `#[cfg(test)]`；`agos-testkit`；`scripts/` 与 `xtask`（`Spec: docs/architecture/repository.md`）。
- S6b 起 `agos-server/tests/` 与 `agos-cli/tests/` 承载产品 e2e；`agos-testkit` 仅 dev 依赖；S8 测试覆盖 special block 14 kind/边界/幂等/恢复/fork/缓存/记忆 revision+HookState/过滤/存储/协议/bench（含 live 前真实抓包核对，脱敏不落 key）。

## 待定问题

无。
