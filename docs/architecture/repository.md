# 仓库结构、依赖矩阵与门禁

状态：accepted（2027-01-02）

## 范围

负责：

- workspace 布局、当前 16 个 crate（含 P1a `agos-plugin`）与 planned `agos-plugin-memory` 的层/职责、normal/dev/build 依赖矩阵与禁止边。
- 类型/trait 唯一定义点（避免多处定义端口/事件/共享类型）；`std::fs` 归属与源码禁词范围。
- 工具链/MSRV、`#![forbid(unsafe_code)]`/`Spec:` 顶注、门禁脚本（`check_deps.py`/`check_docs.py`/`check_docs_impact.py`）、`xtask` 与 CI 流程。
- prompt 资产路径约定与 benchmark 的 test-only 边界。

不负责：

- 各子系统行为（见 [`kernel.md`](kernel.md)、[`plugins.md`](plugins.md)、[`threads.md`](threads.md)、[`scheduler.md`](scheduler.md)、[`persistence.md`](persistence.md)、[`models.md`](models.md)、[`tools.md`](tools.md)、[`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)、[`protocol.md`](protocol.md)）。
- 测试断言与验收策略（见 [`testing.md`](testing.md)）、切片排期（见 [`roadmap.md`](../roadmap.md)）。

## Workspace 与 crate 地图（当前 16 个 + planned 1 个）

根 `Cargo.toml` 是虚拟 workspace（`resolver = "3"`、`edition = "2024"`、`rust-version = "1.97.1"`、`license = "Apache-2.0"`、`publish = false`，workspace lints `unsafe_code = "forbid"`、`missing_docs = "warn"`）；成员为 `crates/*` 与 `xtask`；仓库只有一份根 `Cargo.lock`。当前 P1a 基线实际为 16 个 crate（下表，含 `agos-plugin`）；`agos-plugin-memory`（P2）仍为 planned crate，创建时同步 `scripts/check_deps.py` 矩阵与门禁。

| crate | 层 | 职责 | normal 依赖（允许集合） |
|---|---|---|---|
| `agos-domain` | L0 | 领域值类型、ID（`bot_ thr_ msg_ turn_ sub_ call_ subscription_ seg_ gat_`）、消息/内容块/Inbox（含 `ContentBlock::Special`、`SpecialBlock`/`SpecialKind`（目标：核心 10 类 + 通用 `Plugin` 信封）/`PluginBlockPayload`/typed payload/marker/format_version/provenance）、**全部**事件信封/payload（目标含核心账本 `thread.hook_executed`、核心账本类型 `CoreHookScope`/`CoreHookStage`/`CoreHookOwner`/`CoreHookOutcome`/`CoreHookExecution`、Bot 插件注册 `bot.created` plugins 与 `bot.plugin_registered`/`bot.plugin_unregistered`）、订阅契约、共享不可变 `HistorySegment`/`LogicalHistory`/`filter_history`、共享 query/TaskTag/TurnSettled 等，核心账本/插件注册投影事件已落地（P1a） | `serde` |
| `agos-model` | L0 | 中性 `ModelDriver/ModelInput/ModelEvent/ModelError`/取消/确定性 Mock、静态 `SystemSection`、核心 10 类/Plugin 信封 special block 归一化/确定性渲染/净化/投影、`normalized_json`+`fingerprint`、未知旧块容忍 | `agos-domain`, `serde`, `serde_json` |
| `agos-scheduler` | L0 | 纯策略调度核心：模型槽、优先级、等待边、重试等待、队列；单线程命令循环；定义 `DispatchSink/WakeSink`；无 IO/sleep/轮询 | `agos-domain` |
| `agos-thread` | L0 | Thread 状态机/lane/inbox/turn/step/线程 lifecycle hook 调用接缝/恢复/终止/共享段链历史/轻量 fork/gate/逻辑 root turn settled/核心账本同批写入入口与核心状态；定义核心端口 trait 与任务类型（无插件状态写 API） | `agos-domain`, `agos-model` |
| `agos-storage` | L0 | SQLite 适配：`event_log` 唯一真相、`history_segments`、`forks`、投影表（`thread_hook_ledger`/`thread_core_state`/`bot_plugins`，schema 5；严格 Plugin 块 codec/校验）、链组合查询、恢复快照、`load_history_graph`、rebuild、段图/账本/Plugin 块 fail-closed 校验、全局 FIFO writer | `agos-domain`, `rusqlite` |
| `agos-runtime-host` | L0 | 进程级宿主原语：共享执行池、全局定时线程、`SchedulerHost` 驱动循环；经注入 sink 投递调度决策；不持 thread 类型 | `agos-domain`, `agos-scheduler` |
| `agos-kernel` | L1 | 薄编排：两阶段构造、`PluginRegistry` 装配、注册表、facade、Bot 插件注册/实例/generation 管理、动态注册协调、subscribe 接线、启动/恢复固定顺序与失败回滚、端口实现（`ThreadHost/HookHost/BotThreadHost`）、hook/工厂顺序注册、`wait_for_extension_idle`、retire/ephemeral 清理；零 memory/工具实现术语 | L0 全部 + `agos-bot` + `agos-plugin` |
| `agos-bot` | L1 | 目标最终职责：Bot 聚合/生命周期事件、插件注册记录与实例管理、`BotDirectory` 所有权树、确定性级联与重启收敛计划、`BotThreadHost`；P2 后无 memory 模块/`std::fs`（当前 P1a 含 memory 模块、`MemorySubsystem` 与薄 `MemoryPluginFactory` 适配器，P2 迁往 `agos-plugin-memory`） | `agos-domain`, `agos-thread`, `agos-model`, `serde_json`, `agos-plugin`；不依赖 kernel/storage/tools/scheduler/plugin-memory |
| `agos-protocol` | L2 | JSON-RPC 2.0 + NDJSON 编解码、方法表、错误码、Plugin 块/未知插件容错；无事件 DTO、无插件管理 RPC | `serde`, `serde_json`, `agos-domain` |
| `agos-tools` | L2 | P1a 薄 `PluginFactory` id=`tools` 适配器包装既有 ToolRuntime hooks；P3 完整实现 Bot 生命周期/owned subagent tasks/通知/只读 `ledger_rows` 恢复；Tool 注册/派发/参数校验/幂等守卫/只读 ledger 端口、Job/wait/subagent 引擎、waitability/工具失效提案、权限/后台快照/未完成调用核心块由核心线程构造、tools 仅提案 `allowed_core_blocks`/Plugin 块不写核心 state；fake 仅 `test-support` feature；不接触 storage 类型/SQL | `agos-domain`, `agos-thread`, `agos-model`, `serde_json`, `agos-plugin` |
| `agos-model-rig` | L2 | 唯一接触 rig-core/tokio/HTTP 的真实驱动适配（角色/缓存/推理内容渲染、错误映射、取消、共享 tokio runtime） | `agos-model`, `rig-core`, `tokio`, `reqwest`, `futures`, `serde_json`（`reqwest` 为白名单内外部依赖，当前经 rig-core `reqwest` feature 启用共享客户端） |
| `agos-server` | L2 | 产品组合根：构造 driver/storage 适配器与有序 `PluginFactory` 列表（P1a tools → memory 薄适配器，P2/P3 迁移实现）并注入 kernel；提供 `config.toml` 插件默认模板/配置与本地管理 CLI/kernel API；UDS、EventHub（过滤核心账本/核心状态）、`config.toml`、v0 RPC、Internal 过滤、`thread.get` 组合历史 | 当前依赖列表 + `agos-plugin`（P2 再加 `agos-plugin-memory`，均为向下 L1） |
| `agos-cli` | L2 | lib=client（连接/请求/订阅/快照对账）、bin=CLI `agos`（普通命令走 client；`--home` 本地插件管理/带插件 Bot 创建子命令在进程内构造组合根调用 kernel 管理 API，不新增普通客户端 RPC） | `agos-protocol`, `agos-domain`, `agos-server`, `agos-kernel`, `serde`, `serde_json` |
| `agos-testkit` | L2 测试 | dev-only 夹具：临时 home、mock 脚本、fake server、wait helper | `agos-protocol`, `serde_json`；仅可出现在 `[dev-dependencies]` |
| `agos-memory-bench` | L2 测试 | test-only、`publish = false`：80 例 runner、scripted/live driver、no/naive/oracle/real、LLM judge、非评分注入尺寸观测字段；P1a 使用 `PluginRegistry` 与薄 tools/memory 适配器，P2 起使用 `agos-plugin-memory` | 当前依赖列表 + `agos-plugin`（P2 再加 `agos-plugin-memory`） |

**Planned crate（S9 P2/P3；创建时加入实际矩阵）**：

| crate | 层 | 职责 | planned normal 依赖（允许集合） |
|---|---|---|---|
| `agos-plugin` | L1（P1a，已创建） | 插件框架唯一契约：`PluginId`/`PluginVersion`/`Capability`/`PluginManifest`/`PluginFactory`/`BotPlugin`/`PluginHost`/`PluginOpenError`/`PluginOpenCtx`/`PluginOpenMode`、插件注册表与每 Bot plugin set/generation、Thread 侧 hook 契约 re-export（定义在 `agos-thread::plugin_hooks`：`ThreadLifecycleEvent`/`ThreadInfoView`/`ThreadHookRegistrar`/`ThreadHookStage`/`ThreadHookCtx`/`ThreadLifecycleCtx`/`ProposalSet`/`HookOutcome`/`ForkInitResult` 等）、panic 隔离、插件数据目录与原子写 helper；零 memory/工具实现术语、无 DB，`std::fs` 仅限 `src/atomic.rs` helper | `agos-domain`, `agos-thread`, `agos-model` |
| `agos-plugin-memory` | L1（P2） | memory 插件实现：`PluginFactory` id=`memory`/Bot 生命周期/数据目录 `(Bot,memory)`（保留文件布局）/store/journal/changes/revision/redo-tx/pending/prompts/recall/collector/tidy/4 只读工具/指标/过滤；唯一允许 `std::fs` 的插件 crate（限 store fs 模块封装） | `agos-domain`, `agos-thread`, `agos-model`, `agos-plugin`, `serde_json` |

- 各 crate 只声明实际需要的允许子集（`agos-memory-bench` 显式 `publish = false`、仅作第二测试组合根，不经 UDS/config；`agos-model-rig` 正常依赖仅 `agos-model` + 白名单内 `rig-core`/`tokio`/`futures`/`serde_json`，`reqwest` 由 rig-core `reqwest` feature 启用并保留为白名单外部依赖；其他 crate 禁止 rig-core/tokio/reqwest/futures）；后续切片按矩阵补依赖，绝不超出允许集合。`agos-domain` 的 `[dev-dependencies]` 仅额外允许 `serde_json`（tests/ wire 形状断言）；`agos-kernel` dev 额外允许 `agos-tools`（`test-support`）与 P1 `agos-plugin` 相关测试夹具；`agos-server` dev 额外允许 `agos-tools`（`test-support` fakes）、`agos-cli`（client e2e）与 `agos-testkit`（L2 dev-only，normal 不依赖 cli/kernel 反向）；`agos-cli` dev 允许 `agos-testkit`；`agos-memory-bench` dev 额外允许 `agos-tools`（cache_prefix 经 `ToolsPluginFactory`/`PluginRegistry` 组合）；其余 crate dev 仅允许 `agos-testkit`，`agos-model-rig` dev/build 不额外放行外部重依赖。`agos-tools` 的 `test-support` feature 不增加依赖，仅编译测试 fake。
- 每个 crate `src/lib.rs`/`src/main.rs` 顶部：`#![forbid(unsafe_code)]` + `//! Spec: docs/architecture/<归属>.md` + 简短模块占位；bin crate 仅占位；当前 P1a 基线 `agos-bot` 保留 `memory/` 目录与子模块占位，P2 迁至 `agos-plugin-memory`。
- prompt 资产目标位于 `crates/agos-plugin-memory/src/prompts/`（P2 迁移；当前 P1a 基线在 `crates/agos-bot/src/memory/prompts/`）；`bench/memory/**` 是冻结的测试资产（80 例/schema/coverage/README/SUMMARY 同步规则见 [`testing.md`](testing.md)），不属于构建或产品运行路径。

## 依赖方向与禁止边

```text
L2: server ─▶ kernel, bot, tools, model-rig, protocol, storage, domain, model,
         thread, scheduler, runtime-host, serde, serde_json, toml
         + agos-plugin + P2 agos-plugin-memory（向下 L1；P3 起 tools 工厂）
    cli ─▶ protocol, domain, agos-server, agos-kernel, serde, serde_json
    testkit ─▶ protocol, serde_json（仅 dev-deps）
    memory-bench ─▶ kernel, model, model-rig, tools, storage, thread, domain, bot, runtime-host（+ serde/serde_json）
         + P1 agos-plugin + P2 agos-plugin-memory
L1: kernel ─▶ domain, model, scheduler, thread, storage, runtime-host, bot
         + agos-plugin（不依赖 agos-plugin-memory；插件具体实现由组合根注入）
    bot ─▶ domain, thread, model, serde_json + agos-plugin
         （不依赖 kernel/storage/tools/scheduler/plugin-memory；P2 后无 memory 代码/`std::fs`）
    agos-plugin（P1a） ─▶ domain, thread, model（只依赖 L0；std::fs 仅 atomic helper/无内存/工具实现术语）
    P2 agos-plugin-memory ─▶ domain, thread, model, agos-plugin, serde_json
         （不依赖 kernel/bot/storage/tools；唯一允许 std::fs 的插件 crate）
L0: thread ─▶ domain, model            （不依赖 scheduler/storage/runtime-host/上层）
    runtime-host ─▶ domain, scheduler  （不依赖 thread；经 sink 投递）
    storage ─▶ domain    scheduler ─▶ domain + std    model ─▶ domain
```

禁止边（`scripts/check_deps.py` 强制，normal/dev/build 分开校验；P1a `agos-plugin` 已加入实际矩阵与自测，P2 创建 `agos-plugin-memory` 时同步）：

- L0/L1（normal）不依赖任何 L2；`agos-thread` 不依赖 scheduler/storage/bot；`storage ↔ thread` 双向零依赖；`scheduler` 仅 domain+std。
- `agos-plugin`（L1）只依赖 L0 domain/thread/model，不依赖任何 L1/L2、`std::fs` 仅限 `src/atomic.rs` helper、无 memory/工具实现术语；`agos-kernel` 不依赖 `agos-plugin-memory`/tools/model-rig/protocol 且源码零 memory/工具实现术语；`agos-plugin-memory` 不依赖 kernel/bot/tools/storage，是唯一允许 `std::fs` 的插件 crate（限 store fs 模块）；`agos-bot`（P2 后）无 memory 代码、无 `std::fs`、源码零 memory 术语；`agos-thread`/`agos-kernel`/`agos-plugin`/`agos-bot` 禁 memory 术语。
- `server` 不依赖 cli（仅 dev 测试依赖 cli）；`cli` 的普通 client 库不直接访问存储/kernel，仅 `--home` 本地管理子命令经 `agos-server` 组合根调用 kernel 管理 API；`testkit` 仅可出现在 `[dev-dependencies]`。
- `agos-memory-bench` 声明 `publish = false`；任何产品 crate 不得依赖它；仅 `server`（产品）与 `memory-bench`（测试例外）可依赖 `model-rig`。
- 产品源码与 prompt 资产禁止引用 `bench/memory`、`oracle_memory`、case ID、评分字段（`manual_rubric`/`must_include` 等，防作弊 grep）。
- 常驻旧概念禁词表由 `scripts/check_deps.py` 维护，命中任何被删除旧概念的术语即 error；允许清单机制可登记文件名/glob + 词 + 理由放行合法用例（如 checker 自身定义、通用词合法使用、S9 清理清单）；P1/P2/P3 完成时把已删除插件状态/旧 memory/旧 tools 接口概念加入禁词表并更新 self-test，P0 不削弱既有门禁（仅为 S9 清理清单登记 allowlist，新建 crate 未创建前不加入实际矩阵）。

## 类型/trait 唯一定义点

| 类型 / trait | 归属 crate | 说明 |
|---|---|---|
| 事件信封/`ThreadEventBatch`/`BotEventBatch`/`SegmentMeta`/全部 payload（含 `thread.hook_executed`、`bot.created` plugins、`bot.plugin_registered/plugin_unregistered`）、核心账本类型 `CoreHookScope/CoreHookStage/CoreHookOwner/CoreHookOutcome/CoreHookExecution`、ID、`TaskTag`、`JobSnapshot`、`TurnSettled`、`RootTurnKey`、`HistoryQuery/HistoryPage/HistorySnapshot`、`ThreadRestoreInput`、`HistorySegmentDto`、`HistorySegment`、`LogicalHistory`、`filter_history` | `agos-domain` | 纯数据/纯函数；storage 产 DTO、kernel 转 `Arc` 段；核心账本类型仅核心自有、不是插件 API |
| `ContentBlock::Special`/`SpecialBlock`/`SpecialKind`（核心 10 类 + 通用 `Plugin`）/`PluginBlockPayload`/typed payload、`ContentBlock`/`Message`/`MessageSource`（含 `Plugin`）/`Provenance`（含 `Plugin{plugin_id}`） | `agos-domain` | canonical special block 唯一定义点；单消息一块/不可混合/非 assistant/客户端不可发送约束由 domain 校验与 codec 执行；Plugin 信封通用校验不依赖插件注册表；无 PluginEvent/派生类型注册表 |
| `ModelDriver/ModelInput/ModelEvent/SystemSection`、核心 10 类/Plugin 块归一化/净化/渲染 helper、`normalized_json`/`fingerprint`（及 `ModelError`/取消） | `agos-model` | rig 适配与 thread 消费；静态 `SystemSection` 是请求级静态 system 前缀（Bot 级全线程同字节、唯一前导 system、不写历史）；special block 是 canonical 历史消息，随消息投影与指纹；二者严格区分 |
| `DispatchSink/WakeSink/DispatchDecision` | `agos-scheduler` | 参数仅 domain `ThreadId`；kernel 注入 lane 路由闭包 |
| `ThreadOrigin`（user/automated） | `agos-domain` | `thread.created` payload、`TurnSettled`、`ThreadInfoView` 与 storage `threads.origin` 的通用显式线程来源；创建后不可变 |
| `ThreadHost`、`HookHost`（kernel 内部核心接缝）、`HistorySource`、`HistorySourceError`、`ToolSource`、`ToolSpec`、`ToolPolicy`、`TaskSpec`、`ForkOptions`、`ForkPoint`（无插件 state 快照）、`TaskContext`、`GateDecision/GateOutcome`、`IdleStatus`、`TimerKey/TimerGuard`、`DeadlineToken`、`TOOL_PERMISSION_MARKER`/`tool_permission_note`/`permission_denied_message` | `agos-thread` | kernel 实现/消费；thread 源码零 memory/remember/recall/tidy 术语或标识符（含 CamelCase/子串；`check_deps.py` 大小写不敏感扫描）；旧外部扩展 API `ContextHook`/`LifecycleObserver`/`PreResponseGate`/`ExtensionRuntime` 目标由插件框架替代删除 |
| `PluginId/PluginVersion/Capability/PluginManifest/PluginFactory/BotPlugin/PluginHost/PluginOpenError/PluginOpenCtx/PluginOpenMode`、插件注册表/每 Bot plugin set/generation | `agos-plugin`（P1a L1） | 插件 L1 唯一契约定义点；只依赖 L0 domain/thread/model；零 memory/工具实现术语、`std::fs` 仅 atomic helper、无 DB；`PluginHost` 无状态写/事件信封/DB 句柄；re-export thread 侧 hook 契约类型 |
| `ThreadLifecycleEvent/ThreadInfoView/ThreadLifecycleCtx/ForkPointView/ForkRestore`、`ThreadHookRegistrar/ThreadHookStage/ThreadHookMask/ThreadHookCtx`、`ProposalSet/PluginBlockDraft/CoreBlockProposal/HookOutcome/PluginGateDecision/ForkInitResult`、`PluginError/PluginErrorKind/PluginThreadRuntime/PluginRequestView`、核心块提案校验入口 | `agos-thread::plugin_hooks`（`agos-plugin` re-export） | thread 侧契约由 `agos-thread::plugin_hooks` 唯一定义/校验（避免 L0←L1 反向依赖），`agos-plugin` 只做插件 API re-export；不迁移代码 |
| `BotThreadHost`（`close_thread`）、Bot 插件注册记录/`BotPluginRecord`/实例管理器/generation | `agos-bot`（消费方定义） | kernel 实现/协调；P2 后 bot 无 memory 代码/`std::fs` |
| `MemoryConfig/MemorySubsystem`、`MemoryBlock` typed codec/payload helper（`plugin_id=memory` 的 Plugin 块构造/校验/渲染输入） | `agos-plugin-memory`（P2；当前 P1a 基线在 `agos-bot`） | server/bench 构造；值与校验唯一定义在 memory 插件；无核心 memory kind/状态键 |
| `ContextSize/ContextSizeStats/TurnContextStats/ContextMetrics/ContextMetricsSnapshot` | `agos-plugin-memory`（`render`，P2；当前 P1a 基线在 `agos-bot`） | 注入尺寸观测唯一出处；per-request sent、per-root-turn rendered 与 system_prompt 分开；测试/bench 只经公开 API 与 `context_metrics()` 读取 |

- kernel 不定义任何端口/插件 trait；bot/tools 不依赖 kernel（依赖倒置经 trait 对象/`PluginHost` 注入）。
- 事件全部定义在 domain；插件实现构造只依赖 ports/`PluginOpenCtx`；模块入口注释 `Spec: docs/architecture/<归属>.md`。

## 工具链与门禁

- **工具链**：`rust-version = "1.97.1"`（MSRV）；`rust-toolchain.toml` 与主 CI pin Rust 1.101.0；CI 另有 MSRV job 运行 `cargo +1.97.1 check --workspace --locked`；`cargo-deny` 非阻塞；每个 crate 保留 `#![forbid(unsafe_code)]`（CI 检查）。
- **单文件行数上限**：任何源码/测试/脚本文件（`crates/**`、`xtask/**` 的 `.rs` 与 `scripts/**` 的 `.py`，含 tests/生成代码；排除 `target/` 与 `bench/` 资产）硬上限 **2000 行**；`scripts/check_deps.py` 扫描任一文件超限即 error，`--self-test` 覆盖 2000 行边界正例与 2001 行负例，允许清单默认空且不得放行超限文件。
- **`scripts/check_deps.py`**（`--self-test` 负例自测）：
  - 顶部声明式 LAYERS/依赖矩阵；用 `cargo metadata --no-deps` 解析真实 manifest，normal/dev/build 分开比对；`agos-model-rig` 外部依赖白名单仅作用于该 crate 的 normal 依赖（dev/build 仍仅允许 `agos-testkit`）；反向检查 model-rig/testkit/bench 使用方（仅 `agos-server` 与 `agos-memory-bench` 可依赖 model-rig）与 `publish = false`。
  - 单文件行数门禁按上述 2000 行上限扫描 crates/xtask/scripts（与源码禁词/防作弊检查同一次运行）。
  - 分 crate 源码禁词（`src/` 与 `tests/` 同规则）：`agos-thread` 禁 memory 术语/具体工具名；`agos-scheduler` 禁 IO/sleep/线程等；`agos-kernel` 禁 `agos_tools`/`agos_model_rig`/protocol import 与 memory 术语；`agos-bot` 目标（P2 后）禁 memory 术语且唯一 `std::fs` 例外迁至 `agos-plugin-memory` store fs 模块；`agos-plugin`（P1a）禁 memory/工具实现术语，`std::fs` 仅允许 `src/atomic.rs` helper；`agos-plugin-memory`（P2）不因 memory 术语受禁但仅其 store fs 模块可用 `std::fs`。
  - 防作弊 grep 覆盖产品源码与 prompt/非 `.rs` 资产；常驻旧概念禁词全仓（docs + crates + README/AGENTS）零残留；允许清单登记理由（`docs/roadmap.md` 的 S9 清理清单允许清单仅用于登记待删除旧概念，不豁免产品源码）。
  - `--self-test` 构造违规依赖/禁词/防作弊/允许清单样例，违规必须报 error、合法样例必须通过。
- **`scripts/check_docs.py`**：检查地图/链接/状态行/必填章节/INV 定义唯一与引用/Q 存在/行数（>200 warning、>240 error）；不做决策记录校验；`--strict` 额外报告未引用 INV（warning；v0 验收清零）。
- **`scripts/check_docs_impact.py --base <ref>`**：产品代码（`crates/**/*.rs`）变更未伴随 `docs/` 变更时，要求提交正文含 `Docs-Impact: none - <理由>`。
- **`cargo xtask check`**（`xtask` 工具 crate，无业务依赖）：顺序执行 docs → deps（含 `--self-test`）→ `cargo fmt --check` → `cargo clippy --workspace --all-targets -- -D warnings` → `cargo test --workspace`；另保留 `check-docs`/`check-deps` 子命令最小实现。
- CI `.github/workflows/ci.yml` 同步上述步骤与 MSRV job（见 [`testing.md`](testing.md) 的命令清单）。

## 约束

本文件不定义新的 `INV-*` 前缀；工程边界规则由 `scripts/check_deps.py` 与 CI 强制，行为约束引用对应归属文档：

- kernel 依赖与源码边界见 `INV-KER-1`；两阶段构造/插件生命周期见 `INV-KER-2`；hook 顺序见 `INV-KER-3`；单一 owner 见 `INV-KER-4`（[`kernel.md`](kernel.md)）。
- 事件/存储分层与核心账本见 `INV-DOM-*`、`INV-PERS-*`（[`persistence.md`](persistence.md)）；Thread 端口与共享段见 `INV-HIST-*`、`INV-THR-*`（[`threads.md`](threads.md)）；插件框架/归属/核心 DB 边界见 `INV-PLG-1..9`（[`plugins.md`](plugins.md)）。
- 修改依赖矩阵必须同时修改 `scripts/check_deps.py` 并更新本文件，门禁通过后才可提交；P2 创建 `agos-plugin-memory` 时同步 `LAYERS`/`NORMAL_ALLOWED`/`SOURCE_RULES`/self-test 并把 P1/P2/P3 删除的旧概念加入禁词表。

## 实现入口

- 根 `Cargo.toml`、`crates/*/Cargo.toml`、`crates/*/src/{lib,main}.rs`；`xtask/src/main.rs`（`Spec: docs/architecture/repository.md`）。
- `scripts/check_deps.py`、`scripts/check_docs.py`、`scripts/check_docs_impact.py`；`.github/workflows/ci.yml`。
- 业务实现按 roadmap S1–S9 落地：`agos-tools` S6a 完整库面、`agos-model-rig` S5b2 离线真实适配；S6b 已落地 `agos-server` 产品组合根/UDS/EventHub/config/v0 RPC、`agos-cli` client/CLI、`agos-testkit` 夹具与 S6 e2e；bench runner 与 S7 live 评测留后续切片；S8 已合 main（`acd41e2`）落地 14 类 special block 表示/投影/追加边界/过滤/schema 3/协议/缓存与 bench 适配（`bench/memory/**` 冻结）；P0 文档冻结 v4 插件架构，P1a 已新增 16th crate `agos-plugin` 并接线 schema 4 核心账本/核心状态/插件注册/动态 generation/线程 lifecycle hooks 及 server/bench 薄适配器，P1b 已落地 `SpecialKind::Plugin` 通用信封全链路（schema 5、domain/model/model-rig/storage/protocol/thread/kernel/plugin/CLI 与测试），P2 新增 `agos-plugin-memory` 并收缩 `agos-bot`，P3 tools 插件化并清理旧外部接口，P4 恢复/fork/动态/抓包/live 验收。`test-support` 仅编译 `fakes` 模块、不增加依赖。

## 待定问题

无。
