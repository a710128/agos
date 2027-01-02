# 仓库结构、依赖矩阵与门禁

状态：accepted（2027-01-02）

## 范围

负责：

- workspace 布局、15 个 crate 的层与职责、normal/dev/build 依赖矩阵与禁止边。
- 类型/trait 唯一定义点（避免多处定义端口/事件/共享类型）。
- 工具链/MSRV、`#![forbid(unsafe_code)]`/`Spec:` 顶注、门禁脚本（`check_deps.py`/`check_docs.py`/`check_docs_impact.py`）、`xtask` 与 CI 流程。
- prompt 资产路径约定与 benchmark 的 test-only 边界。

不负责：

- 各子系统行为（见 [`kernel.md`](kernel.md)、[`threads.md`](threads.md)、[`scheduler.md`](scheduler.md)、[`persistence.md`](persistence.md)、[`models.md`](models.md)、[`tools.md`](tools.md)、[`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)、[`protocol.md`](protocol.md)）。
- 测试断言与验收策略（见 [`testing.md`](testing.md)）、切片排期（见 [`roadmap.md`](../roadmap.md)）。

## Workspace 与 crate 地图（15 个）

根 `Cargo.toml` 是虚拟 workspace（`resolver = "3"`、`edition = "2024"`、`rust-version = "1.97.1"`、`license = "Apache-2.0"`、`publish = false`，workspace lints `unsafe_code = "forbid"`、`missing_docs = "warn"`）；成员为 `crates/*` 与 `xtask`；仓库只有一份根 `Cargo.lock`。

| crate | 层 | 职责 | normal 依赖（允许集合） |
|---|---|---|---|
| `agos-domain` | L0 | 领域值类型、ID（`bot_ thr_ msg_ turn_ sub_ call_ subscription_ seg_ gat_`）、消息/内容块/Inbox（含 `ContentBlock::Special`、`SpecialBlock`/`SpecialKind`/typed payload/marker/format_version/provenance）、HookState 类型/校验、**全部**事件信封/payload（含 `thread.hook_state_updated`）、订阅契约、共享不可变 `HistorySegment`/`LogicalHistory`/`filter_history`、共享 query/TaskTag/TurnSettled 等 | `serde` |
| `agos-model` | L0 | 中性 `ModelDriver/ModelInput/ModelEvent/ModelError`/取消/确定性 Mock、静态 `SystemSection`、special block 归一化/确定性渲染/投影、`normalized_json`+`fingerprint` | `agos-domain`, `serde`, `serde_json` |
| `agos-scheduler` | L0 | 纯策略调度核心：模型槽、优先级、等待边、重试等待、队列；单线程命令循环；定义 `DispatchSink/WakeSink`；无 IO/sleep/轮询 | `agos-domain` |
| `agos-thread` | L0 | Thread 状态机/lane/inbox/turn/step/工具循环接缝/恢复/终止/共享段链历史/轻量 fork/gate/逻辑 root turn settled；定义全部端口 trait 与任务类型 | `agos-domain`, `agos-model` |
| `agos-storage` | L0 | SQLite 适配：`event_log` 唯一真相、`history_segments`、`forks`、投影表、链组合查询、恢复快照、`load_history_graph`、rebuild、段图 fail-closed 校验、全局 FIFO writer | `agos-domain`, `rusqlite` |
| `agos-runtime-host` | L0 | 进程级宿主原语：共享执行池、全局定时线程、`SchedulerHost` 驱动循环；经注入 sink 投递调度决策；不持 thread 类型 | `agos-domain`, `agos-scheduler` |
| `agos-kernel` | L1 | 薄编排：两阶段构造、注册表、facade、subscribe 接线、启动/恢复装配、端口实现（`ThreadHost/HookHost/BotThreadHost`）、hook 固定顺序注册、`ExtensionRuntime` 注册表、`wait_for_extension_idle`、retire/ephemeral 清理 | L0 全部 + `agos-bot` |
| `agos-bot` | L1 | Bot 聚合/生命周期事件、`BotDirectory` 所有权树、确定性级联与重启收敛计划、memory 模块（store/journal/render/queue/recall/collect/tidy/只读工具/prompts/fs/注入尺寸观测）与 `MemorySubsystem` | `agos-domain`, `agos-thread`, `agos-model`, `serde_json` |
| `agos-protocol` | L2 | JSON-RPC 2.0 + NDJSON 编解码、方法表、错误码；无事件 DTO | `serde`, `serde_json`, `agos-domain` |
| `agos-tools` | L2 | Tool 注册/派发/参数校验/幂等守卫/只读 ledger 端口、Job/wait/subagent 引擎与通知、waitability/工具失效注记、`ContextHook`/`LifecycleObserver`/`ExtensionRuntime` 适配；fake 仅 `test-support` feature；不接触 storage 类型/SQL | `agos-domain`, `agos-thread`, `agos-model`, `serde_json` |
| `agos-model-rig` | L2 | 唯一接触 rig-core/tokio/HTTP 的真实驱动适配（角色/缓存/推理内容渲染、错误映射、取消、共享 tokio runtime） | `agos-model`, `rig-core`, `tokio`, `reqwest`, `futures`, `serde_json`（`reqwest` 为白名单内外部依赖，当前经 rig-core `reqwest` feature 启用共享客户端） |
| `agos-server` | L2 | 产品组合根：构造 driver/tools/memory/storage 适配器并注入 kernel；UDS、EventHub、`config.toml`、v0 RPC、Internal 过滤、`thread.get` 组合历史 | `agos-kernel`, `agos-bot`, `agos-protocol`, `agos-tools`, `agos-model-rig`, `agos-storage`, `agos-domain`, `agos-model`, `agos-thread`, `agos-scheduler`, `agos-runtime-host`, `serde`, `serde_json`, `toml` |
| `agos-cli` | L2 | lib=client（连接/请求/订阅/快照对账）、bin=CLI `agos` | `agos-protocol`, `agos-domain`, `serde`, `serde_json` |
| `agos-testkit` | L2 测试 | dev-only 夹具：临时 home、mock 脚本、fake server、wait helper | `agos-protocol`, `serde_json`；仅可出现在 `[dev-dependencies]` |
| `agos-memory-bench` | L2 测试 | test-only、`publish = false`：80 例 runner、scripted/live driver、no/naive/oracle/real、LLM judge、非评分注入尺寸观测字段 | `agos-kernel`, `agos-model`, `agos-model-rig`, `agos-tools`, `agos-storage`, `agos-thread`, `agos-domain`, `agos-bot`, `agos-runtime-host`, `serde`, `serde_json` |

- 各 crate 只声明实际需要的允许子集（`agos-memory-bench` 显式 `publish = false`、仅作第二测试组合根，不经 UDS/config；`agos-model-rig` 正常依赖仅 `agos-model` + 白名单内 `rig-core`/`tokio`/`futures`/`serde_json`，`reqwest` 由 rig-core `reqwest` feature 启用并保留为白名单外部依赖；其他 crate 禁止 rig-core/tokio/reqwest/futures）；后续切片按矩阵补依赖，绝不超出允许集合。`agos-domain` 的 `[dev-dependencies]` 仅额外允许 `serde_json`（tests/ wire 形状断言）；`agos-kernel` dev 额外允许 `agos-tools`（`test-support`）；`agos-server` dev 额外允许 `agos-tools`（`test-support` fakes）、`agos-cli`（client e2e）与 `agos-testkit`（L2 dev-only，normal 不依赖 cli/kernel 反向）；`agos-cli` dev 允许 `agos-testkit`；其余 crate dev 仅允许 `agos-testkit`，`agos-model-rig` dev/build 不额外放行外部重依赖。`agos-tools` 的 `test-support` feature 不增加依赖，仅编译测试 fake。
- 每个 crate `src/lib.rs`/`src/main.rs` 顶部：`#![forbid(unsafe_code)]` + `//! Spec: docs/architecture/<归属>.md` + 简短模块占位；bin crate 仅占位；`agos-bot` 保留 `memory/` 目录与子模块占位。
- prompt 资产位于 `crates/agos-bot/src/memory/prompts/`；`bench/memory/**` 是冻结的测试资产（80 例/schema/coverage/README/SUMMARY 同步规则见 [`testing.md`](testing.md)），不属于构建或产品运行路径。

## 依赖方向与禁止边

```text
L2: server ─▶ kernel, bot, tools, model-rig, protocol, storage, domain, model,
         thread, scheduler, runtime-host, serde, serde_json, toml
    cli ─▶ protocol, domain, serde, serde_json   testkit ─▶ protocol, serde_json（仅 dev-deps）
    memory-bench ─▶ kernel, model, model-rig, tools, storage, thread, domain, bot, runtime-host（+ serde/serde_json）
L1: kernel ─▶ domain, model, scheduler, thread, storage, runtime-host, bot
    bot ─▶ domain, thread, model, serde_json（不依赖 kernel/storage/tools/scheduler）
L0: thread ─▶ domain, model            （不依赖 scheduler/storage/runtime-host/上层）
    runtime-host ─▶ domain, scheduler  （不依赖 thread；经 sink 投递）
    storage ─▶ domain    scheduler ─▶ domain + std    model ─▶ domain
```

禁止边（`scripts/check_deps.py` 强制，normal/dev/build 分开校验）：

- L0/L1（normal）不依赖任何 L2；`agos-thread` 不依赖 scheduler/storage/bot；`storage ↔ thread` 双向零依赖；`scheduler` 仅 domain+std。
- `kernel` normal 仅 L0+bot，源码禁止 import `agos_tools`/`agos_model_rig`/protocol 及任何 memory 术语；`bot` 仅 `memory/fs.rs` 可用 `std::fs`。
- `cli` 不依赖 kernel；`server` 不依赖 cli；`testkit` 仅可出现在 `[dev-dependencies]`。
- `agos-memory-bench` 声明 `publish = false`；任何产品 crate 不得依赖它；仅 `server`（产品）与 `memory-bench`（测试例外）可依赖 `model-rig`。
- 产品源码与 prompt 资产禁止引用 `bench/memory`、`oracle_memory`、case ID、评分字段（`manual_rubric`/`must_include` 等，防作弊 grep）。
- 常驻旧概念禁词表由 `scripts/check_deps.py` 维护，命中任何被删除旧概念的术语即 error；允许清单机制可登记文件名/glob + 词 + 理由放行合法用例（如 checker 自身定义、通用词合法使用）。

## 类型/trait 唯一定义点

| 类型 / trait | 归属 crate | 说明 |
|---|---|---|
| 事件信封/`ThreadEventBatch`/`BotEventBatch`/`SegmentMeta`/全部 payload、ID、`TaskTag`、`JobSnapshot`、`TurnSettled`、`RootTurnKey`、`HistoryQuery/HistoryPage/HistorySnapshot`、`ThreadRestoreInput`、`HistorySegmentDto`、`HistorySegment`、`LogicalHistory`、`filter_history` | `agos-domain` | 纯数据/纯函数；storage 产 DTO、kernel 转 `Arc` 段 |
| `ContentBlock::Special`/`SpecialBlock`/`SpecialKind`/typed payload、`ContentBlock`/`Message`/`MessageSource`/`Provenance` | `agos-domain` | canonical special block 唯一定义点；单消息一块/不可混合/非 assistant/客户端不可发送约束由 domain 校验与 codec 执行 |
| `ModelDriver/ModelInput/ModelEvent/SystemSection`、special block 归一化/渲染 helper、`normalized_json`/`fingerprint`（及 `ModelError`/取消） | `agos-model` | rig 适配与 thread 消费；静态 `SystemSection` 是请求级静态 system 前缀（唯一前导 system、不写历史）；special block 是 canonical 历史消息，随消息投影与指纹；二者严格区分 |
| `DispatchSink/WakeSink/DispatchDecision` | `agos-scheduler` | 参数仅 domain `ThreadId`；kernel 注入 lane 路由闭包 |
| `ThreadOrigin`（user/automated） | `agos-domain` | `thread.created` payload、`TurnSettled` 与 storage `threads.origin` 的通用显式线程来源；创建后不可变 |
| `ThreadHost`、`HookHost`、`HistorySource`、`HistorySourceError`、`ContextHook`（含只读 `system_sections` 静态段端口、`initial_hook_state` 与只读 special block/状态更新 proposal 端口）、`ToolSource`、`LifecycleObserver`、`PreResponseGate`、`ExtensionRuntime`、`ToolSpec`、`ToolPolicy`、`TaskSpec`、`ForkOptions`、`ForkPoint`（含源 Thread-scope HookState）、`TaskContext`、`PreResponseCtx`、`GateDecision/GateOutcome`、`IdleStatus`、`TimerKey/TimerGuard`、`DeadlineToken`、`TOOL_PERMISSION_MARKER`/`tool_permission_note`/`permission_denied_message` | `agos-thread` | kernel 实现/注册；bot/tools 消费；hook 只读、lane 校验追加 special block 并同批写 HookState；thread 源码零 memory/remember/recall/tidy 术语或标识符（含 CamelCase/子串；HookState key 由扩展提供；`check_deps.py` 对 agos-thread 做大小写不敏感全词/标识符扫描） |
| `BotThreadHost`（`close_thread`） | `agos-bot`（消费方定义） | kernel 实现 |
| `MemoryConfig/MemorySubsystem` | `agos-bot` | server/bench 构造；值与校验唯一定义在 bot（含 `MemoryChangeBlock` 阈值/记忆 revision/变更历史 API 与 special block payload 构造） |
| `ContextSize/ContextSizeStats/TurnContextStats/ContextMetrics/ContextMetricsSnapshot` | `agos-bot`（`memory::render`） | 注入尺寸观测唯一出处；per-request sent、per-root-turn rendered 与 system_prompt 分开；测试/bench 只经公开 API 与 `MemorySubsystem::context_metrics()` 读取 |

- kernel 不定义任何端口 trait；bot/tools 不依赖 kernel（依赖倒置经 trait 对象注入）。
- 事件全部定义在 domain；扩展构造只依赖 ports；模块入口注释 `Spec: docs/architecture/<归属>.md`。

## 工具链与门禁

- **工具链**：`rust-version = "1.97.1"`（MSRV）；`rust-toolchain.toml` 与主 CI pin Rust 1.101.0；CI 另有 MSRV job 运行 `cargo +1.97.1 check --workspace --locked`；`cargo-deny` 非阻塞；每个 crate 保留 `#![forbid(unsafe_code)]`（CI 检查）。
- **单文件行数上限**：任何源码/测试/脚本文件（`crates/**`、`xtask/**` 的 `.rs` 与 `scripts/**` 的 `.py`，含 tests/生成代码；排除 `target/` 与 `bench/` 资产）硬上限 **2000 行**；`scripts/check_deps.py` 扫描任一文件超限即 error，`--self-test` 覆盖 2000 行边界正例与 2001 行负例，允许清单默认空且不得放行超限文件。
- **`scripts/check_deps.py`**（`--self-test` 负例自测）：
  - 顶部声明式 LAYERS/依赖矩阵；用 `cargo metadata --no-deps` 解析真实 manifest，normal/dev/build 分开比对；`agos-model-rig` 外部依赖白名单仅作用于该 crate 的 normal 依赖（dev/build 仍仅允许 `agos-testkit`）；反向检查 model-rig/testkit/bench 使用方（仅 `agos-server` 与 `agos-memory-bench` 可依赖 model-rig）与 `publish = false`。
  - 单文件行数门禁按上述 2000 行上限扫描 crates/xtask/scripts（与源码禁词/防作弊检查同一次运行）。
  - 分 crate 源码禁词（`src/` 与 `tests/` 同规则）：`agos-thread` 禁 memory 术语/具体工具名；`agos-scheduler` 禁 IO/sleep/线程等；`agos-kernel` 禁 `agos_tools`/`agos_model_rig`/protocol import 与 memory 术语；`agos-bot` 仅 `memory/fs.rs` 允许 `std::fs`。
  - 防作弊 grep 覆盖产品源码与 prompt/非 `.rs` 资产；常驻旧概念禁词全仓（docs + crates + README/AGENTS）零残留；允许清单登记理由。
  - `--self-test` 构造违规依赖/禁词/防作弊/允许清单样例，违规必须报 error、合法样例必须通过。
- **`scripts/check_docs.py`**：检查地图/链接/状态行/必填章节/INV 定义唯一与引用/Q 存在/行数（>200 warning、>240 error）；不做决策记录校验；`--strict` 额外报告未引用 INV（warning；v0 验收清零）。
- **`scripts/check_docs_impact.py --base <ref>`**：产品代码（`crates/**/*.rs`）变更未伴随 `docs/` 变更时，要求提交正文含 `Docs-Impact: none - <理由>`。
- **`cargo xtask check`**（`xtask` 工具 crate，无业务依赖）：顺序执行 docs → deps（含 `--self-test`）→ `cargo fmt --check` → `cargo clippy --workspace --all-targets -- -D warnings` → `cargo test --workspace`；另保留 `check-docs`/`check-deps` 子命令最小实现。
- CI `.github/workflows/ci.yml` 同步上述步骤与 MSRV job（见 [`testing.md`](testing.md) 的命令清单）。

## 约束

本文件不定义新的 `INV-*` 前缀；工程边界规则由 `scripts/check_deps.py` 与 CI 强制，行为约束引用对应归属文档：

- kernel 依赖与源码边界见 `INV-KER-1`；两阶段构造见 `INV-KER-2`；hook 顺序见 `INV-KER-3`；单一 owner 见 `INV-KER-4`（[`kernel.md`](kernel.md)）。
- 事件/存储分层见 `INV-DOM-*`、`INV-PERS-*`（[`persistence.md`](persistence.md)）；Thread 端口与共享段见 `INV-HIST-*`、`INV-THR-*`（[`threads.md`](threads.md)）。
- 修改依赖矩阵必须同时修改 `scripts/check_deps.py` 并更新本文件，门禁通过后才可提交。

## 实现入口

- 根 `Cargo.toml`、`crates/*/Cargo.toml`、`crates/*/src/{lib,main}.rs`；`xtask/src/main.rs`（`Spec: docs/architecture/repository.md`）。
- `scripts/check_deps.py`、`scripts/check_docs.py`、`scripts/check_docs_impact.py`；`.github/workflows/ci.yml`。
- 业务实现按 roadmap S1–S8 落地：`agos-tools` S6a 完整库面、`agos-model-rig` S5b2 离线真实适配；S6b 已落地 `agos-server` 产品组合根/UDS/EventHub/config/v0 RPC、`agos-cli` client/CLI、`agos-testkit` 夹具与 S6 e2e；bench runner 与 S7 live 评测留后续切片；S8 在 domain/model/model-rig/thread/tools/bot/kernel/server/storage/protocol/bench 落地 special block 表示/投影/追加边界/过滤/schema/协议/缓存与 bench 适配（`bench/memory/**` 冻结），实现收尾在 `scripts/check_deps.py` 补已删除旧机制禁词与 bench 扫描。`test-support` 仅编译 `fakes` 模块、不增加依赖。

## 待定问题

无。
