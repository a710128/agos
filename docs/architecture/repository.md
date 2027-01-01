# 仓库布局与 Crate 边界

状态：accepted（2026-12-29）

## 范围

负责：仓库目录与 Cargo workspace 结构、crate 划分与依赖方向、分阶段创建与拆分顺序（WP-S1..S7）、测试与源码布局约定、manifest 守卫要求。

不负责：各子系统的行为与接口（分别见 `kernel.md`、`protocol.md`、`persistence.md`、`models.md`、`tools.md`、`scheduler.md`、`memory-store.md`、`memory-retrieval.md`、`threads.md`）；通用编码与提交规范（见 `AGENTS.md`）；文档维护与决策分流（见 [`../README.md`](../README.md)）；里程碑范围（见 [`../roadmap.md`](../roadmap.md)）。

## Workspace 根

- 仓库根是**虚拟 Cargo workspace**：根 `Cargo.toml` 只声明 workspace，`members = ["crates/*", "xtask"]`，整个仓库只有一份 `Cargo.lock`。
- 根目录工具文件：`rust-toolchain.toml`、`rustfmt.toml`、`clippy.toml`、`deny.toml`、`.cargo/config.toml`、`.gitignore`、`README.md`、`SECURITY.md`、`AGENTS.md`。
- 根目录目录：`docs/`、`scripts/`、`xtask/`、`examples/`、`bench/`、`.github/`、`crates/`。
- `bench/memory/` 是仅测试用的 memory 评测数据（不参与构建/运行）；评测 runner 是 L2/test-only benchmark crate `crates/agos-memory-bench`（`publish = false`，不属于产品构建/运行路径，不进入产品默认依赖）；用例契约、评测原则（含读写阈值）与运行说明见 [`bench/memory/README.md`](../../bench/memory/README.md)。
- 运行数据与配置目录位于仓库之外，不提交进仓库；路径约定见 [`kernel.md`](kernel.md) 的「运行目录与配置」。

## L0/L1/L2 分层

- **L0 纯能力库**：`agos-domain`、`agos-model`、`agos-scheduler`、`agos-thread`、`agos-storage`。只含纯数据类型、中性 trait/策略与 Thread 状态机/订阅/持久化能力；不包含进程级宿主线程、全局时间线程、共享执行池、注册表等运行时宿主；L0 不得依赖 L1/L2 crate。
- **L1 运行时外壳**：`agos-kernel` 与 `agos-bot`。`agos-kernel` 负责 façade、Bot/Thread 注册表、运行时宿主（`SchedulerHost`、全局唯一时间事件触发线程、共享执行池、subscribe 接线、启动恢复装配）、通用 `HookHost`/只读 ledger 端口与 Bot 编排外壳；normal 依赖仅 L0（domain/model/scheduler/thread/storage）+ `agos-bot`，不得依赖 `agos-tools`/`agos-model-rig`/server/client/cli/protocol/rig/tokio/UDS/供应商 SDK。`agos-bot` 负责 Bot 生命周期/所有权/级联与 M3 memory hooks，依赖 L0；`agos-thread` 不依赖 `agos-bot`，仅 `agos-kernel` 依赖 `agos-bot`。
- **L2 应用/扩展与组合根**：`agos-server`（UDS/协议传输 + 薄组合根）、`agos-protocol`、`agos-client`、`agos-cli`、`agos-tools`、`agos-model-rig`、plugins、`agos-testkit`（仅测试）、`agos-memory-bench`（L2/test-only benchmark crate，仅测试的 memory 评测 runner，不属于产品构建/运行路径）。组合根构造具体扩展实现（`agos-tools` hooks、`agos-model-rig` `ModelDriver`/驱动配置）、只读存储适配器与 Mock/Rig 驱动，经 kernel 公开 builder/注册 API 注入；L0/L1 禁止反向依赖任何 L2 具体 crate。`agos-tools` 只依赖 L0（domain/thread/scheduler/model/serde_json），不依赖 kernel/storage/bot/server/protocol/rig/tokio；fake 仍仅 `test-support` 且生产默认不编译。`agos-memory-bench` 直接引用真实 kernel/Thread 并通过公开 hook/驱动注入 API 组合测试基线、确定性 world 工具与真实 `agos-model-rig` eval 驱动；它不属于产品 crate，不受产品 crate 的 `INV-REPO` 依赖白名单限制（可按测试需要依赖 kernel/model-rig/tools（含 `test-support`）等），但仍禁止任何产品 crate 依赖它、`publish = false` 且不得进入产品默认依赖。
- **边界归属**：HookHost 由 kernel 实现，tools 不接触 storage；kernel 的只读 ledger 适配只保留通用 `HookLedgerSource` 委托与 opaque `HookLedgerRow`，具体 Job/工具 ledger 序列化属于 L2 适配器；M3 memory hooks 在 `agos-bot`（L1）落地并经 kernel 注入，上下文压缩仍遵守 TODO(M-compaction) 契约；`agos-model-rig` 仅在 L2 适配器实现并由 `agos-server` 注入。

## Crate 布局

v0 目标布局如下；创建阶段指该 crate 首次落地里程碑（M2 的 WP 见「拆分阶段」），未到阶段不得提前创建空 crate。`agos-memory`、`agos-thread-api` 不创建；真实驱动统一为 `agos-model-rig`，不保留旧驱动计划别名或兼容层。

| Crate | 层 | 职责 | 创建阶段 |
|---|---|---|---|
| `agos-domain` | L0 | 纯领域类型（Bot/Thread/Message/ContentBlock/InboxItem/ToolCallId 等）与**全部共享 subscribe 事件类型**（事件 payload、信封、事件 kind、订阅契约类型）；无 I/O、无 SQL、无协议 wire、无校验/投影逻辑 | M1 |
| `agos-model` | L0 | 中性 `ModelDriver` trait、`ModelInput`、流式事件、中性 `ModelError`、取消令牌、纯投影 helper、确定性 Mock 驱动 | M1 |
| `agos-scheduler` | L0 | 纯策略库：队列、槽位许可、优先级与继承、全局重试等待、确定性指标；`SchedulerApi` trait 与命令/结果类型 | M2（WP-S2 加 `SchedulerApi`） |
| `agos-thread` | L0 | Thread 类/状态机/canonical inbox 与消息/turn/step/恢复、per-thread 串行 lane、统一 subscribe 事件源、hook 注册与调用点、通用工具调用与 waitability 抽象、通用 `ExtensionRuntime`/`HookLedgerSource` 端口 | M2（WP-S2） |
| `agos-storage` | L0 | SQLite WAL、迁移、事件信封落库 schema、严格校验与投影、storage 内部落库全局 `seq`（非 domain 信封字段，用于排序/查询/投影重建；不保存/分配/合成事件级或线程级实时序号，也不将其用于幂等键/恢复输入）、投影/查询/重建、按 Thread 恢复快照读取；只做持久化，不做业务决策 | M1 |
| `agos-kernel` | L1 | 运行时外壳：facade、注册表、SchedulerHost/全局定时线程/共享执行池、subscribe 接线、启动恢复装配、通用 HookHost/只读 ledger 与 extension runtime 端口、注入 hooks 固定顺序注册、Bot 端口与注册表/调度清理接线（Bot 所有权/级联计划与顺序归 `agos-bot`） | M1 |
| `agos-bot` | L1 | Bot 聚合与多 Thread 所有权/级联编排（已落地）；`memory` 模块边界占位（M3 文件式记忆存储、检索、维护与 hooks），与 `agos-thread` 平级 | M2 最小包（WP-S5 已落地）；M3 memory |
| `agos-server` | L2 | `agos-server` 二进制；UDS 监听、配置与启动、薄组合根：构造并注入 `agos-tools` hooks/runtime、storage 只读适配器与 `agos-model`/`agos-model-rig` `ModelDriver` | M1 |
| `agos-protocol` | L2 | JSON-RPC 2.0 DTO 与 NDJSON 编解码；独立 wire DTO 与 domain 显式互转 | M1 |
| `agos-client` | L2 | 客户端协议实现 | M1 |
| `agos-cli` | L2 | `agos` 二进制，只依赖 `agos-client` | M1 |
| `agos-tools` | L2 | Thread 工具扩展包（已落地）：工具注册/执行端口、等待与 Job 运行时、background/wait/subagent 编排、fake 测试支持（`test-support` feature，生产默认不编译/不暴露）、M4 真实执行器与 MCP 接线 | M2（WP-S4，已落地） |
| `agos-model-rig` | L2 | 唯一接触 `rig-core`/HTTP/`tokio` 的 ModelDriver 适配器：中性内部类型与 rig 类型转换/投影、流归一化、错误映射、取消 | M2 拆分（WP-S6，已落地）；M4 启用真实 provider 配置与联调 |
| `agos-testkit` | L2/测试 | 测试专用辅助与固定测试夹具，`publish = false` | M1 |
| `agos-memory-bench` | L2/测试 | 仅测试用 memory 评测 runner 二进制 `agos-memory-bench`：每 case 隔离临时 home 驱动真实 kernel/Thread，经公开 hook 边界提供 NoMemory/NaiveMemory/OracleMemory 测试基线（`real` 在 M3 前明确报错）、确定性 world fake 工具、仅评测轮调用真实 `agos-model-rig` 驱动与黑盒输出判定/JSON+Markdown 报告；`publish = false` | M2 后测试基础设施 |
| `agos-mcp` | L2 | MCP client 与 MCP wire 类型隔离；实现 `agos-tools` 执行器端口 | M4 |
| `agos-mcp-adapter` | L2 | 未来薄 MCP server 适配器，只依赖客户端 | 后续 |
| `xtask` | 工具 | 包装仓库校验与开发任务；`scripts/check_docs.py` 仍是文档校验权威 | M1 |

## 依赖方向

- `agos-domain`（L0）：只依赖 `serde`；承载领域值类型与全部共享 subscribe 事件 payload/信封/订阅契约类型；不得依赖 I/O、`tokio`、存储引擎、协议 wire 类型、供应商 SDK、任何 L1/L2 crate 或 `agos-thread`/`agos-storage`。事件校验、SQL schema 与投影属于 `agos-storage`。
- `agos-model`（L0）：只允许依赖 `agos-domain` 与纯 `serde`/`serde_json`；不得依赖 L1/L2 crate、供应商 SDK、HTTP client、存储/协议/Server crate 或 `tokio`，不包含供应商协议/wire 类型。
- `agos-scheduler`（L0）：**纯策略库**，只依赖 `agos-domain` 与 `std`；`SchedulerApi` 及命令/结果类型定义于此；禁止 I/O、线程创建、sleep、真实定时器、存储/模型/工具调用，不依赖 `agos-thread` 或任何 L1/L2 crate。调度核心单线程命令循环由 kernel 宿主线程驱动，规则见 [`scheduler.md`](scheduler.md)。
- `agos-thread`（L0）：只依赖 `agos-domain`、`agos-model`、`agos-scheduler`、`serde`/`serde_json`（工具输入 schema）；**直接依赖 `agos-scheduler` 的 `SchedulerApi`**；不得依赖 `agos-storage`、`agos-bot`、`agos-tools`、`agos-kernel`、`agos-server`、`agos-protocol`、`rusqlite`、`rig-core`、`tokio` 或任何 L1/L2 crate。不包含具体工具名/Job/memory/供应商投影/SQL。
- `agos-storage`（L0）：只依赖 `agos-domain`、`serde`、`serde_json`、`rusqlite`；**不得依赖 `agos-thread`、`agos-thread-api`、`agos-bot`、`agos-tools`、`agos-kernel`、`agos-model`、`agos-scheduler`、`rig-core`、`tokio` 或任何 L1/L2 crate**。与 `agos-thread` 双向零依赖；通过实现 `agos-domain` 的订阅契约接收事件、通过 storage 自有只读 DTO 提供恢复数据。
- `agos-bot`（L1）：与 `agos-thread` 平级，**允许 `agos-bot -> agos-thread` 单向**（Bot 管理多个 Thread、调用 Thread 方法、注入 memory hooks）；依赖白名单为 `agos-domain`、`agos-thread`、`agos-model` 与 `serde_json`；不得依赖 `agos-storage`、`agos-tools`、`agos-scheduler`、`agos-kernel`、`agos-server`、`agos-protocol`、`rusqlite`、`rig-core`、`tokio` 或任何 L2 crate；仅 `agos-kernel` 可依赖 `agos-bot`，`agos-thread` 禁止依赖 `agos-bot` 或 memory 术语。memory 实现在 `agos-bot` 包内；M2 最小包已落地（Bot 生命周期、Thread 所有权树、确定性级联与恢复收敛计划），`memory` 模块仅保留 M3 边界占位（不创建 `agos-memory`、不提供 M2 记忆文件读写/工具/命名空间访问），kernel 只经注入端口薄接线。
- `agos-kernel`（L1）：normal 依赖白名单仅 `agos-domain`、`agos-model`、`agos-scheduler`、`agos-thread`、`agos-storage` 与 `agos-bot`；不得依赖 `agos-tools`、`agos-model-rig`、`agos-server`、`agos-client`、`agos-cli`、`agos-protocol`、UDS、CLI、供应商 SDK、`rig-core` 或 `tokio`；只做 L1 运行时外壳（facade/注册表/宿主线程/定时线程/执行池/subscribe 接线/恢复装配/通用 HookHost/只读 ledger 与 extension runtime 端口/Bot 编排接线），不承载 Thread 状态机、工具/Job 语义、记忆逻辑或调度策略。`agos-tools` 仅在 `[dev-dependencies]` 以 `test-support` 供 kernel 集成测试构造并注入 hooks，不进入产品依赖。
- `agos-tools`（L2）：**允许 `agos-tools -> agos-thread` 单向**（L0）；只依赖 `agos-domain`、`agos-thread`、`agos-scheduler`、`agos-model`、`serde_json`；不得依赖 `agos-storage`、`agos-kernel`、`agos-bot`、`agos-server`、`agos-protocol`、`agos-client`、`agos-cli`、`rig-core`、`tokio` 或任何 L1/其他 L2 具体 crate。通过 hook/端口注入 Thread，不写 Thread 状态、不接触 storage、不执行 I/O/OS 线程/真实时钟；模块为 `tools/`、`jobs/`、`wait/`、`subagent/`、`fake/`（`test-support` only）与 `mcp/`（M4 预留）。
- `agos-model-rig`（L2）：**唯一允许依赖 `rig-core`、HTTP client 与 `tokio` 的 crate**；实现 `ModelDriver`，workspace 内只依赖 `agos-model`（L0），外部依赖限于 rig-core/HTTP/tokio 等实现 rig 所需 crate；不得依赖 `agos-kernel`/`agos-bot`/`agos-tools`/`agos-storage`/`agos-thread`/`agos-scheduler` 等内核或扩展 crate；产品 crate 中仅 `agos-server` 组合根依赖它；test-only benchmark crate `agos-memory-bench` 作为测试工具例外可直接依赖 `agos-model-rig`，不进入产品运行依赖，并由调用方构造注入 kernel 公开 API。
- `agos-server`（L2）：薄组合根，不承载内核业务语义；normal 依赖可含 `agos-domain`、`agos-kernel`、`agos-model`、`agos-model-rig`、`agos-protocol`、`agos-storage`、`agos-tools`、`serde`/`serde_json`/`toml`；不得依赖 `agos-client`/`agos-cli`（正常依赖），也不得直接依赖 `rig-core`/`tokio`/HTTP crate（只经 `agos-model-rig`）；生产默认 `agos-tools` 不启用 `test-support`，工具注册表为空且不编译 fake。组合根负责通过 `agos-model-rig` 构造 Mock/Rig 驱动、`agos-tools` hooks/runtime 与 storage 只读适配器并经 kernel 公开 builder/注册 API 注入；M2 默认 Mock，真实 provider 配置键与网络联调属 M4。
- `agos-protocol`（L2）：只依赖 `serde`、`serde_json` 与纯 domain 转换；wire DTO 与 domain 类型分离并显式转换；不依赖 `tokio`、UDS、Server、存储引擎或供应商 SDK。
- `agos-client`（L2）：只依赖 `agos-protocol`，不依赖 `agos-kernel` 或内核内部 crate；`agos-cli` 只依赖 `agos-client`。
- `agos-mcp`（L2）：隔离 MCP wire 类型，不泄漏到内核对象模型；只依赖独立协议依赖与 `agos-tools` 执行器端口，不依赖 kernel/thread 内部类型。
- `agos-testkit`（L2/测试）：test-only 辅助 crate，只依赖 `agos-protocol` 与 `serde_json`；只能出现在 `[dev-dependencies]`。
- `agos-memory-bench`（L2/test-only benchmark）：test-only 评测 runner 二进制，`publish = false`，不属于产品构建/运行路径，不进入产品默认依赖；**不受产品 crate 的 `INV-REPO` 依赖白名单限制**（可按测试需要依赖 `agos-kernel`/`agos-model-rig`/`agos-tools`（含 `test-support` 如需）/`agos-storage`/`agos-thread`/`agos-domain`/`serde_json` 等），但禁止任何产品 crate 依赖它；只通过 kernel 公开 hook/注册/驱动注入 API 组合，不修改产品 memory/Thread 行为。当前实现使用 `agos-tools` 普通运行时（不启用 `test-support`/fake）。
- 所有内部 crate 设置 `publish = false`；每个 crate 启用 `#![forbid(unsafe_code)]`，顶部文档注释以 `Spec: docs/architecture/<file>.md` 指向归属规范。
- **manifest 守卫要求**（`crates/agos-domain/tests/manifest.rs` 断言，区分 normal 与 dev 依赖，禁止把 dev-only 混淆为产品依赖）：按本节白名单检查各**产品 crate** 的 `[dependencies]`/`[dev-dependencies]`/`[build-dependencies]`（test-only benchmark crate `agos-memory-bench` 单独按 benchmark 守卫断言，不受产品白名单限制）；断言 L0 五个 crate 均不依赖任何 L1/L2 crate；`agos-domain` 仅 `serde`；`agos-model` 仅 `agos-domain`/`serde`/`serde_json`；`agos-scheduler` 仅 `agos-domain`+`std` 且不出现 `agos-thread`；`agos-thread` 仅 `agos-domain`/`agos-model`/`agos-scheduler`/`serde`/`serde_json`；`agos-storage` 仅 `agos-domain`/`serde`/`serde_json`/`rusqlite`；`agos-bot` 仅 `agos-domain`/`agos-thread`/`agos-model`/`serde_json`（不得含 storage/tools/scheduler/kernel/server/protocol/rusqlite/rig-core/tokio），且仅 `agos-kernel` 可出现 `agos-bot` 依赖（`agos-thread` 不得依赖 `agos-bot`）；`agos-tools` 仅 `agos-domain`/`agos-thread`/`agos-scheduler`/`agos-model`/`serde_json`，不依赖 storage/kernel/bot/server/protocol/rusqlite/rig-core/tokio，且 fake 仅在 `test-support` feature 编译（`[features] default = []`，生产依赖不启用）；`agos-kernel` normal 仅 L0+`agos-bot`（不得出现 `agos-tools`/`agos-model-rig`/server/client/cli/protocol/rig-core/tokio/UDS/供应商 SDK），`[dev-dependencies]` 可含 `agos-tools` 且必须启用 `test-support`（仅测试夹具注入 hooks）；kernel 源码禁止 import `agos_tools`/`agos_model_rig`/server/client/protocol；`agos-server` normal 白名单允许 kernel/protocol/tools/model/domain/storage/`agos-model-rig` 等，不得依赖 client/cli，也不得直接依赖 rig-core/tokio/HTTP（只经 `agos-model-rig`），`agos-tools` 正常依赖不得启用 `test-support`（仅 `[dev-dependencies]` 可为 server 测试启用 test-support 以注入测试 runtime）；`agos-model-rig` 是唯一可出现 `rig-core`/`tokio`/HTTP 的 crate，workspace 内只依赖 `agos-model`、产品 crate 中仅 `agos-server` 与 test-only benchmark crate `agos-memory-bench`（测试工具例外）可依赖它，且 `agos-memory-bench` 不得被任何产品/其他 crate 依赖；`agos-memory-bench` 单独断言 `publish = false`、任何其他 crate 不得依赖它、当前 `agos-tools` 依赖不启用 `test-support`/fake；`agos-client` 仅 `agos-protocol`、`agos-cli` 仅 `agos-client`、`agos-testkit` 仅 dev；kernel/tools 等其他 crate 均不得出现 `rig-core`/`tokio`/`http`/UDS/供应商 SDK。

## 拆分阶段

M2 拆分按 WP 独立提交、可回归（范围与里程碑见 [`../roadmap.md`](../roadmap.md)）：

- **WP-S1（docs-only）**：冻结本文与各归属规范、ADR-0016..0021；不改代码/Cargo/脚本。
- **WP-S2**：新建 `agos-thread`，抽 Thread 状态/恢复/事件源/hook/串行 lane；接入 `SchedulerApi` 直连与统一 `subscribe` 骨架；kernel 保留 facade、注册表、宿主/定时线程、执行池与 subscribe 接线；manifest 守卫落地。
- **WP-S3（已落地）**：`agos-storage` 纯化，业务选主逻辑迁往 Thread/hooks；storage 只保留 schema/校验/事件追加/投影/查询/rebuild 与恢复读取，不提供业务写方法或同步事务/回滚 API；storage 测试为事件层持久化不变量测试。
- **WP-S4（已落地）**：新建 `agos-tools`，迁出具体工具/Job/wait/subagent/fake 与执行端口；Thread 只留通用抽象与 hooks；kernel 去掉旧 `tools.rs`/`fake.rs` 临时适配。
- **WP-S5（已落地）**：新建最小 `agos-bot`（Bot 生命周期、Thread 所有权与级联编排、恢复所有权重建/收敛计划）；为 M3 memory 模块与 hooks 留边界（M3 前不实现文件式记忆行为）。
- **WP-S5b（已落地）**：确立 L0/L1/L2 分层与 ADR-0026；kernel 收敛为 L1 运行时外壳（normal 依赖仅 L0+`agos-bot`，移除 `agos-tools` 与 `tools_host` 工具存储适配，新增通用 `ExtensionRuntime`/`HookLedgerSource` 端口与公开 hooks/extension/ledger 注入 builder）；`agos-server` 作为 L2 组合根构造 `agos-tools` runtime/hooks、storage 只读适配器与驱动并经公开 API 注入；manifest 守卫区分 normal/dev；kernel 集成测试改用 dev-dependency `agos-tools/test-support` 注入夹具。
- **WP-S6（已落地）**：扩展 `agos-model`（`ModelInput`、中性 `ModelError`、取消、纯投影 helper），新建 L2 `agos-model-rig`（workspace 内仅依赖 `agos-model`，不得依赖 kernel/bot/tools 等），由 `agos-server` 组合根构造并注入；根 `Cargo.toml` `rust-version` 升至 1.97.1（本地/CI 1.101.0 验证；见 [`models.md`](models.md)）。
- **WP4（已落地）**：协议/client/CLI 的完整 M2 方法表面（bot.delete、thread terminate/delete/interrupt/background/inbox、inbox cancel/steer/queue、scheduler.metrics、必填 status/item_type 与 tool blocks 等 DTO）及 server volatile 实时订阅/快照对账接线已落地，经 L1 kernel facade 路由且不违背 L0/L1/L2 依赖方向。
- **WP-S7（已完成）**：M2 收口回归与最终清理；全仓删除旧方案过渡残留/旧测试名，补齐 server socket 层 background/优先级/子线程级联、model-rig 错误边界与 storage 适配器一致性回归，更新 CI 1.101.0 主检查 + MSRV 1.97.1 `cargo check --workspace --locked` 非阻塞 cargo-deny 守卫，完成 docs strict 审阅与 M2 验收。M2 基线冻结，后续为 M3 memory 与 M4 真实工具/MCP/provider。

## 布局与测试约定

- 单元测试内联在源文件 `#[cfg(test)]` 模块中；crate 级集成测试放在各 crate `tests/`；端到端测试放在 server/cli 测试中。
- 共享测试夹具固定在 `agos-testkit`（作为 test-only `dev-dependencies` 使用，不进入产品运行依赖），测试不依赖仓库外或本机可变文件。
- 默认测试必须确定性运行并使用 Mock 驱动；真实模型与真实 MCP 测试必须显式门控，默认不执行；文件式记忆测试使用临时 home 目录，不读写用户真实 profile。
- 数据库迁移文件只能放在 `agos-storage/migrations/`；记忆文件只能由 `agos-bot` 的 memory 模块管理。
- 代码审查清单（调度核心无 I/O 阻塞）：`agos-scheduler` 源码与命令处理路径禁止 SQLite/文件/网络/存储查询/ModelDriver/工具执行/真实时钟等待/sleep/线程创建/阻塞锁/阻塞通道；空闲时仅阻塞等待内核事件队列；真实等待超时/重试到期由 kernel 全局唯一时间事件触发线程到点投递；所有 I/O 与工作线程等待留在 kernel/工作线程；违反视为架构缺口。
- 代码审查清单（旧方案遗留清理）：修改契约或实现时同步审查并删除旧方案不再需要的字段、约束、序号、幂等键、接口参数、文档规则与测试断言（例如事件级/线程级实时序号与 fork 源序号字段/列/索引/恢复续接、旧 storage 序号幂等键、cursor/after_seq/replay_complete 旧订阅表面、响应前提交/失败回滚/跨 Thread 单事务/全局 seq 断言），不保留只为旧方案服务的兼容层或耦合结构。

## 约束

- **INV-REPO-1**：仓库只有一个虚拟 Cargo workspace 与一份 `Cargo.lock`，成员只能是 `crates/*` 与 `xtask`，不得建立嵌套独立 workspace 或第二份锁文件。
- **INV-REPO-2**：`agos-domain` 仅允许 `serde` 纯序列化 derive，承载领域值类型与全部共享 subscribe 事件 payload/信封/订阅契约类型；不得依赖 I/O、`tokio`、存储引擎、协议 wire 类型、供应商 SDK、`agos-thread` 或 `agos-storage`。
- **INV-REPO-3**：`agos-cli` 只依赖 `agos-client`；`agos-client` 只依赖 `agos-protocol`，不得依赖 `agos-kernel` 或内核内部 crate。
- **INV-REPO-4**：`agos-model` 只允许依赖 `agos-domain` 与纯 `serde`/`serde_json`，不得依赖供应商 SDK、HTTP client、存储/协议/Server crate 或 `tokio`；只有 `agos-model-rig` 可以依赖 `rig-core`、HTTP client 与 `tokio`，workspace 内只依赖 `agos-model`；产品 crate 中仅 `agos-server` 组合根可依赖它，test-only benchmark crate `agos-memory-bench` 作为测试工具例外可直接依赖 `agos-model-rig`、不进入产品运行依赖，不得被 thread/storage/scheduler/bot/tools/kernel 依赖。
- **INV-REPO-5**：所有 workspace crate 必须设置 `publish = false`，不得发布到公共 registry。
- **INV-REPO-6**：`agos-protocol` 只依赖 `serde`、`serde_json` 与纯 domain 转换，wire DTO 与 domain 类型分离并显式转换，不得依赖 `tokio`、UDS、Server、直接存储引擎或供应商 SDK。
- **INV-REPO-7**：`agos-kernel` 作为 L1 运行时外壳，normal 依赖仅 L0（`agos-domain`/`agos-model`/`agos-scheduler`/`agos-thread`/`agos-storage`）+ `agos-bot`，不得依赖 `agos-tools`/`agos-model-rig`/UDS/CLI/供应商 SDK/`rig-core`/`tokio`，也不得 import server/client/protocol；不承载 Thread 状态机、工具/Job/记忆语义或调度策略；`agos-server` 是 L2 薄组合根，负责构造具体扩展/驱动/存储适配器并经 kernel 公开注入 API 传入。
- **INV-REPO-8**：`agos-testkit` 仅依赖 `agos-protocol` 与 `serde_json`，是 test-only 辅助 crate；所有 workspace crate 仅允许在 `[dev-dependencies]` 使用 `agos-testkit`，任何 crate 的 `[dependencies]` 与 `[build-dependencies]` 均不得出现 `agos-testkit`。
- **INV-REPO-9**：依赖方向必须满足本节矩阵：`agos-storage` 与 `agos-thread` 双向零依赖且不存在 `agos-thread-api`；`agos-thread -> agos-scheduler` 单向且 `agos-scheduler` 不依赖 thread；`agos-bot -> agos-thread` 与 `agos-tools -> agos-thread` 单向、thread 不依赖 bot/tools；`agos-bot` 仅允许依赖 `agos-domain`/`agos-thread`/`agos-model`/`serde_json`、仅 `agos-kernel` 可依赖 `agos-bot`、不依赖 storage/tools/scheduler/kernel/server/protocol；`agos-tools` 仅允许依赖 `agos-domain`/`agos-thread`/`agos-scheduler`/`agos-model`/`serde_json`、不依赖 storage/kernel/bot/server/protocol/rig/tokio；`agos-server` 正常依赖不得含 client/cli 且 `agos-tools` 不启用 `test-support`；无独立 `agos-memory` crate（memory 位于 `agos-bot`）；`agos-storage` 仅依赖 domain 与存储引擎，事件类型（含事件信封）全部来自 `agos-domain`，storage 只额外持有内部全局 `seq`，不保存/分配协议或 Thread 事件级序号。manifest 守卫测试必须断言这些白名单并区分 normal/dev 依赖（test-only benchmark crate `agos-memory-bench` 作为产品白名单例外见 `INV-REPO-10`，仍禁止产品 crate 依赖它）。
- **INV-REPO-10**：仓库遵守 L0/L1/L2 单向分层：L0（domain/model/scheduler/thread/storage）为纯能力库，不得包含进程级宿主线程/全局时间线程/执行池/注册表，也不得依赖 L1/L2；L1（kernel+bot）不得依赖任何 L2 具体 crate；L2 产品扩展/应用（server/protocol/client/cli/tools/model-rig/plugins/testkit）由 L2 组合根构造并通过 kernel 公开 builder/注册 API 注入，不得被 L0/L1 反向依赖；`agos-tools`/`agos-model-rig` 仅依赖 L0，`agos-model-rig` 是唯一可出现 rig/tokio/HTTP 的 crate；kernel 集成测试的 `agos-tools/test-support` 只允许出现在 `[dev-dependencies]`；L2/test-only benchmark crate `agos-memory-bench` 不属于产品构建/运行路径，作为测试工具例外不受产品 crate 依赖白名单限制（产品 crate 中仅 `agos-server` 可依赖 `agos-model-rig`，benchmark 例外直接依赖且不进入产品运行依赖），仍禁止任何产品 crate 依赖它、`publish = false` 并由独立 manifest 守卫断言。

## 实现入口

- 根 `Cargo.toml` 是虚拟 workspace（resolver 3，`members = ["crates/*", "xtask"]`），统一版本、edition、license、`publish = false` 与 lints；单份 `Cargo.lock` 位于仓库根。
- 当前基线已完成 M2（WP-S2c/WP-S3/WP-S4/WP-S5/WP-S5b/WP-S6/WP4/WP-S7）：`crates/agos-domain/src/events/`（共享事件类型与订阅契约，无事件级/线程级序号，`copied_from` 仅 `{source_thread_id}`）、`crates/agos-thread/src/`（`Spec: docs/architecture/threads.md`：Thread 状态/lane/统一 subscribe/hooks/恢复/生命周期/完整 fork 快照复制与尾部收尾及 `SchedulerApi` 直连，无本地事件序号；通用 `ExtensionRuntime`/`HookLedgerSource` 端口）、`crates/agos-tools/src/`（`Spec: docs/architecture/tools.md`：L2 工具注册/执行端口、Job/wait/subagent/fake 扩展，实现 `ExtensionRuntime`/hooks 与 ledger 行序列化，fake 仅 `test-support`；依赖白名单与源码守卫在 `agos-domain/tests/manifest.rs`）、`crates/agos-bot/src/`（`Spec: docs/architecture/threads.md`/`kernel.md`/`persistence.md`/`memory-store.md`/`memory-retrieval.md`：L1 Bot 聚合与实体/状态快照、Thread 所有权树与父子查询、Bot 生命周期事件生成/观察端口、Thread 级联与恢复收敛编排、`BotThreadHost` 端口；`memory` 仅 M3 边界占位子模块与生命周期状态 gate，M2 不实现文件式记忆、hooks、maintainer 或修订号；依赖白名单与源码守卫在 `agos-domain/tests/manifest.rs`）、`crates/agos-kernel/src/`（`Spec: docs/architecture/kernel.md`：L1 运行时外壳 facade/注册表/SchedulerHost/全局定时线程/共享执行池/subscribe 接线/恢复装配/Bot 端口接线；实现通用 `HookHost`/只读 ledger 委托与 extension runtime 接口，暴露 hooks/extension/ledger 注入 builder，normal 依赖仅 L0+`agos-bot`、不含 `agos-tools`；Bot 生命周期/所有权/级联与工具/Job 语义不在 kernel）、`crates/agos-server/src/`（`Spec: docs/architecture/protocol.md`：L2 薄组合根，UDS/EventHub 与构造注入 `agos-tools` hooks/runtime、storage 只读适配器与 `ModelDriver`；通过 `ModelDriverConfig`/`build_model_driver` 唯一构造 Mock/Rig 驱动，M2 默认 Mock；`ServerPorts::with_tool_runtime` 仅作组合根测试注入接缝，生产默认空 registry 且不编译 fake；EventHub 直接 domain 订阅者挂接原始 volatile 流，无旧 replay/cursor/TurnEventBridge；全部 M2 RPC 经 kernel facade 路由）、`crates/agos-scheduler/src/`（`Spec: docs/architecture/scheduler.md`：纯策略核心与 `SchedulerApi`）、`crates/agos-storage/src/` 与 `migrations/`（`Spec: docs/architecture/persistence.md`：已实现 domain 批次/全局事件追加订阅者、投影校验/应用/只读查询/rebuild 与恢复快照读取；只做持久化，无业务写方法、同步事务/回滚 API、fork 源序号列/索引/恢复合成）。协议/client/CLI 已完整落地 M2 方法表面（含 volatile 原始订阅流、生命周期/中断/后台/inbox 控制、调度指标、必填 status/item_type 及 tool blocks DTO、CLI --priority/--delivery/--resume 等）。已落地入口：`crates/agos-model-rig/src/`（`Spec: docs/architecture/models.md`，L2 适配器仅依赖 `agos-model`，实现 rig-core 0.47.2 转换/流归一化/中性错误映射/取消与离线测试；M4 启用真实 provider 配置与联调）；`crates/agos-model/src/input.rs`/`projection.rs`/`cancel.rs`/`event.rs` 实现中性输入/投影 helper/取消/中性错误；`crates/agos-memory-bench/src/`（`Spec: docs/architecture/repository.md`：L2/test-only benchmark runner 二进制 `agos-memory-bench`，每 case 隔离临时 home 驱动真实 kernel/Thread、脚本化回放与真实 eval 驱动、NoMemory/NaiveMemory/OracleMemory 测试基线、确定性 world fake 工具与 JSON/Markdown 报告，不进入产品构建/运行路径）；M3 在 `crates/agos-bot/src/memory/` 落地记忆闭环与 hooks；`agos-mcp` 仅 M4 创建。
- `xtask` 提供 `cargo xtask check-docs`（调用 `python3 scripts/check_docs.py`）与 `cargo xtask check`（依次运行 check-docs、`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`）。
- 已验证命令：`cargo xtask check`、`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、`python3 scripts/check_docs.py`（及 `--strict`：仅余 M3/M4 未实现 INV 项）、`python3 scripts/check_docs_impact.py --base HEAD`。
- CI/工具链守卫：根 `rust-version = "1.97.1"`、`rust-toolchain.toml` 与主 CI job pin Rust 1.101.0；CI 另有 MSRV job 运行 `cargo +1.97.1 check --workspace --locked` 以及非阻塞 `cargo-deny` job。本地已验证 1.101.0 全量检查/测试与 1.97.1 `cargo check --workspace --locked`；本机无 `cargo-deny`（`deny.toml` 许可 allowlist 已用 `cargo metadata` 复核 271 个包无缺失许可，CI cargo-deny 结果以 CI 运行环境为准）。

## 待定问题

- 本规范不重复其他归属文档的未决问题：运行配置与其他内核未决细节见 `kernel.md`；协议未决细节见 `protocol.md`。
