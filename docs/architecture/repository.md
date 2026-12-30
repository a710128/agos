# 仓库布局与 Crate 边界

状态：accepted（2026-12-29）

## 范围

负责：仓库目录与 Cargo workspace 结构、crate 划分与依赖方向、分阶段创建与拆分顺序（WP-S1..S7）、测试与源码布局约定、manifest 守卫要求。

不负责：各子系统的行为与接口（分别见 `kernel.md`、`protocol.md`、`persistence.md`、`models.md`、`tools.md`、`scheduler.md`、`memory-store.md`、`memory-retrieval.md`、`threads.md`）；通用编码与提交规范（见 `AGENTS.md`）；文档维护与决策分流（见 [`../README.md`](../README.md)）；里程碑范围（见 [`../roadmap.md`](../roadmap.md)）。

## Workspace 根

- 仓库根是**虚拟 Cargo workspace**：根 `Cargo.toml` 只声明 workspace，`members = ["crates/*", "xtask"]`，整个仓库只有一份 `Cargo.lock`。
- 根目录工具文件：`rust-toolchain.toml`、`rustfmt.toml`、`clippy.toml`、`deny.toml`、`.cargo/config.toml`、`.gitignore`、`README.md`、`SECURITY.md`、`AGENTS.md`。
- 根目录目录：`docs/`、`scripts/`、`xtask/`、`examples/`、`.github/`、`crates/`。
- 运行数据与配置目录位于仓库之外，不提交进仓库；路径约定见 [`kernel.md`](kernel.md) 的「运行目录与配置」。

## Crate 布局

v0 目标布局如下；创建阶段指该 crate 首次落地里程碑（M2 的 WP 见「拆分阶段」），未到阶段不得提前创建空 crate。`agos-memory`、`agos-thread-api` 不创建；旧单协议模型驱动计划取消，不保留别名或兼容层，真实驱动统一为 `agos-model-rig`。

| Crate | 职责 | 创建阶段 |
|---|---|---|
| `agos-domain` | 纯领域类型（Bot/Thread/Message/ContentBlock/InboxItem/ToolCallId 等）与**全部共享 subscribe 事件类型**（事件 payload、信封、事件 kind、订阅契约类型）；无 I/O、无 SQL、无协议 wire、无校验/投影逻辑 | M1 |
| `agos-protocol` | JSON-RPC 2.0 DTO 与 NDJSON 编解码；独立 wire DTO 与 domain 显式互转 | M1 |
| `agos-storage` | SQLite WAL、迁移、事件信封落库 schema、严格校验与投影、storage 内部落库全局 `seq`（非 domain 信封字段，用于排序/查询/投影重建；不保存/分配/合成事件级或线程级实时序号，也不将其用于幂等键/恢复输入）、投影/查询/重建、按 Thread 恢复快照读取；只做持久化，不做业务决策 | M1 |
| `agos-model` | 中性 `ModelDriver` trait、`ModelInput`、流式事件、中性 `ModelError`、取消令牌、纯投影 helper、确定性 Mock 驱动 | M1 |
| `agos-kernel` | 薄胶水：facade、注册表、Scheduler 宿主与全局定时线程、共享执行线程池、subscribe 接线、启动恢复装配、Bot 端口调用与注册表/调度清理接线（Bot 所有权/级联计划与顺序归 `agos-bot`） | M1 |
| `agos-server` | `agos-server` 二进制；薄组合根、UDS 监听、配置与启动、构造并注入 `agos-model-rig` 驱动 | M1 |
| `agos-client` | 客户端协议实现 | M1 |
| `agos-cli` | `agos` 二进制，只依赖 `agos-client` | M1 |
| `agos-testkit` | 测试专用辅助与固定测试夹具，`publish = false` | M1 |
| `xtask` | 包装仓库校验与开发任务；`scripts/check_docs.py` 仍是文档校验权威 | M1 |
| `agos-scheduler` | 纯策略库：队列、槽位许可、优先级与继承、全局重试等待、确定性指标；`SchedulerApi` trait 与命令/结果类型 | M2（WP-S2 加 `SchedulerApi`） |
| `agos-thread` | Thread 类/状态机/canonical inbox 与消息/turn/step/恢复、per-thread 串行 lane、统一 subscribe 事件源、hook 注册与调用点、通用工具调用与 waitability 抽象 | M2（WP-S2） |
| `agos-tools` | Thread 工具扩展包（已落地）：工具注册/执行端口、等待与 Job 运行时、background/wait/subagent 编排、fake 测试支持（`test-support` feature，生产默认不编译/不暴露）、M4 真实执行器与 MCP 接线 | M2（WP-S4，已落地） |
| `agos-bot` | Bot 聚合与多 Thread 所有权/级联编排（已落地）；`memory` 模块边界占位（M3 文件式记忆存储、检索、维护与 hooks），与 `agos-thread` 平级 | M2 最小包（WP-S5 已落地）；M3 memory |
| `agos-model-rig` | 唯一接触 `rig-core`/HTTP/`tokio` 的 ModelDriver 适配器：中性内部类型与 rig 类型转换/投影、流归一化、错误映射、取消 | M2 拆分（WP-S6）；M4 启用真实驱动 |
| `agos-mcp` | MCP client 与 MCP wire 类型隔离；实现 `agos-tools` 执行器端口 | M4 |
| `agos-mcp-adapter` | 未来薄 MCP server 适配器，只依赖客户端 | 后续 |

## 依赖方向

- `agos-domain`：只依赖 `serde`；承载领域值类型与全部共享 subscribe 事件 payload/信封/订阅契约类型；不得依赖 I/O、`tokio`、存储引擎、协议 wire 类型、供应商 SDK 或 `agos-thread`/`agos-storage`。事件校验、SQL schema 与投影属于 `agos-storage`。
- `agos-scheduler`：**纯策略库**，只依赖 `agos-domain` 与 `std`；`SchedulerApi` 及命令/结果类型定义于此；禁止 I/O、线程创建、sleep、真实定时器、存储/模型/工具调用，不依赖 `agos-thread`。调度核心单线程命令循环由 kernel 宿主线程驱动，规则见 [`scheduler.md`](scheduler.md)。
- `agos-thread`：只依赖 `agos-domain`、`agos-model`、`agos-scheduler`、`serde`/`serde_json`（工具输入 schema）；**直接依赖 `agos-scheduler` 的 `SchedulerApi`**；不得依赖 `agos-storage`、`agos-bot`、`agos-tools`、`agos-kernel`、`agos-server`、`agos-protocol`、`rusqlite`、`rig-core`、`tokio`。不包含具体工具名/Job/memory/供应商投影/SQL。
- `agos-storage`：只依赖 `agos-domain`、`serde`、`serde_json`、`rusqlite`；**不得依赖 `agos-thread`、`agos-thread-api`、`agos-bot`、`agos-tools`、`agos-kernel`、`agos-model`、`agos-scheduler`、`rig-core`、`tokio`**。与 `agos-thread` 双向零依赖；通过实现 `agos-domain` 的订阅契约接收事件、通过 storage 自有只读 DTO 提供恢复数据。
- `agos-bot`：与 `agos-thread` 平级，**允许 `agos-bot -> agos-thread` 单向**（Bot 管理多个 Thread、调用 Thread 方法、注入 memory hooks）；允许依赖白名单为 `agos-domain`、`agos-thread`、`agos-model` 与纯 `serde`/`serde_json`；不得依赖 `agos-storage`、`agos-tools`、`agos-scheduler`、`agos-kernel`、`agos-server`、`agos-protocol`、`rusqlite`、`rig-core`、`tokio`；仅 `agos-kernel` 可依赖 `agos-bot`，`agos-thread` 禁止依赖 `agos-bot` 或 memory 术语。memory 实现在 `agos-bot` 包内；M2 最小包已落地（Bot 生命周期、Thread 所有权树、确定性级联与恢复收敛计划），`memory` 模块仅保留 M3 边界占位（不创建 `agos-memory`、不提供 M2 记忆文件读写/工具/命名空间访问），kernel 只经注入端口薄接线。
- `agos-tools`：**允许 `agos-tools -> agos-thread` 单向**；可依赖 `agos-domain`、`agos-thread`、`agos-scheduler`、`agos-model`、`serde_json`（可选 `serde`）；不得依赖 `agos-storage`、`agos-kernel`、`agos-server`、`agos-protocol`、`rig-core`、`tokio`。通过 hook/端口注入 Thread，不写 Thread 状态，不执行 I/O/OS 线程/真实时钟；模块为 `tools/`、`jobs/`、`wait/`、`subagent/`、`fake/`（`test-support` only）与 `mcp/`（M4 预留）。
- `agos-model`：只允许依赖 `agos-domain` 与纯 `serde`/`serde_json`；不含供应商 SDK、HTTP client、存储/协议/Server crate 或 `tokio`，不包含供应商协议/wire 类型。
- `agos-model-rig`：**唯一允许依赖 `rig-core`、HTTP client 与 `tokio` 的 crate**；实现 `ModelDriver`；不得被 `agos-thread`/`agos-storage`/`agos-scheduler`/`agos-bot`/`agos-tools`/`agos-kernel` 依赖；由 `agos-server` 组合根构造并注入。
- `agos-kernel`：组合 `agos-scheduler`、`agos-storage`、`agos-thread`、`agos-bot`、`agos-tools`、`agos-model`、`agos-domain`；不依赖 UDS、CLI、供应商 SDK、`rig-core` 或 `tokio`；只做胶水，不承载 Thread 状态机、工具/Job 语义、记忆逻辑或调度策略。
- `agos-server`：薄组合根，不承载内核业务语义；可依赖 `agos-kernel`、`agos-protocol` 与 `agos-model-rig`。
- `agos-protocol`：只依赖 `serde`、`serde_json` 与纯 domain 转换；wire DTO 与 domain 类型分离并显式转换；不依赖 `tokio`、UDS、Server、存储引擎或供应商 SDK。
- `agos-client`：只依赖 `agos-protocol`，不依赖 `agos-kernel` 或内核内部 crate；`agos-cli` 只依赖 `agos-client`。
- `agos-mcp`：隔离 MCP wire 类型，不泄漏到内核对象模型；只依赖独立协议依赖与 `agos-tools` 执行器端口，不依赖 kernel/thread 内部类型。
- `agos-testkit`：test-only 辅助 crate，只依赖 `agos-protocol` 与 `serde_json`；只能出现在 `[dev-dependencies]`。
- 所有内部 crate 设置 `publish = false`；每个 crate 启用 `#![forbid(unsafe_code)]`，顶部文档注释以 `Spec: docs/architecture/<file>.md` 指向归属规范。
- **manifest 守卫要求**（后续 WP 用测试断言，不在 WP-S1 改代码）：按本节白名单检查各 crate 的 `[dependencies]`/`[build-dependencies]`；断言 `agos-storage` 依赖白名单仅 `agos-domain`/`serde`/`serde_json`/`rusqlite`，不出现 `agos-thread`/`agos-thread-api`/`agos-bot`/`agos-tools`/`agos-kernel`/`agos-model`/`agos-scheduler`/`rig-core`/`tokio`；`agos-thread` 依赖白名单仅 `agos-domain`/`agos-model`/`agos-scheduler`/`serde`/`serde_json`，不出现 `agos-storage`/`agos-bot`/`agos-tools`/`agos-kernel`/`agos-server`/`agos-protocol`/`rusqlite`/`rig-core`/`tokio`；`agos-scheduler` 仅 `agos-domain`+`std` 且不出现 `agos-thread`；`agos-model` 仅 `agos-domain`/`serde`/`serde_json`；`agos-model-rig` 是唯一可出现 `rig-core`/`tokio`/HTTP 的 crate，且 `agos-thread`/`agos-storage`/`agos-scheduler`/`agos-bot`/`agos-tools`/`agos-kernel` 均不得依赖 `agos-model-rig`、`rig-core`、`tokio` 或 HTTP 客户端；`agos-bot` 依赖白名单仅 `agos-domain`/`agos-thread`/`agos-model`/`serde`/`serde_json`（不得含 storage/tools/scheduler/kernel/server/protocol/rusqlite/rig-core/tokio），且仅 `agos-kernel` 可出现 `agos-bot` 依赖（`agos-thread` 不得依赖 `agos-bot`）；`agos-tools` 依赖白名单仅 `agos-domain`/`agos-thread`/`agos-scheduler`/`agos-model`/`serde_json`（可选 `serde`），不依赖 storage/kernel/server/protocol/rusqlite/rig-core/tokio，且 fake 仅在 `test-support` feature 编译（`[features] default = []`，kernel dev-dependency 启用测试 feature，生产依赖不启用）；`agos-kernel` 不出现 `rig-core`/`tokio`/UDS/供应商 SDK。

## 拆分阶段

M2 拆分按 WP 独立提交、可回归（范围与里程碑见 [`../roadmap.md`](../roadmap.md)）：

- **WP-S1（docs-only）**：冻结本文与各归属规范、ADR-0016..0021；不改代码/Cargo/脚本。
- **WP-S2**：新建 `agos-thread`，抽 Thread 状态/恢复/事件源/hook/串行 lane；接入 `SchedulerApi` 直连与统一 `subscribe` 骨架；kernel 保留 facade、注册表、宿主/定时线程、执行池与 subscribe 接线；manifest 守卫落地。
- **WP-S3（已落地）**：`agos-storage` 纯化，业务选主逻辑迁往 Thread/hooks；storage 只保留 schema/校验/事件追加/投影/查询/rebuild 与恢复读取，不提供业务写方法或同步事务/回滚 API；storage 测试为事件层持久化不变量测试。
- **WP-S4（已落地）**：新建 `agos-tools`，迁出具体工具/Job/wait/subagent/fake 与执行端口；Thread 只留通用抽象与 hooks；kernel 去掉旧 `tools.rs`/`fake.rs` 临时适配，只保留 `HookHost`/固定顺序 hook 装配与 `tools_host` 只读 storage 幂等/ledger 适配。
- **WP-S5（已落地）**：新建最小 `agos-bot`（Bot 生命周期、Thread 所有权与级联编排、恢复所有权重建/收敛计划）；为 M3 memory 模块与 hooks 留边界（M3 前不实现文件式记忆行为）。
- **WP-S6**：扩展 `agos-model`（`ModelInput`、中性 `ModelError`、取消、纯投影 helper），新建 `agos-model-rig`，server 组合根注入；根 `Cargo.toml` 的 `rust-version` 后续升至 1.97.1（见 [`models.md`](models.md)）。
- **WP-S7**：收口回归，清理过渡适配器，补齐新契约测试与 docs strict/manifest 守卫。
- **WP4（最后接线）**：协议/client/CLI 的 M2 方法与 server volatile 实时订阅/快照对账接线在拆分 facade 稳定后落地，不提前绑定旧内部结构。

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
- **INV-REPO-4**：`agos-model` 只允许依赖 `agos-domain` 与纯 `serde`/`serde_json`，不得依赖供应商 SDK、HTTP client、存储/协议/Server crate 或 `tokio`；只有 `agos-model-rig` 可以依赖 `rig-core`、HTTP client 与 `tokio`，且不得被 thread/storage/scheduler/bot/tools/kernel 依赖。
- **INV-REPO-5**：所有 workspace crate 必须设置 `publish = false`，不得发布到公共 registry。
- **INV-REPO-6**：`agos-protocol` 只依赖 `serde`、`serde_json` 与纯 domain 转换，wire DTO 与 domain 类型分离并显式转换，不得依赖 `tokio`、UDS、Server、直接存储引擎或供应商 SDK。
- **INV-REPO-7**：`agos-kernel` 不得依赖 UDS、CLI、供应商 SDK、`rig-core` 或 `tokio`；只做薄胶水，不承载 Thread 状态机、工具/Job/记忆语义或调度策略；`agos-server` 只是薄组合根。
- **INV-REPO-8**：`agos-testkit` 仅依赖 `agos-protocol` 与 `serde_json`，是 test-only 辅助 crate；所有 workspace crate 仅允许在 `[dev-dependencies]` 使用 `agos-testkit`，任何 crate 的 `[dependencies]` 与 `[build-dependencies]` 均不得出现 `agos-testkit`。
- **INV-REPO-9**：依赖方向必须满足本节矩阵：`agos-storage` 与 `agos-thread` 双向零依赖且不存在 `agos-thread-api`；`agos-thread -> agos-scheduler` 单向且 `agos-scheduler` 不依赖 thread；`agos-bot -> agos-thread` 与 `agos-tools -> agos-thread` 单向、thread 不依赖 bot/tools；`agos-bot` 仅允许依赖 `agos-domain`/`agos-thread`/`agos-model`/`serde`/`serde_json`、仅 `agos-kernel` 可依赖 `agos-bot`、不依赖 storage/tools/scheduler/kernel/server/protocol；`agos-tools` 仅允许依赖 `agos-domain`/`agos-thread`/`agos-scheduler`/`agos-model`/`serde_json`、不依赖 storage/kernel/server/protocol/rig/tokio；无独立 `agos-memory` crate（memory 位于 `agos-bot`）；`agos-storage` 仅依赖 domain 与存储引擎，事件类型（含事件信封）全部来自 `agos-domain`，storage 只额外持有内部全局 `seq`，不保存/分配协议或 Thread 事件级序号。manifest 守卫测试必须断言这些白名单。

## 实现入口

- 根 `Cargo.toml` 是虚拟 workspace（resolver 3，`members = ["crates/*", "xtask"]`），统一版本、edition、license、`publish = false` 与 lints；单份 `Cargo.lock` 位于仓库根。
- 当前基线已落地 WP-S2c/WP-S3/WP-S4/WP-S5：`crates/agos-domain/src/events/`（共享事件类型与订阅契约，无事件级/线程级序号，`copied_from` 仅 `{source_thread_id}`）、`crates/agos-thread/src/`（`Spec: docs/architecture/threads.md`：Thread 状态/lane/统一 subscribe/hooks/恢复/生命周期/完整 fork 快照复制与尾部收尾及 `SchedulerApi` 直连，无本地事件序号）、`crates/agos-tools/src/`（`Spec: docs/architecture/tools.md`：工具注册/执行端口、Job/wait/subagent/fake 扩展与 HookHost 端口接入，fake 仅 `test-support`；依赖白名单与源码守卫在 `agos-domain/tests/manifest.rs`）、`crates/agos-bot/src/`（`Spec: docs/architecture/threads.md`/`kernel.md`/`persistence.md`/`memory-store.md`/`memory-retrieval.md`：Bot 聚合与实体/状态快照、Thread 所有权树与父子查询、Bot 生命周期事件生成/观察端口、Thread 级联与恢复收敛编排、`BotThreadHost` 端口；`memory` 仅 M3 边界占位子模块与生命周期状态 gate，M2 不实现文件式记忆、hooks、maintainer 或修订号；依赖白名单与源码守卫在 `agos-domain/tests/manifest.rs`）、`crates/agos-kernel/src/`（`Spec: docs/architecture/kernel.md`：薄 facade/注册表/SchedulerHost/全局定时线程/共享执行池/subscribe 接线/恢复装配/Bot 端口接线；固定顺序装配 `agos-tools` hooks、实现 `HookHost`/`extension_ledger`，`tools_host` 仅做只读 storage 幂等/ledger 适配；Bot 生命周期/所有权/级联业务不在 kernel）、`crates/agos-server/src/`（`Spec: docs/architecture/protocol.md`：EventHub 直接 domain 订阅者挂接原始 volatile 流，无旧 replay/cursor/TurnEventBridge）、`crates/agos-scheduler/src/`（`Spec: docs/architecture/scheduler.md`：纯策略核心与 `SchedulerApi`）、`crates/agos-storage/src/` 与 `migrations/`（`Spec: docs/architecture/persistence.md`：已实现 domain 批次/全局事件追加订阅者、投影校验/应用/只读查询/rebuild 与恢复快照读取；只做持久化，无业务写方法、同步事务/回滚 API、fork 源序号列/索引/恢复合成）。协议/client/CLI 的 subscribe 表面已迁移为 volatile 原始流；其余 M2 中断/后台/inbox/生命周期方法仍按 WP4 清单接入。后续阶段入口：`crates/agos-model-rig/src/`（WP-S6，`Spec: docs/architecture/models.md`）；M3 在 `crates/agos-bot/src/memory/` 落地记忆闭环；`agos-mcp` 仅 M4 创建。
- `xtask` 提供 `cargo xtask check-docs`（调用 `python3 scripts/check_docs.py`）与 `cargo xtask check`（依次运行 check-docs、`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`）。
- 已验证命令：`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、`python3 scripts/check_docs.py`、`python3 scripts/check_docs_impact.py --base HEAD`。

## 待定问题

- 本规范不重复其他归属文档的未决问题：运行配置与其他内核未决细节见 `kernel.md`；协议未决细节见 `protocol.md`。
