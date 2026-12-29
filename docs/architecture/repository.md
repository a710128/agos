# 仓库布局与 Crate 边界

状态：accepted（2026-12-28）

## 范围

负责：仓库目录与 Cargo workspace 结构、crate 划分与依赖方向、分阶段创建计划、测试与源码布局约定、M2 实现入口与模块位置。

不负责：各子系统的行为与接口（分别见 `kernel.md`、`protocol.md`、`persistence.md`、`models.md`、`tools.md`、`scheduler.md`、`memory-store.md`、`memory-retrieval.md`、`threads.md`）；通用编码与提交规范（见 `AGENTS.md`）；文档维护与决策分流（见 [`../README.md`](../README.md)）。

## Workspace 根

- 仓库根是**虚拟 Cargo workspace**：根 `Cargo.toml` 只声明 workspace，`members = ["crates/*", "xtask"]`，整个仓库只有一份 `Cargo.lock`。
- 根目录工具文件：`rust-toolchain.toml`、`rustfmt.toml`、`clippy.toml`、`deny.toml`、`.cargo/config.toml`、`.gitignore`、`README.md`、`SECURITY.md`、`AGENTS.md`。
- 根目录目录：`docs/`、`scripts/`、`xtask/`、`examples/`、`.github/`、`crates/`。
- 运行数据与配置目录位于仓库之外，不提交进仓库；路径约定见 [`kernel.md`](kernel.md) 的「运行目录与配置」。

## Crate 布局

v0 目标布局如下；创建阶段指该 crate 首次落地里程碑，未到阶段不得提前创建空 crate。

| Crate | 职责 | 创建阶段 |
|---|---|---|
| `agos-domain` | 纯领域类型（含 Bot/Thread 状态、优先级、父线程关系、ToolCallId、ToolCall/ToolResult 内容块） | M1 |
| `agos-protocol` | JSON-RPC 2.0 DTO 与 NDJSON 编解码；独立 wire DTO 与 domain 显式互转 | M1 |
| `agos-storage` | 事件日志、派生视图、恢复、检查点、工具 ledger 与幂等查询；存储引擎实现限定在此 crate，选型见 `persistence.md`；`migrations/` 位于此 crate | M1 |
| `agos-model` | `ModelDriver` trait、归一化请求与流式事件、错误分类、确定性 Mock 驱动 | M1 |
| `agos-kernel` | 组合各子系统并按内核职责编排；调度命令集成与 I/O 协调、inbox/中断同步持久化与异步取消/后台、重试/恢复、生命周期级联与工具/Job 运行时；M2 测试用 fake 工具与 `wait` 工具测试支持（非产品内置工具） | M1 |
| `agos-server` | `agos-server` 二进制；薄组合根、UDS 监听、配置与启动 | M1 |
| `agos-client` | 客户端协议实现 | M1 |
| `agos-cli` | `agos` 二进制，只依赖 `agos-client` | M1 |
| `agos-testkit` | 测试专用辅助与固定测试夹具，`publish = false` | M1 |
| `xtask` | 包装仓库校验与开发任务；`scripts/check_docs.py` 仍是文档校验权威 | M1 |
| `agos-scheduler` | 调度器纯策略库：内存队列、槽位许可、优先级与继承、全局重试等待队列、确定性指标 | M2 |
| `agos-memory` | 记忆存储与检索逻辑 | M3 |
| `agos-tools` | 真实工具执行模型与执行器（M2 不创建；fake 工具与 `wait` 在 kernel 测试支持代码） | M4 |
| `agos-mcp` | MCP client 与 MCP wire 类型隔离 | M4 |
| `agos-model-openai` | OpenAI 兼容模型驱动 | M4 |
| `agos-mcp-adapter` | 未来薄 MCP server 适配器，只依赖客户端 | 后续 |

## 依赖边界

- `agos-domain`：只依赖 `serde`（纯序列化 derive，不引入 I/O）与纯领域类型；不得依赖 I/O、`tokio`、直接存储引擎 crate、协议 wire 类型或任何供应商 SDK。
- `agos-protocol`：只依赖 `serde`、`serde_json` 与纯类型/领域转换；不依赖 `tokio`、UDS、Server、直接存储引擎 crate（如 `rusqlite`、`sqlx`、`sled`、`redb`）或供应商 SDK。wire DTO 与 domain 类型分离并显式转换。
- `agos-storage`：不依赖协议、Server 或供应商 SDK。
- `agos-scheduler`：**纯策略库**，只依赖 `agos-domain` 与 `std`；实现单线程串行命令循环状态机，使用内核注入的时钟/ID 保证确定性；**禁止任何 I/O 阻塞**：不访问 SQLite/文件/网络，不调用存储查询/ModelDriver/工具执行器/协议/Server，不启动线程、不调用 sleep、不等待真实时间、不持有跨 I/O 锁、命令处理期间禁止任何阻塞操作/阻塞通道等待；调度核心线程空闲时仅阻塞等待内核提供的事件队列（不轮询、不 sleep、不创建定时线程）。所有耗时操作（存储事务、模型/工具调用、真实时钟事件计算与投递、等待工作线程）由内核协调层/工作线程及全局唯一的基于时间的事件触发线程执行，并通过非阻塞内存命令/事件与调度核心交互。队列与计数全部内存、不持久化，重启从 storage 重建由内核驱动。实现入口与测试布局见下方「实现入口」。
- `agos-memory`：依赖 `agos-domain` 与存储接口；公开 API 只暴露逻辑命名空间，不暴露真实磁盘路径（见 `memory-store.md` 的 INV-MEM-2）。
- `agos-model`：只允许依赖 `agos-domain` 与纯序列化 `serde`/`serde_json`；不得依赖供应商 SDK、HTTP client、存储/协议/Server crate 或 `tokio` 运行时（后续另行批准前禁止），不包含供应商协议/wire 类型。
- `agos-model-openai`：唯一允许接触 HTTP 与供应商 wire 形状的 crate；模型语义边界见 `models.md`。
- `agos-tools`、`agos-mcp`：隔离 MCP wire 类型，不让其泄漏到内核对象模型。
- `agos-kernel`：组合各子系统（含 `agos-scheduler`、`agos-storage`、`agos-model`、`agos-domain` 等），但不依赖 UDS、CLI 或供应商 SDK；内核持有调度集成与工具幂等端口，不把 storage/IO 塞进 `agos-scheduler`。
- `agos-server`：薄组合根，不承载内核业务语义。
- `agos-client`：只依赖 `agos-protocol`，不依赖 `agos-kernel` 或内核内部 crate。
- `agos-cli`：只依赖 `agos-client`。
- `agos-kernel` 公开的工具端口 `ToolInvoker` 与 `ToolIdempotencyGuard` 见 [`tools.md`](tools.md)；M2 只提供 fake 测试工具（`fake_echo`/`lookup`、`fake_gate`、`fake_shell`、`fake_subagent`）与 `wait` 工具及可控 Job 测试支持（`wait` 只能等待当前线程自己拥有的后台任务，且只有创建者父线程可等待自己的子线程），真实执行器由 M4 的 `agos-tools`/`agos-mcp` 实现；fake 工具与 `wait` 不进入生产内置工具集、不新增 `agos-tools` 依赖。
- `agos-testkit`：test-only 辅助 crate，只依赖 `agos-protocol` 与 `serde_json`，提供临时目录、等待、Mock 脚本、协议 DTO 夹具、fake UDS peer 与子进程守卫。
- 依赖边界约束适用于各 crate 的 `[dependencies]` 运行依赖；`agos-testkit` 只允许出现在任何 workspace crate 的 `[dev-dependencies]`，所有 crate 的 `[dependencies]` 与 `[build-dependencies]` 均不得出现 `agos-testkit`（见 `INV-REPO-8` 与 ADR-0012）。
- 所有内部 crate 设置 `publish = false`。

## 布局与测试约定

- 单元测试内联在源文件 `#[cfg(test)]` 模块中；crate 级集成测试放在各 crate `tests/`；端到端测试放在 server/cli 测试中。
- 共享测试夹具固定在 `agos-testkit`（作为 test-only `dev-dependencies` 使用，不进入产品运行依赖），测试不依赖仓库外或本机可变文件。
- 默认测试必须确定性运行并使用 Mock 驱动；真实模型与真实 MCP 测试必须显式门控，默认不执行。
- 数据库迁移文件只能放在 `agos-storage/migrations/`。
- 每个内核 crate/module 顶部文档注释必须以 `Spec: docs/architecture/<file>.md` 指向归属规范；所有 crate 启用 `#![forbid(unsafe_code)]`；触及约束的测试引用对应 `INV-*` 编号。
- 代码审查清单（调度核心无 I/O 阻塞）：调度核心 crate 源码与命令处理路径禁止出现 SQLite/文件/网络/存储查询/ModelDriver/工具执行/真实时钟等待/sleep/线程创建/阻塞锁/阻塞通道发送或等待；调度核心线程空闲时仅阻塞等待内核事件队列，不轮询、不持锁、不创建定时线程；真实等待超时/重试到期由 scheduler 线程之外的全局唯一基于时间的事件触发线程到点投递；禁止在持有锁时执行任何 I/O；所有 I/O 与工作线程等待必须留在内核协调层/工作线程，通过非阻塞内存命令与调度核心交互；违反视为架构缺口。

## 约束

- **INV-REPO-1**：仓库只有一个虚拟 Cargo workspace 与一份 `Cargo.lock`，成员只能是 `crates/*` 与 `xtask`，不得建立嵌套独立 workspace 或第二份锁文件。
- **INV-REPO-2**：`agos-domain` 仅允许 `serde` 纯序列化 derive，不得依赖 I/O、`tokio`、直接存储引擎 crate（如 `rusqlite`、`sqlx`、`sled`、`redb`）、协议 wire 类型或供应商 SDK。
- **INV-REPO-3**：`agos-cli` 只依赖 `agos-client`；`agos-client` 只依赖 `agos-protocol`，不得依赖 `agos-kernel` 或内核内部 crate。
- **INV-REPO-4**：`agos-model` 只允许依赖 `agos-domain` 与纯 `serde`/`serde_json`，不得依赖供应商 SDK、HTTP client、存储/协议/Server crate 或 `tokio` 运行时（后续另行批准前禁止）；只有 `agos-model-openai` 可以依赖供应商 SDK 或接触 HTTP/wire 形状，`agos-model` 及其他内核 crate 不得包含这些依赖。
- **INV-REPO-5**：所有 workspace crate 必须设置 `publish = false`，不得发布到公共 registry。
- **INV-REPO-6**：`agos-protocol` 只依赖 `serde`、`serde_json` 与纯类型/领域转换，wire DTO 与 domain 类型分离并显式转换，不得依赖 `tokio`、UDS、Server、直接存储引擎 crate（如 `rusqlite`、`sqlx`、`sled`、`redb`）或供应商 SDK。
- **INV-REPO-7**：`agos-kernel` 不得依赖 UDS、CLI 或供应商 SDK；`agos-server` 只是薄组合根。
- **INV-REPO-8**：`agos-testkit` 仅依赖 `agos-protocol` 与 `serde_json`，是 test-only 辅助 crate；所有 workspace crate 仅允许在 `[dev-dependencies]` 使用 `agos-testkit`，任何 crate 的 `[dependencies]` 与 `[build-dependencies]` 均不得出现 `agos-testkit`。

## 实现入口

- 根 `Cargo.toml` 是虚拟 workspace（resolver 3，`members = ["crates/*", "xtask"]`），统一版本、edition、license、`publish = false` 与 lints；单份 `Cargo.lock` 位于仓库根。
- 根工具文件：`rust-toolchain.toml`、`rustfmt.toml`、`clippy.toml`、`deny.toml`、`.cargo/config.toml`（`cargo xtask` alias）、`.gitignore`、`README.md`、`SECURITY.md`、`.github/workflows/ci.yml`、`.github/dependabot.yml`。
- M1 crate 骨架位于 `crates/`（`agos-domain`、`agos-protocol`、`agos-storage`、`agos-model`、`agos-kernel`、`agos-server`、`agos-client`、`agos-cli`、`agos-testkit`）与 `xtask/`；各 `src/` 顶部注释以 `Spec: docs/architecture/<文件>.md` 指向归属规范，并启用 `#![forbid(unsafe_code)]`。
- M2 新增 `agos-scheduler` 入口位于 `crates/agos-scheduler/`（后续 WP 创建）：`src/lib.rs` 暴露纯策略核心（`Spec: docs/architecture/scheduler.md`），单元测试内联、crate 级集成测试位于 `crates/agos-scheduler/tests/`，覆盖槽位不超卖、优先级与继承、FIFO 排序、重试等待队列（无大小限制且不计入 `max_queued_turns`）、取消/释放幂等与指标快照；测试使用注入时钟/ID 与纯 `std`，无需 storage/IO、无真实睡眠、不创建线程且结果完全确定。`agos-kernel` 的 manifest 依赖边界测试（后续 WP 更新测试代码）必须断言 `agos-scheduler` 的 `[dependencies]` **只包含 `agos-domain` 与 `std`**（不得依赖任何其他 workspace crate、storage/IO/协议/Server/模型/工具/供应商 SDK/`tokio` 或第三方 crate），并断言 `agos-kernel` 依赖方向不绕过该边界；架构守卫还必须覆盖命令处理路径无阻塞 I/O 调用的 code review/检查清单与内核集成测试（模型工作线程阻塞期间调度核心仍串行处理其他命令/槽位分配/取消/定时事件，槽位只在工作线程/驱动实际返回后幂等释放，中断同步事务返回后立即崩溃重启不自动恢复；全局唯一基于时间的事件触发线程用可控时钟/真实时间线程验证等待超时/重试到期到点投递、取消后不再触发，scheduler 线程只等待事件队列且纯策略单测不带真实定时线程；所有改变持久状态操作先提交事务再返回、返回后立即 SIGKILL 状态一致、并发/同刻事件按提交顺序确定、wait 等待边命令原子处理无残留/泄漏；阻塞 fake 驱动取消/实际返回/槽位不超卖/迟到结果丢弃）。
- M2 其他模块与测试位置（后续 WP 实现）：`crates/agos-domain/src/`（Bot/Thread 状态、priority、`parent_thread_id`、`ToolCallId`、ToolCall/ToolResult 内容块、InboxItem/Message metadata）；`crates/agos-storage/migrations/`（M2 终态 schema，无旧库兼容迁移）与 `crates/agos-storage/src/`（inbox 事件/投影与交付 CAS、`inbox.delivered` 的 `item_type` 校验/Message `item_type` 投影、生命周期 tombstone 级联、`tool_calls`/`background_jobs` ledger 与查询（含 `result_json` 结构化结果）、`wait_consumed`/`consumed_by_wait` 状态与并发 CAS、可运行集合查询、错误/中断/恢复事件）；`crates/agos-protocol/src/`（生命周期/中断/后台/inbox 控制方法、status DTO、工具/inbox.delivered/生命周期事件、SchedulerMetrics RPC、错误码）；`crates/agos-kernel/src/`（调度集成、inbox 提升交付/中断同步持久化与异步取消/后台、`ToolInvoker`/`ToolIdempotencyGuard` 端口、恢复与生命周期编排，以及 `#[cfg(test)]`/测试支持代码中的 fake 工具、`wait` 工具与可控 Job 实现（含共享父子等待边/引用计数与父线程限制测试））；`crates/agos-server/src/`（`[scheduler]`/`[retry]`/`[recovery]` 配置、启动恢复与调度工作线程）；`crates/agos-client/` 与 `crates/agos-cli/`（生命周期/interrupt/background/inbox 与 `scheduler metrics` 子命令）。测试分别位于对应 crate 的 `tests/`（调度器/存储/协议/内核/Server e2e）；M2 fake 工具与 `wait` 测试位于 `crates/agos-kernel/tests/` 与 `crates/agos-server/tests/`（e2e），`agos-testkit` 保持只依赖 `agos-protocol`+`serde_json`，不承载需要 `agos-kernel` 类型的 fake `ToolInvoker`。
- `xtask` 提供 `cargo xtask check-docs`（调用 `python3 scripts/check_docs.py`）与 `cargo xtask check`（依次运行 check-docs、`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`）。
- 已验证命令：`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、`python3 scripts/check_docs.py`、`python3 scripts/check_docs_impact.py --base HEAD`。

## 待定问题

- 本规范不重复其他归属文档的未决问题：运行配置与其他内核未决细节见 `kernel.md` 的待定问题；协议未决细节见 `protocol.md` 的待定问题。
