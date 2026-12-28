# 内核边界与系统结构

状态：accepted（2026-12-28）

## 范围

负责：内核与用户态边界、内核职责清单、客户端-服务端总体结构、Server 运行模型与启动生命周期、M2 运行时架构、运行目录与配置、CLI 表面、M2/M3/M4 阶段边界、MCP 在内核中的位置。

不负责：协议编码细节（见 `protocol.md`）、调度算法与指标字段（见 `scheduler.md`）、记忆机制（见 `memory-store.md` / `memory-retrieval.md`）、存储引擎与事件 schema（见 `persistence.md`）、生命周期语义（见 `threads.md`）、工具实现（见 `tools.md`）。

## 内核职责

内核只包含以下必须由系统统一保证的能力：

1. **Bot / Thread / Subthread 生命周期**：创建、管理、消息投递、inbox 与 tombstone 级联，见 [`threads.md`](threads.md)。
2. **调度与并发**：模型请求槽位、数字优先级与继承、队列准入、全局重试等待、调度指标，见 [`scheduler.md`](scheduler.md)。
3. **记忆子系统**：命名空间隔离、记忆文件、维护线程、检索接入，见 [`memory-store.md`](memory-store.md) 与 [`memory-retrieval.md`](memory-retrieval.md)（M3）。
4. **持久化与恢复**：事件日志、检查点、inbox、工具 ledger 与恢复，见 [`persistence.md`](persistence.md)。
5. **模型调用驱动**：按统一内部格式调用模型、归一化响应、错误分类与重试退避，见 [`models.md`](models.md)。
6. **工具代理与 MCP client**：执行工具调用并记录结果，见 [`tools.md`](tools.md)（M2 为持久化底座与端口，真实执行 M4）。
7. **定时器原语**：在指定时间或空闲条件满足时向 Thread 投递消息；定时策略本身可以由用户态配置（后续里程碑）。

## 内核之外

以下功能属于用户态，必须基于内核接口构建，不得进入内核：

- UI、聊天渠道、webhook 接收器等客户端。
- 具体 MCP server 的实现与部署。
- 业务 Agent、提示词策略、工作流编排。
- 面向用户的接入层与外部协议适配（除非是内核必须掌握的模型/工具协议边界）。

**边界判定**：需要内核状态、跨 Bot 隔离、持久恢复或并发调度的能力才考虑进内核；否则优先做成用户态程序。新增内核职责必须有 ADR。

## 客户端-服务端结构

- 内核是一个长期运行的 **Server** 进程，持有全部持久状态并执行调度。
- 所有外部交互通过 **Client** 连接 Server 完成，包括发送用户消息、订阅流式事件、生命周期操作、查询调度指标、注入定时器/webhook 消息。
- v0 只提供 CLI client，用于验证完整闭环；协议细节见 [`protocol.md`](protocol.md)。
- Server 采用纯 `std` 线程模型（不引入 tokio）：每连接一个读线程与一个写线程/通道，同一连接上的请求按接收顺序处理，多连接可并发；日志写 stderr，Server 前台运行不 daemonize。

### M2 运行时架构

- **调度策略核心**：`agos-scheduler` 单线程确定性状态机，只依赖 `agos-domain` + `std`，持有内存 `Ready` 队列、全局重试等待队列与槽位计数；队列不持久化，重启由内核从 storage 重建可运行集合并按持久事件序喂入。依赖边界见 [`repository.md`](repository.md)，算法见 [`scheduler.md`](scheduler.md)。
- **内核编排与 worker**：内核从 storage 查询可运行工作集与状态变化，通知调度核心；调度核心原子授予全局与匹配模型池槽位（`0` 不限）后，工作线程只执行已获槽的模型调用，并把完成/失败/取消回报策略核心；槽位释放 RAII/幂等。多 Bot 可并行调度，不限制单 Bot、不人为串行，也不存在 Bot 并发配额。
- **Step 与工具阶段**：模型响应提交后按需释放槽位；工具调用阶段 `RunningTools` 不占模型槽，等待子线程 `WaitingChild` 不占槽，重试等待 `RetryWait` 不占槽；工具结果持久化后回到 `Ready` 重新申请槽位或续接下一模型请求 turn。
- **恢复与重试**：启动时校验 schema、重建投影、按 [`persistence.md`](persistence.md) 恢复未终态工具调用/open turn/pending wake 工作并重建调度器；可重试模型失败只在内存记录 `attempt_count`/`last_error`，按 [`models.md`](models.md) 退避进入全局重试等待队列，不写事件/不落库；重启后从最后持久化检查点重新发起。
- **强制终止与取消**：生命周期操作在单个 SQLite 写事务内关闭 open turn/工具并写 tombstone 后提交返回；内核随即通知调度核心移除受影响 Thread、幂等释放槽位，并通过 `CancellationToken` 取消在途模型请求，迟到结果由 storage 非 Active 检查拒绝；事件推送经事件枢纽送达订阅者。现有 listener 回调不得在持有内核锁时同步重入内核既有约束继续适用。
- **事件枢纽**：每 Thread 订阅的 `v0.thread.event` 按全局 `seq` 推送，支持 `after_seq` 重放（turn、工具、tombstone 事件）与原子订阅切换，规则见 [`protocol.md`](protocol.md)。
- **阶段边界**：M2 不实现记忆子系统（唤醒顺序中记忆同步/事前检索为 no-op 扩展点，M3 落地）、不实现真实工具执行/MCP/完整工具循环（M4 落地，M2 提供 fake 端口与协议事件）。M1 的单飞守卫与单 wake worker 串行执行已被上述调度架构取代，不再作为当前行为。

## 运行目录与配置

- 数据主目录按优先级选择：`--home` 参数 > `AGOS_HOME` 环境变量 > 平台默认目录（macOS 为 `~/Library/Application Support/agos`；Linux 为 `${XDG_STATE_HOME:-~/.local/state}/agos`）。
- 主目录内容：
  - `config.toml`：仅 Server 读取的配置文件，默认路径 `<home>/config.toml`，`--config` 可覆盖；默认路径不存在时使用默认值继续，显式 `--config` 指定的文件不存在或不可读时 Server 启动失败（非零退出并向 stderr 输出清晰错误）；
  - `data/agos.db`（以及 WAL/SHM 伴随文件）：SQLite 数据库，见 [`persistence.md`](persistence.md)；
  - `run/agos.sock`：Unix domain socket；
  - `run/server.lock`：Server 单实例锁。
- 目录权限为 `0700`；socket 与数据库文件权限为 `0600`。
- Server 配置为 TOML；顶层配置键与默认值：

| 配置键 | 默认值 | 环境变量 | 说明 |
|---|---|---|---|
| `socket` | `<home>/run/agos.sock` | `AGOS_SOCKET` | socket 路径 |
| `mock_script` | 无 | `AGOS_MOCK_SCRIPT` | M2 Mock 脚本路径 |
| `log_level` | `info` | `AGOS_LOG_LEVEL` | `error`/`warn`/`info`/`debug` |
| `scheduler.max_concurrent_requests` | `0` | `AGOS_SCHEDULER_MAX_CONCURRENT_REQUESTS` | 全局模型请求并发上限；`0` = 不限制 |
| `scheduler.max_queued_turns` | `1024` | `AGOS_SCHEDULER_MAX_QUEUED_TURNS` | 全局排队 turn 上限 |

- `[[scheduler.model_pools]]` 为可选配置数组，每项字段 `name`、`driver`、`model`、`max_concurrent_requests`（必填，`>= 0`，`0` = 不限制）；`name` 唯一非空，`driver`/`model` 为非空字面量或含 `*` 简单通配模式；模型池仅允许通过 `config.toml` 配置，M2 不提供环境变量或 CLI 覆盖。`[scheduler]` 与池项的未知键、越界值、重复名称、非法模式均为启动配置错误。
- 配置优先级：命令行参数 > 环境变量 > `config.toml` > 默认值。M2 Server 支持 `--home`、`--socket`、`--config`、`--mock-script`；调度配置无专用 CLI 参数，仅通过环境变量与 `config.toml` 覆盖。
- 路径解析：`config.toml` 中的相对 `socket` 路径相对 home 目录解析；命令行 `--socket` 与环境变量 `AGOS_SOCKET` 中的相对路径按进程当前工作目录解析。`mock_script` 为相对路径时：来自 `config.toml` 的相对 config 文件所在目录解析，来自 `--mock-script` 或 `AGOS_MOCK_SCRIPT` 的相对进程当前工作目录解析；绝对路径直接使用。
- `mock_script` 指向的脚本缺失/不可读，或文件存在但 JSON 非法、不符合 [`models.md`](models.md) Mock 契约时，Server 启动失败（非零退出并向 stderr 输出清晰错误）。仓库根 `examples/` 提供示例脚本，例如 `examples/mock-echo.json`。
- `log_level` 取值限定 `error`、`warn`、`info`、`debug`；日志写 stderr，stdout 保留给 CLI JSON 输出。
- 依赖边界：只有 Server 读取 `config.toml`，Server 可为解析 `config.toml` 引入 `toml` 依赖；CLI 不读 `config.toml`，使用纯 `std` 参数解析，不新增外部 CLI 解析库。
- 测试必须使用临时 home 目录并注入时钟/ID，不得读写仓库目录或用户真实 profile 目录。

## CLI 表面

- 二进制 `agos` 只做 Client，只依赖 `agos-client`，且 `agos-client` 只依赖 `agos-protocol`（见 [`repository.md`](repository.md) 的 `INV-REPO-3`）；全局选项 `--socket` 或 `--home` 选择连接目标。
- CLI 不读取 `config.toml`；连接 socket 按 `--socket` > `AGOS_SOCKET` > 由 home 推导的 `<home>/run/agos.sock` 解析，home 按 `--home` > `AGOS_HOME` > 平台默认目录；同时给出 `--home` 与 `AGOS_SOCKET` 时仍按该优先级使用 `AGOS_SOCKET`。
- 子命令：
  - `bot create [--name N] [--priority P]`（`P` 为 0–255 整数，默认 128）；`bot get BOT_ID`；`bot delete BOT_ID`；
  - `thread create BOT_ID [--title T]`；`thread get THREAD_ID`；
  - `thread send THREAD_ID --text TEXT [--text TEXT ...] [--no-wake] [--dedup-key K]`：每个 `--text` 为一个文本块；默认 `wake = true`，`--no-wake` 置为 `false`；
  - `thread terminate THREAD_ID`；`thread delete THREAD_ID`；
  - `thread subscribe THREAD_ID [--after-seq N] [--follow]`：先输出 subscribe 结果 JSON 行，再逐行输出重放事件 JSON；`v0.thread.replay_complete` 是控制通知不打印到 stdout，stdout 只输出 subscribe 结果与 `v0.thread.event` 事件通知 JSON（含 turn、tool.call.*、thread.terminated/thread.deleted 事件）。不带 `--follow` 时收到该订阅的 `v0.thread.replay_complete` 后退出并关闭连接；带 `--follow` 时继续逐行输出实时事件 JSON，直到连接关闭或被中断；`--after-seq` 未指定时重放为空，但同样收到 `v0.thread.replay_complete`；
  - `scheduler metrics`：支持全局 `--socket`/`--home`，调用 `v0.scheduler.metrics` 并在 stdout 输出纯结果 JSON（`SchedulerMetrics` 对象，字段见 [`scheduler.md`](scheduler.md)）；
- 生命周期子命令 `bot delete`、`thread terminate`、`thread delete` 成功时 stdout 输出结果 JSON（含 `affected_thread_ids` 列表）；重复调用的幂等结果同样输出空列表 JSON。
- CLI 不单独暴露 `thread unsubscribe`（订阅为连接级，进程退出即清理）；Server 实现可选 `v0.thread.unsubscribe` RPC 供长连接客户端使用。
- 输出约定：成功时 stdout 每行一个确定性 JSON；诊断/错误写 stderr；退出码 `0` 成功、`1` RPC/应用/传输错误、`2` 用法/参数错误。

## Server 启动与生命周期

- 单实例锁：`run/server.lock` 权限 `0600`，使用标准库排他文件锁（`File::try_lock`）；拿不到锁则启动失败。进程崩溃时锁由 OS 释放，不做 PID 猜测。
- 旧 socket 处理：仅当目标确为 socket 文件时才 unlink 后 bind，拒绝删除普通文件；bind 后立即将 socket 权限设为 `0600`。
- 启动顺序：解析配置 → 创建目录并设置权限（目录 `0700`、数据库与 socket `0600`）→ 获取单实例锁 → 打开/校验存储（检测到旧 schema 如 M1 v3/pre-P5 时拒绝启动并提示新建数据目录）→ 自动执行投影重建与 M2 恢复（未终态工具、open turn、待续接/待唤醒工作）→ 重建调度器可运行集合 → bind socket → accept。任一步失败：向 stderr 报错、清理已创建的 socket、非零退出。
- 不引入信号处理依赖：进程终止采用默认行为，下次启动按上述规则清理旧 socket；正常退出与测试 drop 时 unlink socket。

## MCP 的位置

- 内核作为 **MCP client**：管理外部 MCP server，向 Thread 暴露工具（M4 实现，见 [`tools.md`](tools.md)）。
- 内核附带薄的 **MCP server 适配器**，让 MCP 客户端可以向 Bot 投递消息；MCP 不是内核主控制协议。
- v0 不限制 MCP 工具权限、不做沙箱；唯一例外是记忆必须在 Bot 间逻辑隔离，见 [`memory-store.md`](memory-store.md)。

## 约束

- **INV-KERNEL-1**：内核不得包含 UI、渠道接入或具体业务逻辑。
- **INV-KERNEL-2**：所有外部状态变更与事件订阅必须经 client 协议进入 Server，不存在绕过内核直接操作内核状态的合规路径。
- **INV-KERNEL-3**：Bot 间记忆隔离由内核强制实施，任何 Bot 不得通过内核提供的接口读取另一个 Bot 的记忆。
- **INV-KERNEL-4**：内核通过 `ModelDriver` 接口调用模型，不直接依赖任何模型供应商 SDK 类型，见 [`models.md`](models.md)。
- **INV-KERNEL-5**：M1 阶段约束（仅保留作 M1 阶段说明与既有 M1 测试引用，不再约束 M2 及之后运行时）：M1 运行时对模型请求执行单飞守卫，同一时刻至多一个模型请求处于进行中；该守卫是 `scheduler.md` 槽位模型在 M1 的保守子集，M2 起由 `INV-SCHED-1` 的完整全局+模型池槽位模型统一约束。

## 待定问题

暂无。
