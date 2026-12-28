# 内核边界与系统结构

状态：accepted（2026-12-28）

## 范围

负责：内核与用户态的边界、内核职责清单、客户端-服务端总体结构、Server 运行模型与启动生命周期、运行目录与配置约定、CLI 表面、M1 运行时边界、MCP 在内核中的位置。

不负责：协议编码细节（见 `protocol.md`）、调度算法（见 `scheduler.md`）、记忆机制（见 `memory-store.md` / `memory-retrieval.md`）、存储引擎细节（见 `persistence.md`）。

## 内核职责

内核只包含以下必须由系统统一保证的能力：

1. **Bot / Thread / Subthread 生命周期**：创建、管理、消息投递与 inbox。
2. **调度与并发配额**：模型请求槽位、优先级、公平性，见 [`scheduler.md`](scheduler.md)。
3. **记忆子系统**：命名空间隔离、记忆文件、维护线程、检索接入，见 [`memory-store.md`](memory-store.md) 与 [`memory-retrieval.md`](memory-retrieval.md)。
4. **持久化与恢复**：事件日志、检查点、inbox 与记忆的持久状态，见 [`persistence.md`](persistence.md)。
5. **模型调用驱动**：按统一内部格式调用模型并归一化响应，见 [`models.md`](models.md)。
6. **工具代理与 MCP client**：执行工具调用并记录结果，见 [`tools.md`](tools.md)。
7. **定时器原语**：在指定时间或空闲条件满足时向 Thread 投递消息；定时策略本身可以由用户态配置。

## 内核之外

以下功能属于用户态，必须基于内核接口构建，不得进入内核：

- UI、聊天渠道、webhook 接收器等客户端。
- 具体 MCP server 的实现与部署。
- 业务 Agent、提示词策略、工作流编排。
- 面向用户的接入层与外部协议适配（除非是内核必须掌握的模型/工具协议边界）。

**边界判定**：需要内核状态、跨 Bot 隔离、持久恢复或并发调度的能力才考虑进内核；否则优先做成用户态程序。新增内核职责必须有 ADR。

## 客户端-服务端结构

- 内核是一个长期运行的 **Server** 进程，持有全部持久状态并执行调度。
- 所有外部交互通过 **Client** 连接 Server 完成，包括发送用户消息、订阅流式事件、注入定时器/webhook 消息。
- v0 只提供一个 CLI client，用于验证“发送消息并收到回复”的完整闭环。
- 客户端协议细节见 [`protocol.md`](protocol.md)。
- M1 Server 采用纯 `std` 线程模型（不引入 tokio）：每连接一个读线程与一个写线程/通道，同一连接上的请求按接收顺序处理，多连接可并发；所有唤醒由单个 wake worker 串行调用内核 `run_wake_turn`。Server 前台运行，不 daemonize；日志写 stderr。

## 运行目录与配置

- 数据主目录按优先级选择：`--home` 参数 > `AGOS_HOME` 环境变量 > 平台默认目录（macOS 为 `~/Library/Application Support/agos`；Linux 为 `${XDG_STATE_HOME:-~/.local/state}/agos`）。
- 主目录内容：
  - `config.toml`：仅 Server 读取的配置文件，默认路径为 `<home>/config.toml`，`--config` 可覆盖；默认路径不存在时使用默认值继续，显式 `--config` 指定的文件不存在或不可读时 Server 启动失败（非零退出并向 stderr 输出清晰错误）；
  - `data/agos.db`（以及 WAL/SHM 伴随文件）：SQLite 数据库，见 [`persistence.md`](persistence.md)；
  - `run/agos.sock`：Unix domain socket；
  - `run/server.lock`：Server 单实例锁。
- 目录权限为 `0700`；socket 与数据库文件权限为 `0600`。
- Server 配置项为扁平键 `socket`、`mock_script`、`log_level`；环境变量为 `AGOS_SOCKET`、`AGOS_MOCK_SCRIPT`、`AGOS_LOG_LEVEL`（以及 `AGOS_HOME`）。Server 配置优先级为：命令行参数 > 环境变量 > `config.toml` > 默认值。Server 支持 `--home`、`--socket`、`--config`、`--mock-script`。
- 路径解析：`config.toml` 中的相对 `socket` 路径相对 home 目录解析；命令行 `--socket` 与环境变量 `AGOS_SOCKET` 中的相对路径按进程当前工作目录解析。`mock_script` 为相对路径时：来自 `config.toml` 的相对于 config 文件所在目录解析，来自命令行 `--mock-script` 或环境变量 `AGOS_MOCK_SCRIPT` 的相对于进程当前工作目录解析；绝对路径直接使用。
- `mock_script` 指向的脚本缺失或不可读，或文件存在但 JSON 非法、不符合 [`models.md`](models.md) Mock 契约时，Server 启动失败（非零退出并向 stderr 输出清晰错误）。仓库根 `examples/` 提供符合契约的示例脚本，例如 `examples/mock-echo.json`。
- `log_level` 取值限定为 `error`、`warn`、`info`、`debug`；日志写 stderr，stdout 保留给 CLI JSON 输出。
- 依赖边界：只有 Server 读取 `config.toml`，Server 可为解析 `config.toml` 引入 `toml` 依赖；CLI 不读 `config.toml`，使用纯 `std` 参数解析，不新增外部 CLI 解析库。
- 测试必须使用临时 home 目录并注入时钟/ID，不得读写仓库目录或用户真实 profile 目录。

## CLI 表面

- 二进制 `agos` 只做 Client，只依赖 `agos-client`，且 `agos-client` 只依赖 `agos-protocol`（见 [`repository.md`](repository.md) 的 `INV-REPO-3`）；全局选项 `--socket` 或 `--home` 选择连接目标。
- CLI 不读取 `config.toml`；连接 socket 按 `--socket` > `AGOS_SOCKET` > 由 home 推导的 `<home>/run/agos.sock` 解析，其中 home 按 `--home` > `AGOS_HOME` > 平台默认目录选择；同时给出 `--home` 与 `AGOS_SOCKET` 时仍按该优先级使用 `AGOS_SOCKET`。
- 子命令：
  - `bot create [--name N]`；`bot get BOT_ID`；
  - `thread create BOT_ID [--title T]`；`thread get THREAD_ID`；
  - `thread send THREAD_ID --text TEXT [--text TEXT ...] [--no-wake] [--dedup-key K]`：每个 `--text` 为一个文本块；默认 `wake = true`，`--no-wake` 置为 `false`；
  - `thread subscribe THREAD_ID [--after-seq N] [--follow]`：先输出 subscribe 结果 JSON 行，再逐行输出重放事件 JSON；`v0.thread.replay_complete` 是控制通知，不打印到 stdout，stdout 只输出 subscribe 结果与 `v0.thread.event` 事件通知 JSON。不带 `--follow` 时收到该订阅的 `v0.thread.replay_complete` 后退出并关闭连接（连接关闭自动清理订阅）；带 `--follow` 时收到 `v0.thread.replay_complete` 后继续逐行输出实时事件通知 JSON，直到连接关闭或被中断。`--after-seq` 未指定时重放为空，但同样会收到 `v0.thread.replay_complete`。
- CLI 不单独暴露 `thread unsubscribe`（订阅为连接级，进程退出即清理）；Server 实现可选 `v0.thread.unsubscribe` RPC 供长连接客户端使用。
- 输出约定：成功时 stdout 每行一个确定性 JSON；诊断/错误写 stderr；退出码 `0` 成功、`1` RPC/应用/传输错误、`2` 用法/参数错误。

## Server 启动与生命周期

- 单实例锁：`run/server.lock` 权限 `0600`，使用标准库排他文件锁（`File::try_lock`）；拿不到锁则启动失败。进程崩溃时锁由 OS 释放，不做 PID 猜测。
- 旧 socket 处理：仅当目标确为 socket 文件时才 unlink 后 bind，拒绝删除普通文件；bind 后立即将 socket 权限设为 `0600`。
- 启动顺序：解析配置 → 创建目录并设置权限（目录 `0700`、数据库与 socket `0600`）→ 获取单实例锁 → 打开/迁移存储 → 自动执行 `rebuild_projections` 重建派生视图 → bind socket → accept。任一步失败：向 stderr 报错、清理已创建的 socket、非零退出。
- M1 不引入信号处理依赖：进程终止采用默认行为，下次启动按上述规则清理旧 socket；正常退出与测试 drop 时 unlink socket。

## M1 运行时边界

以下为 M1 的阶段性边界，v0 完成时由后续里程碑的完整实现取代：

- **并发**：M1 内核只提供**单飞（single-flight）模型请求守卫**，同一时刻至多一个进行中的模型请求；完整槽位调度、优先级与配额在 M2 实现，目标约束见 [`scheduler.md`](scheduler.md)。
- **事前检索**：M1 在每次模型请求前保留一个可替换的**事前检索扩展点**，M1 实现为 no-op；完整事前检索与记忆上下文块在 M3 实现，目标约束见 [`memory-retrieval.md`](memory-retrieval.md)。
- **工具与并发轮次**：M1 不含工具调用、工具循环或同 Thread 并发轮次，消息语义与上下文基线见 [`threads.md`](threads.md)。

部分约束在 M1 仅部分覆盖或尚未强制，清单与 v0 完成要求见 [`roadmap.md`](../roadmap.md) 的「M1 范围与验收」。

## MCP 的位置

- 内核作为 **MCP client**：管理外部 MCP server，向 Thread 暴露工具。
- 内核附带一个薄的 **MCP server 适配器**，让 MCP 客户端可以向 Bot 投递消息；MCP 不是内核主控制协议。
- v0 不限制 MCP 工具权限、不做沙箱；唯一例外是记忆必须在 Bot 间逻辑隔离，见 [`memory-store.md`](memory-store.md)。

## 约束

- **INV-KERNEL-1**：内核不得包含 UI、渠道接入或具体业务逻辑。
- **INV-KERNEL-2**：所有外部状态变更与事件订阅必须经 client 协议进入 Server，不存在绕过内核直接操作内核状态的合规路径。
- **INV-KERNEL-3**：Bot 间记忆隔离由内核强制实施，任何 Bot 不得通过内核提供的接口读取另一个 Bot 的记忆。
- **INV-KERNEL-4**：内核通过 `ModelDriver` 接口调用模型，不直接依赖任何模型供应商 SDK 类型，见 [`models.md`](models.md)。
- **INV-KERNEL-5**：M1 运行时必须对模型请求执行单飞守卫，同一时刻至多一个模型请求处于进行中；该守卫是 `scheduler.md` 槽位模型在 M1 的保守子集，M2 实现完整槽位调度后由 `INV-SCHED-1` 统一约束。

## 待定问题

- **Q-KERNEL-2**：v0 是否支持多个 Bot 同时存在并并行调度，还是先允许创建多个但按顺序验证？
