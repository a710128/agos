# 内核边界与系统结构

状态：accepted（2026-12-28）

## 范围

负责：内核与用户态边界、内核职责清单、客户端-服务端总体结构、Server 运行模型与启动生命周期、M2 运行时架构、运行目录与配置（scheduler/retry/recovery）、CLI 表面、M2/M3/M4 阶段边界、MCP 在内核中的位置。

不负责：协议编码细节（见 `protocol.md`）、调度算法与指标字段（见 `scheduler.md`）、记忆机制（见 `memory-store.md` / `memory-retrieval.md`）、存储引擎与事件 schema（见 `persistence.md`）、生命周期/inbox/中断语义（见 `threads.md`）、工具实现与 fake 契约（见 `tools.md`）、重试公式（见 `models.md`）。

## 内核职责

内核只包含以下必须由系统统一保证的能力：

1. **Bot / Thread / Subthread 生命周期**：创建、管理、消息投递、inbox 与 tombstone 级联，见 [`threads.md`](threads.md)。
2. **调度与并发**：模型请求槽位、数字优先级与继承、队列准入、全局重试等待、中断/转后台调度收敛、调度指标，见 [`scheduler.md`](scheduler.md)。
3. **记忆子系统**：命名空间隔离、记忆文件、维护线程、检索接入，见 [`memory-store.md`](memory-store.md) 与 [`memory-retrieval.md`](memory-retrieval.md)（M3）。
4. **持久化与恢复**：事件日志、检查点、待交付 inbox、工具/Job ledger 与恢复，见 [`persistence.md`](persistence.md)。
5. **模型调用驱动**：按统一内部格式调用模型、归一化响应、错误分类与可配置重试退避，见 [`models.md`](models.md)。
6. **工具代理与 MCP client**：执行工具调用、Job 后台观察与结果记录，见 [`tools.md`](tools.md)（M2 为持久化底座、fake 测试工具与端口，真实执行 M4）。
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
- 所有外部交互通过 **Client** 连接 Server 完成，包括发送/控制 inbox、订阅流式事件、生命周期/中断/后台操作、查询调度指标、注入定时器/webhook 消息。
- v0 只提供 CLI client，用于验证完整闭环；协议细节见 [`protocol.md`](protocol.md)。
- Server 采用纯 `std` 线程模型（不引入 tokio）：每连接一个读线程与一个写线程/通道，同一连接上的请求按接收顺序处理，多连接可并发；日志写 stderr，Server 前台运行不 daemonize。

### M2 运行时架构

- **调度策略核心**：`agos-scheduler` 单线程确定性状态机（crate 不创建线程，由内核宿主线程按事件/命令队列串行驱动），只依赖 `agos-domain` + `std`，持有内存 `Ready` 队列、全局重试等待队列、等待关系与槽位计数；队列/等待边不持久化，重启由内核从 storage 重建可运行集合并按持久事件序喂入。调度核心是**纯内存、无 I/O 阻塞的命令循环**：不访问 SQLite/文件/网络，不调用 storage/ModelDriver/工具执行器/协议/Server，不启动线程、不 sleep、不等待真实时间、不创建定时线程、不持跨 I/O 锁、不在命令处理内执行阻塞存储查询/模型/工具调用/阻塞锁/阻塞通道等待；调度核心线程空闲时仅阻塞等待内核提供的事件队列（不轮询、不持锁）。所有耗时操作与真实时钟计时均由内核协调层/工作线程及全局时间事件触发线程执行，内核把事件/状态变化投递事件队列并分发返回的派发指令。依赖边界与实现入口见 [`repository.md`](repository.md)，算法见 [`scheduler.md`](scheduler.md)。
- **内核编排与 worker**：内核协调层负责存储读写事务、模型/工具 I/O、工作线程生命周期，以及**唯一一个全局的基于时间的事件触发线程（time-based event trigger thread）**；该线程位于 scheduler 线程之外，统一处理等待超时、重试等待到期等所有定时事件，按真实时钟（测试可用可控/注入时钟）计算到期时间并把事件/命令投递到调度核心事件队列，取消/清理后的定时项移除不再触发。所有改变持久状态的 RPC/命令/工具结果成功响应必须在 SQLite 写事务提交成功后才返回/发送，失败回滚无部分事件；提交后异步部分仅做模型/工具取消、等待工作线程退出、模型槽位释放与丢弃迟到结果。内核从 storage 查询可运行工作集与状态变化后以内存命令投递调度核心，调度核心原子授予全局与匹配模型池槽位（`0` 不限）后返回派发指令，工作线程执行已获槽的模型调用，并把完成/失败/取消/中断回报为命令；槽位在工作线程/驱动实际返回后幂等释放（不提前复用、不阻塞调度命令循环）。任一模型/工具等待或存储 I/O 不得阻塞调度核心命令循环；多 Bot 可并行调度，不限制单 Bot、不人为串行，不存在 Bot 并发配额。
- **Inbox 与 Step**：输入经持久 inbox 入队（`user`/`synthetic`、`delivery=steer|queue`、`wake`），在安全 Step 边界提升交付为可见 canonical 消息（无 `promoted_seq`，交付同事务删待交付行 + 插消息）；模型响应提交后按需释放槽位；前台 `fake_subagent` 阻塞等待子线程或 `wait` 工具等待关联子线程的后台任务时 Thread 阶段为 `WaitingChild`（等待边/优先级继承）；其余工具执行（普通工具并发执行、前台 `fake_shell` 阻塞、`wait` 等待非子线程后台任务）阶段为 `RunningTools`；同一 Step 同时存在前台子线程等待与其他工具时按 [`scheduler.md`](scheduler.md) 规则 `WaitingChild` 优先；`WaitingChild` 与 `RunningTools` 均不占模型槽。工具结果持久化后回到 `Ready` 重新申请槽位或续接下一模型请求 turn；后台 Job 独立运行并以合成（synthetic）inbox 通知或活跃 `wait` 工具结果返回（有活跃 `wait` 取得结果时抑制重复合成通知，见 [`threads.md`](threads.md) 与 [`persistence.md`](persistence.md)）。
- **中断与转后台**：`v0.thread.interrupt` 为**同步持久化 + 异步取消**：RPC 返回前，内核在同一 SQLite 写事务中按 [`persistence.md`](persistence.md) 顺序关闭目标及活跃后代（Agos 扩展递归）的未终态工具/关联 Job/剩余后台 Job/开放 turn，写入 `tool.call.failed(cancelled)`、`job.completed(cancelled)`（不投递 synthetic 通知）、对应 `is_error=true` 工具结果 `message.appended`、`model.failed(cancelled)`/必要 `step.checkpointed` 及每受影响 Thread 的 `execution.interrupted(reason="user")`；事务提交成功后才返回 `{interrupted:boolean}`（失败返回内部错误且无部分事件）。提交后内核立即投递调度清理内存命令并异步通知在途模型调用取消（取消令牌/驱动取消）与工具/Job 工作取消；RPC 不等待模型/工具退出，模型槽位在工作线程/驱动实际返回后幂等释放，迟到结果/完成通知丢弃；Thread 保持 Active、不写 tombstone、保留 inbox/历史、不自动续跑（需新 send/steer/resume 或 `resume=true` 且可提升 steer 才启动新执行）；空闲/重复/tombstone 返回 false 且无事件。`v0.thread.background` 在同一 SQLite 事务提交 `job.backgrounded`/原工具 running 结果与消息/转后台系统提醒后才返回，把阻塞前台 Job 转后台，仅移除被转后台前台调用自身的等待引用；仅当该等待边无其他活跃等待引用（例如并发 `wait`）时才删除等待边、父线程退出 `WaitingChild` 并递归重算/还原子线程优先级（子线程继续运行）；随后注册合成通知并向 Thread 入队系统提醒。生命周期强制终止在单事务提交 tombstone；迟到结果由存储层非 Active/终态检查拒绝。
- **重试与恢复**：可重试模型失败只在内存记录 `attempt_count`/`last_error`/`next_attempt_at`，按 `[retry]` 配置（默认无限重试，退避 2s/2x/10s 上限/±20% 确定性抖动/Retry-After 15min 上限）进入全局重试等待队列（无大小限制、不计入 `max_queued_turns`），不写事件、不写 `model.requested`、不落库；重启后从最后持久化检查点重置重试状态。启动恢复清理过期未完成工具（统一 `cancelled`）、取消/通知未终态后台 Job（不重跑、子线程不自动恢复）、关闭子线程未完成工作、对顶层未终止且未被用户中断的 turn 注入重启续接说明合成消息并按 `[recovery].max_restart_resume_attempts`（默认 10）自动续跑，超限写 `resume_exhausted` 终态错误。事件与顺序见 [`persistence.md`](persistence.md)，错误/恢复规则见 [`models.md`](models.md)。
- **事件枢纽**：每 Thread 订阅的 `v0.thread.event` 按全局 `seq` 推送，支持 `after_seq` 重放（turn、tool、inbox.delivered、tombstone 事件）与原子订阅切换，规则见 [`protocol.md`](protocol.md)。listener 回调不得在持有内核锁时同步重入内核既有约束继续适用。
- **测试用 fake 工具与 `wait`**：M2 仅提供 `fake_echo`/`lookup`、`fake_gate`、`fake_shell`、`fake_subagent` 与 `wait`（内核/测试工具，非可后台，Agos 扩展）测试支持代码（位于 kernel/test 辅助，不创建 `agos-tools`，见 [`tools.md`](tools.md) 与 [`repository.md`](repository.md)）；真实工具/权限/workspace/MCP/完整模型工具循环在 M4。`wait` 是模型工具，不经 RPC/CLI 暴露，使用普通工具调用事件，不占模型槽。
- **阶段边界**：M2 不实现记忆子系统（唤醒顺序中记忆同步/事前检索为无操作扩展点，M3 落地）、不实现真实工具执行/MCP（M4 落地）、不实现上下文压缩/上下文溢出（TODO(M-compaction) 契约见 [`threads.md`](threads.md)、[`persistence.md`](persistence.md)、[`tools.md`](tools.md)）、不提供公开 fork RPC/CLI（仅内部/测试 API 与 `fake_subagent` fork 模式）。M1 的单飞守卫与单唤醒工作线程串行执行已被上述调度架构取代，不再作为当前行为。

## 运行目录与配置

- 数据主目录按优先级选择：`--home` 参数 > `AGOS_HOME` 环境变量 > 平台默认目录（macOS 为 `~/Library/Application Support/agos`；Linux 为 `${XDG_STATE_HOME:-~/.local/state}/agos`）。
- 主目录内容：
  - `config.toml`：仅 Server 读取的配置文件，默认路径 `<home>/config.toml`，`--config` 可覆盖；默认路径不存在时使用默认值继续，显式 `--config` 指定的文件不存在或不可读时 Server 启动失败（非零退出并向 stderr 输出清晰错误）；
  - `data/agos.db`（以及 WAL/SHM 伴随文件）：SQLite 数据库，见 [`persistence.md`](persistence.md)；
  - `run/agos.sock`：Unix domain socket；
  - `run/server.lock`：Server 单实例锁。
- 目录权限为 `0700`；socket 与数据库文件权限为 `0600`。
- Server 配置为 TOML；顶层配置键与默认值：

| 配置键 | 类型/校验 | 默认值 | 环境变量 | 说明 |
|---|---|---|---|---|
| `socket` | 路径字符串 | `<home>/run/agos.sock` | `AGOS_SOCKET` | socket 路径 |
| `mock_script` | 路径字符串 | 无 | `AGOS_MOCK_SCRIPT` | M2 Mock 脚本路径 |
| `log_level` | `error`/`warn`/`info`/`debug` | `info` | `AGOS_LOG_LEVEL` | 日志级别 |
| `scheduler.max_concurrent_requests` | 整数 `>= 0` | `0` | `AGOS_SCHEDULER_MAX_CONCURRENT_REQUESTS` | 全局模型请求并发上限；`0` = 不限制 |
| `scheduler.max_queued_turns` | 整数 `>= 0` | `1024` | `AGOS_SCHEDULER_MAX_QUEUED_TURNS` | 全局调度就绪排队 turn 上限（仅计 `Ready`/`QueuedForSlot`，不含重试等待队列） |
| `retry.max_retry_attempts` | 整数；`<0` 不限 | `-1` | `AGOS_RETRY_MAX_RETRY_ATTEMPTS` | 首次之后最大重试次数；`0` = 不重试，`N` = 最多 N 次重试，负数无限制 |
| `retry.max_timeout_retries` | 整数；`<0` 不限 | `-1` | `AGOS_RETRY_MAX_TIMEOUT_RETRIES` | 仅超时类错误的重试上限（opencode 最新实现固定 3 次，Agos 可配置且默认不限） |
| `retry.initial_delay_ms` | 整数 `>= 0` | `2000` | `AGOS_RETRY_INITIAL_DELAY_MS` | 首次重试基础延迟（毫秒） |
| `retry.backoff_multiplier` | 整数 `>= 1` | `2` | `AGOS_RETRY_BACKOFF_MULTIPLIER` | 指数退避倍率 |
| `retry.max_delay_ms` | 整数 `>= 1` | `10000` | `AGOS_RETRY_MAX_DELAY_MS` | 基础退避上限（毫秒，对齐 opencode 最新实现 10 秒上限） |
| `retry.jitter_fraction` | 浮点 `0.0..=1.0` | `0.20` | `AGOS_RETRY_JITTER_FRACTION` | 确定性抖动比例（±，对齐 opencode 最新实现约 ±20%） |
| `retry.retry_after_max_ms` | 整数 `>= 0` | `900000` | `AGOS_RETRY_RETRY_AFTER_MAX_MS` | `Retry-After` 钳制上限（15min） |
| `recovery.max_restart_resume_attempts` | 整数 `>= 0` | `10` | `AGOS_RECOVERY_MAX_RESTART_RESUME_ATTEMPTS` | 每次重启/每个触发周期内顶层未终止 turn 的自动恢复尝试次数上限（`turn.resumed` 次数）；超限写 `resume_exhausted` |

- `[[scheduler.model_pools]]` 为可选配置数组，每项字段 `name`、`driver`、`model`、`max_concurrent_requests`（必填，`>= 0`，`0` = 不限制）；`name` 唯一非空，`driver`/`model` 为非空字面量或含 `*` 简单通配模式；模型池仅允许通过 `config.toml` 配置，M2 不提供环境变量或 CLI 覆盖。`[scheduler]`/`[retry]`/`[recovery]` 与池项的未知键、越界值、重复名称、非法模式均为启动配置错误。
- 配置优先级：命令行参数 > 环境变量 > `config.toml` > 默认值。M2 Server 支持 `--home`、`--socket`、`--config`、`--mock-script`；调度/重试/恢复配置无专用 CLI 参数，仅通过环境变量与 `config.toml` 覆盖。
- 路径解析：`config.toml` 中的相对 `socket` 路径相对 home 目录解析；命令行 `--socket` 与环境变量 `AGOS_SOCKET` 中的相对路径按进程当前工作目录解析。`mock_script` 为相对路径时：来自 `config.toml` 的相对 config 文件所在目录解析，来自 `--mock-script` 或 `AGOS_MOCK_SCRIPT` 的相对进程当前工作目录解析；绝对路径直接使用。
- `mock_script` 指向的脚本缺失/不可读，或文件存在但 JSON 非法、不符合 [`models.md`](models.md) Mock 契约时，Server 启动失败（非零退出并向 stderr 输出清晰错误）。仓库根 `examples/` 提供示例脚本，例如 `examples/mock-echo.json`。
- `log_level` 取值限定 `error`、`warn`、`info`、`debug`；日志写 stderr，stdout 保留给 CLI JSON 输出。
- 依赖边界：只有 Server 读取 `config.toml`，Server 可为解析 `config.toml` 引入 `toml` 依赖；CLI 不读 `config.toml`，使用纯 `std` 参数解析，不新增外部 CLI 解析库。
- 测试必须使用临时 home 目录并注入时钟/ID，不得读写仓库目录或用户真实 profile 目录。
- 调度核心无 I/O 阻塞架构守卫与测试：manifest 依赖检查只允许 `agos-scheduler` 使用 `agos-domain` 与 `std`（禁止 storage/IO/协议/模型/Server/`tokio`/第三方 crate）；纯策略单测无真实 I/O、无真实睡眠、不创建线程并使用注入时钟/手动 tick 确定性通过；内核集成测试覆盖调度核心单线程串行处理调度命令/槽位分配 while 某个模型工作线程处于阻塞（其他命令、其他 Thread 槽位分配、取消/定时事件、中断清理不被阻塞），以及中断事务提交返回后立即崩溃重启不自动恢复且槽位仅在工作线程/驱动实际返回后释放；验证全局唯一基于时间的事件触发线程（可控时钟/真实时间线程）到点投递等待超时/重试到期、取消后不再触发，scheduler 线程只等待事件队列（不 sleep/不轮询/不创建定时线程），纯策略单测不带真实定时线程；验证所有改变持久状态响应/工具结果先提交事务再返回（失败回滚）、返回后立即 SIGKILL 重启状态一致、并发/同刻事件按提交顺序确定、`wait` 等待边/完成/优先级由调度命令原子处理且无残留边/优先级泄漏；code review checklist 禁止命令处理内出现任何阻塞调用/锁/通道等待。

## CLI 表面

- 二进制 `agos` 只做 Client，只依赖 `agos-client`，且 `agos-client` 只依赖 `agos-protocol`（见 [`repository.md`](repository.md) 的 `INV-REPO-3`）；全局选项 `--socket` 或 `--home` 选择连接目标。
- CLI 不读取 `config.toml`；连接 socket 按 `--socket` > `AGOS_SOCKET` > 由 home 推导的 `<home>/run/agos.sock` 解析，home 按 `--home` > `AGOS_HOME` > 平台默认目录；同时给出 `--home` 与 `AGOS_SOCKET` 时仍按该优先级使用 `AGOS_SOCKET`。
- 子命令：
  - `bot create [--name N] [--priority P]`（`P` 为 0–255 整数，默认 128）；`bot get BOT_ID`；`bot delete BOT_ID`；
  - `thread create BOT_ID [--title T]`；`thread get THREAD_ID`；
  - `thread send THREAD_ID --text TEXT [--text TEXT ...] [--delivery steer|queue] [--no-wake] [--dedup-key K]`：默认 `delivery=steer`、`wake=true`，`--no-wake` 置 `wake=false`；
  - `thread terminate THREAD_ID`；`thread delete THREAD_ID`；`thread interrupt THREAD_ID [--resume]`；
  - `thread background THREAD_ID`；
  - `thread inbox THREAD_ID`；`thread inbox cancel THREAD_ID MESSAGE_ID`；`thread inbox steer THREAD_ID MESSAGE_ID`；`thread inbox queue THREAD_ID MESSAGE_ID`；
  - `thread subscribe THREAD_ID [--after-seq N] [--follow]`：先输出 subscribe 结果 JSON 行，再逐行输出重放事件 JSON；`v0.thread.replay_complete` 是控制通知不打印到 stdout，stdout 只输出 subscribe 结果与 `v0.thread.event` 事件通知 JSON（含 turn、tool.call.*、inbox.delivered、thread.terminated/thread.deleted 事件）。不带 `--follow` 时收到该订阅的 `v0.thread.replay_complete` 后退出并关闭连接；带 `--follow` 时继续逐行输出实时事件 JSON，直到连接关闭或被中断；`--after-seq` 未指定时重放为空，但同样收到 `v0.thread.replay_complete`；
  - `scheduler metrics`：支持全局 `--socket`/`--home`，调用 `v0.scheduler.metrics` 并在 stdout 输出纯结果 JSON（`SchedulerMetrics` 对象，字段见 [`scheduler.md`](scheduler.md)）；
- 生命周期子命令 `bot delete`、`thread terminate`、`thread delete` 成功时 stdout 输出结果 JSON（含 `affected_thread_ids`）；重复调用的幂等结果同样输出空列表 JSON。`thread interrupt` 输出 `{interrupted}`；`thread background` 输出 `{backgrounded_job_ids}`；inbox 子命令输出 `{items}` 或 `{}`。
- CLI 不单独暴露 `thread unsubscribe`（订阅为连接级，进程退出即清理）；Server 实现可选 `v0.thread.unsubscribe` RPC 供长连接客户端使用。
- 输出约定：成功时 stdout 每行一个确定性 JSON；诊断/错误写 stderr；退出码 `0` 成功、`1` RPC/应用/传输错误、`2` 用法/参数错误。

## Server 启动与生命周期

- 单实例锁：`run/server.lock` 权限 `0600`，使用标准库排他文件锁（`File::try_lock`）；拿不到锁则启动失败。进程崩溃时锁由 OS 释放，不做 PID 猜测。
- 旧 socket 处理：仅当目标确为 socket 文件时才 unlink 后 bind，拒绝删除普通文件；bind 后立即将 socket 权限设为 `0600`。
- 启动顺序：解析配置 → 创建目录并设置权限（目录 `0700`、数据库与 socket `0600`）→ 获取单实例锁 → 打开/校验存储（检测到旧 schema 如 M1 v3 或更早旧格式 pre-P5 时拒绝启动并提示新建数据目录）→ 自动执行投影重建与 M2 恢复（过期未完成工具、Job 取消通知、子线程清理、顶层未终止 turn 续接/上限、待交付 inbox、可运行集合）→ 重建调度器 → 绑定 socket → 接受连接。任一步失败：向 stderr 报错、清理已创建的 socket、非零退出。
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
