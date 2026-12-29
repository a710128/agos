# 调度与并发

状态：accepted（2026-12-28）

## 范围

负责：模型请求并发槽与模型池、Thread 派生运行阶段、数字优先级与双向等待关系继承、排队顺序与准入、全局重试等待队列、调度器策略核心边界、强制终止/中断与转后台的调度收敛、调度可观测指标。

不负责：Thread 生命周期与 inbox/消息语义（见 [`threads.md`](threads.md)）、事件日志与检查点/Job ledger 格式（见 [`persistence.md`](persistence.md)）、模型错误分类/重试退避与配置（见 [`models.md`](models.md) 与 [`kernel.md`](kernel.md)）、协议 RPC 与配置解析（见 [`protocol.md`](protocol.md) 与 [`kernel.md`](kernel.md)）。

## 槽位与并发许可

- **Slot（并发槽）** 是一次正在进行中的模型请求的许可。所有模型请求在开始前必须**原子获得**全局许可与（若匹配）所属模型池许可，不得超卖。
- 槽位约束只有两处：**全局上限**与**模型池上限**；`0` 表示该约束不限制。v0 不提供 Bot 并发配额配置或约束。
- 模型池按 `(driver, model)` 规则有序首匹配单池：`driver` 与 `model` 为字面量或含 `*` 通配符的模式（`*` 匹配任意长度字符序列，整串匹配，纯 `std` 实现）；未匹配任何池的请求只受全局约束。每条请求最多命中一个池。
- 模型请求完成、失败、被中断/强制取消或 worker panic 时，仅在对应工作线程/驱动实际返回（或 panic 退出）后释放槽位；释放必须幂等并由 RAII guard 防止泄漏，不提前复用槽位。
- **工具调用、RunningTools、WaitingChild、等待用户消息、RetryWait 以及后台 Job 工作均不占用模型槽位**（`INV-SCHED-2`）。一个 Step 由一次模型调用及其后的工具调用阶段组成，Step 是调度与检查点边界；模型响应结束是调度点，产生工具调用时释放槽位进入 `RunningTools`，工具结果全部终态后回到 `Ready` 重新申请槽位。

## 配置与准入

- 调度配置使用嵌套 TOML，一次到位、无旧扁平键兼容：

```toml
[scheduler]
max_concurrent_requests = 0   # 全局并发上限；0 = 不限制
max_queued_turns = 1024       # 全局调度就绪排队 turn 上限（不含重试等待）

[[scheduler.model_pools]]
name = "mock"                 # 唯一非空名称
driver = "mock"               # driver 模式
model = "*"                   # model 模式
max_concurrent_requests = 0   # 该池上限；0 = 不限制
```

- `max_concurrent_requests` 默认 `0`；`max_queued_turns` 默认 `1024`；`model_pools` 可省略。校验：`max_concurrent_requests >= 0`、`max_queued_turns` 为非负整数、池名称唯一非空、`driver`/`model` 非空、未知键报错。配置优先级与环境变量/CLI 覆盖见 [`kernel.md`](kernel.md) 的「运行目录与配置」。重试退避与恢复次数配置见 [`models.md`](models.md) 与 [`kernel.md`](kernel.md) 的 `[retry]` / `[recovery]`。
- 每个 Thread 同时最多有一个待调度、等待重试或正在执行的 turn；同一 Thread 的后续消息留在持久 inbox，不新增排队条目；`delivery` 的 `steer`/`queue` 只决定输入何时在安全 Step 边界提升为可见消息，不改变调度排队上限语义（见 [`threads.md`](threads.md)）。
- `max_queued_turns` **只限制调度就绪排队**：按 `Ready` + `QueuedForSlot` 的 turn 数计（每 Thread 至多一条；不含 `RetryWait`/全局重试等待队列、也不含 `RunningModel`/`RunningTools`/`WaitingChild`）。**重试等待队列无大小限制**，不因 `max_queued_turns` 被拒绝或淘汰。当 `v0.thread.send` 会为当前没有调度 turn 的 Active Thread 新建就绪排队条目且全局就绪排队 turn 数已达 `max_queued_turns` 时，`thread.send` 必须返回可重试错误 `-32004`、`agos_code="quota_exceeded"`、`retryable=true`，且不写消息/事件。`wake=false` 的发送与只追加到已有 turn 的 inbox 消息不新建排队条目，不受该上限拒绝；已入队消息不受后续上限影响。

## Thread 运行阶段

Thread 生命周期状态为 `Active` / `Terminated` / `Deleted`（见 [`threads.md`](threads.md)）。调度器只为 `Active` Thread 派生以下阶段：

- `Blocked`：没有可处理消息，等待唤醒；
- `Ready`：有待处理工作，尚未申请槽位；
- `QueuedForSlot`：已申请槽位，等待许可或重新排序；
- `RunningModel`：持有槽位，正在执行一次模型调用；
- `RunningTools`：执行不等待子线程的工具调用阶段（含普通工具并发执行、前台 `fake_shell` 阻塞等待与等待非子线程后台任务的 `wait` 工具），不持有槽位；
- `WaitingChild`：父 Thread 前台调用 `fake_subagent` 阻塞等待，或调用 `wait` 等待关联子线程的后台任务（该 `wait` 目标必须是当前 Thread 自己拥有的后台 Job，且其对子线程 `child_thread_id` 满足 `child.parent_thread_id == 当前 thread_id`；只有创建者父线程可以等待自己的子线程），建立/增加按 `(parent_thread_id, child_thread_id)` 唯一键共享的等待边并在边内记录活跃 `wait_call_ids` 引用集合，触发优先级继承，不持有槽位；任一等待结束只移除自己的 call ID 引用，只有该边最后一个等待结束（完成/失败/取消/超时/中断/终止）才移除等待边并还原优先级；多个并发 `wait` 等待同一子线程共享该边与引用计数。
- `RetryWait`：模型可重试失败后的内部派生等待阶段，等待 `next_attempt_at` 到期，不持有槽位。

**同 Step 多工具阶段规则（确定且互斥）**：派生阶段按优先级取单一值用于调度/指标：存在前台子线程等待边（`waiting_on` 非空）时阶段为 `WaitingChild`（即使同一 Step 内其他工具仍在执行，等待边与优先级继承生效）；否则若存在任何工具执行或前台可后台工具阻塞，阶段为 `RunningTools`；两者都不存在时回到 `Ready`/`QueuedForSlot`/`Blocked`。`WaitingChild` 与 `RunningTools` 都不持有模型槽。`Terminated` / `Deleted` Thread 不进入可运行集。`interrupt` 只停止当前执行与清除排队/重试/在途工作，Thread 保持 `Active` 并回到 `Blocked`（除非 `resume=true` 且存在可提升的 `steer` 输入）。唤醒后、申请槽位前的记忆变更同步与事前检索步骤见 [`threads.md`](threads.md)（M2 为阶段占位）。

## 优先级与继承

- 优先级是 **0–255 整数，0 最高、255 最低**；默认 Bot 优先级为 `128`。Bot 创建时可指定优先级，M2 不提供修改 Bot 优先级 API（见 [`protocol.md`](protocol.md) 与 [`kernel.md`](kernel.md)）。
- Bot 创建的根 Thread 继承 Bot 优先级；内部创建 Subthread 时可指定不超过父 base 的优先级（数值 >= 父 base，允许相等；数值越小优先级越高，比父更高优先级/数值更小非法，范围 `0–255`），不传则继承父 Thread 的 base priority；非法值返回 invalid input / invalid params。每个 Thread 有自己的 `base_priority`。
- **等待关系运行时状态**：等待关系是父子所有权树的子集，每个 Thread 最多只有一个等待它的 Thread——其唯一创建者父线程（`waiters(t)` 至多包含 `parent_thread_id(t)`），不存在多父、祖父、兄弟或 fork 线程直接等待同一子线程；父线程可同时等待多个不同子线程（`waiting_on` 是父线程当前正在等待的子线程集合）。底层等待边按 `(parent_thread_id, child_thread_id)` 唯一建边，且必须满足 `parent_thread_id == child.parent_thread_id`、与父子层级一致且无环；每条边保存非空 `wait_call_ids` 引用集合（活跃阻塞调用 ID：前台 `fake_subagent` 的 call_id 或 `wait` 工具 call_id）。同一父 Thread 对同一子线程有多个并发阻塞调用时共享同一条边并各自加入 call_id，不重复建边；`wait_call_ids` 仅在边存在且非空时有效，边属于运行时/调度状态，不持久化。尝试等待非自己创建的子线程后台任务（兄弟、祖父、fork 派生线程、其他线程）一律返回通用工具错误且不建立等待边、不泄露跨线程状态。
- 优先级继承：只有子线程的唯一创建者父线程可以等待它；当父线程 `p` 正在等待其直接子线程 `t`（等待边 `(parent_thread_id(t), t)` 的 `wait_call_ids` 非空）时，`t` 继承 `p` 的有效优先级（`p` 自身若被祖父母等待则已递归提升）；父线程同时等待多个子线程时各子线程分别继承其有效优先级。可递归定义为：

```text
effective_priority(t) = min(
  base_priority(t),
  effective_priority(parent_thread_id(t))  # 仅当父线程正在等待 t 且等待边有活跃 wait_call_ids
)
```

数值越小优先级越高，支持多级祖先等待传播。当等待边建立/解除（含同一父线程对同一子线程的 `wait_call_ids` 最后一个引用变化）、转后台（`thread.background`）、中断、强制终止，或任一祖先优先级变化时，在受影响子树上**递归重算**有效优先级；所有有效优先级发生变化的排队/重试等待项必须从当前队列移除并按新优先级重新插入（保留原 wake 序号，保证同级更早 wake 仍在前）。正在 `RunningModel` 的请求不因优先级变化被抢占（不抢占原则），但更新其记录的优先级供后续等待/下一次调度使用。`INV-SCHED-4` 与 [`threads.md`](threads.md) 的 `INV-THREAD-5` 按此规则实现。
- **子线程转后台/等待结束**：父 Thread 通过 `thread.background` 将正在阻塞它的前台 `fake_subagent` 转后台，或**子线程正常完成/失败/被中断/被强制终止**，或通过 `wait` 工具等待子线程任务结束/超时/被取消/被中断/强制终止时，结束对应等待调用并只从等待边 `(parent_thread_id, child_thread_id)` 的 `wait_call_ids` 中移除该调用的引用；只要该边仍有其他活跃引用，保留等待边、父 Thread 仍为 `WaitingChild` 且子线程保持优先级提升；只有该边最后一个引用移除时才删除等待边并递归重算子树优先级，子线程恢复原有效优先级。父线程若仍等待其他子线程，则继续处于 `WaitingChild` 并分别保持那些边的优先级提升。子线程本身在转后台后继续运行，完成/失败/取消通过合成（synthetic）持久 inbox 消息或 `wait` 工具结果反馈（见 [`threads.md`](threads.md) 与 [`tools.md`](tools.md)）。
- **等待超时语义**：前台工具调用（含前台 `fake_subagent`/`fake_shell` 阻塞）**没有隐式等待超时**，只能等完成、被中断/强制终止，或被用户 `thread.background` 转后台；显式 `wait` 工具支持可选 `timeout_ms`：到期只结束本次等待调用（移除其边引用，必要时删边/递归还原优先级），不取消后台 Job、不把任务转后台、不消费结果，返回成功工具结果（`tool.call.completed(status="ok")`，带 `timed_out: true`、`metadata.job_id/status="running"` 与确定性超时提示文本）；任务继续运行，之后无活跃 wait 时终态按正常 synthetic 通知投递。不存在“等待超时即转后台继续”的语义。后台 Job 的执行超时（如 `fake_shell` 的 `timeout`）由工具工作自身取消/终止并返回结果，不改变父等待边（见 [`tools.md`](tools.md)）。

## 调度顺序与不抢占

- 所有待调度请求在就绪队列中按 **effective_priority 升序（0 最高）**排序；同等有效优先级按**更早 wake**（调度核心分配的确定性 wake 序号，先到先服务）排序。候选选择在可原子取得全局与匹配模型池许可的可调度候选集合内按同一 `(effective_priority, wake_seq)` 顺序进行；被池许可阻塞而跳过的候选保留原队列位置与顺序，待许可释放后按原顺序优先。
- **候选扫描与模型池已满跳过规则**：派发时按上述 `(effective_priority, wake_seq)` 顺序扫描就绪队列；若当前最高优先候选所需“全局 + 匹配模型池”许可无法原子取得（例如其匹配模型池已满），该候选必须保持在原队列位置等待，**跳过它继续扫描后续候选**；后续候选若能原子取得自己的全部所需许可（全局 + 其匹配池，或未匹配池时仅全局），允许先于被池许可阻塞的高优先级候选运行。被越过的候选不视为被插队：其自身有效优先级、wake 序号与相对队列顺序不变，当所需池许可可用时仍按其有效优先级/wake 顺序优先于同池及其后的可调度候选；同一模型池内仍严格按 `(effective_priority, wake_seq)` 顺序，跨池阻塞候选被越过不改变该顺序。各模型池独立并行，不得因某个池已满而浪费全局槽位，也不得超卖任何池或全局许可（`INV-SCHED-1`、`INV-SCHED-3`）。
- **全局不可得与重新扫描**：若全局槽位许可不可得，则没有候选可运行；槽位/池许可释放、有效优先级变化、新的 wake 到达或重试到期重新入队后，内核再次触发派发并按上述规则重新扫描。被池许可阻塞的候选不得被永久丢弃或改变优先级，也不引入 aging 或防饿死保证。
- **不做 aging、最小份额或跨优先级防饿死**；在可原子取得全局与匹配模型池许可的可调度候选集合内，同有效优先级按 wake 序号 FIFO 公平调度、不得插队；池满被跳过的候选保留原队列位置与顺序，待许可释放后按原顺序优先；不承诺低优先级不被持续到达的高优先级延后（`INV-SCHED-3`、`INV-SCHED-5`）。
- **不抢占在途模型请求**：槽位只在 Step 边界、模型请求完成、失败，或中断/取消后工作线程/驱动实际返回时幂等释放，再按上述顺序分配给等待者（不提前复用槽位）；低优先级排队项按优先级自然重排，不取消已开始请求。调度器内部保留策略接缝，但 v0 抢占策略固定为 `none`。取消只用于生命周期强制终止、用户 `thread.interrupt` 或驱动自身错误/超时。

## 全局重试等待队列

- 模型可重试失败由内核报告给调度核心；调度核心仅在内存中记录 `attempt_count` 与仅最后一条 `last_error`（供指标与调试日志，不进入持久投影，投影到 ModelDriver 时忽略），按 [`models.md`](models.md) 的配置化退避公式以注入时钟计算 `next_attempt_at`（不 sleep、不使用真随机数）。
- 调度核心维护单一**全局重试等待队列**，无大小限制、不受 `max_queued_turns` 限制，按 `next_attempt_at` 升序、同时间按 wake 序号排序；到期项提升回 `Ready` 队列并保留原 wake 序号与优先级。`RetryWait` 不占槽。
- **可重试失败与重试等待完全不持久化**：不写事件日志、不写 `model.requested`、不写 `turn.started`、不写任何事件/数据库行（不是“每次尝试提交 `model.requested`”）；同一未终止 turn 只在用户请求持久化节点、成功或终态失败等检查点有事件，重试只是同一开放 turn 内重新尝试模型请求，成功/`retry_exhausted` 与既有 `model.requested` 按同一 `turn_id`/`reply_message_id` 配对（详见 [`persistence.md`](persistence.md) 与 [`models.md`](models.md)）。重启后内存重试状态丢失，内核从最后持久化检查点重新发起模型请求（退避与计数重置）；达到配置的重试上限时转为不可重试终态错误。这是刻意取舍。
- 生命周期强制终止与 `thread.interrupt` 必须把受影响 Thread 从 `Ready`、`QueuedForSlot`、`RetryWait` 与 `RunningModel` 中移除；被中断线程保留待交付 inbox 但不自动续跑。

## 调度器策略核心（实现要素）

- `agos-scheduler` 是**纯策略库**，只依赖 `agos-domain` 与 `std`：不访问 SQLite/文件/网络，不依赖或调用 storage/ModelDriver/工具执行器/协议/Server，不启动线程、不调用 sleep、不读取或等待真实时间、不创建定时线程，不持有跨 I/O 的锁，不在命令处理中执行阻塞的存储查询、模型请求、工具执行、同步通道等待或阻塞锁获取；调度核心线程空闲时仅阻塞等待内核提供的事件队列（不轮询、不 sleep、不创建定时线程）；时钟与 ID 由内核注入，确定性可测。依赖边界与实现入口见 [`repository.md`](repository.md)。
- 调度核心实现为**单线程串行命令循环状态机**（crate 不创建线程，由内核宿主线程按内部事件/命令队列串行驱动）：一次只处理一个命令，命令内原子更新内存状态、做确定性内存决策并返回非阻塞派发指令；命令处理期间禁止任何阻塞调用（含同步存储查询、模型/工具调用、sleep、阻塞锁、阻塞通道发送/等待）；调度核心线程空闲时**只阻塞等待内核提供的事件队列**作为事件来源（不轮询、不自行 sleep、不创建定时线程、不持锁、不阻塞其他子系统）。所有耗时操作（存储读写事务、模型调用、工具执行、等待子线程/后台任务、真实时钟计时）均由内核协调层/工作线程及全局时间事件触发线程执行；内核把可运行集合、状态变化、工作线程完成/取消/定时事件投递为内存命令/事件；内核按调度指令通知工作线程，结果再以命令回队；任一模型/工具等待不得阻塞调度命令循环。
- 内部结构：按 `(effective_priority, wake_seq)` 排序的 `Ready` 优先队列；按 `next_attempt_at` 排序的全局重试等待队列；全局与模型池槽位计数；Thread 派生阶段表与等待关系表。槽位许可是原子 acquire（全局 + 匹配池；`0` = 无限），释放幂等/RAII 防泄漏；模型槽位仅在工作线程/驱动实际返回后由完成回报命令幂等释放，调度核心不等待其退出、不阻塞命令循环。工作线程只在取得许可后执行模型调用，完成/失败/取消/中断回报策略核心；后台 Job 不申请模型槽，仅回报运行/后台计数。真实时钟的等待超时、重试等待到期等所有定时事件不在 scheduler 线程内计时：由位于 scheduler 线程之外的全局唯一**基于时间的事件触发线程（time-based event trigger thread）**统一处理，按真实时钟（测试可注入/可控时钟）计算到期时间并把事件/命令投递到 scheduler 事件队列，取消/清理后的定时项移除不再触发；scheduler 线程只等待事件队列，不 sleep、不轮询、不创建定时线程。
- `WaitingChild` 支持：内核通知父 Thread 开始/结束等待某子线程（含前台 `fake_subagent` 阻塞、等待关联子线程后台任务的 `wait` 工具、`thread.background`、完成/失败/超时/中断/终止）；等待边只能连接直接父子（`parent_thread_id == child.parent_thread_id`，一个子线程至多一个等待者即其父线程），按 `(parent_thread_id, child_thread_id)` 唯一建边并维护 `wait_call_ids` 引用集合；调度核心按继承规则重算有效优先级并重排，只有某条边的最后一个等待引用消失才删边/还原该子线程优先级（父线程等待其他子线程的边不受影响）。等待非子线程后台任务的 `wait`（如 `fake_shell`）不建立子线程等待边，只处于工具等待阶段且不占槽。
- **等待边与完成/超时的调度命令原子处理**：所有 `wait` 开始/结束/超时、并发引用增减、子线程完成/失败、`thread.background`、`interrupt`、`terminate/delete` 清理与有效优先级重算均作为调度核心单线程串行命令循环中的命令处理，命令内原子更新等待边 `wait_call_ids`、`WaitingChild` 阶段、子线程优先级与队列排序并返回结果/派发指令，不把中间状态暴露给其他调度命令；结果类事件由内核按持久化事务提交规则提交后再返回/发送。有序规则：子线程先完成（终态已提交）→ `wait` 命令发现已终态，直接返回结果、不建边、不提升优先级；`wait` 注册后子线程完成→完成命令在同一命令处理中原子结束该 wait、形成结果、仅当最后引用移除时删边并还原优先级；`timeout` 与完成同刻按持久层单写者提交顺序且先检查 Job 终态，已终态返回结果不误报 `timed_out`；并发 `wait` 共享边以引用计数，任一结束只移除自身引用，最后引用结束才删边/还原；`thread.background`/`interrupt`/`terminate` 清理命令按同规则只移除对应引用（必要时删边/还原）；重启不携带任何内存等待边，不自动提升无活跃等待引用的子线程优先级。

## 强制终止、转后台与中断

- 生命周期操作（`v0.thread.terminate`、`v0.thread.delete`、`v0.bot.delete`）在同一 SQLite 写事务内先关闭受影响 Thread 的未终态工作并写 tombstone、更新投影状态后提交；RPC 返回时 tombstone 已提交，**不等待在途 Step**。事件顺序与事务细节见 [`persistence.md`](persistence.md)，生命周期语义见 [`threads.md`](threads.md)。强制终止沿 `parent_thread_id` 递归覆盖目标及其全部 Subthread；提交后内核通知调度核心移除受影响 Thread 的全部队列/重试/运行项并发出取消；模型槽位在工作线程/驱动实际返回后幂等释放（不提前复用、不阻塞调度命令循环），清除子树内外所有相关等待边并递归重算外部等待者优先级，忽略迟到结果、不自动重试；工具/Job 尽力取消、不等待、已发生副作用不回滚（v0 无补偿）；待交付 inbox 保留只读、不消费、不再调度。`cancel_count` 记录由此取消的 turn 数。
- `v0.thread.background {thread_id}`：参考 opencode 最新实现 `Session.background`，把当前正阻塞该 Thread 的前台可后台工具（`fake_shell`/`fake_subagent`）转为后台 Job 观察，返回前在同一 SQLite 写事务原子提交 `job.backgrounded`、原工具 running 结果与结果消息、转后台系统提醒 `inbox.enqueued`，提交成功后才返回 `backgrounded_job_ids`（失败回滚无部分事件）；不取消 Job 工作；阻塞中的工具调用以成功结果返回 `status="running"`（已转后台）（见 [`tools.md`](tools.md)），仅移除被转后台的那个前台等待调用自己的等待引用；仅当该等待边上没有其他活跃等待引用（例如其他并发 `wait`）时才删除等待边、父线程退出 `WaitingChild` 并递归重算/还原子线程优先级，子线程继续运行；注册完成通知（合成 inbox，默认 `delivery="steer"`、`wake=true`）；同时向该 Thread 入队一条确定性系统合成提醒（默认 `steer`/`wake`）说明有工作被转后台。等待边引用移除/优先级还原在提交后由调度核心串行命令处理，不出现半转换；无阻塞前台 Job 时为空操作返回空列表且无事件；不影响模型执行本身，不释放模型槽（此时不持有模型槽）。`thread.background` 不写入 `interrupt`/取消终态事件。
- `v0.thread.interrupt {thread_id, resume?: bool}`：停止该 Thread（并递归到活跃后代，Agos 扩展；opencode 最新实现仅在工具级传播子线程，Agos 因生命周期递归语义一并传播）当前执行意图。**同步持久化 + 异步取消**：RPC 返回前，内核必须在同一 SQLite 写事务中按 [`persistence.md`](persistence.md) 的单 Thread 关闭顺序（目标及活跃后代按根先于后代前序、同层 `thread_id` 升序）同步关闭未终态工具/Job 与开放 turn：逐未终态工具写 `tool.call.failed(cancelled)`（含 `wait` 自身）、关联未终态 Job `job.completed(cancelled)`（不投递 synthetic 通知）、对应 `message.appended` `is_error=true` 取消工具结果消息，关闭剩余已后台未终态 Job（`job.completed(cancelled)`，不投递 synthetic 通知），为未响应 `model.requested` 写 `model.failed(cancelled)`、必要已响应工具阶段写 `step.checkpointed` 收尾，最后为每个受影响 Thread 写 `execution.interrupted(reason="user")`；事务提交成功后才返回 `{interrupted: boolean}`（失败返回内部错误且不产生部分事件/不返回 true）。事务提交后内核立即向调度核心投递内存命令并异步通知在途模型调用取消（`CancellationToken.cancel()`/驱动取消）与工具/Job 工作取消：调度核心移除受影响 Thread 的 `Ready`/`QueuedForSlot`/`RetryWait`/`RunningModel`/`RunningTools`/`WaitingChild` 项，清除/更新等待边引用并递归重算外部等待者优先级（仅最后一个 wait 边引用结束才删边还原），不阻塞等待模型/工具退出；模型槽位在工作线程/驱动实际返回后由完成回报幂等释放（不提前复用），迟到模型/工具/Job 结果与完成通知因对应 turn/tool/Job 已终态被存储层拒绝并丢弃（不再写终态、不再投递已结束 wait）。保留全部待交付/delivered inbox 与历史，Thread 保持 `Active`，不写 tombstone，不删输入、不自动续跑。`resume=true` 且存在可提升的 `steer`/控制输入时以新执行唤醒（`queue` 输入保持等待）；否则等待下一次 send wake、inbox `steer` 或显式 resume 新触发（已落盘中断标记挂起未激活待交付输入）。空闲/无活跃执行、重复 interrupt 或 tombstone Thread 返回 `{interrupted:false}` 且无事件（幂等 no-op）；`interrupt_count` 记录被接受并取消的 turn 数。中断与强制终止不同：不写 tombstone、不删待交付 inbox、不清除已交付历史。
- 等待关系、调度队列与 in-flight 状态均为运行时内存状态，不持久化；崩溃恢复按 [`persistence.md`](persistence.md) 的持久化节点、工具/Job ledger 与可运行工作集合重建，不得把内存等待边当作持久真相（恢复后由重建的父子关系与工作集重新推导等待/调度状态；重启不携带任何内存等待边，不对无活跃等待引用的子线程自动提升优先级，不残留旧优先级提升或悬空边）。子线程（`parent_thread_id != null`）重启不自动 resume。

## 可观测指标

- 协议 RPC `v0.scheduler.metrics` 与 CLI `agos scheduler metrics` 返回 `SchedulerMetrics` 快照（见 [`protocol.md`](protocol.md)、[`kernel.md`](kernel.md)）。快照是调度核心内存计数的确定性 JSON 投影，服务重启后清零重建，不持久化。字段一次列全：

```json
{
  "queues": {
    "ready": 0,
    "queued_for_slot": 0,
    "retry_wait": 0,
    "waiting_child": 0,
    "by_priority": [
      {"priority": 0, "ready": 0, "queued_for_slot": 0, "retry_wait": 0}
    ]
  },
  "slots": {
    "global": {"used": 0, "limit": 0},
    "pools": [
      {"name": "mock", "used": 0, "limit": 0}
    ]
  },
  "threads": {
    "running_model": 0,
    "running_tools": 0,
    "waiting_child": 0,
    "blocked": 0
  },
  "jobs": {
    "running": 0,
    "backgrounded": 0
  },
  "wait_ms": {"total": 0, "max": 0, "current_max": 0},
  "cancel_count": 0,
  "interrupt_count": 0,
  "retry_count": 0,
  "admission_rejected": 0
}
```

- `by_priority` 仅列出当前计数非零的优先级，按 `priority` 升序；`pools` 按配置声明顺序列出全部池，`limit=0` 表示不限制。`threads` 按互斥派生阶段统计当前 Thread 数（存在前台子线程等待时只计入 `waiting_child`，否则计入 `running_tools` 等）；`jobs` 统计当前 running 的后台 Job 数与已转后台观察的 Job 数（内核从 Job ledger/状态回报，不持久化）。
- `wait_ms` 使用注入时钟：`total` 为自启动以来已获槽 turn 从进入 `Ready` 到取得槽位的等待毫秒累计和，`max` 为其中最大值，`current_max` 为快照时仍排队 turn 的最长当前等待毫秒（无排队为 `0`）。`cancel_count` 为因生命周期强制终止而被取消的 turn 数累计；`interrupt_count` 为因 `thread.interrupt` 被取消的 turn 数累计；`retry_count` 为可重试失败转入重试等待队列的次数累计；`admission_rejected` 为因 `max_queued_turns` 拒绝 `thread.send` 的次数累计。

## 测试计划（后续 WP 实现时引用）

- `INV-SCHED-4` / `INV-THREAD-5` 必须由确定性调度器/内核测试覆盖：多级继承传播；父子等待边唯一/层级校验（一个子线程至多一个等待者即其创建者父线程，父线程可同时等待多个不同子线程）、`waiting_on` 集合与无环校验；兄弟/祖父/fork/跨线程线程尝试 wait 子线程任务均返回通用工具错误且不建边/不泄露；祖先优先级变化导致后代有效优先级变化后，排队/重试等待项按新优先级重新入队且保持原 wake 序号；`thread.background` 仅移除被转后台前台调用自身的等待引用；仅当该等待边无其他活跃等待引用（例如并发 `wait`）时才删除等待边、父线程退出 `WaitingChild` 并递归重算/还原子线程优先级（子线程继续运行）；前台 `fake_subagent` 阻塞与 `wait` 等待子线程后台任务阶段为 `WaitingChild`；同一父 Thread 对同一子线程多个并发 `wait`（及与前台阻塞混合）共享同一等待边与 `wait_call_ids` 引用，任一调用完成/失败/取消/超时只移除自身引用且保留其他调用及优先级提升，只有最后一个引用结束才删边/还原该子线程优先级，父线程等待其他子线程的边不受影响；`wait` 显式超时返回成功 `timed_out` 结果且不取消任务、不转后台；前台工具调用无隐式等待超时；`wait` 等待 `fake_shell` 不建立子线程等待边且阶段为 `RunningTools`；同 Step 并发多个 `wait`/工具时阶段优先级确定且不重复计入指标；强制终止沿 `parent_thread_id` 递归子树、清理子树内外等待边、发出取消并忽略迟到结果，槽位在工作线程/驱动实际返回后幂等释放；`interrupt` 在返回前同一 SQLite 事务按根先于后代前序逐受影响 Thread 写未终态工具/Job 取消（不投递 synthetic 通知）+`message.appended` `is_error=true` 取消结果（含 `wait`）→ 剩余后台 Job 取消 → 开放 turn `model.failed(cancelled)`/必要 `step.checkpointed` → `execution.interrupted(reason="user")`；事务提交后才返回、返回后立即崩溃重启不自动恢复该 turn、Thread 保持 Active、保留 inbox 不消费、仅新 send/resume 或 `resume=true` 且可提升 `steer` 时启动新执行；空闲/重复/tombstone 返回 false 且无事件；提交后异步取消在途模型/工具/Job、迟到结果/通知丢弃、模型槽位在工作线程/驱动实际返回后幂等释放且不阻塞其他调度命令；递归活跃后代、wait 边清理/优先级还原；子线程先完成→`wait` 直接返回结果不建边不提升；`wait` 注册后完成→结果+删边+还原优先级同调度命令原子处理；同刻 Job 终态与 `wait` 超时先检查 Job 终态不误报/不丢结果；`thread.background` 转换窗口（提交前/后崩溃与竞态）等待边引用移除/优先级还原无半转换/无重复；重启不携带内存等待边、优先级不永久提升/泄漏、等待边不悬空；`RunningModel` 不被优先级变化抢占但更新记录优先级；后台 Job 与 `wait` 不占模型槽并计入指标。`INV-SCHED-1/2/3/5` 的槽位原子许可、不占槽、可调度候选集合内排序（池满跳过保留原位）/不抢占、`max_queued_turns` 仅计就绪排队且不计重试等待、重试等待队列无大小限制与准入拒绝不写事件/消息测试同批补齐。
- 模型池候选扫描与池满跳过规则（`INV-SCHED-1`、`INV-SCHED-3`、`INV-SCHED-5`）：全局许可可用、高有效优先级候选所需模型池 P1 已满（人为占用）而较低有效优先级候选所需 P2 有空额或未匹配池仅需全局时，派发必须选择后者，阻塞候选保持原就绪队列位置、有效优先级与 wake 序号；阻塞候选仍排在同池后续候选之前，P1 释放后按 `(effective_priority, wake_seq)` 被调度；同池内严格顺序不得被越过；无候选可同时取得全局与所需池许可时不得派发；`0` 不限与未匹配池仅受全局约束保持有效；`INV-SCHED-3` 与 `INV-SCHED-5` 的 `effective_priority` 升序、同优先级 wake 先到先服务与不得插队语义适用于可原子取得全局与匹配模型池许可的可调度候选集合，被池许可阻塞的候选保留原队列位置与顺序，待许可释放后按原顺序优先，不视为插队。
- 调度核心无 I/O 阻塞架构守卫与测试（实现硬约束）：`agos-scheduler` manifest 依赖检查只允许 `agos-domain` 与 `std`（禁止 storage/IO/协议/模型/Server/`tokio`/第三方依赖，禁止源码出现文件/网络/SQLite/真实线程/sleep/阻塞通道/阻塞锁调用）；纯策略单测使用注入时钟/手动 tick，无真实 I/O、无真实睡眠、不创建线程且结果完全确定；code review checklist 明确命令处理路径禁止同步存储查询、模型/工具调用、sleep、阻塞锁与阻塞通道等待；内核集成测试覆盖调度核心单线程串行处理事件/槽位分配 while 某个模型工作线程处于阻塞（不阻塞其他调度命令、其他 Thread 槽位分配、取消/定时事件、中断清理命令）；验证全局唯一基于时间的事件触发线程（可控时钟/真实时间线程）到点投递等待超时/重试到期事件、取消后不再触发，scheduler 线程只等待事件队列且不 sleep/不轮询/不创建定时线程，纯策略单测不带真实定时线程；验证所有改变持久状态的调度相关响应/结果在事务提交后才返回（失败回滚）、返回后立即强杀重启状态一致、并发/同刻事件按提交顺序确定；槽位取消后仅在工作线程/驱动实际返回时幂等释放且不超卖。

## 约束

- **INV-SCHED-1**：任何模型请求开始前必须原子获得全局许可与（若匹配）所属模型池许可；任何时刻在途模型请求数不得超过对应上限（`0` 不限），槽位不得超卖；不存在 Bot 并发配额约束。
- **INV-SCHED-2**：工具执行、WaitingChild、等待用户消息、RetryWait 与后台 Job 阶段不得占用模型并发槽。
- **INV-SCHED-3**：在可原子取得全局与匹配模型池许可的可调度候选集合内，待调度请求必须按 `effective_priority` 升序（`0` 最高）选择，同有效优先级按更早 wake 序号先到先服务，不得插队；池满被跳过的候选保留原队列位置与顺序，待所需许可释放后按原顺序优先；不得抢占已开始的在途模型请求，槽位只在 Step 边界或请求完成/失败/中断/取消且工作线程/驱动实际返回后幂等释放并重新分配；取消只用于生命周期强制终止、用户中断或驱动自身错误/超时。
- **INV-SCHED-4**：等待关系 `waiting_on`/`waiters` 仅在 `WaitingChild` 期间双向维护，等待边必须连接直接父子（`parent_thread_id == child.parent_thread_id`）且无环；每个子线程最多只有一个等待它的 Thread（其唯一创建者父线程），父线程可同时等待多个不同子线程；同一父线程对同一子线程可有多个并发阻塞调用，共享同一条按 `(parent_thread_id, child_thread_id)` 唯一的等待边并以 `wait_call_ids` 引用计数；只有该边最后一个等待引用移除时才删除等待边并还原优先级，任一调用结束只移除自身引用。父 Thread 处于 `WaitingChild` 时，被等待后代 `effective_priority` 必须按 `min(base_priority, 等待祖先的 effective_priority)` 递归计算，并在等待关系/祖先优先级变化、转后台、中断/强制终止时递归重算，变化项按新优先级重新入队且保留 wake 序号；父线程不再等待该子线程且等待边移除时恢复原有效优先级。`RunningModel` 不因优先级变化被抢占。
- **INV-SCHED-5**：在可原子取得全局与匹配模型池许可的可调度候选集合内，同有效优先级按 wake 序号 FIFO 公平调度、不得插队；池满被跳过的候选保留原队列位置与顺序，待所需许可释放后按原顺序优先；不提供 aging、最小份额或跨优先级防饿死保证。

## 待定问题

- **Q-SCHED-5**：记忆维护/后台整理任务（M3）如何映射到数字优先级及空闲条件。
