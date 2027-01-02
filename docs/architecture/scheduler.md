# 调度与 runtime-host 接线

状态：accepted（2027-01-01）

## 范围

负责：

- 纯策略调度核心：模型槽位与模型池、优先级与有效优先级继承、等待边、重试等待队列、队列与准入。
- 调度决策出口 `DispatchSink`/`WakeSink`/`DispatchDecision` 定义（参数只含 domain `ThreadId`）。
- 单线程命令循环、runtime-host 的 `SchedulerHost` 驱动循环、共享执行池与全局定时线程接线。
- 调度相位、不抢占、迟到结果丢弃与调度指标字段。

不负责：

- Thread 状态机、lane、inbox、fork 与 gate（见 [`threads.md`](threads.md)）。
- 事件/存储/恢复（见 [`persistence.md`](persistence.md)）、模型错误分类/投影（见 [`models.md`](models.md)）、协议方法（见 [`protocol.md`](protocol.md)）。
- 优先级数值方向定义（见 [`glossary.md`](../glossary.md)：0 最高、255 最低）。

## 纯策略核心边界

- `agos-scheduler` 只依赖 `agos-domain` 与 `std`：不访问文件/网络/SQLite，不依赖 thread/storage/model-runtime-host 或任何 L1/L2 crate，不启动线程、不调用 sleep、不轮询、不读取真实时间、不在命令处理内做阻塞 I/O/锁/通道等待。
- 调度核心是**单线程串行命令循环状态机**（crate 不创建线程）；空闲时只阻塞等待宿主投递的事件队列。时钟与 ID 由 kernel 注入，测试用可控时钟/手动 tick，保证确定性。
- 调度核心只等事件；全局唯一的**基于时间的事件触发线程**（在 `agos-runtime-host`）到点向 scheduler 投递等待超时/重试到期事件；取消后的定时项不再触发。
- 调度决策出口 = sink 注入：`agos-scheduler` 定义 `DispatchSink`/`WakeSink`/`DispatchDecision`；runtime-host 的 `SchedulerHost` 驱动循环持有 sink 调用；kernel 构造时注入 lane 路由闭包（`ThreadId` → 对应 lane 命令信箱）。runtime-host 不依赖 `agos-thread`、不持线程句柄；职责严格限定为共享执行池、全局定时线程、`SchedulerHost` 驱动循环。
- kernel 只做宿主驱动与端口接线；不把调度策略写进 kernel，也不把 Thread 句柄传进 scheduler。
- `agos-scheduler` 公开面：`Scheduler::new(SchedulerConfig, SchedulerSinks)`、`handle(now_ms, SchedulerCommand) -> Result<CommandOutcome, SchedulerError>`、`tick(now_ms)`/`retry_due(now_ms)`、只读查询 `phase`/`effective_priority`/`base_priority`/`wait_call_ids`/`retry_info`/`next_retry_deadline_ms`/`metrics`。配置含 `global_slots`（0 不限）、有序 `pools: Vec<ModelPoolSpec{driver,model,limit}>` 与 `max_queued_turns`（默认 1024）。命令含 `RegisterThread{parent?,base_priority,internal,ephemeral}`、`SetBasePriority`、`RequestWake{wake}`、`RequestSlot{driver,model}`、`SlotReleased`、`BeginTools`/`EndTools`、`BeginWait`/`EndWait{parent,child,call_id}`、`ScheduleRetry{next_attempt_at_ms,error}`、`RetryDue`、`ProbeAdmission{thread_id}`、`ReleaseAdmission{thread_id}`、`Interrupt`、`Cancel`、`UpdateJobCounts{running,backgrounded}`。
- 出口语义：`DispatchSink::dispatch(DispatchDecision::StartModel{thread_id})` 在槽位原子授予后调用；它是模型执行的真实门禁：kernel 将许可路由为 lane 命令并附带线程当前等待槽位请求 serial，线程仅在 serial 匹配且仍 Active 时启动模型 worker；不匹配/重复/取消或中断后的迟到许可由线程幂等 `SlotReleased` 归还调度分配。`StartModel` 授予前线程不得调用驱动、不占 lane 或执行 worker；等待许可的线程留在 `QueuedForSlot`。`WakeSink::wake(thread_id)` 在重试到期提升为 `Ready` 或父线程最后一个等待边移除后调用，kernel 将其路由到对应 lane 信箱。
- 状态驱动：`RequestWake` 只创建/复用 `Ready` 项（`wake=false` 返回 `NotQueued` 不建项；已在 `Ready`/`QueuedForSlot` 返回 `AlreadyQueued`；`RunningModel`/`RunningTools`/`WaitingChild` 返回 `Busy`）；`RequestSlot` 只接受 `Ready` 并转 `QueuedForSlot`，随后扫描授权；`SlotReleased` 幂等释放该 Thread 的槽位分配并把 `RunningModel` 置回空闲（后续相位由命令或新 wake 驱动）；`BeginTools`/`EndTools` 维护工具阶段；`ScheduleRetry` 保留该 Thread 现有 wake 序号（无则分配）并清工具标志；`Interrupt` 保留注册但清空队列项并递增 `interrupt_count`，`Cancel` 清空并注销注册且递增 `cancel_count`；两者都按引用计数清理等待边且不提前释放槽位分配，分配只在 `SlotReleased` 解除。
- `agos-runtime-host` 公开面：`HostClock`（`SystemClock`/`ManualClock`）、`ExecutionPool`（固定共享 worker，`spawn` fire-and-forget、`try_spawn -> Result<(), SpawnError{Closed|QueueFull}>`、`shutdown`/`Drop` 优雅排空并 join；任务 panic 捕获计数后继续）、`TimerService`（唯一 `agos-timer` 线程按最近到期条件变量等待，`schedule_at`/`cancel`/`notify_time_changed`/`shutdown`；到点回调投递共享执行池不阻塞定时线程；`cancel` 返回 true 保证回调不执行、返回 false 表示已提交执行）、`SchedulerHost`（`start(scheduler, clock, timer)` 创建单线程 `agos-scheduler` 驱动循环；`submit`/`wake`/`metrics`/`shutdown`；错误 `HostError{Closed|Scheduler(SchedulerError)}`；循环按 `next_retry_deadline_ms` 重设/取消重试定时并用代号丢弃过期定时事件）。停机顺序：先 `SchedulerHost::shutdown`，再 `TimerService::shutdown`，最后 `ExecutionPool::shutdown`/Drop。

## 槽位与模型池

- **Slot（并发槽）**是一次正在进行中模型请求的许可；请求开始前必须**原子获得**全局许可与（若匹配）模型池许可，不超卖。`0` 表示不限制；无 Bot 并发配额。
- 模型池按 `(driver, model)` 规则有序首匹配单池：`driver`/`model` 为字面量或含 `*` 通配符模式（整串匹配，纯 `std`），每个请求最多命中一个池；未匹配的只受全局约束。
- 槽位只在模型工作线程/驱动实际返回（或 panic 退出）后幂等释放；取消请求或 RPC 返回不提前释放；取消/中断/删除从队列移除等待项，迟到授予释放其对应分配。不抢占在途请求；低优先级排队项按优先级自然重排。模型 worker 在实际返回/panic 后先释放槽位再向 lane 投递终态信号。
- 工具调用、`RunningTools`、`WaitingChild`、等待用户消息、`RetryWait` 与后台 Job 均不占用模型槽位。
- 一个 Step 由一次模型调用及其后的工具调用阶段组成，是调度与检查点边界；模型响应结束是调度点，产生工具调用时释放槽位进入工具阶段，工具全部终态后回到就绪重新申请槽位。

## 相位、优先级与等待边

调度器只为 `Active` Thread 派生相位：

- `Ready`：有待处理工作，尚未申请槽位。
- `QueuedForSlot`：已申请槽位，等待许可或重排。
- `RunningModel`：持有槽位执行模型调用。
- `RunningTools`：执行不等待子线程的工具调用阶段（含普通工具并行与等待非子线程后台任务），不持槽。
- `WaitingChild`：父 Thread 前台阻塞等待子线程或显式 wait 工具等待自己拥有的子线程后台任务；建立 `(parent_thread_id, child_thread_id)` 唯一等待边并以 `wait_call_ids` 引用计数，不持槽。
- `RetryWait`：可重试模型失败后等待 `next_attempt_at` 到期，不持槽。
- 没有可处理消息时保持阻塞（无调度项）；`Terminated`/`Deleted` 不进入可运行集。

规则：

- Priority 为 0–255（0 最高，255 最低）；Bot 默认 128；根 Thread 继承 Bot，子线程不可高于源 base（数值不得更小）。
- 等待关系是父子所有权树的子集：只有创建者父线程能等待自己的直接子线程（每个子线程至多一个等待者）；同一父线程可同时等待多个子线程；多个并发调用等待同一子线程共享同一条边并各自加入 `wait_call_ids`。边属于运行时状态，不持久化。
- `effective_priority(t) = min(base(t), effective_priority(parent(t)))`，仅当父线程正在等待 t 且该边 `wait_call_ids` 非空；递归继承；父同时等待多个子线程时分别继承。边建立/最后引用移除、转后台、中断、强制终止或祖先优先级变化时递归重算，受影响的排队/重试项按新优先级重新插入并保留原 wake 顺序。
- 任一等待结束（完成/失败/取消/超时/中断/终止/转后台）只移除自己的 call ID；仅当边无剩余引用才删边并还原子线程优先级。尝试等待非自己拥有的子线程/Job 返回通用工具错误、不建边、不泄露跨线程状态。
- 就绪队列按 `(effective_priority 升序, 更早 wake)` 排序；候选扫描若最高优先级候选因模型池许可不可得被阻塞，则保留其队列位置并跳过它继续扫描后续可原子取得许可的候选；不引入 aging/跨优先级防饿死；同池内仍严格按 `(effective_priority, wake)`。
- **同 Step 多工具阶段**：存在前台子线程等待边（`waiting_on` 非空）时阶段为 `WaitingChild`（即使其他工具仍在执行）；否则若存在工具执行或前台可后台工具阻塞为 `RunningTools`；否则回到 `Ready`/`QueuedForSlot`/未调度。
- `thread.background` 把当前阻塞的前台可后台工具转后台 Job 观察（不取消工作）：lane 原子更新并发布状态后返回；只移除该调用自己的等待引用，最后引用移除才删边/还原优先级；子线程继续运行；无阻塞前台 Job 返回空列表且无事件。
- `interrupt`/强制终止：移除受影响 Thread 的 Ready/QueuedForSlot/RetryWait/RunningModel 项并清理等待边（按引用计数），不自动续跑；取消只用于强制终止、用户 interrupt 或驱动错误/超时。

## 重试等待与准入

- 可重试模型失败由 Thread 报告调度核心；仅在内存记录 `attempt_count`/最后一条 `last_error`/`next_attempt_at`（注入时钟计算，不 sleep、不使用真随机数）。可重试失败与重试等待零事件、零持久化、不写 `model.requested` 或任何数据库行；重启后内存状态丢失、从最后已持久检查点重新发起。
- 全局重试等待队列无大小限制，不受 `max_queued_turns` 限制，按 `next_attempt_at` 升序、同时间按 wake 序号排序；到期提升回 Ready 并保留原 wake 与优先级；达到重试预算转为不可重试终态。
- 新 wake 命中 `RetryWait` 时移除重试项、清空该次重试的 `attempt_count`/`last_error`/`next_attempt_at` 并创建新的 `Ready` 项；重试项到期提升使用当时重算后的有效优先级顺序进入就绪队列。
- `max_queued_turns`（默认 1024）只限制调度就绪排队（Ready + QueuedForSlot 的 turn 数，每 Thread 至多一条）；不含 RetryWait、RunningModel、RunningTools、WaitingChild、后台 Job。超限时 kernel `thread.send` 在写 inbox/事件前返回 `KernelError::QuotaExceeded`（协议映射 `quota_exceeded`、`retryable=true`、不写消息/事件、不新建排队项）并递增 `admission_rejected`；kernel 对无 gate 的新 turn 在入队前用 `RequestWake` 原子预占 Ready，对有 pre-response gate 的线程用 `ProbeAdmission` 仅探测（保持 gate pending ready=0），入队失败时用 `ReleaseAdmission` 释放预占。`wake=false` 发送与只追加到已有 turn（active/queued/gate pending）的 inbox 消息不新建排队项、不受该上限拒绝。
- 生命周期强制终止/删除与 interrupt 必须把受影响 Thread 从 Ready、QueuedForSlot、RetryWait、RunningModel 移除；待交付 inbox 保留，不自动续跑。

## 指标

`v0.scheduler.metrics` 返回内存计数快照（服务重启清零，不持久化）：

- `queues`（ready/queued_for_slot/retry_wait/waiting_child/by_priority 非零项升序）；
- `slots`（global 与全部 pools 的 used/limit，limit=0 表示不限，pools 按配置声明序）；
- `threads`（running_model/running_tools/waiting_child/blocked 互斥相位计数）；
- `jobs`（running/backgrounded，经 Bot 插件实例 `BotPlugin::work_counts` 回报）；
- `wait_ms`（注入时钟：total/max/current_max）；`cancel_count`、`interrupt_count`、`retry_count`、`admission_rejected`。
- 指标包含 internal/ephemeral 线程计数并标注 internal，只给计数、不暴露身份。
- 字段口径：`queues.waiting_child` 为活动等待边数；`queues.by_priority` 统计 `Ready`+`QueuedForSlot` 项；`threads.blocked` 为其余已注册线程数（四个互斥相位计数覆盖全部已注册线程）；`threads.internal`/`ephemeral` 为已注册标志计数；`slots.pools` 按配置声明序给出 `driver`/`model`/`used`/`limit`；`jobs` 由 `UpdateJobCounts` 外部回报；`wait_ms.total`/`max` 为已获槽请求的排队时长累计/最大值，`current_max` 为当前 `QueuedForSlot` 相对最近注入 `now_ms` 的最大等待时长；`retry_count` 为 `ScheduleRetry` 次数；`cancel_count`/`interrupt_count` 为对已注册线程的 `Cancel`/`Interrupt` 次数；重试到期提升不触发 `max_queued_turns` 拒绝。

## 约束

本文件不定义新的 `INV-*` 前缀（领域归类按 [`repository.md`](repository.md) 与 §约束清单）。硬约束由以下编号与门禁覆盖：

- 纯策略依赖边界（仅 domain + std、无 IO/sleep/线程）由 `scripts/check_deps.py` 的 LAYERS 与源码禁词强制。
- 同 Thread 串行/跨 Thread 并行、持锁无 IO/无跨 lane 等待见 `INV-THR-1`（[`threads.md`](threads.md)）。
- 内部任务经 sink/真实 scheduler 线程、无私有旁路见 `INV-KER-5`（[`kernel.md`](kernel.md)）；idle 聚合见 `INV-KER-6`。
- 取消后迟到结果丢弃见 `INV-MOD-4`（[`models.md`](models.md)）；恢复 at-most-once 见 `INV-PERS-8`（[`persistence.md`](persistence.md)）。

## 实现入口

- `agos-scheduler`（`Spec: docs/architecture/scheduler.md`）：纯策略核心、`DispatchSink`/`WakeSink`/`DispatchDecision`、相位/优先级/等待边/重试队列/指标。
- `agos-runtime-host`（`Spec: docs/architecture/scheduler.md`）：共享执行池、全局定时线程、`SchedulerHost` 驱动循环。
- 骨架阶段仅模块占位；实现按 roadmap S1/S3 落地。

## 待定问题

无。
