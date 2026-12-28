# 调度与并发

状态：accepted（2026-12-28）

## 范围

负责：并发槽位定义与分池、Thread 调度状态、优先级与公平性、优先级继承、调度相关的恢复与观测。

不负责：Thread 生命周期与消息语义（见 `threads.md`）、事件日志与检查点格式（见 `persistence.md`）、模型请求协议转换（见 `models.md`）。

## 并发槽模型

- **Slot（并发槽）** 是一次**正在进行中的模型请求**的许可。所有模型请求必须持有槽位才能开始。
- 同时存在的槽位总数有限，对应“按并发计费，像 CPU 核心数一样”的资源模型。
- 模型请求完成、失败或被取消时释放槽位。
- **工具调用、等待子线程结果、等待用户消息不占用槽位**：这些是 I/O/等待阶段，不消耗模型并发。
- 一个 Step 由一次模型调用和其后的工具调用阶段组成；Step 是调度与检查点的边界。

槽位约束分池生效，取最严格者：

- 全局槽位上限；
- 按 provider/model（或模型池）的上限；
- 每个 Bot 的并发配额。

## Thread 运行状态

Thread 的运行生命周期只有 `Active` 与 `Terminated`（由 [`threads.md`](threads.md) 定义）；调度器只为 `Active` Thread 派生以下运行阶段，v0 没有 `Suspended` 状态，`Terminated` Thread 不进入可运行集：

- `Blocked`：没有可处理的消息，等待唤醒；
- `Ready`：有待处理工作；
- `QueuedForSlot`：等待模型请求槽位；
- `RunningModel`：持有槽位，正在执行一次模型调用；
- `RunningTools`：执行工具调用，不持有槽位；
- `WaitingChild`：等待 Subthread 结果。

唤醒后、申请模型槽位之前，内核先按 [`threads.md`](threads.md) 的「唤醒顺序」完成记忆变更同步/`MemoryChangeBlock` 追加与触发消息批次追加；随后的事前检索 Subthread 作为关键路径任务参与槽位调度。终止/删除的 Thread 及其级联后代不再被调度。

每次模型响应结束是一个调度点：若产生工具调用则进入 `RunningTools`，工具结果写回后回到 `Ready` 重新申请槽位。

## 优先级与公平性

优先级类别从高到低：

1. **Interactive**：用户消息触发的 Thread 工作，以及其事前检索等关键路径任务。
2. **Critical-path**：父 Thread 正在等待其结果的 Subthread；通过优先级继承获得父 Thread 的优先级（父为 Interactive 时子为 Interactive 级别）。
3. **Background**：记忆维护、逐轮提取、定期重提取、空闲整理等后台任务。

调度规则：

- 同优先级内公平排队（FIFO 或轮转公平队列）。
- Background 采用 work-conserving：有剩余槽位时可以使用；Interactive 出现后新请求优先获得槽位。
- 必须防止 Background 饿死：通过最小份额或 aging 机制保证后台任务最终能推进。
- **抢占只发生在 Step 边界**：已经开始的模型请求默认不中断；确需取消时由 ModelDriver 取消请求并释放槽位，该 Step 重跑。具体取消策略待定。
- 子线程数量与排队任务数受准入控制/配额限制，避免递归创建耗尽槽位。

## 可恢复性与观测

- 调度队列不是独立真相：可运行工作由持久 inbox/事件日志重建，见 [`persistence.md`](persistence.md)。
- 崩溃后未提交的模型 Step 可以重试；已完成并记录的工具调用不得重复产生副作用。
- 内核应暴露可观测指标：各优先级队列长度、槽位利用率、等待时间、取消/重试次数。

## 约束

- **INV-SCHED-1**：任何模型请求在开始前必须获得其所需的所有槽位许可；槽位总数不可超卖。
- **INV-SCHED-2**：工具执行与等待阶段不得占用并发槽。
- **INV-SCHED-3**：Interactive 请求不得被 Background 请求插队；Background 只能在无更高优先级等待者时占用槽位（保留的最小份额除外）。
- **INV-SCHED-4**：父 Thread 在 `WaitingChild` 等待子线程时，子线程必须继承父优先级。
- **INV-SCHED-5**：调度不得永久饿死 Background 任务，也不得无条件饿死任何可运行 Thread。

## 待定问题

- **Q-SCHED-1**：具体公平队列算法（如 DRR/WFQ）与 Background 最小份额/aging 参数。
- **Q-SCHED-2**：槽位配置模型：provider 池如何划分、Bot 配额如何配置与动态调整。
- **Q-SCHED-3**：是否允许高优先级请求取消正在进行的低优先级模型调用；若允许，触发条件是什么。
- **Q-SCHED-4**：Thread 准入控制的具体上限（活跃子线程数、排队消息数）与背压返回方式。
- **Q-SCHED-5**：空闲整理任务如何定义低优先级与空闲条件。
