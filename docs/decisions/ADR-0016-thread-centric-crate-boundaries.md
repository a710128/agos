# ADR-0016: Thread 中心 Crate 边界与依赖方向

- 状态：superseded by ADR-0026（部分取代：仅 L0/L1/L2 分层、kernel 作为 L1 运行时外壳、`agos-tools`/`agos-model-rig` 归 L2 并由组合根注入部分；Thread 中心 crate 边界与其余依赖方向继续有效；正文保持不变）
- 规范位置：[`../architecture/repository.md`](../architecture/repository.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/scheduler.md`](../architecture/scheduler.md)、[`../architecture/tools.md`](../architecture/tools.md)、[`../architecture/memory-store.md`](../architecture/memory-store.md)

## 背景

M2 现有实现把 Thread 状态机、工具/Job 运行时与恢复决策集中在 kernel，storage 持有业务事务与选主逻辑；这导致 kernel/storage 膨胀、Thread 无法直接接入策略调度、事件类型分散在多处。经确认的新边界需要：Thread 成为事件与状态中心；storage 与 thread 双向零依赖；事件/信封/订阅契约共享类型集中在 `agos-domain`；Thread 直接依赖纯策略 scheduler；工具与记忆作为扩展包经 hooks 注入；不再为共享契约增加中间包。ADR-0006 只规定通用 workspace 分层，本 ADR 细化为 M2 Thread 中心边界（不推翻 ADR-0006 的通用原则）。

## 决策

采用 Thread 中心 crate 边界：`agos-domain` 独占共享领域值类型与全部 subscribe 事件 payload/信封/订阅契约类型；`agos-thread` 独占 Thread 状态机/事件源/lane/hooks 并直接单向依赖 `agos-scheduler`；`agos-storage` 仅依赖 domain 与存储引擎，与 thread 双向零依赖；`agos-bot` 与 thread 平级且单向依赖 thread（memory 在 bot 包内）；`agos-tools` 单向依赖 thread；不创建 `agos-thread-api` 或 `agos-memory`；kernel 收敛为薄胶水；依赖白名单与 manifest 守卫要求见 [`../architecture/repository.md`](../architecture/repository.md) 的 `INV-REPO-9`。

## 考虑过的替代方案

- **保留 `agos-thread-api`，让 storage 依赖契约包**：多一个包与一层维护成本；事件/订阅共享类型放入只依赖 serde 的 `agos-domain` 即可让 storage/thread 双向零依赖，不需要中间契约包。
- **storage 自有全部事件 schema，由 kernel 逐字段映射**：同一 payload 形状重复定义并强迫 kernel 承担映射与漂移维护；用户确认 kernel 只调用 subscribe 连接，不做逐字段映射。
- **Thread 经 kernel `SchedulerPort` 间接调用调度**：多一层类型翻译并使线程集成与测试复杂；scheduler 仍保持纯策略，thread 可直接依赖 `SchedulerApi` trait。
- **继续把工具/Job/memory 放在 kernel 或 thread**：Thread 会随工具种类膨胀，kernel/storage 已过重；将扩展能力迁到 `agos-tools`/`agos-bot` 并用 hooks 注入更符合最小内核与单一职责。
- **保持独立 `agos-memory` crate 与 `agos-model-openai` 计划名**：拆分后 memory 与 Bot 所有权/Thread 强关联，放 `agos-bot` 模块内避免依赖环；模型驱动由 `agos-model-rig` 统一替代旧单协议计划（见 ADR-0020/0021）。

## 后果

- 依赖方向清晰且可由 manifest 守卫测试：storage/thread 双向零依赖、thread→scheduler、bot→thread、tools→thread、仅 `agos-model-rig` 可依赖 rig/tokio。
- kernel 与 storage 大幅瘦身，但 WP-S2..S7 需要跨 crate 搬迁与测试重写（docs-only 的 WP-S1 不改代码）。
- `agos-domain` 会承载较多事件/订阅类型，需保持纯 serde/无 I/O 并演进事件 schema。
- 原 `agos-memory`/`agos-thread-api`/`agos-model-openai` 计划取消，无兼容别名或迁移层。
