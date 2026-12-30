# ADR-0026: L0/L1/L2 分层、kernel 作为 L1 运行时外壳与 L2 组合根注入

- 状态：accepted（2026-12-30）
- Supersedes：ADR-0016（部分取代：仅 L0/L1/L2 分层、kernel 作为 L1 运行时外壳、`agos-tools`/`agos-model-rig` 归 L2 并由组合根注入部分；Thread 中心 crate 边界与其余依赖方向继续有效；正文保持不变）
- 规范位置：[`../architecture/repository.md`](../architecture/repository.md)、[`../architecture/kernel.md`](../architecture/kernel.md)、[`../architecture/tools.md`](../architecture/tools.md)、[`../architecture/models.md`](../architecture/models.md)、[`../architecture/persistence.md`](../architecture/persistence.md)
- 相关旧决策：ADR-0016、ADR-0018、ADR-0020、ADR-0021（正文保持不变；本 ADR 细化分层与注入边界）

## 背景

M2 拆分后 `agos-kernel` 仍直接依赖 `agos-tools` 并在自身构造工具运行时、注册 tools hooks、实现工具存储适配与测试 fake 控制入口；server 虽称组合根，却只负责 UDS/配置与 Mock 驱动构造。这样 L1 内核被具体扩展、工具注册表/Job 语义和测试 fake feature 污染，`agos-model-rig` 等未来扩展也缺少统一的“由 L2 构造、经公开 API 注入 kernel”的边界。用户已确认最终分层：kernel 是 L1 运行时外壳，具体应用/扩展与组合根属于 L2，L0 保持纯能力库。

## 决策

采用三层依赖方向：L0 纯能力库（`agos-domain`/`agos-model`/`agos-scheduler`/`agos-thread`/`agos-storage`，无进程级宿主线程/全局时间线程/执行池/注册表，不依赖 L1/L2）；L1 = `agos-kernel` 运行时外壳（facade、注册表、运行时宿主、HookHost 端口、Bot 编排外壳）与 `agos-bot`（Bot 生命周期/所有权/级联与 M3 memory hooks），kernel normal 依赖仅 L0 与 `agos-bot`；L2 = 应用/扩展与组合根（`agos-server` UDS/协议传输 + 薄组合根、`agos-protocol`、`agos-client`、`agos-cli`、`agos-tools`、`agos-model-rig`、plugins、`agos-testkit` 仅测试），组合根构造具体 tools hooks、ModelDriver 与只读存储适配器并经 kernel 公开 builder 注入；`agos-tools` 仅依赖 L0，fake 仍仅 `test-support` 且生产默认不编译。边界与 manifest 守卫矩阵见 [`../architecture/repository.md`](../architecture/repository.md) 的「L0/L1/L2 分层」与 `INV-REPO-7/9/10`，kernel 注入接口与 HookHost/端口见 [`../architecture/kernel.md`](../architecture/kernel.md)。

## 考虑过的替代方案

- **保留 kernel 直接依赖/装配 `agos-tools`**：L1 会随具体扩展与 Job 语义膨胀，kernel 正常构建被迫带入 tools，测试 fake 也污染 L1 feature；改为 L2 组合根构造并注入。
- **把 `agos-tools`/`agos-model-rig` 放入 L1**：L1 将依赖具体扩展与 rig/tokio/HTTP；改为 L2，kernel 只持 L0 通用 trait/端口。
- **让 `agos-tools` 直接访问 storage**：破坏 L0 扩展不接触存储的边界并使工具包依赖 storage；改为 kernel 的 HookHost/只读 ledger 端口与组合根注入的存储适配器。
- **把 hook 顺序与装配整体移到 server**：组合根只负责构造具体实现，固定注册顺序、内部 context hook 与生命周期接线必须由 kernel 统一保证；改为 kernel 公开注入 API + 固定顺序注册表。
- **把 `agos-bot` 合入 kernel 或放到 L2**：Bot 生命周期/所有权/级联与 M3 memory hooks 需要受 kernel 统一编排但不属于具体应用扩展；保留为 L1 平级包且仅 kernel 依赖。

## 后果

- `agos-kernel` normal 依赖收缩为 L0 + `agos-bot`，不再 import `agos_tools`/`agos_model_rig` 或 server/client/protocol；`tools_host` 工具专属存储适配移出，kernel 仅保留通用 HookHost/只读 ledger 与 extension runtime 端口。
- `agos-server` normal 依赖加入 `agos-tools`，作为 L2 组合根构造 `ToolRuntime`（生产默认空 registry）、storage 幂等守卫与只读 ledger 适配器，连同 Mock/未来 model-rig `ModelDriver` 经 kernel public builder 注入；server 生产不启用 `test-support`，fake 不编译。
- `agos-thread`（L0）新增通用 `ExtensionRuntime`/`HookLedgerSource` 端口供 kernel 委托，不引入 storage 或具体工具语义；`agos-tools` 实现 `ExtensionRuntime` 并导出 ledger 行序列化，不接触 storage。
- kernel 集成测试改用 `[dev-dependencies]` 的 `agos-tools`（`test-support`）在夹具中构造并注入 hooks/控制器；manifest 守卫区分 normal 与 dev 依赖，禁止把 dev-only 混为产品依赖；现有行为断言保持不变。
- M3 memory hooks 在 `agos-bot`（L1）构造并经 kernel 注入（与外部 L2 hooks 顺序确定）；上下文压缩保持 TODO(M-compaction) 契约；S6 `agos-model-rig` 仅在 L2 实现并由 `agos-server` 注入，不改变 kernel 中性 `ModelDriver` 边界。
- ADR-0016 状态行改为 `superseded by ADR-0026`（部分取代）且正文保持历史原文；`repository.md`、`kernel.md`、`tools.md`、`models.md`、`persistence.md`、`glossary.md`、`roadmap.md` 与 `docs/README.md` 同步清理旧表述。
