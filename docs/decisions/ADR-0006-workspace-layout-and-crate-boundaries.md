# ADR-0006: 虚拟 Cargo Workspace 与分层 Crate 边界

- 状态：accepted（2026-12-28）
- 规范位置：[`../architecture/repository.md`](../architecture/repository.md)

## 背景

Agos 是长期运行的客户端-服务端系统，需要同时保证内核最小化、可测试性、协议与领域解耦、供应商 SDK 隔离以及未来独立演进的客户端/适配器。调研现有 harness 与 Rust 项目后，需要一种长期可维护、但不在早期制造过多 crate 与维护摩擦的仓库组织方式。

## 决策

采用单一虚拟 Cargo workspace 与分层 crate 边界：协议 DTO 与领域类型分离，供应商 SDK 隔离在模型驱动实现内，并随里程碑分阶段创建 crate；具体目录、crate 职责、依赖方向与测试约定以 [`../architecture/repository.md`](../architecture/repository.md) 为准。

后续普通的 crate 新增、删除、重命名或文件移动只更新 `repository.md`，不得为此新建 ADR；只有改变 workspace 模型、依赖方向或公共/系统边界时，才需要新建或取代 ADR。

## 考虑过的替代方案

- **根 package 内嵌 workspace**：根包与工作区混合会让根职责和工具配置含混，也不利于保持纯虚拟 workspace 的清晰边界。
- **多个 workspace / 多份 lockfile**：增加版本漂移与构建协调成本，不适合 v0 单仓库协作。
- **单一 monolith crate**：早期省事，但会破坏协议/领域分离、供应商隔离与客户端不依赖内核的边界，后期拆分成本高。
- **一次性创建全部 crate 颗粒度**：提前引入空 crate 与维护噪声，尚未实现的子系统边界无法验证。

## 后果

- 依赖方向可以由 workspace 结构和 `cargo deny` 等工具持续检查，客户端与内核可独立演进。
- 分阶段创建使每个里程碑只引入已实现的 crate，减少早期空壳与过度设计。
- 新增普通 crate 或调整目录的流程较轻，无需频繁新增 ADR；边界性变化仍需 ADR 留痕。
