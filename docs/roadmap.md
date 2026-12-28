# 路线图

状态：draft（2026-12-28）

本文只负责版本范围与里程碑；具体行为以各架构规范为准，不再复述。

## v0 目标

在单机上交付一个可运行的 Agos 内核 Server 与 CLI Client，证明完整闭环：

客户端给 Bot 的 Thread 发消息 → 事前检索注入记忆 → 主 Thread 调用模型（真实 + Mock）→ 工具调用 → 保存与压缩上下文 → 逐轮提取由唯一 maintainer 写入记忆并广播 → 其他 Thread 后续消费 → 调度受并发槽限制 → 崩溃后可恢复。

v0 包含：

- 内核边界与 CS 架构、JSON-RPC over UDS、CLI client，见 [`architecture/kernel.md`](architecture/kernel.md)、[`architecture/protocol.md`](architecture/protocol.md)。
- Bot / Thread / Subthread、统一消息与唤醒、内部 thread 金标准格式、上下文压缩，见 [`architecture/threads.md`](architecture/threads.md)。
- 记忆逻辑隔离、Markdown 文件夹、记忆工具、唯一 maintainer（逐轮提取、定期重提取、空闲整理）、记忆广播，见 [`architecture/memory-store.md`](architecture/memory-store.md)。
- 事前检索与只读记忆工具、全文索引，见 [`architecture/memory-retrieval.md`](architecture/memory-retrieval.md)。
- 并发槽调度、三级优先级与优先级继承、配额与准入控制，见 [`architecture/scheduler.md`](architecture/scheduler.md)。
- 事件日志、持久 inbox、检查点与恢复，见 [`architecture/persistence.md`](architecture/persistence.md)。
- 模型驱动接口、OpenAI 兼容驱动、多协议驱动（spike 后定）、Mock/回放，见 [`architecture/models.md`](architecture/models.md)。
- 内核工具代理与 MCP client，见 [`architecture/tools.md`](architecture/tools.md)。

## 明确推迟

- UI 与图形界面。
- 物理隔离、沙箱、工具权限控制与加密记忆存储。
- 事后记忆校验/修正。
- embedding 向量检索。
- 多机分布式与横向扩展。
- Python 等语言绑定、对外稳定 API 版本化。
- 计费与用量结算系统（v0 只做槽位限制语义）。

## 建议里程碑

- **M0 文档与规则**：完成 `docs/` 与 `AGENTS.md`，建立文档维护规则。
- **M1 骨架与 Mock 闭环**：按 [`architecture/repository.md`](architecture/repository.md) 创建 M1 阶段 crate，完成 Rust workspace、运行目录与配置、协议/CLI、最小 Thread 与消息、Mock 严格脚本回放、SQLite 事件日志与派生视图重建，能完成一轮对话回放。
- **M2 调度与恢复**：按 [`architecture/repository.md`](architecture/repository.md) 创建调度器 crate，完成槽位、优先级、在途/未确认工作恢复、重试、调度器重建与工具幂等。
- **M3 记忆闭环**：按 [`architecture/repository.md`](architecture/repository.md) 创建记忆 crate，完成记忆命名空间、maintainer、提取、广播、事前检索、上下文压缩。
- **M4 真实模型与 MCP**：按 [`architecture/repository.md`](architecture/repository.md) 创建模型驱动/MCP/工具 crate，接入真实模型驱动、录制/回放、工具执行与 MCP，端到端跑通 v0 目标。

## M1 范围与验收

- **运行时边界**：M1 仅提供模型请求单飞守卫与 no-op 事前检索扩展点，见 [`architecture/kernel.md`](architecture/kernel.md) 的「M1 运行时边界」；完整调度器是 M2，完整记忆与检索是 M3。M1 消息与上下文基线见 [`architecture/threads.md`](architecture/threads.md) 的「M1 领域与上下文基线」。
- **持久化范围**：M1 持久化 durable inbox、Thread 历史与单个已完成 Step 的检查点，事件与投影原子提交，并支持干净重启后由事件日志重建/重放派生视图；在途/未确认恢复、重试、调度重建与工具幂等属于 M2，见 [`architecture/persistence.md`](architecture/persistence.md) 的「阶段边界（M1 / M2）」。
- **验收**：经 UDS/CLI 向 Thread 发送消息并用 Mock 脚本完成一轮对话回放；重启后可从事件日志重建投影，且 inbox、历史与检查点不丢失。
- **阶段性约束**：M1 单飞守卫只保守覆盖 `INV-SCHED-1` 的一部分，`INV-SCHED-2` 至 `INV-SCHED-5` 未在 M1 强制；no-op 事前检索扩展点不满足 `INV-RET-1` 至 `INV-RET-4`；`INV-PERSIST-3` 在 M1 仅覆盖消息不丢失，可运行工作集重建在 M2 完成；`INV-PERSIST-4` 随 M2/M4 工具能力落地。v0 完成必须实现各归属文档的完整约束，不得以 M1 阶段性行为代替。

crate 划分、依赖边界、分阶段创建计划与测试布局统一见 [`architecture/repository.md`](architecture/repository.md)，本文不复述。
