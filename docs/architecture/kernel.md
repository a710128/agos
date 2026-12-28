# 内核边界与系统结构

状态：accepted（2026-12-28）

## 范围

负责：内核与用户态的边界、内核职责清单、客户端-服务端总体结构、MCP 在内核中的位置。

不负责：协议编码细节（见 `protocol.md`）、调度算法（见 `scheduler.md`）、记忆机制（见 `memory-store.md` / `memory-retrieval.md`）。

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

## MCP 的位置

- 内核作为 **MCP client**：管理外部 MCP server，向 Thread 暴露工具。
- 内核附带一个薄的 **MCP server 适配器**，让 MCP 客户端可以向 Bot 投递消息；MCP 不是内核主控制协议。
- v0 不限制 MCP 工具权限、不做沙箱；唯一例外是记忆必须在 Bot 间逻辑隔离，见 [`memory-store.md`](memory-store.md)。

## 约束

- **INV-KERNEL-1**：内核不得包含 UI、渠道接入或具体业务逻辑。
- **INV-KERNEL-2**：所有外部状态变更与事件订阅必须经 client 协议进入 Server，不存在绕过内核直接操作内核状态的合规路径。
- **INV-KERNEL-3**：Bot 间记忆隔离由内核强制实施，任何 Bot 不得通过内核提供的接口读取另一个 Bot 的记忆。
- **INV-KERNEL-4**：内核通过 `ModelDriver` 接口调用模型，不直接依赖任何模型供应商 SDK 类型，见 [`models.md`](models.md)。

## 待定问题

- **Q-KERNEL-1**：Server 的本地存储布局与运行目录约定如何组织？
- **Q-KERNEL-2**：v0 是否支持多个 Bot 同时存在并并行调度，还是先允许创建多个但按顺序验证？
