# 工具与 MCP

状态：accepted（2026-12-28）

## 范围

负责：工具执行模型、工具来源与 MCP client、工具调用持久化与幂等要求、v0 工具权限边界。

不负责：客户端协议中的 MCP 适配器（见 `protocol.md`）、模型侧工具 schema 转换（见 `models.md`）、记忆隔离规则（见 `memory-store.md`）。

## 工具执行模型

- 工具由内核的工具子系统代理执行：Thread 的模型响应产生工具调用后，内核查找并执行对应工具，把结果作为工具结果块追加到 thread store。
- 工具执行不持有模型并发槽（见 [`scheduler.md`](scheduler.md)）；工具执行期间其他模型请求可以使用槽位。
- 每次工具调用与结果都必须写入事件日志，并带唯一调用 ID 与幂等键，用于崩溃恢复时避免重复副作用，见 [`persistence.md`](persistence.md)。
- 工具可以并行执行（只读或互不依赖的调用），具体并行策略待定。
- 工具执行失败必须作为工具结果返回给模型，而不是让 Thread 崩溃。

## 工具来源

- **内核原生工具**：记忆读写/检索工具（受 Bot 身份约束，写权限仅 maintainer）、Thread/Subthread 管理工具等，见 [`threads.md`](threads.md)、[`memory-store.md`](memory-store.md)。
- **MCP 工具**：内核作为 MCP client 连接外部 MCP server，将其工具暴露给 Thread。MCP server 的生命周期管理、传输方式（stdio/HTTP）属于实现细节。
- 其他外部工具的适配器。

## v0 权限边界

- v0 不限制 MCP 等工具的权限，不提供沙箱；假设工具可信。
- 唯一的硬隔离是记忆的 Bot 间逻辑隔离：内核提供的记忆工具始终按调用 Bot 身份校验，不能通过传入路径读取其他 Bot 的记忆。详见 [`memory-store.md`](memory-store.md)。
- 未来引入不可信工具时再设计能力授权、沙箱与审计，不在 v0 范围内。

## 约束

- **INV-TOOL-1**：工具调用与结果必须可持久化、可重放，且工具执行不占用模型并发槽。
- **INV-TOOL-2**：内核原生记忆工具必须按调用方 Bot 强制隔离，不能跨 Bot 访问。

## 待定问题

- **Q-TOOL-1**：工具 schema 如何在内部表达并转换为不同模型协议？
- **Q-TOOL-2**：并发工具调用的调度与最大并行度。
- **Q-TOOL-3**：工具超时、取消、幂等键的具体协议。
- **Q-TOOL-4**：MCP server 配置、启动与重连策略；v0 是否支持 list_changed 等动态能力。
