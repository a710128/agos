# 客户端-服务端协议

状态：accepted（2026-12-28）

## 范围

负责：客户端-服务端传输、v0 最小操作集、流式事件语义、对外 MCP 适配器的定位。

不负责：内核职责划分（见 `kernel.md`）、内部对象语义（见 `threads.md`）、MCP 工具接入细节（见 `tools.md`）。

## 角色与传输

- Server 是长期运行的内核进程，持有全部持久状态；Client 不直接访问内核存储。
- v0 传输采用 **JSON-RPC 2.0**，消息以换行分隔 JSON（NDJSON）承载在 Unix domain socket 上；单连接复用请求、响应与 Server 推送的通知。后续可以增加其他传输，但语义保持同一套协议。
- 流式事件通过订阅通知推送给 Client；具体订阅粒度与事件过滤待定。
- v0 只提供 CLI 客户端，无 UI。后续 Python 等语言绑定通过同一协议接入，不专属依赖 Rust API。

**INV-PROTO-1**：所有外部交互必须通过该协议进入 Server；Client 不得直接读写内核存储或绕过调度/隔离。

**INV-PROTO-2**：协议消息使用 Agos 内部语义（消息、内容块、来源），不得让供应商协议格式泄漏到协议层。

## v0 最小操作集

v0 只需覆盖验证闭环的操作，具体字段在协议 schema 定义时确定：

- 创建/查询 Bot；
- 创建/查询 Thread、向 Thread 发送消息（含是否唤醒）；
- 订阅 Thread 输出事件，接收流式回复与结束通知；
- 可选：终止 Thread/Subthread、查询 inbox/状态用于调试。

## MCP 适配

- 内核作为 MCP client 接入工具，见 [`tools.md`](tools.md)。
- 内核附带一个薄的 MCP server 适配器，将“向 Bot/Thread 发送消息”等能力暴露给 MCP 客户端；该适配器是 Client 的一种，不是内核主协议。
- MCP 协议本身不进入内核核心对象模型。

## 约束

- **INV-PROTO-3**：v0 协议不提供绕过内核记忆隔离的接口（不暴露真实记忆路径、不暴露跨 Bot 读取）。

## 待定问题

- **Q-PROTO-1**：v0 请求/通知的具体 JSON schema 与错误码。
- **Q-PROTO-2**：鉴权、多用户与远程 TCP 传输何时引入。
- **Q-PROTO-3**：MCP 适配器暴露哪些 operation 与资源；是否需要资源订阅。
- **Q-PROTO-4**：流式事件格式（文本增量、工具调用状态、记忆注入提示等）如何定义与版本化。
