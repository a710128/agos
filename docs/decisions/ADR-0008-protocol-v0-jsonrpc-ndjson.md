# ADR-0008: v0 协议采用单连接多路复用的 JSON-RPC 2.0 over UDS NDJSON

- 状态：accepted（2026-12-28）
- 规范位置：[`../architecture/protocol.md`](../architecture/protocol.md)

## 背景

v0 需要 CLI 客户端通过本地进程边界与长期运行的 Server 通信，支持请求/响应、Thread 事件流、幂等发送、明确错误语义与后续加性演进。协议必须避免供应商格式泄漏，并便于未来其他语言客户端接入。

## 决策

v0 协议采用 JSON-RPC 2.0 消息经 Unix domain socket 以 NDJSON 传输，单连接多路复用、禁止 batch、单行上限 1 MiB；使用带前缀的 UUIDv7 不透明 ID、加性版本化与标准/应用错误码。具体方法、线格式、事件与错误定义以 [`../architecture/protocol.md`](../architecture/protocol.md) 为准。

## 考虑过的替代方案

- **gRPC / Protobuf**：需要额外工具链与 schema 生成，原型期成本高，且流式订阅与单连接多路复用的复杂度不一定更低。
- **WebSocket / 远程 TCP**：v0 为本地单机场景，UDS 已足够且天然限定本机权限；远程传输属于后续待定问题。
- **JSON-RPC batch 数组**：增加 Server 侧错误归因与流式事件交错处理复杂度，v0 无批量性能需求。
- **数字自增 ID 或供应商风格 ID**：不透明带前缀 UUIDv7 更利于跨日志/事件引用、避免猜测与后续迁移。
- **原地演进 schema**：会让旧客户端静默不兼容；加性忽略未知字段并规定破坏性变更走新版本更安全。

## 后果

- CLI 与未来其他语言客户端可直接用 JSON 通信，测试可确定性检查线格式。
- NDJSON 行上限与单连接模式需要明确的超限拒绝与错误处理，批量请求的需求若出现需新增协议版本或方法。
- 鉴权、多用户与远程传输留待后续决策，不在本 ADR 覆盖范围内。
