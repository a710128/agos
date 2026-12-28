# ADR-0011: 显式块级流式事件与封闭 finish_reason 枚举

- 状态：accepted（2026-12-28）
- 规范位置：[`../architecture/protocol.md`](../architecture/protocol.md)、[`../architecture/models.md`](../architecture/models.md)

## 背景

回复消息包含多种 ContentBlock，流式文本增量必须能无歧义地归属于具体块；若依赖“追加到最后一个文本块”的隐式规则，多块、工具调用或未来块类型会破坏增量归属与客户端解析。同时不同模型供应商的结束原因字符串各不相同，若原样透传到协议层，会让 Client 无法稳定判定完成语义，也会把供应商差异泄漏到 Agos 内部协议。失败调用与“模型返回了有效响应但结束原因为错误/过滤/未知”也需要明确区分。

## 决策

M1 流式块通过显式的 `turn.block.started` 声明，`block_index` 是回复 Message content 向量的 0-based u32 下标，严格递增、不跳号、不复用；`turn.text.delta` 只允许追加到已启动且未关闭的块，不存在隐式创建，也没有 `turn.block.completed`（块关闭由下一个块开始或 `turn.completed` 隐含），Client 以 `turn.completed` 的权威 Message 对账。结束原因在领域与协议间共享封闭枚举 `FinishReason`（wire 值 `stop`、`length`、`tool_calls`、`content_filter`、`error`、`unknown`）；ModelDriver 在边界归一化供应商值，未识别值映射为 `unknown`，原始值仅可保留在内部诊断/provenance。`usage` 为可选任意 JSON，M1 内核与协议不解释。具体事件 schema 与归一化规则分别见 `protocol.md` 与 `models.md`。

## 考虑过的替代方案

- **隐式创建块/追加到最后一个文本块**：多块或未来块类型下增量归属不明确，客户端难以恢复块边界。
- **发送 `turn.block.completed`**：当前块关闭可由下一个块开始或 turn 完成推导，额外事件增加状态机与兼容负担；未来需要时可按加性规则补充。
- **透传供应商 finish_reason 字符串**：协议层泄漏供应商协议（违背 INV-PROTO-2），Client 无法稳定判断。
- **把所有非成功结束原因都映射为 `turn.failed`**：模型可能已返回有效响应（例如被内容过滤或供应商错误标记），应保留已完成响应并让 Client 通过 `finish_reason` 判断。

## 后果

- 协议 Client 必须维护已启动块索引状态，能够拒绝或标记非法 delta 并从权威 Message 对账。
- ModelDriver 实现需要为每个供应商维护到 `FinishReason` 的显式映射，未知值降级为 `unknown`。
- 未来新增块类型与新 finish 原因需要协议版本化或加性演进评审；`usage` 的解释留给后续里程碑与上层消费方。
