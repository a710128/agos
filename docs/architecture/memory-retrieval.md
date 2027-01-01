# 记忆检索

状态：accepted（2026-12-29）

## 范围

负责：记忆全文索引、只读检索工具、事前检索流程、记忆上下文块内容与预算、检索能力的 `agos-bot` 归属与 hook 接入。

不负责：记忆文件格式/归属/修订号与变更同步块（见 [`memory-store.md`](memory-store.md)）、Thread 唤醒顺序与 hook 机制（见 [`threads.md`](threads.md)）、内容块在模型协议中的整体投影（见 [`models.md`](models.md)）、Thread 上下文压缩（见 [`threads.md`](threads.md)）、存储引擎与恢复（见 [`persistence.md`](persistence.md)）。

## 归属与索引

- 记忆检索实现位于 L1 `agos-bot` 的 memory 模块（与 store/maintainer 同包），构造 `ContextHook`（`pre_retrieval`/`inject_context`）与只读记忆工具定义（`ToolHook`）经 kernel 公开注入 API 注入 Thread；不依赖 `agos-storage` 或事件日志。Thread 不认识检索内容/记忆业务语义，只接收通用 hook 注入的 `memory_context` 内容块。**M2 状态**：仅保留 `crates/agos-bot/src/memory/` 边界占位与 `TODO(M3)`，不提供索引、检索工具或事前检索 hook/内容块，均留待 M3 实现。
- 内核/`agos-bot` 从 Bot 的 memory 文件夹派生可搜索索引（v0 以文本全文检索为主；向量/语义检索推迟，不做 v0 依赖）。索引是派生视图，可随时从普通 Markdown 记忆文件重建；**记忆文件才是记忆内容的事实来源**。
- Maintainer 可额外维护人工可读的目录/索引页，但它不是内核检索的唯一入口。
- 记忆检索只返回调用方 Bot 命名空间内的内容；索引与检索工具路径不跨 Bot 泄漏。

## 事前检索（Pre-retrieval）

每次唤醒在主 Thread 推理前，按 [`threads.md`](threads.md) 的「唤醒顺序」执行事前检索（通过注入的 hook 实现）：

1. `agos-bot` 的同步 hook 已完成记忆变更同步（必要时在 Thread 状态/事件批次中追加 `MemoryChangeBlock`，见 [`memory-store.md`](memory-store.md)），并追加/消费触发消息批次。
2. hook 请求 fork 目标 Thread 当前上下文的**只读快照**（经 `HookHost`/Thread 通用能力）；快照必须包含本轮 `MemoryChangeBlock` 与触发消息批次。
3. 启动临时检索 Subthread（关键路径工作）：
   - 只读快照、只暴露只读记忆工具；禁止修改记忆、父 Thread 的 inbox 或历史。
   - 批次内多条用户消息保持为独立、有序的 canonical 消息，禁止合并正文；检索按消息/块顺序处理整个批次。
   - 判断这批消息是否需要长期记忆；需要时使用只读记忆工具（检索、读取）查找相关记忆，可多轮调用工具；记忆读取直接访问 Bot 普通记忆文件/派生索引（文件式存储，见 [`memory-store.md`](memory-store.md)）。
   - 产出一段有界的记忆上下文内容：只给出记忆空间**索引**（逻辑引用 + 行范围 + 简要摘要），不包含完整记忆正文；主 Thread 需要细节时通过只读记忆工具读取。
4. 将结果作为**一个整合后的 `memory_context` 块**追加到原触发消息批次之后，再让主 Thread 正常推理；批次内各项按消息/块顺序合并。一次唤醒最多追加一个 `memory_context` 块。
5. 临时检索 Subthread 在结果返回、失败或超时后自动终止；其执行 trace 由 `agos-bot`/hook 边界独立保存用于审计，不进入主 Thread 上下文；最终只注入整理后的记忆块。

规则：

- 记忆块必须标记来源为记忆子系统，不得伪装成用户角色，见 [`threads.md`](threads.md)。
- 判断为“不需要记忆”时跳过注入，不产生空块。
- 检索失败、超时或索引不可用时必须降级为“不注入记忆继续”，不能阻塞或卡死主 Thread。
- 事前检索在用户消息的关键路径上，其检索子线程必须获得足够高的调度优先级，见 [`scheduler.md`](scheduler.md)。
- 预算按**行数**计算且可配置；早期宽松默认值为 **200 行**，暂不设严格字节上限。超出预算时采用确定性截断，并在块中给出截断/省略信息。
- `memory_context` 与 `MemoryChangeBlock` 始终追加在 Thread 尾部，禁止注入系统提示词顶部；稳定记忆索引/说明可以放在系统提示词中（类似 `AGENTS.md`），其变更导致模型前缀缓存失效是可接受的。模型协议投影规则见 [`models.md`](models.md)。
- 除事前检索外，Thread 在自身推理过程中也可主动调用只读记忆检索工具（模型自发查找）。

## 约束

- **INV-RET-1**：每条进入 Thread 的用户消息批次在主 Thread 推理前都必须经过事前检索流程（失败或超时降级放行）。
- **INV-RET-2**：注入的记忆内容必须是显式的 `memory_context` 块，并携带来源引用。
- **INV-RET-3**：事前检索不得修改目标 Bot 的记忆，只读。
- **INV-RET-4**：检索索引与检索结果不得跨 Bot 泄漏。
- **INV-RET-5**：`memory_context` 只包含记忆空间索引（逻辑引用 + 行范围 + 简要摘要），不得包含完整记忆正文或物理磁盘路径；行预算可配置（早期默认 200 行），截断必须确定并提供省略信息。
- **INV-RET-6**：临时检索 Subthread 必须 fork 只读快照、只能使用只读记忆工具，在结果/失败/超时后自动终止，trace 独立保存且不进入主 Thread 上下文，禁止消费或修改父 Thread 的 inbox/历史。

## 事后检查

回答完成后对照记忆检查是否违背约束的事后流程暂不设计，不进入 v0。

## 待定问题

- **Q-RET-1**：检索子线程判断“是否需要记忆”的标准与提示词策略；是否与检索合并为一个推理循环。
- **Q-RET-3**：检索超时阈值与降级策略的具体参数。
- **Q-RET-4**：全文索引的具体实现与排序/过滤规则；何时引入 embedding 语义检索。
