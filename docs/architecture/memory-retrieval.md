# 记忆检索

状态：accepted（2027-01-01）

## 范围

负责：唤醒注入 `memory_context` 的内容/来源/顺序、主 Thread 使用说明与按需只读记忆工具（读取条目/索引/搜索记忆与 journal、按引用回查原 Thread 历史）、注入预算/省略/降级、派生全文/日期/thread 索引、跨 Thread 共享语义、`agos-bot` memory hooks 接入与 `INV-RET-*`。

不负责：记忆四类存储/条目 schema/确认规则/及时写入/tidy/journal 格式/prompt 资产/配置默认（见 [`memory-store.md`](memory-store.md)）、Thread 唤醒顺序/hook 机制/turn 边界（见 [`threads.md`](threads.md)）、模型协议投影（见 [`models.md`](models.md)）、上下文压缩（见 [`threads.md`](threads.md) 与 M3b）、storage/恢复（见 [`persistence.md`](persistence.md)）。

## 归属、hook 与派生索引

- 记忆检索/注入实现位于 L1 `agos-bot` 的 memory 模块，使用通用 hooks（`ContextHook::inject_context` 与记忆只读工具作为 `ToolHook` 定义）经 kernel 固定顺序注册注入 Thread；不依赖 `agos-storage` 或事件日志；Thread 不认识 memory 术语/类型/路径，只接收通用 hook 的上下文贡献并像普通只读工具一样调用工具。
- 内核/`agos-bot` 从 Bot 记忆目录派生可搜索索引（v0 以文本全文检索为主；不引入 embedding/向量语义检索，推迟到后续确认）。索引是派生视图，可从规则/知识/事实/日志文件删除重建，**记忆文件才是事实来源**；索引包含全文倒排、日期与 thread/turn 映射；写入后增量更新或按版本/mtime 懒重建；索引损坏自动重建并记录诊断；检索只返回调用方 Bot 命名空间内的结果（`INV-RET-4`）。
- **M3 状态**：设计已接受（ADR-0027）；M3a P1 已在 `agos-bot::memory` 落地派生文本索引基础（`index/entries.jsonl` + `manifest.json` + 按日 `index/journal/<YYYY-MM-DD>.jsonl` 可重建、损坏/缺失按需重建）以及可构造的只读记忆工具定义/handler/`ToolHook` 适配器（条目/索引列出、读取、active 记忆搜索、基础 journal 检索/读取，含调用方 Bot 身份隔离与逻辑引用输出）；store 打开只列举 journal 日期，搜索/读取按查询日期范围懒读取单个日文件（有界缓存，不整篇加载全部历史 journal）并增量更新该日 day/key 索引；全局 `(thread_id, turn_id)` 幂等与 journal 记录 id 唯一性通过按日轻量 `index/journal-keys/<YYYY-MM-DD>.jsonl` 流式查找维护（首行 `journal_index_meta` 记录源字节长度/原始行数/记录数/末记录 ID，读取前核对源文件长度与记录计数，空/截断/陈旧/损坏索引从日文件流式重建回写；不可验证其他日期时记录诊断并保守拒绝 append；跨日期重复加载时诊断并按较早日期优先去重）。`memory_context` 注入、通用 hooks/后台任务、kernel 固定顺序注入、完整 journal 回查工具与按引用回查原 Thread 历史留 P2；旧 M2 预检索占位端口代码仍待 P2 清理（P1 未改 kernel/product 其他 crate；见 [`../architecture/repository.md`](repository.md) 的 M3 清理计划）。P2 接线 `MemoryToolHook` 时必须解决与 `ToolsToolHook` 的工具派发互斥（按工具名路由到唯一 owning hook，避免同一调用被两个 hook 竞争执行）、Bot 删除路径调用 `MemoryStore::mark_bot_deleted`、并补 Thread 级集成测试（成功/错误结果、删除 Bot 拒绝、跨 Bot ctx 拒绝）。

## 唤醒注入与 `memory_context`

每次唤醒在主模型调用前，由 memory 的 `ContextHook::inject_context` 追加**一个整合后的记忆块**（`memory_context`，尾部 hook 贡献，不写入 canonical 历史前缀；每次新唤醒按当前记忆生成）：

1. **当前 `rules.md` 入口/检查说明**：小记忆直接给出 rules 内容/入口；已索引/分片时给出 `rules.md` 索引、各分片作用域/摘要、给模型看的检查顺序与使用说明（如“回答前先按顺序读取 `rules/global.md`，再按任务读取对应项目/主题规则分片，不确定时使用记忆搜索”）。
2. **`facts.md` / `knowledge.md` 索引或摘要**：条目 ID/scope/tags + 一行摘要 + 逻辑引用/行范围，不包含完整正文。
3. **记忆使用 prompt 说明**：告诉主 Thread 如何按顺序读取、何时调用只读记忆工具读取完整条目/搜索 journal/回查原 Thread、如何区分索引省略与未命中。
4. **明确省略提示**：超出预算时按确定顺序截断并在块中给出省略条目数/范围提示，不静默丢弃。

规则：

- 记忆块必须标记来源为记忆子系统（`source`/`provenance` 为 memory，使用稳定标记如 `<agos_memory_context>`），不得伪装成用户角色；不修改持久化用户原文或更早轮次。模型协议投影规则见 [`models.md`](models.md)。
- `memory_context` 与动态 hook 贡献始终在请求尾部，禁止注入系统提示词顶部；稳定系统说明可由模型装配保留，其变化导致前缀缓存失效可接受；canonical 历史前缀的稳定性仍见 `INV-THREAD-8`。
- 跨 Thread 共享语义：memory 模块写入立即落盘；任何 Thread 下次唤醒即注入当前记忆入口/索引，无需 per-Thread 游标、逐变更通知或旧同步块设计；不活跃 Thread 不累积通知。旧同步游标/变更块设计已随 ADR-0027 取消（后续代码清理见 roadmap/repository）。
- **降级**：记忆读取/索引生成失败、不可用或为空时必须确定地降级为只注入可用的 rules 入口/使用说明或跳过记忆块继续，不得阻塞或卡死主 Thread；不产生空块（无任何可注入内容时跳过）。
- v1 不启动独立检索子模型/子线程；先注入规则入口 + 索引 + 使用说明，由主 Thread 按需调用只读工具。若后续评测证明漏读再评估准备步骤/子线程（Q-RET-5）。

## 只读记忆工具与回查

主 Thread 只暴露**只读**记忆工具集合（作为 `ToolHook` 工具定义注入；普通 `NonWaitable` 工具路径，`INV-TOOL-2` 隔离）：

- 读取/列出条目与索引：按逻辑引用/条目 ID/分片读取完整条目；列出索引/分片摘要；搜索 active 记忆（全文检索，按确定性排序返回逻辑引用 + 摘要 + 行范围/ID）。P1 已实现该组只读工具的定义/handler（`memory_list`/`memory_read`/`memory_search`）及只读隔离测试，kernel 注入与按引用回查原 Thread 历史留 P2。
- 检索 journal：按日期范围/关键词/thread/turn 搜索 `journal/YYYY-MM-DD.jsonl` 摘要，返回摘要与原始 `thread_id`/`turn_id`/消息/事件引用，只读、按日期分片定位不整篇加载。
- 按引用回查原 Thread 历史：通过内核通用只读 Thread 历史查询端口（见 [`kernel.md`](kernel.md)、[`threads.md`](threads.md)）按 journal 记录的 `thread_id`/`turn_id`/`message_id` 读取调用方 Bot 内原 Thread 的只读历史片段，供模型回看原对话细节（不暴露真实存储/不修改原 Thread/不跨 Bot）。
- 工具返回逻辑引用/ID/出处与摘要，绝不返回真实磁盘路径；失败作为模型可见工具错误结果返回，不使 Thread 崩溃；工具**没有**写入/编辑/删除接口。
- **写入只由 memory 模块后台任务完成**（每 turn 总结/提取与每日 tidy，见 [`memory-store.md`](memory-store.md)）；普通 Thread 与记忆工具不改写记忆或 journal。

## 预算、截断与降级

- 注入 `memory_context` 按**行数**预算（可配置，默认见 [`memory-store.md`](memory-store.md) 的 `memory.wake_context_max_lines`=200 行）；预算分配优先 rules 入口/检查说明，其次 facts/knowledge 索引与使用说明/省略提示；截断必须确定（固定顺序/稳定结果）并给出显式省略信息。
- 超出预算不得包含完整条目正文/完整 journal 文本/真实路径；主 Thread 需要细节时用只读工具读取。
- 检索/索引/注入失败、超时或索引不可用时按「唤醒注入与 memory_context」降级放行；检索工具失败作为工具错误结果返回；后台索引重建可异步进行、不阻塞主对话。

## 约束

- **INV-RET-1**：每次唤醒进入主模型调用前必须注入由当前 Bot 记忆派生的 `memory_context`（rules 入口/检查说明 + facts/knowledge 索引 + 使用说明；可因空/降级跳过），注入失败或索引不可用不得阻塞主 Thread 推理。
- **INV-RET-2**：注入的记忆内容必须是显式的 `memory_context` 块/尾部 hook 贡献，携带 memory 来源/provenance 与稳定标记，不得伪装用户消息、不得改写持久化原文或 canonical 历史前缀。
- **INV-RET-3**：唤醒注入与只读记忆工具（读取/列出/搜索、journal 检索、按引用回查）必须只读，不得修改目标 Bot 的记忆、journal 或其他 Thread 历史；写入只由 memory 模块后台任务完成。
- **INV-RET-4**：检索索引、注入结果与检索工具结果不得跨 Bot 泄漏，且不得暴露真实磁盘路径。
- **INV-RET-5**：`memory_context` 只包含 rules 入口/检查说明、facts/knowledge 索引或摘要、使用说明与省略提示，不得包含完整条目正文、完整 journal 正文或物理磁盘路径；行预算可配置（默认 200 行），截断必须确定并提供省略信息。
- **INV-RET-6**：记忆检索索引必须从记忆文件派生、可重建且不作为事实来源；索引缺失/损坏时可降级重建或跳过注入而不阻塞主流程，v0 全文检索为主且不依赖 embedding。

## 已解决历史问题

- **Q-RET-1**（已解决，保留编号供历史 ADR/正文引用）：v1 不采用独立检索子流程；主 Thread 依据注入索引/使用说明与只读工具按需读取，后续评测再评估（见 Q-RET-5）。
- **Q-RET-3**（已解决）：v1 无独立检索超时；记忆注入/工具读取失败按降级规则处理，预算默认见配置表。
- **Q-RET-4**（已解决）：v0 采用文本全文/日期/thread 派生索引与确定性排序；不引入 embedding。

## 待定问题

- **Q-RET-5**：后续若 `bench/memory` 真实模式评测证明主 Thread 漏读记忆，是否引入轻量准备步骤/检索子线程（低优先级、只读、超时降级、独立模型接入）需届时评估；当前不实现。
