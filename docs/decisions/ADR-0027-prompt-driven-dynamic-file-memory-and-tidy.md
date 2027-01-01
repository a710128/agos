# ADR-0027: prompt 驱动的动态文件记忆、tidy 与取消长期唯一常驻维护

- 状态：accepted（2027-01-01）
- Supersedes：ADR-0020（部分取代：仅维护方式、写入/同步、检索流程与清理旧变更块设计；`agos-bot` 归属、普通文件直接读写、不依赖 storage/SQLite、Bot 逻辑隔离继续有效）
- 规范位置：[`../architecture/memory-store.md`](../architecture/memory-store.md)、[`../architecture/memory-retrieval.md`](../architecture/memory-retrieval.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/kernel.md`](../architecture/kernel.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/models.md`](../architecture/models.md)、[`../architecture/tools.md`](../architecture/tools.md)、[`../architecture/repository.md`](../architecture/repository.md)、[`../roadmap.md`](../roadmap.md)
- 相关旧决策：ADR-0002、ADR-0009、ADR-0010、ADR-0020（正文保持不变；本 ADR 取代 ADR-0020 中唯一常驻维护者、修订号/`last_memory_revision`/三档变更块、旧同步与检索流程相关语义，并同步清理继承自 ADR-0009 的旧同步语义）

## 背景

ADR-0020 在 `agos-bot` 内采用普通 Markdown 文件直接读写并取消 `agos-memory` crate，方向正确；但旧规范仍规定每 Bot 恰好一个长期唯一常驻维护 Thread（Bot 创建时原子创建）、逐轮提取 + 定期重提取 + 空闲整理的水位/策略版本任务、`last_memory_revision` + 三档 `MemoryChangeBlock` 的 level-triggered 同步，以及每次唤醒 fork 只读检索 Subthread 的 pre-retrieval 流程。这些设计带来 Bot 创建原子性、级联/恢复、长期维护上下文、bench 额外常驻线程与关键路径模型调用等复杂度，且与“记忆由 AI 完成、prompt 驱动、动态演进、journal 长期可回溯”的产品方向不符。

用户已确认的最终设计：记忆逻辑主要在 L1 `agos-bot` 的 `memory` 模块内，通过 Thread 提供的通用 hooks/公开方法操作 Thread，Thread 内核不认识 memory 术语；记忆分 RULES/HOWTO/FACTS 三类且必须来自用户或用户确认的信息；存储分为 rules/facts/knowledge/journal 四类，初始使用平文件，由每日 tidy 动态整理为索引 + 分片并支持分层；journal 每天一个 append-only JSONL 文件、长期保存、不进入 tidy 整理范围；取消长期唯一常驻维护者，改为模块单写者 + 每 turn 短生命周期总结 Thread + 每日短生命周期 tidy Thread；唤醒注入当前 rules 入口/检查说明 + facts/knowledge 索引 + 使用说明，不再维护 per-Thread 游标或变更块；主 Thread 只读记忆工具（读取/搜索记忆与 journal、按引用回查原 Thread 历史），写入只由 memory 模块后台任务完成；v1 不做事前检索只读子线程；上下文压缩保留到 M3 最后一个独立子包；bench/eval 只允许真实走产品记忆链路并接受独立 reviewer 防作弊监督。

## 决策

采用 **prompt 驱动的动态文件记忆**：`agos-bot::memory` 模块以普通文件直接读写 `rules`/`knowledge`/`facts`/`journal` 四类存储，`journal/YYYY-MM-DD.jsonl` append-only 长期保留且不在 tidy 整理范围；每 turn 结束由低优先级短生命周期总结 Thread 在 prompt 指导下生成 turn 摘要并提取/更新记忆，每日 tidy 短生命周期 Thread 读取前一天 journal 与当前记忆做重整优化并按 prompt 启发式动态拆分索引/分片；取消长期唯一常驻维护者与 Bot 创建原子创建要求，改为模块每 Bot 串行单写者；每次唤醒注入 rules 入口/检查说明 + facts/knowledge 索引 + 记忆使用说明（`memory_context`）并由主 Thread 用只读工具按需读取/搜索/回查，不保留 `last_memory_revision`、三档 `MemoryChangeBlock` 与 v1 pre-retrieval 只读子线程；压缩留到 M3b/P5。具体行为、schema、prompt 资产/迭代契约、配置默认与不变量见 [`../architecture/memory-store.md`](../architecture/memory-store.md) 与 [`../architecture/memory-retrieval.md`](../architecture/memory-retrieval.md)。

## 考虑过的替代方案

- **保留长期唯一常驻维护 Thread 与 Bot 原子创建**：需要实现 Bot+Thread 原子创建、长期维护者级联/恢复/压缩与 bench 常驻线程，收益主要是单一可审计实体，可用模块单写者、journal 与 `state.json` 审计替代；改为短生命周期后台任务并取消长期唯一常驻维护。
- **继续把记忆作为事件日志派生视图或与 storage 同事务**：普通文件直接读写更简单且符合现有 ADR-0020 方向；保持文件为事实来源，不引入 storage/事务。
- **固定单文件硬上限并在超限时截断/丢弃**：会丢失用户信息；改为平文件 → 索引 + 分片 → 分层索引的动态 tidy 演进，软规则写在 prompt 中并由模型判断，不硬截断。
- **保留 per-change inbox 广播或每 Thread 游标 + 三档变更块**：跨 Thread 及时共享通过“写入立即落盘 + 其他 Thread 下次唤醒注入当前快照”自然满足，无需 Thread 字段/事件或变更块；删除旧讲法。
- **保留 v1 pre-retrieval 只读检索子线程**：增加关键路径模型调用、延迟与调度/bench 适配；v1 先注入规则入口/索引 + 只读工具，后续若评测证明漏读再评估准备步骤/子线程。
- **tidy 作为主要新增写入路径并维护整篇改写**：与“及时写入”重复且难以保证确认来源；tidy 的核心职责明确为重整优化，允许在 prompt 规则约束下改写/合并/重组 active 记忆但须保留来源与确认证据。
- **v0 引入 embedding 语义检索**：增加依赖与不确定性；v1 以派生全文索引为主并推迟 embedding。
- **为 bench 给产品开特例或改用例/评分**：破坏黑盒与公平性；改为通用后台任务驱动注入与静默等待接缝，bench 不得改 80 用例/评分/rubric/world，接受独立 reviewer 监督。
- **把上下文压缩与记忆闭环耦合在同一批实现**：风险大难以独立评审；拆分为 M3a（记忆闭环）与 M3b（压缩）两个子阶段。

## 后果

- 重写 `memory-store.md` 与 `memory-retrieval.md`，更新 `threads.md`/`kernel.md`/`persistence.md`/`models.md`/`tools.md`/`repository.md`/`glossary.md`/`product.md`/`roadmap.md`/`docs/README.md`/`README.md`/`docs/ops/engineering-lead.md` 中的旧方案表述；`INV-MEM-*`/`INV-RET-*`/`INV-PERSIST-6`/`INV-TOOL-2`/`INV-KERNEL-3` 按新语义改写并新增必要约束，旧 Q-MEM/Q-RET 已解决项保留编号放入「已解决历史问题」。
- `agos-bot::memory` 获得受限文件 IO 与 `agos-model` 依赖白名单（manifest 守卫更新留 P1/P2）；通用 turn-finished hook、只读 Thread 历史查询端口、后台扩展任务静默等待/定时/低优先级线程接缝与可注入 driver 留 P1/P2 实现。
- P0 仅改文档与 ADR，不改产品代码、测试、bench/memory 用例/README 与评测评分；旧 `ModelAnnotation::MemoryChange`/`render_memory_change` 与旧 `PreRetrievalHook`/`with_pre_retrieval` 代码在后续 P1/P2 代码包删除；`bench/memory/README.md` 的 `real` 更新留到 P2 实现后再改。
- M3 拆为 M3a 记忆闭环（P0–P4）与 M3b 上下文压缩（P5）；压缩完成前 bench `compact` 控制步保持 `UNSUPPORTED`，不伪造通过。
