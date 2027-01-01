# ADR-0020: Bot 内文件式记忆模型与取消 agos-memory

- 状态：superseded by ADR-0027（部分取代：仅维护方式、写入/同步、检索流程与清理旧变更块设计；agos-bot 归属/文件直接读写/不依赖 storage/隔离继续有效）
- Supersedes：ADR-0009
- 规范位置：[`../architecture/memory-store.md`](../architecture/memory-store.md)、[`../architecture/memory-retrieval.md`](../architecture/memory-retrieval.md)、[`../architecture/repository.md`](../architecture/repository.md)
- 相关旧决策：ADR-0002（已被 ADR-0009 取代）；本 ADR **部分取代/细化 ADR-0009 的归属与持久化部分**（内核独立记忆子系统/独立 crate/记忆与 storage 事件事务绑定 -> `agos-bot` 内文件式直接读写记忆），ADR-0009 的其他语义（Bot 逻辑隔离、唯一 maintainer 单写者、append-only 前缀稳定性、level-triggered 记忆变更同步与三档降级）继续有效；ADR-0009 仅更新状态行，正文保持不变。

## 背景

既有规范把记忆放在计划中的独立 `agos-memory` crate，并规定记忆文件是事件日志派生视图、记忆同步/变更事件与 storage 同事务原子提交（`INV-PERSIST-6` 等），把简单文件读写复杂化为事件溯源事务。用户最终决策：`agos-bot` 与 `agos-thread` 平级且单向依赖 thread；memory 在 `agos-bot` 包内实现，取消独立 `agos-memory` crate；记忆持久化参考 Orca 的普通文件（Markdown）实践，memory 读写直接操作文件，不依赖 storage/SQLite、不走同事务持久化端口；保留仍适用的记忆语义 INV-MEM/RET（编号与语义不因架构拆分改变，除存储一致性条款按新模型重写）。

**本机 Orca 调研事实（2026-12-29 对 `/Applications/Orca.app` 与 `~/.orca/bots/` 只读检查）**：Orca Bot home（`~/.orca/bots/<bot>/`）包含 `MEMORY.md` 与 `memory/` 目录（创建时以独占方式写入 `SOUL.md`/`MEMORY.md` 并建 `memory/`）；`MEMORY.md` 是普通 Markdown 事实索引（一行一条、新事实在前、建议约 60 行、读取约 200 行上限），细节在 `memory/<topic>.md`，被移除/过期事实归档到 `memory/archive.md`，状态/进度放 `memory/journal/`；`orca bot memory forget --fact` 直接移除 `MEMORY.md` 行（在 turn 外直接改的行会被恢复）；Orca 直接读取文件内容注入对话上下文并在检测到聊天外修改时注入当前文本/变更提示；定时 tidy-up 由模型输出结构化操作，Orca 校验后**自己写文件**（明确禁止模型直接编辑文件），限制变更行数/比例/主题名并保留日期/来源标记。全程没有 SQLite 或事件事务参与记忆读写。

## 决策

记忆子系统归属 `agos-bot` 包内 `memory` 模块（`agos-bot -> agos-thread` 单向，thread 不认识 memory），取消 `agos-memory` crate；记忆内容以 Bot 专属目录中的普通 Markdown 文本文件直接存储，`agos-bot` 直接以文件系统 API 读写，文件本身是记忆内容的事实来源，不依赖 `agos-storage`/SQLite/事件日志，不与 Thread 事件同事务；保留 Bot 逻辑隔离、唯一 maintainer 单写者、文件式索引派生、level-triggered 变更同步（`last_memory_revision` + 三档 `MemoryChangeBlock`）与 INV-MEM/RET 编号语义，存储一致性条款按文件模型与最佳努力事件持久化重写（见 [`../architecture/memory-store.md`](../architecture/memory-store.md)、[`../architecture/memory-retrieval.md`](../architecture/memory-retrieval.md)、[`../architecture/persistence.md`](../architecture/persistence.md)）。

## 考虑过的替代方案

- **保留独立 `agos-memory` crate 与 storage 端口**：增加依赖与端口层，且记忆与 Bot 所有权/Thread hooks 强关联；放 `agos-bot` 内部模块更自然并消除依赖环/中间端口。
- **继续把记忆文件作为事件日志派生视图、与 storage 同事务持久化**：需要为每次文件编辑构造事务事件与恢复重建，复杂度高且与 Orca 的普通文件直接读写实践及用户“舍弃事务性”方向相反。
- **把记忆文件与 SQLite 元数据混合存储**：同一记忆状态分裂在两个存储介质，恢复/一致性复杂；改为文件本身为事实来源，修订号/变更历史由 memory 模块用普通文件/元数据维护（具体格式见 Q-MEM-1/2/8）。
- **把记忆合成进 `agos-thread`**：会让 Thread 依赖 Bot 所有权/记忆业务并膨胀；通过 hooks 注入保持 Thread 通用。
- **自行发明不同于 Orca 的复杂文件布局**：调研显示普通 Markdown 索引+主题目录+归档/日志已可工作；Agos M3 可借鉴其模式，具体 schema 仍待用户确认（Q-MEM-1 等）。

## 后果

- 记忆读写简单、可读、与 Thread 事务解耦；文件系统写/崩溃一致性、元数据与整理策略由 `agos-bot` memory 模块负责（待定 Q-MEM-1/2/8）。
- `INV-PERSIST-6` 重写为 memory 文件模型/不依赖 storage 事务的语义；`INV-MEM-5/6/9` 保留编号并把“commit/事件事务”措辞改为文件式修订号与 Thread 事件批次内存原子推进/异步持久化。
- 记忆内容不随事件日志重建/恢复；事件日志若含 memory 扩展审计事件仅为 best-effort，不承担记忆事实来源。记忆不进入 storage 同事务/回滚保证。
- `agos-memory` 计划取消；`repository.md`/`roadmap.md`/glossary 同步更新；M3 在 `agos-bot` 内实现具体行为并补测试。
