# ADR-0023: 缺失或改名工具的确定性失效注记

- 状态：accepted（2026-12-29）
- Supersedes：ADR-0018
- 规范位置：[`../architecture/tools.md`](../architecture/tools.md)、[`../architecture/threads.md`](../architecture/threads.md)、[`../architecture/persistence.md`](../architecture/persistence.md)、[`../architecture/models.md`](../architecture/models.md)
- 相关旧决策：ADR-0018（waitability 不持久化、工具 hooks 与恢复/fork/compact 未终态取消等继续有效；本 ADR 关闭 `Q-TOOL-5` 并补充缺失/改名处理）

## 背景

waitability 不持久化，工具注册表可能随部署/测试变化；已持久历史（含 fork-of-fork 复制历史与 Job 事实）可能引用当前注册表缺失或改名的工具。ADR-0018 将缺失/改名与同名分类变化的处理留作 `Q-TOOL-5` 待用户确认，导致恢复/fork/compact 对已失效果工具的模型可见性未定。用户最终决定：缺失/改名时向模型注入确定性“工具已失效/不可用”说明（类似 interrupt/error context 的尾部系统注记），不改旧历史/旧前缀、不补事件/终态、不重跑、不迁移/取消 Job；同名 waitability 分类变化不触发注记。

## 决策

重启恢复、fork（含 fork-of-fork）、compact 及模型上下文装配时扫描该 Thread 全部已持久历史引用的工具，当前注册表按名缺失/改名的工具由 [`../architecture/tools.md`](../architecture/tools.md) 在模型投影尾部（所有 canonical 消息投影之后）注入确定性 `<agos_tool_unavailable>` 系统注记（`source/provenance=system`、固定标记+确定性 JSON、仅投影不写 canonical history/事件/已提交前缀、排序去重幂等、fork 仅追加复制前缀之后、compact 视图边界保留、重启按已持久记录检测）；注记每请求按当前注册表重算，可在尾部出现/移动/消失但不改写 canonical 历史前缀（`INV-THREAD-8` 针对 canonical 历史/已提交前缀）；同名分类变化不触发注记，后续快照/注入使用当前分类，已有 Job 不迁移/不取消；未终态工具恢复一律取消不重跑，已终态历史不改写；关闭 `Q-TOOL-5`。细节与 `INV-TOOL-3` 见 [`../architecture/tools.md`](../architecture/tools.md)。

## 考虑过的替代方案

- **缺失/改名按 NonWaitable 静默兜底（原 Q-TOOL-5 推荐 A 的仅分类部分）**：模型仍看到历史工具调用却不知道工具已失效，可能再次请求失效工具；改为可见确定性注记，同时保留历史/Job 事实。
- **把缺失与改名区别处理或分类变化也注记**：注册表只按名称暴露工具，无法区分缺失与改名；同名分类变化是当前定义变化而非工具失效，明确不触发注记以避免误报与 Job 迁移。
- **写入持久历史/synthetic inbox 消息或给已终态调用补事件**：会污染/改写历史与前缀、破坏前缀缓存与恢复确定性；改为仅模型投影尾部系统注记（不新增持久事件/字段），不伪装用户原文。
- **重跑或补取消历史工具调用/Job**：违反 at-most-once 与历史只读；仅未终态恢复继续 cancelled 不重跑，Job 保留事实不迁移/不取消。
- **把注记附着到用户消息或系统提示顶部**：与 `<agos_error_context>` 混淆、受新用户输入条件限制且可能破坏前缀；改为独立投影尾部系统说明。

## 后果

- `tools.md` 新增工具失效注记规范并更新 `INV-TOOL-3`；`threads.md`/`persistence.md`/`models.md` 引用该规则；`glossary.md` 增加术语。
- 模型投影包含确定性尾部注记；canonical 已终态历史/已提交历史前缀/Job ledger 不变，前缀保持；投影尾部注记每请求可移动/消失而不改历史前缀；fork 注记只追加复制前缀之后且不写源 Thread；同名分类变化不产生注记、按当前分类用于后续快照/注入且已有 Job 不迁移/不取消。
- `Q-TOOL-5` 关闭并保留已解决编号供历史引用；ADR-0018 状态行更新为部分被本 ADR 取代、正文保持不变（本 ADR 仅关闭其未决问题并补充缺失/改名处理）；测试计划列出缺失/改名检测、历史扫描、fork/compact/重启、分类变化、前缀稳定与不重跑/不改终态/不迁移 Job 等场景，不伪造未实现测试引用。
