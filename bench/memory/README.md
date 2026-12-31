# Agos Memory 评测数据

本目录存放仅用于测试的 memory 端到端评测数据，不参与构建或产品运行；评测 runner 属于后续测试代码，不在本目录实现。数据以 `catalog.md` 的 80 条用例目录为准，共 `RULES` 24 条、`HOWTO` 24 条、`FACTS` 28 条、`SYSTEM` 4 条。

## 目录布局

- [`SUMMARY.md`](SUMMARY.md)：80 条用例的一行摘要汇总表（ID、类型/象限、摘要、trace profile、R1 用户轮数、工具），方便快速浏览。
- `bench/memory/cases/{rules,howto,facts,system}/`：按 `memory_type` 分目录存放用例文件，一 case 一 JSON，文件名与 `id` 一致（如 `cases/rules/RULES-W-SHOULD-01.json`）。
- `bench/memory/schema/case.schema.json`：v2 用例 JSON Schema（draft 2020-12），约束必填字段、ID 模式、枚举、trace 结构、工具白名单与 world 形状。
- `bench/memory/coverage.json`：80 条期望用例的 ID、`memory_type`、`quadrant` 与数量统计，用于检查缺失、多余和重复。
- `bench/memory/tools/validate_cases.py`：纯 Python 3 标准库校验脚本，检查已有用例补齐及契约约束。

## 用例契约要点

- 每个 JSON 使用 `schema_version: 2`，包含 `id`、`memory_type`、`quadrant`、`title`、`summary`、`threshold_basis`、`coverage`、`trace_profile`、`persona`、`tools`、`world`、`traces`、`grading` 等字段；`notes` 可选。
- 每个 case 至少 2 段 trace：先写后读，读写发生在不同 Thread；所有 `write` trace 在 `read` trace 之前且不带 `eval_turn`；恰好一个 `read` trace 带 `eval_turn`，其历史不得包含写入 trace 的原始事实或答案。
- `trace_profile` 为 `short` / `medium` / `long`，用于描述整个 case 的对话长度分布。
- `grading` 只描述对读取 trace 评测轮最终助手输出文本的期望：`must_include`、`must_exclude` 与 `manual_rubric`。

## 评测原则

- **端到端黑盒**：只运行完整 Agos Thread 与 memory 模块，只根据读取 trace 评测轮的最终模型输出判断 PASS/FAIL。
- **不检查 memory 内部过程**：不检查记忆文件、special block、hook 或检索内容，也不在用例 JSON 中放置 `checks`、`memory_checks`、`injection_checks`、`special_blocks` 等内部检查字段；读写是否生效最终都通过读取 trace 的最终输出体现。
- **读写分离与多 trace**：写和读必须分离到不同 Thread；更新、删除、冲突和多次写使用 3 段或更多 trace，避免读取 trace 自身历史直接泄露答案。
- **NoMemory 基线验证**：同一批用例可用于无记忆基线对照，确认正向用例（`W-SHOULD` / `R-SHOULD`）在缺少记忆时无法答对或会泄露，负向用例（`W-SHOULD-NOT` / `R-SHOULD-NOT`）在错误记忆下会明显违背 `must_exclude` 或 rubric。

## 校验

在仓库根目录运行：

```sh
python3 bench/memory/tools/validate_cases.py
python3 bench/memory/tools/validate_cases.py --strict
python3 bench/memory/tools/validate_cases.py --root /path/to/repo
```

默认模式只校验当前已存在的用例并报告缺失数量；`--strict` 要求 80 条齐全且 `memory_type` / `quadrant` 计数与 `coverage.json` 一致。
