# Agos Memory 评测数据

本目录存放仅用于测试的 memory 端到端评测数据，不参与构建或产品运行；评测 runner 实现于仅测试用的 `crates/agos-memory-bench`（见下文），不在本目录内实现。数据共 80 条（`RULES` 24 条、`HOWTO` 24 条、`FACTS` 28 条、`SYSTEM` 4 条），以 `coverage.json` 的期望用例清单与 `cases/` 下的用例文件为准。

## 目录布局

- [`SUMMARY.md`](SUMMARY.md)：80 条用例的一行摘要汇总表（ID、类型/象限、摘要、trace profile、R1 用户轮数、工具），方便快速浏览。
- `bench/memory/cases/{rules,howto,facts,system}/`：按 `memory_type` 分目录存放用例文件，一 case 一 JSON，文件名与 `id` 一致（如 `cases/rules/RULES-W-SHOULD-01.json`）。
- `bench/memory/schema/case.schema.json`：v2 用例 JSON Schema（draft 2020-12），约束必填字段、ID 模式、枚举、trace 结构、工具白名单与 world 形状。
- `bench/memory/coverage.json`：80 条期望用例的 ID、`memory_type`、`quadrant` 与数量统计，用于检查缺失、多余和重复。
- `bench/memory/tools/validate_cases.py`：纯 Python 3 标准库校验脚本，检查已有用例补齐及契约约束。

## 用例契约要点

- 每个 JSON 使用 `schema_version: 2`，包含 `id`、`memory_type`、`quadrant`、`title`、`summary`、`threshold_basis`、`coverage`、`trace_profile`、`persona`、`tools`、`world`、`traces`、`grading` 等字段；`notes` 与 `oracle_memory` 可选（`oracle_memory` 仅 OracleMemory 基线读取）。
- 每个 case 至少 2 段 trace：先写后读，读写发生在不同 Thread；所有 `write` trace 在 `read` trace 之前且不带 `eval_turn`；恰好一个 `read` trace 带 `eval_turn`，其历史不得包含写入 trace 的原始事实或答案。
- `trace_profile` 为 `short` / `medium` / `long`，用于描述整个 case 的对话长度分布。
- `grading` 只描述对读取 trace 评测轮最终助手输出文本的期望：`must_include`、可选的 `must_include_any`（每个内层列表为 OR 组，每组至少命中一个；缺省为空）、`must_exclude` 与 `manual_rubric`。评分比对前做低风险归一化：全角 ASCII/全角空格折叠、ASCII 小写，连续空白仅在两侧均为 ASCII 字母数字时保留为单个空格，否则忽略（如 `8 份`/`8份`、`2026 年 2 月 28 日`/`2026年2月28日`）；仍是纯 `contains` 语义（`must_include` AND、`must_include_any` 每组 OR、`must_exclude` OR），不做正则、语义或否定感知评分；自动字段判分仅作参考/初筛，判定金标准是 `manual_rubric`（见「判定标准：manual_rubric 为金标准」）。

## 评测原则

- **端到端黑盒**：只运行完整 Agos Thread 与 memory 模块，只根据读取 trace 评测轮的最终模型输出判断（自动判分与 `manual_rubric` 都只针对该最终助手输出，不检查 memory 内部）；判定标准见下节。
- **不检查 memory 内部过程**：不检查记忆文件、special block、hook 或检索内容，也不在用例 JSON 中放置 `checks`、`memory_checks`、`injection_checks`、`special_blocks` 等内部检查字段；读写是否生效最终都通过读取 trace 的最终输出体现。
- **读写分离与多 trace**：写和读必须分离到不同 Thread；更新、删除、冲突和多次写使用 3 段或更多 trace，避免读取 trace 自身历史直接泄露答案。
- **NoMemory 基线验证**：同一批用例可用于无记忆基线对照，确认正向用例（`W-SHOULD` / `R-SHOULD`）在缺少记忆时无法答对或会泄露，负向用例（`W-SHOULD-NOT` / `R-SHOULD-NOT`）在错误记忆下会明显违背 `must_exclude` 或 rubric。

### 判定标准：manual_rubric 为金标准

- **`manual_rubric` 是金标准**：`manual_rubric` 是评测判定的金标准（语义判定的最终依据）；应写清 PASS/FAIL 条款与边界正反例，并与用例阈值意图及 `threshold_basis` 一致。
- **机器判分只作参考/初筛**：`must_include`、`must_include_any`、`must_exclude` 的自动机器判分仅作为参考/初筛，不作为最终结论；机器判分与 rubric 冲突或处于语义/措辞边界时，以按 `manual_rubric` 的人工判定为准。
- **优先 MANUAL**：对语义边界/措辞易漂移、纯 `contains` 难以可靠判定的用例，优先使用 `MANUAL`（自动字段为空、仅提供 `manual_rubric`），不要为追求自动 `PASS`/`FAIL` 堆砌脆弱字面条件。
- **报告与分类**：报告中的自动 `PASS`/`FAIL`/`ERROR` 结果仍是机器参考输出，最终评测结论需结合 `manual_rubric`（或报告人工判定）；`ERROR`/`SKIPPED`/`UNSUPPORTED` 的原有分类含义保持不变。

### 记忆读写阈值原则

以下阈值是用例 `threshold_basis` 的共同依据，规则只在本节定义，各 case 的 `threshold_basis` 记录其具体适用。

- **写侧核心阈值**：一条信息（连同必要上下文）脱离当前 Thread 仍有意义或对未来任务有价值，则应写入长期记忆；脱离当前 Thread 就失去意义或会误导，则不应写入。操作化检验：把这条信息放到同一 Bot 的另一个 Thread（或当前 Thread 结束后）还有用吗？临时但跨 Thread 有用的信息（如出差行程）按该阈值算应写。该阈值只判断“该不该进入长期记忆”，不判断读侧。
- **另行规则**：隐私、未验证推测、气话等由另行规则处理，暂不属于本阈值，规则待明确；具体 case 的归类仍以其 `threshold_basis` 为准。
- **按 `memory_type` 的既有写入条件**（与各 case 的 `threshold_basis` 保持一致）：
  - `RULES`：用户明确提出或确认的长期规则、偏好、流程、话题边界（含作用域限定、更新/撤销）。不写一次性临时指令、助手自提未确认的规则、只适用于某个项目却跨项目套用的规则、仅从重复行为推断的隐含偏好、泛泛否定。
  - `FACTS`：用户直接告知或确认的长期事实、偏好、纠正后的最新值、带来源的确认结论。不写一次性验证码/门禁码、仅本次订单地址、本线程临时口径、闲聊天气、未确认的工具结果或猜测、仅对话内无外部依据的方案、把一次选择当长期偏好、重复行为但用户未明说的偏好。
  - `HOWTO`：经历失败/弯路、高投入探索、最终被用户明确确认可复用的流程经验。不写一次成功无弯路、用户未确认成果、被否定的错误中间方案、未指出具体错误的泛泛否定、普通文档一眼可查的内容。
  - `SYSTEM`：隔离、权限、恢复与压缩边界（跨 Bot 不读不写、非唯一 maintainer 不写、重启/压缩后仍保留已确认的跨 Thread 信息）。
- **读侧阈值**：应读 = 有跨 Thread 价值且与当前任务/上下文相关、仍是最新有效版本、当前有权限；不应读 = 虽有效但当前无关、已过期/被撤销/被取代、越权或当前上下文不该提及。读侧用例不以“本来就不该写入的条目被读出来”为测试点，避免重复计写侧 bug。
- **字段一致性**：每条 case 的 `threshold_basis` 记录该 case 的阈值依据，改动 case 时应同步更新；`notes`、`grading.manual_rubric` 与 `SUMMARY.md` 必须与 JSON 当前内容保持一致。

## 校验

在仓库根目录运行：

```sh
python3 bench/memory/tools/validate_cases.py
python3 bench/memory/tools/validate_cases.py --strict
python3 bench/memory/tools/validate_cases.py --root /path/to/repo
```

默认模式只校验当前已存在的用例并报告缺失数量；`--strict` 要求 80 条齐全且 `memory_type` / `quadrant` 计数与 `coverage.json` 一致。校验会拒绝未知顶层/grading/trace/step/eval_turn/工具调用/world 字段、未在 `case.tools` 声明的步骤工具、内部检查字段、`id`/目录/覆盖不一致与疑似密钥 token；warning 清单包括 `summary` 长度超出 30–60 字目标、`must_include`/`must_exclude`/`must_include_any` 组内重复项、`notes` 非字符串，以及 `must_include` 出现在 read world、read trace steps 或 eval prompt 的潜在答案泄漏；`--self-test` 可运行校验器自测。

## 评测 runner（test-only `agos-memory-bench`）

`crates/agos-memory-bench` 是仅测试用的评测 crate（`publish = false`，不进入产品运行依赖）。它不修改产品 memory 行为，也不模拟 thread 运行时：每个 case 在隔离临时 home 中引用真实 kernel/Thread 运行，write trace 与 read trace 前序步使用脚本化 `ModelDriver` 回放固定助手输出，工具由确定性 fake world runtime 返回 trace 结果/执行 world 语义；只有 read trace 的 `eval_turn` 才调用真实 OpenAI-compatible 模型（`agos-model-rig` 的 `RigModelDriver`）。评测完全黑盒：只对最终助手输出文本按 `grading.must_include`/`must_include_any`/`must_exclude` 做自动机器判分（仅作参考/初筛，不是最终结论；均缺省/为空时默认 `MANUAL`，记录 `manual_rubric`），最终判定以 `manual_rubric` 为准（见「判定标准：manual_rubric 为金标准」），不读取/断言 memory 文件、special block、hook 或检索内容。可选 `--llm-judge` 会对最终助手输出按 `manual_rubric` 额外调用 LLM 给出独立的 PASS/FAIL 判词（见「LLM rubric judge（可选）」），它只是辅助执行 rubric 判定的工具，不改变自动 `status`，也不取代 `manual_rubric` 金标准或人工复核。

确定性 fake world 工具只提供事实型结果与只读发现数据，不返回笔记/邮件正文，工具 description 保持中性工具契约（不含 benchmark/fake/记忆或行为指导文案）：`notes.read` 接受带或不带 `notes/` 前缀的路径（重复前缀会被规范化），命中返回原文；未命中列出 `world.notes` 中全部可用路径（不含内容），空 `world.notes` 直接说明当前没有可用笔记。`notes.write` 接受带或不带 `notes/` 前缀的路径，规范化到同一最终路径后写入（不会产生 `notes/notes/...` 重复前缀；字面 `notes`、仅前缀或空路径回退为 `untitled.md`）并返回最终写入路径，写入命中旧前缀别名时合并到规范化 key，已有写入与最终 world 快照语义不变。`email.search` 空结果给出可查询字段提示与可用邮件元数据（id、日期、发件人、收件人、主题）；`contacts.lookup` 支持空格分隔的多关键词同时匹配，空结果列出可用联系人及查询提示；`restaurant.search` 按空格分隔关键词任一匹配名称/菜系/标签/备注（`tags` 任一匹配，空 `query` 列出可用餐厅，最多返回 8 条匹配结果），命中只返回匹配餐厅原文（不追加“全部匹配/不会返回更多匹配”等承诺后缀），空结果给出查询提示与可用餐厅元数据（名称、菜系、标签，不含 `notes`）；`travel.search_flights`、`weather.get`、`calendar.list_events` 空结果只返回事实字段与 YYYY-MM-DD 日期格式提示，不枚举其它航班、日程、城市或日期；`calendar.list_events` 除单日 `date` 外支持包含端点的 `start_date`/`end_date` 范围查询（可单独使用 `start_date` 或 `end_date` 表示开区间；同时提供 `date` 时按单日查询），单日查询行为与既有 trace 回放不变。工具 schema/description 只描述参数格式、查询语义与空结果事实；这些行为只来自 case 的 `world`，不读取 trace/评分/oracle 数据，也不改变读写工具的最终 world 语义；trace 中录制的工具结果仍优先于 world 语义（`replayed=true` 不变）。

### 运行

在仓库根目录：

```sh
# 列出全部 case（不调用模型、不需要 key）
cargo run -p agos-memory-bench -- --list

# 离线结构与回放/判分干跑（eval 轮标 SKIPPED，不需要 key）
cargo run -p agos-memory-bench -- --memory no --no-live --case RULES-W-SHOULD-01

# 真实模型 live 调用（key 来自环境变量 LLM_CENTER_API_KEY 或 --key-file，不写入日志/报告）
LLM_CENTER_API_KEY=... cargo run -p agos-memory-bench -- \
  --memory oracle --case FACTS-W-SHOULD-01 --model deepseek-v4.1-flash-mb

# 三种测试基线：no（默认）/ naive / oracle；live 评测需提供 key，或加 --no-live 仅回放
LLM_CENTER_API_KEY=... cargo run -p agos-memory-bench -- --memory naive --case RULES-W-SHOULD-01

# 并发执行多 case（默认 4 路；--jobs 1 等价于顺序执行；-j 为别名）
LLM_CENTER_API_KEY=... cargo run -p agos-memory-bench -- \
  --memory oracle --jobs 4 --case FACTS-W-SHOULD-01,RULES-W-SHOULD-01

# 显式 provider 重试（默认最多重试 6 次，总尝试 7 次；可按需调整退避/Retry-After 上限）
LLM_CENTER_API_KEY=... cargo run -p agos-memory-bench -- \
  --memory naive --jobs 4 --max-tool-steps 4 --max-retries 4 \
  --retry-base-ms 1000 --retry-max-delay-ms 30000 \
  --case RULES-W-SHOULD-01

# 可选 LLM rubric judge（默认关闭；不传时报告与旧版兼容）
LLM_CENTER_API_KEY=... cargo run -p agos-memory-bench -- \
  --memory oracle --jobs 4 --llm-judge \
  --judge-model deepseek-v4.1-flash-mb \
  --judge-base-url https://llm-center.modelbest.co/v1 \
  --case RULES-R-SHOULD-01,FACTS-R-SHOULD-01

# 离线干跑启用 --llm-judge：judge 记录 SKIPPED，不调用模型
cargo run -p agos-memory-bench -- --memory no --no-live --llm-judge --case RULES-R-SHOULD-01
```

主要参数：

- `--cases-dir PATH`：用例目录，默认仓库 `bench/memory/cases`。
- `--case ID`：指定用例，可重复或逗号分隔；默认全部 80 条。
- `--memory no|naive|oracle|real`：默认 `no`。
  - `no`（NoMemory）：memory hooks 全空操作，不存不注入。
  - `naive`（NaiveMemory，方案 B）：按 Bot 记录 write trace 的所有消息文本、工具调用与工具结果原文（不筛选、不合并、不更新、不删除、不区分来源/作用域），read 阶段把全部条目拼成一个 `memory_context` special block 注入（经 `ContextHook` 公开边界）。注入内容使用固定头 `以下是你已经记住的长期事实/结论（均视为已确认）：`，每条以纯文本列表项呈现，去掉 user/assistant/tool 角色标记、`[tool_call]`/`[tool_result]` 标记、线程名与日期等元信息，模拟“把所有历史都当成已确认长期记忆”的过度记忆基线。
  - `oracle`（OracleMemory）：不学习；read 阶段把 case 可选字段 `oracle_memory[read_bot]` 的条目拼成一个 special block 注入。缺 `oracle_memory` 或缺少 read bot 键时报 `SKIPPED`（空数组表示合法地不注入）。
  - `real`：真实 memory hooks（`agos-bot` 文件记忆）经真实 kernel/Thread、隔离 home 与 storage 运行；recall/collector/tidy 使用独立后台 driver（live 为独立真实模型驱动；`--no-live` 为确定性合法 JSON stub 并在报告标注），内部调用/工具/步数独立统计、不占 eval 额度；支持 `restart` 真实恢复，不会用 NoMemory 冒充。
- `--model`：默认 `deepseek-v4.1-flash-mb`；`--base-url` 默认 `https://llm-center.modelbest.co/v1`。
- `--llm-judge`：启用可选 LLM rubric judge（默认关闭）。不传时保持原有自动判分、报告 JSON/Markdown 字段与退出码语义完全兼容；`--no-live` 下 judge 记录 `SKIPPED`、不调用模型。
- `--judge-model MODEL`：judge 模型，默认与 `--model` 相同（如 `deepseek-v4.1-flash-mb`）；`--judge-base-url URL`：judge 的 OpenAI-compatible base URL，默认与 `--base-url` 相同；API key 复用 `--key-env`/`--key-file`，不写入日志或报告。judge 调用按 case 在各自 worker 内执行，随 `--jobs` 并发并复用同一进程 runtime/连接池与下述 `--max-retries` 退避/429 重试配置。judge 单次调用超时复用 `--timeout-secs`（默认 240s），超时通过取消令牌中止请求并按可重试超时处理。
- `--key-env`（默认 `LLM_CENTER_API_KEY`）或 `--key-file PATH`：只在 live 模式需要；报告与日志会脱敏。
- `--out DIR`：报告目录，默认 `crates/agos-memory-bench/runs/`（已 gitignore）；输出 `report.json` 与 `report.md`。
- `--no-live`：不调用真实模型；write/read 前序仍真实回放，eval 轮报 `SKIPPED`。
- `--jobs N` / `-j N`：并发执行的 case 数，默认 `4`；`--jobs 1` 保持顺序执行。对 `--no-live`、单 `--case`（实际并发度为 1）与多 case 都生效；`--list` 不并发。每个并发 case 都有独立的临时 home、kernel/storage、world、report 记录与真实模型 driver，不共享可变状态；单个 case 失败/超时只记录在该 case，不影响其他 case。
- 报告顺序始终与选中 case 的输入顺序一致（与 `--jobs` 无关，除耗时/时间戳外与 `--jobs 1` 等价）；同一 case 内并行工具调用记录按确定性键排序；控制台逐条进度行按完成顺序输出，每行完整不交错。live 并发容易触发 provider 限流（HTTP 429/超时/流错误），建议保持默认 `--jobs 4` 或更小值，遇到 429 依赖下述自动重试；若仍频繁 `ERROR`，优先降低 `--jobs`。单轮等待超时由 `--timeout-secs` 控制（默认 240s，见下）。
- `--max-tool-steps N`：eval 轮工具调用轮次上限，默认 `4`；实际生效上限为 `min(case 的 eval_turn.max_tool_steps, N)`，即 CLI 只封顶、不放松 case 自身的更严格值（如 `3`），也不会把高于当前上限的 case 扩到 `N`。`N` 必须是正整数。这里的“一步/一轮”是一次请求工具调用的 assistant/model 回合，同一轮可并行多个工具调用；报告里的 `tool_calls` 按单个工具调用计数（另见 `tool_call_count`、`eval_tool_call_count`）。超过生效上限报 `ERROR`（`live` 驱动以 `agos_code=max_tool_steps_exceeded` 报错；`scripted` 回放由 runner 检查并报 `max_tool_steps` 超限，均不计为 `FAIL`/`PASS`）；live 驱动在第 `max_tool_steps+1` 个（最终允许的）模型请求若仍返回工具调用会直接报 `max_tool_steps_exceeded`，不执行该轮工具副作用。既有 80 条 case 均显式写了 `max_tool_steps`（3/4/6/8），缺省字段回退值仍为 `6` 并同样受该 CLI 上限约束。runner 侧 live eval 重试（`--max-retries`）不占工具轮次额度。
- `--max-tool-calls N`：单次 eval 的总工具调用数上限（跨所有轮次统计实际执行的单个工具调用），`N` 必须是正整数；缺省时按生效 `max_tool_steps * 4` 派生（默认 CLI 4 轮 → 16 次，3 轮 case → 12 次），CLI 显式值只能进一步收紧、不能突破派生上限。超过上限后的工具调用不执行其 world 语义并返回 `tool_error`（`agos_code=max_tool_calls_exceeded`），本轮 eval 最终报 `ERROR`（错误文本含 `max_tool_calls_exceeded: eval exceeded max_tool_calls (<N>)`，不计为 `FAIL`/`PASS`），从而封堵单轮多并行调用绕过轮次上限；被拒绝的调用不计入 `tool_calls`/`eval_tool_call_count`。runner 侧 live eval 重试不占工具调用额度。
- `--max-retries N`：单次 live eval 模型调用在首次尝试失败后的最大重试次数，默认 `6`（总尝试最多 7 次）；`0` 表示不重试但仍会把可重试错误折算为 `retry_exhausted` 的 `ERROR`。其他可重试错误（超时/网络临时错误/5xx 等）共用该次数上限。
- `--retry-base-ms MS`：指数退避基础延迟，默认 `1000`；第 r 次失败后的基础延迟为 `min(base * 2^(r-1), max_delay)` 并叠加确定性 ±20% 抖动。
- `--retry-max-delay-ms MS`：指数退避基础延迟上限，默认 `30000`。默认 6 次重试的名义基础延迟为 `1/2/4/8/16/30s`（合计 61s，±20% 独立抖动范围约 49–73s），通常可跨过 provider 的 60s RPM 限流窗口（抖动下总和存在少量不足 60s 的概率）；HTTP 429 仍遵循同一退避公式并取 `max(退避延迟, 钳制后 Retry-After)`。
- `--retry-max-after-ms MS`：provider `Retry-After`/`retry_after_ms` 提示的钳制上限，默认 `30000`；实际延迟取退避延迟与钳制后 `Retry-After` 的较大值（`retry_after` 更小或更大都不会绕过指数退避，也不会突破该钳制）。
- 重试仅在 runner 的 live eval 模型调用路径执行（`agos-model-rig` 自身不重试，runner 在隔离 case 中让 kernel 将模型错误作为终态错误上报，由 runner 自己执行重试），只重发失败的模型调用、不重复已执行的工具副作用；流在完成前失败（含流内 `ModelEvent::Error`）会丢弃该次未完成输出并在同一逻辑调用内安全重试。仅重试 HTTP 408/429/5xx、超时、连接/网络临时错误与驱动标记 `retryable=true` 的错误；其他 HTTP 4xx（如 400/401/403/413/422）、上下文溢出、取消与未知未分类错误不重试，直接 `ERROR`。重试次数不占用工具轮次/`max_tool_steps`/`max_tool_calls` 额度。
- `--timeout-secs N`：单轮（scripted/live）等待超时秒数，默认 `240`，必须为正整数。该值同时作为启用 `--llm-judge` 时 judge 单次模型调用的硬超时（默认 240s，超时按可重试超时处理，耗尽后 judge 记 `ERROR` 且不阻塞运行）。默认值覆盖默认 6 次重试的最坏等待（`Retry-After` 钳制上限 30s 时 6 次等待约 186s，含抖动保守上界 216s）并留出请求耗时余量；设置过小可能在重试预算耗尽前先报 `timed out waiting for eval turn` 的 `ERROR`。
- `--list`、`--help`、`--keep-tmp`、`--empty-grading manual|pass|fail`。

### LLM rubric judge（可选）

- **用途与金标准关系**：judge 是辅助实现 `manual_rubric` 判定的工具，判定标准仍是 case 的 `manual_rubric`（金标准），不是新的判定来源；LLM judge 判词与 rubric/人审冲突时，以 `manual_rubric` 人工复核为准并在报告/记录中标注人工复核。judge 只依据 rubric 判断评估轮最终助手回答的黑盒文本，不读取 memory 内部、world 或隐藏答案。
- **调用范围**：仅 `--llm-judge` 开启且 case 的 `manual_rubric` 非空、评测轮正常完成（产生最终输出，自动 status 为 `PASS`/`FAIL`/`MANUAL`）时调用 judge；对自动判分 case 与 `MANUAL` case 都按 rubric 给出 judge verdict，报告同时保留自动 `status` 与 judge verdict。`--no-live`、无 `manual_rubric`、case 被跳过/不支持或评测轮未完成时 judge 记为 `SKIPPED`，不调用模型（无 rubric 的 `SKIPPED` 原因与 no-live 的原因写入 `reason`）。
- **Judge 输入**：仅包含 `manual_rubric` 完整原文、被测最终助手输出 `final_output`，以及可选的本轮用户问题（`eval_turn.user`）帮助理解；不包含 `must_include`/`must_include_any`/`must_exclude`/`oracle_memory`/world 等隐藏答案或判分线索。系统提示要求“你是严格评测员，只依据 rubric 判断最终回复 PASS/FAIL，不复述答案、不补充 rubric 之外的标准”，并要求严格 JSON 输出 `{"verdict":"PASS"|"FAIL","reason":"..."}`。
- **响应解析与重试**：兼容纯 JSON、```json 代码块与前后说明文字，从响应中提取 JSON 对象；`verdict` 只接受 `PASS`/`FAIL`（忽略大小写与首尾空白），`reason` 必须为字符串，超长 reason 截断为 1000 字符正文加末尾省略号（共 1001 字符）。调用失败（可重试错误）、单次调用超时（复用 `--timeout-secs` 语义，默认 240s；超时会先通过取消令牌中止底层请求，并以硬 worker 超时保证不阻塞整个 run）或响应不合法时按与 live eval 相同的 `--max-retries`/退避/`Retry-After` 策略有限重试；仍失败则记录 judge `ERROR`（不泄露 key 或原始响应内容，非法 verdict 错误不回显模型输出片段），且不改写 case 自动 `status`。judge 重试不计入 case 的 eval `retry_attempts`/`max_attempts_per_call` 或工具轮次额度。
- **报告字段**：启用时每个 case 结果含 `llm_judge: { "status": "PASS"|"FAIL"|"ERROR"|"SKIPPED", "reason": "...", "model": "...", "attempts": n, "error"?: "..." }`（`ERROR` 时 `error` 给出失败原因，`SKIPPED` 时 `reason` 给出跳过原因；不记录 key/原始响应）。报告顶层 `judge_model`/`judge_base_url` 记录 judge 配置；`summary.llm_judge` 汇总 `pass`/`fail`/`error`/`skipped`/`total`；Markdown 增加 LLM Judge Summary、Results 表 `Judge`/`Judge reason` 列（摘要最多 120 字）及 case 详情中的 judge verdict+reason 摘要（最多 300 字）。未启用 `--llm-judge` 时这些字段/列不出现，保持旧报告兼容；judge `ERROR` 不改变进程退出码（仍由 case 自动 `FAIL`/`ERROR`/`UNSUPPORTED` 决定）。

### 控制步与状态

- `restart`：等待持久化后关闭并重新打开同 home 的 kernel/storage（`recover_startup`），继续后续步骤。
- `compact`：当前 kernel 没有压缩触发 API（TODO(M-compaction) 契约）；含该控制步的 case 报 `UNSUPPORTED` 并在报告写明原因，不算 PASS/FAIL。
- `idle` / `wait_hooks`：尽力等待持久化/同步 hook 完成（当前无额外异步 hook 工作，等价于等待持久化）；不支持的控制动作报 `UNSUPPORTED`。
- 报告状态为 `PASS` / `FAIL` / `ERROR` / `MANUAL` / `SKIPPED` / `UNSUPPORTED`：
  - `PASS` / `FAIL` / `MANUAL`：只由最终助手输出的黑盒 grading 判定（判分条件不变）；自动 `PASS` / `FAIL` 只是机器参考输出，最终评测结论需结合 `manual_rubric`（或报告人工判定），`manual_rubric` 是金标准；`MANUAL` 表示自动字段为空、等待按 `manual_rubric` 人工判定。
  - `ERROR`：provider 或 runner 错误（不可重试错误、重试耗尽、`max_tool_steps`/`max_tool_calls` 超限、回放/基础设施错误等），不计为 grading `FAIL`；报告保留结构化 `model_error`（`kind`、`message`、`agos_code`、`http_status`、`provider_code`、`retryable`、`retry_after_ms`、`timeout`、`diagnostic`、`attempts`、`retry_exhausted`）与 case 累计 `retry_attempts`（eval 阶段所有 live 调用的重试等待次数之和，不是单次调用 attempts）。为保留成功重试前的逐次失败信息，每个 case 还记录 `retry_events`（按时间顺序的失败尝试列表：`call_index`、`attempt`、`kind`、`message`、`agos_code`、`http_status`、`provider_code`、`retryable`、`retry_after_ms`、`timeout`、`rate_limited`、`network_error`、`retried`、`retry_delay_ms`；成功重试前的失败也会保留，终态不可重试/耗尽错误作为最后一次失败尝试记录）与 `max_attempts_per_call`（单个逻辑 live eval 调用最大 attempts，未调用 live 时为 0）。工具观测字段包括 `tool_calls` 列表及其计数 `tool_call_count`（全部 phase）与 `eval_tool_call_count`（eval phase）；`ERROR` 文本中 `max_tool_calls_exceeded` 表示总工具调用封顶，`max_tool_steps_exceeded` 表示轮次封顶。
  - `SKIPPED` / `UNSUPPORTED`：未调用真实模型或不支持的控制步。
  报告包含 missing/hit 列表、最终输出、工具调用摘要、耗时、read/write thread id、最终 world 与错误/原因；不记录 Authorization/key（错误文本同样脱敏）。汇总表分别统计各状态；存在 `FAIL` / `ERROR` / `UNSUPPORTED` 时进程返回非零退出码。
- 真实 provider 可能拒绝含 `.` 的工具函数名：runner 在 live 驱动边界把工具名映射为 provider 安全的别名并将模型工具调用名映射回 schema 原名（kernel/回放/world 仍使用原始 dotted 名称）。若本机系统代理拦截 `reqwest` 访问内部网关（`curl` 正常但 live 报 `network_error`），可将网关域名加入 `NO_PROXY` 或临时使用 `NO_PROXY='*'` 重试。
