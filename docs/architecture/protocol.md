# 协议、Server 与 CLI

状态：accepted（2027-01-02）

## 范围

负责：

- 客户端-服务端传输（UDS）、JSON-RPC 2.0 + NDJSON 编解码、方法表、错误码与 1MiB 行上限。
- `v0.thread.event` wire 形状、EventHub、volatile 订阅与权威快照对账、慢订阅隔离、Internal 过滤、组合历史 `thread.get`；`Plugin` 块结构化透传与客户端未知容忍；客户端不可见核心账本/核心状态/插件目录。
- `v0.thread.fork` 参数映射、配置读取点 `config.rs`（含插件默认模板/配置）、Server 结构与 client/CLI 表面、插件管理 CLI（v0 本地 CLI/kernel API，不新增普通客户端管理 RPC）。

不负责：

- 领域事件类型/payload/信封（见 [`persistence.md`](persistence.md)）；协议层无独立事件 DTO，domain 事件即 wire 事件。插件框架/注册/配置与核心账本（见 [`plugins.md`](plugins.md)）。
- Thread/fork 语义（见 [`threads.md`](threads.md)）、调度指标语义（见 [`scheduler.md`](scheduler.md)）、记忆语义（见 [`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)）、组合根构造（见 [`kernel.md`](kernel.md)）。

## 方法与 wire

| 方法 | 说明 |
|---|---|
| `v0.bot.create/get/delete` | 生命周期；无错幂等级联 |
| `v0.thread.create/get/send` | `get` 返回 `{thread, messages}` 组合逻辑历史（共享前缀 + own tail；消息 content 可含结构化 `type:"special"` 块）；`Message.thread_id` 惰性改写为查看者线程（存储/共享段保留源值）；`send` 拒绝任何 special block（`invalid_params`） |
| `v0.thread.terminate/delete/interrupt/background` | 沿用冻结语义；gate pending 期间 `background` 返回 `conflict` |
| `v0.thread.fork` | `{thread_id, title?, priority?} → {thread}`；见下方映射 |
| `v0.thread.inbox` + `v0.thread.inbox.cancel/steer/queue` | inbox 控制 |
| `v0.thread.subscribe/unsubscribe` | 仅 `{thread_id} → {subscription_id, thread_id}`；volatile 流 + 权威快照对账 |
| `v0.scheduler.metrics` | 内存计数快照；含 internal/ephemeral 线程计数并标注 internal（只给计数，不暴露身份） |

- **v0 插件管理表面**：协议方法表不新增插件管理方法，不向普通客户端暴露插件注册/配置/实例/目录；`agos bot plugin register/unregister/list` 与 Bot 创建插件配置（`--plugin`/`--config`）在 v0 走本地 CLI/kernel 管理 API（非 `v0.*` 普通客户端 RPC；未来若需本地 UDS 管理 API 另立切片并修订本规范）。核心执行账本 `thread.hook_executed`、核心状态、插件数据目录与插件内部诊断不进入 RPC、快照、事件流或 `BotInfo`/`ThreadInfo` 普通 DTO；无 `PluginEvent`/插件事件信封。
- JSON-RPC 2.0 over NDJSON：每行一个 JSON-RPC 对象（不支持 batch），行负载上限 1MiB（不含换行符）；空行忽略、行尾 `\r` 容错；编码为确定性紧凑 JSON 加 `\n`，超限/非法 UTF-8/非法 JSON/非法结构返回帧或协议错误（映射到 `parse_error` 或 `invalid_request`）。
- `id`：字符串、有符号 64 位整数或 `null`；通知省略 `id`；显式 `"id": null` 是请求；其它类型非法。响应必须带 `id` 且 `result`/`error` 恰有其一。服务端错误映射：`KernelError::NotFound`→`not_found`，`Conflict`/`ShuttingDown`→`conflict`，`Invalid`→`invalid_params`，帧/解析→`parse_error`/`invalid_request`，未知方法→`method_not_found`，`KernelError::QuotaExceeded`/调度 `QuotaExceeded`→`quota_exceeded`（`retryable=true`），其余→`internal`；所有错误 `data={error_code,retryable}`。
- 错误对象形状 `{code, message, data?}`；`code` 为数值 JSON-RPC 码，Agos 错误的 `data` 为 `{"error_code": "<语义名>", "retryable": <bool>}`（解析时容忍缺失 `data` 与未知字段）。语义码与数值码映射：`parse_error=-32700`、`invalid_request=-32600`、`method_not_found=-32601`、`invalid_params=-32602`、`internal=-32603`、`not_found=-32001`、`conflict=-32002`、`unsupported=-32003`、`quota_exceeded=-32004`（仅 `quota_exceeded` `retryable=true`，见 [`scheduler.md`](scheduler.md)）。未知方法返回 `method_not_found`；参数必须为 JSON 对象（缺失或 `null` 视为空对象），类型/范围/必填校验失败返回 `invalid_params`；所有对象容忍未知字段（加性演进）。
- 方法参数与结果（公共形状 `BotInfo{bot_id,name?,priority}`、`ThreadInfo{thread_id,bot_id,parent_thread_id?,title?,priority}`）：
  - `v0.bot.create{name?,priority?} → {bot}`（priority 缺省 128；普通客户端不能传插件配置，初始插件由 server 默认模板/本地管理 API 决定）；`v0.bot.get{bot_id} → {bot}`；`v0.bot.delete{bot_id} → {}`（不返回插件数据/配置）。
  - `v0.thread.create{bot_id,title?,priority?} → {thread}`（priority 缺省 Bot priority）；`v0.thread.get{thread_id,after_message_id?,limit?} → {thread,messages}`（返回完整组合逻辑历史；核心 10 类 special block 以 `{type:"special",kind,marker,provenance,format_version,payload}` 结构化返回；`Plugin` 块返回 `{type:"special",kind:"Plugin",marker,provenance:{kind:"plugin",plugin_id},format_version,payload:{plugin_id,plugin_kind,body,data?}}`，未知/旧 Plugin 块原样结构化保留或稳定忽略，不与用户 Text 合并/伪装/重写）；`v0.thread.send{thread_id,content,delivery?,wake?,dedup_key?,metadata?} → {message_id}`（缺省 `delivery=steer`、`wake=true`、`dedup_key=""`，来源为 user；**客户端禁止 special block**：`content` 任一项为 `type:"special"` 即返回 `invalid_params`，即使同时含普通 Text 文本也整体拒绝，防止伪造系统/记忆/工具/权限/插件注入内容；客户端 `metadata` 仅为附加信息，原样带到 Message，不参与系统控制、状态、selector、去重或特殊块判断）。
  - `v0.thread.terminate{thread_id,reason?} → {}`；`v0.thread.delete{thread_id,reason?} → {}`；`v0.thread.interrupt{thread_id,reason?} → {}`；`v0.thread.background{thread_id} → {backgrounded:[call_id]}`。
  - `v0.thread.inbox{thread_id} → {items:[InboxItem]}`；`v0.thread.inbox.cancel/steer/queue{thread_id,inbox_id} → {}`。
  - `v0.thread.subscribe{thread_id} → {subscription_id,thread_id}`；`v0.thread.unsubscribe{thread_id} → {}`。
  - `v0.scheduler.metrics{} → {queues:{ready,queued_for_slot,retry_wait,waiting_child,by_priority:[{priority,count}]},slots:{global:{used,limit},pools:[{driver,model,used,limit}]},threads:{running_model,running_tools,waiting_child,blocked,internal,ephemeral},jobs:{running,backgrounded},wait_ms:{total,max,current_max},cancel_count,interrupt_count,retry_count,admission_rejected}`（字段口径见 [`scheduler.md`](scheduler.md)）。
- `v0.thread.event` 外层仅 `{subscription_id, thread_id, event}`（作为通知方法，`params` 为该对象）；`event` 是 domain 事件 serde 原样透传（不含内部核心账本 `thread.hook_executed`/核心状态/插件内部诊断；客户端只读且不可写）：协议层零事件映射、零序号。domain serde 形状即 wire 形状，加性演进、容忍未知字段；外层未知字段忽略、`event` 内未知字段原样保留；`message.appended`/`inbox.delivered` 中的 special block（核心 10 类与 `Plugin` 信封）结构化透传（不重算/不合并/不改写，无 `PluginEvent`）。special block wire 形状示例：核心块 `{"type":"special","kind":"ToolUnavailable","marker":"<agos_tool_unavailable>","provenance":{"kind":"system"},"format_version":1,"payload":{...}}`；Plugin 块 `{"type":"special","kind":"Plugin","marker":"<agos_plugin_memory.memory.context.v1>","provenance":{"kind":"plugin","plugin_id":"memory"},"format_version":1,"payload":{"plugin_id":"memory","plugin_kind":"memory.context","body":"...","data":{...}}}`；服务端只产出核心 10 类合法 kind/marker/payload 或合法 `Plugin` 信封（不要求客户端知道插件注册表）；CLI/前端/外部客户端必须**容忍未知特殊块类型/插件**（未知 Plugin `plugin_id`/`plugin_kind`/`data` 字段/`format_version`/未知 marker 不崩溃、不丢帧、按不透明块保留或忽略，不当作 user 原文、不因未知字段失败整个响应/事件；`thread.get` 的 messages 与 `thread.inbox` 的 items 等含内容 DTO 均采用稳定忽略未知 special 项的容错解码，普通项保留）；这是加性演进约束，不同于服务端写路径的严格 codec（服务端拒绝未知 kind/不支持 envelope `format_version`/非法字段；见 [`persistence.md`](persistence.md)、[`models.md`](models.md)）。
- `v0.thread.fork` 参数 `{thread_id,title?,priority?} → {thread}`；映射：每次 fork 都自动生成 `ForkHint` special block（kind `ForkHint`、marker `<agos_forked>`、payload `{source_thread_id,title?,message}`），`title` 若给出并入 `ForkHint.payload.title`，不再生成独立 hint 文本消息；`priority` 缺省 `EqualSource`，给出时 `Fixed(max(priority, 源 base))`（`u8` clamp，不高于源 base、数值不小于源 base；超出 `u8` 返回 `invalid_params`）；固定 `durability=Durable`、`ownership=SourceSubthread`、`tool_policy=All`、`task_tag=None`；协议层以 `ThreadForkParams::mapping(source_base_priority)` 暴露该映射结果（`ForkMapping`）；CLI `agos thread fork`。
- `v0.thread.get`：组合逻辑历史按段链顺序返回共享前缀 + own tail；消息 `thread_id` 惰性改为查看者线程；special block 消息返回结构化 `type:"special"` 块（带 type/kind/marker/provenance/format_version/payload，标明来源，不并入用户正文、不伪装 user Text）；`after_message_id` 分页跨前缀/own 段边界按逻辑历史顺序连续（前缀中的消息 id 可作分页锚点）；`limit` 为 0/缺省按过滤函数默认。
- Internal 线程（visibility 由 task_tag/durability 派生）对协议一律 `not_found`，不泄露存在性；EventHub 不挂 Internal 订阅，其事件不进协议流。
- v0 无向前兼容：字段/方法一步到位，不做旧 DTO 可选兼容；旧数据目录拒绝启动（见 [`persistence.md`](persistence.md)）。

## 订阅与快照对账

- 订阅是纯 volatile 实时流：无游标、无历史重放、无修订纪元状态；只保证同一订阅/连接内的推送顺序（FIFO 单飞 + NDJSON 保序）与事件语义（`turn_id`/`reply_message_id`/`block_index`、`message_id`、`call_id` 等）。事件可能先于落盘可见。
- 慢消费者或队列满时只断开该连接（每连接有界发送队列，hub 的 `on_batch_published` 仅非阻塞入队，编码与 socket 发送在连接写线程完成；hub 锁不跨编码/发送）；断线期间事件可能丢失，客户端重连后重新 subscribe 并重新拉权威快照。
- **快照对账规则**：客户端先 subscribe 并缓冲实时事件，再拉权威快照（`thread.get`/历史/inbox）作为基线，应用缓冲事件后再应用实时增量。快照基线 = 订阅建立后收到的首个事件；**共享前缀消息没有对应的订阅事件，不参与对账**（对账算法跳过无对应事件的前缀消息，不误判缺失/重复）。`agos-cli` helper `reconcile_snapshot` 返回消息列表与 `skipped_without_event`/`already_present`/`appended` 计数。
- 服务端响应编码超 1MiB 时以同一 request id 返回 `invalid_request` 错误帧（连接保持可用）；事件帧编码失败只断开该订阅连接。Plugin 块 body ≤128 KiB、canonical data ≤64 KiB（最坏 JSON 转义 + wrapper 仍低于 1 MiB）保证最大合法块可经 `thread.get`/`thread.inbox`/事件正常传输；超限 append/enqueue 在核心/存储校验阶段明确拒绝且不截断、不部分写入；客户端容错忽略未知 Plugin 字段/版本。

## Server 与 CLI 表面

- `agos-server` 是 L2 产品组合根：`composition.rs` 按 [`kernel.md`](kernel.md) 的两阶段序列构造 driver/storage 适配器与内置 `PluginFactory` 有序列表（P3 `tools`、P2 `memory`）并注入 kernel；`server.rs` 为 UDS 监听与纯 std 线程模型（不引入 tokio，每连接读/写线程）；`hub.rs` 为 EventHub，按 `(connection, thread)` 挂接 domain `ThreadSubscriber` 到 Thread 原始流（过滤内部核心账本/核心状态），清理连接时退订全部订阅；`config.rs` 为 `config.toml` 严格校验的唯一读取点（未知键/越界值报错，插件配置模板/默认值无 secret）。
- 运行目录：`<home>/data/agos.db`、`<home>/bots/<bot_id>/plugins/<plugin_id>/`（P2 memory 保留 `<home>/bots/<bot_id>/memory/` 映射）、`<home>/run/agos.sock`、`<home>/run/server.lock`、`<home>/config.toml`；目录 0700、socket/数据库文件 0600；`server.lock` 独占锁先于 storage 打开，重启清理陈旧 socket；Server 前台运行、日志写 stderr；插件目录路径/配置不暴露普通客户端。
- `config.toml` 严格 schema：顶层 `home` 必填；`[socket]{path?,mode?}`（默认 `<home>/run/agos.sock`、`0600`）；`[models.main]` 与可选 `[models.background]`（省略回退主 driver）`kind="mock"` 可带 `script_file`，`kind="rig"` 需 `provider`/`model`/`base_url?`/`timeout_ms?`/`stream?` 与恰一 `api_key_env|api_key_file`（key 只解析到 `ModelRigConfig`，不写日志/报告/Debug，构造失败显式报错不回退 Mock）；`[scheduler]{max_concurrent_requests,max_queued_turns,retry_max_attempts,pool_workers,pool_queue_capacity?,pools:[{driver,model,limit}]}`；`[tools]{max_terminal_jobs,max_notifications,max_terminal_subagents}`；`[memory]{enabled, ...MemoryConfig 字段}` 默认值 P2 起来自 `agos-plugin-memory`（当前 P1a 基线在 `agos-bot`）；`[plugins.defaults.<factory_id>]{config?}` 默认模板/默认配置（只选已编译 factory id + 合法 config，无 secret；缺省表表示按内置顺序注册全部已编译工厂，显式表按工厂顺序选择列出项）；`[server]{outbound_queue_capacity,max_connections?,shutdown_timeout_ms}`。示例见 `crates/agos-server/agos.example.toml`。
- CLI 表面：普通 `agos` client 命令只连接 Client（依赖见 [`repository.md`](repository.md)），不读 `config.toml`；全局 `--socket <path>` 或 `AGOS_SOCKET`、`--timeout-ms`；本地插件管理/带插件 Bot 创建使用 `--home <dir>` 在进程内以 `agos-server` 组合根调用 kernel 管理 API（不新增普通客户端 RPC）；子命令覆盖 bot/thread（create/get/send/terminate/delete/interrupt/background/fork/inbox 控制）/subscribe/unsubscribe/scheduler metrics；`thread subscribe` 每行输出一个 `{subscription_id,thread_id,event}` 事件帧 NDJSON；`stdout` 输出确定性 JSON（special block 保留结构化字段与确定性键序，不剥离/不重排为纯文本，Plugin 块保留 `plugin_id`/`plugin_kind`/payload，未知特殊块类型原样保留或稳定忽略），`stderr` 输出错误，退出码 `0` 成功 / `1` 运行错误 / `2` 用法错误。插件管理 v0 为本地 CLI/kernel 管理 API：`agos bot plugin register/unregister/list` 与 Bot 创建插件配置（`--plugin`/`--config`）不经普通客户端 RPC、不打印/返回 secret；配置只接受已编译 factory id + 合法 config，版本不符/非法 config fail-closed，插件业务数据损坏仅该插件 `Degraded`；协议方法表保持不变（未来本地管理 API 另立切片）。
- `agos-model-rig` 经 server 组合根构造注入；Mock 默认可用；真实 provider 构造离线完成，网络调用仅在该 driver 被模型请求触发时发生。

## 约束

- **INV-PROTO-1**：协议订阅是 volatile 实时流 + 权威快照对账；订阅与事件不含游标、重放状态或修订纪元字段，断线不续传。
- **INV-PROTO-2**：共享前缀消息（含共享前缀历史 special block）没有对应订阅事件，快照对账必须跳过这些前缀消息，不误判缺失/重复；跨前缀/own 段的 `after_message_id` 分页按逻辑历史连续。
- **INV-PROTO-3**：Internal 线程对协议一律 `not_found`（不泄露存在性）；EventHub 不挂 Internal 订阅、其事件不进协议流。
- **INV-PROTO-4**：事件原样透传与内部隔离：`v0.thread.event` 外层仅 `{subscription_id, thread_id, event}`，协议层零字段映射、零序号；domain serde 形状即 wire 形状（含核心 10 类与 Plugin 信封 special block 结构化 content，加性演进）；核心执行账本 `thread.hook_executed`/核心状态/插件数据目录/插件内部诊断不进入 RPC、快照、事件流或普通 DTO；无 `PluginEvent`/插件事件信封。
- **INV-PROTO-5**：special block 协议边界：`v0.thread.send` 对任何 `type:"special"` content 返回 `invalid_params` 拒绝伪造（不能由客户端注入系统/记忆/工具/权限/插件块内容）；`metadata` 不参与控制/状态/selector/去重/特殊块判断；`v0.thread.get` 与 `v0.thread.event` 结构化透传核心 10 类与 `Plugin` 信封（Plugin 含 `plugin_id`/`plugin_kind`/`body`/`data?`，不并入用户正文、不伪装 user Text、不依赖客户端插件注册表）；CLI 输出确定性 JSON；客户端/前端容忍未知特殊块类型/未知插件/字段/版本（未知旧 Plugin 块按不透明块保留或稳定忽略、不崩溃），服务端写路径严格校验；插件注册/配置/管理不由普通客户端 RPC 暴露（v0 本地 CLI/kernel API），不泄漏插件目录/secret。

## 实现入口

- `agos-protocol`（`Spec: docs/architecture/protocol.md`）：JSON-RPC 2.0 + NDJSON 编解码、方法表、错误码；无独立事件 DTO、无插件管理 RPC。
- `agos-server`（`Spec: docs/architecture/protocol.md`）：组合根/UDS/EventHub/config/v0 路由/Internal 过滤/组合历史；依赖 kernel/bot/protocol/tools/model-rig/storage/domain/model/thread/scheduler/runtime-host/serde/serde_json/toml；P1/P2/P3 起还依赖 `agos-plugin`/`agos-plugin-memory` 构造内置插件工厂与默认配置模板。
- `agos-cli`（`Spec: docs/architecture/protocol.md`）：lib = client，bin = `agos` CLI；依赖 protocol/domain/serde/serde_json 及 `agos-server`/`agos-kernel`（本地 `--home` 插件管理与带插件 Bot 创建在进程内走 server 组合根/kernel 管理 API，不新增普通客户端 RPC 方法）。
- S6b 已实现 `agos-server` 产品组合根/UDS/EventHub/config 与 `agos-cli` client/CLI；协议、Internal 过滤、快照对账与错误码由 server/cli 测试覆盖；S8 增加 special block wire codec、`thread.send` 拒绝伪造、`thread.get`/事件结构化透传、CLI 确定性 JSON、未知特殊块容忍测试与示例；P1a 已在 server EventHub/事件写出过滤核心账本/核心状态事件并剥离 `thread.created.created_by_plugin`，增加插件配置默认模板与本地插件管理 CLI；P1b 已适配 `Plugin` 信封 wire（`thread.get`/`thread.inbox`/事件结构化透传、未知/未来 Plugin payload 字段客户端容忍、`thread.send` 拒绝任何 special、CLI 确定性 JSON），P2/P3 继续迁移，P4 完成抓包/协议验收。

## 待定问题

无。
