# 协议、Server 与 CLI

状态：accepted（2027-01-01）

## 范围

负责：

- 客户端-服务端传输（UDS）、JSON-RPC 2.0 + NDJSON 编解码、方法表、错误码与 1MiB 行上限。
- `v0.thread.event` wire 形状、EventHub、volatile 订阅与权威快照对账、慢订阅隔离、Internal 过滤、组合历史 `thread.get`。
- `v0.thread.fork` 参数映射、配置读取点 `config.rs`、Server 结构与 client/CLI 表面。

不负责：

- 领域事件类型/payload/信封（见 [`persistence.md`](persistence.md)）；协议层无独立事件 DTO，domain 事件即 wire 事件。
- Thread/fork 语义（见 [`threads.md`](threads.md)）、调度指标语义（见 [`scheduler.md`](scheduler.md)）、记忆语义（见 [`memory-store.md`](memory-store.md)、[`memory-retrieval.md`](memory-retrieval.md)）、组合根构造（见 [`kernel.md`](kernel.md)）。

## 方法与 wire

| 方法 | 说明 |
|---|---|
| `v0.bot.create/get/delete` | 生命周期；无错幂等级联 |
| `v0.thread.create/get/send` | `get` 返回 `{thread, messages}` 组合逻辑历史（共享前缀 + tail）；`Message.thread_id` 惰性改写为查看者线程（存储/共享段保留源值） |
| `v0.thread.terminate/delete/interrupt/background` | 沿用冻结语义；gate pending 期间 `background` 返回 `conflict` |
| `v0.thread.fork` | `{thread_id, title?, priority?} → {thread}`；见下方映射 |
| `v0.thread.inbox` + `v0.thread.inbox.cancel/steer/queue` | inbox 控制 |
| `v0.thread.subscribe/unsubscribe` | 仅 `{thread_id} → {subscription_id, thread_id}`；volatile 流 + 权威快照对账 |
| `v0.scheduler.metrics` | 内存计数快照；含 internal/ephemeral 线程计数并标注 internal（只给计数，不暴露身份） |

- JSON-RPC 2.0 over NDJSON；每行上限 1MiB；错误码：`not_found`/`conflict`/`invalid_params`/`unsupported`/`internal`；`quota_exceeded` 为可重试错误（见 [`scheduler.md`](scheduler.md)）。
- `v0.thread.event` 外层仅 `{subscription_id, thread_id, event}`；`event` 是 domain 事件 serde 原样透传：协议层零事件映射、零序号。domain serde 形状即 wire 形状，加性演进、容忍未知字段。
- `v0.thread.fork` 映射：`title → hint`（合成任务指令文本；缺省保持 `<agos_forked>` 默认 hint 语义）、`priority → Fixed(u8)`（clamp 不高于源 base，数值不小于源 base）、缺省 `EqualSource`；固定 `durability=Durable`、`ownership=SourceSubthread`、`model_projection=Full`、`tool_policy=All`、`task_tag=None`；CLI `agos thread fork`。
- `v0.thread.get`：组合逻辑历史按段链顺序返回共享前缀 + own tail；消息 `thread_id` 惰性改为查看者线程；`after_message_id` 分页跨前缀/tail 边界按逻辑历史顺序连续（前缀中的消息 id 可作游标值）。
- Internal 线程（visibility 由 task_tag/durability 派生）对协议一律 `not_found`，不泄露存在性；EventHub 不挂 Internal 订阅，其事件不进协议流。
- v0 无向前兼容：字段/方法一步到位，不做旧 DTO 可选兼容；旧数据目录拒绝启动（见 [`persistence.md`](persistence.md)）。

## 订阅与快照对账

- 订阅是纯 volatile 实时流：无游标、无历史重放、无修订纪元状态；只保证同一订阅/连接内的推送顺序（FIFO 单飞 + NDJSON 保序）与事件语义（`turn_id`/`reply_message_id`/`block_index`、`message_id`、`call_id` 等）。事件可能先于落盘可见。
- 断连、慢消费者或队列满时断开该订阅/连接，不阻塞 Thread/其他订阅者；断线期间事件可能丢失，客户端断线/重启后重新 subscribe 并重新拉权威快照。
- **快照对账规则**：客户端先 subscribe 并缓冲实时事件，再拉权威快照（`thread.get`/历史/inbox）作为基线，应用缓冲事件后再应用实时增量。快照基线 = 订阅建立后收到的首个事件；**共享前缀消息没有对应的订阅事件，不参与对账**（对账算法跳过无对应事件的前缀消息，不误判缺失/重复）。
- 客户端 helper 统一封装连接/请求/订阅/快照对账（`agos-cli` lib = client，bin = CLI）。

## Server 与 CLI 表面

- `agos-server` 是 L2 产品组合根：`composition.rs` 按 [`kernel.md`](kernel.md) 的两阶段序列构造 driver/tools/memory/storage 适配器并注入 kernel；`server.rs` 为 UDS 监听与纯 std 线程模型（不引入 tokio）；`hub.rs` 为 EventHub 直接实现 domain `ThreadSubscriber` 挂接 Thread 原始流，hub 锁不跨事件编码/发送持有，清理连接时退订全部订阅；`config.rs` 为 `config.toml` 严格校验的唯一读取点（未知键/越界值报错）。
- 运行目录：`<home>/data/agos.db`、`<home>/bots/<bot_id>/memory/`、`<home>/run/agos.sock`、`<home>/run/server.lock`、`<home>/config.toml`；目录 0700、socket/数据库文件 0600；Server 前台运行、日志写 stderr。
- CLI 只做 Client（依赖见 [`repository.md`](repository.md)），不读 `config.toml`；子命令覆盖 bot/thread（create/get/send/terminate/delete/interrupt/background/fork/inbox 控制）/subscribe/unsubscribe/scheduler metrics；`stdout` 输出确定性 JSON，`stderr` 输出错误，退出码 `0` 成功 / `1` 运行错误 / `2` 用法错误。
- `agos-model-rig` 经 server 组合根构造注入；Mock 默认可用；真实 provider 配置/网络联调在后续切片按需扩展，不在协议层硬编码。

## 约束

- **INV-PROTO-1**：协议订阅是 volatile 实时流 + 权威快照对账；订阅与事件不含游标、重放状态或修订纪元字段，断线不续传。
- **INV-PROTO-2**：共享前缀消息没有对应订阅事件，快照对账必须跳过这些前缀消息，不误判缺失/重复；跨前缀/tail 的 `after_message_id` 分页按逻辑历史连续。
- **INV-PROTO-3**：Internal 线程对协议一律 `not_found`（不泄露存在性）；EventHub 不挂 Internal 订阅、其事件不进协议流。
- **INV-PROTO-4**：事件原样透传：`v0.thread.event` 外层仅 `{subscription_id, thread_id, event}`，协议层零字段映射、零序号；domain serde 形状即 wire 形状，加性演进。

## 实现入口

- `agos-protocol`（`Spec: docs/architecture/protocol.md`）：JSON-RPC 2.0 + NDJSON 编解码、方法表、错误码；无独立事件 DTO。
- `agos-server`（`Spec: docs/architecture/protocol.md`）：组合根/UDS/EventHub/config/v0 路由/Internal 过滤/组合历史；依赖 kernel/bot/protocol/tools/model-rig/storage/domain/model/toml。
- `agos-cli`（`Spec: docs/architecture/protocol.md`）：lib = client，bin = `agos` CLI；只依赖 protocol + domain，不依赖 kernel。
- 骨架阶段仅模块占位；实现按 roadmap S1/S6 落地。

## 待定问题

无。
