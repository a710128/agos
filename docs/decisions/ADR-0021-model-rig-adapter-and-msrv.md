# ADR-0021: ModelDriver rig 适配器、中性错误/取消与 MSRV

- 状态：accepted（2026-12-29）
- 规范位置：[`../architecture/models.md`](../architecture/models.md)、[`../architecture/repository.md`](../architecture/repository.md)
- 相关旧决策：ADR-0005（ModelDriver 抽象仍有效；本 ADR 细化投影归属、驱动 crate 与选型/MSRV）

## 背景

ADR-0005 确立独立 ModelDriver 流式接口与 Mock 一等公民，但把具体 SDK 选型留作待定（Q-MODEL-1），并保留多协议驱动由 genai/rig/自研验证的方向。M2 拆分需要明确：ModelDriver 是适配器层，负责内部类型与 `rig-core` 外部类型的转换/投影；只有模型驱动 crate 可接触 rig-core/HTTP/tokio；`agos-model` 保持中性类型/trait/纯投影 helper；server 组合根注入驱动；`ModelError` 使用中性字段并支持取消；旧计划名 `agos-model-openai` 不再作为计划/别名；MSRV 与 rig-core 版本需明确并落到后续 WP。

## 决策

选择 `rig-core` v0.47.2 作为真实模型接入基础库，新增 `agos-model-rig` 作为**唯一**依赖 `rig-core`/HTTP/`tokio` 的适配器 crate，实现中性 `ModelDriver` 并负责内部 `ModelInput`/`ModelEvent` 与 rig 外部类型的转换/投影、流归一化、中性 `ModelError`（`kind`/`message`/`retryable`/`agos_code`/`retry_after_ms`/`http_status`/`provider_code`/超时等）映射与 `CancellationToken` 取消；`agos-model` 保持仅依赖 domain+serde/serde_json 的中性类型/trait/纯投影 helper 与 Mock 驱动，不依赖 SDK/HTTP/tokio；`agos-server` 组合根构造并注入 `Arc<dyn ModelDriver>`，线程/storage/scheduler/bot/tools/kernel 均不依赖 `agos-model-rig`/rig-core/tokio；MSRV 定为 Rust **1.97.1**（本地/CI 用 1.101.0 验证），根 `Cargo.toml` `rust-version` 在 WP-S6 更新；取消 `agos-model-openai` 计划名（无别名/兼容层），解析 Q-MODEL-1。具体接口/投影/重试/错误语义见 [`../architecture/models.md`](../architecture/models.md)，依赖矩阵见 [`../architecture/repository.md`](../architecture/repository.md)。

## 考虑过的替代方案

- **沿用 `agos-model-openai` 自研 OpenAI 兼容驱动 + 单独多协议方案**：要维护多套协议与 HTTP/重试/流处理代码，且旧计划名无兼容负担；rig-core 统一多供应商并支持流式/工具调用，作为唯一适配器更简洁。
- **直接使用 genai**：可做多协议但需自行补齐更多统一流/工具适配；在对比后选定 rig-core（调研见 models.md）。
- **让 `agos-model` 直接依赖 rig-core/HTTP/tokio**：会把 SDK/异步运行时泄漏到所有依赖中性模型的 crate，违背最小内核与可测试性；保持 adapter crate 隔离。
- **由 kernel 构造/依赖 model-rig**：会把 rig/tokio 带进 kernel，违背 kernel 不接触 SDK/tokio；改由 server 组合根注入中性 trait。
- **保留 agos-model-openai 作为别名或兼容驱动**：v0 不做历史兼容，增加歧义与维护面；直接以 `agos-model-rig` 为唯一真实驱动计划。
- **继续拖延 MSRV/版本决策**：rig-core 0.47.2 要求 1.97.1，需在 WP-S6 明确升级根配置/CI/deny 验证；延迟会阻塞真实驱动落地。

## 后果

- `agos-model-rig` 成为唯一真实驱动实现点，provider 类型/HTTP/鉴权/tokio 只存在于该 crate；Thread/kernel/storage 等保持同步纯 std 可测。
- `agos-model` 需要新增/完善 `ModelInput`、annotations、中性 `ModelError` 字段（含 `retryable`/`retry_after_ms`/`http_status`/`provider_code`）、`CancellationToken` 通知与纯投影 helper；Mock 测试保持确定性兼容（WP-S6）。
- 工具链最低版本提高到 1.97.1，需要同步根 `Cargo.toml`、`rust-toolchain.toml`/CI/文档与 `deny.toml` 传递依赖许可；manifest 守卫新增“仅 model-rig 可出现 rig/tokio/HTTP 且不被其他内核 crate 依赖”。
- Q-MODEL-1 已解决并写入规范/roadmap；ADR-0005 的抽象边界保持有效；真实 provider 超时/Rate-Limit 映射细节仍随 M4 驱动实现确定（Q-MODEL-3）。
