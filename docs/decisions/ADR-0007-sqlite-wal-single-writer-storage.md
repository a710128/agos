# ADR-0007: SQLite WAL 单写者事件日志与派生视图存储

- 状态：accepted（2026-12-28）
- 规范位置：[`../architecture/persistence.md`](../architecture/persistence.md)；运行目录见 [`../architecture/kernel.md`](../architecture/kernel.md)

## 背景

Agos 以追加写事件日志作为全部持久状态的真相来源，派生视图必须可由重放重建。v0 是单机单进程内核，需要事务原子性、崩溃后已提交事件不丢失、确定性的迁移管理和尽量少的运维依赖，同时要支持按 Bot 逻辑隔离与按 Thread 有序的事件流。

## 决策

采用 SQLite WAL（`rusqlite` `bundled`），单串行写者、`synchronous=FULL`，在单个数据库中保存单一全局事件日志（带 `bot_id`/`thread_id` 列）与派生视图；存储引擎、事务、投影与迁移统一归 `agos-storage` 所有。具体 schema、事件类型与阶段边界以 [`../architecture/persistence.md`](../architecture/persistence.md) 为准。

## 考虑过的替代方案

- **自研追加写文件 + 内存投影**：需要自行实现崩溃一致性、索引与事务回滚，恢复逻辑风险高。
- **每 Bot 独立数据库文件**：隔离粒度看似更细，但增加跨 Bot 事务、迁移与恢复协调成本；逻辑隔离可由 `bot_id` 列与访问层强制。
- **外部数据库服务（PostgreSQL 等）**：为单机 v0 引入额外部署与运维依赖，超出当前边界。
- **SQLite 默认 rollback journal 或多写者并发**：WAL 提供更好的读写并发与快照行为；单写者串行化简化事务与事件排序，`synchronous=FULL` 保证掉电持久性。

## 后果

- 事件日志、投影与迁移在同一事务模型内，重放重建路径清晰；内嵌 SQLite 无需外部服务。
- 单写者串行提交限制了写吞吐，符合 v0 单机与 M1 单飞阶段；未来若需要高并发写入可重新评估（需新 ADR 取代本决策）。
- 数据库迁移与版本演进必须通过 `agos-storage/migrations/` 管理，禁止在 crate 外绕过存储层访问数据库。
