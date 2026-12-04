# ADR-0007: 异步生态、结构化可观测性与 C++ 边角特性收敛

- **状态**: 已采纳（Issue #45）
- **日期**: 2026-12-04

## 1. 背景

RasterKV 已完成核心引擎、持久性与扩展能力。生产集成仍缺少四项关键能力：

- 非忙等 I/O 完成等待与运行时无关的 `Future` / `Waker` 适配；
- 可选结构化事件追踪、延迟直方图、维护统计与 `serde::Serialize` 导出；
- `FasterKv::set_refresh_callback` 生命周期回调与离线检查点校验工具；
- 对剩余 C++ 边角特性做出明确采纳或 `wontfix` 裁决。

## 2. 采纳的决策

### 2.1 运行时无关的异步等待与 `Future` 适配

- 保留 ADR-0001 的线程绑定会话约束（`!Send`），不引入 Tokio 等运行时依赖。
- 引入内部 `PendingNotifier`（`Mutex<NotifyState> + Condvar`），并在锁外唤醒 `Waker`。
- `Session`、`ColdIndexSession`、`ColdStoreSession`、`F2Session` 新增：
  - `complete_pending_wait(timeout: Option<Duration>) -> bool`（条件变量等待）；
  - `complete_pending_future()`（返回实现 `Future<Output = ()>` 与 `Drop` 的适配器）。
- `complete_pending(true)` 保留原有轮询语义，继续兼容自定义轮询式 `Device`。

### 2.2 可选 `tracing` 与增强版 `--features stats`

- 新增可选依赖与 feature `tracing = ["dep:tracing"]`，默认关闭且零运行时开销。
- 在设备降级、CPR、检查点、压缩、索引扩容、刷盘失败等冷路径发出结构化事件。
- `--features stats` 为全部公开统计结构体派生 `serde::Serialize`。
- 新增 16 桶对数 `LatencyHistogram`（支持 `p50_us` / `p95_us` / `p99_us`）。
- 新增 `MaintenanceStats`，统计单层与 F2 的检查点及压缩计数、耗时与回收字节。

### 2.3 Refresh 回调与离线检查点校验 CLI

- 提供 `FasterKv::set_refresh_callback` 与 `F2Kv::set_refresh_callback`。
- 回调热路径仅增加一次冷字段 `AtomicBool` 宽松读取；实际调用在锁外执行。
- 公开 `raster::core::checkpoint::inspect_path` 与二进制工具 `raster-inspect`。
- 支持单文件、检查点目录、存储根和 F2 根目录的全量 `RASTER*` CRC32C 校验与 `--json`。

## 3. 明确裁决为 `wontfix` / 暂缓的 C++ 边角项

- **Linux `libaio`**：Linux 异步 I/O 由 `IoUringDevice` 与线程池后端覆盖，不引入 `libaio`。
- **ColdStore / F2Kv 自定义 Device 工厂**：延续 ADR-0005，自定义设备仅经 `FasterKv::with_device` 接入。
- **无锁 `ReadCache` 淘汰**：当前互斥锁仅在淘汰边界触发，暂不引入高复杂度无锁状态机。
