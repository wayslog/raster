# ADR-0008: 清晰分层模块架构与收敛公共 Crate 表面

- **状态**: 已采纳
- **日期**: 2026-12-08

## 1. 背景

在完成 M1–M4 对齐与生产加固后，所有实现仍集中在扁平的 `src/core/` 目录下（34 个文件），暴露出三类结构性债：

1. **巨石文件与跨模块裸状态耦合**：`index.rs`、`f2_checkpoint.rs`、`cold_store.rs`、`f2.rs`、`scan.rs`、`recovery.rs` 等 7 个文件超过 1,500 行；`FasterKvCore` 字段以 `pub(super)` 暴露给整个 `src/core/`，导致 19 个跨模块文件直接读写引擎核心字段；单层 `session` 反向依赖 `f2::ReclaimTracker`。
2. **协议与基础设施重复**：4 套完全同构的 `CompletePendingFuture` 适配器、3 套 `RASTER*` 二进制编解码器、3 处重复 `HtHeader` 校验、3 套对齐缓冲封装、3 套 Linux/Windows/io_uring 扇区与跨段切片逻辑、5 处阻塞 CPR 辅助会话等待循环，以及同构的 `HashIndexStatsCounters` 与 `ColdIndexStatsCounters`。
3. **公共 API 冗余与冷层可测性不足**：`raster::core::*` 命名空间冗余；`StoreConfig` 与 `F2Config` 平铺重复了 6–7 个设备字段；`ColdIndex::open*` / `ColdStore::open*` 存在多套伸缩构造函数；冷层与 F2 缺乏内部 `Device` 注入接缝，无法在无 `TempDir` 的纯内存环境中对冷索引进行确定性故障注入测试。

## 2. 采纳的决策

### 2.1 自底向上无环分层与彻底移除 `src/core/`

将源码重构为严格单向依赖（可拓扑排序）的分层目录结构，不保留 `raster::core` 兼容层：

1. `types/`：纯值类型与 trait（`address`, `guid`, `status`, `options`, `kv`, `record/{mod,page_frame}` — 含纯帧解码器 `decode_raw_frame`, `bytes/{span,atomic_span,contexts}`）。
2. `common/`：零 I/O 基础设施（`checksum`, `epoch`, `observe`, `reclaim`, `notify` — 统一泛型 `CompletePendingFuture<'a, S: PendingSession>` 与 `ContinuationQueue`）。
3. `stats/`（可选共享基础层，`#[cfg(feature = "stats")]`，零内部模块依赖）：直方图、快照、`Display` 与统一 `IndexOpCounters`，供 `device/`、`log/`、`index/`、`store/` 与 `tier/` 单向依赖。
4. `device/`：存储设备与跨平台 I/O 原语（`Device`, `DeviceOptions`, `FileDevice`, `NullDevice`, `IoUringDevice`, `windows_io`, `aligned_buf`, `buffer_pool`, `piece_io`, `segment_cache`）。
5. `codec/`：统一 `RASTER*` v2 元数据编解码层（`wire` 的 `Encoder`/`Decoder`, `store_meta`, `f2_catalog`, `cold_token`）。
6. `log/`：混合日志与读缓存存储（`HybridLog`, `flusher`, `storage`, `read_cache`）。
7. `index/`：无锁并发哈希索引（`bucket`, `table`, `gc`, `grow`, `checkpoint/{mod,stream,async_uring}`），唯一 `HtHeader::decode` 与流式 `verify_ht_stream`。
8. `store/`：单层 `FasterKv` 深模块（`FasterKvCore` 字段全部收紧为 `pub(in crate::store)`；包含 `scan/{mod,scanner,record_iter,concurrent}` 扫描协调；组合化 `StoreConfig { device: DeviceOptions, .. }`；统一 `prev_in_chain`、`advance_begin_and_collect_index`、`run_cpr_checkpoint_blocking`、`AutoCompactionConfig::compute_cutoff`；通过 `store/tier_seam.rs` 与 `store/session/tier_ext.rs` 向 `tier/` 暴露窄 `pub(crate)` 契约）。
9. `tier/`：分层引擎（`cold_index/`, `cold_store/`, `f2/{mod,config,session,routed_rmw,compact,migrate,checkpoint/{mod,state,floors,session_history}}`），彻底消除 `#[path = ...]` hack；`reclaim_retired_checkpoints` 统一经由 `FasterKv::prune_checkpoints_except` 遵守 `checkpoint_dir_gate -> cpr` 锁序。
10. `inspect/`：离线巡检引擎、格式化器与可测试 CLI 驱动（`inspect::cli::run_with_args`，支持单机 `FasterKv`、独立 `ColdStore` 根目录与分层 `F2Kv` 校验）。

### 2.2 收敛后的公共 Crate 表面

- 公共子模块收敛为 `rasterkv::{types, device, scan, store, tier, inspect}` 及可选 `#[cfg(feature = "stats")] rasterkv::stats`（`fuzz_support` 为 `#[doc(hidden)]`）；常用类型统一在 crate 根 `rasterkv::*` 重新导出。
- `StoreConfig` 与 `F2Config` 组合 `pub device: DeviceOptions`（`F2Config` 保留三层独立的 `hot_pre_allocate` / `cold_pre_allocate` / `cold_index_pre_allocate`；TOML 语法完全不变）。
- `ColdIndex::open(root, ColdIndexConfig)` 与 `ColdStore::open(root, ColdStoreConfig)` 取代多参数伸缩构造函数。

### 2.3 仅限 `pub(crate)` 的冷层 / F2 设备注入测试接缝

延续 ADR-0005 §1 与 ADR-0007 §3 的公共边界裁决，不向外部公开 `ColdStore` / `F2Kv` 自定义 `Device` 工厂；同时在 crate 内部提供：

- `ColdIndex::with_device(config, checkpoint_dir, device)`
- `ColdStore::with_devices(config, checkpoint_root, index_device, data_device)`
- `F2Kv::open_with_devices(config, hot_device, cold_index_device, cold_data_device)`

使单元测试无需 `TempDir` 即可运行纯内存冷层/F2 回归测试，并能对冷索引注入确定性读/写/同步故障以验证回滚与孤儿目录清理。

## 3. 保持不变的契约

- 延续 ADR-0001：单层 `FasterKv` 在 `Phase::Rest`、无读缓存、无预算时保持编译期特化零开销快路径。
- 延续 ADR-0004 / ADR-0006：本重构阶段保持既有落盘格式与 TOML 配置文件语法兼容（注：单层/冷层检查点及索引落盘格式随后由 [ADR-0009](0009-cpp-faster-binary-compatibility.md) 统一升级为与上游 C++ FASTER 100% 双向二进制兼容，本 ADR 确立的分层模块边界、公共 Crate 表面与设备注入测试接缝保持完全不变）。
- 延续 ADR-0005 / ADR-0007：自定义 `Device` 公共入口仍仅限 `FasterKv::with_device`。
