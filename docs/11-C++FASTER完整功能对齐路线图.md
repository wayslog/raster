# C++ FASTER 完整功能对齐目标与路线图

日期：2026-12-04。基线提交：`main`（M1–M4 已完成）。参考上游 C++ `FASTER` 提交：`321d872eabda6a0345c8bd76419f89723ed864ae`。

本文基于对 `FASTER/cc/src`、`FASTER/cc/test` 与当前 RasterKV 仓库的逐模块源码审计，确立达成与 C++ `FASTER` 完整功能性对齐的完成目标、缺口清单、验收门槛与 GitHub Issue 追踪映射。

---

## 1. 当前对齐基线（M1–M4 完成）

CI 在 `ubuntu-24.04`、`macos-15` 与 `windows-latest` 上执行 `cargo fmt --all -- --check`、`cargo clippy` 与 `cargo test --locked`（覆盖默认、`--features stats`、`--all-features`、`--release` 以及 Linux 下的 `--features io_uring`）：覆盖全量单存储、F2 并发检查点、Windows IOCP `FileDevice` 与 `io_uring` / `O_DIRECT` 异步设备、缓冲池与在途 I/O 节流、变长与压缩回收、opt-in `stats` 计数器及 14 项 `compile_fail` 文档测试，全部通过。

Linux x86-64（Skylake-SP）双端性能验收结果已归档于 [性能基准结果](../tools/performance/README.md)：
- `/dev/shm` 缓冲基线：单存储变长（12/12）、定长磁盘与读缓存（8/8）、定长压缩、单层检查点 C++ 四项门槛（4/4）、定长驻留吞吐与 P99、`oracle` 模型交叉校验（240/240）与 M1/M2 F2 绑定核心回归全部通过。
- 真盘块设备（`1.1T HW-SAS3508` 硬件 SAS RAID `ROTA=1`，无本地 NVMe）`O_DIRECT` + `io_uring` 实测验收（M3-3）：单层检查点 12 轮对比 `mops` `1.716×`、`checkpoint_ns` `1.446×`、`mops_during` `1.441×`；定长压缩 `10.330×`；F2 1T 联合检查点 `0.097×`（快 10.3×）、联合恢复 `0.810×`、`resident` `1.366×`、`index` `1.346×`、`both` `0.986×`；F2 4T `resident` `1.995×`、`rmw` P99 `0.989×`；`fixed disk`（16/16）与 `varlen disk`（12/12）`oracle` 100% 校验一致；默认构建 18 项驻留热路径指令数全部减少 3–11 条/op、吞吐全面领先 C++ `1.459×–3.086×`。

### 已实现对齐模块

- **单存储核心（`FasterKv`）**：48 位 `Address`、缓存行对齐 `LightEpoch`、8 字节 `RecordInfo` 与变长对齐内联布局、`unsafe trait Key`/`Value`/`KeyContext`/`UpsertContext`/`RmwContext`/`DeleteContext` + `ReadContext`、`ValueSlot`、操作选项（`ReadOptions`、`RmwOptions`、`DeleteOptions`）、分级磁盘重读与延迟日志所有权（ADR 0001–0003）、惰性帧分配（`pre_allocate = false`，PR #24）、缓冲记录迭代器 `LogRecordIterator`（`UnBuffered`/`SinglePage`/`DoublePage`）与并发页迭代器 `ConcurrentLogPageIterator`（PR #25）、在线 `HashIndex`（64 字节桶 + 溢出桶 + 并发扩容 `grow_index` + GC `shift_begin_address` + 无锁空溢出桶 epoch 回收与单存储链头 delete 消去，PR #26）、查找式压缩 `compact`（含写侧协作与可选检查点）、自动压缩（显式及 `open` 自动托管、`auto_compaction_scheduled`/`complete_pending_compactions`/`hlog_max_size_reached`）、自定义 GUID 会话、`DeviceOptions`（`direct`/`segment_bits`/`io_threads`/`io_backend`/`max_pending_ios`）、跨平台 `FileDevice`（`file_io.rs` 与 Windows 原生 IOCP `FILE_FLAG_NO_BUFFERING` 后端 `windows_io.rs`，PR #32）、Linux 原生 `io_uring` 异步设备后端（`--features io_uring`）、扇区对齐缓冲池与在途 I/O 限流（PR #28）、`O_DIRECT` v2 扇区对齐索引检查点与协作式 `io_uring` 异步落盘/直读、`wait_for_flushes`、`faster_hash` 工具函数与 `raster::core::*` 顶层导出（PR #27）、读缓存 `ReadCache`、在线 fold-over 检查点与恢复（`checkpoint`、`checkpoint_index`、`checkpoint_hybrid_log`、`recover`、`continue_session`；采用自描述 `RASTER*` 格式，见 [ADR 0005](adr/0005-extended-storage-and-checkpoint-format-scope.md)）、可选编译期统计 `--features stats`（`enable_stats_collection`/`disable_stats_collection`/`stats`/`print_stats`/`io_stats` 等，PR #31）、`NullDevice`、TOML 配置解析。
- **F2 分层核心（`F2Kv` / `ColdStore` / `ColdIndex`）**：32 槽位块式磁盘冷索引（嵌套 `FasterKv<ChunkKey, Chunk>`）、热冷路由（读、写、强墓碑删除与跨层 RMW 重试）、`ColdStore::rmw`、冷层命中回填热层 `ReadCache`（`in_cold_hlog` 位，PR #21）、热→冷迁移（`compact_hot` / `compact_hot_with_options`）与冷层压缩（`compact_cold` / `compact_cold_with_options`）、无检查点安全段截断与冷索引前缀压缩、淘汰检查点目录自动清理与有界 `SessionHistory`（PR #22）、F2 托管后台自动压缩与诊断访问器（`log_size`/`num_active_sessions`/`pending_ios`/`index_distribution`/`hot_index_stats`/`hot_store`/`cold_store`/`wait_for_flushes`）及 opt-in `--features stats`（`F2Stats`/`ColdStoreStats`/`ColdIndexOpStats`，PR #31）、`F2Config::with_cpp_defaults` 与空 `f2.hot.filepath = ""` 内存热层模式（PR #27）、静态与并发非阻塞双代目录联合检查点（`checkpoint` / `checkpoint_async` / `checkpoint_async_with_wait` + `lazy` 压缩窗口 + 每会话 `LogCallback` 投递，PR #6、PR #29、ADR-0004），以及多线程 F2 与真盘 `O_DIRECT` + `io_uring` 双端基准与文档同步（PR #23、#17）；扩展云存储（`StorageDevice`/Azure Blob）与 C++ 二进制格式互通已由 [ADR 0005](adr/0005-extended-storage-and-checkpoint-format-scope.md) 正式裁决为 `wontfix`。

---

## 2. 总体完成目标（Definition of Done）

达到与 C++ `FASTER/cc`（`321d872e`）的 100% 功能性对齐需同时满足以下终态目标：

1. **核心存储与分层语义对齐**：单存储与 F2 两层在所有操作、读缓存（含热层读缓存缓存冷层记录）、压缩与回收、惰性页分配、扫描迭代与检查点恢复路径上与 C++ 语义一致（修复 C++ 已知缺陷的部分保持更安全契约，并在 ADR 中明确记录）。
2. **并发与平台能力闭环**：支持 F2 并发非阻塞检查点，具备 Linux 原生异步内核 I/O（`io_uring` / `libaio`）与在途 I/O 节流、可配置 `O_DIRECT`、Windows 异步文件设备及可选统计计数器（经人类确认需要保留/裁剪的可选后端以 issue triage 结果为准）。
3. **资源生命周期与长时间运行稳定**：无检查点压测下热/冷/冷索引分段可及时截断；多轮联合检查点自动回收过期代目录与过时溢出桶；会话历史不因短命会话创建而无限膨胀。
4. **测试、基准与文档同步**：C++ `cc/test` 核心场景（含 F2 + ReadCache + AutoCompaction 并发恢复矩阵）在 Rust 完整覆盖；完成多线程 F2 与真实 NVMe SSD `O_DIRECT` 双端性能验收，确保热路径无回退；`CONTEXT.md`、`docs/` 与 `docs/adr/` 与当前代码 100% 一致。

---

## 3. 分阶段路线图与缺口清单

### 阶段 1（M1）：F2 ReadCache、资源生命周期与文档对齐（✅ 已完成并关闭）

| 编号 | 工作项 | C++ 对照源码 | 交付结果与状态 | 完成目标与验收标准 |
|---|---|---|---|---|
| **M1-1** | F2 冷命中回填热层 ReadCache | `f2.h:335-352, 384-397`；`read_cache_utils.h:18-66`；`read_cache.h:198-200, 285-373`；`read_cache_test.cc:541` | ✅ 已合并（PR #21，`9197c58`） | 冷层读取命中且满足 `orig_hlog_tail >= hot.hlog.begin` 时安全插入 `hot.read_cache`；`CopyToTail`、`Skip`、`Evict` 正确处理 `in_cold_hlog`；热层覆盖写入/删除后不返回旧缓存；移植 `F2UpsertReadParameterizedTestParam` 等测试 |
| **M1-2** | F2 资源回收与目录/历史清理 | `faster.h:3585-3798`；`cold_index.h:560-639` | ✅ 已合并（PR #22，`9ea88ce`） | 保留两代恢复边界的同时在安全边界截断分段与清理 `ColdIndex`；淘汰检查点目录自动清理；修复/收敛 `SessionHistory` 增长策略并补齐磁盘体积与目录不膨胀的集成测试 |
| **M1-3** | 单上下文文档与 ADR 同步及 4 线程 F2 基准 | `f2_test.cc`；`f2_recovery_test.cc` | ✅ 已合并（PR #23，`7879b87`） | 同步上述文档定义 F2/`ColdIndex`/`ColdStore` 术语；新增 `ADR-0004` 记录静态双代检查点决策与已知取舍；扩展 `f2.cc`、`examples/f2_bench.rs`、`f2_run.py` 增加 4 线程并发测试及吞吐/P99 双端回归 |

### 阶段 2（M2）：核心 API、惰性页分配与迭代器对齐（✅ 已完成并关闭）

| 编号 | 工作项 | C++ 对照源码 | 交付结果与状态 | 完成目标与验收标准 |
|---|---|---|---|---|
| **M2-1** | `HybridLog` 惰性帧分配（`pre_allocate = false`） | `persistent_memory_malloc.h:615-630, 699-708, 755-758` | ✅ 已合并（PR #24，`3f0ae38`） | `pre_allocate = false` 时按需在开页与恢复时分配/清零 32 MiB 帧；冷索引等驻留场景 RSS 接近 C++ 实测（~64 MiB 对 256 MiB）；不引入热路径原子或分支回归 |
| **M2-2** | 缓冲扫描迭代器与并发页迭代器 | `log_scan.h:157-973`；`scan_test.cc` | ✅ 已合并（PR #25，`27f746a`） | 在符合 `ADR-0003` 安全借用边界的前提下提供 `ConcurrentLogPageIterator`（多页异步预取环形槽）与 `LogRecordIterator`（`UnBuffered` / `SinglePage` / `DoublePage`），覆盖并发与变长扫描测试 |
| **M2-3** | `FasterKv` / `ColdStore` / `F2Kv` 公开 API、自定义 GUID 会话与 TOML 对齐 | `faster.h:135-274, 696, 979`；`f2.h:43-170, 729-736`；`config.h:76-245` | ✅ 已合并（PR #27，`f69cecb`） | 补齐上述全部 API 与安全访问器，完善 `StoreConfig`/`F2Config` 对 `direct`/`segment_bits`/`io_threads`、`f2.hot.filepath = ""` 与 `DEFAULT_F2_COMPACTION_CONFIG` 辅助构造的支持，并保持无 ReadCache/无预算热路径零开销 |
| **M2-4** | GC 溢出桶回收与单层 `Delete` 索引项消除 | `mem_index.h:482-516`；`faster.h:1907-1912` | ✅ 已合并（PR #26，`87a2eb6`） | 在 epoch 保护下安全回收全空溢出桶；在非 F2、非强制墓碑且 `previous < begin` 的单节点链头场景按需消去索引槽位（严格禁止影响 F2 墓碑遮蔽），补齐长稳 GC 内存测试 |

### 阶段 3（M3）：并发 F2 检查点与 Linux 原生内核异步 I/O（✅ 已完成并关闭）

| 编号 | 工作项 | C++ 对照源码 | 交付结果与状态 | 完成目标与验收标准 |
|---|---|---|---|---|
| **M3-1** | 并发非阻塞 F2 检查点与 `lazy` 策略 | `f2.h:115-117, 584-692, 878-958`；`checkpoint_state_f2.h`；`f2_recovery_test.cc` | ✅ 已合并（PR #29，`3414e94`） | 在保留两代目录崩溃安全保证与既有 `recover` 正确修复的基础上，增加支持并发运行会话、热→延迟窗口→冷两阶段流水线与每会话持久化回调的异步联合检查点入口；同步更新 `ADR-0004` 与并发恢复矩阵测试 |
| **M3-2** | Linux `io_uring` / `libaio` 异步后端与在途 I/O 节流 | `environment/file_linux.h`；`faster.h:133, 2155-2169` | ✅ 已合并（PR #28，`1c2f437`） | 实现 Linux 可选 `io_uring` `Device` 后端、sector 对齐缓冲池复用与在途 I/O 限流（保证跨线程 I/O 完成与单层/F2 epoch 安全边界） |
| **M3-3** | 真实块设备 `O_DIRECT` + 异步后端性能验收 | `docs/05` 第 5 节（L92, L163） | ✅ 已完成（PR #30，实盘 `1.1T HW-SAS3508` 验收与归档） | 在 Linux 真盘块设备（`HW-SAS3508` SAS RAID，无本地 NVMe 显式披露）上完成单存储、检查点、压缩、变长与 F2 1T/4T 的 `O_DIRECT` + `io_uring` 全量双端回归与 `oracle` 100% 校验并归档至 `tools/performance/README.md` |

### 阶段 4（M4）：跨平台、可观测性与扩展存储 Triage（✅ 已完成并关闭）

| 编号 | 工作项 | C++ 对照源码 | 交付结果与状态 | 完成目标与验收标准 |
|---|---|---|---|---|
| **M4-1** | 可选编译期统计 `stats` Cargo feature | `faster.h:486-560`；`f2.h:149-166`；`read_cache.h:130-154, 597-631`；`cold_index.h:641-664`；`environment/file_linux.h` `IO_STATISTICS` | ✅ 已合并（PR #31，`3abe965`） | 新增默认关闭的 `stats` Cargo feature，提供一致的 `enable_stats_collection` / `disable_stats_collection` / `stats_collection_enabled` / `stats` / `reset_stats` / `print_stats` / `write_stats` / `io_stats` / `read_cache_stats` / `hash_index_op_stats`，且关闭 feature 时零指令数/吞吐回归 |
| **M4-2** | Windows 异步文件设备后端 | `environment/file_windows.h/.cc` | ✅ 已完成（PR #32） | 抽象跨平台位置读写 `file_io.rs` 与 Windows 原生 Win32 IOCP `windows_io.rs`（`direct = true` 使用 `FILE_FLAG_OVERLAPPED \| FILE_FLAG_NO_BUFFERING`），并在 CI 中加入 `windows-latest` 构建与全量测试 |
| **M4-3** | 边界能力范围裁决：云分层存储（`StorageDevice`/Azure Blob）与 C++ 二进制检查点互通 | `device/storage.h`；`device/azure.h`；`CMakeLists.txt` `USE_BLOBS` | ✅ 已裁决 `wontfix`（[ADR 0005](adr/0005-extended-storage-and-checkpoint-format-scope.md)） | 正式归档 `StorageDevice`/Azure Page Blobs、`snapshot.dat` 与 C++ 二进制检查点格式互通为 `wontfix`，明确 RasterKV 自描述 `RASTER*` 格式与 `Device` trait 扩展点 |

---

## 4. 说明：C++ 仓库内不构成有效缺口的历史/死代码

- **旧版扫描压缩 `FasterKv::Compact(untilAddress)`**（`faster.h:4287-4378`）：C++ 中依赖创建临时 `FasterKv`，已被多线程查索引的 `CompactWithLookup`（对应 Rust `Session::compact`）取代。
- **独立快照文件模式（`fold_over_snapshot = false` / `snapshot.dat`）**（`faster.h:439, 3470`）：在参考提交 `321d872e` 中为编译期常量 `true` 锁定，运行时不可切换。
- **`ColdIndex::Grow`**：C++ `cold_index.h:168-175` 自身未实现并直接抛异常 `Not Implemented!`。

---

## 5. GitHub Issue 追踪映射

- **总览 Wayfinding Map Issue**：[#7](https://github.com/wayslog/raster/issues/7)（当前进度：13/13 子任务已完成，M1–M4 已关闭）
- **Milestones**：
  - [M1: F2 ReadCache, Lifecycle & Docs Alignment](https://github.com/wayslog/raster/milestone/1)（✅ 已关闭，3/3）
  - [M2: Core API, Lazy Allocation & Iterators](https://github.com/wayslog/raster/milestone/2)（✅ 已关闭，4/4）
  - [M3: Concurrent F2 Checkpoints & Kernel Async I/O](https://github.com/wayslog/raster/milestone/3)（✅ 已关闭，3/3）
  - [M4: Platform, Stats & Extended Storage Triage](https://github.com/wayslog/raster/milestone/4)（✅ 已关闭，3/3）

| 阶段编号 | GitHub Issue | 里程碑 | 状态 | Triage 标签 | 阻塞依赖 |
|---|---|---|---|---|---|
| **M1-1** | [#8](https://github.com/wayslog/raster/issues/8) Support caching cold-store reads in F2 hot read cache (`in_cold_hlog`) | M1 | ✅ 已关闭（PR #21） | `ready-for-agent` | — |
| **M1-2** | [#9](https://github.com/wayslog/raster/issues/9) Reclaim retired F2 checkpoint directories, uncheckpointed segments, and bound session history | M1 | ✅ 已关闭（PR #22） | `ready-for-agent` | — |
| **M1-3** | [#10](https://github.com/wayslog/raster/issues/10) Sync `CONTEXT.md`, `docs/`, and ADR-0004 for shipped F2 layer and add multi-worker F2 benchmarks | M1 | ✅ 已关闭（PR #23） | `ready-for-agent` | — |
| **M2-1** | [#11](https://github.com/wayslog/raster/issues/11) Implement lazy `HybridLog` frame allocation when `pre_allocate` is false | M2 | ✅ 已关闭（PR #24） | `ready-for-agent` | — |
| **M2-2** | [#12](https://github.com/wayslog/raster/issues/12) Implement buffered `LogRecordIterator` and `ConcurrentLogPageIterator` parity | M2 | ✅ 已关闭（PR #25） | `ready-for-agent` | — |
| **M2-3** | [#13](https://github.com/wayslog/raster/issues/13) Align `FasterKv`, `ColdStore`, and `F2Kv` public APIs, custom-GUID sessions, and TOML config parity | M2 | ✅ 已关闭（PR #27） | `ready-for-agent` | — |
| **M2-4** | [#14](https://github.com/wayslog/raster/issues/14) Reclaim empty index overflow buckets on GC and align single-store delete elision | M2 | ✅ 已关闭（PR #26） | `ready-for-agent` | — |
| **M3-1** | [#15](https://github.com/wayslog/raster/issues/15) Support concurrent non-blocking F2 checkpoints with lazy compaction window and persistence callbacks | M3 | ✅ 已关闭（PR #29） | `ready-for-agent` | — |
| **M3-2** | [#16](https://github.com/wayslog/raster/issues/16) Add Linux `io_uring` / `libaio` async `Device` backend, buffer pool reuse, and pending I/O throttling | M3 | ✅ 已关闭（PR #28） | `ready-for-agent` | — |
| **M3-3** | [#17](https://github.com/wayslog/raster/issues/17) Run `O_DIRECT` and async I/O parity acceptance on real NVMe/SSD hardware | M3 | ✅ 已关闭（PR #30） | `ready-for-human` | — |
| **M4-1** | [#18](https://github.com/wayslog/raster/issues/18) Add opt-in `'stats'` Cargo feature for FASTER `STATISTICS` and `IO_STATISTICS` counters | M4 | ✅ 已关闭（PR #31） | `ready-for-agent` | — |
| **M4-2** | [#19](https://github.com/wayslog/raster/issues/19) Implement Windows async `FileDevice` backend (IOCP / ThreadPool parity) | M4 | ✅ 已关闭（PR #32） | `ready-for-agent` | — |
| **M4-3** | [#20](https://github.com/wayslog/raster/issues/20) Triage scope for `StorageDevice`/Azure Blob tiered storage and C++ binary checkpoint compatibility | M4 | ✅ 已关闭（[ADR 0005](adr/0005-extended-storage-and-checkpoint-format-scope.md)） | `wontfix` | — |

