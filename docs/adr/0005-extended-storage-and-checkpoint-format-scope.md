# ADR 0005：扩展云存储、C++ 二进制检查点互通与遗留历史路径的范围裁决

日期：2026-12-04。状态：部分已被 [ADR 0009](0009-cpp-faster-binary-compatibility.md) 取代（第 2 节关于 C++ 二进制检查点不互通的裁决已废止并升级为 100% 零转换双向二进制兼容；第 1 节与第 3 节继续有效）。范围为 Issue #20（M4-3）对 C++ `FASTER`（提交 `321d872eabda6a0345c8bd76419f89723ed864ae`）扩展存储与格式兼容边界的正式范围裁决。

## 背景

在完成 M1–M3 以及 M4-1（可选 `--features stats` 统计，PR #31）与 M4-2（Windows 原生 IOCP/ThreadPool `FileDevice` 后端，PR #32 / #19）后，相对 `FASTER/cc` 尚余三类需要明确维护者裁决的仓库级差异项（见 [对齐路线图](../11-C++FASTER完整功能对齐路线图.md) 第 3 节 M4-3 与第 4 节）：

1. C++ `cc/src/device/storage.h`（`StorageDevice`、`ShardedStorageDevice`）与 `cc/src/device/azure.h`（`USE_BLOBS` 下的 `BlobFile`）所提供的本地/云端多层存储与 Azure Page Blob 后端。
2. RasterKV 持久化文件与 C++ `321d872e` 二进制检查点（`info.dat`、`ht.dat`、`ofb.dat` 及日志分段 `log.<segment>`）之间的跨实现字节级互通。
3. C++ 仓库中已被取代或编译期锁死的历史路径：扫描版 `FasterKv::Compact(untilAddress)`、独立快照文件 `snapshot.dat`（`fold_over_snapshot = false`），以及未实现的 `ColdIndex::Grow`。

先前文档已在多处分散给出阶段性排除意见，但尚未通过正式 ADR 统一锁定与归档。

## 决策

### 1. 本地/云分层存储（`StorageDevice` / Azure Blob）按 `wontfix` 明确排除在支持范围之外

- C++ `cc/src/device/storage.h` 中的 `StorageDevice` / `ShardedStorageDevice` 以及 `cc/src/device/azure.h`（`CMakeLists.txt` 的 `USE_BLOBS`）下的 `BlobFile` Azure Page Blob 后端正式归档为不支持（`wontfix`），固化既有维护者范围裁决（见 [核心抽象与架构](../02-核心抽象与架构.md)、[功能与 API 契约](../03-功能与API契约.md)、[FASTER 契约重写计划](../05-FASTER契约重写计划.md)、[变长键值与收尾计划](../06-变长键值与收尾计划.md) 与 [ADR 0002](0002-variable-length-records.md)）。
- **外部设备扩展点**：Rust 侧通过公开异步 `Device` trait（`src/core/device.rs`）保持可扩展性；单层存储可通过 `FasterKv::with_device(config, Arc<dyn Device>)` 或 `FasterKv::with_read_cache(config, Arc<dyn Device>, read_cache)` 挂载自定义设备，非持久化组装的 `F2Kv::new(hot, cold)` 亦可在热层接收此类 `FasterKv`。`ColdStore` 与 `ColdIndex` 当前通过 `open_with_options` 构造本地文件系统设备，不内建云存储后端或遗留 `cpprestsdk` / `azure-storage-cpp` 依赖链。

### 2. C++ `321d872e` 二进制检查点互通按 `wontfix` 明确排除在支持范围之外

- RasterKV **不提供**与 C++ `321d872e` 持久化文件的二进制级读取/写入互通（`wontfix`）。
- **与 ADR 0001 的边界澄清**：[ADR 0001](0001-adopt-faster-cpp-contract.md) 采用的是 FASTER 的契约、目录组织习惯（`index-checkpoints/<GUID>/`、`cpr-checkpoints/<GUID>/`）与 8 字节 `RecordInfo` 位域语义，**并不意味着**兼容 C++ 结构体的 ABI 布局或磁盘序列化格式（详见 [核心抽象与架构](../02-核心抽象与架构.md)、[功能与 API 契约](../03-功能与API契约.md)、[Rust 改写关键约束](../04-Rust改写关键约束.md)）。此外，RasterKV 在恢复后从 `version + 1` 继续演进版本（而 C++ 归零，见 [FASTER 契约重写计划](../05-FASTER契约重写计划.md)），且混合日志分段 `log.<segment>` 内联存储的是符合 Rust `Key` / `Value` 契约的字节布局。
- **RasterKV 自描述小端 `RASTER*` 持久化格式**：
  - **元数据与会话前缀**（`src/core/checkpoint.rs`）：`index-checkpoints/<GUID>/info.dat` 使用 `"RASTERIX"`（`0x5241_5354_4552_4958`），`cpr-checkpoints/<GUID>/info.dat` 使用 `"RASTERLG"`（`0x5241_5354_4552_4C47`），会话记录 `<session-guid>.dat` 使用 `"RASTERSS"`（`0x5241_5354_4552_5353`），均以小端显式字段编码并通过临时文件 + fsync + 原子 `rename` 落盘。
  - **哈希索引与分片溢出桶**（`src/core/index.rs`）：`ht.dat` 与按分片命名的溢出桶文件 `<ofb stem>.<part>.dat`（默认 `ofb.0.dat`、`ofb.1.dat`、…，由 `Table::overflow_path` 生成）支持 v1 格式 `"RASTERHT"`（`0x5241_5354_4552_4854`）与针对 `O_DIRECT` 设计的 4096 字节头对齐 v2 格式 `"RASTERH2"`（`0x5241_5354_4552_4832`）。
  - **F2 联合检查点**（`src/core/f2_checkpoint.rs`、[ADR 0004](0004-f2-quiescent-checkpoints.md) 与 `src/core/cold_store.rs`）：根目录通过原子两代目录文件 `f2-checkpoints`（魔数 `"RASTERF2"` / `0x5241_5354_4552_4632`）发布，并在冷数据索引检查点目录保存 `cold-index-token` 以绑定冷数据检查点与冷索引检查点 token。
- **工程理由**：
  1. 消除 C++ 原生 `reinterpret_cast`、结构体填充与编译器/平台 ABI 脆弱性；
  2. 在加载索引/日志页之前实施严格的魔数、版本、页几何与 8 字节记录边界校验（[ADR 0003](0003-deferred-log-ownership.md)）；
  3. 支持 `O_DIRECT` v2 扇区/4096 字节对齐的零拷贝直写与直读索引检查点（`"RASTERH2"`）；
  4. 保证 F2 两代原子目录与三层边界联合校验的崩溃原子恢复（[ADR 0004](0004-f2-quiescent-checkpoints.md)）。

### 3. 确认属于 C++ 遗留/不可达路径的非缺口项（`wontfix`）

以下三项经源码审计确认为 C++ `321d872e` 内部已废弃、编译期禁用或未实现的路径，不构成 RasterKV 功能缺口，正式按 `wontfix` 归档（交叉索引见 [功能与 API 契约](../03-功能与API契约.md)、[FASTER 契约重写计划](../05-FASTER契约重写计划.md)、[变长键值与收尾计划](../06-变长键值与收尾计划.md) 及 [对齐路线图](../11-C++FASTER完整功能对齐路线图.md) 第 4 节）：

1. **旧版扫描压缩 `FasterKv::Compact(untilAddress)`**：已在 C++ 中被多线程查索引式 `CompactWithLookup`（对应 RasterKV `Session::compact`）取代。
2. **独立快照文件 `snapshot.dat`（`fold_over_snapshot = false`）**：在参考提交 `321d872e` 中由 `static constexpr bool fold_over_snapshot = true` 编译期锁定为 fold-over，运行时不可达；RasterKV 同样只实现 fold-over 检查点，并在目录校验中明确要求 `!use_snapshot_file`。
3. **`ColdIndex::Grow`**：C++ `cc/src/index/cold_index.h:168` 自身未实现并直接抛出 `Not Implemented!` 异常。

## 后果

- 至此，C++ `FASTER`（`321d872e`）对比路线图（M1–M4）全部边界均已明确收敛：核心存储、F2 热冷分层、并发检查点、`io_uring` / `O_DIRECT`、Windows IOCP、可选 `--features stats` 已全部交付，云分层存储与 C++ 二进制文件格式互通则正式锁定为范围外（`wontfix`）。
- 后续若在本地/远程自定义介质上扩展存储，应通过实现 `raster::core::device::Device` 并使用 `FasterKv::with_device` 接入；若未来需要跨实现数据迁移，应通过应用层扫描导出的逻辑键值迁移工具实现，而非在引擎内部引入 C++ ABI 解析兼容层。
