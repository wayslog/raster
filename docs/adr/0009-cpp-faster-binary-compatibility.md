# ADR 0009：与上游 C++ FASTER 单层及 F2 多层的 100% 零转换双向二进制兼容

日期：2026-12-10。状态：已接受（取代 [ADR 0005](0005-extended-storage-and-checkpoint-format-scope.md) 第 2 节与 [ADR 0006](0006-persistence-checksums-and-corruption-hardening.md) 第 2–3 节中的私有磁盘封装）。

## 背景

既有实现为检查点元数据与哈希表引入了私有 `RASTER*` 头/CRC32C 尾、分片溢出桶 `ofb.<part>.dat`、`log.<index>` 段命名、内置标量键 FNV-1a 哈希以及独立的 F2 子目录树，导致上游 C++ `FASTER/cc`（`321d872e`）用户迁移至 RasterKV（或回滚/混合灰度读写）时无法直接互开彼此的存储目录。

为实现用户零迁移成本，RasterKV 必须在**不要求任何离线转换脚本或人工操作**的前提下，与上游 C++ FASTER 实现单层（`FasterKv`）及多层（`ColdIndex`、`ColdStore`、`F2Kv`）磁盘数据的 100% 双向直接互开、恢复、继续会话（`ContinueSession`）、压缩与检查点，同时允许 Rust 运行时内存结构继续保持自身无锁优化设计。

## 决策

### 1. 基础命名、平台 `Guid` ABI 与内置 `FasterHash` 对齐

- **HLog 段命名**：统一为 `log.log0`、`log.log1`、…（匹配 C++ `FileSystemDisk` 的 `root_path + "log.log" + idx`）；`StoreConfig::checkpoint_dir` 为 `None` 时默认与 `filepath` 同目录。
- **`Guid` 平台二进制 ABI**：POSIX（Linux/macOS）按 `uuid_t` 16 字节 RFC 4122 大端字节序落盘；Windows 按 Win32 `GUID` 混合端序（`u32 LE + u16 LE + u16 LE + [u8; 8] BE`）落盘；目录与会话记录同时兼容大小写 GUID 文件名。
- **内置 `Key` 哈希**：`u8..=u64`、`i8..=i64`、`usize`、`isize` 切换为 `faster_hash_u64(*self as u64)`（精确匹配 C++ `FasterHashHelper<T>::compute` -> `Utility::FasterHash::compute(uint64_t)`）；`u128`/`i128`、定长字节数组 `[u8; N]` 与 `SpanByteKey` 使用字节流 `faster_hash`。
- **并发 RMW 重试失效记录**：非 panic 路径写入 `RecordInfo::with_invalid()` + 初始化空值，保持页内 `record.size()` 连续可扫，兼容 C++ `LogPage::GetNext`。

### 2. 单层 `FasterKv` 检查点与哈希索引磁盘布局（内存与落盘解耦）

- **`IndexMetadata`（`index-checkpoints/<token>/info.dat`）**：精确匹配 C++ 56 字节结构体（`version: u32`、4B 对齐填充、`table_size: u64`、`num_ht_bytes: u64`、`num_ofb_bytes: u64`、`ofb_count: u64`、`log_begin_address: u64`、`checkpoint_start_address: u64`），写出时零填充至 512 字节扇区，读取兼容 56B 原始文件与 512B 扇区对齐文件。
- **`LogMetadata`（`cpr-checkpoints/<token>/info.dat`）**：精确匹配 C++ 2,336 字节布局（`use_snapshot_file`、`version`、`num_threads`、`flushed_address = Address::INVALID(1)`、`final_address`、`monotonic_serial_nums[96]`、`guids[96]`），扫描全部 96 个稀疏线程槽位；仅当 `max_sessions > 96` 且活跃会话超过 96 时按尾部扩展槽位编码。同时在恢复路径支持 `use_snapshot_file == true` 时从 `snapshot.dat` 读取快照页。
- **`SessionRecord`（`cpr-checkpoints/<token>/<guid>.dat`）**：精确匹配 C++ 32 字节 `PersistentExecContext`（`0..8` `serial_num`、`8..12` `version`、`12..28` `Guid`、`28..32` 4B 尾部填充）。
- **`ht.dat` 与稀疏 `ofb.dat`**：内存继续保持 Rust 指针链式无锁 `Bucket`，检查点时序列化为无文件头 `ht.dat`（`table_size * 64` 字节）与单文件 `ofb.dat`（槽 `0` 置零保留为空指针，有效溢出桶从 `FixedPageAddress(1)` 连续编号，并通过 `set_len(num_levels * 64 MiB)` 稀疏扩展逻辑文件长度以匹配 C++ `MallocFixedPageSize::Recover` 的 64 MiB 整块读取，实际物理磁盘占用仅数 KiB）；恢复时掩码剥离溢出指针高 16 位瞬态锁/钉住位、剥离并规范化上游 C++ `HotLogIndexBucketEntryDef` 构造函数未初始化的 bit 62（`reserved: 1`，在 Linux GCC `-O2`/`-O3` 下可能落盘为 `1`），并检测环路与越界。

### 3. 多层 `ColdIndex`、`ColdStore` 与 `F2Kv` 双向兼容

- **`ColdIndex` 320B 块记录与 8 槽桶落盘**：
  - `ChunkKey` 对齐为 16 字节（`key: u64, tag: u16, _pad: [u8; 6]`，相等比较忽略 `_pad`），`Chunk` 对齐为 `#[repr(C, align(64))] ([AtomicU64; 32])`，使 HLog 记录精确为 320 字节（`8B RecordInfo + 16B ChunkKey + 40B 对齐填充 + 256B Chunk`），槽内高 16 位编码 `tag = slot & 7`（bits `48..50`）。
  - `ColdIndex` 内部 `FasterKv` 在磁盘 `ht.dat` 上读写 C++ `ColdLogIndexHashBucket`（每桶 8 个 3-bit-tag 条目、无溢出指针，同时生成 64 MiB 空槽 `ofb.dat`），在内存中继续使用统一的 `Bucket` 结构。
- **目录层级、共享 `<token>` 与双层会话持久化**：
  - `ColdStore::open(cold_root)` 将冷数据直接置于 `<cold_root>/`（外层 `IndexMetadata` 写 `num_ht_bytes = 0, num_ofb_bytes = 0, ofb_count = 0` 且不生成 `ht.dat`/`ofb.dat`），冷索引置于 `<cold_root>/cold-index/`。
  - `F2Kv::open` 将热层直接置于 `<hot_dir>/`、冷层置于 `<cold_dir>/`，静默与并发检查点在 `hot`、`cold`、`cold/cold-index` 三处共享同一个检查点 `Guid` token（不再依赖 `cold-index-token` 文件），并将活跃及历史用户会话同时写入 `<hot_dir>` 与 `<cold_dir>` 的 `cpr-checkpoints/<token>/` 以满足 C++ `F2Kv::ContinueSession` 双层恢复。
  - `F2Config::from_toml_str` 支持省略 `f2.filepath` 的上游 C++ `[f2.hot]` / `[f2.cold]` TOML；当不存在 `f2-checkpoints` 或 C++ 在同一目录生成了更新检查点（含 C++ `Recover` 后 `version` 归零场景）时，`F2Kv::latest_checkpoint` 与 `F2Kv::recover` 直接从三层共享检查点目录发现并恢复。

### 4. 结构化损坏防御与跨语言持续集成门禁

- 在移除私有文件头/CRC 尾的同时，保留并强化全部结构不变量校验：扇区尾部零填充、条目保留位/读缓存位/记录边界对齐与 `< final_address` 范围校验、`ofb.dat` 槽 0 置零与无环单链校验、`SessionRecord` 文件名 GUID 与版本一致性校验、以及 HLog 页内非零空洞和 `previous < current` 单调性校验。
- 新增 `tests/cpp_interop.rs` 与 `tests/cpp_interop/driver.cc`（接入 Linux CI `cpp-interop` 任务与本地 macOS 构建），针对未修改的上游 C++ `FASTER/cc`（`321d872e`）执行单层定长+溢出桶、单层变长 `SpanByte`、多层 `F2Kv` `C++ <-> Rust` 往返读写、压缩、`ContinueSession` 与检查点验证。

## 后果

- C++ FASTER 与 Rust RasterKV 可在单层 `FasterKv` 与双层 `F2Kv` 上零转换直接互开并持续演进同一份存储目录。
- Rust 运行时热路径内存布局与并发原语保持完全自主，无跨语言 FFI 或内存 ABI 束缚。
