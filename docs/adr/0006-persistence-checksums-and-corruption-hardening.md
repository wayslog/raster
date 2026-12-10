# ADR 0006：持久化格式校验和与损坏防御边界

日期：2026-12-04。状态：部分已被 [ADR 0009](0009-cpp-faster-binary-compatibility.md) 取代（第 2–3 节中的私有 `RASTERI2`/`RASTERL2`/`RASTERS2`/`RASTERH2` 文件头与尾部 CRC 封装已替换为 100% C++ FASTER 原生二进制布局 + 严格结构不变量校验；第 1 节 CRC32C 组件、`RASTERF2` 可选目录以及第 4 节日志链单调性与页恢复加固继续有效）。关联 Issue #38。

## 背景

既有 `RASTER*` 检查点元数据、索引文件和混合日志链仅校验魔数与几何边界，缺少内容校验和。

静默比特翻转、截断尾字节或损坏 `previous` 指针可能导致恢复静默加载脏数据、OOM 或死循环。

## 决策

### 1. 零依赖纯 Rust CRC32C

- 新增 `src/core/checksum.rs`，实现纯 Safe Rust 的 CRC32C（Castagnoli），不引入外部依赖。
- 8 字节尾部校验字编码为 `crc32c | (!crc32c << 32)`，防止全 0 或全 1 扇区误通过。

### 2. 元数据与目录升级为 v2 校验格式

当前为 0.1.0 预发布版本，直接干净升级至带尾部 CRC32C 的 v2 格式，不维护无校验旧格式：

| 文件 | 新魔数 | 校验范围与加固 |
| --- | --- | --- |
| `index-checkpoints/<t>/info.dat` | `RASTERI2` | 新增 `ht_crc`/`ofb_crc`，尾部 8B CRC32C |
| `cpr-checkpoints/<t>/info.dat` | `RASTERL2` | 校验 `sessions` 计数上界防 OOM，尾部 8B CRC32C |
| `cpr-checkpoints/<t>/<sid>.dat` | `RASTERS2` | 尾部 8B CRC32C |
| `f2-checkpoints` | `RASTERF2` (`FORMAT=2`) | 校验计数上界防 OOM，尾部 8B CRC32C |
| `cold-index-token` | `RASTERC2` | 16B token + 8B CRC32C |

### 3. 索引检查点校验与条目合法性

- `ht.dat` 保留 24B（`RASTERHT`）与 4096B（`RASTERH2`）头部布局，不破坏 `O_DIRECT` 对齐。
- 按分片顺序计算 `ht_crc` 与 `ofb_crc` 并通过 `combine_part_crcs` 汇总写入 `IndexMetadata`。
- 恢复时先验文件长度再分配表防 OOM，校验 v2 头部零填充、分片 `ofb` 精确 EOF 及双 CRC。
- 逐条校验非 tentative 索引条目：保留位为 0、无读缓存位、地址对齐且严格小于 `final_address`。

### 4. 日志链单调性与页恢复加固

- 遵循 [ADR 0001](0001-adopt-faster-cpp-contract.md) / [ADR 0002](0002-variable-length-records.md) 的 8 字节 `RecordInfo` 布局，不在每条记录头中引入额外字段。
- `RecordInfo::new` 置位 `FINAL`（bit 63），确保主日志有效记录头永不为 0。
- `recover_page`、`restore_hybrid_log` 与 `scan.rs` 扫描至 `header == 0` 后，若页内仍有非零字节则返回 `Corruption`。
- `restore_hybrid_log` 加载驻留页前校验所有记录长度与 `previous` 指针合法性。
- 磁盘追溯（`pending.rs`、`compact.rs`、`f2_compact.rs`）与内存追溯（`store.rs`、`grow.rs`）强制 `previous < current`，杜绝环路死循环。

## 后果

- 索引与混合日志 `Phase::Rest` 驻留热路径零额外开销。
- 元数据、索引与日志链的比特翻转或截断均可被确定性拒绝为 `Status::Corruption`。
- 本变更更新 [ADR 0004](0004-f2-quiescent-checkpoints.md)（`f2-checkpoints` 升至 `FORMAT=2`，`cold-index-token` 升至 `RASTERC2`）与 [ADR 0005](0005-extended-storage-and-checkpoint-format-scope.md) 中的 `RASTER*` 元数据魔数版本。
