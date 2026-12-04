# ADR 0004：F2 联合检查点（静默与并发非阻塞）与两代目录设计

日期：2026-11-30（2026-12-01 扩展并发非阻塞检查点，Issue #15）。状态：已实现。范围为 PR #6 / #22 合入的 F2 持久化、静默联合检查点，以及 Issue #15 演进的在线并发非阻塞联合检查点与恢复契约。

## 背景

`F2Kv` 由三个相互关联的混合日志存储组成：热层 `FasterKv`（`hot`）、冷数据层 `FasterKv`（`cold/data`）以及冷索引嵌套 `FasterKv`（`cold/index`）。联合恢复要求这三份存储的索引与日志边界严格一致，同时保证崩溃或写盘失败不会破坏上一代可恢复检查点，且后台截断不会提前删除仍需回退的日志前缀。

FASTER C++ 在 `f2.h` 中通过 `HotColdCheckpointState` 和后台状态线程在线协调两层检查点（默认 `lazy=true` 带 2 秒延迟窗口）。但静态源码审计（见 [03-功能与API契约](../03-功能与API契约.md#6-f2kv-的额外-api-与差异)）指出其存在若干边界问题：`Recover` 未给输出参数 `version` 赋值；单层恢复失败直接返回并留下 `RECOVER` 状态；两层版本不一致仅记录警告；并发冲突时抛出异常而非返回 `Status`。

在 Rust 所有权模型下，F2 检查点既要保留 `&mut self` 静默检查点的简洁同步路径，又要支持在不阻塞活跃 `F2Session` 与后台 `AutoCompaction` 的前提下完成无竞态、崩溃原子的两阶段并发联合检查点。

## 决策

1. **静默期与并发非阻塞检查点共存**：
   - **静默期（Quiescent）联合检查点**：保留 `F2Kv::checkpoint(&mut self)`（以及 `compact_hot_with_checkpoint` / `compact_cold_with_checkpoint`），通过 `&mut self` 独占借用排除活跃会话并暂停后台压缩，适合已排空会话且需要同步返回的调用方。
   - **并发非阻塞（Concurrent）联合检查点**：新增 `F2Kv::checkpoint_async(&self, lazy, callback)`、`F2Kv::checkpoint_async_with_wait(&self, lazy_wait, callback)`、`F2Kv::checkpoint_phase(&self) -> F2CheckpointPhase`、`F2Kv::wait_for_checkpoint(&self)` 与 `DEFAULT_LAZY_COMPACTION_WAIT`（2 秒）。
   - 后台协调线程按 `HotStoreCheckpoint -> [可选 lazy 压缩等待窗口] -> ColdStoreCheckpoint -> 原子发布两代目录 -> 触发参与会话回调` 的两阶段流程推进，活跃 `F2Session` 通过 `refresh()` / `complete_pending()` 推进各层 CPR 状态机并在本线程接收 `LogCallback(status, persistent_serial_num)`。
2. **非持久化构造语义**：通过 `F2Kv::new(hot, cold)` 或 `hot_dir == ""` 组装的实例不持有持久化目录句柄（`persistent: None`），调用 `checkpoint`、`checkpoint_async*`、`latest_checkpoint` 或 `recover` 均返回 `Err(Status::InvalidArgument)`；未就绪或已有检查点/恢复进行中时返回 `Err(Status::Aborted)`。
3. **两代目录（`f2-checkpoints`）与 `Component` 校验**：根目录维护单文件 `f2-checkpoints`（魔数 `"RASTERF2"` / `0x5241_5354_4552_4632`，格式版本 1），通过写临时文件 `f2-checkpoints.tmp` + fsync + 原子 `rename` 发布。目录保留 `current` 与可选的 `previous` 两代（`Generation`），每代包含联合 `token`、三份 `Component(token, version, page_bits, begin, end)` 及已结束/参与用户会话的 `sessions` 序列号映射。恢复前 `Component::verify` 校验磁盘 `IndexMetadata`/`LogMetadata` 与目录记录一致（`index.version == log.version`、`begin <= checkpoint_start_address <= final_address`、`flushed_address >= final_address`、`!use_snapshot_file`）、记录边界对齐，以及 `cold-index-token` 与冷索引 token 的配对关系（不强求热/冷跨层版本号相同，确保部分失败后的后续检查点仍可正确恢复）。
4. **并发前缀一致性、Lazy 窗口截断保护与跨层 RMW 安全**：
   - `HotStoreCheckpoint` 开始前短持 `maintenance` 锁排空在途 `compact_hot` 并记录 `in_flight[0] = hot.begin`，期间拒绝新的 `compact_hot`；`compact_cold` 仅打开 `ColdStoreSession`（不占热层 epoch 槽），可与 `HotStoreCheckpoint` 并发运行而不阻塞热层屏障。
   - 热层检查点完成后进入 `ColdStoreCheckpoint(Requested)` 窗口（最长等待 `lazy_wait`，实测有效压缩 `until > begin` 完成即提前唤醒）；窗口内允许 `compact_hot` 执行，但将其 `until` 钳制在热层 `checkpoint_start_address`（所有小于该地址的记录严格 `<= version v` 且不会被 `v+1` 原地修改），确保零 `v+1` 记录迁移入冷层。
   - 跨层 `F2Session::rmw` 采用 CPR 感知的 `insert_rmw_if_head` 与 `Step::Park` 占位机制：热层查盘未命中/墓碑或异步冷读期间在 `hot.pending` 中持续保留 `v` 时代条目与 `old_lock`，且在释放 `hot_cut` 读锁后才执行 `shift` / `RetryLater` 重试，杜绝 `WaitPending` 提前结束与锁反转。
   - 持久化下界统一由单个 `FloorState` 锁维护 `min(retained_floor, in_flight)`，发布目录时在同一写锁下原子切换 `retained` 并清空 `in_flight`，消除并发截断 TOCTOU 窗口；热/冷失败时主动清理未提交目录并立即向活跃会话投递 `IoError` 回调。
5. **恢复失败隔离（加载前可重试，加载后不可复写）**：在真正写入任何内存或日志状态之前，`recover` 校验 `!p.recovering`、`!self.ready`、`hot.hlog.recovery_ready()`、目录解析、目标 token 存在性、全部三份 `Component::verify` 及 `cold-index-token` 配对；该阶段失败保持 `p.recovering = false` 与 `phase = Rest`，允许修正后重试。一旦进入加载阶段（置 `p.recovering = true`、期间 `phase = Recover` 并在退出时由守卫复位 `Rest`），加载失败仍保持 `!self.ready` 与 `p.recovering = true`，后续 `recover` 返回 `Status::Aborted` 并拒绝会话创建，调用方必须重新 `F2Kv::open`。
6. **重开门槛、单锁序与增量会话历史**：
   - 全局锁序严格遵循 `session_gate -> persistent.sessions -> checkpoint.runtime -> active_user_guids`；`F2Session::drop` 参与完在途检查点并在 `session_gate.read()` 下原子释放热/冷会话槽与写入 `SessionHistory`，杜绝检查点与会话销毁竞态。
   - 并发检查点发布后仅清理 `seq < snapshot_seq` 的已完成会话，保留检查点期间结束的会话记录。
   - 未重连的已恢复会话（`resumable`）随后续静默或并发检查点结转，按“活跃参与 > 最新已完成 > 未重连恢复”优先级受 `F2Config::max_completed_sessions`（默认 `1024`）约束。
   - 淘汰次数通过 `F2Kv::session_history_evictions()` 与 `F2Stats::session_history_evictions` 暴露（不受 `reset_stats()` 清零）。
7. **压缩与检查点结果分离**：`compact_hot_with_checkpoint` / `compact_cold_with_checkpoint` 沿用单层 `CompactionResult` 语义；检查点失败（如目录写入 `IoError`）通过 `result.checkpoint = Some(Err(status))` 单独报告，不回滚已完成的迁移或压缩。

## 与 C++ `HotColdCheckpointState` 的差异

| 维度 | Rust `F2Kv`（本 ADR） | C++ `F2Kv`（`HotColdCheckpointState`） |
| --- | --- | --- |
| 并发模型 | 静默 `&mut self` 与在线非阻塞 `checkpoint_async`（默认 2 秒 lazy 窗口）并存；128 槽满时回退由活跃会话驱动 | 后台状态线程在线协调，默认 `lazy=true`（2 秒窗口） |
| 元数据发布 | 两代原子目录文件 `f2-checkpoints` + `cold-index-token` 配对，支持失败孤儿目录即时清理 | 热/冷各自落盘同 token 目录，无统一两代目录 |
| 截断保护 | 原子 `FloorState = min(current.begin, previous.begin, in_flight)`，旧代回退先提升为 `current` | 无两代最小边界目录约束 |
| 错误与状态 | 统一返回 `Result<_, Status>`；加载前可重试，加载后拒绝复用；回调 panic 安全复位 `Rest` | 冲突抛异常；恢复失败归并为 `Aborted` 且可能残留 `RECOVER` 状态 |
| 设备约束 | 支持提供 `sync()` 的跨平台 `FileDevice`（buffered、`O_DIRECT`、Windows IOCP `FILE_FLAG_NO_BUFFERING`）与 Linux `IoUringDevice`（`--features io_uring`） | 支持 `FileSystemDisk` 等设备 |

## 后果

- 保留静默检查点的零复杂度路径，同时支持高并发多会话与自动压缩并行运行时的非阻塞联合检查点。
- 两代目录原子性、热/冷前缀一致性、`checkpoint_floor` 截断安全与回调异常安全均得到保持；非检查点期间 `F2Session::heavy_enter` 仅需单次原子加载，零锁开销且不触碰 `FasterKv` 内存热路径。

## 验证

`tests/f2_recovery.rs` 覆盖静默与并发非阻塞联合检查点全矩阵：多工作线程（2/4 线程）× `auto_compaction` × `lazy` × `hot_read_cache`、lazy 窗口内手动 `compact_hot`/`compact_cold` 与非页对齐 `checkpoint_start_address` 钳制、多线程并发 `upsert`/`rmw`/`delete`/`read` 跨检查点一致性、0 会话与 128 满槽并发检查点、并发冲突拒绝与热/冷故障隔离、检查点中途 `F2Session::drop` 与 lazy 窗口内 `F2Kv::drop`、以及 `LogCallback` 发生 panic 时的状态机恢复。
