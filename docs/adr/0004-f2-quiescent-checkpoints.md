# ADR 0004：F2 静默联合检查点与两代目录设计

日期：2026-11-30。状态：已实现。范围为 PR #6 / #22 合入的 F2 持久化、联合检查点与恢复契约。

## 背景

`F2Kv` 由三个相互关联的混合日志存储组成：热层 `FasterKv`（`hot`）、冷数据层 `FasterKv`（`cold/data`）以及冷索引嵌套 `FasterKv`（`cold/index`）。联合恢复要求这三份存储的索引与日志边界严格一致，同时保证崩溃或写盘失败不会破坏上一代可恢复检查点，且后台截断不会提前删除仍需回退的日志前缀。

FASTER C++ 在 `f2.h` 中通过 `HotColdCheckpointState` 和后台状态线程在线协调两层检查点（默认 `lazy=true` 带 2 秒延迟窗口）。但静态源码审计（见 [03-功能与API契约](../03-功能与API契约.md#6-f2kv-的额外-api-与差异)）指出其存在若干边界问题：`Recover` 未给输出参数 `version` 赋值；单层恢复失败直接返回并留下 `RECOVER` 状态；两层版本不一致仅记录警告；并发冲突时抛出异常而非返回 `Status`。

在 Rust 所有权模型下，F2 检查点需要明确的生命周期边界、无竞态的跨层一致性以及可测试的崩溃原子性。

## 决策

1. **静默期（Quiescent）联合检查点**：`F2Kv::checkpoint(&mut self)`（以及 `compact_hot_with_checkpoint` / `compact_cold_with_checkpoint`）通过 `&mut self` 独占借用在编译期排除活跃 `F2Session` 与后台压缩线程。检查点在排空边界上依次对热层、冷索引层与冷数据层执行完整（索引 + 日志）CPR 检查点，校验三组件的 `begin == log.begin` 与 `end == log.tail`，对各层设备与检查点目录执行 `sync` 落盘，随后生成联合 `Guid` token。
2. **非持久化构造语义**：通过 `F2Kv::new(hot, cold)` 组装的实例不持有目录句柄（`persistent: None`），调用 `checkpoint`、`latest_checkpoint` 或 `recover` 均返回 `Err(Status::InvalidArgument)`；持久化生命周期需通过 `F2Kv::open(F2Config)` 创建。
3. **两代目录（`f2-checkpoints`）与 `Component` 校验**：根目录维护单文件 `f2-checkpoints`（魔数 `"RASTERF2"` / `0x5241_5354_4552_4632`，格式版本 1），通过写临时文件 `f2-checkpoints.tmp` + fsync + 原子 `rename` 发布。目录保留 `current` 与可选的 `previous` 两代（`Generation`），每代包含联合 `token`、三份 `Component(token, version, page_bits, begin, end)` 及已结束用户会话的 `completed` 序列号映射。恢复前 `Component::verify` 校验磁盘 `IndexMetadata`/`LogMetadata` 与目录记录完全一致（包括 `version`、`page_bits`、`checkpoint_start_address == final_address`、`flushed_address >= final_address`、`!use_snapshot_file`）、`begin <= end`、记录边界对齐，以及 `cold-index-token` 与冷索引 token 的配对关系。
4. **恢复失败隔离（加载前可重试，加载后不可复写）**：在真正写入任何内存或日志状态之前，`recover` 校验 `!p.recovering`、`!self.ready`、`hot.hlog.recovery_ready()`、目录解析、目标 token 存在性、全部三份 `Component::verify` 及 `cold-index-token` 配对；该阶段失败保持 `p.recovering = false`，允许修正后重试。一旦进入加载阶段（置 `p.recovering = true` 并调用 `hot.recover` / `cold.recover`），任何失败都会保持未就绪状态，后续 `recover` 返回 `Status::Aborted` 并拒绝会话创建（`try_start_session` / `continue_session` 返回 `None`），调用方必须重新 `F2Kv::open`。
5. **前缀回收、未检查点段截断与旧代回退提升**：
   - 新代发布后，通过 `RetainedFloor` 将保留检查点前缀下界更新为 `min(current.begin, previous.begin)`，再调用 `try_truncate_logs` 推进三份日志的物理截断（保留 `previous` 仍依赖的前缀），并由 `reclaim_retired_checkpoints` 在提交后清理早于 `previous` 的淘汰检查点目录以及残留的未发布/孤儿检查点目录。
   - 在两次检查点之间（含未持久化或长期未检查点场景），压缩完成后通过 `ReclaimTracker` 慢路径会话钉住（pin）机制与 `try_truncate_logs` 计算安全截断上界 `min(live_begin, checkpoint_floor, min_session_pin)`，在不影响进行中异步读和保留检查点前缀的前提下物理截断已淘汰段文件；同时通过 `ColdIndex::compact_prefix` 推进并回收冷索引日志前缀。
   - 若调用 `recover(previous.token)` 回退到上一代，恢复成功后会立即将该代写回目录作为唯一的 `current`（清空 `previous`）再置 `ready = true`，防止新写入复用日志空间覆盖其依赖。
6. **重开门槛与有界会话续接**：`F2Kv::open` 检测到根目录已存在 `f2-checkpoints` 时置 `ready = false`，拒绝 `try_start_session`，直到 `latest_checkpoint()` + `recover(token)` 完成。恢复后将 `sessions` 载入 `resumable`，`continue_session(guid)` 一次性取出 `(F2Session, serial)`。`SessionHistory` 在 `checkpoint()` 与 `recover()` 之后清空历史已完成集合，且单个检查点周期内上限为 `MAX_COMPLETED_SESSIONS = 1024`（保留最近完成的会话），防止 `f2-checkpoints` 目录文件无限增长。
7. **压缩与检查点结果分离**：`compact_hot_with_checkpoint` / `compact_cold_with_checkpoint` 沿用单层 `CompactionResult` 语义；检查点失败（如目录写入 `IoError`）通过 `result.checkpoint = Some(Err(status))` 单独报告，不回滚已完成的迁移或压缩。

## 与 C++ `HotColdCheckpointState` 的差异

| 维度 | Rust `F2Kv`（本 ADR） | C++ `F2Kv`（`HotColdCheckpointState`） |
| --- | --- | --- |
| 并发模型 | `&mut self` 静默边界，无后台协调线程与 2 秒 lazy 窗口 | 后台状态线程在线协调，默认 `lazy=true`（2 秒窗口） |
| 元数据发布 | 两代原子目录文件 `f2-checkpoints` + `cold-index-token` 配对 | 热/冷各自落盘同 token 目录，无统一两代目录 |
| 截断保护 | 按 `min(current.begin, previous.begin)` 截断，旧代回退先提升为 `current` | 无两代最小边界目录约束 |
| 错误与状态 | 统一返回 `Result<_, Status>`；加载前可重试，加载后拒绝复用 | 冲突抛异常；恢复失败归并为 `Aborted` 且可能残留 `RECOVER` 状态 |
| 设备约束 | 当前仅支持提供 `sync()` 的 buffered `FileDevice` | 支持 `FileSystemDisk` 等设备 |

## 后果

- 编译期消除检查点与用户会话、热冷迁移之间的并发竞态，显著降低状态机复杂度。
- 崩溃原子性、旧代回退与前缀截断边界均可确定性测试；实测联合检查点与恢复耗时显著低于 C++（见 [基准结果](../../tools/performance/README.md)）。
- 代价是执行联合检查点前需先释放所有用户会话并停止后台压缩句柄。若后续业务需要在线并发 F2 检查点，需通过独立 ADR 在不破坏两代目录原子性的前提下演进。

## 验证

`tests/f2_recovery.rs` 覆盖单线程及多工作线程（2/4 线程、含可选热读缓存与自动压缩）的热冷迁移、墓碑遮蔽、联合检查点、重开门槛、`continue_session` 序列号恢复、回退到 `previous` 代、多代淘汰检查点目录回收与有界会话历史上限（1024），以及目录写入失败时压缩与检查点结果分离的行为。
