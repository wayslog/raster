//! RasterKV: a Rust implementation of the FASTER hybrid-log key-value store.
//!
//! RasterKV implements the FASTER C++ contract (`321d872e`) in Rust, providing:
//!
//! - **Single-tier hybrid-log store** ([`FasterKv`]): concurrent hash index with
//!   lock-free overflow reclamation, epoch-protected hybrid log, in-place mutable updates,
//!   async `Pending` disk reads, C++ FASTER-compatible fold-over CPR checkpoints,
//!   online compaction, index growth, log scanning, and an optional read cache
//!   ([`ReadCacheConfig`]).
//! - **Two-tier hot/cold store** ([`F2Kv`]): pairs a hot [`FasterKv`] with a
//!   [`ColdStore`] backed by a disk-resident [`ColdIndex`], supporting
//!   background hot/cold compaction and atomic two-generation quiescent or concurrent
//!   non-blocking joint checkpoints (`f2-checkpoints`).
//! - **Safe built-in types & variable-length records**: scalar and `[u8; N]` keys/values
//!   plus zero-`unsafe` inline variable-length [`SpanByteKey`], [`SpanByte`],
//!   [`AtomicSpanByte`], and contexts ([`BytesRead`], [`BytesUpsert`],
//!   [`BytesRmw`], [`BytesDelete`]).
//! - **Runtime-agnostic async completion**: thread-pinned (`!Send`) sessions expose
//!   non-busy-spin `complete_pending_wait` and `Future`-based `complete_pending_future`
//!   adapters without requiring any specific async runtime.
//! - **Pluggable storage devices & offline tools**: [`FileDevice`] (buffered,
//!   Linux `O_DIRECT`, and Windows IOCP `FILE_FLAG_NO_BUFFERING`), Linux `IoUringDevice`
//!   (`--features io_uring`), custom [`Device`] injection via
//!   [`FasterKv::with_device`], and offline checkpoint inspection via
//!   [`inspect::inspect_path`] and the `raster-inspect` CLI.
//!
//! # Quick Start (Zero `unsafe`)
//!
//! ```rust
//! use rasterkv::{
//!     BytesRead, BytesUpsert, FasterKv, LogConfig, SpanByte, SpanByteKey, Status, StoreConfig,
//! };
//!
//! let store = FasterKv::<SpanByteKey, SpanByte>::new(StoreConfig {
//!     index_buckets: 64,
//!     log: LogConfig {
//!         page_bits: 12,
//!         memory_pages: 4,
//!         mutable_fraction: 0.5,
//!     },
//!     ..StoreConfig::default()
//! });
//!
//! let mut session = store.start_session();
//! let mut put = BytesUpsert::<SpanByte>::new(b"hello", b"world");
//! assert_eq!(session.upsert(&mut put, 1), Status::Ok);
//!
//! let mut get = BytesRead::<SpanByte>::new(b"hello");
//! assert_eq!(session.read(&mut get, 2), Status::Ok);
//! assert_eq!(get.bytes(), Some(b"world".as_slice()));
//! ```
//!
//! # Feature Flags & MSRV
//!
//! - `io_uring`: enables Linux `IoUringDevice` (`device::IoUringDevice`, `IoBackend::IoUring`).
//! - `stats`: enables zero-cost-when-off telemetry (`StoreStats`, `F2Stats`,
//!   `LatencyHistogram`, `MaintenanceStats`) with `serde::Serialize`.
//! - `tracing`: enables structured `tracing` events on cold operational paths
//!   (direct I/O fallbacks, flush errors, CPR transitions, checkpoints, compaction, index grow).
//!
//! The pinned MSRV is Rust **1.98.1**, matching `rust-toolchain.toml` and CI.
//!
//! # Safety Contracts for Custom Types and Devices
//!
//! Built-in scalar, `[u8; N]`, and `SpanByte*` types require no `unsafe` code in user crates.
//! Implementing custom inline record layouts requires upholding the invariants of six
//! `unsafe trait`s in [`types::kv`]:
//!
//! 1. [`Key`] and [`Value`]: bytewise-relocatable (`!Drop`), alignment
//!    `<= 64` bytes (`FIRST_VALID_OFFSET`), exact `size()` / `size_ptr()` bounds,
//!    and interior-mutable atomic synchronization for any value updated in place.
//! 2. [`KeyContext`]: consistent `key_hash()` / `key_equals()` / `key_size()` and
//!    full initialization of `key_size()` bytes in `write_key()`.
//! 3. [`UpsertContext`] and [`RmwContext`]: initialize all `value_size()`
//!    (or `initial_value_size()` / `copy_value_size()`) bytes through [`ValueSlot`]
//!    before returning, and only return `true` from `put_atomic` / `rmw_atomic` when
//!    thread-safe. [`DeleteContext`] supplies the tombstone `value_size()`
//!    (initialized via [`Value::initialize_empty`]); [`ReadContext`] is a
//!    safe trait.
//! 4. [`Device`] is a **safe** trait whose `write_async` is an `unsafe fn`
//!    (callers keep `data..data + len` valid until the callback runs); implementations
//!    must return exactly `len` initialized bytes or `Err` from `read_async`.

pub(crate) mod codec;
pub(crate) mod common;
pub mod device;
#[doc(hidden)]
pub mod fuzz_support;
pub(crate) mod index;
pub mod inspect;
pub(crate) mod log;
pub use store::scan;
#[cfg(feature = "stats")]
pub mod stats;
pub mod store;
pub mod tier;
pub mod types;

pub use common::notify::{CompletePendingFuture, PendingSession};
#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
pub use device::IoUringDevice;
pub use device::{
    DEFAULT_MAX_OPEN_SEGMENTS, DEFAULT_MAX_PENDING_IOS, Device, DeviceOptions, FileDevice,
    IoBackend, MAX_IO_THREADS, MAX_SEGMENT_BITS, MIN_SEGMENT_BITS, NullDevice, ReadCallback,
    SECTOR, WriteCallback,
};
pub use index::IndexStats;
pub use inspect::{
    ArtifactKind, ArtifactReport, IndexMetadata, InspectReport, LogMetadata, SessionRecord,
    inspect_path,
};
pub use log::read_cache::ReadCacheConfig;
pub use log::{FIRST_VALID_OFFSET, LogConfig};
pub use scan::{
    ConcurrentLogPage, ConcurrentLogPageIterator, ConcurrentLogWorker, LogBuffering,
    LogRecordIterator, LogScanner, ScanPage, ScannedRecord,
};
#[cfg(feature = "stats")]
pub use stats::{
    ColdIndexOpStats, ColdStoreStats, ConditionalInsertStats, F2Stats, HashIndexOpStats, IoStats,
    LATENCY_BUCKETS, LatencyHistogram, MaintenanceStats, OpStats, PER_REQ_BUCKETS, ReadCacheStats,
    StoreStats,
};
pub use store::{
    Action, AutoCompaction, AutoCompactionConfig, CheckpointDirs, CompactionResult, ConfigError,
    EpochDiagnostics, FasterKv, GcCompleteCallback, GrowCallback, IndexCallback, LaggingSession,
    LogCallback, MAX_CONFIGURABLE_SLOTS, MAX_SLOTS as MAX_SESSIONS, PausedSession, Phase,
    RecoveryInfo, RefreshCallback, Session, Status, StoreConfig, SystemState, TruncateCallback,
};
pub use tier::{
    ColdIndex, ColdIndexConfig, ColdIndexEntry, ColdIndexOutcome, ColdIndexResult,
    ColdIndexSession, ColdIndexUpdate, ColdStore, ColdStoreConfig, ColdStoreSession,
    DEFAULT_LAZY_COMPACTION_WAIT, DEFAULT_MAX_COMPLETED_SESSIONS, F2CheckpointPhase,
    F2CompactionOptions, F2Config, F2EpochDiagnostics, F2IndexDistribution, F2Kv, F2Session,
    PausedF2Session,
};
pub use types::{
    Address, AtomicSpanByte, BytesDelete, BytesRead, BytesRmw, BytesUpsert, DeleteContext,
    DeleteOptions, Guid, Key, KeyContext, ReadContext, ReadOptions, RecordInfo, RmwContext,
    RmwOptions, SpanByte, SpanByteKey, UpsertContext, Value, ValueSlot, faster_hash,
    faster_hash_u64,
};
