//! RasterKV: a Rust implementation of the FASTER hybrid-log key-value store.
//!
//! RasterKV implements the FASTER C++ contract (`321d872e`) in Rust, providing:
//!
//! - **Single-tier hybrid-log store** ([`core::FasterKv`]): concurrent hash index with
//!   lock-free overflow reclamation, epoch-protected hybrid log, in-place mutable updates,
//!   async `Pending` disk reads, fold-over CPR checkpoints with CRC32C verification,
//!   online compaction, index growth, log scanning, and an optional read cache
//!   ([`core::ReadCacheConfig`]).
//! - **Two-tier hot/cold store** ([`core::F2Kv`]): pairs a hot [`core::FasterKv`] with a
//!   [`core::ColdStore`] backed by a disk-resident [`core::ColdIndex`], supporting
//!   background hot/cold compaction and atomic two-generation quiescent or concurrent
//!   non-blocking joint checkpoints (`f2-checkpoints`).
//! - **Safe built-in types & variable-length records**: scalar and `[u8; N]` keys/values
//!   plus zero-`unsafe` inline variable-length [`core::SpanByteKey`], [`core::SpanByte`],
//!   [`core::AtomicSpanByte`], and contexts ([`core::BytesRead`], [`core::BytesUpsert`],
//!   [`core::BytesRmw`], [`core::BytesDelete`]).
//! - **Runtime-agnostic async completion**: thread-pinned (`!Send`) sessions expose
//!   non-busy-spin `complete_pending_wait` and `Future`-based `complete_pending_future`
//!   adapters without requiring any specific async runtime.
//! - **Pluggable storage devices & offline tools**: [`core::FileDevice`] (buffered,
//!   Linux `O_DIRECT`, and Windows IOCP `FILE_FLAG_NO_BUFFERING`), Linux `IoUringDevice`
//!   (`--features io_uring`), custom [`core::Device`] injection via
//!   [`core::FasterKv::with_device`], and offline CRC32C verification via
//!   [`core::checkpoint::inspect_path`] and the `raster-inspect` CLI.
//!
//! # Quick Start (Zero `unsafe`)
//!
//! ```rust
//! use raster::core::{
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
//! - `io_uring`: enables Linux `IoUringDevice` (`core::IoUringDevice`, `IoBackend::IoUring`).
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
//! `unsafe trait`s in [`core::kv`]:
//!
//! 1. [`core::Key`] and [`core::Value`]: bytewise-relocatable (`!Drop`), alignment
//!    `<= 64` bytes (`FIRST_VALID_OFFSET`), exact `size()` / `size_ptr()` bounds,
//!    and interior-mutable atomic synchronization for any value updated in place.
//! 2. [`core::KeyContext`]: consistent `key_hash()` / `key_equals()` / `key_size()` and
//!    full initialization of `key_size()` bytes in `write_key()`.
//! 3. [`core::UpsertContext`] and [`core::RmwContext`]: initialize all `value_size()`
//!    (or `initial_value_size()` / `copy_value_size()`) bytes through [`core::ValueSlot`]
//!    before returning, and only return `true` from `put_atomic` / `rmw_atomic` when
//!    thread-safe. [`core::DeleteContext`] supplies the tombstone `value_size()`
//!    (initialized via [`core::Value::initialize_empty`]); [`core::ReadContext`] is a
//!    safe trait.
//! 4. [`core::Device`] is a **safe** trait whose `write_async` is an `unsafe fn`
//!    (callers keep `data..data + len` valid until the callback runs); implementations
//!    must return exactly `len` initialized bytes or `Err` from `read_async`.

pub(crate) mod codec;
pub(crate) mod common;
pub mod core;
pub mod device;
pub(crate) mod index;
pub(crate) mod log;
pub use log::scan;
pub mod store;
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
pub use log::read_cache::ReadCacheConfig;
pub use log::{FIRST_VALID_OFFSET, LogConfig};
pub use scan::{
    ConcurrentLogPage, ConcurrentLogPageIterator, ConcurrentLogWorker, LogBuffering,
    LogRecordIterator, LogScanner, ScanPage, ScannedRecord,
};
pub use store::{
    Action, AutoCompaction, AutoCompactionConfig, CheckpointDirs, CompactionResult, ConfigError,
    EpochDiagnostics, FasterKv, GcCompleteCallback, GrowCallback, IndexCallback, LaggingSession,
    LogCallback, MAX_CONFIGURABLE_SLOTS, MAX_SLOTS as MAX_SESSIONS, PausedSession, Phase,
    RecoveryInfo, RefreshCallback, Session, StoreConfig, SystemState, TruncateCallback,
};
pub use types::*;
