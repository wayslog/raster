//! Configuration for a single-tier [`crate::store::FasterKv`] store.
use super::auto_compact::AutoCompactionConfig;
use crate::common::epoch::MAX_SLOTS;
use crate::device::DeviceOptions;
use crate::log::LogConfig;
use crate::log::read_cache::ReadCacheConfig;
use std::path::PathBuf;

#[derive(Clone, Debug)]
pub struct StoreConfig {
    pub index_buckets: u64,
    /// Device path used by `open`; `new` and `with_device` retain explicit device selection.
    pub filepath: Option<PathBuf>,
    /// Root directory for checkpoints; required to checkpoint or recover.
    pub checkpoint_dir: Option<PathBuf>,
    /// Device and frame-allocation options (`pre_allocate`, `direct`, `segment_bits`,
    /// `io_threads`, `io_backend`, `max_pending_ios`, `max_open_segments`).
    pub device: DeviceOptions,
    /// Maximum concurrent user session slots (`0` uses [`MAX_SLOTS`], max
    /// [`crate::store::MAX_CONFIGURABLE_SLOTS`]).
    pub max_sessions: usize,
    /// Every complete record must fit in one log page; larger records panic.
    pub log: LogConfig,
    pub read_cache: Option<ReadCacheConfig>,
    /// Optional background compaction policy. When `Some`, background compaction
    /// starts automatically on `open` / `with_device` and stops cleanly on `Drop`.
    pub auto_compaction: Option<AutoCompactionConfig>,
    /// Zero disables write-side assistance; otherwise writers help active compaction at this budget.
    pub log_size_budget: u64,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            index_buckets: 1 << 20,
            filepath: None,
            checkpoint_dir: None,
            device: DeviceOptions::default(),
            max_sessions: MAX_SLOTS,
            log: LogConfig::default(),
            read_cache: None,
            auto_compaction: None,
            log_size_budget: 0,
        }
    }
}
