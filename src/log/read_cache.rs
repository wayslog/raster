//! In-memory read-cache log container and configuration (FASTER `read_cache.h`).

use super::{HybridLog, LogConfig};
use crate::core::epoch::LightEpoch;
use crate::device::NullDevice;
use crate::types::address::Address;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug)]
pub struct ReadCacheConfig {
    /// When true, allocate and zero all cache frames upfront; when false,
    /// allocate pages 0 and 1 initially and remaining frames lazily on demand.
    pub pre_allocate: bool,
    /// Geometry of the cache log. Records in its read-only part are copied
    /// to its tail when read again, so hot records survive eviction.
    pub log: LogConfig,
}

impl Default for ReadCacheConfig {
    /// FASTER's defaults: 256 MiB, 90% mutable.
    fn default() -> Self {
        Self {
            pre_allocate: false,
            log: LogConfig {
                page_bits: 25,
                memory_pages: 8,
                mutable_fraction: 0.9,
            },
        }
    }
}

pub(crate) struct ReadCache {
    pub(crate) log: HybridLog,
    /// Cache-log address below which eviction has unlinked every record.
    pub(crate) evicted_to: Mutex<Address>,
    #[cfg(feature = "stats")]
    pub(crate) stats: crate::core::stats::ReadCacheStatsCounters,
}

impl ReadCache {
    pub(crate) fn new(config: ReadCacheConfig, record_align: u64, epoch: Arc<LightEpoch>) -> Self {
        let log = HybridLog::with_alignment(
            config.log,
            config.pre_allocate,
            record_align,
            epoch,
            Arc::new(NullDevice),
        );
        let start = log.begin.load();
        Self {
            log,
            evicted_to: Mutex::new(start),
            #[cfg(feature = "stats")]
            stats: crate::core::stats::ReadCacheStatsCounters::default(),
        }
    }

    #[cfg(feature = "stats")]
    pub(crate) fn enable_stats_collection(&self) {
        self.stats.set_enabled(true);
    }

    #[cfg(feature = "stats")]
    pub(crate) fn disable_stats_collection(&self) {
        self.stats.set_enabled(false);
    }

    #[cfg(feature = "stats")]
    pub(crate) fn stats(&self) -> crate::core::stats::ReadCacheStats {
        self.stats.snapshot()
    }

    #[cfg(feature = "stats")]
    pub(crate) fn reset_stats(&self) {
        self.stats.reset();
    }
}
