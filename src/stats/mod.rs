//! Opt-in runtime operation, cache, index, and device I/O statistics
//! (FASTER `STATISTICS` and `IO_STATISTICS`).
//!
//! This module is compiled only when the `stats` Cargo feature is enabled.
//! When `stats` is disabled, all counters, fields, and hooks are compiled out
//! with zero layout or hot-path overhead.

pub(crate) mod counters;
mod display;
mod histogram;
mod snapshots;

pub(crate) use counters::{
    ColdOpTracker, IndexOpCounters, IoStatsCounters, MaintenanceStatsCounters,
    ReadCacheStatsCounters, StatsOpKind, StoreStatsCounters,
};
pub use histogram::{LATENCY_BUCKETS, LatencyHistogram};
pub use snapshots::{
    ColdIndexOpStats, ColdStoreStats, ConditionalInsertStats, F2Stats, HashIndexOpStats, IoStats,
    MaintenanceStats, OpStats, PER_REQ_BUCKETS, ReadCacheStats, StoreStats,
};
