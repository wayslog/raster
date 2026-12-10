//! Public serializable statistics snapshot types.
use super::histogram::LatencyHistogram;
use serde::Serialize;

/// Number of per-request histogram buckets (`0, 1, 2, 3, 4, 5+`), matching
/// C++ FASTER `kPerReqResolution = 6`.
pub const PER_REQ_BUCKETS: usize = 6;

/// Checkpoint and compaction operational counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct MaintenanceStats {
    pub checkpoints_started: u64,
    pub checkpoints_succeeded: u64,
    pub checkpoints_failed: u64,
    pub checkpoint_total_us: u64,
    pub compactions_completed: u64,
    pub compactions_failed: u64,
    pub compaction_bytes_reclaimed: u64,
}

/// Device-level I/O counters matching C++ FASTER `IO_STATISTICS`.
///
/// Covers `HybridLog` [`crate::device::Device`] transfers (`FileDevice` and
/// `IoUringDevice`); out-of-band checkpoint metadata files are not included.
/// Always active when compiled with `--features stats`, independent of
/// `disable_stats_collection()`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct IoStats {
    pub write_count: u64,
    pub bytes_written: u64,
    pub read_count: u64,
    pub bytes_read: u64,
}

/// Per-operation request, I/O, and record-invalidation counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct OpStats {
    pub total: u64,
    pub sync: u64,
    pub pending: u64,
    pub iops: u64,
    pub per_req_iops: [u64; PER_REQ_BUCKETS],
    pub per_req_record_invalidations: [u64; PER_REQ_BUCKETS],
}

/// Conditional-insert counters (used by log compaction).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ConditionalInsertStats {
    pub op: OpStats,
    pub copied: u64,
}

/// Runtime per-operation counters for the in-memory `HashIndex`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct HashIndexOpStats {
    pub find_entry_calls: u64,
    pub find_entry_success_count: u64,
    pub find_or_create_entry_calls: u64,
    pub try_update_entry_calls: u64,
    pub try_update_entry_success_count: u64,
    pub update_entry_calls: u64,
}

/// Runtime counters for `ReadCache`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ReadCacheStats {
    pub read_calls: u64,
    pub read_success_count: u64,
    pub read_copy_to_tail_calls: u64,
    pub read_copy_to_tail_success_count: u64,
    pub try_insert_calls: u64,
    pub try_insert_success_count: u64,
    pub evicted_records_count: u64,
    pub evicted_records_invalid: u64,
}

/// Complete statistics snapshot for a single `FasterKv` store.
///
/// Note: `refresh_time_ns` includes `special_phases_time_ns` because
/// `handle_special_phases` executes within `Session::refresh`, matching C++ FASTER.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct StoreStats {
    pub reads: OpStats,
    pub upserts: OpStats,
    pub rmws: OpStats,
    pub deletes: OpStats,
    pub conditional_inserts: ConditionalInsertStats,
    pub refresh_time_ns: u64,
    pub special_phases_time_ns: u64,
    pub throttling_time_ns: u64,
    pub latency: LatencyHistogram,
    pub maintenance: MaintenanceStats,
    pub hash_index: HashIndexOpStats,
    pub read_cache: Option<ReadCacheStats>,
    pub io: Option<IoStats>,
}

/// Statistics snapshot for `ColdIndex` (outer chunk-slot operations plus inner `FasterKv`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ColdIndexOpStats {
    pub find_entry_calls: u64,
    pub find_entry_success_count: u64,
    pub find_or_create_entry_calls: u64,
    pub try_update_entry_calls: u64,
    pub try_update_entry_success_count: u64,
    pub update_entry_calls: u64,
    pub store: StoreStats,
}

/// Statistics snapshot for `ColdStore` (cold index + cold data log).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ColdStoreStats {
    pub cold_index: ColdIndexOpStats,
    pub data: StoreStats,
}

/// Statistics snapshot for `F2Kv` (hot store + cold store + session history).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct F2Stats {
    pub hot: StoreStats,
    pub cold: ColdStoreStats,
    pub maintenance: MaintenanceStats,
    /// Cumulative number of session serials evicted from F2 `SessionHistory`
    /// due to `F2Config::max_completed_sessions`.
    pub session_history_evictions: u64,
}
