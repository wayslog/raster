//! Crate-internal atomic counter containers for `stats` telemetry.
use super::histogram::{LATENCY_BUCKETS, LatencyHistogram};
use super::snapshots::{
    ColdIndexOpStats, ConditionalInsertStats, HashIndexOpStats, IoStats, MaintenanceStats, OpStats,
    PER_REQ_BUCKETS, ReadCacheStats, StoreStats,
};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StatsOpKind {
    Read,
    Upsert,
    Rmw,
    Delete,
    ConditionalInsert,
}

#[derive(Default)]
pub(crate) struct IoStatsCounters {
    write_count: AtomicU64,
    bytes_written: AtomicU64,
    read_count: AtomicU64,
    bytes_read: AtomicU64,
}

impl IoStatsCounters {
    #[inline]
    pub(crate) fn record_write(&self, bytes: u64) {
        self.write_count.fetch_add(1, Ordering::Relaxed);
        self.bytes_written.fetch_add(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_read(&self, bytes: u64) {
        self.read_count.fetch_add(1, Ordering::Relaxed);
        self.bytes_read.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> IoStats {
        IoStats {
            write_count: self.write_count.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            read_count: self.read_count.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn reset(&self) {
        self.write_count.store(0, Ordering::Relaxed);
        self.bytes_written.store(0, Ordering::Relaxed);
        self.read_count.store(0, Ordering::Relaxed);
        self.bytes_read.store(0, Ordering::Relaxed);
    }
}

pub(crate) struct OpCounters {
    total: AtomicU64,
    sync: AtomicU64,
    pending: AtomicU64,
    iops: AtomicU64,
    per_req_iops: [AtomicU64; PER_REQ_BUCKETS],
    per_req_record_invalidations: [AtomicU64; PER_REQ_BUCKETS],
}

impl Default for OpCounters {
    fn default() -> Self {
        Self {
            total: AtomicU64::new(0),
            sync: AtomicU64::new(0),
            pending: AtomicU64::new(0),
            iops: AtomicU64::new(0),
            per_req_iops: std::array::from_fn(|_| AtomicU64::new(0)),
            per_req_record_invalidations: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

impl OpCounters {
    #[inline]
    pub(crate) fn record_sync(&self, iops: u32, invalidations: u32, track_invalidations: bool) {
        self.total.fetch_add(1, Ordering::Relaxed);
        self.sync.fetch_add(1, Ordering::Relaxed);
        self.record_per_req(iops, invalidations, track_invalidations);
    }

    #[inline]
    pub(crate) fn record_pending_start(&self) {
        self.total.fetch_add(1, Ordering::Relaxed);
        self.pending.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_io(&self) {
        self.iops.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_per_req(&self, iops: u32, invalidations: u32, track_invalidations: bool) {
        let io_bucket = (iops as usize).min(PER_REQ_BUCKETS - 1);
        self.per_req_iops[io_bucket].fetch_add(1, Ordering::Relaxed);
        if track_invalidations {
            let inv_bucket = (invalidations as usize).min(PER_REQ_BUCKETS - 1);
            self.per_req_record_invalidations[inv_bucket].fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn snapshot(&self) -> OpStats {
        OpStats {
            total: self.total.load(Ordering::Relaxed),
            sync: self.sync.load(Ordering::Relaxed),
            pending: self.pending.load(Ordering::Relaxed),
            iops: self.iops.load(Ordering::Relaxed),
            per_req_iops: std::array::from_fn(|i| self.per_req_iops[i].load(Ordering::Relaxed)),
            per_req_record_invalidations: std::array::from_fn(|i| {
                self.per_req_record_invalidations[i].load(Ordering::Relaxed)
            }),
        }
    }

    pub(crate) fn reset(&self) {
        self.total.store(0, Ordering::Relaxed);
        self.sync.store(0, Ordering::Relaxed);
        self.pending.store(0, Ordering::Relaxed);
        self.iops.store(0, Ordering::Relaxed);
        for b in &self.per_req_iops {
            b.store(0, Ordering::Relaxed);
        }
        for b in &self.per_req_record_invalidations {
            b.store(0, Ordering::Relaxed);
        }
    }
}

#[derive(Default)]
pub(crate) struct LatencyHistogramCounters {
    buckets: [AtomicU64; LATENCY_BUCKETS],
}

impl LatencyHistogramCounters {
    #[inline]
    pub(crate) fn record_us(&self, us: u64) {
        let idx = LatencyHistogram::bucket_for_us(us);
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> LatencyHistogram {
        let mut buckets = [0u64; LATENCY_BUCKETS];
        for (dst, src) in buckets.iter_mut().zip(self.buckets.iter()) {
            *dst = src.load(Ordering::Relaxed);
        }
        LatencyHistogram { buckets }
    }

    pub(crate) fn reset(&self) {
        for b in &self.buckets {
            b.store(0, Ordering::Relaxed);
        }
    }
}

#[derive(Default)]
pub(crate) struct MaintenanceStatsCounters {
    checkpoints_started: AtomicU64,
    checkpoints_succeeded: AtomicU64,
    checkpoints_failed: AtomicU64,
    checkpoint_total_us: AtomicU64,
    compactions_completed: AtomicU64,
    compactions_failed: AtomicU64,
    compaction_bytes_reclaimed: AtomicU64,
}

impl MaintenanceStatsCounters {
    #[inline]
    pub(crate) fn record_checkpoint_start(&self) {
        self.checkpoints_started.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_checkpoint_finish(&self, ok: bool, elapsed_us: u64) {
        if ok {
            self.checkpoints_succeeded.fetch_add(1, Ordering::Relaxed);
        } else {
            self.checkpoints_failed.fetch_add(1, Ordering::Relaxed);
        }
        self.checkpoint_total_us
            .fetch_add(elapsed_us, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_compaction_finish(&self, ok: bool, reclaimed_bytes: u64) {
        if ok {
            self.compactions_completed.fetch_add(1, Ordering::Relaxed);
            self.compaction_bytes_reclaimed
                .fetch_add(reclaimed_bytes, Ordering::Relaxed);
        } else {
            self.compactions_failed.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn snapshot(&self) -> MaintenanceStats {
        MaintenanceStats {
            checkpoints_started: self.checkpoints_started.load(Ordering::Relaxed),
            checkpoints_succeeded: self.checkpoints_succeeded.load(Ordering::Relaxed),
            checkpoints_failed: self.checkpoints_failed.load(Ordering::Relaxed),
            checkpoint_total_us: self.checkpoint_total_us.load(Ordering::Relaxed),
            compactions_completed: self.compactions_completed.load(Ordering::Relaxed),
            compactions_failed: self.compactions_failed.load(Ordering::Relaxed),
            compaction_bytes_reclaimed: self.compaction_bytes_reclaimed.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn reset(&self) {
        self.checkpoints_started.store(0, Ordering::Relaxed);
        self.checkpoints_succeeded.store(0, Ordering::Relaxed);
        self.checkpoints_failed.store(0, Ordering::Relaxed);
        self.checkpoint_total_us.store(0, Ordering::Relaxed);
        self.compactions_completed.store(0, Ordering::Relaxed);
        self.compactions_failed.store(0, Ordering::Relaxed);
        self.compaction_bytes_reclaimed.store(0, Ordering::Relaxed);
    }
}

pub(crate) struct StoreStatsCounters {
    collect: AtomicBool,
    pub(crate) reads: OpCounters,
    pub(crate) upserts: OpCounters,
    pub(crate) rmws: OpCounters,
    pub(crate) deletes: OpCounters,
    pub(crate) conditional_inserts: OpCounters,
    pub(crate) ci_copied: AtomicU64,
    pub(crate) refresh_time_ns: AtomicU64,
    pub(crate) special_phases_time_ns: AtomicU64,
    pub(crate) throttling_time_ns: AtomicU64,
    pub(crate) latency: LatencyHistogramCounters,
    pub(crate) maintenance: MaintenanceStatsCounters,
}

impl Default for StoreStatsCounters {
    fn default() -> Self {
        Self {
            collect: AtomicBool::new(true),
            reads: OpCounters::default(),
            upserts: OpCounters::default(),
            rmws: OpCounters::default(),
            deletes: OpCounters::default(),
            conditional_inserts: OpCounters::default(),
            ci_copied: AtomicU64::new(0),
            refresh_time_ns: AtomicU64::new(0),
            special_phases_time_ns: AtomicU64::new(0),
            throttling_time_ns: AtomicU64::new(0),
            latency: LatencyHistogramCounters::default(),
            maintenance: MaintenanceStatsCounters::default(),
        }
    }
}

impl StoreStatsCounters {
    #[inline]
    pub(crate) fn enabled(&self) -> bool {
        self.collect.load(Ordering::Relaxed)
    }

    pub(crate) fn set_enabled(&self, enabled: bool) {
        self.collect.store(enabled, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn op(&self, kind: StatsOpKind) -> &OpCounters {
        match kind {
            StatsOpKind::Read => &self.reads,
            StatsOpKind::Upsert => &self.upserts,
            StatsOpKind::Rmw => &self.rmws,
            StatsOpKind::Delete => &self.deletes,
            StatsOpKind::ConditionalInsert => &self.conditional_inserts,
        }
    }

    #[inline]
    pub(crate) fn record_sync(&self, kind: StatsOpKind, iops: u32, invalidations: u32) {
        self.op(kind)
            .record_sync(iops, invalidations, kind != StatsOpKind::Read);
    }

    #[inline]
    pub(crate) fn record_pending_start(&self, kind: StatsOpKind) {
        self.op(kind).record_pending_start();
    }

    #[inline]
    pub(crate) fn record_io(&self, kind: StatsOpKind) {
        self.op(kind).record_io();
    }

    #[inline]
    pub(crate) fn record_pending_finish(&self, kind: StatsOpKind, iops: u32, invalidations: u32) {
        self.op(kind)
            .record_per_req(iops, invalidations, kind != StatsOpKind::Read);
    }

    #[inline]
    pub(crate) fn record_ci_copied(&self) {
        self.ci_copied.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn time_refresh(&self) -> DurationGuard<'_> {
        DurationGuard::new(self.enabled(), &self.refresh_time_ns)
    }

    #[inline]
    pub(crate) fn time_special_phases(&self) -> DurationGuard<'_> {
        DurationGuard::new(self.enabled(), &self.special_phases_time_ns)
    }

    #[inline]
    pub(crate) fn time_throttling(&self) -> DurationGuard<'_> {
        DurationGuard::new(self.enabled(), &self.throttling_time_ns)
    }

    pub(crate) fn snapshot(
        &self,
        hash_index: HashIndexOpStats,
        read_cache: Option<ReadCacheStats>,
        io: Option<IoStats>,
    ) -> StoreStats {
        StoreStats {
            reads: self.reads.snapshot(),
            upserts: self.upserts.snapshot(),
            rmws: self.rmws.snapshot(),
            deletes: self.deletes.snapshot(),
            conditional_inserts: ConditionalInsertStats {
                op: self.conditional_inserts.snapshot(),
                copied: self.ci_copied.load(Ordering::Relaxed),
            },
            refresh_time_ns: self.refresh_time_ns.load(Ordering::Relaxed),
            special_phases_time_ns: self.special_phases_time_ns.load(Ordering::Relaxed),
            throttling_time_ns: self.throttling_time_ns.load(Ordering::Relaxed),
            latency: self.latency.snapshot(),
            maintenance: self.maintenance.snapshot(),
            hash_index,
            read_cache,
            io,
        }
    }

    pub(crate) fn reset(&self) {
        self.reads.reset();
        self.upserts.reset();
        self.rmws.reset();
        self.deletes.reset();
        self.conditional_inserts.reset();
        self.ci_copied.store(0, Ordering::Relaxed);
        self.refresh_time_ns.store(0, Ordering::Relaxed);
        self.special_phases_time_ns.store(0, Ordering::Relaxed);
        self.throttling_time_ns.store(0, Ordering::Relaxed);
        self.latency.reset();
        self.maintenance.reset();
    }
}

/// Panic-safe RAII duration recorder. Skips `Instant::now()` when disabled.
pub(crate) struct DurationGuard<'a> {
    start: Option<Instant>,
    target: &'a AtomicU64,
}

impl<'a> DurationGuard<'a> {
    #[inline]
    fn new(enabled: bool, target: &'a AtomicU64) -> Self {
        Self {
            start: enabled.then(Instant::now),
            target,
        }
    }
}

impl Drop for DurationGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if let Some(start) = self.start {
            let elapsed = start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            self.target.fetch_add(elapsed, Ordering::Relaxed);
        }
    }
}

/// Unified index operation counters shared by `HashIndex` and `ColdIndex`.
pub(crate) struct IndexOpCounters {
    collect: AtomicBool,
    find_entry_calls: AtomicU64,
    find_entry_success_count: AtomicU64,
    find_or_create_entry_calls: AtomicU64,
    try_update_entry_calls: AtomicU64,
    try_update_entry_success_count: AtomicU64,
    update_entry_calls: AtomicU64,
}

impl Default for IndexOpCounters {
    fn default() -> Self {
        Self {
            collect: AtomicBool::new(true),
            find_entry_calls: AtomicU64::new(0),
            find_entry_success_count: AtomicU64::new(0),
            find_or_create_entry_calls: AtomicU64::new(0),
            try_update_entry_calls: AtomicU64::new(0),
            try_update_entry_success_count: AtomicU64::new(0),
            update_entry_calls: AtomicU64::new(0),
        }
    }
}

impl IndexOpCounters {
    #[inline]
    pub(crate) fn enabled(&self) -> bool {
        self.collect.load(Ordering::Relaxed)
    }

    pub(crate) fn set_enabled(&self, enabled: bool) {
        self.collect.store(enabled, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_find(&self, found: bool) {
        if self.enabled() {
            self.record_find_call();
            if found {
                self.record_find_success();
            }
        }
    }

    #[inline]
    pub(crate) fn record_find_call(&self) {
        self.find_entry_calls.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_find_success(&self) {
        self.find_entry_success_count
            .fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_find_or_create(&self) {
        if self.enabled() {
            self.record_find_or_create_unchecked();
        }
    }

    #[inline]
    pub(crate) fn record_find_or_create_unchecked(&self) {
        self.find_or_create_entry_calls
            .fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_try_update(&self, ok: bool) {
        if self.enabled() {
            self.record_try_update_call();
            if ok {
                self.record_try_update_success();
            }
        }
    }

    #[inline]
    pub(crate) fn record_try_update_call(&self) {
        self.try_update_entry_calls.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_try_update_success(&self) {
        self.try_update_entry_success_count
            .fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_update(&self) {
        if self.enabled() {
            self.record_update_unchecked();
        }
    }

    #[inline]
    pub(crate) fn record_update_unchecked(&self) {
        self.update_entry_calls.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot_hash_index(&self) -> HashIndexOpStats {
        HashIndexOpStats {
            find_entry_calls: self.find_entry_calls.load(Ordering::Relaxed),
            find_entry_success_count: self.find_entry_success_count.load(Ordering::Relaxed),
            find_or_create_entry_calls: self.find_or_create_entry_calls.load(Ordering::Relaxed),
            try_update_entry_calls: self.try_update_entry_calls.load(Ordering::Relaxed),
            try_update_entry_success_count: self
                .try_update_entry_success_count
                .load(Ordering::Relaxed),
            update_entry_calls: self.update_entry_calls.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn snapshot_cold_index(&self, store: StoreStats) -> ColdIndexOpStats {
        ColdIndexOpStats {
            find_entry_calls: self.find_entry_calls.load(Ordering::Relaxed),
            find_entry_success_count: self.find_entry_success_count.load(Ordering::Relaxed),
            find_or_create_entry_calls: self.find_or_create_entry_calls.load(Ordering::Relaxed),
            try_update_entry_calls: self.try_update_entry_calls.load(Ordering::Relaxed),
            try_update_entry_success_count: self
                .try_update_entry_success_count
                .load(Ordering::Relaxed),
            update_entry_calls: self.update_entry_calls.load(Ordering::Relaxed),
            store,
        }
    }

    pub(crate) fn reset(&self) {
        self.find_entry_calls.store(0, Ordering::Relaxed);
        self.find_entry_success_count.store(0, Ordering::Relaxed);
        self.find_or_create_entry_calls.store(0, Ordering::Relaxed);
        self.try_update_entry_calls.store(0, Ordering::Relaxed);
        self.try_update_entry_success_count
            .store(0, Ordering::Relaxed);
        self.update_entry_calls.store(0, Ordering::Relaxed);
    }
}

pub(crate) struct ReadCacheStatsCounters {
    collect: AtomicBool,
    read_calls: AtomicU64,
    read_success_count: AtomicU64,
    read_copy_to_tail_calls: AtomicU64,
    read_copy_to_tail_success_count: AtomicU64,
    try_insert_calls: AtomicU64,
    try_insert_success_count: AtomicU64,
    evicted_records_count: AtomicU64,
    evicted_records_invalid: AtomicU64,
}

impl Default for ReadCacheStatsCounters {
    fn default() -> Self {
        Self {
            collect: AtomicBool::new(true),
            read_calls: AtomicU64::new(0),
            read_success_count: AtomicU64::new(0),
            read_copy_to_tail_calls: AtomicU64::new(0),
            read_copy_to_tail_success_count: AtomicU64::new(0),
            try_insert_calls: AtomicU64::new(0),
            try_insert_success_count: AtomicU64::new(0),
            evicted_records_count: AtomicU64::new(0),
            evicted_records_invalid: AtomicU64::new(0),
        }
    }
}

impl ReadCacheStatsCounters {
    #[inline]
    pub(crate) fn enabled(&self) -> bool {
        self.collect.load(Ordering::Relaxed)
    }

    pub(crate) fn set_enabled(&self, enabled: bool) {
        self.collect.store(enabled, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn record_read(&self, hit: bool) {
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        if hit {
            self.read_success_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn record_copy_to_tail(&self, ok: bool) {
        self.read_copy_to_tail_calls.fetch_add(1, Ordering::Relaxed);
        if ok {
            self.read_copy_to_tail_success_count
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn record_try_insert(&self, ok: bool) {
        if self.enabled() {
            self.try_insert_calls.fetch_add(1, Ordering::Relaxed);
            if ok {
                self.try_insert_success_count
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    #[inline]
    pub(crate) fn record_evicted(&self, invalid: bool) {
        if self.enabled() {
            self.evicted_records_count.fetch_add(1, Ordering::Relaxed);
            if invalid {
                self.evicted_records_invalid.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn snapshot(&self) -> ReadCacheStats {
        ReadCacheStats {
            read_calls: self.read_calls.load(Ordering::Relaxed),
            read_success_count: self.read_success_count.load(Ordering::Relaxed),
            read_copy_to_tail_calls: self.read_copy_to_tail_calls.load(Ordering::Relaxed),
            read_copy_to_tail_success_count: self
                .read_copy_to_tail_success_count
                .load(Ordering::Relaxed),
            try_insert_calls: self.try_insert_calls.load(Ordering::Relaxed),
            try_insert_success_count: self.try_insert_success_count.load(Ordering::Relaxed),
            evicted_records_count: self.evicted_records_count.load(Ordering::Relaxed),
            evicted_records_invalid: self.evicted_records_invalid.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn reset(&self) {
        self.read_calls.store(0, Ordering::Relaxed);
        self.read_success_count.store(0, Ordering::Relaxed);
        self.read_copy_to_tail_calls.store(0, Ordering::Relaxed);
        self.read_copy_to_tail_success_count
            .store(0, Ordering::Relaxed);
        self.try_insert_calls.store(0, Ordering::Relaxed);
        self.try_insert_success_count.store(0, Ordering::Relaxed);
        self.evicted_records_count.store(0, Ordering::Relaxed);
        self.evicted_records_invalid.store(0, Ordering::Relaxed);
    }
}

/// Single-threaded per-operation tracker for logical `ColdStoreSession` operations
/// (reads, upserts, RMWs, deletes, and conditional inserts).
pub(crate) struct ColdOpTracker {
    kind: StatsOpKind,
    iops: Cell<u32>,
    invalidations: Cell<u32>,
    pending_started: Cell<bool>,
    finalized: Cell<bool>,
}

impl ColdOpTracker {
    pub(crate) fn new(kind: StatsOpKind) -> Self {
        Self {
            kind,
            iops: Cell::new(0),
            invalidations: Cell::new(0),
            pending_started: Cell::new(false),
            finalized: Cell::new(false),
        }
    }

    #[inline]
    pub(crate) fn record_io(&self, store_stats: &StoreStatsCounters) {
        self.iops.set(self.iops.get().saturating_add(1));
        store_stats.record_io(self.kind);
    }

    #[inline]
    pub(crate) fn record_invalidation(&self) {
        self.invalidations
            .set(self.invalidations.get().saturating_add(1));
    }

    #[inline]
    pub(crate) fn mark_pending(&self, store_stats: &StoreStatsCounters) {
        if !self.pending_started.replace(true) {
            store_stats.record_pending_start(self.kind);
        }
    }

    #[inline]
    pub(crate) fn finish(&self, store_stats: &StoreStatsCounters, copied: bool) {
        if self.finalized.replace(true) {
            return;
        }
        let iops = self.iops.get();
        let inv = self.invalidations.get();
        if self.pending_started.get() {
            store_stats.record_pending_finish(self.kind, iops, inv);
        } else {
            store_stats.record_sync(self.kind, iops, inv);
        }
        if copied && self.kind == StatsOpKind::ConditionalInsert {
            store_stats.record_ci_copied();
        }
    }
}
