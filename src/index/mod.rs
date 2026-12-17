//! In-memory lock-free hash index (FASTER `mem_index.h`, `hash_bucket.h`).
//!
//! Each 64-byte bucket holds seven 8-byte entries and an overflow pointer.
//! Entry: `address:48 | tag:14 | reserved:1 | tentative:1`. Lookups only load;
//! publication is one CAS. Emptied overflow buckets are sealed, marked,
//! unlinked during garbage collection, and freed after epoch reclamation.

mod bucket;
pub(crate) mod checkpoint;
mod gc;
mod grow;
mod table;
#[cfg(test)]
mod tests;

pub use bucket::IndexStats;
pub(crate) use bucket::{Entry, Resolve, RetiredBuckets, Slot};
#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
pub(crate) use checkpoint::async_uring::AsyncDirectIndexCheckpoint;
pub(crate) use checkpoint::{CheckpointVerify, IndexBucketFormat, IndexCheckpointSummary};
pub(crate) use grow::{Growth, Route};
pub(crate) use table::{BucketHint, Table};

use crate::common::epoch::LightEpoch;
use crate::types::address::Address;
use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

impl HashIndex {
    /// Allocates a new 2x table without dereferencing `self.table` (safe to call
    /// before claiming `Action::GrowIndex` or entering epoch protection).
    pub(crate) fn try_allocate_grown_table(&self) -> Option<Box<Table>> {
        let cur = self.buckets.load(Ordering::Acquire);
        let next = cur.checked_mul(2)?;
        if next > i32::MAX as u64 {
            return None;
        }
        Table::try_new(next).map(Box::new)
    }

    /// Attaches a pre-allocated `new_table` to the current table after the caller
    /// has exclusively claimed `Action::GrowIndex`. Returns `Err(new_table)` if
    /// the current table's bucket count changed before the claim (ABA guard).
    pub(crate) fn attach_growth(&self, new_table: Box<Table>) -> Result<Growth, Box<Table>> {
        let old = self.table.load(Ordering::Acquire);
        // SAFETY: caller exclusively owns `Action::GrowIndex`, so `old` cannot
        // be replaced or retired until this growth finishes.
        let old_buckets = unsafe { (*old).buckets() };
        if old_buckets.checked_mul(2) != Some(new_table.buckets()) {
            return Err(new_table);
        }
        Ok(Growth {
            old,
            new: Box::into_raw(new_table),
        })
    }

    /// Makes the new table current; the index now owns it.
    pub(crate) fn install(&self, growth: &Growth) {
        // SAFETY: `growth.new` is freshly allocated and exclusively owned here.
        let new_buckets = unsafe { (*growth.new).buckets() };
        self.table.store(growth.new, Ordering::Release);
        self.buckets.store(new_buckets, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn set_buckets_for_test(&self, buckets: u64) {
        self.buckets.store(buckets, Ordering::Release);
    }
}

/// The hash index: the current [`Table`], swapped as a whole by index growth.
/// Tables are retired through epoch actions, so a table reference obtained
/// under epoch protection stays valid until the session next refreshes.
pub struct HashIndex {
    table: std::sync::atomic::AtomicPtr<Table>,
    buckets: AtomicU64,
    bucket_format: IndexBucketFormat,
    pending_reclaim_overflow_buckets: Arc<AtomicU64>,
    reclaimed_overflow_buckets: Arc<AtomicU64>,
    #[cfg(feature = "stats")]
    op_stats: Box<crate::stats::IndexOpCounters>,
}

impl HashIndex {
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn new(buckets: u64) -> Self {
        Self::with_format(buckets, IndexBucketFormat::Hot7PlusOverflow)
    }

    pub(crate) fn with_format(buckets: u64, bucket_format: IndexBucketFormat) -> Self {
        let table = Table::new(buckets);
        let actual_buckets = table.buckets();
        Self {
            table: std::sync::atomic::AtomicPtr::new(Box::into_raw(Box::new(table))),
            buckets: AtomicU64::new(actual_buckets),
            bucket_format,
            pending_reclaim_overflow_buckets: Arc::new(AtomicU64::new(0)),
            reclaimed_overflow_buckets: Arc::new(AtomicU64::new(0)),
            #[cfg(feature = "stats")]
            op_stats: Box::default(),
        }
    }

    #[inline(always)]
    pub(crate) fn table(&self) -> &Table {
        // SAFETY: the pointer always refers to a live table; replaced tables
        // are freed only after every session has refreshed (see `retire`).
        unsafe { &*self.table.load(Ordering::Acquire) }
    }

    #[inline(always)]
    pub fn find(&self, hash: u64) -> Option<Slot<'_>> {
        self.find_for_read::<false>(hash)
    }

    #[inline(always)]
    pub(crate) fn find_for_read<const CHECK_OCCUPIED: bool>(&self, hash: u64) -> Option<Slot<'_>> {
        let table = self.table();
        let slot = if CHECK_OCCUPIED && !table.may_contain(hash) {
            None
        } else {
            table.find(hash)
        };
        #[cfg(feature = "stats")]
        {
            self.op_stats.record_find(slot.is_some());
            slot.map(|s| s.with_stats(&self.op_stats))
        }
        #[cfg(not(feature = "stats"))]
        slot
    }

    #[inline(always)]
    pub fn find_or_create(&self, hash: u64) -> Slot<'_> {
        #[cfg(feature = "stats")]
        {
            self.op_stats.record_find_or_create();
            self.table().find_or_create(hash).with_stats(&self.op_stats)
        }
        #[cfg(not(feature = "stats"))]
        self.table().find_or_create(hash)
    }

    pub fn buckets(&self) -> u64 {
        self.buckets.load(Ordering::Acquire)
    }

    pub fn chunks(&self) -> u64 {
        self.table().chunks()
    }

    /// Number of overflow buckets currently linked into the active table.
    pub fn overflow_bucket_count(&self) -> u64 {
        self.table().overflow_bucket_count()
    }

    /// Point-in-time structural and reclamation counters for this index.
    pub fn stats(&self) -> IndexStats {
        let table = self.table();
        IndexStats {
            primary_buckets: table.buckets(),
            overflow_buckets: table.overflow_bucket_count(),
            pending_reclaim_overflow_buckets: self
                .pending_reclaim_overflow_buckets
                .load(Ordering::Acquire),
            reclaimed_overflow_buckets: self.reclaimed_overflow_buckets.load(Ordering::Acquire),
        }
    }

    #[cfg(feature = "stats")]
    pub fn enable_stats_collection(&self) {
        self.op_stats.set_enabled(true);
    }

    #[cfg(feature = "stats")]
    pub fn disable_stats_collection(&self) {
        self.op_stats.set_enabled(false);
    }

    #[cfg(feature = "stats")]
    pub fn op_stats(&self) -> crate::stats::HashIndexOpStats {
        self.op_stats.snapshot_hash_index()
    }

    #[cfg(feature = "stats")]
    pub fn reset_op_stats(&self) {
        self.op_stats.reset();
    }

    pub(crate) fn garbage_collect_chunk(
        &self,
        chunk: u64,
        begin: Address,
        resolve: Resolve<'_>,
        retired: &mut RetiredBuckets,
    ) {
        self.table()
            .garbage_collect_chunk(chunk, begin, resolve, retired)
    }

    /// Schedules a batch of unlinked overflow buckets for epoch-safe freeing.
    /// Does nothing if `retired` is empty.
    pub(crate) fn retire_buckets(&self, epoch: &LightEpoch, retired: RetiredBuckets) {
        let count = retired.len() as u64;
        if count == 0 {
            return;
        }
        self.pending_reclaim_overflow_buckets
            .fetch_add(count, Ordering::AcqRel);
        let pending = self.pending_reclaim_overflow_buckets.clone();
        let reclaimed = self.reclaimed_overflow_buckets.clone();
        epoch.bump_with_action(move || {
            drop(retired);
            pending.fetch_sub(count, Ordering::AcqRel);
            reclaimed.fetch_add(count, Ordering::AcqRel);
        });
    }

    #[cfg(test)]
    pub(crate) fn write_checkpoint(
        &self,
        ht: &Path,
        ofb: &Path,
        resolve: Resolve<'_>,
    ) -> io::Result<u64> {
        Ok(self
            .write_checkpoint_with_direct(ht, ofb, Some(resolve), false)?
            .ofb_count
            .saturating_sub(1))
    }

    pub(crate) fn write_checkpoint_with_direct(
        &self,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
        direct: bool,
    ) -> io::Result<IndexCheckpointSummary> {
        self.table()
            .write_checkpoint_with_format(ht, ofb, resolve, direct, self.bucket_format)
    }

    #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
    pub(crate) fn start_async_direct_checkpoint(
        &self,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<Option<AsyncDirectIndexCheckpoint>> {
        if self.bucket_format != IndexBucketFormat::Hot7PlusOverflow {
            return Ok(None);
        }
        AsyncDirectIndexCheckpoint::start(self.table(), ht, ofb, resolve)
    }

    /// Loads a checkpoint, first resizing the (empty) table to the
    /// checkpoint's bucket count. Only for recovery, before any session.
    #[cfg(test)]
    pub(crate) fn read_checkpoint(&self, ht: &Path, ofb: &Path) -> io::Result<()> {
        self.read_checkpoint_with_verify(ht, ofb, None)
    }

    pub(crate) fn read_checkpoint_verified(
        &self,
        ht: &Path,
        ofb: &Path,
        verify: &CheckpointVerify<'_>,
    ) -> io::Result<()> {
        self.read_checkpoint_with_verify(ht, ofb, Some(verify))
    }

    fn read_checkpoint_with_verify(
        &self,
        ht: &Path,
        ofb: &Path,
        verify: Option<&CheckpointVerify<'_>>,
    ) -> io::Result<()> {
        let invalid = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
        let file = File::open(ht)?;
        let actual_len = file.metadata()?.len();
        drop(file);
        if actual_len == 0 || !actual_len.is_multiple_of(64) {
            return Err(invalid(
                "index checkpoint ht.dat length is empty or unaligned",
            ));
        }
        let buckets = actual_len / 64;
        if !buckets.is_power_of_two() || buckets > i32::MAX as u64 {
            return Err(invalid("invalid index checkpoint bucket count"));
        }
        if let Some(v) = verify
            && buckets != v.expected_table_size
        {
            return Err(invalid("index checkpoint table size mismatch"));
        }
        if buckets != self.buckets() {
            let table = Table::try_new(buckets).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "index checkpoint table allocation failed",
                )
            })?;
            let actual = table.buckets();
            let fresh = Box::into_raw(Box::new(table));
            let old = self.table.swap(fresh, Ordering::AcqRel);
            self.buckets.store(actual, Ordering::Release);
            // SAFETY: recovery runs before any session, so nothing else
            // references the old table.
            drop(unsafe { Box::from_raw(old) });
        }
        self.table()
            .read_checkpoint_with_verify(ht, ofb, verify, self.bucket_format)
    }
}

impl Drop for HashIndex {
    fn drop(&mut self) {
        // SAFETY: the index owns its current table.
        drop(unsafe { Box::from_raw(*self.table.get_mut()) });
    }
}
