//! Chunked lock-free index garbage collection and Harris-style overflow bucket
//! retirement (`RetiredBuckets`).

use super::bucket::{
    Bucket, Entry, MARKED, RETIRED_SLOT, Resolve, RetiredBuckets, is_marked, strip_mark,
};
use super::table::Table;
use crate::types::address::Address;
use std::ptr;
use std::sync::atomic::Ordering;

#[cfg(test)]
mod tests;

/// Buckets per garbage-collection or growth chunk (FASTER `kHashTableChunkSize`).
pub const CHUNK_BUCKETS: u64 = 16_384;

enum RetireOutcome {
    Kept(*mut Bucket),
    UnlinkedFast(*mut Bucket),
    UnlinkedAfterRestart,
}

impl Table {
    /// Number of chunks a whole-table pass is split into.
    pub fn chunks(&self) -> u64 {
        self.buckets().div_ceil(CHUNK_BUCKETS)
    }

    /// Finds the earliest published entry below `limit`.
    #[cfg(test)]
    pub(crate) fn oldest_entry(&self, mut limit: Address) -> Address {
        for bucket in &self.buckets {
            let mut current = Some(bucket);
            while let Some(bucket) = current {
                for word in &bucket.entries {
                    let entry = Entry(word.load(Ordering::Acquire));
                    if !entry.unused() && !entry.tentative() && entry.address() != Address::INVALID
                    {
                        limit = limit.min(entry.address());
                    }
                }
                current = Self::next(bucket);
            }
        }
        limit
    }

    /// Clears expired entries in `bucket`; returns `true` if all slots are
    /// currently unused (`0`) after the pass.
    fn gc_bucket_entries(bucket: &Bucket, begin: Address, resolve: Resolve<'_>) -> bool {
        let mut all_empty = true;
        for atomic in &bucket.entries {
            let raw = atomic.load(Ordering::Acquire);
            if raw == 0 {
                continue;
            }
            let entry = Entry(raw);
            if !entry.tentative() {
                let mut address = entry.address();
                if address.in_read_cache() {
                    address = resolve(address);
                }
                if address != Address::INVALID && address < begin {
                    match atomic.compare_exchange(raw, 0, Ordering::AcqRel, Ordering::Acquire) {
                        Ok(_) | Err(0) => continue,
                        Err(_) => {}
                    }
                }
            }
            all_empty = false;
        }
        all_empty
    }

    fn try_retire_overflow_bucket(
        &self,
        primary: &Bucket,
        prev: &Bucket,
        curr_ptr: *mut Bucket,
        retired: &mut RetiredBuckets,
    ) -> RetireOutcome {
        let next_ptr = {
            // SAFETY: `curr_ptr` is non-null, unmarked, and protected by the
            // caller's epoch; this borrow ends before `curr_ptr` is retired.
            let curr = unsafe { &*curr_ptr };
            let mut sealed = 0usize;
            for (i, atomic) in curr.entries.iter().enumerate() {
                if atomic
                    .compare_exchange(0, RETIRED_SLOT, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    sealed = i + 1;
                } else {
                    for atomic in &curr.entries[..sealed] {
                        atomic.store(0, Ordering::Release);
                    }
                    return RetireOutcome::Kept(strip_mark(curr.overflow.load(Ordering::Acquire)));
                }
            }
            // All 7 slots are sealed; logically delete by marking `curr.overflow`.
            loop {
                let raw = curr.overflow.load(Ordering::Acquire);
                debug_assert!(!is_marked(raw), "slot-0 seal grants exclusive GC ownership");
                let marked = raw.map_addr(|addr| addr | MARKED);
                if curr
                    .overflow
                    .compare_exchange_weak(raw, marked, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    break raw;
                }
            }
        };
        let unlinked_fast = prev
            .overflow
            .compare_exchange(curr_ptr, next_ptr, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        if !unlinked_fast {
            Self::help_unlink(primary);
        }
        self.overflow_buckets.fetch_sub(1, Ordering::AcqRel);
        retired.push(curr_ptr);
        if unlinked_fast {
            RetireOutcome::UnlinkedFast(next_ptr)
        } else {
            RetireOutcome::UnlinkedAfterRestart
        }
    }

    /// Clears entries of chunk `chunk` that point below `begin` (FASTER
    /// `GarbageCollect`) and unlinks emptied overflow buckets into `retired`
    /// for epoch-safe reclamation. An entry a writer replaced meanwhile is
    /// left alone; entries being created or still tentative are skipped.
    /// `resolve` maps a read-cache address to the log address behind it.
    pub(crate) fn garbage_collect_chunk(
        &self,
        chunk: u64,
        begin: Address,
        resolve: Resolve<'_>,
        retired: &mut RetiredBuckets,
    ) {
        let start = (chunk * CHUNK_BUCKETS) as usize;
        let end = (start + CHUNK_BUCKETS as usize).min(self.buckets.len());
        for primary in &self.buckets[start..end] {
            let _ = Self::gc_bucket_entries(primary, begin, resolve);
            let mut prev = primary;
            let mut curr_ptr = strip_mark(prev.overflow.load(Ordering::Acquire));
            while !curr_ptr.is_null() {
                let (all_empty, next_if_kept) = {
                    // SAFETY: `curr_ptr` was loaded directly from
                    // `AtomicPtr<Bucket>` (preserving original `Box::into_raw`
                    // provenance) and stays allocated under epoch protection.
                    let curr = unsafe { &*curr_ptr };
                    let all_empty = Self::gc_bucket_entries(curr, begin, resolve);
                    let next_if_kept = if all_empty {
                        ptr::null_mut()
                    } else {
                        strip_mark(curr.overflow.load(Ordering::Acquire))
                    };
                    (all_empty, next_if_kept)
                };
                if !all_empty {
                    // SAFETY: `curr_ptr` remains linked and epoch-protected.
                    prev = unsafe { &*curr_ptr };
                    curr_ptr = next_if_kept;
                    continue;
                }
                match self.try_retire_overflow_bucket(primary, prev, curr_ptr, retired) {
                    RetireOutcome::Kept(next_ptr) => {
                        // SAFETY: retirement aborted; `curr_ptr` stays
                        // epoch-protected even if another GC thread unlinks it.
                        prev = unsafe { &*curr_ptr };
                        curr_ptr = next_ptr;
                    }
                    RetireOutcome::UnlinkedFast(next_ptr) => {
                        curr_ptr = next_ptr;
                    }
                    RetireOutcome::UnlinkedAfterRestart => {
                        prev = primary;
                        curr_ptr = strip_mark(primary.overflow.load(Ordering::Acquire));
                    }
                }
            }
        }
    }
}
