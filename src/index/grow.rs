//! Lock-free 2x hash-table growth (`Route`, `Table::split_chunk`, `Growth`).

use super::bucket::{Bucket, Entry, Resolve, resolved};
use super::gc::CHUNK_BUCKETS;
use super::table::Table;
use crate::types::address::Address;
use std::sync::atomic::Ordering;

/// Where an entry goes when a bucket is split into a table twice the size.
pub(crate) enum Route {
    /// The record is not in memory, so its key is unknown: keep the entry in
    /// both new buckets.
    Both,
    /// The chain head belongs to the upper (`true`) or lower new bucket;
    /// `other` is the newest record of the chain for the other bucket.
    Side { upper: bool, other: Option<Address> },
}

impl Table {
    /// Splits chunk `chunk` of this table into `new`, which has twice as many
    /// buckets (FASTER `Grow`). No operation may use either table meanwhile.
    /// Read-cache entries are replaced by the log address behind them.
    pub(crate) fn split_chunk(
        &self,
        new: &Table,
        chunk: u64,
        route: &dyn Fn(Address) -> Route,
        resolve: Resolve<'_>,
    ) {
        let old_len = self.buckets.len();
        let start = (chunk * CHUNK_BUCKETS) as usize;
        let end = (start + CHUNK_BUCKETS as usize).min(old_len);
        for index in start..end {
            let (lower, upper) = (&new.buckets[index], &new.buckets[index + old_len]);
            let mut current = Some(&self.buckets[index]);
            while let Some(bucket) = current {
                for atomic in &bucket.entries {
                    let entry = Entry(atomic.load(Ordering::Acquire));
                    if entry.unused() || entry.tentative() {
                        continue;
                    }
                    let entry = resolved(entry, resolve);
                    if entry.unused() || entry.address() == Address::INVALID {
                        continue;
                    }
                    match route(entry.address()) {
                        Route::Both => {
                            new.add_entry(lower, entry);
                            new.add_entry(upper, entry);
                        }
                        Route::Side {
                            upper: is_upper,
                            other,
                        } => {
                            let (own, opposite) = if is_upper {
                                (upper, lower)
                            } else {
                                (lower, upper)
                            };
                            new.add_entry(own, entry);
                            if let Some(address) = other {
                                new.add_entry(opposite, Entry::new(address, entry.tag(), false));
                            }
                        }
                    }
                }
                current = Self::next(bucket);
            }
        }
    }

    /// Stores `entry` in the first free slot of `bucket`'s chain. Each new
    /// bucket has a single writer during a split.
    fn add_entry<'a>(&'a self, mut bucket: &'a Bucket, entry: Entry) {
        loop {
            for atomic in &bucket.entries {
                if atomic.load(Ordering::Relaxed) == 0 {
                    atomic.store(entry.0, Ordering::Release);
                    return;
                }
            }
            bucket = match Self::next(bucket) {
                Some(next) => next,
                None => self
                    .append_bucket(bucket)
                    .expect("table growth runs without concurrent GC"),
            };
        }
    }
}

/// A table being grown into one twice its size.
pub(crate) struct Growth {
    pub(super) old: *mut Table,
    pub(super) new: *mut Table,
}

// SAFETY: both tables are heap allocations owned by the index; access is
// coordinated by the GrowIndex state machine.
unsafe impl Send for Growth {}
// SAFETY: see above.
unsafe impl Sync for Growth {}

impl Growth {
    pub(crate) fn old(&self) -> &Table {
        // SAFETY: freed only by `retire_old`, which consumes the growth.
        unsafe { &*self.old }
    }
    pub(crate) fn grown(&self) -> &Table {
        // SAFETY: owned by the index once installed.
        unsafe { &*self.new }
    }
    /// Frees the replaced table.
    ///
    /// # Safety
    /// No session may still reference the old table.
    pub(crate) unsafe fn retire_old(self) {
        // SAFETY: guaranteed by the caller.
        drop(unsafe { Box::from_raw(self.old) });
    }
}
