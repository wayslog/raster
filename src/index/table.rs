//! Lock-free primary/overflow bucket table and Dekker-synchronized
//! `find` / `find_or_create` operations.

use super::bucket::{
    Bucket, Entry, RETIRED_SLOT, Slot, TAG_MASK, TAG_SHIFT, is_marked, strip_mark,
};
use crate::types::address::Address;
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};

pub struct Table {
    pub(super) buckets: Box<[Bucket]>,
    pub(super) mask: u64,
    // Each bit covers buckets with the same low six index bits. Only
    // exclusive checkpoint loading can clear bits. Growth starts dense.
    pub(super) occupied: AtomicU64,
    pub(super) overflow_buckets: AtomicU64,
}

/// Only the primary bucket array is needed for a read hint. Never
/// follow an overflow link before entering the index epoch.
#[derive(Clone, Copy)]
pub(crate) struct BucketHint {
    base: *const Bucket,
    // A snapshot may become stale. It only selects a prefetch address.
    occupied: u64,
    mask: u64,
}

impl BucketHint {
    #[inline(always)]
    pub(crate) fn may_contain(self, hash: u64) -> bool {
        self.occupied & (1 << (hash & self.mask & 63)) != 0
    }

    #[inline(always)]
    pub(crate) fn prefetch(self, hash: u64) {
        crate::common::prefetch_read(self.base.wrapping_add((hash & self.mask) as usize).cast());
    }
}

impl Table {
    pub(crate) fn read_hint(&self) -> BucketHint {
        BucketHint {
            base: self.buckets.as_ptr(),
            occupied: self.occupied.load(Ordering::Relaxed),
            mask: self.mask,
        }
    }

    /// Histogram of occupied, non-tentative entries per primary bucket,
    /// including its overflow chain. Callers protect the table's epoch.
    pub(crate) fn distribution(&self) -> std::collections::BTreeMap<usize, usize> {
        let mut histogram = std::collections::BTreeMap::new();
        for primary in &self.buckets {
            let mut bucket = primary;
            let mut count = 0;
            loop {
                count += bucket
                    .entries
                    .iter()
                    .filter(|entry| {
                        let entry = Entry(entry.load(Ordering::Acquire));
                        !entry.unused() && !entry.tentative() && entry.address() != Address::INVALID
                    })
                    .count();
                match Self::next(bucket) {
                    Some(next) => bucket = next,
                    None => break,
                }
            }
            *histogram.entry(count).or_insert(0) += 1;
        }
        histogram
    }
    pub fn new(buckets: u64) -> Self {
        Self::try_new(buckets).expect("hash index table allocation failed")
    }

    /// Fallibly allocates a hash table of `buckets.max(1).next_power_of_two()`
    /// buckets, returning `None` if the bucket count exceeds `i32::MAX` or the
    /// backing vector reservation fails.
    pub(crate) fn try_new(buckets: u64) -> Option<Self> {
        let len = buckets.max(1).checked_next_power_of_two()?;
        if len > i32::MAX as u64 {
            return None;
        }
        let count = usize::try_from(len).ok()?;
        let mut storage = Vec::new();
        storage.try_reserve_exact(count).ok()?;
        storage.resize_with(count, Bucket::default);
        Some(Self {
            buckets: storage.into_boxed_slice(),
            mask: len - 1,
            occupied: AtomicU64::new(u64::MAX),
            overflow_buckets: AtomicU64::new(0),
        })
    }

    /// Number of overflow buckets currently linked into this table.
    #[inline]
    pub fn overflow_bucket_count(&self) -> u64 {
        self.overflow_buckets.load(Ordering::Acquire)
    }

    #[inline(always)]
    fn locate(&self, hash: u64) -> (&Bucket, u64) {
        let bucket = &self.buckets[(hash & Address::MAX.control() & self.mask) as usize];
        (bucket, (hash >> TAG_SHIFT) & TAG_MASK)
    }

    #[inline(always)]
    fn decode_next<'a>(raw: *mut Bucket) -> Option<&'a Bucket> {
        if raw.is_null() {
            return None;
        }
        // SAFETY: non-null overflow pointers either point to a live heap
        // `Bucket` protected by the caller's epoch (possibly with bit 0
        // marked) or are `null | MARKED` (which unmasks to null).
        unsafe { strip_mark(raw).as_ref() }
    }

    #[inline(always)]
    pub(super) fn next(bucket: &Bucket) -> Option<&Bucket> {
        Self::decode_next(bucket.overflow.load(Ordering::Acquire))
    }

    #[inline(always)]
    pub(super) fn may_contain(&self, hash: u64) -> bool {
        self.occupied.load(Ordering::Acquire) & (1 << (hash & self.mask & 63)) != 0
    }

    /// Finds the non-tentative entry for `hash`'s tag.
    #[inline(always)]
    pub fn find(&self, hash: u64) -> Option<Slot<'_>> {
        let (mut bucket, tag) = self.locate(hash);
        loop {
            for atomic in &bucket.entries {
                let entry = Entry(atomic.load(Ordering::Acquire));
                if !entry.unused() && entry.tag() == tag && !entry.tentative() {
                    return Some(Slot::new(atomic, entry));
                }
            }
            bucket = Self::next(bucket)?;
        }
    }

    /// Finds the entry for `hash`'s tag, creating one with an invalid address
    /// if absent. Uses tentative insertion so a tag appears at most once.
    #[inline(always)]
    pub fn find_or_create(&self, hash: u64) -> Slot<'_> {
        let (head, tag) = self.locate(hash);
        'outer: loop {
            let mut free: Option<&AtomicU64> = None;
            let mut bucket = head;
            loop {
                for atomic in &bucket.entries {
                    let entry = Entry(atomic.load(Ordering::Acquire));
                    if entry.unused() {
                        free.get_or_insert(atomic);
                    } else if entry.tag() == tag && !entry.tentative() {
                        return Slot::new(atomic, entry);
                    }
                }
                let raw = bucket.overflow.load(Ordering::Acquire);
                if let Some(next) = Self::decode_next(raw) {
                    bucket = next;
                } else if free.is_some() {
                    break;
                } else if is_marked(raw) {
                    Self::help_unlink(head);
                    continue 'outer;
                } else if let Some(next) = self.append_bucket(bucket) {
                    bucket = next;
                } else {
                    Self::help_unlink(head);
                    continue 'outer;
                }
            }
            let free = free.expect("a free slot was found or appended");
            let tentative = Entry::new(Address::INVALID, tag, true);
            // SeqCst pairs with `has_conflict` loads (Dekker protocol) so two
            // concurrent creators for the same tag cannot both miss each other.
            if free
                .compare_exchange(0, tentative.0, Ordering::SeqCst, Ordering::Acquire)
                .is_err()
            {
                continue;
            }
            if self.has_conflict(head, tag, free) {
                free.store(0, Ordering::Release);
                continue;
            }
            // Publish the stripe before making the tentative slot visible.
            // Acquire load synchronizes with any peer writer that set `bit`
            // earlier so downstream readers see `bit` transitively on ARM64.
            let bit = 1 << (hash & self.mask & 63);
            if self.occupied.load(Ordering::Acquire) & bit == 0 {
                self.occupied.fetch_or(bit, Ordering::Release);
            }
            let entry = Entry::new(Address::INVALID, tag, false);
            free.store(entry.0, Ordering::Release);
            return Slot::new(free, entry);
        }
    }

    fn has_conflict(&self, mut bucket: &Bucket, tag: u64, own: &AtomicU64) -> bool {
        loop {
            for atomic in &bucket.entries {
                let entry = Entry(atomic.load(Ordering::SeqCst));
                if !ptr::eq(atomic, own)
                    && !entry.unused()
                    && entry.tag() == tag
                    && entry.0 != RETIRED_SLOT
                {
                    return true;
                }
            }
            match Self::decode_next(bucket.overflow.load(Ordering::SeqCst)) {
                Some(next) => bucket = next,
                None => return false,
            }
        }
    }

    /// Appends a new overflow bucket onto `bucket`, returning `None` if
    /// `bucket` was concurrently marked for GC unlinking.
    pub(super) fn append_bucket(&self, bucket: &Bucket) -> Option<&Bucket> {
        let fresh = Box::into_raw(Box::default());
        // Increment before publishing so a concurrent GC unlink can never
        // observe and subtract this bucket before our increment is visible.
        self.overflow_buckets.fetch_add(1, Ordering::AcqRel);
        match bucket.overflow.compare_exchange(
            ptr::null_mut(),
            fresh,
            Ordering::SeqCst,
            Ordering::Acquire,
        ) {
            // SAFETY: just published; owned by the table from now on.
            Ok(_) => Some(unsafe { &*fresh }),
            Err(winner) => {
                self.overflow_buckets.fetch_sub(1, Ordering::AcqRel);
                // SAFETY: `fresh` was never published.
                drop(unsafe { Box::from_raw(fresh) });
                if is_marked(winner) {
                    None
                } else {
                    // SAFETY: published overflow bucket stays allocated under
                    // the caller's epoch protection.
                    Some(unsafe { &*winner })
                }
            }
        }
    }

    /// Harris-style physical snipping of any marked overflow buckets reachable
    /// from primary bucket `head`. Never retires buckets; retirement remains
    /// uniquely owned by the GC thread that sealed each bucket's slot 0.
    #[cold]
    pub(super) fn help_unlink(head: &Bucket) {
        'restart: loop {
            let mut prev = head;
            let mut curr_raw = prev.overflow.load(Ordering::Acquire);
            while !curr_raw.is_null() {
                if is_marked(curr_raw) {
                    continue 'restart;
                }
                // SAFETY: `curr_raw` is non-null, unmarked, and protected by
                // the caller's epoch.
                let next_raw = unsafe { (*curr_raw).overflow.load(Ordering::Acquire) };
                if is_marked(next_raw) {
                    let next = strip_mark(next_raw);
                    match prev.overflow.compare_exchange(
                        curr_raw,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => curr_raw = next,
                        Err(_) => continue 'restart,
                    }
                } else {
                    // SAFETY: `curr_raw` is non-null, unmarked, and protected
                    // by the caller's epoch.
                    prev = unsafe { &*curr_raw };
                    curr_raw = next_raw;
                }
            }
            return;
        }
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        for bucket in self.buckets.iter() {
            let mut next = strip_mark(bucket.overflow.load(Ordering::Acquire));
            while !next.is_null() {
                // SAFETY: each linked overflow bucket was leaked from a Box
                // exactly once and is still owned by this table; retired
                // buckets were unlinked before being queued for epoch drop.
                let owned = unsafe { Box::from_raw(next) };
                next = strip_mark(owned.overflow.load(Ordering::Acquire));
            }
        }
    }
}
