//! Hash-index bucket entries, 64-byte cache-line buckets, overflow bucket
//! retirement lists, structural `IndexStats`, and CAS `Slot` handles.

use super::table::Table;
use crate::types::address::Address;
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering};

pub(super) const ENTRIES: usize = 7;
pub(super) const TAG_SHIFT: u32 = 48;
pub(super) const TAG_MASK: u64 = (1 << 14) - 1;
pub(super) const RESERVED_BIT: u64 = 1 << 62;
pub(super) const TENTATIVE: u64 = 1 << 63;
/// Sentinel written into every empty slot of an overflow bucket being retired
/// so concurrent `find_or_create` cannot claim it via `CAS(0 -> tentative)`.
/// Uses reserved bit 62 alongside `TENTATIVE` so `unused()` is false,
/// `tentative()` is true, and it never equals any valid `Entry`.
pub(super) const RETIRED_SLOT: u64 = TENTATIVE | RESERVED_BIT;
/// Low-bit mark on 64-byte-aligned `Bucket::overflow` pointers indicating that
/// the owning overflow bucket is logically deleted (no further appends).
pub(super) const MARKED: usize = 1;

#[inline(always)]
pub(super) fn is_marked(ptr: *mut Bucket) -> bool {
    ptr.addr() & MARKED != 0
}

#[inline(always)]
pub(super) fn strip_mark(ptr: *mut Bucket) -> *mut Bucket {
    ptr.map_addr(|addr| addr & !MARKED)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry(pub(super) u64);

impl Entry {
    #[inline(always)]
    pub(super) fn new(address: Address, tag: u64, tentative: bool) -> Self {
        Self(address.control() | (tag << TAG_SHIFT) | if tentative { TENTATIVE } else { 0 })
    }
    #[inline(always)]
    pub fn address(self) -> Address {
        Address::from_control(self.0)
    }
    #[inline(always)]
    pub(super) fn tag(self) -> u64 {
        (self.0 >> TAG_SHIFT) & TAG_MASK
    }
    #[inline(always)]
    pub(super) fn tentative(self) -> bool {
        self.0 & TENTATIVE != 0
    }
    #[inline(always)]
    pub(super) fn unused(self) -> bool {
        self.0 == 0
    }
}

#[repr(C, align(64))]
#[derive(Default)]
pub(super) struct Bucket {
    pub(super) entries: [AtomicU64; ENTRIES],
    pub(super) overflow: AtomicPtr<Bucket>,
}

/// Overflow buckets unlinked during GC that must be freed only after every
/// session has moved past the epoch in which they were unlinked.
#[must_use = "retired overflow buckets must be freed via epoch reclamation"]
#[derive(Default)]
pub(crate) struct RetiredBuckets(Vec<*mut Bucket>);

// SAFETY: each pointer came from `Box::into_raw` and is uniquely owned here
// after physical unlink from the table.
unsafe impl Send for RetiredBuckets {}

impl RetiredBuckets {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    #[inline]
    pub(super) fn push(&mut self, bucket: *mut Bucket) {
        self.0.push(bucket);
    }
}

impl Drop for RetiredBuckets {
    fn drop(&mut self) {
        for ptr in self.0.drain(..) {
            // SAFETY: each pointer came from `Box::into_raw` and is uniquely
            // owned by this `RetiredBuckets`.
            drop(unsafe { Box::from_raw(ptr) });
        }
    }
}

/// Point-in-time structural and reclamation counters for a hash index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexStats {
    /// Number of primary hash buckets.
    pub primary_buckets: u64,
    /// Number of overflow buckets currently linked into the table.
    pub overflow_buckets: u64,
    /// Number of unlinked overflow buckets awaiting epoch reclamation.
    pub pending_reclaim_overflow_buckets: u64,
    /// Cumulative number of overflow buckets freed by epoch reclamation.
    pub reclaimed_overflow_buckets: u64,
}

/// A located index slot and the entry value observed in it.
///
/// The underlying bucket remains valid while the caller retains the epoch
/// protection active when the slot was obtained.
#[derive(Clone, Copy)]
pub struct Slot<'a> {
    atomic: NonNull<AtomicU64>,
    pub entry: Entry,
    #[cfg(feature = "stats")]
    stats: Option<&'a crate::core::stats::HashIndexStatsCounters>,
    _table: PhantomData<&'a Table>,
}

impl<'a> Slot<'a> {
    #[inline(always)]
    pub(super) fn new(atomic: &'a AtomicU64, entry: Entry) -> Self {
        Self {
            atomic: NonNull::from(atomic),
            entry,
            #[cfg(feature = "stats")]
            stats: None,
            _table: PhantomData,
        }
    }

    #[cfg(feature = "stats")]
    #[inline(always)]
    pub(super) fn with_stats(
        mut self,
        stats: &'a crate::core::stats::HashIndexStatsCounters,
    ) -> Self {
        self.stats = Some(stats);
        self
    }

    #[inline(always)]
    fn atomic(&self) -> &'a AtomicU64 {
        // SAFETY: callers only access a `Slot` while holding the epoch
        // protection under which it was located; retired overflow buckets are
        // freed only after every protected session advances past that epoch.
        unsafe { self.atomic.as_ref() }
    }

    /// Unconditionally points the entry at `address` (recovery replay only).
    pub fn store(&self, address: Address) {
        let entry = Entry::new(address, self.entry.tag(), false);
        self.atomic().store(entry.0, Ordering::Release);
        #[cfg(feature = "stats")]
        if let Some(stats) = self.stats {
            stats.record_update();
        }
    }

    /// The slot with its current entry.
    #[inline]
    pub fn reload(&self) -> Self {
        Self {
            atomic: self.atomic,
            entry: Entry(self.atomic().load(Ordering::Acquire)),
            #[cfg(feature = "stats")]
            stats: self.stats,
            _table: PhantomData,
        }
    }

    /// Publishes `address` if the slot still holds the observed entry.
    #[inline(always)]
    pub fn try_update(&self, address: Address) -> bool {
        let desired = Entry::new(address, self.entry.tag(), false);
        let ok = self
            .atomic()
            .compare_exchange(self.entry.0, desired.0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        #[cfg(feature = "stats")]
        if let Some(stats) = self.stats {
            stats.record_try_update(ok);
        }
        ok
    }

    /// Clears the slot to unused if it still holds the observed entry.
    #[inline(always)]
    pub fn try_clear(&self) -> bool {
        let ok = self
            .atomic()
            .compare_exchange(self.entry.0, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        #[cfg(feature = "stats")]
        if let Some(stats) = self.stats {
            stats.record_try_update(ok);
        }
        ok
    }
}

/// Maps a read-cache entry address to the hybrid-log address behind it. Only
/// called with read-cache addresses, under epoch protection.
pub type Resolve<'a> = &'a dyn Fn(Address) -> Address;

/// `entry` with any read-cache address replaced by the log address behind it.
/// A cold-only cached entry whose previous address is `Address::INVALID` resolves to unused.
#[inline(always)]
pub(super) fn resolved(entry: Entry, resolve: Resolve<'_>) -> Entry {
    if entry.address().in_read_cache() {
        let address = resolve(entry.address());
        if address == Address::INVALID {
            Entry(0)
        } else {
            Entry::new(address, entry.tag(), entry.tentative())
        }
    } else {
        entry
    }
}
