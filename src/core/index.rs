//! In-memory hash index (FASTER `mem_index.h`, `hash_bucket.h`).
//!
//! Each 64-byte bucket holds seven 8-byte entries and an overflow pointer.
//! Entry: `address:48 | tag:14 | reserved:1 | tentative:1`. Lookups only load;
//! publication is one CAS. Emptied overflow buckets are sealed, marked,
//! unlinked during garbage collection, and freed after epoch reclamation.
use super::address::Address;
use super::checksum::{Crc32c, combine_part_crcs};
use super::epoch::LightEpoch;
use std::fs::File;
use std::io::{self, Write};
use std::marker::PhantomData;
use std::path::Path;
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering};

const ENTRIES: usize = 7;
const TAG_SHIFT: u32 = 48;
const TAG_MASK: u64 = (1 << 14) - 1;
const RESERVED_BIT: u64 = 1 << 62;
const TENTATIVE: u64 = 1 << 63;
/// Sentinel written into every empty slot of an overflow bucket being retired
/// so concurrent `find_or_create` cannot claim it via `CAS(0 -> tentative)`.
/// Uses reserved bit 62 alongside `TENTATIVE` so `unused()` is false,
/// `tentative()` is true, and it never equals any valid `Entry`.
const RETIRED_SLOT: u64 = TENTATIVE | RESERVED_BIT;
/// Low-bit mark on 64-byte-aligned `Bucket::overflow` pointers indicating that
/// the owning overflow bucket is logically deleted (no further appends).
const MARKED: usize = 1;

#[inline(always)]
fn is_marked(ptr: *mut Bucket) -> bool {
    ptr.addr() & MARKED != 0
}

#[inline(always)]
fn strip_mark(ptr: *mut Bucket) -> *mut Bucket {
    ptr.map_addr(|addr| addr & !MARKED)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry(u64);

impl Entry {
    #[inline(always)]
    fn new(address: Address, tag: u64, tentative: bool) -> Self {
        Self(address.control() | (tag << TAG_SHIFT) | if tentative { TENTATIVE } else { 0 })
    }
    #[inline(always)]
    pub fn address(self) -> Address {
        Address::from_control(self.0)
    }
    #[inline(always)]
    fn tag(self) -> u64 {
        (self.0 >> TAG_SHIFT) & TAG_MASK
    }
    #[inline(always)]
    fn tentative(self) -> bool {
        self.0 & TENTATIVE != 0
    }
    #[inline(always)]
    fn unused(self) -> bool {
        self.0 == 0
    }
}

#[repr(C, align(64))]
#[derive(Default)]
struct Bucket {
    entries: [AtomicU64; ENTRIES],
    overflow: AtomicPtr<Bucket>,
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
    fn push(&mut self, bucket: *mut Bucket) {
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
    stats: Option<&'a super::stats::HashIndexStatsCounters>,
    _table: PhantomData<&'a Table>,
}

impl<'a> Slot<'a> {
    #[inline(always)]
    fn new(atomic: &'a AtomicU64, entry: Entry) -> Self {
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
    fn with_stats(mut self, stats: &'a super::stats::HashIndexStatsCounters) -> Self {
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

pub struct Table {
    buckets: Box<[Bucket]>,
    mask: u64,
    overflow_buckets: AtomicU64,
}

impl Table {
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
    fn next(bucket: &Bucket) -> Option<&Bucket> {
        Self::decode_next(bucket.overflow.load(Ordering::Acquire))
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
    fn append_bucket(&self, bucket: &Bucket) -> Option<&Bucket> {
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
    fn help_unlink(head: &Bucket) {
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

/// Maps a read-cache entry address to the hybrid-log address behind it. Only
/// called with read-cache addresses, under epoch protection.
pub type Resolve<'a> = &'a dyn Fn(Address) -> Address;

/// `entry` with any read-cache address replaced by the log address behind it.
/// A cold-only cached entry whose previous address is `Address::INVALID` resolves to unused.
#[inline(always)]
fn resolved(entry: Entry, resolve: Resolve<'_>) -> Entry {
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

const CHECKPOINT_MAGIC: u64 = 0x5241_5354_4552_4854; // "RASTERHT"
const CHECKPOINT_MAGIC_V2: u64 = 0x5241_5354_4552_4832; // "RASTERH2"
const HEADER_SIZE_V2: usize = 4096;

/// 4096-byte aligned, zero-initialized buffer for `O_DIRECT` header and read I/O.
struct AlignedDirectBuf {
    ptr: NonNull<u8>,
    layout: std::alloc::Layout,
}

// SAFETY: `AlignedDirectBuf` uniquely owns its heap allocation and frees it on `Drop`.
unsafe impl Send for AlignedDirectBuf {}

impl AlignedDirectBuf {
    fn new(size: usize) -> Self {
        assert!(size > 0 && size.is_multiple_of(HEADER_SIZE_V2));
        let layout = std::alloc::Layout::from_size_align(size, HEADER_SIZE_V2)
            .expect("direct checkpoint buffer layout overflow");
        // SAFETY: `size > 0` and `HEADER_SIZE_V2` is a power of two.
        let raw = unsafe { std::alloc::alloc_zeroed(layout) };
        let ptr = NonNull::new(raw).unwrap_or_else(|| std::alloc::handle_alloc_error(layout));
        Self { ptr, layout }
    }

    fn as_mut_slice(&mut self, len: usize) -> &mut [u8] {
        assert!(len <= self.layout.size());
        // SAFETY: `self.ptr` points to `self.layout.size()` zero-initialized bytes
        // exclusively owned by `self` for `&mut self`.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), len) }
    }

    #[cfg(target_endian = "little")]
    fn as_u64_slice(&self, words: usize) -> &[u64] {
        assert!(words * 8 <= self.layout.size());
        // SAFETY: `self.ptr` is 4096-byte aligned (a multiple of `align_of::<u64>()`)
        // and points to `self.layout.size()` zero-initialized bytes.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr().cast::<u64>(), words) }
    }
}

impl Drop for AlignedDirectBuf {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` was allocated with `self.layout` via the global allocator.
        unsafe { std::alloc::dealloc(self.ptr.as_ptr(), self.layout) };
    }
}

/// 4096-byte aligned, uninitialized buffer for write-before-read `O_DIRECT`
/// chunk encoding, avoiding upfront kernel page-zeroing while preventing safe
/// reads of uninitialized memory.
struct UninitDirectBuf {
    ptr: NonNull<u8>,
    layout: std::alloc::Layout,
}

// SAFETY: `UninitDirectBuf` uniquely owns its heap allocation and frees it on `Drop`.
unsafe impl Send for UninitDirectBuf {}

impl UninitDirectBuf {
    fn new(size: usize) -> Self {
        assert!(size > 0 && size.is_multiple_of(HEADER_SIZE_V2));
        let layout = std::alloc::Layout::from_size_align(size, HEADER_SIZE_V2)
            .expect("direct checkpoint buffer layout overflow");
        // SAFETY: `size > 0` and `HEADER_SIZE_V2` is a power of two.
        let raw = unsafe { std::alloc::alloc(layout) };
        let ptr = NonNull::new(raw).unwrap_or_else(|| std::alloc::handle_alloc_error(layout));
        Self { ptr, layout }
    }

    /// # Safety
    /// Caller must have initialized the first `len` bytes of the buffer.
    unsafe fn as_slice_init(&self, len: usize) -> &[u8] {
        assert!(len <= self.layout.size());
        // SAFETY: Caller guarantees `0..len` are initialized and `len <= layout.size()`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), len) }
    }

    #[cfg(not(target_endian = "little"))]
    fn as_mut_uninit_slice(&mut self, len: usize) -> &mut [std::mem::MaybeUninit<u8>] {
        assert!(len <= self.layout.size());
        // SAFETY: `MaybeUninit<u8>` imposes no initialization requirement and
        // `self.ptr` points to `self.layout.size()` exclusively owned bytes.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr().cast(), len) }
    }

    #[cfg(target_endian = "little")]
    fn as_mut_uninit_u64_slice(&mut self, words: usize) -> &mut [std::mem::MaybeUninit<u64>] {
        assert!(words * 8 <= self.layout.size());
        // SAFETY: `self.ptr` is 4096-byte aligned (a multiple of `align_of::<u64>()`)
        // and `MaybeUninit<u64>` imposes no initialization requirement.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr().cast(), words) }
    }
}

impl Drop for UninitDirectBuf {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` was allocated with `self.layout` via the global allocator.
        unsafe { std::alloc::dealloc(self.ptr.as_ptr(), self.layout) };
    }
}

/// Result of writing a hash-index checkpoint: total overflow buckets written
/// plus combined per-part CRC32C digests for `ht.dat` (body) and `ofb.<p>.dat`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct IndexCheckpointSummary {
    pub ofb_count: u64,
    pub ht_crc: u32,
    pub ofb_crc: u32,
}

/// Verification parameters enforced when loading an index checkpoint during
/// recovery.
pub(crate) struct CheckpointVerify<'a> {
    pub expected_table_size: u64,
    pub expected_ofb_count: u64,
    pub expected_ht_crc: u32,
    pub expected_ofb_crc: u32,
    pub final_address: Address,
    pub valid_record_boundary: &'a dyn Fn(Address) -> bool,
}

#[inline(always)]
fn validate_loaded_entry(raw: u64, verify: Option<&CheckpointVerify<'_>>) -> io::Result<u64> {
    let entry = Entry(raw);
    if entry.unused() || entry.tentative() {
        return Ok(0);
    }
    if let Some(v) = verify {
        if raw & RESERVED_BIT != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "corrupt index entry reserved bit",
            ));
        }
        let addr = entry.address();
        if addr.in_read_cache() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "corrupt index entry points into read cache",
            ));
        }
        if addr != Address::INVALID
            && (addr < Address::new(0, super::hlog::FIRST_VALID_OFFSET)
                || !(v.valid_record_boundary)(addr)
                || addr >= v.final_address)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "corrupt index entry address out of bounds or unaligned",
            ));
        }
    }
    Ok(raw)
}

/// Incremental, zero-thread asynchronous `O_DIRECT` + `io_uring` index
/// checkpoint state polled cooperatively from `FasterKvCore::index_checkpoint_complete`.
///
/// Keeps worker threads serving user operations during `Phase::IndexCheckpoint`
/// instead of blocking one worker for the full duration of `ht.dat` writes and `fsync`.
#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
pub(crate) struct AsyncDirectIndexCheckpoint {
    // Declared FIRST so `DirectWriter::drop` drains all in-flight kernel SQEs/CQEs
    // before `bufs` and `ht_file` are dropped.
    writer: super::io_uring::DirectWriter,
    bufs: [UninitDirectBuf; 2],
    pending: [Option<(u64, usize)>; 2],
    ht_file: File,
    ht_path: std::path::PathBuf,
    ofb_path: std::path::PathBuf,
    parts: usize,
    part: usize,
    part_end: usize,
    next_bucket: usize,
    ofb_file: Option<File>,
    ofb_count: u64,
    ofb_total: u64,
    overflow: Vec<u64>,
    part_ht_crc: Crc32c,
    part_ofb_crc: Crc32c,
    ht_part_crcs: Vec<u32>,
    ofb_part_crcs: Vec<u32>,
    fsync_submitted: bool,
}

#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
impl AsyncDirectIndexCheckpoint {
    const DIRECT_CHUNK_BUCKETS: usize = 1 << 16;
    const OFB_FLUSH_WORDS: usize = (1 << 14) * 8;
    const FSYNC_SLOT_ID: u64 = u64::MAX;

    pub(crate) fn start(
        table: &Table,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<Option<Self>> {
        use std::os::fd::AsRawFd;
        if table.buckets.len() < 64 {
            return Ok(None);
        }
        let parts = table.checkpoint_parts();
        let Some(ht_file) = table.try_open_direct_v2(ht, parts)? else {
            return Ok(None);
        };
        let Ok(writer) = super::io_uring::DirectWriter::new(ht_file.as_raw_fd()) else {
            return Ok(None);
        };
        let part_len = table.buckets.len() / parts;
        let buf_bytes = (part_len.min(Self::DIRECT_CHUNK_BUCKETS) * 64).max(HEADER_SIZE_V2);
        let bufs = [
            UninitDirectBuf::new(buf_bytes),
            UninitDirectBuf::new(buf_bytes),
        ];
        let mut state = Self {
            writer,
            bufs,
            pending: [None; 2],
            ht_file,
            ht_path: ht.to_path_buf(),
            ofb_path: ofb.to_path_buf(),
            parts,
            part: 0,
            part_end: 0,
            next_bucket: 0,
            ofb_file: None,
            ofb_count: 0,
            ofb_total: 0,
            overflow: Vec::new(),
            part_ht_crc: Crc32c::new(),
            part_ofb_crc: Crc32c::new(),
            ht_part_crcs: Vec::with_capacity(parts),
            ofb_part_crcs: Vec::with_capacity(parts),
            fsync_submitted: false,
        };
        state.fill_slots(table, resolve)?;
        Ok(Some(state))
    }

    pub(crate) fn poll_step(
        &mut self,
        table: &Table,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<Option<IndexCheckpointSummary>> {
        use std::os::unix::fs::FileExt;
        while let Some((done_id, res)) = self.writer.try_complete_one()? {
            if done_id == Self::FSYNC_SLOT_ID {
                sync_parent_dirs(&self.ht_path, &self.ofb_path)?;
                return Ok(Some(IndexCheckpointSummary {
                    ofb_count: self.ofb_total,
                    ht_crc: combine_part_crcs(&self.ht_part_crcs),
                    ofb_crc: combine_part_crcs(&self.ofb_part_crcs),
                }));
            }
            if res == 0 {
                return Err(io::Error::from(io::ErrorKind::WriteZero));
            }
            let done_slot = done_id as usize;
            if let Some((done_off, done_len)) = self.pending[done_slot].take() {
                if res > done_len {
                    return Err(io::Error::other(
                        "io_uring direct index write exceeded requested length",
                    ));
                }
                if res < done_len {
                    // SAFETY: `encode_chunk_direct` initialized `0..done_len` before submission.
                    let slice = unsafe { self.bufs[done_slot].as_slice_init(done_len) };
                    self.ht_file
                        .write_all_at(&slice[res..], done_off + res as u64)?;
                }
            }
        }
        if !self.fsync_submitted {
            self.fill_slots(table, resolve)?;
            if self.part >= self.parts && self.writer.in_flight() == 0 {
                self.writer.submit_fsync(Self::FSYNC_SLOT_ID)?;
                self.fsync_submitted = true;
            }
        }
        Ok(None)
    }

    fn fill_slots(&mut self, table: &Table, resolve: Option<Resolve<'_>>) -> io::Result<()> {
        while self.part < self.parts {
            let Some(slot) = self.pending.iter().position(Option::is_none) else {
                break;
            };
            if self.ofb_file.is_none() {
                let ofb_out = File::create(Table::overflow_path(&self.ofb_path, self.part))?;
                let range = table.part_range(self.part, self.parts);
                self.next_bucket = range.start;
                self.part_end = range.end;
                self.ofb_count = 0;
                self.overflow.clear();
                self.part_ht_crc = Crc32c::new();
                self.part_ofb_crc = Crc32c::new();
                self.ofb_file = Some(ofb_out);
            }
            let chunk_end = (self.next_bucket + Self::DIRECT_CHUNK_BUCKETS).min(self.part_end);
            let chunk = &table.buckets[self.next_bucket..chunk_end];
            let byte_len = chunk.len() * 64;
            let offset = HEADER_SIZE_V2 as u64 + self.next_bucket as u64 * 64;
            Table::encode_chunk_direct(
                chunk,
                &mut self.bufs[slot],
                resolve,
                &mut self.ofb_count,
                &mut self.overflow,
            );
            // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
            let slice = unsafe { self.bufs[slot].as_slice_init(byte_len) };
            self.part_ht_crc.update(slice);
            let ptr = slice.as_ptr();
            // SAFETY: `self.writer` is declared before `self.bufs` so drop drains
            // all in-flight writes before `self.bufs` is freed; `self.pending[slot]`
            // prevents reusing `self.bufs[slot]` until the matching CQE arrives.
            unsafe {
                self.writer
                    .submit_write(offset, ptr, byte_len, slot as u64)?;
            }
            self.pending[slot] = Some((offset, byte_len));
            self.next_bucket = chunk_end;

            if self.overflow.len() >= Self::OFB_FLUSH_WORDS
                && let Some(ofb_out) = self.ofb_file.as_mut()
            {
                let ofb_bytes = words_as_bytes(&self.overflow);
                self.part_ofb_crc.update(&ofb_bytes);
                ofb_out.write_all(&ofb_bytes)?;
                self.overflow.clear();
            }
            if self.next_bucket >= self.part_end {
                if let Some(mut ofb_out) = self.ofb_file.take() {
                    if !self.overflow.is_empty() {
                        let ofb_bytes = words_as_bytes(&self.overflow);
                        self.part_ofb_crc.update(&ofb_bytes);
                        ofb_out.write_all(&ofb_bytes)?;
                        self.overflow.clear();
                    }
                    ofb_out.sync_all()?;
                }
                self.ht_part_crcs.push(self.part_ht_crc.finalize());
                self.ofb_part_crcs.push(self.part_ofb_crc.finalize());
                self.ofb_total += self.ofb_count;
                self.part += 1;
            }
        }
        Ok(())
    }
}

fn fill_v2_header(buf: &mut [u8], buckets: u64, parts: usize) {
    buf[..HEADER_SIZE_V2].fill(0);
    for (i, word) in [CHECKPOINT_MAGIC_V2, buckets, parts as u64]
        .into_iter()
        .enumerate()
    {
        buf[i * 8..i * 8 + 8].copy_from_slice(&word.to_le_bytes());
    }
}

#[cfg(all(target_os = "linux", not(miri)))]
fn open_direct_ht(ht: &Path) -> io::Result<Option<File>> {
    use std::os::unix::fs::OpenOptionsExt;
    #[cfg(target_arch = "aarch64")]
    const O_DIRECT: i32 = 0o200000;
    #[cfg(not(target_arch = "aarch64"))]
    const O_DIRECT: i32 = 0o40000;
    match std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(O_DIRECT)
        .open(ht)
    {
        Ok(file) => Ok(Some(file)),
        Err(err) if err.kind() == io::ErrorKind::InvalidInput => Ok(None),
        Err(err) => Err(err),
    }
}

#[cfg(not(all(target_os = "linux", not(miri))))]
fn open_direct_ht(_ht: &Path) -> io::Result<Option<File>> {
    Ok(None)
}

#[cfg(all(target_os = "linux", not(miri)))]
fn open_direct_ht_read(ht: &Path) -> io::Result<Option<File>> {
    use std::os::unix::fs::OpenOptionsExt;
    #[cfg(target_arch = "aarch64")]
    const O_DIRECT: i32 = 0o200000;
    #[cfg(not(target_arch = "aarch64"))]
    const O_DIRECT: i32 = 0o40000;
    match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(O_DIRECT)
        .open(ht)
    {
        Ok(file) => Ok(Some(file)),
        Err(err) if err.kind() == io::ErrorKind::InvalidInput => Ok(None),
        Err(err) => Err(err),
    }
}

#[cfg(not(all(target_os = "linux", not(miri))))]
fn open_direct_ht_read(_ht: &Path) -> io::Result<Option<File>> {
    Ok(None)
}

fn sync_parent_dirs(ht: &Path, ofb: &Path) -> io::Result<()> {
    let ht_dir = super::file_io::parent_dir(ht);
    super::file_io::sync_dir(ht_dir)?;
    let ofb_dir = super::file_io::parent_dir(ofb);
    if ofb_dir != ht_dir {
        super::file_io::sync_dir(ofb_dir)?;
    }
    Ok(())
}

impl Table {
    pub fn buckets(&self) -> u64 {
        self.mask + 1
    }

    /// Writes a fuzzy checkpoint of the table, attempting `O_DIRECT` v2 sector-aligned
    /// writes on Linux when `direct` is enabled and `buckets >= 64`, falling back
    /// cleanly to buffered v1 on `EINVAL` or unsupported platforms.
    pub(crate) fn write_checkpoint_with_direct(
        &self,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
        direct: bool,
    ) -> io::Result<IndexCheckpointSummary> {
        let parts = self.checkpoint_parts();
        let summary =
            if direct && cfg!(all(target_os = "linux", not(miri))) && self.buckets.len() >= 64 {
                if let Some(ht_file) = self.try_open_direct_v2(ht, parts)? {
                    self.write_checkpoint_v2_parts(&ht_file, ofb, parts, resolve)?
                } else {
                    super::observe::trace_warn!(
                        path = ?ht,
                        "O_DIRECT v2 index checkpoint unavailable; falling back to buffered v1"
                    );
                    self.write_checkpoint_v1(ht, ofb, parts, resolve)?
                }
            } else {
                self.write_checkpoint_v1(ht, ofb, parts, resolve)?
            };
        sync_parent_dirs(ht, ofb)?;
        Ok(summary)
    }

    fn try_open_direct_v2(&self, ht: &Path, parts: usize) -> io::Result<Option<File>> {
        let Some(file) = open_direct_ht(ht)? else {
            return Ok(None);
        };
        let mut header = AlignedDirectBuf::new(HEADER_SIZE_V2);
        let bytes = header.as_mut_slice(HEADER_SIZE_V2);
        fill_v2_header(bytes, self.buckets(), parts);
        match super::file_io::write_all_at(&file, bytes, 0) {
            Ok(()) => Ok(Some(file)),
            Err(err) if err.kind() == io::ErrorKind::InvalidInput => Ok(None),
            Err(err) => Err(err),
        }
    }

    fn write_checkpoint_v2_parts(
        &self,
        ht: &File,
        ofb: &Path,
        parts: usize,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<IndexCheckpointSummary> {
        const DIRECT_CHUNK_BUCKETS: usize = 1 << 16;
        const OFB_FLUSH_WORDS: usize = (1 << 14) * 8;
        let part_len = self.buckets.len() / parts;
        let buf_bytes = (part_len.min(DIRECT_CHUNK_BUCKETS) * 64).max(HEADER_SIZE_V2);

        // Declare `bufs` strictly before any async `DirectWriter` so `DirectWriter::drop`
        // drains all in-flight kernel writes before `bufs` are deallocated.
        let mut bufs = [
            UninitDirectBuf::new(buf_bytes),
            UninitDirectBuf::new(buf_bytes),
        ];

        #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
        let mut async_writer = {
            use std::os::fd::AsRawFd;
            match super::io_uring::DirectWriter::new(ht.as_raw_fd()) {
                Ok(writer) => Some(writer),
                Err(err) => {
                    super::observe::trace_warn!(
                        error = %err,
                        "io_uring DirectWriter unavailable for index checkpoint; falling back to pwrite"
                    );
                    None
                }
            }
        };

        #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
        let mut pending: [Option<(u64, usize)>; 2] = [None, None];
        #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
        let mut next_slot = 0usize;

        let mut total = 0u64;
        let mut ht_part_crcs = Vec::with_capacity(parts);
        let mut ofb_part_crcs = Vec::with_capacity(parts);
        for part in 0..parts {
            let mut ofb_out = File::create(Self::overflow_path(ofb, part))?;
            let range = self.part_range(part, parts);
            let mut overflow = Vec::new();
            let mut count = 0u64;
            let mut index = range.start;
            let mut part_ht_crc = Crc32c::new();
            let mut part_ofb_crc = Crc32c::new();

            for chunk in self.buckets[range].chunks(DIRECT_CHUNK_BUCKETS) {
                let byte_len = chunk.len() * 64;
                let offset = HEADER_SIZE_V2 as u64 + index as u64 * 64;

                #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
                if let Some(writer) = async_writer.as_mut() {
                    let slot = next_slot;
                    while pending[slot].is_some() {
                        let (done_id, written) = writer.wait_one()?;
                        if written == 0 {
                            return Err(io::Error::from(io::ErrorKind::WriteZero));
                        }
                        let done_slot = done_id as usize;
                        if let Some((done_off, done_len)) = pending[done_slot].take() {
                            if written > done_len {
                                return Err(io::Error::other(
                                    "io_uring direct index write exceeded requested length",
                                ));
                            }
                            if written < done_len {
                                // SAFETY: `encode_chunk_direct` initialized `0..done_len`.
                                let slice = unsafe { bufs[done_slot].as_slice_init(done_len) };
                                super::file_io::write_all_at(
                                    ht,
                                    &slice[written..],
                                    done_off + written as u64,
                                )?;
                            }
                        }
                    }
                    Self::encode_chunk_direct(
                        chunk,
                        &mut bufs[slot],
                        resolve,
                        &mut count,
                        &mut overflow,
                    );
                    // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
                    let slice = unsafe { bufs[slot].as_slice_init(byte_len) };
                    part_ht_crc.update(slice);
                    let ptr = slice.as_ptr();
                    // SAFETY: `bufs` outlives `async_writer`, and we wait for `slot` before
                    // mutating `bufs[slot]` again; `DirectWriter::drop` drains on early error.
                    unsafe {
                        writer.submit_write(offset, ptr, byte_len, slot as u64)?;
                    }
                    pending[slot] = Some((offset, byte_len));
                    next_slot ^= 1;
                } else {
                    Self::encode_chunk_direct(
                        chunk,
                        &mut bufs[0],
                        resolve,
                        &mut count,
                        &mut overflow,
                    );
                    // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
                    let slice = unsafe { bufs[0].as_slice_init(byte_len) };
                    part_ht_crc.update(slice);
                    super::file_io::write_all_at(ht, slice, offset)?;
                }

                #[cfg(not(all(target_os = "linux", feature = "io_uring", not(miri))))]
                {
                    Self::encode_chunk_direct(
                        chunk,
                        &mut bufs[0],
                        resolve,
                        &mut count,
                        &mut overflow,
                    );
                    // SAFETY: `encode_chunk_direct` initialized `0..byte_len`.
                    let slice = unsafe { bufs[0].as_slice_init(byte_len) };
                    part_ht_crc.update(slice);
                    super::file_io::write_all_at(ht, slice, offset)?;
                }

                index += chunk.len();
                if overflow.len() >= OFB_FLUSH_WORDS {
                    let ofb_bytes = words_as_bytes(&overflow);
                    part_ofb_crc.update(&ofb_bytes);
                    ofb_out.write_all(&ofb_bytes)?;
                    overflow.clear();
                }
            }

            if !overflow.is_empty() {
                let ofb_bytes = words_as_bytes(&overflow);
                part_ofb_crc.update(&ofb_bytes);
                ofb_out.write_all(&ofb_bytes)?;
            }
            ofb_out.sync_all()?;
            ht_part_crcs.push(part_ht_crc.finalize());
            ofb_part_crcs.push(part_ofb_crc.finalize());
            total += count;
        }

        #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
        if let Some(writer) = async_writer.as_mut() {
            while writer.in_flight() > 0 {
                let (done_id, written) = writer.wait_one()?;
                if written == 0 {
                    return Err(io::Error::from(io::ErrorKind::WriteZero));
                }
                let done_slot = done_id as usize;
                if let Some((done_off, done_len)) = pending[done_slot].take() {
                    if written > done_len {
                        return Err(io::Error::other(
                            "io_uring direct index write exceeded requested length",
                        ));
                    }
                    if written < done_len {
                        // SAFETY: `encode_chunk_direct` initialized `0..done_len`.
                        let slice = unsafe { bufs[done_slot].as_slice_init(done_len) };
                        super::file_io::write_all_at(
                            ht,
                            &slice[written..],
                            done_off + written as u64,
                        )?;
                    }
                }
            }
        }
        #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
        drop(async_writer);

        ht.sync_all()?;
        Ok(IndexCheckpointSummary {
            ofb_count: total,
            ht_crc: combine_part_crcs(&ht_part_crcs),
            ofb_crc: combine_part_crcs(&ofb_part_crcs),
        })
    }

    fn write_checkpoint_v1(
        &self,
        ht: &Path,
        ofb: &Path,
        parts: usize,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<IndexCheckpointSummary> {
        let ht_file = File::create(ht)?;
        let mut header = Vec::with_capacity(24);
        for word in [CHECKPOINT_MAGIC, self.buckets(), parts as u64] {
            header.extend_from_slice(&word.to_le_bytes());
        }
        super::file_io::write_all_at(&ht_file, &header, 0)?;
        let mut total = 0u64;
        let mut ht_part_crcs = Vec::with_capacity(parts);
        let mut ofb_part_crcs = Vec::with_capacity(parts);
        for part in 0..parts {
            let (count, ht_crc, ofb_crc) = self.write_part_v1(
                &ht_file,
                &Self::overflow_path(ofb, part),
                part,
                parts,
                resolve,
            )?;
            total += count;
            ht_part_crcs.push(ht_crc);
            ofb_part_crcs.push(ofb_crc);
        }
        ht_file.sync_all()?;
        Ok(IndexCheckpointSummary {
            ofb_count: total,
            ht_crc: combine_part_crcs(&ht_part_crcs),
            ofb_crc: combine_part_crcs(&ofb_part_crcs),
        })
    }

    fn checkpoint_parts(&self) -> usize {
        (self.buckets.len() >> 16).clamp(1, 8)
    }

    fn part_range(&self, part: usize, parts: usize) -> std::ops::Range<usize> {
        let len = self.buckets.len() as u128;
        let parts = parts as u128;
        let start = (len * part as u128 / parts) as usize;
        let end = (len * (part as u128 + 1) / parts) as usize;
        start..end
    }

    fn overflow_path(ofb: &Path, part: usize) -> std::path::PathBuf {
        let stem = ofb.file_stem().and_then(|s| s.to_str()).unwrap_or("ofb");
        ofb.with_file_name(format!("{stem}.{part}.dat"))
    }

    #[inline(always)]
    fn encode_bucket(
        bucket: &Bucket,
        resolve: Option<Resolve<'_>>,
        has_next: bool,
        count: &mut u64,
    ) -> [u64; ENTRIES + 1] {
        let mut words = [0u64; ENTRIES + 1];
        if let Some(resolve) = resolve {
            for (word, atomic) in words[..ENTRIES].iter_mut().zip(&bucket.entries) {
                *word = resolved(Entry(atomic.load(Ordering::Acquire)), resolve).0;
            }
        } else {
            for (word, atomic) in words[..ENTRIES].iter_mut().zip(&bucket.entries) {
                *word = atomic.load(Ordering::Relaxed);
            }
        }
        if has_next {
            *count += 1;
            words[ENTRIES] = *count;
        }
        words
    }

    #[inline(always)]
    fn collect_bucket_chain(
        bucket: &Bucket,
        resolve: Option<Resolve<'_>>,
        count: &mut u64,
        overflow: &mut Vec<u64>,
    ) -> [u64; ENTRIES + 1] {
        let mut next = Self::next(bucket);
        let primary = Self::encode_bucket(bucket, resolve, next.is_some(), count);
        while let Some(ov) = next {
            next = Self::next(ov);
            let words = Self::encode_bucket(ov, resolve, next.is_some(), count);
            overflow.extend_from_slice(&words);
        }
        primary
    }

    fn encode_chunk_direct(
        chunk: &[Bucket],
        buf: &mut UninitDirectBuf,
        resolve: Option<Resolve<'_>>,
        count: &mut u64,
        overflow: &mut Vec<u64>,
    ) {
        #[cfg(target_endian = "little")]
        {
            const BUCKET_WORDS: usize = ENTRIES + 1;
            let dst = buf.as_mut_uninit_u64_slice(chunk.len() * BUCKET_WORDS);
            if let Some(resolve) = resolve {
                for (slot, bucket) in dst.as_chunks_mut::<BUCKET_WORDS>().0.iter_mut().zip(chunk) {
                    let words = Self::collect_bucket_chain(bucket, Some(resolve), count, overflow);
                    for (dst_w, word) in slot.iter_mut().zip(words) {
                        dst_w.write(word);
                    }
                }
            } else {
                for (slot, bucket) in dst.as_chunks_mut::<BUCKET_WORDS>().0.iter_mut().zip(chunk) {
                    for (dst_w, atomic) in slot[..ENTRIES].iter_mut().zip(&bucket.entries) {
                        dst_w.write(atomic.load(Ordering::Relaxed));
                    }
                    let mut next = Self::next(bucket);
                    if next.is_some() {
                        *count += 1;
                        slot[ENTRIES].write(*count);
                        while let Some(ov) = next {
                            next = Self::next(ov);
                            let words = Self::encode_bucket(ov, None, next.is_some(), count);
                            overflow.extend_from_slice(&words);
                        }
                    } else {
                        slot[ENTRIES].write(0);
                    }
                }
            }
        }
        #[cfg(not(target_endian = "little"))]
        {
            let bytes = buf.as_mut_uninit_slice(chunk.len() * 64);
            for (slot, bucket) in bytes.as_chunks_mut::<64>().0.iter_mut().zip(chunk) {
                let words = Self::collect_bucket_chain(bucket, resolve, count, overflow);
                for (dst, word) in slot.as_chunks_mut::<8>().0.iter_mut().zip(words) {
                    for (dst_b, byte) in dst.iter_mut().zip(word.to_le_bytes()) {
                        dst_b.write(byte);
                    }
                }
            }
        }
    }

    fn write_part_v1(
        &self,
        ht: &File,
        ofb: &Path,
        part: usize,
        parts: usize,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<(u64, u32, u32)> {
        const BUFFERED_CHUNK_BUCKETS: usize = 1 << 14;
        const OFB_FLUSH_WORDS: usize = (1 << 14) * 8;

        let mut ofb_out = File::create(ofb)?;
        let range = self.part_range(part, parts);
        let mut main = Vec::with_capacity(BUFFERED_CHUNK_BUCKETS * 8);
        let mut overflow = Vec::new();
        let mut count = 0u64;
        let mut index = range.start;
        let mut part_ht_crc = Crc32c::new();
        let mut part_ofb_crc = Crc32c::new();
        for chunk in self.buckets[range].chunks(BUFFERED_CHUNK_BUCKETS) {
            main.clear();
            for bucket in chunk {
                let words = Self::collect_bucket_chain(bucket, resolve, &mut count, &mut overflow);
                main.extend_from_slice(&words);
            }
            let main_bytes = words_as_bytes(&main);
            part_ht_crc.update(&main_bytes);
            super::file_io::write_all_at(ht, &main_bytes, 24 + index as u64 * 64)?;
            index += chunk.len();
            if overflow.len() >= OFB_FLUSH_WORDS {
                let ofb_bytes = words_as_bytes(&overflow);
                part_ofb_crc.update(&ofb_bytes);
                ofb_out.write_all(&ofb_bytes)?;
                overflow.clear();
            }
        }
        if !overflow.is_empty() {
            let ofb_bytes = words_as_bytes(&overflow);
            part_ofb_crc.update(&ofb_bytes);
            ofb_out.write_all(&ofb_bytes)?;
        }
        ofb_out.sync_all()?;
        Ok((count, part_ht_crc.finalize(), part_ofb_crc.finalize()))
    }

    pub(crate) fn read_checkpoint_with_verify(
        &self,
        ht: &Path,
        ofb: &Path,
        verify: Option<&CheckpointVerify<'_>>,
    ) -> io::Result<()> {
        use std::io::Read;
        let invalid = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
        let ht_path = ht;
        let mut ht = File::open(ht_path)?;
        let mut header = [0u8; 24];
        ht.read_exact(&mut header)?;
        let word = |bytes: &[u8], i: usize| {
            u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes"))
        };
        let magic = word(&header, 0);
        let header_size = if magic == CHECKPOINT_MAGIC_V2 {
            let mut pad = [0u8; HEADER_SIZE_V2 - 24];
            ht.read_exact(&mut pad)?;
            if pad.iter().any(|&b| b != 0) {
                return Err(invalid("non-zero v2 index checkpoint header padding"));
            }
            HEADER_SIZE_V2 as u64
        } else if magic == CHECKPOINT_MAGIC {
            24u64
        } else {
            return Err(invalid("not an index checkpoint"));
        };
        if word(&header, 1) != self.buckets() {
            return Err(invalid("index checkpoint has a different bucket count"));
        }
        let parts = usize::try_from(word(&header, 2))
            .map_err(|_| invalid("invalid index checkpoint part count"))?;
        if parts == 0 || parts > self.buckets.len() {
            return Err(invalid("invalid index checkpoint part count"));
        }
        let expected_len = self
            .buckets()
            .checked_mul(64)
            .and_then(|n| n.checked_add(header_size))
            .ok_or_else(|| invalid("index checkpoint size overflow"))?;
        let actual_len = ht.metadata()?.len();
        if actual_len < expected_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated index checkpoint",
            ));
        }
        if actual_len > expected_len {
            return Err(invalid("index checkpoint has trailing bytes"));
        }
        let load_bytes = |bucket: &Bucket, bytes: &[u8]| -> io::Result<bool> {
            for (i, atomic) in bucket.entries.iter().enumerate() {
                let validated = validate_loaded_entry(word(bytes, i), verify)?;
                atomic.store(validated, Ordering::Relaxed);
            }
            Ok(word(bytes, ENTRIES) != 0)
        };
        let open_ofb = |part: usize| -> io::Result<Option<io::BufReader<File>>> {
            let file = File::open(Self::overflow_path(ofb, part))?;
            if file.metadata()?.len() == 0 {
                Ok(None)
            } else {
                Ok(Some(io::BufReader::with_capacity(1 << 20, file)))
            }
        };
        let mut overflow = [0u8; 64];
        let mut ht_combined_crc = Crc32c::new();
        let mut ofb_combined_crc = Crc32c::new();
        let mut ofb_total = 0u64;

        // On Linux, read v2 sector-aligned `ht.dat` using `O_DIRECT` in 4 MiB chunks
        // to avoid cold page-cache misses and double copies after direct checkpoints.
        if magic == CHECKPOINT_MAGIC_V2
            && cfg!(all(target_os = "linux", not(miri)))
            && self.buckets.len() >= 64
            && self.buckets.len().is_multiple_of(parts)
            && (self.buckets.len() / parts).is_multiple_of(64)
            && let Some(direct_ht) = open_direct_ht_read(ht_path)?
        {
            const DIRECT_CHUNK_BUCKETS: usize = 1 << 16;
            let part_len = self.buckets.len() / parts;
            let buf_bytes = (part_len.min(DIRECT_CHUNK_BUCKETS) * 64).max(HEADER_SIZE_V2);
            let mut direct_buf = AlignedDirectBuf::new(buf_bytes);
            let mut direct_failed = false;
            let mut offset = HEADER_SIZE_V2 as u64;
            'parts: for part in 0..parts {
                let mut ofb_reader = open_ofb(part)?;
                let mut part_ht_crc = Crc32c::new();
                let mut part_ofb_crc = Crc32c::new();
                for buckets in
                    self.buckets[self.part_range(part, parts)].chunks(DIRECT_CHUNK_BUCKETS)
                {
                    let byte_len = buckets.len() * 64;
                    let slice = direct_buf.as_mut_slice(byte_len);
                    match super::file_io::read_exact_at(&direct_ht, slice, offset) {
                        Ok(()) => {}
                        Err(err)
                            if offset == HEADER_SIZE_V2 as u64
                                && err.kind() == io::ErrorKind::InvalidInput =>
                        {
                            super::observe::trace_warn!(
                                path = ?ht_path,
                                error = %err,
                                "O_DIRECT index checkpoint read rejected; falling back to buffered read"
                            );
                            direct_failed = true;
                            break 'parts;
                        }
                        Err(err) => return Err(err),
                    }
                    part_ht_crc.update(slice);
                    offset += byte_len as u64;
                    #[cfg(target_endian = "little")]
                    {
                        const BUCKET_WORDS: usize = ENTRIES + 1;
                        let words = direct_buf.as_u64_slice(buckets.len() * BUCKET_WORDS);
                        for (bucket, w) in buckets.iter().zip(words.as_chunks::<BUCKET_WORDS>().0) {
                            for (i, atomic) in bucket.entries.iter().enumerate() {
                                let validated = validate_loaded_entry(w[i], verify)?;
                                atomic.store(validated, Ordering::Relaxed);
                            }
                            let mut current = bucket;
                            let mut has_next = w[ENTRIES] != 0;
                            while has_next {
                                let Some(reader) = ofb_reader.as_mut() else {
                                    return Err(invalid("missing overflow bucket"));
                                };
                                reader
                                    .read_exact(&mut overflow)
                                    .map_err(|_| invalid("missing overflow bucket"))?;
                                part_ofb_crc.update(&overflow);
                                ofb_total += 1;
                                current = self
                                    .append_bucket(current)
                                    .expect("checkpoint recovery runs without concurrent GC");
                                has_next = load_bytes(current, &overflow)?;
                            }
                        }
                    }
                    #[cfg(not(target_endian = "little"))]
                    {
                        for (bucket, bytes) in buckets.iter().zip(slice.as_chunks::<64>().0) {
                            let mut current = bucket;
                            let mut has_next = load_bytes(current, bytes)?;
                            while has_next {
                                let Some(reader) = ofb_reader.as_mut() else {
                                    return Err(invalid("missing overflow bucket"));
                                };
                                reader
                                    .read_exact(&mut overflow)
                                    .map_err(|_| invalid("missing overflow bucket"))?;
                                part_ofb_crc.update(&overflow);
                                ofb_total += 1;
                                current = self
                                    .append_bucket(current)
                                    .expect("checkpoint recovery runs without concurrent GC");
                                has_next = load_bytes(current, &overflow)?;
                            }
                        }
                    }
                }
                if let Some(reader) = ofb_reader.as_mut() {
                    let mut extra = [0u8; 1];
                    if reader.read(&mut extra)? != 0 {
                        return Err(invalid("trailing bytes in overflow bucket file"));
                    }
                }
                ht_combined_crc.update(&part_ht_crc.finalize().to_le_bytes());
                ofb_combined_crc.update(&part_ofb_crc.finalize().to_le_bytes());
            }
            if !direct_failed {
                return Self::check_checkpoint_verify(
                    verify,
                    ofb_total,
                    ht_combined_crc.finalize(),
                    ofb_combined_crc.finalize(),
                );
            }
            ht_combined_crc = Crc32c::new();
            ofb_combined_crc = Crc32c::new();
            ofb_total = 0;
        }

        const CHUNK_BUCKETS: usize = 1 << 14;
        let mut chunk = vec![0u8; CHUNK_BUCKETS * 64];
        for part in 0..parts {
            let mut ofb_reader = open_ofb(part)?;
            let mut part_ht_crc = Crc32c::new();
            let mut part_ofb_crc = Crc32c::new();
            for buckets in self.buckets[self.part_range(part, parts)].chunks(CHUNK_BUCKETS) {
                let bytes = &mut chunk[..buckets.len() * 64];
                ht.read_exact(bytes)?;
                part_ht_crc.update(bytes);
                for (bucket, bytes) in buckets.iter().zip(bytes.as_chunks::<64>().0) {
                    let mut current = bucket;
                    let mut has_next = load_bytes(current, bytes)?;
                    while has_next {
                        let Some(reader) = ofb_reader.as_mut() else {
                            return Err(invalid("missing overflow bucket"));
                        };
                        reader
                            .read_exact(&mut overflow)
                            .map_err(|_| invalid("missing overflow bucket"))?;
                        part_ofb_crc.update(&overflow);
                        ofb_total += 1;
                        current = self
                            .append_bucket(current)
                            .expect("checkpoint recovery runs without concurrent GC");
                        has_next = load_bytes(current, &overflow)?;
                    }
                }
            }
            if let Some(reader) = ofb_reader.as_mut() {
                let mut extra = [0u8; 1];
                if reader.read(&mut extra)? != 0 {
                    return Err(invalid("trailing bytes in overflow bucket file"));
                }
            }
            ht_combined_crc.update(&part_ht_crc.finalize().to_le_bytes());
            ofb_combined_crc.update(&part_ofb_crc.finalize().to_le_bytes());
        }
        Self::check_checkpoint_verify(
            verify,
            ofb_total,
            ht_combined_crc.finalize(),
            ofb_combined_crc.finalize(),
        )
    }

    fn check_checkpoint_verify(
        verify: Option<&CheckpointVerify<'_>>,
        ofb_total: u64,
        ht_crc: u32,
        ofb_crc: u32,
    ) -> io::Result<()> {
        let Some(v) = verify else {
            return Ok(());
        };
        let invalid = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
        if ofb_total != v.expected_ofb_count {
            return Err(invalid("overflow bucket count mismatch"));
        }
        if ht_crc != v.expected_ht_crc {
            return Err(invalid("index ht.dat checksum mismatch"));
        }
        if ofb_crc != v.expected_ofb_crc {
            return Err(invalid("index ofb checksum mismatch"));
        }
        Ok(())
    }
}

/// The little-endian byte image of `words`, without copying on little-endian targets.
#[cfg(target_endian = "little")]
fn words_as_bytes(words: &[u64]) -> std::borrow::Cow<'_, [u8]> {
    // SAFETY: u64 has no padding, any byte pattern is a valid u8, and the
    // slice covers exactly the words' memory.
    std::borrow::Cow::Borrowed(unsafe {
        std::slice::from_raw_parts(words.as_ptr().cast::<u8>(), std::mem::size_of_val(words))
    })
}

#[cfg(not(target_endian = "little"))]
fn words_as_bytes(words: &[u64]) -> std::borrow::Cow<'_, [u8]> {
    std::borrow::Cow::Owned(words.iter().flat_map(|w| w.to_le_bytes()).collect())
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
    old: *mut Table,
    new: *mut Table,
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
    pending_reclaim_overflow_buckets: Arc<AtomicU64>,
    reclaimed_overflow_buckets: Arc<AtomicU64>,
    #[cfg(feature = "stats")]
    op_stats: Box<super::stats::HashIndexStatsCounters>,
}

impl HashIndex {
    pub fn new(buckets: u64) -> Self {
        let table = Table::new(buckets);
        let actual_buckets = table.buckets();
        Self {
            table: std::sync::atomic::AtomicPtr::new(Box::into_raw(Box::new(table))),
            buckets: AtomicU64::new(actual_buckets),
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
        let slot = self.table().find(hash);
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
    pub fn op_stats(&self) -> super::stats::HashIndexOpStats {
        self.op_stats.snapshot()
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
            .ofb_count)
    }

    pub(crate) fn write_checkpoint_with_direct(
        &self,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
        direct: bool,
    ) -> io::Result<IndexCheckpointSummary> {
        self.table()
            .write_checkpoint_with_direct(ht, ofb, resolve, direct)
    }

    #[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
    pub(crate) fn start_async_direct_checkpoint(
        &self,
        ht: &Path,
        ofb: &Path,
        resolve: Option<Resolve<'_>>,
    ) -> io::Result<Option<AsyncDirectIndexCheckpoint>> {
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
        use std::io::Read;
        let invalid = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
        let mut file = File::open(ht)?;
        let mut header = [0u8; 24];
        file.read_exact(&mut header)?;
        let magic = u64::from_le_bytes(header[0..8].try_into().expect("8 bytes"));
        let header_size = if magic == CHECKPOINT_MAGIC_V2 {
            let mut pad = [0u8; HEADER_SIZE_V2 - 24];
            file.read_exact(&mut pad)?;
            if pad.iter().any(|&b| b != 0) {
                return Err(invalid("non-zero v2 index checkpoint header padding"));
            }
            HEADER_SIZE_V2 as u64
        } else if magic == CHECKPOINT_MAGIC {
            24u64
        } else {
            return Err(invalid("not an index checkpoint"));
        };
        let buckets = u64::from_le_bytes(header[8..16].try_into().expect("8 bytes"));
        let parts = u64::from_le_bytes(header[16..24].try_into().expect("8 bytes"));
        if let Some(v) = verify
            && buckets != v.expected_table_size
        {
            return Err(invalid("index checkpoint table size mismatch"));
        }
        if buckets == 0 || !buckets.is_power_of_two() || parts == 0 || parts > buckets {
            return Err(invalid("invalid index checkpoint header geometry"));
        }
        let expected_len = buckets
            .checked_mul(64)
            .and_then(|n| n.checked_add(header_size))
            .ok_or_else(|| invalid("index checkpoint size overflow"))?;
        let actual_len = file.metadata()?.len();
        if actual_len < expected_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated index checkpoint",
            ));
        }
        if actual_len > expected_len {
            return Err(invalid("index checkpoint has trailing bytes"));
        }
        if buckets > i32::MAX as u64 {
            return Err(invalid("invalid index checkpoint bucket count"));
        }
        drop(file);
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
        self.table().read_checkpoint_with_verify(ht, ofb, verify)
    }
}

impl Drop for HashIndex {
    fn drop(&mut self) {
        // SAFETY: the index owns its current table.
        drop(unsafe { Box::from_raw(*self.table.get_mut()) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[cfg(all(test, not(feature = "stats")))]
    const _: () = {
        assert!(std::mem::size_of::<Bucket>() == 64);
        assert!(std::mem::size_of::<Slot<'_>>() == 16);
    };

    #[test]
    fn bucket_is_one_cache_line() {
        assert_eq!(size_of::<Bucket>(), 64);
    }

    #[test]
    fn create_update_find_with_overflow() {
        let index = HashIndex::new(1);
        // Same bucket, twenty distinct tags: forces two overflow buckets.
        for tag in 0..20u64 {
            let hash = tag << TAG_SHIFT;
            let slot = index.find_or_create(hash);
            assert_eq!(slot.entry.address(), Address::INVALID);
            assert!(slot.try_update(Address::new(1, 64 + tag * 8)));
        }
        for tag in 0..20u64 {
            let slot = index.find(tag << TAG_SHIFT).unwrap();
            assert_eq!(slot.entry.address(), Address::new(1, 64 + tag * 8));
        }
        assert!(index.find(99 << TAG_SHIFT).is_none());
    }

    #[test]
    fn concurrent_creation_yields_one_entry_per_tag() {
        let index = Arc::new(HashIndex::new(1));
        let threads: Vec<_> = (0..4)
            .map(|t| {
                let index = index.clone();
                std::thread::spawn(move || {
                    for tag in 0..64u64 {
                        let slot = index.find_or_create(tag << TAG_SHIFT);
                        slot.try_update(Address::new(1, 64 + t * 8));
                    }
                })
            })
            .collect();
        threads.into_iter().for_each(|t| t.join().unwrap());
        let mut seen = std::collections::HashMap::new();
        let mut bucket = Some(&index.table().buckets[0]);
        while let Some(b) = bucket {
            for atomic in &b.entries {
                let entry = Entry(atomic.load(Ordering::Acquire));
                if !entry.unused() {
                    *seen.entry(entry.tag()).or_insert(0) += 1;
                }
            }
            bucket = Table::next(b);
        }
        assert_eq!(seen.len(), 64);
        assert!(seen.values().all(|&n| n == 1));
    }

    #[test]
    fn try_clear_removes_slot_and_rejects_stale_snapshot() {
        let index = HashIndex::new(4);
        let hash = 7u64 << TAG_SHIFT | 1;
        let slot = index.find_or_create(hash);
        let rc = Address::new(1, 64).to_read_cache();
        assert!(slot.try_update(rc));
        let stale = slot;
        let current = index.find(hash).unwrap();
        assert_eq!(current.entry.address(), rc);
        assert!(!stale.try_clear());
        assert!(current.try_clear());
        assert!(index.find(hash).is_none());
        let recreated = index.find_or_create(hash);
        assert_eq!(recreated.entry.address(), Address::INVALID);
    }

    #[test]
    fn checkpoint_and_split_drop_cold_only_read_cache_entries() {
        let dir = std::env::temp_dir().join(format!(
            "raster-index-cold-rc-{}",
            super::super::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(2);
        let live_hash = 3u64 << TAG_SHIFT;
        let cold_hash = 5u64 << TAG_SHIFT;
        let live_addr = Address::new(2, 64);
        let cold_rc = Address::new(1, 64).to_read_cache();
        assert!(index.find_or_create(live_hash).try_update(live_addr));
        assert!(index.find_or_create(cold_hash).try_update(cold_rc));

        let resolve = |address: Address| {
            if address == cold_rc {
                Address::INVALID
            } else {
                address
            }
        };
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        index.write_checkpoint(&ht, &ofb, &resolve).unwrap();
        let restored = HashIndex::new(2);
        restored.read_checkpoint(&ht, &ofb).unwrap();
        assert_eq!(restored.find(live_hash).unwrap().entry.address(), live_addr);
        assert!(restored.find(cold_hash).is_none());

        let grown = Table::new(4);
        index.table().split_chunk(
            &grown,
            0,
            &|address| {
                assert_eq!(address, live_addr);
                Route::Side {
                    upper: false,
                    other: None,
                }
            },
            &resolve,
        );
        assert_eq!(grown.find(live_hash).unwrap().entry.address(), live_addr);
        assert!(grown.find(cold_hash).is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn count_linked_overflow_buckets(table: &Table) -> u64 {
        let mut count = 0u64;
        for primary in &table.buckets {
            let mut next = Table::next(primary);
            while let Some(bucket) = next {
                count += 1;
                next = Table::next(bucket);
            }
        }
        count
    }

    #[test]
    fn gc_reclaims_all_empty_overflow_buckets_via_epoch() {
        let index = HashIndex::new(1);
        let epoch = LightEpoch::new();
        let reader = epoch.reserve().unwrap();
        epoch.protect(&reader);

        // 28 distinct tags in 1 primary bucket => primary + 3 overflow buckets.
        for tag in 0..28u64 {
            let hash = tag << TAG_SHIFT;
            assert!(
                index
                    .find_or_create(hash)
                    .try_update(Address::new(1, 64 + tag * 8))
            );
        }
        assert_eq!(index.overflow_bucket_count(), 3);
        assert_eq!(count_linked_overflow_buckets(index.table()), 3);

        let mut retired = RetiredBuckets::default();
        index.garbage_collect_chunk(0, Address::new(2, 0), &|a| a, &mut retired);
        assert_eq!(retired.len(), 3);
        assert_eq!(index.overflow_bucket_count(), 0);
        assert_eq!(count_linked_overflow_buckets(index.table()), 0);

        index.retire_buckets(&epoch, retired);
        let stats = index.stats();
        assert_eq!(stats.primary_buckets, 1);
        assert_eq!(stats.overflow_buckets, 0);
        assert_eq!(stats.pending_reclaim_overflow_buckets, 3);
        assert_eq!(stats.reclaimed_overflow_buckets, 0);

        // Advancing the reader past the retirement epoch frees the buckets.
        epoch.protect_and_drain(&reader);
        let stats = index.stats();
        assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
        assert_eq!(stats.reclaimed_overflow_buckets, 3);
        epoch.release(reader);
    }

    #[test]
    fn gc_unlinks_empty_middle_and_tail_buckets_preserving_live_entries() {
        let index = HashIndex::new(1);
        let begin = Address::new(5, 0);
        // 35 distinct tags across primary + 4 overflow buckets (B1..B4).
        // Keep primary (0..7), B2 (14..21), and B4 (28..35) live; expire B1 (7..14) and B3 (21..28).
        for tag in 0..35u64 {
            let live = tag < 7 || (14..21).contains(&tag) || tag >= 28;
            let addr = if live {
                Address::new(5, 64 + tag * 8)
            } else {
                Address::new(1, 64 + tag * 8)
            };
            assert!(index.find_or_create(tag << TAG_SHIFT).try_update(addr));
        }
        assert_eq!(index.overflow_bucket_count(), 4);
        assert_eq!(count_linked_overflow_buckets(index.table()), 4);

        let mut retired = RetiredBuckets::default();
        index.garbage_collect_chunk(0, begin, &|a| a, &mut retired);
        assert_eq!(retired.len(), 2);
        assert_eq!(index.overflow_bucket_count(), 2);
        assert_eq!(count_linked_overflow_buckets(index.table()), 2);
        drop(retired);

        for tag in 0..35u64 {
            let live = tag < 7 || (14..21).contains(&tag) || tag >= 28;
            let found = index.find(tag << TAG_SHIFT).map(|s| s.entry.address());
            if live {
                assert_eq!(found, Some(Address::new(5, 64 + tag * 8)));
            } else {
                assert_eq!(found, None);
            }
        }
    }

    #[test]
    fn concurrent_find_create_append_and_gc_reclamation_with_tag_zero() {
        use std::sync::atomic::AtomicBool;

        let index = Arc::new(HashIndex::new(2));
        let epoch = Arc::new(LightEpoch::new());
        let done = Arc::new(AtomicBool::new(false));
        let live_begin = Address::new(10, 0);

        // Seed live keys (including tag == 0 in bucket 0) that must never be lost.
        for bucket in 0..2u64 {
            for tag in [0u64, 1, 2] {
                let hash = (tag << TAG_SHIFT) | bucket;
                assert!(
                    index
                        .find_or_create(hash)
                        .try_update(Address::new(10, 64 + (tag * 2 + bucket) * 8))
                );
            }
        }
        // Pre-seed enough expired entries in bucket 0 (with tags disjoint from
        // churners' `10..=73` and `200..=201`) so at least one overflow bucket
        // is guaranteed to exist before `gc_thread` begins reclaiming.
        for i in 0..8u64 {
            let tag = 300 + i;
            let hash = tag << TAG_SHIFT;
            assert!(
                index
                    .find_or_create(hash)
                    .try_update(Address::new(1, 64 + i * 8))
            );
        }

        let gc_thread = {
            let index = index.clone();
            let epoch = epoch.clone();
            let done = done.clone();
            std::thread::spawn(move || {
                let slot = epoch.reserve().unwrap();
                while !done.load(Ordering::Acquire) {
                    epoch.protect_and_drain(&slot);
                    let mut retired = RetiredBuckets::default();
                    index.garbage_collect_chunk(0, live_begin, &|a| a, &mut retired);
                    index.retire_buckets(&epoch, retired);
                    std::thread::yield_now();
                }
                epoch.release(slot);
            })
        };

        let churners: Vec<_> = (0..2u64)
            .map(|tid| {
                let index = index.clone();
                let epoch = epoch.clone();
                std::thread::spawn(move || {
                    let slot = epoch.reserve().unwrap();
                    for round in 0..12u64 {
                        epoch.protect_and_drain(&slot);
                        // Mix expired tags (cleared by GC) and tag == 0 lookups/updates.
                        for i in 0..16u64 {
                            let tag = 10 + tid * 32 + i + (round % 2) * 16;
                            let hash = (tag << TAG_SHIFT) | (i & 1);
                            let s = index.find_or_create(hash);
                            let _ = s.try_update(Address::new(1, 64 + i * 8));
                        }
                        // Exercise tag == 0 (shares tag bits with RETIRED_SLOT).
                        let zero_hash = tid & 1;
                        let found = index.find(zero_hash).expect("live tag 0 present");
                        assert_eq!(found.entry.address(), Address::new(10, 64 + (tid & 1) * 8));
                        // Also exercise create + try_clear under concurrent GC.
                        let scratch = index.find_or_create((200 + tid) << TAG_SHIFT);
                        let _ = scratch.try_clear();
                    }
                    epoch.release(slot);
                })
            })
            .collect();

        for t in churners {
            t.join().unwrap();
        }
        done.store(true, Ordering::Release);
        gc_thread.join().unwrap();

        // Final GC pass clears all remaining expired entries and reclaims emptied buckets.
        let slot = epoch.reserve().unwrap();
        epoch.protect_and_drain(&slot);
        let mut retired = RetiredBuckets::default();
        index.garbage_collect_chunk(0, live_begin, &|a| a, &mut retired);
        index.retire_buckets(&epoch, retired);
        epoch.protect_and_drain(&slot);
        epoch.release(slot);
        epoch.drain_all();

        let stats = index.stats();
        assert_eq!(
            stats.overflow_buckets,
            count_linked_overflow_buckets(index.table())
        );
        assert_eq!(stats.overflow_buckets, 0);
        assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
        assert!(stats.reclaimed_overflow_buckets > 0);
        // Every seeded live key (including tag == 0) is still intact.
        for bucket in 0..2u64 {
            for tag in [0u64, 1, 2] {
                let hash = (tag << TAG_SHIFT) | bucket;
                assert_eq!(
                    index.find(hash).map(|s| s.entry.address()),
                    Some(Address::new(10, 64 + (tag * 2 + bucket) * 8))
                );
            }
        }
    }

    #[test]
    fn concurrent_gc_threads_on_same_chunk_retire_each_bucket_once() {
        use std::sync::Barrier;

        let index = Arc::new(HashIndex::new(1));
        let epoch = Arc::new(LightEpoch::new());
        for tag in 0..35u64 {
            assert!(
                index
                    .find_or_create(tag << TAG_SHIFT)
                    .try_update(Address::new(1, 64 + tag * 8))
            );
        }
        assert_eq!(index.overflow_bucket_count(), 4);

        let barrier = Arc::new(Barrier::new(2));
        let handles: Vec<_> = (0..2)
            .map(|_| {
                let index = index.clone();
                let epoch = epoch.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let slot = epoch.reserve().unwrap();
                    epoch.protect_and_drain(&slot);
                    barrier.wait();
                    let mut retired = RetiredBuckets::default();
                    index.garbage_collect_chunk(0, Address::new(2, 0), &|a| a, &mut retired);
                    let count = retired.len();
                    index.retire_buckets(&epoch, retired);
                    epoch.release(slot);
                    count
                })
            })
            .collect();
        let total_retired: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
        epoch.drain_all();

        assert_eq!(total_retired, 4);
        assert_eq!(index.overflow_bucket_count(), 0);
        assert_eq!(count_linked_overflow_buckets(index.table()), 0);
        let stats = index.stats();
        assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
        assert_eq!(stats.reclaimed_overflow_buckets, 4);
    }

    #[test]
    fn split_chunk_tracks_overflow_bucket_count() {
        let index = HashIndex::new(1);
        for tag in 0..20u64 {
            assert!(
                index
                    .find_or_create(tag << TAG_SHIFT)
                    .try_update(Address::new(2, 64 + tag * 8))
            );
        }
        assert_eq!(index.overflow_bucket_count(), 2);

        let grown = Table::new(2);
        index.table().split_chunk(
            &grown,
            0,
            &|address| Route::Side {
                upper: (address.offset() / 8) % 2 == 1,
                other: None,
            },
            &|a| a,
        );
        // 10 entries in lower (1 overflow) + 10 entries in upper (1 overflow) = 2 overflow buckets.
        assert_eq!(grown.overflow_bucket_count(), 2);
        assert_eq!(count_linked_overflow_buckets(&grown), 2);
    }

    #[cfg(feature = "stats")]
    #[test]
    fn op_stats_track_find_create_update_clear_reload_and_store() {
        let index = HashIndex::new(4);
        assert_eq!(
            index.op_stats(),
            super::super::stats::HashIndexOpStats::default()
        );

        let h1 = 1u64 << TAG_SHIFT;
        let h2 = 2u64 << TAG_SHIFT | 1;
        assert!(index.find(h1).is_none());

        let s1 = index.find_or_create(h1);
        assert!(s1.try_update(Address::new(1, 64)));
        // Stale update fails and counts as a failed try_update call.
        assert!(!s1.try_update(Address::new(1, 128)));

        // Reload preserves stats tracking.
        let reloaded = s1.reload();
        assert_eq!(reloaded.entry.address(), Address::new(1, 64));
        assert!(reloaded.try_update(Address::new(1, 192)));
        let found = index.find(h1).unwrap();
        assert!(found.try_clear());

        // Recovery store increments update_entry_calls.
        let s2 = index.find_or_create(h2);
        s2.store(Address::new(2, 64));

        let stats = index.op_stats();
        assert_eq!(stats.find_entry_calls, 2);
        assert_eq!(stats.find_entry_success_count, 1);
        assert_eq!(stats.find_or_create_entry_calls, 2);
        assert_eq!(stats.try_update_entry_calls, 4);
        assert_eq!(stats.try_update_entry_success_count, 3);
        assert_eq!(stats.update_entry_calls, 1);

        index.disable_stats_collection();
        let _ = index.find(h2);
        let _ = index.find_or_create(3u64 << TAG_SHIFT);
        s2.store(Address::new(2, 128));
        assert_eq!(index.op_stats(), stats);

        index.enable_stats_collection();
        index.reset_op_stats();
        assert_eq!(
            index.op_stats(),
            super::super::stats::HashIndexOpStats::default()
        );
    }
}

#[cfg(test)]
mod checkpoint_tests {
    use super::*;

    #[test]
    fn checkpoint_round_trip_with_overflow_and_tentative_entries() {
        let dir = std::env::temp_dir().join(format!("raster-index-ckpt-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(2);
        for tag in 0..40u64 {
            let slot = index.find_or_create(tag << TAG_SHIFT | (tag & 1));
            slot.try_update(Address::new(3, 64 + tag * 24));
        }
        // A leftover tentative entry must not survive recovery.
        index.table().buckets[0].entries[0]
            .store(Entry::new(Address::INVALID, 99, true).0, Ordering::Release);
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        assert!(index.write_checkpoint(&ht, &ofb, &|a| a).unwrap() > 0);
        let restored = HashIndex::new(2);
        restored.read_checkpoint(&ht, &ofb).unwrap();
        for tag in 1..40u64 {
            let slot = restored.find(tag << TAG_SHIFT | (tag & 1)).unwrap();
            assert_eq!(slot.entry.address(), Address::new(3, 64 + tag * 24));
        }
        assert!(restored.find(99 << TAG_SHIFT).is_none());
        // A different configured size is replaced by the checkpoint's size.
        let resized = HashIndex::new(4);
        resized.read_checkpoint(&ht, &ofb).unwrap();
        assert_eq!(resized.buckets(), 2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn write_table_v2_buffered(
        table: &Table,
        ht: &Path,
        ofb: &Path,
        resolve: Resolve<'_>,
    ) -> io::Result<IndexCheckpointSummary> {
        assert!(table.buckets.len() >= 64);
        let parts = table.checkpoint_parts();
        let ht_file = File::create(ht)?;
        let mut header = AlignedDirectBuf::new(HEADER_SIZE_V2);
        let bytes = header.as_mut_slice(HEADER_SIZE_V2);
        fill_v2_header(bytes, table.buckets(), parts);
        crate::core::file_io::write_all_at(&ht_file, bytes, 0)?;
        let summary = table.write_checkpoint_v2_parts(&ht_file, ofb, parts, Some(resolve))?;
        sync_parent_dirs(ht, ofb)?;
        Ok(summary)
    }

    #[test]
    fn direct_checkpoint_round_trip_small_and_fallback() {
        let dir = std::env::temp_dir().join(format!(
            "raster-index-direct-small-{}",
            super::super::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        // buckets < 64 falls back to v1 even when `direct == true`.
        let small = HashIndex::new(16);
        let small_hash = 5u64 << TAG_SHIFT | 3;
        let small_addr = Address::new(2, 64);
        assert!(small.find_or_create(small_hash).try_update(small_addr));
        let (ht_small, ofb_small) = (dir.join("small_ht.dat"), dir.join("small_ofb.dat"));
        assert_eq!(
            small
                .write_checkpoint_with_direct(&ht_small, &ofb_small, None, true)
                .unwrap()
                .ofb_count,
            0
        );
        let header_bytes = std::fs::read(&ht_small).unwrap();
        assert_eq!(
            u64::from_le_bytes(header_bytes[..8].try_into().unwrap()),
            CHECKPOINT_MAGIC
        );
        let restored_small = HashIndex::new(16);
        restored_small
            .read_checkpoint(&ht_small, &ofb_small)
            .unwrap();
        assert_eq!(
            restored_small.find(small_hash).unwrap().entry.address(),
            small_addr
        );

        // buckets == 64: exercises both `write_checkpoint_with_direct(..., true)`
        // and the v2 4096-byte-header + aligned-chunk path with overflow & read-cache.
        let index = HashIndex::new(64);
        let cold_rc = Address::new(1, 64).to_read_cache();
        let live_rc = Address::new(1, 128).to_read_cache();
        let live_log = Address::new(4, 256);
        for tag in 0..20u64 {
            let hash = (tag << TAG_SHIFT) | 7;
            let addr = Address::new(3, 64 + tag * 24);
            assert!(index.find_or_create(hash).try_update(addr));
        }
        let rc_hash = 30u64 << TAG_SHIFT | 7;
        let cold_hash = 31u64 << TAG_SHIFT | 7;
        assert!(index.find_or_create(rc_hash).try_update(live_rc));
        assert!(index.find_or_create(cold_hash).try_update(cold_rc));

        let resolve = |addr: Address| {
            if addr == live_rc {
                live_log
            } else if addr == cold_rc {
                Address::INVALID
            } else {
                addr
            }
        };

        let (ht_direct, ofb_direct) = (dir.join("direct_ht.dat"), dir.join("direct_ofb.dat"));
        let summary = index
            .write_checkpoint_with_direct(&ht_direct, &ofb_direct, Some(&resolve), true)
            .unwrap();
        assert!(summary.ofb_count > 0);
        let restored = HashIndex::new(8);
        restored.read_checkpoint(&ht_direct, &ofb_direct).unwrap();
        assert_eq!(restored.buckets(), 64);
        for tag in 0..20u64 {
            assert_eq!(
                restored
                    .find((tag << TAG_SHIFT) | 7)
                    .unwrap()
                    .entry
                    .address(),
                Address::new(3, 64 + tag * 24)
            );
        }
        assert_eq!(restored.find(rc_hash).unwrap().entry.address(), live_log);
        assert!(restored.find(cold_hash).is_none());

        // Also test the v2 format writer/reader explicitly on all platforms.
        let (ht_v2, ofb_v2) = (dir.join("v2_ht.dat"), dir.join("v2_ofb.dat"));
        assert_eq!(
            write_table_v2_buffered(index.table(), &ht_v2, &ofb_v2, &resolve).unwrap(),
            summary
        );
        let v2_bytes = std::fs::read(&ht_v2).unwrap();
        assert_eq!(v2_bytes.len(), HEADER_SIZE_V2 + 64 * 64);
        assert_eq!(
            u64::from_le_bytes(v2_bytes[..8].try_into().unwrap()),
            CHECKPOINT_MAGIC_V2
        );
        let restored_v2 = HashIndex::new(4);
        restored_v2.read_checkpoint(&ht_v2, &ofb_v2).unwrap();
        assert_eq!(restored_v2.buckets(), 64);
        assert_eq!(restored_v2.find(rc_hash).unwrap().entry.address(), live_log);
        assert!(restored_v2.find(cold_hash).is_none());
        for tag in 0..20u64 {
            assert_eq!(
                restored_v2
                    .find((tag << TAG_SHIFT) | 7)
                    .unwrap()
                    .entry
                    .address(),
                Address::new(3, 64 + tag * 24)
            );
        }

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn direct_v2_multi_part_round_trip() {
        let dir = std::env::temp_dir().join(format!(
            "raster-index-v2-parts-{}",
            super::super::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(1 << 17);
        assert_eq!(index.table().checkpoint_parts(), 2);
        let buckets = [5u64, (1 << 16) + 9];
        for &bucket in &buckets {
            for tag in 0..20u64 {
                assert!(
                    index
                        .find_or_create((tag << TAG_SHIFT) | bucket)
                        .try_update(Address::new(2, 64 + tag * 24 + bucket))
                );
            }
        }
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        assert_eq!(
            write_table_v2_buffered(index.table(), &ht, &ofb, &|a| a)
                .unwrap()
                .ofb_count,
            4
        );
        assert_eq!(
            std::fs::metadata(&ht).unwrap().len(),
            HEADER_SIZE_V2 as u64 + (1u64 << 17) * 64
        );
        let restored = HashIndex::new(1 << 17);
        restored.read_checkpoint(&ht, &ofb).unwrap();
        for &bucket in &buckets {
            for tag in 0..20u64 {
                assert_eq!(
                    restored
                        .find((tag << TAG_SHIFT) | bucket)
                        .unwrap()
                        .entry
                        .address(),
                    Address::new(2, 64 + tag * 24 + bucket)
                );
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn read_checkpoint_rejects_truncated_v2_and_bad_magic() {
        let dir = std::env::temp_dir().join(format!(
            "raster-index-invalid-{}",
            super::super::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let ofb = dir.join("ofb.dat");

        // Truncated v2 header (100 bytes < 4096).
        let ht_trunc = dir.join("trunc_ht.dat");
        let mut trunc = vec![0u8; 100];
        trunc[0..8].copy_from_slice(&CHECKPOINT_MAGIC_V2.to_le_bytes());
        trunc[8..16].copy_from_slice(&64u64.to_le_bytes());
        trunc[16..24].copy_from_slice(&1u64.to_le_bytes());
        std::fs::write(&ht_trunc, &trunc).unwrap();
        let table = HashIndex::new(64);
        let err = table.read_checkpoint(&ht_trunc, &ofb).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        // Invalid magic with huge power-of-two bucket count must fail before resizing.
        let ht_bad = dir.join("bad_ht.dat");
        let mut bad = Vec::with_capacity(24);
        bad.extend_from_slice(&0xBAD0_0000_0000_0001u64.to_le_bytes());
        bad.extend_from_slice(&(1u64 << 50).to_le_bytes());
        bad.extend_from_slice(&1u64.to_le_bytes());
        std::fs::write(&ht_bad, &bad).unwrap();
        let small = HashIndex::new(8);
        let err = small.read_checkpoint(&ht_bad, &ofb).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(small.buckets(), 8);

        // Valid magic with huge power-of-two bucket count on a small file must fail
        // before resizing (no OOM).
        let ht_huge = dir.join("huge_ht.dat");
        let mut huge = Vec::with_capacity(24);
        huge.extend_from_slice(&CHECKPOINT_MAGIC.to_le_bytes());
        huge.extend_from_slice(&(1u64 << 50).to_le_bytes());
        huge.extend_from_slice(&1u64.to_le_bytes());
        std::fs::write(&ht_huge, &huge).unwrap();
        let err = small.read_checkpoint(&ht_huge, &ofb).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(small.buckets(), 8);

        // Non-zero byte in v2 header padding must be rejected.
        let ht_pad = dir.join("bad_pad_ht.dat");
        let mut bad_pad = vec![0u8; HEADER_SIZE_V2 + 64 * 64];
        fill_v2_header(&mut bad_pad, 64, 1);
        bad_pad[100] = 1;
        std::fs::write(&ht_pad, &bad_pad).unwrap();
        let err = HashIndex::new(64)
            .read_checkpoint(&ht_pad, &ofb)
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn read_checkpoint_verified_checks_entries_retired_slots_and_invalid_addr() {
        let dir = std::env::temp_dir().join(format!(
            "raster-index-verify-entries-{}",
            super::super::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let valid_boundary =
            |a: Address| !a.in_read_cache() && a.offset() < 4096 && a.offset().is_multiple_of(8);
        let final_address = Address::new(2, 128);

        // Valid checkpoint containing: live address, non-tentative Address::INVALID
        // (left by find_or_create before CAS), and RETIRED_SLOT (tentative + bit 62).
        let index = HashIndex::new(4);
        let live_hash = 1u64 << TAG_SHIFT;
        let empty_hash = 2u64 << TAG_SHIFT;
        assert!(
            index
                .find_or_create(live_hash)
                .try_update(Address::new(1, 64))
        );
        let _ = index.find_or_create(empty_hash); // clears tentative, leaves Address::INVALID
        index.table().buckets[0].entries[2].store(RETIRED_SLOT, Ordering::Release);

        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        let summary = index
            .write_checkpoint_with_direct(&ht, &ofb, None, false)
            .unwrap();
        let verify = CheckpointVerify {
            expected_table_size: 4,
            expected_ofb_count: summary.ofb_count,
            expected_ht_crc: summary.ht_crc,
            expected_ofb_crc: summary.ofb_crc,
            final_address,
            valid_record_boundary: &valid_boundary,
        };
        let restored = HashIndex::new(4);
        restored
            .read_checkpoint_verified(&ht, &ofb, &verify)
            .unwrap();
        assert_eq!(
            restored.find(live_hash).unwrap().entry.address(),
            Address::new(1, 64)
        );
        assert_eq!(
            restored.find(empty_hash).unwrap().entry.address(),
            Address::INVALID
        );
        assert_eq!(
            restored.table().buckets[0].entries[2].load(Ordering::Relaxed),
            0
        );

        // Each corrupt non-tentative entry (even with a matching CRC) must be rejected.
        let bad_entries = [
            Entry::new(final_address, 3, false).0,       // == final_address
            Entry::new(Address::new(1, 65), 3, false).0, // unaligned offset
            Entry::new(Address::new(1, 64).to_read_cache(), 3, false).0, // read-cache bit
            Entry::new(Address::new(1, 64), 3, false).0 | RESERVED_BIT, // reserved bit 62
        ];
        for (i, bad_word) in bad_entries.into_iter().enumerate() {
            let bad_index = HashIndex::new(4);
            bad_index.table().buckets[0].entries[0].store(bad_word, Ordering::Release);
            let (bht, bofb) = (
                dir.join(format!("bad_{i}_ht.dat")),
                dir.join(format!("bad_{i}_ofb.dat")),
            );
            let bad_summary = bad_index
                .write_checkpoint_with_direct(&bht, &bofb, None, false)
                .unwrap();
            let bad_verify = CheckpointVerify {
                expected_table_size: 4,
                expected_ofb_count: bad_summary.ofb_count,
                expected_ht_crc: bad_summary.ht_crc,
                expected_ofb_crc: bad_summary.ofb_crc,
                final_address,
                valid_record_boundary: &valid_boundary,
            };
            let err = HashIndex::new(4)
                .read_checkpoint_verified(&bht, &bofb, &bad_verify)
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "bad entry case {i}");
        }

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn index_checkpoint_v1_v2_compat_and_header_validation() {
        let dir = std::env::temp_dir().join(format!(
            "raster-ckpt-v1-v2-compat-{}",
            super::super::guid::Guid::new()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(64);
        let live_rc = Address::new(1, 64).to_read_cache();
        let live_log = Address::new(4, 128);
        let cold_rc = Address::new(1, 192).to_read_cache();

        for tag in 0..20u64 {
            let hash = (tag << 48) | 5;
            assert!(
                index
                    .find_or_create(hash)
                    .try_update(Address::new(2, 64 + tag * 24))
            );
        }
        let live_rc_hash = (30u64 << 48) | 5;
        let cold_rc_hash = (31u64 << 48) | 5;
        assert!(index.find_or_create(live_rc_hash).try_update(live_rc));
        assert!(index.find_or_create(cold_rc_hash).try_update(cold_rc));

        let (ht_v1, ofb) = (dir.join("v1_ht.dat"), dir.join("ofb.dat"));
        let ofb_count = index
            .write_checkpoint(&ht_v1, &ofb, &|addr| {
                if addr == live_rc {
                    live_log
                } else if addr == cold_rc {
                    Address::INVALID
                } else {
                    addr
                }
            })
            .unwrap();
        assert!(ofb_count > 0);

        let v1_bytes = std::fs::read(&ht_v1).unwrap();
        assert_eq!(
            u64::from_le_bytes(v1_bytes[..8].try_into().unwrap()),
            CHECKPOINT_MAGIC
        );
        let restored_v1 = HashIndex::new(8);
        restored_v1.read_checkpoint(&ht_v1, &ofb).unwrap();
        assert_eq!(restored_v1.buckets(), 64);
        assert_eq!(
            restored_v1.find(live_rc_hash).unwrap().entry.address(),
            live_log
        );
        assert!(restored_v1.find(cold_rc_hash).is_none());

        let ht_v2 = dir.join("v2_ht.dat");
        let mut v2_bytes = vec![0u8; HEADER_SIZE_V2 + v1_bytes.len() - 24];
        v2_bytes[0..8].copy_from_slice(&CHECKPOINT_MAGIC_V2.to_le_bytes());
        v2_bytes[8..24].copy_from_slice(&v1_bytes[8..24]);
        v2_bytes[HEADER_SIZE_V2..].copy_from_slice(&v1_bytes[24..]);
        std::fs::write(&ht_v2, &v2_bytes).unwrap();

        let restored_v2 = HashIndex::new(4);
        restored_v2.read_checkpoint(&ht_v2, &ofb).unwrap();
        assert_eq!(restored_v2.buckets(), 64);
        for tag in 0..20u64 {
            assert_eq!(
                restored_v2.find((tag << 48) | 5).unwrap().entry.address(),
                Address::new(2, 64 + tag * 24)
            );
        }
        assert_eq!(
            restored_v2.find(live_rc_hash).unwrap().entry.address(),
            live_log
        );
        assert!(restored_v2.find(cold_rc_hash).is_none());

        let ht_trunc = dir.join("trunc_v2_ht.dat");
        std::fs::write(&ht_trunc, &v2_bytes[..512]).unwrap();
        let trunc_err = HashIndex::new(64)
            .read_checkpoint(&ht_trunc, &ofb)
            .unwrap_err();
        assert_eq!(trunc_err.kind(), io::ErrorKind::UnexpectedEof);

        let ht_bad = dir.join("bad_magic_ht.dat");
        let mut bad = [0u8; 24];
        bad[0..8].copy_from_slice(&0xDEAD_BEEF_DEAD_BEEFu64.to_le_bytes());
        bad[8..16].copy_from_slice(&(1u64 << 50).to_le_bytes());
        bad[16..24].copy_from_slice(&1u64.to_le_bytes());
        std::fs::write(&ht_bad, bad).unwrap();
        let untouched = HashIndex::new(8);
        let bad_err = untouched.read_checkpoint(&ht_bad, &ofb).unwrap_err();
        assert_eq!(bad_err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(untouched.buckets(), 8);

        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod parallel_checkpoint_tests {
    use super::*;

    #[test]
    fn multi_part_checkpoint_round_trips_overflow_in_every_part() {
        let dir = std::env::temp_dir().join(format!("raster-index-parts-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(1 << 17);
        assert_eq!(index.table().checkpoint_parts(), 2);
        // Twenty tags in a bucket of each part force overflow chains in both.
        let buckets = [5u64, (1 << 16) + 9];
        for &bucket in &buckets {
            for tag in 0..20u64 {
                let slot = index.find_or_create(tag << TAG_SHIFT | bucket);
                slot.try_update(Address::new(2, 64 + tag * 24 + bucket));
            }
        }
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        assert_eq!(index.write_checkpoint(&ht, &ofb, &|a| a).unwrap(), 4);
        let restored = HashIndex::new(1 << 17);
        restored.read_checkpoint(&ht, &ofb).unwrap();
        for &bucket in &buckets {
            for tag in 0..20u64 {
                let slot = restored.find(tag << TAG_SHIFT | bucket).unwrap();
                assert_eq!(
                    slot.entry.address(),
                    Address::new(2, 64 + tag * 24 + bucket)
                );
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod checkpoint_timing {
    use super::*;

    /// `cargo test --release --lib checkpoint_timing -- --ignored --nocapture`
    #[test]
    #[ignore = "timing only"]
    fn time_large_index_checkpoint() {
        let dir = std::env::temp_dir().join(format!("raster-index-time-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let index = HashIndex::new(1 << 22);
        for key in 0..4_000_000u64 {
            let hash = key.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            index.find_or_create(hash).try_update(Address::new(1, 64));
        }
        let (ht, ofb) = (dir.join("ht.dat"), dir.join("ofb.dat"));
        for _ in 0..3 {
            let started = std::time::Instant::now();
            index.write_checkpoint(&ht, &ofb, &|a| a).unwrap();
            eprintln!("write_checkpoint: {:?}", started.elapsed());
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
