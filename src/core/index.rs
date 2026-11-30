//! In-memory hash index (FASTER `mem_index.h`, `hash_bucket.h`).
//!
//! Each 64-byte bucket holds seven 8-byte entries and an overflow pointer.
//! Entry: `address:48 | tag:14 | reserved:1 | tentative:1`. Lookups only load;
//! publication is one CAS. Emptied overflow buckets are sealed, marked,
//! unlinked during garbage collection, and freed after epoch reclamation.
use super::address::Address;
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
const TENTATIVE: u64 = 1 << 63;
/// Sentinel written into every empty slot of an overflow bucket being retired
/// so concurrent `find_or_create` cannot claim it via `CAS(0 -> tentative)`.
/// Uses reserved bit 62 alongside `TENTATIVE` so `unused()` is false,
/// `tentative()` is true, and it never equals any valid `Entry`.
const RETIRED_SLOT: u64 = TENTATIVE | (1 << 62);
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
    _table: PhantomData<&'a Table>,
}

impl<'a> Slot<'a> {
    #[inline(always)]
    fn new(atomic: &'a AtomicU64, entry: Entry) -> Self {
        Self {
            atomic: NonNull::from(atomic),
            entry,
            _table: PhantomData,
        }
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
    }

    /// The slot with its current entry.
    #[inline]
    pub fn reload(&self) -> Self {
        Self {
            atomic: self.atomic,
            entry: Entry(self.atomic().load(Ordering::Acquire)),
            _table: PhantomData,
        }
    }

    /// Publishes `address` if the slot still holds the observed entry.
    #[inline(always)]
    pub fn try_update(&self, address: Address) -> bool {
        let desired = Entry::new(address, self.entry.tag(), false);
        self.atomic()
            .compare_exchange(self.entry.0, desired.0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Clears the slot to unused if it still holds the observed entry.
    #[inline(always)]
    pub fn try_clear(&self) -> bool {
        self.atomic()
            .compare_exchange(self.entry.0, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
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
        let len = buckets.max(1).next_power_of_two();
        Self {
            buckets: (0..len).map(|_| Bucket::default()).collect(),
            mask: len - 1,
            overflow_buckets: AtomicU64::new(0),
        }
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

impl Table {
    pub fn buckets(&self) -> u64 {
        self.mask + 1
    }

    /// Writes a fuzzy copy of the table: `ht` holds a header and the main
    /// buckets, and each of the table's parts writes its overflow buckets to
    /// `<ofb stem>.<part>.dat`, with links stored as 1-based positions in that
    /// file. Concurrent updates may or may not
    /// be captured; recovery replays the log from the checkpoint start to
    /// repair the difference. Read-cache entries are written as the log
    /// address behind them. Returns the number of overflow buckets written.
    pub fn write_checkpoint(&self, ht: &Path, ofb: &Path, resolve: Resolve<'_>) -> io::Result<u64> {
        use std::os::unix::fs::FileExt;
        let parts = self.checkpoint_parts();
        let ht = File::create(ht)?;
        let mut header = Vec::with_capacity(24);
        for word in [CHECKPOINT_MAGIC, self.buckets(), parts as u64] {
            header.extend_from_slice(&word.to_le_bytes());
        }
        ht.write_all_at(&header, 0)?;
        let total = (0..parts)
            .map(|part| self.write_part(&ht, &Self::overflow_path(ofb, part), part, parts, resolve))
            .sum::<io::Result<u64>>()?;
        ht.sync_all()?;
        Ok(total)
    }

    fn checkpoint_parts(&self) -> usize {
        (self.buckets.len() >> 16).clamp(1, 8)
    }

    fn part_range(&self, part: usize, parts: usize) -> std::ops::Range<usize> {
        let len = self.buckets.len();
        len * part / parts..len * (part + 1) / parts
    }

    fn overflow_path(ofb: &Path, part: usize) -> std::path::PathBuf {
        let stem = ofb.file_stem().and_then(|s| s.to_str()).unwrap_or("ofb");
        ofb.with_file_name(format!("{stem}.{part}.dat"))
    }

    fn write_part(
        &self,
        ht: &File,
        ofb: &Path,
        part: usize,
        parts: usize,
        resolve: Resolve<'_>,
    ) -> io::Result<u64> {
        use std::os::unix::fs::FileExt;
        const CHUNK_BUCKETS: usize = 1 << 14;
        let push = |out: &mut Vec<u64>, bucket: &Bucket, has_next: bool, count: &mut u64| {
            let mut words = [0u64; ENTRIES + 1];
            for (word, atomic) in words.iter_mut().zip(&bucket.entries) {
                *word = resolved(Entry(atomic.load(Ordering::Acquire)), resolve).0;
            }
            if has_next {
                *count += 1;
                words[ENTRIES] = *count;
            }
            out.extend_from_slice(&words);
        };
        let mut ofb_out = File::create(ofb)?;
        let range = self.part_range(part, parts);
        let mut main = Vec::with_capacity(CHUNK_BUCKETS * 8);
        let mut overflow = Vec::new();
        let mut count = 0u64;
        let mut index = range.start;
        for chunk in self.buckets[range].chunks(CHUNK_BUCKETS) {
            main.clear();
            for bucket in chunk {
                let mut next = Self::next(bucket);
                push(&mut main, bucket, next.is_some(), &mut count);
                while let Some(bucket) = next {
                    next = Self::next(bucket);
                    push(&mut overflow, bucket, next.is_some(), &mut count);
                }
            }
            ht.write_all_at(&words_as_bytes(&main), 24 + index as u64 * 64)?;
            index += chunk.len();
            if overflow.len() >= CHUNK_BUCKETS * 8 {
                ofb_out.write_all(&words_as_bytes(&overflow))?;
                overflow.clear();
            }
        }
        ofb_out.write_all(&words_as_bytes(&overflow))?;
        ofb_out.sync_all()?;
        Ok(count)
    }

    /// Loads a checkpoint written by [`Table::write_checkpoint`] into this
    /// empty table and clears tentative entries.
    pub fn read_checkpoint(&self, ht: &Path, ofb: &Path) -> io::Result<()> {
        use std::io::Read;
        let invalid = |what: &str| io::Error::new(io::ErrorKind::InvalidData, what.to_string());
        let mut ht = File::open(ht)?;
        let mut header = [0u8; 24];
        ht.read_exact(&mut header)?;
        let word = |bytes: &[u8], i: usize| {
            u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8 bytes"))
        };
        if word(&header, 0) != CHECKPOINT_MAGIC {
            return Err(invalid("not an index checkpoint"));
        }
        if word(&header, 1) != self.buckets() {
            return Err(invalid("index checkpoint has a different bucket count"));
        }
        let parts = word(&header, 2) as usize;
        if parts == 0 || parts > self.buckets.len() {
            return Err(invalid("invalid index checkpoint part count"));
        }
        let load = |bucket: &Bucket, bytes: &[u8]| -> bool {
            for (i, atomic) in bucket.entries.iter().enumerate() {
                let entry = Entry(word(bytes, i));
                atomic.store(
                    if entry.tentative() { 0 } else { entry.0 },
                    Ordering::Relaxed,
                );
            }
            word(bytes, ENTRIES) != 0
        };
        const CHUNK_BUCKETS: usize = 1 << 14;
        let mut chunk = vec![0u8; CHUNK_BUCKETS * 64];
        let mut overflow = [0u8; 64];
        for part in 0..parts {
            let mut ofb =
                io::BufReader::with_capacity(1 << 20, File::open(Self::overflow_path(ofb, part))?);
            for buckets in self.buckets[self.part_range(part, parts)].chunks(CHUNK_BUCKETS) {
                let bytes = &mut chunk[..buckets.len() * 64];
                ht.read_exact(bytes)?;
                for (bucket, bytes) in buckets.iter().zip(bytes.as_chunks::<64>().0) {
                    let mut current = bucket;
                    let mut has_next = load(current, bytes);
                    while has_next {
                        ofb.read_exact(&mut overflow)
                            .map_err(|_| invalid("missing overflow bucket"))?;
                        current = self
                            .append_bucket(current)
                            .expect("checkpoint recovery runs without concurrent GC");
                        has_next = load(current, &overflow);
                    }
                }
            }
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
    /// Allocates a table twice the current size for a growth.
    pub(crate) fn begin_growth(&self) -> Growth {
        let old = self.table.load(Ordering::Acquire);
        // SAFETY: the current table is live.
        let buckets = unsafe { (*old).buckets() } * 2;
        Growth {
            old,
            new: Box::into_raw(Box::new(Table::new(buckets))),
        }
    }

    /// Makes the new table current; the index now owns it.
    pub(crate) fn install(&self, growth: &Growth) {
        self.table.store(growth.new, Ordering::Release);
    }
}

/// The hash index: the current [`Table`], swapped as a whole by index growth.
/// Tables are retired through epoch actions, so a table reference obtained
/// under epoch protection stays valid until the session next refreshes.
pub struct HashIndex {
    table: std::sync::atomic::AtomicPtr<Table>,
    pending_reclaim_overflow_buckets: Arc<AtomicU64>,
    reclaimed_overflow_buckets: Arc<AtomicU64>,
}

impl HashIndex {
    pub fn new(buckets: u64) -> Self {
        Self {
            table: std::sync::atomic::AtomicPtr::new(Box::into_raw(Box::new(Table::new(buckets)))),
            pending_reclaim_overflow_buckets: Arc::new(AtomicU64::new(0)),
            reclaimed_overflow_buckets: Arc::new(AtomicU64::new(0)),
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
        self.table().find(hash)
    }

    #[inline(always)]
    pub fn find_or_create(&self, hash: u64) -> Slot<'_> {
        self.table().find_or_create(hash)
    }

    pub fn buckets(&self) -> u64 {
        self.table().buckets()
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

    pub fn write_checkpoint(&self, ht: &Path, ofb: &Path, resolve: Resolve<'_>) -> io::Result<u64> {
        self.table().write_checkpoint(ht, ofb, resolve)
    }

    /// Loads a checkpoint, first resizing the (empty) table to the
    /// checkpoint's bucket count. Only for recovery, before any session.
    pub fn read_checkpoint(&self, ht: &Path, ofb: &Path) -> io::Result<()> {
        use std::io::Read;
        let mut header = [0u8; 24];
        File::open(ht)?.read_exact(&mut header)?;
        let buckets = u64::from_le_bytes(header[8..16].try_into().expect("8 bytes"));
        if buckets != self.buckets() && buckets.is_power_of_two() {
            let fresh = Box::into_raw(Box::new(Table::new(buckets)));
            let old = self.table.swap(fresh, Ordering::AcqRel);
            // SAFETY: recovery runs before any session, so nothing else
            // references the old table.
            drop(unsafe { Box::from_raw(old) });
        }
        self.table().read_checkpoint(ht, ofb)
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
