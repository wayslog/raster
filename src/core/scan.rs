//! Log scans (FASTER `log_scan.h`).
//!
//! A scan copies one page range at a time into an owned buffer: in-memory
//! pages are copied under epoch protection, older pages are read from the
//! device. Records in a copied page can be inspected without holding the
//! epoch, and several threads can share a scanner or consume pages in parallel
//! through [`ConcurrentLogPageIterator`]. Scans cover `[begin, until)` with
//! `until` capped at the safe read-only address, so every scanned record is
//! immutable apart from its header bits.
use super::address::Address;
use super::epoch::{LightEpoch, SlotId};
use super::kv::{Key, Value};
use super::record::{Layout, Record, RecordInfo};
use super::store::{FasterKv, FasterKvCore, Status};
use std::cell::{Cell, UnsafeCell};
use std::io;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

pub struct LogScanner<'a, K: Key, V: Value> {
    store: &'a FasterKvCore<K, V>,
    slot: Option<SlotId>,
    next: Address,
    until: Address,
}

/// One page's worth of scanned records, copied out of the log into
/// 64-byte-aligned storage preserving `SharedReadWrite` provenance.
pub struct ScanPage<K, V> {
    buf: AlignedPageBuf,
    /// Number of valid initialized bytes in `buf` (padded to a multiple of 8).
    valid_bytes: usize,
    /// Address of byte 0 in `buf`.
    base: Address,
    error: Option<Status>,
    _types: PhantomData<(K, V)>,
}

/// A record inside a [`ScanPage`], [`LogRecordIterator`], or [`ConcurrentLogPage`].
///
/// Only typed access is exposed: raw words could overlap an atomic value and
/// allow a non-atomic read while another thread updates that value.
///
/// ```compile_fail
/// use raster::core::scan::ScannedRecord;
/// use std::sync::atomic::AtomicU64;
/// fn raw_value(record: &ScannedRecord<'_, u64, AtomicU64>) -> u64 {
///     record.words[2]
/// }
/// ```
pub struct ScannedRecord<'p, K, V> {
    pub address: Address,
    pub info: RecordInfo,
    pub key: &'p K,
    /// `None` for tombstones, whose initialized value only preserves record size.
    pub value: Option<&'p V>,
    raw: *const u64,
    size: usize,
}

// SAFETY: safe access is limited to shared references to K and V, whose Sync
// bounds permit moving those references across threads. The page remains
// borrowed for 'p and raw access has a separate unsafe contract.
unsafe impl<K: Sync, V: Sync> Send for ScannedRecord<'_, K, V> {}
// SAFETY: as above; sharing the view only shares its typed references.
unsafe impl<K: Sync, V: Sync> Sync for ScannedRecord<'_, K, V> {}

impl<K, V> ScannedRecord<'_, K, V> {
    /// Total encoded size in bytes, including the record header.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Raw record pointer and 8-byte word count without forming `&[u64]`,
    /// preserving `SharedReadWrite` provenance for interior-mutable values.
    pub(crate) fn raw_ptr(&self) -> (*const u64, usize) {
        (self.raw, self.size / 8)
    }

    /// Raw pointer to the inline key, preserving full-record provenance.
    #[inline(always)]
    pub(crate) fn key_ptr(&self) -> *const K {
        // SAFETY: `self.raw` points to a validated, record-aligned header.
        unsafe {
            self.raw
                .cast::<u8>()
                .add(Layout::<K, V>::KEY_OFFSET)
                .cast::<K>()
        }
    }

    /// Raw pointer to the inline value (or `None` for tombstones), preserving
    /// full-record provenance.
    #[inline(always)]
    pub(crate) fn value_ptr(&self) -> Option<*const V>
    where
        K: Key,
    {
        if self.info.tombstone() {
            return None;
        }
        // SAFETY: `self.raw` retains full-record provenance; `K::size_ptr`
        // reads only the initialized key header.
        unsafe {
            let key_size = K::size_ptr(self.key_ptr());
            Some(
                self.raw
                    .cast::<u8>()
                    .add(Layout::<K, V>::value_offset(key_size))
                    .cast::<V>(),
            )
        }
    }

    /// Raw bytes for internal compaction of a privately owned scan page.
    ///
    /// # Safety
    /// No key or value may be mutated, including through atomics or other
    /// interior mutability, for the lifetime of the returned slice.
    pub(crate) unsafe fn raw_words(&self) -> &[u64] {
        // SAFETY: the iterator validated this aligned range and its page stays
        // borrowed; the caller excludes mutation through the typed references.
        unsafe { std::slice::from_raw_parts(self.raw, self.size / 8) }
    }
}

/// Page buffering and disk-prefetch mode for [`LogRecordIterator`] (FASTER `Buffering`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogBuffering {
    /// Load each page on demand without prefetching ahead (1 frame).
    #[default]
    UnBuffered,
    /// Keep 1 page prefetched ahead of the active page (2 frames).
    SinglePage,
    /// Keep 2 pages prefetched ahead of the active page (3 frames).
    DoublePage,
}

impl LogBuffering {
    const fn frame_count(self) -> usize {
        match self {
            Self::UnBuffered => 1,
            Self::SinglePage => 2,
            Self::DoublePage => 3,
        }
    }
}

/// Owned 64-byte (or 4 KiB) aligned buffer for copied/read log pages.
///
/// Exposes raw `*mut u8` provenance without creating `&[u64]` or `&mut [u64]`
/// slices over the allocation, keeping interior-mutable `Value` types (such as
/// `AtomicU64`) sound under Stacked Borrows / Miri.
struct AlignedPageBuf {
    ptr: *mut u8,
    cap: usize,
    align: usize,
}

// SAFETY: `AlignedPageBuf` uniquely owns its heap allocation.
unsafe impl Send for AlignedPageBuf {}
// SAFETY: `AlignedPageBuf` has no interior mutability on its own; shared
// references never mutate the buffer without external synchronization.
unsafe impl Sync for AlignedPageBuf {}

impl AlignedPageBuf {
    fn new() -> Self {
        Self {
            ptr: std::ptr::null_mut(),
            cap: 0,
            align: 64,
        }
    }

    fn ensure_capacity(&mut self, needed: usize, page_size: usize) {
        if needed == 0 || self.cap >= needed {
            return;
        }
        let target = needed.max(page_size).next_multiple_of(64);
        let align = if target >= 4096 { 4096 } else { 64 };
        let layout =
            std::alloc::Layout::from_size_align(target, align).expect("scan page buffer layout");
        // SAFETY: `target` is non-zero and `align` is a valid power of two.
        // Every reader only accesses `0..valid_bytes`, which is always written
        // via `copy_nonoverlapping` before the frame becomes readable.
        let new_ptr = unsafe { std::alloc::alloc(layout) };
        if new_ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        self.dealloc();
        self.ptr = new_ptr;
        self.cap = target;
        self.align = align;
    }

    #[inline(always)]
    fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    fn dealloc(&mut self) {
        if !self.ptr.is_null() && self.cap > 0 {
            let layout = std::alloc::Layout::from_size_align(self.cap, self.align)
                .expect("scan page buffer layout");
            // SAFETY: `ptr` was allocated in `ensure_capacity` with this layout.
            unsafe { std::alloc::dealloc(self.ptr, layout) };
            self.ptr = std::ptr::null_mut();
            self.cap = 0;
            self.align = 64;
        }
    }
}

impl Drop for AlignedPageBuf {
    fn drop(&mut self) {
        self.dealloc();
    }
}

enum DecodeStep<'p, K, V> {
    Record(ScannedRecord<'p, K, V>),
    EndOfPage,
    Corruption,
}

/// Decodes the next record at `*offset` from a `RECORD_ALIGN`-aligned page buffer.
///
/// # Safety
/// `ptr` must be aligned to `Layout::<K, V>::RECORD_ALIGN` with `SharedReadWrite`
/// provenance over at least `valid_bytes` initialized bytes that remain valid
/// and unmutated (except through interior mutability on yielded values) for `'p`.
/// `*offset` must be a multiple of `Layout::<K, V>::RECORD_ALIGN` and `<= valid_bytes`.
unsafe fn decode_next_record<'p, K: Key, V: Value>(
    ptr: *mut u8,
    base: Address,
    valid_bytes: usize,
    offset: &mut usize,
) -> DecodeStep<'p, K, V> {
    let min_size = Layout::<K, V>::min_io_size();
    let align = Layout::<K, V>::RECORD_ALIGN;
    let mut cur = *offset;
    loop {
        if cur + 8 > valid_bytes {
            if cur < valid_bytes {
                // SAFETY: `cur..valid_bytes` lies within initialized, immutable scan bytes.
                let tail = unsafe { std::slice::from_raw_parts(ptr.add(cur), valid_bytes - cur) };
                if tail.iter().any(|&b| b != 0) {
                    return DecodeStep::Corruption;
                }
            }
            return DecodeStep::EndOfPage;
        }
        // SAFETY: `cur` is aligned to `Layout::<K, V>::RECORD_ALIGN` and at
        // least 8 initialized bytes remain.
        let record = unsafe { Record::<K, V>::from_ptr(ptr.add(cur)) };
        let info = record.info();
        if info.is_null() {
            // SAFETY: `(cur + 8)..valid_bytes` lies within initialized, immutable scan bytes.
            let tail =
                unsafe { std::slice::from_raw_parts(ptr.add(cur + 8), valid_bytes - cur - 8) };
            if tail.iter().any(|&b| b != 0) {
                return DecodeStep::Corruption;
            }
            return DecodeStep::EndOfPage;
        }
        if info.is_skip() {
            let skip = info.skip_size();
            if skip < align || !skip.is_multiple_of(align) || cur + skip > valid_bytes {
                return DecodeStep::Corruption;
            }
            cur += skip;
            *offset = cur;
            continue;
        }
        let remaining = valid_bytes - cur;
        if remaining < min_size {
            return DecodeStep::Corruption;
        }
        // SAFETY: `remaining` initialized bytes exist at the aligned record pointer.
        let required = match unsafe { record.required_bytes(remaining, remaining) } {
            Ok(required) => required,
            Err(()) => return DecodeStep::Corruption,
        };
        if required > remaining {
            return DecodeStep::Corruption;
        }
        // SAFETY: key and value headers were validated by `required_bytes`.
        let size = unsafe { record.size() } as usize;
        if size < align || !size.is_multiple_of(align) || cur + size > valid_bytes {
            return DecodeStep::Corruption;
        }
        let address = base.add(cur as u64);
        *offset = cur + size;
        // SAFETY: a non-null, non-skip header means the record was fully written
        // before becoming read-only, and `ptr` remains live for `'p`.
        let key = unsafe { &*record.key_ptr() };
        let value = (!info.tombstone()).then(|| {
            // SAFETY: as above.
            unsafe { &*record.value_ptr() }
        });
        return DecodeStep::Record(ScannedRecord {
            address,
            info,
            key,
            value,
            raw: ptr.wrapping_add(cur).cast(),
            size,
        });
    }
}

/// Pure in-memory variable-length/fixed-size page decoder used by fuzz targets
/// and deterministic corruption smoke tests.
pub(crate) fn fuzz_decode_page_bytes<K: Key, V: Value>(raw: &[u8]) -> usize {
    if raw.is_empty() {
        return 0;
    }
    let mut buf = AlignedPageBuf::new();
    let len = raw.len().min(1 << 20);
    buf.ensure_capacity(len, 4096);
    // SAFETY: `buf.ensure_capacity(len, 4096)` allocates at least `len` bytes
    // aligned to >= 64 bytes (`Layout::<K, V>::RECORD_ALIGN <= 64`).
    unsafe {
        std::ptr::copy_nonoverlapping(raw.as_ptr(), buf.as_ptr(), len);
    }
    let mut offset = 0usize;
    let mut count = 0usize;
    let base = Address::new(1, 0);
    while offset < len {
        // SAFETY: `buf.as_ptr()` is 64-byte aligned with `len` initialized bytes
        // and `offset` is advanced only by validated `RECORD_ALIGN` multiples.
        match unsafe { decode_next_record::<K, V>(buf.as_ptr(), base, len, &mut offset) } {
            DecodeStep::Record(rec) => {
                let _ = rec.size();
                count += 1;
            }
            DecodeStep::EndOfPage | DecodeStep::Corruption => break,
        }
    }
    count
}

/// Pure in-memory `SpanByteKey`/`SpanByte` page decoder used by fuzz targets,
/// additionally exercising `key_bytes()` and `value_bytes()` slice bounds.
pub(crate) fn fuzz_decode_span_page_bytes(raw: &[u8]) -> usize {
    if raw.is_empty() {
        return 0;
    }
    let mut buf = AlignedPageBuf::new();
    let len = raw.len().min(1 << 20);
    buf.ensure_capacity(len, 4096);
    // SAFETY: `buf.ensure_capacity(len, 4096)` allocates at least `len` bytes
    // aligned to >= 64 bytes.
    unsafe {
        std::ptr::copy_nonoverlapping(raw.as_ptr(), buf.as_ptr(), len);
    }
    let mut offset = 0usize;
    let mut count = 0usize;
    let base = Address::new(1, 0);
    while offset < len {
        // SAFETY: `buf.as_ptr()` is 64-byte aligned with `len` initialized bytes
        // and `offset` is advanced only by validated `RECORD_ALIGN` multiples.
        match unsafe {
            decode_next_record::<super::bytes::SpanByteKey, super::bytes::SpanByte>(
                buf.as_ptr(),
                base,
                len,
                &mut offset,
            )
        } {
            DecodeStep::Record(rec) => {
                let _ = rec.key_bytes().len();
                let _ = rec.value_bytes().map(<[u8]>::len);
                count += 1;
            }
            DecodeStep::EndOfPage | DecodeStep::Corruption => break,
        }
    }
    count
}

/// Pre-scans record `(offset, size)` pairs inside an initialized page buffer.
///
/// # Safety
/// `ptr` must be aligned to `Layout::<K, V>::RECORD_ALIGN` with at least
/// `valid_bytes` initialized bytes that are not concurrently mutated during indexing.
unsafe fn index_page_records<K: Key, V: Value>(
    ptr: *mut u8,
    base: Address,
    valid_bytes: usize,
    out: &mut Vec<(usize, usize)>,
) -> Option<Status> {
    out.clear();
    let mut offset = 0usize;
    loop {
        // SAFETY: caller guarantees `ptr` is valid for `valid_bytes` bytes.
        match unsafe { decode_next_record::<K, V>(ptr, base, valid_bytes, &mut offset) } {
            DecodeStep::Record(record) => out.push((offset - record.size(), record.size())),
            DecodeStep::EndOfPage => return None,
            DecodeStep::Corruption => return Some(Status::Corruption),
        }
    }
}

/// Computes `(next_page_start, byte_len)` for a valid page slice in `[start, until)`.
#[inline]
fn page_slice(start: Address, until: Address, page_size: u64) -> (Address, usize) {
    let (end, end_offset) = if start.page() == until.page() {
        (until, until.offset())
    } else {
        (Address::new(start.page() + 1, 0), page_size)
    };
    (end, (end_offset - start.offset()) as usize)
}

impl<K: Key, V: Value> FasterKvCore<K, V> {
    pub(crate) fn scan(&self, begin: Address, until: Address) -> LogScanner<'_, K, V> {
        let slot = self.epoch.reserve_helper();
        let begin = begin.max(self.hlog.begin.load());
        let until = until.min(self.hlog.safe_read_only());
        LogScanner {
            store: self,
            slot,
            next: begin,
            until,
        }
    }
}

impl<K: Key, V: Value> FasterKv<K, V> {
    /// Scans records in `[begin, until)`, clamped to the valid, immutable log.
    pub fn scan(&self, begin: Address, until: Address) -> LogScanner<'_, K, V> {
        self.inner.scan(begin, until)
    }

    /// Streams immutable records in `[begin, until)` with the chosen buffering
    /// and disk prefetching mode (FASTER `LogRecordIterator`).
    ///
    /// `begin` is clamped up to `hlog.begin` and `until` is clamped down to
    /// `hlog.safe_read_only`.
    pub fn scan_records(
        &self,
        begin: Address,
        until: Address,
        buffering: LogBuffering,
    ) -> LogRecordIterator<'_, K, V> {
        LogRecordIterator::new(self, begin, until, buffering)
    }

    /// Scans immutable pages in `[begin, until)` concurrently across multiple
    /// worker threads using double buffering (`DEFAULT_NUM_PAGES = 3`).
    pub fn scan_concurrent(
        &self,
        begin: Address,
        until: Address,
    ) -> ConcurrentLogPageIterator<'_, K, V> {
        ConcurrentLogPageIterator::new(
            self,
            begin,
            until,
            ConcurrentLogPageIterator::<K, V>::DEFAULT_NUM_PAGES,
        )
    }

    /// Scans immutable pages in `[begin, until)` concurrently across multiple
    /// worker threads with an explicit ring buffer depth (clamped to
    /// `1..=MAX_RING_PAGES`).
    pub fn scan_concurrent_with_buffers(
        &self,
        begin: Address,
        until: Address,
        num_pages: usize,
    ) -> ConcurrentLogPageIterator<'_, K, V> {
        ConcurrentLogPageIterator::new(self, begin, until, num_pages)
    }
}

impl<K: Key, V: Value> LogScanner<'_, K, V> {
    /// Internal scans borrow their active session's protection for each page.
    pub(crate) fn for_session(
        store: &FasterKvCore<K, V>,
        begin: Address,
        until: Address,
    ) -> LogScanner<'_, K, V> {
        LogScanner {
            store,
            slot: None,
            next: begin.max(store.hlog.begin.load()),
            until: until.min(store.hlog.safe_read_only()),
        }
    }

    /// Selects a claimed page while retaining this scanner's helper slot.
    pub(crate) fn seek(&mut self, start: Address) {
        self.next = start;
    }
    pub fn until(&self) -> Address {
        self.until
    }

    /// Copies the next page range, or returns `None` at the end of the scan.
    /// Returns OutOfMemory if no helper epoch slot is available; callers may retry.
    /// Returns InvalidArgument if a nonempty clamped range has an offset
    /// outside the configured page. Page ends use the next page at offset zero.
    pub fn next_page(&mut self) -> Result<Option<ScanPage<K, V>>, Status> {
        if self.next >= self.until {
            return Ok(None);
        }
        if self.slot.is_none() {
            self.slot = self.store.epoch.reserve_helper();
        }
        self.read_next(None)
    }

    pub(crate) fn next_page_with_slot(
        &mut self,
        store: &FasterKvCore<K, V>,
        slot: &SlotId,
    ) -> Result<Option<ScanPage<K, V>>, Status> {
        assert!(
            std::ptr::eq(store, self.store),
            "scanner belongs to another store"
        );
        assert!(
            store.epoch.is_protected(slot),
            "scanning requires an active session"
        );
        self.read_next(Some(slot))
    }

    fn read_next(&mut self, borrowed: Option<&SlotId>) -> Result<Option<ScanPage<K, V>>, Status> {
        if self.next >= self.until {
            return Ok(None);
        }
        let start = self.next;
        if !self.store.hlog.valid_address(start) || !self.store.hlog.valid_address(self.until) {
            return Err(Status::InvalidArgument);
        }
        let slot = borrowed.or(self.slot.as_ref()).ok_or(Status::OutOfMemory)?;
        let (end, len) = page_slice(start, self.until, self.store.hlog.page_size());
        self.next = end;
        let valid_bytes = len.next_multiple_of(8);
        let mut buf = AlignedPageBuf::new();
        buf.ensure_capacity(valid_bytes, valid_bytes);
        if borrowed.is_none() {
            self.store.epoch.protect_and_drain(slot);
        }
        if start >= self.store.hlog.head.load() {
            if len > 0 {
                // SAFETY: the range is resident and read-only, and our epoch
                // protection keeps its frame from being reused while we copy.
                unsafe {
                    std::ptr::copy_nonoverlapping(self.store.hlog.get(start), buf.as_ptr(), len);
                }
            }
            if borrowed.is_none() {
                self.store.epoch.unprotect(slot);
            }
        } else {
            if borrowed.is_none() {
                self.store.epoch.unprotect(slot);
            }
            let (tx, rx) = mpsc::channel();
            self.store
                .hlog
                .read_async(start, len, Box::new(move |r| drop(tx.send(r))));
            let bytes = rx
                .recv()
                .map_err(|_| Status::IoError)?
                .map_err(|_| Status::IoError)?;
            if bytes.len() != len {
                return Err(Status::IoError);
            }
            if len > 0 {
                // SAFETY: `buf` holds at least `valid_bytes >= len` bytes.
                unsafe {
                    std::ptr::copy_nonoverlapping(bytes.as_ptr(), buf.as_ptr(), len);
                }
            }
        }
        if valid_bytes > len {
            // SAFETY: `buf` has capacity `>= valid_bytes`.
            unsafe { std::ptr::write_bytes(buf.as_ptr().add(len), 0, valid_bytes - len) };
        }
        Ok(Some(ScanPage {
            buf,
            valid_bytes,
            base: start,
            error: None,
            _types: PhantomData,
        }))
    }
}

impl<K, V> Drop for LogScanner<'_, K, V>
where
    K: Key,
    V: Value,
{
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.store.epoch.release(slot);
        }
    }
}

impl<K: Key, V: Value> ScanPage<K, V> {
    /// Structural decoding error observed while iterating this page.
    pub fn error(&self) -> Option<Status> {
        self.error
    }

    pub fn base(&self) -> Address {
        self.base
    }

    /// Records in this page in address order, including invalid ones. A null
    /// header marks the unused rest of the page.
    pub fn records(&mut self) -> impl Iterator<Item = ScannedRecord<'_, K, V>> {
        let bytes = self.valid_bytes;
        let base = self.base;
        let ptr = self.buf.as_ptr();
        let mut offset = 0usize;
        let error = &mut self.error;
        std::iter::from_fn(move || {
            // SAFETY: `ptr` is 64-byte aligned with SRW provenance over `bytes`
            // initialized bytes owned by `self` for the iterator's lifetime.
            match unsafe { decode_next_record::<K, V>(ptr, base, bytes, &mut offset) } {
                DecodeStep::Record(record) => Some(record),
                DecodeStep::EndOfPage => None,
                DecodeStep::Corruption => {
                    *error = Some(Status::Corruption);
                    None
                }
            }
        })
    }

    /// Walks both published records and unwind-inserted skip records to check
    /// whether `until` falls on an exact entry boundary in this page.
    pub(crate) fn contains_record_boundary(&mut self, until: Address) -> Result<bool, Status> {
        let valid_bytes = self.valid_bytes;
        let base = self.base;
        let ptr = self.buf.as_ptr();
        let min_size = Layout::<K, V>::min_io_size();
        let align = Layout::<K, V>::RECORD_ALIGN;
        let mut cur = 0usize;
        while cur + 8 <= valid_bytes {
            // SAFETY: `cur` is aligned to `RECORD_ALIGN` and at least 8 initialized bytes remain.
            let record = unsafe { Record::<K, V>::from_ptr(ptr.add(cur)) };
            let info = record.info();
            if info.is_null() {
                // SAFETY: `(cur + 8)..valid_bytes` lies within initialized scan bytes.
                let tail =
                    unsafe { std::slice::from_raw_parts(ptr.add(cur + 8), valid_bytes - cur - 8) };
                if tail.iter().any(|&b| b != 0) {
                    self.error = Some(Status::Corruption);
                    return Err(Status::Corruption);
                }
                return Ok(false);
            }
            let step = if info.is_skip() {
                let skip = info.skip_size();
                if skip < align || !skip.is_multiple_of(align) || cur + skip > valid_bytes {
                    self.error = Some(Status::Corruption);
                    return Err(Status::Corruption);
                }
                skip
            } else {
                let remaining = valid_bytes - cur;
                if remaining < min_size {
                    self.error = Some(Status::Corruption);
                    return Err(Status::Corruption);
                }
                // SAFETY: `remaining` initialized bytes exist at the aligned record pointer.
                let required = match unsafe { record.required_bytes(remaining, remaining) } {
                    Ok(required) => required,
                    Err(()) => {
                        self.error = Some(Status::Corruption);
                        return Err(Status::Corruption);
                    }
                };
                if required > remaining {
                    self.error = Some(Status::Corruption);
                    return Err(Status::Corruption);
                }
                // SAFETY: key and value headers were validated by `required_bytes`.
                let size = unsafe { record.size() } as usize;
                if size < align || !size.is_multiple_of(align) || cur + size > valid_bytes {
                    self.error = Some(Status::Corruption);
                    return Err(Status::Corruption);
                }
                size
            };
            let addr = base.add(cur as u64);
            let end = addr.add(step as u64);
            if addr == until || end == until {
                return Ok(true);
            }
            if addr > until {
                return Ok(false);
            }
            cur += step;
        }
        if cur < valid_bytes {
            // SAFETY: `cur..valid_bytes` lies within initialized scan bytes.
            let tail = unsafe { std::slice::from_raw_parts(ptr.add(cur), valid_bytes - cur) };
            if tail.iter().any(|&b| b != 0) {
                self.error = Some(Status::Corruption);
                return Err(Status::Corruption);
            }
        }
        Ok(false)
    }
}

// ---------------------------------------------------------------------------
// Buffered streaming LogRecordIterator
// ---------------------------------------------------------------------------

enum FrameState {
    Empty,
    Pending {
        base: Address,
        len: usize,
        rx: mpsc::Receiver<io::Result<Vec<u8>>>,
    },
    Ready {
        base: Address,
        valid_bytes: usize,
    },
    Error(Status),
}

struct RecordFrame {
    buf: AlignedPageBuf,
    state: FrameState,
}

impl RecordFrame {
    fn new() -> Self {
        Self {
            buf: AlignedPageBuf::new(),
            state: FrameState::Empty,
        }
    }
}

/// Buffered, record-by-record streaming iterator over immutable hybrid-log
/// records (FASTER `LogRecordIterator` with async prefetching).
///
/// A yielded [`ScannedRecord`] borrows `&mut self`, statically preventing the
/// active frame from advancing or being reused while a record reference is live:
///
/// ```compile_fail
/// use raster::core::{LogBuffering, FasterKv, StoreConfig, address::Address};
/// fn hold_across_next(store: &FasterKv<u64, u64>) {
///     let mut iter = store.scan_records(Address::new(0, 0), Address::MAX, LogBuffering::DoublePage);
///     let r1 = iter.next_record().unwrap().unwrap();
///     let _r2 = iter.next_record().unwrap();
///     let _ = *r1.key;
/// }
/// ```
pub struct LogRecordIterator<'a, K: Key, V: Value> {
    store: &'a FasterKv<K, V>,
    slot: Option<SlotId>,
    buffering: LogBuffering,
    frames: Vec<RecordFrame>,
    active: usize,
    offset: usize,
    next_issue: Address,
    until: Address,
    primed: bool,
    initial_error: Option<Status>,
}

impl<'a, K: Key, V: Value> LogRecordIterator<'a, K, V> {
    /// Creates a buffered record iterator over `[begin, until)` clamped to
    /// `[hlog.begin, hlog.safe_read_only)`.
    pub fn new(
        store: &'a FasterKv<K, V>,
        begin: Address,
        until: Address,
        buffering: LogBuffering,
    ) -> Self {
        let begin = begin.max(store.begin_address());
        let until = until.min(store.safe_read_only_address());
        let initial_error = if begin < until
            && (!store.inner.hlog.valid_address(begin) || !store.inner.hlog.valid_address(until))
        {
            Some(Status::InvalidArgument)
        } else {
            None
        };
        let frame_count = buffering.frame_count();
        let frames = (0..frame_count).map(|_| RecordFrame::new()).collect();
        let slot = if begin < until && initial_error.is_none() {
            store.inner.epoch.reserve_helper()
        } else {
            None
        };
        Self {
            store,
            slot,
            buffering,
            frames,
            active: 0,
            offset: 0,
            next_issue: begin,
            until,
            primed: false,
            initial_error,
        }
    }

    /// Clamped upper bound of the scan.
    pub fn until(&self) -> Address {
        self.until
    }

    /// Active buffering mode.
    pub fn buffering(&self) -> LogBuffering {
        self.buffering
    }

    /// Advances to and returns the next non-null record in address order
    /// (including invalid records and tombstones, with `value: None` for
    /// tombstones). Returns `Ok(None)` at the end of the clamped range.
    pub fn next_record(&mut self) -> Result<Option<ScannedRecord<'_, K, V>>, Status> {
        loop {
            if !self.primed {
                if let Some(err) = self.initial_error {
                    return Err(err);
                }
                if self.next_issue >= self.until {
                    self.primed = true;
                    return Ok(None);
                }
                self.prime_frames()?;
                self.primed = true;
            }
            match self.frames[self.active].state {
                FrameState::Error(status) => return Err(status),
                FrameState::Empty => {
                    if self.next_issue >= self.until {
                        return Ok(None);
                    }
                    self.fill_frame(self.active)?;
                }
                FrameState::Pending { .. } => {
                    self.await_active_frame()?;
                }
                FrameState::Ready { base, valid_bytes } => {
                    let ptr = self.frames[self.active].buf.as_ptr();
                    // SAFETY: `ptr` is 64-byte aligned with SRW provenance over
                    // `valid_bytes` initialized bytes owned by `self.frames[self.active]`.
                    // The returned record borrows `&mut self`, preventing mutation or
                    // reuse of the active frame while the record is live.
                    match unsafe {
                        decode_next_record::<K, V>(ptr, base, valid_bytes, &mut self.offset)
                    } {
                        DecodeStep::Record(record) => return Ok(Some(record)),
                        DecodeStep::Corruption => {
                            self.frames[self.active].state = FrameState::Error(Status::Corruption);
                            return Err(Status::Corruption);
                        }
                        DecodeStep::EndOfPage => {
                            self.offset = 0;
                            self.frames[self.active].state = FrameState::Empty;
                            if self.next_issue < self.until
                                && let Err(err) = self.fill_frame(self.active)
                                && err != Status::OutOfMemory
                            {
                                self.frames[self.active].state = FrameState::Error(err);
                            }
                            self.active = (self.active + 1) % self.frames.len();
                        }
                    }
                }
            }
        }
    }

    fn prime_frames(&mut self) -> Result<(), Status> {
        let count = self.frames.len();
        for step in 0..count {
            if self.next_issue >= self.until {
                break;
            }
            let idx = (self.active + step) % count;
            if matches!(self.frames[idx].state, FrameState::Empty)
                && let Err(err) = self.fill_frame(idx)
            {
                if step == 0 {
                    return Err(err);
                }
                if err != Status::OutOfMemory {
                    self.frames[idx].state = FrameState::Error(err);
                }
                break;
            }
        }
        Ok(())
    }

    fn fill_frame(&mut self, idx: usize) -> Result<(), Status> {
        if self.next_issue >= self.until {
            return Ok(());
        }
        if self.slot.is_none() {
            self.slot = self.store.inner.epoch.reserve_helper();
        }
        let slot = self.slot.as_ref().ok_or(Status::OutOfMemory)?;
        let start = self.next_issue;
        let page_size = self.store.inner.hlog.page_size();
        let (end, len) = page_slice(start, self.until, page_size);
        self.next_issue = end;

        self.store.inner.epoch.protect_and_drain(slot);
        if start >= self.store.inner.hlog.head.load() {
            self.frames[idx]
                .buf
                .ensure_capacity(len, page_size as usize);
            // SAFETY: `start >= head` under epoch protection keeps the in-memory
            // frame from being reclaimed while we copy `len` read-only bytes into
            // our exclusively owned `AlignedPageBuf`.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.store.inner.hlog.get(start),
                    self.frames[idx].buf.as_ptr(),
                    len,
                );
            }
            self.store.inner.epoch.unprotect(slot);
            self.frames[idx].state = FrameState::Ready {
                base: start,
                valid_bytes: len,
            };
        } else {
            self.store.inner.epoch.unprotect(slot);
            let (tx, rx) = mpsc::channel();
            self.store
                .inner
                .hlog
                .read_async(start, len, Box::new(move |r| drop(tx.send(r))));
            self.frames[idx].state = FrameState::Pending {
                base: start,
                len,
                rx,
            };
        }
        Ok(())
    }

    fn await_active_frame(&mut self) -> Result<(), Status> {
        let state = std::mem::replace(&mut self.frames[self.active].state, FrameState::Empty);
        let FrameState::Pending { base, len, rx } = state else {
            self.frames[self.active].state = state;
            return Ok(());
        };
        let bytes = match rx.recv() {
            Ok(Ok(bytes)) if bytes.len() == len => bytes,
            _ => {
                self.frames[self.active].state = FrameState::Error(Status::IoError);
                return Err(Status::IoError);
            }
        };
        let page_size = self.store.inner.hlog.page_size() as usize;
        self.frames[self.active].buf.ensure_capacity(len, page_size);
        // SAFETY: `buf` has capacity at least `len`, and `bytes.len() == len`.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                self.frames[self.active].buf.as_ptr(),
                len,
            );
        }
        self.offset = 0;
        self.frames[self.active].state = FrameState::Ready {
            base,
            valid_bytes: len,
        };
        Ok(())
    }
}

impl<K: Key, V: Value> Drop for LogRecordIterator<'_, K, V> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.store.inner.epoch.release(slot);
        }
    }
}

// ---------------------------------------------------------------------------
// Concurrent multi-thread ConcurrentLogPageIterator
// ---------------------------------------------------------------------------

const SLOT_EMPTY: u64 = 0;
const TAG_PENDING: u64 = 1;
const TAG_READY: u64 = 2;
const TAG_FAILED: u64 = 3;

#[inline]
const fn encode_slot_state(tag: u64, page_id: u64) -> u64 {
    debug_assert!(page_id <= Address::MAX_PAGE);
    (page_id << 2) | tag
}

struct ConcurrentSlotData {
    buf: AlignedPageBuf,
    base: Address,
    valid_bytes: usize,
    records: Vec<(usize, usize)>,
    error: Option<Status>,
}

impl ConcurrentSlotData {
    fn new() -> Self {
        Self {
            buf: AlignedPageBuf::new(),
            base: Address::INVALID,
            valid_bytes: 0,
            records: Vec::new(),
            error: None,
        }
    }
}

struct ConcurrentPageSlot {
    /// Packed `(page_id << 2) | tag` outside `UnsafeCell` so workers never
    /// dereference `data` unless Acquire-observing `READY(expected_page)`.
    state: AtomicU64,
    next_record: AtomicUsize,
    data: UnsafeCell<ConcurrentSlotData>,
}

impl ConcurrentPageSlot {
    fn new() -> Self {
        Self {
            state: AtomicU64::new(SLOT_EMPTY),
            next_record: AtomicUsize::new(0),
            data: UnsafeCell::new(ConcurrentSlotData::new()),
        }
    }
}

type Types<K, V> = fn(K, V) -> (K, V);

/// Address-stable shared state for [`ConcurrentLogPageIterator`].
///
/// Owns neither `scan_epoch` nor `device` to avoid reference cycles through
/// epoch drain actions or in-flight device callbacks (ADR-0003).
struct ConcurrentScanState<K: Key, V: Value> {
    head_address: AtomicU64,
    tail_address: AtomicU64,
    until: Address,
    page_size: u64,
    num_pages: usize,
    initial_error: Option<Status>,
    slots: Box<[ConcurrentPageSlot]>,
    prefetch_lock: Mutex<()>,
    notify_mutex: Mutex<u64>,
    notify_condvar: Condvar,
    _types: PhantomData<Types<K, V>>,
}

// SAFETY: `ConcurrentPageSlot::data` is mutated only under exclusive ownership
// (during `PENDING(page)` by the single prefetch producer/callback, or during
// `on_page_processed` after every protected `scan_epoch` worker has exited the
// page's epoch) and read immutably only after Acquire-observing `READY(page)`.
// All other fields are atomics, mutexes, condvars, or immutable metadata.
unsafe impl<K: Key, V: Value> Send for ConcurrentScanState<K, V> {}
// SAFETY: as above.
unsafe impl<K: Key, V: Value> Sync for ConcurrentScanState<K, V> {}

impl<K: Key, V: Value> ConcurrentScanState<K, V> {
    fn notify_waiters(&self) {
        let mut seq = self.notify_mutex.lock().unwrap_or_else(|e| e.into_inner());
        *seq = seq.wrapping_add(1);
        self.notify_condvar.notify_all();
    }

    fn finish_page_ready(&self, slot: &ConcurrentPageSlot, start: Address, len: usize) {
        // SAFETY: caller exclusively owns `slot` in `PENDING(start.page())`,
        // and `buf` already holds `len` initialized bytes.
        unsafe {
            let data = &mut *slot.data.get();
            data.base = start;
            data.valid_bytes = len;
            data.error =
                index_page_records::<K, V>(data.buf.as_ptr(), start, len, &mut data.records);
        }
        slot.next_record.store(0, Ordering::Relaxed);
        slot.state.store(
            encode_slot_state(TAG_READY, start.page()),
            Ordering::Release,
        );
    }

    fn on_page_read(&self, start: Address, len: usize, result: io::Result<Vec<u8>>) {
        let page_id = start.page();
        let slot = &self.slots[(page_id as usize) % self.num_pages];
        debug_assert_eq!(
            slot.state.load(Ordering::Acquire),
            encode_slot_state(TAG_PENDING, page_id)
        );
        match result {
            Ok(bytes) if bytes.len() == len => {
                // SAFETY: `slot` is exclusively owned in `PENDING(page_id)`.
                unsafe {
                    let data = &mut *slot.data.get();
                    data.buf.ensure_capacity(len, self.page_size as usize);
                    std::ptr::copy_nonoverlapping(bytes.as_ptr(), data.buf.as_ptr(), len);
                }
                self.finish_page_ready(slot, start, len);
            }
            _ => {
                slot.state
                    .store(encode_slot_state(TAG_FAILED, page_id), Ordering::Release);
            }
        }
        self.notify_waiters();
    }

    fn on_page_processed(&self, old_page: u64) {
        let slot = &self.slots[(old_page as usize) % self.num_pages];
        debug_assert_eq!(
            slot.state.load(Ordering::Acquire),
            encode_slot_state(TAG_READY, old_page)
        );
        // SAFETY: every `scan_epoch` worker that observed `head == old_page` has
        // moved past the shift epoch, so no reader holds references into `slot.data`.
        unsafe {
            let data = &mut *slot.data.get();
            data.records.clear();
            data.error = None;
            data.valid_bytes = 0;
            data.base = Address::INVALID;
        }
        slot.next_record.store(0, Ordering::Relaxed);
        slot.state.store(SLOT_EMPTY, Ordering::Release);
        self.notify_waiters();
    }
}

/// Multi-threaded prefetched page iterator with epoch-driven buffer reuse
/// (FASTER `ConcurrentLogPageIterator`).
pub struct ConcurrentLogPageIterator<'a, K: Key, V: Value> {
    store: &'a FasterKv<K, V>,
    scan_epoch: Arc<LightEpoch>,
    state: Arc<ConcurrentScanState<K, V>>,
}

impl<'a, K: Key, V: Value> ConcurrentLogPageIterator<'a, K, V> {
    /// Default ring buffer depth (double buffering, matching C++ `kDefaultNumPages = 3`).
    pub const DEFAULT_NUM_PAGES: usize = 3;
    /// Maximum ring buffer depth (`< LightEpoch::DRAIN_SLOTS = 256`), guaranteeing
    /// deferred page-reclamation actions can never exhaust the epoch drain table.
    pub const MAX_RING_PAGES: usize = 128;

    /// Creates a concurrent page iterator over `[begin, until)` clamped to
    /// `[hlog.begin, hlog.safe_read_only)`. `num_pages` is clamped to
    /// `1..=MAX_RING_PAGES`.
    pub fn new(
        store: &'a FasterKv<K, V>,
        begin: Address,
        until: Address,
        num_pages: usize,
    ) -> Self {
        let begin = begin.max(store.begin_address());
        let until = until.min(store.safe_read_only_address());
        let num_pages = num_pages.clamp(1, Self::MAX_RING_PAGES);
        let initial_error = if begin < until
            && (!store.inner.hlog.valid_address(begin) || !store.inner.hlog.valid_address(until))
        {
            Some(Status::InvalidArgument)
        } else {
            None
        };
        let slots = (0..num_pages).map(|_| ConcurrentPageSlot::new()).collect();
        let state = Arc::new(ConcurrentScanState {
            head_address: AtomicU64::new(begin.control()),
            tail_address: AtomicU64::new(begin.control()),
            until,
            page_size: store.inner.hlog.page_size(),
            num_pages,
            initial_error,
            slots,
            prefetch_lock: Mutex::new(()),
            notify_mutex: Mutex::new(0),
            notify_condvar: Condvar::new(),
            _types: PhantomData,
        });
        let scan_epoch = Arc::new(LightEpoch::with_slots(0, Self::MAX_RING_PAGES));
        if begin < until && initial_error.is_none() {
            let _ = prefetch_next_pages(store, &state);
        }
        Self {
            store,
            scan_epoch,
            state,
        }
    }

    /// Clamped upper bound of the scan.
    pub fn until(&self) -> Address {
        self.state.until
    }

    /// Effective (clamped) ring buffer depth.
    pub fn num_pages(&self) -> usize {
        self.state.num_pages
    }

    /// Creates a per-thread worker cursor backed by an epoch slot on this
    /// iterator's private reclamation epoch.
    pub fn worker(&self) -> Result<ConcurrentLogWorker<'_, 'a, K, V>, Status> {
        let slot = self
            .scan_epoch
            .reserve_helper()
            .ok_or(Status::OutOfMemory)?;
        Ok(ConcurrentLogWorker {
            iter: self,
            slot: Some(slot),
            last_page: None,
            _not_sync: PhantomData,
        })
    }
}

/// Per-thread worker cursor for [`ConcurrentLogPageIterator`].
///
/// Workers are `Send` but not `Sync`: each participating thread creates its own
/// worker via [`ConcurrentLogPageIterator::worker`].
///
/// ```compile_fail
/// use raster::core::ConcurrentLogWorker;
/// fn assert_sync<T: Sync>() {}
/// fn check() {
///     assert_sync::<ConcurrentLogWorker<'_, '_, u64, u64>>();
/// }
/// ```
pub struct ConcurrentLogWorker<'i, 'a, K: Key, V: Value> {
    iter: &'i ConcurrentLogPageIterator<'a, K, V>,
    slot: Option<SlotId>,
    last_page: Option<u64>,
    _not_sync: PhantomData<Cell<()>>,
}

struct ProtectGuard<'a> {
    epoch: &'a LightEpoch,
    slot: &'a SlotId,
    armed: bool,
}

impl<'a> ProtectGuard<'a> {
    fn protect(epoch: &'a LightEpoch, slot: &'a SlotId) -> Self {
        epoch.protect_and_drain(slot);
        Self {
            epoch,
            slot,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for ProtectGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            // Do NOT notify waiters here: `ProtectGuard` is dropped before
            // entering `notify_condvar.wait_timeout`, so incrementing the
            // notification sequence here would invalidate the waiter's snapshot.
            self.epoch.unprotect(self.slot);
        }
    }
}

impl<'i, 'a, K: Key, V: Value> ConcurrentLogWorker<'i, 'a, K, V> {
    #[inline(always)]
    fn slot(&self) -> &SlotId {
        self.slot.as_ref().expect("live concurrent log worker")
    }

    /// Claims the next ready immutable page in `[begin, until)`.
    ///
    /// Multiple workers may concurrently hold handles to the same page and
    /// consume disjoint records via [`ConcurrentLogPage::next_record`] or
    /// [`ConcurrentLogPage::records`]. Returns `Ok(None)` when exhausted.
    ///
    /// A returned [`ConcurrentLogPage`] borrows `&mut self`, preventing this
    /// worker from advancing before releasing its current page guard:
    ///
    /// ```compile_fail
    /// use raster::core::{ConcurrentLogPageIterator, FasterKv, address::Address};
    /// fn hold_page(iter: &ConcurrentLogPageIterator<'_, u64, u64>) {
    ///     let mut worker = iter.worker().unwrap();
    ///     let p1 = worker.next_page().unwrap().unwrap();
    ///     let _p2 = worker.next_page().unwrap();
    ///     let _ = p1.page_id();
    /// }
    /// ```
    pub fn next_page(&mut self) -> Result<Option<ConcurrentLogPage<'_, K, V>>, Status> {
        let state = &self.iter.state;
        if let Some(err) = state.initial_error {
            return Err(err);
        }
        loop {
            let observed_seq = *state.notify_mutex.lock().unwrap_or_else(|e| e.into_inner());
            let guard = ProtectGuard::protect(&self.iter.scan_epoch, self.slot());
            let head = Address::from_control(state.head_address.load(Ordering::SeqCst));
            if head >= state.until {
                return Ok(None);
            }

            // Keep the prefetch ring full whenever an EMPTY slot is visible.
            let tail = Address::from_control(state.tail_address.load(Ordering::Acquire));
            let prefetch_res = if tail < state.until
                && state.slots[(tail.page() as usize) % state.num_pages]
                    .state
                    .load(Ordering::Acquire)
                    == SLOT_EMPTY
            {
                prefetch_next_pages(self.iter.store, state)
            } else {
                Ok(())
            };

            let head_page = head.page();
            let slot = &state.slots[(head_page as usize) % state.num_pages];
            let slot_state = slot.state.load(Ordering::Acquire);

            if self.last_page == Some(head_page) {
                debug_assert_ne!(slot_state, encode_slot_state(TAG_FAILED, head_page));
                let next_head = if head_page == state.until.page() {
                    state.until
                } else {
                    Address::new(head_page + 1, 0)
                };
                if state
                    .head_address
                    .compare_exchange(
                        head.control(),
                        next_head.control(),
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
                {
                    let state_cb = Arc::clone(state);
                    self.iter
                        .scan_epoch
                        .bump_with_action(move || state_cb.on_page_processed(head_page));
                }
                drop(guard);
                continue;
            }

            if slot_state == encode_slot_state(TAG_READY, head_page) {
                guard.disarm();
                self.last_page = Some(head_page);
                return Ok(Some(ConcurrentLogPage {
                    scan_epoch: &self.iter.scan_epoch,
                    worker_slot: self.slot(),
                    state,
                    slot,
                    page_id: head_page,
                    _borrow: PhantomData,
                }));
            }

            if slot_state == encode_slot_state(TAG_FAILED, head_page) {
                return Err(Status::IoError);
            }

            if slot_state != encode_slot_state(TAG_PENDING, head_page)
                && prefetch_res == Err(Status::OutOfMemory)
            {
                return Err(Status::OutOfMemory);
            }

            // Unprotect before sleeping so we never pin `scan_epoch` reclamation.
            drop(guard);

            let notify_guard = state.notify_mutex.lock().unwrap_or_else(|e| e.into_inner());
            let cur_head = Address::from_control(state.head_address.load(Ordering::SeqCst));
            let cur_slot_state = if cur_head < state.until {
                state.slots[(cur_head.page() as usize) % state.num_pages]
                    .state
                    .load(Ordering::Acquire)
            } else {
                SLOT_EMPTY
            };
            if *notify_guard == observed_seq
                && cur_head == head
                && cur_slot_state != encode_slot_state(TAG_READY, head_page)
                && cur_slot_state != encode_slot_state(TAG_FAILED, head_page)
            {
                let _ = state
                    .notify_condvar
                    .wait_timeout(notify_guard, Duration::from_millis(1));
            }
        }
    }
}

impl<K: Key, V: Value> Drop for ConcurrentLogWorker<'_, '_, K, V> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.iter.scan_epoch.release(slot);
            self.iter.state.notify_waiters();
        }
    }
}

/// Epoch-protected handle to a ready immutable page in a
/// [`ConcurrentLogPageIterator`].
///
/// Multiple workers may concurrently hold handles to the same page and claim
/// disjoint records through [`Self::next_record`] or [`Self::records`].
/// Dropping this handle releases this worker's epoch protection so the ring
/// buffer slot can be reclaimed once all workers leave the page.
pub struct ConcurrentLogPage<'w, K: Key, V: Value> {
    scan_epoch: &'w LightEpoch,
    worker_slot: &'w SlotId,
    state: &'w ConcurrentScanState<K, V>,
    slot: &'w ConcurrentPageSlot,
    page_id: u64,
    _borrow: PhantomData<&'w ()>,
}

impl<K: Key, V: Value> ConcurrentLogPage<'_, K, V> {
    /// Logical page number (matching C++ `ConcurrentLogPage::id()`).
    pub fn page_id(&self) -> u64 {
        self.page_id
    }

    /// Starting logical address of this page slice.
    pub fn base(&self) -> Address {
        // SAFETY: `self` keeps `scan_epoch` protected for `READY(self.page_id)`,
        // so `slot.data` is immutable for the lifetime of `self`.
        unsafe { (*self.slot.data.get()).base }
    }

    /// Number of valid records indexed in this page.
    pub fn record_count(&self) -> usize {
        // SAFETY: as above.
        unsafe { (*self.slot.data.get()).records.len() }
    }

    /// Structural decoding error observed at the tail of this page, if any.
    pub fn error(&self) -> Option<Status> {
        // SAFETY: as above.
        unsafe { (*self.slot.data.get()).error }
    }

    /// Atomically claims and returns the next unclaimed record in this page.
    pub fn next_record(&self) -> Option<ScannedRecord<'_, K, V>> {
        // SAFETY: `self` keeps `scan_epoch` protected for `READY(self.page_id)`,
        // so `slot.data` is immutable and synchronized by the Acquire load of
        // `READY(self.page_id)`.
        let data = unsafe { &*self.slot.data.get() };
        let len = data.records.len();
        if self.slot.next_record.load(Ordering::Relaxed) >= len {
            return None;
        }
        let idx = self.slot.next_record.fetch_add(1, Ordering::AcqRel);
        let &(offset, size) = data.records.get(idx)?;
        let ptr = data.buf.as_ptr();
        // SAFETY: `offset` and `size` were validated by `index_page_records`
        // inside `0..data.valid_bytes`, and `ptr` retains SRW provenance for `'w`.
        let record = unsafe { Record::<K, V>::from_ptr(ptr.add(offset)) };
        let info = record.info();
        // SAFETY: non-null validated record in an immutable page.
        let key = unsafe { &*record.key_ptr() };
        let value = (!info.tombstone()).then(|| {
            // SAFETY: as above.
            unsafe { &*record.value_ptr() }
        });
        Some(ScannedRecord {
            address: data.base.add(offset as u64),
            info,
            key,
            value,
            raw: ptr.wrapping_add(offset).cast(),
            size,
        })
    }

    /// Iterator yielding unclaimed records from this page.
    pub fn records(&self) -> impl Iterator<Item = ScannedRecord<'_, K, V>> {
        std::iter::from_fn(move || self.next_record())
    }
}

impl<K: Key, V: Value> Drop for ConcurrentLogPage<'_, K, V> {
    fn drop(&mut self) {
        self.scan_epoch.unprotect(self.worker_slot);
        self.state.notify_waiters();
    }
}

/// Claims all currently `SLOT_EMPTY` ring slots under `prefetch_lock`, copies
/// in-memory pages immediately under transient `store.epoch` protection, then
/// issues async disk reads after releasing all locks and helper slots.
fn prefetch_next_pages<K: Key, V: Value>(
    store: &FasterKv<K, V>,
    state: &Arc<ConcurrentScanState<K, V>>,
) -> Result<(), Status> {
    struct HelperSlotGuard<'a> {
        epoch: &'a super::epoch::LightEpoch,
        slot: Option<SlotId>,
    }
    impl Drop for HelperSlotGuard<'_> {
        fn drop(&mut self) {
            if let Some(slot) = self.slot.take() {
                self.epoch.release(slot);
            }
        }
    }
    let mut helper = HelperSlotGuard {
        epoch: &store.inner.epoch,
        slot: None,
    };
    let mut disk_reads: Vec<(Address, usize)> = Vec::new();
    let mut any_ready = false;
    let mut result = Ok(());

    {
        let _guard = state
            .prefetch_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        loop {
            let tail = Address::from_control(state.tail_address.load(Ordering::Acquire));
            if tail >= state.until {
                break;
            }
            let page = tail.page();
            let slot = &state.slots[(page as usize) % state.num_pages];
            if slot.state.load(Ordering::Acquire) != SLOT_EMPTY {
                break;
            }
            if helper.slot.is_none() {
                match store.inner.epoch.reserve_helper() {
                    Some(slot_id) => helper.slot = Some(slot_id),
                    None => {
                        result = Err(Status::OutOfMemory);
                        break;
                    }
                }
            }
            let (next_tail, len) = page_slice(tail, state.until, state.page_size);
            slot.state
                .store(encode_slot_state(TAG_PENDING, page), Ordering::Release);
            state
                .tail_address
                .store(next_tail.control(), Ordering::Release);

            let hslot = helper.slot.as_ref().unwrap();
            let _prot = store.inner.epoch.scoped_protection(hslot);
            if tail >= store.inner.hlog.head.load() {
                // SAFETY: `tail >= head` under `store.inner.epoch` protection keeps
                // the frame resident and immutable; `slot` is exclusively owned
                // in `PENDING(page)`.
                unsafe {
                    let data = &mut *slot.data.get();
                    data.buf.ensure_capacity(len, state.page_size as usize);
                    std::ptr::copy_nonoverlapping(
                        store.inner.hlog.get(tail),
                        data.buf.as_ptr(),
                        len,
                    );
                }
                drop(_prot);
                state.finish_page_ready(slot, tail, len);
                any_ready = true;
            } else {
                drop(_prot);
                disk_reads.push((tail, len));
            }
        }
    }

    drop(helper);
    if any_ready {
        state.notify_waiters();
    }
    for (start, len) in disk_reads {
        let state_cb = Arc::clone(state);
        store.inner.hlog.read_async(
            start,
            len,
            Box::new(move |r| state_cb.on_page_read(start, len, r)),
        );
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::StoreConfig;
    use crate::core::device::{Device, ReadCallback, WriteCallback};
    use std::sync::atomic::{AtomicU64, Ordering};

    fn single_atomic_record_store() -> (FasterKv<u64, AtomicU64>, Address, Address) {
        let mut store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
            index_buckets: 16,
            log: crate::core::hlog::LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        let mut bytes = vec![0u8; 88];
        bytes[64..72].copy_from_slice(&(1u64 << 48).to_ne_bytes());
        bytes[72..80].copy_from_slice(&7u64.to_ne_bytes());
        bytes[80..88].copy_from_slice(&42u64.to_ne_bytes());
        store.core_mut().hlog.load_page(0, &bytes);
        let begin = Address::new(0, 64);
        let end = Address::new(0, 88);
        store.core_mut().hlog.recovery_reset(begin, begin, end);
        (store, begin, end)
    }

    #[test]
    fn scanned_atomic_values_can_be_shared_and_updated() {
        let (store, begin, end) = single_atomic_record_store();
        let mut scanner = store.scan(begin, end);
        let mut page = scanner.next_page().unwrap().unwrap();
        let mut records = page.records();
        let record = records.next().unwrap();
        assert_eq!(record.size(), 24);
        assert_eq!(*record.key, 7);
        let value = record.value.unwrap();
        value.store(99, Ordering::Relaxed);
        std::thread::scope(|scope| {
            scope.spawn(|| record.value.unwrap().fetch_add(1, Ordering::Relaxed));
            scope.spawn(|| value.fetch_add(1, Ordering::Relaxed));
        });
        assert_eq!(value.load(Ordering::Relaxed), 101);
    }

    #[test]
    fn record_iterator_atomic_values_can_be_shared_and_updated() {
        let (store, begin, end) = single_atomic_record_store();
        for mode in [
            LogBuffering::UnBuffered,
            LogBuffering::SinglePage,
            LogBuffering::DoublePage,
        ] {
            let mut iter = store.scan_records(begin, end, mode);
            let record = iter.next_record().unwrap().unwrap();
            assert_eq!(record.size(), 24);
            assert_eq!(*record.key, 7);
            let value = record.value.unwrap();
            value.store(50, Ordering::Relaxed);
            std::thread::scope(|scope| {
                scope.spawn(|| record.value.unwrap().fetch_add(2, Ordering::Relaxed));
                scope.spawn(|| value.fetch_add(3, Ordering::Relaxed));
            });
            assert_eq!(value.load(Ordering::Relaxed), 55);
            assert!(iter.next_record().unwrap().is_none());
        }
    }

    #[test]
    fn concurrent_page_iterator_atomic_values_can_be_shared_and_updated() {
        let (store, begin, end) = single_atomic_record_store();
        let iter = store.scan_concurrent(begin, end);
        let mut worker = iter.worker().unwrap();
        let page = worker.next_page().unwrap().unwrap();
        assert_eq!(page.page_id(), 0);
        assert_eq!(page.record_count(), 1);
        let record = page.next_record().unwrap();
        assert_eq!(*record.key, 7);
        let value = record.value.unwrap();
        value.store(10, Ordering::Relaxed);
        std::thread::scope(|scope| {
            scope.spawn(|| record.value.unwrap().fetch_add(4, Ordering::Relaxed));
            scope.spawn(|| value.fetch_add(5, Ordering::Relaxed));
        });
        assert_eq!(value.load(Ordering::Relaxed), 19);
        assert!(page.next_record().is_none());
        drop(page);
        assert!(worker.next_page().unwrap().is_none());
    }

    #[test]
    fn concurrent_iterator_clamps_num_pages_to_max_ring_pages() {
        let (store, begin, end) = single_atomic_record_store();
        assert_eq!(
            store
                .scan_concurrent_with_buffers(begin, end, 0)
                .num_pages(),
            1
        );
        assert_eq!(
            store
                .scan_concurrent_with_buffers(begin, end, 1000)
                .num_pages(),
            ConcurrentLogPageIterator::<u64, AtomicU64>::MAX_RING_PAGES
        );
    }

    #[test]
    fn early_drop_with_inflight_async_reads_is_safe_and_leak_free() {
        #[derive(Default)]
        struct DeferredReads(Mutex<Vec<(usize, ReadCallback)>>);

        impl Device for DeferredReads {
            unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
                done(Ok(()));
            }
            fn read_async(&self, _: u64, len: usize, done: ReadCallback) {
                self.0.lock().unwrap().push((len, done));
            }
        }

        let device = Arc::new(DeferredReads::default());
        let mut store = FasterKv::<u64, u64>::with_device(
            StoreConfig {
                index_buckets: 16,
                log: crate::core::hlog::LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            device.clone(),
        );
        // Set head = page 4 so pages 0..4 are on disk.
        let begin = Address::new(0, 64);
        let head = Address::new(4, 0);
        let end = Address::new(4, 0);
        store.core_mut().hlog.recovery_reset(begin, head, end);

        // 1. LogRecordIterator(DoublePage) dropped with pending reads in flight.
        {
            let mut iter = store.scan_records(begin, end, LogBuffering::DoublePage);
            iter.prime_frames().unwrap();
            assert_eq!(device.0.lock().unwrap().len(), 3);
        }
        for (i, (len, done)) in std::mem::take(&mut *device.0.lock().unwrap())
            .into_iter()
            .enumerate()
        {
            if i == 0 {
                done(Ok(vec![0u8; len]));
            } else {
                done(Err(io::Error::other("late failure after drop")));
            }
        }

        // 2. ConcurrentLogPageIterator dropped with pending reads in flight;
        // verify zero Arc cycles and clean deallocation of both state & epoch.
        let (weak_state, weak_epoch) = {
            let iter = store.scan_concurrent_with_buffers(begin, end, 3);
            assert_eq!(device.0.lock().unwrap().len(), 3);
            (
                Arc::downgrade(&iter.state),
                Arc::downgrade(&iter.scan_epoch),
            )
        };
        assert!(weak_epoch.upgrade().is_none(), "scan_epoch must not leak");
        assert!(
            weak_state.upgrade().is_some(),
            "in-flight callbacks retain state until completion"
        );
        for (i, (len, done)) in std::mem::take(&mut *device.0.lock().unwrap())
            .into_iter()
            .enumerate()
        {
            if i % 2 == 0 {
                done(Ok(vec![0u8; len]));
            } else {
                done(Err(io::Error::other("late failure after drop")));
            }
        }
        assert!(
            weak_state.upgrade().is_none(),
            "state must drop once all callbacks complete"
        );
    }

    #[test]
    fn trailing_sub_word_nonzero_bytes_report_corruption() {
        let mut store = FasterKv::<u64, u64>::new(StoreConfig {
            index_buckets: 16,
            log: crate::core::hlog::LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        // Valid 24-byte record at offset 64..88 plus 4 trailing non-zero bytes at 88..92.
        let mut bytes = vec![0u8; 92];
        bytes[64..72].copy_from_slice(&(1u64 << 48).to_ne_bytes());
        bytes[72..80].copy_from_slice(&11u64.to_ne_bytes());
        bytes[80..88].copy_from_slice(&22u64.to_ne_bytes());
        bytes[90] = 0xAA;
        store.core_mut().hlog.load_page(0, &bytes);
        let begin = Address::new(0, 64);
        let end = Address::new(0, 92);
        store.core_mut().hlog.recovery_reset(begin, begin, end);

        let mut iter = store.scan_records(begin, end, LogBuffering::SinglePage);
        let rec = iter.next_record().unwrap().unwrap();
        assert_eq!((*rec.key, *rec.value.unwrap()), (11, 22));
        assert_eq!(iter.next_record().err(), Some(Status::Corruption));
        // Sticky error on repeated call.
        assert_eq!(iter.next_record().err(), Some(Status::Corruption));

        let concurrent = store.scan_concurrent(begin, end);
        let mut worker = concurrent.worker().unwrap();
        let page = worker.next_page().unwrap().unwrap();
        assert_eq!(page.error(), Some(Status::Corruption));
        let rec = page.next_record().unwrap();
        assert_eq!((*rec.key, *rec.value.unwrap()), (11, 22));
        assert!(page.next_record().is_none());
    }

    #[test]
    fn multi_page_ring_reuse_and_double_buffering_under_miri() {
        #[derive(Default)]
        struct MemDisk(Mutex<std::collections::BTreeMap<u64, Vec<u8>>>);

        impl Device for MemDisk {
            unsafe fn write_async(
                &self,
                offset: u64,
                data: *const u8,
                len: usize,
                done: WriteCallback,
            ) {
                // SAFETY: caller keeps `data..data + len` valid until `done`.
                let bytes = unsafe { std::slice::from_raw_parts(data, len) };
                let page = offset >> 12;
                let in_page = (offset & 4095) as usize;
                let mut map = self.0.lock().unwrap();
                let buf = map.entry(page).or_insert_with(|| vec![0u8; 4096]);
                buf[in_page..in_page + len].copy_from_slice(bytes);
                drop(map);
                done(Ok(()));
            }
            fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
                let page = offset >> 12;
                let in_page = (offset & 4095) as usize;
                let out = self.0.lock().unwrap()[&page][in_page..in_page + len].to_vec();
                done(Ok(out));
            }
        }

        let disk = Arc::new(MemDisk::default());
        // Populate 4 disk pages (pages 0..4), 3 records per page (12 records total).
        {
            let mut map = disk.0.lock().unwrap();
            for page in 0..4u64 {
                let mut buf = vec![0u8; 4096];
                let start = if page == 0 { 64usize } else { 0usize };
                for idx in 0..3u64 {
                    let off = start + (idx as usize) * 24;
                    let key = page * 3 + idx;
                    let val = key * 10;
                    buf[off..off + 8].copy_from_slice(&(1u64 << 48).to_ne_bytes());
                    buf[off + 8..off + 16].copy_from_slice(&key.to_ne_bytes());
                    buf[off + 16..off + 24].copy_from_slice(&val.to_ne_bytes());
                }
                map.insert(page, buf);
            }
        }

        let mut store = FasterKv::<u64, AtomicU64>::with_device(
            StoreConfig {
                index_buckets: 16,
                log: crate::core::hlog::LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            disk,
        );
        let begin = Address::new(0, 64);
        let end = Address::new(4, 0);
        // Mark pages 0..4 as evicted to disk (head == end).
        store.core_mut().hlog.recovery_reset(begin, end, end);

        // Exercise DoublePage prefetch & frame reuse across 4 pages.
        let mut rec_iter = store.scan_records(begin, end, LogBuffering::DoublePage);
        let mut seen = Vec::new();
        while let Some(rec) = rec_iter.next_record().unwrap() {
            seen.push((*rec.key, rec.value.unwrap().fetch_add(1, Ordering::Relaxed)));
        }
        assert_eq!(seen.len(), 12);
        for (i, (k, v)) in seen.into_iter().enumerate() {
            assert_eq!((k, v), (i as u64, (i as u64) * 10));
        }

        // Exercise 2 concurrent worker threads wrapping a 2-slot ring across 4 pages,
        // mutating AtomicU64 values and reclaiming slots via scan_epoch.
        let concurrent = store.scan_concurrent_with_buffers(begin, end, 2);
        let hits: Vec<AtomicUsize> = (0..12).map(|_| AtomicUsize::new(0)).collect();
        std::thread::scope(|scope| {
            for _ in 0..2 {
                let concurrent = &concurrent;
                let hits = &hits;
                scope.spawn(move || {
                    let mut worker = concurrent.worker().unwrap();
                    while let Some(page) = worker.next_page().unwrap() {
                        for rec in page.records() {
                            let k = *rec.key as usize;
                            let prev = rec.value.unwrap().fetch_add(1, Ordering::Relaxed);
                            assert_eq!(prev, (k as u64) * 10);
                            hits[k].fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        for (k, h) in hits.iter().enumerate() {
            assert_eq!(h.load(Ordering::Relaxed), 1, "key {k} missed or duplicated");
        }
    }

    #[test]
    fn scan_preserves_clamping_empty_ranges_and_canonical_page_ends() {
        use super::super::hlog::{Allocation, LogConfig};
        let store = FasterKv::<u64, u64>::new(StoreConfig {
            index_buckets: 16,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        assert!(matches!(
            store.inner.hlog.allocate(4096 - 64),
            Allocation::Ok(_)
        ));
        assert_eq!(
            store.inner.hlog.new_page(0),
            crate::core::hlog::NewPageResult::Opened
        );
        assert!(matches!(store.inner.hlog.allocate(4096), Allocation::Ok(_)));
        assert_eq!(
            store.inner.hlog.new_page(1),
            crate::core::hlog::NewPageResult::Opened
        );
        assert!(matches!(store.inner.hlog.allocate(24), Allocation::Ok(_)));
        let end = store.tail_address();
        store.shift_read_only_to(end);

        let mut scanner = store.scan(Address::new(0, 0), Address::MAX);
        assert_eq!(scanner.until(), end);
        for base in [Address::new(0, 64), Address::new(1, 0), Address::new(2, 0)] {
            let mut page = scanner.next_page().unwrap().unwrap();
            assert_eq!(page.base(), base);
            assert!(page.records().next().is_none());
        }
        assert!(scanner.next_page().unwrap().is_none());

        let mut page = store.scan(Address::new(1, 0), Address::new(2, 0));
        assert_eq!(
            page.next_page().unwrap().unwrap().base(),
            Address::new(1, 0)
        );
        assert!(page.next_page().unwrap().is_none());
        for begin in [end, Address::new(3, 0)] {
            assert!(store.scan(begin, end).next_page().unwrap().is_none());
        }
    }
}
