//! Log scans (FASTER `log_scan.h`).
//!
//! A scan copies one page range at a time into an owned buffer: in-memory
//! pages are copied under epoch protection, older pages are read from the
//! device. Records in a copied page can be inspected without holding the
//! epoch, and several threads can share a scanner or consume pages in parallel
//! through [`ConcurrentLogPageIterator`]. Scans cover `[begin, until)` with
//! `until` capped at the safe read-only address, so every scanned record is
//! immutable apart from its header bits.

mod concurrent;
mod record_iter;
mod scanner;

pub use concurrent::{ConcurrentLogPage, ConcurrentLogPageIterator, ConcurrentLogWorker};
pub use record_iter::LogRecordIterator;
pub use scanner::{LogScanner, ScanPage};

use crate::device::aligned_buf::UninitAlignedBuf;
use crate::log::HybridLog;
use crate::store::{FasterKv, FasterKvCore};
use crate::types::address::Address;
use crate::types::bytes::{AtomicSpanByte, SpanByte, SpanByteKey};
use crate::types::kv::{Key, Value};
use crate::types::record::{Layout, RawFrameStep, RecordInfo, decode_raw_frame};
use crate::types::status::Status;

/// A record inside a [`ScanPage`], [`LogRecordIterator`], or [`ConcurrentLogPage`].
///
/// Only typed access is exposed: raw words could overlap an atomic value and
/// allow a non-atomic read while another thread updates that value.
///
/// ```compile_fail
/// use rasterkv::scan::ScannedRecord;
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

impl<'p, V> ScannedRecord<'p, SpanByteKey, V> {
    /// Returns the scanned record's inline key bytes with full-record provenance.
    #[inline]
    pub fn key_bytes(&self) -> &'p [u8] {
        // SAFETY: `ScannedRecord` holds a validated, immutable record for `'p`,
        // and `self.key_ptr()` preserves full-record provenance from `self.raw`.
        unsafe { SpanByteKey::as_bytes_ptr(self.key_ptr()) }
    }
}

impl<'p, K: Key> ScannedRecord<'p, K, SpanByte> {
    /// Returns the scanned record's inline value bytes, or `None` for tombstones.
    #[inline]
    pub fn value_bytes(&self) -> Option<&'p [u8]> {
        let ptr = self.value_ptr()?;
        // SAFETY: `ScannedRecord` holds a validated, immutable non-tombstone
        // record for `'p`, and `ptr` preserves full-record provenance.
        Some(unsafe { SpanByte::as_bytes_ptr(ptr) })
    }
}

impl<K: Key> ScannedRecord<'_, K, AtomicSpanByte> {
    /// Returns a consistent snapshot of the scanned record's value bytes, or
    /// `None` for tombstones.
    #[inline]
    pub fn value_snapshot(&self) -> Option<Vec<u8>> {
        let ptr = self.value_ptr()?;
        // SAFETY: `ScannedRecord` holds a validated non-tombstone record whose
        // underlying page buffer retains full-record provenance.
        Some(unsafe { AtomicSpanByte::snapshot_ptr(ptr) })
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
    pub(super) const fn frame_count(self) -> usize {
        match self {
            Self::UnBuffered => 1,
            Self::SinglePage => 2,
            Self::DoublePage => 3,
        }
    }
}

/// Owned 64-byte (or 4 KiB) aligned buffer for copied/read log pages, backed
/// by [`UninitAlignedBuf`] to preserve `SharedReadWrite` provenance under Miri.
pub(super) struct AlignedPageBuf(UninitAlignedBuf);

impl AlignedPageBuf {
    #[inline]
    pub(super) fn new() -> Self {
        Self(UninitAlignedBuf::empty(64))
    }

    #[inline]
    pub(super) fn ensure_capacity(&mut self, needed: usize, page_size: usize) {
        self.0.ensure_page_capacity(needed, page_size);
    }

    #[inline(always)]
    pub(super) fn as_ptr(&self) -> *mut u8 {
        self.0.as_raw_ptr()
    }
}

pub(super) enum DecodeStep<'p, K, V> {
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
pub(super) unsafe fn decode_next_record<'p, K: Key, V: Value>(
    ptr: *mut u8,
    base: Address,
    valid_bytes: usize,
    offset: &mut usize,
) -> DecodeStep<'p, K, V> {
    loop {
        let mut next = *offset;
        // SAFETY: caller guarantees `ptr` is aligned to `RECORD_ALIGN` with
        // `valid_bytes` initialized immutable bytes and aligned `next`.
        match unsafe { decode_raw_frame::<K, V>(ptr, valid_bytes, &mut next) } {
            RawFrameStep::Skip { .. } => {
                *offset = next;
                continue;
            }
            RawFrameStep::EndOfPage { .. } => {
                *offset = next;
                return DecodeStep::EndOfPage;
            }
            RawFrameStep::Corruption => return DecodeStep::Corruption,
            RawFrameStep::Record {
                offset: cur,
                size,
                info,
                record,
            } => {
                // SAFETY: complete aligned record lies within `valid_bytes`.
                if !info.tombstone() && !unsafe { V::validate_persisted_ptr(record.value_ptr()) } {
                    return DecodeStep::Corruption;
                }
                *offset = next;
                let address = base.add(cur as u64);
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
    }
}

/// Pure in-memory page decoder used by fuzz targets and deterministic
/// corruption smoke tests.
pub(crate) fn fuzz_decode_page_bytes_with<K: Key, V: Value>(
    raw: &[u8],
    mut visit: impl FnMut(&ScannedRecord<'_, K, V>),
) -> usize {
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
                visit(&rec);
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
pub(super) unsafe fn index_page_records<K: Key, V: Value>(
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
pub(super) fn page_slice(start: Address, until: Address, page_size: u64) -> (Address, usize) {
    let (end, end_offset) = if start.page() == until.page() {
        (until, until.offset())
    } else {
        (Address::new(start.page() + 1, 0), page_size)
    };
    (end, (end_offset - start.offset()) as usize)
}

impl<K: Key, V: Value> FasterKvCore<K, V> {
    pub(crate) fn scan(&self, begin: Address, until: Address) -> LogScanner<'_, K, V> {
        let slot = self.epoch().reserve_helper();
        let begin = begin.max(self.hlog().begin.load());
        let until = until.min(self.hlog().safe_read_only());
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
        self.core().scan(begin, until)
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

/// If `start >= hlog.head`, copies `len` bytes from the in-memory log frame into
/// `buf` (which is grown to at least `min_cap` bytes) under caller-held epoch
/// protection and returns `true`. Otherwise returns `false` so the caller can
/// issue `hlog.read_async`.
pub(super) fn try_copy_resident_slice(
    hlog: &HybridLog,
    start: Address,
    len: usize,
    min_cap: usize,
    buf: &mut AlignedPageBuf,
) -> bool {
    if start >= hlog.head.load() {
        buf.ensure_capacity(len, min_cap);
        if len > 0 {
            // SAFETY: `start >= head` under caller-held epoch protection keeps
            // the read-only frame from being reclaimed during the copy, and `buf`
            // has capacity `>= len`.
            unsafe {
                std::ptr::copy_nonoverlapping(hlog.get(start), buf.as_ptr(), len);
            }
        }
        true
    } else {
        false
    }
}

/// Validates that a disk read returned `expected_len` bytes and copies them into
/// `buf` (grown to at least `min_cap`).
pub(super) fn copy_disk_slice(
    buf: &mut AlignedPageBuf,
    bytes: &[u8],
    expected_len: usize,
    min_cap: usize,
) -> Result<(), Status> {
    if bytes.len() != expected_len {
        return Err(Status::IoError);
    }
    buf.ensure_capacity(expected_len, min_cap);
    if expected_len > 0 {
        // SAFETY: `buf` holds at least `expected_len` bytes and `bytes.len() == expected_len`.
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), buf.as_ptr(), expected_len);
        }
    }
    Ok(())
}
