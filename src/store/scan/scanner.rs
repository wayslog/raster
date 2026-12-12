//! Page-at-a-time hybrid-log scanner (`LogScanner` and `ScanPage`).

use super::{
    AlignedPageBuf, DecodeStep, ScannedRecord, copy_disk_slice, decode_next_record, page_slice,
    try_copy_resident_slice,
};
use crate::common::epoch::SlotId;
use crate::store::FasterKvCore;
use crate::types::address::Address;
use crate::types::kv::{Key, Value};
use crate::types::record::{RawFrameStep, decode_raw_frame};
use crate::types::status::Status;
use std::marker::PhantomData;
use std::sync::mpsc;

pub struct LogScanner<'a, K: Key, V: Value> {
    pub(super) store: &'a FasterKvCore<K, V>,
    pub(super) slot: Option<SlotId>,
    pub(super) next: Address,
    pub(super) until: Address,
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
            next: begin.max(store.hlog().begin.load()),
            until: until.min(store.hlog().safe_read_only()),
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
            self.slot = self.store.epoch().reserve_helper();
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
            store.epoch().is_protected(slot),
            "scanning requires an active session"
        );
        self.read_next(Some(slot))
    }

    fn read_next(&mut self, borrowed: Option<&SlotId>) -> Result<Option<ScanPage<K, V>>, Status> {
        if self.next >= self.until {
            return Ok(None);
        }
        let start = self.next;
        if !self.store.hlog().valid_record_boundary(start)
            || !self.store.hlog().valid_address(self.until)
        {
            return Err(Status::InvalidArgument);
        }
        let slot = borrowed.or(self.slot.as_ref()).ok_or(Status::OutOfMemory)?;
        let (end, len) = page_slice(start, self.until, self.store.hlog().page_size());
        self.next = end;
        let valid_bytes = len.next_multiple_of(8);
        let mut buf = AlignedPageBuf::new();
        buf.ensure_capacity(valid_bytes, valid_bytes);
        if borrowed.is_none() {
            self.store.epoch().protect_and_drain(slot);
        }
        let resident =
            try_copy_resident_slice(self.store.hlog(), start, len, valid_bytes, &mut buf);
        if borrowed.is_none() {
            self.store.epoch().unprotect(slot);
        }
        if !resident {
            let (tx, rx) = mpsc::channel();
            self.store
                .hlog()
                .read_async(start, len, Box::new(move |r| drop(tx.send(r))));
            let bytes = self
                .store
                .hlog()
                .device
                .wait_for_completion(rx)
                .map_err(|_| Status::IoError)?
                .map_err(|_| Status::IoError)?;
            copy_disk_slice(&mut buf, &bytes, len, valid_bytes)?;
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
            self.store.epoch().release(slot);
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
        let mut stopped = false;
        let error = &mut self.error;
        std::iter::from_fn(move || {
            if stopped {
                return None;
            }
            // SAFETY: `ptr` is 64-byte aligned with SRW provenance over `bytes`
            // initialized bytes owned by `self` for the iterator's lifetime.
            match unsafe { decode_next_record::<K, V>(ptr, base, bytes, &mut offset) } {
                DecodeStep::Record(record) => Some(record),
                DecodeStep::EndOfPage => {
                    stopped = true;
                    None
                }
                DecodeStep::Corruption => {
                    stopped = true;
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
        let mut cur = 0usize;
        loop {
            // SAFETY: `ptr` is aligned to `RECORD_ALIGN` with `valid_bytes`
            // initialized bytes and `cur` stays aligned.
            match unsafe { decode_raw_frame::<K, V>(ptr, valid_bytes, &mut cur) } {
                RawFrameStep::Record { offset, size, .. } | RawFrameStep::Skip { offset, size } => {
                    let addr = base.add(offset as u64);
                    let end = addr.add(size as u64);
                    if addr == until || end == until {
                        return Ok(true);
                    }
                    if addr > until {
                        return Ok(false);
                    }
                }
                RawFrameStep::EndOfPage { .. } => return Ok(false),
                RawFrameStep::Corruption => {
                    self.error = Some(Status::Corruption);
                    return Err(Status::Corruption);
                }
            }
        }
    }
}
