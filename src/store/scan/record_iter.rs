//! Buffered streaming record-by-record iterator (`LogRecordIterator`).

use super::{
    AlignedPageBuf, DecodeStep, LogBuffering, ScannedRecord, copy_disk_slice, decode_next_record,
    page_slice, try_copy_resident_slice,
};
use crate::common::epoch::SlotId;
use crate::store::FasterKv;
use crate::types::address::Address;
use crate::types::kv::{Key, Value};
use crate::types::record::Layout;
use crate::types::status::Status;
use std::io;
use std::sync::mpsc;

enum FrameState {
    Empty,
    Pending {
        base: Address,
        len: usize,
        rx: mpsc::Receiver<io::Result<Vec<u8>>>,
    },
    DeviceBuffer {
        base: Address,
        bytes: Vec<u8>,
    },
    ScanBuffer {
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
/// use rasterkv::{Address, FasterKv, LogBuffering, StoreConfig};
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
            && (!store.hlog().valid_record_boundary(begin) || !store.hlog().valid_address(until))
        {
            Some(Status::InvalidArgument)
        } else {
            None
        };
        let frame_count = buffering.frame_count();
        let frames = (0..frame_count).map(|_| RecordFrame::new()).collect();
        let slot = if begin < until && initial_error.is_none() {
            store.epoch().reserve_helper()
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
        if !self.primed {
            self.prime_frames()?;
        }
        loop {
            let (base, valid_bytes, ptr) = match self.frames[self.active].state {
                FrameState::Error(status) => return Err(status),
                FrameState::Empty => return Ok(None),
                FrameState::Pending { .. } => {
                    self.await_active_frame()?;
                    continue;
                }
                FrameState::ScanBuffer { base, valid_bytes } => {
                    (base, valid_bytes, self.frames[self.active].buf.as_ptr())
                }
                FrameState::DeviceBuffer {
                    base,
                    ref mut bytes,
                } => (base, bytes.len(), bytes.as_mut_ptr()),
            };
            // SAFETY: Both buffers are record-aligned and expose a raw pointer
            // without creating a slice over the interior-mutable record bytes.
            // The record borrows the iterator, so its frame cannot be reused.
            match unsafe { decode_next_record::<K, V>(ptr, base, valid_bytes, &mut self.offset) } {
                DecodeStep::Record(record) => return Ok(Some(record)),
                DecodeStep::Corruption => {
                    self.frames[self.active].state = FrameState::Error(Status::Corruption);
                    return Err(Status::Corruption);
                }
                DecodeStep::EndOfPage => {
                    self.offset = 0;
                    self.frames[self.active].state = FrameState::Empty;
                    if self.next_issue < self.until {
                        self.fill_frame(self.active)?;
                    }
                    self.active = (self.active + 1) % self.frames.len();
                }
            }
        }
    }

    pub(super) fn prime_frames(&mut self) -> Result<(), Status> {
        if let Some(err) = self.initial_error {
            return Err(err);
        }
        for idx in 0..self.frames.len() {
            if self.next_issue >= self.until {
                break;
            }
            self.fill_frame(idx)?;
        }
        self.primed = true;
        Ok(())
    }

    fn fill_frame(&mut self, idx: usize) -> Result<(), Status> {
        if self.slot.is_none() {
            self.slot = self.store.epoch().reserve_helper();
        }
        let slot = self.slot.as_ref().ok_or(Status::OutOfMemory)?;
        let start = self.next_issue;
        let page_size = self.store.hlog().page_size();
        let (end, len) = page_slice(start, self.until, page_size);
        self.next_issue = end;

        self.store.epoch().protect_and_drain(slot);
        let resident = try_copy_resident_slice(
            self.store.hlog(),
            start,
            len,
            page_size as usize,
            &mut self.frames[idx].buf,
        );
        self.store.epoch().unprotect(slot);
        if resident {
            self.frames[idx].state = FrameState::ScanBuffer {
                base: start,
                valid_bytes: len,
            };
        } else {
            let (tx, rx) = mpsc::channel();
            self.store
                .hlog()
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
        let bytes = match self.store.hlog().device.wait_for_completion(rx) {
            Ok(Ok(bytes)) if bytes.len() == len => bytes,
            _ => {
                self.frames[self.active].state = FrameState::Error(Status::IoError);
                return Err(Status::IoError);
            }
        };
        self.offset = 0;
        if bytes.as_ptr().align_offset(Layout::<K, V>::RECORD_ALIGN) == 0 {
            self.frames[self.active].state = FrameState::DeviceBuffer { base, bytes };
            return Ok(());
        }
        let page_size = self.store.hlog().page_size() as usize;
        if let Err(err) = copy_disk_slice(&mut self.frames[self.active].buf, &bytes, len, page_size)
        {
            self.frames[self.active].state = FrameState::Error(err);
            return Err(err);
        }
        self.frames[self.active].state = FrameState::ScanBuffer {
            base,
            valid_bytes: len,
        };
        Ok(())
    }
}

impl<K: Key, V: Value> Drop for LogRecordIterator<'_, K, V> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.store.epoch().release(slot);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::LogConfig;
    use crate::store::StoreConfig;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn disk_scan_reuses_aligned_buffer_and_preserves_atomic_access() {
        let store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
            index_buckets: 16,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        let base = Address::new(0, 64);
        let mut iter = store.scan_records(base, base, LogBuffering::UnBuffered);
        iter.prime_frames().unwrap();
        let bytes: Vec<u8> = [1u64 << 48, 7, 42, 1u64 << 48, 8, 43]
            .into_iter()
            .flat_map(u64::to_ne_bytes)
            .collect();
        let ptr = bytes.as_ptr();
        let len = bytes.len();
        let (tx, rx) = mpsc::channel();
        tx.send(Ok(bytes)).unwrap();
        iter.frames[0].state = FrameState::Pending { base, len, rx };

        let record = iter.next_record().unwrap().unwrap();
        if ptr.align_offset(8) == 0 {
            assert_eq!(record.raw_ptr().0.cast::<u8>(), ptr);
        }
        assert_eq!(*record.key, 7);
        let value = record.value.unwrap();
        assert_eq!(value.fetch_add(1, Ordering::Relaxed), 42);
        assert_eq!(value.load(Ordering::Relaxed), 43);
        let next = iter.next_record().unwrap().unwrap();
        assert_eq!(*next.key, 8);
        assert_eq!(next.value.unwrap().load(Ordering::Relaxed), 43);
        assert!(iter.next_record().unwrap().is_none());

        let (tx, rx) = mpsc::channel();
        tx.send(Ok(vec![0; len - 1])).unwrap();
        iter.frames[0].state = FrameState::Pending { base, len, rx };
        assert_eq!(iter.next_record().err(), Some(Status::IoError));
    }
}
