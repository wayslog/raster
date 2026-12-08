//! Buffered streaming record-by-record iterator (`LogRecordIterator`).

use super::{
    AlignedPageBuf, DecodeStep, LogBuffering, ScannedRecord, copy_disk_slice, decode_next_record,
    page_slice, try_copy_resident_slice,
};
use crate::core::epoch::SlotId;
use crate::core::store::FasterKv;
use crate::types::address::Address;
use crate::types::kv::{Key, Value};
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
            && (!store.inner.hlog.valid_record_boundary(begin)
                || !store.inner.hlog.valid_address(until))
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

    pub(super) fn prime_frames(&mut self) -> Result<(), Status> {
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
        let resident = try_copy_resident_slice(
            &self.store.inner.hlog,
            start,
            len,
            page_size as usize,
            &mut self.frames[idx].buf,
        );
        self.store.inner.epoch.unprotect(slot);
        if resident {
            self.frames[idx].state = FrameState::Ready {
                base: start,
                valid_bytes: len,
            };
        } else {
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
            Ok(Ok(bytes)) => bytes,
            _ => {
                self.frames[self.active].state = FrameState::Error(Status::IoError);
                return Err(Status::IoError);
            }
        };
        let page_size = self.store.inner.hlog.page_size() as usize;
        if let Err(err) = copy_disk_slice(&mut self.frames[self.active].buf, &bytes, len, page_size)
        {
            self.frames[self.active].state = FrameState::Error(err);
            return Err(err);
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
