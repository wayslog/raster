//! Asynchronous page-range flushing and contiguous `flushed_until` progression.

use super::HybridLog;
use super::storage::HybridLogStorage;
use crate::common::observe;
use crate::device::buffer_pool::PooledAlignedBuffer;
use crate::device::{Device, SECTOR};
use crate::types::address::Address;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

impl HybridLog {
    /// Makes everything below `address` read-only. Once every session has
    /// observed the shift, the newly read-only range is flushed.
    ///
    /// # Panics
    /// Before changing state, if the offset is outside the configured page,
    /// the address carries a cache tag, or it is beyond the current tail.
    /// A page-end boundary must use offset zero on the following page.
    pub(crate) fn shift_read_only_to(&self, address: Address) {
        assert!(
            self.valid_address(address) && address <= self.tail(),
            "read-only boundary must be within the configured log page and tail"
        );
        if self.read_only.monotonic_update(address) {
            let log = self.storage.clone();
            let device = self.device.clone();
            self.epoch.bump_with_action(move || {
                let _order = log
                    .flush_order
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                let previous = log.safe_read_only.fetch_max(address);
                if previous < address {
                    log.flush_range(device.as_ref(), previous, address);
                }
            });
        }
    }
}

impl HybridLogStorage {
    /// Flushes `[from, to)`, which is read-only and therefore stable, split at
    /// page boundaries. A trailing partial sector is copied so that bytes past
    /// `to`, which may still be written, are never read.
    pub(super) fn flush_range(self: &Arc<Self>, device: &dyn Device, from: Address, to: Address) {
        let mut start = from;
        while start < to {
            let (end, end_offset) = if start.page() == to.page() {
                (to, to.offset())
            } else {
                (Address::new(start.page() + 1, 0), self.page_size)
            };
            let aligned_start = start.offset() & !(SECTOR - 1);
            let aligned_end = end_offset & !(SECTOR - 1);
            let frame = self.frame_slot(start.page()).load(Ordering::Acquire);
            assert!(!frame.is_null(), "flushing unallocated hybrid log frame");
            let page_base = self.device_offset(Address::new(start.page(), 0));
            if aligned_end > aligned_start {
                let range_end = if aligned_end == end_offset {
                    end
                } else {
                    Address::new(start.page(), aligned_end)
                };
                // SAFETY: the bytes are read-only and the frame cannot be
                // reused before `flushed_until` passes this range.
                let data = unsafe { frame.add(aligned_start as usize) };
                self.write_range(
                    device,
                    start..range_end,
                    page_base + aligned_start,
                    data,
                    (aligned_end - aligned_start) as usize,
                    None,
                );
            }
            if aligned_end < end_offset {
                let tail_start = aligned_end.max(aligned_start);
                let mut copy = self.pool.acquire(SECTOR as usize);
                let stable = (end_offset - tail_start) as usize;
                // SAFETY: `[tail_start, end_offset)` is read-only and stable,
                // and `copy` has usable length `SECTOR >= stable`.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        frame.add(tail_start as usize),
                        copy.as_mut_ptr(),
                        stable,
                    )
                };
                copy.zero_tail(stable);
                let range_start = start.max(Address::new(start.page(), tail_start));
                let data = copy.as_ptr();
                self.write_range(
                    device,
                    range_start..end,
                    page_base + tail_start,
                    data,
                    SECTOR as usize,
                    Some(copy),
                );
            }
            start = end;
        }
    }

    fn write_range(
        self: &Arc<Self>,
        device: &dyn Device,
        range: std::ops::Range<Address>,
        offset: u64,
        data: *const u8,
        len: usize,
        buffer: Option<PooledAlignedBuffer>,
    ) {
        struct PendingFlushGuard {
            log: Arc<HybridLogStorage>,
            completed: bool,
        }
        impl Drop for PendingFlushGuard {
            fn drop(&mut self) {
                if !self.completed {
                    observe::trace_warn!("hybrid log flush aborted before completion");
                    self.log.flush_failed.store(true, Ordering::Release);
                }
                self.log.pending_flushes.fetch_sub(1, Ordering::AcqRel);
            }
        }

        self.pending_flushes.fetch_add(1, Ordering::AcqRel);
        let mut flush_guard = PendingFlushGuard {
            log: self.clone(),
            completed: false,
        };
        // A zero-padded partial sector must land before any later write of the
        // same sector, so wait for it; full-sector writes never overlap.
        let wait = buffer.is_some();
        let (sent, finished) = std::sync::mpsc::channel();
        let done = Box::new(move |result: std::io::Result<()>| {
            drop(buffer);
            match result {
                Ok(()) => flush_guard.log.complete_flush(range.start, range.end),
                // Leave the range unflushed; waiters observe `flush_failed`.
                Err(err) => {
                    observe::trace_warn!(
                        error = %err,
                        start = ?range.start,
                        end = ?range.end,
                        "hybrid log flush failed"
                    );
                    flush_guard.log.flush_failed.store(true, Ordering::Release);
                }
            }
            flush_guard.completed = true;
            drop(flush_guard);
            let _ = sent.send(());
        });
        // SAFETY: `data` is either stable frame memory (see `flush_range`) or
        // `buffer`. The callback owns the storage and buffer until completion.
        unsafe { device.write_async(offset, data, len, done) };
        if wait {
            let _ = device.wait_for_completion(finished);
        }
    }

    /// Records `[start, end)` as durable and advances `flushed_until` over
    /// every contiguous completed range.
    fn complete_flush(&self, start: Address, end: Address) {
        let mut completed = self
            .completed_flushes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        completed.insert(start.control(), end.control());
        let mut flushed = self.flushed_until.load();
        while let Some(end) = completed.remove(&flushed.control()) {
            flushed = Address::from_control(end);
        }
        self.flushed_until.monotonic_update(flushed);
    }
}

impl HybridLog {
    /// Whether a flush write has failed. `flushed_until` then stops below the
    /// failed range, so checkpoints report an I/O error and allocations that
    /// need the head to pass it cannot proceed.
    pub(crate) fn flush_failed(&self) -> bool {
        self.storage.flush_failed.load(Ordering::Acquire)
    }
}
