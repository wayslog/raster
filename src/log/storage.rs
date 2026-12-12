//! Ring-buffered page frame table and lazy frame allocation for [`super::HybridLog`].

use super::HybridLog;
use crate::device::buffer_pool::AlignedBufferPool;
use crate::types::address::{Address, AtomicAddress};
use std::alloc::{alloc_zeroed, dealloc};
use std::collections::BTreeMap;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// Page ownership and completion state shared with deferred work.
///
/// Deferred actions update safe boundaries and flush completion after the
/// handle may have moved or been dropped. Hot fields stay in the handle; its
/// inline frame table pointer aliases the atomic frame table owned here. This
/// storage owns neither the epoch nor the device, avoiding cycles through their
/// queued work.
pub(crate) struct HybridLogStorage {
    /// Owned heap slice of `frame_mask + 1` atomic frame pointers created via
    /// `Box::into_raw` and freed in `Drop`. Stored as a raw pointer rather than
    /// `Box` so `Arc::get_mut` during recovery never retags the table aliased by
    /// `HybridLog::frames`.
    pub(super) frames: NonNull<AtomicPtr<u8>>,
    pub(super) frame_mask: u64,
    pub(super) page_size: u64,
    pub(crate) safe_head: AtomicAddress,
    pub(crate) safe_read_only: AtomicAddress,
    pub(crate) flushed_until: AtomicAddress,
    pub(super) page_bits: u32,
    /// Completed flush ranges (start -> end control words) not yet merged
    /// into `flushed_until`. Flushes are rare, so a lock is fine here.
    pub(super) completed_flushes: Mutex<BTreeMap<u64, u64>>,
    /// Orders flush issue with range assignment, so a later range sharing a
    /// sector is always written after the earlier range's padded tail.
    pub(super) flush_order: Mutex<()>,
    /// Serializes clearing frames and publishing safe_head.
    pub(super) head_order: Mutex<()>,
    /// Leaf mutex serializing lazy frame allocation so concurrent callers
    /// never double-allocate a frame.
    pub(super) alloc_order: Mutex<()>,
    pub(super) pending_flushes: AtomicU64,
    /// Set when a flush write fails; the failed range never becomes flushed.
    pub(super) flush_failed: AtomicBool,
    /// Pool of sector-aligned staging buffers for partial-sector flushes.
    pub(super) pool: Arc<AlignedBufferPool>,
    /// Recovery may overwrite a fresh log only once, including partial loads.
    pub(super) recovery_written: bool,
}

// SAFETY: frames are raw page memory shared under epoch protection; all
// mutation of page bytes follows the record publication protocol.
unsafe impl Send for HybridLogStorage {}
// SAFETY: see above.
unsafe impl Sync for HybridLogStorage {}

impl HybridLogStorage {
    #[inline(always)]
    pub(super) fn frame_slot(&self, page: u64) -> &AtomicPtr<u8> {
        let idx = (page & self.frame_mask) as usize;
        // SAFETY: `self.frames` points to `self.frame_mask + 1` initialized
        // `AtomicPtr<u8>` slots owned by `self`.
        unsafe { &*self.frames.as_ptr().add(idx) }
    }

    /// Returns the frame pointer for `page`, allocating and zeroing it on
    /// demand if the slot is still null.
    #[inline]
    pub(super) fn ensure_frame(&self, page: u64) -> *mut u8 {
        let slot = self.frame_slot(page);
        let frame = slot.load(Ordering::Acquire);
        if !frame.is_null() {
            return frame;
        }
        self.allocate_frame_slow(slot)
    }

    #[cold]
    #[inline(never)]
    fn allocate_frame_slow(&self, slot: &AtomicPtr<u8>) -> *mut u8 {
        let _guard = self
            .alloc_order
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let existing = slot.load(Ordering::Acquire);
        if !existing.is_null() {
            return existing;
        }
        let layout = HybridLog::frame_layout(self.page_size);
        // SAFETY: `page_size` is a power of two >= 4096, so layout is non-zero
        // and validly aligned.
        let frame = unsafe { alloc_zeroed(layout) };
        if frame.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        slot.store(frame, Ordering::Release);
        frame
    }

    #[inline(always)]
    pub(super) fn device_offset(&self, address: Address) -> u64 {
        (address.page() << self.page_bits) | address.offset()
    }
}

impl Drop for HybridLogStorage {
    fn drop(&mut self) {
        let frames_len = (self.frame_mask + 1) as usize;
        let layout = HybridLog::frame_layout(self.page_size);
        // SAFETY: `self.frames` was created via `Box::into_raw` from a
        // `Box<[AtomicPtr<u8>]>` of length `frames_len`. All handles, deferred
        // actions, and I/O callbacks have dropped their `Arc`, so this drop has
        // exclusive ownership of the frame table and every allocated frame.
        let mut frames = unsafe {
            Box::from_raw(std::ptr::slice_from_raw_parts_mut(
                self.frames.as_ptr(),
                frames_len,
            ))
        };
        for slot in frames.iter_mut() {
            let frame = *slot.get_mut();
            if !frame.is_null() {
                // SAFETY: allocated with `alloc_zeroed(layout)` in
                // `allocate_frame_slow`; each slot is written at most once and
                // no other owner remains.
                unsafe { dealloc(frame, layout) };
            }
        }
    }
}
