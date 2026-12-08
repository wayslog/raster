//! Concurrent seqlock-synchronized in-place updatable inline byte value (`AtomicSpanByte`).

use super::span::checked_inline_size;
use crate::types::kv::{Value, ValueSlot};
use std::fmt;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering, fence};

/// Concurrent in-place updatable inline byte value (`16`-byte header followed
/// by `capacity` inline atomic payload bytes).
///
/// The record's allocation size (`16 + capacity`) stays constant for the
/// record's lifetime. Concurrent readers take a consistent snapshot via a
/// seqlock (`generation`); writers that fit within `capacity` update in place
/// while larger writes set `REPLACED` and trigger an RCU append to the tail.
#[repr(C)]
pub struct AtomicSpanByte {
    generation: AtomicU64,
    capacity: u32,
    length: AtomicU32,
    _payload: [AtomicU8; 0],
}

const _: () = {
    assert!(size_of::<AtomicSpanByte>() == 16);
    assert!(align_of::<AtomicSpanByte>() == 8);
};

struct UnlockGuard<'a> {
    generation: &'a AtomicU64,
    base: u64,
    replaced: bool,
}

impl Drop for UnlockGuard<'_> {
    fn drop(&mut self) {
        let next = self.base.wrapping_add(1) & AtomicSpanByte::GEN_MASK;
        let word = if self.replaced {
            next | AtomicSpanByte::REPLACED
        } else {
            next
        };
        self.generation.store(word, Ordering::SeqCst);
    }
}

impl AtomicSpanByte {
    /// Fixed header size in bytes (`16`).
    pub const HEADER_SIZE: usize = size_of::<Self>();
    const LOCKED: u64 = 1 << 62;
    const REPLACED: u64 = 1 << 63;
    const GEN_MASK: u64 = !(Self::LOCKED | Self::REPLACED);

    /// Fixed inline payload capacity in bytes.
    #[inline(always)]
    pub const fn capacity(&self) -> usize {
        self.capacity as usize
    }

    /// Current logical byte length (clamped to [`Self::capacity`]).
    #[inline(always)]
    pub fn len(&self) -> usize {
        (self.length.load(Ordering::Acquire) as usize).min(self.capacity as usize)
    }

    /// Whether the current logical byte length is zero.
    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline(always)]
    unsafe fn payload_ptr(this: *const Self) -> *const AtomicU8 {
        // SAFETY: caller guarantees `this` covers `16 + (*this).capacity` bytes.
        unsafe { this.cast::<u8>().add(Self::HEADER_SIZE).cast::<AtomicU8>() }
    }

    /// Takes a consistent snapshot of the inline bytes under concurrent writers.
    ///
    /// # Safety
    /// `this` must be aligned for `AtomicSpanByte` and point to a complete,
    /// live, initialized `AtomicSpanByte` allocation of `16 + (*this).capacity`
    /// bytes with valid read provenance across the payload.
    pub unsafe fn snapshot_ptr(this: *const Self) -> Vec<u8> {
        // SAFETY: caller guarantees `this` points to a complete live allocation.
        let (generation, capacity, length, payload) = unsafe {
            (
                &(*this).generation,
                (*this).capacity as usize,
                &(*this).length,
                Self::payload_ptr(this),
            )
        };
        let mut out = Vec::new();
        loop {
            let before = generation.load(Ordering::SeqCst);
            if before & Self::LOCKED != 0 {
                std::hint::spin_loop();
                continue;
            }
            let len = (length.load(Ordering::SeqCst) as usize).min(capacity);
            out.clear();
            out.reserve(len);
            for i in 0..len {
                // SAFETY: `i < len <= capacity`, so `payload.add(i)` is in bounds.
                let byte = unsafe { (&*payload.add(i)).load(Ordering::Relaxed) };
                out.push(byte);
            }
            // Prevent the Relaxed payload reads above from reordering after the
            // closing generation load on weakly-ordered architectures (ARM64).
            fence(Ordering::SeqCst);
            if generation.load(Ordering::SeqCst) == before {
                return out;
            }
            std::hint::spin_loop();
        }
    }

    /// Attempts an in-place update within `capacity`.
    ///
    /// Returns `true` if updated in place. Returns `false` if the record was
    /// already marked `REPLACED` or if `bytes.len() > capacity` (in which case
    /// `REPLACED` is set so later writers cannot race the caller's RCU copy).
    ///
    /// # Safety
    /// `this` must be aligned for `AtomicSpanByte` and point to a complete,
    /// live, initialized mutable-region `AtomicSpanByte` allocation with
    /// `SharedReadWrite` provenance over `16 + (*this).capacity` bytes.
    pub unsafe fn try_update_ptr(this: *const Self, bytes: &[u8]) -> bool {
        // SAFETY: caller guarantees `this` points to a live mutable record.
        let (generation, capacity, length, payload) = unsafe {
            (
                &(*this).generation,
                (*this).capacity as usize,
                &(*this).length,
                Self::payload_ptr(this),
            )
        };
        let Some(mut guard) = Self::lock(generation) else {
            return false;
        };
        if bytes.len() > capacity {
            guard.replaced = true;
            return false;
        }
        for (i, &byte) in bytes.iter().enumerate() {
            // SAFETY: `i < bytes.len() <= capacity`.
            unsafe { (&*payload.add(i)).store(byte, Ordering::Relaxed) };
        }
        length.store(bytes.len() as u32, Ordering::SeqCst);
        true
    }

    /// Attempts an in-place read-modify-write under the record's exclusive lock.
    ///
    /// Unwind-safe: if `f` panics, the lock is released without setting
    /// `REPLACED` so subsequent readers and writers are never deadlocked.
    ///
    /// # Safety
    /// Same safety requirements as [`Self::try_update_ptr`].
    pub unsafe fn try_rmw_ptr(this: *const Self, f: impl FnOnce(&[u8]) -> Vec<u8>) -> bool {
        // SAFETY: caller guarantees `this` points to a live mutable record.
        let (generation, capacity, length, payload) = unsafe {
            (
                &(*this).generation,
                (*this).capacity as usize,
                &(*this).length,
                Self::payload_ptr(this),
            )
        };
        let Some(mut guard) = Self::lock(generation) else {
            return false;
        };
        let cur_len = (length.load(Ordering::SeqCst) as usize).min(capacity);
        let mut current = Vec::with_capacity(cur_len);
        for i in 0..cur_len {
            // SAFETY: `i < cur_len <= capacity`.
            current.push(unsafe { (&*payload.add(i)).load(Ordering::Relaxed) });
        }
        let next = f(&current);
        if next.len() > capacity {
            guard.replaced = true;
            return false;
        }
        for (i, &byte) in next.iter().enumerate() {
            // SAFETY: `i < next.len() <= capacity`.
            unsafe { (&*payload.add(i)).store(byte, Ordering::Relaxed) };
        }
        length.store(next.len() as u32, Ordering::SeqCst);
        true
    }

    fn lock(generation: &AtomicU64) -> Option<UnlockGuard<'_>> {
        loop {
            let current = generation.load(Ordering::SeqCst);
            if current & Self::REPLACED != 0 {
                return None;
            }
            if current & Self::LOCKED != 0 {
                std::hint::spin_loop();
                continue;
            }
            if generation
                .compare_exchange_weak(
                    current,
                    current | Self::LOCKED,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                // Boehm (2012) seqlock writer barrier: order the LOCKED publication
                // strictly before subsequent Relaxed payload byte stores against a
                // concurrent reader's `fence(SeqCst)` + closing `generation` load.
                fence(Ordering::SeqCst);
                return Some(UnlockGuard {
                    generation,
                    base: current,
                    replaced: false,
                });
            }
        }
    }

    pub(super) fn write_into(bytes: &[u8], capacity: usize, mut slot: ValueSlot<'_, Self>) {
        assert!(capacity >= bytes.len(), "capacity smaller than value bytes");
        let required = checked_inline_size(Self::HEADER_SIZE, capacity, "AtomicSpanByte size");
        assert_eq!(
            slot.len(),
            required,
            "AtomicSpanByte slot length mismatch: expected {required}, got {}",
            slot.len()
        );
        let dst = slot.as_mut_ptr();
        // SAFETY: `slot` exclusively owns `required` aligned writable bytes.
        unsafe {
            dst.write(Self {
                generation: AtomicU64::new(0),
                capacity: capacity as u32,
                length: AtomicU32::new(bytes.len() as u32),
                _payload: [],
            });
            let payload_dst = dst.cast::<u8>().add(Self::HEADER_SIZE);
            if !bytes.is_empty() {
                std::ptr::copy_nonoverlapping(bytes.as_ptr(), payload_dst, bytes.len());
            }
            let slack = capacity - bytes.len();
            if slack > 0 {
                std::ptr::write_bytes(payload_dst.add(bytes.len()), 0, slack);
            }
        }
    }
}

impl fmt::Debug for AtomicSpanByte {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AtomicSpanByte")
            .field("capacity", &self.capacity)
            .field("len", &self.len())
            .finish()
    }
}

// SAFETY: `AtomicSpanByte`'s fixed 16-byte header (`AtomicU64`, `u32`, `AtomicU32`)
// accepts every bit pattern, owns no resources, has zero padding bytes, and keeps
// its allocation size `16 + capacity` constant for the record's lifetime.
unsafe impl Value for AtomicSpanByte {
    #[inline(always)]
    fn size(&self) -> u32 {
        (Self::HEADER_SIZE as u32).saturating_add(self.capacity)
    }

    #[inline(always)]
    unsafe fn size_ptr(this: *const Self) -> u32 {
        // SAFETY: caller guarantees an aligned, live fixed header.
        (Self::HEADER_SIZE as u32).saturating_add(unsafe { (*this).capacity })
    }

    #[inline(always)]
    unsafe fn validate_persisted_ptr(this: *const Self) -> bool {
        // A persisted/immutable `AtomicSpanByte` must never have `LOCKED` set;
        // a corrupted `LOCKED` bit on disk would otherwise livelock readers
        // and writers forever while pinning epoch protection.
        // SAFETY: caller guarantees an aligned, live fixed header.
        unsafe { ((*this).generation.load(Ordering::Relaxed) & Self::LOCKED) == 0 }
    }

    fn initialize_empty(mut slot: ValueSlot<'_, Self>) {
        let capacity = (slot.len() as usize)
            .checked_sub(Self::HEADER_SIZE)
            .expect("AtomicSpanByte slot smaller than fixed header");
        let dst = slot.as_mut_ptr();
        // SAFETY: `slot` exclusively owns `slot.len()` aligned writable bytes.
        unsafe {
            dst.write(Self {
                generation: AtomicU64::new(0),
                capacity: capacity as u32,
                length: AtomicU32::new(0),
                _payload: [],
            });
            if capacity > 0 {
                std::ptr::write_bytes(dst.cast::<u8>().add(Self::HEADER_SIZE), 0, capacity);
            }
        }
    }
}
