//! Unified, Miri-verified aligned heap buffers replacing scattered raw
//! `std::alloc` + `unsafe impl Send` buffer types across device, scan, index,
//! and pending disk I/O paths.

use super::SECTOR;
use std::alloc::{Layout, alloc, alloc_zeroed, dealloc, handle_alloc_error};
use std::mem::MaybeUninit;
use std::ptr::NonNull;

/// Default sector/page alignment for unbuffered direct I/O buffers.
pub(crate) const DIRECT_IO_ALIGN: usize = if (SECTOR as usize) > 4096 {
    SECTOR as usize
} else {
    4096
};

/// Zero-initialized heap buffer with caller-chosen power-of-two alignment.
pub(crate) struct AlignedBuf {
    ptr: NonNull<u8>,
    layout: Layout,
}

// SAFETY: `AlignedBuf` uniquely owns its heap allocation and frees it on `Drop`.
unsafe impl Send for AlignedBuf {}
// SAFETY: `AlignedBuf` contains no interior mutability; shared references only
// yield immutable views of initialized bytes.
unsafe impl Sync for AlignedBuf {}

impl AlignedBuf {
    /// Allocates `len` zero-initialized bytes aligned to `align` (power of two).
    pub(crate) fn new(len: usize, align: usize) -> Self {
        let layout = Layout::from_size_align(len, align).expect("aligned buffer layout");
        if len == 0 {
            return Self {
                ptr: NonNull::dangling(),
                layout,
            };
        }
        // SAFETY: `len > 0` and `align` is a valid power of two checked by `Layout`.
        let raw = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(raw).unwrap_or_else(|| handle_alloc_error(layout));
        Self { ptr, layout }
    }

    /// Allocates `len` zero-initialized bytes aligned to [`DIRECT_IO_ALIGN`] (`>= 4096`).
    #[cfg_attr(not(any(test, target_os = "linux", windows)), allow(dead_code))]
    pub(crate) fn new_direct(len: usize) -> Self {
        Self::new(len, DIRECT_IO_ALIGN)
    }

    /// Copies `bytes` into an `align`-aligned buffer padded with trailing zeroes
    /// up to the next multiple of `align`.
    pub(crate) fn from_bytes_padded(bytes: &[u8], align: usize) -> Self {
        debug_assert!(align.is_power_of_two());
        let padded = bytes.len().next_multiple_of(align);
        let mut buf = Self::new(padded, align);
        if !bytes.is_empty() {
            buf.as_mut_slice()[..bytes.len()].copy_from_slice(bytes);
        }
        buf
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn len(&self) -> usize {
        self.layout.size()
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn align(&self) -> usize {
        self.layout.align()
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }

    /// Returns a raw `*mut u8` preserving full allocation provenance.
    #[inline]
    pub(crate) fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn as_slice(&self) -> &[u8] {
        // SAFETY: `self.ptr` owns `self.layout.size()` zero-initialized bytes
        // (or is dangling for zero-sized slices).
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.layout.size()) }
    }

    #[inline]
    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: `self.ptr` exclusively owns `self.layout.size()` initialized bytes.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.layout.size()) }
    }

    #[inline]
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) fn as_mut_prefix(&mut self, len: usize) -> &mut [u8] {
        assert!(len <= self.layout.size());
        // SAFETY: `len <= self.layout.size()` and `self.ptr` owns initialized bytes.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), len) }
    }

    #[cfg(target_endian = "little")]
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    #[inline]
    pub(crate) fn as_u64_slice(&self, words: usize) -> &[u64] {
        assert!(self.layout.align() >= align_of::<u64>());
        assert!(
            words
                .checked_mul(8)
                .is_some_and(|b| b <= self.layout.size())
        );
        // SAFETY: alignment >= `align_of::<u64>()` and all bytes are initialized.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr().cast::<u64>(), words) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        if self.layout.size() > 0 {
            // SAFETY: allocated with `alloc_zeroed(self.layout)` in `Self::new`.
            unsafe { dealloc(self.ptr.as_ptr(), self.layout) };
        }
    }
}

/// Uninitialized aligned heap buffer for write-before-read `O_DIRECT` encoding
/// and raw-provenance scan page frames.
///
/// Unlike `Vec<u8>`, exposing [`Self::as_raw_ptr`] without creating intermediate
/// `&[u8]` / `&mut [u8]` references preserves `SharedReadWrite` provenance over
/// interior-mutable record values (such as `AtomicU64`) under Stacked Borrows / Miri.
pub(crate) struct UninitAlignedBuf {
    ptr: NonNull<u8>,
    cap: usize,
    align: usize,
}

// SAFETY: `UninitAlignedBuf` uniquely owns its heap allocation and frees it on `Drop`.
unsafe impl Send for UninitAlignedBuf {}
// SAFETY: `UninitAlignedBuf` provides no safe interior mutability; raw pointer
// mutation requires external synchronization by the caller.
unsafe impl Sync for UninitAlignedBuf {}

impl UninitAlignedBuf {
    /// Creates an empty unallocated buffer with minimum alignment `align`.
    #[inline]
    pub(crate) fn empty(align: usize) -> Self {
        debug_assert!(align.is_power_of_two());
        Self {
            ptr: NonNull::dangling(),
            cap: 0,
            align,
        }
    }

    /// Allocates `size` uninitialized bytes aligned to `align`.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) fn new(size: usize, align: usize) -> Self {
        let mut buf = Self::empty(align);
        if size > 0 {
            let layout = Layout::from_size_align(size, align).expect("uninit aligned layout");
            // SAFETY: `size > 0` and `align` is a valid power of two.
            let raw = unsafe { alloc(layout) };
            buf.ptr = NonNull::new(raw).unwrap_or_else(|| handle_alloc_error(layout));
            buf.cap = size;
        }
        buf
    }

    /// Allocates `size` uninitialized bytes aligned to [`DIRECT_IO_ALIGN`].
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) fn new_direct(size: usize) -> Self {
        assert!(size > 0 && size.is_multiple_of(DIRECT_IO_ALIGN));
        Self::new(size, DIRECT_IO_ALIGN)
    }

    /// Ensures capacity of at least `needed` bytes (rounding up to at least
    /// `page_size` and a multiple of 64 bytes, using 4 KiB alignment when
    /// `target >= 4096`). Does not preserve previous contents on reallocation.
    pub(crate) fn ensure_page_capacity(&mut self, needed: usize, page_size: usize) {
        if needed == 0 || self.cap >= needed {
            return;
        }
        let target = needed.max(page_size).next_multiple_of(64);
        let align = if target >= 4096 { 4096 } else { 64 };
        let layout = Layout::from_size_align(target, align).expect("scan page buffer layout");
        // SAFETY: `target > 0` and `align` is a valid power of two.
        let raw = unsafe { alloc(layout) };
        let ptr = NonNull::new(raw).unwrap_or_else(|| handle_alloc_error(layout));
        self.dealloc();
        self.ptr = ptr;
        self.cap = target;
        self.align = align;
    }

    /// Raw pointer retaining `SharedReadWrite` provenance over `0..self.cap`.
    #[inline(always)]
    pub(crate) fn as_raw_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    /// Returns an immutable slice over the first `len` bytes.
    ///
    /// # Safety
    /// The caller must have initialized `0..len` bytes.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    #[inline]
    pub(crate) unsafe fn as_slice_init(&self, len: usize) -> &[u8] {
        assert!(len <= self.cap);
        // SAFETY: caller guarantees `0..len` are initialized and within `self.cap`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), len) }
    }

    #[cfg(not(target_endian = "little"))]
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    #[inline]
    pub(crate) fn as_mut_uninit_slice(&mut self, len: usize) -> &mut [MaybeUninit<u8>] {
        assert!(len <= self.cap);
        // SAFETY: `MaybeUninit<u8>` requires no initialization; `0..len` is owned by `self`.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr().cast(), len) }
    }

    #[cfg(target_endian = "little")]
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    #[inline]
    pub(crate) fn as_mut_uninit_u64_slice(&mut self, words: usize) -> &mut [MaybeUninit<u64>] {
        assert!(self.align >= align_of::<u64>());
        assert!(words.checked_mul(8).is_some_and(|b| b <= self.cap));
        // SAFETY: `align >= align_of::<u64>()` and `MaybeUninit<u64>` imposes no init requirement.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr().cast(), words) }
    }

    fn dealloc(&mut self) {
        if self.cap > 0 {
            let layout =
                Layout::from_size_align(self.cap, self.align).expect("uninit aligned layout");
            // SAFETY: `self.ptr` was allocated with `alloc(layout)` when `self.cap > 0`.
            unsafe { dealloc(self.ptr.as_ptr(), layout) };
            self.ptr = NonNull::dangling();
            self.cap = 0;
        }
    }
}

impl Drop for UninitAlignedBuf {
    fn drop(&mut self) {
        self.dealloc();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_buf_zero_empty_and_padded_bytes() {
        let empty = AlignedBuf::new(0, 64);
        assert_eq!(empty.len(), 0);
        assert!(empty.as_slice().is_empty());

        let buf = AlignedBuf::new_direct(4096);
        assert_eq!(buf.len(), 4096);
        assert_eq!(buf.align(), DIRECT_IO_ALIGN);
        assert_eq!(buf.as_ptr() as usize % DIRECT_IO_ALIGN, 0);
        assert!(buf.as_slice().iter().all(|&b| b == 0));

        let padded = AlignedBuf::from_bytes_padded(&[1, 2, 3, 4, 5], 64);
        assert_eq!(padded.len(), 64);
        assert_eq!(padded.as_ptr() as usize % 64, 0);
        assert_eq!(&padded.as_slice()[..5], &[1, 2, 3, 4, 5]);
        assert!(padded.as_slice()[5..].iter().all(|&b| b == 0));
    }

    #[test]
    fn uninit_aligned_buf_grow_and_write() {
        let mut buf = UninitAlignedBuf::empty(64);
        buf.ensure_page_capacity(128, 4096);
        assert_eq!(buf.as_raw_ptr() as usize % 4096, 0);
        // SAFETY: `ensure_page_capacity(128, 4096)` allocated at least 4096 bytes.
        unsafe {
            std::ptr::write_bytes(buf.as_raw_ptr(), 0xA5, 128);
            assert!(buf.as_slice_init(128).iter().all(|&b| b == 0xA5));
        }

        let mut direct = UninitAlignedBuf::new_direct(4096);
        #[cfg(target_endian = "little")]
        {
            let words = direct.as_mut_uninit_u64_slice(2);
            words[0].write(0x1122_3344_5566_7788);
            words[1].write(0x99AA_BBCC_DDEE_FF00);
            // SAFETY: first 16 bytes were initialized above.
            let slice = unsafe { direct.as_slice_init(16) };
            assert_eq!(&slice[..8], &0x1122_3344_5566_7788u64.to_le_bytes());
        }
    }
}
