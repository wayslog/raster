//! Reusable sector-aligned heap buffer pool (FASTER `native_buffer_pool.h`).
//!
//! Buffers are grouped into power-of-two size classes starting at `SECTOR` (512
//! bytes) with a per-level retention cap matching FASTER C++'s
//! `NativeSectorAlignedBufferPool`. Returned buffers are kept until dropped or
//! evicted when a bucket reaches `MAX_BUFFERS_PER_LEVEL`.
use super::SECTOR;
use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

struct WindowBacking(PooledAlignedBuffer);

// SAFETY: `WindowBacking` never mutates or creates `&mut` references to its
// backing buffer while shared across child windows; each child exclusively owns
// a disjoint aligned `[offset..offset + len)` subrange, and `Drop` recycles the
// parent buffer only after the last `Arc<WindowBacking>` is released.
unsafe impl Sync for WindowBacking {}

#[derive(Default)]
struct ReadWindow {
    allocation: std::sync::Weak<WindowBacking>,
    used: usize,
}

/// Minimum heap alignment for pooled buffers (satisfies both 512e and 4Kn unbuffered I/O).
const BUFFER_ALIGN: usize = if (SECTOR as usize) > 4096 {
    SECTOR as usize
} else {
    4096
};

/// Number of power-of-two size classes (`SECTOR << level`, from 512 B up to 1 TiB).
pub(crate) const LEVELS: usize = 32;
/// Maximum cached buffers retained per size class (matches `kMaxSegmentsPerLevel`).
pub(crate) const MAX_BUFFERS_PER_LEVEL: usize = 256;
/// Default total byte budget retained across all size classes in a pool (64 MiB).
pub(crate) const DEFAULT_MAX_POOL_BYTES: usize = 64 * 1024 * 1024;

#[cfg(not(miri))]
const OVER_ALIGN_THRESHOLD: usize = DEFAULT_MAX_POOL_BYTES;
#[cfg(miri)]
const OVER_ALIGN_THRESHOLD: usize = 4 * BUFFER_ALIGN;

fn buffer_layout(cap: usize) -> Result<Layout, std::alloc::LayoutError> {
    if cap >= OVER_ALIGN_THRESHOLD {
        Layout::from_size_align(cap.saturating_add(BUFFER_ALIGN - 1), align_of::<usize>())
    } else {
        Layout::from_size_align(cap, BUFFER_ALIGN)
    }
}

#[inline]
fn usable_bytes(layout: Layout) -> usize {
    if layout.align() < BUFFER_ALIGN {
        layout.size() - (BUFFER_ALIGN - 1)
    } else {
        layout.size()
    }
}

#[repr(align(128))]
struct Padded<T>(T);

struct BufferPtr(NonNull<u8>);

// SAFETY: Each `BufferPtr` represents a uniquely owned sector-aligned heap
// allocation that is not aliased while stored in a pool bucket.
unsafe impl Send for BufferPtr {}

/// Thread-safe pool of sector-aligned heap buffers partitioned by power-of-two
/// size classes with a bounded total byte budget.
pub(crate) struct AlignedBufferPool {
    buckets: [Padded<Mutex<Vec<BufferPtr>>>; LEVELS],
    cached_bytes: AtomicUsize,
    max_bytes: usize,
    read_window: Mutex<ReadWindow>,
}

impl Default for AlignedBufferPool {
    fn default() -> Self {
        Self::new_inner(DEFAULT_MAX_POOL_BYTES)
    }
}

impl AlignedBufferPool {
    fn new_inner(max_bytes: usize) -> Self {
        Self {
            buckets: std::array::from_fn(|_| Padded(Mutex::new(Vec::new()))),
            cached_bytes: AtomicUsize::new(0),
            max_bytes,
            read_window: Mutex::default(),
        }
    }

    /// Creates a new empty buffer pool with [`DEFAULT_MAX_POOL_BYTES`] retention budget.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Creates a new empty buffer pool retaining at most `max_bytes` across all levels.
    #[cfg(test)]
    pub(crate) fn with_max_bytes(max_bytes: usize) -> Arc<Self> {
        Arc::new(Self::new_inner(max_bytes))
    }

    /// Total bytes currently retained in idle pooled buffers across all levels.
    #[cfg(test)]
    pub(crate) fn cached_bytes(&self) -> usize {
        self.cached_bytes.load(Ordering::Acquire)
    }

    /// Acquires a sector-aligned buffer with usable length `min_bytes.max(1)`.
    ///
    /// Reused buffers may contain bytes from prior uses; callers that require
    /// zeroed padding must initialize or call [`PooledAlignedBuffer::zero_tail`].
    pub(crate) fn acquire(self: &Arc<Self>, min_bytes: usize) -> PooledAlignedBuffer {
        let len = min_bytes.max(1);
        let sector = SECTOR as usize;
        let sectors = len.div_ceil(sector);
        let level = if sectors <= 1 {
            0
        } else {
            (sectors - 1).ilog2() as usize + 1
        };

        if level < LEVELS
            && let Some(cap) = sector.checked_shl(level as u32)
            && let Ok(layout) = buffer_layout(cap)
        {
            let reused = match self.buckets[level].0.lock() {
                Ok(mut bucket) => {
                    let popped = bucket.pop();
                    if popped.is_some() {
                        self.cached_bytes.fetch_sub(cap, Ordering::AcqRel);
                    }
                    popped
                }
                Err(_) => None,
            };
            let ptr = match reused {
                Some(BufferPtr(ptr)) => ptr,
                None => Self::alloc_buffer(layout),
            };
            return PooledAlignedBuffer {
                ptr,
                layout,
                len,
                owner: BufferOwner::Pooled {
                    pool: self.clone(),
                    level,
                },
            };
        }

        // Oversized buffer beyond pool levels: allocate exact sector-rounded size
        // and deallocate directly on drop.
        let cap = len
            .checked_next_multiple_of(sector)
            .expect("aligned buffer size overflow");
        let layout = buffer_layout(cap).expect("aligned buffer layout overflow");
        let ptr = Self::alloc_buffer(layout);
        PooledAlignedBuffer {
            ptr,
            layout,
            len,
            owner: BufferOwner::Oversized,
        }
    }

    #[cfg_attr(
        not(all(target_os = "linux", feature = "io_uring", not(miri))),
        allow(dead_code)
    )]
    pub(super) fn acquire_window(self: &Arc<Self>, len: usize) -> PooledAlignedBuffer {
        assert!(
            len >= BUFFER_ALIGN && len.is_multiple_of(BUFFER_ALIGN),
            "window length {len} must be a non-zero multiple of {BUFFER_ALIGN}"
        );
        let mut window = self
            .read_window
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let current = window
            .allocation
            .upgrade()
            .filter(|owner| owner.0.len - window.used >= len);
        let parent = if let Some(current) = current {
            current
        } else {
            let Some(backing) = self.take_larger(len) else {
                drop(window);
                return self.acquire(len);
            };
            let parent = Arc::new(WindowBacking(backing));
            window.allocation = Arc::downgrade(&parent);
            window.used = 0;
            parent
        };
        let base = parent.0.aligned_ptr();
        let ptr = NonNull::new(base.wrapping_add(window.used)).unwrap();
        window.used += len;
        PooledAlignedBuffer {
            ptr,
            layout: Layout::from_size_align(len, BUFFER_ALIGN).unwrap(),
            len,
            owner: BufferOwner::Window(parent),
        }
    }

    fn take_larger(self: &Arc<Self>, len: usize) -> Option<PooledAlignedBuffer> {
        for level in (0..LEVELS).rev() {
            let Some(cap) = (SECTOR as usize).checked_shl(level as u32) else {
                continue;
            };
            if cap <= len {
                break;
            }
            if cap > self.max_bytes {
                continue;
            }
            let Some(BufferPtr(ptr)) = self.buckets[level]
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop()
            else {
                continue;
            };
            let layout = buffer_layout(cap).unwrap();
            self.cached_bytes.fetch_sub(cap, Ordering::AcqRel);
            return Some(PooledAlignedBuffer {
                ptr,
                layout,
                len: cap,
                owner: BufferOwner::Pooled {
                    pool: self.clone(),
                    level,
                },
            });
        }
        None
    }

    fn alloc_buffer(layout: Layout) -> NonNull<u8> {
        // SAFETY: Both allocation paths pass a nonzero, validated layout.
        let raw = unsafe { alloc_zeroed(layout) };
        match NonNull::new(raw) {
            Some(ptr) => ptr,
            None => std::alloc::handle_alloc_error(layout),
        }
    }

    fn try_reserve_bytes(&self, bytes: usize) -> bool {
        if bytes > self.max_bytes {
            return false;
        }
        let mut cur = self.cached_bytes.load(Ordering::Relaxed);
        loop {
            let Some(next) = cur
                .checked_add(bytes)
                .filter(|&next| next <= self.max_bytes)
            else {
                return false;
            };
            match self.cached_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    fn return_buffer(&self, level: usize, ptr: NonNull<u8>, layout: Layout) {
        let usable = usable_bytes(layout);
        if level < LEVELS && usable <= self.max_bytes {
            match self.buckets[level].0.lock() {
                Ok(mut bucket)
                    if bucket.len() < MAX_BUFFERS_PER_LEVEL && self.try_reserve_bytes(usable) =>
                {
                    bucket.push(BufferPtr(ptr));
                    return;
                }
                _ => {}
            }
        }
        // SAFETY: `ptr` was allocated via the global allocator with `layout`
        // and is no longer owned by any `PooledAlignedBuffer` or pool bucket.
        unsafe { dealloc(ptr.as_ptr(), layout) };
    }

    /// Number of buffers currently cached at `level` (`0` if `level >= LEVELS`).
    #[cfg(test)]
    pub(crate) fn pooled_count(&self, level: usize) -> usize {
        if level >= LEVELS {
            return 0;
        }
        self.buckets[level]
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Total number of buffers currently cached across all levels.
    #[cfg(test)]
    pub(crate) fn total_pooled(&self) -> usize {
        (0..LEVELS).map(|level| self.pooled_count(level)).sum()
    }
}

impl Drop for AlignedBufferPool {
    fn drop(&mut self) {
        let sector = SECTOR as usize;
        for (level, padded) in self.buckets.iter().enumerate() {
            let Some(cap) = sector.checked_shl(level as u32) else {
                continue;
            };
            let Ok(layout) = buffer_layout(cap) else {
                continue;
            };
            let mut bucket = padded.0.lock().unwrap_or_else(PoisonError::into_inner);
            for BufferPtr(ptr) in bucket.drain(..) {
                // SAFETY: Each bucket owns the original allocation for this size class.
                unsafe { dealloc(ptr.as_ptr(), layout) };
            }
        }
    }
}

enum BufferOwner {
    Pooled {
        pool: Arc<AlignedBufferPool>,
        level: usize,
    },
    Oversized,
    Window(#[allow(dead_code)] Arc<WindowBacking>),
}

/// An exclusive, aligned byte range. A window keeps its parent alive until
/// the last range returns, then the parent recycles or frees the allocation.
pub(crate) struct PooledAlignedBuffer {
    ptr: NonNull<u8>,
    layout: Layout,
    len: usize,
    owner: BufferOwner,
}

// SAFETY: Each buffer owns a disjoint range. The pool assigns windows under
// one lock and each child holds its parent until the child is dropped.
unsafe impl Send for PooledAlignedBuffer {}

impl PooledAlignedBuffer {
    #[inline]
    fn aligned_ptr(&self) -> *mut u8 {
        self.ptr
            .as_ptr()
            .map_addr(|addr| addr.next_multiple_of(BUFFER_ALIGN))
    }

    /// Raw read pointer to the start of the sector-aligned buffer.
    #[inline]
    pub(crate) fn as_ptr(&self) -> *const u8 {
        self.aligned_ptr()
    }

    /// Raw write pointer to the start of the sector-aligned buffer.
    #[cfg_attr(
        not(any(
            all(windows, not(miri)),
            all(target_os = "linux", feature = "io_uring", not(miri))
        )),
        allow(dead_code)
    )]
    #[inline]
    pub(crate) fn as_mut_ptr(&mut self) -> *mut u8 {
        self.aligned_ptr()
    }

    /// Shared view of the requested `len()` bytes.
    #[inline]
    pub(crate) fn as_slice(&self) -> &[u8] {
        // SAFETY: The zeroed allocation is aligned or padded by the maximum alignment gap.
        unsafe { std::slice::from_raw_parts(self.aligned_ptr(), self.len) }
    }

    /// Mutable view of the requested `len()` bytes.
    #[inline]
    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: The aligned window covers len bytes and we own it exclusively.
        unsafe { std::slice::from_raw_parts_mut(self.aligned_ptr(), self.len) }
    }

    /// Usable byte length requested when acquiring this buffer (`>= 1`).
    #[cfg(test)]
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Full sector-aligned allocation capacity in bytes (`>= len()`).
    #[cfg(test)]
    #[inline]
    pub(crate) fn capacity(&self) -> usize {
        usable_bytes(self.layout)
    }

    /// Zeroes bytes `[from..self.len())` using raw pointer writes so callers
    /// that also pass `as_ptr()` to async I/O keep clean raw-pointer provenance.
    #[inline]
    pub(crate) fn zero_tail(&mut self, from: usize) {
        assert!(
            from <= self.len,
            "zero_tail offset {from} exceeds buffer length {}",
            self.len
        );
        let count = self.len - from;
        if count > 0 {
            // SAFETY: The aligned window covers len bytes and from + count equals len.
            unsafe {
                std::ptr::write_bytes(self.aligned_ptr().add(from), 0, count);
            }
        }
    }
}

impl Drop for PooledAlignedBuffer {
    fn drop(&mut self) {
        match &self.owner {
            BufferOwner::Window(_) => {}
            BufferOwner::Pooled { pool, level } => {
                pool.return_buffer(*level, self.ptr, self.layout);
            }
            BufferOwner::Oversized => {
                // SAFETY: Unpooled buffer allocated with `self.layout` in `AlignedBufferPool::acquire`.
                unsafe { dealloc(self.ptr.as_ptr(), self.layout) };
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_windows_keep_one_parent_until_the_last_range_returns() {
        let unit = BUFFER_ALIGN;
        let pool = AlignedBufferPool::with_max_bytes(4 * unit);
        let parent = pool.acquire(4 * unit);
        let base = parent.as_ptr();
        drop(parent);
        let mut first = pool.acquire_window(unit);
        let mut rest = pool.acquire_window(2 * unit);
        let last = pool.acquire_window(unit);
        assert_eq!(first.as_ptr(), base);
        assert_eq!(rest.as_ptr(), base.wrapping_add(unit));
        assert_eq!(last.as_ptr(), base.wrapping_add(3 * unit));
        assert_eq!(pool.cached_bytes(), 0);
        first.as_mut_slice().fill(17);
        rest.as_mut_slice().fill(29);
        drop(first);
        drop(last);
        assert_eq!(pool.cached_bytes(), 0);
        let thread = std::thread::spawn(move || {
            assert!(rest.as_slice().iter().all(|&b| b == 29));
        });
        thread.join().unwrap();
        assert_eq!(pool.cached_bytes(), 4 * unit);
        let whole = pool.acquire(4 * unit);
        assert_eq!(whole.as_ptr(), base);
        assert_eq!(whole.as_slice()[unit - 1], 17);
        assert_eq!(whole.as_slice()[3 * unit - 1], 29);
        assert_eq!(whole.as_slice()[3 * unit], 0);
    }

    #[test]
    fn large_buffer_reuses_the_aligned_window_and_accounts_for_padding() {
        let size = OVER_ALIGN_THRESHOLD;
        let pool = AlignedBufferPool::with_max_bytes(size);
        let mut buffer = pool.acquire(size);
        let start = buffer.as_ptr();
        assert!(start.addr().is_multiple_of(BUFFER_ALIGN));
        assert!(buffer.layout.align() < BUFFER_ALIGN);
        assert_eq!(buffer.layout.size(), size + BUFFER_ALIGN - 1);
        assert_eq!(buffer.capacity(), size);
        assert_eq!(buffer.as_slice()[size - 1], 0);
        buffer.as_mut_slice()[size - 2..].fill(7);
        drop(buffer);
        assert_eq!(pool.cached_bytes(), size);
        let win1 = pool.acquire_window(BUFFER_ALIGN);
        let win2 = pool.acquire_window(BUFFER_ALIGN);
        assert_eq!(win1.as_ptr(), start);
        assert_eq!(win2.as_ptr(), start.wrapping_add(BUFFER_ALIGN));
        drop((win1, win2));
        assert_eq!(pool.cached_bytes(), size);
        let mut buffer = pool.acquire(size);
        assert_eq!(pool.cached_bytes(), 0);
        assert_eq!(buffer.as_ptr(), start);
        buffer.zero_tail(size - 1);
        assert_eq!(&buffer.as_slice()[size - 2..], &[7, 0]);
    }

    #[test]
    fn alignment_size_classes_and_reuse() {
        let pool = AlignedBufferPool::new();
        assert_eq!(pool.total_pooled(), 0);

        let mut b0 = pool.acquire(0);
        assert_eq!(b0.len(), 1);
        assert_eq!(b0.capacity(), SECTOR as usize);
        assert_eq!(b0.as_ptr() as usize % 4096, 0);
        b0.as_mut_slice()[0] = 0xAA;
        let ptr0 = b0.as_ptr();
        drop(b0);
        assert_eq!(pool.pooled_count(0), 1);
        assert_eq!(pool.total_pooled(), 1);

        let mut b0_reused = pool.acquire(SECTOR as usize);
        assert_eq!(b0_reused.as_ptr(), ptr0);
        assert_eq!(b0_reused.len(), SECTOR as usize);
        assert_eq!(b0_reused.capacity(), SECTOR as usize);
        assert_eq!(b0_reused.as_slice()[0], 0xAA);
        b0_reused.zero_tail(0);
        assert!(b0_reused.as_slice().iter().all(|&b| b == 0));
        drop(b0_reused);

        let b1 = pool.acquire(SECTOR as usize + 1);
        assert_eq!(b1.len(), SECTOR as usize + 1);
        assert_eq!(b1.capacity(), (SECTOR as usize) * 2);
        drop(b1);
        assert_eq!(pool.pooled_count(1), 1);

        let b3 = pool.acquire(4096);
        assert_eq!(b3.capacity(), 4096);
        drop(b3);
        assert_eq!(pool.pooled_count(3), 1);
        assert_eq!(pool.total_pooled(), 3);
    }

    #[test]
    fn per_level_cap_evicts_excess_buffers() {
        let pool = AlignedBufferPool::new();
        let total = MAX_BUFFERS_PER_LEVEL + 16;
        let bufs: Vec<_> = (0..total).map(|_| pool.acquire(SECTOR as usize)).collect();
        assert_eq!(pool.pooled_count(0), 0);
        drop(bufs);
        assert_eq!(pool.pooled_count(0), MAX_BUFFERS_PER_LEVEL);
        assert_eq!(pool.total_pooled(), MAX_BUFFERS_PER_LEVEL);
    }

    #[test]
    fn buffer_outlives_caller_pool_handle() {
        let pool = AlignedBufferPool::new();
        let mut buf = pool.acquire(1024);
        buf.as_mut_slice().fill(0x55);
        drop(pool);
        assert!(buf.as_slice().iter().all(|&b| b == 0x55));
        drop(buf);
    }

    #[test]
    fn poisoned_bucket_mutex_never_panics_on_acquire_or_drop() {
        let pool = AlignedBufferPool::new();
        let held = pool.acquire(SECTOR as usize);

        let poison_pool = pool.clone();
        let _ = std::thread::spawn(move || {
            let _guard = poison_pool.buckets[0].0.lock().unwrap();
            panic!("intentional mutex poison");
        })
        .join();

        // Dropping `held` into a poisoned bucket must free cleanly without panicking.
        drop(held);
        // Acquiring from a poisoned bucket must allocate fresh without panicking.
        let fresh = pool.acquire(SECTOR as usize);
        assert_eq!(fresh.capacity(), SECTOR as usize);
        drop(fresh);
        drop(pool);
    }

    #[test]
    fn zero_tail_clears_reused_bytes_only_after_offset() {
        let pool = AlignedBufferPool::new();
        let mut buf = pool.acquire(SECTOR as usize);
        buf.as_mut_slice().fill(0xFF);
        drop(buf);

        let mut reused = pool.acquire(SECTOR as usize);
        reused.zero_tail(128);
        assert!(reused.as_slice()[..128].iter().all(|&b| b == 0xFF));
        assert!(reused.as_slice()[128..].iter().all(|&b| b == 0));
    }

    #[test]
    fn byte_cap_bounds_large_buffer_retention() {
        let cap = 2 * 1024 * 1024; // 2 MiB
        let pool = AlignedBufferPool::with_max_bytes(cap);
        let bufs: Vec<_> = (0..8).map(|_| pool.acquire(1024 * 1024)).collect();
        assert_eq!(pool.cached_bytes(), 0);
        drop(bufs);
        assert_eq!(pool.cached_bytes(), cap);
        assert_eq!(pool.total_pooled(), 2);

        let one = pool.acquire(1024 * 1024);
        assert_eq!(pool.cached_bytes(), 1024 * 1024);
        drop(one);
        assert_eq!(pool.cached_bytes(), cap);
    }

    #[test]
    fn zero_byte_cap_disables_caching_without_leaking() {
        let pool = AlignedBufferPool::with_max_bytes(0);
        let b = pool.acquire(4096);
        drop(b);
        assert_eq!(pool.cached_bytes(), 0);
        assert_eq!(pool.total_pooled(), 0);
    }

    #[test]
    #[should_panic(expected = "aligned buffer size overflow")]
    fn oversized_overflow_panics_cleanly() {
        let pool = AlignedBufferPool::new();
        let _ = pool.acquire(usize::MAX);
    }

    #[test]
    fn default_and_custom_byte_caps_bound_memory() {
        let pool = AlignedBufferPool::with_max_bytes(4 * 1024 * 1024);
        let buffers: Vec<_> = (0..12).map(|_| pool.acquire(1024 * 1024)).collect();
        drop(buffers);
        assert!(pool.cached_bytes() <= 4 * 1024 * 1024);
        assert_eq!(pool.total_pooled(), 4);

        let default_pool = AlignedBufferPool::new();
        let big: Vec<_> = (0..5)
            .map(|_| default_pool.acquire(32 * 1024 * 1024))
            .collect();
        drop(big);
        assert!(default_pool.cached_bytes() <= DEFAULT_MAX_POOL_BYTES);
        assert_eq!(default_pool.total_pooled(), 2);
    }
}
