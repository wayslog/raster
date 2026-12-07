//! In-memory hybrid log (FASTER `persistent_memory_malloc.h`).
//!
//! Pages live in a power-of-two ring of frames allocated eagerly or lazily on
//! demand, so `get(address)` is one shift, mask, relaxed load, and add. The
//! tail is a packed `page:23 | offset:41` word advanced by bounded reservations.
//! Boundary shifts run as epoch actions so that no protected session can still
//! use a closed frame.
use super::address::{Address, AtomicAddress};
use super::buffer_pool::{AlignedBufferPool, PooledAlignedBuffer};
use super::device::{Device, SECTOR};
use super::epoch::LightEpoch;
use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering};

const TAIL_OFFSET_BITS: u32 = 41;
/// Offsets below this are never valid record addresses.
pub const FIRST_VALID_OFFSET: u64 = 64;

#[derive(Clone, Copy, Debug)]
pub struct LogConfig {
    /// log2 of the page size; at most `Address::OFFSET_BITS`.
    pub page_bits: u32,
    /// In-memory page frames; rounded up to a power of two, at least 4.
    pub memory_pages: u64,
    /// Fraction of in-memory pages that stay mutable.
    pub mutable_fraction: f64,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            page_bits: Address::OFFSET_BITS,
            memory_pages: 8,
            mutable_fraction: 0.9,
        }
    }
}

impl LogConfig {
    /// Validates page geometry, frame ring capacity, and mutable fraction before
    /// constructing a hybrid log.
    pub fn validate(&self) -> std::io::Result<()> {
        if !(12..=Address::OFFSET_BITS).contains(&self.page_bits) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "page_bits must be between 12 and {}, got {}",
                    Address::OFFSET_BITS,
                    self.page_bits
                ),
            ));
        }
        if self.memory_pages < 4
            || self
                .memory_pages
                .checked_next_power_of_two()
                .is_none_or(|n| n > Address::MAX_PAGE + 1)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "memory_pages must be between 4 and {}, got {}",
                    Address::MAX_PAGE + 1,
                    self.memory_pages
                ),
            ));
        }
        if !self.mutable_fraction.is_finite() || !(0.0..=1.0).contains(&self.mutable_fraction) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "mutable_fraction must be finite and in 0.0..=1.0, got {}",
                    self.mutable_fraction
                ),
            ));
        }
        Ok(())
    }
}

/// Result of attempting to open the next page after `old_page`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NewPageResult {
    /// Page `old_page + 1` is open (or was already opened concurrently).
    Opened,
    /// Target frame is still in use (`safe_head` must advance before opening).
    Wait,
    /// Reached [`Address::MAX_PAGE`]; no further pages can be allocated.
    Exhausted,
}

pub(crate) enum Allocation {
    Ok(Address),
    /// The tail page is full; this caller must open `page + 1`.
    PageFull(u64),
    /// Another caller is opening `page + 1`.
    Retry(u64),
}

#[repr(align(128))]
struct Padded<T>(T);

/// An address-ordered log with epoch-protected page storage.
pub(crate) struct HybridLog {
    /// Inline pointer to `frame_mask + 1` atomic frame slots owned by `storage`.
    frames: NonNull<AtomicPtr<u8>>,
    frame_mask: u64,
    page_size: u64,
    mutable_pages: u64,
    tail: Padded<AtomicU64>,
    pub(crate) begin: AtomicAddress,
    pub(crate) head: AtomicAddress,
    pub(crate) read_only: AtomicAddress,
    page_bits: u32,
    record_align: u64,
    pub(crate) storage: Arc<HybridLogStorage>,
    epoch: Arc<LightEpoch>,
    device: Arc<dyn Device>,
}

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
    frames: NonNull<AtomicPtr<u8>>,
    frame_mask: u64,
    page_size: u64,
    pub(crate) safe_head: AtomicAddress,
    pub(crate) safe_read_only: AtomicAddress,
    pub(crate) flushed_until: AtomicAddress,
    page_bits: u32,
    /// Completed flush ranges (start -> end control words) not yet merged
    /// into `flushed_until`. Flushes are rare, so a lock is fine here.
    completed_flushes: std::sync::Mutex<std::collections::BTreeMap<u64, u64>>,
    /// Orders flush issue with range assignment, so a later range sharing a
    /// sector is always written after the earlier range's padded tail.
    flush_order: std::sync::Mutex<()>,
    /// Serializes clearing frames and publishing safe_head.
    head_order: std::sync::Mutex<()>,
    /// Leaf mutex serializing lazy frame allocation so concurrent callers
    /// never double-allocate a frame.
    alloc_order: std::sync::Mutex<()>,
    pending_flushes: AtomicU64,
    /// Set when a flush write fails; the failed range never becomes flushed.
    flush_failed: std::sync::atomic::AtomicBool,
    /// Pool of sector-aligned staging buffers for partial-sector flushes.
    pool: Arc<AlignedBufferPool>,
    /// Recovery may overwrite a fresh log only once, including partial loads.
    recovery_written: bool,
}

// SAFETY: frames are raw page memory shared under epoch protection; all
// mutation of page bytes follows the record publication protocol.
unsafe impl Send for HybridLogStorage {}
// SAFETY: see above.
unsafe impl Sync for HybridLogStorage {}

// SAFETY: the inline frame pointers borrow pages owned by storage, which the
// handle retains. Moving the handle does not move pages or callback state.
// Page mutation uses the same epoch and publication protocol as storage.
unsafe impl Send for HybridLog {}
// SAFETY: shared page access follows that protocol; inline boundaries and the
// tail are atomic, and the frame table and page geometry are immutable.
unsafe impl Sync for HybridLog {}

impl HybridLog {
    /// Creates a hybrid log with lazy frame allocation (`pre_allocate = false`).
    #[cfg(test)]
    pub(crate) fn new(config: LogConfig, epoch: Arc<LightEpoch>, device: Arc<dyn Device>) -> Self {
        Self::with_pre_allocate(config, false, epoch, device)
    }

    /// Creates a hybrid log, allocating all frames upfront when `pre_allocate`
    /// is true or allocating pages 0 and 1 initially and remaining frames
    /// lazily as pages open or recover.
    #[cfg(test)]
    pub(crate) fn with_pre_allocate(
        config: LogConfig,
        pre_allocate: bool,
        epoch: Arc<LightEpoch>,
        device: Arc<dyn Device>,
    ) -> Self {
        Self::with_alignment(config, pre_allocate, 8, epoch, device)
    }

    /// Creates a hybrid log enforcing `record_align` (a power of two in `8..=64`).
    pub(crate) fn with_alignment(
        config: LogConfig,
        pre_allocate: bool,
        record_align: u64,
        epoch: Arc<LightEpoch>,
        device: Arc<dyn Device>,
    ) -> Self {
        assert!((12..=Address::OFFSET_BITS).contains(&config.page_bits));
        assert!(
            (8..=FIRST_VALID_OFFSET).contains(&record_align) && record_align.is_power_of_two(),
            "record_align must be a power of two in 8..=64"
        );
        let frames_len = config.memory_pages.max(4).next_power_of_two();
        let page_size = 1u64 << config.page_bits;
        let frames_box: Box<[AtomicPtr<u8>]> = (0..frames_len as usize)
            .map(|_| AtomicPtr::new(std::ptr::null_mut()))
            .collect();
        let frames = NonNull::new(Box::into_raw(frames_box).cast::<AtomicPtr<u8>>())
            .expect("non-empty frame table");
        // Opening page T+1 needs the head at T+2-frames, and the head never
        // passes the read-only boundary at T-mutable_pages, so at least two
        // frames must stay immutable.
        let mutable_pages =
            ((frames_len as f64 * config.mutable_fraction) as u64).clamp(1, frames_len - 2);
        let start = Address::new(0, FIRST_VALID_OFFSET);
        let storage = Arc::new(HybridLogStorage {
            frames,
            frame_mask: frames_len - 1,
            page_size,
            safe_head: AtomicAddress::new(start),
            safe_read_only: AtomicAddress::new(start),
            flushed_until: AtomicAddress::new(start),
            page_bits: config.page_bits,
            completed_flushes: Default::default(),
            flush_order: Default::default(),
            head_order: Default::default(),
            alloc_order: Default::default(),
            pending_flushes: AtomicU64::new(0),
            flush_failed: Default::default(),
            pool: AlignedBufferPool::new(),
            recovery_written: false,
        });
        // Allocate frames after constructing `storage` so an OOM panic drops
        // `storage` and frees every previously allocated frame.
        let initial_frames = if pre_allocate { frames_len } else { 2 };
        for page in 0..initial_frames {
            storage.ensure_frame(page);
        }
        Self {
            frames,
            frame_mask: frames_len - 1,
            page_size,
            mutable_pages,
            tail: Padded(AtomicU64::new(FIRST_VALID_OFFSET)),
            begin: AtomicAddress::new(start),
            head: AtomicAddress::new(start),
            read_only: AtomicAddress::new(start),
            page_bits: config.page_bits,
            record_align,
            storage,
            epoch,
            device,
        }
    }

    fn frame_layout(page_size: u64) -> Layout {
        Layout::from_size_align(page_size as usize, 4096).expect("page layout")
    }

    #[inline(always)]
    pub(crate) fn page_size(&self) -> u64 {
        self.page_size
    }

    #[inline(always)]
    fn page_limit(&self, page: u64) -> u64 {
        if page >= Address::MAX_PAGE {
            self.page_size - self.record_align
        } else {
            self.page_size
        }
    }

    #[inline(always)]
    pub(crate) fn safe_head(&self) -> Address {
        self.storage.safe_head.load()
    }

    #[inline(always)]
    pub(crate) fn safe_read_only(&self) -> Address {
        self.storage.safe_read_only.load()
    }

    #[inline(always)]
    pub(crate) fn flushed_until(&self) -> Address {
        self.storage.flushed_until.load()
    }

    #[inline(always)]
    pub(crate) fn is_direct_device(&self) -> bool {
        self.device.is_direct()
    }

    /// Pointer to the bytes at `address`.
    ///
    /// Computing the pointer is safe for any address. Dereferencing it requires
    /// an in-page offset and epoch protection after checking `address >= head`;
    /// the frame then stays valid until the next refresh.
    #[inline(always)]
    pub(crate) fn get(&self, address: Address) -> *mut u8 {
        let idx = (address.page() & self.frame_mask) as usize;
        // SAFETY: `self.frames` points to `self.frame_mask + 1` initialized
        // `AtomicPtr<u8>` slots owned by `self.storage`, so `idx` is in bounds.
        // Every live address in `[head, tail)` was published after an Acquire/
        // Release synchronization chain from `ensure_frame` (via `tail`, index
        // entries, or read-only boundaries), so `Relaxed` observes the non-null
        // frame pointer and its initial zeroing by write-read coherence.
        // Non-dereferencing callers (such as `prefetch_for_write`) remain
        // race-free even when observing a slot being lazily initialized.
        let frame = unsafe { (&*self.frames.as_ptr().add(idx)).load(Ordering::Relaxed) };
        frame.wrapping_add(address.offset() as usize)
    }

    /// Hints that the record at `address` is about to be updated, so its cache
    /// line is fetched once in exclusive state instead of shared then upgraded.
    /// Prefetches never fault, so any address is acceptable. A compiler fence
    /// keeps record loads after the hint without declaring that the hint
    /// modifies unrelated context memory.
    #[inline(always)]
    pub(crate) fn prefetch_for_write(&self, address: Address) {
        let ptr = self.get(address);
        #[cfg(all(target_arch = "x86_64", not(miri)))]
        // SAFETY: PREFETCHW only hints the cache and never faults; it decodes
        // as a NOP on CPUs without PRFCHW.
        unsafe {
            std::arch::asm!("prefetchw [{0}]", in(reg) ptr, options(readonly, nostack, preserves_flags));
        }
        #[cfg(all(target_arch = "aarch64", not(miri)))]
        // SAFETY: PRFM only hints the cache and never faults.
        unsafe {
            std::arch::asm!("prfm pstl1keep, [{0}]", in(reg) ptr, options(readonly, nostack, preserves_flags));
        }
        std::sync::atomic::compiler_fence(Ordering::SeqCst);
        #[cfg(any(miri, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
        let _ = ptr;
    }

    #[inline]
    /// Current tail. A full tail page reads as the start of the next page, so
    /// every position has a single representation; on [`Address::MAX_PAGE`] the
    /// usable limit is `page_size - record_align` so `tail()` never overflows
    /// `Address::MAX`.
    pub(crate) fn tail(&self) -> Address {
        let word = self.tail.0.load(Ordering::Acquire);
        let page = word >> TAIL_OFFSET_BITS;
        let offset = word & ((1 << TAIL_OFFSET_BITS) - 1);
        if page >= Address::MAX_PAGE {
            Address::new(
                Address::MAX_PAGE,
                offset.min(self.page_size - self.record_align),
            )
        } else if offset >= self.page_size {
            Address::new(page + 1, 0)
        } else {
            Address::new(page, offset)
        }
    }

    /// Reserves `size` bytes (a multiple of `record_align`) at the tail.
    #[inline]
    pub(crate) fn allocate(&self, size: u64) -> Allocation {
        debug_assert!(self.record_align.is_power_of_two());
        assert!(
            (size & (self.record_align - 1)) == 0 && size <= self.page_size,
            "record exceeds log page size or is unaligned"
        );
        let mut word = self.tail.0.load(Ordering::Acquire);
        loop {
            let page = word >> TAIL_OFFSET_BITS;
            let offset = word & ((1 << TAIL_OFFSET_BITS) - 1);
            let limit = self.page_limit(page);
            if offset > limit {
                return Allocation::Retry(page);
            }
            // Only the boundary-crossing reservation may exceed `limit`.
            // A failed frame wait never increments the packed offset again.
            let end = offset + size;
            match self.tail.0.compare_exchange_weak(
                word,
                word + size,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) if end <= limit => {
                    return Allocation::Ok(Address::new(page, offset));
                }
                Ok(_) => return Allocation::PageFull(page),
                Err(observed) => word = observed,
            }
        }
    }

    /// Reserves for the engine's bounded set of epoch participants using a
    /// compile-time-constant `align` (`Layout::<K, V>::RECORD_ALIGN as u64`)
    /// so alignment checks and `MAX_PAGE` limits constant-fold on the hot path.
    ///
    /// # Safety
    /// The caller must own a slot from this log's epoch and make at most one
    /// reservation at a time with that slot, keeping it reserved until this
    /// method returns. Rejected reservations are cancelled before returning,
    /// so unwinding or slot reuse cannot accumulate offsets on a closed page.
    /// Public callers without bounded slots must use the CAS in `allocate`.
    #[inline(always)]
    pub(crate) unsafe fn reserve_for_session_aligned(&self, size: u64, align: u64) -> Allocation {
        const {
            // Each of the bounded epoch slots (up to `MAX_CONFIGURABLE_SLOTS + HELPER_SLOTS`)
            // owns at most one outstanding reservation. Include the initial page and one
            // boundary-crossing public CAS: (4096 + 64 + 2) * 32 MiB << 2 TiB (41-bit offset).
            assert!(
                ((super::epoch::MAX_CONFIGURABLE_SLOTS as u64
                    + super::epoch::HELPER_SLOTS as u64
                    + 2)
                    << Address::OFFSET_BITS)
                    < (1 << TAIL_OFFSET_BITS)
            );
        }
        debug_assert_eq!(self.record_align, align);
        assert!(
            size > 0 && (size & (align - 1)) == 0 && size <= self.page_size,
            "record exceeds log page size or is unaligned"
        );
        let word = self.tail.0.fetch_add(size, Ordering::AcqRel);
        let page = word >> TAIL_OFFSET_BITS;
        let offset = word & ((1 << TAIL_OFFSET_BITS) - 1);
        let limit = if page >= Address::MAX_PAGE {
            self.page_size - align
        } else {
            self.page_size
        };
        if offset + size <= limit {
            Allocation::Ok(Address::new(page, offset))
        } else if offset <= limit {
            Allocation::PageFull(page)
        } else {
            self.cancel_rejected_reservation(page, size);
            Allocation::Retry(page)
        }
    }

    #[cfg(test)]
    #[inline]
    pub(crate) unsafe fn reserve_for_session(&self, size: u64) -> Allocation {
        // SAFETY: forwarded to `reserve_for_session_aligned` with `self.record_align`.
        unsafe { self.reserve_for_session_aligned(size, self.record_align) }
    }

    #[cold]
    #[inline(never)]
    fn cancel_rejected_reservation(&self, page: u64, size: u64) {
        let mut current = self.tail.0.load(Ordering::Acquire);
        while current >> TAIL_OFFSET_BITS == page {
            // Keep the first boundary-crossing reservation as a closed-page
            // marker. Only this rejected reservation is removed. If another
            // caller opens a new page, its offset must never be decremented.
            match self.tail.0.compare_exchange_weak(
                current,
                current - size,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    /// Opens `old_page + 1` once its frame is free. Returns [`NewPageResult::Wait`]
    /// if the caller must refresh its epoch and try again, or
    /// [`NewPageResult::Exhausted`] when [`Address::MAX_PAGE`] has been reached.
    pub(crate) fn new_page(&self, old_page: u64) -> NewPageResult {
        self.new_page_with(old_page, |_, _| {})
    }

    /// [`HybridLog::new_page`] that calls `before_evict(from, to)` before the
    /// head moves from `from` to `to`, so the read cache can unlink records
    /// in the closing pages first. Idempotent for a page already opened.
    pub(crate) fn new_page_with(
        &self,
        old_page: u64,
        before_evict: impl Fn(Address, Address),
    ) -> NewPageResult {
        let Some(new_page) = old_page
            .checked_add(1)
            .filter(|&page| page <= Address::MAX_PAGE)
        else {
            return NewPageResult::Exhausted;
        };
        if new_page >= self.safe_head().page().saturating_add(self.frames()) {
            self.shift_boundaries(old_page, &before_evict);
            return NewPageResult::Wait;
        }
        let mut current = self.tail.0.load(Ordering::Acquire);
        if current >> TAIL_OFFSET_BITS != old_page {
            return NewPageResult::Opened;
        }
        // Guarantee `old_page + 1` is backed before publishing `tail = new_page`.
        self.storage.ensure_frame(new_page);
        // A concurrent reservation or page opener may win the CAS; retry
        // until this page is opened or the tail has already moved past it.
        let next = new_page << TAIL_OFFSET_BITS;
        while current >> TAIL_OFFSET_BITS == old_page {
            match self.tail.0.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.shift_boundaries(new_page, &before_evict);
                    if new_page < Address::MAX_PAGE {
                        self.storage.ensure_frame(new_page + 1);
                    }
                    break;
                }
                Err(observed) => current = observed,
            }
        }
        NewPageResult::Opened
    }

    #[cfg(test)]
    pub(crate) fn set_tail_page_for_test(&self, page: u64) {
        assert!(page <= Address::MAX_PAGE);
        let addr = Address::new(page, 0);
        self.storage.ensure_frame(page);
        let frame = self.storage.frame_slot(page).load(Ordering::Acquire);
        assert!(!frame.is_null());
        // SAFETY: test-only setup on an idle log; zero frame cleanly.
        unsafe { frame.write_bytes(0, self.page_size as usize) };
        self.begin.store(addr);
        self.head.store(addr);
        self.storage.safe_head.store(addr);
        self.read_only.store(addr);
        self.storage.safe_read_only.store(addr);
        self.storage.flushed_until.store(addr);
        self.tail.0.store(
            (addr.page() << TAIL_OFFSET_BITS) | addr.offset(),
            Ordering::Release,
        );
    }

    fn shift_boundaries(&self, tail_page: u64, before_evict: &impl Fn(Address, Address)) {
        self.shift_read_only_to(Address::new(
            tail_page.saturating_sub(self.mutable_pages),
            0,
        ));
        let frames = self.frames();
        let desired = Address::new((tail_page + 2).saturating_sub(frames), 0);
        // Only advance `head` across complete pages whose full `[0, page_size)`
        // range is durable on disk. Advancing `head` to a mid-page
        // `flushed_until` offset frees zero frames (reclamation keys on
        // `head.page()`) while causing page-granularity scanners that test
        // `start >= head` to read the unflushed tail of that page from disk.
        let flushed_pages = Address::new(self.flushed_until().page(), 0);
        let head = desired.min(flushed_pages);
        let current = self.head.load();
        if head > current {
            before_evict(current, head);
        }
        if self.head.monotonic_update(head) {
            let log = self.storage.clone();
            self.epoch.bump_with_action(move || {
                // Clear the frames before publishing safe_head: `new_page`
                // reuses a frame as soon as safe_head passes its old page.
                let _order = log.head_order.lock().unwrap_or_else(|e| e.into_inner());
                let previous = log.safe_head.load();
                for page in previous.page()..head.page() {
                    let frame = log.frame_slot(page).load(Ordering::Acquire);
                    if !frame.is_null() {
                        // SAFETY: every session has moved past the epoch in which
                        // `head` passed this page, so no reader holds the frame,
                        // and safe_head has not yet allowed its reuse.
                        unsafe { frame.write_bytes(0, log.page_size as usize) };
                    }
                }
                log.safe_head.monotonic_update(head);
            });
        }
    }
}

impl HybridLog {
    /// Number of in-memory page frames.
    #[inline(always)]
    pub(crate) fn frames(&self) -> u64 {
        self.frame_mask + 1
    }

    /// Number of page frames currently backed by allocated memory.
    pub(crate) fn allocated_frames(&self) -> u64 {
        (0..self.frames())
            .filter(|&page| {
                !self
                    .storage
                    .frame_slot(page)
                    .load(Ordering::Acquire)
                    .is_null()
            })
            .count() as u64
    }

    /// Whether a fresh log can be restored without readers, queued actions or
    /// I/O retaining its storage. The owning store is exclusively borrowed.
    pub(crate) fn recovery_ready(&mut self) -> bool {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        if self.tail() != start
            || [
                &self.begin,
                &self.head,
                &self.storage.safe_head,
                &self.read_only,
                &self.storage.safe_read_only,
                &self.storage.flushed_until,
            ]
            .iter()
            .any(|boundary| boundary.load() != start)
        {
            return false;
        }
        Arc::get_mut(&mut self.storage).is_some_and(|storage| {
            !storage.recovery_written && !storage.flush_failed.load(Ordering::Acquire)
        })
    }

    /// Whether the address uses this log's page geometry and no cache tag.
    pub(crate) fn valid_address(&self, address: Address) -> bool {
        address.page() <= Address::MAX_PAGE && address.offset() < self.page_size
    }

    /// Checks page geometry and alignment, without inspecting record contents.
    pub(crate) fn valid_record_boundary(&self, address: Address) -> bool {
        self.valid_address(address) && (address.offset() & (self.record_align - 1)) == 0
    }

    /// Copies recovered bytes into exclusively owned page storage. Only the
    /// store's exclusive recovery path may overwrite initialized log records.
    pub(crate) fn load_page(&mut self, page: u64, bytes: &[u8]) {
        assert!(bytes.len() as u64 <= self.page_size);
        assert!(page <= Address::MAX_PAGE);
        let storage =
            Arc::get_mut(&mut self.storage).expect("recovery requires exclusive log storage");
        let frame = storage.ensure_frame(page);
        storage.recovery_written = true;
        // SAFETY: the store excludes sessions/scanners via &mut self, and the
        // unique Arc excludes deferred actions and I/O that could use frames.
        // The source is initialized, disjoint and bounded by the page size.
        unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), frame, bytes.len()) };
    }

    /// Restores the in-memory window after recovery (FASTER `RecoveryReset`):
    /// everything below `tail` is durable and read-only.
    pub(crate) fn recovery_reset(&mut self, begin: Address, head: Address, tail: Address) {
        assert!(begin <= head && head <= tail);
        assert!(
            [begin, head, tail]
                .into_iter()
                .all(|address| self.valid_address(address))
        );
        let frames = self.frames();
        let storage =
            Arc::get_mut(&mut self.storage).expect("recovery requires exclusive log storage");
        if head < tail && tail.page() - head.page() < frames {
            for page in head.page()..tail.page() {
                storage.ensure_frame(page);
            }
        }
        storage.ensure_frame(tail.page());
        if tail.page() < Address::MAX_PAGE {
            storage.ensure_frame(tail.page() + 1);
        }
        storage.recovery_written = true;
        self.begin.store(begin);
        self.head.store(head);
        storage.safe_head.store(head);
        self.read_only.store(tail);
        for boundary in [&storage.safe_read_only, &storage.flushed_until] {
            boundary.store(tail);
        }
        self.tail.0.store(
            (tail.page() << TAIL_OFFSET_BITS) | tail.offset(),
            Ordering::Release,
        );
    }

    /// Writes raw bytes to the log device (recovery only).
    ///
    /// # Safety
    /// See [`Device::write_async`].
    pub(crate) unsafe fn write_async(
        &self,
        offset: u64,
        data: *const u8,
        len: usize,
        done: super::device::WriteCallback,
    ) {
        // SAFETY: forwarded from the caller.
        unsafe { self.device.write_async(offset, data, len, done) };
    }

    pub(crate) fn sync_device(&self) -> std::io::Result<()> {
        self.device.sync()
    }

    #[cfg(feature = "stats")]
    pub(crate) fn device_io_stats(&self) -> Option<super::stats::IoStats> {
        self.device.io_stats()
    }

    #[cfg(feature = "stats")]
    pub(crate) fn reset_device_io_stats(&self) {
        self.device.reset_io_stats();
    }

    /// Releases device storage below `begin` (FASTER `Truncate`).
    pub(crate) fn truncate(&self, begin: Address, done: Box<dyn FnOnce(u64) + Send>) {
        self.device.truncate(self.device_offset(begin), done);
    }

    /// Byte offset of `address` on the device.
    #[inline(always)]
    pub(crate) fn device_offset(&self, address: Address) -> u64 {
        (address.page() << self.page_bits) | address.offset()
    }

    /// Reads `len` bytes at `address` from the device.
    pub(crate) fn read_async(
        &self,
        address: Address,
        len: usize,
        done: super::device::ReadCallback,
    ) {
        self.device
            .read_async(self.device_offset(address), len, done);
    }

    /// Opportunistically reaps completed asynchronous I/Os from the device.
    #[inline]
    pub(crate) fn try_complete_device(&self) -> bool {
        self.device.try_complete()
    }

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
                let _order = log.flush_order.lock().unwrap_or_else(|e| e.into_inner());
                let previous = log.safe_read_only.fetch_max(address);
                if previous < address {
                    log.flush_range(device.as_ref(), previous, address);
                }
            });
        }
    }
}

impl HybridLogStorage {
    #[inline(always)]
    fn frame_slot(&self, page: u64) -> &AtomicPtr<u8> {
        let idx = (page & self.frame_mask) as usize;
        // SAFETY: `self.frames` points to `self.frame_mask + 1` initialized
        // `AtomicPtr<u8>` slots owned by `self`.
        unsafe { &*self.frames.as_ptr().add(idx) }
    }

    /// Returns the frame pointer for `page`, allocating and zeroing it on
    /// demand if the slot is still null.
    #[inline]
    fn ensure_frame(&self, page: u64) -> *mut u8 {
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
        let _guard = self.alloc_order.lock().unwrap_or_else(|e| e.into_inner());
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
    fn device_offset(&self, address: Address) -> u64 {
        (address.page() << self.page_bits) | address.offset()
    }

    /// Flushes `[from, to)`, which is read-only and therefore stable, split at
    /// page boundaries. A trailing partial sector is copied so that bytes past
    /// `to`, which may still be written, are never read.
    fn flush_range(self: &Arc<Self>, device: &dyn Device, from: Address, to: Address) {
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
                    super::observe::trace_warn!("hybrid log flush aborted before completion");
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
                    super::observe::trace_warn!(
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
            let _ = finished.recv();
        }
    }

    /// Records `[start, end)` as durable and advances `flushed_until` over
    /// every contiguous completed range.
    fn complete_flush(&self, start: Address, end: Address) {
        let mut completed = self
            .completed_flushes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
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

impl Drop for HybridLog {
    fn drop(&mut self) {
        while self.storage.pending_flushes.load(Ordering::Acquire) != 0 {
            if !self.device.try_complete() {
                std::thread::yield_now();
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_and_full_mutable_fractions_allow_bounded_rollover() {
        for frames in [4, 8, 16] {
            for fraction in [LogConfig::default().mutable_fraction, 1.0] {
                let epoch = Arc::new(LightEpoch::new());
                let log = HybridLog::new(
                    LogConfig {
                        page_bits: 12,
                        memory_pages: frames,
                        mutable_fraction: fraction,
                    },
                    epoch.clone(),
                    Arc::new(crate::core::device::NullDevice),
                );
                let slot = epoch.reserve().unwrap();
                epoch.protect(&slot);
                for _ in 0..frames * 4 {
                    let mut allocated = false;
                    for _ in 0..100 {
                        match log.allocate(log.page_size()) {
                            Allocation::Ok(_) => {
                                allocated = true;
                                break;
                            }
                            Allocation::PageFull(page) | Allocation::Retry(page) => {
                                log.new_page(page);
                                epoch.protect_and_drain(&slot);
                            }
                        }
                    }
                    assert!(
                        allocated,
                        "rollover stalled: {frames} frames, {fraction} mutable"
                    );
                }
                assert!(log.safe_head().page() > frames);
                epoch.release(slot);
            }
        }
    }

    #[test]
    fn deferred_work_does_not_keep_the_epoch_alive() {
        let epoch = Arc::new(LightEpoch::new());
        let log = HybridLog::new(
            LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            epoch.clone(),
            Arc::new(crate::core::device::NullDevice),
        );
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        let storage = Arc::downgrade(&log.storage);
        let _ = log.allocate(448);
        log.shift_read_only_to(log.tail());
        drop(log);
        assert!(storage.upgrade().is_some(), "queued work owns its frames");
        let observer = Arc::downgrade(&epoch);
        drop(epoch);
        assert!(observer.upgrade().is_none(), "no epoch ownership cycle");
        assert!(
            storage.upgrade().is_none(),
            "discarded work releases its frames"
        );
    }

    fn small_log() -> (Arc<LightEpoch>, HybridLog) {
        let epoch = Arc::new(LightEpoch::new());
        let config = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        let log = HybridLog::new(
            config,
            epoch.clone(),
            Arc::new(crate::core::device::NullDevice),
        );
        (epoch, log)
    }

    #[test]
    fn recovery_mutation_rejects_deferred_and_inflight_flushes() {
        use crate::core::device::{ReadCallback, WriteCallback};
        use std::sync::Mutex;

        #[derive(Default)]
        struct DeferredWrite(Mutex<Option<WriteCallback>>);

        impl Device for DeferredWrite {
            unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
                assert!(self.0.lock().unwrap().replace(done).is_none());
            }

            fn read_async(&self, _: u64, _: usize, _: ReadCallback) {
                panic!("unexpected read");
            }
        }

        let epoch = Arc::new(LightEpoch::new());
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        let device = Arc::new(DeferredWrite::default());
        let mut log = HybridLog::new(
            LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            epoch.clone(),
            device.clone(),
        );
        let begin = log.begin.load();
        let _ = log.allocate(448);
        let tail = log.tail();
        log.shift_read_only_to(tail);
        assert!(device.0.lock().unwrap().is_none());
        for _ in 0..2 {
            let overwritten = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                log.load_page(0, &[7; 512]);
            }));
            assert!(overwritten.is_err());
            let reset = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                log.recovery_reset(begin, begin, begin);
            }));
            assert!(reset.is_err());
            assert_eq!(log.tail(), tail);
            assert_eq!(log.read_only.load(), tail);
            assert_eq!(log.flushed_until(), begin);
            // SAFETY: the page is resident and initialized; neither rejected
            // recovery operation may modify it while the flush owns it.
            assert_eq!(unsafe { *log.get(begin) }, 0);
            epoch.protect_and_drain(&slot);
            assert!(device.0.lock().unwrap().is_some());
        }
        device.0.lock().unwrap().take().unwrap()(Ok(()));
        assert_eq!(log.flushed_until(), tail);
        epoch.release(slot);
        // Once both the action and callback have released their references,
        // the internal helper can access the exclusively owned storage.
        log.load_page(0, &[7; 512]);
    }

    #[test]
    fn allocations_fill_pages_and_advance() {
        let (epoch, log) = small_log();
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        let mut last = Address::default();
        for _ in 0..2000 {
            loop {
                match log.allocate(64) {
                    Allocation::Ok(address) => {
                        assert!(address > last && address.offset() + 64 <= 4096);
                        last = address;
                        break;
                    }
                    Allocation::PageFull(page) => {
                        while log.new_page(page) != NewPageResult::Opened {
                            epoch.protect_and_drain(&slot);
                        }
                    }
                    Allocation::Retry(_) => {
                        epoch.protect_and_drain(&slot);
                    }
                }
            }
        }
        epoch.protect_and_drain(&slot);
        assert!(last.page() > 20);
        assert!(log.head.load().page() + 4 > last.page());
        assert!(log.read_only.load() <= log.tail());
        epoch.release(slot);
    }

    #[test]
    fn blocked_large_allocations_do_not_advance_or_wrap_tail() {
        let (_, log) = small_log();
        for offset in [log.page_size + 8, (1 << TAIL_OFFSET_BITS) - 8] {
            let tail = (3 << TAIL_OFFSET_BITS) | offset;
            log.tail.0.store(tail, Ordering::Release);
            for _ in 0..100 {
                assert!(matches!(log.allocate(log.page_size), Allocation::Retry(3)));
                assert_eq!(
                    log.tail.0.load(Ordering::Acquire),
                    tail,
                    "waiting for a frame must not consume offset bits"
                );
            }
        }
    }

    #[test]
    fn all_session_slots_and_public_cas_keep_the_tail_offset_bounded() {
        use super::super::epoch::MAX_SLOTS;
        let (epoch, log) = small_log();
        log.tail
            .0
            .store((3 << TAIL_OFFSET_BITS) | log.page_size, Ordering::Release);
        let ready = std::sync::Barrier::new(MAX_SLOTS + 1);
        let crossed = std::sync::Barrier::new(MAX_SLOTS + 1);
        std::thread::scope(|scope| {
            for _ in 0..MAX_SLOTS {
                scope.spawn(|| {
                    let slot = epoch.reserve().unwrap();
                    ready.wait();
                    crossed.wait();
                    // SAFETY: each reserved slot performs exactly one call;
                    // no failed reservation is retried on the closed page.
                    let result = unsafe { log.reserve_for_session(log.page_size) };
                    epoch.release(slot);
                    assert!(matches!(result, Allocation::Retry(3)));
                });
            }
            ready.wait();
            assert!(matches!(
                log.allocate(log.page_size),
                Allocation::PageFull(3)
            ));
            crossed.wait();
        });
        let expected = (3 << TAIL_OFFSET_BITS) | (2 * log.page_size);
        assert_eq!(log.tail.0.load(Ordering::Acquire), expected);
        for _ in 0..100 {
            assert!(matches!(log.allocate(log.page_size), Allocation::Retry(3)));
            assert_eq!(log.tail.0.load(Ordering::Acquire), expected);
        }
    }

    #[test]
    fn cancelling_rejected_reservation_preserves_new_page_tail() {
        let (_, log) = small_log();
        let expected = (4 << TAIL_OFFSET_BITS) | 24;
        log.tail.0.store(expected, Ordering::Release);
        log.cancel_rejected_reservation(3, log.page_size);
        assert_eq!(log.tail.0.load(Ordering::Acquire), expected);
    }

    #[test]
    fn released_slots_do_not_accumulate_rejected_reservations() {
        let (epoch, log) = small_log();
        let expected = (3 << TAIL_OFFSET_BITS) | (2 * log.page_size);
        log.tail.0.store(expected, Ordering::Release);
        for _ in 0..1000 {
            let slot = epoch.reserve().unwrap();
            // SAFETY: this slot owns only this reservation. Rejected internal
            // reservations must be cancelled before control leaves the method.
            let result = unsafe { log.reserve_for_session(log.page_size) };
            epoch.release(slot);
            assert!(matches!(result, Allocation::Retry(3)));
            assert_eq!(log.tail.0.load(Ordering::Acquire), expected);
        }
    }

    #[test]
    fn panicking_page_wait_cancels_reservation_before_slot_reuse() {
        use super::super::epoch::MAX_SLOTS;
        use super::super::store::{FasterKv, StoreConfig};

        let store = FasterKv::<u64, u64>::with_device(
            StoreConfig {
                index_buckets: 16,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            Arc::new(crate::core::device::NullDevice),
        );
        let occupied: Vec<_> = (0..MAX_SLOTS - 1)
            .map(|_| store.inner.epoch.reserve().unwrap())
            .collect();
        let slot = store.inner.epoch.reserve().unwrap();
        store.inner.epoch.protect(&slot);
        let page_size = store.inner.hlog.page_size();
        let closed = (3 << TAIL_OFFSET_BITS) | (2 * page_size);
        store.inner.hlog.tail.0.store(closed, Ordering::Release);
        // The old protection keeps this action queued until block_allocate
        // refreshes while waiting for the closed page's frame to become free.
        store
            .inner
            .epoch
            .bump_with_action(|| panic!("injected page wait failure"));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            store.inner.block_allocate(&slot, page_size)
        }));
        store.inner.epoch.release(slot);
        assert!(result.is_err());
        assert_eq!(store.inner.hlog.tail.0.load(Ordering::Acquire), closed);

        // Every other slot is still occupied, so this must reuse the slot
        // released after unwinding. No rejected size may survive its reuse.
        let reused = store.inner.epoch.reserve().unwrap();
        // SAFETY: this exclusively owned slot makes only one reservation.
        let allocation = unsafe { store.inner.hlog.reserve_for_session(page_size) };
        store.inner.epoch.release(reused);
        for slot in occupied {
            store.inner.epoch.release(slot);
        }
        assert!(matches!(allocation, Allocation::Retry(3)));
        assert_eq!(store.inner.hlog.tail.0.load(Ordering::Acquire), closed);
    }

    #[test]
    fn blocked_store_reservations_remain_bounded_until_a_new_page_opens() {
        use super::super::store::{FasterKv, StoreConfig};
        use std::time::{Duration, Instant};

        const WRITERS: usize = 4;
        let store = FasterKv::<u64, u64>::with_device(
            StoreConfig {
                index_buckets: 16,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            Arc::new(crate::core::device::NullDevice),
        );
        let pin = store.inner.epoch.reserve().unwrap();
        store.inner.epoch.protect_and_drain(&pin);
        let page_size = store.inner.hlog.page_size();
        for page in 0..4 {
            let tail = store.inner.hlog.tail();
            assert_eq!(tail.page(), page);
            assert!(matches!(
                store.inner.hlog.allocate(page_size - tail.offset()),
                Allocation::Ok(_)
            ));
            if page < 3 {
                assert_eq!(store.inner.hlog.new_page(page), NewPageResult::Opened);
            }
        }
        let ready = std::sync::Barrier::new(WRITERS + 1);
        let minimum = (3 << TAIL_OFFSET_BITS) | (2 * page_size);
        let maximum = (3 << TAIL_OFFSET_BITS) | ((WRITERS as u64 + 1) * page_size);
        let (observed, public_retries, pages) = std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for _ in 0..WRITERS {
                workers.push(scope.spawn(|| {
                    let slot = store.inner.epoch.reserve().unwrap();
                    store.inner.epoch.protect_and_drain(&slot);
                    ready.wait();
                    let address = store.inner.block_allocate(&slot, page_size).unwrap();
                    store.inner.epoch.release(slot);
                    assert_eq!(address.offset(), 0);
                    address.page()
                }));
            }
            ready.wait();
            let deadline = Instant::now() + Duration::from_secs(5);
            while store.inner.hlog.tail.0.load(Ordering::Acquire) < minimum
                && Instant::now() < deadline
            {
                std::thread::yield_now();
            }
            // Later arrivals can temporarily reserve before cancelling. The
            // invariant is the participant bound, not a constant closed offset.
            let mut observed = Vec::with_capacity(1002);
            observed.push(store.inner.hlog.tail.0.load(Ordering::Acquire));
            for _ in 0..1000 {
                observed.push(store.inner.hlog.tail.0.load(Ordering::Acquire));
                std::thread::yield_now();
            }
            let mut public_retries = true;
            for _ in 0..100 {
                public_retries &=
                    matches!(store.inner.hlog.allocate(page_size), Allocation::Retry(3));
            }
            observed.push(store.inner.hlog.tail.0.load(Ordering::Acquire));
            // Always release the old reader before checking the verdict, so
            // even a red run can drain the allocation threads and retain output.
            store.inner.epoch.release(pin);
            let pages: std::collections::BTreeSet<_> = workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect();
            (observed, public_retries, pages)
        });
        assert!(public_retries);
        assert!(
            observed
                .iter()
                .all(|word| (minimum..=maximum).contains(word)),
            "blocked reservations exceeded bounds {minimum}..={maximum}: observed {:?}..={:?}",
            observed.iter().min(),
            observed.iter().max()
        );
        assert_eq!(pages.len(), WRITERS);
        assert!(pages.iter().all(|page| *page >= 4));
    }

    #[test]
    fn lazy_recovery_reset_and_load_page_allocate_only_needed_frames() {
        let epoch = Arc::new(LightEpoch::new());
        let config = LogConfig {
            page_bits: 12,
            memory_pages: 16,
            mutable_fraction: 0.5,
        };
        // Case 1: load_page on page 5, tail at exact page boundary (6, 0).
        let mut log = HybridLog::with_pre_allocate(
            config,
            false,
            epoch.clone(),
            Arc::new(crate::core::device::NullDevice),
        );
        assert_eq!(log.allocated_frames(), 2);
        log.load_page(5, &[0xAB; 128]);
        assert_eq!(log.allocated_frames(), 3); // frames {0, 1, 5}
        log.recovery_reset(Address::new(5, 0), Address::new(5, 0), Address::new(6, 0));
        // frames {0, 1, 5, 6, 7}
        assert_eq!(log.allocated_frames(), 5);
        // SAFETY: page 5 was loaded above; bytes [0..128) match and [128..4096) are zeroed.
        unsafe {
            assert_eq!(*log.get(Address::new(5, 0)), 0xAB);
            assert_eq!(*log.get(Address::new(5, 127)), 0xAB);
            assert_eq!(*log.get(Address::new(5, 128)), 0);
        }
        // Allocation at exact boundary page 6 succeeds immediately without null deref.
        let addr = match log.allocate(64) {
            Allocation::Ok(addr) => addr,
            _ => panic!("expected allocation on page 6"),
        };
        assert_eq!(addr, Address::new(6, 0));
        // SAFETY: freshly allocated range on page 6.
        unsafe {
            assert_eq!(*log.get(addr), 0);
            *log.get(addr) = 0x55;
            assert_eq!(*log.get(addr), 0x55);
        }

        // Case 2: empty-window recovery on arbitrary page 5 (begin == head == tail).
        let mut empty = HybridLog::with_pre_allocate(
            config,
            false,
            epoch.clone(),
            Arc::new(crate::core::device::NullDevice),
        );
        let target = Address::new(5, 64);
        empty.recovery_reset(target, target, target);
        // {0, 1} U {5, 6} = 4 frames.
        assert_eq!(empty.allocated_frames(), 4);
        let addr = match empty.allocate(64) {
            Allocation::Ok(addr) => addr,
            _ => panic!("expected allocation on page 5"),
        };
        assert_eq!(addr, target);
        // SAFETY: freshly allocated zeroed range on page 5.
        unsafe { assert_eq!(*empty.get(addr), 0) };

        // Case 3: synthetic recovery_reset with head < tail across unallocated intermediate pages.
        let mut gap = HybridLog::with_pre_allocate(
            config,
            false,
            epoch,
            Arc::new(crate::core::device::NullDevice),
        );
        gap.recovery_reset(Address::new(4, 0), Address::new(4, 0), Address::new(6, 64));
        // {0, 1} U {4, 5, 6, 7} = 6 frames.
        assert_eq!(gap.allocated_frames(), 6);
        for page in 4..=7 {
            // SAFETY: all pages in [4, 7] were allocated and zeroed above.
            unsafe { assert_eq!(*gap.get(Address::new(page, 0)), 0) };
        }
    }
}

#[cfg(test)]
mod flush_tests {
    use super::*;
    use crate::core::device::FileDevice;

    #[test]
    fn read_only_shift_to_unaligned_address_flushes_exact_prefix() {
        let dir = std::env::temp_dir().join(format!("raster-hlog-flush-{}", std::process::id()));
        let device = Arc::new(FileDevice::open_with(&dir, 20, 2, true).unwrap());
        let epoch = Arc::new(LightEpoch::new());
        let config = LogConfig {
            page_bits: 12,
            memory_pages: 8,
            mutable_fraction: 0.5,
        };
        let log = HybridLog::new(config, epoch.clone(), device.clone());
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        // Fill ~2.5 pages with recognizable bytes.
        let mut last = Address::default();
        for i in 0..400u64 {
            let address = loop {
                match log.allocate(24) {
                    Allocation::Ok(address) => break address,
                    Allocation::PageFull(page) => {
                        while log.new_page(page) != NewPageResult::Opened {
                            epoch.protect_and_drain(&slot);
                        }
                    }
                    Allocation::Retry(_) => {}
                }
            };
            // SAFETY: freshly allocated, exclusive, in memory.
            unsafe { std::ptr::write_bytes(log.get(address), (i % 251) as u8 + 1, 24) };
            last = address;
        }
        let target = Address::new(last.page(), last.offset() - 24 * 7 + 12);
        assert_ne!(target.offset() % SECTOR, 0);
        log.shift_read_only_to(target);
        let started = std::time::Instant::now();
        while log.flushed_until() < target {
            epoch.protect_and_drain(&slot);
            assert!(started.elapsed().as_secs() < 10, "flush did not complete");
        }
        assert_eq!(log.flushed_until(), target);
        let begin = Address::new(0, FIRST_VALID_OFFSET);
        let len = (log.device_offset(target) - log.device_offset(begin)) as usize;
        let (tx, rx) = std::sync::mpsc::channel();
        log.read_async(begin, len, Box::new(move |r| tx.send(r).unwrap()));
        let disk = rx.recv().unwrap().unwrap();
        let mut memory = Vec::with_capacity(len);
        let mut at = begin;
        while at < target {
            let page_end = Address::new(at.page() + 1, 0).min(target);
            let n = (log.device_offset(page_end) - log.device_offset(at)) as usize;
            // SAFETY: resident, read-only bytes.
            memory.extend_from_slice(unsafe { std::slice::from_raw_parts(log.get(at), n) });
            at = page_end;
        }
        assert_eq!(disk, memory);
        epoch.release(slot);
        drop(log);
        drop(device);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[derive(Default)]
    struct DeferredWrites {
        pending: std::sync::Mutex<Vec<super::super::device::WriteCallback>>,
        writes: std::sync::atomic::AtomicUsize,
    }

    impl Device for DeferredWrites {
        unsafe fn write_async(
            &self,
            _: u64,
            _: *const u8,
            _: usize,
            done: super::super::device::WriteCallback,
        ) {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.pending.lock().unwrap().push(done);
        }

        fn read_async(&self, _: u64, _: usize, done: super::super::device::ReadCallback) {
            done(Err(std::io::Error::other("write-only test device")));
        }
    }

    impl DeferredWrites {
        fn complete_with(&self, result: impl Fn() -> std::io::Result<()>) {
            let pending = std::mem::take(&mut *self.pending.lock().unwrap());
            for done in pending {
                done(result());
            }
        }
    }

    fn small_log_config() -> LogConfig {
        LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        }
    }

    #[test]
    fn deferred_epoch_action_survives_dropped_log_handle() {
        let epoch = Arc::new(LightEpoch::new());
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        let log = Box::new(HybridLog::new(
            small_log_config(),
            epoch.clone(),
            Arc::new(super::super::device::NullDevice),
        ));
        let _ = log.allocate(24);
        log.shift_read_only_to(log.tail());
        drop(log);
        epoch.protect_and_drain(&slot);
        epoch.release(slot);
    }

    #[test]
    fn pending_flush_survives_moving_the_log_handle() {
        fn begin_flush(device: Arc<DeferredWrites>) -> HybridLog {
            let log = HybridLog::new(small_log_config(), Arc::new(LightEpoch::new()), device);
            let _ = log.allocate(448);
            log.shift_read_only_to(log.tail());
            log
        }
        let device = Arc::new(DeferredWrites::default());
        let log = Box::new(begin_flush(device.clone()));
        assert_eq!(device.writes.load(Ordering::Relaxed), 1);
        device.complete_with(|| Ok(()));
        assert_eq!(log.flushed_until(), Address::new(0, 512));
    }

    #[test]
    fn asynchronous_flush_failure_releases_pending_writes() {
        let device = Arc::new(DeferredWrites::default());
        let log = HybridLog::new(
            small_log_config(),
            Arc::new(LightEpoch::new()),
            device.clone(),
        );
        let _ = log.allocate(448);
        log.shift_read_only_to(log.tail());
        let _ = log.allocate(512);
        log.shift_read_only_to(log.tail());
        assert_eq!(device.writes.load(Ordering::Relaxed), 2);
        assert!(!log.flush_failed());
        std::thread::scope(|scope| {
            scope.spawn(|| {
                device.complete_with(|| Err(std::io::Error::other("injected async write failure")));
            });
        });
        assert!(log.flush_failed());
        assert_eq!(log.flushed_until(), Address::new(0, 64));
        drop(log);
    }

    #[test]
    fn out_of_page_pointer_is_safe_to_compute_without_dereferencing() {
        let log = HybridLog::new(
            small_log_config(),
            Arc::new(LightEpoch::new()),
            Arc::new(super::super::device::NullDevice),
        );
        let base = log.get(Address::new(0, 0));
        assert_eq!(log.get(Address::new(0, 8192)), base.wrapping_add(8192));
    }

    #[test]
    fn invalid_read_only_boundaries_are_rejected_before_publication() {
        let epoch = Arc::new(LightEpoch::new());
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);
        let device = Arc::new(DeferredWrites::default());
        let log = HybridLog::new(small_log_config(), epoch.clone(), device.clone());
        let _ = log.allocate(4096 - 64);
        assert_eq!(log.new_page(0), NewPageResult::Opened);
        let _ = log.allocate(512);
        let tail = log.tail();
        assert_eq!(tail, Address::new(1, 512));
        let before = (
            log.read_only.load(),
            log.safe_read_only(),
            log.flushed_until(),
        );
        let before_epoch = epoch.current_epoch();
        for address in [
            Address::new(0, 4097),
            Address::new(0, 4096),
            Address::new(1, 520),
            Address::new(2, 0),
            tail.to_read_cache(),
        ] {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                log.shift_read_only_to(address);
            }));
            assert!(
                result.is_err(),
                "invalid read-only boundary was accepted: {address:?}"
            );
            assert_eq!(
                (
                    log.read_only.load(),
                    log.safe_read_only(),
                    log.flushed_until()
                ),
                before
            );
            assert_eq!(epoch.current_epoch(), before_epoch);
            assert_eq!(log.tail(), tail);
            assert_eq!(device.writes.load(Ordering::Relaxed), 0);
        }
        epoch.release(slot);
    }

    #[test]
    fn progressive_page_rollover_allocates_k_plus_two_and_wraps_cleanly() {
        let epoch = Arc::new(LightEpoch::new());
        let log = HybridLog::with_pre_allocate(
            LogConfig {
                page_bits: 12,
                memory_pages: 8,
                mutable_fraction: 0.5,
            },
            false,
            epoch.clone(),
            Arc::new(super::super::device::NullDevice),
        );
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);

        assert_eq!(log.allocated_frames(), 2);
        let first = match log.allocate(log.page_size() - FIRST_VALID_OFFSET) {
            Allocation::Ok(addr) => addr,
            _ => panic!("expected page 0 allocation"),
        };
        assert_eq!(first, Address::new(0, FIRST_VALID_OFFSET));
        assert_eq!(log.allocated_frames(), 2);

        for page in 0..20u64 {
            match log.allocate(64) {
                Allocation::PageFull(full) => {
                    assert_eq!(full, page);
                    while log.new_page(full) != NewPageResult::Opened {
                        epoch.protect_and_drain(&slot);
                    }
                }
                _ => panic!("expected page {page} to be full"),
            }
            let expected_frames = (page + 3).min(log.frames());
            assert_eq!(log.allocated_frames(), expected_frames);

            let addr = match log.allocate(log.page_size()) {
                Allocation::Ok(addr) => addr,
                _ => panic!("expected full-page allocation on page {}", page + 1),
            };
            assert_eq!(addr, Address::new(page + 1, 0));
            // SAFETY: `addr` is freshly allocated and exclusively owned by this test.
            unsafe {
                let slice = std::slice::from_raw_parts_mut(log.get(addr), log.page_size() as usize);
                assert!(slice.iter().all(|&b| b == 0));
                slice.fill(((page + 1) % 251) as u8 + 1);
            }
            epoch.protect_and_drain(&slot);
        }

        assert_eq!(log.allocated_frames(), 8);
        assert!(log.safe_head().page() >= 12);
        epoch.release(slot);
    }

    #[test]
    fn hybrid_log_partial_sector_pooled_flush_adr0003_safety() {
        struct MemDevice {
            storage: Arc<std::sync::Mutex<Vec<u8>>>,
            defer: std::sync::atomic::AtomicBool,
            pending: std::sync::Mutex<Vec<Box<dyn FnOnce() + Send>>>,
        }
        impl MemDevice {
            fn new() -> Arc<Self> {
                Arc::new(Self {
                    storage: Arc::new(std::sync::Mutex::new(Vec::new())),
                    defer: std::sync::atomic::AtomicBool::new(false),
                    pending: std::sync::Mutex::new(Vec::new()),
                })
            }
            fn complete_all(&self) {
                let jobs = std::mem::take(&mut *self.pending.lock().unwrap());
                for job in jobs {
                    job();
                }
            }
        }
        impl Device for MemDevice {
            unsafe fn write_async(
                &self,
                offset: u64,
                data: *const u8,
                len: usize,
                done: super::super::device::WriteCallback,
            ) {
                let off = offset as usize;
                if self.defer.load(Ordering::Acquire) {
                    struct RawPtr(*const u8);
                    // SAFETY: Caller guarantees `data..data+len` remains valid until `done` runs.
                    unsafe impl Send for RawPtr {}
                    impl RawPtr {
                        fn get(&self) -> *const u8 {
                            self.0
                        }
                    }
                    let ptr = RawPtr(data);
                    let storage = self.storage.clone();
                    self.pending.lock().unwrap().push(Box::new(move || {
                        // SAFETY: `ptr.get()..ptr.get()+len` stays valid until `done` runs.
                        let slice = unsafe { std::slice::from_raw_parts(ptr.get(), len) };
                        let mut guard = storage.lock().unwrap();
                        if guard.len() < off + len {
                            guard.resize(off + len, 0);
                        }
                        guard[off..off + len].copy_from_slice(slice);
                        done(Ok(()));
                    }));
                } else {
                    // SAFETY: Caller guarantees `data..data+len` is valid for this write.
                    let slice = unsafe { std::slice::from_raw_parts(data, len) };
                    let mut guard = self.storage.lock().unwrap();
                    if guard.len() < off + len {
                        guard.resize(off + len, 0);
                    }
                    guard[off..off + len].copy_from_slice(slice);
                    done(Ok(()));
                }
            }
            fn read_async(&self, _: u64, _: usize, done: super::super::device::ReadCallback) {
                done(Err(std::io::Error::other("write-only")));
            }
        }

        let device = MemDevice::new();
        let epoch = Arc::new(LightEpoch::new());
        let log = HybridLog::new(small_log_config(), epoch.clone(), device.clone());
        let slot = epoch.reserve().unwrap();
        epoch.protect(&slot);

        let Allocation::Ok(addr) = log.allocate(128) else {
            panic!("expected allocation on page 0");
        };
        // SAFETY: freshly allocated 128 bytes on page 0.
        unsafe { std::ptr::write_bytes(log.get(addr), 0xAB, 128) };
        log.shift_read_only_to(log.tail());
        epoch.protect_and_drain(&slot);
        assert!(log.flushed_until() >= log.tail());

        device.defer.store(true, Ordering::Release);
        let dev_completer = device.clone();
        let completer = std::thread::spawn(move || {
            while dev_completer.pending.lock().unwrap().is_empty() {
                std::thread::yield_now();
            }
            dev_completer.complete_all();
        });

        let Allocation::Ok(addr2) = log.allocate(64) else {
            panic!("expected second allocation on page 0");
        };
        // SAFETY: freshly allocated 64 bytes on page 0.
        unsafe { std::ptr::write_bytes(log.get(addr2), 0x55, 64) };
        let tail2 = log.tail();
        log.shift_read_only_to(tail2);
        epoch.protect_and_drain(&slot);
        completer.join().unwrap();
        assert!(log.flushed_until() >= tail2);

        let storage = device.storage.lock().unwrap();
        let tail_offset = tail2.offset() as usize;
        assert!(
            storage[tail_offset..SECTOR as usize]
                .iter()
                .all(|&b| b == 0)
        );

        epoch.release(slot);
        drop(log);
    }

    #[test]
    fn max_page_exhaustion_returns_out_of_memory_without_panicking_or_corrupting_tail() {
        use super::super::kv::{
            DeleteContext, KeyContext, ReadContext, RmwContext, UpsertContext, ValueSlot,
        };
        use super::super::store::{FasterKv, Status, StoreConfig};

        #[derive(Clone)]
        struct Op {
            key: u64,
            value: u64,
            out: Option<u64>,
        }
        // SAFETY: fixed-size u64 key.
        unsafe impl KeyContext<u64> for Op {
            fn key(&self) -> &u64 {
                &self.key
            }
        }
        impl ReadContext<u64, u64> for Op {
            fn get(&mut self, v: &u64) {
                self.out = Some(*v);
            }
        }
        // SAFETY: writes a complete u64 value.
        unsafe impl UpsertContext<u64, u64> for Op {
            fn put(&mut self, slot: ValueSlot<'_, u64>) {
                slot.write(self.value);
            }
            fn put_atomic(&mut self, _: &u64) -> bool {
                false
            }
        }
        // SAFETY: writes a complete u64 value.
        unsafe impl RmwContext<u64, u64> for Op {
            fn rmw_initial(&mut self, slot: ValueSlot<'_, u64>) {
                slot.write(self.value);
            }
            fn rmw_copy(&mut self, old: &u64, slot: ValueSlot<'_, u64>) {
                slot.write(old + self.value);
            }
            fn rmw_atomic(&mut self, _: &u64) -> bool {
                false
            }
        }
        // SAFETY: fixed-size u64 key.
        unsafe impl DeleteContext<u64> for Op {}

        let store = FasterKv::<u64, u64>::new(StoreConfig {
            index_buckets: 256,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        store.inner.hlog.set_tail_page_for_test(Address::MAX_PAGE);

        let mut session = store.start_session();
        let mut saw_oom = false;
        let mut last_ok = 0u64;
        for k in 1..=500u64 {
            let mut op = Op {
                key: k,
                value: k * 10,
                out: None,
            };
            match session.upsert(&mut op, k) {
                Status::Ok => last_ok = k,
                Status::OutOfMemory => {
                    saw_oom = true;
                    break;
                }
                other => panic!("unexpected status at key {k}: {other:?}"),
            }
        }
        assert!(saw_oom, "expected OutOfMemory once Address::MAX_PAGE fills");
        assert!(last_ok > 0);

        // `tail()` must stay valid <= Address::MAX with bit 47 clear (`!in_read_cache`).
        let tail = store.tail_address();
        assert_eq!(tail.page(), Address::MAX_PAGE);
        assert!(!tail.in_read_cache());
        assert!(tail <= Address::MAX);
        assert_eq!(tail.offset(), store.inner.hlog.page_size() - 8);

        // Subsequent RMW and tombstone delete return OutOfMemory cleanly (no panic).
        let mut rmw_op = Op {
            key: 99_999,
            value: 1,
            out: None,
        };
        assert_eq!(session.rmw(&mut rmw_op, 1000), Status::OutOfMemory);

        // Flushing up to `tail` on `Address::MAX_PAGE` must not panic or overflow.
        store.shift_read_only_to(tail);
        session.refresh();
        assert!(store.inner.hlog.flushed_until() >= tail);

        // Deleting an existing read-only key requires a tombstone -> OutOfMemory cleanly.
        let del_op = Op {
            key: 1,
            value: 0,
            out: None,
        };
        assert_eq!(session.delete(&del_op, 1001), Status::OutOfMemory);

        // Previously written resident keys remain readable!
        let mut read_op = Op {
            key: last_ok,
            value: 0,
            out: None,
        };
        assert_eq!(session.read(&mut read_op, 1002), Status::Ok);
        assert_eq!(read_op.out, Some(last_ok * 10));
    }
}
