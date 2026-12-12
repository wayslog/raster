//! Multi-threaded prefetched page iterator with epoch-driven buffer reuse
//! (`ConcurrentLogPageIterator`, `ConcurrentLogWorker`, `ConcurrentLogPage`).

use super::{
    AlignedPageBuf, ScannedRecord, copy_disk_slice, index_page_records, page_slice,
    try_copy_resident_slice,
};
use crate::common::epoch::{LightEpoch, SlotId};
use crate::store::FasterKv;
use crate::types::address::Address;
use crate::types::kv::{Key, Value};
use crate::types::record::Record;
use crate::types::status::Status;
use std::cell::{Cell, UnsafeCell};
use std::io;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

const SLOT_EMPTY: u64 = 0;
const TAG_PENDING: u64 = 1;
const TAG_READY: u64 = 2;
const TAG_FAILED: u64 = 3;

#[inline]
const fn encode_slot_state(tag: u64, page_id: u64) -> u64 {
    debug_assert!(page_id <= Address::MAX_PAGE);
    (page_id << 2) | tag
}

struct ConcurrentSlotData {
    buf: AlignedPageBuf,
    base: Address,
    valid_bytes: usize,
    records: Vec<(usize, usize)>,
    error: Option<Status>,
}

impl ConcurrentSlotData {
    fn new() -> Self {
        Self {
            buf: AlignedPageBuf::new(),
            base: Address::INVALID,
            valid_bytes: 0,
            records: Vec::new(),
            error: None,
        }
    }
}

struct ConcurrentPageSlot {
    /// Packed `(page_id << 2) | tag` outside `UnsafeCell` so workers never
    /// dereference `data` unless Acquire-observing `READY(expected_page)`.
    state: AtomicU64,
    next_record: AtomicUsize,
    data: UnsafeCell<ConcurrentSlotData>,
}

impl ConcurrentPageSlot {
    fn new() -> Self {
        Self {
            state: AtomicU64::new(SLOT_EMPTY),
            next_record: AtomicUsize::new(0),
            data: UnsafeCell::new(ConcurrentSlotData::new()),
        }
    }
}

type Types<K, V> = fn(K, V) -> (K, V);

/// Address-stable shared state for [`ConcurrentLogPageIterator`].
///
/// Owns neither `scan_epoch` nor `device` to avoid reference cycles through
/// epoch drain actions or in-flight device callbacks (ADR-0003).
struct ConcurrentScanState<K: Key, V: Value> {
    head_address: AtomicU64,
    tail_address: AtomicU64,
    until: Address,
    page_size: u64,
    num_pages: usize,
    initial_error: Option<Status>,
    slots: Box<[ConcurrentPageSlot]>,
    prefetch_lock: Mutex<()>,
    notify_mutex: Mutex<u64>,
    notify_condvar: Condvar,
    _types: PhantomData<Types<K, V>>,
}

// SAFETY: `ConcurrentPageSlot::data` is mutated only under exclusive ownership
// (during `PENDING(page)` by the single prefetch producer/callback, or during
// `on_page_processed` after every protected `scan_epoch` worker has exited the
// page's epoch) and read immutably only after Acquire-observing `READY(page)`.
// All other fields are atomics, mutexes, condvars, or immutable metadata.
unsafe impl<K: Key, V: Value> Send for ConcurrentScanState<K, V> {}
// SAFETY: as above.
unsafe impl<K: Key, V: Value> Sync for ConcurrentScanState<K, V> {}

impl<K: Key, V: Value> ConcurrentScanState<K, V> {
    fn notify_waiters(&self) {
        let mut seq = self
            .notify_mutex
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *seq = seq.wrapping_add(1);
        self.notify_condvar.notify_all();
    }

    fn finish_page_ready(&self, slot: &ConcurrentPageSlot, start: Address, len: usize) {
        // SAFETY: caller exclusively owns `slot` in `PENDING(start.page())`,
        // and `buf` already holds `len` initialized bytes.
        unsafe {
            let data = &mut *slot.data.get();
            data.base = start;
            data.valid_bytes = len;
            data.error =
                index_page_records::<K, V>(data.buf.as_ptr(), start, len, &mut data.records);
        }
        slot.next_record.store(0, Ordering::Relaxed);
        slot.state.store(
            encode_slot_state(TAG_READY, start.page()),
            Ordering::Release,
        );
    }

    fn on_page_read(&self, start: Address, len: usize, result: io::Result<Vec<u8>>) {
        let page_id = start.page();
        let slot = &self.slots[(page_id as usize) % self.num_pages];
        debug_assert_eq!(
            slot.state.load(Ordering::Acquire),
            encode_slot_state(TAG_PENDING, page_id)
        );
        match result {
            Ok(bytes) => {
                // SAFETY: `slot` is exclusively owned in `PENDING(page_id)`.
                let copy_res = unsafe {
                    let data = &mut *slot.data.get();
                    copy_disk_slice(&mut data.buf, &bytes, len, self.page_size as usize)
                };
                if copy_res.is_ok() {
                    self.finish_page_ready(slot, start, len);
                } else {
                    slot.state
                        .store(encode_slot_state(TAG_FAILED, page_id), Ordering::Release);
                }
            }
            Err(_) => {
                slot.state
                    .store(encode_slot_state(TAG_FAILED, page_id), Ordering::Release);
            }
        }
        self.notify_waiters();
    }

    fn on_page_processed(&self, old_page: u64) {
        let slot = &self.slots[(old_page as usize) % self.num_pages];
        debug_assert_eq!(
            slot.state.load(Ordering::Acquire),
            encode_slot_state(TAG_READY, old_page)
        );
        // SAFETY: every `scan_epoch` worker that observed `head == old_page` has
        // moved past the shift epoch, so no reader holds references into `slot.data`.
        unsafe {
            let data = &mut *slot.data.get();
            data.records.clear();
            data.error = None;
            data.valid_bytes = 0;
            data.base = Address::INVALID;
        }
        slot.next_record.store(0, Ordering::Relaxed);
        slot.state.store(SLOT_EMPTY, Ordering::Release);
        self.notify_waiters();
    }
}

/// Multi-threaded prefetched page iterator with epoch-driven buffer reuse
/// (FASTER `ConcurrentLogPageIterator`).
pub struct ConcurrentLogPageIterator<'a, K: Key, V: Value> {
    store: &'a FasterKv<K, V>,
    scan_epoch: Arc<LightEpoch>,
    state: Arc<ConcurrentScanState<K, V>>,
}

impl<'a, K: Key, V: Value> ConcurrentLogPageIterator<'a, K, V> {
    /// Default ring buffer depth (double buffering, matching C++ `kDefaultNumPages = 3`).
    pub const DEFAULT_NUM_PAGES: usize = 3;
    /// Maximum ring buffer depth (`< LightEpoch::DRAIN_SLOTS = 256`), guaranteeing
    /// deferred page-reclamation actions can never exhaust the epoch drain table.
    pub const MAX_RING_PAGES: usize = 128;

    /// Creates a concurrent page iterator over `[begin, until)` clamped to
    /// `[hlog.begin, hlog.safe_read_only)`. `num_pages` is clamped to
    /// `1..=MAX_RING_PAGES`.
    pub fn new(
        store: &'a FasterKv<K, V>,
        begin: Address,
        until: Address,
        num_pages: usize,
    ) -> Self {
        let begin = begin.max(store.begin_address());
        let until = until.min(store.safe_read_only_address());
        let num_pages = num_pages.clamp(1, Self::MAX_RING_PAGES);
        let initial_error = if begin < until
            && (!store.hlog().valid_record_boundary(begin) || !store.hlog().valid_address(until))
        {
            Some(Status::InvalidArgument)
        } else {
            None
        };
        let slots = (0..num_pages).map(|_| ConcurrentPageSlot::new()).collect();
        let state = Arc::new(ConcurrentScanState {
            head_address: AtomicU64::new(begin.control()),
            tail_address: AtomicU64::new(begin.control()),
            until,
            page_size: store.hlog().page_size(),
            num_pages,
            initial_error,
            slots,
            prefetch_lock: Mutex::new(()),
            notify_mutex: Mutex::new(0),
            notify_condvar: Condvar::new(),
            _types: PhantomData,
        });
        let scan_epoch = Arc::new(LightEpoch::with_slots(0, Self::MAX_RING_PAGES));
        if begin < until && initial_error.is_none() {
            let _ = prefetch_next_pages(store, &state);
        }
        Self {
            store,
            scan_epoch,
            state,
        }
    }

    /// Clamped upper bound of the scan.
    pub fn until(&self) -> Address {
        self.state.until
    }

    /// Effective (clamped) ring buffer depth.
    pub fn num_pages(&self) -> usize {
        self.state.num_pages
    }

    /// Creates a per-thread worker cursor backed by an epoch slot on this
    /// iterator's private reclamation epoch.
    pub fn worker(&self) -> Result<ConcurrentLogWorker<'_, 'a, K, V>, Status> {
        let slot = self
            .scan_epoch
            .reserve_helper()
            .ok_or(Status::OutOfMemory)?;
        Ok(ConcurrentLogWorker {
            iter: self,
            slot: Some(slot),
            last_page: None,
            _not_sync: PhantomData,
        })
    }
}

/// Per-thread worker cursor for [`ConcurrentLogPageIterator`].
///
/// Workers are `Send` but not `Sync`: each participating thread creates its own
/// worker via [`ConcurrentLogPageIterator::worker`].
///
/// ```compile_fail
/// use raster::ConcurrentLogWorker;
/// fn assert_sync<T: Sync>() {}
/// fn check() {
///     assert_sync::<ConcurrentLogWorker<'_, '_, u64, u64>>();
/// }
/// ```
pub struct ConcurrentLogWorker<'i, 'a, K: Key, V: Value> {
    iter: &'i ConcurrentLogPageIterator<'a, K, V>,
    slot: Option<SlotId>,
    last_page: Option<u64>,
    _not_sync: PhantomData<Cell<()>>,
}

struct ProtectGuard<'a> {
    epoch: &'a LightEpoch,
    slot: &'a SlotId,
    armed: bool,
}

impl<'a> ProtectGuard<'a> {
    fn protect(epoch: &'a LightEpoch, slot: &'a SlotId) -> Self {
        epoch.protect_and_drain(slot);
        Self {
            epoch,
            slot,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for ProtectGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            // Do NOT notify waiters here: `ProtectGuard` is dropped before
            // entering `notify_condvar.wait_timeout`, so incrementing the
            // notification sequence here would invalidate the waiter's snapshot.
            self.epoch.unprotect(self.slot);
        }
    }
}

impl<'i, 'a, K: Key, V: Value> ConcurrentLogWorker<'i, 'a, K, V> {
    #[inline(always)]
    fn slot(&self) -> &SlotId {
        self.slot.as_ref().expect("live concurrent log worker")
    }

    /// Claims the next ready immutable page in `[begin, until)`.
    ///
    /// Multiple workers may concurrently hold handles to the same page and
    /// consume disjoint records via [`ConcurrentLogPage::next_record`] or
    /// [`ConcurrentLogPage::records`]. Returns `Ok(None)` when exhausted.
    ///
    /// A returned [`ConcurrentLogPage`] borrows `&mut self`, preventing this
    /// worker from advancing before releasing its current page guard:
    ///
    /// ```compile_fail
    /// use raster::{Address, ConcurrentLogPageIterator, FasterKv};
    /// fn hold_page(iter: &ConcurrentLogPageIterator<'_, u64, u64>) {
    ///     let mut worker = iter.worker().unwrap();
    ///     let p1 = worker.next_page().unwrap().unwrap();
    ///     let _p2 = worker.next_page().unwrap();
    ///     let _ = p1.page_id();
    /// }
    /// ```
    pub fn next_page(&mut self) -> Result<Option<ConcurrentLogPage<'_, K, V>>, Status> {
        let state = &self.iter.state;
        if let Some(err) = state.initial_error {
            return Err(err);
        }
        loop {
            let observed_seq = *state
                .notify_mutex
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let guard = ProtectGuard::protect(&self.iter.scan_epoch, self.slot());
            let head = Address::from_control(state.head_address.load(Ordering::SeqCst));
            if head >= state.until {
                return Ok(None);
            }

            // Keep the prefetch ring full whenever an EMPTY slot is visible.
            let tail = Address::from_control(state.tail_address.load(Ordering::Acquire));
            let prefetch_res = if tail < state.until
                && state.slots[(tail.page() as usize) % state.num_pages]
                    .state
                    .load(Ordering::Acquire)
                    == SLOT_EMPTY
            {
                prefetch_next_pages(self.iter.store, state)
            } else {
                Ok(())
            };

            let head_page = head.page();
            let slot = &state.slots[(head_page as usize) % state.num_pages];
            let slot_state = slot.state.load(Ordering::Acquire);

            if self.last_page == Some(head_page) {
                debug_assert_ne!(slot_state, encode_slot_state(TAG_FAILED, head_page));
                let next_head = if head_page == state.until.page() {
                    state.until
                } else {
                    Address::new(head_page + 1, 0)
                };
                if state
                    .head_address
                    .compare_exchange(
                        head.control(),
                        next_head.control(),
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
                {
                    let state_cb = Arc::clone(state);
                    self.iter
                        .scan_epoch
                        .bump_with_action(move || state_cb.on_page_processed(head_page));
                }
                drop(guard);
                continue;
            }

            if slot_state == encode_slot_state(TAG_READY, head_page) {
                guard.disarm();
                self.last_page = Some(head_page);
                return Ok(Some(ConcurrentLogPage {
                    scan_epoch: &self.iter.scan_epoch,
                    worker_slot: self.slot(),
                    state,
                    slot,
                    page_id: head_page,
                    _borrow: PhantomData,
                }));
            }

            if slot_state == encode_slot_state(TAG_FAILED, head_page) {
                return Err(Status::IoError);
            }

            if slot_state != encode_slot_state(TAG_PENDING, head_page)
                && prefetch_res == Err(Status::OutOfMemory)
            {
                return Err(Status::OutOfMemory);
            }

            // Unprotect before sleeping so we never pin `scan_epoch` reclamation.
            drop(guard);
            if self.iter.store.hlog().try_complete_device() {
                continue;
            }

            let notify_guard = state
                .notify_mutex
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let cur_head = Address::from_control(state.head_address.load(Ordering::SeqCst));
            let cur_slot_state = if cur_head < state.until {
                state.slots[(cur_head.page() as usize) % state.num_pages]
                    .state
                    .load(Ordering::Acquire)
            } else {
                SLOT_EMPTY
            };
            if *notify_guard == observed_seq
                && cur_head == head
                && cur_slot_state != encode_slot_state(TAG_READY, head_page)
                && cur_slot_state != encode_slot_state(TAG_FAILED, head_page)
            {
                let _ = state
                    .notify_condvar
                    .wait_timeout(notify_guard, Duration::from_millis(1));
            }
        }
    }
}

impl<K: Key, V: Value> Drop for ConcurrentLogWorker<'_, '_, K, V> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            self.iter.scan_epoch.release(slot);
            self.iter.state.notify_waiters();
        }
    }
}

/// Epoch-protected handle to a ready immutable page in a
/// [`ConcurrentLogPageIterator`].
///
/// Multiple workers may concurrently hold handles to the same page and claim
/// disjoint records through [`Self::next_record`] or [`Self::records`].
/// Dropping this handle releases this worker's epoch protection so the ring
/// buffer slot can be reclaimed once all workers leave the page.
pub struct ConcurrentLogPage<'w, K: Key, V: Value> {
    scan_epoch: &'w LightEpoch,
    worker_slot: &'w SlotId,
    state: &'w ConcurrentScanState<K, V>,
    slot: &'w ConcurrentPageSlot,
    page_id: u64,
    _borrow: PhantomData<&'w ()>,
}

impl<K: Key, V: Value> ConcurrentLogPage<'_, K, V> {
    /// Logical page number (matching C++ `ConcurrentLogPage::id()`).
    pub fn page_id(&self) -> u64 {
        self.page_id
    }

    /// Starting logical address of this page slice.
    pub fn base(&self) -> Address {
        // SAFETY: `self` keeps `scan_epoch` protected for `READY(self.page_id)`,
        // so `slot.data` is immutable for the lifetime of `self`.
        unsafe { (*self.slot.data.get()).base }
    }

    /// Number of valid records indexed in this page.
    pub fn record_count(&self) -> usize {
        // SAFETY: as above.
        unsafe { (*self.slot.data.get()).records.len() }
    }

    /// Structural decoding error observed at the tail of this page, if any.
    pub fn error(&self) -> Option<Status> {
        // SAFETY: as above.
        unsafe { (*self.slot.data.get()).error }
    }

    /// Atomically claims and returns the next unclaimed record in this page.
    pub fn next_record(&self) -> Option<ScannedRecord<'_, K, V>> {
        // SAFETY: `self` keeps `scan_epoch` protected for `READY(self.page_id)`,
        // so `slot.data` is immutable and synchronized by the Acquire load of
        // `READY(self.page_id)`.
        let data = unsafe { &*self.slot.data.get() };
        let len = data.records.len();
        if self.slot.next_record.load(Ordering::Relaxed) >= len {
            return None;
        }
        let idx = self.slot.next_record.fetch_add(1, Ordering::AcqRel);
        let &(offset, size) = data.records.get(idx)?;
        let ptr = data.buf.as_ptr();
        // SAFETY: `offset` and `size` were validated by `index_page_records`
        // inside `0..data.valid_bytes`, and `ptr` retains SRW provenance for `'w`.
        let record = unsafe { Record::<K, V>::from_ptr(ptr.add(offset)) };
        let info = record.info();
        // SAFETY: non-null validated record in an immutable page.
        let key = unsafe { &*record.key_ptr() };
        let value = (!info.tombstone()).then(|| {
            // SAFETY: as above.
            unsafe { &*record.value_ptr() }
        });
        Some(ScannedRecord {
            address: data.base.add(offset as u64),
            info,
            key,
            value,
            raw: ptr.wrapping_add(offset).cast(),
            size,
        })
    }

    /// Iterator yielding unclaimed records from this page.
    pub fn records(&self) -> impl Iterator<Item = ScannedRecord<'_, K, V>> {
        std::iter::from_fn(move || self.next_record())
    }
}

impl<K: Key, V: Value> Drop for ConcurrentLogPage<'_, K, V> {
    fn drop(&mut self) {
        self.scan_epoch.unprotect(self.worker_slot);
        self.state.notify_waiters();
    }
}

/// Claims all currently `SLOT_EMPTY` ring slots under `prefetch_lock`, copies
/// in-memory pages immediately under transient `store.epoch` protection, then
/// issues async disk reads after releasing all locks and helper slots.
fn prefetch_next_pages<K: Key, V: Value>(
    store: &FasterKv<K, V>,
    state: &Arc<ConcurrentScanState<K, V>>,
) -> Result<(), Status> {
    struct HelperSlotGuard<'a> {
        epoch: &'a LightEpoch,
        slot: Option<SlotId>,
    }
    impl Drop for HelperSlotGuard<'_> {
        fn drop(&mut self) {
            if let Some(slot) = self.slot.take() {
                self.epoch.release(slot);
            }
        }
    }
    let mut helper = HelperSlotGuard {
        epoch: store.epoch(),
        slot: None,
    };
    let mut disk_reads: Vec<(Address, usize)> = Vec::new();
    let mut any_ready = false;
    let mut result = Ok(());

    {
        let _guard = state
            .prefetch_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        loop {
            let tail = Address::from_control(state.tail_address.load(Ordering::Acquire));
            if tail >= state.until {
                break;
            }
            let page = tail.page();
            let slot = &state.slots[(page as usize) % state.num_pages];
            if slot.state.load(Ordering::Acquire) != SLOT_EMPTY {
                break;
            }
            if helper.slot.is_none() {
                match store.epoch().reserve_helper() {
                    Some(slot_id) => helper.slot = Some(slot_id),
                    None => {
                        result = Err(Status::OutOfMemory);
                        break;
                    }
                }
            }
            let (next_tail, len) = page_slice(tail, state.until, state.page_size);
            slot.state
                .store(encode_slot_state(TAG_PENDING, page), Ordering::Release);
            state
                .tail_address
                .store(next_tail.control(), Ordering::Release);

            let hslot = helper.slot.as_ref().unwrap();
            let _prot = store.epoch().scoped_protection(hslot);
            // SAFETY: `slot` is exclusively owned in `PENDING(page)` and `_prot`
            // holds epoch protection across the resident check and copy.
            let resident = unsafe {
                let data = &mut *slot.data.get();
                try_copy_resident_slice(
                    store.hlog(),
                    tail,
                    len,
                    state.page_size as usize,
                    &mut data.buf,
                )
            };
            drop(_prot);
            if resident {
                state.finish_page_ready(slot, tail, len);
                any_ready = true;
            } else {
                disk_reads.push((tail, len));
            }
        }
    }

    drop(helper);
    if any_ready {
        state.notify_waiters();
    }
    for (start, len) in disk_reads {
        let state_cb = Arc::clone(state);
        store.hlog().read_async(
            start,
            len,
            Box::new(move |r| state_cb.on_page_read(start, len, r)),
        );
    }
    result
}

#[cfg(test)]
mod tests {
    use super::super::LogBuffering;
    use super::*;
    use crate::device::{Device, ReadCallback, WriteCallback};
    use crate::log::{LogConfig, NewPageResult};
    use crate::store::StoreConfig;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn single_atomic_record_store() -> (FasterKv<u64, AtomicU64>, Address, Address) {
        let mut store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
            index_buckets: 16,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        let mut bytes = vec![0u8; 88];
        bytes[64..72].copy_from_slice(&(1u64 << 48).to_ne_bytes());
        bytes[72..80].copy_from_slice(&7u64.to_ne_bytes());
        bytes[80..88].copy_from_slice(&42u64.to_ne_bytes());
        store.core_mut().hlog_mut().load_page(0, &bytes);
        let begin = Address::new(0, 64);
        let end = Address::new(0, 88);
        store
            .core_mut()
            .hlog_mut()
            .recovery_reset(begin, begin, end);
        (store, begin, end)
    }

    #[test]
    fn scanners_retry_the_same_page_when_a_helper_becomes_available() {
        let (store, begin, end) = single_atomic_record_store();
        let mut slots = Vec::new();
        while let Some(slot) = store.epoch().reserve_helper() {
            slots.push(slot);
        }
        let mut scanner = store.scan(begin, end);
        let mut records = store.scan_records(begin, end, LogBuffering::DoublePage);
        let pages = store.scan_concurrent(begin, end);
        let mut worker = pages.worker().unwrap();
        assert_eq!(scanner.next_page().err(), Some(Status::OutOfMemory));
        assert_eq!(records.next_record().err(), Some(Status::OutOfMemory));
        assert_eq!(worker.next_page().err(), Some(Status::OutOfMemory));
        assert_eq!(store.index_distribution().err(), Some(Status::OutOfMemory));
        assert_eq!(
            store.index_overflow_buckets().err(),
            Some(Status::OutOfMemory)
        );
        assert_eq!(store.index_stats().err(), Some(Status::OutOfMemory));
        store.epoch().release(slots.pop().unwrap());
        {
            let page = worker.next_page().unwrap().unwrap();
            assert_eq!(page.next_record().unwrap().address, begin);
        }
        assert_eq!(scanner.next_page().unwrap().unwrap().base(), begin);
        drop(scanner);
        assert_eq!(records.next_record().unwrap().unwrap().address, begin);
        drop(records);
        assert!(store.index_stats().is_ok());
        for slot in slots {
            store.epoch().release(slot);
        }
    }

    #[test]
    fn scanned_atomic_values_can_be_shared_and_updated() {
        let (store, begin, end) = single_atomic_record_store();
        let mut scanner = store.scan(begin, end);
        let mut page = scanner.next_page().unwrap().unwrap();
        let mut records = page.records();
        let record = records.next().unwrap();
        assert_eq!(record.size(), 24);
        assert_eq!(*record.key, 7);
        let value = record.value.unwrap();
        value.store(99, Ordering::Relaxed);
        std::thread::scope(|scope| {
            scope.spawn(|| record.value.unwrap().fetch_add(1, Ordering::Relaxed));
            scope.spawn(|| value.fetch_add(1, Ordering::Relaxed));
        });
        assert_eq!(value.load(Ordering::Relaxed), 101);
    }

    #[test]
    fn record_iterator_atomic_values_can_be_shared_and_updated() {
        let (store, begin, end) = single_atomic_record_store();
        for mode in [
            LogBuffering::UnBuffered,
            LogBuffering::SinglePage,
            LogBuffering::DoublePage,
        ] {
            let mut iter = store.scan_records(begin, end, mode);
            let record = iter.next_record().unwrap().unwrap();
            assert_eq!(record.size(), 24);
            assert_eq!(*record.key, 7);
            let value = record.value.unwrap();
            value.store(50, Ordering::Relaxed);
            std::thread::scope(|scope| {
                scope.spawn(|| record.value.unwrap().fetch_add(2, Ordering::Relaxed));
                scope.spawn(|| value.fetch_add(3, Ordering::Relaxed));
            });
            assert_eq!(value.load(Ordering::Relaxed), 55);
            assert!(iter.next_record().unwrap().is_none());
        }
    }

    #[test]
    fn concurrent_page_iterator_atomic_values_can_be_shared_and_updated() {
        let (store, begin, end) = single_atomic_record_store();
        let iter = store.scan_concurrent(begin, end);
        let mut worker = iter.worker().unwrap();
        let page = worker.next_page().unwrap().unwrap();
        assert_eq!(page.page_id(), 0);
        assert_eq!(page.record_count(), 1);
        let record = page.next_record().unwrap();
        assert_eq!(*record.key, 7);
        let value = record.value.unwrap();
        value.store(10, Ordering::Relaxed);
        std::thread::scope(|scope| {
            scope.spawn(|| record.value.unwrap().fetch_add(4, Ordering::Relaxed));
            scope.spawn(|| value.fetch_add(5, Ordering::Relaxed));
        });
        assert_eq!(value.load(Ordering::Relaxed), 19);
        assert!(page.next_record().is_none());
        drop(page);
        assert!(worker.next_page().unwrap().is_none());
    }

    #[test]
    fn concurrent_iterator_clamps_num_pages_to_max_ring_pages() {
        let (store, begin, end) = single_atomic_record_store();
        assert_eq!(
            store
                .scan_concurrent_with_buffers(begin, end, 0)
                .num_pages(),
            1
        );
        assert_eq!(
            store
                .scan_concurrent_with_buffers(begin, end, 1000)
                .num_pages(),
            ConcurrentLogPageIterator::<u64, AtomicU64>::MAX_RING_PAGES
        );
    }

    #[test]
    fn early_drop_with_inflight_async_reads_is_safe_and_leak_free() {
        #[derive(Default)]
        struct DeferredReads(Mutex<Vec<(usize, ReadCallback)>>);

        impl Device for DeferredReads {
            unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
                done(Ok(()));
            }
            fn read_async(&self, _: u64, len: usize, done: ReadCallback) {
                self.0.lock().unwrap().push((len, done));
            }
        }

        let device = Arc::new(DeferredReads::default());
        let mut store = FasterKv::<u64, u64>::with_device(
            StoreConfig {
                index_buckets: 16,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            device.clone(),
        );
        // Set head = page 4 so pages 0..4 are on disk.
        let begin = Address::new(0, 64);
        let head = Address::new(4, 0);
        let end = Address::new(4, 0);
        store.core_mut().hlog_mut().recovery_reset(begin, head, end);

        // 1. LogRecordIterator(DoublePage) dropped with pending reads in flight.
        {
            let mut iter = store.scan_records(begin, end, LogBuffering::DoublePage);
            iter.prime_frames().unwrap();
            assert_eq!(device.0.lock().unwrap().len(), 3);
        }
        for (i, (len, done)) in std::mem::take(&mut *device.0.lock().unwrap())
            .into_iter()
            .enumerate()
        {
            if i == 0 {
                done(Ok(vec![0u8; len]));
            } else {
                done(Err(io::Error::other("late failure after drop")));
            }
        }

        // 2. ConcurrentLogPageIterator dropped with pending reads in flight;
        // verify zero Arc cycles and clean deallocation of both state & epoch.
        let (weak_state, weak_epoch) = {
            let iter = store.scan_concurrent_with_buffers(begin, end, 3);
            assert_eq!(device.0.lock().unwrap().len(), 3);
            (
                Arc::downgrade(&iter.state),
                Arc::downgrade(&iter.scan_epoch),
            )
        };
        assert!(weak_epoch.upgrade().is_none(), "scan_epoch must not leak");
        assert!(
            weak_state.upgrade().is_some(),
            "in-flight callbacks retain state until completion"
        );
        for (i, (len, done)) in std::mem::take(&mut *device.0.lock().unwrap())
            .into_iter()
            .enumerate()
        {
            if i % 2 == 0 {
                done(Ok(vec![0u8; len]));
            } else {
                done(Err(io::Error::other("late failure after drop")));
            }
        }
        assert!(
            weak_state.upgrade().is_none(),
            "state must drop once all callbacks complete"
        );
    }

    #[test]
    fn trailing_sub_word_nonzero_bytes_report_corruption() {
        let mut store = FasterKv::<u64, u64>::new(StoreConfig {
            index_buckets: 16,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        // Valid 24-byte record at offset 64..88 plus 4 trailing non-zero bytes at 88..92.
        let mut bytes = vec![0u8; 92];
        bytes[64..72].copy_from_slice(&(1u64 << 48).to_ne_bytes());
        bytes[72..80].copy_from_slice(&11u64.to_ne_bytes());
        bytes[80..88].copy_from_slice(&22u64.to_ne_bytes());
        bytes[90] = 0xAA;
        store.core_mut().hlog_mut().load_page(0, &bytes);
        let begin = Address::new(0, 64);
        let end = Address::new(0, 92);
        store
            .core_mut()
            .hlog_mut()
            .recovery_reset(begin, begin, end);

        let mut iter = store.scan_records(begin, end, LogBuffering::SinglePage);
        let rec = iter.next_record().unwrap().unwrap();
        assert_eq!((*rec.key, *rec.value.unwrap()), (11, 22));
        assert_eq!(iter.next_record().err(), Some(Status::Corruption));
        // Sticky error on repeated call.
        assert_eq!(iter.next_record().err(), Some(Status::Corruption));

        let concurrent = store.scan_concurrent(begin, end);
        let mut worker = concurrent.worker().unwrap();
        let page = worker.next_page().unwrap().unwrap();
        assert_eq!(page.error(), Some(Status::Corruption));
        let rec = page.next_record().unwrap();
        assert_eq!((*rec.key, *rec.value.unwrap()), (11, 22));
        assert!(page.next_record().is_none());
    }

    #[test]
    fn multi_page_ring_reuse_and_double_buffering_under_miri() {
        #[derive(Default)]
        struct MemDisk(Mutex<std::collections::BTreeMap<u64, Vec<u8>>>);

        impl Device for MemDisk {
            unsafe fn write_async(
                &self,
                offset: u64,
                data: *const u8,
                len: usize,
                done: WriteCallback,
            ) {
                // SAFETY: caller keeps `data..data + len` valid until `done`.
                let bytes = unsafe { std::slice::from_raw_parts(data, len) };
                let page = offset >> 12;
                let in_page = (offset & 4095) as usize;
                let mut map = self.0.lock().unwrap();
                let buf = map.entry(page).or_insert_with(|| vec![0u8; 4096]);
                buf[in_page..in_page + len].copy_from_slice(bytes);
                drop(map);
                done(Ok(()));
            }
            fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
                let page = offset >> 12;
                let in_page = (offset & 4095) as usize;
                let out = self.0.lock().unwrap()[&page][in_page..in_page + len].to_vec();
                done(Ok(out));
            }
        }

        let disk = Arc::new(MemDisk::default());
        // Populate 4 disk pages (pages 0..4), 3 records per page (12 records total).
        {
            for page in 0..4u64 {
                let mut buf = vec![0u8; 4096];
                let start = if page == 0 { 64usize } else { 0usize };
                for idx in 0..3u64 {
                    let off = start + (idx as usize) * 24;
                    let key = page * 3 + idx;
                    let val = key * 10;
                    buf[off..off + 8].copy_from_slice(&(1u64 << 48).to_ne_bytes());
                    buf[off + 8..off + 16].copy_from_slice(&key.to_ne_bytes());
                    buf[off + 16..off + 24].copy_from_slice(&val.to_ne_bytes());
                }
                // SAFETY: MemDisk copies the page synchronously before invoking the callback.
                unsafe {
                    disk.write_async(
                        (page << 12) + start as u64,
                        buf[start..].as_ptr(),
                        3 * 24,
                        Box::new(|result| result.unwrap()),
                    );
                }
            }
        }

        let mut store = FasterKv::<u64, AtomicU64>::with_device(
            StoreConfig {
                index_buckets: 16,
                log: LogConfig {
                    page_bits: 12,
                    memory_pages: 4,
                    mutable_fraction: 0.5,
                },
                ..Default::default()
            },
            disk,
        );
        let begin = Address::new(0, 64);
        let end = Address::new(4, 0);
        // Mark pages 0..4 as evicted to disk (head == end).
        store.core_mut().hlog_mut().recovery_reset(begin, end, end);

        // Exercise DoublePage prefetch & frame reuse across 4 pages.
        let mut rec_iter = store.scan_records(begin, end, LogBuffering::DoublePage);
        let mut seen = Vec::new();
        while let Some(rec) = rec_iter.next_record().unwrap() {
            seen.push((*rec.key, rec.value.unwrap().fetch_add(1, Ordering::Relaxed)));
        }
        assert_eq!(seen.len(), 12);
        for (i, (k, v)) in seen.into_iter().enumerate() {
            assert_eq!((k, v), (i as u64, (i as u64) * 10));
        }

        // Exercise 2 concurrent worker threads wrapping a 2-slot ring across 4 pages,
        // mutating AtomicU64 values and reclaiming slots via scan_epoch.
        let concurrent = store.scan_concurrent_with_buffers(begin, end, 2);
        let hits: Vec<AtomicUsize> = (0..12).map(|_| AtomicUsize::new(0)).collect();
        std::thread::scope(|scope| {
            for _ in 0..2 {
                let concurrent = &concurrent;
                let hits = &hits;
                scope.spawn(move || {
                    let mut worker = concurrent.worker().unwrap();
                    while let Some(page) = worker.next_page().unwrap() {
                        for rec in page.records() {
                            let k = *rec.key as usize;
                            let prev = rec.value.unwrap().fetch_add(1, Ordering::Relaxed);
                            assert_eq!(prev, (k as u64) * 10);
                            hits[k].fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        for (k, h) in hits.iter().enumerate() {
            assert_eq!(h.load(Ordering::Relaxed), 1, "key {k} missed or duplicated");
        }
    }

    #[test]
    fn scan_preserves_clamping_empty_ranges_and_canonical_page_ends() {
        use crate::log::{Allocation, LogConfig};
        let store = FasterKv::<u64, u64>::new(StoreConfig {
            index_buckets: 16,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        assert!(matches!(
            store.hlog().allocate(4096 - 64),
            Allocation::Ok(_)
        ));
        assert_eq!(store.hlog().new_page(0), NewPageResult::Opened);
        assert!(matches!(store.hlog().allocate(4096), Allocation::Ok(_)));
        assert_eq!(store.hlog().new_page(1), NewPageResult::Opened);
        assert!(matches!(store.hlog().allocate(24), Allocation::Ok(_)));
        let end = store.tail_address();
        store.shift_read_only_to(end);

        let mut scanner = store.scan(Address::new(0, 0), Address::MAX);
        assert_eq!(scanner.until(), end);
        for base in [Address::new(0, 64), Address::new(1, 0), Address::new(2, 0)] {
            let mut page = scanner.next_page().unwrap().unwrap();
            assert_eq!(page.base(), base);
            assert!(page.records().next().is_none());
        }
        assert!(scanner.next_page().unwrap().is_none());

        let mut page = store.scan(Address::new(1, 0), Address::new(2, 0));
        assert_eq!(
            page.next_page().unwrap().unwrap().base(),
            Address::new(1, 0)
        );
        assert!(page.next_page().unwrap().is_none());
        for begin in [end, Address::new(3, 0)] {
            assert!(store.scan(begin, end).next_page().unwrap().is_none());
        }
    }

    #[test]
    fn scan_page_iterator_stops_permanently_on_invalid_persisted_value() {
        use crate::log::LogConfig;
        use crate::types::bytes::{AtomicSpanByte, BytesUpsert, SpanByteKey};
        use crate::types::record::Record;
        use std::sync::atomic::AtomicU64;

        let store = FasterKv::<SpanByteKey, AtomicSpanByte>::new(StoreConfig {
            index_buckets: 16,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        });
        let rec1_addr;
        {
            let mut s = store.start_session();
            let mut op0 = BytesUpsert::<AtomicSpanByte>::new(b"k0", b"first");
            assert_eq!(s.upsert(&mut op0, 1), Status::Ok);
            rec1_addr = store.tail_address();
            let mut op1 = BytesUpsert::<AtomicSpanByte>::new(b"k1", b"second");
            assert_eq!(s.upsert(&mut op1, 2), Status::Ok);
            let mut op2 = BytesUpsert::<AtomicSpanByte>::new(b"k2", b"third");
            assert_eq!(s.upsert(&mut op2, 3), Status::Ok);
        }
        let end = store.tail_address();
        store.shift_read_only_to(end);

        // Set the `LOCKED` bit (bit 62) on record 1's `AtomicSpanByte::generation` word
        // while leaving `capacity` intact so `decode_raw_frame` finds a valid frame boundary
        // for record 2, yet `AtomicSpanByte::validate_persisted_ptr` rejects record 1.
        let rec1_ptr = store.hlog().get(rec1_addr);
        // SAFETY: `rec1_addr` is a published record on page 0; `Record::from_ptr` locates
        // its aligned `AtomicSpanByte` header whose first field is `generation: AtomicU64`.
        unsafe {
            let rec = Record::<SpanByteKey, AtomicSpanByte>::from_ptr(rec1_ptr);
            let gen_ptr = rec.value_ptr().cast::<AtomicU64>();
            (*gen_ptr).store(1u64 << 62, Ordering::Relaxed);
        }

        let mut scanner = store.scan(Address::new(0, 0), end);
        let mut page = scanner.next_page().unwrap().unwrap();
        {
            let mut iter = page.records();
            let first = iter.next().expect("valid prefix record 0 must be yielded");
            assert_eq!(first.key_bytes(), b"k0");
            assert!(
                iter.next().is_none(),
                "corrupt record 1 must terminate scan"
            );
            assert!(
                iter.next().is_none(),
                "subsequent next() must not skip past corrupt record 1 to record 2"
            );
        }
        assert_eq!(page.error(), Some(Status::Corruption));

        // Re-scanning the same page starts a fresh iterator that still yields the valid prefix
        // before stopping permanently at corrupt record 1.
        {
            let mut rescan = page.records();
            let first = rescan
                .next()
                .expect("rescanning same page must still yield valid prefix record 0");
            assert_eq!(first.key_bytes(), b"k0");
            assert!(rescan.next().is_none());
            assert!(rescan.next().is_none());
        }
        assert_eq!(page.error(), Some(Status::Corruption));
    }
}
