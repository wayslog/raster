//! Session routing across the hot store and cold data log.

use super::address::{Address, AtomicAddress};
use super::auto_compact::{AutoCompaction, AutoCompactionConfig};
use super::cold_store::{ColdStore, ColdStoreSession};
use super::epoch::MAX_SLOTS;
use super::guid::Guid;
use super::hlog::{FIRST_VALID_OFFSET, HybridLog};
use super::{
    DeleteContext, DeleteOptions, FasterKv, Key, KeyContext, ReadContext, RmwContext, Session,
    Status, UpsertContext, Value,
};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::mem::MaybeUninit;
use std::ops::ControlFlow;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{Arc, Mutex, RwLock};

#[path = "f2_checkpoint.rs"]
mod checkpoint;
#[path = "f2_compact.rs"]
mod compaction;

pub use checkpoint::F2Config;
pub use compaction::F2CompactionOptions;

/// Index chain-head bucket histograms for both layers of an `F2Kv` store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct F2IndexDistribution {
    pub hot: BTreeMap<usize, usize>,
    pub cold: BTreeMap<usize, usize>,
}

/// Per-log slow-path pin handle pairing a log's pin address with its slot's
/// single-thread `pinned` summary flag.
#[derive(Clone, Copy)]
pub(crate) struct DiskPin<'a> {
    address: &'a AtomicAddress,
    pinned: &'a AtomicBool,
}

/// Pins `pin` to `log.begin` if not already pinned. Returns `(pinned_begin, freshly_pinned)`.
#[cold]
#[inline(never)]
pub(crate) fn pin_log(pin: DiskPin<'_>, log: &HybridLog) -> (Address, bool) {
    let existing = pin.address.load();
    if existing != Address::MAX {
        return (existing, false);
    }
    let begin = log.begin.load();
    pin.address.store(begin);
    pin.pinned.store(true, Ordering::Relaxed);
    fence(Ordering::SeqCst);
    (begin, true)
}

#[repr(align(128))]
struct PinSlot {
    in_use: AtomicBool,
    /// Single-thread summary flag owned by the session holding this slot;
    /// avoids `RefCell` borrows and pin scans on the resident fast path.
    pinned: AtomicBool,
    hot: AtomicAddress,
    cold_data: AtomicAddress,
    cold_index: AtomicAddress,
}

impl PinSlot {
    fn new() -> Self {
        Self {
            in_use: AtomicBool::new(false),
            pinned: AtomicBool::new(false),
            hot: AtomicAddress::new(Address::MAX),
            cold_data: AtomicAddress::new(Address::MAX),
            cold_index: AtomicAddress::new(Address::MAX),
        }
    }

    fn hot_pin(&self) -> DiskPin<'_> {
        DiskPin {
            address: &self.hot,
            pinned: &self.pinned,
        }
    }

    fn cold_data_pin(&self) -> DiskPin<'_> {
        DiskPin {
            address: &self.cold_data,
            pinned: &self.pinned,
        }
    }

    fn cold_index_pin(&self) -> DiskPin<'_> {
        DiskPin {
            address: &self.cold_index,
            pinned: &self.pinned,
        }
    }
}

pub(super) struct ReclaimTracker {
    slots: Box<[PinSlot]>,
    deferred_truncate: AtomicBool,
    truncate_state: Mutex<[Address; 3]>,
}

impl ReclaimTracker {
    fn new() -> Self {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        Self {
            slots: (0..MAX_SLOTS).map(|_| PinSlot::new()).collect(),
            deferred_truncate: AtomicBool::new(false),
            truncate_state: Mutex::new([start; 3]),
        }
    }

    fn reserve(&self) -> Option<usize> {
        self.slots.iter().position(|slot| {
            slot.in_use
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        })
    }

    fn slot(&self, index: usize) -> &PinSlot {
        &self.slots[index]
    }

    #[inline(always)]
    fn is_pinned(&self, index: usize) -> bool {
        self.slots[index].pinned.load(Ordering::Relaxed)
    }

    /// Clears any active pins on `index`. Returns `true` if a deferred
    /// truncation is pending and the caller should invoke `try_truncate_logs`.
    #[cold]
    #[inline(never)]
    fn clear_pins(&self, index: usize) -> bool {
        let slot = &self.slots[index];
        slot.hot.store(Address::MAX);
        slot.cold_data.store(Address::MAX);
        slot.cold_index.store(Address::MAX);
        slot.pinned.store(false, Ordering::Relaxed);
        fence(Ordering::SeqCst);
        self.deferred_truncate.load(Ordering::Acquire)
    }

    fn release(&self, index: usize) -> bool {
        let slot = &self.slots[index];
        slot.hot.store(Address::MAX);
        slot.cold_data.store(Address::MAX);
        slot.cold_index.store(Address::MAX);
        slot.pinned.store(false, Ordering::Relaxed);
        slot.in_use.store(false, Ordering::Release);
        fence(Ordering::SeqCst);
        self.deferred_truncate.load(Ordering::Acquire)
    }

    fn min_pins(&self) -> [Address; 3] {
        let mut mins = [Address::MAX; 3];
        for slot in self.slots.iter() {
            mins[0] = mins[0].min(slot.hot.load());
            mins[1] = mins[1].min(slot.cold_data.load());
            mins[2] = mins[2].min(slot.cold_index.load());
        }
        mins
    }
}

/// Shared core state of an `F2Kv` store, held in an `Arc` so store-owned
/// background compaction can hold a `Weak` reference without `Arc` cycles.
#[doc(hidden)]
pub struct F2KvCore<K: Key, V: Value> {
    pub(super) hot: FasterKv<K, V>,
    pub(super) cold: ColdStore<K, V>,
    pub(super) maintenance: Mutex<()>,
    pub(super) hot_cut: RwLock<()>,
    reclaim: ReclaimTracker,
    persistent: Option<checkpoint::Persistence>,
    hot_compaction: Option<AutoCompactionConfig>,
    cold_compaction: Option<AutoCompactionConfig>,
    hot_memory_only: bool,
    ready: bool,
    compaction_scheduled: AtomicBool,
    hot_budget: AtomicU64,
    cold_budget: AtomicU64,
}

pub struct F2Kv<K: Key, V: Value> {
    pub(super) inner: Arc<F2KvCore<K, V>>,
    pub(super) background: Mutex<Option<AutoCompaction>>,
}

impl<K: Key, V: Value> std::ops::Deref for F2Kv<K, V> {
    type Target = F2KvCore<K, V>;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<K: Key, V: Value> Drop for F2Kv<K, V> {
    fn drop(&mut self) {
        self.stop_background_compaction();
    }
}

impl<K: Key, V: Value> F2Kv<K, V> {
    /// Combines a hot store with a cold data store.
    ///
    /// Stops any standalone background compaction worker on `hot` so F2
    /// coordinates hot-to-cold migration and joint checkpoints exclusively.
    pub fn new(hot: FasterKv<K, V>, cold: ColdStore<K, V>) -> Self {
        hot.stop_background_compaction();
        let hot_budget = hot.maintenance.budget;
        Self {
            inner: Arc::new(F2KvCore {
                hot,
                cold,
                maintenance: Mutex::new(()),
                hot_cut: RwLock::new(()),
                reclaim: ReclaimTracker::new(),
                persistent: None,
                hot_compaction: None,
                cold_compaction: None,
                hot_memory_only: false,
                ready: true,
                compaction_scheduled: AtomicBool::new(false),
                hot_budget: AtomicU64::new(hot_budget),
                cold_budget: AtomicU64::new(0),
            }),
            background: Mutex::new(None),
        }
    }

    pub(super) fn start_background_compaction(&self) {
        let hot = self.inner.hot_compaction;
        let cold = self.inner.cold_compaction;
        if hot.is_none() && cold.is_none() {
            return;
        }
        let mut guard = self.background.lock().unwrap();
        if guard.is_some() {
            return;
        }
        let interval = hot
            .iter()
            .chain(cold.iter())
            .map(|config| config.check_interval)
            .min()
            .expect("at least one compaction policy");
        let weak = Arc::downgrade(&self.inner);
        let now = std::time::Instant::now();
        let mut hot_due = now;
        let mut cold_due = now;
        *guard = Some(AutoCompaction::spawn(interval, move || {
            let Some(core) = weak.upgrade() else {
                return;
            };
            let now = std::time::Instant::now();
            if let Some(config) = hot
                && now >= hot_due
            {
                core.auto_compact_layer(&config, true);
                hot_due = now + config.check_interval;
            }
            if let Some(config) = cold
                && now >= cold_due
            {
                core.auto_compact_layer(&config, false);
                cold_due = now + config.check_interval;
            }
        }));
    }

    /// Stops and joins any store-owned background compaction worker, dropping
    /// the mutex guard before blocking on `join()`.
    pub(super) fn stop_background_compaction(&self) -> bool {
        let worker = self.background.lock().unwrap().take();
        let was_running = worker.is_some();
        drop(worker);
        was_running
    }

    pub(crate) fn core_mut(&mut self) -> &mut F2KvCore<K, V> {
        self.stop_background_compaction();
        Arc::get_mut(&mut self.inner)
            .expect("exclusive F2KvCore after stopping background compaction")
    }

    /// Combined hot and cold data log size in bytes (matching C++ `F2Kv::Size`).
    pub fn log_size(&self) -> u64 {
        self.inner.log_size()
    }

    /// Hot log size in bytes between begin and tail.
    pub fn hot_log_size(&self) -> u64 {
        self.inner.hot_log_size()
    }

    /// Cold data log size in bytes between begin and tail.
    pub fn cold_log_size(&self) -> u64 {
        self.inner.cold_log_size()
    }

    /// Active sessions across the hot and cold stores (matching C++ `F2Kv::NumActiveSessions`).
    pub fn num_active_sessions(&self) -> usize {
        self.inner.num_active_sessions()
    }

    /// Number of asynchronous read I/Os currently in flight across the hot and cold stores.
    pub fn pending_ios(&self) -> usize {
        self.inner.pending_ios()
    }

    /// Bucket chain-head histograms for both hot and cold indexes (matching C++ `DumpDistribution`).
    pub fn index_distribution(&self) -> Result<F2IndexDistribution, Status> {
        self.inner.index_distribution()
    }

    /// Point-in-time structural and reclamation counters for the hot hash index.
    pub fn hot_index_stats(&self) -> Result<super::IndexStats, Status> {
        self.inner.hot.index_stats()
    }

    /// True if either the hot or cold layer has a configured size budget (`> 0`)
    /// and its current log size has reached or exceeded it.
    pub fn hlog_max_size_reached(&self) -> bool {
        self.inner.hlog_max_size_reached()
    }

    /// True while an automatic background F2 compaction cycle is in progress.
    pub fn auto_compaction_scheduled(&self) -> bool {
        self.inner.auto_compaction_scheduled()
    }

    /// Waits until any in-progress automatic background F2 compaction finishes.
    ///
    /// Callers holding an active `F2Session` with pending disk reads should use
    /// `F2Session::complete_pending_compactions()` to drain pending I/O while waiting.
    pub fn complete_pending_compactions(&self) {
        self.inner.complete_pending_compactions()
    }

    /// Read-only accessor for the underlying hot `FasterKv` store.
    ///
    /// Mutating the hot store directly bypasses F2 invariants (forced-tombstone
    /// deletes, cross-tier RMW promotion, hot-read-cache cold caching, and
    /// joint-checkpoint session tracking). Prefer [`F2Session`] for normal
    /// operations and use this accessor for inspection, scanning, or diagnostics.
    pub fn hot_store(&self) -> &FasterKv<K, V> {
        &self.inner.hot
    }

    /// Read-only accessor for the underlying [`ColdStore`].
    ///
    /// Mutating the cold store directly bypasses F2 routing, hot tombstone
    /// shadowing, hot read-cache invalidation, and joint-checkpoint coordination.
    /// Prefer [`F2Session`] for normal operations and use this accessor for
    /// inspection or diagnostics.
    pub fn cold_store(&self) -> &ColdStore<K, V> {
        &self.inner.cold
    }

    /// Starts an F2 user session; panics if unrecovered, not in REST, or slots exhausted.
    pub fn start_session(&self) -> F2Session<'_, K, V> {
        self.try_start_session()
            .expect("F2 sessions start only when ready in REST with available slots")
    }

    /// Starts an F2 user session with a caller-supplied GUID; panics if unrecovered,
    /// not in REST, slots exhausted, or `guid` is already active.
    pub fn start_session_with_guid(&self, guid: Guid) -> F2Session<'_, K, V> {
        self.try_start_session_with_guid(guid).expect(
            "F2 sessions start only when ready in REST with a unique GUID and available slots",
        )
    }

    pub fn try_start_session(&self) -> Option<F2Session<'_, K, V>> {
        self.inner.start_session_inner(Guid::new(), 0, true)
    }

    /// Starts an F2 user session with a caller-supplied GUID, returning `None` if
    /// unrecovered, not in REST, slots exhausted, or `guid` is already active.
    pub fn try_start_session_with_guid(&self, guid: Guid) -> Option<F2Session<'_, K, V>> {
        self.inner.start_session_inner(guid, 0, true)
    }

    /// Resumes a user session from the recovered checkpoint prefix.
    pub fn continue_session(&self, guid: Guid) -> Option<(F2Session<'_, K, V>, u64)> {
        self.inner.continue_session(guid)
    }
}

impl<K: Key, V: Value> F2KvCore<K, V> {
    pub(super) fn log_size(&self) -> u64 {
        self.hot_log_size() + self.cold_log_size()
    }

    pub(super) fn hot_log_size(&self) -> u64 {
        self.hot.log_size()
    }

    pub(super) fn cold_log_size(&self) -> u64 {
        self.cold.log_size()
    }

    pub(super) fn num_active_sessions(&self) -> usize {
        self.hot
            .num_active_sessions()
            .max(self.cold.num_active_sessions())
    }

    pub(super) fn pending_ios(&self) -> usize {
        self.hot.pending_ios() + self.cold.pending_ios()
    }

    pub(super) fn index_distribution(&self) -> Result<F2IndexDistribution, Status> {
        Ok(F2IndexDistribution {
            hot: self.hot.index_distribution()?,
            cold: self.cold.index_distribution()?,
        })
    }

    pub(super) fn hlog_max_size_reached(&self) -> bool {
        let hot_budget = self
            .hot_budget
            .load(Ordering::Relaxed)
            .max(self.hot_compaction.map_or(0, |c| c.log_size_budget));
        let cold_budget = self
            .cold_budget
            .load(Ordering::Relaxed)
            .max(self.cold_compaction.map_or(0, |c| c.log_size_budget));
        (hot_budget > 0 && self.hot_log_size() >= hot_budget)
            || (cold_budget > 0 && self.cold_log_size() >= cold_budget)
            || self.hot.hlog_max_size_reached()
    }

    pub(super) fn auto_compaction_scheduled(&self) -> bool {
        self.compaction_scheduled.load(Ordering::Acquire)
    }

    pub(super) fn complete_pending_compactions(&self) {
        while self.auto_compaction_scheduled() {
            std::thread::yield_now();
        }
    }

    pub(super) fn start_session_inner(
        &self,
        guid: Guid,
        serial: u64,
        user: bool,
    ) -> Option<F2Session<'_, K, V>> {
        if !self.ready {
            return None;
        }
        let pin_slot = if user {
            Some(self.reclaim.reserve()?)
        } else {
            None
        };
        let Some(mut hot) = Session::try_new(&self.hot.inner, guid, serial) else {
            if let Some(idx) = pin_slot {
                self.reclaim.release(idx);
            }
            return None;
        };
        hot.park_epoch();
        let Some(mut cold) = self.cold.try_start_session_with_guid(guid) else {
            if let Some(idx) = pin_slot {
                self.reclaim.release(idx);
            }
            return None;
        };
        if let Some(idx) = pin_slot {
            let slot = self.reclaim.slot(idx);
            hot.set_disk_pin(slot.hot_pin());
            cold.set_disk_pins(slot.cold_data_pin(), slot.cold_index_pin());
        }
        Some(F2Session {
            store: self,
            hot,
            cold,
            hot_cut: &self.hot_cut,
            pin_slot,
            in_complete_pending: false,
            history: self
                .persistent
                .as_ref()
                .filter(|_| user)
                .map(|p| &p.sessions),
            ready: Rc::default(),
        })
    }

    pub(super) fn try_truncate_logs(&self) {
        let mut last_truncated = self.reclaim.truncate_state.lock().unwrap();
        self.reclaim
            .deferred_truncate
            .store(true, Ordering::Release);
        fence(Ordering::SeqCst);
        let min_pins = self.reclaim.min_pins();
        let floor = self.checkpoint_floor();
        let logs = [
            &self.hot.hlog,
            &self.cold.data_store().hlog,
            self.cold.cold_index().log(),
        ];
        let mut all_caught_up = true;
        for (i, log) in logs.into_iter().enumerate() {
            let desired_before_flush = log.begin.load().min(floor[i]);
            let desired = desired_before_flush.min(log.flushed_until.load());
            let safe_target = desired.min(min_pins[i]);
            if safe_target > last_truncated[i] {
                log.truncate(safe_target, Box::new(|_| {}));
                last_truncated[i] = safe_target;
            }
            if safe_target < desired_before_flush {
                all_caught_up = false;
            }
        }
        if all_caught_up {
            self.reclaim
                .deferred_truncate
                .store(false, Ordering::Release);
        }
    }

    pub(super) fn continue_session(&self, guid: Guid) -> Option<(F2Session<'_, K, V>, u64)> {
        let mut history = self.persistent.as_ref()?.sessions.lock().unwrap();
        let serial = *history.resumable.get(&guid)?;
        let session = self.start_session_inner(guid, serial, true)?;
        history.resumable.remove(&guid);
        Some((session, serial))
    }
}

type Continuation<K, V> = Box<dyn FnOnce(&mut F2Session<'_, K, V>)>;

pub struct F2Session<'a, K: Key, V: Value> {
    store: &'a F2KvCore<K, V>,
    hot: Session<'a, K, V>,
    cold: ColdStoreSession<'a, K, V>,
    hot_cut: &'a RwLock<()>,
    pin_slot: Option<usize>,
    in_complete_pending: bool,
    history: Option<&'a Mutex<checkpoint::SessionHistory>>,
    ready: Rc<RefCell<Vec<Continuation<K, V>>>>,
}

#[derive(Clone, Copy)]
struct HotSnapshot {
    head: Address,
    begin: Address,
}

#[derive(Clone, Copy)]
struct HotReadSnapshot {
    /// Epoch-safe read-only boundary of the hot log, loaded BEFORE `expected`
    /// and BEFORE `hot.read_configured`. Any writer not yet visible to
    /// `raw_head` must allocate at `>= safe_read_only`, so `compact_hot`
    /// cannot migrate and GC it without advancing `hot.hlog.begin` past this
    /// boundary.
    safe_read_only: Address,
    /// Raw hot-index entry address (may be `Address::INVALID`, a hot-log
    /// address, or a read-cache address from a hash-tag collision), loaded
    /// AFTER `safe_read_only` and BEFORE `hot.read_configured`.
    expected: Address,
}

#[derive(Clone)]
struct ColdCacheRead<C, F> {
    ctx: Option<C>,
    words: Vec<MaybeUninit<u64>>,
    complete: F,
}

// SAFETY: The owned context supplies the complete key or all shallow-key
// operations, and its clone retains the key for deferred completion.
unsafe impl<K: Key, C: KeyContext<K>, F> KeyContext<K> for ColdCacheRead<C, F> {
    fn key(&self) -> &K {
        self.ctx.as_ref().expect("live cold cache read").key()
    }

    fn key_size(&self) -> u32 {
        self.ctx.as_ref().expect("live cold cache read").key_size()
    }

    fn key_hash(&self) -> u64 {
        self.ctx.as_ref().expect("live cold cache read").key_hash()
    }

    fn key_equals(&self, stored: &K) -> bool {
        self.ctx
            .as_ref()
            .expect("live cold cache read")
            .key_equals(stored)
    }

    unsafe fn write_key(&self, dst: *mut K) {
        // SAFETY: The caller supplies the unpublished key allocation.
        unsafe {
            self.ctx
                .as_ref()
                .expect("live cold cache read")
                .write_key(dst);
        }
    }
}

impl<K: Key, V: Value, C: ReadContext<K, V>, F: FnMut(C, Vec<MaybeUninit<u64>>, Status)>
    ReadContext<K, V> for ColdCacheRead<C, F>
{
    fn get(&mut self, _: &V) {
        unreachable!("cold reads supply the complete record allocation");
    }

    unsafe fn get_from_log(&mut self, value: *const V, atomic: bool) {
        // SAFETY: The caller protects the complete initialized value.
        unsafe {
            self.ctx
                .as_mut()
                .expect("live cold cache read")
                .get_from_log(value, atomic);
        }
        // SAFETY: The caller protects the complete initialized value.
        let len = unsafe { (*value).size() } as usize;
        self.words.resize(len.div_ceil(8), MaybeUninit::uninit());
        // SAFETY: The cold store only appends values. The complete immutable
        // allocation is readable during this callback and the buffers are disjoint.
        unsafe {
            std::ptr::copy_nonoverlapping(
                value.cast::<u8>(),
                self.words.as_mut_ptr().cast::<u8>(),
                len,
            );
        }
    }

    fn on_complete(&mut self, status: Status) {
        let ctx = self.ctx.take().expect("cold cache read completed once");
        (self.complete)(ctx, std::mem::take(&mut self.words), status);
    }
}

#[derive(Clone)]
struct ColdValueRead<C, F> {
    ctx: C,
    words: Vec<MaybeUninit<u64>>,
    complete: F,
}

// SAFETY: The owned context supplies the complete key or all shallow-key
// operations, and its clone retains the key for deferred completion.
unsafe impl<K: Key, C: KeyContext<K>, F> KeyContext<K> for ColdValueRead<C, F> {
    fn key(&self) -> &K {
        self.ctx.key()
    }

    fn key_size(&self) -> u32 {
        self.ctx.key_size()
    }

    fn key_hash(&self) -> u64 {
        self.ctx.key_hash()
    }

    fn key_equals(&self, stored: &K) -> bool {
        self.ctx.key_equals(stored)
    }

    unsafe fn write_key(&self, dst: *mut K) {
        // SAFETY: The caller supplies the unpublished key allocation.
        unsafe { self.ctx.write_key(dst) };
    }
}

impl<K: Key, V: Value, C: KeyContext<K>, F: FnMut(&mut C, Vec<MaybeUninit<u64>>, Status)>
    ReadContext<K, V> for ColdValueRead<C, F>
{
    fn get(&mut self, _: &V) {
        unreachable!("cold reads supply the complete record allocation");
    }

    unsafe fn get_from_log(&mut self, value: *const V, _: bool) {
        // SAFETY: The caller protects the complete initialized value.
        let len = unsafe { (*value).size() } as usize;
        self.words.resize(len.div_ceil(8), MaybeUninit::uninit());
        // SAFETY: The cold store only appends values. The complete immutable
        // allocation is readable during this callback and the buffers are disjoint.
        unsafe {
            std::ptr::copy_nonoverlapping(
                value.cast::<u8>(),
                self.words.as_mut_ptr().cast::<u8>(),
                len,
            );
        }
    }

    fn on_complete(&mut self, status: Status) {
        (self.complete)(&mut self.ctx, std::mem::take(&mut self.words), status);
    }
}

impl<K: Key, V: Value> F2Session<'_, K, V> {
    pub fn guid(&self) -> Guid {
        self.hot.guid()
    }

    pub fn serial(&self) -> u64 {
        self.hot.serial()
    }

    /// A hot tombstone completes the read without consulting the cold store.
    pub fn read<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        let cache_cold = self.hot.store().read_cache.is_some();
        let ready = self.ready.clone();
        let (snapshot, status) = self.with_hot(|hot| {
            let snapshot = cache_cold.then(|| {
                // `safe_read_only` must precede `raw_head`, and both must
                // precede `read_configured`, so no unpublished writer can
                // sneak past the ABA boundary before being observed.
                let safe_read_only = hot.store().hlog.safe_read_only.load();
                let expected = hot.raw_head(ctx.key_hash());
                HotReadSnapshot {
                    safe_read_only,
                    expected,
                }
            });
            let status =
                hot.read_configured::<true, false, _, _>(ctx, serial, move |ctx, status| {
                    if status != Status::NotFound {
                        ctx.on_complete(if status == Status::Aborted {
                            Status::NotFound
                        } else {
                            status
                        });
                        return;
                    }
                    let mut pending = ctx.clone();
                    ready.borrow_mut().push(Box::new(move |session| {
                        let status = match snapshot {
                            Some(snapshot) => {
                                session.read_cold_cached(&mut pending, serial, snapshot)
                            }
                            None => session.cold.read(&mut pending, serial),
                        };
                        if status != Status::Pending {
                            pending.on_complete(status);
                        }
                    }));
                });
            (snapshot, status)
        });
        let result = match status {
            Status::NotFound => match snapshot {
                Some(snapshot) => self.read_cold_cached(ctx, serial, snapshot),
                None => self.cold.read(ctx, serial),
            },
            Status::Aborted => Status::NotFound,
            status => status,
        };
        self.unpin_if_idle();
        result
    }

    fn read_cold_cached<C>(&mut self, ctx: &mut C, serial: u64, snapshot: HotReadSnapshot) -> Status
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        let ready = self.ready.clone();
        let mut read = ColdCacheRead {
            ctx: Some(ctx.clone()),
            words: Vec::new(),
            complete: move |mut pending: C, mut words: Vec<MaybeUninit<u64>>, status| {
                ready.borrow_mut().push(Box::new(move |session| {
                    if status == Status::Ok {
                        session.cache_cold_value(&pending, &mut words, snapshot);
                    }
                    pending.on_complete(status);
                }));
            },
        };
        let status = self.cold.read(&mut read, serial);
        if status != Status::Pending {
            let updated = read.ctx.take().expect("synchronous cold cache read");
            if status == Status::Ok {
                self.cache_cold_value(&updated, &mut read.words, snapshot);
            }
            *ctx = updated;
        }
        status
    }

    fn cache_cold_value<C: KeyContext<K>>(
        &mut self,
        ctx: &C,
        words: &mut [MaybeUninit<u64>],
        snapshot: HotReadSnapshot,
    ) {
        let _cut = self.hot_cut.read().unwrap();
        self.with_hot(|hot| {
            // SAFETY: A successful cold read copied a complete `V` into
            // 8-byte-aligned mutable storage (`as_mut_ptr()` preserves
            // interior-mutability provenance for `V` with `UnsafeCell`) that
            // stays live for this call.
            unsafe {
                hot.store().insert_cold_cached(
                    ctx,
                    words.as_mut_ptr().cast::<V>(),
                    snapshot.expected,
                    snapshot.safe_read_only,
                );
            }
        });
    }

    pub fn upsert<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        self.with_hot(|hot| hot.upsert(ctx, serial))
    }

    pub fn delete<C>(&mut self, ctx: &C, serial: u64) -> Status
    where
        C: DeleteContext<K> + Clone + 'static,
    {
        self.with_hot(|hot| {
            hot.delete_with_options(
                ctx,
                serial,
                DeleteOptions {
                    force_tombstone: true,
                },
            )
        })
    }

    /// Updates the hot value, or reads the cold value and conditionally
    /// publishes an updated copy in the hot log.
    pub fn rmw<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        loop {
            let ready = self.ready.clone();
            let (expected, status) = self.with_hot(|hot| {
                let expected = HotSnapshot {
                    begin: hot.store().hlog.begin.load(),
                    head: hot.rmw_head(ctx.key_hash()),
                };
                let status =
                    hot.rmw_configured::<false, true, _, _>(ctx, serial, move |ctx, status| {
                        if !matches!(status, Status::NotFound | Status::Aborted) {
                            ctx.on_complete(status);
                            return;
                        }
                        let mut pending = ctx.clone();
                        ready.borrow_mut().push(Box::new(move |session| {
                            let result =
                                session.finish_hot_rmw(&mut pending, serial, expected, status);
                            session.complete_routed_rmw(&mut pending, serial, result);
                        }));
                    });
                (expected, status)
            });
            if let ControlFlow::Break(status) = self.finish_hot_rmw(ctx, serial, expected, status) {
                self.unpin_if_idle();
                return status;
            }
        }
    }

    fn finish_hot_rmw<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        expected: HotSnapshot,
        status: Status,
    ) -> ControlFlow<Status>
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        match status {
            Status::Aborted => return self.publish_rmw(ctx, expected, None),
            Status::NotFound => {}
            status => return ControlFlow::Break(status),
        }
        let ready = self.ready.clone();
        let mut read = ColdValueRead {
            ctx: ctx.clone(),
            words: Vec::new(),
            complete: move |ctx: &mut C, mut words: Vec<MaybeUninit<u64>>, status| {
                let mut pending = ctx.clone();
                ready.borrow_mut().push(Box::new(move |session| {
                    let result =
                        session.finish_cold_rmw(&mut pending, expected, status, &mut words);
                    session.complete_routed_rmw(&mut pending, serial, result);
                }));
            },
        };
        let status = self.cold.read(&mut read, serial);
        self.finish_cold_rmw(ctx, expected, status, &mut read.words)
    }

    fn finish_cold_rmw<C: RmwContext<K, V>>(
        &mut self,
        ctx: &mut C,
        expected: HotSnapshot,
        status: Status,
        words: &mut [MaybeUninit<u64>],
    ) -> ControlFlow<Status> {
        match status {
            Status::Ok => {
                // SAFETY: A successful cold read copied a complete V into
                // 8-byte-aligned mutable storage (`as_mut_ptr()` preserves
                // provenance for `V` with `UnsafeCell`) that lives through the append.
                let value = unsafe { &*words.as_mut_ptr().cast::<V>() };
                self.publish_rmw(ctx, expected, Some(value))
            }
            Status::NotFound => self.publish_rmw(ctx, expected, None),
            status => ControlFlow::Break(status),
        }
    }

    fn publish_rmw<C: RmwContext<K, V>>(
        &mut self,
        ctx: &mut C,
        expected: HotSnapshot,
        source: Option<&V>,
    ) -> ControlFlow<Status> {
        let _cut = self.hot_cut.read().unwrap();
        let status = self.with_hot(|hot| {
            if hot.store().hlog.begin.load() != expected.begin {
                return Status::Aborted;
            }
            hot.insert_rmw_if_head(ctx, expected.head, source)
        });
        match status {
            Status::Aborted => ControlFlow::Continue(()),
            status => ControlFlow::Break(status),
        }
    }

    fn complete_routed_rmw<C>(&mut self, ctx: &mut C, serial: u64, result: ControlFlow<Status>)
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        let status = match result {
            ControlFlow::Break(status) => status,
            ControlFlow::Continue(()) => {
                let latest_serial = self.hot.serial();
                let status = self.rmw(ctx, serial);
                self.hot.set_serial(latest_serial);
                status
            }
        };
        if status != Status::Pending {
            ctx.on_complete(status);
        }
    }

    fn with_hot<T>(&mut self, operation: impl FnOnce(&mut Session<'_, K, V>) -> T) -> T {
        let _guard = self.hot.epoch_scope();
        operation(&mut self.hot)
    }

    pub fn refresh(&mut self) {
        self.with_hot(|hot| hot.refresh());
        self.cold.refresh();
    }

    fn has_pending(&self) -> bool {
        self.hot.pending_count() != 0 || self.cold.has_pending() || !self.ready.borrow().is_empty()
    }

    #[inline(always)]
    fn unpin_if_idle(&mut self) {
        if let Some(idx) = self.pin_slot
            && self.store.reclaim.is_pinned(idx)
        {
            self.unpin_if_idle_slow(idx);
        }
    }

    #[cold]
    #[inline(never)]
    fn unpin_if_idle_slow(&mut self, idx: usize) {
        if !self.in_complete_pending && !self.has_pending() && self.store.reclaim.clear_pins(idx) {
            self.store.try_truncate_logs();
        }
    }

    pub fn complete_pending(&mut self, wait: bool) -> bool {
        self.in_complete_pending = true;
        let done = loop {
            let hot_done = self.with_hot(|hot| hot.complete_pending(false));
            let ready = std::mem::take(&mut *self.ready.borrow_mut());
            for resume in ready {
                resume(self);
            }
            let cold_done = self.cold.complete_pending(false);
            if !self.ready.borrow().is_empty() {
                let ready = std::mem::take(&mut *self.ready.borrow_mut());
                for resume in ready {
                    resume(self);
                }
                continue;
            }
            if hot_done
                && self.hot.pending_count() == 0
                && cold_done
                && self.ready.borrow().is_empty()
            {
                break true;
            }
            if !wait {
                break false;
            }
            std::thread::yield_now();
        };
        self.in_complete_pending = false;
        if done {
            self.unpin_if_idle();
        }
        done
    }

    /// Drives pending operations while an automatic background F2 compaction is running.
    pub fn complete_pending_compactions(&mut self) {
        while self.store.auto_compaction_scheduled() {
            self.complete_pending(false);
            std::thread::yield_now();
        }
    }
}

impl<K: Key, V: Value> Drop for F2Session<'_, K, V> {
    fn drop(&mut self) {
        struct PinReleaseGuard<'s, 'a, K: Key, V: Value>(&'s mut F2Session<'a, K, V>);
        impl<K: Key, V: Value> Drop for PinReleaseGuard<'_, '_, K, V> {
            fn drop(&mut self) {
                if let Some(idx) = self.0.pin_slot.take()
                    && self.0.store.reclaim.release(idx)
                {
                    self.0.store.try_truncate_logs();
                }
            }
        }
        let guard = PinReleaseGuard(self);
        guard.0.complete_pending(true);
        guard.0.unpin_if_idle();
        if let Some(history) = guard.0.history {
            history
                .lock()
                .unwrap()
                .record(guard.0.guid(), guard.0.serial());
        }
    }
}
