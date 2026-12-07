//! Session routing across the hot store and cold data log.

use super::address::{Address, AtomicAddress};
use super::auto_compact::{AutoCompaction, AutoCompactionConfig};
use super::cold_store::{ColdStore, ColdStoreSession};
use super::guid::Guid;
use super::hlog::{FIRST_VALID_OFFSET, HybridLog};
use super::record::AlignedUninitBlock;
use super::session::PendingNotifier;
use super::state::Phase;
use super::store::{OpMode, Outcome, RefreshCallback};
use super::{
    DeleteContext, DeleteOptions, FasterKv, Key, KeyContext, ReadContext, RmwContext, Session,
    Status, UpsertContext, Value,
};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

#[path = "f2_checkpoint.rs"]
mod checkpoint;
#[path = "f2_compact.rs"]
mod compaction;

pub use checkpoint::{
    DEFAULT_LAZY_COMPACTION_WAIT, DEFAULT_MAX_COMPLETED_SESSIONS, F2CheckpointPhase, F2Config,
};
pub use compaction::F2CompactionOptions;

/// Index chain-head bucket histograms for both layers of an `F2Kv` store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct F2IndexDistribution {
    pub hot: BTreeMap<usize, usize>,
    pub cold: BTreeMap<usize, usize>,
}

/// Epoch diagnostics across all three underlying `F2Kv` stores.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct F2EpochDiagnostics {
    pub hot: super::epoch::EpochDiagnostics,
    pub cold_data: super::epoch::EpochDiagnostics,
    pub cold_index: super::epoch::EpochDiagnostics,
}

/// A paused F2 user session detached from hot/cold epoch tables, `ReclaimTracker`,
/// and joint-checkpoint barriers.
///
/// While paused, this handle consumes zero slots and cannot stall `checkpoint_async`
/// or log reclamation. Its `(guid, serial)` was already recorded into `SessionHistory`
/// upon [`F2Session::pause`], so dropping a `PausedF2Session` without resuming
/// loses no session history and never overwrites a newer session of the same `Guid`.
pub struct PausedF2Session<'a, K: Key, V: Value> {
    store: &'a F2KvCore<K, V>,
    guid: Guid,
    serial: u64,
}

impl<K: Key, V: Value> std::fmt::Debug for PausedF2Session<'_, K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PausedF2Session")
            .field("guid", &self.guid)
            .field("serial", &self.serial)
            .finish()
    }
}

impl<'a, K: Key, V: Value> PausedF2Session<'a, K, V> {
    pub fn guid(&self) -> Guid {
        self.guid
    }

    pub fn serial(&self) -> u64 {
        self.serial
    }

    /// Attempts to resume immediately without waiting.
    pub fn resume(self) -> Result<F2Session<'a, K, V>, (Self, Status)> {
        self.resume_timeout(std::time::Duration::ZERO)
    }

    /// Attempts to resume, waiting up to `timeout` for any in-flight F2
    /// checkpoint or full session slots to clear.
    pub fn resume_timeout(
        self,
        timeout: std::time::Duration,
    ) -> Result<F2Session<'a, K, V>, (Self, Status)> {
        match self
            .store
            .start_session_timeout(self.guid, self.serial, timeout)
        {
            Ok(session) => Ok(session),
            Err(status) => Err((self, status)),
        }
    }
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
    fn new(capacity: usize) -> Self {
        let start = Address::new(0, FIRST_VALID_OFFSET);
        Self {
            slots: (0..capacity.max(1)).map(|_| PinSlot::new()).collect(),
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
/// background compaction and concurrent checkpoint workers can reference it
/// without `Arc` cycles.
pub(crate) struct F2KvCore<K: Key, V: Value> {
    pub(super) hot: FasterKv<K, V>,
    pub(super) cold: ColdStore<K, V>,
    pub(super) maintenance: Mutex<()>,
    pub(super) hot_cut: RwLock<()>,
    reclaim: ReclaimTracker,
    persistent: Option<checkpoint::Persistence>,
    checkpoint: checkpoint::F2CheckpointState,
    session_gate: RwLock<()>,
    active_user_guids: Mutex<HashSet<Guid>>,
    hot_compaction: Option<AutoCompactionConfig>,
    cold_compaction: Option<AutoCompactionConfig>,
    hot_memory_only: bool,
    ready: bool,
    compaction_scheduled: AtomicUsize,
    hot_budget: AtomicU64,
    cold_budget: AtomicU64,
    #[cfg(feature = "stats")]
    pub(super) maintenance_stats: super::stats::MaintenanceStatsCounters,
}

pub struct F2Kv<K: Key, V: Value> {
    pub(super) inner: Arc<F2KvCore<K, V>>,
    pub(super) background: Mutex<Option<AutoCompaction>>,
    pub(super) checkpoint_worker: Mutex<Option<JoinHandle<()>>>,
}

impl<K: Key, V: Value> Drop for F2Kv<K, V> {
    fn drop(&mut self) {
        self.stop_background_compaction();
        self.inner.checkpoint.abort_lazy_for_drop();
        if let Some(handle) = self
            .checkpoint_worker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = handle.join();
        }
    }
}

impl<K: Key, V: Value> F2Kv<K, V> {
    /// Combines a hot store with a cold data store.
    ///
    /// Stops any standalone background compaction worker on `hot` so F2
    /// coordinates hot-to-cold migration and joint checkpoints exclusively.
    pub fn new(hot: FasterKv<K, V>, cold: ColdStore<K, V>) -> Self {
        hot.stop_background_compaction();
        let hot_budget = hot.inner.maintenance.budget;
        let slot_capacity = hot
            .inner
            .epoch
            .user_slot_capacity()
            .min(cold.data_store().inner.epoch.user_slot_capacity())
            .min(cold.cold_index().epoch_user_capacity());
        Self {
            inner: Arc::new(F2KvCore {
                hot,
                cold,
                maintenance: Mutex::new(()),
                hot_cut: RwLock::new(()),
                reclaim: ReclaimTracker::new(slot_capacity),
                persistent: None,
                checkpoint: checkpoint::F2CheckpointState::default(),
                session_gate: RwLock::new(()),
                active_user_guids: Mutex::default(),
                hot_compaction: None,
                cold_compaction: None,
                hot_memory_only: false,
                ready: true,
                compaction_scheduled: AtomicUsize::new(0),
                hot_budget: AtomicU64::new(hot_budget),
                cold_budget: AtomicU64::new(0),
                #[cfg(feature = "stats")]
                maintenance_stats: super::stats::MaintenanceStatsCounters::default(),
            }),
            background: Mutex::new(None),
            checkpoint_worker: Mutex::new(None),
        }
    }

    pub(super) fn start_background_compaction(&self) {
        let hot = self.inner.hot_compaction;
        let cold = self.inner.cold_compaction;
        if hot.is_none() && cold.is_none() {
            return;
        }
        let mut guard = self.background.lock().unwrap_or_else(|e| e.into_inner());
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
        let worker = self
            .background
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let was_running = worker.is_some();
        drop(worker);
        was_running
    }

    pub(crate) fn core_mut(&mut self) -> &mut F2KvCore<K, V> {
        self.stop_background_compaction();
        // Let any acknowledged concurrent checkpoint finish cleanly without
        // waiting out the remaining lazy compaction window.
        self.inner.checkpoint.wake_lazy_for_core_mut();
        if let Some(handle) = self
            .checkpoint_worker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = handle.join();
        }
        self.inner.checkpoint.clear_core_mut_wake();
        Arc::get_mut(&mut self.inner)
            .expect("exclusive F2KvCore after stopping background compaction and checkpoint worker")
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

    /// Waits for all already-initiated read-only page flushes across both hot
    /// and cold stores to reach their backing devices.
    pub fn wait_for_flushes(&self) -> Result<(), Status> {
        self.inner.hot.wait_for_flushes()?;
        self.inner.cold.wait_for_flushes()
    }

    /// Bucket chain-head histograms for both hot and cold indexes (matching C++ `DumpDistribution`).
    pub fn index_distribution(&self) -> Result<F2IndexDistribution, Status> {
        self.inner.index_distribution()
    }

    /// Point-in-time structural and reclamation counters for the hot hash index.
    pub fn hot_index_stats(&self) -> Result<super::IndexStats, Status> {
        self.inner.hot.index_stats()
    }

    #[cfg(feature = "stats")]
    pub fn enable_stats_collection(&self) {
        self.inner.hot.enable_stats_collection();
        self.inner.cold.enable_stats_collection();
    }

    #[cfg(feature = "stats")]
    pub fn disable_stats_collection(&self) {
        self.inner.hot.disable_stats_collection();
        self.inner.cold.disable_stats_collection();
    }

    #[cfg(feature = "stats")]
    pub fn stats_collection_enabled(&self) -> bool {
        self.inner.hot.stats_collection_enabled()
    }

    /// Cumulative number of completed or un-resumed session serial entries
    /// evicted from `SessionHistory` due to `F2Config::max_completed_sessions`.
    /// Always available (independent of `--features stats` and not cleared by
    /// `reset_stats()`).
    pub fn session_history_evictions(&self) -> u64 {
        self.inner.persistent.as_ref().map_or(0, |p| {
            p.sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .evicted_count()
        })
    }

    #[cfg(feature = "stats")]
    pub fn stats(&self) -> super::stats::F2Stats {
        super::stats::F2Stats {
            hot: self.inner.hot.stats(),
            cold: self.inner.cold.stats(),
            maintenance: self.inner.maintenance_stats.snapshot(),
            session_history_evictions: self.session_history_evictions(),
        }
    }

    #[cfg(feature = "stats")]
    pub fn reset_stats(&self) {
        self.inner.hot.reset_stats();
        self.inner.cold.reset_stats();
        self.inner.maintenance_stats.reset();
    }

    #[cfg(feature = "stats")]
    pub fn print_stats(&self) {
        let _ = self.write_stats(&mut std::io::stderr().lock());
    }

    #[cfg(feature = "stats")]
    pub fn write_stats(&self, w: &mut (impl std::io::Write + ?Sized)) -> std::io::Result<()> {
        write!(w, "{}", self.stats())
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

    /// Installs or clears a callback invoked at the end of hot-tier [`Session::refresh`]
    /// (forwarding to [`FasterKv::set_refresh_callback`]).
    pub fn set_refresh_callback(&self, callback: Option<RefreshCallback>) {
        self.inner.hot.set_refresh_callback(callback);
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

    /// Non-panicking F2 user session admission waiting up to `timeout` for any
    /// in-flight `checkpoint_async` (including lazy compaction window) or full
    /// session slots to clear.
    pub fn try_start_session_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> Result<F2Session<'_, K, V>, Status> {
        self.inner.start_session_timeout(Guid::new(), 0, timeout)
    }

    /// Non-panicking F2 user session admission for an explicit `guid`, waiting up
    /// to `timeout` for transient checkpoints or full slots. Immediately returns
    /// `Err(Status::Aborted)` if the store is unrecovered or `guid` is already active.
    pub fn try_start_session_with_guid_timeout(
        &self,
        guid: Guid,
        timeout: std::time::Duration,
    ) -> Result<F2Session<'_, K, V>, Status> {
        self.inner.start_session_timeout(guid, 0, timeout)
    }

    /// Captures read-only epoch diagnostics across hot, cold data, and cold index stores.
    pub fn epoch_diagnostics(&self, min_lag: u64) -> F2EpochDiagnostics {
        F2EpochDiagnostics {
            hot: self.inner.hot.epoch_diagnostics(min_lag),
            cold_data: self.inner.cold.data_store().epoch_diagnostics(min_lag),
            cold_index: self.inner.cold.cold_index().epoch_diagnostics(min_lag),
        }
    }

    /// Returns user session GUIDs currently stalling an in-flight `checkpoint_async`
    /// (covering hot CPR barriers, cold CPR barriers, and pending `LogCallback`
    /// delivery). Returns empty when `checkpoint_phase() == F2CheckpointPhase::Rest`.
    pub fn checkpoint_pending_sessions(&self) -> Vec<Guid> {
        self.inner.checkpoint_pending_sessions()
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
        self.compaction_scheduled.load(Ordering::Acquire) > 0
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
        self.start_session_result(guid, serial, user).ok()
    }

    pub(super) fn start_session_timeout(
        &self,
        guid: Guid,
        serial: u64,
        timeout: std::time::Duration,
    ) -> Result<F2Session<'_, K, V>, Status> {
        let deadline = std::time::Instant::now().checked_add(timeout);
        loop {
            let seq = self.checkpoint.admission_seq();
            let err = match self.start_session_result(guid, serial, true) {
                Ok(session) => return Ok(session),
                Err(super::session::AdmitErr::Permanent(status)) => return Err(status),
                Err(super::session::AdmitErr::Busy) => Status::Aborted,
                Err(super::session::AdmitErr::SlotsFull) => Status::OutOfMemory,
            };
            let wait = match deadline {
                Some(dl) => {
                    let Some(rem) = dl.checked_duration_since(std::time::Instant::now()) else {
                        return Err(err);
                    };
                    if rem.is_zero() {
                        return Err(err);
                    }
                    rem.min(std::time::Duration::from_millis(5))
                }
                None => std::time::Duration::from_millis(5),
            };
            self.checkpoint.wait_admission_change(seq, wait);
        }
    }

    fn start_session_result(
        &self,
        guid: Guid,
        serial: u64,
        user: bool,
    ) -> Result<F2Session<'_, K, V>, super::session::AdmitErr> {
        if user {
            let _gate = self.session_gate.read().unwrap_or_else(|e| e.into_inner());
            if !self.ready {
                return Err(super::session::AdmitErr::Permanent(Status::Aborted));
            }
            if self.checkpoint.phase() != F2CheckpointPhase::Rest {
                return Err(super::session::AdmitErr::Busy);
            }
            if self
                .active_user_guids
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&guid)
            {
                return Err(super::session::AdmitErr::Permanent(Status::Aborted));
            }
            self.start_session_unlocked_result(guid, serial, true)
        } else {
            if !self.ready {
                return Err(super::session::AdmitErr::Permanent(Status::Aborted));
            }
            self.start_session_unlocked_result(guid, serial, false)
        }
    }

    fn start_session_unlocked(
        &self,
        guid: Guid,
        serial: u64,
        user: bool,
    ) -> Option<F2Session<'_, K, V>> {
        self.start_session_unlocked_result(guid, serial, user).ok()
    }

    fn start_session_unlocked_result(
        &self,
        guid: Guid,
        serial: u64,
        user: bool,
    ) -> Result<F2Session<'_, K, V>, super::session::AdmitErr> {
        let pin_slot = if user {
            let Some(idx) = self.reclaim.reserve() else {
                return Err(super::session::AdmitErr::SlotsFull);
            };
            Some(idx)
        } else {
            None
        };
        let mut hot = match Session::try_new_result(&self.hot.inner, guid, serial) {
            Ok(session) => session,
            Err(err) => {
                if let Some(idx) = pin_slot {
                    self.reclaim.release(idx);
                }
                return Err(err);
            }
        };
        hot.park_epoch();
        let mut cold = match self.cold.try_start_session_with_guid_result(guid) {
            Ok(session) => session,
            Err(err) => {
                if let Some(idx) = pin_slot {
                    self.reclaim.release(idx);
                }
                return Err(err);
            }
        };
        if let Some(idx) = pin_slot {
            let slot = self.reclaim.slot(idx);
            hot.set_disk_pin(slot.hot_pin());
            cold.set_disk_pins(slot.cold_data_pin(), slot.cold_index_pin());
        }
        let notifier = Arc::new(PendingNotifier::default());
        hot.set_notifier(notifier.clone());
        cold.set_notifier(notifier.clone());
        if user {
            self.active_user_guids
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(guid);
        }
        Ok(F2Session {
            store: self,
            guid,
            user,
            hot: Some(hot),
            cold: Some(cold),
            hot_cut: &self.hot_cut,
            pin_slot,
            in_complete_pending: false,
            history: self
                .persistent
                .as_ref()
                .filter(|_| user)
                .map(|p| &p.sessions),
            ready: Rc::default(),
            notifier,
        })
    }

    pub(super) fn try_truncate_logs(&self) {
        let mut last_truncated = self
            .reclaim
            .truncate_state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.reclaim
            .deferred_truncate
            .store(true, Ordering::Release);
        fence(Ordering::SeqCst);
        let min_pins = self.reclaim.min_pins();
        let floor = self.checkpoint_floor();
        let logs = [
            &self.hot.inner.hlog,
            &self.cold.data_store().inner.hlog,
            self.cold.cold_index().log(),
        ];
        let mut all_caught_up = true;
        for (i, log) in logs.into_iter().enumerate() {
            let desired_before_flush = log.begin.load().min(floor[i]);
            let desired = desired_before_flush.min(log.flushed_until());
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
        let _gate = self.session_gate.read().unwrap_or_else(|e| e.into_inner());
        if !self.ready || self.checkpoint.phase() != F2CheckpointPhase::Rest {
            return None;
        }
        let mut history = self
            .persistent
            .as_ref()?
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let serial = *history.resumable.get(&guid)?;
        let session = self.start_session_unlocked(guid, serial, true)?;
        history.resumable.remove(&guid);
        Some((session, serial))
    }
}

type Continuation<K, V> = Box<dyn FnOnce(&mut F2Session<'_, K, V>)>;

pub struct F2Session<'a, K: Key, V: Value> {
    store: &'a F2KvCore<K, V>,
    guid: Guid,
    user: bool,
    hot: Option<Session<'a, K, V>>,
    cold: Option<ColdStoreSession<'a, K, V>>,
    hot_cut: &'a RwLock<()>,
    pin_slot: Option<usize>,
    in_complete_pending: bool,
    history: Option<&'a Mutex<checkpoint::SessionHistory>>,
    ready: Rc<RefCell<Vec<Continuation<K, V>>>>,
    notifier: Arc<PendingNotifier>,
}

#[derive(Clone, Copy)]
struct HotSnapshot {
    head: Address,
    begin: Address,
}

enum AsyncRmwStep {
    AfterHot {
        expected: HotSnapshot,
        status: Status,
    },
    AfterCold {
        expected: HotSnapshot,
        cold_status: Status,
        words: Vec<AlignedUninitBlock>,
    },
    TryPublish {
        expected: HotSnapshot,
        words: Option<Vec<AlignedUninitBlock>>,
    },
    RestartHot,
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
    words: Vec<AlignedUninitBlock>,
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

    unsafe fn key_equals_ptr(&self, stored: *const K) -> bool {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        unsafe {
            self.ctx
                .as_ref()
                .expect("live cold cache read")
                .key_equals_ptr(stored)
        }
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

impl<K: Key, V: Value, C: ReadContext<K, V>, F: FnMut(C, Vec<AlignedUninitBlock>, Status)>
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
        let len = unsafe { V::size_ptr(value) } as usize;
        self.words = AlignedUninitBlock::alloc_bytes(len);
        if len > 0 {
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
    }

    fn on_complete(&mut self, status: Status) {
        let ctx = self.ctx.take().expect("cold cache read completed once");
        (self.complete)(ctx, std::mem::take(&mut self.words), status);
    }
}

#[derive(Clone)]
struct ColdValueRead<C, F> {
    ctx: C,
    words: Vec<AlignedUninitBlock>,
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

    unsafe fn key_equals_ptr(&self, stored: *const K) -> bool {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        unsafe { self.ctx.key_equals_ptr(stored) }
    }

    unsafe fn write_key(&self, dst: *mut K) {
        // SAFETY: The caller supplies the unpublished key allocation.
        unsafe { self.ctx.write_key(dst) };
    }
}

impl<K: Key, V: Value, C: KeyContext<K>, F: FnMut(&mut C, Vec<AlignedUninitBlock>, Status)>
    ReadContext<K, V> for ColdValueRead<C, F>
{
    fn get(&mut self, _: &V) {
        unreachable!("cold reads supply the complete record allocation");
    }

    unsafe fn get_from_log(&mut self, value: *const V, _: bool) {
        // SAFETY: The caller protects the complete initialized value.
        let len = unsafe { V::size_ptr(value) } as usize;
        self.words = AlignedUninitBlock::alloc_bytes(len);
        if len > 0 {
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
    }

    fn on_complete(&mut self, status: Status) {
        (self.complete)(&mut self.ctx, std::mem::take(&mut self.words), status);
    }
}

/// Releases a held old-side hot checkpoint lock unless ownership is transferred
/// into a `Session::pending` entry.
struct OldLockGuard<'a, K: Key, V: Value> {
    store: &'a super::store::FasterKvCore<K, V>,
    hot_slot_index: usize,
    hash: u64,
    armed: bool,
}

impl<'a, K: Key, V: Value> OldLockGuard<'a, K, V> {
    fn new(
        store: &'a super::store::FasterKvCore<K, V>,
        hot_slot_index: usize,
        hash: u64,
        armed: bool,
    ) -> Self {
        Self {
            store,
            hot_slot_index,
            hash,
            armed,
        }
    }

    fn is_armed(&self) -> bool {
        self.armed
    }

    fn disarm(&mut self) -> bool {
        std::mem::replace(&mut self.armed, false)
    }
}

impl<K: Key, V: Value> Drop for OldLockGuard<'_, K, V> {
    fn drop(&mut self) {
        if self.armed {
            // Re-enter epoch protection on the session's exclusively owned hot
            // slot if currently parked so `self.store.locks()` never dereferences
            // `*mut CheckpointLocks` outside epoch protection.
            let _epoch = self.store.epoch.ensure_slot_protected(self.hot_slot_index);
            if let Some(locks) = self.store.locks() {
                locks.unlock_old(self.hash);
            }
        }
    }
}

impl<'a, K: Key, V: Value> F2Session<'a, K, V> {
    #[inline(always)]
    pub(super) fn hot(&self) -> &Session<'a, K, V> {
        self.hot.as_ref().expect("live F2 session")
    }

    #[inline(always)]
    fn hot_mut(&mut self) -> &mut Session<'a, K, V> {
        self.hot.as_mut().expect("live F2 session")
    }

    #[inline(always)]
    pub(super) fn cold(&self) -> &ColdStoreSession<'a, K, V> {
        self.cold.as_ref().expect("live F2 session")
    }

    #[inline(always)]
    pub(super) fn cold_mut(&mut self) -> &mut ColdStoreSession<'a, K, V> {
        self.cold.as_mut().expect("live F2 session")
    }

    pub fn guid(&self) -> Guid {
        self.guid
    }

    pub fn serial(&self) -> u64 {
        self.hot().serial()
    }

    /// A hot tombstone completes the read without consulting the cold store.
    pub fn read<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        let cache_cold = self.hot().store().read_cache.is_some();
        let ready = self.ready.clone();
        let (snapshot, status) = self.with_hot(|hot| {
            let snapshot = cache_cold.then(|| {
                // `safe_read_only` must precede `raw_head`, and both must
                // precede `read_configured`, so no unpublished writer can
                // sneak past the ABA boundary before being observed.
                let safe_read_only = hot.store().hlog.safe_read_only();
                let expected = hot.raw_head(ctx.key_hash());
                HotReadSnapshot {
                    safe_read_only,
                    expected,
                }
            });
            let status =
                hot.read_configured::<true, true, _, _>(ctx, serial, move |ctx, status| {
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
                            None => session.cold_mut().read(&mut pending, serial),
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
                None => self.cold_mut().read(ctx, serial),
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
            complete: move |mut pending: C, mut words: Vec<AlignedUninitBlock>, status| {
                ready.borrow_mut().push(Box::new(move |session| {
                    if status == Status::Ok {
                        session.cache_cold_value(&pending, &mut words, snapshot);
                    }
                    pending.on_complete(status);
                }));
            },
        };
        let status = self.cold_mut().read(&mut read, serial);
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
        words: &mut [AlignedUninitBlock],
        snapshot: HotReadSnapshot,
    ) {
        if self.hot().growing() {
            return;
        }
        let _cut = self.hot_cut.read().unwrap_or_else(|e| e.into_inner());
        self.with_hot(|hot| {
            // SAFETY: A successful cold read copied a complete `V` into
            // 64-byte-aligned mutable storage (`as_mut_ptr()` preserves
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
    /// publishes an updated copy in the hot log while maintaining CPR version
    /// and lock invariants across concurrent F2 checkpoints.
    pub fn rmw<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let collect = self.hot().store().stats.enabled();
        #[cfg(feature = "stats")]
        let started = collect.then(std::time::Instant::now);
        #[cfg(feature = "stats")]
        let mut invalidations = 0u32;
        let prev_serial = self.hot().serial();
        loop {
            let ready = self.ready.clone();
            let (begin, head, status) = self.with_hot(|hot| {
                hot.rmw_routed(
                    ctx,
                    serial,
                    #[cfg(feature = "stats")]
                    collect,
                    #[cfg(feature = "stats")]
                    &mut invalidations,
                    move |entry_id, begin, head, ctx, status| {
                        let mut pending = ctx.clone();
                        let expected = HotSnapshot { begin, head };
                        ready.borrow_mut().push(Box::new(move |session| {
                            session.continue_routed_rmw_after_hot(
                                entry_id,
                                &mut pending,
                                serial,
                                expected,
                                status,
                            );
                        }));
                    },
                )
            });
            let expected = HotSnapshot { begin, head };
            match self.finish_hot_rmw_sync(
                ctx,
                serial,
                prev_serial,
                expected,
                status,
                #[cfg(feature = "stats")]
                collect,
                #[cfg(feature = "stats")]
                &mut invalidations,
            ) {
                ControlFlow::Break(status) => {
                    #[cfg(feature = "stats")]
                    if collect && status != Status::Pending {
                        self.hot().store().stats.record_sync(
                            super::stats::StatsOpKind::Rmw,
                            0,
                            invalidations,
                        );
                        if let Some(t) = started {
                            self.hot()
                                .store()
                                .stats
                                .latency
                                .record_us(t.elapsed().as_micros().min(u64::MAX as u128) as u64);
                        }
                    }
                    self.unpin_if_idle();
                    return status;
                }
                ControlFlow::Continue(()) => {
                    self.hot_mut().set_serial(prev_serial);
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_hot_rmw_sync<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        prev_serial: u64,
        expected: HotSnapshot,
        status: Status,
        #[cfg(feature = "stats")] collect: bool,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> ControlFlow<Status>
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        let hash = ctx.key_hash();
        match status {
            Status::Aborted => {
                let mut old_lock =
                    OldLockGuard::new(&self.store.hot.inner, self.hot().slot_index(), hash, false);
                return self.try_publish_rmw_sync(
                    ctx,
                    serial,
                    prev_serial,
                    expected,
                    None,
                    &mut old_lock,
                    #[cfg(feature = "stats")]
                    collect,
                    #[cfg(feature = "stats")]
                    invalidations,
                );
            }
            Status::NotFound => {}
            status => return ControlFlow::Break(status),
        }

        let locked = if self.hot().phase() == Phase::Prepare {
            match self.with_hot(|hot| hot.try_lock_old_for_routed(hash)) {
                Ok(locked) => locked,
                Err(()) => {
                    self.with_hot(|hot| hot.shift(prev_serial, serial));
                    return ControlFlow::Continue(());
                }
            }
        } else {
            false
        };
        let mut old_lock =
            OldLockGuard::new(&self.store.hot.inner, self.hot().slot_index(), hash, locked);

        let ready = self.ready.clone();
        let entry_id_cell = Rc::new(Cell::new(None::<u64>));
        let entry_id_cb = entry_id_cell.clone();
        let mut read = ColdValueRead {
            ctx: ctx.clone(),
            words: Vec::new(),
            complete: move |ctx: &mut C, words: Vec<AlignedUninitBlock>, status| {
                let mut pending = ctx.clone();
                let entry_id_cb = entry_id_cb.clone();
                ready.borrow_mut().push(Box::new(move |session| {
                    let entry_id = entry_id_cb.get().expect("parked routed RMW entry id");
                    session.continue_routed_rmw_after_cold(
                        entry_id,
                        &mut pending,
                        serial,
                        expected,
                        status,
                        words,
                    );
                }));
            },
        };
        let cold_status = self.cold_mut().read(&mut read, serial);
        let flow = match cold_status {
            Status::Pending => {
                let marked = old_lock.is_armed();
                let id = self.with_hot(|hot| {
                    hot.park_external(
                        hash,
                        marked,
                        #[cfg(feature = "stats")]
                        collect.then_some((super::stats::StatsOpKind::Rmw, *invalidations)),
                    )
                });
                old_lock.disarm();
                entry_id_cell.set(Some(id));
                ControlFlow::Break(Status::Pending)
            }
            Status::Ok => self.try_publish_rmw_sync(
                ctx,
                serial,
                prev_serial,
                expected,
                Some(read.words),
                &mut old_lock,
                #[cfg(feature = "stats")]
                collect,
                #[cfg(feature = "stats")]
                invalidations,
            ),
            Status::NotFound => self.try_publish_rmw_sync(
                ctx,
                serial,
                prev_serial,
                expected,
                None,
                &mut old_lock,
                #[cfg(feature = "stats")]
                collect,
                #[cfg(feature = "stats")]
                invalidations,
            ),
            other => ControlFlow::Break(other),
        };
        if old_lock.disarm() {
            self.with_hot(|hot| hot.unlock_old_for_routed(hash));
        }
        flow
    }

    #[allow(clippy::too_many_arguments)]
    fn try_publish_rmw_sync<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        prev_serial: u64,
        expected: HotSnapshot,
        mut words: Option<Vec<AlignedUninitBlock>>,
        old_lock: &mut OldLockGuard<'_, K, V>,
        #[cfg(feature = "stats")] collect: bool,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> ControlFlow<Status>
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        if !old_lock.is_armed() && self.hot().growing() {
            self.with_hot(|hot| hot.heavy_enter());
        }
        let mode = OpMode {
            holds_old: old_lock.is_armed(),
            ..self.hot().mode()
        };
        let outcome = {
            let _cut = self.hot_cut.read().unwrap_or_else(|e| e.into_inner());
            self.with_hot(|hot| {
                if hot.store().hlog.begin.load() != expected.begin {
                    return Outcome::Done(Status::Aborted);
                }
                let source = words
                    .as_mut()
                    .map(|w| w.as_mut_ptr().cast::<V>() as *const V);
                // SAFETY: A successful cold read copied a complete `V` into
                // 64-byte-aligned mutable storage (`as_mut_ptr()` preserves
                // provenance for `V` with `UnsafeCell` and inline tails) that
                // stays live through the append.
                unsafe {
                    hot.insert_rmw_if_head(
                        ctx,
                        mode,
                        expected.head,
                        source,
                        #[cfg(feature = "stats")]
                        invalidations,
                    )
                }
            })
        };
        // `_cut` is released before any shift, suspension, or retry.
        match outcome {
            Outcome::Done(Status::Aborted) => ControlFlow::Continue(()),
            Outcome::Done(status) => ControlFlow::Break(status),
            Outcome::Shift => {
                // Release any old-side lock before shifting versions.
                if old_lock.disarm() {
                    self.with_hot(|hot| hot.unlock_old_for_routed(ctx.key_hash()));
                }
                self.with_hot(|hot| hot.shift(prev_serial, serial));
                ControlFlow::Continue(())
            }
            Outcome::RetryLater { marked } => {
                let hash = ctx.key_hash();
                let marked = old_lock.is_armed() || marked;
                let id = self.with_hot(|hot| {
                    hot.park_external(
                        hash,
                        marked,
                        #[cfg(feature = "stats")]
                        collect.then_some((super::stats::StatsOpKind::Rmw, *invalidations)),
                    )
                });
                old_lock.disarm();
                self.schedule_publish_retry(id, ctx.clone(), serial, expected, words, marked);
                ControlFlow::Break(Status::Pending)
            }
            Outcome::Disk { .. } => unreachable!("insert_rmw_if_head never reads disk"),
        }
    }

    fn continue_routed_rmw_after_hot<C>(
        &mut self,
        entry_id: u64,
        ctx: &mut C,
        serial: u64,
        expected: HotSnapshot,
        status: Status,
    ) where
        C: RmwContext<K, V> + Clone + 'static,
    {
        self.drive_routed_rmw_async(
            entry_id,
            ctx,
            serial,
            AsyncRmwStep::AfterHot { expected, status },
        );
    }

    fn continue_routed_rmw_after_cold<C>(
        &mut self,
        entry_id: u64,
        ctx: &mut C,
        serial: u64,
        expected: HotSnapshot,
        cold_status: Status,
        words: Vec<AlignedUninitBlock>,
    ) where
        C: RmwContext<K, V> + Clone + 'static,
    {
        self.drive_routed_rmw_async(
            entry_id,
            ctx,
            serial,
            AsyncRmwStep::AfterCold {
                expected,
                cold_status,
                words,
            },
        );
    }

    fn try_publish_rmw_async<C>(
        &mut self,
        entry_id: u64,
        ctx: &mut C,
        serial: u64,
        expected: HotSnapshot,
        words: Option<Vec<AlignedUninitBlock>>,
    ) where
        C: RmwContext<K, V> + Clone + 'static,
    {
        self.drive_routed_rmw_async(
            entry_id,
            ctx,
            serial,
            AsyncRmwStep::TryPublish { expected, words },
        );
    }

    /// Iterative state machine for asynchronous cross-tier RMW promotion so
    /// repeated CAS aborts or CPR shifts never recurse across stack frames.
    fn drive_routed_rmw_async<C>(
        &mut self,
        entry_id: u64,
        ctx: &mut C,
        serial: u64,
        initial: AsyncRmwStep,
    ) where
        C: RmwContext<K, V> + Clone + 'static,
    {
        let mut next = Some(initial);
        while let Some(step) = next.take() {
            match step {
                AsyncRmwStep::AfterHot { expected, status } => match status {
                    Status::Aborted => {
                        next = Some(AsyncRmwStep::TryPublish {
                            expected,
                            words: None,
                        });
                    }
                    Status::NotFound => {
                        let hash = ctx.key_hash();
                        self.with_hot(|hot| hot.set_external_parked(entry_id, hash));
                        let ready = self.ready.clone();
                        let mut read = ColdValueRead {
                            ctx: ctx.clone(),
                            words: Vec::new(),
                            complete: move |ctx: &mut C, words: Vec<AlignedUninitBlock>, status| {
                                let mut pending = ctx.clone();
                                ready.borrow_mut().push(Box::new(move |session| {
                                    session.continue_routed_rmw_after_cold(
                                        entry_id,
                                        &mut pending,
                                        serial,
                                        expected,
                                        status,
                                        words,
                                    );
                                }));
                            },
                        };
                        let cold_status = self.cold_mut().read(&mut read, serial);
                        if cold_status != Status::Pending {
                            next = Some(AsyncRmwStep::AfterCold {
                                expected,
                                cold_status,
                                words: read.words,
                            });
                        }
                    }
                    other => {
                        self.with_hot(|hot| hot.finish_pending_entry(entry_id));
                        ctx.on_complete(other);
                    }
                },
                AsyncRmwStep::AfterCold {
                    expected,
                    cold_status,
                    words,
                } => match cold_status {
                    Status::Ok => {
                        next = Some(AsyncRmwStep::TryPublish {
                            expected,
                            words: Some(words),
                        });
                    }
                    Status::NotFound => {
                        next = Some(AsyncRmwStep::TryPublish {
                            expected,
                            words: None,
                        });
                    }
                    other => {
                        self.with_hot(|hot| hot.finish_pending_entry(entry_id));
                        ctx.on_complete(other);
                    }
                },
                AsyncRmwStep::TryPublish {
                    expected,
                    mut words,
                } => {
                    if self.hot().growing() {
                        self.schedule_publish_retry(
                            entry_id,
                            ctx.clone(),
                            serial,
                            expected,
                            words,
                            false,
                        );
                        return;
                    }
                    struct FinishEntryOnUnwind<'s, 'a, K: Key, V: Value> {
                        session: &'s mut F2Session<'a, K, V>,
                        entry_id: u64,
                        armed: bool,
                    }
                    impl<K: Key, V: Value> Drop for FinishEntryOnUnwind<'_, '_, K, V> {
                        fn drop(&mut self) {
                            if self.armed {
                                self.session
                                    .with_hot(|hot| hot.finish_pending_entry(self.entry_id));
                            }
                        }
                    }
                    let outcome = {
                        let mut guard = FinishEntryOnUnwind {
                            session: self,
                            entry_id,
                            armed: true,
                        };
                        let _cut = guard
                            .session
                            .hot_cut
                            .read()
                            .unwrap_or_else(|e| e.into_inner());
                        let outcome = guard.session.with_hot(|hot| {
                            if hot.store().hlog.begin.load() != expected.begin {
                                return Outcome::Done(Status::Aborted);
                            }
                            let mode = hot.entry_mode_by_id(entry_id);
                            let source = words
                                .as_mut()
                                .map(|w| w.as_mut_ptr().cast::<V>() as *const V);
                            #[cfg(feature = "stats")]
                            let mut inv = 0u32;
                            // SAFETY: A successful cold read copied a complete `V` into
                            // 64-byte-aligned mutable storage (`as_mut_ptr()` preserves
                            // provenance for `V` with `UnsafeCell` and inline tails) that
                            // stays live through the append.
                            let outcome = unsafe {
                                hot.insert_rmw_if_head(
                                    ctx,
                                    mode,
                                    expected.head,
                                    source,
                                    #[cfg(feature = "stats")]
                                    &mut inv,
                                )
                            };
                            #[cfg(feature = "stats")]
                            if inv != 0 {
                                hot.add_entry_invalidations(entry_id, inv);
                            }
                            outcome
                        });
                        guard.armed = false;
                        outcome
                    };
                    // `_cut` is released before any retry, shift, or hot restart.
                    match outcome {
                        Outcome::Done(Status::Aborted) => {
                            next = Some(AsyncRmwStep::RestartHot);
                        }
                        Outcome::Done(status) => {
                            self.with_hot(|hot| hot.finish_pending_entry(entry_id));
                            ctx.on_complete(status);
                        }
                        Outcome::RetryLater { marked } => {
                            self.schedule_publish_retry(
                                entry_id,
                                ctx.clone(),
                                serial,
                                expected,
                                words,
                                marked,
                            );
                        }
                        Outcome::Shift => {
                            // Guardrail 3: never overwrite a later operation's serial on
                            // `self.hot` when recovering an asynchronous pending entry.
                            self.with_hot(|hot| {
                                hot.refresh_until_next_version();
                                hot.reset_pending_version(entry_id);
                            });
                            next = Some(AsyncRmwStep::RestartHot);
                        }
                        Outcome::Disk { .. } => {
                            unreachable!("insert_rmw_if_head never reads disk")
                        }
                    }
                }
                AsyncRmwStep::RestartHot => {
                    let ready = self.ready.clone();
                    let (begin, head, outcome) = self.with_hot(|hot| {
                        hot.retry_hot_rmw_on_entry(
                            entry_id,
                            ctx,
                            move |id, begin, head, ctx, status| {
                                let mut pending = ctx.clone();
                                let expected = HotSnapshot { begin, head };
                                ready.borrow_mut().push(Box::new(move |session| {
                                    session.continue_routed_rmw_after_hot(
                                        id,
                                        &mut pending,
                                        serial,
                                        expected,
                                        status,
                                    );
                                }));
                            },
                        )
                    });
                    let expected = HotSnapshot { begin, head };
                    match outcome {
                        Outcome::Done(Status::Pending) => {}
                        Outcome::Done(status @ (Status::NotFound | Status::Aborted)) => {
                            next = Some(AsyncRmwStep::AfterHot { expected, status });
                        }
                        Outcome::Done(status) => {
                            self.with_hot(|hot| hot.finish_pending_entry(entry_id));
                            ctx.on_complete(status);
                        }
                        Outcome::Shift => {
                            self.with_hot(|hot| {
                                hot.refresh_until_next_version();
                                hot.reset_pending_version(entry_id);
                            });
                            next = Some(AsyncRmwStep::RestartHot);
                        }
                        Outcome::Disk { .. } | Outcome::RetryLater { .. } => {
                            unreachable!("retry_hot_rmw_on_entry handles pending outcomes")
                        }
                    }
                }
            }
        }
    }

    fn schedule_publish_retry<C>(
        &mut self,
        entry_id: u64,
        ctx: C,
        serial: u64,
        expected: HotSnapshot,
        words: Option<Vec<AlignedUninitBlock>>,
        marked: bool,
    ) where
        C: RmwContext<K, V> + Clone + 'static,
    {
        let hash = ctx.key_hash();
        let ready = self.ready.clone();
        let state = RefCell::new(Some((ctx, words)));
        self.with_hot(|hot| {
            hot.set_external_retry(
                entry_id,
                hash,
                marked,
                Box::new(move || {
                    if let Some((mut ctx, words)) = state.borrow_mut().take() {
                        ready.borrow_mut().push(Box::new(move |session| {
                            session
                                .try_publish_rmw_async(entry_id, &mut ctx, serial, expected, words);
                        }));
                    }
                }),
            );
        });
    }

    pub(super) fn with_hot<T>(&mut self, operation: impl FnOnce(&mut Session<'_, K, V>) -> T) -> T {
        let hot = self.hot.as_mut().expect("live F2 session");
        let _guard = hot.epoch_scope();
        operation(hot)
    }

    #[inline(always)]
    fn heavy_enter(&self) {
        if self.user {
            self.store.checkpoint.heavy_enter(self.guid);
        }
    }

    fn drain_ready(&mut self) -> bool {
        let ready = std::mem::take(&mut *self.ready.borrow_mut());
        let progressed = !ready.is_empty();
        if progressed {
            struct RestoreReady<K: Key, V: Value> {
                queue: Rc<RefCell<Vec<Continuation<K, V>>>>,
                remaining: std::vec::IntoIter<Continuation<K, V>>,
            }
            impl<K: Key, V: Value> Drop for RestoreReady<K, V> {
                fn drop(&mut self) {
                    if self.remaining.len() > 0 {
                        self.queue.borrow_mut().extend(&mut self.remaining);
                    }
                }
            }
            let mut cursor = RestoreReady {
                queue: self.ready.clone(),
                remaining: ready.into_iter(),
            };
            for resume in cursor.remaining.by_ref() {
                resume(self);
            }
        }
        progressed
    }

    pub fn refresh(&mut self) {
        self.with_hot(|hot| hot.refresh());
        self.cold_mut().refresh();
        self.heavy_enter();
    }

    fn has_pending(&self) -> bool {
        self.hot().pending_count() != 0
            || self.cold().has_pending()
            || !self.ready.borrow().is_empty()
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
        const MAX_SPIN_ITERS: u32 = 32;
        struct CompletePendingGuard<'s, 'a, K: Key, V: Value>(&'s mut F2Session<'a, K, V>);
        impl<K: Key, V: Value> Drop for CompletePendingGuard<'_, '_, K, V> {
            fn drop(&mut self) {
                self.0.in_complete_pending = false;
            }
        }
        self.in_complete_pending = true;
        let guard = CompletePendingGuard(self);
        let mut spins = 0u32;
        let done = loop {
            // Drain hot disk responses and hand off any parked routed RMWs to
            // `cold.read` BEFORE `hot.refresh_and_retry()` so `WaitPending`
            // never observes a transiently empty `hot.pending`.
            let hot_drained = guard.0.with_hot(|hot| hot.drain_responses());
            let ready1 = guard.0.drain_ready();
            let hot_pending_before = guard.0.hot().pending_count();
            let hot_done = guard.0.with_hot(|hot| hot.refresh_and_retry());
            let ready2 = guard.0.drain_ready();
            let cold_pending_before = guard.0.cold().has_pending();
            let cold_done = guard.0.cold_mut().complete_pending(false);
            let ready3 = guard.0.drain_ready();
            guard.0.heavy_enter();
            if hot_done
                && guard.0.hot().pending_count() == 0
                && cold_done
                && guard.0.ready.borrow().is_empty()
                && (!guard.0.user || !guard.0.store.checkpoint.is_pending_for(guard.0.guid))
            {
                break true;
            }
            if !wait {
                break false;
            }
            let progressed = hot_drained
                || ready1
                || ready2
                || ready3
                || guard.0.hot().pending_count() != hot_pending_before
                || guard.0.cold().has_pending() != cold_pending_before;
            if progressed {
                spins = 0;
            }
            if spins < MAX_SPIN_ITERS {
                spins += 1;
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        };
        drop(guard);
        if done {
            self.unpin_if_idle();
        }
        done
    }

    fn has_in_flight_disk_io(&self) -> bool {
        self.hot().has_in_flight_disk_io() || self.cold().has_in_flight_disk_io()
    }

    /// Non-busy-spin bounded wait for pending hot/cold operations and active
    /// joint checkpoints, releasing slow-path pins via `unpin_if_idle()` on completion.
    ///
    /// Returns `true` when all pending operations and checkpoint phases finish;
    /// returns `false` if `timeout` elapses first.
    pub fn complete_pending_wait(&mut self, timeout: Option<Duration>) -> bool {
        let deadline = timeout.and_then(|dur| Instant::now().checked_add(dur));
        loop {
            let before_seq = self.notifier.seq();
            if self.complete_pending(false) {
                return true;
            }
            if timeout == Some(Duration::ZERO) {
                return false;
            }
            let remaining = match deadline {
                Some(dl) => match dl.checked_duration_since(Instant::now()) {
                    Some(rem) if !rem.is_zero() => Some(rem),
                    _ => return false,
                },
                None => None,
            };
            if self.notifier.seq() != before_seq {
                continue;
            }
            if !self.ready.borrow().is_empty()
                || self.hot().has_retry()
                || self.cold().has_queued_ready_or_retry()
                || self.hot().growing()
            {
                std::thread::yield_now();
                continue;
            }
            let in_ckpt = self.hot().in_checkpoint()
                || self.cold().in_checkpoint()
                || (self.user && self.store.checkpoint.is_pending_for(self.guid));
            if in_ckpt {
                let step = remaining.map_or(Duration::from_millis(1), |r| {
                    r.min(Duration::from_millis(1))
                });
                self.notifier.wait_timeout(before_seq, Some(step));
            } else if self.has_in_flight_disk_io() {
                self.notifier.wait_timeout(before_seq, remaining);
            } else {
                std::thread::yield_now();
            }
        }
    }

    /// Returns a runtime-agnostic [`Future`] driving pending hot/cold
    /// operations to completion via [`std::task::Waker`] notifications from
    /// async device I/O callbacks.
    ///
    /// `F2Session` remains thread-pinned (`!Send`); use inside a single-threaded
    /// executor or Tokio `LocalSet`. Dropping the future before completion
    /// clears its registered waker cleanly.
    pub fn complete_pending_future(&mut self) -> F2CompletePendingFuture<'_, 'a, K, V> {
        F2CompletePendingFuture { session: self }
    }

    /// Drives pending operations while an automatic background F2 compaction is running.
    pub fn complete_pending_compactions(&mut self) {
        while self.store.auto_compaction_scheduled() {
            self.complete_pending(false);
            std::thread::yield_now();
        }
    }

    /// Detaches an idle user `F2Session` from hot/cold epoch slots,
    /// `ReclaimTracker`, and checkpoint barriers so it cannot wedge future
    /// `checkpoint_async` runs while idle in a connection pool.
    ///
    /// Returns `Err((self, Status::Pending))` if pending operations remain
    /// (call `complete_pending(true)` first). If a checkpoint is already active,
    /// completes participation and records `(guid, serial)` into `SessionHistory`
    /// before detaching.
    #[allow(clippy::result_large_err)]
    pub fn pause(self) -> Result<PausedF2Session<'a, K, V>, (Self, Status)> {
        if self.has_pending() {
            return Err((self, Status::Pending));
        }
        let store = self.store;
        let guid = self.guid;
        let serial = self.serial();
        drop(self);
        Ok(PausedF2Session {
            store,
            guid,
            serial,
        })
    }
}

impl<K: Key, V: Value> Drop for F2Session<'_, K, V> {
    fn drop(&mut self) {
        struct CleanupGuard<'s, 'a, K: Key, V: Value> {
            session: &'s mut F2Session<'a, K, V>,
            finished: bool,
        }
        impl<K: Key, V: Value> Drop for CleanupGuard<'_, '_, K, V> {
            fn drop(&mut self) {
                if !self.finished {
                    self.session.ready.borrow_mut().clear();
                }
                {
                    let _gate = self.session.user.then(|| {
                        self.session
                            .store
                            .session_gate
                            .read()
                            .unwrap_or_else(|e| e.into_inner())
                    });
                    if self.session.user {
                        self.session
                            .store
                            .active_user_guids
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(&self.session.guid);
                        if !self.finished {
                            // Mark this session abandoned under `session_gate.read()`
                            // before dropping `hot`/`cold` so no concurrent
                            // `checkpoint_async` can observe `guid` as active or
                            // re-add it to `pending_callbacks`.
                            self.session
                                .store
                                .checkpoint
                                .cancel_dropped_session_callback(self.session.guid);
                        }
                    }
                    self.session.hot.take();
                    self.session.cold.take();
                }
                if let Some(idx) = self.session.pin_slot.take()
                    && self.session.store.reclaim.release(idx)
                {
                    self.session.store.try_truncate_logs();
                }
                self.session.store.checkpoint.notify_admission_waiters();
            }
        }
        let mut guard = CleanupGuard {
            session: self,
            finished: false,
        };
        if std::thread::panicking() {
            // Abandon remaining user continuations and detach cleanly via
            // `CleanupGuard` without risking double-panic `SIGABRT` or deadlock.
            return;
        }
        if !guard.session.user {
            guard.session.complete_pending(true);
            guard.session.unpin_if_idle();
            guard.finished = true;
            return;
        }
        // User session: participate in any in-flight F2 checkpoint until the
        // session can detach cleanly under `session_gate.read()`.
        loop {
            guard.session.complete_pending(false);
            guard.session.refresh();
            let _gate = guard
                .session
                .store
                .session_gate
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let phase = guard.session.store.checkpoint.phase();
            let ready_to_exit = !guard.session.has_pending()
                && !guard.session.hot().in_checkpoint()
                && !guard.session.cold().in_checkpoint()
                && phase != F2CheckpointPhase::HotStoreCheckpoint
                && !guard
                    .session
                    .store
                    .checkpoint
                    .is_pending_for(guard.session.guid);
            if ready_to_exit {
                let serial = guard.session.serial();
                let guid = guard.session.guid;
                // Drop `hot` and `cold` while holding `session_gate.read()` so
                // no new `checkpoint_async` can capture this dying session's
                // epoch slots after we stop refreshing.
                guard.session.hot.take();
                guard.session.cold.take();
                if let Some(history) = guard.session.history {
                    history
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .record(guid, serial);
                }
                guard
                    .session
                    .store
                    .active_user_guids
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&guid);
                guard.finished = true;
                break;
            }
            drop(_gate);
            std::thread::yield_now();
        }
    }
}

/// Runtime-agnostic [`Future`] returned by [`F2Session::complete_pending_future`].
pub struct F2CompletePendingFuture<'s, 'a, K: Key, V: Value> {
    session: &'s mut F2Session<'a, K, V>,
}

impl<K: Key, V: Value> Future for F2CompletePendingFuture<'_, '_, K, V> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let session = &mut *self.session;
        session.notifier.register_waker(cx.waker());
        let before_seq = session.notifier.seq();
        if session.complete_pending(false) {
            session.notifier.clear_waker();
            return Poll::Ready(());
        }
        let in_ckpt = session.hot().in_checkpoint()
            || session.cold().in_checkpoint()
            || (session.user && session.store.checkpoint.is_pending_for(session.guid));
        if session.notifier.seq() != before_seq
            || !session.ready.borrow().is_empty()
            || session.hot().has_retry()
            || session.cold().has_queued_ready_or_retry()
            || session.hot().growing()
            || in_ckpt
            || !session.has_in_flight_disk_io()
        {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

impl<K: Key, V: Value> Drop for F2CompletePendingFuture<'_, '_, K, V> {
    fn drop(&mut self) {
        self.session.notifier.clear_waker();
    }
}
