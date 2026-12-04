//! Session execution context (FASTER `ExecutionContext`, `HandleSpecialPhases`).
//!
//! A session protects the epoch for its whole life and advances it with
//! `refresh`, which also walks the session through any checkpoint phases.
//! In REST, operations touch only session-owned fields. Operations that need
//! a record from the device, or must wait for the checkpoint state machine,
//! copy their context, return `Pending`, and finish in `complete_pending`.
use super::address::Address;
use super::checkpoint::SessionRecord;
use super::epoch::SlotId;
use super::f2::DiskPin;
use super::guid::Guid;
use super::kv::{DeleteContext, Key, ReadContext, RmwContext, UpsertContext, Value};
use super::options::{DeleteOptions, ReadOptions, RmwOptions};
use super::pending::{
    DiskRecord, PendingDelete, PendingExternal, PendingOp, PendingRead, PendingRmw,
    PendingRoutedHotRmw, PendingUpsert, Step,
};
use super::record::Layout;
use super::state::{Action, Phase, SystemState};
use super::store::{FasterKvCore, OpMode, Outcome, Status};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

type Response = (u64, io::Result<Vec<u8>>);

#[derive(Default)]
struct NotifyState {
    seq: u64,
    waker: Option<Waker>,
}

/// Cold-path completion notifier shared between a session (or F2 session trio)
/// and its asynchronous device I/O callbacks. Never touched on synchronous hits.
#[derive(Default)]
pub(crate) struct PendingNotifier {
    seq: AtomicU64,
    state: Mutex<NotifyState>,
    cvar: Condvar,
}

impl PendingNotifier {
    #[inline]
    pub(crate) fn seq(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// Signals that at least one asynchronous I/O response was enqueued.
    ///
    /// Drops the internal mutex strictly before calling `Waker::wake()` so an
    /// executor waker can never deadlock on `PendingNotifier`.
    pub(crate) fn notify(&self) {
        let waker = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.seq = guard.seq.wrapping_add(1);
            self.seq.store(guard.seq, Ordering::Release);
            let w = guard.waker.take();
            self.cvar.notify_all();
            w
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Registers `waker` to be woken on the next [`Self::notify`], dropping
    /// any replaced waker outside the lock.
    pub(crate) fn register_waker(&self, waker: &Waker) {
        let displaced = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.waker.as_ref().is_some_and(|w| w.will_wake(waker)) {
                None
            } else {
                guard.waker.replace(waker.clone())
            }
        };
        drop(displaced);
    }

    /// Clears any registered waker (e.g. on `Future::drop`), dropping it outside the lock.
    pub(crate) fn clear_waker(&self) {
        let displaced = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.waker.take()
        };
        drop(displaced);
    }

    /// Blocks until `seq != seen_seq` or `timeout` elapses (`None` waits unboundedly).
    pub(crate) fn wait_timeout(&self, seen_seq: u64, timeout: Option<Duration>) {
        if timeout == Some(Duration::ZERO) || self.seq() != seen_seq {
            return;
        }
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.seq != seen_seq {
            return;
        }
        match timeout {
            Some(dur) => {
                let _ = self
                    .cvar
                    .wait_timeout(guard, dur)
                    .unwrap_or_else(|e| e.into_inner());
            }
            None => {
                drop(self.cvar.wait(guard).unwrap_or_else(|e| e.into_inner()));
            }
        }
    }
}

struct PendingIoGuard(Arc<AtomicUsize>);

impl Drop for PendingIoGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Releases an acquired old-side checkpoint lock if constructing or inserting
/// a pending entry unwinds (e.g. a panicking `ctx.clone()`).
struct MarkedLockGuard<'a, K: Key, V: Value> {
    store: &'a FasterKvCore<K, V>,
    hash: u64,
    armed: bool,
}

impl<'a, K: Key, V: Value> MarkedLockGuard<'a, K, V> {
    #[inline]
    fn new(store: &'a FasterKvCore<K, V>, hash: u64, outcome: &Outcome) -> Self {
        let armed = matches!(
            outcome,
            Outcome::Disk { marked: true, .. } | Outcome::RetryLater { marked: true }
        );
        Self { store, hash, armed }
    }

    #[inline]
    fn disarm(self) {
        std::mem::forget(self);
    }
}

impl<K: Key, V: Value> Drop for MarkedLockGuard<'_, K, V> {
    #[cold]
    #[inline(never)]
    fn drop(&mut self) {
        if self.armed
            && let Some(locks) = self.store.locks()
        {
            locks.unlock_old(self.hash);
        }
    }
}

#[cfg(feature = "stats")]
pub(crate) enum EntryStats {
    Local {
        kind: super::stats::StatsOpKind,
        iops: u32,
        invalidations: u32,
        started: Instant,
    },
    External(std::rc::Rc<super::stats::ColdOpTracker>),
}

struct Entry<K, V> {
    op: Box<dyn PendingOp<K, V>>,
    /// Checkpoint version the request was issued in.
    version: u32,
    /// Holds the old-side checkpoint lock for its key.
    marked: bool,
    /// True while a device `read_async` callback is currently outstanding for this entry.
    awaiting_io: bool,
    address: Address,
    #[cfg(feature = "stats")]
    tracked: Option<EntryStats>,
}

pub struct Session<'a, K: Key, V: Value> {
    store: &'a FasterKvCore<K, V>,
    slot: Option<SlotId>,
    guid: Guid,
    serial: u64,
    phase: Phase,
    /// In REST and the store has no read cache: operations take the fully
    /// specialized fast path.
    plain: bool,
    version: u32,
    /// Serial at the switch to version v+1; persisted by the checkpoint.
    checkpoint_serial: u64,
    next_id: u64,
    pending: HashMap<u64, Entry<K, V>>,
    responses: Arc<Mutex<Vec<Response>>>,
    /// Pending operations to re-run after the next refresh.
    retry: Vec<u64>,
    /// Requests with smaller ids were issued before the current GC started.
    gc_barrier: u64,
    /// Generation of the state-machine run this session is following.
    generation: u16,
    /// Optional slow-path pin protecting log segments during pending disk reads.
    disk_pin: Option<DiskPin<'a>>,
    /// `(generation, version)` for which `persistence_callback` has already been
    /// invoked by this session, preventing duplicate delivery on re-entry/unwind.
    persistence_callback_done_for: Option<(u16, u32)>,
    /// `(generation, version)` for which this session registered in `Phase::Prepare`.
    registered_checkpoint: Option<(u16, u32)>,
    /// Generation for which this session already persisted its `SessionRecord`.
    session_persisted_generation: Option<u16>,
    /// Cold-path notifier woken by async device I/O callbacks.
    notifier: Arc<PendingNotifier>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdmitErr {
    /// Non-retryable: duplicate active GUID or `Action::Recover`.
    Permanent(Status),
    /// Transient: store is executing a non-Recover state-machine action.
    Busy,
    /// Transient: all user session slots are currently occupied.
    SlotsFull,
}

/// A paused single-store session detached from the store's epoch table and
/// phase barriers.
///
/// While paused, this handle consumes zero epoch slots and cannot stall
/// reclamation, checkpoints, GC, or index growth. Call [`Self::resume`] or
/// [`Self::resume_timeout`] to re-attach with the preserved `(guid, serial)`.
pub struct PausedSession<'a, K: Key, V: Value> {
    store: &'a FasterKvCore<K, V>,
    guid: Guid,
    serial: u64,
}

impl<K: Key, V: Value> std::fmt::Debug for PausedSession<'_, K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PausedSession")
            .field("guid", &self.guid)
            .field("serial", &self.serial)
            .finish()
    }
}

impl<'a, K: Key, V: Value> PausedSession<'a, K, V> {
    pub fn guid(&self) -> Guid {
        self.guid
    }

    pub fn serial(&self) -> u64 {
        self.serial
    }

    /// Attempts to resume immediately without waiting. Returns `Err((self, status))`
    /// if the store is busy, slots are full, or `guid` is already active.
    pub fn resume(self) -> Result<Session<'a, K, V>, (Self, Status)> {
        self.resume_timeout(std::time::Duration::ZERO)
    }

    /// Attempts to resume, waiting up to `timeout` for transient checkpoints,
    /// GC, index growth, or full session slots to clear.
    pub fn resume_timeout(
        self,
        timeout: std::time::Duration,
    ) -> Result<Session<'a, K, V>, (Self, Status)> {
        match Session::try_new_timeout(self.store, self.guid, self.serial, timeout) {
            Ok(session) => Ok(session),
            Err(status) => Err((self, status)),
        }
    }
}

impl<'a, K: Key, V: Value> Session<'a, K, V> {
    pub(crate) fn new(store: &'a FasterKvCore<K, V>, guid: Guid, serial: u64) -> Self {
        Self::try_new(store, guid, serial)
            .expect("sessions start only in REST with a unique GUID and available epoch slot")
    }

    /// Starts a session if the store is in REST and `guid` is not already active.
    /// The slot is protected before the state is checked, so an action that starts
    /// afterwards waits for this session like any other.
    pub(crate) fn try_new(store: &'a FasterKvCore<K, V>, guid: Guid, serial: u64) -> Option<Self> {
        Self::try_new_result(store, guid, serial).ok()
    }

    pub(crate) fn try_new_result(
        store: &'a FasterKvCore<K, V>,
        guid: Guid,
        serial: u64,
    ) -> Result<Self, AdmitErr> {
        let initial = store.state.load();
        if initial.phase != Phase::Rest || initial.action != Action::None {
            if initial.action == Action::Recover {
                return Err(AdmitErr::Permanent(Status::Aborted));
            }
            return Err(AdmitErr::Busy);
        }
        {
            if store
                .active_guids
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&guid)
            {
                return Err(AdmitErr::Permanent(Status::Aborted));
            }
        }
        let Some(slot) = store.epoch.reserve_with_guid(guid) else {
            return Err(AdmitErr::SlotsFull);
        };
        store.epoch.protect(&slot);
        // Pair with `AtomicSystemState::store/compare_exchange` (`SeqCst`) so any
        // action that starts after this slot is reserved sees `slot.session == true`.
        std::sync::atomic::fence(Ordering::SeqCst);
        let state = store.state.load();
        // Reject while any state-machine action is starting, running, or tearing down.
        if state.phase != Phase::Rest || state.action != Action::None {
            store.epoch.demote_to_helper(&slot);
            if store.state.load().phase != Phase::Rest {
                store.advance_abandoned_barriers(&slot);
            }
            store.epoch.release(slot);
            store.notify_admission_waiters();
            return Err(if state.action == Action::Recover {
                AdmitErr::Permanent(Status::Aborted)
            } else {
                AdmitErr::Busy
            });
        }
        store.epoch.protect_and_drain(&slot);
        if !store
            .active_guids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(guid)
        {
            store.epoch.demote_to_helper(&slot);
            if store.state.load().phase != Phase::Rest {
                store.advance_abandoned_barriers(&slot);
            }
            store.epoch.release(slot);
            store.notify_admission_waiters();
            return Err(AdmitErr::Permanent(Status::Aborted));
        }
        Ok(Self {
            store,
            slot: Some(slot),
            guid,
            serial,
            phase: Phase::Rest,
            plain: store.read_cache.is_none() && store.maintenance.budget == 0,
            version: state.version,
            checkpoint_serial: serial,
            next_id: 0,
            pending: HashMap::new(),
            responses: Arc::default(),
            retry: Vec::new(),
            gc_barrier: 0,
            generation: state.generation,
            disk_pin: None,
            persistence_callback_done_for: None,
            registered_checkpoint: None,
            session_persisted_generation: None,
            notifier: Arc::default(),
        })
    }

    pub(crate) fn try_new_timeout(
        store: &'a FasterKvCore<K, V>,
        guid: Guid,
        serial: u64,
        timeout: std::time::Duration,
    ) -> Result<Self, Status> {
        let deadline = std::time::Instant::now().checked_add(timeout);
        loop {
            let seq = *store
                .admission_wait
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let err = match Self::try_new_result(store, guid, serial) {
                Ok(session) => return Ok(session),
                Err(AdmitErr::Permanent(status)) => return Err(status),
                Err(AdmitErr::Busy) => Status::Aborted,
                Err(AdmitErr::SlotsFull) => Status::OutOfMemory,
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
            let guard = store
                .admission_wait
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if *guard == seq {
                let _ = store
                    .admission_wait
                    .1
                    .wait_timeout(guard, wait)
                    .unwrap_or_else(|e| e.into_inner());
            }
        }
    }

    /// Detaches an idle session from the store's epoch table and phase barriers
    /// so it cannot stall reclamation or future checkpoints while parked in a
    /// connection pool.
    ///
    /// Returns `Err((self, Status::Pending))` if the session still has pending
    /// operations (call `complete_pending(true)` first). If a checkpoint, GC, or
    /// index growth is already active, completes barrier participation before
    /// detaching.
    #[allow(clippy::result_large_err)]
    pub fn pause(self) -> Result<PausedSession<'a, K, V>, (Self, Status)> {
        if !self.pending.is_empty() || !self.retry.is_empty() {
            return Err((self, Status::Pending));
        }
        let store = self.store;
        let guid = self.guid;
        let serial = self.serial;
        // Cleanly finishes any in-flight barrier, releases epoch slot + GUID,
        // and wakes admission waiters.
        drop(self);
        Ok(PausedSession {
            store,
            guid,
            serial,
        })
    }

    pub(crate) fn set_disk_pin(&mut self, pin: DiskPin<'a>) {
        self.disk_pin = Some(pin);
    }

    pub(crate) fn set_notifier(&mut self, notifier: Arc<PendingNotifier>) {
        self.notifier = notifier;
    }

    pub(crate) fn has_in_flight_disk_io(&self) -> bool {
        self.pending.values().any(|e| e.awaiting_io)
    }

    pub(crate) fn has_retry(&self) -> bool {
        !self.retry.is_empty()
    }

    pub(crate) fn is_epoch_protected(&self) -> bool {
        self.store.epoch.is_protected(self.slot())
    }

    #[inline]
    fn pin_for_disk(&self, address: Address) -> bool {
        super::pending::pin_for_disk(self.disk_pin, &self.store.hlog, address)
    }

    #[inline(always)]
    pub(crate) fn slot(&self) -> &SlotId {
        self.slot.as_ref().expect("live session")
    }

    pub(crate) fn park_epoch(&self) {
        self.store.epoch.unprotect(self.slot());
    }

    pub(crate) fn epoch_scope(&self) -> super::epoch::EpochGuard<'a> {
        self.store.epoch.scoped_protection(self.slot())
    }

    pub fn guid(&self) -> Guid {
        self.guid
    }

    /// Serial number of the last operation issued by this session.
    pub fn serial(&self) -> u64 {
        self.serial
    }

    pub(crate) fn set_serial(&mut self, serial: u64) {
        self.serial = serial;
    }

    pub(crate) fn phase(&self) -> Phase {
        self.phase
    }

    pub(crate) fn in_checkpoint(&self) -> bool {
        let global = self.store.state.load();
        self.phase != Phase::Rest || global.phase != Phase::Rest || global.action != Action::None
    }

    /// Number of operations still waiting in `complete_pending`.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    #[inline(always)]
    pub(crate) fn mode(&self) -> OpMode {
        OpMode {
            phase: self.phase,
            plain: self.plain,
            version: self.version,
            holds_old: false,
        }
    }

    #[inline]
    pub fn read<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        self.read_configured::<false, false, C, _>(ctx, serial, C::on_complete)
    }

    pub fn read_with_options<C>(&mut self, ctx: &mut C, serial: u64, options: ReadOptions) -> Status
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        if options.abort_if_tombstone {
            self.read_configured::<true, false, C, _>(ctx, serial, C::on_complete)
        } else {
            self.read_configured::<false, false, C, _>(ctx, serial, C::on_complete)
        }
    }

    #[inline]
    pub(crate) fn read_configured<const ABORT: bool, const CHECK_TRUNCATIONS: bool, C, F>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        complete: F,
    ) -> Status
    where
        C: ReadContext<K, V> + Clone + 'static,
        F: FnMut(&mut C, Status) + 'static,
    {
        #[cfg(feature = "stats")]
        let collect = self.store.stats.enabled();
        #[cfg(feature = "stats")]
        let op_start = collect.then(Instant::now);
        if self.phase != Phase::Rest {
            self.heavy_enter();
        }
        // The checkpoint persists the serial of the last version-v operation.
        // If this operation shifts to v+1, the previous serial is restored
        // while the session switches versions.
        let previous = std::mem::replace(&mut self.serial, serial);
        let mut complete = complete;
        loop {
            let truncations = if CHECK_TRUNCATIONS {
                self.store.truncations.load(Ordering::Acquire)
            } else {
                0
            };
            match self.store.internal_read::<ABORT, C>(ctx, self.mode()) {
                Outcome::Done(Status::NotFound)
                    if CHECK_TRUNCATIONS
                        && self.store.truncations.load(Ordering::Acquire) != truncations =>
                {
                    continue;
                }
                Outcome::Done(status) => {
                    #[cfg(feature = "stats")]
                    if collect {
                        self.store
                            .stats
                            .record_sync(super::stats::StatsOpKind::Read, 0, 0);
                        if let Some(start) = op_start {
                            self.store
                                .stats
                                .latency
                                .record_us(start.elapsed().as_micros().min(u64::MAX as u128) as u64);
                        }
                    }
                    return status;
                }
                Outcome::Shift => self.shift(previous, serial),
                outcome => {
                    match self.suspend_read::<ABORT, CHECK_TRUNCATIONS, C, F>(
                        outcome,
                        ctx,
                        complete,
                        truncations,
                        #[cfg(feature = "stats")]
                        collect,
                    ) {
                        ControlFlow::Break(status) => return status,
                        ControlFlow::Continue(returned) => complete = returned,
                    }
                }
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn suspend_read<const ABORT: bool, const CHECK_TRUNCATIONS: bool, C, F>(
        &mut self,
        outcome: Outcome,
        ctx: &C,
        complete: F,
        truncations: u64,
        #[cfg(feature = "stats")] collect: bool,
    ) -> ControlFlow<Status, F>
    where
        C: ReadContext<K, V> + Clone + 'static,
        F: FnMut(&mut C, Status) + 'static,
    {
        let observed = match outcome {
            Outcome::Disk {
                address,
                observed,
                marked,
            } => {
                if !self.pin_for_disk(address) {
                    super::pending::unlock_discarded_old_lock(
                        self.store,
                        ctx.key_hash(),
                        marked,
                        self.mode(),
                    );
                    return ControlFlow::Continue(complete);
                }
                observed
            }
            _ => Address::default(),
        };
        let truncations = if CHECK_TRUNCATIONS {
            truncations
        } else {
            self.store.truncations.load(Ordering::Acquire)
        };
        let lock_guard = MarkedLockGuard::new(self.store, ctx.key_hash(), &outcome);
        let op = PendingRead::<C, F, ABORT> {
            ctx: ctx.clone(),
            complete,
            observed,
            cold_begin: None,
            truncations,
        };
        ControlFlow::Break(self.suspend_tracked(
            outcome,
            op,
            lock_guard,
            #[cfg(feature = "stats")]
            collect.then_some((super::stats::StatsOpKind::Read, 0)),
        ))
    }

    /// Reads a chain whose head was resolved by the cold index.
    /// Returns `ControlFlow::Continue(())` if `cold_data` compaction advanced
    /// `begin` before the slow-path pin took effect and the caller must retry
    /// from the cold index.
    pub(crate) fn read_cold<C>(
        &mut self,
        ctx: &mut C,
        entry: Address,
        begin: Address,
        #[cfg(feature = "stats")] tracker: Option<std::rc::Rc<super::stats::ColdOpTracker>>,
    ) -> ControlFlow<Status>
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        if entry != Address::INVALID
            && (!self.store.hlog.valid_record_boundary(entry) || entry >= self.store.hlog.tail())
        {
            return ControlFlow::Break(Status::Corruption);
        }
        if self.phase != Phase::Rest {
            self.heavy_enter();
        }
        loop {
            let outcome = self.store.read_from_entry::<true, false, C>(
                ctx,
                self.mode(),
                ctx.key_hash(),
                entry,
                entry,
                Some(begin),
            );
            match outcome {
                Outcome::Done(status) => return ControlFlow::Break(status),
                Outcome::Shift => {
                    let serial = self.serial;
                    self.shift(serial, serial);
                }
                Outcome::Disk {
                    address, marked, ..
                } => {
                    if let Some(pin) = self.disk_pin {
                        let (b_data, freshly_pinned) = super::f2::pin_log(pin, &self.store.hlog);
                        if (freshly_pinned
                            && (self.store.hlog.begin.load() != b_data || b_data != begin))
                            || entry < b_data
                            || address < b_data
                        {
                            super::pending::unlock_discarded_old_lock(
                                self.store,
                                ctx.key_hash(),
                                marked,
                                self.mode(),
                            );
                            return ControlFlow::Continue(());
                        }
                    }
                    #[cfg(feature = "stats")]
                    if let Some(ref tracker) = tracker {
                        tracker.mark_pending(&self.store.stats);
                    }
                    let lock_guard = MarkedLockGuard::new(self.store, ctx.key_hash(), &outcome);
                    let op = PendingRead::<C, _, false> {
                        ctx: ctx.clone(),
                        complete: C::on_complete,
                        observed: entry,
                        cold_begin: Some(begin),
                        truncations: self.store.truncations.load(Ordering::Acquire),
                    };
                    return ControlFlow::Break(self.suspend_with_entry_stats(
                        outcome,
                        op,
                        lock_guard,
                        #[cfg(feature = "stats")]
                        tracker.map(EntryStats::External),
                    ));
                }
                Outcome::RetryLater { .. } => {
                    #[cfg(feature = "stats")]
                    if let Some(ref tracker) = tracker {
                        tracker.mark_pending(&self.store.stats);
                    }
                    let lock_guard = MarkedLockGuard::new(self.store, ctx.key_hash(), &outcome);
                    let op = PendingRead::<C, _, false> {
                        ctx: ctx.clone(),
                        complete: C::on_complete,
                        observed: entry,
                        cold_begin: Some(begin),
                        truncations: self.store.truncations.load(Ordering::Acquire),
                    };
                    return ControlFlow::Break(self.suspend_with_entry_stats(
                        outcome,
                        op,
                        lock_guard,
                        #[cfg(feature = "stats")]
                        tracker.map(EntryStats::External),
                    ));
                }
            }
        }
    }

    pub(crate) fn append_cold_record<C: UpsertContext<K, V>>(
        &self,
        ctx: &mut C,
        previous: Address,
        tombstone: bool,
    ) -> Result<Address, Status> {
        self.store
            .append_upsert_record(self.slot(), ctx, previous, self.version, tombstone)
    }

    /// # Safety
    /// Any supplied `*const V` must be properly aligned and point to a complete,
    /// initialized `V` that stays live for the duration of this call.
    pub(crate) unsafe fn append_cold_rmw_record<C: RmwContext<K, V>>(
        &self,
        ctx: &mut C,
        previous: Address,
        source: Option<*const V>,
    ) -> Result<Address, Status> {
        // SAFETY: caller upholds source pointer validity.
        unsafe {
            self.store
                .append_rmw_record(self.slot(), ctx, previous, self.version, source)
        }
    }

    pub(crate) fn invalidate_cold_append(&self, address: Address) {
        // A read-only record may already be the source of a device write.
        // An unlinked copy there is ignored by chain-based compaction.
        if address >= self.store.hlog.read_only.load() {
            self.store.record(address).set_invalid();
        }
    }

    #[inline]
    pub fn upsert<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let collect = self.store.stats.enabled();
        #[cfg(feature = "stats")]
        let op_start = collect.then(Instant::now);
        #[cfg(feature = "stats")]
        let mut invalidations = 0u32;
        if !self.plain {
            self.heavy_enter();
            self.assist_compaction();
        }
        // The checkpoint persists the serial of the last version-v operation.
        // If this operation shifts to v+1, the previous serial is restored
        // while the session switches versions.
        let previous = std::mem::replace(&mut self.serial, serial);
        loop {
            match self.store.internal_upsert(
                self.slot(),
                ctx,
                self.mode(),
                #[cfg(feature = "stats")]
                &mut invalidations,
            ) {
                Outcome::Done(status) => {
                    #[cfg(feature = "stats")]
                    if collect {
                        self.store.stats.record_sync(
                            super::stats::StatsOpKind::Upsert,
                            0,
                            invalidations,
                        );
                        if let Some(start) = op_start {
                            self.store
                                .stats
                                .latency
                                .record_us(start.elapsed().as_micros().min(u64::MAX as u128) as u64);
                        }
                    }
                    return status;
                }
                Outcome::Shift => self.shift(previous, serial),
                outcome => {
                    let lock_guard = MarkedLockGuard::new(self.store, ctx.key_hash(), &outcome);
                    let op = PendingUpsert { ctx: ctx.clone() };
                    return self.suspend_tracked(
                        outcome,
                        op,
                        lock_guard,
                        #[cfg(feature = "stats")]
                        collect.then_some((super::stats::StatsOpKind::Upsert, invalidations)),
                    );
                }
            }
        }
    }

    #[inline(always)]
    pub fn rmw<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        self.rmw_configured::<true, false, C, _>(ctx, serial, C::on_complete)
    }

    pub fn rmw_with_options<C>(&mut self, ctx: &mut C, serial: u64, options: RmwOptions) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        if options.create_if_not_exists {
            self.rmw_configured::<true, false, C, _>(ctx, serial, C::on_complete)
        } else {
            self.rmw_configured::<false, false, C, _>(ctx, serial, C::on_complete)
        }
    }

    #[inline(always)]
    pub(crate) fn rmw_configured<const CREATE: bool, const ABORT: bool, C, F>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        complete: F,
    ) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
        F: FnMut(&mut C, Status) + 'static,
    {
        #[cfg(feature = "stats")]
        let collect = self.store.stats.enabled();
        #[cfg(feature = "stats")]
        let op_start = collect.then(Instant::now);
        #[cfg(feature = "stats")]
        let mut invalidations = 0u32;
        if !self.plain {
            self.heavy_enter();
            self.assist_compaction();
        }
        // The checkpoint persists the serial of the last version-v operation.
        // If this operation shifts to v+1, the previous serial is restored
        // while the session switches versions.
        let previous = std::mem::replace(&mut self.serial, serial);
        let mut complete = complete;
        loop {
            match self.store.internal_rmw::<CREATE, ABORT, C>(
                self.slot(),
                ctx,
                self.mode(),
                #[cfg(feature = "stats")]
                &mut invalidations,
            ) {
                Outcome::Done(status) => {
                    #[cfg(feature = "stats")]
                    if collect {
                        self.store.stats.record_sync(
                            super::stats::StatsOpKind::Rmw,
                            0,
                            invalidations,
                        );
                        if let Some(start) = op_start {
                            self.store
                                .stats
                                .latency
                                .record_us(start.elapsed().as_micros().min(u64::MAX as u128) as u64);
                        }
                    }
                    return status;
                }
                Outcome::Shift => self.shift(previous, serial),
                outcome => match self.suspend_rmw::<CREATE, ABORT, C, F>(
                    outcome,
                    ctx,
                    complete,
                    #[cfg(feature = "stats")]
                    collect,
                    #[cfg(feature = "stats")]
                    invalidations,
                ) {
                    ControlFlow::Break(status) => return status,
                    ControlFlow::Continue(returned) => complete = returned,
                },
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn suspend_rmw<const CREATE: bool, const ABORT: bool, C, F>(
        &mut self,
        outcome: Outcome,
        ctx: &C,
        complete: F,
        #[cfg(feature = "stats")] collect: bool,
        #[cfg(feature = "stats")] invalidations: u32,
    ) -> ControlFlow<Status, F>
    where
        C: RmwContext<K, V> + Clone + 'static,
        F: FnMut(&mut C, Status) + 'static,
    {
        let observed = match outcome {
            Outcome::Disk {
                address,
                observed,
                marked,
            } => {
                if !self.pin_for_disk(address) {
                    super::pending::unlock_discarded_old_lock(
                        self.store,
                        ctx.key_hash(),
                        marked,
                        self.mode(),
                    );
                    return ControlFlow::Continue(complete);
                }
                observed
            }
            _ => Address::default(),
        };
        let lock_guard = MarkedLockGuard::new(self.store, ctx.key_hash(), &outcome);
        let op = PendingRmw::<C, F, CREATE, ABORT> {
            ctx: ctx.clone(),
            complete,
            observed,
        };
        ControlFlow::Break(self.suspend_tracked(
            outcome,
            op,
            lock_guard,
            #[cfg(feature = "stats")]
            collect.then_some((super::stats::StatsOpKind::Rmw, invalidations)),
        ))
    }

    pub(crate) fn raw_head(&self, hash: u64) -> Address {
        self.store
            .index
            .find(hash)
            .map_or(Address::INVALID, |slot| slot.entry.address())
    }

    pub(crate) fn rmw_head(&self, hash: u64) -> Address {
        self.store
            .index
            .find(hash)
            .map_or(Address::INVALID, |slot| {
                self.store.skip_read_cache(slot.entry.address())
            })
    }

    /// # Safety
    /// Any supplied `*const V` must be properly aligned and point to a complete,
    /// initialized `V` that stays live for the duration of this call.
    pub(crate) unsafe fn insert_rmw_if_head<C: RmwContext<K, V>>(
        &self,
        ctx: &mut C,
        mode: OpMode,
        expected: Address,
        source: Option<*const V>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Outcome {
        // SAFETY: caller upholds source pointer validity.
        unsafe {
            self.store.insert_rmw_if_head(
                self.slot(),
                ctx,
                mode,
                expected,
                source,
                #[cfg(feature = "stats")]
                invalidations,
            )
        }
    }

    /// Hot-tier RMW probe for F2 routed RMWs (`CREATE = false, ABORT = true`).
    /// Returns `(begin, head, status)` where `(begin, head)` is the fresh hot
    /// snapshot observed right before the attempt. If the hot lookup goes
    /// pending and later resolves to `NotFound`/`Aborted`, the entry stays
    /// parked in `self.pending` (keeping its version and any old-side lock)
    /// while `on_fallback` receives `(entry_id, begin, head, ctx, status)`.
    pub(crate) fn rmw_routed<C, F>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        #[cfg(feature = "stats")] collect: bool,
        #[cfg(feature = "stats")] invalidations: &mut u32,
        on_fallback: F,
    ) -> (Address, Address, Status)
    where
        C: RmwContext<K, V> + Clone + 'static,
        F: FnMut(u64, Address, Address, &mut C, Status) + 'static,
    {
        if !self.plain {
            self.heavy_enter();
            self.assist_compaction();
        }
        let previous = std::mem::replace(&mut self.serial, serial);
        let hash = ctx.key_hash();
        loop {
            let begin = self.store.hlog.begin.load();
            let head = self.rmw_head(hash);
            match self.store.internal_rmw::<false, true, C>(
                self.slot(),
                ctx,
                self.mode(),
                #[cfg(feature = "stats")]
                invalidations,
            ) {
                Outcome::Done(status) => return (begin, head, status),
                Outcome::Shift => self.shift(previous, serial),
                outcome => {
                    let observed = match outcome {
                        Outcome::Disk {
                            address,
                            observed,
                            marked,
                        } => {
                            if !self.pin_for_disk(address) {
                                super::pending::unlock_discarded_old_lock(
                                    self.store,
                                    hash,
                                    marked,
                                    self.mode(),
                                );
                                continue;
                            }
                            observed
                        }
                        _ => Address::default(),
                    };
                    let id = self.next_id;
                    self.next_id += 1;
                    let step = match outcome {
                        Outcome::Disk {
                            address, marked, ..
                        } => Step::Read {
                            address,
                            len: Layout::<K, V>::min_io_size(),
                            marked,
                        },
                        Outcome::RetryLater { marked } => Step::RetryLater { marked },
                        Outcome::Done(_) | Outcome::Shift => unreachable!("not pending"),
                    };
                    let lock_guard = MarkedLockGuard::new(self.store, hash, &outcome);
                    let marked = lock_guard.armed;
                    let op = PendingRoutedHotRmw {
                        id,
                        ctx: ctx.clone(),
                        on_fallback,
                        observed,
                        begin,
                        head,
                    };
                    #[cfg(feature = "stats")]
                    let tracked = collect.then(|| {
                        self.store
                            .stats
                            .record_pending_start(super::stats::StatsOpKind::Rmw);
                        EntryStats::Local {
                            kind: super::stats::StatsOpKind::Rmw,
                            iops: 0,
                            invalidations: *invalidations,
                            started: Instant::now(),
                        }
                    });
                    let entry = Entry {
                        op: Box::new(op),
                        version: self.version,
                        marked,
                        address: Address::INVALID,
                        awaiting_io: false,
                        #[cfg(feature = "stats")]
                        tracked,
                    };
                    self.pending.insert(id, entry);
                    lock_guard.disarm();
                    self.advance(id, step);
                    return (begin, head, Status::Pending);
                }
            }
        }
    }

    /// Re-runs a hot-tier RMW probe on an already-parked entry `id`, preserving
    /// its `version` and `marked` old-side lock across retries.
    pub(crate) fn retry_hot_rmw_on_entry<C, F>(
        &mut self,
        id: u64,
        ctx: &mut C,
        on_fallback: F,
    ) -> (Address, Address, Outcome)
    where
        C: RmwContext<K, V> + Clone + 'static,
        F: FnMut(u64, Address, Address, &mut C, Status) + 'static,
    {
        let hash = ctx.key_hash();
        let mode = self.entry_mode(&self.pending[&id]);
        loop {
            let begin = self.store.hlog.begin.load();
            let head = self.rmw_head(hash);
            #[cfg(feature = "stats")]
            let mut invalidations = 0u32;
            let outcome = self.store.internal_rmw::<false, true, C>(
                self.slot(),
                ctx,
                mode,
                #[cfg(feature = "stats")]
                &mut invalidations,
            );
            #[cfg(feature = "stats")]
            if invalidations != 0 {
                self.add_entry_invalidations(id, invalidations);
            }
            match outcome {
                Outcome::Done(_) | Outcome::Shift => return (begin, head, outcome),
                Outcome::Disk {
                    address,
                    observed,
                    marked,
                } => {
                    if !self.pin_for_disk(address) {
                        super::pending::unlock_discarded_old_lock(self.store, hash, marked, mode);
                        continue;
                    }
                    let op = PendingRoutedHotRmw {
                        id,
                        ctx: ctx.clone(),
                        on_fallback,
                        observed,
                        begin,
                        head,
                    };
                    self.pending.get_mut(&id).expect("pending entry").op = Box::new(op);
                    self.advance(
                        id,
                        Step::Read {
                            address,
                            len: Layout::<K, V>::min_io_size(),
                            marked,
                        },
                    );
                    return (begin, head, Outcome::Done(Status::Pending));
                }
                Outcome::RetryLater { marked } => {
                    let op = PendingRoutedHotRmw {
                        id,
                        ctx: ctx.clone(),
                        on_fallback,
                        observed: Address::default(),
                        begin,
                        head,
                    };
                    self.pending.get_mut(&id).expect("pending entry").op = Box::new(op);
                    self.advance(id, Step::RetryLater { marked });
                    return (begin, head, Outcome::Done(Status::Pending));
                }
            }
        }
    }

    /// Acquires the old-side checkpoint lock for a routed RMW about to consult
    /// cold storage during `Phase::Prepare`. Returns `Ok(true)` if locked,
    /// `Ok(false)` outside `Prepare`, or `Err(())` if a `v+1` writer won and
    /// the caller must shift.
    pub(crate) fn try_lock_old_for_routed(&self, hash: u64) -> Result<bool, ()> {
        if self.phase != Phase::Prepare {
            return Ok(false);
        }
        let locks = self
            .store
            .locks()
            .expect("checkpoint locks exist in PREPARE");
        if !locks.try_lock_old(hash) {
            return Err(());
        }
        let locked_latest = self.store.locked_latest_version(hash);
        if self.store.entry_requires_shift(locked_latest, self.version) {
            locks.unlock_old(hash);
            return Err(());
        }
        Ok(true)
    }

    pub(crate) fn unlock_old_for_routed(&self, hash: u64) {
        let locks = self
            .store
            .locks()
            .expect("marked requests outlive the checkpoint");
        locks.unlock_old(hash);
    }

    /// Inserts a parked external placeholder in `self.pending` (keeping `version`
    /// and any held `old_lock` alive across `Prepare` / `WaitPending`).
    pub(crate) fn park_external(
        &mut self,
        hash: u64,
        marked: bool,
        #[cfg(feature = "stats")] tracked: Option<(super::stats::StatsOpKind, u32)>,
    ) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        #[cfg(feature = "stats")]
        let tracked = tracked.map(|(kind, invalidations)| {
            self.store.stats.record_pending_start(kind);
            EntryStats::Local {
                kind,
                iops: 0,
                invalidations,
                started: Instant::now(),
            }
        });
        let entry = Entry {
            op: Box::new(PendingExternal {
                hash,
                on_retry: None,
            }),
            version: self.version,
            marked,
            awaiting_io: false,
            address: Address::INVALID,
            #[cfg(feature = "stats")]
            tracked,
        };
        self.pending.insert(id, entry);
        id
    }

    #[cfg(feature = "stats")]
    pub(crate) fn add_entry_invalidations(&mut self, id: u64, invalidations: u32) {
        if let Some(entry) = self.pending.get_mut(&id)
            && let Some(EntryStats::Local {
                invalidations: inv, ..
            }) = entry.tracked.as_mut()
        {
            *inv = inv.saturating_add(invalidations);
        }
    }

    pub(crate) fn set_external_parked(&mut self, id: u64, hash: u64) {
        let entry = self.pending.get_mut(&id).expect("pending entry");
        entry.op = Box::new(PendingExternal {
            hash,
            on_retry: None,
        });
    }

    pub(crate) fn set_external_retry(
        &mut self,
        id: u64,
        hash: u64,
        marked: bool,
        on_retry: Box<dyn FnMut()>,
    ) {
        let entry = self.pending.get_mut(&id).expect("pending entry");
        entry.op = Box::new(PendingExternal {
            hash,
            on_retry: Some(on_retry),
        });
        entry.marked |= marked;
        self.retry.push(id);
    }

    pub(crate) fn finish_pending_entry(&mut self, id: u64) {
        self.advance(id, Step::Done);
    }

    pub(crate) fn entry_mode_by_id(&self, id: u64) -> OpMode {
        self.entry_mode(&self.pending[&id])
    }

    pub(crate) fn reset_pending_version(&mut self, id: u64) {
        let entry = self.pending.get_mut(&id).expect("pending entry");
        if entry.marked {
            let locks = self
                .store
                .locks()
                .expect("marked requests outlive the checkpoint");
            locks.unlock_old(entry.op.hash());
            entry.marked = false;
        }
        entry.version = self.version;
    }

    #[inline]
    pub fn delete<C>(&mut self, ctx: &C, serial: u64) -> Status
    where
        C: DeleteContext<K> + Clone + 'static,
    {
        self.delete_configured::<false, C>(ctx, serial)
    }

    pub fn delete_with_options<C>(&mut self, ctx: &C, serial: u64, options: DeleteOptions) -> Status
    where
        C: DeleteContext<K> + Clone + 'static,
    {
        if options.force_tombstone {
            self.delete_configured::<true, C>(ctx, serial)
        } else {
            self.delete_configured::<false, C>(ctx, serial)
        }
    }

    #[inline]
    fn delete_configured<const FORCE: bool, C>(&mut self, ctx: &C, serial: u64) -> Status
    where
        C: DeleteContext<K> + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let collect = self.store.stats.enabled();
        #[cfg(feature = "stats")]
        let op_start = collect.then(Instant::now);
        #[cfg(feature = "stats")]
        let mut invalidations = 0u32;
        if self.phase != Phase::Rest {
            self.heavy_enter();
        }
        // The checkpoint persists the serial of the last version-v operation.
        // If this operation shifts to v+1, the previous serial is restored
        // while the session switches versions.
        let previous = std::mem::replace(&mut self.serial, serial);
        loop {
            match self.store.internal_delete::<FORCE, C>(
                self.slot(),
                ctx,
                self.mode(),
                #[cfg(feature = "stats")]
                &mut invalidations,
            ) {
                Outcome::Done(status) => {
                    #[cfg(feature = "stats")]
                    if collect {
                        self.store.stats.record_sync(
                            super::stats::StatsOpKind::Delete,
                            0,
                            invalidations,
                        );
                        if let Some(start) = op_start {
                            self.store
                                .stats
                                .latency
                                .record_us(start.elapsed().as_micros().min(u64::MAX as u128) as u64);
                        }
                    }
                    return status;
                }
                Outcome::Shift => self.shift(previous, serial),
                outcome => {
                    let lock_guard = MarkedLockGuard::new(self.store, ctx.key_hash(), &outcome);
                    let op = PendingDelete::<C, FORCE> { ctx: ctx.clone() };
                    return self.suspend_tracked(
                        outcome,
                        op,
                        lock_guard,
                        #[cfg(feature = "stats")]
                        collect.then_some((super::stats::StatsOpKind::Delete, invalidations)),
                    );
                }
            }
        }
    }

    pub(crate) fn store(&self) -> &'a FasterKvCore<K, V> {
        self.store
    }

    pub(crate) fn copy_scan_page(
        &self,
        scanner: &mut super::scan::LogScanner<'_, K, V>,
    ) -> Result<Option<super::scan::ScanPage<K, V>>, Status> {
        scanner.next_page_with_slot(self.store, self.slot())
    }

    /// Copies a record to the tail if it is still the newest version of its
    /// key; used by compaction. Returns Ok (copied), Aborted or Pending.
    pub(crate) fn copy_record(
        &mut self,
        request: super::compact::CopyRequest<'_, K, V>,
        batch: &std::rc::Rc<super::compact::CopyBatch>,
    ) -> Status {
        #[cfg(feature = "stats")]
        let collect = self.store.stats.enabled();
        #[cfg(feature = "stats")]
        let mut invalidations = 0u32;
        if self.phase != Phase::Rest {
            self.heavy_enter();
        }
        loop {
            #[cfg(feature = "stats")]
            let outcome = self.store.conditional_insert_tracked(
                self.slot(),
                &request,
                self.mode(),
                &mut invalidations,
            );
            #[cfg(not(feature = "stats"))]
            let outcome = self
                .store
                .conditional_insert(self.slot(), &request, self.mode());
            match outcome {
                Outcome::Done(status) => {
                    #[cfg(feature = "stats")]
                    if collect {
                        self.store.stats.record_sync(
                            super::stats::StatsOpKind::ConditionalInsert,
                            0,
                            invalidations,
                        );
                        if status == Status::Ok {
                            self.store.stats.record_ci_copied();
                        }
                    }
                    return status;
                }
                Outcome::Shift => self.shift(self.serial, self.serial),
                outcome => {
                    let lock_guard = MarkedLockGuard::new(
                        self.store,
                        super::kv::KeyContext::key_hash(&request),
                        &outcome,
                    );
                    let observed = match outcome {
                        Outcome::Disk { observed, .. } => observed,
                        _ => Address::default(),
                    };
                    let op = super::compact::PendingCopy {
                        words: super::record::AlignedWords::from_words(request.words),
                        types: std::marker::PhantomData,
                        batch: batch.clone(),
                        search_min: request.search_min,
                        observed,
                        #[cfg(feature = "stats")]
                        track_stats: collect,
                    };
                    batch.pending.set(batch.pending.get() + 1);
                    return self.suspend_tracked(
                        outcome,
                        op,
                        lock_guard,
                        #[cfg(feature = "stats")]
                        collect.then_some((
                            super::stats::StatsOpKind::ConditionalInsert,
                            invalidations,
                        )),
                    );
                }
            }
        }
    }

    /// Waits out index growth, during which no session may use the index
    /// (FASTER `HeavyEnter`); refreshing also helps split the table.
    #[cold]
    pub(crate) fn heavy_enter(&mut self) {
        while self.growing() {
            self.refresh();
            if self.growing() {
                std::thread::yield_now();
            }
        }
    }

    #[inline(always)]
    pub(crate) fn growing(&self) -> bool {
        matches!(self.phase, Phase::GrowPrepare | Phase::GrowInProgress)
    }

    /// A CPR shift means the global state already reached v+1: catch up.
    #[cold]
    pub(crate) fn shift(&mut self, previous: u64, serial: u64) {
        self.serial = previous;
        let version = self.version;
        while self.version == version {
            self.refresh();
            if self.version == version {
                std::thread::yield_now();
            }
        }
        self.serial = serial;
    }

    /// Refreshes until this session advances to the next version without
    /// altering `self.serial` (used for asynchronous pending shift recovery).
    #[cold]
    pub(crate) fn refresh_until_next_version(&mut self) {
        let version = self.version;
        while self.version == version {
            self.refresh();
            if self.version == version {
                std::thread::yield_now();
            }
        }
    }

    #[cold]
    fn suspend_tracked(
        &mut self,
        outcome: Outcome,
        op: impl PendingOp<K, V> + 'static,
        lock_guard: MarkedLockGuard<'_, K, V>,
        #[cfg(feature = "stats")] tracked: Option<(super::stats::StatsOpKind, u32)>,
    ) -> Status {
        #[cfg(feature = "stats")]
        let entry_stats = tracked.map(|(kind, invalidations)| {
            self.store.stats.record_pending_start(kind);
            EntryStats::Local {
                kind,
                iops: 0,
                invalidations,
                started: Instant::now(),
            }
        });
        self.suspend_with_entry_stats(
            outcome,
            op,
            lock_guard,
            #[cfg(feature = "stats")]
            entry_stats,
        )
    }

    #[cold]
    fn suspend_with_entry_stats(
        &mut self,
        outcome: Outcome,
        op: impl PendingOp<K, V> + 'static,
        lock_guard: MarkedLockGuard<'_, K, V>,
        #[cfg(feature = "stats")] tracked: Option<EntryStats>,
    ) -> Status {
        let id = self.next_id;
        self.next_id += 1;
        let step = match outcome {
            Outcome::Disk {
                address, marked, ..
            } => Step::Read {
                address,
                len: Layout::<K, V>::min_io_size(),
                marked,
            },
            Outcome::RetryLater { marked } => Step::RetryLater { marked },
            Outcome::Done(_) | Outcome::Shift => unreachable!("not a pending outcome"),
        };
        let entry = Entry {
            op: Box::new(op),
            version: self.version,
            marked: lock_guard.armed,
            awaiting_io: false,
            address: Address::INVALID,
            #[cfg(feature = "stats")]
            tracked,
        };
        self.pending.insert(id, entry);
        lock_guard.disarm();
        self.advance(id, step);
        Status::Pending
    }

    #[cold]
    fn throttle_pending_io(&self) {
        let limit = self.store.max_pending_ios;
        if limit == 0 {
            return;
        }
        #[cfg(feature = "stats")]
        let _timer = self.store.stats.time_throttling();
        while self.store.pending_ios.load(Ordering::Acquire) >= limit {
            if !self.store.hlog.try_complete_device() {
                std::thread::yield_now();
            }
            if self.is_epoch_protected() {
                self.store.epoch.protect_and_drain(self.slot());
            }
        }
    }

    fn acquire_pending_io_guard(&self) -> PendingIoGuard {
        let limit = self.store.max_pending_ios;
        if limit == 0 {
            self.store.pending_ios.fetch_add(1, Ordering::AcqRel);
            return PendingIoGuard(self.store.pending_ios.clone());
        }
        let mut cur = self.store.pending_ios.load(Ordering::Acquire);
        loop {
            if cur >= limit {
                self.throttle_pending_io();
                cur = self.store.pending_ios.load(Ordering::Acquire);
                continue;
            }
            match self.store.pending_ios.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return PendingIoGuard(self.store.pending_ios.clone()),
                Err(observed) => cur = observed,
            }
        }
    }

    fn issue(&mut self, id: u64, address: Address, len: usize) {
        #[cfg(feature = "stats")]
        if let Some(entry) = self.pending.get_mut(&id) {
            match entry.tracked.as_mut() {
                Some(EntryStats::Local { kind, iops, .. }) => {
                    *iops = iops.saturating_add(1);
                    self.store.stats.record_io(*kind);
                }
                Some(EntryStats::External(tracker)) => {
                    tracker.record_io(&self.store.stats);
                }
                None => {}
            }
        }
        if let Some(entry) = self.pending.get_mut(&id) {
            entry.awaiting_io = true;
        }
        let guard = self.acquire_pending_io_guard();
        let responses = self.responses.clone();
        let notifier = self.notifier.clone();
        let read_len = if self.store.hlog.is_direct_device() {
            let page_rem =
                usize::try_from(self.store.hlog.page_size().saturating_sub(address.offset()))
                    .unwrap_or(usize::MAX);
            let sector_end =
                (address.offset() + len as u64).next_multiple_of(crate::core::device::SECTOR);
            usize::try_from(sector_end - address.offset())
                .unwrap_or(usize::MAX)
                .min(page_rem)
                .max(len)
        } else {
            len
        };
        self.store.hlog.read_async(
            address,
            read_len,
            Box::new(move |result| {
                // Decrement pending I/O count strictly before making the response
                // observable to `complete_pending`, while unwinding safely on panic.
                drop(guard);
                let result = result.and_then(|bytes| {
                    if bytes.len() == read_len {
                        Ok(bytes)
                    } else {
                        Err(io::Error::from(io::ErrorKind::UnexpectedEof))
                    }
                });
                {
                    responses
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push((id, result));
                }
                notifier.notify();
            }),
        );
    }

    fn issue_guarded(&mut self, id: u64, address: Address, len: usize) {
        struct IssueGuard<'s, 'a, K: Key, V: Value> {
            session: &'s mut Session<'a, K, V>,
            id: u64,
            armed: bool,
        }
        impl<K: Key, V: Value> Drop for IssueGuard<'_, '_, K, V> {
            fn drop(&mut self) {
                if self.armed
                    && let Some(entry) = self.session.pending.remove(&self.id)
                    && entry.marked
                    && let Some(locks) = self.session.store.locks()
                {
                    locks.unlock_old(entry.op.hash());
                }
            }
        }
        let mut guard = IssueGuard {
            session: self,
            id,
            armed: true,
        };
        guard.session.issue(id, address, len);
        guard.armed = false;
    }

    fn advance(&mut self, id: u64, step: Step) {
        match step {
            Step::Done => {
                let entry = self.pending.remove(&id).expect("pending entry");
                #[cfg(feature = "stats")]
                if let Some(EntryStats::Local {
                    kind,
                    iops,
                    invalidations,
                    started,
                }) = entry.tracked
                {
                    self.store
                        .stats
                        .record_pending_finish(kind, iops, invalidations);
                    self.store
                        .stats
                        .latency
                        .record_us(started.elapsed().as_micros().min(u64::MAX as u128) as u64);
                }
                if entry.marked {
                    let locks = self
                        .store
                        .locks()
                        .expect("marked requests outlive the checkpoint");
                    locks.unlock_old(entry.op.hash());
                }
            }
            Step::Read {
                address,
                len,
                marked,
            } => {
                self.pending.get_mut(&id).expect("pending entry").marked |= marked;
                self.pending.get_mut(&id).expect("pending entry").address = address;
                self.issue_guarded(id, address, len);
            }
            Step::RetryLater { marked } => {
                self.pending.get_mut(&id).expect("pending entry").marked |= marked;
                self.retry.push(id);
            }
            Step::Park { marked } => {
                self.pending.get_mut(&id).expect("pending entry").marked |= marked;
            }
        }
    }

    /// Mode for continuing `entry`: requests from the previous version keep
    /// running as version-v operations under their old-side lock.
    fn entry_mode(&self, entry: &Entry<K, V>) -> OpMode {
        if entry.version == self.version {
            OpMode {
                holds_old: entry.marked,
                ..self.mode()
            }
        } else {
            OpMode {
                phase: Phase::Prepare,
                plain: false,
                version: entry.version,
                holds_old: entry.marked,
            }
        }
    }

    /// Advances this session's epoch, runs ready deferred actions, and takes
    /// part in any checkpoint state machine in progress.
    #[inline]
    pub fn refresh(&mut self) {
        #[cfg(feature = "stats")]
        let _timer = self.store.stats.time_refresh();
        self.store.epoch.protect_and_drain(self.slot());
        if self.phase != Phase::Rest || self.store.state.load().phase != Phase::Rest {
            self.handle_special_phases();
        }
        if self.store.has_refresh_callback.load(Ordering::Relaxed) {
            self.store.invoke_refresh_callback();
        }
    }

    #[cold]
    fn handle_special_phases(&mut self) {
        #[cfg(feature = "stats")]
        let _timer = self.store.stats.time_special_phases();
        self.follow_state_machine();
        self.plain = matches!(
            self.phase,
            Phase::Rest | Phase::PrepIndexCheckpoint | Phase::IndexCheckpoint
        ) && self.store.read_cache.is_none()
            && self.store.maintenance.budget == 0;
    }

    fn follow_state_machine(&mut self) {
        let store = self.store;
        let final_state = store.state.load();
        if final_state.phase == Phase::Rest {
            if final_state.action == Action::None {
                self.phase = Phase::Rest;
                self.version = final_state.version;
                self.generation = final_state.generation;
                self.persistence_callback_done_for = None;
                self.registered_checkpoint = None;
                self.session_persisted_generation = None;
            }
            return;
        }
        if self.phase != Phase::Rest && self.generation != final_state.generation {
            // This session missed the REST between the previous action, whose
            // last phase it still shows, and the current one.
            self.phase = Phase::Rest;
            self.persistence_callback_done_for = None;
            self.registered_checkpoint = None;
            self.session_persisted_generation = None;
        }
        self.generation = final_state.generation;
        let mut previous = SystemState {
            action: final_state.action,
            phase: self.phase,
            version: self.version,
            generation: final_state.generation,
        };
        loop {
            let current = if previous == final_state {
                final_state
            } else {
                previous.next()
            };
            let entering = self.phase != current.phase || self.version != current.version;
            let phase_id = current.phase as u8;
            let slot = self.slot.as_ref().expect("live session");
            let finished = store.epoch.has_thread_finished_phase(slot, phase_id);
            let finish = |store: &FasterKvCore<K, V>| {
                if store.epoch.finish_thread_phase(slot, phase_id) {
                    store.global_move_to_next_state(current);
                }
            };
            match current.phase {
                Phase::PrepIndexCheckpoint | Phase::InProgress if !finished => {
                    if current.phase == Phase::InProgress && entering {
                        // The v-era requests stay tagged with version v.
                        self.checkpoint_serial = self.serial;
                    }
                    finish(store);
                }
                Phase::IndexCheckpoint if store.index_checkpoint_complete() => {
                    if current.action == Action::CheckpointIndex {
                        if !finished {
                            finish(store);
                        }
                    } else {
                        store.global_move_to_next_state(current);
                    }
                }
                Phase::Prepare if !finished => {
                    if entering {
                        Self::mark_all_pending(store, &mut self.pending);
                        store.register_session(self.guid);
                        self.registered_checkpoint = Some((current.generation, current.version));
                    }
                    finish(store);
                }
                Phase::WaitPending if !finished => {
                    if !self.pending.values().any(|e| e.version != current.version) {
                        finish(store);
                    }
                }
                Phase::WaitFlush if !finished && store.log_flushed() => {
                    if self.session_persisted_generation != Some(current.generation) {
                        store.persist_session(SessionRecord {
                            guid: self.guid,
                            serial: self.checkpoint_serial,
                            version: current.version.wrapping_sub(1),
                        });
                        self.session_persisted_generation = Some(current.generation);
                    }
                    finish(store);
                }
                Phase::GcIoPending if !finished => {
                    if entering {
                        self.gc_barrier = self.next_id;
                    }
                    // No I/O issued before the shift may still be in flight.
                    if !self.pending.keys().any(|&id| id < self.gc_barrier) {
                        finish(store);
                    }
                }
                Phase::GcInProgress if !finished => {
                    store.gc_collect_all();
                    finish(store);
                }
                Phase::GrowPrepare if !finished => finish(store),
                Phase::GrowInProgress if !finished => {
                    store.grow_split_all();
                    finish(store);
                }
                Phase::PersistenceCallback if !finished && store.log_checkpoint_committed() => {
                    let key = (current.generation, current.version);
                    if self.persistence_callback_done_for != Some(key) {
                        self.persistence_callback_done_for = Some(key);
                        store.persistence_callback(self.guid, self.checkpoint_serial);
                    }
                    finish(store);
                }
                _ => {}
            }
            if finished && current == final_state {
                // Recheck barrier completion in case a concurrently aborting
                // `Session::try_new` released its slot after our initial finish.
                let barrier_gated = match current.phase {
                    Phase::IndexCheckpoint => {
                        current.action == Action::CheckpointIndex
                            && store.index_checkpoint_complete()
                    }
                    Phase::PrepIndexCheckpoint
                    | Phase::Prepare
                    | Phase::InProgress
                    | Phase::WaitPending
                    | Phase::WaitFlush
                    | Phase::GcIoPending
                    | Phase::GcInProgress
                    | Phase::GrowPrepare
                    | Phase::GrowInProgress
                    | Phase::PersistenceCallback => true,
                    Phase::Rest => false,
                };
                if barrier_gated && store.epoch.all_sessions_finished(phase_id) {
                    store.global_move_to_next_state(current);
                }
            }
            self.phase = current.phase;
            self.version = current.version;
            if current == final_state {
                break;
            }
            previous = current;
        }
    }

    /// Takes the old-side lock for every request issued before PREPARE.
    fn mark_all_pending(store: &FasterKvCore<K, V>, pending: &mut HashMap<u64, Entry<K, V>>) {
        let locks = store.locks().expect("checkpoint locks exist in PREPARE");
        for entry in pending.values_mut().filter(|e| !e.marked) {
            assert!(
                locks.try_lock_old(entry.op.hash()),
                "no new-side locks exist before IN_PROGRESS"
            );
            entry.marked = true;
        }
    }

    /// Runs one pending entry while removing it from `self.pending` up front so
    /// a panic inside a user completion callback never leaves a stranded entry
    /// or leaked old-side checkpoint lock behind for `Session::drop`.
    fn run_pending_entry(&mut self, id: u64, resume_disk: Option<Option<DiskRecord>>) {
        let Some(mut entry) = self.pending.remove(&id) else {
            return;
        };
        entry.awaiting_io = false;
        struct UnwindLockGuard<'a, K: Key, V: Value> {
            store: &'a FasterKvCore<K, V>,
            hash: u64,
            marked: bool,
        }
        impl<K: Key, V: Value> Drop for UnwindLockGuard<'_, K, V> {
            fn drop(&mut self) {
                if self.marked
                    && let Some(locks) = self.store.locks()
                {
                    locks.unlock_old(self.hash);
                }
            }
        }
        let mode = self.entry_mode(&entry);
        let slot = self.slot.as_ref().expect("live session");
        let disk_pin = self.disk_pin;
        let mut unwind = UnwindLockGuard {
            store: self.store,
            hash: entry.op.hash(),
            marked: entry.marked,
        };
        #[cfg(feature = "stats")]
        let mut invalidations = 0u32;
        let step = match resume_disk {
            Some(disk) => entry.op.resume(
                self.store,
                slot,
                mode,
                disk,
                disk_pin,
                #[cfg(feature = "stats")]
                &mut invalidations,
            ),
            None => entry.op.retry(
                self.store,
                slot,
                mode,
                disk_pin,
                #[cfg(feature = "stats")]
                &mut invalidations,
            ),
        };
        #[cfg(feature = "stats")]
        if invalidations != 0
            && let Some(EntryStats::Local {
                invalidations: inv, ..
            }) = entry.tracked.as_mut()
        {
            *inv = inv.saturating_add(invalidations);
        }
        unwind.marked = false;
        match step {
            Step::Done => {
                #[cfg(feature = "stats")]
                if let Some(EntryStats::Local {
                    kind,
                    iops,
                    invalidations,
                    started,
                }) = entry.tracked
                {
                    self.store
                        .stats
                        .record_pending_finish(kind, iops, invalidations);
                    self.store
                        .stats
                        .latency
                        .record_us(started.elapsed().as_micros().min(u64::MAX as u128) as u64);
                }
                if entry.marked {
                    let locks = self
                        .store
                        .locks()
                        .expect("marked requests outlive the checkpoint");
                    locks.unlock_old(entry.op.hash());
                }
            }
            Step::Read {
                address,
                len,
                marked,
            } => {
                entry.marked |= marked;
                entry.address = address;
                self.pending.insert(id, entry);
                self.issue_guarded(id, address, len);
            }
            Step::RetryLater { marked } => {
                entry.marked |= marked;
                self.pending.insert(id, entry);
                self.retry.push(id);
            }
            Step::Park { marked } => {
                entry.marked |= marked;
                self.pending.insert(id, entry);
            }
        }
    }

    /// Drains ready asynchronous disk responses without refreshing the state
    /// machine or running queued retries. Returns `true` if at least one
    /// response was processed. Used by `F2Session::complete_pending` so parked
    /// routed RMWs hand off to cold reads before `WaitPending` checks
    /// `self.pending`.
    pub(crate) fn drain_responses(&mut self) -> bool {
        if self.growing() {
            self.heavy_enter();
        }
        struct RemainingResponses<'a> {
            responses: &'a Mutex<Vec<Response>>,
            remaining: std::vec::IntoIter<Response>,
        }
        impl Drop for RemainingResponses<'_> {
            fn drop(&mut self) {
                if self.remaining.len() > 0 {
                    self.responses
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .extend(&mut self.remaining);
                }
            }
        }
        let mut progressed = false;
        loop {
            self.store.hlog.try_complete_device();
            let batch =
                std::mem::take(&mut *self.responses.lock().unwrap_or_else(|e| e.into_inner()));
            if batch.is_empty() {
                break;
            }
            progressed = true;
            let responses = self.responses.clone();
            let mut cursor = RemainingResponses {
                responses: &responses,
                remaining: batch.into_iter(),
            };
            // Staged record reads can complete synchronously. Drain their
            // ready continuations before returning to the caller's work.
            for (id, result) in cursor.remaining.by_ref() {
                let address = self.pending.get(&id).map(|e| e.address);
                if let Some(address) = address {
                    let disk = result.ok().map(|bytes| {
                        DiskRecord::new_aligned(bytes, address, Layout::<K, V>::RECORD_ALIGN)
                    });
                    self.run_pending_entry(id, Some(disk));
                }
            }
        }
        progressed
    }

    /// Refreshes the epoch/state machine and runs any queued `RetryLater` entries.
    /// Returns true if no pending entries remain and the store is cleanly at REST.
    pub(crate) fn refresh_and_retry(&mut self) -> bool {
        self.refresh();
        if self.growing() {
            return false;
        }
        let mut remaining = std::mem::take(&mut self.retry).into_iter();
        while let Some(id) = remaining.next() {
            struct RestoreRetry<'a, 's, K: Key, V: Value> {
                session: &'s mut Session<'a, K, V>,
                remaining: &'s mut std::vec::IntoIter<u64>,
                armed: bool,
            }
            impl<K: Key, V: Value> Drop for RestoreRetry<'_, '_, K, V> {
                fn drop(&mut self) {
                    if self.armed {
                        self.session.retry.extend(&mut *self.remaining);
                    }
                }
            }
            let mut guard = RestoreRetry {
                session: self,
                remaining: &mut remaining,
                armed: true,
            };
            guard.session.run_pending_entry(id, None);
            guard.armed = false;
        }
        let global = self.store.state.load();
        self.pending.is_empty()
            && self.phase == Phase::Rest
            && global.phase == Phase::Rest
            && global.action == Action::None
    }

    /// Completes pending operations on this thread. With `wait`, blocks until
    /// none remain and the session is back in REST. Returns true in that case.
    pub fn complete_pending(&mut self, wait: bool) -> bool {
        const MAX_SPIN_ITERS: u32 = 32;
        let mut spins = 0u32;
        loop {
            let drained = self.drain_responses();
            let pending_before = self.pending.len();
            let phase_before = self.phase;
            if self.refresh_and_retry() {
                return true;
            }
            if !wait {
                return false;
            }
            if drained || self.pending.len() != pending_before || self.phase != phase_before {
                spins = 0;
            }
            if spins < MAX_SPIN_ITERS {
                spins += 1;
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        }
    }
    /// Completes pending operations without CPU-spinning when waiting on
    /// asynchronous device I/O, optionally bounding total wait time by `timeout`.
    ///
    /// Returns `true` when all pending operations have finished and the store
    /// is at `Phase::Rest`; returns `false` if `timeout` elapsed first.
    ///
    /// Note: unlike [`Self::complete_pending`], this parks on a condition
    /// variable when purely awaiting device I/O and therefore assumes the
    /// configured [`crate::core::Device`] completes callbacks from an I/O thread
    /// (as `FileDevice`, `IoUringDevice`, and `NullDevice` do) rather than
    /// requiring continuous `try_complete()` polling.
    pub fn complete_pending_wait(&mut self, timeout: Option<Duration>) -> bool {
        let deadline = timeout.and_then(|dur| Instant::now().checked_add(dur));
        loop {
            let before_seq = self.notifier.seq();
            self.drain_responses();
            if self.refresh_and_retry() {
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
            let global = self.store.state.load();
            if !self.retry.is_empty()
                || self.growing()
                || matches!(
                    global.phase,
                    Phase::PrepIndexCheckpoint | Phase::IndexCheckpoint | Phase::GrowInProgress
                )
            {
                std::thread::yield_now();
                continue;
            }
            if self.in_checkpoint() {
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

    /// Returns a runtime-agnostic [`Future`] that drives pending operations to
    /// completion using [`std::task::Waker`] notifications from async device
    /// I/O callbacks.
    ///
    /// `Session` remains thread-pinned (`!Send`), matching ADR-0001; use this
    /// inside a single-threaded executor or Tokio `LocalSet` (or a dedicated
    /// worker thread for multi-threaded runtimes). Dropping the future before
    /// completion clears its registered waker cleanly.
    pub fn complete_pending_future(&mut self) -> CompletePendingFuture<'_, 'a, K, V> {
        CompletePendingFuture { session: self }
    }

    /// Drives pending operations and epoch/phase refreshes while an automatic
    /// background compaction is running.
    pub fn complete_pending_compactions(&mut self) {
        while self.store.auto_compaction_scheduled() {
            self.complete_pending(false);
            std::thread::yield_now();
        }
    }
}

impl<K: Key, V: Value> Drop for Session<'_, K, V> {
    fn drop(&mut self) {
        struct ReleaseGuard<'s, 'a, K: Key, V: Value>(&'s mut Session<'a, K, V>);
        impl<K: Key, V: Value> Drop for ReleaseGuard<'_, '_, K, V> {
            fn drop(&mut self) {
                let store = self.0.store;
                if let Some(slot) = self.0.slot.take() {
                    struct SlotReleaseGuard<'a>(&'a super::epoch::LightEpoch, Option<SlotId>);
                    impl Drop for SlotReleaseGuard<'_> {
                        fn drop(&mut self) {
                            if let Some(slot) = self.1.take() {
                                self.0.release(slot);
                            }
                        }
                    }
                    let slot_guard = SlotReleaseGuard(&store.epoch, Some(slot));
                    let slot_ref = slot_guard.1.as_ref().expect("held slot");

                    // Abandon any remaining pending entries and unlock any old-side
                    // checkpoint locks under epoch protection before demoting the slot.
                    if !self.0.pending.is_empty() {
                        let _prot = store.epoch.scoped_protection(slot_ref);
                        let locks = store.locks();
                        for (_, entry) in self.0.pending.drain() {
                            if entry.marked
                                && let Some(locks) = locks
                            {
                                locks.unlock_old(entry.op.hash());
                            }
                        }
                        self.0.retry.clear();
                    }

                    // If this session already registered in `Phase::Prepare` for the
                    // active checkpoint but unwound before `WaitFlush`, persist its
                    // session record so recovery never misses a registered GUID.
                    let state = store.state.load();
                    if let Some((generation, version)) = self.0.registered_checkpoint
                        && state.generation == generation
                        && matches!(
                            state.phase,
                            Phase::Prepare
                                | Phase::InProgress
                                | Phase::WaitPending
                                | Phase::WaitFlush
                        )
                        && self.0.session_persisted_generation != Some(generation)
                    {
                        store.persist_session(SessionRecord {
                            guid: self.0.guid,
                            serial: self.0.checkpoint_serial,
                            version,
                        });
                        self.0.session_persisted_generation = Some(generation);
                    }

                    // Exclude this dying session from phase barriers immediately,
                    // keeping the slot as an unprotected helper to advance barriers.
                    store.epoch.demote_to_helper(slot_ref);
                    store
                        .active_guids
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&self.0.guid);
                    if store.state.load().phase != Phase::Rest {
                        store.advance_abandoned_barriers(slot_ref);
                    }
                    drop(slot_guard);
                    store.notify_admission_waiters();
                } else {
                    store
                        .active_guids
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&self.0.guid);
                    store.notify_admission_waiters();
                }
            }
        }
        let guard = ReleaseGuard(self);
        // Like StopSession: finish outstanding work and any checkpoint first.
        // Skip user continuations/callbacks when already unwinding so a panicking
        // callback cannot trigger a second panic (`SIGABRT`) or wedge `Drop`.
        if !std::thread::panicking() {
            guard.0.complete_pending(true);
        }
    }
}

/// Runtime-agnostic [`Future`] returned by [`Session::complete_pending_future`].
///
/// Registers the polling task's [`Waker`] on the session's async I/O notifier
/// before draining pending work, sleeping with zero CPU while waiting on device
/// I/O and yielding cooperatively when retries or checkpoint/grow transitions
/// are active. Dropping the future before completion clears the registered waker.
pub struct CompletePendingFuture<'s, 'a, K: Key, V: Value> {
    session: &'s mut Session<'a, K, V>,
}

impl<K: Key, V: Value> Future for CompletePendingFuture<'_, '_, K, V> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let session = &mut *self.session;
        session.notifier.register_waker(cx.waker());
        let before_seq = session.notifier.seq();
        if session.complete_pending(false) {
            session.notifier.clear_waker();
            return Poll::Ready(());
        }
        if session.notifier.seq() != before_seq
            || !session.retry.is_empty()
            || session.in_checkpoint()
            || !session.has_in_flight_disk_io()
        {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

impl<K: Key, V: Value> Drop for CompletePendingFuture<'_, '_, K, V> {
    fn drop(&mut self) {
        self.session.notifier.clear_waker();
    }
}
