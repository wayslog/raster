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
    DiskRecord, PendingDelete, PendingOp, PendingRead, PendingRmw, PendingUpsert, Step,
};
use super::record::Layout;
use super::state::{Action, Phase, SystemState};
use super::store::{FasterKvCore, OpMode, Outcome, Status};
use std::collections::HashMap;
use std::io;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

type Response = (u64, io::Result<Vec<u8>>);

struct PendingIoGuard(Arc<AtomicUsize>);

impl Drop for PendingIoGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct Entry<K, V> {
    op: Box<dyn PendingOp<K, V>>,
    /// Checkpoint version the request was issued in.
    version: u32,
    /// Holds the old-side checkpoint lock for its key.
    marked: bool,
    address: Address,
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
        let slot = store.epoch.reserve()?;
        store.epoch.protect_and_drain(&slot);
        let state = store.state.load();
        // Recovery stays in REST while it loads frames and rebuilds the index.
        if state.phase != Phase::Rest || state.action == Action::Recover {
            store.epoch.release(slot);
            return None;
        }
        if !store.active_guids.lock().unwrap().insert(guid) {
            store.epoch.release(slot);
            return None;
        }
        Some(Self {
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
        })
    }

    pub(crate) fn set_disk_pin(&mut self, pin: DiskPin<'a>) {
        self.disk_pin = Some(pin);
    }

    pub(crate) fn is_epoch_protected(&self) -> bool {
        self.store.epoch.is_protected(self.slot())
    }

    #[inline]
    fn pin_for_disk(&self, address: Address) -> bool {
        super::pending::pin_for_disk(self.disk_pin, &self.store.hlog, address)
    }

    #[inline(always)]
    fn slot(&self) -> &SlotId {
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

    /// Number of operations still waiting in `complete_pending`.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    #[inline(always)]
    fn mode(&self) -> OpMode {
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
                Outcome::Done(status) => return status,
                Outcome::Shift => self.shift(previous, serial),
                outcome => {
                    match self.suspend_read::<ABORT, CHECK_TRUNCATIONS, C, F>(
                        outcome,
                        ctx,
                        complete,
                        truncations,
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
    ) -> ControlFlow<Status, F>
    where
        C: ReadContext<K, V> + Clone + 'static,
        F: FnMut(&mut C, Status) + 'static,
    {
        let observed = match outcome {
            Outcome::Disk {
                address, observed, ..
            } => {
                if !self.pin_for_disk(address) {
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
        ControlFlow::Break(self.suspend(
            outcome,
            PendingRead::<C, F, ABORT> {
                ctx: ctx.clone(),
                complete,
                observed,
                cold_begin: None,
                truncations,
            },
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
    ) -> ControlFlow<Status>
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        let outcome = self.store.read_from_entry::<false, false, C>(
            ctx,
            self.mode(),
            ctx.key_hash(),
            entry,
            entry,
            Some(begin),
        );
        match outcome {
            Outcome::Done(status) => ControlFlow::Break(status),
            Outcome::Disk { address, .. } => {
                if let Some(pin) = self.disk_pin {
                    let (b_data, freshly_pinned) = super::f2::pin_log(pin, &self.store.hlog);
                    if (freshly_pinned
                        && (self.store.hlog.begin.load() != b_data || b_data != begin))
                        || entry < b_data
                        || address < b_data
                    {
                        return ControlFlow::Continue(());
                    }
                }
                ControlFlow::Break(self.suspend(
                    outcome,
                    PendingRead::<C, _, false> {
                        ctx: ctx.clone(),
                        complete: C::on_complete,
                        observed: entry,
                        cold_begin: Some(begin),
                        truncations: self.store.truncations.load(Ordering::Acquire),
                    },
                ))
            }
            _ => unreachable!("cold data checkpoints require drained sessions"),
        }
    }

    pub(crate) fn append_cold_record<C: UpsertContext<K, V>>(
        &self,
        ctx: &mut C,
        previous: Address,
        tombstone: bool,
    ) -> Address {
        self.store
            .append_upsert_record(self.slot(), ctx, previous, self.version, tombstone)
    }

    pub(crate) fn append_cold_rmw_record<C: RmwContext<K, V>>(
        &self,
        ctx: &mut C,
        previous: Address,
        source: Option<&V>,
    ) -> Address {
        self.store
            .append_rmw_record(self.slot(), ctx, previous, self.version, source)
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
        if !self.plain {
            self.heavy_enter();
            self.assist_compaction();
        }
        // The checkpoint persists the serial of the last version-v operation.
        // If this operation shifts to v+1, the previous serial is restored
        // while the session switches versions.
        let previous = std::mem::replace(&mut self.serial, serial);
        loop {
            match self.store.internal_upsert(self.slot(), ctx, self.mode()) {
                Outcome::Done(status) => return status,
                Outcome::Shift => self.shift(previous, serial),
                outcome => return self.suspend(outcome, PendingUpsert { ctx: ctx.clone() }),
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
            match self
                .store
                .internal_rmw::<CREATE, ABORT, C>(self.slot(), ctx, self.mode())
            {
                Outcome::Done(status) => return status,
                Outcome::Shift => self.shift(previous, serial),
                outcome => match self.suspend_rmw::<CREATE, ABORT, C, F>(outcome, ctx, complete) {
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
    ) -> ControlFlow<Status, F>
    where
        C: RmwContext<K, V> + Clone + 'static,
        F: FnMut(&mut C, Status) + 'static,
    {
        let observed = match outcome {
            Outcome::Disk {
                address, observed, ..
            } => {
                if !self.pin_for_disk(address) {
                    return ControlFlow::Continue(complete);
                }
                observed
            }
            _ => Address::default(),
        };
        let op = PendingRmw::<C, F, CREATE, ABORT> {
            ctx: ctx.clone(),
            complete,
            observed,
        };
        ControlFlow::Break(self.suspend(outcome, op))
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

    pub(crate) fn insert_rmw_if_head<C: RmwContext<K, V>>(
        &self,
        ctx: &mut C,
        expected: Address,
        source: Option<&V>,
    ) -> Status {
        // Routed sessions drain before starting a hot checkpoint.
        debug_assert_eq!(self.phase, Phase::Rest);
        self.store
            .insert_rmw_if_head(self.slot(), ctx, self.version, expected, source)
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
        if self.phase != Phase::Rest {
            self.heavy_enter();
        }
        // The checkpoint persists the serial of the last version-v operation.
        // If this operation shifts to v+1, the previous serial is restored
        // while the session switches versions.
        let previous = std::mem::replace(&mut self.serial, serial);
        loop {
            match self
                .store
                .internal_delete::<FORCE, C>(self.slot(), ctx, self.mode())
            {
                Outcome::Done(status) => return status,
                Outcome::Shift => self.shift(previous, serial),
                outcome => {
                    return self.suspend(outcome, PendingDelete::<C, FORCE> { ctx: ctx.clone() });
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
        if self.phase != Phase::Rest {
            self.heavy_enter();
        }
        loop {
            match self
                .store
                .conditional_insert(self.slot(), &request, self.mode())
            {
                Outcome::Done(status) => return status,
                Outcome::Shift => self.shift(self.serial, self.serial),
                outcome => {
                    let observed = match outcome {
                        Outcome::Disk { observed, .. } => observed,
                        _ => Address::default(),
                    };
                    let op = super::compact::PendingCopy {
                        words: request.words.to_vec(),
                        types: std::marker::PhantomData,
                        batch: batch.clone(),
                        search_min: request.search_min,
                        observed,
                    };
                    batch.pending.set(batch.pending.get() + 1);
                    return self.suspend(outcome, op);
                }
            }
        }
    }

    /// Waits out index growth, during which no session may use the index
    /// (FASTER `HeavyEnter`); refreshing also helps split the table.
    #[cold]
    fn heavy_enter(&mut self) {
        while self.growing() {
            self.refresh();
            if self.growing() {
                std::thread::yield_now();
            }
        }
    }

    #[inline(always)]
    fn growing(&self) -> bool {
        matches!(self.phase, Phase::GrowPrepare | Phase::GrowInProgress)
    }

    /// A CPR shift means the global state already reached v+1: catch up.
    #[cold]
    fn shift(&mut self, previous: u64, serial: u64) {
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

    #[cold]
    fn suspend(&mut self, outcome: Outcome, op: impl PendingOp<K, V> + 'static) -> Status {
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
            marked: false,
            address: Address::INVALID,
        };
        self.pending.insert(id, entry);
        self.advance(id, step);
        Status::Pending
    }

    #[cold]
    fn throttle_pending_io(&self) {
        let limit = self.store.max_pending_ios;
        if limit == 0 {
            return;
        }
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

    fn issue(&self, id: u64, address: Address, len: usize) {
        let guard = self.acquire_pending_io_guard();
        let responses = self.responses.clone();
        self.store.hlog.read_async(
            address,
            len,
            Box::new(move |result| {
                // Decrement pending I/O count strictly before making the response
                // observable to `complete_pending`, while unwinding safely on panic.
                drop(guard);
                let result = result.and_then(|bytes| {
                    if bytes.len() == len {
                        Ok(bytes)
                    } else {
                        Err(io::Error::from(io::ErrorKind::UnexpectedEof))
                    }
                });
                responses.lock().unwrap().push((id, result));
            }),
        );
    }

    fn advance(&mut self, id: u64, step: Step) {
        match step {
            Step::Done => {
                let entry = self.pending.remove(&id).expect("pending entry");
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
                self.issue(id, address, len);
            }
            Step::RetryLater { marked } => {
                self.pending.get_mut(&id).expect("pending entry").marked |= marked;
                self.retry.push(id);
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
        self.store.epoch.protect_and_drain(self.slot());
        if self.phase != Phase::Rest || self.store.state.load().phase != Phase::Rest {
            self.handle_special_phases();
        }
    }

    #[cold]
    fn handle_special_phases(&mut self) {
        self.follow_state_machine();
        self.plain = self.phase == Phase::Rest
            && self.store.read_cache.is_none()
            && self.store.maintenance.budget == 0;
    }

    fn follow_state_machine(&mut self) {
        let store = self.store;
        let final_state = store.state.load();
        if final_state.phase == Phase::Rest {
            self.phase = Phase::Rest;
            self.version = final_state.version;
            self.generation = final_state.generation;
            return;
        }
        if self.phase != Phase::Rest && self.generation != final_state.generation {
            // This session missed the REST between the previous action, whose
            // last phase it still shows, and the current one.
            self.phase = Phase::Rest;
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
                    }
                    finish(store);
                }
                Phase::WaitPending if !finished => {
                    if !self.pending.values().any(|e| e.version < current.version) {
                        finish(store);
                    }
                }
                Phase::WaitFlush if !finished && store.log_flushed() => {
                    store.persist_session(SessionRecord {
                        guid: self.guid,
                        serial: self.checkpoint_serial,
                        version: current.version - 1,
                    });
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
                Phase::PersistenceCallback if !finished => {
                    store.persistence_callback(self.checkpoint_serial);
                    finish(store);
                }
                _ => {}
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

    /// Completes pending operations on this thread. With `wait`, blocks until
    /// none remain and the session is back in REST. Returns true in that case.
    pub fn complete_pending(&mut self, wait: bool) -> bool {
        loop {
            if self.growing() {
                // Completions may touch the index; wait for growth to end.
                self.heavy_enter();
            }
            loop {
                self.store.hlog.try_complete_device();
                let batch = std::mem::take(&mut *self.responses.lock().unwrap());
                if batch.is_empty() {
                    break;
                }
                // Staged record reads can complete synchronously. Drain their
                // ready continuations before returning to the caller's work.
                for (id, result) in batch {
                    let disk = result
                        .ok()
                        .map(|bytes| DiskRecord::new(bytes, self.pending[&id].address));
                    let mode = self.entry_mode(&self.pending[&id]);
                    let slot = self.slot.as_ref().expect("live session");
                    let disk_pin = self.disk_pin;
                    let entry = self.pending.get_mut(&id).expect("pending entry");
                    let step = entry.op.resume(self.store, slot, mode, disk, disk_pin);
                    self.advance(id, step);
                }
            }
            self.refresh();
            if self.growing() {
                continue;
            }
            for id in std::mem::take(&mut self.retry) {
                let mode = self.entry_mode(&self.pending[&id]);
                let slot = self.slot.as_ref().expect("live session");
                let disk_pin = self.disk_pin;
                let entry = self.pending.get_mut(&id).expect("pending entry");
                let step = entry.op.retry(self.store, slot, mode, disk_pin);
                self.advance(id, step);
            }
            if self.pending.is_empty() && self.phase == Phase::Rest {
                return true;
            }
            if !wait {
                return false;
            }
            std::thread::yield_now();
        }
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
                if let Some(slot) = self.0.slot.take() {
                    self.0.store.epoch.release(slot);
                }
                if let Ok(mut guids) = self.0.store.active_guids.lock() {
                    guids.remove(&self.0.guid);
                }
            }
        }
        let guard = ReleaseGuard(self);
        // Like StopSession: finish outstanding work and any checkpoint first.
        // The guard ensures epoch slot and GUID cleanup even if a callback panics.
        guard.0.complete_pending(true);
    }
}
