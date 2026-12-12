//! Pending operations (FASTER `AsyncIOContext`, retry requests and
//! `InternalContinuePending*`) and session pending-I/O driving.
//!
//! Pending operations run only on the owning session thread.
#[cfg(feature = "stats")]
use super::EntryStats;
use super::{Entry, MarkedLockGuard, PendingIoGuard, Response, Session};
use crate::common::epoch::SlotId;
use crate::common::notify::{CompletePendingFuture, drive_pending_wait};
use crate::common::reclaim::{DiskPin, pin_for_disk};
use crate::device::SECTOR;
use crate::device::aligned_buf::AlignedBuf;
use crate::store::FasterKvCore;
use crate::store::cpr_gate::OpMode;
use crate::store::ops::Outcome;
use crate::store::state::{Action, Phase};
use crate::types::address::Address;
use crate::types::kv::{
    DeleteContext, Key, KeyContext, ReadContext, RmwContext, UpsertContext, Value,
};
use crate::types::record::{Layout, Record};
use crate::types::status::Status;
use std::io;
use std::sync::atomic::Ordering;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;
#[cfg(feature = "stats")]
use std::time::Instant;

/// Releases an old-side checkpoint lock freshly acquired during `Phase::Prepare`
/// when an `Outcome::Disk` attempt is discarded to retry after `pin_for_disk` / `pin_log`.
#[cold]
#[inline(never)]
pub(super) fn unlock_discarded_old_lock<K: Key, V: Value>(
    store: &FasterKvCore<K, V>,
    hash: u64,
    marked: bool,
    mode: OpMode,
) {
    if marked && !mode.holds_old {
        store
            .locks()
            .expect("checkpoint locks exist outside REST")
            .unlock_old(hash);
    }
}

/// A record read from the device, owned in record-aligned, padded memory.
pub(crate) struct DiskRecord {
    buffer: AlignedBuf,
    len: usize,
    pub address: Address,
}

impl DiskRecord {
    #[cfg(test)]
    pub fn new(bytes: Vec<u8>, address: Address) -> Self {
        Self::new_aligned(bytes, address, 8)
    }

    pub fn new_aligned(bytes: Vec<u8>, address: Address, align: usize) -> Self {
        let len = bytes.len();
        Self {
            buffer: AlignedBuf::from_bytes_padded(&bytes, align),
            len,
            address,
        }
    }

    pub(crate) fn record<K: Key, V: Value>(
        &mut self,
        page_size: u64,
    ) -> Result<Record<K, V>, DiskError> {
        debug_assert!(self.buffer.align() >= Layout::<K, V>::RECORD_ALIGN);
        let limit = page_size.saturating_sub(self.address.offset()) as usize;
        if self.len < 8 {
            return Err(DiskError::Corruption);
        }
        // SAFETY: the aligned buffer owns len bytes; subsequent access is staged.
        let record = unsafe { Record::<K, V>::from_ptr(self.buffer.as_mut_ptr()) };
        let info = record.info();
        if info.is_null() || info.is_skip() {
            return Err(DiskError::Corruption);
        }
        // SAFETY: required_bytes accesses only headers present in len bytes.
        let needed =
            unsafe { record.required_bytes(self.len, limit) }.map_err(|_| DiskError::Corruption)?;
        if needed > self.len {
            return Err(DiskError::NeedMore(needed));
        }
        // SAFETY: `needed <= self.len` guarantees the complete aligned value
        // lies within the initialized disk buffer.
        if !info.tombstone() && !unsafe { V::validate_persisted_ptr(record.value_ptr()) } {
            return Err(DiskError::Corruption);
        }
        Ok(record)
    }
}

pub(crate) enum DiskError {
    NeedMore(usize),
    Corruption,
}

pub(crate) enum Step {
    Done,
    /// Read the record at this address next.
    Read {
        address: Address,
        len: usize,
        marked: bool,
    },
    /// Re-run the operation after the session refreshes.
    RetryLater {
        marked: bool,
    },
    /// Keep the pending entry (and any held old-side lock) alive in
    /// `Session::pending` while an external tier (e.g. F2 cold read) completes.
    Park {
        marked: bool,
    },
}

impl Step {
    fn from_outcome<K, V>(outcome: Outcome, done: impl FnOnce(Status)) -> Self {
        match outcome {
            Outcome::Done(status) => {
                done(status);
                Step::Done
            }
            Outcome::Disk {
                address, marked, ..
            } => Step::Read {
                address,
                len: Layout::<K, V>::min_io_size(),
                marked,
            },
            Outcome::RetryLater { marked } => Step::RetryLater { marked },
            // Marked requests never shift; be conservative if one does.
            Outcome::Shift => Step::RetryLater { marked: false },
        }
    }
}

pub(crate) trait PendingOp<K: Key, V: Value> {
    fn hash(&self) -> u64;
    /// Continues with the record read at the requested address, or `None` on I/O failure.
    fn resume(
        &mut self,
        store: &FasterKvCore<K, V>,
        slot: &SlotId,
        mode: OpMode,
        record: Option<DiskRecord>,
        disk_pin: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Step;
    /// Re-runs an operation queued with `Step::RetryLater`.
    fn retry(
        &mut self,
        store: &FasterKvCore<K, V>,
        slot: &SlotId,
        mode: OpMode,
        disk_pin: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Step;
}

/// Where a disk lookup for `key` landed.
enum Lookup<V> {
    // The value pointer remains valid only while the disk record is borrowed.
    Found(*const V, bool),
    Previous(Address),
    Missing,
    NeedMore(usize),
    Failed(Status),
}

fn lookup<K: Key, V: Value, C: KeyContext<K>>(
    store: &FasterKvCore<K, V>,
    ctx: &C,
    disk: &mut Option<DiskRecord>,
    begin: Address,
) -> Lookup<V> {
    let current = disk.as_ref().map_or(Address::INVALID, |d| d.address);
    let record = match disk.as_mut() {
        None => return Lookup::Failed(Status::IoError),
        Some(disk) => match disk.record::<K, V>(store.hlog.page_size()) {
            Ok(record) => record,
            Err(DiskError::NeedMore(len)) => return Lookup::NeedMore(len),
            Err(DiskError::Corruption) => return Lookup::Failed(Status::Corruption),
        },
    };
    let info = record.info();
    if info.is_null() {
        return Lookup::Failed(Status::Corruption);
    }
    // SAFETY: the record was fully written before its page was flushed.
    if unsafe { ctx.key_equals_ptr(record.key_ptr()) } {
        // SAFETY: as above; the buffer lives as long as `disk`.
        let value = unsafe { record.value_ptr() };
        return Lookup::Found(value, info.tombstone());
    }
    let previous = info.previous();
    if !store.valid_previous(previous, current) {
        return Lookup::Failed(Status::Corruption);
    }
    if previous >= begin {
        Lookup::Previous(previous)
    } else {
        Lookup::Missing
    }
}

pub(super) struct PendingRead<C, F, const ABORT: bool> {
    pub ctx: C,
    pub complete: F,
    /// Index entry seen when the read went to the device; the record found
    /// is cached only if the entry is still unchanged.
    pub observed: Address,
    /// Begin-address shifts seen when the read was issued. If the chain walk
    /// runs off the log after a shift, compaction may have moved the record
    /// to the tail, so the read restarts from the index.
    pub truncations: u64,
    /// A cold read keeps the data-log boundary paired with its index lookup.
    pub cold_begin: Option<Address>,
}

impl<K: Key, V: Value, C: ReadContext<K, V>, F: FnMut(&mut C, Status), const ABORT: bool>
    PendingOp<K, V> for PendingRead<C, F, ABORT>
{
    fn hash(&self) -> u64 {
        self.ctx.key_hash()
    }

    fn resume(
        &mut self,
        store: &FasterKvCore<K, V>,
        _: &SlotId,
        mode: OpMode,
        mut disk: Option<DiskRecord>,
        _: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] _: &mut u32,
    ) -> Step {
        let address = disk.as_ref().map_or(Address::INVALID, |disk| disk.address);
        let begin = self.cold_begin.unwrap_or_else(|| store.hlog.begin.load());
        let lookup = lookup(store, &self.ctx, &mut disk, begin);
        if self.cold_begin.is_none()
            && matches!(lookup, Lookup::Missing | Lookup::Failed(Status::IoError))
        {
            let truncations = store.truncations.load(Ordering::Acquire);
            if truncations != self.truncations {
                self.truncations = truncations;
                return Step::RetryLater {
                    marked: mode.holds_old,
                };
            }
        }
        let status = match lookup {
            Lookup::Found(_, true) => {
                if ABORT {
                    Status::Aborted
                } else {
                    Status::NotFound
                }
            }
            Lookup::Missing => Status::NotFound,
            Lookup::Found(value, false) => {
                // SAFETY: The disk buffer owns the complete immutable value.
                unsafe { self.ctx.get_from_log(value, false) };
                if store.read_cache.is_some()
                    && let Some(record) = disk
                        .as_mut()
                        .and_then(|disk| disk.record::<K, V>(store.hlog.page_size()).ok())
                {
                    let _ = store.insert_cached(self.observed, &record, false);
                }
                Status::Ok
            }
            Lookup::Previous(address) => {
                return Step::Read {
                    address,
                    len: Layout::<K, V>::min_io_size(),
                    marked: mode.holds_old,
                };
            }
            Lookup::NeedMore(len) => {
                return Step::Read {
                    address,
                    len,
                    marked: mode.holds_old,
                };
            }
            Lookup::Failed(status) => status,
        };
        (self.complete)(&mut self.ctx, status);
        Step::Done
    }

    fn retry(
        &mut self,
        store: &FasterKvCore<K, V>,
        _: &SlotId,
        mode: OpMode,
        disk_pin: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] _: &mut u32,
    ) -> Step {
        loop {
            let truncations = store.truncations.load(Ordering::Acquire);
            let outcome = store.internal_read::<ABORT, C>(&mut self.ctx, mode);
            match outcome {
                Outcome::Done(Status::NotFound)
                    if store.truncations.load(Ordering::Acquire) != truncations =>
                {
                    continue;
                }
                Outcome::Disk {
                    address,
                    observed,
                    marked,
                } => {
                    if !pin_for_disk(disk_pin, &store.hlog.begin, address) {
                        unlock_discarded_old_lock(store, self.ctx.key_hash(), marked, mode);
                        continue;
                    }
                    self.observed = observed;
                    self.truncations = truncations;
                    return Step::from_outcome::<K, V>(outcome, |status| {
                        (self.complete)(&mut self.ctx, status)
                    });
                }
                _ => {
                    return Step::from_outcome::<K, V>(outcome, |status| {
                        (self.complete)(&mut self.ctx, status)
                    });
                }
            }
        }
    }
}

pub(super) struct PendingRmw<C, F, const CREATE: bool, const ABORT: bool> {
    pub ctx: C,
    pub complete: F,
    pub observed: Address,
}

impl<
    K: Key,
    V: Value,
    C: RmwContext<K, V>,
    F: FnMut(&mut C, Status),
    const CREATE: bool,
    const ABORT: bool,
> PendingOp<K, V> for PendingRmw<C, F, CREATE, ABORT>
{
    fn hash(&self) -> u64 {
        self.ctx.key_hash()
    }

    fn resume(
        &mut self,
        store: &FasterKvCore<K, V>,
        slot: &SlotId,
        mode: OpMode,
        mut disk: Option<DiskRecord>,
        disk_pin: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Step {
        let address = disk.as_ref().map_or(Address::INVALID, |disk| disk.address);
        let outcome = match lookup(store, &self.ctx, &mut disk, store.hlog.begin.load()) {
            Lookup::Found(value, tombstone) => {
                // SAFETY: The disk buffer stays live through the append.
                unsafe {
                    store.rmw_from_disk::<CREATE, ABORT, C>(
                        slot,
                        &mut self.ctx,
                        mode,
                        self.observed,
                        Some((value, tombstone)),
                        #[cfg(feature = "stats")]
                        invalidations,
                    )
                }
            }
            Lookup::Missing => {
                // SAFETY: `None` carries no pointer.
                unsafe {
                    store.rmw_from_disk::<CREATE, ABORT, C>(
                        slot,
                        &mut self.ctx,
                        mode,
                        self.observed,
                        None,
                        #[cfg(feature = "stats")]
                        invalidations,
                    )
                }
            }
            Lookup::Previous(address) => {
                return Step::Read {
                    address,
                    len: Layout::<K, V>::min_io_size(),
                    marked: mode.holds_old,
                };
            }
            Lookup::NeedMore(len) => {
                return Step::Read {
                    address,
                    len,
                    marked: mode.holds_old,
                };
            }
            Lookup::Failed(status) => Outcome::Done(status),
        };
        if let Outcome::Disk {
            address, marked, ..
        } = outcome
            && !pin_for_disk(disk_pin, &store.hlog.begin, address)
        {
            unlock_discarded_old_lock(store, self.ctx.key_hash(), marked, mode);
            return self.retry(
                store,
                slot,
                mode,
                disk_pin,
                #[cfg(feature = "stats")]
                invalidations,
            );
        }
        self.step(outcome)
    }

    fn retry(
        &mut self,
        store: &FasterKvCore<K, V>,
        slot: &SlotId,
        mode: OpMode,
        disk_pin: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Step {
        loop {
            let outcome = store.internal_rmw::<CREATE, ABORT, C>(
                slot,
                &mut self.ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            );
            if let Outcome::Disk {
                address, marked, ..
            } = outcome
                && !pin_for_disk(disk_pin, &store.hlog.begin, address)
            {
                unlock_discarded_old_lock(store, self.ctx.key_hash(), marked, mode);
                continue;
            }
            return self.step(outcome);
        }
    }
}

impl<C, F: FnMut(&mut C, Status), const CREATE: bool, const ABORT: bool>
    PendingRmw<C, F, CREATE, ABORT>
{
    fn step<K: Key, V: Value>(&mut self, outcome: Outcome) -> Step
    where
        C: RmwContext<K, V>,
    {
        if let Outcome::Disk { observed, .. } = outcome {
            self.observed = observed;
        }
        Step::from_outcome::<K, V>(outcome, |status| (self.complete)(&mut self.ctx, status))
    }
}

/// Hot-tier pending RMW for F2 routed operations (`CREATE = false, ABORT = true`).
///
/// When the hot lookup finishes with `NotFound` or `Aborted`, this hands off to
/// `on_fallback` and returns `Step::Park` so the entry's version and any held
/// old-side checkpoint lock stay alive in `hot.pending` across the cold-read handoff.
pub(super) struct PendingRoutedHotRmw<C, F> {
    pub id: u64,
    pub ctx: C,
    pub on_fallback: F,
    pub observed: Address,
    pub begin: Address,
    pub head: Address,
}

impl<K: Key, V: Value, C: RmwContext<K, V>, F: FnMut(u64, Address, Address, &mut C, Status)>
    PendingOp<K, V> for PendingRoutedHotRmw<C, F>
{
    fn hash(&self) -> u64 {
        self.ctx.key_hash()
    }

    fn resume(
        &mut self,
        store: &FasterKvCore<K, V>,
        slot: &SlotId,
        mode: OpMode,
        mut disk: Option<DiskRecord>,
        disk_pin: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Step {
        let address = disk.as_ref().map_or(Address::INVALID, |disk| disk.address);
        let outcome = match lookup(store, &self.ctx, &mut disk, store.hlog.begin.load()) {
            Lookup::Found(value, tombstone) => {
                // SAFETY: The disk buffer stays live through the append.
                unsafe {
                    store.rmw_from_disk::<false, true, C>(
                        slot,
                        &mut self.ctx,
                        mode,
                        self.observed,
                        Some((value, tombstone)),
                        #[cfg(feature = "stats")]
                        invalidations,
                    )
                }
            }
            Lookup::Missing => {
                // SAFETY: `None` carries no pointer.
                unsafe {
                    store.rmw_from_disk::<false, true, C>(
                        slot,
                        &mut self.ctx,
                        mode,
                        self.observed,
                        None,
                        #[cfg(feature = "stats")]
                        invalidations,
                    )
                }
            }
            Lookup::Previous(address) => {
                return Step::Read {
                    address,
                    len: Layout::<K, V>::min_io_size(),
                    marked: mode.holds_old,
                };
            }
            Lookup::NeedMore(len) => {
                return Step::Read {
                    address,
                    len,
                    marked: mode.holds_old,
                };
            }
            Lookup::Failed(status) => Outcome::Done(status),
        };
        if let Outcome::Disk {
            address, marked, ..
        } = outcome
            && !pin_for_disk(disk_pin, &store.hlog.begin, address)
        {
            unlock_discarded_old_lock(store, self.ctx.key_hash(), marked, mode);
            return self.retry(
                store,
                slot,
                mode,
                disk_pin,
                #[cfg(feature = "stats")]
                invalidations,
            );
        }
        self.step(mode, outcome)
    }

    fn retry(
        &mut self,
        store: &FasterKvCore<K, V>,
        slot: &SlotId,
        mode: OpMode,
        disk_pin: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Step {
        loop {
            let hash = self.ctx.key_hash();
            self.begin = store.hlog.begin.load();
            self.head = store.index.find(hash).map_or(Address::INVALID, |s| {
                store.skip_read_cache(s.entry.address())
            });
            let outcome = store.internal_rmw::<false, true, C>(
                slot,
                &mut self.ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            );
            if let Outcome::Disk {
                address, marked, ..
            } = outcome
                && !pin_for_disk(disk_pin, &store.hlog.begin, address)
            {
                unlock_discarded_old_lock(store, hash, marked, mode);
                continue;
            }
            return self.step(mode, outcome);
        }
    }
}

impl<C, F: FnMut(u64, Address, Address, &mut C, Status)> PendingRoutedHotRmw<C, F> {
    fn step<K: Key, V: Value>(&mut self, mode: OpMode, outcome: Outcome) -> Step
    where
        C: RmwContext<K, V>,
    {
        match outcome {
            Outcome::Done(status @ (Status::NotFound | Status::Aborted)) => {
                (self.on_fallback)(self.id, self.begin, self.head, &mut self.ctx, status);
                Step::Park {
                    marked: mode.holds_old,
                }
            }
            Outcome::Done(status) => {
                self.ctx.on_complete(status);
                Step::Done
            }
            Outcome::Disk {
                address,
                observed,
                marked,
            } => {
                self.observed = observed;
                Step::Read {
                    address,
                    len: Layout::<K, V>::min_io_size(),
                    marked,
                }
            }
            Outcome::RetryLater { marked } => Step::RetryLater { marked },
            Outcome::Shift => Step::RetryLater {
                marked: mode.holds_old,
            },
        }
    }
}

/// Placeholder entry kept in `Session::pending` while an external tier
/// (F2 cold read or routed publish retry) finishes.
pub(super) struct PendingExternal {
    pub hash: u64,
    pub on_retry: Option<Box<dyn FnMut()>>,
}

impl<K: Key, V: Value> PendingOp<K, V> for PendingExternal {
    fn hash(&self) -> u64 {
        self.hash
    }

    fn resume(
        &mut self,
        _: &FasterKvCore<K, V>,
        _: &SlotId,
        _: OpMode,
        _: Option<DiskRecord>,
        _: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] _: &mut u32,
    ) -> Step {
        unreachable!("external pending ops do not issue hot disk reads")
    }

    fn retry(
        &mut self,
        _: &FasterKvCore<K, V>,
        _: &SlotId,
        mode: OpMode,
        _: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] _: &mut u32,
    ) -> Step {
        if let Some(callback) = self.on_retry.as_mut() {
            callback();
        }
        Step::Park {
            marked: mode.holds_old,
        }
    }
}

pub(super) struct PendingUpsert<C> {
    pub ctx: C,
}

impl<K: Key, V: Value, C: UpsertContext<K, V>> PendingOp<K, V> for PendingUpsert<C> {
    fn hash(&self) -> u64 {
        self.ctx.key_hash()
    }

    fn resume(
        &mut self,
        _: &FasterKvCore<K, V>,
        _: &SlotId,
        _: OpMode,
        _: Option<DiskRecord>,
        _: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] _: &mut u32,
    ) -> Step {
        unreachable!("blind upserts never read the device")
    }

    fn retry(
        &mut self,
        store: &FasterKvCore<K, V>,
        slot: &SlotId,
        mode: OpMode,
        _: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Step {
        let outcome = store.internal_upsert(
            slot,
            &mut self.ctx,
            mode,
            #[cfg(feature = "stats")]
            invalidations,
        );
        Step::from_outcome::<K, V>(outcome, |status| self.ctx.on_complete(status))
    }
}

pub(super) struct PendingDelete<C, const FORCE: bool> {
    pub ctx: C,
}

impl<K: Key, V: Value, C: DeleteContext<K>, const FORCE: bool> PendingOp<K, V>
    for PendingDelete<C, FORCE>
{
    fn hash(&self) -> u64 {
        self.ctx.key_hash()
    }

    fn resume(
        &mut self,
        _: &FasterKvCore<K, V>,
        _: &SlotId,
        _: OpMode,
        _: Option<DiskRecord>,
        _: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] _: &mut u32,
    ) -> Step {
        unreachable!("deletes never read the device")
    }

    fn retry(
        &mut self,
        store: &FasterKvCore<K, V>,
        slot: &SlotId,
        mode: OpMode,
        _: Option<DiskPin<'_>>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Step {
        let outcome = store.internal_delete::<FORCE, C>(
            slot,
            &self.ctx,
            mode,
            #[cfg(feature = "stats")]
            invalidations,
        );
        Step::from_outcome::<K, V>(outcome, |status| self.ctx.on_complete(status))
    }
}

impl<'a, K: Key, V: Value> Session<'a, K, V> {
    #[cold]
    pub(super) fn suspend_tracked(
        &mut self,
        outcome: Outcome,
        op: impl PendingOp<K, V> + 'static,
        lock_guard: MarkedLockGuard<'_, K, V>,
        #[cfg(feature = "stats")] tracked: Option<(crate::stats::StatsOpKind, u32)>,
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
    pub(super) fn suspend_with_entry_stats(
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
            let sector_end = (address.offset() + len as u64).next_multiple_of(SECTOR);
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
                        .unwrap_or_else(PoisonError::into_inner)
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

    pub(super) fn advance(&mut self, id: u64, step: Step) {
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
    pub(super) fn entry_mode(&self, entry: &Entry<K, V>) -> OpMode {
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
            return false;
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
                        .unwrap_or_else(PoisonError::into_inner)
                        .extend(&mut self.remaining);
                }
            }
        }
        let mut progressed = false;
        loop {
            self.store.hlog.try_complete_device();
            let batch = std::mem::take(
                &mut *self
                    .responses
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner),
            );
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
        let was_growing = self.growing();
        self.refresh();
        if self.growing() {
            return false;
        }
        if was_growing && !self.pending.is_empty() {
            self.drain_responses();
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
    /// configured [`crate::device::Device`] completes callbacks from an I/O thread
    /// (as `FileDevice`, `IoUringDevice`, and `NullDevice` do) rather than
    /// requiring continuous `try_complete()` polling.
    pub fn complete_pending_wait(&mut self, timeout: Option<Duration>) -> bool {
        drive_pending_wait(self, timeout)
    }

    /// Returns a runtime-agnostic [`std::future::Future`] that drives pending
    /// operations to completion using [`std::task::Waker`] notifications from
    /// async device I/O callbacks.
    ///
    /// `Session` remains thread-pinned (`!Send`), matching ADR-0001; use this
    /// inside a single-threaded executor or Tokio `LocalSet` (or a dedicated
    /// worker thread for multi-threaded runtimes). Dropping the future before
    /// completion clears its registered waker cleanly.
    pub fn complete_pending_future(&mut self) -> CompletePendingFuture<'_, Self> {
        CompletePendingFuture::new(self)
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

#[cfg(test)]
mod disk_record_tests {
    use super::*;

    fn short_record() -> Vec<u8> {
        let mut bytes = vec![0xff; 24];
        bytes[..8].copy_from_slice(&(1u64 << 48).to_le_bytes());
        bytes[8..16].copy_from_slice(&42u64.to_le_bytes());
        bytes[16] = 7;
        bytes.truncate(17);
        bytes
    }

    #[test]
    fn owned_device_bytes_zero_padding_before_full_record_copy() {
        let mut disk = DiskRecord::new(short_record(), Address::new(0, 64));
        let record = match disk.record::<u64, u8>(4096) {
            Ok(record) => record,
            Err(_) => panic!("complete device record must be accepted"),
        };
        // SAFETY: record() verified all headers and payload, with initialized padding.
        unsafe {
            assert_eq!(*record.key(), 42);
            assert_eq!(*record.value(), 7);
            assert_eq!(record.size(), 24);
            assert_eq!(*disk.buffer.as_mut_ptr().cast::<u64>().add(2), 7);
        }
    }

    #[test]
    fn initialized_padding_does_not_count_as_received_device_bytes() {
        let mut disk = DiskRecord::new(short_record(), Address::new(0, 64));
        assert!(matches!(
            disk.record::<u64, u32>(4096),
            Err(DiskError::NeedMore(20))
        ));
        let mut empty = DiskRecord::new(Vec::new(), Address::new(0, 64));
        assert!(matches!(
            empty.record::<u64, u8>(4096),
            Err(DiskError::Corruption)
        ));
    }
}
