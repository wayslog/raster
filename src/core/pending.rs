//! Pending operations (FASTER `AsyncIOContext`, retry requests and
//! `InternalContinuePending*`). They run only on the owning session thread.
use super::address::Address;
use super::epoch::SlotId;
use super::f2::DiskPin;
use super::hlog::HybridLog;
use super::kv::{DeleteContext, Key, KeyContext, ReadContext, RmwContext, UpsertContext, Value};
use super::record::{Layout, Record};
use super::store::{FasterKvCore, OpMode, Outcome, Status};
use std::sync::atomic::Ordering;

/// Pins `disk_pin` on the slow/disk path before issuing `read_async`.
/// Returns `false` if `begin` advanced before a fresh pin took effect (or if
/// `address` is already below the pinned floor), signalling the caller to retry.
#[cold]
#[inline(never)]
pub(crate) fn pin_for_disk(
    disk_pin: Option<DiskPin<'_>>,
    hlog: &HybridLog,
    address: Address,
) -> bool {
    let Some(pin) = disk_pin else {
        return true;
    };
    let (pinned, freshly_pinned) = super::f2::pin_log(pin, hlog);
    !((freshly_pinned && hlog.begin.load() != pinned) || address < pinned)
}

/// Releases an old-side checkpoint lock freshly acquired during `Phase::Prepare`
/// when an `Outcome::Disk` attempt is discarded to retry after `pin_for_disk` / `pin_log`.
#[cold]
#[inline(never)]
pub(crate) fn unlock_discarded_old_lock<K: Key, V: Value>(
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

/// Owned device bytes aligned to `align` (`8..=64`) with enough initialized
/// padding for record copies.
struct DiskBuffer {
    bytes: Vec<u8>,
    align: usize,
}

impl DiskBuffer {
    fn from_bytes(mut bytes: Vec<u8>, align: usize) -> Self {
        debug_assert!(align.is_power_of_two() && (8..=64).contains(&align));
        let padded = bytes.len().next_multiple_of(align);
        bytes.resize(padded, 0);
        if padded > 0 && bytes.as_ptr().align_offset(align) != 0 {
            // Reserve enough initialized space to align within the same allocation.
            bytes.resize(padded + align - 1, 0);
            let offset = bytes.as_ptr().align_offset(align);
            bytes.copy_within(..padded, offset);
        }
        Self { bytes, align }
    }

    fn as_mut_ptr(&mut self) -> *mut u8 {
        let ptr = self.bytes.as_mut_ptr();
        ptr.wrapping_add(ptr.align_offset(self.align))
    }
}

/// A record read from the device, owned in record-aligned, padded memory.
pub(crate) struct DiskRecord {
    buffer: DiskBuffer,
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
            buffer: DiskBuffer::from_bytes(bytes, align),
            len,
            address,
        }
    }

    pub(crate) fn record<K: Key, V: Value>(
        &mut self,
        page_size: u64,
    ) -> Result<Record<K, V>, DiskError> {
        debug_assert!(self.buffer.align >= Layout::<K, V>::RECORD_ALIGN);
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

pub(crate) struct PendingRead<C, F, const ABORT: bool> {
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
            let truncations = store.truncations.load(std::sync::atomic::Ordering::Acquire);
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
                    if !pin_for_disk(disk_pin, &store.hlog, address) {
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

pub(crate) struct PendingRmw<C, F, const CREATE: bool, const ABORT: bool> {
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
            && !pin_for_disk(disk_pin, &store.hlog, address)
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
                && !pin_for_disk(disk_pin, &store.hlog, address)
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
pub(crate) struct PendingRoutedHotRmw<C, F> {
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
            && !pin_for_disk(disk_pin, &store.hlog, address)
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
                && !pin_for_disk(disk_pin, &store.hlog, address)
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
pub(crate) struct PendingExternal {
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

pub(crate) struct PendingUpsert<C> {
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

pub(crate) struct PendingDelete<C, const FORCE: bool> {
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
