//! A disk-backed index of record-chain heads, stored in a nested FasterKv.

use super::address::Address;
use super::cpr::{IndexCallback, LogCallback};
use super::device::DeviceOptions;
use super::guid::Guid;
use super::hlog::{FIRST_VALID_OFFSET, LogConfig};
use super::recovery::RecoveryInfo;
use super::{
    FasterKv, Key, KeyContext, ReadContext, RmwContext, RmwOptions, Session, Status, StoreConfig,
    Value, ValueSlot,
};
use crate::common::notify::{__sealed::PendingDriver, CompletePendingFuture, PendingNotifier};
use crate::common::reclaim::DiskPin;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

const SLOTS: usize = 32;
const OUTER_TAG_BITS: u32 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdIndexEntry {
    Empty,
    Reserved,
    Published(Address),
}

impl ColdIndexEntry {
    fn word(self) -> Result<u64, Status> {
        match self {
            Self::Empty => Ok(0),
            Self::Reserved => Ok(Address::INVALID.control()),
            Self::Published(address)
                if address >= Address::new(0, FIRST_VALID_OFFSET)
                    && address <= Address::MAX
                    && address.offset().is_multiple_of(8) =>
            {
                Ok(address.control())
            }
            Self::Published(_) => Err(Status::InvalidArgument),
        }
    }

    fn decode(word: u64) -> Result<Self, Status> {
        if word == 0 {
            return Ok(Self::Empty);
        }
        if word == Address::INVALID.control() {
            return Ok(Self::Reserved);
        }
        let entry = Self::Published(Address::from_control(word));
        if entry.word() == Ok(word) {
            Ok(entry)
        } else {
            Err(Status::Corruption)
        }
    }
}

/// An update to one slot. `Set` is the unconditional update used by replay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdIndexUpdate {
    Reserve,
    CompareExchange {
        expected: ColdIndexEntry,
        address: Address,
    },
    Set(Address),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdIndexOutcome {
    Entry(ColdIndexEntry),
    Conflict(ColdIndexEntry),
}

pub type ColdIndexResult = Result<ColdIndexOutcome, Status>;

pub struct ColdIndex {
    store: FasterKv<ChunkKey, Chunk>,
    #[cfg(feature = "stats")]
    stats: std::sync::Arc<super::stats::ColdIndexStatsCounters>,
}

impl ColdIndex {
    /// Opens the index's own log and checkpoint directories beneath `root`.
    pub fn open(root: &Path, buckets: u64, log: LogConfig) -> io::Result<Self> {
        Self::open_with_pre_allocate(root, buckets, log, false)
    }

    /// Opens the index with explicit frame pre-allocation control.
    pub fn open_with_pre_allocate(
        root: &Path,
        buckets: u64,
        log: LogConfig,
        pre_allocate: bool,
    ) -> io::Result<Self> {
        Self::open_with_options(
            root,
            buckets,
            log,
            DeviceOptions {
                pre_allocate,
                ..DeviceOptions::default()
            },
        )
    }

    /// Opens the index with explicit device and frame allocation options.
    pub fn open_with_options(
        root: &Path,
        buckets: u64,
        log: LogConfig,
        options: DeviceOptions,
    ) -> io::Result<Self> {
        Self::open_with_sessions(root, buckets, log, options, super::epoch::MAX_SLOTS)
    }

    pub(crate) fn open_with_sessions(
        root: &Path,
        buckets: u64,
        log: LogConfig,
        options: DeviceOptions,
        max_sessions: usize,
    ) -> io::Result<Self> {
        if !buckets.is_power_of_two() || buckets > i32::MAX as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cold index bucket count must be a power of two below 2^31",
            ));
        }
        Ok(Self {
            store: FasterKv::open(StoreConfig {
                index_buckets: buckets,
                filepath: Some(root.join("log")),
                checkpoint_dir: Some(root.join("checkpoints")),
                pre_allocate: options.pre_allocate,
                direct: options.direct,
                segment_bits: options.segment_bits,
                io_threads: options.io_threads,
                io_backend: options.io_backend,
                max_pending_ios: options.max_pending_ios,
                max_open_segments: options.max_open_segments,
                max_sessions,
                log,
                ..StoreConfig::default()
            })?,
            #[cfg(feature = "stats")]
            stats: std::sync::Arc::default(),
        })
    }

    #[cfg(test)]
    pub(crate) fn open_with_segment_bits(
        root: &Path,
        buckets: u64,
        log: LogConfig,
        segment_bits: u32,
    ) -> io::Result<Self> {
        if !buckets.is_power_of_two() || buckets > i32::MAX as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cold index bucket count must be a power of two below 2^31",
            ));
        }
        let device =
            super::device::FileDevice::open_with(root.join("log"), segment_bits, 2, false)?;
        Ok(Self {
            store: FasterKv::with_device(
                StoreConfig {
                    index_buckets: buckets,
                    checkpoint_dir: Some(root.join("checkpoints")),
                    log,
                    ..StoreConfig::default()
                },
                std::sync::Arc::new(device),
            ),
            #[cfg(feature = "stats")]
            stats: std::sync::Arc::default(),
        })
    }

    pub(crate) fn checkpoint_dirs(&self) -> &super::checkpoint::CheckpointDirs {
        self.store
            .inner
            .dirs
            .as_ref()
            .expect("cold index checkpoint directories")
    }

    /// Prunes retired cold-index checkpoint directories, keeping `keep` and any
    /// currently in-flight checkpoint. Returns the number of unique checkpoint
    /// tokens removed.
    pub fn prune_checkpoints_except(&self, keep: &[Guid]) -> io::Result<usize> {
        self.store.prune_checkpoints_except(keep)
    }

    pub(crate) fn log(&self) -> &super::hlog::HybridLog {
        &self.store.inner.hlog
    }

    pub(crate) fn epoch_user_capacity(&self) -> usize {
        self.store.inner.epoch.user_slot_capacity()
    }

    pub(crate) fn epoch_diagnostics(&self, min_lag: u64) -> super::epoch::EpochDiagnostics {
        self.store.epoch_diagnostics(min_lag)
    }

    pub(crate) fn pending_phase_sessions(&self) -> Vec<Guid> {
        self.store.pending_phase_sessions()
    }

    pub(crate) fn try_start_session_with_guid_result(
        &self,
        guid: Guid,
    ) -> Result<ColdIndexSession<'_>, super::session::AdmitErr> {
        let session = super::session::Session::try_new_result(&self.store.inner, guid, 0)?;
        Ok(ColdIndexSession {
            session,
            mask: self.store.inner.index.buckets() - 1,
            #[cfg(feature = "stats")]
            stats: self.stats.clone(),
        })
    }

    /// Number of asynchronous read I/Os currently in flight on the cold index.
    pub fn pending_ios(&self) -> usize {
        self.store.pending_ios()
    }

    /// Advances only past blocks no longer referenced by the in-memory index.
    #[cfg(test)]
    pub(crate) fn reclaim_prefix(&self) {
        let head = self.store.inner.hlog.safe_head();
        let begin = self.store.inner.index.table().oldest_entry(head);
        self.store.inner.hlog.begin.monotonic_update(begin);
    }

    pub fn try_start_session(&self) -> Option<ColdIndexSession<'_>> {
        Some(ColdIndexSession {
            session: self.store.try_start_session()?,
            mask: self.store.inner.index.buckets() - 1,
            #[cfg(feature = "stats")]
            stats: self.cold_stats().clone(),
        })
    }

    pub fn continue_session(&self, guid: Guid) -> Option<(ColdIndexSession<'_>, u64)> {
        let (session, serial) = self.store.continue_session(guid)?;
        Some((
            ColdIndexSession {
                session,
                mask: self.store.inner.index.buckets() - 1,
                #[cfg(feature = "stats")]
                stats: self.cold_stats().clone(),
            },
            serial,
        ))
    }

    #[cfg(feature = "stats")]
    fn cold_stats(&self) -> &std::sync::Arc<super::stats::ColdIndexStatsCounters> {
        &self.stats
    }

    #[cfg(feature = "stats")]
    pub fn enable_stats_collection(&self) {
        self.cold_stats().set_enabled(true);
        self.store.enable_stats_collection();
    }

    #[cfg(feature = "stats")]
    pub fn disable_stats_collection(&self) {
        self.cold_stats().set_enabled(false);
        self.store.disable_stats_collection();
    }

    #[cfg(feature = "stats")]
    pub fn stats_collection_enabled(&self) -> bool {
        self.cold_stats().enabled()
    }

    #[cfg(feature = "stats")]
    pub fn stats(&self) -> super::stats::ColdIndexOpStats {
        self.cold_stats().snapshot(self.store.stats())
    }

    #[cfg(feature = "stats")]
    pub fn reset_stats(&self) {
        self.cold_stats().reset();
        self.store.reset_stats();
    }

    #[cfg(feature = "stats")]
    pub fn print_stats(&self) {
        let _ = self.write_stats(&mut std::io::stderr().lock());
    }

    #[cfg(feature = "stats")]
    pub fn write_stats(&self, w: &mut (impl std::io::Write + ?Sized)) -> std::io::Result<()> {
        write!(w, "{}", self.stats())
    }

    pub fn checkpoint(
        &self,
        index: Option<IndexCallback>,
        log: Option<LogCallback>,
    ) -> Option<Guid> {
        self.store.checkpoint(index, log)
    }

    pub(crate) fn checkpoint_with_hooks(
        &self,
        index: Option<IndexCallback>,
        log: Option<LogCallback>,
        on_rest: Option<super::cpr::OnRestCallback>,
    ) -> Option<Guid> {
        self.store
            .inner
            .checkpoint_with_hooks(index, log, None, on_rest)
    }

    pub(crate) fn advance_abandoned_if_empty(&self) {
        self.store.inner.advance_abandoned_if_empty();
    }

    pub fn recover(&mut self, token: Guid) -> Result<RecoveryInfo, Status> {
        self.store.recover(token, token)
    }

    /// Bucket chain-head histogram for the cold index's in-memory hash table.
    pub fn index_distribution(&self) -> Result<std::collections::BTreeMap<usize, usize>, Status> {
        self.store.index_distribution()
    }

    /// Waits for all already-initiated read-only page flushes on the cold
    /// index log to reach the backing device.
    pub fn wait_for_flushes(&self) -> Result<(), Status> {
        self.store.wait_for_flushes()
    }
}

pub struct ColdIndexSession<'a> {
    session: Session<'a, ChunkKey, Chunk>,
    mask: u64,
    #[cfg(feature = "stats")]
    stats: std::sync::Arc<super::stats::ColdIndexStatsCounters>,
}

impl PendingDriver for ColdIndexSession<'_> {
    fn register_waker(&self, waker: &std::task::Waker) {
        PendingDriver::register_waker(&self.session, waker);
    }

    fn clear_waker(&self) {
        PendingDriver::clear_waker(&self.session);
    }

    fn notifier_seq(&self) -> u64 {
        PendingDriver::notifier_seq(&self.session)
    }

    fn wait_notifier(&self, seen_seq: u64, timeout: Option<std::time::Duration>) {
        PendingDriver::wait_notifier(&self.session, seen_seq, timeout);
    }

    fn step_nonblocking(&mut self) -> bool {
        PendingDriver::step_nonblocking(&mut self.session)
    }

    fn should_yield_immediately(&self) -> bool {
        PendingDriver::should_yield_immediately(&self.session)
    }

    fn in_phase_barrier(&self) -> bool {
        PendingDriver::in_phase_barrier(&self.session)
    }

    fn has_in_flight_disk_io(&self) -> bool {
        PendingDriver::has_in_flight_disk_io(&self.session)
    }
}

impl<'a> ColdIndexSession<'a> {
    pub fn guid(&self) -> Guid {
        self.session.guid()
    }

    pub fn refresh(&mut self) {
        self.session.refresh();
    }

    pub(crate) fn park_epoch(&self) {
        self.session.park_epoch();
    }

    pub(crate) fn epoch_scope(&self) -> super::epoch::EpochGuard<'a> {
        self.session.epoch_scope()
    }

    pub(crate) fn pending_count(&self) -> usize {
        self.session.pending_count()
    }

    pub(crate) fn in_checkpoint(&self) -> bool {
        self.session.in_checkpoint()
    }

    pub(crate) fn set_disk_pin(&mut self, pin: DiskPin<'a>) {
        self.session.set_disk_pin(pin);
    }

    pub(crate) fn set_notifier(&mut self, notifier: std::sync::Arc<PendingNotifier>) {
        self.session.set_notifier(notifier);
    }

    pub(crate) fn has_in_flight_disk_io(&self) -> bool {
        self.session.has_in_flight_disk_io()
    }

    pub(crate) fn has_retry(&self) -> bool {
        self.session.has_retry()
    }

    /// Compacts `[begin, safe_head)` of the cold index log, advances `begin`,
    /// and reclaims inner hash table entries below the new boundary.
    ///
    /// Callers must hold an active (unparked) epoch scope on this session.
    pub(crate) fn compact_prefix(&mut self, threads: usize) -> Result<Address, Status> {
        debug_assert!(
            self.session.is_epoch_protected(),
            "ColdIndexSession::compact_prefix requires an active epoch scope"
        );
        let store = self.session.store();
        let begin = store.hlog.begin.load();
        let until = store.hlog.safe_head().max(begin);
        if until == begin {
            return Ok(begin);
        }
        let result = self.session.compact(until, false, threads, false)?;
        // Bump truncations strictly before advancing `begin` so concurrent
        // lookups that read an old entry retry instead of returning NotFound.
        store.truncations.fetch_add(1, Ordering::AcqRel);
        if store.hlog.begin.monotonic_update(result.until) {
            let mut retired = super::index::RetiredBuckets::default();
            for chunk in 0..store.index.chunks() {
                store.index.garbage_collect_chunk(
                    chunk,
                    result.until,
                    &|entry| store.skip_read_cache(entry),
                    &mut retired,
                );
            }
            store.index.retire_buckets(&store.epoch, retired);
        }
        Ok(store.hlog.begin.load())
    }

    pub fn complete_pending(&mut self, wait: bool) -> bool {
        self.session.complete_pending(wait)
    }

    /// Non-busy-spin bounded wait for pending cold-index operations.
    pub fn complete_pending_wait(&mut self, timeout: Option<std::time::Duration>) -> bool {
        self.session.complete_pending_wait(timeout)
    }

    /// Runtime-agnostic `Future` driving pending cold-index operations via `Waker`.
    pub fn complete_pending_future(&mut self) -> CompletePendingFuture<'_, Self> {
        CompletePendingFuture::new(self)
    }

    /// Returns the outcome immediately or calls `complete` once after Pending.
    pub fn lookup<F>(&mut self, hash: u64, serial: u64, complete: F) -> ColdIndexResult
    where
        F: FnOnce(ColdIndexResult) + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let tracker = self.stats.enabled().then(|| self.stats.clone());
        #[cfg(feature = "stats")]
        if let Some(ref s) = tracker {
            s.record_find_call();
        }
        #[cfg(feature = "stats")]
        let complete = {
            let tracker = tracker.clone();
            move |res: ColdIndexResult| {
                if let Some(ref s) = tracker
                    && matches!(
                        res,
                        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(_)))
                    )
                {
                    s.record_find_success();
                }
                complete(res);
            }
        };
        let mut request = Request::new(hash, self.mask, Change::Read, complete);
        let status = self.session.read_configured::<false, true, _, _>(
            &mut request,
            serial,
            ReadContext::on_complete,
        );
        let res = request.result(status);
        #[cfg(feature = "stats")]
        if let Some(ref s) = tracker
            && matches!(
                res,
                Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(_)))
            )
        {
            s.record_find_success();
        }
        res
    }

    /// Uses the same completion contract as lookup. A CAS conflict returns
    /// the entry observed by the update.
    pub fn update<F>(
        &mut self,
        hash: u64,
        update: ColdIndexUpdate,
        serial: u64,
        complete: F,
    ) -> ColdIndexResult
    where
        F: FnOnce(ColdIndexResult) + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let tracker = self.stats.enabled().then(|| self.stats.clone());
        let change = match update {
            ColdIndexUpdate::Reserve => Change::Reserve,
            ColdIndexUpdate::CompareExchange { expected, address } => Change::CompareExchange {
                expected: expected.word()?,
                desired: ColdIndexEntry::Published(address).word()?,
            },
            ColdIndexUpdate::Set(Address::INVALID) => Change::Set(Address::INVALID.control()),
            ColdIndexUpdate::Set(address) => {
                Change::Set(ColdIndexEntry::Published(address).word()?)
            }
        };
        #[cfg(feature = "stats")]
        let is_cas = matches!(change, Change::CompareExchange { .. });
        #[cfg(feature = "stats")]
        if let Some(ref s) = tracker {
            match change {
                Change::Reserve => s.record_find_or_create(),
                Change::CompareExchange { .. } => s.record_try_update_call(),
                Change::Set(_) => s.record_update(),
                Change::Read => unreachable!(),
            }
        }
        #[cfg(feature = "stats")]
        let complete = {
            let tracker = tracker.clone();
            move |res: ColdIndexResult| {
                if is_cas
                    && let Some(ref s) = tracker
                    && matches!(res, Ok(ColdIndexOutcome::Entry(_)))
                {
                    s.record_try_update_success();
                }
                complete(res);
            }
        };
        let create_if_not_exists =
            !matches!(change, Change::CompareExchange { expected, .. } if expected != 0);
        let mut request = Request::new(hash, self.mask, change, complete);
        let status = self.session.rmw_with_options(
            &mut request,
            serial,
            RmwOptions {
                create_if_not_exists,
            },
        );
        let res = request.result(status);
        #[cfg(feature = "stats")]
        if is_cas
            && let Some(ref s) = tracker
            && matches!(res, Ok(ColdIndexOutcome::Entry(_)))
        {
            s.record_try_update_success();
        }
        res
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
struct ChunkKey(u64);

// SAFETY: A fixed-width integer owns no resources and accepts every bit pattern.
unsafe impl Key for ChunkKey {
    fn hash(&self) -> u64 {
        self.0
    }
}

#[repr(transparent)]
struct Chunk([AtomicU64; SLOTS]);

// SAFETY: The inline array has no padding or owned resources and every word
// pattern is valid. The engine relocates stabilized records bytewise.
unsafe impl Value for Chunk {
    fn initialize_empty(slot: ValueSlot<'_, Self>) {
        slot.write(Self(std::array::from_fn(|_| AtomicU64::new(0))));
    }
}

#[derive(Clone, Copy)]
enum Change {
    Read,
    Reserve,
    CompareExchange { expected: u64, desired: u64 },
    Set(u64),
}

#[derive(Clone)]
struct Request<F> {
    key: ChunkKey,
    slot: usize,
    change: Change,
    observed: u64,
    conflict: bool,
    complete: Option<F>,
}

impl<F: FnOnce(ColdIndexResult)> Request<F> {
    fn new(hash: u64, mask: u64, change: Change, complete: F) -> Self {
        let tag_mask = ((1 << OUTER_TAG_BITS) - 1) << Address::ADDRESS_BITS;
        let slot_shift = Address::ADDRESS_BITS + OUTER_TAG_BITS;
        Self {
            key: ChunkKey(hash & (mask | tag_mask)),
            slot: (hash >> slot_shift) as usize & (SLOTS - 1),
            change,
            observed: 0,
            conflict: false,
            complete: Some(complete),
        }
    }

    fn result(&self, status: Status) -> ColdIndexResult {
        match status {
            Status::Ok if self.conflict => Ok(ColdIndexOutcome::Conflict(ColdIndexEntry::decode(
                self.observed,
            )?)),
            Status::Ok => Ok(ColdIndexOutcome::Entry(ColdIndexEntry::decode(
                self.observed,
            )?)),
            Status::NotFound if matches!(self.change, Change::CompareExchange { .. }) => {
                Ok(ColdIndexOutcome::Conflict(ColdIndexEntry::Empty))
            }
            Status::NotFound => Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Empty)),
            status => Err(status),
        }
    }

    fn finish(&mut self, status: Status) {
        if let Some(complete) = self.complete.take() {
            complete(self.result(status));
        }
    }

    fn apply(&mut self, chunk: &Chunk) {
        let slot = &chunk.0[self.slot];
        self.conflict = false;
        self.observed = match self.change {
            Change::Reserve => slot
                .compare_exchange(
                    0,
                    Address::INVALID.control(),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .map_or_else(|entry| entry, |_| Address::INVALID.control()),
            Change::CompareExchange { expected, desired } => {
                match slot.compare_exchange(expected, desired, Ordering::AcqRel, Ordering::Acquire)
                {
                    Ok(_) => desired,
                    Err(entry) => {
                        self.conflict = true;
                        entry
                    }
                }
            }
            Change::Set(entry) => {
                slot.store(entry, Ordering::Release);
                entry
            }
            Change::Read => unreachable!("read requests do not update chunks"),
        };
    }
}

// SAFETY: The key is a complete immutable integer copied with the request.
unsafe impl<F> KeyContext<ChunkKey> for Request<F> {
    fn key(&self) -> &ChunkKey {
        &self.key
    }
}

impl<F: FnOnce(ColdIndexResult)> ReadContext<ChunkKey, Chunk> for Request<F> {
    fn get(&mut self, chunk: &Chunk) {
        self.observed = chunk.0[self.slot].load(Ordering::Acquire);
    }

    fn on_complete(&mut self, status: Status) {
        self.finish(status);
    }
}

// SAFETY: Both allocation paths initialize all slots. Shared updates only
// modify one atomic word and preserve the allocation size.
unsafe impl<F: FnOnce(ColdIndexResult)> RmwContext<ChunkKey, Chunk> for Request<F> {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, Chunk>) {
        let chunk = Chunk(std::array::from_fn(|_| AtomicU64::new(0)));
        self.apply(&chunk);
        slot.write(chunk);
    }

    fn rmw_copy(&mut self, old: &Chunk, slot: ValueSlot<'_, Chunk>) {
        let chunk = Chunk(std::array::from_fn(|i| {
            AtomicU64::new(old.0[i].load(Ordering::Acquire))
        }));
        self.apply(&chunk);
        slot.write(chunk);
    }

    fn rmw_atomic(&mut self, chunk: &Chunk) -> bool {
        self.apply(chunk);
        true
    }

    fn on_complete(&mut self, status: Status) {
        self.finish(status);
    }
}

#[cfg(test)]
mod tests;
