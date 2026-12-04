//! Explicit F2 log compaction and migration.

use super::{
    Address, F2CheckpointPhase, F2Kv, F2KvCore, F2Session, Guid, Key, KeyContext, Session, Status,
    UpsertContext, Value,
};
use crate::core::auto_compact::{AutoCompaction, AutoCompactionConfig, ScheduledGuard};
use crate::core::cold_index::{ColdIndexEntry, ColdIndexOutcome, ColdIndexResult};
use crate::core::cold_store::ColdStoreSession;
use crate::core::maintenance::CompactionWork;
use crate::core::pending::{DiskError, DiskRecord};
use crate::core::record::{AlignedCellBlock, Layout, Record};
use crate::core::scan::{LogBuffering, ScannedRecord};
use crate::core::{CompactionResult, FasterKv, ValueSlot};
use std::cell::{Cell, UnsafeCell};
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};

/// Options for [`F2Kv::compact_hot_with_options`] and [`F2Kv::compact_cold_with_options`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct F2CompactionOptions {
    /// Advance the source log's `begin` address and reclaim index entries /
    /// disk segments after copying. When `false`, live records are copied
    /// without advancing `begin` (matching C++ `shift_begin_address = false`).
    pub shift_begin: bool,
    /// Number of compaction worker threads (clamped to `>= 1`).
    pub threads: usize,
}

impl Default for F2CompactionOptions {
    fn default() -> Self {
        Self {
            shift_begin: true,
            threads: 4,
        }
    }
}

impl<K: Key, V: Value> F2Kv<K, V> {
    /// The end of the disk-evicted hot prefix eligible for migration (`safe_head`).
    pub fn hot_compaction_limit(&self) -> Address {
        self.inner.hot.safe_head_address()
    }

    /// The end of the disk-evicted cold prefix eligible for compaction (`safe_head`).
    pub fn cold_compaction_limit(&self) -> Address {
        self.inner.cold.data_store().safe_head_address()
    }

    /// The end of the immutable hot prefix eligible for migration (`safe_read_only`),
    /// including in-memory read-only pages.
    pub fn hot_read_only_compaction_limit(&self) -> Address {
        self.inner.hot.safe_read_only_address()
    }

    /// The end of the immutable cold prefix eligible for compaction (`safe_read_only`),
    /// including in-memory read-only pages.
    pub fn cold_read_only_compaction_limit(&self) -> Address {
        self.inner.cold.data_store().safe_read_only_address()
    }

    /// Copies the live hot prefix to cold storage (including tombstones) and
    /// shifts `hot.hlog.begin` to the compacted cutoff.
    pub fn compact_hot(&self, until: Address, threads: usize) -> Result<CompactionResult, Status> {
        self.compact_hot_with_options(
            until,
            F2CompactionOptions {
                shift_begin: true,
                threads,
            },
        )
    }

    /// Copies the live hot prefix to cold storage (including tombstones) with
    /// explicit `shift_begin` and worker-thread options.
    pub fn compact_hot_with_options(
        &self,
        until: Address,
        options: F2CompactionOptions,
    ) -> Result<CompactionResult, Status> {
        self.inner.compact_prefix(until, true, options)
    }

    /// Rewrites the live records in the cold prefix to its tail and shifts
    /// `cold.data.hlog.begin` to the compacted cutoff.
    pub fn compact_cold(&self, until: Address, threads: usize) -> Result<CompactionResult, Status> {
        self.compact_cold_with_options(
            until,
            F2CompactionOptions {
                shift_begin: true,
                threads,
            },
        )
    }

    /// Rewrites the live records in the cold prefix to its tail with explicit
    /// `shift_begin` and worker-thread options.
    pub fn compact_cold_with_options(
        &self,
        until: Address,
        options: F2CompactionOptions,
    ) -> Result<CompactionResult, Status> {
        self.inner.compact_prefix(until, false, options)
    }

    /// Compacts each configured layer when it crosses its log budget.
    /// At least one layer must be configured. Stops any store-owned background
    /// compaction worker first so there are never duplicate compaction threads.
    ///
    /// Must not be called while holding an active un-refreshed session on the
    /// current thread if a store-owned background compaction worker is active.
    pub fn spawn_auto_compaction(
        self: &Arc<Self>,
        hot: Option<AutoCompactionConfig>,
        cold: Option<AutoCompactionConfig>,
    ) -> AutoCompaction {
        for config in hot.iter().chain(cold.iter()) {
            config
                .validate()
                .expect("invalid auto compaction configuration");
        }
        let interval = hot
            .iter()
            .chain(cold.iter())
            .map(|config| config.check_interval)
            .min()
            .expect("F2 auto compaction needs at least one log budget");
        self.stop_background_compaction();
        if let Some(cfg) = hot {
            self.inner
                .hot_budget
                .fetch_max(cfg.log_size_budget, Ordering::Relaxed);
        }
        if let Some(cfg) = cold {
            self.inner
                .cold_budget
                .fetch_max(cfg.log_size_budget, Ordering::Relaxed);
        }
        let store = self.clone();
        let now = std::time::Instant::now();
        let mut hot_due = now;
        let mut cold_due = now;
        AutoCompaction::spawn(interval, move || {
            let now = std::time::Instant::now();
            if let Some(config) = hot
                && now >= hot_due
            {
                store.inner.auto_compact_layer(&config, true);
                hot_due = now + config.check_interval;
            }
            if let Some(config) = cold
                && now >= cold_due
            {
                store.inner.auto_compact_layer(&config, false);
                cold_due = now + config.check_interval;
            }
        })
    }
}

impl<K: Key, V: Value> F2KvCore<K, V> {
    pub(super) fn auto_compact_layer(&self, config: &AutoCompactionConfig, hot_source: bool) {
        let source = if hot_source {
            &self.hot
        } else {
            self.cold.data_store()
        };
        let limit = if hot_source && self.hot_memory_only {
            source.safe_read_only_address()
        } else {
            source.safe_head_address()
        };
        if let Some(until) = config.cutoff_with_limit(&source.inner, limit) {
            let _scheduled = ScheduledGuard::enter(&self.compaction_scheduled);
            let _ = self.compact_prefix(
                until,
                hot_source,
                F2CompactionOptions {
                    shift_begin: true,
                    threads: config.threads,
                },
            );
        }
    }

    pub(super) fn compact_prefix(
        &self,
        until: Address,
        hot_source: bool,
        options: F2CompactionOptions,
    ) -> Result<CompactionResult, Status> {
        if !self.ready {
            return Err(Status::Aborted);
        }
        let _maintenance = match self.maintenance.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::Poisoned(err)) => err.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return Err(Status::Aborted),
        };
        if hot_source && self.checkpoint.phase() == F2CheckpointPhase::HotStoreCheckpoint {
            return Err(Status::Aborted);
        }
        let source = if hot_source {
            &self.hot
        } else {
            self.cold.data_store()
        };
        let begin = source.begin_address();
        let mut until = until.min(source.safe_read_only_address());
        let mut clamped_by_checkpoint = false;
        if hot_source
            && let Some(ceiling) = self.checkpoint.hot_compaction_ceiling()
            && until > ceiling
        {
            until = ceiling;
            clamped_by_checkpoint = true;
        }
        let mut until = until.max(begin);
        if until == begin {
            return Ok(CompactionResult {
                until,
                begin_address: begin,
                checkpoint: None,
            });
        }
        let threads = options.threads.max(1);
        crate::core::observe::trace_info!(
            hot_source = hot_source,
            begin = ?begin,
            until = ?until,
            threads = threads,
            "f2 compaction started"
        );
        let run_result: Result<(), Status> = (|| {
            if hot_source {
                let mut session = self
                    .start_session_inner(Guid::new(), 0, false)
                    .ok_or(Status::OutOfMemory)?;
                let valid = {
                    let _epoch = session.hot().epoch_scope();
                    session.hot().validate_compaction_boundary(until)
                };
                if let Err(status) = valid {
                    if clamped_by_checkpoint && status == Status::InvalidArgument {
                        until = Address::new(until.page(), 0).max(begin);
                        if until == begin {
                            return Ok(());
                        }
                    } else {
                        return Err(status);
                    }
                }
                if threads == 1 {
                    copy_pages_hot_single(&mut session, source, begin, until)?;
                } else {
                    let work = CompactionWork::new(begin, until);
                    std::thread::scope(|scope| {
                        let handles: Vec<_> = (1..threads)
                            .map(|_| {
                                let work = &work;
                                scope.spawn(move || {
                                    if let Some(mut session) =
                                        self.start_session_inner(Guid::new(), 0, false)
                                        && let Err(status) =
                                            copy_pages_hot(&mut session, source, work)
                                    {
                                        work.fail(status);
                                    }
                                })
                            })
                            .collect();
                        if let Err(status) = copy_pages_hot(&mut session, source, &work) {
                            work.fail(status);
                        }
                        for handle in handles {
                            if handle.join().is_err() {
                                work.fail(Status::Aborted);
                            }
                        }
                    });
                    if let Some(status) = *work.failure.lock().unwrap_or_else(|e| e.into_inner()) {
                        return Err(status);
                    }
                }

                // Compact the cold index prefix before shifting the source boundary so
                // an index compaction failure leaves the source boundary intact.
                session.cold_mut().compact_index_prefix(threads)?;

                if options.shift_begin {
                    let mut retired = crate::core::index::RetiredBuckets::default();
                    {
                        let _cut = self.hot_cut.write().unwrap_or_else(|e| e.into_inner());
                        if until > source.inner.hlog.begin.load() {
                            // Bump truncations strictly before advancing `begin` so concurrent
                            // lookups that observed an old entry retry instead of returning NotFound.
                            source.inner.truncations.fetch_add(1, Ordering::AcqRel);
                            if source.inner.hlog.begin.monotonic_update(until) {
                                session.with_hot(|_| {
                                    for chunk in 0..source.inner.index.chunks() {
                                        source.inner.index.garbage_collect_chunk(
                                            chunk,
                                            until,
                                            &|entry| source.inner.skip_read_cache(entry),
                                            &mut retired,
                                        );
                                    }
                                });
                            }
                        }
                    }
                    source
                        .inner
                        .index
                        .retire_buckets(&source.inner.epoch, retired);
                    self.try_truncate_logs();
                }
            } else {
                // Cold compaction opens ONLY `ColdStoreSession` (no hot epoch slot)
                // so it never participates in or blocks `HotStoreCheckpoint`.
                let mut session = self.cold.try_start_session().ok_or(Status::OutOfMemory)?;
                {
                    let _epoch = session.data_session().epoch_scope();
                    session.data_session().validate_compaction_boundary(until)?;
                }
                if threads == 1 {
                    copy_pages_cold_single(&mut session, source, begin, until)?;
                } else {
                    let work = CompactionWork::new(begin, until);
                    std::thread::scope(|scope| {
                        let handles: Vec<_> = (1..threads)
                            .map(|_| {
                                let work = &work;
                                scope.spawn(move || {
                                    if let Some(mut session) = self.cold.try_start_session()
                                        && let Err(status) =
                                            copy_pages_cold(&mut session, source, work)
                                    {
                                        work.fail(status);
                                    }
                                })
                            })
                            .collect();
                        if let Err(status) = copy_pages_cold(&mut session, source, &work) {
                            work.fail(status);
                        }
                        for handle in handles {
                            if handle.join().is_err() {
                                work.fail(Status::Aborted);
                            }
                        }
                    });
                    if let Some(status) = *work.failure.lock().unwrap_or_else(|e| e.into_inner()) {
                        return Err(status);
                    }
                }

                session.compact_index_prefix(threads)?;

                if options.shift_begin {
                    source.inner.hlog.begin.monotonic_update(until);
                    self.try_truncate_logs();
                }
            }
            Ok(())
        })();

        if let Err(status) = run_result {
            #[cfg(feature = "stats")]
            if self.hot.stats_collection_enabled() {
                self.maintenance_stats.record_compaction_finish(false, 0);
            }
            crate::core::observe::trace_warn!(
                hot_source = hot_source,
                begin = ?begin,
                until = ?until,
                status = ?status,
                "f2 compaction failed"
            );
            return Err(status);
        }
        if until == begin {
            return Ok(CompactionResult {
                until,
                begin_address: begin,
                checkpoint: None,
            });
        }

        self.checkpoint.notify_compaction_done();
        let begin_after = source.begin_address();
        let reclaimed_bytes = source
            .inner
            .hlog
            .device_offset(begin_after)
            .saturating_sub(source.inner.hlog.device_offset(begin));
        #[cfg(feature = "stats")]
        if self.hot.stats_collection_enabled() {
            self.maintenance_stats
                .record_compaction_finish(true, reclaimed_bytes);
        }
        crate::core::observe::trace_info!(
            hot_source = hot_source,
            begin_before = ?begin,
            begin_after = ?begin_after,
            reclaimed_bytes = reclaimed_bytes,
            "f2 compaction completed"
        );
        Ok(CompactionResult {
            until,
            begin_address: begin_after,
            checkpoint: None,
        })
    }
}

struct MigrateScratch {
    lookup_result: Rc<Cell<Option<ColdIndexResult>>>,
    copy_status: Rc<Cell<Option<Status>>>,
}

impl MigrateScratch {
    fn new() -> Self {
        Self {
            lookup_result: Rc::new(Cell::new(None)),
            copy_status: Rc::new(Cell::new(None)),
        }
    }
}

fn migrate_hot_record<K: Key, V: Value>(
    session: &mut F2Session<'_, K, V>,
    record: &ScannedRecord<'_, K, V>,
    serial: &mut u64,
    scratch: &MigrateScratch,
) -> Result<(), Status> {
    if record.info.invalid() {
        return Ok(());
    }
    *serial += 1;
    let key_ptr = record.key_ptr();
    // SAFETY: `record` holds a complete, aligned, live scanned key.
    let hash = unsafe { K::hash_ptr(key_ptr) };
    let origin = record.address;
    let head = session.with_hot(|hot| hot.rmw_head(hash));
    // SAFETY: `key_ptr` stays valid for the duration of `is_live`.
    if !unsafe { is_live(session.hot(), key_ptr, origin, head) }? {
        return Ok(());
    }
    // SAFETY: `key_ptr` stays valid while `record` is borrowed.
    unsafe {
        migrate_record(
            session.cold_mut(),
            hash,
            key_ptr,
            origin,
            record.info.tombstone(),
            record.raw_ptr(),
            *serial,
            true,
            scratch,
        )
    }
}

fn migrate_cold_record<K: Key, V: Value>(
    cold: &mut ColdStoreSession<'_, K, V>,
    record: &ScannedRecord<'_, K, V>,
    serial: &mut u64,
    scratch: &MigrateScratch,
) -> Result<(), Status> {
    if record.info.invalid() {
        return Ok(());
    }
    *serial += 1;
    let key_ptr = record.key_ptr();
    // SAFETY: `record` holds a complete, aligned, live scanned key.
    let hash = unsafe { K::hash_ptr(key_ptr) };
    let origin = record.address;
    // SAFETY: `key_ptr` stays valid while `record` is borrowed.
    unsafe {
        migrate_record(
            cold,
            hash,
            key_ptr,
            origin,
            record.info.tombstone(),
            record.raw_ptr(),
            *serial,
            false,
            scratch,
        )
    }
}

fn copy_pages_hot_single<K: Key, V: Value>(
    session: &mut F2Session<'_, K, V>,
    source: &FasterKv<K, V>,
    begin: Address,
    until: Address,
) -> Result<(), Status> {
    let mut iter = source.scan_records(begin, until, LogBuffering::SinglePage);
    let scratch = MigrateScratch::new();
    let mut serial = 0;
    while let Some(record) = iter.next_record()? {
        migrate_hot_record(session, &record, &mut serial, &scratch)?;
    }
    Ok(())
}

fn copy_pages_cold_single<K: Key, V: Value>(
    cold: &mut ColdStoreSession<'_, K, V>,
    source: &FasterKv<K, V>,
    begin: Address,
    until: Address,
) -> Result<(), Status> {
    let mut iter = source.scan_records(begin, until, LogBuffering::SinglePage);
    let scratch = MigrateScratch::new();
    let mut serial = 0;
    while let Some(record) = iter.next_record()? {
        migrate_cold_record(cold, &record, &mut serial, &scratch)?;
    }
    Ok(())
}

fn copy_pages_hot<K: Key, V: Value>(
    session: &mut F2Session<'_, K, V>,
    source: &FasterKv<K, V>,
    work: &CompactionWork,
) -> Result<(), Status> {
    let mut scan = source.scan(work.begin, work.until);
    let scratch = MigrateScratch::new();
    let mut serial = 0;
    while let Some(start) = work.claim() {
        scan.seek(start);
        let Some(mut page) = scan.next_page()? else {
            break;
        };
        for record in page.records() {
            migrate_hot_record(session, &record, &mut serial, &scratch)?;
        }
        if let Some(status) = page.error() {
            return Err(status);
        }
    }
    Ok(())
}

fn copy_pages_cold<K: Key, V: Value>(
    cold: &mut ColdStoreSession<'_, K, V>,
    source: &FasterKv<K, V>,
    work: &CompactionWork,
) -> Result<(), Status> {
    let mut scan = source.scan(work.begin, work.until);
    let scratch = MigrateScratch::new();
    let mut serial = 0;
    while let Some(start) = work.claim() {
        scan.seek(start);
        let Some(mut page) = scan.next_page()? else {
            break;
        };
        for record in page.records() {
            migrate_cold_record(cold, &record, &mut serial, &scratch)?;
        }
        if let Some(status) = page.error() {
            return Err(status);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
unsafe fn migrate_record<K: Key, V: Value>(
    cold: &mut ColdStoreSession<'_, K, V>,
    hash: u64,
    key: *const K,
    origin: Address,
    tombstone: bool,
    raw_record: (*const u64, usize),
    serial: u64,
    hot_source: bool,
    scratch: &MigrateScratch,
) -> Result<(), Status> {
    let (raw_ptr, word_len) = raw_record;
    loop {
        debug_assert_eq!(Rc::strong_count(&scratch.lookup_result), 1);
        scratch.lookup_result.set(None);
        let result = cold.lookup_head(hash, serial, {
            let completed = scratch.lookup_result.clone();
            move |result| completed.set(Some(result))
        });
        let result = if result == Err(Status::Pending) {
            cold.complete_pending(true);
            scratch
                .lookup_result
                .take()
                .expect("cold index lookup completed")
        } else {
            result
        };
        let ColdIndexOutcome::Entry(expected) = result? else {
            unreachable!("lookup cannot conflict");
        };
        if !hot_source {
            let ColdIndexEntry::Published(head) = expected else {
                return Ok(());
            };
            // SAFETY: caller guarantees `key` stays live through this call.
            if !unsafe { is_live(cold.data_session(), key, origin, head) }? {
                return Ok(());
            }
        }
        debug_assert_eq!(Rc::strong_count(&scratch.copy_status), 1);
        scratch.copy_status.set(None);
        let mut copy = MigrationRecord::<K, V> {
            words: MigrationWords::Borrowed(raw_ptr, word_len),
            status: scratch.copy_status.clone(),
            types: PhantomData,
        };
        let status = cold.copy_if_head(&mut copy, expected, tombstone, serial);
        let status = if status == Status::Pending {
            cold.complete_pending(true);
            copy.status.take().expect("cold copy completed")
        } else {
            status
        };
        match status {
            Status::Ok => return Ok(()),
            Status::Aborted => continue,
            status => return Err(status),
        }
    }
}

/// Tests whether the source is reachable and no later record shadows it.
/// The foreground may publish newer hot records after this check; those
/// records stay above the cutoff and take precedence over the cold copy.
unsafe fn is_live<K: Key, V: Value>(
    session: &Session<'_, K, V>,
    key: *const K,
    origin: Address,
    mut cursor: Address,
) -> Result<bool, Status> {
    let store = session.store();
    while cursor > origin {
        {
            let _epoch = session.epoch_scope();
            let head = store.hlog.head.load();
            while cursor > origin && cursor >= head {
                let record = store.record(cursor);
                // SAFETY: The epoch protects the published record; caller keeps `key` live.
                if unsafe { K::eq_ptr(record.key_ptr(), key) } {
                    return Ok(false);
                }
                let prev = record.info().previous();
                if !store.valid_previous(prev, cursor) {
                    return Err(Status::Corruption);
                }
                cursor = prev;
            }
        }
        if cursor > origin {
            let mut len = Layout::<K, V>::min_io_size();
            loop {
                let (tx, rx) = mpsc::channel();
                store
                    .hlog
                    .read_async(cursor, len, Box::new(move |result| drop(tx.send(result))));
                let bytes = rx
                    .recv()
                    .map_err(|_| Status::IoError)?
                    .map_err(|_| Status::IoError)?;
                if bytes.len() != len {
                    return Err(Status::IoError);
                }
                let mut disk = DiskRecord::new_aligned(bytes, cursor, Layout::<K, V>::RECORD_ALIGN);
                match disk.record::<K, V>(store.hlog.page_size()) {
                    Ok(record) => {
                        // SAFETY: The owned disk record has a validated key.
                        if unsafe { K::eq_ptr(record.key_ptr(), key) } {
                            return Ok(false);
                        }
                        let prev = record.info().previous();
                        if !store.valid_previous(prev, cursor) {
                            return Err(Status::Corruption);
                        }
                        cursor = prev;
                        break;
                    }
                    Err(DiskError::NeedMore(needed)) => len = needed,
                    Err(DiskError::Corruption) => return Err(Status::Corruption),
                }
            }
        }
    }
    Ok(cursor == origin)
}

enum MigrationWords {
    Borrowed(*const u64, usize),
    Owned(Rc<[AlignedCellBlock]>),
}

impl Clone for MigrationWords {
    fn clone(&self) -> Self {
        match *self {
            Self::Borrowed(ptr, word_len) => {
                let blocks = word_len.div_ceil(8);
                let mut vec: Vec<AlignedCellBlock> = Vec::with_capacity(blocks);
                for _ in 0..blocks {
                    vec.push(AlignedCellBlock(std::array::from_fn(|_| {
                        UnsafeCell::new(0)
                    })));
                }
                if word_len > 0 {
                    // SAFETY: `AlignedCellBlock` is 64-byte aligned, owns `blocks * 64 >= word_len * 8`
                    // writable bytes with `SharedReadWrite` provenance, and `ptr` points to
                    // `word_len * 8` readable bytes of the live scan record without forming `&[u64]`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            ptr.cast::<u8>(),
                            vec.as_mut_ptr().cast::<u8>(),
                            word_len * 8,
                        );
                    }
                }
                Self::Owned(Rc::from(vec))
            }
            Self::Owned(ref rc) => Self::Owned(Rc::clone(rc)),
        }
    }
}

struct MigrationRecord<K, V> {
    words: MigrationWords,
    status: Rc<Cell<Option<Status>>>,
    types: PhantomData<(K, V)>,
}

impl<K, V> Clone for MigrationRecord<K, V> {
    fn clone(&self) -> Self {
        Self {
            words: self.words.clone(),
            status: self.status.clone(),
            types: PhantomData,
        }
    }
}

impl<K: Key, V: Value> MigrationRecord<K, V> {
    fn as_ptr(&self) -> *mut u8 {
        match &self.words {
            MigrationWords::Borrowed(ptr, _) => ptr.cast_mut().cast::<u8>(),
            MigrationWords::Owned(rc) => {
                if rc.is_empty() {
                    std::ptr::NonNull::<AlignedCellBlock>::dangling()
                        .as_ptr()
                        .cast::<u8>()
                } else {
                    // Derive from the full `&[AlignedCellBlock]` slice (not `rc[0]`)
                    // so `SharedReadWrite` provenance spans all `rc.len() * 64` bytes.
                    rc.as_ptr().cast::<u8>().cast_mut()
                }
            }
        }
    }

    fn record(&self) -> Record<K, V> {
        // SAFETY: `as_ptr()` yields a 64-byte-aligned pointer with `SharedReadWrite`
        // provenance over the complete borrowed or owned record allocation.
        unsafe { Record::from_ptr(self.as_ptr()) }
    }
}

// SAFETY: The context borrows or owns a complete aligned key through all pending clones.
unsafe impl<K: Key, V: Value> KeyContext<K> for MigrationRecord<K, V> {
    fn key(&self) -> &K {
        // SAFETY: The scan key lives as long as this context.
        unsafe { &*self.record().key_ptr() }
    }

    fn key_hash(&self) -> u64 {
        // SAFETY: `key_ptr` retains full-record provenance.
        unsafe { K::hash_ptr(self.record().key_ptr()) }
    }

    fn key_size(&self) -> u32 {
        // SAFETY: `key_ptr` points to the initialized key header.
        unsafe { K::size_ptr(self.record().key_ptr()) }
    }

    unsafe fn key_equals_ptr(&self, stored: *const K) -> bool {
        // SAFETY: both pointers reference complete, aligned, initialized keys.
        unsafe { K::eq_ptr(stored, self.record().key_ptr()) }
    }

    unsafe fn write_key(&self, dst: *mut K) {
        // SAFETY: The raw allocation includes the entire key, and the caller
        // supplied a disjoint destination of that same size.
        unsafe {
            let key_ptr = self.record().key_ptr();
            let size = K::size_ptr(key_ptr) as usize;
            std::ptr::copy_nonoverlapping(key_ptr.cast::<u8>(), dst.cast::<u8>(), size);
        }
    }
}

// SAFETY: put copies the complete immutable value to its unpublished slot.
unsafe impl<K: Key, V: Value> UpsertContext<K, V> for MigrationRecord<K, V> {
    fn value_size(&self) -> u32 {
        // SAFETY: The value header is part of the owned scan record.
        unsafe { V::size_ptr(self.record().value_ptr()) }
    }

    fn put(&mut self, mut slot: ValueSlot<'_, V>) {
        // SAFETY: Both disjoint ranges contain the full value allocation.
        unsafe {
            std::ptr::copy_nonoverlapping(
                self.record().value_ptr().cast::<u8>(),
                slot.as_mut_ptr().cast::<u8>(),
                slot.len() as usize,
            );
        }
    }

    fn put_atomic(&mut self, _: &V) -> bool {
        false
    }

    fn on_complete(&mut self, status: Status) {
        self.status.set(Some(status));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::bytes::{AtomicSpanByte, BytesUpsert, SpanByteKey};
    use crate::core::record::RecordInfo;

    #[test]
    fn migration_words_owned_over_64_bytes_preserves_full_provenance() {
        let key_bytes = vec![b'k'; 96];
        let val_bytes = vec![b'v'; 128];
        let mut up = BytesUpsert::<AtomicSpanByte>::new(key_bytes.clone(), val_bytes.clone())
            .with_min_capacity(144);
        let key_size = up.key_size();
        let val_size = up.value_size();
        let total_size = Layout::<SpanByteKey, AtomicSpanByte>::size(key_size, val_size) as usize;
        assert!(total_size > 192);

        let blocks = total_size.div_ceil(64);
        let mut src_buf: Vec<AlignedCellBlock> = (0..blocks)
            .map(|_| AlignedCellBlock(std::array::from_fn(|_| UnsafeCell::new(0))))
            .collect();
        let src_ptr = src_buf.as_mut_ptr().cast::<u8>();
        // SAFETY: `src_buf` is 64-byte aligned and holds `total_size` writable bytes.
        let src_record = unsafe { Record::<SpanByteKey, AtomicSpanByte>::from_ptr(src_ptr) };
        // SAFETY: fresh exclusive buffer; initializes key, value, and header.
        unsafe {
            let slot = src_record.initialize_key(&up, val_size);
            up.put(slot);
            src_record.publish(RecordInfo::new(Address::INVALID, 1, false));
        }

        // Transition from `Borrowed` to `Owned(Rc<[AlignedCellBlock]>)` via `Clone`.
        let borrowed = MigrationRecord::<SpanByteKey, AtomicSpanByte> {
            words: MigrationWords::Borrowed(src_ptr.cast::<u64>(), total_size / 8),
            status: Rc::new(Cell::new(None)),
            types: PhantomData,
        };
        let mut owned = borrowed.clone();
        drop(borrowed);
        drop(src_buf);

        // Exercise every KeyContext & UpsertContext method beyond byte 64 under Miri.
        assert_eq!(owned.key_size(), key_size);
        assert_eq!(owned.key_hash(), up.key_hash());
        assert_eq!(owned.value_size(), val_size);
        // SAFETY: `owned` holds a complete aligned key.
        assert!(unsafe { up.key_equals_ptr(owned.record().key_ptr()) });
        // SAFETY: `owned` holds a complete aligned key.
        assert!(unsafe { owned.key_equals_ptr(owned.record().key_ptr()) });

        let mut dst_buf: Vec<AlignedCellBlock> = (0..blocks)
            .map(|_| AlignedCellBlock(std::array::from_fn(|_| UnsafeCell::new(0))))
            .collect();
        let dst_ptr = dst_buf.as_mut_ptr().cast::<u8>();
        // SAFETY: `dst_buf` is 64-byte aligned and holds `total_size` writable bytes.
        let dst_record = unsafe { Record::<SpanByteKey, AtomicSpanByte>::from_ptr(dst_ptr) };
        // SAFETY: fresh exclusive destination buffer.
        unsafe {
            let dst_slot = dst_record.initialize_key(&owned, owned.value_size());
            owned.put(dst_slot);
            dst_record.publish(RecordInfo::new(Address::INVALID, 1, false));
            assert_eq!(SpanByteKey::as_bytes_ptr(dst_record.key_ptr()), key_bytes);
            assert_eq!(
                AtomicSpanByte::snapshot_ptr(dst_record.value_ptr()),
                val_bytes
            );
        }
    }
}
