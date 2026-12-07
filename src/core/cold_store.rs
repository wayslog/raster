//! Cold data operations backed by the disk-backed index and a separate hybrid log.
//!
//! The index and data sessions protect separate epochs. Each parks its epoch
//! slot between calls so a page allocation cannot pin the other log. A
//! deferred operation retains its request, serial and logical addresses.

use super::address::Address;
use super::checkpoint::{read_cold_index_token, write_cold_index_token};
use super::cold_index::{
    ColdIndex, ColdIndexEntry, ColdIndexOutcome, ColdIndexResult, ColdIndexSession, ColdIndexUpdate,
};
use super::device::DeviceOptions;
use super::f2::DiskPin;
use super::guid::Guid;
use super::hlog::LogConfig;
use super::record::AlignedUninitBlock;
use super::recovery::RecoveryInfo;
use super::session::PendingNotifier;
use super::{
    DeleteContext, DeleteOptions, FasterKv, Key, KeyContext, ReadContext, RmwContext, RmwOptions,
    Session, Status, StoreConfig, UpsertContext, Value, ValueSlot,
};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::ops::ControlFlow;
use std::path::Path;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

#[derive(Default)]
struct InFlightColdCheckpoint {
    index_token: Option<Guid>,
    data_token: Option<Guid>,
    index_driver_guid: Option<Guid>,
    data_driver_guid: Option<Guid>,
}

pub struct ColdStore<K: Key, V: Value> {
    index: ColdIndex,
    data: FasterKv<K, V>,
    ready: bool,
    /// Tracks tokens created during an in-flight two-phase checkpoint so
    /// concurrent `prune_checkpoints_except` never deletes them between Phase 1,
    /// Phase 2, and `write_cold_index_token`.
    /// Lock order: `in_flight_ckpt -> FasterKv::checkpoint_dir_gate -> FasterKv::cpr`.
    in_flight_ckpt: Mutex<InFlightColdCheckpoint>,
}

impl<K: Key, V: Value> ColdStore<K, V> {
    /// Opens separate cold data and index logs under the given root.
    pub fn open(
        root: &Path,
        index_buckets: u64,
        index_log: LogConfig,
        data_log: LogConfig,
    ) -> io::Result<Self> {
        Self::open_with_pre_allocate(root, index_buckets, index_log, false, data_log, false)
    }

    /// Opens separate cold data and index logs with explicit pre-allocation flags.
    pub fn open_with_pre_allocate(
        root: &Path,
        index_buckets: u64,
        index_log: LogConfig,
        index_pre_allocate: bool,
        data_log: LogConfig,
        data_pre_allocate: bool,
    ) -> io::Result<Self> {
        Self::open_with_options(
            root,
            index_buckets,
            index_log,
            DeviceOptions {
                pre_allocate: index_pre_allocate,
                ..DeviceOptions::default()
            },
            data_log,
            DeviceOptions {
                pre_allocate: data_pre_allocate,
                ..DeviceOptions::default()
            },
        )
    }

    /// Opens separate cold data and index logs with explicit device and frame options.
    pub fn open_with_options(
        root: &Path,
        index_buckets: u64,
        index_log: LogConfig,
        index_options: DeviceOptions,
        data_log: LogConfig,
        data_options: DeviceOptions,
    ) -> io::Result<Self> {
        Self::open_with_sessions(
            root,
            index_buckets,
            index_log,
            index_options,
            data_log,
            data_options,
            super::epoch::MAX_SLOTS,
        )
    }

    pub(crate) fn open_with_sessions(
        root: &Path,
        index_buckets: u64,
        index_log: LogConfig,
        index_options: DeviceOptions,
        data_log: LogConfig,
        data_options: DeviceOptions,
        max_sessions: usize,
    ) -> io::Result<Self> {
        if !index_buckets.is_power_of_two() || index_buckets > i32::MAX as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cold index bucket count must be a power of two below 2^31",
            ));
        }
        if max_sessions > super::epoch::MAX_CONFIGURABLE_SLOTS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_sessions exceeds MAX_CONFIGURABLE_SLOTS",
            ));
        }
        index_log.validate()?;
        super::device::validate_device_params(
            index_options.segment_bits,
            index_options.io_threads,
        )?;
        data_log.validate()?;
        super::device::validate_device_params(data_options.segment_bits, data_options.io_threads)?;
        Ok(Self {
            index: ColdIndex::open_with_sessions(
                &root.join("index"),
                index_buckets,
                index_log,
                index_options,
                max_sessions,
            )?,
            data: FasterKv::open(StoreConfig {
                // The cold index owns all record-chain heads.
                index_buckets: 1,
                filepath: Some(root.join("data").join("log")),
                checkpoint_dir: Some(root.join("data").join("checkpoints")),
                pre_allocate: data_options.pre_allocate,
                direct: data_options.direct,
                segment_bits: data_options.segment_bits,
                io_threads: data_options.io_threads,
                io_backend: data_options.io_backend,
                max_pending_ios: data_options.max_pending_ios,
                max_open_segments: data_options.max_open_segments,
                max_sessions,
                log: data_log,
                ..StoreConfig::default()
            })?,
            ready: true,
            in_flight_ckpt: Mutex::default(),
        })
    }

    #[cfg(test)]
    pub(crate) fn open_with_segment_bits(
        root: &Path,
        index_buckets: u64,
        index_log: LogConfig,
        data_log: LogConfig,
        segment_bits: u32,
    ) -> io::Result<Self> {
        let data_device = super::device::FileDevice::open_with(
            root.join("data").join("log"),
            segment_bits,
            2,
            false,
        )?;
        Ok(Self {
            index: ColdIndex::open_with_segment_bits(
                &root.join("index"),
                index_buckets,
                index_log,
                segment_bits,
            )?,
            data: FasterKv::with_device(
                StoreConfig {
                    index_buckets: 1,
                    checkpoint_dir: Some(root.join("data").join("checkpoints")),
                    log: data_log,
                    ..StoreConfig::default()
                },
                Arc::new(data_device),
            ),
            ready: true,
            in_flight_ckpt: Mutex::default(),
        })
    }

    pub(crate) fn data_store(&self) -> &FasterKv<K, V> {
        &self.data
    }

    pub(crate) fn cold_index(&self) -> &ColdIndex {
        &self.index
    }

    pub(crate) fn paired_index_token(&self, data_token: Guid) -> Result<Guid, Status> {
        let dirs = self
            .data
            .inner
            .dirs
            .as_ref()
            .expect("cold data checkpoint directories");
        read_cold_index_token(&dirs.index(data_token).join("cold-index-token")).map_err(|err| {
            if err.kind() == io::ErrorKind::InvalidData {
                Status::Corruption
            } else {
                Status::IoError
            }
        })
    }

    /// Cold data log size in bytes between begin and tail.
    pub fn log_size(&self) -> u64 {
        self.data.log_size()
    }

    /// Active sessions on this cold store.
    pub fn num_active_sessions(&self) -> usize {
        self.data.num_active_sessions()
    }

    /// Number of asynchronous read I/Os currently in flight across the cold index and cold data stores.
    pub fn pending_ios(&self) -> usize {
        self.index.pending_ios() + self.data.pending_ios()
    }

    /// Bucket chain-head histogram for the cold index's in-memory hash table.
    pub fn index_distribution(&self) -> Result<std::collections::BTreeMap<usize, usize>, Status> {
        self.index.index_distribution()
    }

    /// Waits for all already-initiated read-only page flushes on both the cold
    /// data log and cold index log to reach the backing devices.
    pub fn wait_for_flushes(&self) -> Result<(), Status> {
        self.data.wait_for_flushes()?;
        self.index.wait_for_flushes()
    }

    #[cfg(feature = "stats")]
    pub fn enable_stats_collection(&self) {
        self.index.enable_stats_collection();
        self.data.enable_stats_collection();
    }

    #[cfg(feature = "stats")]
    pub fn disable_stats_collection(&self) {
        self.index.disable_stats_collection();
        self.data.disable_stats_collection();
    }

    #[cfg(feature = "stats")]
    pub fn stats_collection_enabled(&self) -> bool {
        self.data.stats_collection_enabled()
    }

    #[cfg(feature = "stats")]
    pub fn stats(&self) -> super::stats::ColdStoreStats {
        super::stats::ColdStoreStats {
            cold_index: self.index.stats(),
            data: self.data.stats(),
        }
    }

    #[cfg(feature = "stats")]
    pub fn reset_stats(&self) {
        self.index.reset_stats();
        self.data.reset_stats();
    }

    #[cfg(feature = "stats")]
    pub fn print_stats(&self) {
        let _ = self.write_stats(&mut std::io::stderr().lock());
    }

    #[cfg(feature = "stats")]
    pub fn write_stats(&self, w: &mut (impl std::io::Write + ?Sized)) -> std::io::Result<()> {
        write!(w, "{}", self.stats())
    }

    /// Starts a cold store session; panics if unrecovered, not in REST, or slots exhausted.
    pub fn start_session(&self) -> ColdStoreSession<'_, K, V> {
        self.try_start_session()
            .expect("cold store sessions start only when ready in REST with available slots")
    }

    /// Starts a cold store session with a caller-supplied GUID; panics if unrecovered,
    /// not in REST, slots exhausted, or `guid` is already active.
    pub fn start_session_with_guid(&self, guid: Guid) -> ColdStoreSession<'_, K, V> {
        self.try_start_session_with_guid(guid).expect(
            "cold store sessions start only when ready in REST with a unique GUID and available slots",
        )
    }

    pub fn try_start_session(&self) -> Option<ColdStoreSession<'_, K, V>> {
        self.try_start_session_with_guid(Guid::new())
    }

    /// Starts a cold store session with a caller-supplied GUID, returning `None` if
    /// unrecovered, not in REST, slots exhausted, or `guid` is already active.
    pub fn try_start_session_with_guid(&self, guid: Guid) -> Option<ColdStoreSession<'_, K, V>> {
        self.try_start_session_with_guid_result(guid).ok()
    }

    pub(crate) fn try_start_session_with_guid_result(
        &self,
        guid: Guid,
    ) -> Result<ColdStoreSession<'_, K, V>, super::session::AdmitErr> {
        if !self.ready {
            return Err(super::session::AdmitErr::Permanent(Status::Aborted));
        }
        let index = self.index.try_start_session_with_guid_result(guid)?;
        index.park_epoch();
        let data = Session::try_new_result(&self.data.inner, guid, 0)?;
        data.park_epoch();
        let notifier = Arc::new(PendingNotifier::default());
        let mut index = index;
        let mut data = data;
        index.set_notifier(notifier.clone());
        data.set_notifier(notifier.clone());
        Ok(ColdStoreSession {
            index,
            data,
            ready: Rc::default(),
            pending_index_ops: Rc::default(),
            next_index_op: 0,
            cold_data_pin: None,
            notifier,
        })
    }

    pub(crate) fn pending_phase_sessions(&self) -> Vec<Guid> {
        let (idx_drv, data_drv) = {
            let guard = self
                .in_flight_ckpt
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (guard.index_driver_guid, guard.data_driver_guid)
        };
        let mut out = self.data.pending_phase_sessions();
        out.retain(|g| data_drv != Some(*g));
        for g in self.index.pending_phase_sessions() {
            if idx_drv != Some(g) && !out.contains(&g) {
                out.push(g);
            }
        }
        out
    }

    /// Checkpoints the cold index and data log at a drained session boundary.
    /// The data token identifies the pair after both components are durable.
    /// Automatically removes partially written checkpoint directories on failure.
    pub fn checkpoint(&mut self) -> Result<Guid, Status> {
        let mut session = self.try_start_session().ok_or(Status::Aborted)?;
        let index_status = Arc::new(Mutex::new(Status::Pending));
        let completion = index_status.clone();
        let index_token = self
            .index
            .checkpoint(
                None,
                Some(Arc::new(move |status, _| {
                    *completion.lock().unwrap_or_else(|e| e.into_inner()) = status;
                })),
            )
            .ok_or(Status::IoError)?;
        session.complete_pending(true);
        let status = *index_status.lock().unwrap_or_else(|e| e.into_inner());
        if status != Status::Ok {
            self.index.checkpoint_dirs().remove(index_token);
            return Err(status);
        }
        let data_status = Arc::new(Mutex::new(Status::Pending));
        let completion = data_status.clone();
        let Some(data_token) = self.data.checkpoint(
            None,
            Some(Arc::new(move |status, _| {
                *completion.lock().unwrap_or_else(|e| e.into_inner()) = status;
            })),
        ) else {
            self.index.checkpoint_dirs().remove(index_token);
            return Err(Status::IoError);
        };
        session.complete_pending(true);
        let status = *data_status.lock().unwrap_or_else(|e| e.into_inner());
        if status != Status::Ok {
            if let Some(dirs) = self.data.inner.dirs.as_ref() {
                dirs.remove(data_token);
            }
            self.index.checkpoint_dirs().remove(index_token);
            return Err(status);
        }
        let Some(dirs) = self.data.inner.dirs.as_ref() else {
            self.index.checkpoint_dirs().remove(index_token);
            return Err(Status::IoError);
        };
        if write_cold_index_token(
            &dirs.index(data_token).join("cold-index-token"),
            index_token,
        )
        .is_err()
        {
            dirs.remove(data_token);
            self.index.checkpoint_dirs().remove(index_token);
            return Err(Status::IoError);
        }
        Ok(data_token)
    }

    /// Prunes retired cold data and cold index checkpoint directories, keeping
    /// every data token in `keep_data_tokens`, its paired cold-index token, and
    /// any currently in-flight checkpoint.
    ///
    /// Returns the total number of unique checkpoint tokens removed across the
    /// cold data and cold index checkpoint directories (`data_pruned + index_pruned`).
    /// Returns `Err(InvalidData)` without pruning anything if an existing kept
    /// data checkpoint directory is missing or has a corrupt `cold-index-token`.
    pub fn prune_checkpoints_except(&self, keep_data_tokens: &[Guid]) -> io::Result<usize> {
        let Some(data_dirs) = self.data.inner.dirs.as_ref() else {
            return Ok(0);
        };
        let in_flight = self
            .in_flight_ckpt
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut keep_data = Vec::with_capacity(keep_data_tokens.len() + 1);
        keep_data.extend_from_slice(keep_data_tokens);
        if let Some(tok) = in_flight.data_token {
            keep_data.push(tok);
        }
        let mut keep_index = Vec::with_capacity(keep_data_tokens.len() + 1);
        if let Some(tok) = in_flight.index_token {
            keep_index.push(tok);
        }
        for &tok in keep_data_tokens {
            if in_flight.data_token == Some(tok) {
                continue;
            }
            let index_dir = data_dirs.index(tok);
            if !index_dir.is_dir() && !data_dirs.log(tok).is_dir() {
                continue;
            }
            let paired =
                read_cold_index_token(&index_dir.join("cold-index-token")).map_err(|err| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("cannot resolve paired cold-index-token for {tok}: {err}"),
                    )
                })?;
            keep_index.push(paired);
        }
        let data_pruned = self.data.prune_checkpoints_except(&keep_data)?;
        let index_pruned = self.index.prune_checkpoints_except(&keep_index)?;
        Ok(data_pruned + index_pruned)
    }

    /// Concurrently checkpoints the cold index and cold data log while active
    /// user sessions continue reading and refreshing. Uses an optional driver
    /// session when an epoch slot is available, falling back to waiting on
    /// active user sessions when all `MAX_SLOTS` slots are occupied.
    pub(crate) fn checkpoint_concurrent(&self) -> Result<(Guid, Guid), Status> {
        struct InFlightGuard<'a>(&'a Mutex<InFlightColdCheckpoint>);
        impl Drop for InFlightGuard<'_> {
            fn drop(&mut self) {
                let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
                guard.index_token = None;
                guard.data_token = None;
                guard.index_driver_guid = None;
                guard.data_driver_guid = None;
            }
        }
        let _in_flight_guard = InFlightGuard(&self.in_flight_ckpt);

        let cleanup = |dirs: &super::checkpoint::CheckpointDirs, token: Guid| {
            dirs.remove(token);
        };

        // Phase 1: ColdIndex concurrent CPR checkpoint.
        let index_done = Arc::new((Mutex::new(None::<Status>), Condvar::new()));
        let index_cb = index_done.clone();
        let index_driver = self.index.try_start_session();
        let index_driver_guid = index_driver.as_ref().map(|s| s.guid());
        let index_token = {
            let mut in_flight = self
                .in_flight_ckpt
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(token) = self.index.checkpoint_with_hooks(
                None,
                None,
                Some(Box::new(move |status| {
                    let mut guard = index_cb.0.lock().unwrap_or_else(|e| e.into_inner());
                    *guard = Some(status);
                    index_cb.1.notify_all();
                })),
            ) else {
                drop(in_flight);
                drop(index_driver);
                return Err(Status::IoError);
            };
            in_flight.index_token = Some(token);
            in_flight.index_driver_guid = index_driver_guid;
            token
        };
        let index_status = if let Some(mut driver) = index_driver {
            let status = loop {
                driver.complete_pending(false);
                if let Some(status) = *index_done.0.lock().unwrap_or_else(|e| e.into_inner()) {
                    break status;
                }
                std::thread::yield_now();
            };
            drop(driver);
            status
        } else {
            loop {
                let guard = index_done.0.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(status) = *guard {
                    break status;
                }
                let (guard, _) = index_done
                    .1
                    .wait_timeout(guard, std::time::Duration::from_millis(1))
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(status) = *guard {
                    break status;
                }
                drop(guard);
                self.index.advance_abandoned_if_empty();
            }
        };
        if index_status != Status::Ok {
            let mut in_flight = self
                .in_flight_ckpt
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cleanup(self.index.checkpoint_dirs(), index_token);
            in_flight.index_token = None;
            return Err(index_status);
        }

        // Phase 2: Cold data hybrid log concurrent CPR checkpoint.
        let data_done = Arc::new((Mutex::new(None::<Status>), Condvar::new()));
        let data_cb = data_done.clone();
        let data_driver = self.data.try_start_session();
        let data_driver_guid = data_driver.as_ref().map(Session::guid);
        let data_token = {
            let mut in_flight = self
                .in_flight_ckpt
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(token) = self.data.inner.checkpoint_with_hooks(
                None,
                None,
                None,
                Some(Box::new(move |status| {
                    let mut guard = data_cb.0.lock().unwrap_or_else(|e| e.into_inner());
                    *guard = Some(status);
                    data_cb.1.notify_all();
                })),
            ) else {
                cleanup(self.index.checkpoint_dirs(), index_token);
                in_flight.index_token = None;
                drop(in_flight);
                drop(data_driver);
                return Err(Status::IoError);
            };
            in_flight.data_token = Some(token);
            in_flight.data_driver_guid = data_driver_guid;
            token
        };
        let data_status = if let Some(mut driver) = data_driver {
            let status = loop {
                driver.complete_pending(false);
                if let Some(status) = *data_done.0.lock().unwrap_or_else(|e| e.into_inner()) {
                    break status;
                }
                std::thread::yield_now();
            };
            drop(driver);
            status
        } else {
            loop {
                let guard = data_done.0.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(status) = *guard {
                    break status;
                }
                let (guard, _) = data_done
                    .1
                    .wait_timeout(guard, std::time::Duration::from_millis(1))
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(status) = *guard {
                    break status;
                }
                drop(guard);
                self.data.inner.advance_abandoned_if_empty();
            }
        };
        let mut in_flight = self
            .in_flight_ckpt
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(dirs) = self.data.inner.dirs.as_ref() else {
            cleanup(self.index.checkpoint_dirs(), index_token);
            in_flight.index_token = None;
            in_flight.data_token = None;
            return Err(Status::IoError);
        };
        if data_status != Status::Ok {
            cleanup(dirs, data_token);
            cleanup(self.index.checkpoint_dirs(), index_token);
            in_flight.index_token = None;
            in_flight.data_token = None;
            return Err(data_status);
        }

        if write_cold_index_token(
            &dirs.index(data_token).join("cold-index-token"),
            index_token,
        )
        .is_err()
        {
            cleanup(dirs, data_token);
            cleanup(self.index.checkpoint_dirs(), index_token);
            in_flight.index_token = None;
            in_flight.data_token = None;
            return Err(Status::IoError);
        }
        in_flight.index_token = None;
        in_flight.data_token = None;
        Ok((data_token, index_token))
    }

    /// Restores the cold index before replaying the data log. A partial
    /// recovery requires a fresh store before accepting more sessions.
    pub fn recover(&mut self, token: Guid) -> Result<RecoveryInfo, Status> {
        if !self.ready || !self.data.recovery_ready() {
            return Err(Status::Aborted);
        }
        let index_token = self.paired_index_token(token)?;
        self.ready = false;
        self.index.recover(index_token)?;
        let mut index = self.index.try_start_session().ok_or(Status::Aborted)?;
        let mut serial = 0;
        let result = self.data.recover_with_index(
            token,
            token,
            Some(&mut |hash, address| {
                serial += 1;
                let completed = Rc::new(Cell::new(None));
                let observed = completed.clone();
                let update =
                    index.update(hash, ColdIndexUpdate::Set(address), serial, move |result| {
                        observed.set(Some(result));
                    });
                let update = if update == Err(Status::Pending) {
                    index.complete_pending(true);
                    completed.get().ok_or(Status::Corruption)?
                } else {
                    update
                };
                match update? {
                    ColdIndexOutcome::Entry(_) => Ok(()),
                    ColdIndexOutcome::Conflict(_) => Err(Status::Corruption),
                }
            }),
        );
        self.ready = result.is_ok();
        result
    }
}

#[derive(Clone, Copy)]
enum Mutation {
    Upsert,
    Delete {
        force: bool,
    },
    Conditional {
        expected: ColdIndexEntry,
        tombstone: bool,
    },
}

#[derive(Clone)]
struct Tombstone<C>(C);

// SAFETY: The wrapped context owns the key and supplies all shallow-key operations.
unsafe impl<K: Key, C: DeleteContext<K>> KeyContext<K> for Tombstone<C> {
    fn key(&self) -> &K {
        self.0.key()
    }
    fn key_hash(&self) -> u64 {
        self.0.key_hash()
    }
    fn key_size(&self) -> u32 {
        self.0.key_size()
    }
    fn key_equals(&self, key: &K) -> bool {
        self.0.key_equals(key)
    }
    unsafe fn key_equals_ptr(&self, key: *const K) -> bool {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        unsafe { self.0.key_equals_ptr(key) }
    }
    unsafe fn write_key(&self, dst: *mut K) {
        // SAFETY: The caller supplies the unpublished key allocation.
        unsafe { self.0.write_key(dst) };
    }
}

// SAFETY: The value initializes its own empty representation at the size
// selected by the delete context. Cold writes always append.
unsafe impl<K: Key, V: Value, C: DeleteContext<K>> UpsertContext<K, V> for Tombstone<C> {
    fn value_size(&self) -> u32 {
        self.0.value_size().unwrap_or(size_of::<V>() as u32)
    }
    fn put(&mut self, slot: ValueSlot<'_, V>) {
        V::initialize_empty(slot);
    }
    fn put_atomic(&mut self, _: &V) -> bool {
        false
    }
    fn on_complete(&mut self, status: Status) {
        self.0.on_complete(status);
    }
}

#[derive(Clone)]
struct Presence<C, F> {
    ctx: C,
    complete: F,
}

// SAFETY: All key operations use the owned, cloneable request.
unsafe impl<K: Key, C: KeyContext<K>, F> KeyContext<K> for Presence<C, F> {
    fn key(&self) -> &K {
        self.ctx.key()
    }
    fn key_hash(&self) -> u64 {
        self.ctx.key_hash()
    }
    fn key_size(&self) -> u32 {
        self.ctx.key_size()
    }
    fn key_equals(&self, key: &K) -> bool {
        self.ctx.key_equals(key)
    }
    unsafe fn key_equals_ptr(&self, key: *const K) -> bool {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        unsafe { self.ctx.key_equals_ptr(key) }
    }
    unsafe fn write_key(&self, dst: *mut K) {
        // SAFETY: The caller supplies the unpublished key allocation.
        unsafe { self.ctx.write_key(dst) };
    }
}

impl<K: Key, V: Value, C: KeyContext<K>, F: FnMut(&mut C, Status)> ReadContext<K, V>
    for Presence<C, F>
{
    fn get(&mut self, _: &V) {}
    unsafe fn get_from_log(&mut self, _: *const V, _: bool) {}
    fn on_complete(&mut self, status: Status) {
        (self.complete)(&mut self.ctx, status);
    }
}

#[derive(Clone)]
struct ColdRmwRead<C, F> {
    ctx: C,
    words: Vec<AlignedUninitBlock>,
    complete: F,
}

// SAFETY: The owned context supplies the complete key or all shallow-key
// operations, and its clone retains the key for deferred completion.
unsafe impl<K: Key, C: KeyContext<K>, F> KeyContext<K> for ColdRmwRead<C, F> {
    fn key(&self) -> &K {
        self.ctx.key()
    }
    fn key_hash(&self) -> u64 {
        self.ctx.key_hash()
    }
    fn key_size(&self) -> u32 {
        self.ctx.key_size()
    }
    fn key_equals(&self, key: &K) -> bool {
        self.ctx.key_equals(key)
    }
    unsafe fn key_equals_ptr(&self, key: *const K) -> bool {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        unsafe { self.ctx.key_equals_ptr(key) }
    }
    unsafe fn write_key(&self, dst: *mut K) {
        // SAFETY: The caller supplies the unpublished key allocation.
        unsafe { self.ctx.write_key(dst) };
    }
}

impl<K: Key, V: Value, C: KeyContext<K>, F: FnMut(&mut C, Vec<AlignedUninitBlock>, Status)>
    ReadContext<K, V> for ColdRmwRead<C, F>
{
    fn get(&mut self, _: &V) {
        unreachable!("cold reads supply the complete record allocation");
    }

    unsafe fn get_from_log(&mut self, value: *const V, _: bool) {
        // SAFETY: The caller protects the complete initialized value.
        let len = unsafe { V::size_ptr(value) } as usize;
        self.words = AlignedUninitBlock::alloc_bytes(len);
        if len > 0 {
            // SAFETY: ColdStore writes are strictly append-only. The complete
            // immutable allocation is readable during this callback and buffers are disjoint.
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

#[cfg(feature = "stats")]
#[derive(Clone)]
struct ColdReadCallback<C, F> {
    ctx: Option<C>,
    complete: F,
}

// SAFETY: The owned context supplies the complete key or all shallow-key
// operations, and its clone retains the key for deferred completion.
#[cfg(feature = "stats")]
unsafe impl<K: Key, C: KeyContext<K>, F> KeyContext<K> for ColdReadCallback<C, F> {
    fn key(&self) -> &K {
        self.ctx.as_ref().expect("live cold read").key()
    }
    fn key_hash(&self) -> u64 {
        self.ctx.as_ref().expect("live cold read").key_hash()
    }
    fn key_size(&self) -> u32 {
        self.ctx.as_ref().expect("live cold read").key_size()
    }
    fn key_equals(&self, key: &K) -> bool {
        self.ctx.as_ref().expect("live cold read").key_equals(key)
    }
    unsafe fn key_equals_ptr(&self, key: *const K) -> bool {
        // SAFETY: caller guarantees a complete, aligned, initialized key.
        unsafe {
            self.ctx
                .as_ref()
                .expect("live cold read")
                .key_equals_ptr(key)
        }
    }
    unsafe fn write_key(&self, dst: *mut K) {
        // SAFETY: The caller supplies the unpublished key allocation.
        unsafe { self.ctx.as_ref().expect("live cold read").write_key(dst) };
    }
}

#[cfg(feature = "stats")]
impl<K: Key, V: Value, C: ReadContext<K, V>, F: FnMut(C, Status)> ReadContext<K, V>
    for ColdReadCallback<C, F>
{
    fn get(&mut self, value: &V) {
        self.ctx.as_mut().expect("live cold read").get(value);
    }

    unsafe fn get_from_log(&mut self, value: *const V, atomic: bool) {
        // SAFETY: The caller protects the complete initialized value.
        unsafe {
            self.ctx
                .as_mut()
                .expect("live cold read")
                .get_from_log(value, atomic);
        }
    }

    fn on_complete(&mut self, status: Status) {
        let ctx = self.ctx.take().expect("cold read completed once");
        (self.complete)(ctx, status);
    }
}

type Continuation<K, V> = Box<dyn FnOnce(&mut ColdStoreSession<'_, K, V>)>;
type PendingIndexOp<K, V> = Box<dyn FnOnce(&mut ColdStoreSession<'_, K, V>, ColdIndexResult)>;

pub struct ColdStoreSession<'a, K: Key, V: Value> {
    index: ColdIndexSession<'a>,
    data: Session<'a, K, V>,
    ready: Rc<RefCell<Vec<Continuation<K, V>>>>,
    pending_index_ops: Rc<RefCell<HashMap<u64, PendingIndexOp<K, V>>>>,
    next_index_op: u64,
    cold_data_pin: Option<DiskPin<'a>>,
    notifier: Arc<PendingNotifier>,
}

impl<'a, K: Key, V: Value> ColdStoreSession<'a, K, V> {
    pub fn guid(&self) -> Guid {
        self.data.guid()
    }

    pub(crate) fn set_notifier(&mut self, notifier: Arc<PendingNotifier>) {
        self.index.set_notifier(notifier.clone());
        self.data.set_notifier(notifier.clone());
        self.notifier = notifier;
    }

    pub(crate) fn has_in_flight_disk_io(&self) -> bool {
        self.index.has_in_flight_disk_io() || self.data.has_in_flight_disk_io()
    }

    pub(crate) fn has_queued_ready_or_retry(&self) -> bool {
        !self.ready.borrow().is_empty() || self.index.has_retry() || self.data.has_retry()
    }

    pub(crate) fn set_disk_pins(&mut self, data_pin: DiskPin<'a>, index_pin: DiskPin<'a>) {
        self.data.set_disk_pin(data_pin);
        self.index.set_disk_pin(index_pin);
        self.cold_data_pin = Some(data_pin);
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.index.pending_count() != 0
            || self.data.pending_count() != 0
            || !self.ready.borrow().is_empty()
            || !self.pending_index_ops.borrow().is_empty()
    }

    pub(crate) fn in_checkpoint(&self) -> bool {
        self.index.in_checkpoint() || self.data.in_checkpoint()
    }

    pub(crate) fn compact_index_prefix(&mut self, threads: usize) -> Result<Address, Status> {
        self.with_index(|index| index.compact_prefix(threads))
    }

    /// Looks up the chain head, then reads the matching data record.
    pub fn read<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let tracker = self.data.store().stats.enabled().then(|| {
            Rc::new(super::stats::ColdOpTracker::new(
                super::stats::StatsOpKind::Read,
            ))
        });
        let status = self.read_inner(
            ctx,
            serial,
            #[cfg(feature = "stats")]
            tracker.clone(),
        );
        #[cfg(feature = "stats")]
        if status != Status::Pending
            && let Some(ref tracker) = tracker
        {
            tracker.finish(&self.data.store().stats, false);
        }
        status
    }

    fn read_inner<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        loop {
            // Snapshot `begin` before `index.lookup` so that even if compaction
            // advances `begin` before `read_cold`, `read_from_entry` enters the
            // slow path instead of returning a premature `NotFound`.
            let begin_before = self.data.store().hlog.begin.load();
            let needs_retry = Rc::new(Cell::new(false));
            let retry_flag = needs_retry.clone();
            let ready = self.ready.clone();
            let mut pending = ctx.clone();
            #[cfg(feature = "stats")]
            let cb_tracker = tracker.clone();
            let result = self.with_index(|index| {
                index.lookup(ctx.key_hash(), serial, move |result| {
                    ready.borrow_mut().push(Box::new(move |session| {
                        let status = if retry_flag.get() {
                            session.read_inner(
                                &mut pending,
                                serial,
                                #[cfg(feature = "stats")]
                                cb_tracker.clone(),
                            )
                        } else {
                            match Self::read_index_result(
                                &mut session.data,
                                &mut pending,
                                result,
                                begin_before,
                                #[cfg(feature = "stats")]
                                &session.ready,
                                #[cfg(feature = "stats")]
                                cb_tracker.clone(),
                            ) {
                                ControlFlow::Break(status) => status,
                                ControlFlow::Continue(()) => session.read_inner(
                                    &mut pending,
                                    serial,
                                    #[cfg(feature = "stats")]
                                    cb_tracker.clone(),
                                ),
                            }
                        };
                        if status != Status::Pending {
                            #[cfg(feature = "stats")]
                            if let Some(ref tracker) = cb_tracker {
                                tracker.finish(&session.data.store().stats, false);
                            }
                            pending.on_complete(status);
                        }
                    }));
                })
            });
            if result == Err(Status::Pending) {
                #[cfg(feature = "stats")]
                if let Some(ref tracker) = tracker {
                    tracker.mark_pending(&self.data.store().stats);
                }
                if let Some(pin) = self.cold_data_pin {
                    let (b_data, freshly_pinned) = super::f2::pin_log(pin, &self.data.store().hlog);
                    if freshly_pinned
                        && (self.data.store().hlog.begin.load() != b_data || b_data != begin_before)
                    {
                        needs_retry.set(true);
                    }
                }
                return Status::Pending;
            }
            match Self::read_index_result(
                &mut self.data,
                ctx,
                result,
                begin_before,
                #[cfg(feature = "stats")]
                &self.ready,
                #[cfg(feature = "stats")]
                tracker.clone(),
            ) {
                ControlFlow::Break(status) => return status,
                ControlFlow::Continue(()) => continue,
            }
        }
    }

    fn read_index_result<C>(
        data: &mut Session<'_, K, V>,
        ctx: &mut C,
        result: ColdIndexResult,
        begin: Address,
        #[cfg(feature = "stats")] ready: &Rc<RefCell<Vec<Continuation<K, V>>>>,
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> ControlFlow<Status>
    where
        C: ReadContext<K, V> + Clone + 'static,
    {
        match result {
            Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(entry))) => {
                let _guard = data.epoch_scope();
                #[cfg(feature = "stats")]
                {
                    if let Some(tracker) = tracker {
                        let ready = ready.clone();
                        let cb_tracker = tracker.clone();
                        let mut probe = ColdReadCallback {
                            ctx: Some(ctx.clone()),
                            complete: move |mut pending: C, status| {
                                let cb_tracker = cb_tracker.clone();
                                ready.borrow_mut().push(Box::new(move |session| {
                                    cb_tracker.finish(&session.data.store().stats, false);
                                    pending.on_complete(status);
                                }));
                            },
                        };
                        let flow = data.read_cold(&mut probe, entry, begin, Some(tracker));
                        if !matches!(flow, ControlFlow::Break(Status::Pending)) {
                            *ctx = probe.ctx.take().expect("synchronous cold read");
                        }
                        flow
                    } else {
                        data.read_cold(ctx, entry, begin, None)
                    }
                }
                #[cfg(not(feature = "stats"))]
                {
                    data.read_cold(ctx, entry, begin)
                }
            }
            Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Empty | ColdIndexEntry::Reserved)) => {
                ControlFlow::Break(Status::NotFound)
            }
            Ok(ColdIndexOutcome::Conflict(_)) => unreachable!("lookup does not update the index"),
            Err(status) => ControlFlow::Break(status),
        }
    }

    /// Appends a record and conditionally publishes its address in the cold index.
    pub fn upsert<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let tracker = self.data.store().stats.enabled().then(|| {
            Rc::new(super::stats::ColdOpTracker::new(
                super::stats::StatsOpKind::Upsert,
            ))
        });
        let status = self.mutate_inner(
            ctx,
            serial,
            Mutation::Upsert,
            #[cfg(feature = "stats")]
            tracker.clone(),
        );
        #[cfg(feature = "stats")]
        if status != Status::Pending
            && let Some(ref tracker) = tracker
        {
            tracker.finish(&self.data.store().stats, false);
        }
        status
    }

    /// Reads the current value (if any), appends the modified value, and publishes
    /// it via `ColdIndex` CAS. Retries automatically on concurrent slot updates.
    pub fn rmw<C>(&mut self, ctx: &mut C, serial: u64) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        self.rmw_with_options(ctx, serial, RmwOptions::default())
    }

    /// Like [`ColdStoreSession::rmw`], honoring [`RmwOptions::create_if_not_exists`].
    pub fn rmw_with_options<C>(&mut self, ctx: &mut C, serial: u64, options: RmwOptions) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let tracker = self.data.store().stats.enabled().then(|| {
            Rc::new(super::stats::ColdOpTracker::new(
                super::stats::StatsOpKind::Rmw,
            ))
        });
        let status = self.rmw_with_options_inner(
            ctx,
            serial,
            options,
            #[cfg(feature = "stats")]
            tracker.clone(),
        );
        #[cfg(feature = "stats")]
        if status != Status::Pending
            && let Some(ref tracker) = tracker
        {
            tracker.finish(&self.data.store().stats, false);
        }
        status
    }

    fn rmw_with_options_inner<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        options: RmwOptions,
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        let begin_before = self.data.store().hlog.begin.load();
        let ready = self.ready.clone();
        let mut pending = ctx.clone();
        #[cfg(feature = "stats")]
        let cb_tracker = tracker.clone();
        let result = self.with_index(|index| {
            index.lookup(ctx.key_hash(), serial, move |result| {
                ready.borrow_mut().push(Box::new(move |session| {
                    let status = session.rmw_after_index(
                        &mut pending,
                        serial,
                        options,
                        begin_before,
                        result,
                        #[cfg(feature = "stats")]
                        cb_tracker.clone(),
                    );
                    if status != Status::Pending {
                        #[cfg(feature = "stats")]
                        if let Some(ref tracker) = cb_tracker {
                            tracker.finish(&session.data.store().stats, false);
                        }
                        pending.on_complete(status);
                    }
                }));
            })
        });
        self.rmw_after_index(
            ctx,
            serial,
            options,
            begin_before,
            result,
            #[cfg(feature = "stats")]
            tracker,
        )
    }

    fn rmw_after_index<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        options: RmwOptions,
        mut begin_before: Address,
        mut result: ColdIndexResult,
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        loop {
            let expected = match result {
                Ok(ColdIndexOutcome::Entry(entry) | ColdIndexOutcome::Conflict(entry)) => entry,
                Err(Status::Pending) => {
                    #[cfg(feature = "stats")]
                    if let Some(ref tracker) = tracker {
                        tracker.mark_pending(&self.data.store().stats);
                    }
                    return Status::Pending;
                }
                Err(status) => return status,
            };
            match expected {
                ColdIndexEntry::Empty | ColdIndexEntry::Reserved => {
                    if !options.create_if_not_exists {
                        return Status::NotFound;
                    }
                    // SAFETY: `None` carries no pointer.
                    match unsafe {
                        self.publish_rmw_record(
                            ctx,
                            expected,
                            None,
                            serial,
                            options,
                            #[cfg(feature = "stats")]
                            tracker.clone(),
                        )
                    } {
                        ControlFlow::Continue(observed) => {
                            begin_before = self.data.store().hlog.begin.load();
                            result = Ok(ColdIndexOutcome::Conflict(observed));
                        }
                        ControlFlow::Break(status) => return status,
                    }
                }
                ColdIndexEntry::Published(head) => {
                    let ready = self.ready.clone();
                    #[cfg(feature = "stats")]
                    let cb_tracker = tracker.clone();
                    let mut read = ColdRmwRead {
                        ctx: ctx.clone(),
                        words: Vec::new(),
                        complete: move |ctx: &mut C, mut words: Vec<AlignedUninitBlock>, status| {
                            let mut pending = ctx.clone();
                            #[cfg(feature = "stats")]
                            let cb_tracker = cb_tracker.clone();
                            ready.borrow_mut().push(Box::new(move |session| {
                                let status = session.rmw_after_read(
                                    &mut pending,
                                    expected,
                                    serial,
                                    options,
                                    status,
                                    &mut words,
                                    #[cfg(feature = "stats")]
                                    cb_tracker.clone(),
                                );
                                if status != Status::Pending {
                                    #[cfg(feature = "stats")]
                                    if let Some(ref tracker) = cb_tracker {
                                        tracker.finish(&session.data.store().stats, false);
                                    }
                                    pending.on_complete(status);
                                }
                            }));
                        },
                    };
                    let read_flow = self.with_data(|data| {
                        data.read_cold(
                            &mut read,
                            head,
                            begin_before,
                            #[cfg(feature = "stats")]
                            tracker.clone(),
                        )
                    });
                    match read_flow {
                        ControlFlow::Continue(()) => {
                            return self.rmw_with_options_inner(
                                ctx,
                                serial,
                                options,
                                #[cfg(feature = "stats")]
                                tracker,
                            );
                        }
                        ControlFlow::Break(Status::Pending) => return Status::Pending,
                        ControlFlow::Break(status) => {
                            match self.rmw_finish_read(
                                ctx,
                                expected,
                                serial,
                                options,
                                status,
                                &mut read.words,
                                #[cfg(feature = "stats")]
                                tracker.clone(),
                            ) {
                                ControlFlow::Continue(observed) => {
                                    begin_before = self.data.store().hlog.begin.load();
                                    result = Ok(ColdIndexOutcome::Conflict(observed));
                                }
                                ControlFlow::Break(final_status) => return final_status,
                            }
                        }
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn rmw_after_read<C>(
        &mut self,
        ctx: &mut C,
        expected: ColdIndexEntry,
        serial: u64,
        options: RmwOptions,
        status: Status,
        words: &mut [AlignedUninitBlock],
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        match self.rmw_finish_read(
            ctx,
            expected,
            serial,
            options,
            status,
            words,
            #[cfg(feature = "stats")]
            tracker.clone(),
        ) {
            ControlFlow::Break(status) => status,
            ControlFlow::Continue(observed) => {
                let begin = self.data.store().hlog.begin.load();
                self.rmw_after_index(
                    ctx,
                    serial,
                    options,
                    begin,
                    Ok(ColdIndexOutcome::Conflict(observed)),
                    #[cfg(feature = "stats")]
                    tracker,
                )
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn rmw_finish_read<C>(
        &mut self,
        ctx: &mut C,
        expected: ColdIndexEntry,
        serial: u64,
        options: RmwOptions,
        status: Status,
        words: &mut [AlignedUninitBlock],
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> ControlFlow<Status, ColdIndexEntry>
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        match status {
            Status::Ok => {
                let value = words.as_mut_ptr().cast::<V>() as *const V;
                // SAFETY: A successful cold read copied a complete `V` into
                // 64-byte-aligned mutable storage (`as_mut_ptr()` preserves
                // provenance for `V` with `UnsafeCell` and inline tails) that
                // lives through the append.
                unsafe {
                    self.publish_rmw_record(
                        ctx,
                        expected,
                        Some(value),
                        serial,
                        options,
                        #[cfg(feature = "stats")]
                        tracker,
                    )
                }
            }
            Status::NotFound => {
                if !options.create_if_not_exists {
                    ControlFlow::Break(Status::NotFound)
                } else {
                    // SAFETY: `None` carries no pointer.
                    unsafe {
                        self.publish_rmw_record(
                            ctx,
                            expected,
                            None,
                            serial,
                            options,
                            #[cfg(feature = "stats")]
                            tracker,
                        )
                    }
                }
            }
            other => ControlFlow::Break(other),
        }
    }

    unsafe fn publish_rmw_record<C>(
        &mut self,
        ctx: &mut C,
        expected: ColdIndexEntry,
        source: Option<*const V>,
        serial: u64,
        options: RmwOptions,
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> ControlFlow<Status, ColdIndexEntry>
    where
        C: RmwContext<K, V> + Clone + 'static,
    {
        let previous = match expected {
            ColdIndexEntry::Published(address) => address,
            ColdIndexEntry::Empty | ColdIndexEntry::Reserved => Address::INVALID,
        };
        // SAFETY: caller upholds `source` validity through this append.
        let address = match self
            .with_data(|data| unsafe { data.append_cold_rmw_record(ctx, previous, source) })
        {
            Ok(address) => address,
            Err(status) => return ControlFlow::Break(status),
        };
        let ready = self.ready.clone();
        let mut pending = ctx.clone();
        #[cfg(feature = "stats")]
        let cb_tracker = tracker.clone();
        let result = self.with_index(|index| {
            index.update(
                ctx.key_hash(),
                ColdIndexUpdate::CompareExchange { expected, address },
                serial,
                move |result| {
                    ready.borrow_mut().push(Box::new(move |session| {
                        let status = match session.finish_publication(
                            address,
                            result,
                            #[cfg(feature = "stats")]
                            cb_tracker.as_deref(),
                        ) {
                            ControlFlow::Continue(observed) => {
                                let begin = session.data.store().hlog.begin.load();
                                session.rmw_after_index(
                                    &mut pending,
                                    serial,
                                    options,
                                    begin,
                                    Ok(ColdIndexOutcome::Conflict(observed)),
                                    #[cfg(feature = "stats")]
                                    cb_tracker.clone(),
                                )
                            }
                            ControlFlow::Break(status) => status,
                        };
                        if status != Status::Pending {
                            #[cfg(feature = "stats")]
                            if let Some(ref tracker) = cb_tracker {
                                tracker.finish(&session.data.store().stats, false);
                            }
                            pending.on_complete(status);
                        }
                    }));
                },
            )
        });
        if result == Err(Status::Pending) {
            #[cfg(feature = "stats")]
            if let Some(ref tracker) = tracker {
                tracker.mark_pending(&self.data.store().stats);
            }
            return ControlFlow::Break(Status::Pending);
        }
        self.finish_publication(
            address,
            result,
            #[cfg(feature = "stats")]
            tracker.as_deref(),
        )
    }

    pub fn delete<C>(&mut self, ctx: &C, serial: u64, options: DeleteOptions) -> Status
    where
        C: DeleteContext<K> + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let tracker = self.data.store().stats.enabled().then(|| {
            Rc::new(super::stats::ColdOpTracker::new(
                super::stats::StatsOpKind::Delete,
            ))
        });
        let status = self.mutate_inner(
            &mut Tombstone(ctx.clone()),
            serial,
            Mutation::Delete {
                force: options.force_tombstone,
            },
            #[cfg(feature = "stats")]
            tracker.clone(),
        );
        #[cfg(feature = "stats")]
        if status != Status::Pending
            && let Some(ref tracker) = tracker
        {
            tracker.finish(&self.data.store().stats, false);
        }
        status
    }

    /// Observes the slot used by conditional_insert. The returned head may
    /// belong to a different key that shares the slot.
    pub fn lookup_head<F>(&mut self, hash: u64, serial: u64, complete: F) -> ColdIndexResult
    where
        F: FnOnce(ColdIndexResult) + Clone + 'static,
    {
        self.with_index(|index| index.lookup(hash, serial, complete))
    }

    /// Publishes a new record only if the slot still holds the caller's
    /// snapshot. A competing update returns Aborted.
    pub fn conditional_insert<C>(
        &mut self,
        ctx: &mut C,
        expected: ColdIndexEntry,
        serial: u64,
    ) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        self.copy_if_head(ctx, expected, false, serial)
    }

    pub(crate) fn copy_if_head<C>(
        &mut self,
        ctx: &mut C,
        expected: ColdIndexEntry,
        tombstone: bool,
        serial: u64,
    ) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        #[cfg(feature = "stats")]
        let tracker = self.data.store().stats.enabled().then(|| {
            Rc::new(super::stats::ColdOpTracker::new(
                super::stats::StatsOpKind::ConditionalInsert,
            ))
        });
        let status = self.apply_mutation(
            ctx,
            Mutation::Conditional {
                expected,
                tombstone,
            },
            serial,
            Ok(ColdIndexOutcome::Entry(expected)),
            #[cfg(feature = "stats")]
            tracker.clone(),
        );
        #[cfg(feature = "stats")]
        if status != Status::Pending
            && let Some(ref tracker) = tracker
        {
            tracker.finish(&self.data.store().stats, status == Status::Ok);
        }
        status
    }

    pub(crate) fn data_session(&self) -> &Session<'_, K, V> {
        &self.data
    }

    fn index_op_callback(&mut self) -> (u64, impl FnOnce(ColdIndexResult) + Clone + 'static) {
        let op_id = self.next_index_op;
        self.next_index_op = self.next_index_op.wrapping_add(1);
        let ready = self.ready.clone();
        let pending_ops = self.pending_index_ops.clone();
        let callback = move |result| {
            let pending_ops_exec = pending_ops.clone();
            ready.borrow_mut().push(Box::new(move |session| {
                let op = pending_ops_exec.borrow_mut().remove(&op_id);
                if let Some(op) = op {
                    op(session, result);
                }
            }));
        };
        (op_id, callback)
    }

    fn mutate_inner<C>(
        &mut self,
        ctx: &mut C,
        serial: u64,
        mutation: Mutation,
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        let (op_id, callback) = self.index_op_callback();
        let result = self.with_index(|index| index.lookup(ctx.key_hash(), serial, callback));
        if result == Err(Status::Pending) {
            #[cfg(feature = "stats")]
            if let Some(ref tracker) = tracker {
                tracker.mark_pending(&self.data.store().stats);
            }
            let mut pending = ctx.clone();
            self.pending_index_ops.borrow_mut().insert(
                op_id,
                Box::new(move |session, result| {
                    let status = session.apply_mutation(
                        &mut pending,
                        mutation,
                        serial,
                        result,
                        #[cfg(feature = "stats")]
                        tracker.clone(),
                    );
                    if status != Status::Pending {
                        #[cfg(feature = "stats")]
                        if let Some(ref tracker) = tracker {
                            tracker.finish(&session.data.store().stats, false);
                        }
                        pending.on_complete(status);
                    }
                }),
            );
            return Status::Pending;
        }
        self.apply_mutation(
            ctx,
            mutation,
            serial,
            result,
            #[cfg(feature = "stats")]
            tracker,
        )
    }

    fn apply_mutation<C>(
        &mut self,
        ctx: &mut C,
        mutation: Mutation,
        serial: u64,
        mut result: ColdIndexResult,
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        loop {
            let expected = match result {
                Ok(ColdIndexOutcome::Entry(entry) | ColdIndexOutcome::Conflict(entry)) => entry,
                Err(status) => return status,
            };
            if matches!(mutation, Mutation::Conditional { expected: snapshot, .. } if expected != snapshot)
            {
                return Status::Aborted;
            }
            if let Mutation::Delete { force: false } = mutation {
                let status = self.check_delete_target(
                    ctx,
                    expected,
                    serial,
                    #[cfg(feature = "stats")]
                    tracker.clone(),
                );
                if status != Status::Ok {
                    return status;
                }
            }
            result = match self.publish_record(
                ctx,
                mutation,
                expected,
                serial,
                #[cfg(feature = "stats")]
                tracker.clone(),
            ) {
                ControlFlow::Continue(observed) => Ok(ColdIndexOutcome::Conflict(observed)),
                ControlFlow::Break(status) => return status,
            };
        }
    }

    fn check_delete_target<C>(
        &mut self,
        ctx: &C,
        expected: ColdIndexEntry,
        serial: u64,
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> Status
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        let ColdIndexEntry::Published(address) = expected else {
            return Status::NotFound;
        };
        let ready = self.ready.clone();
        #[cfg(feature = "stats")]
        let cb_tracker = tracker.clone();
        let mut probe = Presence {
            ctx: ctx.clone(),
            complete: move |ctx: &mut C, status| {
                let mut pending = ctx.clone();
                #[cfg(feature = "stats")]
                let cb_tracker = cb_tracker.clone();
                ready.borrow_mut().push(Box::new(move |session| {
                    let status = if status == Status::Ok {
                        let mutation = Mutation::Delete { force: false };
                        match session.publish_record(
                            &mut pending,
                            mutation,
                            expected,
                            serial,
                            #[cfg(feature = "stats")]
                            cb_tracker.clone(),
                        ) {
                            ControlFlow::Continue(entry) => session.apply_mutation(
                                &mut pending,
                                mutation,
                                serial,
                                Ok(ColdIndexOutcome::Conflict(entry)),
                                #[cfg(feature = "stats")]
                                cb_tracker.clone(),
                            ),
                            ControlFlow::Break(status) => status,
                        }
                    } else {
                        status
                    };
                    if status != Status::Pending {
                        #[cfg(feature = "stats")]
                        if let Some(ref tracker) = cb_tracker {
                            tracker.finish(&session.data.store().stats, false);
                        }
                        pending.on_complete(status);
                    }
                }));
            },
        };
        self.with_data(|data| {
            let begin = data.store().hlog.begin.load();
            match data.read_cold(
                &mut probe,
                address,
                begin,
                #[cfg(feature = "stats")]
                tracker,
            ) {
                ControlFlow::Break(status) => status,
                ControlFlow::Continue(()) => {
                    unreachable!("check_delete_target is not used with F2 disk pins")
                }
            }
        })
    }

    fn publish_record<C>(
        &mut self,
        ctx: &mut C,
        mutation: Mutation,
        expected: ColdIndexEntry,
        serial: u64,
        #[cfg(feature = "stats")] tracker: Option<Rc<super::stats::ColdOpTracker>>,
    ) -> ControlFlow<Status, ColdIndexEntry>
    where
        C: UpsertContext<K, V> + Clone + 'static,
    {
        let previous = match expected {
            ColdIndexEntry::Published(address) => address,
            ColdIndexEntry::Empty | ColdIndexEntry::Reserved => Address::INVALID,
        };
        let tombstone = matches!(
            mutation,
            Mutation::Delete { .. }
                | Mutation::Conditional {
                    tombstone: true,
                    ..
                }
        );
        let address = match self.with_data(|data| data.append_cold_record(ctx, previous, tombstone))
        {
            Ok(address) => address,
            Err(status) => return ControlFlow::Break(status),
        };
        let (op_id, callback) = self.index_op_callback();
        let result = self.with_index(|index| {
            index.update(
                ctx.key_hash(),
                ColdIndexUpdate::CompareExchange { expected, address },
                serial,
                callback,
            )
        });
        if result == Err(Status::Pending) {
            #[cfg(feature = "stats")]
            if let Some(ref tracker) = tracker {
                tracker.mark_pending(&self.data.store().stats);
            }
            let mut pending = ctx.clone();
            self.pending_index_ops.borrow_mut().insert(
                op_id,
                Box::new(move |session, result| {
                    let status = match session.finish_publication(
                        address,
                        result,
                        #[cfg(feature = "stats")]
                        tracker.as_deref(),
                    ) {
                        ControlFlow::Continue(observed) => session.apply_mutation(
                            &mut pending,
                            mutation,
                            serial,
                            Ok(ColdIndexOutcome::Conflict(observed)),
                            #[cfg(feature = "stats")]
                            tracker.clone(),
                        ),
                        ControlFlow::Break(status) => status,
                    };
                    if status != Status::Pending {
                        #[cfg(feature = "stats")]
                        if let Some(ref tracker) = tracker {
                            let copied = matches!(mutation, Mutation::Conditional { .. })
                                && status == Status::Ok;
                            tracker.finish(&session.data.store().stats, copied);
                        }
                        pending.on_complete(status);
                    }
                }),
            );
            return ControlFlow::Break(Status::Pending);
        }
        self.finish_publication(
            address,
            result,
            #[cfg(feature = "stats")]
            tracker.as_deref(),
        )
    }

    fn finish_publication(
        &mut self,
        address: Address,
        result: ColdIndexResult,
        #[cfg(feature = "stats")] tracker: Option<&super::stats::ColdOpTracker>,
    ) -> ControlFlow<Status, ColdIndexEntry> {
        match result {
            Ok(ColdIndexOutcome::Entry(_)) => ControlFlow::Break(Status::Ok),
            Err(Status::Pending) => ControlFlow::Break(Status::Pending),
            Ok(ColdIndexOutcome::Conflict(entry)) => {
                self.with_data(|data| data.invalidate_cold_append(address));
                #[cfg(feature = "stats")]
                if let Some(tracker) = tracker {
                    tracker.record_invalidation();
                }
                ControlFlow::Continue(entry)
            }
            Err(status) => {
                self.with_data(|data| data.invalidate_cold_append(address));
                #[cfg(feature = "stats")]
                if let Some(tracker) = tracker {
                    tracker.record_invalidation();
                }
                ControlFlow::Break(status)
            }
        }
    }

    // Each nested session is parked while the other may wait for a page.
    // Pending operations retain owned state and log addresses between calls.
    fn with_index<T>(&mut self, operation: impl FnOnce(&mut ColdIndexSession<'_>) -> T) -> T {
        let _guard = self.index.epoch_scope();
        operation(&mut self.index)
    }

    fn with_data<T>(&mut self, operation: impl FnOnce(&mut Session<'_, K, V>) -> T) -> T {
        let _guard = self.data.epoch_scope();
        operation(&mut self.data)
    }

    pub fn refresh(&mut self) {
        self.with_index(|index| index.refresh());
        self.with_data(|data| data.refresh());
    }

    pub fn complete_pending(&mut self, wait: bool) -> bool {
        const MAX_SPIN_ITERS: u32 = 32;
        let mut spins = 0u32;
        loop {
            let index_before = self.index.pending_count();
            let data_before = self.data.pending_count();
            let index_done = self.with_index(|index| index.complete_pending(false));
            let ready = std::mem::take(&mut *self.ready.borrow_mut());
            let ran_ready = !ready.is_empty();
            if ran_ready {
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
            let data_done = self.with_data(|data| data.complete_pending(false));
            if index_done
                && self.index.pending_count() == 0
                && data_done
                && self.data.pending_count() == 0
                && self.ready.borrow().is_empty()
                && self.pending_index_ops.borrow().is_empty()
            {
                return true;
            }
            if !wait {
                return false;
            }
            let progressed = ran_ready
                || self.index.pending_count() != index_before
                || self.data.pending_count() != data_before
                || !self.ready.borrow().is_empty();
            if progressed {
                spins = 0;
            } else if spins < MAX_SPIN_ITERS {
                spins += 1;
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        }
    }
    /// Non-busy-spin bounded wait for pending cold-store operations.
    ///
    /// Returns `true` when all pending operations finish and both layers are at
    /// `Phase::Rest`; returns `false` if `timeout` elapses first.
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
            if self.has_queued_ready_or_retry() {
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

    /// Runtime-agnostic [`Future`] driving pending cold-store operations via
    /// [`std::task::Waker`] notifications from async device I/O callbacks.
    pub fn complete_pending_future(&mut self) -> ColdStoreCompletePendingFuture<'_, 'a, K, V> {
        ColdStoreCompletePendingFuture { session: self }
    }
}

impl<K: Key, V: Value> Drop for ColdStoreSession<'_, K, V> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.ready.borrow_mut().clear();
            self.pending_index_ops.borrow_mut().clear();
        } else {
            self.complete_pending(true);
        }
    }
}

/// Runtime-agnostic [`Future`] returned by [`ColdStoreSession::complete_pending_future`].
pub struct ColdStoreCompletePendingFuture<'s, 'a, K: Key, V: Value> {
    session: &'s mut ColdStoreSession<'a, K, V>,
}

impl<K: Key, V: Value> Future for ColdStoreCompletePendingFuture<'_, '_, K, V> {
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
            || session.has_queued_ready_or_retry()
            || session.in_checkpoint()
            || !session.has_in_flight_disk_io()
        {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

impl<K: Key, V: Value> Drop for ColdStoreCompletePendingFuture<'_, '_, K, V> {
    fn drop(&mut self) {
        self.session.notifier.clear_waker();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone)]
    struct Request {
        key: u64,
        value: u64,
        completion: Rc<Cell<Option<(Status, u64)>>>,
    }

    // SAFETY: The request owns a complete fixed-size key.
    unsafe impl KeyContext<u64> for Request {
        fn key(&self) -> &u64 {
            &self.key
        }
    }

    impl ReadContext<u64, u64> for Request {
        fn get(&mut self, value: &u64) {
            self.value = *value;
        }

        fn on_complete(&mut self, status: Status) {
            assert!(
                self.completion
                    .replace(Some((status, self.value)))
                    .is_none()
            );
        }
    }

    // SAFETY: Each put fully initializes a fixed-size value and declines
    // in-place mutation of shared data.
    unsafe impl UpsertContext<u64, u64> for Request {
        fn put(&mut self, slot: ValueSlot<'_, u64>) {
            slot.write(self.value);
        }

        fn put_atomic(&mut self, _: &u64) -> bool {
            false
        }

        fn on_complete(&mut self, status: Status) {
            ReadContext::on_complete(self, status);
        }
    }

    // SAFETY: The request keeps its complete key through deferred deletion.
    unsafe impl DeleteContext<u64> for Request {
        fn on_complete(&mut self, status: Status) {
            ReadContext::on_complete(self, status);
        }
    }

    // SAFETY: Each RMW fully initializes a fixed-size value and declines
    // in-place mutation of shared data.
    unsafe impl RmwContext<u64, u64> for Request {
        fn rmw_initial(&mut self, slot: ValueSlot<'_, u64>) {
            slot.write(self.value);
        }

        fn rmw_copy(&mut self, old: &u64, slot: ValueSlot<'_, u64>) {
            slot.write(old.wrapping_add(self.value));
        }

        fn rmw_atomic(&mut self, _: &u64) -> bool {
            false
        }

        fn on_complete(&mut self, status: Status) {
            ReadContext::on_complete(self, status);
        }
    }

    const SMALL_LOG: LogConfig = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };

    fn request(key: u64, value: u64) -> Request {
        Request {
            key,
            value,
            completion: Rc::new(Cell::new(None)),
        }
    }

    fn finish(
        session: &mut ColdStoreSession<'_, u64, u64>,
        op: &Request,
        status: Status,
    ) -> Status {
        if status == Status::Pending {
            assert!(session.complete_pending(true));
            op.completion.take().expect("deferred result").0
        } else {
            status
        }
    }

    #[test]
    fn evicted_index_and_data_complete_one_read() {
        let root = std::env::temp_dir().join(format!("raster-cold-data-{}", Guid::new()));
        let config = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        let store = ColdStore::<u64, u64>::open(&root, 256, config, config).unwrap();
        let observed = Rc::new(Cell::new(None));
        let mut request = Request {
            key: 0,
            value: 97,
            completion: observed.clone(),
        };
        let address = {
            let mut data = store.data.start_session();
            assert_eq!(data.upsert(&mut request, 1), Status::Ok);
            let address = store
                .data
                .inner
                .index
                .find(0u64.hash())
                .unwrap()
                .entry
                .address();
            for key in 1..=1024 {
                request.key = key;
                assert_eq!(data.upsert(&mut request, key + 1), Status::Ok);
            }
            assert!(address < store.data.inner.hlog.head.load());
            address
        };

        let hash = 0u64.hash();
        {
            let mut index = store.index.try_start_session().unwrap();
            assert_eq!(
                index.update(hash, ColdIndexUpdate::Set(address), 1, |_| {}),
                Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(address)))
            );
            let filler_tag = (hash ^ (1 << 48)) & (7 << 48);
            for bucket in 0..128 {
                let filler = Address::new(0, 64);
                assert_eq!(
                    index.update(
                        filler_tag | bucket,
                        ColdIndexUpdate::Set(filler),
                        bucket + 2,
                        |_| {}
                    ),
                    Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(filler)))
                );
            }
            assert_eq!(index.lookup(hash, 130, |_| {}), Err(Status::Pending));
        }

        request.key = 0;
        request.value = 0;
        {
            let mut session = store.try_start_session().unwrap();
            assert_eq!(session.read(&mut request, 1), Status::Pending);
            assert!(observed.get().is_none());
            assert!(session.complete_pending(true));
            assert_eq!(observed.get(), Some((Status::Ok, 97)));
            observed.set(None);
            request.value = 101;
            assert_eq!(session.upsert(&mut request, 2), Status::Pending);
            assert!(session.complete_pending(true));
            assert_eq!(observed.get(), Some((Status::Ok, 101)));
            observed.set(None);
            assert_eq!(session.read(&mut request, 3), Status::Ok);
            assert_eq!(request.value, 101);
            assert!(observed.get().is_none());
        }
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cold_delete_checks_an_evicted_key_and_preserves_collisions() {
        let root = std::env::temp_dir().join(format!("raster-cold-delete-{}", Guid::new()));
        let store = ColdStore::<u64, u64>::open(&root, 1, SMALL_LOG, SMALL_LOG).unwrap();
        let mut session = store.try_start_session().unwrap();
        let mut target = request(0, 97);
        let hash_slot = (0u64.hash() >> 48) & 255;
        let collision = (1..)
            .find(|key: &u64| (key.hash() >> 48) & 255 == hash_slot)
            .unwrap();
        let mut other = request(collision, 88);
        assert_eq!(session.upsert(&mut target, 1), Status::Ok);
        for serial in 2..=1024 {
            let status = session.upsert(&mut other, serial);
            assert_eq!(finish(&mut session, &other, status), Status::Ok);
        }
        assert!(store.data.inner.hlog.head.load() > Address::new(0, 64));
        let status = session.delete(&target, 1025, DeleteOptions::default());
        assert_eq!(status, Status::Pending);
        assert_eq!(finish(&mut session, &target, status), Status::Ok);
        assert_eq!(session.read(&mut target, 1026), Status::NotFound);
        assert_eq!(session.read(&mut other, 1027), Status::Ok);
        assert_eq!(other.value, 88);
        assert_eq!(
            session.delete(&target, 1028, DeleteOptions::default()),
            Status::NotFound
        );
        drop(session);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn conditional_inserts_publish_only_one_winner() {
        let root = std::env::temp_dir().join(format!("raster-cold-insert-{}", Guid::new()));
        let store = ColdStore::<u64, u64>::open(&root, 1, SMALL_LOG, SMALL_LOG).unwrap();
        let ready = std::sync::Barrier::new(2);
        let results = std::thread::scope(|scope| {
            let handles = [10, 20].map(|value| {
                let (store, ready) = (&store, &ready);
                scope.spawn(move || {
                    let mut session = store.try_start_session().unwrap();
                    let mut op = request(0, value);
                    ready.wait();
                    let status = session.conditional_insert(&mut op, ColdIndexEntry::Empty, 1);
                    (finish(&mut session, &op, status), value)
                })
            });
            handles.map(|handle| handle.join().unwrap())
        });
        let [(status_a, value_a), (status_b, value_b)] = results;
        let expected = match (status_a, status_b) {
            (Status::Ok, Status::Aborted) => value_a,
            (Status::Aborted, Status::Ok) => value_b,
            _ => panic!("expected one winner, got {results:?}"),
        };
        let mut session = store.try_start_session().unwrap();
        let mut op = request(0, 0);
        assert_eq!(session.read(&mut op, 1), Status::Ok);
        assert_eq!(op.value, expected);
        drop(session);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cold_checkpoint_reopens_and_restores_tombstones() {
        let root = std::env::temp_dir().join(format!("raster-cold-recover-{}", Guid::new()));
        let token = {
            let mut store = ColdStore::<u64, u64>::open(&root, 64, SMALL_LOG, SMALL_LOG).unwrap();
            let mut session = store.try_start_session().unwrap();
            let mut deleted = request(1, 55);
            let mut kept = request(2, 66);
            assert_eq!(session.upsert(&mut deleted, 1), Status::Ok);
            assert_eq!(session.upsert(&mut kept, 2), Status::Ok);
            assert_eq!(
                session.delete(&deleted, 3, DeleteOptions::default()),
                Status::Ok
            );
            drop(session);
            store.checkpoint().unwrap()
        };
        let mut store = ColdStore::<u64, u64>::open(&root, 64, SMALL_LOG, SMALL_LOG).unwrap();
        store.recover(token).unwrap();
        let mut session = store.try_start_session().unwrap();
        let mut deleted = request(1, 0);
        let mut kept = request(2, 0);
        assert_eq!(session.read(&mut deleted, 1), Status::NotFound);
        assert_eq!(session.read(&mut kept, 2), Status::Ok);
        assert_eq!(kept.value, 66);
        deleted.value = 77;
        assert_eq!(session.upsert(&mut deleted, 3), Status::Ok);
        assert_eq!(session.read(&mut deleted, 4), Status::Ok);
        assert_eq!(deleted.value, 77);
        drop(session);
        assert!(store.checkpoint().is_ok());
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn replay_waits_for_a_disk_backed_index_update() {
        use crate::core::checkpoint::{IndexMetadata, LogMetadata};

        let root = std::env::temp_dir().join(format!("raster-cold-replay-{}", Guid::new()));
        let (token, index_token) = {
            let mut store = ColdStore::<u64, u64>::open(&root, 256, SMALL_LOG, SMALL_LOG).unwrap();
            let mut session = store.try_start_session().unwrap();
            for key in 0..128 {
                let mut op = request(key, key + 1);
                let status = session.upsert(&mut op, key + 1);
                assert_eq!(finish(&mut session, &op, status), Status::Ok);
            }
            drop(session);
            let baseline = store.checkpoint().unwrap();
            let dirs = store.data.inner.dirs.as_ref().unwrap();
            let index_token = store.paired_index_token(baseline).unwrap();
            let cutoff = LogMetadata::read(&dirs.log(baseline))
                .unwrap()
                .final_address;

            let mut session = store.try_start_session().unwrap();
            let mut op = request(0, 500);
            let status = session.upsert(&mut op, 1);
            assert_eq!(finish(&mut session, &op, status), Status::Ok);
            drop(session);
            let token = store.checkpoint().unwrap();

            // Pair an earlier index cut with a later data-log checkpoint.
            let index_dir = store.data.inner.dirs.as_ref().unwrap().index(token);
            let mut metadata = IndexMetadata::read(&index_dir).unwrap();
            metadata.checkpoint_start_address = cutoff;
            metadata.write(&index_dir).unwrap();
            write_cold_index_token(&index_dir.join("cold-index-token"), index_token).unwrap();
            (token, index_token)
        };

        {
            let mut index = ColdIndex::open(&root.join("index"), 256, SMALL_LOG).unwrap();
            index.recover(index_token).unwrap();
            let mut session = index.try_start_session().unwrap();
            assert_eq!(session.lookup(0u64.hash(), 1, |_| {}), Err(Status::Pending));
        }
        {
            let mut store = ColdStore::<u64, u64>::open(&root, 256, SMALL_LOG, SMALL_LOG).unwrap();
            let result =
                store
                    .data
                    .recover_with_index(token, token, Some(&mut |_, _| Err(Status::IoError)));
            assert!(matches!(result, Err(Status::IoError)));
            assert!(store.try_start_session().is_none());
        }
        let mut store = ColdStore::<u64, u64>::open(&root, 256, SMALL_LOG, SMALL_LOG).unwrap();
        store.recover(token).unwrap();
        let mut session = store.try_start_session().unwrap();
        let mut op = request(0, 0);
        assert_eq!(session.read(&mut op, 1), Status::Ok);
        assert_eq!(op.value, 500);
        drop(session);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn short_data_reads_and_io_errors_complete_once() {
        use crate::core::device::{Device, ReadCallback, WriteCallback};

        struct FaultyRead(bool);
        impl Device for FaultyRead {
            unsafe fn write_async(&self, _: u64, _: *const u8, _: usize, done: WriteCallback) {
                done(Ok(()));
            }

            fn read_async(&self, _: u64, len: usize, done: ReadCallback) {
                if self.0 {
                    done(Ok(vec![0; len - 1]));
                } else {
                    done(Err(io::Error::other("data device read failed")));
                }
            }
        }

        for short_read in [false, true] {
            let root = std::env::temp_dir().join(format!("raster-cold-read-error-{}", Guid::new()));
            let store = ColdStore::<u64, u64> {
                index: ColdIndex::open(&root, 256, SMALL_LOG).unwrap(),
                data: FasterKv::with_device(
                    StoreConfig {
                        index_buckets: 1,
                        log: SMALL_LOG,
                        ..StoreConfig::default()
                    },
                    Arc::new(FaultyRead(short_read)),
                ),
                ready: true,
                in_flight_ckpt: Mutex::default(),
            };
            let mut session = store.try_start_session().unwrap();
            let mut op = request(0, 97);
            assert_eq!(session.upsert(&mut op, 1), Status::Ok);
            let mut filler = request(1, 99);
            for serial in 2..=1024 {
                let status = session.upsert(&mut filler, serial);
                assert_eq!(finish(&mut session, &filler, status), Status::Ok);
            }
            let status = session.read(&mut op, 1025);
            assert_eq!(status, Status::Pending);
            assert_eq!(finish(&mut session, &op, status), Status::IoError);
            assert!(session.complete_pending(true));
            assert!(op.completion.get().is_none());
            drop(session);
            drop(store);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn concurrent_sessions_page_both_logs_without_pinning_the_other_epoch() {
        let root = std::env::temp_dir().join(format!("raster-cold-concurrent-{}", Guid::new()));
        let store = ColdStore::<u64, u64>::open(&root, 256, SMALL_LOG, SMALL_LOG).unwrap();
        let ready = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            for thread in 0..2 {
                let (store, ready) = (&store, &ready);
                scope.spawn(move || {
                    let mut session = store.try_start_session().unwrap();
                    ready.wait();
                    for serial in 1..=4096 {
                        let key = serial * 2 + thread;
                        let mut op = request(key, key);
                        let status = session.upsert(&mut op, serial);
                        assert_eq!(finish(&mut session, &op, status), Status::Ok);
                    }
                });
            }
        });
        let mut session = store.try_start_session().unwrap();
        for (serial, key) in [2, 3, 8192, 8193].into_iter().enumerate() {
            let mut op = request(key, 0);
            match session.read(&mut op, serial as u64 + 1) {
                Status::Ok => assert_eq!(op.value, key),
                Status::Pending => {
                    assert!(session.complete_pending(true));
                    assert_eq!(op.completion.get(), Some((Status::Ok, key)));
                }
                status => panic!("read failed: {status:?}"),
            }
        }
        drop(session);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn data_flush_failure_propagates_io_error_across_cold_ops() {
        use crate::core::device::{Device, ReadCallback, WriteCallback};

        struct FailingDataWrite;
        impl Device for FailingDataWrite {
            unsafe fn write_async(
                &self,
                _offset: u64,
                _data: *const u8,
                _len: usize,
                done: WriteCallback,
            ) {
                done(Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    "injected cold ENOSPC",
                )));
            }

            fn read_async(&self, _offset: u64, len: usize, done: ReadCallback) {
                done(Ok(vec![0u8; len]));
            }
        }

        let root = std::env::temp_dir().join(format!("raster-cold-flush-err-{}", Guid::new()));
        let store = ColdStore::<u64, u64> {
            index: ColdIndex::open(&root.join("index"), 256, SMALL_LOG).unwrap(),
            data: FasterKv::with_device(
                StoreConfig {
                    index_buckets: 1,
                    log: SMALL_LOG,
                    ..StoreConfig::default()
                },
                Arc::new(FailingDataWrite),
            ),
            ready: true,
            in_flight_ckpt: Mutex::default(),
        };

        let mut session = store.try_start_session().unwrap();
        let mut saw_upsert_io_error = false;
        let mut last_ok_key = 0u64;
        for k in 1..=2000u64 {
            let mut op = request(k, k * 10);
            let status = session.upsert(&mut op, k);
            let final_status = finish(&mut session, &op, status);
            if final_status == Status::IoError {
                saw_upsert_io_error = true;
                break;
            }
            assert_eq!(final_status, Status::Ok);
            last_ok_key = k;
        }
        assert!(
            saw_upsert_io_error,
            "cold upsert must propagate Status::IoError once data flush fails"
        );
        assert!(last_ok_key > 0);

        // Resident key written before flush failure remains readable.
        let mut read_op = request(last_ok_key, 0);
        let rs = session.read(&mut read_op, 10_000);
        assert_eq!(finish(&mut session, &read_op, rs), Status::Ok);
        assert_eq!(
            read_op
                .completion
                .get()
                .map(|(_, v)| v)
                .unwrap_or(read_op.value),
            last_ok_key * 10
        );

        // Cold conditional_insert, rmw, and delete must all propagate Status::IoError.
        let mut ci_err = false;
        for k in 50_000..50_500u64 {
            let mut op = request(k, k);
            let st = session.conditional_insert(&mut op, ColdIndexEntry::Empty, k);
            if finish(&mut session, &op, st) == Status::IoError {
                ci_err = true;
                break;
            }
        }
        assert!(
            ci_err,
            "cold conditional_insert must return Status::IoError"
        );

        let mut rmw_err = false;
        for k in 60_000..60_500u64 {
            let mut op = request(k, 1);
            let st = session.rmw(&mut op, k);
            if finish(&mut session, &op, st) == Status::IoError {
                rmw_err = true;
                break;
            }
        }
        assert!(rmw_err, "cold rmw must return Status::IoError");

        let mut del_err = false;
        for k in 1..=last_ok_key {
            let op = request(k, 0);
            let st = session.delete(&op, 70_000 + k, DeleteOptions::default());
            if finish(&mut session, &op, st) == Status::IoError {
                del_err = true;
                break;
            }
        }
        assert!(del_err, "cold delete must return Status::IoError");

        drop(session);
        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn standalone_checkpoint_failure_cleans_up_orphan_index_checkpoint_dir() {
        use crate::core::device::{Device, ReadCallback, WriteCallback};

        struct FailSyncDevice;
        impl Device for FailSyncDevice {
            unsafe fn write_async(
                &self,
                _offset: u64,
                _data: *const u8,
                _len: usize,
                done: WriteCallback,
            ) {
                done(Ok(()));
            }
            fn read_async(&self, _offset: u64, len: usize, done: ReadCallback) {
                done(Ok(vec![0u8; len]));
            }
            fn sync(&self) -> io::Result<()> {
                Err(io::Error::other("injected cold data sync failure"))
            }
        }

        let root = std::env::temp_dir().join(format!("raster-cold-ckpt-cleanup-{}", Guid::new()));
        let mut store = ColdStore::<u64, u64> {
            index: ColdIndex::open(&root.join("index"), 256, SMALL_LOG).unwrap(),
            data: FasterKv::with_device(
                StoreConfig {
                    index_buckets: 1,
                    checkpoint_dir: Some(root.join("data/checkpoints")),
                    log: SMALL_LOG,
                    ..StoreConfig::default()
                },
                Arc::new(FailSyncDevice),
            ),
            ready: true,
            in_flight_ckpt: Mutex::default(),
        };

        {
            let mut session = store.try_start_session().unwrap();
            let mut op = request(1, 42);
            let st = session.upsert(&mut op, 1);
            assert_eq!(finish(&mut session, &op, st), Status::Ok);
        }

        // Phase 1 (ColdIndex) succeeds, Phase 2 (data sync) fails -> BOTH index and data
        // checkpoint directories must be cleaned up with zero orphan token dirs remaining.
        assert_eq!(store.checkpoint(), Err(Status::IoError));
        for dir in [
            root.join("index/checkpoints/index-checkpoints"),
            root.join("index/checkpoints/cpr-checkpoints"),
            root.join("data/checkpoints/index-checkpoints"),
            root.join("data/checkpoints/cpr-checkpoints"),
        ] {
            let count = std::fs::read_dir(&dir)
                .map(|it| it.flatten().count())
                .unwrap_or(0);
            assert_eq!(count, 0, "expected zero orphan checkpoint dirs in {dir:?}");
        }

        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }
}
