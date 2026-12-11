//! Quiescent and concurrent non-blocking checkpoints of the hot log, cold data log, and cold index.

pub(crate) mod floors;
pub(crate) mod session_history;
pub(crate) mod state;

pub use session_history::DEFAULT_MAX_COMPLETED_SESSIONS;
pub use state::{DEFAULT_LAZY_COMPACTION_WAIT, F2CheckpointPhase};

use super::config::F2Config;
use super::{F2Kv, F2KvCore};
use crate::codec::{
    F2Catalog as Catalog, F2Component as Component, F2Generation as Generation, IndexMetadata,
    LogMetadata, SessionRecord, read_cold_index_token,
};
use crate::common::epoch::MAX_SLOTS;
use crate::device::{Device, segment_cache};
use crate::log::HybridLog;
use crate::store::auto_compact::AutoCompaction;
use crate::store::checkpoint_dirs::CheckpointDirs;
use crate::store::compact::CompactionResult;
use crate::store::cpr::{LogCallback, SessionLogCallback};
use crate::store::{FasterKv, Status, StoreConfig};
use crate::tier::cold_store::{ColdStore, ColdStoreConfig};
use crate::types::address::Address;
use crate::types::guid::Guid;
use crate::types::kv::{Key, Value};
use floors::{FloorState, RetainedFloor};
use session_history::{SessionHistory, SessionSnapshot};
use state::{F2CheckpointState, StoreCheckpointStatus};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

pub(super) struct Persistence {
    catalog_root: Option<PathBuf>,
    in_mem_catalog: Mutex<Option<Catalog>>,
    pub(super) sessions: Mutex<SessionHistory>,
    floors: RwLock<FloorState>,
    recovering: bool,
}

impl Persistence {
    fn new(catalog_root: Option<PathBuf>, max_completed: usize) -> Self {
        Self {
            catalog_root,
            in_mem_catalog: Mutex::new(None),
            sessions: Mutex::new(SessionHistory::with_max_completed(max_completed)),
            floors: RwLock::default(),
            recovering: false,
        }
    }

    #[cfg(test)]
    pub(super) fn catalog(&self) -> PathBuf {
        self.catalog_root
            .as_deref()
            .expect("catalog root")
            .join("f2-checkpoints")
    }

    pub(super) fn catalog_opt(&self) -> Option<PathBuf> {
        self.catalog_root
            .as_ref()
            .map(|root| root.join("f2-checkpoints"))
    }

    fn read_catalog(&self) -> Result<Option<Catalog>, Status> {
        match self.catalog_opt() {
            Some(path) => Catalog::read(&path),
            None => Ok(self
                .in_mem_catalog
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()),
        }
    }

    fn write_catalog(&self, catalog: &Catalog) -> Result<(), Status> {
        if let Some(path) = self.catalog_opt() {
            catalog.write_status(&path)?;
        } else {
            *self
                .in_mem_catalog
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(catalog.clone());
        }
        Ok(())
    }
}

impl<K: Key, V: Value> F2Kv<K, V> {
    /// Opens F2 storage. When `config.hot_dir` is empty, the hot tier runs
    /// memory-only (`NullDevice`, `ready = true` unconditionally, joint
    /// checkpoint/recovery disabled). Otherwise an existing published generation
    /// must be recovered before this instance accepts sessions.
    ///
    /// When `hot_compaction` or `cold_compaction` is configured, background
    /// compaction starts automatically once the store is ready (immediately on
    /// fresh/memory-hot stores, or after `recover()` succeeds) and stops cleanly
    /// on `Drop`.
    pub fn open(config: F2Config) -> io::Result<Self> {
        config.validate()?;
        let effective_max_sessions = if config.max_sessions == 0 {
            MAX_SLOTS
        } else {
            config.max_sessions
        };
        let effective_max_completed = if config.max_completed_sessions == 0 {
            DEFAULT_MAX_COMPLETED_SESSIONS.max(effective_max_sessions)
        } else {
            config.max_completed_sessions
        };
        let (catalog_root, hot_path, cold) = open_directories(&config)?;
        let hot_memory_only = hot_path.is_none();
        let (persistence, ready, hot) = match hot_path {
            Some(hot_dir) => {
                let persistence = Persistence::new(catalog_root, effective_max_completed);
                let ready = !has_existing_f2_checkpoint(
                    persistence.catalog_opt().as_deref(),
                    &hot_dir,
                    &cold,
                )?;
                let hot = FasterKv::open(StoreConfig {
                    filepath: Some(hot_dir.clone()),
                    checkpoint_dir: Some(hot_dir),
                    index_buckets: config.hot_index_buckets,
                    device: config.layer_device_options(config.hot_pre_allocate),
                    max_sessions: effective_max_sessions,
                    log: config.hot_log,
                    read_cache: config.hot_read_cache,
                    ..StoreConfig::default()
                })?;
                (Some(persistence), ready, hot)
            }
            None => {
                let hot = FasterKv::open(StoreConfig {
                    filepath: None,
                    checkpoint_dir: None,
                    index_buckets: config.hot_index_buckets,
                    device: config.layer_device_options(config.hot_pre_allocate),
                    max_sessions: effective_max_sessions,
                    log: config.hot_log,
                    read_cache: config.hot_read_cache,
                    ..StoreConfig::default()
                })?;
                // Memory-only hot tier cannot recover a fold-over hot log, so it
                // starts ready unconditionally even if `root` contains a prior catalog.
                (None, true, hot)
            }
        };
        let cold = ColdStore::open(
            &cold,
            ColdStoreConfig {
                index_buckets: config.cold_index_buckets,
                index_log: config.cold_index_log,
                index_device: config.layer_device_options(config.cold_index_pre_allocate),
                data_log: config.cold_log,
                data_device: config.layer_device_options(config.cold_pre_allocate),
                max_sessions: effective_max_sessions,
            },
        )?;
        Ok(Self::finish_open(
            hot,
            cold,
            persistence,
            ready,
            hot_memory_only,
            &config,
        ))
    }

    /// Crate-internal test and fault-injection seam allowing custom [`Device`]
    /// implementations for the hot, cold-index, and cold-data logs without
    /// exposing custom devices on the public API.
    ///
    /// When `config.root` is empty (`""`), runs purely in memory without
    /// creating any filesystem directories (`persistence = None`, `ready = true`).
    /// When `config.root` is non-empty, creates checkpoint directories beneath
    /// `config.root` while backing all three logs with the injected devices.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn open_with_devices(
        config: F2Config,
        hot_device: Arc<dyn Device>,
        cold_index_device: Arc<dyn Device>,
        cold_data_device: Arc<dyn Device>,
    ) -> io::Result<Self> {
        config.validate()?;
        let effective_max_sessions = if config.max_sessions == 0 {
            MAX_SLOTS
        } else {
            config.max_sessions
        };
        let effective_max_completed = if config.max_completed_sessions == 0 {
            DEFAULT_MAX_COMPLETED_SESSIONS.max(effective_max_sessions)
        } else {
            config.max_completed_sessions
        };
        let (persistence, ready, hot_memory_only, hot_ckpt, cold_root) =
            if config.root.as_os_str().is_empty() {
                (None, true, true, None, None)
            } else {
                let (catalog_root, hot_path, cold) = open_directories(&config)?;
                match hot_path {
                    Some(hot_dir) => {
                        let persistence = Persistence::new(catalog_root, effective_max_completed);
                        let ready = !has_existing_f2_checkpoint(
                            persistence.catalog_opt().as_deref(),
                            &hot_dir,
                            &cold,
                        )?;
                        (Some(persistence), ready, false, Some(hot_dir), Some(cold))
                    }
                    None => (None, true, true, None, Some(cold)),
                }
            };
        let hot = FasterKv::with_device(
            StoreConfig {
                filepath: None,
                checkpoint_dir: hot_ckpt,
                index_buckets: config.hot_index_buckets,
                device: config.layer_device_options(config.hot_pre_allocate),
                max_sessions: effective_max_sessions,
                log: config.hot_log,
                read_cache: config.hot_read_cache,
                ..StoreConfig::default()
            },
            hot_device,
        );
        let cold = ColdStore::with_devices(
            ColdStoreConfig {
                index_buckets: config.cold_index_buckets,
                index_log: config.cold_index_log,
                index_device: config.layer_device_options(config.cold_index_pre_allocate),
                data_log: config.cold_log,
                data_device: config.layer_device_options(config.cold_pre_allocate),
                max_sessions: effective_max_sessions,
            },
            cold_root,
            cold_index_device,
            cold_data_device,
        )?;
        Ok(Self::finish_open(
            hot,
            cold,
            persistence,
            ready,
            hot_memory_only,
            &config,
        ))
    }

    fn finish_open(
        hot: FasterKv<K, V>,
        cold: ColdStore<K, V>,
        persistence: Option<Persistence>,
        ready: bool,
        hot_memory_only: bool,
        config: &F2Config,
    ) -> Self {
        let mut store = Self::new(hot, cold);
        {
            let core = store.core_mut();
            core.ready = ready;
            core.persistent = persistence;
            core.hot_compaction = config.hot_compaction;
            core.cold_compaction = config.cold_compaction;
            core.hot_memory_only = hot_memory_only;
            if let Some(c) = config.hot_compaction {
                core.hot_budget.store(c.log_size_budget, Ordering::Relaxed);
            }
            if let Some(c) = config.cold_compaction {
                core.cold_budget.store(c.log_size_budget, Ordering::Relaxed);
            }
        }
        if ready && (config.hot_compaction.is_some() || config.cold_compaction.is_some()) {
            store.start_background_compaction();
        }
        store
    }

    /// Starts a caller-owned background compaction handle using the configured
    /// F2 compaction policies. Stops any store-owned background worker first so
    /// there are never duplicate compaction threads.
    ///
    /// Must not be called while holding an active un-refreshed session on the
    /// current thread if a store-owned background compaction worker is active.
    pub fn spawn_configured_compaction(self: &Arc<Self>) -> Option<AutoCompaction> {
        let hot = self.inner.hot_compaction;
        let cold = self.inner.cold_compaction;
        if hot.is_none() && cold.is_none() {
            return None;
        }
        self.stop_background_compaction();
        Some(self.spawn_auto_compaction(hot, cold))
    }

    /// Starts a non-blocking concurrent two-phase F2 joint checkpoint while
    /// active `F2Session`s and background `AutoCompaction` continue operating.
    ///
    /// When `lazy` is `true`, waits up to [`DEFAULT_LAZY_COMPACTION_WAIT`]
    /// between the hot and cold checkpoints so an in-progress or pending
    /// compaction can finish first.
    ///
    /// Active sessions must continue calling `refresh()` or `complete_pending()`
    /// so the hot and cold CPR phases advance and `callback` is delivered on
    /// each participating session thread.
    pub fn checkpoint_async(
        &self,
        lazy: bool,
        callback: Option<LogCallback>,
    ) -> Result<Guid, Status> {
        let wait = if lazy {
            DEFAULT_LAZY_COMPACTION_WAIT
        } else {
            Duration::ZERO
        };
        self.checkpoint_async_with_wait(wait, callback)
    }

    /// Starts a non-blocking concurrent F2 joint checkpoint with an explicit
    /// lazy compaction wait window (`Duration::ZERO` for immediate cold checkpoint).
    pub fn checkpoint_async_with_wait(
        &self,
        lazy_wait: Duration,
        callback: Option<LogCallback>,
    ) -> Result<Guid, Status> {
        if self.inner.persistent.is_none() {
            return Err(Status::InvalidArgument);
        }
        if !self.inner.ready || self.inner.checkpoint.phase() != F2CheckpointPhase::Rest {
            return Err(Status::Aborted);
        }
        let mut worker_guard = self
            .checkpoint_worker
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (joint_token, session_snapshot) = {
            let _gate = self
                .inner
                .session_gate
                .write()
                .unwrap_or_else(|e| e.into_inner());
            let p = self
                .inner
                .persistent
                .as_ref()
                .ok_or(Status::InvalidArgument)?;
            if !self.inner.ready || self.inner.checkpoint.phase() != F2CheckpointPhase::Rest {
                return Err(Status::Aborted);
            }
            let session_snapshot = p
                .sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .snapshot_for_checkpoint();
            let joint_token = Guid::new();
            {
                let mut rt = self
                    .inner
                    .checkpoint
                    .runtime
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                rt.joint_token = joint_token;
                rt.callback = callback;
                rt.hot_driver_guid = None;
                rt.hot_checkpoint_ceiling = None;
                rt.cold_status = StoreCheckpointStatus::Idle;
                rt.joint_result = Status::Ok;
                rt.pending_callbacks.clear();
                rt.abandoned_guids.clear();
                rt.callbacks_remaining = 0;
                rt.started_at = Some(Instant::now());
            }
            #[cfg(feature = "stats")]
            if self.inner.hot.stats_collection_enabled() {
                self.inner.maintenance_stats.record_checkpoint_start();
            }
            crate::common::observe::trace_info!(
                token = %joint_token,
                "f2 concurrent checkpoint started"
            );
            {
                let mut lazy = self
                    .inner
                    .checkpoint
                    .lazy_lock
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                lazy.compaction_completed = false;
                lazy.skip_wait = false;
                lazy.abort_wait = false;
            }
            self.inner.checkpoint.phase.store(
                F2CheckpointPhase::HotStoreCheckpoint as u8,
                Ordering::Release,
            );
            (joint_token, session_snapshot)
        };

        // Join any already-finished worker handle from a prior concurrent checkpoint
        // while holding `worker_guard` (with `session_gate` already released) so no
        // concurrent caller can race on or detach a live `JoinHandle`.
        if let Some(prev) = worker_guard.take() {
            let _ = prev.join();
        }

        let core = self.inner.clone();
        match std::thread::Builder::new()
            .name("raster-f2-ckpt".into())
            .spawn(move || {
                core.run_concurrent_checkpoint(joint_token, session_snapshot, lazy_wait);
            }) {
            Ok(handle) => {
                *worker_guard = Some(handle);
                Ok(joint_token)
            }
            Err(_) => {
                if let Some(p) = self.inner.persistent.as_ref() {
                    self.inner.clear_in_flight_floors(p);
                }
                let mut rt = self
                    .inner
                    .checkpoint
                    .runtime
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                rt.callback = None;
                rt.hot_driver_guid = None;
                rt.hot_checkpoint_ceiling = None;
                rt.cold_status = StoreCheckpointStatus::Idle;
                rt.joint_result = Status::IoError;
                rt.last_result = Status::IoError;
                rt.pending_callbacks.clear();
                rt.abandoned_guids.clear();
                rt.callbacks_remaining = 0;
                let elapsed_us = rt
                    .started_at
                    .take()
                    .map_or(0, |t| t.elapsed().as_micros().min(u64::MAX as u128) as u64);
                #[cfg(feature = "stats")]
                if self.inner.hot.stats_collection_enabled() {
                    self.inner
                        .maintenance_stats
                        .record_checkpoint_finish(false, elapsed_us);
                }
                crate::common::observe::trace_warn!(
                    token = %joint_token,
                    elapsed_us = elapsed_us,
                    "f2 concurrent checkpoint failed to spawn worker thread"
                );
                self.inner
                    .checkpoint
                    .phase
                    .store(F2CheckpointPhase::Rest as u8, Ordering::Release);
                self.inner.checkpoint.done_cv.notify_all();
                drop(rt);
                self.inner.checkpoint.notify_admission_waiters();
                Err(Status::IoError)
            }
        }
    }

    /// Current global phase of the F2 joint checkpoint / recovery state machine.
    pub fn checkpoint_phase(&self) -> F2CheckpointPhase {
        self.inner.checkpoint.phase()
    }

    /// Blocks until any in-progress concurrent F2 checkpoint returns to
    /// [`F2CheckpointPhase::Rest`] and returns its terminal status (or `Ok(())`
    /// if already at `Rest` with no error).
    ///
    /// **Must NOT be called on a thread holding an active [`super::F2Session`]**:
    /// active sessions must drive CPR phases via `F2Session::refresh()` /
    /// `F2Session::complete_pending()` instead.
    pub fn wait_for_checkpoint(&self) -> Result<(), Status> {
        let mut rt = self
            .inner
            .checkpoint
            .runtime
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        while self.inner.checkpoint.phase() != F2CheckpointPhase::Rest {
            rt = self
                .inner
                .checkpoint
                .done_cv
                .wait(rt)
                .unwrap_or_else(|e| e.into_inner());
        }
        match rt.last_result {
            Status::Ok => Ok(()),
            status => Err(status),
        }
    }

    /// Persists all three logs at a drained boundary. The exclusive borrow
    /// excludes active user sessions and pauses store-owned background compaction.
    pub fn checkpoint(&mut self) -> Result<Guid, Status> {
        let was_running = self.stop_background_compaction();
        let result = self.core_mut().checkpoint_inner();
        if was_running {
            self.start_background_compaction();
        }
        result
    }

    /// Migrates the hot prefix and reports the joint checkpoint separately.
    /// Pauses store-owned background compaction for the entire operation so no
    /// background migration races with the explicit compaction or checkpoint.
    pub fn compact_hot_with_checkpoint(
        &mut self,
        until: Address,
        threads: usize,
    ) -> Result<CompactionResult, Status> {
        let was_running = self.stop_background_compaction();
        let result = (|| {
            let mut result = self.compact_hot(until, threads)?;
            result.checkpoint = Some(self.core_mut().checkpoint_inner());
            Ok(result)
        })();
        if was_running {
            self.start_background_compaction();
        }
        result
    }

    /// Compacts the cold prefix and reports the joint checkpoint separately.
    /// Pauses store-owned background compaction for the entire operation so no
    /// background compaction races with the explicit compaction or checkpoint.
    pub fn compact_cold_with_checkpoint(
        &mut self,
        until: Address,
        threads: usize,
    ) -> Result<CompactionResult, Status> {
        let was_running = self.stop_background_compaction();
        let result = (|| {
            let mut result = self.compact_cold(until, threads)?;
            result.checkpoint = Some(self.core_mut().checkpoint_inner());
            Ok(result)
        })();
        if was_running {
            self.start_background_compaction();
        }
        result
    }

    /// Returns the currently published checkpoint token (discovering shared
    /// C++ FASTER checkpoint tokens across `hot`, `cold`, and `cold/cold-index`
    /// even when no `f2-checkpoints` catalog exists or when C++ wrote a newer
    /// checkpoint directly).
    pub fn latest_checkpoint(&self) -> Result<Guid, Status> {
        let p = self
            .inner
            .persistent
            .as_ref()
            .ok_or(Status::InvalidArgument)?;
        let catalog = p.read_catalog()?;
        let hot_dirs = self
            .inner
            .hot
            .checkpoint_dirs()
            .ok_or(Status::InvalidArgument)?;
        let cold_dirs = self
            .inner
            .cold
            .data_store()
            .checkpoint_dirs()
            .ok_or(Status::InvalidArgument)?;
        let index_dirs = self.inner.cold.cold_index().checkpoint_dirs();
        let mut excluded = Vec::new();
        if let Some(ref cat) = catalog {
            excluded.push(cat.current.token);
            if let Some(ref prev) = cat.previous {
                excluded.push(prev.token);
            }
        }
        let disk_tokens = shared_disk_tokens(hot_dirs, cold_dirs, index_dirs, &excluded)
            .map_err(|_| Status::IoError)?;

        // Rank checkpoints by monotonic fold-over HLog progress BEFORE `version`
        // because upstream C++ `FasterKv::Recover` (`cc/src/core/faster.h:3483-3485`)
        // calls `checkpoint_.RecoverDone()` (`log_metadata.version = UINT32_MAX`)
        // prior to `version + 1`, resetting C++ post-recovery checkpoint versions to 0.
        type Rank = (Address, Address, Address, Address, u64);
        let rank_read_error = |error: io::Error| match error.kind() {
            io::ErrorKind::InvalidData
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::NotADirectory
            | io::ErrorKind::IsADirectory => Status::Corruption,
            io::ErrorKind::NotFound => Status::NotFound,
            _ => Status::IoError,
        };
        let read_rank = |tok: Guid| -> Result<Option<Rank>, Status> {
            let h_idx = IndexMetadata::read(&hot_dirs.index(tok)).map_err(rank_read_error)?;
            let h_log = LogMetadata::read(&hot_dirs.log(tok)).map_err(rank_read_error)?;
            let c_idx = IndexMetadata::read(&cold_dirs.index(tok)).map_err(rank_read_error)?;
            let c_log = LogMetadata::read(&cold_dirs.log(tok)).map_err(rank_read_error)?;
            let paired_idx = self.inner.cold.paired_index_token(tok)?;
            let i_idx =
                IndexMetadata::read(&index_dirs.index(paired_idx)).map_err(rank_read_error)?;
            let i_log = LogMetadata::read(&index_dirs.log(paired_idx)).map_err(rank_read_error)?;
            if h_idx.version != h_log.version
                || c_idx.version != c_log.version
                || i_idx.version != i_log.version
            {
                return Ok(None);
            }
            Ok(Some((
                h_log.final_address,
                h_idx.log_begin_address,
                c_log.final_address,
                c_idx.log_begin_address,
                u64::from(h_log.version),
            )))
        };

        if let Some(catalog) = catalog {
            let mut best_tok = catalog.current.token;
            let mut best_rank: Rank = (
                catalog.current.hot.end,
                catalog.current.hot.begin,
                catalog.current.cold.end,
                catalog.current.cold.begin,
                catalog.current.hot.version,
            );
            for tok in disk_tokens {
                if tok == catalog.current.token
                    || catalog
                        .previous
                        .as_ref()
                        .is_some_and(|prev| prev.token == tok)
                {
                    continue;
                }
                let rank = match read_rank(tok) {
                    Ok(Some(rank)) => rank,
                    Ok(None) | Err(Status::Corruption | Status::NotFound) => continue,
                    Err(err) => return Err(err),
                };
                if rank > best_rank {
                    best_tok = tok;
                    best_rank = rank;
                }
            }
            return Ok(best_tok);
        }

        let mut best: Option<(Guid, Rank)> = None;
        for tok in disk_tokens {
            let rank = match read_rank(tok) {
                Ok(Some(rank)) => rank,
                Ok(None) | Err(Status::Corruption | Status::NotFound) => continue,
                Err(err) => return Err(err),
            };
            if best.is_none_or(|(_, r)| rank > r) {
                best = Some((tok, rank));
            }
        }
        best.map(|(tok, _)| tok).ok_or(Status::NotFound)
    }

    /// Restores the selected retained generation into a fresh instance.
    /// Resuming an older generation makes it current before allowing writes.
    pub fn recover(&mut self, token: Guid) -> Result<Vec<Guid>, Status> {
        let was_running = self.stop_background_compaction();
        let result = self.core_mut().recover_inner(token);
        if (result.is_ok() || (was_running && self.inner.ready))
            && (self.inner.hot_compaction.is_some() || self.inner.cold_compaction.is_some())
        {
            self.start_background_compaction();
        }
        result
    }
}

impl<K: Key, V: Value> F2KvCore<K, V> {
    fn checkpoint_inner(&mut self) -> Result<Guid, Status> {
        if !self.ready {
            return Err(Status::Aborted);
        }
        if self.persistent.is_none() {
            return Err(Status::InvalidArgument);
        }
        let started_at = Instant::now();
        #[cfg(feature = "stats")]
        let track_stats = self.hot.stats_collection_enabled();
        #[cfg(feature = "stats")]
        if track_stats {
            self.maintenance_stats.record_checkpoint_start();
        }
        crate::common::observe::trace_info!("f2 quiescent checkpoint started");
        let result = self.checkpoint_inner_body();
        let elapsed_us = started_at.elapsed().as_micros().min(u64::MAX as u128) as u64;
        #[cfg(feature = "stats")]
        if track_stats {
            self.maintenance_stats
                .record_checkpoint_finish(result.is_ok(), elapsed_us);
        }
        match &result {
            Ok(token) => crate::common::observe::trace_info!(
                token = %token,
                elapsed_us = elapsed_us,
                "f2 quiescent checkpoint completed"
            ),
            Err(status) => crate::common::observe::trace_warn!(
                status = ?status,
                elapsed_us = elapsed_us,
                "f2 quiescent checkpoint failed"
            ),
        }
        result
    }

    fn checkpoint_inner_body(&mut self) -> Result<Guid, Status> {
        let p = self.persistent.as_mut().ok_or(Status::InvalidArgument)?;
        let old = p.read_catalog()?;
        let snapshot = p
            .sessions
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot_for_checkpoint();
        let merged = snapshot.merge(std::iter::empty());
        let extra_sessions = merged.priority_ordered.clone();
        let token = Guid::new();

        let hot_dirs = self
            .hot
            .checkpoint_dirs()
            .expect("persistent hot directories");
        let hot_token = checkpoint_hot(&self.hot, token, extra_sessions.clone())?;
        let cold_token = match self.cold.checkpoint_with_token(Some(token), extra_sessions) {
            Ok(tok) => tok,
            Err(status) => {
                remove_checkpoint_token(hot_dirs, hot_token);
                return Err(status);
            }
        };
        let cold_dirs = self
            .cold
            .data_store()
            .checkpoint_dirs()
            .expect("persistent cold directories");
        let cold_index_token = match self.cold.paired_index_token(cold_token) {
            Ok(tok) => tok,
            Err(status) => {
                remove_checkpoint_token(hot_dirs, hot_token);
                remove_checkpoint_token(cold_dirs, cold_token);
                return Err(status);
            }
        };
        let cold_index = self.cold.cold_index();
        let index_dirs = cold_index.checkpoint_dirs();
        let cleanup_all = || {
            remove_checkpoint_token(hot_dirs, hot_token);
            remove_checkpoint_token(cold_dirs, cold_token);
            remove_checkpoint_token(index_dirs, cold_index_token);
        };
        let hot = match Component::read(hot_dirs, self.hot.hlog(), hot_token) {
            Ok(c) => c,
            Err(status) => {
                cleanup_all();
                return Err(status);
            }
        };
        let cold = match Component::read(cold_dirs, self.cold.data_store().hlog(), cold_token) {
            Ok(c) => c,
            Err(status) => {
                cleanup_all();
                return Err(status);
            }
        };
        let index = match Component::read(index_dirs, cold_index.log(), cold_index_token) {
            Ok(c) => c,
            Err(status) => {
                cleanup_all();
                return Err(status);
            }
        };
        for (component, dirs, log) in [
            (hot, hot_dirs, self.hot.hlog()),
            (cold, cold_dirs, self.cold.data_store().hlog()),
            (index, index_dirs, cold_index.log()),
        ] {
            if component.begin != log.begin.load() || component.end != log.tail() {
                cleanup_all();
                return Err(Status::Corruption);
            }
            if log.sync_device().is_err()
                || sync_checkpoint_dirs(dirs, p.catalog_root.as_deref()).is_err()
            {
                cleanup_all();
                return Err(Status::IoError);
            }
        }
        let catalog = Catalog {
            current: Generation {
                token,
                hot,
                cold,
                index,
                sessions: merged.sessions.clone(),
            },
            previous: old.map(|catalog| catalog.current),
        };
        if let Err(status) = p.write_catalog(&catalog) {
            cleanup_all();
            return Err(status);
        }
        p.sessions
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .commit_checkpoint(snapshot.snapshot_seq, &merged, true);
        {
            let floors = p.floors.get_mut().unwrap_or_else(|e| e.into_inner());
            floors.retained = Some(RetainedFloor::from_catalog(&catalog));
            floors.in_flight = [Address::MAX; 3];
        }
        self.reclaim_retired_checkpoints(&catalog);
        self.try_truncate_logs();
        Ok(token)
    }

    fn clear_in_flight_floors(&self, p: &Persistence) {
        p.floors
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .in_flight = [Address::MAX; 3];
        self.try_truncate_logs();
    }

    fn finish_run(&self, final_status: Status, fallback_guids: Option<Vec<Guid>>) {
        let mut rt = self
            .checkpoint
            .runtime
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(guids) = fallback_guids {
            for guid in guids {
                if !rt.abandoned_guids.contains(&guid) {
                    rt.pending_callbacks.entry(guid).or_insert(0);
                }
            }
        }
        rt.joint_result = final_status;
        rt.last_result = final_status;
        rt.hot_checkpoint_ceiling = None;
        let joint_token = rt.joint_token;
        let elapsed_us = rt
            .started_at
            .take()
            .map_or(0, |t| t.elapsed().as_micros().min(u64::MAX as u128) as u64);
        #[cfg(feature = "stats")]
        if self.hot.stats_collection_enabled() {
            self.maintenance_stats
                .record_checkpoint_finish(final_status == Status::Ok, elapsed_us);
        }
        if final_status == Status::Ok {
            crate::common::observe::trace_info!(
                token = %joint_token,
                elapsed_us = elapsed_us,
                "f2 concurrent checkpoint completed"
            );
        } else {
            crate::common::observe::trace_warn!(
                token = %joint_token,
                status = ?final_status,
                elapsed_us = elapsed_us,
                "f2 concurrent checkpoint failed"
            );
        }
        rt.cold_status = if final_status == Status::Ok {
            StoreCheckpointStatus::Finished
        } else {
            StoreCheckpointStatus::Failed
        };
        if rt.pending_callbacks.is_empty() {
            rt.callbacks_remaining = 0;
            rt.callback = None;
            rt.hot_driver_guid = None;
            rt.cold_status = StoreCheckpointStatus::Idle;
            self.checkpoint
                .phase
                .store(F2CheckpointPhase::Rest as u8, Ordering::Release);
            self.checkpoint.done_cv.notify_all();
            drop(rt);
            self.checkpoint.notify_admission_waiters();
        } else {
            rt.callbacks_remaining = rt.pending_callbacks.len();
            if self.checkpoint.phase() == F2CheckpointPhase::HotStoreCheckpoint {
                self.checkpoint.phase.store(
                    F2CheckpointPhase::ColdStoreCheckpoint as u8,
                    Ordering::Release,
                );
            }
        }
    }

    fn run_concurrent_checkpoint(
        self: Arc<Self>,
        joint_token: Guid,
        session_snapshot: SessionSnapshot,
        lazy_wait: Duration,
    ) {
        // Ensure any unexpected panic inside the background worker resets the
        // F2 checkpoint state machine back to `Rest` and wakes waiters.
        struct WorkerPanicGuard<'a, K: Key, V: Value> {
            core: &'a F2KvCore<K, V>,
            completed: bool,
        }
        impl<K: Key, V: Value> Drop for WorkerPanicGuard<'_, K, V> {
            fn drop(&mut self) {
                if !self.completed {
                    if let Some(p) = self.core.persistent.as_ref() {
                        self.core.clear_in_flight_floors(p);
                    }
                    let guids: Vec<Guid> = self
                        .core
                        .active_user_guids
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .iter()
                        .copied()
                        .collect();
                    self.core.finish_run(Status::IoError, Some(guids));
                }
            }
        }
        let mut panic_guard = WorkerPanicGuard {
            core: &self,
            completed: false,
        };
        self.run_concurrent_checkpoint_body(joint_token, session_snapshot, lazy_wait);
        panic_guard.completed = true;
    }

    fn run_concurrent_checkpoint_body(
        self: &Arc<Self>,
        joint_token: Guid,
        session_snapshot: SessionSnapshot,
        lazy_wait: Duration,
    ) {
        let p = self
            .persistent
            .as_ref()
            .expect("concurrent checkpoint requires persistent F2");
        let hot_dirs = self
            .hot
            .checkpoint_dirs()
            .expect("persistent hot directories");
        let cold_dirs = self
            .cold
            .data_store()
            .checkpoint_dirs()
            .expect("persistent cold directories");
        let index_dirs = self.cold.cold_index().checkpoint_dirs();

        // Drain any already-running `compact_hot` and pin `hot.begin` before
        // starting the hot CPR checkpoint.
        let in_flight_hot_begin = {
            let _maint = self.maintenance.lock().unwrap_or_else(|e| e.into_inner());
            let begin = self.hot.begin_address();
            p.floors
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .in_flight[0] = begin;
            begin
        };

        let carried_extra = session_snapshot.merge(std::iter::empty()).priority_ordered;
        let core_cb = self.clone();
        let mut hot_started = false;
        let hot_token = match self.hot.run_cpr_checkpoint_blocking_with_token(
            Some(joint_token),
            carried_extra,
            |driver_guid| {
                let session_log: SessionLogCallback = Arc::new(move |guid, _status, serial| {
                    if driver_guid == Some(guid) {
                        return;
                    }
                    let mut rt = core_cb
                        .checkpoint
                        .runtime
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if rt.joint_token == joint_token
                        && rt.cold_status == StoreCheckpointStatus::Idle
                        && !rt.abandoned_guids.contains(&guid)
                    {
                        rt.pending_callbacks.insert(guid, serial);
                    }
                });
                Some(session_log)
            },
            |driver_guid, start| {
                self.checkpoint
                    .runtime
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .hot_driver_guid = driver_guid;
                let token = start()?;
                hot_started = true;
                Some(token)
            },
        ) {
            Ok(token) => token,
            Err(status) => {
                self.clear_in_flight_floors(p);
                let fallback_guids = (!hot_started).then(|| {
                    self.active_user_guids
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .iter()
                        .copied()
                        .collect()
                });
                self.finish_run(status, fallback_guids);
                return;
            }
        };

        let (hot_component, hot_start) =
            match Component::read_with_start(hot_dirs, self.hot.hlog(), hot_token) {
                Ok((comp, start))
                    if comp.begin == in_flight_hot_begin
                        && comp.begin <= comp.end
                        && comp.end <= self.hot.tail_address() =>
                {
                    (comp, start)
                }
                Ok(_) => {
                    remove_checkpoint_token(hot_dirs, hot_token);
                    self.clear_in_flight_floors(p);
                    self.finish_run(Status::Corruption, None);
                    return;
                }
                Err(status) => {
                    remove_checkpoint_token(hot_dirs, hot_token);
                    self.clear_in_flight_floors(p);
                    self.finish_run(status, None);
                    return;
                }
            };

        // Reset `compaction_completed` before publishing `ColdStoreCheckpoint`
        // so no compaction notification in the lazy window can be missed.
        self.checkpoint
            .lazy_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .compaction_completed = false;
        let participating_sessions: BTreeMap<Guid, u64> = {
            let mut rt = self
                .checkpoint
                .runtime
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            rt.hot_checkpoint_ceiling = Some(hot_start);
            rt.cold_status = StoreCheckpointStatus::Requested;
            self.checkpoint.phase.store(
                F2CheckpointPhase::ColdStoreCheckpoint as u8,
                Ordering::Release,
            );
            rt.pending_callbacks.iter().map(|(&g, &s)| (g, s)).collect()
        };

        // Optional lazy compaction window before checkpointing the cold store.
        {
            let mut lazy = self
                .checkpoint
                .lazy_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !lazy_wait.is_zero() {
                let deadline = Instant::now().checked_add(lazy_wait);
                loop {
                    if lazy.abort_wait {
                        drop(lazy);
                        remove_checkpoint_token(hot_dirs, hot_token);
                        self.clear_in_flight_floors(p);
                        self.finish_run(Status::Aborted, None);
                        return;
                    }
                    if lazy.compaction_completed || lazy.skip_wait {
                        break;
                    }
                    let (guard, timed_out) = if let Some(deadline) = deadline {
                        let now = Instant::now();
                        if now >= deadline {
                            break;
                        }
                        let (guard, result) = self
                            .checkpoint
                            .lazy_cv
                            .wait_timeout(lazy, deadline - now)
                            .unwrap_or_else(|e| e.into_inner());
                        (guard, result.timed_out())
                    } else {
                        let guard = self
                            .checkpoint
                            .lazy_cv
                            .wait(lazy)
                            .unwrap_or_else(|e| e.into_inner());
                        (guard, false)
                    };
                    lazy = guard;
                    if timed_out {
                        if lazy.abort_wait {
                            drop(lazy);
                            remove_checkpoint_token(hot_dirs, hot_token);
                            self.clear_in_flight_floors(p);
                            self.finish_run(Status::Aborted, None);
                            return;
                        }
                        break;
                    }
                }
            } else if lazy.abort_wait {
                drop(lazy);
                remove_checkpoint_token(hot_dirs, hot_token);
                self.clear_in_flight_floors(p);
                self.finish_run(Status::Aborted, None);
                return;
            }
        }

        let publish_result: Result<(), Status> = (|| {
            let _maint = self.maintenance.lock().unwrap_or_else(|e| e.into_inner());
            {
                let mut rt = self
                    .checkpoint
                    .runtime
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                rt.cold_status = StoreCheckpointStatus::Active;
                rt.hot_checkpoint_ceiling = None;
            }
            let in_flight_cold_begin = self.cold.data_store().begin_address();
            let in_flight_index_begin = self.cold.cold_index().log().begin.load();
            {
                let mut floors = p.floors.write().unwrap_or_else(|e| e.into_inner());
                floors.in_flight[1] = in_flight_cold_begin;
                floors.in_flight[2] = in_flight_index_begin;
            }
            let merged = session_snapshot.merge(participating_sessions);
            let merged_extra = merged.priority_ordered.clone();
            let (cold_token, index_token) = match self
                .cold
                .checkpoint_concurrent_with_token(Some(joint_token), merged_extra)
            {
                Ok(tokens) => tokens,
                Err(status) => {
                    remove_checkpoint_token(hot_dirs, hot_token);
                    return Err(status);
                }
            };
            let cleanup_all = || {
                remove_checkpoint_token(hot_dirs, hot_token);
                remove_checkpoint_token(cold_dirs, cold_token);
                remove_checkpoint_token(index_dirs, index_token);
            };
            let cold_component =
                match Component::read(cold_dirs, self.cold.data_store().hlog(), cold_token) {
                    Ok(c)
                        if c.begin == in_flight_cold_begin
                            && c.begin <= c.end
                            && c.end <= self.cold.data_store().tail_address() =>
                    {
                        c
                    }
                    Ok(_) => {
                        cleanup_all();
                        return Err(Status::Corruption);
                    }
                    Err(status) => {
                        cleanup_all();
                        return Err(status);
                    }
                };
            let index_component =
                match Component::read(index_dirs, self.cold.cold_index().log(), index_token) {
                    Ok(c)
                        if c.begin == in_flight_index_begin
                            && c.begin <= c.end
                            && c.end <= self.cold.cold_index().log().tail() =>
                    {
                        c
                    }
                    Ok(_) => {
                        cleanup_all();
                        return Err(Status::Corruption);
                    }
                    Err(status) => {
                        cleanup_all();
                        return Err(status);
                    }
                };
            match self.cold.paired_index_token(cold_token) {
                Ok(paired) if paired == index_token => {}
                Ok(_) => {
                    cleanup_all();
                    return Err(Status::Corruption);
                }
                Err(status) => {
                    cleanup_all();
                    return Err(status);
                }
            }
            for (dirs, log) in [
                (hot_dirs, self.hot.hlog()),
                (cold_dirs, self.cold.data_store().hlog()),
                (index_dirs, self.cold.cold_index().log()),
            ] {
                if log.sync_device().is_err()
                    || sync_checkpoint_dirs(dirs, p.catalog_root.as_deref()).is_err()
                {
                    cleanup_all();
                    return Err(Status::IoError);
                }
            }
            let old = match p.read_catalog() {
                Ok(old) => old,
                Err(status) => {
                    cleanup_all();
                    return Err(status);
                }
            };
            let catalog = Catalog {
                current: Generation {
                    token: joint_token,
                    hot: hot_component,
                    cold: cold_component,
                    index: index_component,
                    sessions: merged.sessions.clone(),
                },
                previous: old.map(|catalog| catalog.current),
            };
            if let Err(status) = p.write_catalog(&catalog) {
                cleanup_all();
                return Err(status);
            }
            p.sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .commit_checkpoint(session_snapshot.snapshot_seq, &merged, false);
            {
                let mut floors = p.floors.write().unwrap_or_else(|e| e.into_inner());
                floors.retained = Some(RetainedFloor::from_catalog(&catalog));
                floors.in_flight = [Address::MAX; 3];
            }
            self.reclaim_retired_checkpoints(&catalog);
            self.try_truncate_logs();
            Ok(())
        })();

        match publish_result {
            Ok(()) => self.finish_run(Status::Ok, None),
            Err(status) => {
                self.clear_in_flight_floors(p);
                self.finish_run(status, None);
            }
        }
    }

    fn recover_inner(&mut self, token: Guid) -> Result<Vec<Guid>, Status> {
        let p = self.persistent.as_mut().ok_or(Status::InvalidArgument)?;
        if p.recovering || self.ready || !self.hot.recovery_ready() {
            return Err(Status::Aborted);
        }
        let catalog_opt = p.read_catalog()?;

        let hot_dirs = self
            .hot
            .checkpoint_dirs()
            .expect("persistent hot directories");
        let cold_dirs = self
            .cold
            .data_store()
            .checkpoint_dirs()
            .expect("persistent cold directories");
        let index_dirs = self.cold.cold_index().checkpoint_dirs();

        let (generation, active_catalog, persist_before_recover) = match catalog_opt {
            Some(catalog) if catalog.current.token == token => {
                let generation = catalog.current.clone();
                generation.hot.verify(hot_dirs, self.hot.hlog())?;
                generation
                    .cold
                    .verify(cold_dirs, self.cold.data_store().hlog())?;
                generation
                    .index
                    .verify(index_dirs, self.cold.cold_index().log())?;
                if self.cold.paired_index_token(generation.cold.token)? != generation.index.token {
                    return Err(Status::Corruption);
                }
                (generation, catalog, false)
            }
            Some(catalog)
                if catalog
                    .previous
                    .as_ref()
                    .is_some_and(|previous| previous.token == token) =>
            {
                let generation = catalog.previous.expect("checked Some");
                generation.hot.verify(hot_dirs, self.hot.hlog())?;
                generation
                    .cold
                    .verify(cold_dirs, self.cold.data_store().hlog())?;
                generation
                    .index
                    .verify(index_dirs, self.cold.cold_index().log())?;
                if self.cold.paired_index_token(generation.cold.token)? != generation.index.token {
                    return Err(Status::Corruption);
                }
                let updated = Catalog {
                    current: generation.clone(),
                    previous: None,
                };
                (generation, updated, true)
            }
            other_catalog => {
                // Direct recovery from shared C++ FASTER checkpoint directories
                // (`hot`, `cold`, and `cold/cold-index` sharing `token`).
                let any_exists = hot_dirs.index(token).exists()
                    || hot_dirs.log(token).exists()
                    || cold_dirs.index(token).exists()
                    || cold_dirs.log(token).exists()
                    || index_dirs.index(token).exists()
                    || index_dirs.log(token).exists();
                if !any_exists {
                    return Err(Status::NotFound);
                }
                let paired_idx = self.cold.paired_index_token(token)?;
                let hot_comp = Component::read(hot_dirs, self.hot.hlog(), token)?;
                let cold_comp = Component::read(cold_dirs, self.cold.data_store().hlog(), token)?;
                let index_comp =
                    Component::read(index_dirs, self.cold.cold_index().log(), paired_idx)?;
                hot_comp.verify(hot_dirs, self.hot.hlog())?;
                cold_comp.verify(cold_dirs, self.cold.data_store().hlog())?;
                index_comp.verify(index_dirs, self.cold.cold_index().log())?;

                let hot_log_meta = LogMetadata::read(&hot_dirs.log(token)).map_err(read_error)?;
                let mut sessions = BTreeMap::new();
                for guid in hot_log_meta.sessions {
                    let rec =
                        SessionRecord::read(&hot_dirs.log(token), guid).map_err(read_error)?;
                    if rec.version != hot_log_meta.version {
                        return Err(Status::Corruption);
                    }
                    sessions.insert(guid, rec.serial);
                }
                let generation = Generation {
                    token,
                    hot: hot_comp,
                    cold: cold_comp,
                    index: index_comp,
                    sessions,
                };
                let updated = Catalog {
                    current: generation.clone(),
                    previous: other_catalog.map(|c| c.current),
                };
                (generation, updated, true)
            }
        };

        struct RecoverPhaseGuard<'a>(&'a F2CheckpointState);
        impl Drop for RecoverPhaseGuard<'_> {
            fn drop(&mut self) {
                self.0
                    .phase
                    .store(F2CheckpointPhase::Rest as u8, Ordering::Release);
                self.0.notify_admission_waiters();
            }
        }
        self.checkpoint
            .phase
            .store(F2CheckpointPhase::Recover as u8, Ordering::Release);
        let _recover_guard = RecoverPhaseGuard(&self.checkpoint);

        p.recovering = true;
        // When rolling back to `catalog.previous` (or adopting a C++ checkpoint),
        // atomically persist the target catalog BEFORE `hot.recover`/`cold.recover`
        // mutate on-disk log segments.
        if persist_before_recover {
            p.write_catalog(&active_catalog)?;
        }
        self.hot
            .recover(generation.hot.token, generation.hot.token)?;
        self.cold.recover(generation.cold.token)?;
        {
            let floors = p.floors.get_mut().unwrap_or_else(|e| e.into_inner());
            floors.retained = Some(RetainedFloor::from_catalog(&active_catalog));
            floors.in_flight = [Address::MAX; 3];
        }
        let has_catalog_root = p.catalog_root.is_some();
        let sessions = generation.sessions.keys().copied().collect();
        let history = p.sessions.get_mut().unwrap_or_else(|e| e.into_inner());
        history.resumable = generation.sessions;
        history.clear_completed();
        self.checkpoint
            .runtime
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_result = Status::Ok;
        self.ready = true;
        drop(_recover_guard);
        if has_catalog_root {
            self.reclaim_retired_checkpoints(&active_catalog);
        }
        self.try_truncate_logs();
        Ok(sessions)
    }

    pub(super) fn checkpoint_pending_sessions(&self) -> Vec<Guid> {
        let phase = self.checkpoint.phase();
        if phase == F2CheckpointPhase::Rest {
            return Vec::new();
        }
        let (hot_driver, cold_status, pending_cbs) = {
            let rt = self
                .checkpoint
                .runtime
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (
                rt.hot_driver_guid,
                rt.cold_status,
                rt.pending_callbacks.keys().copied().collect::<Vec<_>>(),
            )
        };
        let mut out = Vec::new();
        match phase {
            F2CheckpointPhase::HotStoreCheckpoint => {
                for g in self.hot.pending_phase_sessions() {
                    if hot_driver != Some(g) && !out.contains(&g) {
                        out.push(g);
                    }
                }
            }
            F2CheckpointPhase::ColdStoreCheckpoint => {
                for g in pending_cbs {
                    if !out.contains(&g) {
                        out.push(g);
                    }
                }
                if cold_status == StoreCheckpointStatus::Active {
                    for g in self.cold.pending_phase_sessions() {
                        if !out.contains(&g) {
                            out.push(g);
                        }
                    }
                }
            }
            F2CheckpointPhase::Recover | F2CheckpointPhase::Rest => {}
        }
        out
    }

    pub(super) fn checkpoint_floor(&self) -> [Address; 3] {
        self.persistent.as_ref().map_or([Address::MAX; 3], |p| {
            p.floors
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .effective()
        })
    }

    /// Prunes retired checkpoint token directories across all three underlying
    /// stores via [`FasterKv::prune_checkpoints_except`], preserving the
    /// `checkpoint_dir_gate -> cpr` lock order on each store.
    fn reclaim_retired_checkpoints(&self, catalog: &Catalog) {
        let current = &catalog.current;
        let previous = catalog.previous.as_ref();
        let mut hot_keep = Vec::with_capacity(2);
        hot_keep.push(current.hot.token);
        if let Some(prev) = previous {
            hot_keep.push(prev.hot.token);
        }
        let mut cold_keep = Vec::with_capacity(2);
        cold_keep.push(current.cold.token);
        if let Some(prev) = previous {
            cold_keep.push(prev.cold.token);
        }
        let mut index_keep = Vec::with_capacity(2);
        index_keep.push(current.index.token);
        if let Some(prev) = previous {
            index_keep.push(prev.index.token);
        }
        let _ = self.hot.prune_checkpoints_except(&hot_keep);
        let _ = self.cold.data_store().prune_checkpoints_except(&cold_keep);
        let _ = self.cold.cold_index().prune_checkpoints_except(&index_keep);
    }
}

fn remove_checkpoint_token(dirs: &CheckpointDirs, token: Guid) {
    dirs.remove(token);
}

fn open_directories(config: &F2Config) -> io::Result<(Option<PathBuf>, Option<PathBuf>, PathBuf)> {
    fn directory(path: &Path) -> io::Result<PathBuf> {
        fs::create_dir_all(path)?;
        path.canonicalize()
    }
    fn validate_relative(requested: &Path) -> io::Result<()> {
        let reserved = ["f2-checkpoints", "f2-checkpoints.tmp"];
        if requested.as_os_str().is_empty()
            || requested
                .components()
                .any(|component| !matches!(component, std::path::Component::Normal(_)))
            || reserved.iter().any(|name| requested.starts_with(name))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "F2 storage paths must be relative and outside the catalog",
            ));
        }
        Ok(())
    }

    if config.root.as_os_str().is_empty() {
        // Standalone C++ FASTER `[f2.hot]` / `[f2.cold]` directory mode without a parent `f2.filepath`.
        if config.cold_dir.as_os_str().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "F2 cold_dir must not be empty",
            ));
        }
        let cold = directory(&config.cold_dir)?;
        let _index = directory(&cold.join("cold-index"))?;
        let hot = if config.hot_dir.as_os_str().is_empty() {
            None
        } else {
            Some(directory(&config.hot_dir)?)
        };
        if let Some(hot_dir) = hot.as_ref()
            && (hot_dir.starts_with(&cold) || cold.starts_with(hot_dir))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "F2 hot and cold storage directories must not overlap",
            ));
        }
        return Ok((None, hot, cold));
    }

    let root = directory(&config.root)?;
    validate_relative(&config.cold_dir)?;
    let cold = directory(&root.join(&config.cold_dir))?;
    let _index = directory(&cold.join("cold-index"))?;

    let hot = if config.hot_dir.as_os_str().is_empty() {
        None
    } else {
        validate_relative(&config.hot_dir)?;
        Some(directory(&root.join(&config.hot_dir))?)
    };

    let independent = hot
        .as_ref()
        .is_none_or(|hot_dir| !hot_dir.starts_with(&cold) && !cold.starts_with(hot_dir));
    let mut children = vec![&cold];
    if let Some(hot_dir) = hot.as_ref() {
        children.push(hot_dir);
    }
    if !independent
        || children
            .iter()
            .any(|path| path.as_path() == root || !path.starts_with(&root))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "F2 storage directories must be separate children of the root",
        ));
    }
    Ok((Some(root), hot, cold))
}

fn is_regular_file(path: &Path) -> io::Result<bool> {
    match fs::metadata(path) {
        Ok(meta) => Ok(meta.is_file()),
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(false)
        }
        Err(err) => Err(err),
    }
}

fn shared_disk_tokens(
    hot_dirs: &CheckpointDirs,
    cold_dirs: &CheckpointDirs,
    index_dirs: &CheckpointDirs,
    excluded: &[Guid],
) -> io::Result<Vec<Guid>> {
    let cpr_parent = hot_dirs.root.join("cpr-checkpoints");
    let entries = match fs::read_dir(&cpr_parent) {
        Ok(entries) => entries,
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    let mut tokens = Vec::new();
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some(token) = Guid::parse(name_str) else {
            continue;
        };
        if excluded.contains(&token) {
            continue;
        }
        if !is_regular_file(&hot_dirs.index(token).join("info.dat"))?
            || !is_regular_file(&hot_dirs.log(token).join("info.dat"))?
            || !is_regular_file(&cold_dirs.index(token).join("info.dat"))?
            || !is_regular_file(&cold_dirs.log(token).join("info.dat"))?
        {
            continue;
        }
        let override_path = cold_dirs.index(token).join("cold-index-token");
        let paired_idx = if is_regular_file(&override_path)? {
            match read_cold_index_token(&override_path) {
                Ok(tok) => tok,
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::InvalidData
                            | io::ErrorKind::UnexpectedEof
                            | io::ErrorKind::NotFound
                    ) =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            }
        } else {
            token
        };
        if is_regular_file(&index_dirs.index(paired_idx).join("info.dat"))?
            && is_regular_file(&index_dirs.log(paired_idx).join("info.dat"))?
        {
            tokens.push(token);
        }
    }
    Ok(tokens)
}

fn has_existing_f2_checkpoint(
    catalog_path: Option<&Path>,
    hot_dir: &Path,
    cold_dir: &Path,
) -> io::Result<bool> {
    if let Some(cat) = catalog_path
        && cat.try_exists()?
    {
        return Ok(true);
    }
    let hot_dirs = CheckpointDirs {
        root: hot_dir.to_path_buf(),
    };
    let cold_dirs = CheckpointDirs {
        root: cold_dir.to_path_buf(),
    };
    let index_dirs = CheckpointDirs {
        root: cold_dir.join("cold-index"),
    };
    Ok(!shared_disk_tokens(&hot_dirs, &cold_dirs, &index_dirs, &[])?.is_empty())
}

fn checkpoint_hot<K: Key, V: Value>(
    store: &FasterKv<K, V>,
    token: Guid,
    extra_sessions: Vec<(Guid, u64)>,
) -> Result<Guid, Status> {
    let mut session = store.try_start_session().ok_or(Status::Aborted)?;
    let driver_guid = session.guid();
    let result = Arc::new(Mutex::new(Status::Pending));
    let completed = result.clone();
    let token = store
        .start_checkpoint_with_token(
            Some(token),
            Some(driver_guid),
            extra_sessions,
            None,
            Some(Arc::new(move |status, _| {
                *completed.lock().unwrap_or_else(|e| e.into_inner()) = status;
            })),
        )
        .ok_or(Status::IoError)?;
    session.complete_pending(true);
    let status = *result.lock().unwrap_or_else(|e| e.into_inner());
    if status == Status::Ok {
        Ok(token)
    } else {
        Err(status)
    }
}

fn sync_checkpoint_dirs(dirs: &CheckpointDirs, root: Option<&Path>) -> io::Result<()> {
    for child in ["index-checkpoints", "cpr-checkpoints"] {
        segment_cache::sync_dir(&dirs.root.join(child))?;
    }
    if let Some(root) = root {
        for dir in dirs
            .root
            .ancestors()
            .take_while(|dir| dir.starts_with(root))
        {
            segment_cache::sync_dir(dir)?;
        }
        if root.parent().is_some() {
            segment_cache::sync_dir(segment_cache::parent_dir(root))?;
        }
    } else {
        segment_cache::sync_dir(&dirs.root)?;
    }
    Ok(())
}

trait ComponentExt: Sized {
    fn read(dirs: &CheckpointDirs, hlog: &HybridLog, token: Guid) -> Result<Self, Status>;
    fn read_with_start(
        dirs: &CheckpointDirs,
        hlog: &HybridLog,
        token: Guid,
    ) -> Result<(Self, Address), Status>;
    fn verify(self, dirs: &CheckpointDirs, log: &HybridLog) -> Result<(), Status>;
}

impl ComponentExt for Component {
    fn read(dirs: &CheckpointDirs, hlog: &HybridLog, token: Guid) -> Result<Self, Status> {
        Self::read_with_start(dirs, hlog, token).map(|(component, _)| component)
    }

    fn read_with_start(
        dirs: &CheckpointDirs,
        hlog: &HybridLog,
        token: Guid,
    ) -> Result<(Self, Address), Status> {
        let index = IndexMetadata::read(&dirs.index(token)).map_err(read_error)?;
        let log = LogMetadata::read(&dirs.log(token)).map_err(read_error)?;
        if log.use_snapshot_file
            || index.version != log.version
            || index.log_begin_address > index.checkpoint_start_address
            || index.checkpoint_start_address > log.final_address
            || !hlog.valid_record_boundary(index.checkpoint_start_address)
        {
            return Err(Status::Corruption);
        }
        Ok((
            Self {
                token,
                version: index.version.into(),
                page_bits: hlog.page_size().trailing_zeros().into(),
                begin: index.log_begin_address,
                end: log.final_address,
            },
            index.checkpoint_start_address,
        ))
    }

    fn verify(self, dirs: &CheckpointDirs, log: &HybridLog) -> Result<(), Status> {
        if self != Self::read(dirs, log, self.token)?
            || self.begin > self.end
            || !log.valid_record_boundary(self.begin)
            || !log.valid_record_boundary(self.end)
        {
            return Err(Status::Corruption);
        }
        Ok(())
    }
}

trait CatalogExt: Sized {
    fn read(path: &Path) -> Result<Option<Self>, Status>;
    fn write_status(&self, path: &Path) -> Result<(), Status>;
}

impl CatalogExt for Catalog {
    fn read(path: &Path) -> Result<Option<Self>, Status> {
        Self::read_optional(path).map_err(read_error)
    }

    fn write_status(&self, path: &Path) -> Result<(), Status> {
        self.write(path).map_err(|_| Status::IoError)
    }
}

fn read_error(error: io::Error) -> Status {
    if error.kind() == io::ErrorKind::InvalidData {
        Status::Corruption
    } else {
        Status::IoError
    }
}

#[cfg(test)]
mod tests;
